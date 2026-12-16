// 共用：运行时配置、代理、超时与按目标构建 HTTP Client，拉上游模型列表。
package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/gateway/protocol"
	"github.com/bejix/upstream-ops/backend/storage"
)

func (svc *core) gatewayRuntime() config.GatewayConfig {
	svc.mu.RLock()
	cfg, ready := svc.gatewayCfg, svc.gatewayCfgReady
	svc.mu.RUnlock()
	if ready {
		return cfg
	}
	return cfg.WithDefaults()
}

func (svc *core) proxyURLForChannel(ch *storage.Channel) string {
	return svc.proxyURLForTarget(ch, nil)
}

// proxyURLForTarget 监控渠道或直连 Provider 任一方开启 proxy_enabled，且全局代理启用时返回代理 URL。

func (svc *core) proxyURLForTarget(ch *storage.Channel, provider *storage.GatewayProvider) string {
	svc.mu.RLock()
	pc := svc.proxyConfig
	svc.mu.RUnlock()
	if !pc.Enabled {
		return ""
	}
	useProxy := false
	if ch != nil && ch.ProxyEnabled {
		useProxy = true
	}
	if provider != nil && provider.ProxyEnabled {
		useProxy = true
	}
	if !useProxy {
		return ""
	}
	u, err := pc.ActiveURL()
	if err != nil {
		return ""
	}
	return u
}

func (svc *core) httpClientForChannel(ch *storage.Channel) *http.Client {
	return svc.httpClientForTarget(ch, nil)
}

// httpClientForTarget 转发用的 HTTP 客户端：按「代理 + 转发超时」复用，同一上游的连接（含 HTTP/2）在请求间共享。
// 以前每个请求新建 Transport，每次都要重新 TCP + TLS 握手，用完的空闲连接还要挂 90 秒才释放。
func (svc *core) httpClientForTarget(ch *storage.Channel, provider *storage.GatewayProvider) *http.Client {
	// 网关转发超时由 gateway.forwardTimeoutSeconds 控制（与监控上游 timeout 分离）。
	timeout := svc.gatewayRuntime().ForwardTimeout()
	proxy := svc.proxyURLForTarget(ch, provider)
	key := proxy + "|" + timeout.String()

	svc.upstreamClientsMu.Lock()
	defer svc.upstreamClientsMu.Unlock()
	if c := svc.upstreamClients[key]; c != nil {
		return c
	}
	if svc.upstreamClients == nil {
		svc.upstreamClients = map[string]*http.Client{}
	}
	c := newUpstreamClient(proxy, timeout)
	svc.upstreamClients[key] = c
	return c
}

const (
	upstreamHTTP2PingInterval = 15 * time.Second
	upstreamHTTP2PingTimeout  = 15 * time.Second
)

func newUpstreamClient(proxy string, timeout time.Duration) *http.Client {
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		// 同一上游的并发连接都留着复用（标准库默认每个 host 只留 2 个空闲连接）
		MaxIdleConns:          1000,
		MaxIdleConnsPerHost:   200,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   15 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ForceAttemptHTTP2:     true,
	}
	// HTTP/2 连接健康探测（sub2api http_upstream.go enableHTTP2KeepAlive）：连接空闲 15 秒发 PING，
	// 15 秒没回就关掉。被代理 / NAT 静默掐断的死连接不再被新请求复用，请求不会挂到 TCP 重传超时。
	// 用 sub2api 给 OpenAI 中转站的 15s/15s，而不是长流的 10s/5s：中转站回 PING 慢，太短会误判。
	transport.HTTP2 = &http.HTTP2Config{
		SendPingTimeout: upstreamHTTP2PingInterval,
		PingTimeout:     upstreamHTTP2PingTimeout,
	}
	if proxy != "" {
		if u, err := url.Parse(proxy); err == nil {
			transport.Proxy = http.ProxyURL(u)
		}
	}
	return &http.Client{Timeout: timeout, Transport: transport}
}

// streamHTTPClient 流式转发用的 client：共享 client 的副本（同一个 Transport），Timeout 为 0，
// 时长由调用方的 context 控制（见 forwardStreamPlan）。
func streamHTTPClient(base *http.Client) *http.Client {
	c := *base
	c.Timeout = 0
	return &c
}

// websocketHTTPClient 给 WebSocket 拨号用的 client：coder/websocket 要求 Timeout 为 0（由 context 控制），
// 返回共享 client 的副本（同一个 Transport，连接池照旧复用），不改共享 client 本身。
func websocketHTTPClient(base *http.Client) *http.Client {
	c := *base
	c.Timeout = 0
	return &c
}

// discoveryHTTPClient 模型发现专用的 client 副本（复用共享 Transport 与 Timeout，绝不修改共享 client）：
// 跟随重定向时若跨 host 或从 https 降级到 http，剥离 Authorization / x-goog-api-key / x-api-key / api-key / Cookie 等敏感头，
// 防止 302 跨域重定向泄露上游密钥。
func discoveryHTTPClient(base *http.Client) *http.Client {
	c := *base
	c.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= 10 {
			return errors.New("stopped after 10 redirects")
		}
		if len(via) > 0 {
			origin := via[0]
			prev := via[len(via)-1]
			crossOrigin := !sameOriginHost(origin.URL, req.URL) || !sameOriginHost(prev.URL, req.URL)
			downgrade := (strings.EqualFold(origin.URL.Scheme, "https") || strings.EqualFold(prev.URL.Scheme, "https")) &&
				!strings.EqualFold(req.URL.Scheme, "https")
			if crossOrigin || downgrade {
				stripSensitiveRedirectHeaders(req.Header)
			}
		}
		return nil
	}
	return &c
}

func canonicalOriginHostPort(u *url.URL) string {
	if u == nil {
		return ""
	}
	host := strings.ToLower(strings.TrimSpace(u.Hostname()))
	if host == "" {
		return ""
	}
	port := u.Port()
	if port == "" {
		switch strings.ToLower(u.Scheme) {
		case "http", "ws":
			port = "80"
		case "https", "wss":
			port = "443"
		}
	}
	return host + ":" + port
}

func sameOriginHost(a, b *url.URL) bool {
	ca, cb := canonicalOriginHostPort(a), canonicalOriginHostPort(b)
	return ca != "" && ca == cb
}

func stripSensitiveRedirectHeaders(h http.Header) {
	if h == nil {
		return
	}
	for k := range h {
		if isSensitiveHeader(http.CanonicalHeaderKey(k)) {
			delete(h, k)
		}
	}
}

// resetUpstreamClients 代理或转发超时变了：丢掉缓存的客户端并关掉它们的空闲连接。
func (svc *core) resetUpstreamClients() {
	svc.upstreamClientsMu.Lock()
	old := svc.upstreamClients
	svc.upstreamClients = nil
	svc.upstreamClientsMu.Unlock()
	for _, c := range old {
		c.CloseIdleConnections()
	}
}

// ---------- key helpers ----------

// upstreamModelsTimeout 拉上游模型列表的超时（只作用于这一次请求的 context）。
var upstreamModelsTimeout = 30 * time.Second

const (
	geminiUpstreamModelsMaxPages     = 20
	geminiUpstreamModelsMaxBodyBytes = 4 << 20
)

// routeUpstreamProtocol 解析路由（含直连 Provider 默认协议）声明的上游协议。
// 未显式指定协议时返回 auto（拉模型时除显式 gemini 外保持 OpenAI /v1/models）。
func routeUpstreamProtocol(route *storage.GatewayRoute, provider *storage.GatewayProvider) string {
	if route == nil {
		return storage.GatewayUpstreamProtocolAuto
	}
	proto := normalizeUpstreamProtocol(route.UpstreamProtocol)
	if proto == storage.GatewayUpstreamProtocolAuto &&
		route.NormalizeSourceKind() == storage.GatewayRouteSourceProvider &&
		provider != nil {
		if p := normalizeProviderProtocol(provider.UpstreamProtocol); p != storage.GatewayUpstreamProtocolAuto {
			proto = p
		}
	}
	return proto
}

// fetchUpstreamModelsForProtocol 按路由上游协议拉取模型列表（监控渠道快捷入口）：
// 上游协议显式为 gemini 时走原生 GET /v1beta/models，其它走 OpenAI GET /v1/models。
func (svc *core) fetchUpstreamModelsForProtocol(ctx context.Context, ch *storage.Channel, apiKey, userAgent, upstreamProtocol string) ([]string, error) {
	baseURL := ""
	if ch != nil {
		baseURL = strings.TrimRight(ch.SiteURL, "/")
	}
	return svc.fetchUpstreamModelsForTarget(ctx, &upstreamTarget{
		BaseURL: baseURL,
		APIKey:  apiKey,
		Channel: ch,
	}, userAgent, upstreamProtocol)
}

// fetchUpstreamModelsForTarget 按完整上游目标（监控渠道或直连 Provider）与协议拉取模型列表，
// 复用实际转发的鉴权风格（bearer / x_api_key / both）、Provider 自定义头与 UA 策略，并使用防跨 host 密钥泄露的重定向副本 client。
func (svc *core) fetchUpstreamModelsForTarget(ctx context.Context, target *upstreamTarget, userAgent, upstreamProtocol string) ([]string, error) {
	if target == nil {
		return nil, errors.New("upstream target is nil")
	}
	proto := normalizeUpstreamProtocol(upstreamProtocol)
	if proto == storage.GatewayUpstreamProtocolGemini {
		return svc.fetchGeminiUpstreamModelsForTarget(ctx, target, userAgent)
	}
	upKind := protocol.KindOpenAIChat
	if proto == storage.GatewayUpstreamProtocolAnthropic {
		upKind = protocol.KindAnthropic
	}
	return svc.fetchOpenAIUpstreamModelsForTarget(ctx, target, userAgent, upKind)
}

func (svc *core) prepareDiscoveryTarget(target *upstreamTarget, userAgent string) *upstreamTarget {
	cp := *target
	cp.BaseURL = strings.TrimRight(cp.BaseURL, "/")
	if cp.BaseURL == "" && cp.Channel != nil {
		cp.BaseURL = strings.TrimRight(cp.Channel.SiteURL, "/")
	}
	if cp.BaseURL == "" && cp.Provider != nil {
		cp.BaseURL = strings.TrimRight(cp.Provider.BaseURL, "/")
	}
	cp.UserAgentOverride = strings.TrimSpace(userAgent)
	return &cp
}

// fetchGeminiUpstreamModels 拉取 Gemini 原生上游 GET /v1beta/models（监控渠道快捷入口）。
func (svc *core) fetchGeminiUpstreamModels(ctx context.Context, ch *storage.Channel, apiKey, userAgent string) ([]string, error) {
	baseURL := ""
	if ch != nil {
		baseURL = strings.TrimRight(ch.SiteURL, "/")
	}
	return svc.fetchGeminiUpstreamModelsForTarget(ctx, &upstreamTarget{
		BaseURL: baseURL,
		APIKey:  apiKey,
		Channel: ch,
	}, userAgent)
}

// fetchGeminiUpstreamModelsForTarget 拉取 Gemini 原生上游 GET /v1beta/models（遵循目标鉴权方式与自定义头，跟随 nextPageToken，最多翻 20 页），
// 只保留 supportedGenerationMethods 为空或支持 generateContent / streamGenerateContent 的模型，并去掉 models/ 前缀。
// 遇到重复/循环 pageToken 或超出页数上限时返回明确不完整错误，避免静默截断。
//
// 克隆共享 client 副本（同 Transport，不修改共享 client 的 Timeout / CheckRedirect），通过请求 context 限时。
func (svc *core) fetchGeminiUpstreamModelsForTarget(ctx context.Context, target *upstreamTarget, userAgent string) ([]string, error) {
	reqTarget := svc.prepareDiscoveryTarget(target, userAgent)
	client := discoveryHTTPClient(svc.httpClientForTarget(reqTarget.Channel, reqTarget.Provider))
	ctx, cancel := context.WithTimeout(ctx, upstreamModelsTimeout)
	defer cancel()

	base := reqTarget.BaseURL + "/v1beta/models"
	defaultUA := svc.defaultUpstreamUserAgent()
	var out []string
	pageToken := ""
	seenTokens := map[string]struct{}{}
	for range geminiUpstreamModelsMaxPages {
		q := url.Values{}
		q.Set("pageSize", strconv.Itoa(geminiMaxPageSize))
		if pageToken != "" {
			q.Set("pageToken", pageToken)
		}
		fullURL := base + "?" + q.Encode()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL, nil)
		if err != nil {
			return nil, fmt.Errorf("build GET %s: %w", base, err)
		}
		req.Header.Set("Accept", "application/json")
		req.Header.Set("User-Agent", defaultUA)
		applyUpstreamAuthAndHeaders(req.Header, reqTarget, protocol.KindGemini)
		resp, err := client.Do(req)
		if err != nil {
			return nil, fmt.Errorf("GET %s: %w", base, err)
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, geminiUpstreamModelsMaxBodyBytes))
		_ = resp.Body.Close()
		if readErr != nil {
			return nil, fmt.Errorf("GET %s: read body: %w", base, readErr)
		}
		if resp.StatusCode >= 400 {
			return nil, fmt.Errorf("GET %s: %w", base, connector.HTTPStatusError(resp.StatusCode, body))
		}
		var parsed struct {
			Models []struct {
				Name                       string   `json:"name"`
				SupportedGenerationMethods []string `json:"supportedGenerationMethods"`
			} `json:"models"`
			NextPageToken string `json:"nextPageToken"`
		}
		if err := json.Unmarshal(body, &parsed); err != nil {
			snippet := svc.extractUpstreamErrorSnippet(body)
			if snippet == "" {
				snippet = truncateRunes(string(body), 200)
			}
			if snippet == "" {
				return nil, fmt.Errorf("GET %s: HTTP %d invalid models JSON: %w", base, resp.StatusCode, err)
			}
			return nil, fmt.Errorf("GET %s: HTTP %d invalid models JSON (%v): %s", base, resp.StatusCode, err, snippet)
		}
		for _, m := range parsed.Models {
			id := protocol.GeminiModelID(m.Name)
			if id == "" || !geminiSupportsGenerate(m.SupportedGenerationMethods) {
				continue
			}
			out = append(out, id)
		}
		next := strings.TrimSpace(parsed.NextPageToken)
		if next == "" {
			return out, nil
		}
		if next == pageToken {
			return nil, fmt.Errorf("GET %s: incomplete models pagination: repeated pageToken %q", base, next)
		}
		if _, dup := seenTokens[next]; dup {
			return nil, fmt.Errorf("GET %s: incomplete models pagination: cyclic pageToken %q", base, next)
		}
		seenTokens[next] = struct{}{}
		pageToken = next
	}
	return nil, fmt.Errorf("GET %s: incomplete models pagination: exceeded max %d pages", base, geminiUpstreamModelsMaxPages)
}

func geminiSupportsGenerate(methods []string) bool {
	if len(methods) == 0 {
		return true
	}
	for _, m := range methods {
		if m == "generateContent" || m == "streamGenerateContent" {
			return true
		}
	}
	return false
}

// fetchUpstreamModels 拉取上游 /v1/models（监控渠道快捷入口）。
// userAgent 为组+路由解析结果；空则回落默认 UA（无客户端可透传）。
//
// 克隆共享 client 副本（连接池复用），超时加在本次请求的 context 上，
// 绝不改共享 client 的 Timeout / CheckRedirect。
func (svc *core) fetchUpstreamModels(ctx context.Context, ch *storage.Channel, apiKey, userAgent string) ([]string, error) {
	baseURL := ""
	if ch != nil {
		baseURL = strings.TrimRight(ch.SiteURL, "/")
	}
	return svc.fetchOpenAIUpstreamModelsForTarget(ctx, &upstreamTarget{
		BaseURL: baseURL,
		APIKey:  apiKey,
		Channel: ch,
	}, userAgent, protocol.KindOpenAIChat)
}

func (svc *core) fetchOpenAIUpstreamModelsForTarget(ctx context.Context, target *upstreamTarget, userAgent string, upKind protocolKind) ([]string, error) {
	reqTarget := svc.prepareDiscoveryTarget(target, userAgent)
	client := discoveryHTTPClient(svc.httpClientForTarget(reqTarget.Channel, reqTarget.Provider))
	ctx, cancel := context.WithTimeout(ctx, upstreamModelsTimeout)
	defer cancel()
	fullURL := reqTarget.BaseURL + "/v1/models"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL, nil)
	if err != nil {
		return nil, fmt.Errorf("build GET %s: %w", fullURL, err)
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", svc.defaultUpstreamUserAgent())
	applyUpstreamAuthAndHeaders(req.Header, reqTarget, upKind)
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("GET %s: %w", fullURL, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, fmt.Errorf("GET %s: read body: %w", fullURL, err)
	}
	if resp.StatusCode >= 400 {
		// 保留 URL + 状态码 + 上游 body 摘要，便于模型同步结果页排查（如 base_url 多写/少写 /v1）
		return nil, fmt.Errorf("GET %s: %w", fullURL, connector.HTTPStatusError(resp.StatusCode, body))
	}
	var parsed struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		snippet := svc.extractUpstreamErrorSnippet(body)
		if snippet == "" {
			snippet = truncateRunes(string(body), 200)
		}
		if snippet == "" {
			return nil, fmt.Errorf("GET %s: HTTP %d invalid models JSON: %w", fullURL, resp.StatusCode, err)
		}
		return nil, fmt.Errorf("GET %s: HTTP %d invalid models JSON (%v): %s", fullURL, resp.StatusCode, err, snippet)
	}
	out := make([]string, 0, len(parsed.Data))
	for _, d := range parsed.Data {
		if strings.TrimSpace(d.ID) != "" {
			out = append(out, d.ID)
		}
	}
	return out, nil
}
