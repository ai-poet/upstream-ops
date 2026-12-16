// 数据面：Gemini 原生端点（/v1beta、/antigravity/v1beta）。
//
// generateContent / streamGenerateContent 按 Gemini 协议入站，经 relaykit 转到路由的上游协议
// （Gemini 上游直接透传）；countTokens 优先问 Gemini 上游，失败本地估算；
// embedContent / batchEmbedContents / cachedContents 只透传给 Gemini 上游。
package gateway

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/gateway/protocol"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const (
	geminiDefaultPageSize = 50
	geminiMaxPageSize     = 1000
)

var geminiModelSegment = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._\-]*$`)

// parseGeminiModelAction 拆 "{model}:{action}"（兼容 "{model}/{action}" 与 "models/" 前缀）。
func parseGeminiModelAction(raw string) (model, action string) {
	raw = strings.TrimPrefix(strings.TrimSpace(raw), "/")
	raw = strings.TrimPrefix(raw, "models/")
	if i := strings.LastIndex(raw, ":"); i >= 0 {
		return raw[:i], raw[i+1:]
	}
	if i := strings.LastIndex(raw, "/"); i >= 0 {
		return raw[:i], raw[i+1:]
	}
	return raw, ""
}

// HandleGeminiGenerate POST /v1beta/models/{model}:{action}
func (rt *Runtime) HandleGeminiGenerate(c *gin.Context) {
	_ = ensureGatewayRequestID(c)
	rawModel, action := parseGeminiModelAction(c.Param("modelAction"))
	model, suffixIntent := protocol.ParseReasoningSuffix(rawModel)
	if !geminiModelSegment.MatchString(model) {
		writeError(c, protocol.KindGemini, newGatewayError(http.StatusBadRequest, "invalid_request_error", "invalid model name"))
		return
	}
	path := "/v1beta/models/" + model + ":" + action
	switch strings.ToLower(action) {
	case "generatecontent":
		stream := false
		rt.handleForward(c, forwardRequest{
			Path: path, Kind: protocol.KindGemini, Model: model, Stream: &stream,
			ReasoningIntent: suffixIntent,
		})
	case "streamgeneratecontent":
		stream := true
		rt.handleForward(c, forwardRequest{
			Path: path, Kind: protocol.KindGemini, Model: model, Stream: &stream,
			GeminiArray:     !strings.EqualFold(c.Query("alt"), "sse"),
			ReasoningIntent: suffixIntent,
		})
	case "counttokens":
		rt.handleGeminiCountTokens(c, model)
	case "embedcontent", "batchembedcontents":
		rt.handleForward(c, forwardRequest{Path: path, Kind: protocol.KindGemini, Model: model})
	default:
		writeError(c, protocol.KindGemini, newGatewayError(http.StatusNotFound, "not_found_error", fmt.Sprintf("unsupported action %q", action)))
	}
}

// HandleGeminiCachedContents /v1beta/cachedContents[/:id]：透传给 Gemini 上游，按 id 回到创建它的路由。
func (rt *Runtime) HandleGeminiCachedContents(c *gin.Context) {
	id := strings.TrimPrefix(c.Param("id"), "/")
	path := "/v1beta/cachedContents"
	if id != "" {
		if !geminiModelSegment.MatchString(id) {
			writeError(c, protocol.KindGemini, newGatewayError(http.StatusBadRequest, "invalid_request_error", "invalid cached content id"))
			return
		}
		path += "/" + id
	}
	rt.handleForward(c, forwardRequest{Path: path, Kind: protocol.KindGemini, TaskID: id})
}

// handleGeminiCountTokens 依次问 Gemini 上游的 countTokens；都不行时按字符粗估。
func (rt *Runtime) handleGeminiCountTokens(c *gin.Context, model string) {
	model, _ = protocol.ParseReasoningSuffix(model)
	auth, err := rt.Authenticate(c)
	if err != nil {
		writeError(c, protocol.KindGemini, authError(err.Error()))
		return
	}
	body, gerr := rt.readRequestBody(c)
	if gerr != nil {
		writeError(c, protocol.KindGemini, gerr)
		return
	}
	routes, _ := rt.cachedRoutes(auth.Group.ID)
	groupMapping := cachedModelMapping(auth.Group.ModelMappingJSON)
	mapped, _ := ResolveModel(model, groupMapping)
	routes = filterRoutesForModel(routes, model, mapped)
	groupsByChannel := rt.loadGroupsByChannel(c.Request.Context(), routes)
	cands := orderCandidates(routes, groupsByChannel, auth.Group, time.Now(), nil, routePreferences{
		ModelRouteIDs: rt.modelRouteIDs(auth.Group, routes, model, mapped),
	})
	for _, cand := range cands {
		route := cand.Route
		upstreamModel, _ := ResolveModel(model, cachedModelMapping(route.ModelMappingJSON), groupMapping)
		if upstreamModel == "" {
			upstreamModel = model
		}
		upstreamID := protocol.GeminiModelID(upstreamModel)
		if upstreamID == "" {
			upstreamID = model
		}
		target, rerr := rt.resolveUpstreamTarget(&route)
		if rerr != nil {
			continue
		}
		if routeUpstreamKind(&route, target, protocol.KindGemini, upstreamID) != protocol.KindGemini {
			continue
		}
		applyRouteUserAgent(target, auth.Group, &route)
		fwdBody := rewriteGeminiCountTokensModels(body, upstreamID)
		status, _, respBody, _, ferr := rt.forwardOnce(c.Request.Context(), upstreamCall{
			target: target, path: "/v1beta/models/" + upstreamID + ":countTokens", method: http.MethodPost,
			header: c.Request.Header, body: fwdBody, kind: protocol.KindGemini,
		})
		if ferr == nil && status >= 200 && status < 300 && len(respBody) > 0 {
			c.Data(status, "application/json", respBody)
			return
		}
	}
	c.JSON(http.StatusOK, gin.H{"totalTokens": estimateTokenCount(body)})
}

// routeUpstreamKind 路由（含直连 provider 默认）解析出的上游协议。
func routeUpstreamKind(route *storage.GatewayRoute, target *upstreamTarget, inbound protocolKind, upstreamModel string) protocolKind {
	var provider *storage.GatewayProvider
	if target != nil {
		provider = target.Provider
	}
	return protocol.ResolveUpstream(routeUpstreamProtocol(route, provider), inbound, upstreamModel)
}

// geminiPassthroughCapable 路由能否接 Gemini 原生透传（embedContent / cachedContents 等）：
// 协议显式为 gemini（含直连渠道的默认协议），或为 auto 且模型像 Gemini 系。
// 不带模型的透传（如 GET cachedContents）交给 auto 路由碰运气。
func (rt *Runtime) geminiPassthroughCapable(route *storage.GatewayRoute, upstreamModel string) bool {
	proto := normalizeUpstreamProtocol(route.UpstreamProtocol)
	if proto == storage.GatewayUpstreamProtocolAuto &&
		route.NormalizeSourceKind() == storage.GatewayRouteSourceProvider &&
		rt.Providers != nil && route.GatewayProviderID > 0 {
		if p, err := rt.cachedProvider(route.GatewayProviderID); err == nil && p != nil {
			if pp := normalizeProviderProtocol(p.UpstreamProtocol); pp != storage.GatewayUpstreamProtocolAuto {
				proto = pp
			}
		}
	}
	switch proto {
	case storage.GatewayUpstreamProtocolGemini:
		return true
	case storage.GatewayUpstreamProtocolAuto:
		return upstreamModel == "" || protocol.LooksLikeGeminiModel(upstreamModel)
	}
	return false
}

// HandleGeminiModels GET /v1beta/models 与 /v1beta/models/{model}：始终返回 Gemini 格式。
// 列表与 /v1/models 同源（按组 models_mode 聚合）；带 pageSize 时分页并返回无状态 nextPageToken。
func (rt *Runtime) HandleGeminiModels(c *gin.Context) {
	_ = ensureGatewayRequestID(c)
	auth, err := rt.Authenticate(c)
	if err != nil {
		writeError(c, protocol.KindGemini, authError(err.Error()))
		return
	}
	rt.touchKey(auth.Key.ID, time.Now())
	ids, err := rt.groupModelIDs(c, auth.Group)
	if err != nil {
		writeError(c, protocol.KindGemini, newGatewayError(http.StatusInternalServerError, "api_error", err.Error()))
		return
	}

	if rawName := strings.Trim(c.Param("model"), "/"); rawName != "" {
		id := protocol.GeminiModelID(rawName)
		if matched, base, ok := matchGroupModelID(ids, id); ok {
			obj := geminiModelObject(matched)
			obj["baseModelId"] = base
			c.JSON(http.StatusOK, obj)
			return
		}
		writeError(c, protocol.KindGemini, newGatewayError(http.StatusNotFound, "not_found_error", fmt.Sprintf("model %q not found", id)))
		return
	}

	start := 0
	if token := strings.TrimSpace(c.Query("pageToken")); token != "" {
		n, ok := decodeGeminiPageToken(token)
		if !ok || n > len(ids) {
			writeError(c, protocol.KindGemini, newGatewayError(http.StatusBadRequest, "invalid_request_error", "invalid pageToken"))
			return
		}
		start = n
	}
	end := len(ids)
	// 不带 pageSize 时一次返回全部（多数兼容客户端不翻页）；带了则按 Gemini 规则：0 取默认 50，上限 1000
	if raw := strings.TrimSpace(c.Query("pageSize")); raw != "" {
		size, convErr := strconv.Atoi(raw)
		if convErr != nil || size < 0 {
			writeError(c, protocol.KindGemini, newGatewayError(http.StatusBadRequest, "invalid_request_error", "invalid pageSize"))
			return
		}
		if size == 0 {
			size = geminiDefaultPageSize
		}
		if size > geminiMaxPageSize {
			size = geminiMaxPageSize
		}
		if start+size < end {
			end = start + size
		}
	}

	models := make([]gin.H, 0, end-start)
	for _, m := range ids[start:end] {
		models = append(models, geminiModelObject(m))
	}
	resp := gin.H{"models": models}
	if end < len(ids) {
		resp["nextPageToken"] = encodeGeminiPageToken(end)
	}
	c.JSON(http.StatusOK, resp)
}

func geminiModelObject(id string) gin.H {
	base := modelMappingBase(id)
	if base == "" {
		base = id
	}
	return gin.H{
		"name":                       "models/" + id,
		"baseModelId":                base,
		"version":                    "001",
		"displayName":                id,
		"description":                id,
		"supportedGenerationMethods": []string{"generateContent", "streamGenerateContent", "countTokens"},
	}
}

// rewriteGeminiCountTokensModels 改写 Gemini countTokens 请求体里已有的 model 字段
// （generateContentRequest.model / generate_content_request.model / 顶层 model）为最终上游模型 "models/{id}"；
// 不包含这些字段时原样返回，避免新增字段破坏语义。
func rewriteGeminiCountTokensModels(body []byte, upstreamModel string) []byte {
	id := protocol.GeminiModelID(upstreamModel)
	if len(body) == 0 || id == "" || !looksLikeJSONObject(body) {
		return body
	}
	want := "models/" + id
	out := body
	for _, path := range []string{"model", "generateContentRequest.model", "generate_content_request.model"} {
		if cur := gjson.GetBytes(out, path); cur.Type == gjson.String && cur.Str != want {
			if updated, err := sjson.SetBytes(out, path, want); err == nil {
				out = updated
			}
		}
	}
	return out
}

func encodeGeminiPageToken(offset int) string {
	return base64.RawURLEncoding.EncodeToString([]byte("offset:" + strconv.Itoa(offset)))
}

func decodeGeminiPageToken(token string) (int, bool) {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return 0, false
	}
	value, ok := strings.CutPrefix(string(raw), "offset:")
	if !ok {
		return 0, false
	}
	n, err := strconv.Atoi(value)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}
