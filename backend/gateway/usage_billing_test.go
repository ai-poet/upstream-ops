package gateway

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/gateway/pricing"
	"github.com/bejix/upstream-ops/backend/gateway/protocol"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

// latestUsage 最近一条用量日志（流式请求的用量可能在回包后才写入，稍等）。
func latestUsage(t *testing.T, h *e2eHarness) storage.GatewayUsageLog {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		page, err := h.svc.Usage.List(storage.GatewayUsageQuery{Page: 1, PageSize: 1})
		if err == nil && page != nil && len(page.Items) > 0 {
			return page.Items[0].GatewayUsageLog
		}
		if time.Now().After(deadline) {
			t.Fatalf("no usage log: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type wantUsage struct {
	in, out, cacheRead, cacheCreate, create5m, create1h int
}

func checkUsage(t *testing.T, name string, got storage.GatewayUsageLog, want wantUsage) {
	t.Helper()
	have := wantUsage{got.InputTokens, got.OutputTokens, got.CacheReadTokens, got.CacheCreationTokens, got.CacheCreation5mTokens, got.CacheCreation1hTokens}
	if have != want {
		t.Fatalf("%s usage = %+v, want %+v", name, have, want)
	}
}

// 落库的输入 token 是「不含缓存」的那部分：OpenAI 的输入含缓存要扣掉；
// Anthropic 的 input_tokens 本来就不含缓存、Gemini 解析时已扣过，不能再扣。
func TestE2E_UsageBucketsPerUpstreamProtocol(t *testing.T) {
	cases := []struct {
		name, protocol, path, req, resp string
		header                          map[string]string
		want                            wantUsage
	}{
		{
			name: "chat", protocol: "openai_chat", path: "/v1/chat/completions",
			req:  `{"model":"m","messages":[{"role":"user","content":"hi"}]}`,
			resp: `{"id":"x","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1000,"completion_tokens":50,"prompt_tokens_details":{"cached_tokens":400}}}`,
			want: wantUsage{in: 600, out: 50, cacheRead: 400},
		},
		{
			name: "responses", protocol: "openai_responses", path: "/v1/responses",
			req:  `{"model":"m","input":"hi"}`,
			resp: `{"id":"resp_x","object":"response","status":"completed","output":[],"usage":{"input_tokens":1000,"output_tokens":50,"input_tokens_details":{"cached_tokens":400}}}`,
			want: wantUsage{in: 600, out: 50, cacheRead: 400},
		},
		{
			name: "anthropic", protocol: "anthropic", path: "/v1/messages",
			req:  `{"model":"m","max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`,
			resp: `{"id":"msg_x","type":"message","role":"assistant","content":[{"type":"text","text":"hi"}],"stop_reason":"end_turn","usage":{"input_tokens":100,"output_tokens":50,"cache_read_input_tokens":1000,"cache_creation_input_tokens":300,"cache_creation":{"ephemeral_5m_input_tokens":100,"ephemeral_1h_input_tokens":200}}}`,
			want: wantUsage{in: 100, out: 50, cacheRead: 1000, cacheCreate: 300, create5m: 100, create1h: 200},
		},
		{
			name: "gemini", protocol: "gemini", path: "/v1beta/models/m:generateContent",
			req:    `{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`,
			resp:   `{"candidates":[{"content":{"role":"model","parts":[{"text":"hi"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":1000,"cachedContentTokenCount":400,"candidatesTokenCount":50,"thoughtsTokenCount":20}}`,
			header: map[string]string{"x-goog-api-key": "set-below"},
			want:   wantUsage{in: 600, out: 70, cacheRead: 400},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			up := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, tc.resp)
			})
			h := newE2E(t, nil, e2eRouteSpec{Upstream: up, Protocol: tc.protocol})
			header := map[string]string{}
			if tc.header != nil {
				header["x-goog-api-key"] = h.key
			}
			if w := h.do(http.MethodPost, tc.path, tc.req, header); w.Code != http.StatusOK {
				t.Fatalf("status %d %s", w.Code, w.Body.String())
			}
			checkUsage(t, tc.name, latestUsage(t, h), tc.want)
		})
	}
}

// Anthropic 流式：用量分散在 message_start（输入、缓存）与 message_delta（输出），合起来落库。
func TestE2E_AnthropicStreamUsageBuckets(t *testing.T) {
	up := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		writeSSE(w,
			"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":100,\"cache_read_input_tokens\":1000,\"cache_creation_input_tokens\":200,\"cache_creation\":{\"ephemeral_5m_input_tokens\":0,\"ephemeral_1h_input_tokens\":200},\"output_tokens\":1}}}\n\n",
			"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
			"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}\n\n",
			"event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
			"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":50}}\n\n",
			"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
		)
	})
	h := newE2E(t, nil, e2eRouteSpec{Upstream: up, Protocol: "anthropic"})
	if w := h.do(http.MethodPost, "/v1/messages", `{"model":"m","stream":true,"max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`, nil); w.Code != http.StatusOK {
		t.Fatalf("status %d", w.Code)
	}
	checkUsage(t, "anthropic stream", latestUsage(t, h), wantUsage{in: 100, out: 50, cacheRead: 1000, cacheCreate: 200, create1h: 200})
}

// 1 小时缓存写入按 1 小时单价计费（以前全按 5 分钟单价）。
func TestE2E_AnthropicOneHourCacheWritePricing(t *testing.T) {
	const model = "claude-sonnet-4-5"
	up := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		_, _ = io.WriteString(w, `{"id":"msg_x","type":"message","role":"assistant","content":[{"type":"text","text":"hi"}],"stop_reason":"end_turn","usage":{"input_tokens":10,"output_tokens":5,"cache_creation_input_tokens":3000,"cache_creation":{"ephemeral_5m_input_tokens":1000,"ephemeral_1h_input_tokens":2000}}}`)
	})
	h := newE2E(t, nil, e2eRouteSpec{Upstream: up, Protocol: "anthropic"})
	price := h.svc.Pricing.Resolve(model)
	if price.CacheCreation1hPricePerToken <= price.CacheCreationPricePerToken {
		t.Fatalf("test needs a model with a higher 1h cache write price: %+v", price)
	}
	if w := h.do(http.MethodPost, "/v1/messages", `{"model":"`+model+`","max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`, nil); w.Code != http.StatusOK {
		t.Fatalf("status %d", w.Code)
	}
	got := latestUsage(t, h)
	want := 1000*price.CacheCreationPricePerToken + 2000*price.CacheCreation1hPricePerToken
	if math.Abs(got.CacheCreationCost-want) > 1e-12 {
		t.Fatalf("cache creation cost = %v, want %v (5m %v / 1h %v per token)", got.CacheCreationCost, want, price.CacheCreationPricePerToken, price.CacheCreation1hPricePerToken)
	}
	if math.Abs(got.CacheCreation1hPricePerToken-price.CacheCreation1hPricePerToken) > 1e-12 || got.CacheCreation12hPricePerToken != 0 {
		t.Fatalf("1h cache price snapshot = 1h:%v 12h:%v, want 1h:%v", got.CacheCreation1hPricePerToken, got.CacheCreation12hPricePerToken, price.CacheCreation1hPricePerToken)
	}
}

// 失败的尝试不收费：按张计费的模型失败一次再成功，只记成功那次的费用，统计合计与密钥已用额度一致。
func TestE2E_FailedAttemptsNotCharged(t *testing.T) {
	bad := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"error":{"message":"busy","type":"server_error"}}`)
	})
	good := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		_, _ = io.WriteString(w, chatCompletionJSON)
	})
	h := newE2E(t, nil, e2eRouteSpec{Upstream: bad, Protocol: "openai_chat", Weight: 10}, e2eRouteSpec{Upstream: good, Protocol: "openai_chat", Weight: 1})
	if w := h.do(http.MethodPost, "/v1/chat/completions", `{"model":"gemini-2.0-flash-exp-image-generation","messages":[{"role":"user","content":"draw"}]}`, nil); w.Code != http.StatusOK {
		t.Fatalf("status %d %s", w.Code, w.Body.String())
	}
	page, err := h.svc.Usage.List(storage.GatewayUsageQuery{Page: 1, PageSize: 10})
	if err != nil || len(page.Items) != 2 {
		t.Fatalf("usage rows: %v %+v", err, page)
	}
	for _, it := range page.Items {
		if !it.Success && (it.ActualCost != 0 || it.TotalCost != 0) {
			t.Fatalf("failed attempt charged: %+v", it.GatewayUsageLog)
		}
		if it.Success && it.ActualCost <= 0 {
			t.Fatalf("successful attempt not charged: %+v", it.GatewayUsageLog)
		}
	}
	key, _ := h.svc.Keys.FindByHash(HashAPIKey(h.key))
	if math.Abs(page.SumCost-key.QuotaUsed) > 1e-12 {
		t.Fatalf("usage sum %v != key quota used %v", page.SumCost, key.QuotaUsed)
	}
}

// 流已经写给客户端后上游中途断开：按 token 记下已消耗的标准价（对账上游用），但不向密钥收费。
func TestE2E_StreamBrokenAfterCommitNotCharged(t *testing.T) {
	// Anthropic 流已带出用量，但在 message_stop 之前断开（Chat 流带了 usage 块就算讲完了，见 chatChunkFinished）
	up := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		writeSSE(w,
			"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":1000,\"output_tokens\":1}}}\n\n",
			"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"partial\"}}\n\n",
			"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":null},\"usage\":{\"output_tokens\":50}}\n\n",
		) // 没有 message_stop 就断开
	})
	h := newE2E(t, nil, e2eRouteSpec{Upstream: up, Protocol: "anthropic"})
	_ = h.do(http.MethodPost, "/v1/messages", `{"model":"claude-sonnet-4-5","stream":true,"max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`, nil)
	got := latestUsage(t, h)
	if got.Success || got.OutputTokens != 50 {
		t.Fatalf("usage = %+v", got)
	}
	if got.ActualCost != 0 || got.TotalCost <= 0 {
		t.Fatalf("broken stream cost: actual=%v total=%v", got.ActualCost, got.TotalCost)
	}
	if key, _ := h.svc.Keys.FindByHash(HashAPIKey(h.key)); key.QuotaUsed != 0 {
		t.Fatalf("key charged %v for a broken stream", key.QuotaUsed)
	}
}

// 找不到价格的模型：用量日志标记未定价、费用为 0；告警日志同一模型限频只打一次。有价格的模型不标记。
func TestE2E_UnpricedModelMarkedAndWarned(t *testing.T) {
	up := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		_, _ = io.WriteString(w, chatCompletionJSON)
	})
	h := newE2E(t, nil, e2eRouteSpec{Upstream: up, Protocol: "openai_chat"})
	var logBuf bytes.Buffer
	h.svc.Log = slog.New(slog.NewTextHandler(&logBuf, nil))

	for i := 0; i < 3; i++ {
		if w := h.do(http.MethodPost, "/v1/chat/completions", `{"model":"totally-unknown-model-x","messages":[{"role":"user","content":"hi"}]}`, nil); w.Code != http.StatusOK {
			t.Fatalf("status %d", w.Code)
		}
	}
	got := latestUsage(t, h)
	if !got.Unpriced || got.TotalCost != 0 || got.ActualCost != 0 || got.InputTokens == 0 {
		t.Fatalf("unpriced usage = %+v", got)
	}
	if n := strings.Count(logBuf.String(), "has no price"); n != 1 {
		t.Fatalf("warnings = %d, want 1 (rate limited)\n%s", n, logBuf.String())
	}
	if !strings.Contains(logBuf.String(), "model=totally-unknown-model-x") {
		t.Fatalf("warning lacks model: %s", logBuf.String())
	}

	if w := h.do(http.MethodPost, "/v1/chat/completions", `{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`, nil); w.Code != http.StatusOK {
		t.Fatalf("status %d", w.Code)
	}
	if got := latestUsage(t, h); got.Unpriced || got.TotalCost <= 0 {
		t.Fatalf("priced model usage = %+v", got)
	}
}

// Codex 每个 Responses 请求都带 image_generation 工具：没出图就按 token 计费（以前每个请求都按一张图 $0.134 收，
// 线上 2026-10-16），真的出了图才按图片计费，按出图模型计价（对齐 sub2api）。
func TestE2E_ResponsesImageToolBilledByTokensUnlessImageProduced(t *testing.T) {
	const reqBody = `{"model":"gpt-6.1-sol","stream":true,"input":"hi","tools":[{"type":"function","name":"shell"},{"type":"image_generation","output_format":"png"}]}`
	completed := func(output string) string {
		return "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"status\":\"completed\",\"output\":[" + output + "],\"usage\":{\"input_tokens\":130955,\"input_tokens_details\":{\"cached_tokens\":130816},\"output_tokens\":2753,\"output_tokens_details\":{\"reasoning_tokens\":800}}}}\n\n"
	}
	var produceImage atomic.Bool
	up := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		out := `{"type":"message","content":[{"type":"output_text","text":"done"}]}`
		if produceImage.Load() {
			out = `{"type":"image_generation_call","result":"iVBORw0KGgo","size":"1024x1024"}`
		}
		writeSSE(w, respCreated, respDelta, completed(out))
	})
	h := newE2E(t, nil, e2eRouteSpec{Upstream: up, Protocol: "openai_responses"})

	_ = h.do(http.MethodPost, "/v1/responses", reqBody, nil)
	u := latestUsage(t, h)
	// 与 sub2api 同一条记录逐项一致：139×$2 + 2753×$10 + 130816×$0.1（每百万 token）
	if u.BillingMode != "token" || u.InputTokens != 139 || u.CacheReadTokens != 130816 || u.OutputTokens != 2753 {
		t.Fatalf("没出图应按 token 计费：mode=%s in=%d cr=%d out=%d", u.BillingMode, u.InputTokens, u.CacheReadTokens, u.OutputTokens)
	}
	if diff := u.TotalCost - 0.0408896; diff > 1e-9 || diff < -1e-9 {
		t.Fatalf("total=%v, want 0.0408896（sub2api 同一请求的金额）", u.TotalCost)
	}

	produceImage.Store(true)
	_ = h.do(http.MethodPost, "/v1/responses", reqBody, nil)
	u = latestUsage(t, h)
	if u.BillingMode != "image" || u.TotalCost <= 0 {
		t.Fatalf("出了图应按图片计费：mode=%s total=%v", u.BillingMode, u.TotalCost)
	}
}

func TestParseUsage_OpenAICacheCreationTTLAndGeminiImageStream(t *testing.T) {
	// OpenAI 30m / 12h TTL 拆分
	body := []byte(`{"usage":{"input_tokens":1000,"output_tokens":50,"input_tokens_details":{"cached_tokens":100,"cache_write_tokens":300,"cache_write_tokens_details":{"ttl_30m_tokens":100,"ttl_12h_tokens":200}}}}`)
	u := ParseOpenAIUsage(body)
	if u.CacheCreationTokens != 300 || u.CacheCreation30mTokens != 100 || u.CacheCreation12hTokens != 200 {
		t.Fatalf("openai TTL split = %+v", u)
	}
	// 合计不等于总写入时不拆分
	badSum := []byte(`{"usage":{"input_tokens":1000,"output_tokens":50,"input_tokens_details":{"cache_write_tokens":300,"cache_write_tokens_details":{"ttl_30m_tokens":100,"ttl_12h_tokens":100}}}}`)
	uBad := ParseOpenAIUsage(badSum)
	if uBad.CacheCreation30mTokens != 0 || uBad.CacheCreation12hTokens != 0 {
		t.Fatalf("mismatched sum must not split: %+v", uBad)
	}

	// Gemini 非流式：candidatesTokensDetails 中 modality=IMAGE 累加进 ImageOutputTokens，InputTokens 已扣 cached
	gemBody := []byte(`{"usageMetadata":{"promptTokenCount":1000,"cachedContentTokenCount":400,"candidatesTokenCount":1300,"thoughtsTokenCount":20,"candidatesTokensDetails":[{"modality":"TEXT","tokenCount":10},{"modality":"IMAGE","tokenCount":1290}]}}`)
	gu := ParseGeminiUsage(gemBody)
	if gu.InputTokens != 600 || gu.CacheReadTokens != 400 || gu.OutputTokens != 1320 || gu.ReasoningTokens != 20 || gu.ImageOutputTokens != 1290 {
		t.Fatalf("gemini image usage = %+v", gu)
	}

	// Gemini 流式（SSE）：累计值取最新，100% 命中缓存时 InputTokens 为 0 且不重复扣减
	gemSSE := []byte("" +
		"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"a\"}]}}],\"usageMetadata\":{\"promptTokenCount\":1000,\"candidatesTokenCount\":5}}\n\n" +
		"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"b\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":1000,\"cachedContentTokenCount\":1000,\"candidatesTokenCount\":50,\"thoughtsTokenCount\":10,\"candidatesTokensDetails\":[{\"modality\":\"IMAGE\",\"tokenCount\":20}]}}\n\n")
	gsu := ParseUsage(gemSSE, true, "gemini")
	if gsu.InputTokens != 0 || gsu.CacheReadTokens != 1000 || gsu.OutputTokens != 60 || gsu.ReasoningTokens != 10 || gsu.ImageOutputTokens != 20 {
		t.Fatalf("gemini stream SSE usage = %+v", gsu)
	}

	// Gemini 逐行 data（usageBuf 形态，无 data: 前缀）
	gemLines := []byte("{\"usageMetadata\":{\"promptTokenCount\":500,\"candidatesTokenCount\":10}}\n{\"usageMetadata\":{\"promptTokenCount\":500,\"cachedContentTokenCount\":200,\"candidatesTokenCount\":30}}\n")
	glu := ParseUsage(gemLines, true, "gemini")
	if glu.InputTokens != 300 || glu.CacheReadTokens != 200 || glu.OutputTokens != 30 {
		t.Fatalf("gemini stream lines usage = %+v", glu)
	}
}

func TestE2E_ExtendedUsageLogSnapshotsAndEndpointTruncation(t *testing.T) {
	up := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"resp_1","object":"response","status":"completed","output":[],"usage":{"input_tokens":1000,"output_tokens":500,"input_tokens_details":{"cached_tokens":200,"cache_write_tokens":300,"cache_write_tokens_details":{"ttl_30m_tokens":100,"ttl_12h_tokens":200}},"output_tokens_details":{"reasoning_tokens":300}}}`)
	})
	h := newE2E(t, nil, e2eRouteSpec{Upstream: up, Protocol: "openai_responses"})
	prices := storage.NewModelPriceOverrides(openGatewayTestDB(t))
	if err := prices.Upsert(&storage.ModelPriceOverride{
		ModelName:                      "priced-ext",
		BillingMode:                    "token",
		InputPricePerToken:             1e-6,
		OutputPricePerToken:            2e-6,
		CacheReadPricePerToken:         0.2e-6,
		CacheCreationPricePerToken:     1.5e-6,
		CacheCreation12hPricePerToken:  3e-6,
		ReasoningPricePerToken:         4e-6,
		ReasoningEffortMultipliersJSON: `{"high":1.5}`,
		Enabled:                        true,
	}); err != nil {
		t.Fatal(err)
	}
	h.svc.Pricing = pricing.NewCatalog(prices)

	w := h.do(http.MethodPost, "/v1/responses", `{"model":"priced-ext","reasoning":{"effort":"high"},"input":"hi"}`, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
	u := latestUsage(t, h)
	if u.PriceSource != "override" || u.ReasoningEffort != "high" || u.ReasoningEffortMultiplier != 1.5 {
		t.Fatalf("price source / effort = %+v", u)
	}
	if u.CacheCreation30mTokens != 100 || u.CacheCreation12hTokens != 200 || u.InputTokens != 500 {
		t.Fatalf("buckets = in:%d 30m:%d 12h:%d", u.InputTokens, u.CacheCreation30mTokens, u.CacheCreation12hTokens)
	}
	if math.Abs(u.InputPricePerToken-1e-6) > 1e-12 || math.Abs(u.OutputPricePerToken-2e-6) > 1e-12 ||
		math.Abs(u.CacheReadPricePerToken-0.2e-6) > 1e-12 || math.Abs(u.CacheCreationPricePerToken-1.5e-6) > 1e-12 ||
		math.Abs(u.ReasoningPricePerToken-4e-6) > 1e-12 || math.Abs(u.CacheCreation12hPricePerToken-3e-6) > 1e-12 ||
		u.CacheCreation1hPricePerToken != 0 || u.ImageOutputPricePerToken != 0 {
		t.Fatalf("unit prices = in:%v out:%v cr:%v cc:%v reason:%v img:%v cc1h:%v cc12h:%v",
			u.InputPricePerToken, u.OutputPricePerToken, u.CacheReadPricePerToken, u.CacheCreationPricePerToken,
			u.ReasoningPricePerToken, u.ImageOutputPricePerToken, u.CacheCreation1hPricePerToken, u.CacheCreation12hPricePerToken)
	}
	// total = (500*1e-6 + (200*2e-6 + 300*4e-6) + 200*0.2e-6 + (100*1.5e-6 + 200*3e-6)) * 1.5
	wantTotal := (500*1e-6 + 200*2e-6 + 300*4e-6 + 200*0.2e-6 + 100*1.5e-6 + 200*3e-6) * 1.5
	if math.Abs(u.TotalCost-wantTotal) > 1e-12 {
		t.Fatalf("total = %v, want %v", u.TotalCost, wantTotal)
	}

	// 图片输出 token 的单价快照也落库（无图片专属价时回退输出价，有图片输出 token 时非 0）
	upImg := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"candidates":[{"content":{"role":"model","parts":[{"text":"ok"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":100,"candidatesTokenCount":300,"candidatesTokensDetails":[{"modality":"IMAGE","tokenCount":258},{"modality":"TEXT","tokenCount":42}]}}`)
	})
	hImg := newE2E(t, nil, e2eRouteSpec{Upstream: upImg, Protocol: "gemini"})
	imgPrices := storage.NewModelPriceOverrides(openGatewayTestDB(t))
	if err := imgPrices.Upsert(&storage.ModelPriceOverride{
		ModelName:           "gemini-img-snap",
		BillingMode:         "token",
		InputPricePerToken:  1e-6,
		OutputPricePerToken: 5e-6,
		Enabled:             true,
	}); err != nil {
		t.Fatal(err)
	}
	hImg.svc.Pricing = pricing.NewCatalog(imgPrices)
	if wImg := hImg.do(http.MethodPost, "/v1beta/models/gemini-img-snap:generateContent",
		`{"contents":[{"role":"user","parts":[{"text":"draw"}]}]}`,
		map[string]string{"x-goog-api-key": hImg.key}); wImg.Code != http.StatusOK {
		t.Fatalf("gemini img status=%d body=%s", wImg.Code, wImg.Body.String())
	}
	uImg := latestUsage(t, hImg)
	if uImg.ImageOutputTokens != 258 || math.Abs(uImg.ImageOutputPricePerToken-5e-6) > 1e-12 ||
		math.Abs(uImg.ImageOutputCost-258*5e-6) > 1e-12 {
		t.Fatalf("image output snapshot = tokens:%d price:%v cost:%v", uImg.ImageOutputTokens, uImg.ImageOutputPricePerToken, uImg.ImageOutputCost)
	}

	// 长 Gemini 端点截断至 <= 128 字符（usageEndpointMaxRunes=127 + 省略号）
	longModel := "gemini-2.5-flash-" + strings.Repeat("x", 130)
	upGem := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"candidates":[{"content":{"role":"model","parts":[{"text":"ok"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":5}}`)
	})
	hGem := newE2E(t, nil, e2eRouteSpec{Upstream: upGem, Protocol: "gemini"})
	wGem := hGem.do(http.MethodPost, "/v1beta/models/"+longModel+":generateContent",
		`{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`,
		map[string]string{"x-goog-api-key": hGem.key})
	if wGem.Code != http.StatusOK {
		t.Fatalf("gemini status=%d body=%s", wGem.Code, wGem.Body.String())
	}
	ug := latestUsage(t, hGem)
	if len([]rune(ug.InboundEndpoint)) > 128 || len([]rune(ug.UpstreamEndpoint)) > 128 {
		t.Fatalf("endpoint not truncated: in=%d up=%d", len([]rune(ug.InboundEndpoint)), len([]rune(ug.UpstreamEndpoint)))
	}
}

func TestRecordUsage_CollectorDeepCopyAndNilReposSafe(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rt := &Runtime{core: &core{Pricing: pricing.NewCatalog(nil)}} // Usage == nil, Keys == nil

	srcGroupID := int64(42)
	cooldown := time.Now().Add(5 * time.Minute).Truncate(time.Second)
	wantCooldown := cooldown
	firstToken := int64(123)

	var got storage.GatewayUsageLog
	var called bool
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	ctx := WithUsageCollector(context.Background(), func(snap storage.GatewayUsageLog) {
		called = true
		got = snap
		// 修改回调拿到的指针，验证与原数据完全隔离
		if snap.SourceGroupID != nil {
			*snap.SourceGroupID = 999
		}
		if snap.CooldownUntil != nil {
			*snap.CooldownUntil = snap.CooldownUntil.Add(time.Hour)
		}
		if snap.FirstTokenMS != nil {
			*snap.FirstTokenMS = 888
		}
	})
	c.Request = req.WithContext(ctx)

	rt.recordUsage(c, usageRecord{
		key:            &storage.GatewayKey{ID: 7},
		group:          &storage.GatewayGroup{ID: 3},
		route:          &storage.GatewayRoute{ID: 11, SourceGroupID: &srcGroupID, SourceGroupName: "grp"},
		requestID:      "req_collector_test",
		requestedModel: "gpt-4o",
		upstreamModel:  "gpt-4o",
		rate:           1,
		billingRate:    1,
		upstreamKind:   protocol.KindOpenAIChat,
		meta: usageRecordMeta{
			InboundEndpoint: "/v1/chat/completions",
			CooldownUntil:   &cooldown,
			Attempt:         1,
		},
		usageOutcome: usageOutcome{
			tokens:       pricing.UsageTokens{InputTokens: 100, OutputTokens: 50},
			status:       http.StatusOK,
			success:      true,
			firstTokenMS: &firstToken,
		},
	})

	if !called {
		t.Fatal("usage collector was not invoked")
	}
	if srcGroupID != 42 || firstToken != 123 || !cooldown.Equal(wantCooldown) {
		t.Fatalf("caller pointers mutated: srcGroupID=%d firstToken=%d cooldown=%v want=%v", srcGroupID, firstToken, cooldown, wantCooldown)
	}
	if got.SourceGroupID == &srcGroupID || got.CooldownUntil == &cooldown || got.FirstTokenMS == &firstToken {
		t.Fatal("collector snapshot shared pointers with caller")
	}
}

func TestE2E_UncommittedStreamFailurePreservesTokensAndZeroActualCost(t *testing.T) {
	t.Run("pre-output responses failed keeps tokens and standard cost with actual_cost=0", func(t *testing.T) {
		upA := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w,
				"event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"r1\"}}\n\n"+
					"event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"r1\",\"status\":\"failed\",\"usage\":{\"input_tokens\":200,\"output_tokens\":40},\"error\":{\"code\":\"server_is_overloaded\",\"message\":\"overloaded\"}}}\n\n")
		})
		upB := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w,
				"event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"r2\"}}\n\n"+
					"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"ok\"}\n\n"+
					"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"r2\",\"status\":\"completed\",\"usage\":{\"input_tokens\":50,\"output_tokens\":10}}}\n\n")
		})
		h := newE2E(t, func(g *storage.GatewayGroup) {
			g.RetryCount = 0
			g.FailoverEnabled = true
			g.FailoverMax = 1
		},
			e2eRouteSpec{Upstream: upA, Protocol: "openai_responses", Weight: 2},
			e2eRouteSpec{Upstream: upB, Protocol: "openai_responses", Weight: 1},
		)
		prices := storage.NewModelPriceOverrides(openGatewayTestDB(t))
		if err := prices.Upsert(&storage.ModelPriceOverride{
			ModelName:           "resp-fail-tok",
			BillingMode:         "token",
			InputPricePerToken:  1e-6,
			OutputPricePerToken: 2e-6,
			Enabled:             true,
		}); err != nil {
			t.Fatal(err)
		}
		h.svc.Pricing = pricing.NewCatalog(prices)

		w := h.do(http.MethodPost, "/v1/responses", `{"model":"resp-fail-tok","stream":true,"input":"hi"}`, nil)
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"delta":"ok"`) {
			t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
		}
		page, err := h.svc.Usage.List(storage.GatewayUsageQuery{Page: 1, PageSize: 10})
		if err != nil || len(page.Items) != 2 {
			t.Fatalf("usage items=%d err=%v", len(page.Items), err)
		}
		var failLog, okLog storage.GatewayUsageLog
		for _, it := range page.Items {
			if it.Attempt == 1 {
				failLog = it.GatewayUsageLog
			} else if it.Attempt == 2 {
				okLog = it.GatewayUsageLog
			}
		}
		if failLog.Success || failLog.InputTokens != 200 || failLog.OutputTokens != 40 {
			t.Fatalf("failed attempt tokens lost: %+v", failLog)
		}
		wantFailStd := 200*1e-6 + 40*2e-6
		if math.Abs(failLog.TotalCost-wantFailStd) > 1e-12 || failLog.ActualCost != 0 {
			t.Fatalf("failed attempt cost = total:%v actual:%v, want total:%v actual:0", failLog.TotalCost, failLog.ActualCost, wantFailStd)
		}
		if !okLog.Success || okLog.ActualCost <= 0 {
			t.Fatalf("success attempt log = %+v", okLog)
		}
	})

	t.Run("uncommitted responses EOF after held event with usage preserves tokens", func(t *testing.T) {
		upA := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w,
				"event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"r1\",\"usage\":{\"input_tokens\":150,\"output_tokens\":25}}}\n\n")
		})
		h := newE2E(t, func(g *storage.GatewayGroup) {
			g.RetryEnabled = false
		}, e2eRouteSpec{Upstream: upA, Protocol: "openai_responses", Weight: 1})
		prices := storage.NewModelPriceOverrides(openGatewayTestDB(t))
		if err := prices.Upsert(&storage.ModelPriceOverride{
			ModelName:           "resp-eof-tok",
			BillingMode:         "token",
			InputPricePerToken:  1e-6,
			OutputPricePerToken: 2e-6,
			Enabled:             true,
		}); err != nil {
			t.Fatal(err)
		}
		h.svc.Pricing = pricing.NewCatalog(prices)

		w := h.do(http.MethodPost, "/v1/responses", `{"model":"resp-eof-tok","stream":true,"input":"hi"}`, nil)
		if w.Code != http.StatusBadGateway {
			t.Fatalf("status=%d body=%s, want 502", w.Code, w.Body.String())
		}
		u := latestUsage(t, h)
		if u.Success || u.InputTokens != 150 || u.OutputTokens != 25 || u.TotalCost <= 0 || u.ActualCost != 0 {
			t.Fatalf("EOF failed attempt usage = %+v", u)
		}
	})
}
