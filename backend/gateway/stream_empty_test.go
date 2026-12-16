package gateway

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/gateway/protocol"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

func runEmptyStreamCase(t *testing.T, engine, body string, inbound, upstream protocolKind, converted bool) (streamAttemptResult, *flushRecorder) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)

	protocol.SetEngine(engine)
	t.Cleanup(func() { protocol.SetEngine(protocol.EngineRelayKit) })
	svc := &Service{}
	rec := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	res := svc.forwardStream(
		c.Request.Context(), c, &upstreamTarget{BaseURL: srv.URL, APIKey: "k"}, "/v1/responses", http.MethodPost,
		nil, []byte(`{"model":"m","stream":true}`), inbound, upstream, "m", converted, 0,
	)
	return res, rec
}

func TestForwardStream_EmptyStreamFailsWithoutCommit(t *testing.T) {
	cases := []struct {
		name              string
		engine            string
		body              string
		inbound, upstream protocolKind
		converted         bool
	}{
		{"passthrough chat ping", "relaykit", ": PING\n\n", protocol.KindOpenAIChat, protocol.KindOpenAIChat, false},
		{"passthrough chat empty", "relaykit", "", protocol.KindOpenAIChat, protocol.KindOpenAIChat, false},
		{"passthrough event ping only", "relaykit", "event: ping\n\n", protocol.KindOpenAIChat, protocol.KindOpenAIChat, false},
		{"passthrough anthropic ping frame", "relaykit", "event: ping\ndata: {\"type\":\"ping\"}\n\n", protocol.KindAnthropic, protocol.KindAnthropic, false},
		{"passthrough anthropic ping with spaces", "relaykit", "event: ping\ndata: {\"type\": \"ping\"}\n\n", protocol.KindAnthropic, protocol.KindAnthropic, false},
		{"passthrough id and retry only", "relaykit", "id: 1\nretry: 1000\n\n", protocol.KindOpenAIChat, protocol.KindOpenAIChat, false},
		{"passthrough empty data only", "relaykit", "data:\n\ndata:   \n\n", protocol.KindOpenAIChat, protocol.KindOpenAIChat, false},
		{"passthrough done only", "relaykit", "data: [DONE]\n\n", protocol.KindOpenAIChat, protocol.KindOpenAIChat, false},
		{"passthrough mixed control and done no blankline", "relaykit", "event: ping\nid: 9\ndata: [DONE]", protocol.KindOpenAIChat, protocol.KindOpenAIChat, false},
		{"responses to anthropic relaykit", "relaykit", ": PING\n\n", protocol.KindAnthropic, protocol.KindOpenAIResponses, true},
		{"responses to anthropic legacy", "legacy", ": PING\n\n", protocol.KindAnthropic, protocol.KindOpenAIResponses, true},
		{"responses to anthropic done only", "relaykit", "event: ping\n\ndata: [DONE]\n\n", protocol.KindAnthropic, protocol.KindOpenAIResponses, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, rec := runEmptyStreamCase(t, tc.engine, tc.body, tc.inbound, tc.upstream, tc.converted)
			if res.Committed || rec.Body.Len() > 0 {
				t.Fatalf("empty stream must not commit, committed=%v body=%q", res.Committed, rec.Body.String())
			}
			if !errors.Is(res.Err, errEmptyUpstreamStream) {
				t.Fatalf("err = %v, want empty stream", res.Err)
			}
			if res.FirstTokenMS != nil {
				t.Fatalf("empty stream must not record FirstTokenMS, got %v", *res.FirstTokenMS)
			}
		})
	}
}

func TestForwardStream_JSONErrorBodyWith200FailsWithoutCommit(t *testing.T) {
	errJSON := `{"error":{"message":"quota exhausted","type":"insufficient_quota"}}`
	cases := []struct {
		name              string
		engine            string
		body              string
		inbound, upstream protocolKind
		converted         bool
	}{
		{"passthrough chat raw", "relaykit", errJSON, protocol.KindOpenAIChat, protocol.KindOpenAIChat, false},
		{"passthrough chat blankline", "relaykit", errJSON + "\n\n", protocol.KindOpenAIChat, protocol.KindOpenAIChat, false},
		{"responses to anthropic relaykit", "relaykit", errJSON, protocol.KindAnthropic, protocol.KindOpenAIResponses, true},
		{"responses to anthropic legacy", "legacy", errJSON, protocol.KindAnthropic, protocol.KindOpenAIResponses, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, rec := runEmptyStreamCase(t, tc.engine, tc.body, tc.inbound, tc.upstream, tc.converted)
			if res.Committed || rec.Body.Len() > 0 {
				t.Fatalf("200 JSON error must not commit, committed=%v body=%q", res.Committed, rec.Body.String())
			}
			if !errors.Is(res.Err, errEmptyUpstreamStream) || !strings.Contains(res.Err.Error(), "quota exhausted") {
				t.Fatalf("err = %v", res.Err)
			}
			if !strings.Contains(string(res.Body), "insufficient_quota") {
				t.Fatalf("body = %q, want upstream text kept", res.Body)
			}
		})
	}
}

func TestRelayBuffered_EmptyAndJSONErrorDoNotCommit(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cases := []struct {
		name         string
		body         string
		wantContains string
	}{
		{"ping and done only", ": PING\n\ndata: [DONE]\n\n", ""},
		{"200 json error", `{"error":{"message":"quota exhausted"}}`, "quota exhausted"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			relay := &streamRelay{
				rt:     (&Service{}).runtime(),
				c:      c,
				plan:   defaultStreamPlan(protocol.KindOpenAIChat, protocol.KindOpenAIChat, "m", false),
				start:  time.Now(),
				result: streamAttemptResult{Status: http.StatusOK, Headers: http.Header{"Content-Type": []string{"text/event-stream"}}},
			}
			res := relay.relayBuffered(strings.NewReader(tc.body))
			if res.Committed || rec.Body.Len() > 0 {
				t.Fatalf("buffered empty/error stream must not commit, committed=%v body=%q", res.Committed, rec.Body.String())
			}
			if !errors.Is(res.Err, errEmptyUpstreamStream) {
				t.Fatalf("err = %v, want errEmptyUpstreamStream", res.Err)
			}
			if res.FirstTokenMS != nil {
				t.Fatalf("buffered empty/error stream must not record FirstTokenMS, got %v", *res.FirstTokenMS)
			}
			if tc.wantContains != "" && !strings.Contains(res.Err.Error(), tc.wantContains) {
				t.Fatalf("err = %v, want substring %q", res.Err, tc.wantContains)
			}
		})
	}
}

func TestSSEBodyHasData(t *testing.T) {
	if sseBodyHasData([]byte(": PING\n\ndata: [DONE]\n\n")) {
		t.Fatal("ping and [DONE] only must count as empty")
	}
	if sseBodyHasData([]byte("event: ping\ndata: {\"type\":\"ping\"}\n\n")) {
		t.Fatal("anthropic ping event only must count as empty")
	}
	if !sseBodyHasData([]byte("event: x\ndata: {\"a\":1}\n\n")) {
		t.Fatal("data event must count")
	}
}

func TestAppendNonSSETextCaps(t *testing.T) {
	var b bytes.Buffer
	appendNonSSEText(&b, []string{": PING", "data: {}", strings.Repeat("x", maxNonSSEErrorText+100), "more"})
	if b.Len() != maxNonSSEErrorText {
		t.Fatalf("len = %d, want %d", b.Len(), maxNonSSEErrorText)
	}
}

func TestE2E_EmptyAndJSONError200StreamFailsOver(t *testing.T) {
	chatReq := `{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	goodChunk := "data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"

	for _, tc := range []struct {
		name     string
		badReply string
	}{
		{"ping only empty stream", ": PING\n\n"},
		{"200 json error body", `{"error":{"message":"quota exhausted","type":"insufficient_quota"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var first, second atomic.Int32
			upA := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
				first.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, tc.badReply)
			})
			upB := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
				second.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, goodChunk)
			})
			h := newE2E(t, nil,
				e2eRouteSpec{Upstream: upA, Protocol: "openai_chat", Weight: 2},
				e2eRouteSpec{Upstream: upB, Protocol: "openai_chat", Weight: 1})
			w := h.do(http.MethodPost, "/v1/chat/completions", chatReq, nil)
			if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"content":"ok"`) {
				t.Fatalf("status=%d body=%q", w.Code, w.Body.String())
			}
			if first.Load() == 0 || second.Load() != 1 {
				t.Fatalf("calls a=%d b=%d, want failover to b", first.Load(), second.Load())
			}
		})
	}
}

func TestSSEEventHasDataPayload(t *testing.T) {
	for _, empty := range [][]string{
		nil,
		{": PING"},
		{"event: ping"},
		{"event: ping", `data: {"type":"ping"}`},
		{`data: {"type": "ping"}`},
		{"id: 1", "retry: 3000"},
		{"data:"},
		{"data:   "},
		{"data: [DONE]"},
		{"event: ping", "data: [DONE]"},
		{`{"error":{"message":"quota"}}`},
	} {
		if sseEventHasDataPayload(empty) {
			t.Fatalf("expected false for %v", empty)
		}
	}
	for _, valid := range [][]string{
		{`data: {"x":1}`},
		{"event: message_start", `data: {"type":"message_start"}`},
		{"data:", `data: {"x":1}`},
	} {
		if !sseEventHasDataPayload(valid) {
			t.Fatalf("expected true for %v", valid)
		}
	}
}

func TestE2E_PreOutputErrorAtEOFWithoutTrailingBlankLineFailsOver(t *testing.T) {
	t.Run("anthropic pre-output error at EOF", func(t *testing.T) {
		var aCalls, bCalls atomic.Int32
		upA := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			aCalls.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			// 故意不带尾部空行，靠 EOF 触发 pending 事件处理
			_, _ = io.WriteString(w, "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"overloaded\"}}")
		})
		upB := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			bCalls.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w,
				"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m1\",\"usage\":{\"input_tokens\":5,\"output_tokens\":0}}}\n\n"+
					"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n"+
					"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":2}}\n\n"+
					"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
		})
		h := newE2E(t, nil,
			e2eRouteSpec{Upstream: upA, Protocol: "anthropic", Weight: 2},
			e2eRouteSpec{Upstream: upB, Protocol: "anthropic", Weight: 1})
		w := h.do(http.MethodPost, "/v1/messages",
			`{"model":"claude-sonnet-4-5","max_tokens":128,"stream":true,"messages":[{"role":"user","content":"hi"}]}`, nil)
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"text":"ok"`) {
			t.Fatalf("status=%d body=%q", w.Code, w.Body.String())
		}
		if aCalls.Load() == 0 || bCalls.Load() != 1 {
			t.Fatalf("calls a=%d b=%d, want failover to b", aCalls.Load(), bCalls.Load())
		}
	})

	t.Run("responses pre-output failed at EOF after held created", func(t *testing.T) {
		var aCalls, bCalls atomic.Int32
		upA := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			aCalls.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"r1\"}}\n\n")
			// EOF 前无空行
			_, _ = io.WriteString(w, "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"code\":\"server_is_overloaded\",\"message\":\"Our servers are currently overloaded\"}}}")
		})
		upB := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			bCalls.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w,
				"event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"r2\"}}\n\n"+
					"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"ok\"}\n\n"+
					"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"r2\",\"status\":\"completed\",\"usage\":{\"input_tokens\":4,\"output_tokens\":2}}}\n\n")
		})
		h := newE2E(t, nil,
			e2eRouteSpec{Upstream: upA, Protocol: "openai_responses", Weight: 2},
			e2eRouteSpec{Upstream: upB, Protocol: "openai_responses", Weight: 1})
		w := h.do(http.MethodPost, "/v1/responses",
			`{"model":"gpt-5","stream":true,"input":"hi"}`, nil)
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"delta":"ok"`) {
			t.Fatalf("status=%d body=%q", w.Code, w.Body.String())
		}
		if aCalls.Load() == 0 || bCalls.Load() != 1 {
			t.Fatalf("calls a=%d b=%d, want failover to b", aCalls.Load(), bCalls.Load())
		}
	})
}

func TestEmptyStreamJSONErrorStatus(t *testing.T) {
	cases := []struct {
		name   string
		body   string
		want   int
		wantOK bool
	}{
		{"explicit status_code", `{"error":{"status_code":503,"message":"down"}}`, 503, true},
		{"explicit numeric status", `{"error":{"status":429,"message":"slow down"}}`, 429, true},
		{"openai insufficient_quota", `{"error":{"message":"quota exhausted","type":"insufficient_quota"}}`, 429, true},
		{"openai rate_limit", `{"error":{"message":"too many","code":"rate_limit_exceeded"}}`, 429, true},
		{"openai auth", `{"error":{"message":"bad key","type":"authentication_error"}}`, 401, true},
		{"openai permission", `{"error":{"message":"denied","type":"permission_error"}}`, 403, true},
		{"openai invalid_request", `{"error":{"message":"bad param","type":"invalid_request_error"}}`, 400, true},
		{"openai not_found", `{"error":{"message":"missing","type":"not_found_error"}}`, 404, true},
		{"anthropic overloaded", `{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}`, 529, true},
		{"gemini resource_exhausted", `{"error":{"code":429,"message":"quota","status":"RESOURCE_EXHAUSTED"}}`, 429, true},
		{"gemini array unauthenticated", `[{"error":{"message":"bad key","status":"UNAUTHENTICATED"}}]`, 401, true},
		{"unknown error defaults 502", `{"error":{"message":"mystery","type":"server_mystery"}}`, 502, true},
		{"truncated >2048B json insufficient_quota", `{"error":{"type":"insufficient_quota","message":"` + strings.Repeat("x", maxNonSSEErrorText), 429, true},
		{"truncated >2048B anthropic overloaded", `{"type":"error","error":{"type":"overloaded_error","message":"` + strings.Repeat("y", maxNonSSEErrorText), 529, true},
		{"truncated >2048B gemini numeric 429", `{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"` + strings.Repeat("z", maxNonSSEErrorText), 429, true},
		{"truncated >2048B non-error json", `{"ok":true,"data":"` + strings.Repeat("a", maxNonSSEErrorText), 0, false},
		{"non-error json", `{"ok":true}`, 0, false},
		{"plain text", `service unavailable`, 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := emptyStreamJSONErrorStatus([]byte(tc.body))
			if ok != tc.wantOK || got != tc.want {
				t.Fatalf("got (%d, %v), want (%d, %v)", got, ok, tc.want, tc.wantOK)
			}
		})
	}
}

func TestE2E_EmptyStreamJSONErrorClassificationAndSanitization(t *testing.T) {
	chatReq := `{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	goodChunk := "data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"

	t.Run("insufficient_quota classifies as account_balance 429 and switches route without transport retry", func(t *testing.T) {
		var aCalls, bCalls atomic.Int32
		upA := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			aCalls.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("x-goog-api-key", "secret-key-should-redact")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"error":{"message":"quota exhausted","type":"insufficient_quota","raw_secret":"sk-leak"}}`)
		})
		upB := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			bCalls.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, goodChunk)
		})
		h := newE2E(t, func(g *storage.GatewayGroup) {
			g.RetryCount = 2
			g.FailoverEnabled = true
			g.FailoverMax = 2
		},
			e2eRouteSpec{Upstream: upA, Protocol: "openai_chat", Weight: 2},
			e2eRouteSpec{Upstream: upB, Protocol: "openai_chat", Weight: 1},
		)
		w := h.do(http.MethodPost, "/v1/chat/completions", chatReq, nil)
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"content":"ok"`) {
			t.Fatalf("status=%d body=%q", w.Code, w.Body.String())
		}
		// account_balance 直接换路由，不应在 route A 上按 transport 重试多次
		if aCalls.Load() != 1 || bCalls.Load() != 1 {
			t.Fatalf("calls a=%d b=%d, want 1/1 (immediate switch, no transport retry)", aCalls.Load(), bCalls.Load())
		}
		page, err := h.svc.Usage.List(storage.GatewayUsageQuery{Page: 1, PageSize: 10})
		if err != nil || len(page.Items) != 2 {
			t.Fatalf("usage items=%d err=%v", len(page.Items), err)
		}
		// 找到失败的 attempt 1
		var failLog storage.GatewayUsageLog
		for _, it := range page.Items {
			if it.Attempt == 1 {
				failLog = it.GatewayUsageLog
			}
		}
		if failLog.StatusCode != http.StatusTooManyRequests || failLog.ErrorType != "http" || failLog.FailoverReason != accountFailureReasonBalance {
			t.Fatalf("attempt 1 log = status:%d type:%q reason:%q msg:%q", failLog.StatusCode, failLog.ErrorType, failLog.FailoverReason, failLog.ErrorMessage)
		}
		if strings.Contains(failLog.ErrorDetail, "sk-leak") || strings.Contains(failLog.ErrorDetail, "secret-key-should-redact") ||
			strings.Contains(failLog.ErrorMessage, "sk-leak") {
			t.Fatalf("sensitive data leaked into usage log: msg=%q detail=%q", failLog.ErrorMessage, failLog.ErrorDetail)
		}
	})

	t.Run("invalid_request_error stops immediately with 400 and sanitized body", func(t *testing.T) {
		var aCalls, bCalls atomic.Int32
		upA := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			aCalls.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"error":{"message":"invalid temperature","type":"invalid_request_error","debug_header":"Bearer sk-secret"}}`)
		})
		upB := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			bCalls.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, goodChunk)
		})
		h := newE2E(t, func(g *storage.GatewayGroup) {
			g.RetryCount = 2
			g.FailoverEnabled = true
			g.FailoverOn4xx = false
		},
			e2eRouteSpec{Upstream: upA, Protocol: "openai_chat", Weight: 2},
			e2eRouteSpec{Upstream: upB, Protocol: "openai_chat", Weight: 1},
		)
		w := h.do(http.MethodPost, "/v1/chat/completions", chatReq, nil)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("status=%d body=%q, want 400", w.Code, w.Body.String())
		}
		if aCalls.Load() != 1 || bCalls.Load() != 0 {
			t.Fatalf("calls a=%d b=%d, want 1/0 (failStop on 400)", aCalls.Load(), bCalls.Load())
		}
		if !strings.Contains(w.Body.String(), "invalid temperature") || strings.Contains(w.Body.String(), "sk-secret") {
			t.Fatalf("client body = %q", w.Body.String())
		}
	})

	t.Run("message secrets redacted in client body and usage error detail/body", func(t *testing.T) {
		secretMsg := "auth failed: Authorization: Bearer top-secret-jwt, Bearer x, key sk-secret12345, nap_token9999, https://alice:hunter2@proxy.internal/v1?api_key=k1&key=k2&token=t3, x-goog-api-key: AIzaSySecretKey99"
		upA := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"error":{"type":"invalid_request_error","message":"`+secretMsg+`"}}`)
		})
		h := newE2E(t, func(g *storage.GatewayGroup) {
			g.RetryEnabled = false
			g.FailoverOn4xx = false
		}, e2eRouteSpec{Upstream: upA, Protocol: "openai_chat", Weight: 1})
		w := h.do(http.MethodPost, "/v1/chat/completions", chatReq, nil)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("status=%d body=%q, want 400", w.Code, w.Body.String())
		}
		clientBody := w.Body.String()
		if !strings.Contains(clientBody, "auth failed") {
			t.Fatalf("readable error context lost: %q", clientBody)
		}
		page, err := h.svc.Usage.List(storage.GatewayUsageQuery{Page: 1, PageSize: 10})
		if err != nil || len(page.Items) != 1 {
			t.Fatalf("usage items=%d err=%v", len(page.Items), err)
		}
		u := page.Items[0].GatewayUsageLog
		for _, secret := range []string{"top-secret-jwt", "Bearer x", "sk-secret12345", "nap_token9999", "alice:hunter2", "api_key=k1", "key=k2", "token=t3", "AIzaSySecretKey99"} {
			if strings.Contains(clientBody, secret) {
				t.Fatalf("secret %q leaked in client body: %q", secret, clientBody)
			}
			if strings.Contains(u.ErrorMessage, secret) || strings.Contains(u.ErrorDetail, secret) || strings.Contains(u.UpstreamErrorBody, secret) {
				t.Fatalf("secret %q leaked in usage log: msg=%q detail=%q body=%q", secret, u.ErrorMessage, u.ErrorDetail, u.UpstreamErrorBody)
			}
		}
	})

	t.Run("oversized >2048B JSON error classified and never echoes raw truncated text", func(t *testing.T) {
		padding := strings.Repeat("PADDING_SEGMENT_", 200)
		oversized := `{"error":{"type":"invalid_request_error","message":"prompt rejected for sk-secret999 ` + padding + `"}}`
		upA := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, oversized)
		})
		h := newE2E(t, func(g *storage.GatewayGroup) {
			g.RetryEnabled = false
			g.FailoverOn4xx = false
		}, e2eRouteSpec{Upstream: upA, Protocol: "openai_chat", Weight: 1})
		w := h.do(http.MethodPost, "/v1/chat/completions", chatReq, nil)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("status=%d body=%q, want 400", w.Code, w.Body.String())
		}
		_, msg, _ := extractUpstreamError(w.Body.Bytes())
		if !strings.Contains(msg, "prompt rejected") || strings.Contains(msg, "sk-secret999") {
			t.Fatalf("sanitized message = %q", msg)
		}
		if len(msg) > maxSafeEmptyStreamErrorBytes {
			t.Fatalf("message len=%d exceeds %d", len(msg), maxSafeEmptyStreamErrorBytes)
		}
		if len(w.Body.Bytes()) > 1024 {
			t.Fatalf("oversized raw body echoed to client: len=%d", len(w.Body.Bytes()))
		}
	})

	t.Run("oversized non-JSON non-SSE text does not leak raw body to client", func(t *testing.T) {
		rawHTML := "<html>502 upstream proxy error Authorization: Bearer leak-tok sk-leak999 " + strings.Repeat("Z", 3000) + "</html>"
		upA := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, rawHTML)
		})
		h := newE2E(t, func(g *storage.GatewayGroup) {
			g.RetryEnabled = false
		}, e2eRouteSpec{Upstream: upA, Protocol: "openai_chat", Weight: 1})
		w := h.do(http.MethodPost, "/v1/chat/completions", chatReq, nil)
		if w.Code != http.StatusBadGateway {
			t.Fatalf("status=%d body=%q, want 502", w.Code, w.Body.String())
		}
		clientBody := w.Body.String()
		for _, forbidden := range []string{"<html>", "leak-tok", "sk-leak999", "ZZZZZZ"} {
			if strings.Contains(clientBody, forbidden) {
				t.Fatalf("raw fragment %q leaked to client: %q", forbidden, clientBody)
			}
		}
		page, err := h.svc.Usage.List(storage.GatewayUsageQuery{Page: 1, PageSize: 10})
		if err != nil || len(page.Items) != 1 {
			t.Fatalf("usage items=%d err=%v", len(page.Items), err)
		}
		u := page.Items[0].GatewayUsageLog
		for _, secret := range []string{"leak-tok", "sk-leak999"} {
			if strings.Contains(u.ErrorDetail, secret) || strings.Contains(u.UpstreamErrorBody, secret) {
				t.Fatalf("secret %q leaked in usage log: detail=%q body=%q", secret, u.ErrorDetail, u.UpstreamErrorBody)
			}
		}
	})

	t.Run("anthropic ping-only stream does not commit and fails over", func(t *testing.T) {
		var aCalls, bCalls atomic.Int32
		upA := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			aCalls.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "event: ping\ndata: {\"type\":\"ping\"}\n\n")
		})
		upB := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			bCalls.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w,
				"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m1\",\"usage\":{\"input_tokens\":5,\"output_tokens\":0}}}\n\n"+
					"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n"+
					"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":2}}\n\n"+
					"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
		})
		h := newE2E(t, nil,
			e2eRouteSpec{Upstream: upA, Protocol: "anthropic", Weight: 2},
			e2eRouteSpec{Upstream: upB, Protocol: "anthropic", Weight: 1})
		w := h.do(http.MethodPost, "/v1/messages",
			`{"model":"claude-sonnet-4-5","max_tokens":128,"stream":true,"messages":[{"role":"user","content":"hi"}]}`, nil)
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"text":"ok"`) {
			t.Fatalf("status=%d body=%q", w.Code, w.Body.String())
		}
		if aCalls.Load() == 0 || bCalls.Load() != 1 {
			t.Fatalf("calls a=%d b=%d, want failover from ping-only route A to B", aCalls.Load(), bCalls.Load())
		}
	})
}
