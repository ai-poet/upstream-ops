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
		{"responses to anthropic relaykit", "relaykit", ": PING\n\n", protocol.KindAnthropic, protocol.KindOpenAIResponses, true},
		{"responses to anthropic legacy", "legacy", ": PING\n\n", protocol.KindAnthropic, protocol.KindOpenAIResponses, true},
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
