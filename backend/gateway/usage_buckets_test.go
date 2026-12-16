package gateway

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/gateway/pricing"
	"github.com/bejix/upstream-ops/backend/gateway/protocol"
	"github.com/gin-gonic/gin"
)

func TestUsageBucketsForUpstream(t *testing.T) {
	cases := []struct {
		name     string
		kind     protocolKind
		in       pricing.UsageTokens
		wantIn   int
		wantRead int
	}{
		// OpenAI：输入含缓存，需扣除
		{"openai_chat", protocol.KindOpenAIChat, pricing.UsageTokens{InputTokens: 1000, CacheReadTokens: 400}, 600, 400},
		{"openai_responses", protocol.KindOpenAIResponses, pricing.UsageTokens{InputTokens: 1000, CacheReadTokens: 400}, 600, 400},
		{"openai", protocol.KindOpenAI, pricing.UsageTokens{InputTokens: 1000, CacheReadTokens: 400}, 600, 400},
		// Anthropic：input_tokens 已不含缓存，原样保留
		{"anthropic", protocol.KindAnthropic, pricing.UsageTokens{InputTokens: 600, CacheReadTokens: 400, CacheCreationTokens: 50}, 600, 400},
		// 本 fork 的 ParseGeminiUsage 已输出互斥桶（InputTokens 已扣除 cached），不再二次扣减
		{"gemini", protocol.KindGemini, pricing.UsageTokens{InputTokens: 600, CacheReadTokens: 400}, 600, 400},
		// 未知/空协议沿用 OpenAI 口径
		{"empty", "", pricing.UsageTokens{InputTokens: 1000, CacheReadTokens: 400}, 600, 400},
		{"unknown", protocolKind("auto"), pricing.UsageTokens{InputTokens: 1000, CacheReadTokens: 400}, 600, 400},
	}
	for _, tc := range cases {
		got := usageBucketsForUpstream(tc.in, tc.kind)
		if got.InputTokens != tc.wantIn || got.CacheReadTokens != tc.wantRead {
			t.Fatalf("%s: got in=%d read=%d, want in=%d read=%d", tc.name, got.InputTokens, got.CacheReadTokens, tc.wantIn, tc.wantRead)
		}
	}
}

func TestParseUsageAndBuckets_EndToEnd(t *testing.T) {
	cases := []struct {
		name         string
		kind         protocolKind
		stream       bool
		body         string
		wantIn       int
		wantOut      int
		wantRead     int
		wantCreation int
	}{
		{
			name:     "openai chat json splits cache",
			kind:     protocol.KindOpenAIChat,
			stream:   false,
			body:     `{"usage":{"prompt_tokens":1000,"completion_tokens":50,"prompt_tokens_details":{"cached_tokens":400}}}`,
			wantIn:   600,
			wantOut:  50,
			wantRead: 400,
		},
		{
			name:     "openai responses sse splits cache",
			kind:     protocol.KindOpenAIResponses,
			stream:   true,
			body:     "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":1000,\"output_tokens\":50,\"input_tokens_details\":{\"cached_tokens\":400}}}}\n\n",
			wantIn:   600,
			wantOut:  50,
			wantRead: 400,
		},
		{
			name:     "gemini json splits once in parser",
			kind:     protocol.KindGemini,
			stream:   false,
			body:     `{"usageMetadata":{"promptTokenCount":1000,"candidatesTokenCount":50,"cachedContentTokenCount":400}}`,
			wantIn:   600,
			wantOut:  50,
			wantRead: 400,
		},
		{
			name:     "gemini sse splits once in parser",
			kind:     protocol.KindGemini,
			stream:   true,
			body:     "data: {\"usageMetadata\":{\"promptTokenCount\":1000,\"candidatesTokenCount\":20,\"cachedContentTokenCount\":400}}\n\ndata: {\"usageMetadata\":{\"promptTokenCount\":1000,\"candidatesTokenCount\":50,\"cachedContentTokenCount\":400}}\n\n",
			wantIn:   600,
			wantOut:  50,
			wantRead: 400,
		},
		{
			name:         "anthropic json keeps input_tokens intact",
			kind:         protocol.KindAnthropic,
			stream:       false,
			body:         `{"usage":{"input_tokens":600,"output_tokens":50,"cache_read_input_tokens":400,"cache_creation_input_tokens":50}}`,
			wantIn:       600,
			wantOut:      50,
			wantRead:     400,
			wantCreation: 50,
		},
		{
			name:   "anthropic sse keeps input_tokens intact",
			kind:   protocol.KindAnthropic,
			stream: true,
			body: "event: message_start\n" +
				`data: {"type":"message_start","message":{"usage":{"input_tokens":600,"output_tokens":1,"cache_read_input_tokens":400,"cache_creation_input_tokens":50}}}` + "\n\n" +
				"event: message_delta\n" +
				`data: {"type":"message_delta","usage":{"output_tokens":80}}` + "\n\n",
			wantIn:       600,
			wantOut:      80,
			wantRead:     400,
			wantCreation: 50,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parsed := ParseUsage([]byte(tc.body), tc.stream, tc.kind)
			got := usageBucketsForUpstream(parsed, tc.kind)
			if got.InputTokens != tc.wantIn || got.OutputTokens != tc.wantOut ||
				got.CacheReadTokens != tc.wantRead || got.CacheCreationTokens != tc.wantCreation {
				t.Fatalf("got %+v, want in=%d out=%d read=%d creation=%d",
					got, tc.wantIn, tc.wantOut, tc.wantRead, tc.wantCreation)
			}
		})
	}
}

func runGeminiIncrementalStreamRelay(t *testing.T, sse string, usageBuf *boundedLineBuffer) streamAttemptResult {
	t.Helper()
	gin.SetMode(gin.TestMode)
	rec := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-2.5-pro:streamGenerateContent?alt=sse", nil)
	relay := &streamRelay{
		rt:     (&Service{}).runtime(),
		c:      c,
		plan:   defaultStreamPlan(protocol.KindGemini, protocol.KindGemini, "gemini-2.5-pro", false),
		start:  time.Now(),
		result: streamAttemptResult{Status: http.StatusOK, Headers: http.Header{"Content-Type": []string{"text/event-stream"}}},
	}
	if usageBuf != nil {
		relay.usageBuf = *usageBuf
	}
	return relay.relayIncremental(context.Background(), c.Request.Context(), strings.NewReader(sse))
}

func TestGeminiUsageAccumulator_StreamSplitFieldsAndTruncation(t *testing.T) {
	t.Run("split fields across frames match ParseGeminiStreamUsage", func(t *testing.T) {
		sse := "" +
			"data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"a\"}]}}],\"usageMetadata\":{\"promptTokenCount\":1000,\"thoughtsTokenCount\":20}}\n\n" +
			"data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"b\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"cachedContentTokenCount\":400,\"candidatesTokenCount\":50}}\n\n"

		want := pricing.UsageTokens{
			InputTokens:     600,
			OutputTokens:    70,
			CacheReadTokens: 400,
			ReasoningTokens: 20,
		}
		if got := ParseGeminiStreamUsage([]byte(sse)); got != want {
			t.Fatalf("ParseGeminiStreamUsage = %+v, want %+v", got, want)
		}
		res := runGeminiIncrementalStreamRelay(t, sse, nil)
		if res.Err != nil || res.StreamErr != nil || !res.Committed {
			t.Fatalf("relay err=%v streamErr=%v committed=%v", res.Err, res.StreamErr, res.Committed)
		}
		if res.Tokens != want {
			t.Fatalf("streamRelay tokens = %+v, want %+v", res.Tokens, want)
		}
	})

	t.Run("derived input becomes 0 without stale non-zero input and explicit 0 overwrites", func(t *testing.T) {
		sse := "" +
			"data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"a\"}]}}],\"usageMetadata\":{\"promptTokenCount\":1000,\"thoughtsTokenCount\":30}}\n\n" +
			"data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"b\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":1000,\"cachedContentTokenCount\":1000,\"candidatesTokenCount\":50,\"thoughtsTokenCount\":0}}\n\n"

		want := pricing.UsageTokens{
			InputTokens:     0,
			OutputTokens:    50,
			CacheReadTokens: 1000,
			ReasoningTokens: 0,
		}
		if got := ParseGeminiStreamUsage([]byte(sse)); got != want {
			t.Fatalf("ParseGeminiStreamUsage = %+v, want %+v", got, want)
		}
		res := runGeminiIncrementalStreamRelay(t, sse, nil)
		if res.Tokens != want {
			t.Fatalf("streamRelay tokens = %+v, want %+v", res.Tokens, want)
		}
	})

	t.Run("delayed thoughts and image tokens coexist with snake_case", func(t *testing.T) {
		sse := "" +
			"data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"a\"}]}}],\"usage_metadata\":{\"prompt_token_count\":800,\"tool_use_prompt_token_count\":200,\"cached_content_token_count\":300}}\n\n" +
			"data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"b\"}]}}],\"usage_metadata\":{\"candidates_token_count\":300,\"candidates_tokens_details\":[{\"modality\":\"TEXT\",\"token_count\":42},{\"modality\":\"IMAGE\",\"token_count\":258}]}}\n\n" +
			"data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"c\"}]},\"finishReason\":\"STOP\"}],\"usage_metadata\":{\"thoughts_token_count\":45}}\n\n"

		want := pricing.UsageTokens{
			InputTokens:       700, // 800 + 200 - 300
			OutputTokens:      345, // 300 + 45
			CacheReadTokens:   300,
			ReasoningTokens:   45,
			ImageOutputTokens: 258,
		}
		if got := ParseGeminiStreamUsage([]byte(sse)); got != want {
			t.Fatalf("ParseGeminiStreamUsage = %+v, want %+v", got, want)
		}
		res := runGeminiIncrementalStreamRelay(t, sse, nil)
		if res.Tokens != want {
			t.Fatalf("streamRelay tokens = %+v, want %+v", res.Tokens, want)
		}
	})

	t.Run("usageBuf overflow drops middle frame but live accumulator stays accurate", func(t *testing.T) {
		// 使用极小 headMax/tailMax 强制丢弃含 cachedContentTokenCount 的中间帧，验证不依赖 usageBuf 回填。
		var b strings.Builder
		b.WriteString("data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"head\"}]}}],\"usageMetadata\":{\"promptTokenCount\":1000,\"thoughtsTokenCount\":25}}\n\n")
		// 填充超过 headMax 让下一帧落入中间并被 tail 挤出
		pad := strings.Repeat("x", 120)
		b.WriteString(fmt.Sprintf("data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":%q}]}}]}\n\n", pad))
		b.WriteString("data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"mid\"}]}}],\"usageMetadata\":{\"cachedContentTokenCount\":1000}}\n\n")
		for i := 0; i < 6; i++ {
			b.WriteString(fmt.Sprintf("data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":%q}]}}]}\n\n", pad))
		}
		b.WriteString("data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"tail\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"candidatesTokenCount\":60}}\n\n")

		smallBuf := newBoundedLineBuffer(160, 160)
		res := runGeminiIncrementalStreamRelay(t, b.String(), smallBuf)
		if res.Err != nil || res.StreamErr != nil {
			t.Fatalf("relay err=%v streamErr=%v", res.Err, res.StreamErr)
		}
		// 若错误地回退到被截断的 usageBuf，cached=1000 已丢失，InputTokens 会被误算为 1000
		want := pricing.UsageTokens{
			InputTokens:     0,
			OutputTokens:    85, // 60 + 25
			CacheReadTokens: 1000,
			ReasoningTokens: 25,
		}
		if res.Tokens != want {
			t.Fatalf("truncated stream tokens = %+v, want %+v", res.Tokens, want)
		}
	})
}
