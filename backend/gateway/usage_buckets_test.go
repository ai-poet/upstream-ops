package gateway

import (
	"testing"

	"github.com/bejix/upstream-ops/backend/gateway/pricing"
	"github.com/bejix/upstream-ops/backend/gateway/protocol"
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
