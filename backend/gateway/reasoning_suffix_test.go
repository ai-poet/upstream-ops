package gateway

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"testing"

	"github.com/bejix/upstream-ops/backend/gateway/protocol"
)

func TestExtractMetaFromBodyModelSuffixWins(t *testing.T) {
	_, effort := ExtractMetaFromBody([]byte(`{"model":"gpt-5(high)","reasoning_effort":"low"}`))
	if effort != "high" {
		t.Fatalf("effort = %q, want suffix high", effort)
	}
	_, effort = ExtractMetaFromBody([]byte(`{"model":"claude-sonnet-4-6(20000)"}`))
	if effort != "high" {
		t.Fatalf("budget suffix label = %q", effort)
	}
	_, effort = ExtractMetaFromBody([]byte(`{"model":"o3-xhigh"}`))
	if effort != "xhigh" {
		t.Fatalf("trailing token derivation must still work: %q", effort)
	}
	_, effort = ExtractMetaFromBody([]byte(`{"generationConfig":{"thinkingConfig":{"thinkingLevel":"HIGH"}}}`))
	if effort != "high" {
		t.Fatalf("gemini thinkingLevel = %q, want high", effort)
	}
	_, effort = ExtractMetaFromBody([]byte(`{"generation_config":{"thinking_config":{"thinking_budget":8192}}}`))
	if effort != "medium" {
		t.Fatalf("gemini thinking_budget = %q, want medium", effort)
	}
	_, effort = ExtractMetaFromBody([]byte(`{"model":"gemini-2.5-flash(low)","generationConfig":{"thinkingConfig":{"thinkingBudget":24576}}}`))
	if effort != "low" {
		t.Fatalf("suffix must override gemini thinkingConfig: %q", effort)
	}
}

// 与转发路径相同的顺序：剥后缀 → 准备上游请求（改 model、协议转换）→ 用后缀意图覆盖推理参数。
func TestModelSuffixAppliedToUpstreamBody(t *testing.T) {
	body := []byte(`{"model":"claude-sonnet-4-6(16384)","max_tokens":32000,"reasoning_effort":"low","messages":[{"role":"user","content":"hi"}]}`)
	requested, intent := protocol.ParseReasoningSuffix(ExtractModelFromBody(body))
	if requested != "claude-sonnet-4-6" || !intent.IsSet() {
		t.Fatalf("requested=%q intent=%+v", requested, intent)
	}

	for _, engine := range []string{protocol.EngineRelayKit, protocol.EngineLegacy} {
		t.Run(engine, func(t *testing.T) {
			protocol.SetEngine(engine)
			t.Cleanup(func() { protocol.SetEngine(protocol.EngineRelayKit) })

			fwd, _, plan, err := planUpstreamRequest(
				context.Background(), body,
				protocol.KindOpenAIChat, protocol.KindAnthropic,
				requested, requested, false, "/v1/chat/completions",
			)
			if err != nil || !plan.Converted {
				t.Fatalf("plan err=%v converted=%v", err, plan != nil && plan.Converted)
			}
			fwd, err = protocol.ApplyReasoningIntentForModel(protocol.KindAnthropic, fwd, intent, requested)
			if err != nil {
				t.Fatal(err)
			}
			var m map[string]any
			if err := json.Unmarshal(fwd, &m); err != nil {
				t.Fatal(err)
			}
			if m["model"] != "claude-sonnet-4-6" {
				t.Fatalf("upstream model = %v, suffix must be stripped", m["model"])
			}
			if th, _ := m["thinking"].(map[string]any); th["type"] != "enabled" || th["budget_tokens"] != float64(16384) {
				t.Fatalf("suffix budget must override body effort: %v", m["thinking"])
			}
		})
	}
}

func TestPlanUpstreamRequest_NoneReasoningEffortDoesNotEnableAnthropicThinking(t *testing.T) {
	body := []byte(`{"model":"claude-sonnet-4-6","max_tokens":32000,"temperature":0.2,"reasoning_effort":"none","messages":[{"role":"user","content":"hi"}]}`)
	for _, engine := range []string{protocol.EngineRelayKit, protocol.EngineLegacy} {
		t.Run(engine, func(t *testing.T) {
			protocol.SetEngine(engine)
			t.Cleanup(func() { protocol.SetEngine(protocol.EngineRelayKit) })

			fwd, _, plan, err := planUpstreamRequest(
				context.Background(), body,
				protocol.KindOpenAIChat, protocol.KindAnthropic,
				"claude-sonnet-4-6", "claude-sonnet-4-6", false, "/v1/chat/completions",
			)
			if err != nil || !plan.Converted {
				t.Fatalf("plan err=%v plan=%+v", err, plan)
			}
			var m map[string]any
			if err := json.Unmarshal(fwd, &m); err != nil {
				t.Fatal(err)
			}
			if th, ok := m["thinking"].(map[string]any); ok {
				if typ, _ := th["type"].(string); typ != "disabled" {
					t.Fatalf("%s: thinking = %v, must not be enabled", engine, th)
				}
			}
			if m["temperature"] != 0.2 {
				t.Fatalf("%s: temperature = %v, want 0.2", engine, m["temperature"])
			}
		})
	}
}

func TestE2E_ReasoningSuffixStripPriorityAndGeminiURL(t *testing.T) {
	t.Run("mapping target suffix overrides client suffix", func(t *testing.T) {
		up := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"msg_1","type":"message","role":"assistant","model":"claude-opus-4-6","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":10,"output_tokens":5}}`)
		})
		h := newE2E(t, nil, e2eRouteSpec{
			Upstream: up,
			Protocol: "anthropic",
			Mapping:  `{"alias":"claude-opus-4-6(high)"}`,
		})
		w := h.do(http.MethodPost, "/v1/chat/completions",
			`{"model":"alias(low)","max_tokens":32000,"reasoning_effort":"minimal","messages":[{"role":"user","content":"hi"}]}`, nil)
		if w.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
		}
		calls := up.Calls()
		if len(calls) != 1 {
			t.Fatalf("calls=%d", len(calls))
		}
		var reqMap map[string]any
		if err := json.Unmarshal(calls[0].Body, &reqMap); err != nil {
			t.Fatal(err)
		}
		if reqMap["model"] != "claude-opus-4-6" {
			t.Fatalf("upstream model = %v, want claude-opus-4-6", reqMap["model"])
		}
		th, _ := reqMap["thinking"].(map[string]any)
		if th["type"] != "enabled" || th["budget_tokens"] != float64(24576) {
			t.Fatalf("thinking = %v, want enabled budget 24576", th)
		}
		u := latestUsage(t, h)
		if u.RequestedModel != "alias" || u.UpstreamModel != "claude-opus-4-6" || u.ReasoningEffort != "high" {
			t.Fatalf("usage = req:%q up:%q effort:%q", u.RequestedModel, u.UpstreamModel, u.ReasoningEffort)
		}
	})

	t.Run("gemini url suffix stripped and applied", func(t *testing.T) {
		up := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"candidates":[{"content":{"role":"model","parts":[{"text":"ok"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":5}}`)
		})
		h := newE2E(t, nil, e2eRouteSpec{Upstream: up, Protocol: "gemini"})
		w := h.do(http.MethodPost, "/v1beta/models/gemini-2.5-flash(8192):generateContent",
			`{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`,
			map[string]string{"x-goog-api-key": h.key})
		if w.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
		}
		calls := up.Calls()
		if len(calls) != 1 {
			t.Fatalf("calls=%d", len(calls))
		}
		if calls[0].Path != "/v1beta/models/gemini-2.5-flash:generateContent" {
			t.Fatalf("upstream path = %q", calls[0].Path)
		}
		var reqMap map[string]any
		if err := json.Unmarshal(calls[0].Body, &reqMap); err != nil {
			t.Fatal(err)
		}
		gc, _ := reqMap["generationConfig"].(map[string]any)
		tc, _ := gc["thinkingConfig"].(map[string]any)
		if tc["thinkingBudget"] != float64(8192) {
			t.Fatalf("thinkingConfig = %v, want thinkingBudget 8192", tc)
		}
		u := latestUsage(t, h)
		if u.RequestedModel != "gemini-2.5-flash" || u.UpstreamModel != "gemini-2.5-flash" || u.ReasoningEffort != "medium" {
			t.Fatalf("usage = req:%q up:%q effort:%q", u.RequestedModel, u.UpstreamModel, u.ReasoningEffort)
		}
	})
}
