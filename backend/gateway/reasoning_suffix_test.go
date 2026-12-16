package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bejix/upstream-ops/backend/gateway/pricing"
	"github.com/bejix/upstream-ops/backend/gateway/protocol"
	"github.com/bejix/upstream-ops/backend/storage"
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

func TestE2E_DualEngineReasoningParity(t *testing.T) {
	anthropicReply := `{"id":"msg_1","type":"message","role":"assistant","model":"claude-sonnet-4-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":10,"output_tokens":5}}`
	chatReply := `{"id":"c1","object":"chat.completion","model":"gpt-5","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":5}}`
	responsesReply := `{"id":"resp_1","object":"response","status":"completed","model":"gpt-5","output":[{"type":"message","id":"m1","role":"assistant","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":10,"output_tokens":5}}`
	geminiReply := `{"candidates":[{"content":{"role":"model","parts":[{"text":"ok"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":5}}`

	sendAndCapture := func(t *testing.T, engine, upProto, path, body, reply string) map[string]any {
		t.Helper()
		protocol.SetEngine(engine)
		t.Cleanup(func() { protocol.SetEngine(protocol.EngineRelayKit) })
		up := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, b []byte) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, reply)
		})
		h := newE2E(t, nil, e2eRouteSpec{Upstream: up, Protocol: upProto})
		w := h.do(http.MethodPost, path, body, nil)
		if w.Code != http.StatusOK {
			t.Fatalf("%s status=%d body=%s", engine, w.Code, w.Body.String())
		}
		calls := up.Calls()
		if len(calls) != 1 {
			t.Fatalf("%s calls=%d", engine, len(calls))
		}
		var reqMap map[string]any
		if err := json.Unmarshal(calls[0].Body, &reqMap); err != nil {
			t.Fatalf("%s unmarshal upstream body: %v (%s)", engine, err, calls[0].Body)
		}
		return reqMap
	}

	t.Run("chat to anthropic parity across levels and constraints", func(t *testing.T) {
		cases := []struct {
			name         string
			body         string
			wantType     string  // "" means thinking absent
			wantBudget   float64 // 0 when not enabled
			wantKeepTemp bool
		}{
			{
				name:       "high clamped to 9999 under max_tokens 10000",
				body:       `{"model":"claude-sonnet-4-5","max_tokens":10000,"temperature":0.2,"reasoning_effort":"high","messages":[{"role":"user","content":"hi"}]}`,
				wantType:   "enabled",
				wantBudget: 9999,
			},
			{
				name:       "medium",
				body:       `{"model":"claude-sonnet-4-5","max_tokens":32000,"reasoning_effort":"medium","messages":[{"role":"user","content":"hi"}]}`,
				wantType:   "enabled",
				wantBudget: 8192,
			},
			{
				name:       "low",
				body:       `{"model":"claude-sonnet-4-5","max_tokens":32000,"reasoning_effort":"low","messages":[{"role":"user","content":"hi"}]}`,
				wantType:   "enabled",
				wantBudget: 1024,
			},
			{
				name:         "low tight max_tokens 1024 disables thinking and keeps temp",
				body:         `{"model":"claude-sonnet-4-5","max_tokens":1024,"temperature":0.2,"reasoning_effort":"low","messages":[{"role":"user","content":"hi"}]}`,
				wantType:     "",
				wantKeepTemp: true,
			},
			{
				name:         "none disables thinking and keeps temp",
				body:         `{"model":"claude-sonnet-4-5","max_tokens":32000,"temperature":0.2,"reasoning_effort":"none","messages":[{"role":"user","content":"hi"}]}`,
				wantType:     "disabled",
				wantKeepTemp: true,
			},
			{
				name:       "minimal raised to min budget 1024",
				body:       `{"model":"claude-sonnet-4-5","max_tokens":32000,"reasoning_effort":"minimal","messages":[{"role":"user","content":"hi"}]}`,
				wantType:   "enabled",
				wantBudget: 1024,
			},
			{
				name:         "suffix none overrides body high and preserves sampling",
				body:         `{"model":"claude-sonnet-4-5(none)","max_tokens":32000,"temperature":0.2,"reasoning_effort":"high","messages":[{"role":"user","content":"hi"}]}`,
				wantType:     "disabled",
				wantKeepTemp: true,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				for _, engine := range []string{protocol.EngineLegacy, protocol.EngineRelayKit} {
					m := sendAndCapture(t, engine, "anthropic", "/v1/chat/completions", tc.body, anthropicReply)
					th, has := m["thinking"].(map[string]any)
					if tc.wantType == "" {
						if has {
							t.Fatalf("%s: thinking=%v, want absent", engine, th)
						}
					} else {
						if !has || th["type"] != tc.wantType {
							t.Fatalf("%s: thinking=%v, want type=%q", engine, th, tc.wantType)
						}
						if tc.wantBudget > 0 && th["budget_tokens"] != tc.wantBudget {
							t.Fatalf("%s: budget=%v, want %v", engine, th["budget_tokens"], tc.wantBudget)
						}
					}
					if tc.wantKeepTemp {
						if m["temperature"] != 0.2 {
							t.Fatalf("%s: temperature=%v, want 0.2", engine, m["temperature"])
						}
					} else if tc.wantType == "enabled" {
						if _, ok := m["temperature"]; ok {
							t.Fatalf("%s: temperature must be dropped when thinking enabled: %v", engine, m)
						}
					}
				}
			})
		}
	})

	t.Run("responses to anthropic parity", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			body       string
			wantType   string
			wantBudget float64
		}{
			{"high max_output_tokens 10000", `{"model":"claude-sonnet-4-5","max_output_tokens":10000,"reasoning":{"effort":"high"},"input":"hi"}`, "enabled", 9999},
			{"low max_output_tokens 1024", `{"model":"claude-sonnet-4-5","max_output_tokens":1024,"temperature":0.3,"reasoning":{"effort":"low"},"input":"hi"}`, "", 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				for _, engine := range []string{protocol.EngineLegacy, protocol.EngineRelayKit} {
					m := sendAndCapture(t, engine, "anthropic", "/v1/responses", tc.body, anthropicReply)
					th, has := m["thinking"].(map[string]any)
					if tc.wantType == "" {
						if has {
							t.Fatalf("%s: thinking=%v, want absent", engine, th)
						}
						if m["temperature"] != 0.3 {
							t.Fatalf("%s: temperature=%v, want 0.3", engine, m["temperature"])
						}
					} else if !has || th["type"] != tc.wantType || th["budget_tokens"] != tc.wantBudget {
						t.Fatalf("%s: thinking=%v, want type=%s budget=%v", engine, th, tc.wantType, tc.wantBudget)
					}
				}
			})
		}
	})

	t.Run("anthropic to openai chat and responses parity", func(t *testing.T) {
		cases := []struct {
			name       string
			body       string
			wantEffort string
		}{
			{"enabled budget 16384", `{"model":"gpt-5","max_tokens":32000,"thinking":{"type":"enabled","budget_tokens":16384},"messages":[{"role":"user","content":"hi"}]}`, "high"},
			{"adaptive default", `{"model":"gpt-5","max_tokens":32000,"thinking":{"type":"adaptive"},"messages":[{"role":"user","content":"hi"}]}`, "high"},
			{"output_config max -> xhigh", `{"model":"gpt-5","max_tokens":32000,"thinking":{"type":"adaptive"},"output_config":{"effort":"max"},"messages":[{"role":"user","content":"hi"}]}`, "xhigh"},
			{"disabled -> none", `{"model":"gpt-5","max_tokens":32000,"thinking":{"type":"disabled"},"messages":[{"role":"user","content":"hi"}]}`, "none"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				for _, engine := range []string{protocol.EngineLegacy, protocol.EngineRelayKit} {
					mChat := sendAndCapture(t, engine, "openai_chat", "/v1/messages", tc.body, chatReply)
					if mChat["reasoning_effort"] != tc.wantEffort {
						t.Fatalf("%s chat: reasoning_effort=%v, want %q", engine, mChat["reasoning_effort"], tc.wantEffort)
					}
					mResp := sendAndCapture(t, engine, "openai_responses", "/v1/messages", tc.body, responsesReply)
					r, _ := mResp["reasoning"].(map[string]any)
					if r == nil || r["effort"] != tc.wantEffort {
						t.Fatalf("%s responses: reasoning=%v, want effort=%q", engine, r, tc.wantEffort)
					}
				}
			})
		}
	})

	t.Run("anthropic to gemini", func(t *testing.T) {
		m := sendAndCapture(t, protocol.EngineRelayKit, "gemini", "/v1/messages",
			`{"model":"gemini-2.5-flash","max_tokens":32000,"thinking":{"type":"enabled","budget_tokens":16384},"messages":[{"role":"user","content":"hi"}]}`,
			geminiReply)
		gc, _ := m["generationConfig"].(map[string]any)
		tc, _ := gc["thinkingConfig"].(map[string]any)
		if tc == nil || tc["thinkingBudget"] != float64(16384) {
			t.Fatalf("anthropic->gemini thinkingConfig=%v, want budget 16384", tc)
		}
	})

	t.Run("same-protocol native anthropic adaptive not rewritten", func(t *testing.T) {
		m := sendAndCapture(t, protocol.EngineRelayKit, "anthropic", "/v1/messages",
			`{"model":"claude-opus-4-6","max_tokens":4096,"thinking":{"type":"adaptive"},"output_config":{"effort":"max"},"messages":[{"role":"user","content":"hi"}]}`,
			anthropicReply)
		th, _ := m["thinking"].(map[string]any)
		oc, _ := m["output_config"].(map[string]any)
		if th == nil || th["type"] != "adaptive" || oc == nil || oc["effort"] != "max" {
			t.Fatalf("native anthropic body must stay intact: thinking=%v output_config=%v", th, oc)
		}
	})
}

func TestE2E_EffectiveReasoningBillingMultiplier(t *testing.T) {
	chatReply := `{"id":"c1","object":"chat.completion","model":"priced-eff","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1000,"completion_tokens":500}}`
	anthropicReply := `{"id":"msg_1","type":"message","role":"assistant","model":"priced-eff","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1000,"output_tokens":500}}`

	cases := []struct {
		name       string
		inPath     string
		upProto    string
		reqBody    string
		reply      string
		wantEffort string
		wantMult   float64
	}{
		{
			name:       "openai none keeps none",
			inPath:     "/v1/chat/completions",
			upProto:    "openai_chat",
			reqBody:    `{"model":"priced-eff","reasoning_effort":"none","messages":[{"role":"user","content":"hi"}]}`,
			reply:      chatReply,
			wantEffort: "none",
			wantMult:   0.8,
		},
		{
			name:       "openai minimal keeps minimal",
			inPath:     "/v1/chat/completions",
			upProto:    "openai_chat",
			reqBody:    `{"model":"priced-eff","reasoning_effort":"minimal","messages":[{"role":"user","content":"hi"}]}`,
			reply:      chatReply,
			wantEffort: "minimal",
			wantMult:   0.9,
		},
		{
			name:       "openai max maps to effective xhigh",
			inPath:     "/v1/chat/completions",
			upProto:    "openai_chat",
			reqBody:    `{"model":"priced-eff","reasoning_effort":"max","messages":[{"role":"user","content":"hi"}]}`,
			reply:      chatReply,
			wantEffort: "xhigh",
			wantMult:   2.0,
		},
		{
			name:       "anthropic budget 16384 maps to high",
			inPath:     "/v1/messages",
			upProto:    "anthropic",
			reqBody:    `{"model":"priced-eff","max_tokens":32000,"thinking":{"type":"enabled","budget_tokens":16384},"messages":[{"role":"user","content":"hi"}]}`,
			reply:      anthropicReply,
			wantEffort: "high",
			wantMult:   1.5,
		},
		{
			name:       "anthropic tight max_tokens 1024 disables thinking -> empty effort mult 1",
			inPath:     "/v1/chat/completions",
			upProto:    "anthropic",
			reqBody:    `{"model":"priced-eff","max_tokens":1024,"reasoning_effort":"high","messages":[{"role":"user","content":"hi"}]}`,
			reply:      anthropicReply,
			wantEffort: "",
			wantMult:   1.0,
		},
		{
			name:       "suffix none overrides body high",
			inPath:     "/v1/chat/completions",
			upProto:    "openai_chat",
			reqBody:    `{"model":"priced-eff(none)","reasoning_effort":"high","messages":[{"role":"user","content":"hi"}]}`,
			reply:      chatReply,
			wantEffort: "none",
			wantMult:   0.8,
		},
		{
			name:       "suffix minimal on openai",
			inPath:     "/v1/chat/completions",
			upProto:    "openai_chat",
			reqBody:    `{"model":"priced-eff(minimal)","messages":[{"role":"user","content":"hi"}]}`,
			reply:      chatReply,
			wantEffort: "minimal",
			wantMult:   0.9,
		},
		{
			name:       "suffix minimal on anthropic raises to min 1024 -> effective low",
			inPath:     "/v1/messages",
			upProto:    "anthropic",
			reqBody:    `{"model":"priced-eff(minimal)","max_tokens":32000,"messages":[{"role":"user","content":"hi"}]}`,
			reply:      anthropicReply,
			wantEffort: "low",
			wantMult:   1.1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			up := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, b []byte) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, tc.reply)
			})
			h := newE2E(t, nil, e2eRouteSpec{Upstream: up, Protocol: tc.upProto})
			prices := storage.NewModelPriceOverrides(openGatewayTestDB(t))
			if err := prices.Upsert(&storage.ModelPriceOverride{
				ModelName:                      "priced-eff",
				BillingMode:                    "token",
				InputPricePerToken:             1e-6,
				OutputPricePerToken:            2e-6,
				ReasoningEffortMultipliersJSON: `{"none":0.8,"minimal":0.9,"low":1.1,"high":1.5,"xhigh":2.0}`,
				Enabled:                        true,
			}); err != nil {
				t.Fatal(err)
			}
			h.svc.Pricing = pricing.NewCatalog(prices)

			w := h.do(http.MethodPost, tc.inPath, tc.reqBody, nil)
			if w.Code != http.StatusOK {
				t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
			}
			u := latestUsage(t, h)
			if u.ReasoningEffort != tc.wantEffort || math.Abs(u.ReasoningEffortMultiplier-tc.wantMult) > 1e-9 {
				t.Fatalf("effort=%q mult=%v, want effort=%q mult=%v", u.ReasoningEffort, u.ReasoningEffortMultiplier, tc.wantEffort, tc.wantMult)
			}
			wantCost := (1000*1e-6 + 500*2e-6) * tc.wantMult
			if math.Abs(u.TotalCost-wantCost) > 1e-12 {
				t.Fatalf("totalCost=%v, want %v", u.TotalCost, wantCost)
			}
		})
	}
}

func TestMultiLayerMappingSuffixAndCountTokensAndMultipart(t *testing.T) {
	t.Run("ResolveModelWithIntent strips suffix at every layer", func(t *testing.T) {
		up, chain, intent := ResolveModelWithIntent(
			"A(low)",
			map[string]string{"A": "B(high)"},
			map[string]string{"B": "C"},
		)
		if up != "C" || chain != "A(low)->B(high)->C" || intent != (protocol.ReasoningIntent{Mode: protocol.ReasoningLevel, Level: "high"}) {
			t.Fatalf("got up=%q chain=%q intent=%+v", up, chain, intent)
		}
		// 后层后缀覆盖前层
		up2, chain2, intent2 := ResolveModelWithIntent(
			"A",
			map[string]string{"A": "B(high)"},
			map[string]string{"B": "C(1024)"},
		)
		if up2 != "C" || chain2 != "A->B(high)->C(1024)" || intent2 != (protocol.ReasoningIntent{Mode: protocol.ReasoningBudget, Budget: 1024}) {
			t.Fatalf("got up=%q chain=%q intent=%+v", up2, chain2, intent2)
		}
	})

	t.Run("E2E multi-layer route+group mapping strips suffix and keeps chain", func(t *testing.T) {
		up := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"msg_1","type":"message","role":"assistant","model":"claude-sonnet-4-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":10,"output_tokens":5}}`)
		})
		h := newE2E(t, func(g *storage.GatewayGroup) {
			g.ModelMappingJSON = `{"B":"claude-sonnet-4-5"}`
		}, e2eRouteSpec{
			Upstream: up,
			Protocol: "anthropic",
			Mapping:  `{"A":"B(high)"}`,
		})
		w := h.do(http.MethodPost, "/v1/chat/completions",
			`{"model":"A(low)","max_tokens":32000,"messages":[{"role":"user","content":"hi"}]}`, nil)
		if w.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
		}
		calls := up.Calls()
		var reqMap map[string]any
		_ = json.Unmarshal(calls[0].Body, &reqMap)
		if reqMap["model"] != "claude-sonnet-4-5" {
			t.Fatalf("upstream model=%v, want claude-sonnet-4-5", reqMap["model"])
		}
		if th, _ := reqMap["thinking"].(map[string]any); th == nil || th["budget_tokens"] != float64(24576) {
			t.Fatalf("thinking=%v, want high 24576", th)
		}
		u := latestUsage(t, h)
		if u.UpstreamModel != "claude-sonnet-4-5" || u.ModelMappingChain != "A->B(high)->claude-sonnet-4-5" || u.ReasoningEffort != "high" {
			t.Fatalf("usage = up:%q chain:%q effort:%q", u.UpstreamModel, u.ModelMappingChain, u.ReasoningEffort)
		}
	})

	t.Run("Gemini countTokens strips URL and mapped target suffix", func(t *testing.T) {
		up := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"totalTokens":42}`)
		})
		h := newE2E(t, func(g *storage.GatewayGroup) {
			g.ModelMappingJSON = `{"alias-mid":"gemini-2.5-pro(16384)"}`
		}, e2eRouteSpec{
			Upstream: up,
			Protocol: "gemini",
			Mapping:  `{"gemini-alias":"alias-mid(high)"}`,
		})
		w := h.do(http.MethodPost, "/v1beta/models/gemini-alias(low):countTokens",
			`{"contents":[{"role":"user","parts":[{"text":"hello"}]}]}`,
			map[string]string{"x-goog-api-key": h.key})
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"totalTokens":42`) {
			t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
		}
		calls := up.Calls()
		if len(calls) != 1 || calls[0].Path != "/v1beta/models/gemini-2.5-pro:countTokens" {
			t.Fatalf("upstream calls = %+v", calls)
		}
	})

	t.Run("multipart request strips suffix even without mapping", func(t *testing.T) {
		up := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"text":"hello"}`)
		})
		h := newE2E(t, nil, e2eRouteSpec{Upstream: up, Protocol: "openai_chat"})

		var buf bytes.Buffer
		mw := multipart.NewWriter(&buf)
		_ = mw.WriteField("model", "whisper-1(high)")
		fw, _ := mw.CreateFormFile("file", "a.wav")
		_, _ = fw.Write([]byte("fake-audio"))
		_ = mw.Close()

		req := httptest.NewRequest(http.MethodPost, "/v1/audio/transcriptions", &buf)
		req.Header.Set("Content-Type", mw.FormDataContentType())
		req.Header.Set("Authorization", "Bearer "+h.key)
		rec := httptest.NewRecorder()
		h.engine.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		calls := up.Calls()
		if len(calls) != 1 {
			t.Fatalf("calls=%d", len(calls))
		}
		gotModel := requestModel(calls[0].Header.Get("Content-Type"), calls[0].Body)
		if gotModel != "whisper-1" {
			t.Fatalf("upstream multipart model = %q, want whisper-1", gotModel)
		}
	})
}
