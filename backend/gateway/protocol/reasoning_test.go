package protocol

import (
	"encoding/json"
	"testing"
)

func TestReasoningLevelBudgetTable(t *testing.T) {
	for level, want := range map[string]int{"minimal": 512, "low": 1024, "medium": 8192, "high": 24576, "xhigh": 32768, "max": 128000} {
		if got := reasoningLevelBudgets[level]; got != want {
			t.Fatalf("%s budget = %d, want %d", level, got, want)
		}
		if got := BudgetToLevel(want); got != level {
			t.Fatalf("BudgetToLevel(%d) = %s, want %s", want, got, level)
		}
	}
	if BudgetToLevel(1025) != "medium" || BudgetToLevel(200000) != "max" || BudgetToLevel(0) != "none" {
		t.Fatal("budget ranges")
	}
}

func TestParseReasoningSuffix(t *testing.T) {
	cases := []struct {
		in, base string
		want     ReasoningIntent
	}{
		{"gpt-5(high)", "gpt-5", ReasoningIntent{Mode: ReasoningLevel, Level: "high"}},
		{"claude-sonnet-4-6(16384)", "claude-sonnet-4-6", ReasoningIntent{Mode: ReasoningBudget, Budget: 16384}},
		{"gemini-3-pro(-1)", "gemini-3-pro", ReasoningIntent{Mode: ReasoningAuto}},
		{"gpt-5(0)", "gpt-5", ReasoningIntent{Mode: ReasoningNone}},
		{"gpt-5( None )", "gpt-5", ReasoningIntent{Mode: ReasoningNone}},
		{"o3(extrahigh)", "o3", ReasoningIntent{Mode: ReasoningLevel, Level: "xhigh"}},
		// 无法识别：原样保留，不剥离
		{"weird(model)", "weird(model)", ReasoningIntent{}},
		{"gpt-5(-2)", "gpt-5(-2)", ReasoningIntent{}},
		{"(high)", "(high)", ReasoningIntent{}},
		{"gpt-5", "gpt-5", ReasoningIntent{}},
	}
	for _, tc := range cases {
		base, got := ParseReasoningSuffix(tc.in)
		if base != tc.base || got != tc.want {
			t.Errorf("%q → %q %+v, want %q %+v", tc.in, base, got, tc.base, tc.want)
		}
	}
}

func TestReasoningIntentTargets(t *testing.T) {
	if e := (ReasoningIntent{Mode: ReasoningLevel, Level: "max"}).OpenAIEffort(); e != "xhigh" {
		t.Fatalf("max → %s", e)
	}
	if e := (ReasoningIntent{Mode: ReasoningAuto}).OpenAIEffort(); e != "" {
		t.Fatalf("auto must leave OpenAI default, got %s", e)
	}
	if e := (ReasoningIntent{Mode: ReasoningBudget, Budget: 20000}).OpenAIEffort(); e != "high" {
		t.Fatalf("budget 20000 → %s", e)
	}
	if b, ok := (ReasoningIntent{Mode: ReasoningLevel, Level: "minimal"}).AnthropicBudget(64000); !ok || b != 1024 {
		t.Fatalf("minimal must be raised to Anthropic minimum, got %d %v", b, ok)
	}
	if b, ok := (ReasoningIntent{Mode: ReasoningAuto}).AnthropicBudget(64000); !ok || b != 24576 {
		t.Fatalf("auto → %d %v", b, ok)
	}
	if _, ok := (ReasoningIntent{Mode: ReasoningLevel, Level: "high"}).AnthropicBudget(1024); ok {
		t.Fatal("max_tokens 1024 cannot hold a 1024 budget")
	}
}

func applyAndDecode(t *testing.T, kind Kind, body string, intent ReasoningIntent) map[string]any {
	t.Helper()
	out, err := ApplyReasoningIntent(kind, []byte(body), intent)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(out, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestApplyReasoningIntent(t *testing.T) {
	high := ReasoningIntent{Mode: ReasoningLevel, Level: "high"}

	m := applyAndDecode(t, KindAnthropic, `{"max_tokens":64000,"temperature":0.3,"thinking":{"type":"adaptive"},"output_config":{"effort":"low"}}`, high)
	if th := m["thinking"].(map[string]any); th["type"] != "enabled" || th["budget_tokens"] != float64(24576) {
		t.Fatalf("anthropic thinking = %v", m["thinking"])
	}
	if _, ok := m["output_config"]; ok {
		t.Fatalf("stale output_config.effort must be removed: %v", m)
	}
	if _, ok := m["temperature"]; ok {
		t.Fatalf("temperature must be dropped when thinking is on: %v", m)
	}

	m = applyAndDecode(t, KindAnthropic, `{"max_tokens":100,"thinking":{"type":"enabled","budget_tokens":2048},"output_config":{"effort":"low","format":"x"}}`, ReasoningIntent{Mode: ReasoningNone})
	if th := m["thinking"].(map[string]any); th["type"] != "disabled" {
		t.Fatalf("none → %v", m["thinking"])
	}
	if oc := m["output_config"].(map[string]any); oc["format"] != "x" || oc["effort"] != nil {
		t.Fatalf("other output_config fields must stay: %v", oc)
	}

	m = applyAndDecode(t, KindOpenAIResponses, `{"reasoning":{"effort":"low","summary":"auto"}}`, ReasoningIntent{Mode: ReasoningLevel, Level: "max"})
	if r := m["reasoning"].(map[string]any); r["effort"] != "xhigh" || r["summary"] != "auto" {
		t.Fatalf("responses reasoning = %v", r)
	}

	m = applyAndDecode(t, KindOpenAIChat, `{"reasoning_effort":"low"}`, ReasoningIntent{Mode: ReasoningAuto})
	if _, ok := m["reasoning_effort"]; ok {
		t.Fatalf("auto must clear chat reasoning_effort: %v", m)
	}

	if out, _ := ApplyReasoningIntent(KindOpenAIChat, []byte(`{"a":1}`), ReasoningIntent{}); string(out) != `{"a":1}` {
		t.Fatalf("unset intent must not touch body: %s", out)
	}
}

func TestApplyReasoningIntentForModel_Gemini(t *testing.T) {
	// Gemini 2.5 Flash: uses thinkingBudget, can disable (0)
	out, err := ApplyReasoningIntentForModel(KindGemini, []byte(`{"contents":[]}`), ReasoningIntent{Mode: ReasoningBudget, Budget: 8192}, "gemini-2.5-flash")
	if err != nil {
		t.Fatal(err)
	}
	m := decodeMap(t, out)
	tc := m["generationConfig"].(map[string]any)["thinkingConfig"].(map[string]any)
	if tc["thinkingBudget"] != float64(8192) {
		t.Fatalf("2.5 flash budget = %v", tc)
	}

	// Gemini 3 Pro: uses thinkingLevel (medium -> high for Pro)
	out, err = ApplyReasoningIntentForModel(KindGemini, []byte(`{"contents":[]}`), ReasoningIntent{Mode: ReasoningLevel, Level: "medium"}, "models/gemini-3-pro")
	if err != nil {
		t.Fatal(err)
	}
	m = decodeMap(t, out)
	tc = m["generationConfig"].(map[string]any)["thinkingConfig"].(map[string]any)
	if tc["thinkingLevel"] != "high" {
		t.Fatalf("3 pro level = %v", tc)
	}

	// Gemini 2.0: unsupported, strips thinkingConfig
	out, err = ApplyReasoningIntentForModel(KindGemini, []byte(`{"contents":[],"generationConfig":{"thinkingConfig":{"thinkingBudget":1024}}}`), ReasoningIntent{Mode: ReasoningLevel, Level: "high"}, "gemini-2.0-flash")
	if err != nil {
		t.Fatal(err)
	}
	m = decodeMap(t, out)
	if gc, ok := m["generationConfig"].(map[string]any); ok {
		if _, has := gc["thinkingConfig"]; has {
			t.Fatalf("2.0 must drop thinkingConfig: %v", m)
		}
	}
}

func TestConvertersUseUnifiedReasoning(t *testing.T) {
	// Chat → Anthropic：high 使用统一表的 24576
	out, err := OpenAIToAnthropicRequest([]byte(`{"messages":[],"max_tokens":64000,"reasoning_effort":"high"}`), "claude", false)
	if err != nil {
		t.Fatal(err)
	}
	if th := decodeMap(t, out)["thinking"].(map[string]any); th["budget_tokens"] != float64(24576) {
		t.Fatalf("thinking = %v", th)
	}
	// Chat → Responses：max 归一为 xhigh
	out, err = OpenAIChatToResponsesRequest([]byte(`{"model":"gpt","messages":[{"role":"user","content":"hi"}],"reasoning_effort":"max"}`), "gpt", false)
	if err != nil {
		t.Fatal(err)
	}
	if r := decodeMap(t, out)["reasoning"].(map[string]any); r["effort"] != "xhigh" {
		t.Fatalf("responses reasoning = %v", r)
	}
	// Responses → Chat：不认识的档位不下发
	out, err = ResponsesToOpenAIChatRequest([]byte(`{"model":"gpt","input":"hi","reasoning":{"effort":"turbo"}}`), "gpt", false)
	if err != nil {
		t.Fatal(err)
	}
	if v, ok := decodeMap(t, out)["reasoning_effort"]; ok {
		t.Fatalf("unknown effort must be dropped, got %v", v)
	}
	// Anthropic → Chat：budget 20000 按统一表区间换算为 high
	out, err = AnthropicToOpenAIRequest([]byte(`{"messages":[],"max_tokens":30000,"thinking":{"type":"enabled","budget_tokens":20000}}`), "gpt", false)
	if err != nil {
		t.Fatal(err)
	}
	if e := decodeMap(t, out)["reasoning_effort"]; e != "high" {
		t.Fatalf("reasoning_effort = %v", e)
	}
}

func TestRequestIntentAndEffectiveReasoningLabel(t *testing.T) {
	if got := RequestIntent(KindOpenAIChat, []byte(`{"reasoning_effort":"none"}`)); got.Mode != ReasoningNone {
		t.Fatalf("chat none = %+v", got)
	}
	if got := RequestIntent(KindOpenAIResponses, []byte(`{"reasoning":{"effort":"x_high"}}`)); got != (ReasoningIntent{Mode: ReasoningLevel, Level: "xhigh"}) {
		t.Fatalf("responses x_high = %+v", got)
	}
	if got := RequestIntent(KindAnthropic, []byte(`{"thinking":{"type":"enabled","budget_tokens":16384}}`)); got != (ReasoningIntent{Mode: ReasoningBudget, Budget: 16384}) {
		t.Fatalf("anthropic budget = %+v", got)
	}
	if got := RequestIntent(KindAnthropic, []byte(`{"thinking":{"type":"adaptive"}}`)); got != (ReasoningIntent{Mode: ReasoningLevel, Level: "high"}) {
		t.Fatalf("anthropic adaptive = %+v", got)
	}
	if got := RequestIntent(KindAnthropic, []byte(`{"thinking":{"type":"disabled"}}`)); got.Mode != ReasoningNone {
		t.Fatalf("anthropic disabled = %+v", got)
	}
	if got := RequestIntent(KindGemini, []byte(`{"generation_config":{"thinking_config":{"thinking_budget":8192}}}`)); got != (ReasoningIntent{Mode: ReasoningBudget, Budget: 8192}) {
		t.Fatalf("gemini snake_case = %+v", got)
	}
	if got := RequestIntent(KindOpenAIChat, []byte(`{"model":"gpt-4o"}`)); got.IsSet() {
		t.Fatalf("unset expected, got %+v", got)
	}

	// HasExplicitReasoning 兼容 Gemini snake_case
	if !HasExplicitReasoning(KindGemini, []byte(`{"generation_config":{"thinking_config":{"thinking_budget":0}}}`)) {
		t.Fatal("gemini snake_case thinking_budget=0 must be explicit")
	}
	if HasExplicitReasoning(KindGemini, []byte(`{"generation_config":{"thinking_config":null}}`)) {
		t.Fatal("gemini snake_case null thinking_config must not be explicit")
	}

	// EffectiveReasoningLabel
	if got := EffectiveReasoningLabel(KindAnthropic, ReasoningIntent{Mode: ReasoningBudget, Budget: 16384}, 32000); got != "high" {
		t.Fatalf("anthropic 16384 = %q", got)
	}
	if got := EffectiveReasoningLabel(KindAnthropic, ReasoningIntent{Mode: ReasoningLevel, Level: "high"}, 1024); got != "" {
		t.Fatalf("anthropic tight max_tokens = %q, want empty", got)
	}
	if got := EffectiveReasoningLabel(KindAnthropic, ReasoningIntent{Mode: ReasoningLevel, Level: "minimal"}, 32000); got != "low" {
		t.Fatalf("anthropic minimal -> min 1024 = %q, want low", got)
	}
	if got := EffectiveReasoningLabel(KindAnthropic, ReasoningIntent{Mode: ReasoningNone}, 1024); got != "none" {
		t.Fatalf("anthropic none = %q", got)
	}
	if got := EffectiveReasoningLabel(KindOpenAIChat, ReasoningIntent{Mode: ReasoningLevel, Level: "max"}, 0); got != "xhigh" {
		t.Fatalf("openai max = %q", got)
	}
	if got := EffectiveReasoningLabel(KindOpenAIResponses, ReasoningIntent{Mode: ReasoningNone}, 0); got != "none" {
		t.Fatalf("openai none = %q", got)
	}
	if got := EffectiveReasoningLabel(KindOpenAIChat, ReasoningIntent{Mode: ReasoningLevel, Level: "minimal"}, 0); got != "minimal" {
		t.Fatalf("openai minimal = %q", got)
	}
	if got := EffectiveReasoningLabel(KindOpenAIChat, ReasoningIntent{Mode: ReasoningAuto}, 0); got != "" {
		t.Fatalf("openai auto = %q", got)
	}
	if got := EffectiveReasoningLabel(KindGemini, ReasoningIntent{Mode: ReasoningBudget, Budget: 8192}, 0); got != "medium" {
		t.Fatalf("gemini 8192 = %q", got)
	}
}

func TestEffectiveReasoningFromBody(t *testing.T) {
	cases := []struct {
		name string
		kind Kind
		body string
		want string
	}{
		{"anthropic enabled budget 16384", KindAnthropic, `{"model":"claude-sonnet-4-5","thinking":{"type":"enabled","budget_tokens":16384}}`, "high"},
		{"anthropic enabled budget 1024", KindAnthropic, `{"thinking":{"type":"enabled","budget_tokens":1024}}`, "low"},
		{"anthropic disabled", KindAnthropic, `{"thinking":{"type":"disabled"}}`, "none"},
		{"anthropic absent", KindAnthropic, `{"model":"claude-sonnet-4-5","max_tokens":1024}`, ""},
		{"anthropic enabled no budget", KindAnthropic, `{"thinking":{"type":"enabled"}}`, ""},
		{"anthropic adaptive", KindAnthropic, `{"thinking":{"type":"adaptive"}}`, "high"},
		{"anthropic adaptive with output_config max", KindAnthropic, `{"thinking":{"type":"adaptive"},"output_config":{"effort":"max"}}`, "max"},
		{"openai chat max preserved", KindOpenAIChat, `{"reasoning_effort":"max"}`, "max"},
		{"openai chat none preserved", KindOpenAIChat, `{"reasoning_effort":"NONE"}`, "none"},
		{"openai chat minimal preserved", KindOpenAIChat, `{"reasoning_effort":"minimal"}`, "minimal"},
		{"openai chat variant normalized", KindOpenAIChat, `{"reasoning_effort":"extra-high"}`, "xhigh"},
		{"openai chat absent", KindOpenAIChat, `{"model":"gpt-5"}`, ""},
		{"openai responses max preserved", KindOpenAIResponses, `{"reasoning":{"effort":"max"}}`, "max"},
		{"openai responses none preserved", KindOpenAIResponses, `{"reasoning":{"effort":"none"}}`, "none"},
		{"openai responses x_high normalized", KindOpenAIResponses, `{"reasoning":{"effort":"x_high"}}`, "xhigh"},
		{"openai responses empty reasoning", KindOpenAIResponses, `{"reasoning":{}}`, ""},
		{"gemini level", KindGemini, `{"generationConfig":{"thinkingConfig":{"thinkingLevel":"HIGH"}}}`, "high"},
		{"gemini budget snake_case", KindGemini, `{"generation_config":{"thinking_config":{"thinking_budget":8192}}}`, "medium"},
		{"gemini budget zero -> none", KindGemini, `{"generationConfig":{"thinkingConfig":{"thinkingBudget":0}}}`, "none"},
		{"gemini budget -1 -> auto", KindGemini, `{"generationConfig":{"thinkingConfig":{"thinkingBudget":-1}}}`, "auto"},
		{"gemini includeThoughts only -> empty", KindGemini, `{"generationConfig":{"thinkingConfig":{"includeThoughts":true}}}`, ""},
		{"gemini absent", KindGemini, `{"contents":[]}`, ""},
		{"invalid json", KindOpenAIChat, `{not json`, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := EffectiveReasoningFromBody(tc.kind, []byte(tc.body)); got != tc.want {
				t.Fatalf("EffectiveReasoningFromBody(%s, %s) = %q, want %q", tc.kind, tc.body, got, tc.want)
			}
		})
	}
}
