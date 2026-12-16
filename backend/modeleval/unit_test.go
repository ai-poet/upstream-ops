package modeleval

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/gateway/pricing"
	"github.com/bejix/upstream-ops/backend/gateway/protocol"
	"github.com/bejix/upstream-ops/backend/storage"
)

func candyCase() *storage.ModelEvalCase { return builtinByKey(CandyCaseKey) }

func TestRegexJudge_CandyBoundaries(t *testing.T) {
	c := candyCase()
	j, err := JudgeFor(c.JudgeType)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		text string
		want string
	}{
		{"21", storage.ModelEvalResultPass},
		{"答案是 **21** 颗", storage.ModelEvalResultPass},
		{"最少需要21次。", storage.ModelEvalResultPass},
		{"(21)", storage.ModelEvalResultPass},
		{"答案：29", storage.ModelEvalResultFail},
		{"121", storage.ModelEvalResultFail},
		{"210", storage.ModelEvalResultFail},
		{"2.21", storage.ModelEvalResultPass}, // 与原脚本 (?<!\d)21(?!\d) 一致：小数点不是数字
		{"", storage.ModelEvalResultFail},
	}
	for _, tc := range cases {
		v, err := j.Judge(context.Background(), c, []ModelOutput{{Text: tc.text}})
		if err != nil {
			t.Fatalf("%q: %v", tc.text, err)
		}
		if v.Status != tc.want {
			t.Errorf("%q: status = %s, want %s", tc.text, v.Status, tc.want)
		}
	}
	// 只看最终回答：推理内容里出现 21 不算通过
	v, err := j.Judge(context.Background(), c, []ModelOutput{{Text: "答案是 29", Reasoning: "我觉得是 21"}})
	if err != nil || v.Status != storage.ModelEvalResultFail {
		t.Fatalf("reasoning must not count: %+v %v", v, err)
	}
}

func TestRegexJudge_ConfigValidation(t *testing.T) {
	j, _ := JudgeFor(JudgeRegex)
	for _, raw := range []string{``, `{}`, `{"pattern":""}`, `{"pattern":"(?<!\\d)21"}`, `not json`} {
		if err := j.ValidateConfig(json.RawMessage(raw)); err == nil {
			t.Errorf("config %q should be rejected", raw)
		}
	}
	if err := j.ValidateConfig(json.RawMessage(`{"pattern":"ok","case_insensitive":true}`)); err != nil {
		t.Fatal(err)
	}
	c := &storage.ModelEvalCase{JudgeType: JudgeRegex, JudgeConfig: `{"pattern":"^yes$","case_insensitive":true}`}
	v, err := j.Judge(context.Background(), c, []ModelOutput{{Text: "YES"}})
	if err != nil || v.Status != storage.ModelEvalResultPass {
		t.Fatalf("case insensitive: %+v %v", v, err)
	}
}

func TestManualJudge_PendingReview(t *testing.T) {
	j, err := JudgeFor(JudgeManual)
	if err != nil {
		t.Fatal(err)
	}
	v, err := j.Judge(context.Background(), &storage.ModelEvalCase{}, []ModelOutput{{Text: "anything"}})
	if err != nil || v.Status != storage.ModelEvalResultPendingReview {
		t.Fatalf("manual verdict = %+v %v", v, err)
	}
	if _, err := JudgeFor("llm"); err == nil {
		t.Fatal("unknown judge must fail")
	}
}

func TestCandyPrompt_SHA256(t *testing.T) {
	if err := verifyBuiltinDefinitions(); err != nil {
		t.Fatal(err)
	}
	c := candyCase()
	if SHA256Hex(candyPrompt) != candyPromptSHA256 || c.PromptSHA256 != candyPromptSHA256 {
		t.Fatal("candy prompt sha mismatch")
	}
	if !strings.HasSuffix(candyPrompt, "\n") {
		t.Fatal("candy prompt must keep trailing newline")
	}
	if err := VerifyCasePrompt(c); err != nil {
		t.Fatal(err)
	}
	// 改动原文（哪怕同步更新 SHA）也拒绝：内置用例必须与代码一致
	tampered := *c
	tampered.Prompt = strings.Replace(c.Prompt, "21", "29", 1) + " "
	if err := VerifyCasePrompt(&tampered); !errors.Is(err, ErrPromptTampered) {
		t.Fatalf("tampered prompt: %v", err)
	}
	tampered.PromptSHA256 = SHA256Hex(tampered.Prompt)
	if err := VerifyCasePrompt(&tampered); !errors.Is(err, ErrPromptTampered) {
		t.Fatalf("tampered prompt with new sha: %v", err)
	}
	// 改判定配置
	judgeTampered := *c
	judgeTampered.JudgeConfig = `{"pattern":"."}`
	if err := VerifyCasePrompt(&judgeTampered); !errors.Is(err, ErrPromptTampered) {
		t.Fatalf("tampered judge: %v", err)
	}
	// 自定义用例 SHA 不符也拒绝
	custom := &storage.ModelEvalCase{Key: "x", Prompt: "a", PromptSHA256: SHA256Hex("b")}
	if err := VerifyCasePrompt(custom); !errors.Is(err, ErrPromptTampered) {
		t.Fatalf("custom tampered: %v", err)
	}
}

func TestEnsureBuiltins_RestoresTamperedRow(t *testing.T) {
	db := openTestDB(t)
	store := storage.NewModelEvals(db)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	must(t, EnsureBuiltins(store, log))
	c, err := store.FindCaseByKey(CandyCaseKey)
	must(t, err)
	must(t, db.Model(c).Updates(map[string]any{"prompt": "篡改", "enabled": false}).Error)
	must(t, EnsureBuiltins(store, log))
	c, err = store.FindCaseByKey(CandyCaseKey)
	must(t, err)
	if c.Prompt != candyPrompt || c.Enabled {
		t.Fatalf("restore: prompt ok=%v enabled=%v", c.Prompt == candyPrompt, c.Enabled)
	}
	if err := ApplyCaseInput(c, CaseInput{Name: "x", Prompt: "y"}); !errors.Is(err, ErrBuiltinReadOnly) {
		t.Fatalf("builtin must be read only: %v", err)
	}
	clone, err := CloneCase(c, "", "", func(string) bool { return false })
	must(t, err)
	if clone.Builtin || clone.Key != CandyCaseKey+".copy" || clone.Prompt != candyPrompt || clone.PromptSHA256 != candyPromptSHA256 {
		t.Fatalf("clone = %+v", clone)
	}
}

func TestApplyCaseInput_VersionBump(t *testing.T) {
	c := &storage.ModelEvalCase{}
	in := CaseInput{Key: "my.case", Name: "n", Prompt: "p", JudgeType: JudgeManual}
	must(t, ApplyCaseInput(c, in))
	if c.Version != 1 || !c.Enabled || c.PromptSHA256 != SHA256Hex("p") {
		t.Fatalf("create = %+v", c)
	}
	c.ID = 1
	in.Name = "renamed"
	must(t, ApplyCaseInput(c, in))
	if c.Version != 1 {
		t.Fatalf("rename must not bump version: %d", c.Version)
	}
	in.Prompt = "p2"
	must(t, ApplyCaseInput(c, in))
	if c.Version != 2 {
		t.Fatalf("prompt change must bump version: %d", c.Version)
	}
	if err := ApplyCaseInput(&storage.ModelEvalCase{}, CaseInput{Key: CandyCaseKey, Name: "n", Prompt: "p", JudgeType: JudgeManual}); err == nil {
		t.Fatal("builtin key must be reserved")
	}
	if err := ApplyCaseInput(&storage.ModelEvalCase{}, CaseInput{Key: "Bad Key", Name: "n", Prompt: "p", JudgeType: JudgeManual}); err == nil {
		t.Fatal("invalid key must be rejected")
	}
}

func TestRunSpec_ExpandAndLimit(t *testing.T) {
	cases := []storage.ModelEvalCase{{ID: 1, Key: "a"}, {ID: 2, Key: "b"}}
	spec := RunSpec{
		GatewayKeyID: 1, Models: []string{" m1 ", "m2", "m1"}, CaseIDs: []uint{2, 1, 2, 0},
		Protocols: []string{"CHAT", "anthropic"}, Efforts: []string{"", "HIGH", "high"}, Repeat: 2,
	}
	must(t, spec.Normalize())
	if strings.Join(spec.Models, ",") != "m1,m2" || len(spec.CaseIDs) != 2 || spec.CaseIDs[0] != 2 ||
		strings.Join(spec.Protocols, ",") != "chat,anthropic" || strings.Join(spec.Efforts, ",") != ",high" {
		t.Fatalf("normalize = %+v", spec)
	}
	if spec.Concurrency != defaultConcurrency || spec.TimeoutSec != defaultTimeoutSec {
		t.Fatalf("defaults = %+v", spec)
	}
	if n := spec.ItemCount(); n != 2*2*2*2*2 {
		t.Fatalf("item count = %d", n)
	}
	items, err := Expand(spec, cases, 50)
	must(t, err)
	if len(items) != 32 {
		t.Fatalf("items = %d", len(items))
	}
	if items[0].Model != "m1" || items[0].Case.Key != "b" || items[0].Protocol != "chat" || items[0].Effort != "" || items[0].RepeatIndex != 0 {
		t.Fatalf("first item = %+v", items[0])
	}
	if items[1].RepeatIndex != 1 || items[2].Effort != "high" {
		t.Fatalf("order = %+v %+v", items[1], items[2])
	}
	var tooMany *ErrTooManyItems
	if _, err := Expand(spec, cases, 31); !errors.As(err, &tooMany) || tooMany.Count != 32 || tooMany.Limit != 31 {
		t.Fatalf("limit err = %v", err)
	}
	if EffectiveMaxItems(0, 0) != storage.DefaultModelEvalMaxItemsPerRun || EffectiveMaxItems(10, 50) != 10 ||
		EffectiveMaxItems(0, 70) != 70 || EffectiveMaxItems(9999, 0) != hardMaxItemsPerRun {
		t.Fatal("effective max items")
	}
	for _, bad := range []RunSpec{
		{Models: []string{"m"}, CaseIDs: []uint{1}, Protocols: []string{"chat"}},
		{GatewayKeyID: 1, CaseIDs: []uint{1}, Protocols: []string{"chat"}},
		{GatewayKeyID: 1, Models: []string{"m"}, CaseIDs: []uint{1}, Protocols: []string{"gemini"}},
		{GatewayKeyID: 1, Models: []string{"m"}, CaseIDs: []uint{1}, Protocols: []string{"chat"}, Efforts: []string{"ultra"}},
		{GatewayKeyID: 1, Models: []string{"m"}, CaseIDs: []uint{1}, Protocols: []string{"chat"}, Repeat: maxRepeat + 1},
		{GatewayKeyID: 1, Models: []string{"m"}, CaseIDs: []uint{1}, Protocols: []string{"chat"}, MaxCostUSD: -1},
	} {
		if err := bad.Normalize(); err == nil {
			t.Errorf("spec %+v should be rejected", bad)
		}
	}
}

func TestCron_ValidateAndNextRun(t *testing.T) {
	now := time.Date(2026, 12, 16, 0, 30, 0, 0, time.UTC)
	for _, ok := range []string{"*/15 * * * *", "0 * * * *", "0 9 * * 1-5", "30 3 1 * *"} {
		if err := ValidateCron(ok, "Asia/Shanghai", now); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
	for _, bad := range []string{"*/5 * * * *", "* * * * *", "0,10 * * * *", "0 0 * * * *", "TZ=UTC 0 * * * *", "bogus"} {
		if err := ValidateCron(bad, "", now); err == nil {
			t.Errorf("%q should be rejected", bad)
		}
	}
	if err := ValidateCron("0 * * * *", "Mars/Base", now); err == nil {
		t.Error("invalid timezone must be rejected")
	}
	next, err := NextRunTime("0 9 * * *", "Asia/Shanghai", now)
	must(t, err)
	if want := time.Date(2026, 12, 16, 1, 0, 0, 0, time.UTC); !next.Equal(want) || next.Location() != time.UTC {
		t.Fatalf("next = %v, want %v", next, want)
	}
	next, err = NextRunTime("0 9 * * *", "America/New_York", now)
	must(t, err)
	if want := time.Date(2026, 12, 16, 14, 0, 0, 0, time.UTC); !next.Equal(want) {
		t.Fatalf("next NY = %v, want %v", next, want)
	}
}

type fakePricer map[string]pricing.ModelPricing

func (f fakePricer) Resolve(model string) pricing.ModelPricing { return f[model] }

type fakeHistory map[string]*storage.ModelEvalResult

func (f fakeHistory) LastComboUsage(key string) (*storage.ModelEvalResult, error) { return f[key], nil }

func TestEstimateItems_HistoryAndMaxTokens(t *testing.T) {
	c := &storage.ModelEvalCase{ID: 1, Key: "k", Kind: "custom", Prompt: strings.Repeat("x", 84), MaxOutputTokens: 1000}
	spec := RunSpec{GatewayKeyID: 1, Models: []string{"priced", "free"}, CaseIDs: []uint{1}, Protocols: []string{"chat"}, Efforts: []string{"", "high"}, Repeat: 2}
	must(t, spec.Normalize())
	items, err := Expand(spec, []storage.ModelEvalCase{*c}, 0)
	must(t, err)
	pricer := fakePricer{"priced": {InputPricePerToken: 1e-6, CacheReadPricePerToken: 2e-7, OutputPricePerToken: 1e-5}}
	hist := fakeHistory{ComboKey("priced", "k", "chat", "high"): {InputTokens: 50, CacheReadTokens: 50, OutputTokens: 5000}}
	est, per, err := EstimateItems(pricer, hist, items)
	must(t, err)
	if est.Items != 8 || len(per) != 8 {
		t.Fatalf("items = %d per=%d", est.Items, len(per))
	}
	// 无历史：输入 84+16=100 token，输出按 MaxOutputTokens=1000
	noHist := 100*1e-6 + 1000*1e-5
	// 有历史：输入 50 按普通输入价、缓存读 50 按缓存读价、输出 5000
	withHist := 50*1e-6 + 50*2e-7 + 5000*1e-5
	if !closeTo(per[0], noHist) || !closeTo(per[2], withHist) || per[4] != 0 {
		t.Fatalf("per = %v", per)
	}
	if !closeTo(est.TotalCost, 2*noHist+2*withHist) {
		t.Fatalf("total = %v", est.TotalCost)
	}
	if est.FromHistory != 2 || !est.HighCostEffort {
		t.Fatalf("from history = %d high=%v", est.FromHistory, est.HighCostEffort)
	}
	if len(est.Unpriced) != 1 || est.Unpriced[0] != "free" {
		t.Fatalf("unpriced = %v", est.Unpriced)
	}
}

type countingHistory struct {
	data  map[string]*storage.ModelEvalResult
	calls int
}

func (c *countingHistory) LastComboUsage(key string) (*storage.ModelEvalResult, error) {
	c.calls++
	return c.data[key], nil
}

func TestEstimateItems_MultiPromptHistoryNoDuplicationAndPricingRules(t *testing.T) {
	fp := builtinByKey(FingerprintCaseKey)
	fp.ID = 10
	spec := RunSpec{
		GatewayKeyID: 1, Models: []string{"token-m", "req-m"}, CaseIDs: []uint{fp.ID},
		Protocols: []string{ProtocolChat}, Efforts: []string{"high"}, Repeat: 2,
	}
	must(t, spec.Normalize())
	items, err := Expand(spec, []storage.ModelEvalCase{*fp}, 0)
	must(t, err)

	pricer := fakePricer{
		"token-m": {
			InputPricePerToken:         1e-6,
			CacheReadPricePerToken:     2e-7,
			OutputPricePerToken:        1e-5,
			ReasoningPricePerToken:     2e-5,
			ReasoningEffortMultipliers: map[string]float64{"high": 1.5},
			ContextTiers: []pricing.ContextPriceTier{
				{AboveInputTokens: 1000, InputPricePerToken: 2e-6, CacheReadPricePerToken: 4e-7, OutputPricePerToken: 2e-5, ReasoningPricePerToken: 4e-5},
			},
		},
		"req-m": {
			BillingMode:     pricing.BillingModePerRequest,
			PerRequestPrice: 0.05,
		},
	}

	// 1) 有历史：指纹用例有 3 个挑战，LastComboUsage 仅查 1 次，且聚合桶拆为 3 次请求分别计价：
	//    输入 900 + 缓存读 300 = 3 × 400 <= 阈值 1000，不应触发长上下文档价！
	tokenKey := ComboKey("token-m", fp.Key, ProtocolChat, "high")
	reqKey := ComboKey("req-m", fp.Key, ProtocolChat, "high")
	hist := &countingHistory{data: map[string]*storage.ModelEvalResult{
		tokenKey: {InputTokens: 900, CacheReadTokens: 300, OutputTokens: 1000, ReasoningTokens: 400},
		reqKey:   {InputTokens: 300, OutputTokens: 600},
	}}
	est, per, err := EstimateItems(pricer, hist, items)
	must(t, err)
	if hist.calls != 2 {
		t.Fatalf("LastComboUsage calls = %d, want 2 (once per combo, not per prompt)", hist.calls)
	}
	// token-m: 拆成 3 次，每次 input=300, cache_read=100 (context=400 <= 1000 走基础价),
	// 总计 input=900*1e-6, cache_read=300*2e-7, textOut=600*1e-5, reasoning=400*2e-5, high multiplier=1.5
	wantToken := (900*1e-6 + 300*2e-7 + 600*1e-5 + 400*2e-5) * 1.5
	if !closeTo(per[0], wantToken) || !closeTo(per[1], wantToken) {
		t.Fatalf("token-m per = %v, want %v", per[:2], wantToken)
	}
	// req-m: 按次计费模型指纹 3 个挑战 = 3 * 0.05 = 0.15
	wantReq := 0.15
	if !closeTo(per[2], wantReq) || !closeTo(per[3], wantReq) {
		t.Fatalf("req-m per = %v, want %v", per[2:4], wantReq)
	}
	if est.FromHistory != 4 {
		t.Fatalf("from_history = %d, want 4", est.FromHistory)
	}
	// Groups 的输入 token 不应被 ×3 重复放大（repeat=2 → 1200 * 2 = 2400）
	if est.Groups[0].InputTokens != 2400 || est.Groups[0].OutputTokens != 2000 {
		t.Fatalf("group[0] tokens = in:%d out:%d, want 2400/2000", est.Groups[0].InputTokens, est.Groups[0].OutputTokens)
	}

	// 1b) 若每次请求均超过 1000（3 × 1200 = 3600），则命中长上下文档价
	histLong := fakeHistory{
		tokenKey: {InputTokens: 2700, CacheReadTokens: 900, OutputTokens: 1200, ReasoningTokens: 300},
		reqKey:   {InputTokens: 300, OutputTokens: 600},
	}
	_, perLong, err := EstimateItems(pricer, histLong, items)
	must(t, err)
	wantLong := (2700*2e-6 + 900*4e-7 + 900*2e-5 + 300*4e-5) * 1.5
	if !closeTo(perLong[0], wantLong) {
		t.Fatalf("long-context per = %v, want %v", perLong[0], wantLong)
	}

	// 2) 无历史：遍历 3 个挑战逐个粗估并累加（per-request 同样 3 * 0.05 = 0.15）
	estNoHist, perNoHist, err := EstimateItems(pricer, nil, items)
	must(t, err)
	if estNoHist.FromHistory != 0 {
		t.Fatalf("no history from_history = %d", estNoHist.FromHistory)
	}
	if !closeTo(perNoHist[2], 0.15) {
		t.Fatalf("no history req-m = %v, want 0.15", perNoHist[2])
	}
	// token-m 无历史：每个挑战输出按 fp.MaxOutputTokens(16384)，3 个挑战共 3 * 16384 = 49152，
	// 且因 ReasoningPricePerToken(2e-5) > OutputPricePerToken(1e-5) 且 effort=high，保守按推理单价估算
	if estNoHist.Groups[0].OutputTokens != 2*3*fp.MaxOutputTokens {
		t.Fatalf("no history token-m output = %d, want %d", estNoHist.Groups[0].OutputTokens, 2*3*fp.MaxOutputTokens)
	}
	minExpected := float64(3*fp.MaxOutputTokens) * 2e-5 * 1.5
	if perNoHist[0] <= minExpected {
		t.Fatalf("no history token-m cost = %v, expected > %v (reasoning price + high multiplier)", perNoHist[0], minExpected)
	}
}

func TestEstimateItems_HistoryUsesEffortEchoAndUpstreamModel(t *testing.T) {
	c := &storage.ModelEvalCase{ID: 1, Key: "k", Kind: "custom", Prompt: "hi", MaxOutputTokens: 100}
	spec := RunSpec{
		GatewayKeyID: 1, Models: []string{"alias-model"}, CaseIDs: []uint{1},
		Protocols: []string{ProtocolChat}, Efforts: []string{"max"}, Repeat: 1,
	}
	must(t, spec.Normalize())
	items, err := Expand(spec, []storage.ModelEvalCase{*c}, 0)
	must(t, err)

	pricer := fakePricer{
		"alias-model": {
			InputPricePerToken:         1e-6,
			OutputPricePerToken:        1e-5,
			ReasoningEffortMultipliers: map[string]float64{"max": 10.0},
		},
		"real-upstream": {
			InputPricePerToken:         2e-6,
			CacheReadPricePerToken:     5e-7,
			OutputPricePerToken:        3e-5,
			ReasoningPricePerToken:     6e-5,
			ReasoningEffortMultipliers: map[string]float64{"xhigh": 1.25, "max": 9.0},
		},
	}
	key := ComboKey("alias-model", "k", ProtocolChat, "max")
	hist := fakeHistory{
		key: {
			InputTokens: 200, CacheReadTokens: 100, OutputTokens: 500, ReasoningTokens: 200,
			UpstreamModel: "real-upstream", EffortEcho: "xhigh",
		},
	}
	est, per, err := EstimateItems(pricer, hist, items)
	must(t, err)
	want := (200*2e-6 + 100*5e-7 + 300*3e-5 + 200*6e-5) * 1.25
	if !closeTo(per[0], want) || !closeTo(est.TotalCost, want) {
		t.Fatalf("cost = %v, want %v (must use UpstreamModel and EffortEcho)", per[0], want)
	}
	if len(est.Unpriced) != 0 {
		t.Fatalf("unpriced = %v", est.Unpriced)
	}
}

func TestEstimateItems_NoHistoryIndependentReasoningPriceAndPerRequest(t *testing.T) {
	c := &storage.ModelEvalCase{ID: 1, Key: "r", Kind: "custom", Prompt: strings.Repeat("a", 84), MaxOutputTokens: 1000}
	pricer := fakePricer{
		// 仅配置独立推理价（OutputPricePerToken == 0）
		"reason-only": {
			ReasoningPricePerToken: 2e-5,
		},
		// 独立推理价高于输出价
		"reason-higher": {
			InputPricePerToken:     1e-6,
			OutputPricePerToken:    1e-5,
			ReasoningPricePerToken: 3e-5,
		},
		"per-req": {
			BillingMode:     pricing.BillingModePerRequest,
			PerRequestPrice: 0.07,
		},
	}

	// 1) reason-only：effort=high 预估非 0；effort=none / "" 输出不按推理计
	for _, tc := range []struct {
		effort string
		want   float64
	}{
		{"high", 1000 * 2e-5},
		{"none", 0},
		{"", 0},
	} {
		spec := RunSpec{GatewayKeyID: 1, Models: []string{"reason-only"}, CaseIDs: []uint{1}, Protocols: []string{ProtocolChat}, Efforts: []string{tc.effort}}
		must(t, spec.Normalize())
		items, err := Expand(spec, []storage.ModelEvalCase{*c}, 0)
		must(t, err)
		est, per, err := EstimateItems(pricer, nil, items)
		must(t, err)
		if !closeTo(per[0], tc.want) || len(est.Unpriced) != 0 {
			t.Fatalf("reason-only effort=%q: per=%v want=%v unpriced=%v", tc.effort, per[0], tc.want, est.Unpriced)
		}
	}

	// 2) reason-higher：effort=medium 保守按推理价；effort=none 按输出价
	spec := RunSpec{GatewayKeyID: 1, Models: []string{"reason-higher"}, CaseIDs: []uint{1}, Protocols: []string{ProtocolChat}, Efforts: []string{"medium", "none"}}
	must(t, spec.Normalize())
	items, err := Expand(spec, []storage.ModelEvalCase{*c}, 0)
	must(t, err)
	_, per, err := EstimateItems(pricer, nil, items)
	must(t, err)
	if !closeTo(per[0], 100*1e-6+1000*3e-5) {
		t.Fatalf("reason-higher medium = %v", per[0])
	}
	if !closeTo(per[1], 100*1e-6+1000*1e-5) {
		t.Fatalf("reason-higher none = %v", per[1])
	}

	// 3) per_request 多 prompt（指纹 3 挑战）按 prompt 次数计费（无历史与有历史一致）
	fp := builtinByKey(FingerprintCaseKey)
	fp.ID = 10
	reqSpec := RunSpec{GatewayKeyID: 1, Models: []string{"per-req"}, CaseIDs: []uint{fp.ID}, Protocols: []string{ProtocolChat}}
	must(t, reqSpec.Normalize())
	reqItems, err := Expand(reqSpec, []storage.ModelEvalCase{*fp}, 0)
	must(t, err)
	_, perNoHist, err := EstimateItems(pricer, nil, reqItems)
	must(t, err)
	if !closeTo(perNoHist[0], 0.21) {
		t.Fatalf("per-req no history = %v, want 0.21", perNoHist[0])
	}
	reqHist := fakeHistory{ComboKey("per-req", fp.Key, ProtocolChat, ""): {InputTokens: 300, OutputTokens: 300}}
	_, perHist, err := EstimateItems(pricer, reqHist, reqItems)
	must(t, err)
	if !closeTo(perHist[0], 0.21) {
		t.Fatalf("per-req with history = %v, want 0.21", perHist[0])
	}
}

func closeTo(a, b float64) bool {
	d := a - b
	return d < 1e-12 && d > -1e-12
}

func TestBudgetHelpers(t *testing.T) {
	if !runLimitReached(1, 1) || runLimitReached(0.5, 1) || runLimitReached(100, 0) {
		t.Fatal("runLimitReached")
	}
	if !runLimitExceeded(1.1, 1) || runLimitExceeded(1.0, 1) || runLimitExceeded(100, 0) {
		t.Fatal("runLimitExceeded")
	}
	if !dailyBudgetReached(0.3, 0.3) || dailyBudgetReached(0.2, 0.3) || dailyBudgetReached(100, 0) {
		t.Fatal("dailyBudgetReached")
	}
	if !dailyBudgetExceeded(1.01, 1.0) || dailyBudgetExceeded(1.0, 1.0) || dailyBudgetExceeded(100, 0) {
		t.Fatal("dailyBudgetExceeded")
	}
	ok := tally{passed: 1}
	if finalRunStatus(false, false, &ok) != storage.ModelEvalRunSucceeded ||
		finalRunStatus(true, false, &ok) != storage.ModelEvalRunCanceled ||
		finalRunStatus(false, true, &ok) != storage.ModelEvalRunBudgetExceeded {
		t.Fatal("final status")
	}
	if finalRunStatus(false, false, &tally{passed: 1, failed: 1}) != storage.ModelEvalRunPartial ||
		finalRunStatus(false, false, &tally{errored: 2}) != storage.ModelEvalRunFailed ||
		finalRunStatus(false, false, &tally{skipped: 2}) != storage.ModelEvalRunFailed {
		t.Fatal("final status mix")
	}
	if v, inc := computeTPS(100, 2000, ptr64(1000), true); v == nil || *v != 100 || inc {
		t.Fatal("stream tps")
	}
	if v, inc := computeTPS(100, 2000, nil, false); v == nil || *v != 50 || !inc {
		t.Fatal("non-stream tps")
	}
	if s, cut := truncateBytes("中文字", 4); s != "中" || !cut {
		t.Fatalf("truncate = %q", s)
	}
	saveErr := errors.New("db write error")
	if st, msg := applyResultSaveFailure(storage.ModelEvalRunSucceeded, "", 2, saveErr); st != storage.ModelEvalRunFailed || !strings.Contains(msg, "2 条结果写入失败") {
		t.Fatalf("applyResultSaveFailure succeeded = %s %q", st, msg)
	}
	if st, msg := applyResultSaveFailure(storage.ModelEvalRunPartial, "", 1, saveErr); st != storage.ModelEvalRunFailed || !strings.Contains(msg, "1 条结果写入失败") {
		t.Fatalf("applyResultSaveFailure partial = %s %q", st, msg)
	}
	if st, msg := applyResultSaveFailure(storage.ModelEvalRunCanceled, "服务停止，运行中断", 1, saveErr); st != storage.ModelEvalRunCanceled || !strings.Contains(msg, "服务停止") || !strings.Contains(msg, "1 条结果写入失败") {
		t.Fatalf("applyResultSaveFailure canceled = %s %q", st, msg)
	}
	if st, msg := applyResultSaveFailure(storage.ModelEvalRunBudgetExceeded, "已达上限", 1, saveErr); st != storage.ModelEvalRunBudgetExceeded || !strings.Contains(msg, "已达上限") || !strings.Contains(msg, "1 条结果写入失败") {
		t.Fatalf("applyResultSaveFailure budget = %s %q", st, msg)
	}
}

func ptr64(v int64) *int64 { return &v }

func TestDecideSeries_Dedupe(t *testing.T) {
	now := time.Now()
	agg := func(status string) *seriesAgg { return &seriesAgg{Key: "s", Model: "m", Status: status} }
	step := func(prev *storage.ModelEvalSeriesState, status, policy string) (storage.NotificationEvent, *storage.ModelEvalSeriesState) {
		ev, next := decideSeries(prev, agg(status), 1, 1, policy, now)
		return ev, &next
	}
	// on_change：首次通过只记基线；失败发一次；持续失败不重复；恢复发 recovered
	ev, st := step(nil, seriesPass, NotifyOnChange)
	if ev != "" {
		t.Fatalf("baseline pass sent %s", ev)
	}
	ev, st = step(st, seriesFail, NotifyOnChange)
	if ev != storage.EventModelEvalFailed || st.ConsecutiveFails != 1 {
		t.Fatalf("first fail: %s %+v", ev, st)
	}
	ev, st = step(st, seriesFail, NotifyOnChange)
	if ev != "" || st.ConsecutiveFails != 2 {
		t.Fatalf("repeat fail must be deduped: %s %+v", ev, st)
	}
	ev, st = step(st, seriesPass, NotifyOnChange)
	if ev != storage.EventModelEvalRecovered || st.ConsecutiveFails != 0 {
		t.Fatalf("recover: %s %+v", ev, st)
	}
	ev, _ = step(st, seriesPass, NotifyOnChange)
	if ev != "" {
		t.Fatalf("repeat pass sent %s", ev)
	}
	// 新序列首次就失败也要发
	if ev, _ := step(nil, seriesFail, NotifyOnChange); ev != storage.EventModelEvalFailed {
		t.Fatalf("new series fail: %s", ev)
	}
	// on_fail：每次失败都发
	ev, st = step(nil, seriesFail, NotifyOnFail)
	ev2, st := step(st, seriesFail, NotifyOnFail)
	ev3, _ := step(st, seriesPass, NotifyOnFail)
	if ev != storage.EventModelEvalFailed || ev2 != storage.EventModelEvalFailed || ev3 != storage.EventModelEvalRecovered {
		t.Fatalf("on_fail: %s %s %s", ev, ev2, ev3)
	}
	// never：不发送，但记录状态，切回 on_change 后持续失败不补发
	ev, st = step(nil, seriesFail, NotifyNever)
	if ev != "" || st.LastNotifiedStatus != seriesFail {
		t.Fatalf("never: %s %+v", ev, st)
	}
	if ev, _ := step(st, seriesFail, NotifyOnChange); ev != "" {
		t.Fatalf("after never: %s", ev)
	}
}

func TestAggregateSeries(t *testing.T) {
	res := []storage.ModelEvalResult{
		{Model: "m", CaseKey: "c", Protocol: "chat", Status: storage.ModelEvalResultPass},
		{Model: "m", CaseKey: "c", Protocol: "chat", Status: storage.ModelEvalResultError, ErrorMessage: "boom"},
		{Model: "m", CaseKey: "c", Protocol: "anthropic", Status: storage.ModelEvalResultPass},
		{Model: "m", CaseKey: "c", Protocol: "responses", Status: storage.ModelEvalResultPendingReview},
		{Model: "m", CaseKey: "c", Protocol: "responses", Status: storage.ModelEvalResultSkipped},
	}
	out := aggregateSeries(1, res)
	if len(out) != 2 || out[0].Status != seriesFail || out[0].Sample != "boom" || out[1].Status != seriesPass {
		t.Fatalf("aggregate = %+v", out)
	}
}

func TestExpectedEffortEchoAndCompare(t *testing.T) {
	if got := expectedEffortEcho(protocol.KindOpenAIChat, protocol.IntentFromLevel("max"), 8192); got != "xhigh" {
		t.Fatalf("openai max = %q", got)
	}
	if got := expectedEffortEcho(protocol.KindOpenAIChat, protocol.IntentFromLevel("none"), 8192); got != "none" {
		t.Fatalf("openai none = %q", got)
	}
	if got := expectedEffortEcho(protocol.KindOpenAIChat, protocol.IntentFromLevel("minimal"), 8192); got != "minimal" {
		t.Fatalf("openai minimal = %q", got)
	}
	if got := expectedEffortEcho(protocol.KindAnthropic, protocol.IntentFromLevel("high"), 32768); got != "high" {
		t.Fatalf("anthropic high = %q", got)
	}
	if got := expectedEffortEcho(protocol.KindAnthropic, protocol.IntentFromLevel("high"), 1024); got != "" {
		t.Fatalf("anthropic tight max_tokens = %q", got)
	}

	if mismatch, warn := compareEffort("max", "xhigh", "xhigh"); mismatch || warn != "" {
		t.Fatalf("max->xhigh should match: mismatch=%v warn=%q", mismatch, warn)
	}
	if mismatch, warn := compareEffort("high", "high", ""); !mismatch || warn == "" {
		t.Fatalf("empty echo when high expected must mismatch: mismatch=%v warn=%q", mismatch, warn)
	}
	if mismatch, warn := compareEffort("high", "", ""); !mismatch || warn == "" {
		t.Fatalf("ineffective high (e.g. max_tokens too small) must mismatch: mismatch=%v warn=%q", mismatch, warn)
	}
	if mismatch, warn := compareEffort("none", "none", "none"); mismatch || warn != "" {
		t.Fatalf("none should match: mismatch=%v warn=%q", mismatch, warn)
	}
}
