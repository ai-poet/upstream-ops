package pricing

import (
	"strings"
	"testing"

	"github.com/bejix/upstream-ops/backend/storage"
)

func TestParseReasoningEffortMultipliers(t *testing.T) {
	m, err := ParseReasoningEffortMultipliers("")
	if err != nil || m != nil {
		t.Fatalf("empty = %v, %v", m, err)
	}
	m, err = ParseReasoningEffortMultipliers(`{" High ": 1.25, "xhigh": 1.5}`)
	if err != nil || m["high"] != 1.25 || m["xhigh"] != 1.5 {
		t.Fatalf("parsed = %v, err = %v", m, err)
	}
	for _, bad := range []string{`{invalid`, `{"":1.2}`, `{"high":0}`, `{"high":-0.5}`} {
		if _, err := ParseReasoningEffortMultipliers(bad); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
}

func TestCalculateCost_ReasoningPriceAndEffortMultiplier(t *testing.T) {
	p := ModelPricing{
		InputPricePerToken:         1e-6,
		OutputPricePerToken:        2e-6,
		ReasoningPricePerToken:     5e-6,
		CacheReadPricePerToken:     0.2e-6,
		CacheCreationPricePerToken: 1.25e-6,
		ReasoningEffortMultipliers: map[string]float64{"high": 1.2},
	}
	tokens := UsageTokens{
		InputTokens:     1000,
		OutputTokens:    500, // 300 reasoning + 200 text
		ReasoningTokens: 300,
		CacheReadTokens: 200,
	}
	cost := CalculateCostWithBillingInput(p, tokens, 1, 2, "priority", BillingInput{ReasoningEffort: "HIGH"})
	// priority without dedicated priority price => tierMultiplier=2, effortMultiplier=1.2 => scale=2.4
	wantIn := 1000 * 1e-6 * 2.4
	wantOut := (200*2e-6 + 300*5e-6) * 2.4
	wantCR := 200 * 0.2e-6 * 2.4
	wantTotal := wantIn + wantOut + wantCR
	if !closePrice(cost.InputCost, wantIn) || !closePrice(cost.OutputCost, wantOut) ||
		!closePrice(cost.CacheReadCost, wantCR) || !closePrice(cost.TotalCost, wantTotal) ||
		!closePrice(cost.ActualCost, wantTotal*2) {
		t.Fatalf("cost = %+v, want in=%v out=%v cr=%v total=%v", cost, wantIn, wantOut, wantCR, wantTotal)
	}
	if !closePrice(cost.InputPrice, 2e-6) || !closePrice(cost.OutputPrice, 4e-6) ||
		!closePrice(cost.CacheReadPrice, 0.4e-6) || !closePrice(cost.CacheCreationPrice, 2.5e-6) ||
		!closePrice(cost.ReasoningEffortMultiplier, 1.2) {
		t.Fatalf("unit snapshots = %+v", cost)
	}
}

func TestCalculateCost_ContextTiersOverrideLongContext(t *testing.T) {
	p := ModelPricing{
		InputPricePerToken:          1e-6,
		OutputPricePerToken:         4e-6,
		CacheReadPricePerToken:      0.1e-6,
		CacheCreationPricePerToken:  1.25e-6,
		LongContextInputThreshold:   100_000,
		LongContextInputMultiplier:  9, // should be ignored when ContextTiers matches
		LongContextOutputMultiplier: 9,
		ContextTiers: []ContextPriceTier{
			{
				AboveInputTokens:    128_000,
				InputPricePerToken:  2e-6, // 2x
				OutputPricePerToken: 6e-6, // 1.5x
				// CacheRead / CacheCreation 0 => fall back to inRatio (2x)
			},
			{
				AboveInputTokens:           256_000,
				InputPricePerToken:         3e-6, // 3x
				OutputPricePerToken:        8e-6, // 2x
				CacheReadPricePerToken:     0.4e-6,
				CacheCreationPricePerToken: 5e-6,
			},
		},
	}
	// Context = 150,000 => matches tier 0 (128k)
	c1 := CalculateCost(p, UsageTokens{InputTokens: 150_000, OutputTokens: 1000, CacheReadTokens: 0}, 1, 1)
	if !closePrice(c1.InputPrice, 2e-6) || !closePrice(c1.OutputPrice, 6e-6) ||
		!closePrice(c1.CacheReadPrice, 0.2e-6) || !closePrice(c1.CacheCreationPrice, 2.5e-6) {
		t.Fatalf("tier 128k prices = %+v", c1)
	}
	// Context = 300,000 => matches highest crossed tier (256k)
	c2 := CalculateCost(p, UsageTokens{InputTokens: 200_000, CacheReadTokens: 100_000, OutputTokens: 1000, CacheCreationTokens: 500}, 1, 1)
	if !closePrice(c2.InputPrice, 3e-6) || !closePrice(c2.OutputPrice, 8e-6) ||
		!closePrice(c2.CacheReadPrice, 0.4e-6) || !closePrice(c2.CacheCreationPrice, 5e-6) {
		t.Fatalf("tier 256k prices = %+v", c2)
	}
	wantTotal := 200_000*3e-6 + 100_000*0.4e-6 + 1000*8e-6 + 500*5e-6
	if !closePrice(c2.TotalCost, wantTotal) {
		t.Fatalf("tier 256k total = %v, want %v", c2.TotalCost, wantTotal)
	}
}

func TestCalculateCost_CacheCreation12hAndFixedEffortMultiplier(t *testing.T) {
	p := ModelPricing{
		CacheCreationPricePerToken:    1e-6,
		CacheCreation1hPricePerToken:  2e-6,
		CacheCreation12hPricePerToken: 3e-6,
	}
	// OpenAI 30m/12h split takes priority when sum matches aggregate and 12h > 0
	c := CalculateCost(p, UsageTokens{
		CacheCreationTokens:    1000,
		CacheCreation30mTokens: 400,
		CacheCreation12hTokens: 600,
	}, 1, 1)
	if want := 400*1e-6 + 600*3e-6; !closePrice(c.CacheCreationCost, want) {
		t.Fatalf("12h cache cost = %v, want %v", c.CacheCreationCost, want)
	}
	// Missing 12h price falls back to regular cache creation price
	pNo12h := ModelPricing{CacheCreationPricePerToken: 1e-6}
	cFallback := CalculateCost(pNo12h, UsageTokens{
		CacheCreationTokens:    1000,
		CacheCreation30mTokens: 400,
		CacheCreation12hTokens: 600,
	}, 1, 1)
	if !closePrice(cFallback.CacheCreationCost, 1000*1e-6) {
		t.Fatalf("fallback 12h cost = %v", cFallback.CacheCreationCost)
	}
	// Fixed billing mode reports ReasoningEffortMultiplier=1
	fixed := CalculateCostWithBillingInput(
		ModelPricing{BillingMode: BillingModePerRequest, PerRequestPrice: 0.05, ReasoningEffortMultipliers: map[string]float64{"high": 2}},
		UsageTokens{}, 1, 1, "", BillingInput{ReasoningEffort: "high"},
	)
	if fixed.ReasoningEffortMultiplier != 1 || !closePrice(fixed.TotalCost, 0.05) {
		t.Fatalf("fixed cost = %+v", fixed)
	}
}

func TestCatalogSourcesAndOverrideFields(t *testing.T) {
	cat := NewCatalog(nil)
	if p := cat.Resolve("gpt-4o"); !strings.HasPrefix(p.Source, "models.dev:openai/gpt-4o") {
		t.Fatalf("models.dev source = %q, want models.dev:openai/gpt-4o*", p.Source)
	}
	if p := cat.Resolve("claude-sonnet-4-5"); p.Source != PriceSourceLiteLLM {
		t.Fatalf("litellm source = %q, want %q", p.Source, PriceSourceLiteLLM)
	}
	if p := cat.Resolve("grok-build-0.1"); p.Source != PriceSourceFallback {
		t.Fatalf("fallback source = %q, want %q", p.Source, PriceSourceFallback)
	}
	items := cat.ListDefaults("gpt-4o")
	if len(items) == 0 || !strings.HasPrefix(items[0].Source, "models.dev:openai/gpt-4o") {
		t.Fatalf("list defaults source = %+v", items)
	}
	liteItems := cat.ListDefaults("claude-sonnet-4-5")
	if len(liteItems) == 0 || liteItems[0].Source != PriceSourceLiteLLM {
		t.Fatalf("list defaults litellm source = %+v", liteItems)
	}

	ov := pricingFromOverride(&storage.ModelPriceOverride{
		ModelName:                      "custom-model",
		InputPricePerToken:             1e-6,
		OutputPricePerToken:            2e-6,
		CacheCreationPricePerToken:     1.2e-6,
		CacheCreation1hPricePerToken:   2.4e-6,
		CacheCreation12hPricePerToken:  3.6e-6,
		ReasoningPricePerToken:         5e-6,
		ReasoningEffortMultipliersJSON: `{"high":1.5}`,
	})
	if ov.Source != PriceSourceOverride || ov.CacheCreation1hPricePerToken != 2.4e-6 ||
		ov.CacheCreation12hPricePerToken != 3.6e-6 || ov.ReasoningPricePerToken != 5e-6 ||
		ov.ReasoningEffortMultipliers["high"] != 1.5 {
		t.Fatalf("override pricing = %+v", ov)
	}
}

func TestCalculateCost_ReasoningPriceWithZeroOutputPrice(t *testing.T) {
	p := ModelPricing{
		InputPricePerToken:         1e-6,
		OutputPricePerToken:        0,
		ReasoningPricePerToken:     6e-6,
		ReasoningEffortMultipliers: map[string]float64{"high": 1.5},
	}
	tokens := UsageTokens{
		InputTokens:     1000,
		OutputTokens:    500, // 300 reasoning + 200 non-reasoning text
		ReasoningTokens: 300,
	}
	// priority without dedicated priority price => tierMultiplier=2, effortMultiplier=1.5 => scale=3
	cost := CalculateCostWithBillingInput(p, tokens, 1, 1, "priority", BillingInput{ReasoningEffort: "high"})
	wantIn := 1000 * 1e-6 * 3
	wantOut := (300 * 6e-6) * 3
	if !closePrice(cost.InputCost, wantIn) || !closePrice(cost.OutputCost, wantOut) || !closePrice(cost.TotalCost, wantIn+wantOut) {
		t.Fatalf("cost = %+v, want in=%v out=%v", cost, wantIn, wantOut)
	}
}

func TestCalculateCost_ContextTierZeroBaseUsesTierPriceAndReasoning(t *testing.T) {
	p := ModelPricing{
		InputPricePerToken: 1e-6,
		// Output / CacheRead / CacheCreation / Reasoning 基础价为 0，分档给绝对价
		ContextTiers: []ContextPriceTier{
			{
				AboveInputTokens:           100_000,
				InputPricePerToken:         2e-6,
				OutputPricePerToken:        4e-6,
				CacheReadPricePerToken:     0.3e-6,
				CacheCreationPricePerToken: 2.5e-6,
				ReasoningPricePerToken:     8e-6,
			},
		},
	}
	tokens := UsageTokens{
		InputTokens:         120_000,
		OutputTokens:        500, // 200 text + 300 reasoning
		ReasoningTokens:     300,
		CacheReadTokens:     10_000,
		CacheCreationTokens: 1_000,
	}
	cost := CalculateCost(p, tokens, 1, 1)
	wantIn := 120_000 * 2e-6
	wantOut := 200*4e-6 + 300*8e-6
	wantCR := 10_000 * 0.3e-6
	wantCC := 1_000 * 2.5e-6
	if !closePrice(cost.InputCost, wantIn) || !closePrice(cost.OutputCost, wantOut) ||
		!closePrice(cost.CacheReadCost, wantCR) || !closePrice(cost.CacheCreationCost, wantCC) ||
		!closePrice(cost.CacheCreationPrice, 2.5e-6) {
		t.Fatalf("tier zero-base cost = %+v, want in=%v out=%v cr=%v cc=%v", cost, wantIn, wantOut, wantCR, wantCC)
	}

	// models.dev tier reasoning 解析
	cat := &Catalog{defaults: map[string]ModelPricing{}, fallbacks: map[string]ModelPricing{}}
	body := []byte(`{"openai":{"models":{"tier-reason":{"cost":{"input":1,"output":2,"reasoning":4,"tiers":[{"input":2,"output":4,"reasoning":9,"tier":{"type":"context","size":128000}}]}}}}}`)
	if _, err := cat.loadModelsDev(body); err != nil {
		t.Fatal(err)
	}
	mp := cat.modelsDev["tier-reason"]
	if len(mp.ContextTiers) != 1 || !closePrice(mp.ContextTiers[0].ReasoningPricePerToken, 9e-6) {
		t.Fatalf("models.dev tier reasoning = %+v", mp.ContextTiers)
	}
}

func TestCalculateCost_Anthropic1hCacheCreationBoundaries(t *testing.T) {
	// 1h 价低于 5m 价时仍必须采用显式正数 1h 价
	pLower := ModelPricing{
		CacheCreationPricePerToken:   3e-6,
		CacheCreation1hPricePerToken: 1.5e-6,
	}
	cLower := CalculateCost(pLower, UsageTokens{
		CacheCreationTokens:   1000,
		CacheCreation5mTokens: 400,
		CacheCreation1hTokens: 600,
	}, 1, 1)
	if want := 400*3e-6 + 600*1.5e-6; !closePrice(cLower.CacheCreationCost, want) {
		t.Fatalf("1h lower than 5m: got %v, want %v", cLower.CacheCreationCost, want)
	}

	// 1h 价高于 5m 价且仅报了 1h 桶（5m 桶为 0）→ 5m 取 total - min(1h, total)
	pHigher := ModelPricing{
		CacheCreationPricePerToken:   1e-6,
		CacheCreation1hPricePerToken: 2e-6,
	}
	cPartial := CalculateCost(pHigher, UsageTokens{
		CacheCreationTokens:   1000,
		CacheCreation1hTokens: 600,
	}, 1, 1)
	if want := 400*1e-6 + 600*2e-6; !closePrice(cPartial.CacheCreationCost, want) {
		t.Fatalf("1h partial bucket: got %v, want %v", cPartial.CacheCreationCost, want)
	}

	// 5m 价为 0、1h 价 > 0
	pZero5m := ModelPricing{
		CacheCreationPricePerToken:   0,
		CacheCreation1hPricePerToken: 2e-6,
	}
	cZero5m := CalculateCost(pZero5m, UsageTokens{
		CacheCreationTokens:   1000,
		CacheCreation5mTokens: 400,
		CacheCreation1hTokens: 600,
	}, 1, 1)
	if want := 600 * 2e-6; !closePrice(cZero5m.CacheCreationCost, want) {
		t.Fatalf("zero 5m price: got %v, want %v", cZero5m.CacheCreationCost, want)
	}
}

func TestCatalog_LiteLLMReasoningFieldAndFillMissing(t *testing.T) {
	cat := &Catalog{defaults: map[string]ModelPricing{}, fallbacks: map[string]ModelPricing{}}
	raw := []byte(`{
		"litellm-reason": {
			"input_cost_per_token": 0.000001,
			"output_cost_per_token": 0.000002,
			"output_cost_per_reasoning_token": 0.000005
		},
		"both-reason": {
			"input_cost_per_token": 0.000001,
			"output_cost_per_token": 0.000002,
			"output_cost_per_reasoning_token": 0.000005,
			"reasoning_price_per_token": 0.000007
		}
	}`)
	if err := cat.loadDefaults(raw); err != nil {
		t.Fatal(err)
	}
	if got := cat.defaults["litellm-reason"].ReasoningPricePerToken; !closePrice(got, 5e-6) {
		t.Fatalf("output_cost_per_reasoning_token = %v, want 5e-6", got)
	}
	if got := cat.defaults["both-reason"].ReasoningPricePerToken; !closePrice(got, 7e-6) {
		t.Fatalf("explicit reasoning_price_per_token precedence = %v, want 7e-6", got)
	}

	// fillMissingPricing 补齐 ReasoningPricePerToken
	primary := ModelPricing{
		ModelName:           "m",
		Source:              "models.dev:google/m",
		InputPricePerToken:  1e-6,
		OutputPricePerToken: 2e-6,
	}
	extra := ModelPricing{ReasoningPricePerToken: 5e-6}
	merged := fillMissingPricing(primary, extra)
	if !closePrice(merged.ReasoningPricePerToken, 5e-6) || merged.Source != "models.dev:google/m+litellm" {
		t.Fatalf("fillMissingPricing = %+v", merged)
	}
	// primary 已有值时不覆盖
	primary.ReasoningPricePerToken = 9e-6
	merged2 := fillMissingPricing(primary, extra)
	if !closePrice(merged2.ReasoningPricePerToken, 9e-6) || merged2.Source != "models.dev:google/m" {
		t.Fatalf("fillMissingPricing must keep primary = %+v", merged2)
	}
}

func TestCalculateCost_CompleteUnitPriceSnapshots(t *testing.T) {
	// 1. 独立推理价 + 图片输出专属价 + Anthropic 1h 缓存 + 长上下文 + priority(x2) + effort(x1.5)
	pAnthropic := ModelPricing{
		InputPricePerToken:           1e-6,
		OutputPricePerToken:          2e-6,
		ReasoningPricePerToken:       5e-6,
		ImageOutputPricePerToken:     12e-6,
		CacheReadPricePerToken:       0.1e-6,
		CacheCreationPricePerToken:   1.25e-6,
		CacheCreation1hPricePerToken: 2.5e-6,
		LongContextInputThreshold:    1000,
		LongContextInputMultiplier:   2,
		LongContextOutputMultiplier:  1.5,
		ReasoningEffortMultipliers:   map[string]float64{"high": 1.5},
	}
	tokA := UsageTokens{
		InputTokens:           1200,
		OutputTokens:          600, // 200 image + 150 text + 250 reasoning
		ImageOutputTokens:     200,
		ReasoningTokens:       250,
		CacheReadTokens:       300,
		CacheCreationTokens:   500,
		CacheCreation5mTokens: 200,
		CacheCreation1hTokens: 300,
	}
	cA := CalculateCostWithBillingInput(pAnthropic, tokA, 1, 2, "priority", BillingInput{ReasoningEffort: "high"})
	// longContext: in/cache x2, out/reasoning x1.5; priority (no dedicated): tierMultiplier=2
	if !closePrice(cA.InputPrice, 1e-6*2*2) ||
		!closePrice(cA.OutputPrice, 2e-6*1.5*2) ||
		!closePrice(cA.ReasoningPrice, 5e-6*1.5*2) ||
		!closePrice(cA.ImageOutputPrice, 12e-6*2) ||
		!closePrice(cA.CacheReadPrice, 0.1e-6*2*2) ||
		!closePrice(cA.CacheCreationPrice, 1.25e-6*2*2) ||
		!closePrice(cA.CacheCreation1hPrice, 2.5e-6*2*2) ||
		cA.CacheCreation12hPrice != 0 {
		t.Fatalf("anthropic snapshots = %+v", cA)
	}
	// 仅靠快照字段 + token 计数 + effort 倍率即可完全还原 TotalCost
	reconstructedA := (float64(tokA.InputTokens)*cA.InputPrice +
		float64(150)*cA.OutputPrice +
		float64(250)*cA.ReasoningPrice +
		float64(tokA.ImageOutputTokens)*cA.ImageOutputPrice +
		float64(tokA.CacheReadTokens)*cA.CacheReadPrice +
		float64(tokA.CacheCreation5mTokens)*cA.CacheCreationPrice +
		float64(tokA.CacheCreation1hTokens)*cA.CacheCreation1hPrice) * cA.ReasoningEffortMultiplier
	if !closePrice(reconstructedA, cA.TotalCost) {
		t.Fatalf("reconstructed = %v, TotalCost = %v", reconstructedA, cA.TotalCost)
	}

	// 2. OpenAI 12h 缓存写入（显式 12h 价）+ 图片输出无专属价回退输出价 + 推理价等于输出价（ReasoningPrice 应为 0）
	pOpenAI := ModelPricing{
		InputPricePerToken:            1e-6,
		OutputPricePerToken:           4e-6,
		ReasoningPricePerToken:        4e-6, // 与输出价相等 → 不单独拆计
		CacheCreationPricePerToken:    1.5e-6,
		CacheCreation12hPricePerToken: 3e-6,
	}
	tokO := UsageTokens{
		InputTokens:            100,
		OutputTokens:           300, // 100 image + 200 text (50 reasoning)
		ImageOutputTokens:      100,
		ReasoningTokens:        50,
		CacheCreationTokens:    500,
		CacheCreation30mTokens: 200,
		CacheCreation12hTokens: 300,
	}
	cO := CalculateCostWithServiceTier(pOpenAI, tokO, 1, 1, "flex")
	if cO.ReasoningPrice != 0 ||
		!closePrice(cO.ImageOutputPrice, 4e-6*0.5) ||
		cO.CacheCreation1hPrice != 0 ||
		!closePrice(cO.CacheCreation12hPrice, 3e-6*0.5) ||
		!closePrice(cO.CacheCreationPrice, 1.5e-6*0.5) {
		t.Fatalf("openai 12h snapshots = %+v", cO)
	}

	// 3. OpenAI 12h 桶生效但未配 12h 专属价：回退普通缓存写入价（含 tierMultiplier）
	pOpenAIFallback := ModelPricing{
		InputPricePerToken:         1e-6,
		OutputPricePerToken:        4e-6,
		CacheCreationPricePerToken: 1.5e-6,
	}
	cOF := CalculateCostWithServiceTier(pOpenAIFallback, UsageTokens{
		CacheCreationTokens:    500,
		CacheCreation30mTokens: 200,
		CacheCreation12hTokens: 300,
	}, 1, 1, "priority")
	if cOF.ReasoningPrice != 0 || cOF.ImageOutputPrice != 0 || cOF.CacheCreation1hPrice != 0 ||
		!closePrice(cOF.CacheCreation12hPrice, 1.5e-6*2) {
		t.Fatalf("openai 12h fallback snapshots = %+v", cOF)
	}

	// 4. 普通文本请求（无推理 token / 无图 / 无 1h/12h 缓存）：4 个扩展单价快照均为 0
	cPlain := CalculateCost(pAnthropic, UsageTokens{InputTokens: 100, OutputTokens: 50}, 1, 1)
	if cPlain.ReasoningPrice != 0 || cPlain.ImageOutputPrice != 0 || cPlain.CacheCreation1hPrice != 0 || cPlain.CacheCreation12hPrice != 0 {
		t.Fatalf("plain request should zero unused snapshots: %+v", cPlain)
	}
}
