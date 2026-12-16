package pricing

import (
	"encoding/json"
	"fmt"
	"strings"
)

// UsageTokens token 计数。
//
// 约定（对齐 sub2api RecordUsage）：
//   - 从 OpenAI（Chat / Responses）解析时 InputTokens 是「总输入」（含 cache 明细），
//     落库 / 计费前要调用 SplitOpenAIUsageBuckets，使 InputTokens 与 CacheRead / CacheCreation 互斥；
//   - 从 Anthropic / Gemini 解析出来的已经互斥，不能再拆（否则输入被少算）
type UsageTokens struct {
	InputTokens           int
	OutputTokens          int
	CacheCreationTokens   int
	CacheReadTokens       int
	CacheCreation5mTokens int
	CacheCreation1hTokens int
	// OpenAI 缓存写入 TTL 拆分：30m 与 12h 互斥，合计等于 CacheCreationTokens 时才按 TTL 计价
	CacheCreation30mTokens int
	CacheCreation12hTokens int
	ImageOutputTokens      int
	// ReasoningTokens 来自 completion_tokens_details.reasoning_tokens，包含在 OutputTokens 内；
	// 只有价目带有不同于输出价的推理单价时才单独计费。
	ReasoningTokens int
}

// SplitOpenAIUsageBuckets 对齐 sub2api：
//
//	OpenAI 的 prompt_tokens / input_tokens 是总输入，通常已包含 cache_read / cache_creation。
//	拆成互斥桶后再计费与落库，避免缓存部分既算「输入」又算「读/写缓存」。
//
//	actualInput = max(0, totalInput - cacheRead - cacheCreation)
func SplitOpenAIUsageBuckets(raw UsageTokens) UsageTokens {
	out := raw
	actual := raw.InputTokens - raw.CacheReadTokens - raw.CacheCreationTokens
	if actual < 0 {
		actual = 0
	}
	out.InputTokens = actual
	return out
}

// CostBreakdown 费用拆分。
type CostBreakdown struct {
	InputCost         float64
	ImageInputCost    float64
	OutputCost        float64
	CacheCreationCost float64
	CacheReadCost     float64
	ImageOutputCost   float64
	TotalCost         float64
	ActualCost        float64
	BillingMode       string
	// 实际生效的 token 单价（USD/token，已含长上下文分档与 service tier；不含账号计费倍率与推理等级倍率）
	InputPrice         float64
	OutputPrice        float64
	CacheReadPrice     float64
	CacheCreationPrice float64
	// ReasoningPrice 独立推理单价；仅在推理 token 实际按独立单价计费（>0 且与输出价不同）时记录，否则为 0（按输出价计或无推理 token）。
	ReasoningPrice float64
	// ImageOutputPrice 图片输出 token 的实际生效单价（专属图片输出价或回退输出价，含 service tier）；无图片输出 token 时为 0。
	ImageOutputPrice float64
	// CacheCreation1hPrice Anthropic 1h 缓存写入桶生效时的实际单价（已含长上下文与 service tier）；未走 1h 桶时为 0。
	CacheCreation1hPrice float64
	// CacheCreation12hPrice OpenAI 12h 缓存写入桶生效时的实际单价（12h 价或回退普通缓存写入价，已含长上下文与 service tier）；未走 12h 桶时为 0。
	CacheCreation12hPrice float64
	// ReasoningEffortMultiplier 按推理等级应用的整单倍率（未配置为 1）
	ReasoningEffortMultiplier float64
}

// Cost 按本价目与 token 桶计算费用；见 CalculateCost。
func (p ModelPricing) Cost(tokens UsageTokens, rateMultiplier, billingRateMultiplier float64) CostBreakdown {
	return CalculateCost(p, tokens, rateMultiplier, billingRateMultiplier)
}

// CalculateCost base = tokens * unit_price；actual = base × 账号计费倍率。
//
// tokens 应为已 SplitOpenAIUsageBuckets 的互斥桶：
// 输入 / 缓存读 / 缓存写 / 输出 各自乘单价，不再把 cache 算进普通输入。
//
// rateMultiplier / billingRateMultiplier 语义：二者均为源分组倍率换算结果
// （原值时即源 ratio，不是强制 1）。优先用 billingRateMultiplier 作为账号计费倍率；
// 无效时回退 rateMultiplier。只乘一次，避免「有效倍率 × 计费倍率」双重放大。
func CalculateCost(p ModelPricing, tokens UsageTokens, rateMultiplier, billingRateMultiplier float64) CostBreakdown {
	return CalculateCostWithServiceTier(p, tokens, rateMultiplier, billingRateMultiplier, "")
}

// CalculateCostWithServiceTier 对齐 sub2api：priority 优先使用表中专属价格，
// 没有专属价格时 priority ×2、flex ×0.5；长上下文对输入侧和输出侧分别加价。
func CalculateCostWithServiceTier(p ModelPricing, tokens UsageTokens, rateMultiplier, billingRateMultiplier float64, serviceTier string) CostBreakdown {
	return CalculateCostWithBillingInput(p, tokens, rateMultiplier, billingRateMultiplier, serviceTier, BillingInput{})
}

// BillingInput 携带按次、图片、视频模式需要的请求参数。
type BillingInput struct {
	RequestCount         int
	SizeTier             string
	VideoDurationSeconds int
	EndpointMode         BillingMode
	// ImageModel Responses 请求带了生图工具时，出图按哪个模型计价（工具里的 model，没写默认 gpt-image-2）。
	// 只有响应里真的出了图才按图片计费（见 WithResponse），对齐 sub2api。
	ImageModel string
	// ReasoningEffort 本次请求生效的推理等级，用于 ReasoningEffortMultipliers。
	ReasoningEffort string
}

// CalculateCostWithBillingInput 统一覆盖 token / per_request / image / video 四种计费模式。
func CalculateCostWithBillingInput(p ModelPricing, tokens UsageTokens, rateMultiplier, billingRateMultiplier float64, serviceTier string, input BillingInput) CostBreakdown {
	accountRate := billingRateMultiplier
	if accountRate <= 0 {
		accountRate = rateMultiplier
	}
	if accountRate <= 0 {
		accountRate = 1
	}
	count := input.RequestCount
	if count <= 0 {
		count = 1
	}
	switch p.BillingMode {
	case BillingModePerRequest:
		unit := requestUnitPrice(p, input.SizeTier, tokens.InputTokens+tokens.CacheCreationTokens+tokens.CacheReadTokens)
		return fixedCost(unit*float64(count), accountRate, BillingModePerRequest)
	case BillingModeImage:
		return fixedCost(imageUnitPrice(p, input.SizeTier)*float64(count), accountRate, BillingModeImage)
	case BillingModeVideo:
		duration := normalizeVideoDuration(input.VideoDurationSeconds)
		return fixedCost(videoUnitPrice(p, input.SizeTier)*float64(duration)*float64(count), accountRate, BillingModeVideo)
	}
	effortMultiplier := p.reasoningEffortMultiplier(input.ReasoningEffort)

	inPrice, outPrice := p.InputPricePerToken, p.OutputPricePerToken
	cacheCreatePrice, cacheReadPrice := p.CacheCreationPricePerToken, p.CacheReadPricePerToken
	reasoningPrice := p.ReasoningPricePerToken
	tierMultiplier := 1.0
	if strings.EqualFold(strings.TrimSpace(serviceTier), "priority") &&
		(p.InputPricePerTokenPriority > 0 || p.OutputPricePerTokenPriority > 0 ||
			p.CacheCreationPricePerTokenPriority > 0 || p.CacheReadPricePerTokenPriority > 0) {
		if p.InputPricePerTokenPriority > 0 {
			inPrice = p.InputPricePerTokenPriority
		}
		if p.OutputPricePerTokenPriority > 0 {
			if p.OutputPricePerToken > 0 && reasoningPrice > 0 {
				reasoningPrice *= p.OutputPricePerTokenPriority / p.OutputPricePerToken
			}
			outPrice = p.OutputPricePerTokenPriority
		}
		if p.CacheCreationPricePerTokenPriority > 0 {
			cacheCreatePrice = p.CacheCreationPricePerTokenPriority
		}
		if p.CacheReadPricePerTokenPriority > 0 {
			cacheReadPrice = p.CacheReadPricePerTokenPriority
		}
	} else {
		switch strings.ToLower(strings.TrimSpace(serviceTier)) {
		case "priority":
			tierMultiplier = 2
		case "flex":
			tierMultiplier = .5
		}
	}

	contextTokens := tokens.InputTokens + tokens.CacheCreationTokens + tokens.CacheReadTokens
	overThreshold := contextTokens > p.LongContextInputThreshold
	if p.LongContextThresholdInclusive {
		overThreshold = contextTokens >= p.LongContextInputThreshold
	}
	longContext := p.LongContextInputThreshold > 0 && overThreshold &&
		(p.LongContextInputMultiplier > 1 || p.LongContextOutputMultiplier > 1)
	cacheMultiplier := 1.0
	if tier, ok := p.contextTierFor(contextTokens); ok {
		// 绝对价分档：基础价 > 0 时按「档价 / 基础价」比例作用到当前单价（保留 priority 专属价比例）；
		// 基础价 == 0 且档价 > 0 时直接采用档价（简化处理，避免 0 * ratio 丢弃分档价格）。
		inRatio := priceRatio(tier.InputPricePerToken, p.InputPricePerToken, 1)
		outRatio := priceRatio(tier.OutputPricePerToken, p.OutputPricePerToken, inRatio)
		inPrice = applyContextTierPrice(inPrice, p.InputPricePerToken, tier.InputPricePerToken, 1)
		outPrice = applyContextTierPrice(outPrice, p.OutputPricePerToken, tier.OutputPricePerToken, inRatio)
		cacheReadPrice = applyContextTierPrice(cacheReadPrice, p.CacheReadPricePerToken, tier.CacheReadPricePerToken, inRatio)
		if tier.CacheCreationPricePerToken > 0 && p.CacheCreationPricePerToken == 0 {
			cacheCreatePrice = tier.CacheCreationPricePerToken
			cacheMultiplier = 1
		} else {
			cacheMultiplier = priceRatio(tier.CacheCreationPricePerToken, p.CacheCreationPricePerToken, inRatio)
		}
		reasoningPrice = applyContextTierPrice(reasoningPrice, p.ReasoningPricePerToken, tier.ReasoningPricePerToken, outRatio)
	} else if longContext {
		if p.LongContextInputMultiplier > 0 {
			inPrice *= p.LongContextInputMultiplier
			cacheReadPrice *= p.LongContextInputMultiplier
			cacheMultiplier = p.LongContextInputMultiplier
		}
		if p.LongContextOutputMultiplier > 0 {
			outPrice *= p.LongContextOutputMultiplier
			reasoningPrice *= p.LongContextOutputMultiplier
		}
	}

	imageOutputTokens := tokens.ImageOutputTokens
	textOutputTokens := tokens.OutputTokens - imageOutputTokens
	if textOutputTokens < 0 {
		textOutputTokens = 0
	}
	in := float64(tokens.InputTokens) * inPrice
	out := float64(textOutputTokens) * outPrice
	// 推理单价与输出价不同（含输出价为 0 但推理价 > 0 的情形）时，从文本输出中拆出推理 token 单独计价；
	// 下方统一乘以 tierMultiplier * effortMultiplier。
	effectiveReasoningPrice := 0.0
	if reasoningPrice > 0 && tokens.ReasoningTokens > 0 && reasoningPrice != outPrice {
		reasoning := min(tokens.ReasoningTokens, textOutputTokens)
		out = float64(textOutputTokens-reasoning)*outPrice + float64(reasoning)*reasoningPrice
		if reasoning > 0 {
			effectiveReasoningPrice = reasoningPrice * tierMultiplier
		}
	}
	imgPrice := p.ImageOutputPricePerToken
	if imgPrice <= 0 {
		imgPrice = outPrice
	}
	img := float64(imageOutputTokens) * imgPrice
	effectiveImageOutputPrice := 0.0
	if imageOutputTokens > 0 {
		effectiveImageOutputPrice = imgPrice * tierMultiplier
	}
	cc, eff1h, eff12h := cacheCreationCostWithPrices(tokens, cacheCreatePrice, p.CacheCreation1hPricePerToken, p.CacheCreation12hPricePerToken, cacheMultiplier)
	cr := float64(tokens.CacheReadTokens) * cacheReadPrice
	scale := tierMultiplier * effortMultiplier
	in *= scale
	out *= scale
	img *= scale
	cc *= scale
	cr *= scale
	total := in + out + cc + cr + img
	return CostBreakdown{
		InputCost:                 in,
		OutputCost:                out,
		CacheCreationCost:         cc,
		CacheReadCost:             cr,
		ImageOutputCost:           img,
		TotalCost:                 total,
		ActualCost:                total * accountRate,
		BillingMode:               string(BillingModeToken),
		InputPrice:                inPrice * tierMultiplier,
		OutputPrice:               outPrice * tierMultiplier,
		CacheReadPrice:            cacheReadPrice * tierMultiplier,
		CacheCreationPrice:        cacheCreatePrice * cacheMultiplier * tierMultiplier,
		ReasoningPrice:            effectiveReasoningPrice,
		ImageOutputPrice:          effectiveImageOutputPrice,
		CacheCreation1hPrice:      eff1h * tierMultiplier,
		CacheCreation12hPrice:     eff12h * tierMultiplier,
		ReasoningEffortMultiplier: effortMultiplier,
	}
}

// reasoningEffortMultiplier 按推理等级取整单倍率；未配置或非正数时为 1。
func (p ModelPricing) reasoningEffortMultiplier(effort string) float64 {
	effort = strings.ToLower(strings.TrimSpace(effort))
	if effort == "" {
		return 1
	}
	if m, ok := p.ReasoningEffortMultipliers[effort]; ok && m > 0 {
		return m
	}
	return 1
}

// ParseReasoningEffortMultipliers 解析 {"high":1.2} 形式的推理等级倍率；空串返回 nil。
func ParseReasoningEffortMultipliers(raw string) (map[string]float64, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var m map[string]float64
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		return nil, err
	}
	out := make(map[string]float64, len(m))
	for k, v := range m {
		key := strings.ToLower(strings.TrimSpace(k))
		if key == "" || v <= 0 {
			return nil, fmt.Errorf("invalid multiplier for %q", k)
		}
		out[key] = v
	}
	return out, nil
}

// contextTierFor 返回输入上下文超过阈值的最高一档。
func (p ModelPricing) contextTierFor(contextTokens int) (ContextPriceTier, bool) {
	for i := len(p.ContextTiers) - 1; i >= 0; i-- {
		if contextTokens > p.ContextTiers[i].AboveInputTokens {
			return p.ContextTiers[i], true
		}
	}
	return ContextPriceTier{}, false
}

// priceRatio 档价相对基础价的倍数；任一侧缺失时用 fallback。
func priceRatio(tierPrice, basePrice, fallback float64) float64 {
	if tierPrice > 0 && basePrice > 0 {
		return tierPrice / basePrice
	}
	return fallback
}

// applyContextTierPrice 把分档绝对价应用到当前单价（可能已含 priority 专属价）：
// 档价 > 0 且基础价 > 0 时按「档价 / 基础价」缩放以保留 priority 比例；
// 基础价为 0 且档价 > 0 时直接采用档价；档价为 0 时回退 fallbackRatio。
func applyContextTierPrice(current, base, tierPrice, fallbackRatio float64) float64 {
	if tierPrice > 0 {
		if base > 0 {
			return current * (tierPrice / base)
		}
		return tierPrice
	}
	return current * fallbackRatio
}

func fixedCost(total, rate float64, mode BillingMode) CostBreakdown {
	return CostBreakdown{
		TotalCost:                 total,
		ActualCost:                total * rate,
		BillingMode:               string(mode),
		ReasoningEffortMultiplier: 1,
	}
}

func requestUnitPrice(p ModelPricing, tier string, contextTokens int) float64 {
	for _, item := range p.RequestTiers {
		if item.PerRequestPrice <= 0 || !strings.EqualFold(strings.TrimSpace(item.TierLabel), strings.TrimSpace(tier)) || strings.TrimSpace(tier) == "" {
			continue
		}
		return item.PerRequestPrice
	}
	for _, item := range p.RequestTiers {
		if item.PerRequestPrice > 0 && contextTokens > item.MinTokens && (item.MaxTokens == nil || contextTokens <= *item.MaxTokens) {
			return item.PerRequestPrice
		}
	}
	return p.PerRequestPrice
}

func imageUnitPrice(p ModelPricing, tier string) float64 {
	switch normalizeImageTier(tier) {
	case "4K":
		if p.ImagePrice4K > 0 {
			return p.ImagePrice4K
		}
	case "2K":
		if p.ImagePrice2K > 0 {
			return p.ImagePrice2K
		}
	default:
		if p.ImagePrice1K > 0 {
			return p.ImagePrice1K
		}
	}
	if price, ok := defaultGrokImagePrice(p.ModelName, normalizeImageTier(tier)); ok {
		return price
	}
	modelPrice := p.OutputPricePerImage
	if modelPrice <= 0 {
		modelPrice = .134
	}
	switch normalizeImageTier(tier) {
	case "4K":
		return modelPrice * 2
	case "2K":
		return modelPrice * 1.5
	default:
		return modelPrice
	}
}

func videoUnitPrice(p ModelPricing, resolution string) float64 {
	switch normalizeVideoResolution(resolution) {
	case "1080p":
		if p.VideoPrice1080P > 0 {
			return p.VideoPrice1080P
		}
	case "720p":
		if p.VideoPrice720P > 0 {
			return p.VideoPrice720P
		}
	default:
		if p.VideoPrice480P > 0 {
			return p.VideoPrice480P
		}
	}
	if price, ok := defaultGrokVideoPrice(p.ModelName, normalizeVideoResolution(resolution)); ok {
		return price
	}
	return imageUnitPrice(p, "2K")
}

func defaultGrokImagePrice(model, tier string) (float64, bool) {
	model = strings.ToLower(strings.TrimSpace(model))
	quality := model == "grok-imagine-image-quality"
	if !quality && model != "grok-imagine" && model != "grok-imagine-image" && model != "grok-imagine-edit" {
		return 0, false
	}
	if quality {
		if tier == "1K" {
			return .05, true
		}
		return .07, true
	}
	return .02, true
}

func defaultGrokVideoPrice(model, resolution string) (float64, bool) {
	model = strings.ToLower(strings.TrimSpace(model))
	if strings.HasPrefix(model, "grok-imagine-video-1.5") {
		switch resolution {
		case "1080p":
			return .25, true
		case "720p":
			return .14, true
		default:
			return .08, true
		}
	}
	if strings.HasPrefix(model, "grok-imagine-video") {
		if resolution == "480p" {
			return .05, true
		}
		return .07, true
	}
	return 0, false
}

func normalizeImageTier(raw string) string {
	v := strings.ToLower(strings.TrimSpace(raw))
	switch {
	case strings.Contains(v, "4k"), strings.Contains(v, "4096"):
		return "4K"
	case strings.Contains(v, "2k"), strings.Contains(v, "1536"), strings.Contains(v, "2048"):
		return "2K"
	default:
		return "1K"
	}
}

func normalizeVideoResolution(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1080", "1080p", "fhd", "full_hd", "full-hd":
		return "1080p"
	case "720", "720p", "hd":
		return "720p"
	default:
		return "480p"
	}
}

func normalizeVideoDuration(seconds int) int {
	if seconds <= 0 {
		return 8
	}
	if seconds > 15 {
		return 15
	}
	return seconds
}

// cacheCreationCostWithPrices 缓存写入费用与生效的 1h / 12h 单价（未乘 tierMultiplier / effortMultiplier）：
// OpenAI 30m/12h 拆分（两桶互斥且合计等于总写入）优先，其次 Anthropic 5m/1h（显式正数 1h 价即使低于普通写入价也采用），
// 最后按总写入 × 普通写入价。未命中对应 TTL 分桶时对应生效单价返回 0。
func cacheCreationCostWithPrices(tokens UsageTokens, price5m, price1h, price12h, multiplier float64) (cost, eff1h, eff12h float64) {
	if a, b := tokens.CacheCreation30mTokens, tokens.CacheCreation12hTokens; tokens.CacheCreationTokens > 0 &&
		a >= 0 && b >= 0 && a+b == tokens.CacheCreationTokens && b > 0 {
		long := price5m
		if price12h > 0 {
			long = price12h
		}
		return (float64(a)*price5m + float64(b)*long) * multiplier, 0, long * multiplier
	}
	if price1h > 0 && tokens.CacheCreation1hTokens > 0 {
		total := tokens.CacheCreationTokens
		var tokens5m, tokens1h int
		switch {
		case total <= 0:
			tokens5m = max(tokens.CacheCreation5mTokens, 0)
			tokens1h = tokens.CacheCreation1hTokens
		case tokens.CacheCreation5mTokens >= 0 && tokens.CacheCreation5mTokens+tokens.CacheCreation1hTokens == total:
			tokens5m = tokens.CacheCreation5mTokens
			tokens1h = tokens.CacheCreation1hTokens
		default:
			tokens1h = min(tokens.CacheCreation1hTokens, total)
			tokens5m = total - tokens1h
		}
		return (float64(tokens5m)*price5m + float64(tokens1h)*price1h) * multiplier, price1h * multiplier, 0
	}
	return float64(tokens.CacheCreationTokens) * price5m * multiplier, 0, 0
}

func cacheCreationCost(tokens UsageTokens, price5m, price1h, price12h, multiplier float64) float64 {
	cost, _, _ := cacheCreationCostWithPrices(tokens, price5m, price1h, price12h, multiplier)
	return cost
}
