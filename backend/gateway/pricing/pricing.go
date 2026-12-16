// Package pricing 模型价目与计费：内置价目（default_prices.json）+ 远程同步 + 数据库价格覆盖 + 家族回退，
// 以及按 token / 按次 / 图片 / 视频计算单次请求费用。网关在记用量时调用。
package pricing

// 价格来源标签（写入 ModelPricing.Source 与使用记录）。
const (
	PriceSourceOverride  = "override"
	PriceSourceModelsDev = "models.dev"
	PriceSourceLiteLLM   = "litellm"
	PriceSourceFallback  = "fallback"
)

// ContextPriceTier 上下文长度分档的绝对单价：输入上下文（输入 + 缓存读写）超过 AboveInputTokens 时，
// 整次请求按本档计价；某项为 0 表示按输入单价（推理按输出单价）的同比例放大。
type ContextPriceTier struct {
	AboveInputTokens           int
	InputPricePerToken         float64
	OutputPricePerToken        float64
	CacheReadPricePerToken     float64
	CacheCreationPricePerToken float64
	ReasoningPricePerToken     float64
}

// ModelPricing per-token USD 单价。
type ModelPricing struct {
	ModelName string
	// Source 价格来源：override / models.dev:<平台>/<模型>[+litellm] / litellm / fallback
	Source                             string
	BillingMode                        BillingMode
	InputPricePerToken                 float64
	InputPricePerTokenPriority         float64
	OutputPricePerToken                float64
	OutputPricePerTokenPriority        float64
	CacheCreationPricePerToken         float64
	CacheCreationPricePerTokenPriority float64
	CacheCreation1hPricePerToken       float64
	// CacheCreation12hPricePerToken OpenAI 12h 缓存写入；0 表示按普通缓存写入价。
	CacheCreation12hPricePerToken  float64
	CacheReadPricePerToken         float64
	CacheReadPricePerTokenPriority float64
	ImageInputPricePerToken        float64
	ImageOutputPricePerToken       float64
	LongContextInputThreshold      int
	LongContextInputMultiplier     float64
	LongContextOutputMultiplier    float64
	// LongContextThresholdInclusive 输入 token 达到阈值就进长上下文档（xAI 的口径）；其余厂商是严格大于
	LongContextThresholdInclusive bool
	// ContextTiers 绝对价分档（models.dev tiers），有值时优先于 LongContext* 倍数。
	ContextTiers []ContextPriceTier
	// ReasoningPricePerToken 推理 token 单价；0 或等于输出价时推理 token 按输出价计。
	ReasoningPricePerToken float64
	// ReasoningEffortMultipliers 按推理等级（小写）的整单倍率；未配置的等级按 1 倍。
	ReasoningEffortMultipliers map[string]float64
	PerRequestPrice            float64
	RequestTiers               []Tier
	ImagePrice1K               float64
	ImagePrice2K               float64
	ImagePrice4K               float64
	VideoPrice480P             float64
	VideoPrice720P             float64
	VideoPrice1080P            float64
	OutputPricePerImage        float64
	// FirstTierUpTo 只用于参考价目表：条目只有分档定价，这里的单价取的是最低一档，档位上限（输入 token 数）
	FirstTierUpTo int
}

type BillingMode string

const (
	BillingModeToken      BillingMode = "token"
	BillingModePerRequest BillingMode = "per_request"
	BillingModeImage      BillingMode = "image"
	BillingModeVideo      BillingMode = "video"
)

// Tier 是按次计费的尺寸标签或上下文窗口分层价格。
// MaxTokens 为 nil 时表示无上限；TierLabel 优先用于图片/视频尺寸匹配。
type Tier struct {
	TierLabel       string  `json:"tier_label"`
	MinTokens       int     `json:"min_tokens"`
	MaxTokens       *int    `json:"max_tokens,omitempty"`
	PerRequestPrice float64 `json:"per_request_price"`
}

// HasTokenPrice 是否具备 token 计费单价（对齐 sub2api TokenPricingAbsent 语义），
// 覆盖基础单价、独立推理单价与上下文分档单价（基础为 0、仅 ContextTiers 有正价的模型同样有效）。
func (p ModelPricing) HasTokenPrice() bool {
	if p.InputPricePerToken > 0 || p.OutputPricePerToken > 0 ||
		p.CacheCreationPricePerToken > 0 || p.CacheReadPricePerToken > 0 ||
		p.ReasoningPricePerToken > 0 {
		return true
	}
	for _, t := range p.ContextTiers {
		if t.InputPricePerToken > 0 || t.OutputPricePerToken > 0 ||
			t.CacheReadPricePerToken > 0 || t.CacheCreationPricePerToken > 0 ||
			t.ReasoningPricePerToken > 0 {
			return true
		}
	}
	return false
}
