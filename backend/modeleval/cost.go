package modeleval

import (
	"context"
	"fmt"
	"sort"
	"unicode/utf8"

	"github.com/bejix/upstream-ops/backend/gateway/pricing"
	"github.com/bejix/upstream-ops/backend/storage"
)

// Pricer 模型价格（由 pricing.Catalog 实现）。
type Pricer interface {
	Resolve(model string) pricing.ModelPricing
}

// ComboHistory 同组合最近一次用量（由 storage.ModelEvals 实现）。
type ComboHistory interface {
	LastComboUsage(comboKey string) (*storage.ModelEvalResult, error)
}

// promptOverheadTokens 每次请求在提示词之外的估算开销（角色、格式等）。
const promptOverheadTokens = 16

// approxPromptTokens 粗估提示词 token：按字符数计（中文约 1 字 1 token，英文偏保守）。
func approxPromptTokens(p PromptSpec) int {
	return utf8.RuneCountInString(p.System) + utf8.RuneCountInString(p.User) + promptOverheadTokens
}

// ItemEstimate 单个组合的预估。
type ItemEstimate struct {
	Model        string  `json:"model"`
	CaseKey      string  `json:"case_key"`
	Protocol     string  `json:"protocol"`
	Effort       string  `json:"effort"`
	InputTokens  int     `json:"input_tokens"`
	OutputTokens int     `json:"output_tokens"`
	Cost         float64 `json:"cost"`
	FromHistory  bool    `json:"from_history"`
	Priced       bool    `json:"priced"`
}

// Estimate 一次运行的预估。
type Estimate struct {
	Items       int     `json:"items"`
	MaxItems    int     `json:"max_items"`
	TotalCost   float64 `json:"total_cost"`
	FromHistory int     `json:"from_history"`
	// Unpriced 定价目录里查不到 token 单价的模型（按 0 计入，运行中仍按实际费用累计）
	Unpriced []string `json:"unpriced_models"`
	// Groups 按 模型 × 用例 × 协议 × 强度 汇总（重复次数已乘入）
	Groups         []ItemEstimate `json:"groups"`
	MaxCostUSD     float64        `json:"max_cost_usd"`
	ExceedsMaxCost bool           `json:"exceeds_max_cost"`
	DailyBudgetUSD float64        `json:"daily_budget_usd"`
	DailySpentUSD  float64        `json:"daily_spent_usd"`
	ExceedsDaily   bool           `json:"exceeds_daily_budget"`
	HighCostEffort bool           `json:"high_cost_effort"`
}

// hasPricing 判断价目是否具备可计费价格（与网关计费语义一致）。
func hasPricing(p pricing.ModelPricing) bool {
	if p.BillingMode == pricing.BillingModePerRequest {
		if p.PerRequestPrice > 0 {
			return true
		}
		for _, tier := range p.RequestTiers {
			if tier.PerRequestPrice > 0 {
				return true
			}
		}
		return false
	}
	if p.HasTokenPrice() {
		return true
	}
	for _, tier := range p.ContextTiers {
		if tier.InputPricePerToken > 0 || tier.OutputPricePerToken > 0 || tier.ReasoningPricePerToken > 0 {
			return true
		}
	}
	return false
}

// priceTokens 复用网关计费逻辑计算费用（含推理等级倍率、长上下文分档、独立推理价、按次计费）。
// 返回 (费用, 是否有价)。
func priceTokens(p pricing.ModelPricing, in, out, reasoning int, effort string, reqCount int) (float64, bool) {
	if !hasPricing(p) {
		return 0, false
	}
	if reqCount <= 0 {
		reqCount = 1
	}
	breakdown := pricing.CalculateCostWithBillingInput(
		p,
		pricing.UsageTokens{
			InputTokens:     in,
			OutputTokens:    out,
			ReasoningTokens: reasoning,
		},
		1, 1, "",
		pricing.BillingInput{
			RequestCount:    reqCount,
			ReasoningEffort: effort,
		},
	)
	return breakdown.TotalCost, true
}

// estimateItem 预估单个组合（comboKey 维度）：优先查一次历史整项用量，命中后不再按 PromptSpec 重复叠加；
// 无历史时遍历 prompts 逐个粗估并累加（per-request 每个 prompt 各计一次）。
func estimateItem(pricer Pricer, history ComboHistory, it Item, comboKey string) (ItemEstimate, error) {
	est := ItemEstimate{Model: it.Model, CaseKey: it.Case.Key, Protocol: it.Protocol, Effort: it.Effort}
	exec, err := ExecutorFor(it.Case)
	if err != nil {
		return est, err
	}
	var p pricing.ModelPricing
	if pricer != nil {
		p = pricer.Resolve(it.Model)
	}
	var last *storage.ModelEvalResult
	if history != nil {
		last, _ = history.LastComboUsage(comboKey)
	}
	if last != nil {
		est.InputTokens = last.InputTokens + last.CacheReadTokens
		est.OutputTokens = last.OutputTokens
		est.FromHistory = true
		if pricer != nil {
			reqCount := 1
			if p.BillingMode == pricing.BillingModePerRequest {
				prompts, err := exec.Prompts(context.Background(), it.Case)
				if err != nil {
					return est, fmt.Errorf("用例 %s：%w", it.Case.Key, err)
				}
				if len(prompts) > 0 {
					reqCount = len(prompts)
				}
			}
			est.Cost, est.Priced = priceTokens(p, est.InputTokens, est.OutputTokens, last.ReasoningTokens, it.Effort, reqCount)
		}
		return est, nil
	}
	prompts, err := exec.Prompts(context.Background(), it.Case)
	if err != nil {
		return est, fmt.Errorf("用例 %s：%w", it.Case.Key, err)
	}
	if len(prompts) == 0 {
		return est, nil
	}
	if pricer != nil {
		est.Priced = true
	}
	for _, prompt := range prompts {
		in := approxPromptTokens(prompt)
		out := effectiveMaxTokens(prompt)
		est.InputTokens += in
		est.OutputTokens += out
		if pricer != nil {
			cost, priced := priceTokens(p, in, out, 0, it.Effort, 1)
			est.Cost += cost
			est.Priced = est.Priced && priced
		}
	}
	return est, nil
}

// EstimateItems 预估整批组合的费用，并返回每个组合的预估值（与 items 下标对应）。
func EstimateItems(pricer Pricer, history ComboHistory, items []Item) (*Estimate, []float64, error) {
	out := &Estimate{Items: len(items), Unpriced: []string{}, Groups: []ItemEstimate{}}
	per := make([]float64, len(items))
	unpriced := map[string]bool{}
	groups := map[string]*ItemEstimate{}
	var order []string
	cache := map[string]ItemEstimate{}
	for i, it := range items {
		if IsHighCostEffort(it.Effort) {
			out.HighCostEffort = true
		}
		key := ComboKey(it.Model, it.Case.Key, it.Protocol, it.Effort)
		est, ok := cache[key]
		if !ok {
			var err error
			est, err = estimateItem(pricer, history, it, key)
			if err != nil {
				return nil, nil, err
			}
			cache[key] = est
		}
		per[i] = est.Cost
		out.TotalCost += est.Cost
		if est.FromHistory {
			out.FromHistory++
		}
		if !est.Priced {
			unpriced[it.Model] = true
		}
		if g, ok := groups[key]; ok {
			g.InputTokens += est.InputTokens
			g.OutputTokens += est.OutputTokens
			g.Cost += est.Cost
		} else {
			cp := est
			groups[key] = &cp
			order = append(order, key)
		}
	}
	for _, k := range order {
		out.Groups = append(out.Groups, *groups[k])
	}
	for m := range unpriced {
		out.Unpriced = append(out.Unpriced, m)
	}
	sort.Strings(out.Unpriced)
	return out, per, nil
}
