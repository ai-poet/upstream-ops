package modeleval

import (
	"context"
	"fmt"
	"sort"
	"strings"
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

// Estimate 一次运行的预估（基于模型价目表标准价，不含路由/分组计费倍率）。
type Estimate struct {
	Items       int     `json:"items"`
	MaxItems    int     `json:"max_items"`
	TotalCost   float64 `json:"total_cost"`
	FromHistory int     `json:"from_history"`
	// Unpriced 定价目录里查不到 token 单价的模型（按 0 计入，运行中仍按实际费用累计）
	Unpriced []string `json:"unpriced_models"`
	// Groups 按 模型 × 用例 × 协议 × 强度 汇总（重复次数已乘入）
	Groups           []ItemEstimate `json:"groups"`
	MaxCostUSD       float64        `json:"max_cost_usd"`
	ExceedsMaxCost   bool           `json:"exceeds_max_cost"`
	DailyBudgetUSD   float64        `json:"daily_budget_usd"`
	DailySpentUSD    float64        `json:"daily_spent_usd"`
	DailyReservedUSD float64        `json:"daily_reserved_usd"`
	ExceedsDaily     bool           `json:"exceeds_daily_budget"`
	HighCostEffort   bool           `json:"high_cost_effort"`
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
	return p.HasTokenPrice()
}

// splitTokenBucket 将聚合 token 总数均匀拆分到 n 次请求（余数依次分给前 total%n 次），
// 保证每次请求独立做长上下文分档判定且各次之和严格等于 total。
func splitTokenBucket(total, n, idx int) int {
	if total <= 0 {
		return 0
	}
	if n <= 1 {
		return total
	}
	q, r := total/n, total%n
	if idx < r {
		return q + 1
	}
	return q
}

// isReasoningEnabledEffort 判断推理强度是否显式开启（非空且非 none）。
func isReasoningEnabledEffort(effort string) bool {
	e := strings.ToLower(strings.TrimSpace(effort))
	return e != "" && e != "none"
}

// priceTokens 复用网关计费逻辑计算费用（含推理等级倍率、长上下文分档、缓存读独立价、独立推理价、按次计费）。
// 估价接口没有路由倍率信息，accountRate 固定按 1 计（不含分组倍率）。返回 (费用, 是否有价)。
func priceTokens(p pricing.ModelPricing, tokens pricing.UsageTokens, effort string, reqCount int) (float64, bool) {
	if !hasPricing(p) {
		return 0, false
	}
	if reqCount <= 0 {
		reqCount = 1
	}
	breakdown := pricing.CalculateCostWithBillingInput(
		p,
		tokens,
		1, 1, "",
		pricing.BillingInput{
			RequestCount:    reqCount,
			ReasoningEffort: effort,
		},
	)
	return breakdown.TotalCost, true
}

// estimateItem 预估单个组合（comboKey 维度）：
//   - 命中历史：按 prompts 次数 n 把聚合桶拆分后逐次计价（独立判断长上下文分档、缓存读与推理 token 独立计价，
//     并优先使用历史回读的 UpstreamModel 与 EffortEcho）；
//   - 无历史：逐 prompt 粗估并计价（有独立推理价且开启推理时保守按全推理输出估算）。
func estimateItem(pricer Pricer, history ComboHistory, it Item, comboKey string) (ItemEstimate, error) {
	est := ItemEstimate{Model: it.Model, CaseKey: it.Case.Key, Protocol: it.Protocol, Effort: it.Effort}
	exec, err := ExecutorFor(it.Case)
	if err != nil {
		return est, err
	}
	prompts, err := exec.Prompts(context.Background(), it.Case)
	if err != nil {
		return est, fmt.Errorf("用例 %s：%w", it.Case.Key, err)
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
			model := it.Model
			if m := strings.TrimSpace(last.UpstreamModel); m != "" {
				model = m
			}
			effort := it.Effort
			if e := strings.TrimSpace(last.EffortEcho); e != "" {
				effort = e
			}
			p := pricer.Resolve(model)
			if !hasPricing(p) {
				return est, nil
			}
			n := max(len(prompts), 1)
			est.Priced = true
			if p.BillingMode == pricing.BillingModePerRequest && len(p.RequestTiers) == 0 {
				est.Cost, est.Priced = priceTokens(p, pricing.UsageTokens{}, effort, n)
				return est, nil
			}
			for i := 0; i < n; i++ {
				tokens := pricing.UsageTokens{
					InputTokens:     splitTokenBucket(last.InputTokens, n, i),
					CacheReadTokens: splitTokenBucket(last.CacheReadTokens, n, i),
					OutputTokens:    splitTokenBucket(last.OutputTokens, n, i),
					ReasoningTokens: splitTokenBucket(last.ReasoningTokens, n, i),
				}
				cost, priced := priceTokens(p, tokens, effort, 1)
				est.Cost += cost
				est.Priced = est.Priced && priced
			}
		}
		return est, nil
	}
	if len(prompts) == 0 {
		return est, nil
	}
	var p pricing.ModelPricing
	if pricer != nil {
		p = pricer.Resolve(it.Model)
		est.Priced = hasPricing(p)
	}
	for _, prompt := range prompts {
		in := approxPromptTokens(prompt)
		out := effectiveMaxTokens(prompt)
		est.InputTokens += in
		est.OutputTokens += out
		if pricer != nil && est.Priced {
			tokens := pricing.UsageTokens{
				InputTokens:  in,
				OutputTokens: out,
			}
			cost, priced := priceTokens(p, tokens, it.Effort, 1)
			// 开启推理且独立推理价更高（含输出价为 0 仅配置推理价，或命中长上下文档）时，
			// 保守按输出全部为推理 token 计价，确保与 CalculateCostWithBillingInput 完全对齐。
			if priced && out > 0 && isReasoningEnabledEffort(it.Effort) {
				reasonTokens := tokens
				reasonTokens.ReasoningTokens = out
				if rCost, ok := priceTokens(p, reasonTokens, it.Effort, 1); ok && rCost > cost {
					cost = rCost
				}
			}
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
