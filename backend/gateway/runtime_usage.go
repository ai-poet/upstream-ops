// 数据面：用量落库与计费。
package gateway

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/bejix/upstream-ops/backend/gateway/pricing"
	"github.com/bejix/upstream-ops/backend/gateway/protocol"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

// usageEndpointMaxRunes 端点字段列宽 128，截断时还要留出省略号的位置。
// Gemini 端点带模型名，可能超过列宽（MySQL 严格模式会拒绝写入）。
const usageEndpointMaxRunes = 127

// recordUsage 计费并写一条用量日志；成功时累加密钥已用额度。
func (rt *Runtime) recordUsage(c *gin.Context, u usageRecord) {
	priceModel := u.upstreamModel
	if priceModel == "" {
		priceModel = u.requestedModel
	}
	// Responses 生图工具真的出了图：按出图模型计价（对齐 sub2api 的 imageBillingModel）
	if u.meta.BillingInput.EndpointMode == pricing.BillingModeImage && u.meta.BillingInput.ImageModel != "" {
		priceModel = u.meta.BillingInput.ImageModel
	}
	upKind := u.upstreamKind
	if upKind == "" {
		upKind = protocol.Kind(u.meta.UpstreamProtocol)
	}
	tokens := usageBucketsForUpstream(u.tokens, upKind)
	var price pricing.ModelPricing
	var priced bool
	if rt.Pricing != nil {
		price, priced = rt.Pricing.Lookup(priceModel)
	}
	unpriced := !priced && priceModel != ""
	if unpriced && u.success {
		rt.warnUnpricedModel(priceModel, u)
	}
	if price.BillingMode == pricing.BillingModeToken && u.meta.BillingInput.EndpointMode != "" {
		price.BillingMode = u.meta.BillingInput.EndpointMode
	}
	billingInput := u.meta.BillingInput
	billingInput.ReasoningEffort = u.meta.ReasoningEffort
	cost := pricing.CalculateCostWithBillingInput(price, tokens, u.rate, u.billingRate, u.meta.ServiceTier, billingInput)
	effortMultiplier := cost.ReasoningEffortMultiplier
	if effortMultiplier <= 0 {
		effortMultiplier = 1
	}
	if !u.success {
		// 没成功不向密钥收费：实际费用记 0，与额度累加一致。按次 / 按张 / 按时长的价格只在成功时成立，
		// 失败尝试连标准价也记 0；按 token 计价的失败（如流中途出错）保留已消耗 token 的标准价，便于对账上游消耗
		if cost.BillingMode != string(pricing.BillingModeToken) {
			cost = pricing.CostBreakdown{BillingMode: cost.BillingMode}
		}
		cost.ActualCost = 0
	}
	reqType := storage.GatewayRequestTypeSync
	if u.stream {
		reqType = storage.GatewayRequestTypeStream
	}
	billingMode := cost.BillingMode
	if billingMode == "" {
		billingMode = string(pricing.BillingModeToken)
	}
	var groupID, keyID, routeID uint
	if u.group != nil {
		groupID = u.group.ID
	}
	if u.key != nil {
		keyID = u.key.ID
	}
	var sourceGroupName, sourceKeyName string
	var sourceKeyID int64
	var sourceGroupID *int64
	if u.route != nil {
		routeID = u.route.ID
		sourceKeyName = strings.TrimSpace(u.route.SourceAPIKeyName)
		sourceKeyID = u.route.SourceAPIKeyID
		if u.route.SourceGroupID != nil {
			gid := *u.route.SourceGroupID
			sourceGroupID = &gid
		}
		sourceGroupName = strings.TrimSpace(u.route.SourceGroupName)
		if sourceGroupName == "" || isSourceGroupIDPlaceholder(sourceGroupName) {
			// 运行时再解析一次：旧路由可能只有 id、name 为空
			if u.route.SourceGroupID != nil && *u.route.SourceGroupID > 0 && u.route.SourceChannelID > 0 {
				if gs := rt.loadGroupsByChannel(context.Background(), []storage.GatewayRoute{*u.route}); len(gs) > 0 {
					tmp := *u.route
					enrichRouteSourceGroupName(&tmp, gs[u.route.SourceChannelID])
					if n := strings.TrimSpace(tmp.SourceGroupName); n != "" && !isSourceGroupIDPlaceholder(n) {
						sourceGroupName = n
					}
				}
			}
		}
		if sourceGroupName == "" && u.route.SourceGroupID != nil {
			sourceGroupName = fmt.Sprintf("id:%d", *u.route.SourceGroupID)
		}
	}
	var channelID uint
	var providerID uint
	providerName := ""
	if u.target != nil {
		if u.target.Channel != nil {
			channelID = u.target.Channel.ID
		}
		if u.target.Provider != nil {
			providerID = u.target.Provider.ID
			providerName = u.target.Provider.Name
			if sourceKeyName == "" {
				sourceKeyName = u.target.Provider.APIKeyHint
			}
		}
	} else if u.route != nil {
		channelID = u.route.SourceChannelID
		providerID = u.route.GatewayProviderID
	}
	attempt := u.meta.Attempt
	if attempt <= 0 {
		attempt = 1
	}
	attemptKind := strings.TrimSpace(u.meta.AttemptKind)
	if attemptKind == "" {
		attemptKind = attemptKindPrimary
	}
	var cooldownUntil *time.Time
	if u.meta.CooldownUntil != nil {
		t := *u.meta.CooldownUntil
		cooldownUntil = &t
	}
	var firstTokenMS *int64
	if u.firstTokenMS != nil {
		ms := *u.firstTokenMS
		firstTokenMS = &ms
	}
	var ipAddress, userAgent string
	if c != nil {
		ipAddress = c.ClientIP()
		if c.Request != nil {
			userAgent = c.Request.UserAgent()
		}
	}
	item := &storage.GatewayUsageLog{
		GatewayGroupID:    groupID,
		GatewayKeyID:      keyID,
		RouteID:           routeID,
		ChannelID:         channelID,
		GatewayProviderID: providerID,
		ProviderName:      providerName,
		// 路由快照：保存路由换 id 后历史记录仍可展示
		SourceAPIKeyID:                sourceKeyID,
		SourceAPIKeyName:              sourceKeyName,
		SourceGroupID:                 sourceGroupID,
		SourceGroupName:               sourceGroupName,
		RequestID:                     u.requestID,
		Attempt:                       attempt,
		AttemptKind:                   attemptKind,
		CooldownUntil:                 cooldownUntil,
		FailoverReason:                u.meta.FailoverReason,
		NextAction:                    u.meta.NextAction,
		RequestedModel:                u.requestedModel,
		UpstreamModel:                 u.upstreamModel,
		ModelMappingChain:             u.chain,
		InboundEndpoint:               truncateRunes(u.meta.InboundEndpoint, usageEndpointMaxRunes),
		UpstreamEndpoint:              truncateRunes(u.meta.UpstreamEndpoint, usageEndpointMaxRunes),
		InboundProtocol:               u.meta.InboundProtocol,
		UpstreamProtocol:              u.meta.UpstreamProtocol,
		ProtocolConverted:             u.meta.ProtocolConverted,
		RequestType:                   reqType,
		ServiceTier:                   u.meta.ServiceTier,
		ReasoningEffort:               u.meta.ReasoningEffort,
		BillingMode:                   billingMode,
		Unpriced:                      unpriced,
		InputTokens:                   tokens.InputTokens,
		OutputTokens:                  tokens.OutputTokens,
		CacheCreationTokens:           tokens.CacheCreationTokens,
		CacheReadTokens:               tokens.CacheReadTokens,
		CacheCreation5mTokens:         tokens.CacheCreation5mTokens,
		CacheCreation1hTokens:         tokens.CacheCreation1hTokens,
		CacheCreation30mTokens:        tokens.CacheCreation30mTokens,
		CacheCreation12hTokens:        tokens.CacheCreation12hTokens,
		ImageOutputTokens:             tokens.ImageOutputTokens,
		ReasoningTokens:               tokens.ReasoningTokens,
		InputCost:                     cost.InputCost,
		OutputCost:                    cost.OutputCost,
		CacheCreationCost:             cost.CacheCreationCost,
		CacheReadCost:                 cost.CacheReadCost,
		ImageOutputCost:               cost.ImageOutputCost,
		TotalCost:                     cost.TotalCost,
		ActualCost:                    cost.ActualCost,
		PriceSource:                   price.Source,
		InputPricePerToken:            cost.InputPrice,
		OutputPricePerToken:           cost.OutputPrice,
		CacheReadPricePerToken:        cost.CacheReadPrice,
		CacheCreationPricePerToken:    cost.CacheCreationPrice,
		ReasoningPricePerToken:        cost.ReasoningPrice,
		ImageOutputPricePerToken:      cost.ImageOutputPrice,
		CacheCreation1hPricePerToken:  cost.CacheCreation1hPrice,
		CacheCreation12hPricePerToken: cost.CacheCreation12hPrice,
		ReasoningEffortMultiplier:     effortMultiplier,
		AccountStatsCost:              cost.TotalCost,
		RateMultiplier:                u.rate,
		BillingRateMultiplier:         u.billingRate,
		// 账户侧统计用换算后的有效倍率（与路由计费倍率一致），而非独立默认 1
		AccountRateMultiplier: u.rate,
		Stream:                u.stream,
		StatusCode:            u.status,
		Success:               u.success,
		ErrorMessage:          truncateRunes(u.errInfo.Summary, rt.gatewayRuntime().UsageErrorMsgRunes),
		ErrorType:             u.errInfo.Type,
		ErrorDetail:           u.errInfo.Detail,
		UpstreamURL:           u.meta.UpstreamURL,
		UpstreamErrorBody:     u.errInfo.UpstreamBody,
		UpstreamErrorHeaders:  u.errInfo.UpstreamHeaders,
		DurationMS:            u.durationMS,
		FirstTokenMS:          firstTokenMS,
		IPAddress:             ipAddress,
		UserAgent:             userAgent,
		CreatedAt:             time.Now(),
	}
	if c != nil && c.Request != nil {
		if collect := usageCollectorFromContext(c.Request.Context()); collect != nil {
			collect(cloneUsageLogSnapshot(item))
		}
	}
	if rt.Usage != nil {
		rt.saveUsageLog(item)
	}
	if u.success && cost.ActualCost > 0 && u.key != nil && rt.Keys != nil {
		rt.addKeyQuotaUsed(u.key.ID, cost.ActualCost)
	}
}

// cloneUsageLogSnapshot 深拷贝 GatewayUsageLog 及其全部指针字段，避免回调快照与内部落库对象共享可变指针。
func cloneUsageLogSnapshot(item *storage.GatewayUsageLog) storage.GatewayUsageLog {
	snapshot := *item
	if snapshot.SourceGroupID != nil {
		gid := *snapshot.SourceGroupID
		snapshot.SourceGroupID = &gid
	}
	if snapshot.CooldownUntil != nil {
		t := *snapshot.CooldownUntil
		snapshot.CooldownUntil = &t
	}
	if snapshot.FirstTokenMS != nil {
		ms := *snapshot.FirstTokenMS
		snapshot.FirstTokenMS = &ms
	}
	return snapshot
}

// usageBucketsForUpstream 把上游 usage 拆成互斥桶再计费 / 落库。
// OpenAI（Chat / Responses）及未知协议的输入 token 含缓存明细，需减去（对齐 sub2api RecordUsage）；
// Anthropic 的 input_tokens 本身不含缓存，Gemini 在 ParseGeminiUsage 已扣减 cached，原样使用。
func usageBucketsForUpstream(tokens pricing.UsageTokens, upstreamKind protocolKind) pricing.UsageTokens {
	switch protocol.NormalizeKind(upstreamKind) {
	case protocol.KindAnthropic, protocol.KindGemini:
		return tokens
	default:
		return pricing.SplitOpenAIUsageBuckets(tokens)
	}
}

// buildUpstreamErrorInfo 从转发失败结果拼装可落库的详细错误（截断上限用默认值，便于单测）。

// unpricedWarnEvery 同一个模型的「找不到价格」告警最多这么久打一次，避免日志刷屏。
const unpricedWarnEvery = 10 * time.Minute

// unpricedWarner 记录每个模型上次告警的时间。
type unpricedWarner struct {
	mu   sync.Mutex
	last map[string]time.Time
}

// shouldWarn 距上次告警超过 unpricedWarnEvery 时返回 true 并记下这次。
func (w *unpricedWarner) shouldWarn(model string, now time.Time) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if at, ok := w.last[model]; ok && now.Sub(at) < unpricedWarnEvery {
		return false
	}
	if w.last == nil {
		w.last = map[string]time.Time{}
	}
	w.last[model] = now
	return true
}

// warnUnpricedModel 成功的请求找不到模型价格：费用按 0 记、不扣额度，打告警提醒补价格。
func (rt *Runtime) warnUnpricedModel(model string, u usageRecord) {
	if rt.Log == nil || !rt.unpricedWarn.shouldWarn(model, time.Now()) {
		return
	}
	rt.Log.Warn("gateway model has no price; usage is recorded with zero cost — add a price override",
		"model", model,
		"requested_model", u.requestedModel,
		"group_id", u.group.ID,
		"route_id", u.route.ID,
		"request_id", u.requestID,
	)
}
