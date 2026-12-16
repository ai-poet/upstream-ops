// 管理面：路由保存、倍率重排与 Ensure 上游密钥。
package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

// ListRoutes 列出路由（库内顺序，不实时拉上游）。
func (a *AdminService) ListRoutes(groupID uint) ([]storage.GatewayRoute, error) {
	list, err := a.Routes.ListByGroupID(groupID)
	if err != nil || len(list) == 0 {
		return list, err
	}
	// 读路径补全源分组名（sub2api 历史路由常只有 id）；有变更则写回，避免持续显示「源 ID: N」
	groupsByChannel := a.loadGroupsByChannel(context.Background(), list)
	var dirty []storage.GatewayRoute
	for i := range list {
		before := strings.TrimSpace(list[i].SourceGroupName)
		enrichRouteSourceGroupName(&list[i], groupsByChannel[list[i].SourceChannelID])
		after := strings.TrimSpace(list[i].SourceGroupName)
		if after != "" && after != before && !isSourceGroupIDPlaceholder(after) {
			dirty = append(dirty, list[i])
		}
	}
	if len(dirty) > 0 && a.Routes != nil {
		for _, r := range dirty {
			_ = a.Routes.UpdateSourceGroupSnapshot(r.ID, r.SourceGroupID, r.SourceGroupName)
		}
	}
	return list, nil
}

// orderRoutesForGroup 按组倍率排序方向重排（展示与尝试顺序一致），并刷新账号计费倍率。
// 会请求上游源分组（带缓存）；仅保存/重排路径使用，勿用于高频只读列表。

func (a *AdminService) orderRoutesForGroup(groupID uint, list []storage.GatewayRoute) ([]storage.GatewayRoute, error) {
	if len(list) == 0 {
		return list, nil
	}
	dir := "asc"
	if g, err := a.Groups.FindByID(groupID); err == nil && g != nil {
		if d := strings.TrimSpace(g.RateSortDirection); d != "" {
			dir = d
		}
	}
	groupsByChannel := a.loadGroupsByChannel(context.Background(), list)
	ordered := OrderRoutesByRate(list, groupsByChannel, dir)
	// 与同步账号 Apply 一致：用实时源分组换算结果写回 billing_rate_multiplier
	for i := range ordered {
		rate := RateForRoute(&ordered[i], groupsByChannel[ordered[i].SourceChannelID])
		if rate > 0 {
			ordered[i].BillingRateMultiplier = rate
		}
	}
	return ordered, nil
}

// reorderRoutesPersisted 按当前组排序方向重写路由 position / 计费倍率并落库。

func (a *AdminService) reorderRoutesPersisted(groupID uint) error {
	list, err := a.Routes.ListByGroupID(groupID)
	if err != nil {
		return err
	}
	if len(list) == 0 {
		return nil
	}
	ordered, err := a.orderRoutesForGroup(groupID, list)
	if err != nil {
		return err
	}
	return a.Routes.SaveForGroup(groupID, ordered)
}

// ResortRoutesOnRateScan 倍率扫描结束后调用：对开启「渠道分组价格倍率重排」的组
// 按实时源分组倍率重写路由顺序与账号计费倍率。

func (a *AdminService) ResortRoutesOnRateScan(ctx context.Context) {
	if a == nil || a.core == nil || a.Groups == nil || a.Routes == nil {
		return
	}
	_ = ctx
	// 扫描刚更新完渠道倍率，丢掉旧源分组缓存再拉
	a.InvalidateChannelGroupsCache()
	groups, err := a.Groups.List()
	if err != nil {
		if a.Log != nil {
			a.Log.Warn("list gateway groups for rate resort", "err", err)
		}
		return
	}
	for _, g := range groups {
		if !g.RateResortEnabled {
			continue
		}
		if err := a.reorderRoutesPersisted(g.ID); err != nil && a.Log != nil {
			a.Log.Warn("resort gateway routes after rate scan", "group_id", g.ID, "name", g.Name, "err", err)
		}
	}
}

// applyProviderRouteBilling 直连路由倍率落库：
//   - custom：账号计费倍率跟 rate_convert_value（缺省回落 provider 默认）
//   - raw 等非 custom：账号计费倍率强制用 provider.default_billing_rate
//
// 避免 raw 被写成 1 后，升序调度把直连排到最贵、监控渠道反而优先。

func (a *AdminService) SaveRoutes(groupID uint, inputs []RouteInput) ([]storage.GatewayRoute, error) {
	group, err := a.Groups.FindByID(groupID)
	if err != nil {
		return nil, err
	}
	list := make([]storage.GatewayRoute, 0, len(inputs))
	for i, in := range inputs {
		kind := strings.ToLower(strings.TrimSpace(in.SourceKind))
		if kind == "" {
			if in.GatewayProviderID > 0 && in.SourceChannelID == 0 {
				kind = storage.GatewayRouteSourceProvider
			} else {
				kind = storage.GatewayRouteSourceMonitor
			}
		}
		up := normalizeUpstreamProtocol(in.UpstreamProtocol)
		uaMode := NormalizeUserAgentMode(in.UserAgentMode)
		uaCustom := strings.TrimSpace(in.UserAgentCustom)
		if uaMode != storage.GatewayUserAgentModeCustom {
			uaCustom = ""
		}
		route := storage.GatewayRoute{
			ID:                    in.ID,
			SourceKind:            kind,
			SourceChannelID:       in.SourceChannelID,
			GatewayProviderID:     in.GatewayProviderID,
			SourceGroupID:         in.SourceGroupID,
			SourceGroupName:       strings.TrimSpace(in.SourceGroupName),
			Weight:                in.Weight,
			RateConvertMode:       in.RateConvertMode,
			RateConvertValue:      in.RateConvertValue,
			BillingRateMultiplier: in.BillingRateMultiplier,
			Enabled:               in.Enabled,
			ModelMappingJSON:      strings.TrimSpace(in.ModelMappingJSON),
			SupportedModels:       in.SupportedModels,
			UpstreamProtocol:      up,
			Concurrency:           in.Concurrency,
			UserAgentMode:         uaMode,
			UserAgentCustom:       uaCustom,
			ImagesURLToB64JSON:    in.ImagesURLToB64JSON,
		}
		if kind == storage.GatewayRouteSourceProvider {
			if in.GatewayProviderID == 0 {
				return nil, fmt.Errorf("route[%d]: gateway_provider_id is required", i)
			}
			if a.Providers != nil {
				p, err := a.Providers.FindByID(in.GatewayProviderID)
				if err != nil {
					return nil, fmt.Errorf("route[%d]: provider %d not found", i, in.GatewayProviderID)
				}
				// 非 custom：账号计费倍率用 provider.default_billing_rate，避免 raw 落库 1 导致调度错位
				applyProviderRouteBilling(&route, p)
			}
			route.SourceChannelID = 0
			route.SourceGroupID = nil
			route.SourceGroupName = ""
		} else {
			if in.SourceChannelID == 0 {
				return nil, fmt.Errorf("route[%d]: source_channel_id is required", i)
			}
			if a.Channels != nil && (route.SourceGroupID == nil || *route.SourceGroupID <= 0) && route.SourceGroupName == "" {
				if ch, chErr := a.Channels.FindByID(in.SourceChannelID); chErr == nil && ch != nil && ch.Type == storage.ChannelTypeSub2API {
					return nil, fmt.Errorf("route[%d]: sub2api 路由必须选择源分组", i)
				}
			}
			route.GatewayProviderID = 0
		}
		list = append(list, route)
	}
	// 对齐同步账号：保存时按倍率重排，列表顺序 = 尝试顺序
	dir := group.RateSortDirection
	if dir == "" {
		dir = "asc"
	}
	groupsByChannel := a.loadGroupsByChannel(context.Background(), list)
	// sub2api 等有 group id 的渠道：补全空/占位的源分组名称，避免 UI 只显示「源 ID: N」
	for i := range list {
		enrichRouteSourceGroupName(&list[i], groupsByChannel[list[i].SourceChannelID])
	}
	list = OrderRoutesByRate(list, groupsByChannel, dir)
	if err := a.Routes.SaveForGroup(groupID, list); err != nil {
		return nil, err
	}
	a.invalidateModelsCache(groupID)
	return a.ListRoutes(groupID)
}

// EnsureKeyRouteResult 单条路由 ensure 结果（失败跳过，不中断其它路由）。

// EnsureRouteKeys 组内全部路由逐条 ensure（「修复上游密钥」：上游那把 Key 被删 / 禁用后重新对齐）。
func (a *AdminService) EnsureRouteKeys(ctx context.Context, groupID uint) (*EnsureKeysResult, error) {
	return a.ensureRouteKeys(ctx, groupID, nil)
}

// EnsureMissingRouteKeys 只处理需要上游密钥的监控渠道路由（见 routeNeedsUpstreamKey），保存路由后自动调用。
// 结果的 Routes 只含实际处理过的路由。
func (a *AdminService) EnsureMissingRouteKeys(ctx context.Context, groupID uint) (*EnsureKeysResult, error) {
	return a.ensureRouteKeys(ctx, groupID, routeNeedsUpstreamKey)
}

// routeNeedsUpstreamKey 启用且尚未绑定上游密钥的监控渠道路由需要补齐密钥。
// 换过源分组的路由在 SaveForGroup 中会清空旧绑定，自动命中此判断；直连渠道的密钥在直连配置里，不需要。
func routeNeedsUpstreamKey(r *storage.GatewayRoute) bool {
	if r.NormalizeSourceKind() == storage.GatewayRouteSourceProvider || !r.Enabled {
		return false
	}
	return r.SourceAPIKeyID == 0 && strings.TrimSpace(r.SourceAPIKeyCipher) == ""
}

// ensureRouteKeys only 为 nil 时处理全部路由，否则只处理 only 返回 true 的路由。
func (a *AdminService) ensureRouteKeys(ctx context.Context, groupID uint, only func(*storage.GatewayRoute) bool) (*EnsureKeysResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := a.Groups.FindByID(groupID); err != nil {
		return nil, err
	}
	all, err := a.Routes.ListByGroupID(groupID)
	if err != nil {
		return nil, err
	}
	routes := all
	if only != nil {
		routes = make([]storage.GatewayRoute, 0, len(all))
		for i := range all {
			if only(&all[i]) {
				routes = append(routes, all[i])
			}
		}
	}
	results := make([]EnsureKeyRouteResult, len(routes))
	if len(routes) > 0 {
		// 恢复按 RouteBatchConcurrency 并发；同渠道由渠道级锁串行，避免稳定名称
		// 相同的新密钥被并发创建，跨渠道仍可并行。
		sem := make(chan struct{}, a.gatewayRuntime().RouteBatchConcurrency)
		var wg sync.WaitGroup
		for i := range routes {
			i := i
			r := &routes[i]
			wg.Add(1)
			go func() {
				defer wg.Done()
				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-ctx.Done():
					results[i] = EnsureKeyRouteResult{
						RouteID:    r.ID,
						SourceKind: r.NormalizeSourceKind(),
						ChannelID:  r.SourceChannelID,
						ProviderID: r.GatewayProviderID,
						Error:      ctx.Err().Error(),
					}
					return
				}
				results[i] = a.ensureRouteKeyResult(ctx, groupID, r)
			}()
		}
		wg.Wait()
	}

	list, err := a.Routes.ListByGroupID(groupID)
	if err != nil {
		return nil, err
	}
	out := &EnsureKeysResult{Items: list, Routes: results}
	for _, r := range results {
		if r.Skipped {
			out.SkipCount++
		} else if r.OK {
			out.OKCount++
		} else {
			out.FailCount++
		}
	}
	return out, nil
}

func (a *AdminService) ensureRouteKeyResult(
	ctx context.Context,
	groupID uint,
	r *storage.GatewayRoute,
) EnsureKeyRouteResult {
	rr := EnsureKeyRouteResult{
		RouteID:    r.ID,
		SourceKind: r.NormalizeSourceKind(),
		ChannelID:  r.SourceChannelID,
		ProviderID: r.GatewayProviderID,
	}
	if r.NormalizeSourceKind() == storage.GatewayRouteSourceProvider {
		rr.Skipped = true
		rr.SkipReason = "直连渠道无需 ensure（密钥在直连配置中）"
		if a.Providers != nil && r.GatewayProviderID > 0 {
			if p, e := a.Providers.FindByID(r.GatewayProviderID); e == nil && p != nil {
				rr.ProviderName = p.Name
				rr.Label = p.Name
			}
		}
		if rr.Label == "" {
			rr.Label = fmt.Sprintf("直连 #%d", r.GatewayProviderID)
		}
		return rr
	}
	chName := ""
	if !r.Enabled {
		rr.Skipped = true
		rr.SkipReason = "路由已停用"
		return rr
	}
	if r.SourceAPIKeyID > 0 || strings.TrimSpace(r.SourceAPIKeyCipher) != "" {
		rr.Skipped = true
		rr.KeyName = r.SourceAPIKeyName
		rr.SkipReason = "路由已绑定密钥"
		return rr
	}
	if a.Channels != nil {
		if ch, e := a.Channels.FindByID(r.SourceChannelID); e == nil && ch != nil {
			chName = ch.Name
			rr.ChannelName = ch.Name
		}
	}
	rr.Label = formatChannelGroupLabel(chName, r.SourceGroupName, r.SourceChannelID)
	rr.KeyName = stableUpstreamKeyName(r.SourceChannelID, r.SourceGroupID, r.SourceGroupName)

	unlock := a.lockRouteKeyChannel(r.SourceChannelID)
	defer unlock()
	// 获取渠道锁后重新读取路由快照，若等待期间已绑定 / 停用 / 删除 / 换来源则跳过，避免创建多余密钥。
	current, findErr := a.Routes.FindByID(r.ID)
	if findErr != nil {
		if errors.Is(findErr, gorm.ErrRecordNotFound) {
			rr.Skipped = true
			rr.SkipReason = "路由已不存在"
			return rr
		}
		rr.Error = safeRouteKeyError(findErr)
		return rr
	}
	if current.GatewayGroupID != groupID || !storage.SameGatewayRouteSource(*r, *current) {
		rr.Skipped = true
		rr.SkipReason = "路由来源已变化"
		return rr
	}
	if current.NormalizeSourceKind() == storage.GatewayRouteSourceProvider {
		rr.Skipped = true
		rr.SkipReason = "直连渠道无需 ensure（密钥在直连配置中）"
		return rr
	}
	if !current.Enabled {
		rr.Skipped = true
		rr.SkipReason = "路由已停用"
		return rr
	}
	if current.SourceAPIKeyID > 0 || strings.TrimSpace(current.SourceAPIKeyCipher) != "" {
		rr.Skipped = true
		rr.KeyName = current.SourceAPIKeyName
		rr.SkipReason = "路由已绑定密钥"
		return rr
	}
	if err := a.ensureSourceAPIKeyLocked(ctx, groupID, current); err != nil {
		rr.Error = safeRouteKeyError(err)
		return rr
	}
	rr.OK = true
	// ensure 后名称以库为准
	if updated, e := a.Routes.FindByID(r.ID); e == nil && updated != nil {
		if n := strings.TrimSpace(updated.SourceAPIKeyName); n != "" {
			rr.KeyName = n
		}
	}
	return rr
}

// stableUpstreamKeyName 上游 API Key 统一命名（跨网关组复用）。
//
// 规则：同一「监控渠道 + 源分组」始终同一名字，避免多网关组各建一把 Key。
//
//	uops-ch{渠道ID}-sg{源分组ID}          // 有 remote group id
//	uops-ch{渠道ID}-sgn-{源分组名slug}    // 仅有分组名
//	uops-ch{渠道ID}-default               // 未绑定源分组
//
// 不再使用 upstream-ops-gw-g{组}-r{路由}（会按路由裂变）。

func (a *AdminService) ensureSourceAPIKey(ctx context.Context, groupID uint, route *storage.GatewayRoute) error {
	unlock := a.lockRouteKeyChannel(route.SourceChannelID)
	defer unlock()
	return a.ensureSourceAPIKeyLocked(ctx, groupID, route)
}

// FetchRouteModels 拉取一条路由（可以是还没保存的草稿）的上游能访问的模型：用这条路由转发时会用的密钥
// 调上游 /v1/models。监控渠道优先用已存的「渠道 + 源分组」统一 Key，还没有时在上游找到或新建它
// （保存路由时也会这么做）；直连渠道用直连配置里的 Key。
func (a *AdminService) FetchRouteModels(ctx context.Context, groupID uint, in RouteInput) ([]string, error) {
	group, err := a.Groups.FindByID(groupID)
	if err != nil {
		return nil, err
	}
	route := storage.GatewayRoute{
		ID:                in.ID,
		GatewayGroupID:    groupID,
		SourceKind:        strings.ToLower(strings.TrimSpace(in.SourceKind)),
		SourceChannelID:   in.SourceChannelID,
		GatewayProviderID: in.GatewayProviderID,
		SourceGroupID:     in.SourceGroupID,
		SourceGroupName:   strings.TrimSpace(in.SourceGroupName),
		UpstreamProtocol:  normalizeUpstreamProtocol(in.UpstreamProtocol),
		UserAgentMode:     NormalizeUserAgentMode(in.UserAgentMode),
		UserAgentCustom:   strings.TrimSpace(in.UserAgentCustom),
	}
	// 已有路由调用方未显式传 upstream_protocol 时，沿用已落库协议，避免已配 Gemini 路由回退到 /v1/models。
	if strings.TrimSpace(in.UpstreamProtocol) == "" && route.ID > 0 && a.Routes != nil {
		if persisted, err := a.Routes.FindByID(route.ID); err == nil && persisted != nil &&
			persisted.GatewayGroupID == groupID && storage.SameGatewayRouteSource(*persisted, route) {
			route.UpstreamProtocol = normalizeUpstreamProtocol(persisted.UpstreamProtocol)
		}
	}
	var (
		ch       *storage.Channel
		provider *storage.GatewayProvider
		secret   string
	)
	if route.NormalizeSourceKind() == storage.GatewayRouteSourceProvider {
		if route.GatewayProviderID == 0 || a.Providers == nil {
			return nil, errors.New("请先选择直连渠道")
		}
		p, err := a.Providers.FindByID(route.GatewayProviderID)
		if err != nil {
			return nil, fmt.Errorf("直连渠道不存在: %w", err)
		}
		if a.Cipher == nil {
			return nil, errors.New("加密服务不可用")
		}
		if secret, err = a.Cipher.Decrypt(p.APIKeyCipher); err != nil || strings.TrimSpace(secret) == "" {
			return nil, errors.New("直连渠道的密钥为空或解密失败")
		}
		provider = p
		ch = &storage.Channel{Name: p.Name, SiteURL: strings.TrimRight(p.BaseURL, "/"), ProxyEnabled: p.ProxyEnabled}
	} else {
		if route.SourceChannelID == 0 {
			return nil, errors.New("请先选择监控渠道")
		}
		if a.Channels == nil {
			return nil, errors.New("渠道服务不可用")
		}
		if ch, err = a.Channels.FindByID(route.SourceChannelID); err != nil {
			return nil, fmt.Errorf("监控渠道不存在: %w", err)
		}
		if secret, err = a.monitorRouteSecret(ctx, &route); err != nil {
			return nil, fmt.Errorf("准备上游密钥失败: %w", err)
		}
	}
	target := &upstreamTarget{
		APIKey:   secret,
		Channel:  ch,
		Provider: provider,
	}
	if provider != nil {
		target.BaseURL = strings.TrimRight(provider.BaseURL, "/")
		target.Channel = nil
	} else if ch != nil {
		target.BaseURL = strings.TrimRight(ch.SiteURL, "/")
	}
	models, err := a.fetchUpstreamModelsForTarget(
		ctx,
		target,
		a.resolveAdminUserAgent(group, &route),
		routeUpstreamProtocol(&route, provider),
	)
	if err != nil {
		return nil, err
	}
	return storage.NormalizeModelList(models), nil
}

// monitorRouteSecret 监控渠道路由会用的上游 Key 明文：
//   - 已持久化路由且来源未变、已有绑定密钥：直接解密使用该绑定密钥（允许自定义密钥名）。
//   - 新草稿 / 未绑定 / 来源已变：取渠道锁，复用与 ensure 相同的严格流程（完整分页查稳定名、
//     必要时创建并回读校验，绝不修改任何已有密钥、不写路由）。
func (a *AdminService) monitorRouteSecret(ctx context.Context, route *storage.GatewayRoute) (string, error) {
	if route == nil || route.SourceChannelID == 0 {
		return "", routeKeyError("invalid_route_source", "请先选择监控渠道")
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if route.ID > 0 && a.Routes != nil && a.Cipher != nil {
		if persisted, err := a.Routes.FindByID(route.ID); err == nil && persisted != nil &&
			(route.GatewayGroupID == 0 || persisted.GatewayGroupID == route.GatewayGroupID) &&
			storage.SameGatewayRouteSource(*persisted, *route) &&
			strings.TrimSpace(persisted.SourceAPIKeyCipher) != "" {
			siteMatches := true
			if persistedSite := normalizeRouteSiteURL(persisted.SourceSiteURL); persistedSite != "" && a.Channels != nil {
				ch, chErr := a.Channels.FindByID(route.SourceChannelID)
				if chErr != nil || ch == nil {
					siteMatches = false
				} else if currentSite := normalizeRouteSiteURL(ch.SiteURL); currentSite != "" && persistedSite != currentSite {
					siteMatches = false
				}
			}
			if siteMatches {
				if secret, decErr := a.Cipher.Decrypt(persisted.SourceAPIKeyCipher); decErr == nil && isValidUpstreamSecret(secret) {
					return secret, nil
				}
			}
		}
	}
	unlock := a.lockRouteKeyChannel(route.SourceChannelID)
	defer unlock()
	channel, sourceGroup, err := a.routeKeySource(ctx, route)
	if err != nil {
		return "", err
	}
	keyName := stableUpstreamKeyName(channel.ID, route.SourceGroupID, route.SourceGroupName)
	selected, _, err := a.ensureRouteKeyCandidateLocked(ctx, channel, sourceGroup, keyName)
	if err != nil {
		return "", err
	}
	return a.revealValidatedRouteKey(ctx, channel.ID, selected.ID)
}

// ClearRoutePause 清除路由暂停。
func (a *AdminService) ClearRoutePause(routeID uint) error {
	return a.Routes.ClearTempUnschedulable(routeID)
}

// ---------- models list ----------

// ModelSource 模型在某条路由上的来源（渠道 + 源分组）。
