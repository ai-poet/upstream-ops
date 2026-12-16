package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

func routeKeyError(code, message string) error {
	return &RouteKeyBindingError{Code: code, Message: message}
}

func safeRouteKeyError(err error) string {
	var bindingError *RouteKeyBindingError
	if errors.As(err, &bindingError) {
		return bindingError.Message
	}
	if errors.Is(err, storage.ErrGatewayRouteChanged) {
		return "路由已发生变化，未覆盖当前绑定"
	}
	return "密钥绑定失败，请检查路由配置后重试"
}

func (a *AdminService) BindRouteKey(ctx context.Context, groupID, routeID uint, in BindRouteKeyInput) (*storage.GatewayRoute, error) {
	return a.BindRouteKeyAt(ctx, groupID, routeID, in, time.Time{})
}

// BindRouteKeyAt 精确绑定路由上游密钥；若 expectedUpdatedAt 非零，则校验路由版本未变，
// 避免弹窗读取与提交之间路由来源被并发修改导致错绑。
func (a *AdminService) BindRouteKeyAt(ctx context.Context, groupID, routeID uint, in BindRouteKeyInput, expectedUpdatedAt time.Time) (*storage.GatewayRoute, error) {
	if in.SourceAPIKeyID <= 0 {
		return nil, routeKeyError("invalid_key_id", "source_api_key_id 必须大于 0")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := a.Groups.FindByID(groupID); err != nil {
		return nil, err
	}
	route, err := a.Routes.FindByID(routeID)
	if err != nil {
		return nil, err
	}
	if route.GatewayGroupID != groupID {
		return nil, gorm.ErrRecordNotFound
	}
	if !expectedUpdatedAt.IsZero() && !route.UpdatedAt.Equal(expectedUpdatedAt) {
		return nil, storage.ErrGatewayRouteChanged
	}
	unlock := a.lockRouteKeyChannel(route.SourceChannelID)
	defer unlock()
	// 获取渠道锁后重新读取一次，避免等待锁期间路由被 SaveForGroup / ClearSourceKeysByChannel 改动。
	current, err := a.Routes.FindByID(routeID)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, storage.ErrGatewayRouteChanged
	}
	if err != nil {
		return nil, err
	}
	if current.GatewayGroupID != groupID || !storage.SameGatewayRouteSource(*route, *current) || !route.UpdatedAt.Equal(current.UpdatedAt) {
		return nil, storage.ErrGatewayRouteChanged
	}
	if !expectedUpdatedAt.IsZero() && !current.UpdatedAt.Equal(expectedUpdatedAt) {
		return nil, storage.ErrGatewayRouteChanged
	}
	route = current
	channel, sourceGroup, err := a.routeKeySource(ctx, route)
	if err != nil {
		return nil, err
	}
	keys, err := a.listCompleteRouteKeys(ctx, channel.ID)
	if err != nil {
		return nil, err
	}
	key := findAPIKeyByID(keys, in.SourceAPIKeyID)
	if key == nil {
		return nil, routeKeyError("key_not_in_channel", "指定密钥不属于此路由的渠道")
	}
	if err := validateRouteKey(key, sourceGroup, channel.Type); err != nil {
		return nil, err
	}
	return a.bindValidatedRouteKey(ctx, route, key)
}

// InvalidateChannelCache 使指定监控渠道在网关中的配置与源分组缓存立即失效。
func (a *AdminService) InvalidateChannelCache(channelID uint) {
	if a == nil || a.core == nil || channelID == 0 {
		return
	}
	a.invalidateChannelCache(channelID)
	a.InvalidateChannelGroupsCache()
}

// ClearRouteKeyBindingsForChannel 清空指定监控渠道在全部网关组下关联的路由上游密钥绑定，
// 并立即失效渠道配置缓存、源分组缓存与模型列表缓存。
func (a *AdminService) ClearRouteKeyBindingsForChannel(channelID uint) error {
	if a == nil || a.core == nil || channelID == 0 {
		return nil
	}
	unlock := a.lockRouteKeyChannel(channelID)
	defer unlock()
	defer func() {
		a.invalidateChannelCache(channelID)
		a.InvalidateChannelGroupsCache()
		a.invalidateAllModelsCache()
	}()
	if a.Routes != nil {
		if err := a.Routes.ClearSourceKeysByChannel(channelID); err != nil {
			return err
		}
	}
	return nil
}

func (a *AdminService) invalidateAllModelsCache() {
	a.modelsCacheMu.Lock()
	a.modelsCache = map[uint]modelsCacheEntry{}
	a.modelsCacheMu.Unlock()
}

// lockRouteKeyChannel 取渠道级互斥锁。密钥列表 / 稳定密钥名都以渠道为边界，
// 同渠道的 ensure 与精确绑定必须串行；跨渠道互不影响。
func (a *AdminService) lockRouteKeyChannel(channelID uint) func() {
	value, _ := a.routeKeyChannelLocks.LoadOrStore(channelID, &sync.Mutex{})
	mu := value.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

func (a *AdminService) routeKeySource(ctx context.Context, route *storage.GatewayRoute) (*storage.Channel, *connector.APIKeyGroup, error) {
	if route.NormalizeSourceKind() != storage.GatewayRouteSourceMonitor || route.SourceChannelID == 0 {
		return nil, nil, routeKeyError("invalid_route_source", "仅支持监控渠道路由绑定上游密钥")
	}
	if a.ChannelAPI == nil || a.Channels == nil || a.Cipher == nil {
		return nil, nil, errors.New("route key binding dependencies unavailable")
	}
	channel, err := a.Channels.FindByID(route.SourceChannelID)
	if err != nil {
		return nil, nil, err
	}
	if channel.Type != storage.ChannelTypeNewAPI && channel.Type != storage.ChannelTypeSub2API {
		return nil, nil, routeKeyError("unsupported_channel", "渠道类型不支持密钥绑定")
	}
	if route.SourceGroupID == nil && strings.TrimSpace(route.SourceGroupName) == "" {
		if channel.Type == storage.ChannelTypeNewAPI {
			// NewAPI 允许不绑定源分组（使用默认空分组），只匹配 Group 为空的密钥。
			return channel, &connector.APIKeyGroup{Name: ""}, nil
		}
		return nil, nil, routeKeyError("invalid_source_group", "Sub2API 路由必须选择源分组，未修改密钥或路由")
	}
	groups, err := a.ChannelAPI.ListAPIKeyGroups(ctx, channel.ID)
	if err != nil {
		return nil, nil, routeKeyError("upstream_groups_unavailable", "读取上游分组失败，未修改密钥或路由")
	}
	var matched *connector.APIKeyGroup
	for index := range groups {
		group := &groups[index]
		matches := false
		if route.SourceGroupID != nil {
			matches = *route.SourceGroupID > 0 && group.ID != nil && *group.ID == *route.SourceGroupID
		} else {
			matches = strings.TrimSpace(group.Name) == strings.TrimSpace(route.SourceGroupName)
		}
		if matches {
			if matched != nil {
				return nil, nil, routeKeyError("ambiguous_source_group", "源分组存在歧义，请明确源分组 ID")
			}
			matched = group
		}
	}
	if matched == nil {
		return nil, nil, routeKeyError("source_group_not_found", "路由的源分组不存在，未修改密钥或路由")
	}
	if channel.Type == storage.ChannelTypeSub2API && (matched.ID == nil || *matched.ID <= 0) {
		return nil, nil, routeKeyError("invalid_source_group", "上游源分组缺少有效 ID")
	}
	return channel, matched, nil
}

func (a *AdminService) listCompleteRouteKeys(ctx context.Context, channelID uint) ([]connector.APIKey, error) {
	const requestedPageSize = 100
	var keys []connector.APIKey
	seen := make(map[int64]struct{})
	var first *connector.APIKeyPage
	for pageNumber := 1; pageNumber <= 10000; pageNumber++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		page, err := a.ChannelAPI.ListAPIKeys(ctx, channelID, connector.APIKeyQuery{Page: pageNumber, PageSize: requestedPageSize})
		if err != nil {
			return nil, routeKeyError("upstream_keys_unavailable", "读取上游密钥列表失败，未创建或绑定密钥")
		}
		if page == nil || page.Malformed || page.Page != pageNumber || page.PageSize <= 0 || page.PageSize > requestedPageSize || page.Total < 0 || page.Pages < 0 || len(page.Items) > page.PageSize {
			return nil, routeKeyError("incomplete_key_inventory", "上游密钥分页无效，未创建或绑定密钥")
		}
		expectedPages := (page.Total + int64(page.PageSize) - 1) / int64(page.PageSize)
		if expectedPages < 1 {
			expectedPages = 1
		}
		if int64(page.Pages) != expectedPages && !(page.Total == 0 && page.Pages == 0) {
			return nil, routeKeyError("incomplete_key_inventory", "上游密钥分页总数不一致，未创建或绑定密钥")
		}
		if first == nil {
			first = page
		} else if first.Total != page.Total || first.PageSize != page.PageSize || first.Pages != page.Pages {
			return nil, routeKeyError("incomplete_key_inventory", "上游密钥列表在分页期间变化，请重新核查")
		}
		for _, key := range page.Items {
			if key.ID <= 0 {
				return nil, routeKeyError("incomplete_key_inventory", "上游密钥列表包含无效 ID")
			}
			if _, exists := seen[key.ID]; exists {
				return nil, routeKeyError("incomplete_key_inventory", "上游密钥分页重复，未创建或绑定密钥")
			}
			seen[key.ID] = struct{}{}
			keys = append(keys, key)
		}
		if int64(pageNumber) == expectedPages {
			if int64(len(keys)) != page.Total {
				return nil, routeKeyError("incomplete_key_inventory", "上游密钥列表不完整，未创建或绑定密钥")
			}
			return keys, nil
		}
		if len(page.Items) != page.PageSize {
			return nil, routeKeyError("incomplete_key_inventory", "上游密钥分页提前结束，未创建或绑定密钥")
		}
	}
	return nil, routeKeyError("incomplete_key_inventory", "上游密钥分页超过安全上限，未创建或绑定密钥")
}

func validateRouteKey(key *connector.APIKey, group *connector.APIKeyGroup, channelType storage.ChannelType) error {
	if key == nil || key.ID <= 0 {
		return routeKeyError("invalid_key", "上游未返回有效密钥 ID")
	}
	if group.ID != nil && (key.GroupID == nil || *key.GroupID != *group.ID) {
		return routeKeyError("key_group_mismatch", "密钥与路由源分组 ID 不一致，未修改现有密钥")
	}
	if channelType == storage.ChannelTypeNewAPI {
		if strings.TrimSpace(key.Group) != strings.TrimSpace(group.Name) {
			return routeKeyError("key_group_mismatch", "密钥与路由源分组不一致，未修改现有密钥")
		}
	} else if group.ID == nil || key.GroupID == nil || *key.GroupID != *group.ID {
		return routeKeyError("key_group_mismatch", "密钥与路由源分组 ID 不一致，未修改现有密钥")
	}
	if strings.TrimSpace(key.Status) != "active" {
		return routeKeyError("inactive_key", "指定密钥当前不可用，未修改密钥状态")
	}
	now := time.Now()
	if (channelType == storage.ChannelTypeNewAPI && key.ExpiredTime != -1 && key.ExpiredTime <= now.Unix()) || (key.ExpiredTime > 0 && key.ExpiredTime <= now.Unix()) || (key.ExpiresAt != nil && !key.ExpiresAt.After(now)) {
		return routeKeyError("expired_key", "指定密钥已过期，未修改有效期")
	}
	return nil
}

func isValidUpstreamSecret(secret string) bool {
	if secret == "" || strings.ContainsAny(secret, "*…") || strings.Contains(secret, "...") {
		return false
	}
	return strings.IndexFunc(secret, func(value rune) bool {
		return unicode.IsSpace(value) || unicode.IsControl(value)
	}) < 0
}

func (a *AdminService) revealValidatedRouteKey(ctx context.Context, channelID uint, keyID int64) (string, error) {
	secret, err := a.ChannelAPI.RevealAPIKey(ctx, channelID, keyID)
	if err != nil {
		return "", routeKeyError("upstream_key_unavailable", "读取指定上游密钥失败，未修改路由")
	}
	if !isValidUpstreamSecret(secret) {
		return "", routeKeyError("invalid_upstream_key", "上游返回空值、掩码或无效密钥，未修改路由")
	}
	return secret, nil
}

func normalizeRouteSiteURL(raw string) string {
	return strings.TrimRight(strings.TrimSpace(raw), "/")
}

func (a *AdminService) bindValidatedRouteKey(ctx context.Context, route *storage.GatewayRoute, key *connector.APIKey) (*storage.GatewayRoute, error) {
	secret, err := a.revealValidatedRouteKey(ctx, route.SourceChannelID, key.ID)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	site := ""
	if a.Channels != nil && route.SourceChannelID > 0 {
		if ch, chErr := a.Channels.FindByID(route.SourceChannelID); chErr == nil && ch != nil {
			site = normalizeRouteSiteURL(ch.SiteURL)
		}
	}
	if route.SourceAPIKeyID == key.ID && route.SourceAPIKeyName == key.Name && route.SourceAPIKeyCipher != "" {
		previous, decryptErr := a.Cipher.Decrypt(route.SourceAPIKeyCipher)
		if decryptErr == nil && previous == secret {
			if routeSite := normalizeRouteSiteURL(route.SourceSiteURL); routeSite != "" && site != "" && routeSite != site {
				return nil, storage.ErrGatewayRouteChanged
			}
			current, readErr := a.Routes.FindByID(route.ID)
			if errors.Is(readErr, gorm.ErrRecordNotFound) {
				return nil, storage.ErrGatewayRouteChanged
			}
			if readErr != nil {
				return nil, readErr
			}
			if currentSite := normalizeRouteSiteURL(current.SourceSiteURL); currentSite != "" && site != "" && currentSite != site {
				return nil, storage.ErrGatewayRouteChanged
			}
			if !storage.SameGatewayRouteSource(*route, *current) || route.GatewayGroupID != current.GatewayGroupID || route.SourceAPIKeyID != current.SourceAPIKeyID || route.SourceAPIKeyName != current.SourceAPIKeyName || route.SourceAPIKeyCipher != current.SourceAPIKeyCipher || !route.UpdatedAt.Equal(current.UpdatedAt) {
				return nil, storage.ErrGatewayRouteChanged
			}
			return current, nil
		}
	}
	cipherText, err := a.Cipher.Encrypt(secret)
	if err != nil {
		return nil, errors.New("encrypt upstream route key failed")
	}
	if err := a.Routes.BindSourceKeyIfUnchanged(route, key.ID, key.Name, cipherText, site); err != nil {
		return nil, err
	}
	a.invalidateModelsCache(route.GatewayGroupID)
	return a.Routes.FindByID(route.ID)
}

// ensureRouteKeyCandidateLocked 在渠道锁内按稳定名称查找唯一上游密钥；不存在时创建并完整回读确认，
// 最后执行严格校验。只读/创建密钥，绝不修改任何已有密钥，也不写路由。
func (a *AdminService) ensureRouteKeyCandidateLocked(
	ctx context.Context,
	channel *storage.Channel,
	sourceGroup *connector.APIKeyGroup,
	keyName string,
) (*connector.APIKey, bool, error) {
	keys, err := a.listCompleteRouteKeys(ctx, channel.ID)
	if err != nil {
		return nil, false, err
	}
	var selected *connector.APIKey
	for index := range keys {
		if strings.TrimSpace(keys[index].Name) == keyName {
			if selected != nil {
				return nil, false, routeKeyError("ambiguous_key_name", "同名上游密钥不唯一，请指定密钥 ID 精确绑定")
			}
			selected = &keys[index]
		}
	}
	created := false
	if selected == nil {
		selected, err = a.ChannelAPI.CreateAPIKey(ctx, channel.ID, connector.APIKeyCreateRequest{
			Name:           keyName,
			Group:          strings.TrimSpace(sourceGroup.Name),
			GroupID:        sourceGroup.ID,
			UnlimitedQuota: boolPtr(channel.Type == storage.ChannelTypeNewAPI),
			ExpiredTime:    int64PtrIf(channel.Type == storage.ChannelTypeNewAPI, -1),
		})
		if err != nil {
			return nil, false, routeKeyError("upstream_create_uncertain", "创建上游密钥失败或结果未确认，请先核查稳定名称密钥，勿直接重复创建")
		}
		created = true
		if selected == nil || selected.ID <= 0 {
			return nil, true, routeKeyError("upstream_create_uncertain", "上游未返回新密钥 ID，请先核查稳定名称密钥")
		}
		if strings.TrimSpace(selected.Name) != keyName || findAPIKeyByID(keys, selected.ID) != nil {
			return nil, true, routeKeyError("upstream_create_uncertain", fmt.Sprintf("创建返回的密钥 #%d 无法确认身份，请核查后精确绑定", selected.ID))
		}
		createdID := selected.ID
		freshKeys, listErr := a.listCompleteRouteKeys(ctx, channel.ID)
		if listErr != nil {
			return nil, true, routeKeyError("created_key_not_bound", fmt.Sprintf("新建上游密钥 #%d 尚未完整回读确认，已保留，请核查后复用", createdID))
		}
		selected = nil
		for index := range freshKeys {
			if strings.TrimSpace(freshKeys[index].Name) != keyName {
				continue
			}
			if selected != nil || freshKeys[index].ID != createdID {
				return nil, true, routeKeyError("created_key_not_bound", fmt.Sprintf("新建上游密钥 #%d 的稳定名称出现歧义，未绑定，请精确核查", createdID))
			}
			selected = &freshKeys[index]
		}
		if selected == nil {
			return nil, true, routeKeyError("created_key_not_bound", fmt.Sprintf("新建上游密钥 #%d 未在完整目录中找到，未绑定，请核查后复用", createdID))
		}
	}
	if err := validateRouteKey(selected, sourceGroup, channel.Type); err != nil {
		if created {
			return nil, true, routeKeyError("created_key_not_bound", fmt.Sprintf("新建上游密钥 #%d 校验失败，已保留且未修改路由，请核查后精确绑定", selected.ID))
		}
		return nil, false, err
	}
	return selected, created, nil
}

func (a *AdminService) ensureSourceAPIKeyLocked(ctx context.Context, groupID uint, route *storage.GatewayRoute) error {
	if route.GatewayGroupID != groupID {
		return gorm.ErrRecordNotFound
	}
	if route.NormalizeSourceKind() == storage.GatewayRouteSourceProvider || !route.Enabled || route.SourceAPIKeyID > 0 || strings.TrimSpace(route.SourceAPIKeyCipher) != "" {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	channel, sourceGroup, err := a.routeKeySource(ctx, route)
	if err != nil {
		return err
	}
	keyName := stableUpstreamKeyName(channel.ID, route.SourceGroupID, route.SourceGroupName)
	selected, created, err := a.ensureRouteKeyCandidateLocked(ctx, channel, sourceGroup, keyName)
	if err != nil {
		return err
	}
	_, err = a.bindValidatedRouteKey(ctx, route, selected)
	if err != nil && created {
		return &RouteKeyBindingError{Code: "created_key_not_bound", Message: fmt.Sprintf("新建上游密钥 #%d 尚未绑定，已保留；请重新核查路由后复用该密钥", selected.ID), cause: err}
	}
	return err
}
