// 网关相关仓储：直连渠道、分组、密钥、路由、用量、模型价目覆盖。
package storage

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

// ---------- GatewayProviders（直连渠道） ----------

// GatewayProviders 直连上游仓储。
type GatewayProviders struct{ db *gorm.DB }

// NewGatewayProviders 构造直连渠道仓储。
func NewGatewayProviders(db *gorm.DB) *GatewayProviders { return &GatewayProviders{db: db} }

// GatewayProviderQuery 分页列表查询。
type GatewayProviderQuery struct {
	Q        string
	Page     int
	PageSize int
	// EnabledOnly 为 true 时只返回 enabled
	EnabledOnly bool
}

// GatewayProviderPage 分页结果。
type GatewayProviderPage struct {
	Items    []GatewayProvider `json:"items"`
	Total    int64             `json:"total"`
	Page     int               `json:"page"`
	PageSize int               `json:"page_size"`
	Pages    int               `json:"pages"`
}

// List 分页列表。
func (r *GatewayProviders) List(q GatewayProviderQuery) (*GatewayProviderPage, error) {
	if q.Page <= 0 {
		q.Page = 1
	}
	if q.PageSize <= 0 {
		q.PageSize = 20
	}
	if q.PageSize > 100 {
		q.PageSize = 100
	}
	db := r.db.Model(&GatewayProvider{})
	if q.EnabledOnly {
		db = db.Where("enabled = ?", true)
	}
	if s := strings.TrimSpace(q.Q); s != "" {
		like := "%" + s + "%"
		db = db.Where("name LIKE ? OR base_url LIKE ?", like, like)
	}
	var total int64
	if err := db.Count(&total).Error; err != nil {
		return nil, err
	}
	var items []GatewayProvider
	offset := (q.Page - 1) * q.PageSize
	if err := db.Order("id DESC").Offset(offset).Limit(q.PageSize).Find(&items).Error; err != nil {
		return nil, err
	}
	pages := int(total) / q.PageSize
	if int(total)%q.PageSize != 0 {
		pages++
	}
	return &GatewayProviderPage{
		Items:    items,
		Total:    total,
		Page:     q.Page,
		PageSize: q.PageSize,
		Pages:    pages,
	}, nil
}

// ListOptions 返回启用的轻量列表（路由下拉），最多 500 条。
func (r *GatewayProviders) ListOptions(q string) ([]GatewayProvider, error) {
	db := r.db.Model(&GatewayProvider{}).Where("enabled = ?", true)
	if s := strings.TrimSpace(q); s != "" {
		like := "%" + s + "%"
		db = db.Where("name LIKE ? OR base_url LIKE ?", like, like)
	}
	var items []GatewayProvider
	if err := db.Order("name ASC").Limit(500).Find(&items).Error; err != nil {
		return nil, err
	}
	return items, nil
}

// FindByID 按主键查询。
func (r *GatewayProviders) FindByID(id uint) (*GatewayProvider, error) {
	var item GatewayProvider
	if err := r.db.First(&item, id).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

// FindByName 按名称查询。
func (r *GatewayProviders) FindByName(name string) (*GatewayProvider, error) {
	var item GatewayProvider
	if err := r.db.Where("name = ?", name).First(&item).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

// Create 插入记录。
func (r *GatewayProviders) Create(item *GatewayProvider) (err error) {
	defer bumpGatewayConfig(&err)
	return r.db.Create(item).Error
}

// Update 全量保存。
func (r *GatewayProviders) Update(item *GatewayProvider) (err error) {
	defer bumpGatewayConfig(&err)
	return r.db.Save(item).Error
}

// Delete 按主键删除。
func (r *GatewayProviders) Delete(id uint) (err error) {
	defer bumpGatewayConfig(&err)
	return r.db.Delete(&GatewayProvider{}, id).Error
}

// GatewayGroups 网关组仓储。
type GatewayGroups struct{ db *gorm.DB }

// NewGatewayGroups 构造网关分组仓储。
func NewGatewayGroups(db *gorm.DB) *GatewayGroups { return &GatewayGroups{db: db} }

// List 分页列表。
func (r *GatewayGroups) List() ([]GatewayGroup, error) {
	var list []GatewayGroup
	// position 升序；同 position 时较新 id 在前（兼容尚未重排的旧数据）
	if err := r.db.Order("position ASC, id DESC").Find(&list).Error; err != nil {
		return nil, err
	}
	return list, nil
}

// NextPosition 返回新建组应使用的 position（当前最大 + 1）。
func (r *GatewayGroups) NextPosition() (int, error) {
	var maxPos *int
	if err := r.db.Model(&GatewayGroup{}).Select("MAX(position)").Scan(&maxPos).Error; err != nil {
		return 0, err
	}
	if maxPos == nil {
		return 0, nil
	}
	return *maxPos + 1, nil
}

// Reorder 按 ids 顺序重写 position（0..n-1）。未出现在 ids 中的组保持原 position。
func (r *GatewayGroups) Reorder(ids []uint) (err error) {
	defer bumpGatewayConfig(&err)
	if len(ids) == 0 {
		return nil
	}
	return r.db.Transaction(func(tx *gorm.DB) error {
		seen := make(map[uint]struct{}, len(ids))
		for i, id := range ids {
			if id == 0 {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			if err := tx.Model(&GatewayGroup{}).Where("id = ?", id).
				Update("position", i).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

// FindByID 按主键查询。
func (r *GatewayGroups) FindByID(id uint) (*GatewayGroup, error) {
	var item GatewayGroup
	if err := r.db.First(&item, id).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

// FindByName 按名称查询。
func (r *GatewayGroups) FindByName(name string) (*GatewayGroup, error) {
	var item GatewayGroup
	if err := r.db.Where("name = ?", name).First(&item).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

// Create 插入记录。
//
// default:true 的布尔列在 gorm Create 时传 false 会被换成列默认值（并回写结构体），
// 先记下调用方的取值，插入后显式写回。
func (r *GatewayGroups) Create(item *GatewayGroup) (err error) {
	defer bumpGatewayConfig(&err)
	retry, failover, modelAware := item.RetryEnabled, item.FailoverEnabled, item.ModelAwareRouting
	return r.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(item).Error; err != nil {
			return err
		}
		item.RetryEnabled, item.FailoverEnabled, item.ModelAwareRouting = retry, failover, modelAware
		if retry && failover && modelAware {
			return nil
		}
		return tx.Model(item).Select("RetryEnabled", "FailoverEnabled", "ModelAwareRouting").Updates(item).Error
	})
}

// Update 全量保存。
func (r *GatewayGroups) Update(item *GatewayGroup) (err error) {
	defer bumpGatewayConfig(&err)
	return r.db.Save(item).Error
}

// Delete 按主键删除。
func (r *GatewayGroups) Delete(id uint) (err error) {
	defer bumpGatewayConfig(&err)
	return r.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("gateway_group_id = ?", id).Delete(&GatewayRoute{}).Error; err != nil {
			return err
		}
		if err := tx.Where("group_id = ?", id).Delete(&GatewayKey{}).Error; err != nil {
			return err
		}
		return tx.Delete(&GatewayGroup{}, id).Error
	})
}

// GatewayKeys 网关密钥仓储。
type GatewayKeys struct{ db *gorm.DB }

// NewGatewayKeys 构造网关密钥仓储。
func NewGatewayKeys(db *gorm.DB) *GatewayKeys { return &GatewayKeys{db: db} }

// List 分页列表。
func (r *GatewayKeys) List() ([]GatewayKey, error) {
	var list []GatewayKey
	if err := r.db.Order("id DESC").Find(&list).Error; err != nil {
		return nil, err
	}
	return list, nil
}

// ListByGroupID 列出某分组下资源。
func (r *GatewayKeys) ListByGroupID(groupID uint) ([]GatewayKey, error) {
	var list []GatewayKey
	if err := r.db.Where("group_id = ?", groupID).Order("id DESC").Find(&list).Error; err != nil {
		return nil, err
	}
	return list, nil
}

// FindByID 按主键查询。
func (r *GatewayKeys) FindByID(id uint) (*GatewayKey, error) {
	var item GatewayKey
	if err := r.db.First(&item, id).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

// FindByHash 按密钥哈希查询。
func (r *GatewayKeys) FindByHash(hash string) (*GatewayKey, error) {
	var item GatewayKey
	if err := r.db.Where("key_hash = ?", hash).First(&item).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

// FindByName 按名称查询。
func (r *GatewayKeys) FindByName(name string) (*GatewayKey, error) {
	var item GatewayKey
	if err := r.db.Where("name = ?", name).First(&item).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

// Create 插入记录。
func (r *GatewayKeys) Create(item *GatewayKey) (err error) {
	defer bumpGatewayConfig(&err)
	return r.db.Create(item).Error
}

// Update 全量保存。
func (r *GatewayKeys) Update(item *GatewayKey) (err error) {
	defer bumpGatewayConfig(&err)
	return r.db.Save(item).Error
}

// Delete 按主键删除。
func (r *GatewayKeys) Delete(id uint) (err error) {
	defer bumpGatewayConfig(&err)
	return r.db.Delete(&GatewayKey{}, id).Error
}

// DeleteWithGroupMutation 在同一事务内更新所属组并删除 Key。
func (r *GatewayKeys) DeleteWithGroupMutation(id uint, mutate func(*GatewayGroup) bool) (err error) {
	defer bumpGatewayConfig(&err)
	return r.db.Transaction(func(tx *gorm.DB) error {
		var key GatewayKey
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&key, id).Error; err != nil {
			return err
		}
		var group GatewayGroup
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&group, key.GroupID).Error; err != nil {
			return err
		}
		if mutate != nil && mutate(&group) {
			if err := tx.Model(&GatewayGroup{}).Where("id = ?", group.ID).Update("system_prompt_rules_json", group.SystemPromptRulesJSON).Error; err != nil {
				return err
			}
		}
		return tx.Delete(&key).Error
	})
}

// TouchLastUsed 更新密钥最近使用时间。
func (r *GatewayKeys) TouchLastUsed(id uint, at time.Time) error {
	return r.db.Model(&GatewayKey{}).Where("id = ?", id).Updates(map[string]any{
		"last_used_at": at,
	}).Error
}

// AddQuotaUsed 累加密钥已用额度。
func (r *GatewayKeys) AddQuotaUsed(id uint, amount float64) (err error) {
	defer bumpGatewayConfig(&err)
	if amount == 0 {
		return nil
	}
	return r.db.Model(&GatewayKey{}).Where("id = ?", id).
		UpdateColumn("quota_used", gorm.Expr("quota_used + ?", amount)).Error
}

// KeyUsageDelta 一把密钥在一个写回周期内累计的已用额度与最后使用时间（网关后台批量写回用）。
type KeyUsageDelta struct {
	QuotaUsed  float64
	LastUsedAt *time.Time
}

// ApplyUsageDeltas 一个事务写回多把密钥的额度增量与最后使用时间。
// 只有额度变了才让网关配置版本加一（额度检查要看到新值；最后使用时间不影响转发，不必让缓存失效）。
func (r *GatewayKeys) ApplyUsageDeltas(deltas map[uint]KeyUsageDelta) error {
	if len(deltas) == 0 {
		return nil
	}
	quotaChanged := false
	err := r.db.Transaction(func(tx *gorm.DB) error {
		for id, d := range deltas {
			updates := map[string]any{}
			if d.QuotaUsed != 0 {
				updates["quota_used"] = gorm.Expr("quota_used + ?", d.QuotaUsed)
				quotaChanged = true
			}
			if d.LastUsedAt != nil {
				updates["last_used_at"] = *d.LastUsedAt
			}
			if len(updates) == 0 {
				continue
			}
			if err := tx.Model(&GatewayKey{}).Where("id = ?", id).Updates(updates).Error; err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil && quotaChanged {
		gatewayConfigVersion.Add(1)
	}
	return err
}

// GatewayRoutes 网关路由仓储。
type GatewayRoutes struct{ db *gorm.DB }

// ErrGatewayRouteChanged 在读取上游并准备绑定密钥期间，目标路由已被并发修改或删除。
var ErrGatewayRouteChanged = errors.New("gateway route changed during key binding")

// NewGatewayRoutes 构造网关路由仓储。
func NewGatewayRoutes(db *gorm.DB) *GatewayRoutes { return &GatewayRoutes{db: db} }

// ListByGroupID 列出某分组下资源。
func (r *GatewayRoutes) ListByGroupID(groupID uint) ([]GatewayRoute, error) {
	var list []GatewayRoute
	if err := r.db.Where("gateway_group_id = ?", groupID).Order("position ASC, id ASC").Find(&list).Error; err != nil {
		return nil, err
	}
	// 不过期即清 reason：调度层用 until 判断是否仍暂停；reason 作为「上次错误」保留供管理端查看
	return list, nil
}

// FindByID 按主键查询。
func (r *GatewayRoutes) FindByID(id uint) (*GatewayRoute, error) {
	var item GatewayRoute
	if err := r.db.First(&item, id).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

// SameGatewayRouteSource 判断两条路由是否指向相同的上游来源（直连渠道 ID，或监控渠道 + 源分组）。
func SameGatewayRouteSource(left, right GatewayRoute) bool {
	if left.NormalizeSourceKind() != right.NormalizeSourceKind() {
		return false
	}
	if left.NormalizeSourceKind() == GatewayRouteSourceProvider {
		return left.GatewayProviderID == right.GatewayProviderID
	}
	if left.SourceChannelID != right.SourceChannelID {
		return false
	}
	if left.SourceGroupID != nil || right.SourceGroupID != nil {
		return left.SourceGroupID != nil && right.SourceGroupID != nil &&
			*left.SourceGroupID == *right.SourceGroupID
	}
	return strings.TrimSpace(left.SourceGroupName) == strings.TrimSpace(right.SourceGroupName)
}

// BindSourceKeyIfUnchanged 仅当路由快照未发生任何来源、绑定或更新时间变更时，原子更新其上游密钥绑定。
func (r *GatewayRoutes) BindSourceKeyIfUnchanged(expected *GatewayRoute, keyID int64, keyName, keyCipher string, siteURL ...string) (err error) {
	defer bumpGatewayConfig(&err)
	if expected == nil || expected.ID == 0 {
		return ErrGatewayRouteChanged
	}
	query := r.db.Session(&gorm.Session{Logger: r.db.Logger.LogMode(logger.Silent)}).Model(&GatewayRoute{}).Where(map[string]any{
		"id":                  expected.ID,
		"gateway_group_id":    expected.GatewayGroupID,
		"source_channel_id":   expected.SourceChannelID,
		"gateway_provider_id": expected.GatewayProviderID,
		"source_group_id":     expected.SourceGroupID,
		"source_api_key_id":   expected.SourceAPIKeyID,
	})
	for _, field := range []struct{ column, value string }{
		{"source_kind", expected.SourceKind},
		{"source_group_name", expected.SourceGroupName},
		{"source_api_key_name", expected.SourceAPIKeyName},
		{"source_api_key_cipher", expected.SourceAPIKeyCipher},
	} {
		comparison := "COALESCE(?, '') = ?"
		if r.db.Dialector.Name() == "mysql" {
			comparison = "BINARY COALESCE(?, '') = BINARY ?"
		}
		query = query.Where(clause.Expr{SQL: comparison, Vars: []any{clause.Column{Name: field.column}, field.value}})
	}
	if expected.UpdatedAt.IsZero() {
		query = query.Where("updated_at IS NULL OR updated_at = ?", expected.UpdatedAt)
	} else {
		query = query.Where("updated_at = ?", expected.UpdatedAt)
	}
	updates := map[string]any{
		"source_api_key_id":     keyID,
		"source_api_key_name":   keyName,
		"source_api_key_cipher": keyCipher,
		"updated_at":            time.Now(),
	}
	if len(siteURL) > 0 {
		if normalizedSite := strings.TrimRight(strings.TrimSpace(siteURL[0]), "/"); normalizedSite != "" {
			updates["source_site_url"] = normalizedSite
		}
	}
	result := query.Updates(updates)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return ErrGatewayRouteChanged
	}
	return nil
}

// SaveForGroup 全量保存某组下的路由列表。
//
// 重要：尽量保留已有 route.ID（原地 Update），避免「删表重建」导致 usage 日志里的
// route_id 悬空，从而丢失「上游密钥名 / 源分组」等展示字段。仅真正删除的路由才 Delete。
//
// position 有 (group_id, position) 唯一索引：先写临时 position 再写最终值，避免换序冲突。
func (r *GatewayRoutes) SaveForGroup(groupID uint, list []GatewayRoute) (err error) {
	defer bumpGatewayConfig(&err)
	return r.db.Transaction(func(tx *gorm.DB) error {
		var existing []GatewayRoute
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("gateway_group_id = ?", groupID).Find(&existing).Error; err != nil {
			return err
		}
		byID := make(map[uint]GatewayRoute, len(existing))
		for _, e := range existing {
			byID[e.ID] = e
		}
		keep := make(map[uint]struct{}, len(list))

		// 阶段 1：已有行先挪到临时 position，腾出唯一索引槽位
		tmpBase := 1_000_000
		for _, e := range existing {
			if err := tx.Model(&GatewayRoute{}).Where("id = ?", e.ID).
				Update("position", tmpBase+int(e.ID)).Error; err != nil {
				return err
			}
		}

		for i := range list {
			prev, hasPrev := byID[list[i].ID]
			if !hasPrev {
				// 客户端传来的 id 不属于本组（或不存在）→ 视为新建
				list[i].ID = 0
			} else {
				keep[list[i].ID] = struct{}{}
			}
			list[i].GatewayGroupID = groupID
			list[i].Position = i
			normalizeGatewayRoute(&list[i])
			// 已有路由沿用原来的创建时间：客户端传来的是零值，Save 会把它写回去，
			// MySQL 严格模式（NO_ZERO_DATE）拒绝 '0000-00-00'（Error 1292），整组路由保存失败。
			// 以前只在来源没变时才沿用，换了来源渠道的路由就会撞上
			if hasPrev {
				list[i].CreatedAt = prev.CreatedAt
			}

			// 保留已有上游密钥 / 暂停状态：来源未变时不丢
			sameSource := hasPrev && SameGatewayRouteSource(prev, list[i])
			if sameSource {
				list[i].SourceAPIKeyID = prev.SourceAPIKeyID
				list[i].SourceAPIKeyName = prev.SourceAPIKeyName
				list[i].SourceAPIKeyCipher = prev.SourceAPIKeyCipher
				list[i].SourceSiteURL = prev.SourceSiteURL
				list[i].TempUnschedulableUntil = prev.TempUnschedulableUntil
				list[i].TempUnschedulableReason = prev.TempUnschedulableReason
				list[i].TempUnschedulableAt = prev.TempUnschedulableAt
				list[i].TempUnschedulableRequestID = prev.TempUnschedulableRequestID
				list[i].RecoverSuccessStreak = prev.RecoverSuccessStreak
				list[i].AutoDisabled = prev.AutoDisabled
				list[i].AutoDisabledAt = prev.AutoDisabledAt
				list[i].AutoDisabledReason = prev.AutoDisabledReason
			} else {
				list[i].SourceAPIKeyID = 0
				list[i].SourceAPIKeyName = ""
				list[i].SourceAPIKeyCipher = ""
				list[i].SourceSiteURL = ""
				list[i].TempUnschedulableUntil = nil
				list[i].TempUnschedulableReason = ""
				list[i].TempUnschedulableAt = nil
				list[i].TempUnschedulableRequestID = ""
				list[i].RecoverSuccessStreak = 0
				list[i].AutoDisabled = false
				list[i].AutoDisabledAt = nil
				list[i].AutoDisabledReason = ""
			}

			if hasPrev {
				if err := tx.Save(&list[i]).Error; err != nil {
					return err
				}
			} else {
				list[i].ID = 0
				// Enabled 是 default:true：新建禁用路由时 Create 会把 false 换成 true，插入后写回
				enabled := list[i].Enabled
				if err := tx.Create(&list[i]).Error; err != nil {
					return err
				}
				if !enabled {
					list[i].Enabled = false
					if err := tx.Model(&list[i]).Update("enabled", false).Error; err != nil {
						return err
					}
				}
			}
		}
		// 删除本次未提交的旧路由
		for id := range byID {
			if _, ok := keep[id]; ok {
				continue
			}
			if err := tx.Delete(&GatewayRoute{}, id).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

func normalizeGatewayRoute(item *GatewayRoute) {
	kind := item.NormalizeSourceKind()
	item.SourceKind = kind
	if kind == GatewayRouteSourceProvider {
		item.SourceChannelID = 0
		item.SourceGroupID = nil
		item.SourceGroupName = ""
	} else {
		item.GatewayProviderID = 0
	}
	if item.Weight <= 0 {
		item.Weight = 1
	}
	if strings.TrimSpace(item.RateConvertMode) == "" {
		item.RateConvertMode = "raw"
	}
	// UA 策略：非法/空 → passthrough；非 custom 清空自定义串
	mode := strings.ToLower(strings.TrimSpace(item.UserAgentMode))
	switch mode {
	case GatewayUserAgentModeGroup, GatewayUserAgentModeCustom:
		item.UserAgentMode = mode
	default:
		item.UserAgentMode = GatewayUserAgentModePassthrough
	}
	item.UserAgentCustom = strings.TrimSpace(item.UserAgentCustom)
	if item.UserAgentMode != GatewayUserAgentModeCustom {
		item.UserAgentCustom = ""
	}
	// 非 custom 时 rate_convert_value 仅作占位，与网关路由倍率换算一致置 1；
	// billing_rate_multiplier 由前端按源分组换算写入（原值=源 ratio），
	// 运行时计费以 RateForRoute 为准，此处不强制改写为 1。
	if strings.TrimSpace(item.RateConvertMode) != "custom" && item.RateConvertValue == 0 {
		item.RateConvertValue = 1
	}
	if item.BillingRateMultiplier <= 0 {
		item.BillingRateMultiplier = 1
	}
	if item.Concurrency <= 0 {
		item.Concurrency = 10
	}
	up := strings.ToLower(strings.TrimSpace(item.UpstreamProtocol))
	switch up {
	case GatewayUpstreamProtocolOpenAI, "chat", "chat_completions":
		item.UpstreamProtocol = GatewayUpstreamProtocolOpenAIChat
	case GatewayUpstreamProtocolOpenAIChat,
		GatewayUpstreamProtocolOpenAIResponses,
		GatewayUpstreamProtocolAnthropic,
		GatewayUpstreamProtocolGemini,
		GatewayUpstreamProtocolAuto:
		item.UpstreamProtocol = up
	case "responses":
		item.UpstreamProtocol = GatewayUpstreamProtocolOpenAIResponses
	case "claude":
		item.UpstreamProtocol = GatewayUpstreamProtocolAnthropic
	case "google":
		item.UpstreamProtocol = GatewayUpstreamProtocolGemini
	case "":
		item.UpstreamProtocol = GatewayUpstreamProtocolAuto
	default:
		item.UpstreamProtocol = GatewayUpstreamProtocolAuto
	}
	item.SourceGroupName = strings.TrimSpace(item.SourceGroupName)
	item.SupportedModels = NormalizeModelList(item.SupportedModels)
}

// NormalizeModelList 模型名清单：去空白、去空项、不区分大小写去重（保留第一次出现的写法）；空清单返回 nil。
func NormalizeModelList(list []string) []string {
	var out []string
	seen := map[string]struct{}{}
	for _, m := range list {
		m = strings.TrimSpace(m)
		if m == "" {
			continue
		}
		k := strings.ToLower(m)
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, m)
	}
	return out
}

// Update 全量保存。
func (r *GatewayRoutes) Update(item *GatewayRoute) (err error) {
	defer bumpGatewayConfig(&err)
	return r.db.Save(item).Error
}

// FindKeyedBySourceKeyName 任意一条已存了该上游 Key（按名字）的路由；上游 Key 按「渠道 + 源分组」跨网关组共用。
func (r *GatewayRoutes) FindKeyedBySourceKeyName(name string) (*GatewayRoute, error) {
	var item GatewayRoute
	err := r.db.Where("source_api_key_name = ? AND source_api_key_cipher <> ''", name).Order("id ASC").First(&item).Error
	if err != nil {
		return nil, err
	}
	return &item, nil
}

// UpdateSourceKey 更新路由绑定的上游密钥密文。
func (r *GatewayRoutes) UpdateSourceKey(id uint, keyID int64, keyName, keyCipher string) (err error) {
	defer bumpGatewayConfig(&err)
	return r.db.Model(&GatewayRoute{}).Where("id = ?", id).Updates(map[string]any{
		"source_api_key_id":     keyID,
		"source_api_key_name":   keyName,
		"source_api_key_cipher": keyCipher,
	}).Error
}

// ClearSourceKeysByChannel 清空某监控渠道关联的全部路由上游密钥绑定（不触碰直连渠道及其他渠道路由）。
func (r *GatewayRoutes) ClearSourceKeysByChannel(channelID uint) (err error) {
	if channelID == 0 {
		return nil
	}
	defer bumpGatewayConfig(&err)
	return r.db.Model(&GatewayRoute{}).
		Where("source_channel_id = ? AND source_kind IN ?", channelID, []string{GatewayRouteSourceMonitor, ""}).
		Updates(map[string]any{
			"source_api_key_id":     0,
			"source_api_key_name":   "",
			"source_api_key_cipher": "",
			"source_site_url":       "",
			"updated_at":            time.Now(),
		}).Error
}

// UpdateSourceGroupSnapshot 补全源分组显示名（保留 source_group_id）。
func (r *GatewayRoutes) UpdateSourceGroupSnapshot(id uint, groupID *int64, groupName string) (err error) {
	defer bumpGatewayConfig(&err)
	updates := map[string]any{
		"source_group_name": strings.TrimSpace(groupName),
	}
	if groupID != nil {
		updates["source_group_id"] = *groupID
	}
	return r.db.Model(&GatewayRoute{}).Where("id = ?", id).Updates(updates).Error
}

// SetTempUnschedulable 写入冷却截止时间、错误详情，以及触发失败的请求时间/ request_id。
func (r *GatewayRoutes) SetTempUnschedulable(id uint, until time.Time, reason string, failedAt time.Time, requestID string) (err error) {
	defer bumpGatewayConfig(&err)
	if failedAt.IsZero() {
		failedAt = time.Now()
	}
	return r.db.Model(&GatewayRoute{}).Where("id = ?", id).Updates(map[string]any{
		"temp_unschedulable_until":      until,
		"temp_unschedulable_reason":     reason,
		"temp_unschedulable_at":         failedAt,
		"temp_unschedulable_request_id": strings.TrimSpace(requestID),
		"recover_success_streak":        0,
	}).Error
}

// SetTempUnschedulableForSource 让共用同一上游账号的路由一起冷却（余额属于账号，不属于某条路由）：
// 监控渠道按 source_channel_id，直连渠道按 gateway_provider_id，跨组生效；已经冷却得更久的不缩短。
// 返回受影响的路由数。
func (r *GatewayRoutes) SetTempUnschedulableForSource(sourceKind string, sourceID uint, until time.Time, reason string, failedAt time.Time, requestID string) (n int64, err error) {
	defer bumpGatewayConfig(&err)
	if sourceID == 0 {
		return 0, nil
	}
	if failedAt.IsZero() {
		failedAt = time.Now()
	}
	q := r.db.Model(&GatewayRoute{})
	if sourceKind == GatewayRouteSourceProvider {
		q = q.Where("gateway_provider_id = ? AND (source_kind = ? OR (source_kind = '' AND source_channel_id = 0))", sourceID, GatewayRouteSourceProvider)
	} else {
		q = q.Where("source_channel_id = ? AND source_kind IN ?", sourceID, []string{GatewayRouteSourceMonitor, ""})
	}
	res := q.Where("temp_unschedulable_until IS NULL OR temp_unschedulable_until < ?", until).Updates(map[string]any{
		"temp_unschedulable_until":      until,
		"temp_unschedulable_reason":     reason,
		"temp_unschedulable_at":         failedAt,
		"temp_unschedulable_request_id": strings.TrimSpace(requestID),
		"recover_success_streak":        0,
	})
	return res.RowsAffected, res.Error
}

// ListBalancePausedRoutes 某监控渠道下因余额不足还停着的路由：冷却未到期，或累计停用（原因里带 marker）。
func (r *GatewayRoutes) ListBalancePausedRoutes(channelID uint, marker string, now time.Time) ([]uint, error) {
	var ids []uint
	like := "%" + marker + "%"
	err := r.db.Model(&GatewayRoute{}).
		Where("source_channel_id = ? AND source_kind IN ?", channelID, []string{GatewayRouteSourceMonitor, ""}).
		Where("(temp_unschedulable_until > ? AND temp_unschedulable_reason LIKE ?) OR (auto_disabled = ? AND auto_disabled_reason LIKE ?)",
			now, like, true, like).
		Pluck("id", &ids).Error
	return ids, err
}

// ResumeRoutes 结束这些路由的冷却（恢复调度），自动禁用只解除原因里带 marker 的——
// 同一路由若因别的原因（如密钥失效）被停用，不跟着恢复。保留错误原因 / 时间 / request_id 供排查。
func (r *GatewayRoutes) ResumeRoutes(ids []uint, marker string) (err error) {
	defer bumpGatewayConfig(&err)
	if len(ids) == 0 {
		return nil
	}
	like := "%" + marker + "%"
	return r.db.Exec(
		`UPDATE gateway_routes SET
		   temp_unschedulable_until = NULL,
		   auto_disabled = CASE WHEN auto_disabled_reason LIKE ? THEN ? ELSE auto_disabled END,
		   auto_disabled_at = CASE WHEN auto_disabled_reason LIKE ? THEN NULL ELSE auto_disabled_at END,
		   auto_disabled_reason = CASE WHEN auto_disabled_reason LIKE ? THEN '' ELSE auto_disabled_reason END,
		   updated_at = ?
		 WHERE id IN ?`,
		like, false, like, like, time.Now(), ids,
	).Error
}

// CountUnschedulable 当前在冷却中（temp_unschedulable_until 未到期）与自动禁用中的路由数（指标用）。
func (r *GatewayRoutes) CountUnschedulable(now time.Time) (paused, autoDisabled int64, err error) {
	if err = r.db.Model(&GatewayRoute{}).Where("temp_unschedulable_until > ?", now).Count(&paused).Error; err != nil {
		return 0, 0, err
	}
	if err = r.db.Model(&GatewayRoute{}).Where("auto_disabled = ?", true).Count(&autoDisabled).Error; err != nil {
		return 0, 0, err
	}
	return paused, autoDisabled, nil
}

// ClearTempUnschedulable 手动清除暂停时间与错误信息（含自动禁用）。
func (r *GatewayRoutes) ClearTempUnschedulable(id uint) (err error) {
	defer bumpGatewayConfig(&err)
	// 用 Exec 强制写 NULL；GORM Updates(map) 对 nil 在部分版本会跳过
	return r.db.Exec(
		`UPDATE gateway_routes SET temp_unschedulable_until = NULL, temp_unschedulable_reason = '', temp_unschedulable_at = NULL, temp_unschedulable_request_id = '', recover_success_streak = 0, auto_disabled = ?, auto_disabled_at = NULL, auto_disabled_reason = '', updated_at = ? WHERE id = ?`,
		false, time.Now(), id,
	).Error
}

// SetAutoDisabled 自动禁用路由（鉴权 / 额度类错误），同时记下触发的失败请求。
func (r *GatewayRoutes) SetAutoDisabled(id uint, reason string, at time.Time, requestID string) (err error) {
	defer bumpGatewayConfig(&err)
	if at.IsZero() {
		at = time.Now()
	}
	return r.db.Model(&GatewayRoute{}).Where("id = ?", id).Updates(map[string]any{
		"auto_disabled":                 true,
		"auto_disabled_at":              at,
		"auto_disabled_reason":          reason,
		"temp_unschedulable_reason":     reason,
		"temp_unschedulable_at":         at,
		"temp_unschedulable_request_id": strings.TrimSpace(requestID),
		"recover_success_streak":        0,
	}).Error
}

// ClearAutoDisabled 探测恢复后解除自动禁用（保留错误残留，交由连续成功逻辑清理）。
func (r *GatewayRoutes) ClearAutoDisabled(id uint) (err error) {
	defer bumpGatewayConfig(&err)
	return r.db.Exec(
		`UPDATE gateway_routes SET auto_disabled = ?, auto_disabled_at = NULL, auto_disabled_reason = '', updated_at = ? WHERE id = ?`,
		false, time.Now(), id,
	).Error
}

// ListAutoDisabled 列出被自动禁用且仍启用的路由（供恢复探测）。
func (r *GatewayRoutes) ListAutoDisabled() ([]GatewayRoute, error) {
	var list []GatewayRoute
	err := r.db.Where("auto_disabled = ? AND enabled = ?", true, true).Order("id ASC").Find(&list).Error
	return list, err
}

// ClearTempUnschedulableUntil 仅结束临时暂停（恢复调度），保留 reason / request_id / at 供排查。
func (r *GatewayRoutes) ClearTempUnschedulableUntil(id uint) (err error) {
	defer bumpGatewayConfig(&err)
	return r.db.Exec(
		`UPDATE gateway_routes SET temp_unschedulable_until = NULL, updated_at = ? WHERE id = ?`,
		time.Now(), id,
	).Error
}

// NoteSuccessForPauseError 路由请求成功时调用：
// 1) 立刻结束冷却（恢复可调度）；
// 2) 若仍有错误残留，累加连续成功次数；
// 3) 达到 RouteRecoverSuccessClearStreak 后清空「已恢复/错误/清除」相关展示字段。
func (r *GatewayRoutes) NoteSuccessForPauseError(id uint) (err error) {
	defer bumpGatewayConfig(&err)
	if id == 0 {
		return nil
	}
	now := time.Now()
	// 仅处理仍有暂停/错误残留的路由，避免无意义写放大
	if err := r.db.Exec(
		`UPDATE gateway_routes
		 SET recover_success_streak = recover_success_streak + 1,
		     temp_unschedulable_until = NULL,
		     updated_at = ?
		 WHERE id = ?
		   AND (
		     (temp_unschedulable_reason IS NOT NULL AND temp_unschedulable_reason != '')
		     OR temp_unschedulable_until IS NOT NULL
		     OR (temp_unschedulable_request_id IS NOT NULL AND temp_unschedulable_request_id != '')
		     OR temp_unschedulable_at IS NOT NULL
		   )`,
		now, id,
	).Error; err != nil {
		return err
	}
	return r.db.Exec(
		`UPDATE gateway_routes
		 SET temp_unschedulable_until = NULL,
		     temp_unschedulable_reason = '',
		     temp_unschedulable_at = NULL,
		     temp_unschedulable_request_id = '',
		     recover_success_streak = 0,
		     updated_at = ?
		 WHERE id = ? AND recover_success_streak >= ?`,
		now, id, RouteRecoverSuccessClearStreak,
	).Error
}

type GatewayUsageCleanupStatus string

const (
	GatewayUsageCleanupRunning GatewayUsageCleanupStatus = "running"
	GatewayUsageCleanupSuccess GatewayUsageCleanupStatus = "success"
	GatewayUsageCleanupError   GatewayUsageCleanupStatus = "error"
)

// GatewayUsageCleanupJob 是一次后台清理的快照；进度在每批提交后更新。
type GatewayUsageCleanupJob struct {
	ID         string                    `json:"job_id"`
	Status     GatewayUsageCleanupStatus `json:"status"`
	All        bool                      `json:"all"`
	Before     *time.Time                `json:"before,omitempty"`
	Deleted    int64                     `json:"deleted"`
	Error      string                    `json:"error,omitempty"`
	StartedAt  time.Time                 `json:"started_at"`
	FinishedAt *time.Time                `json:"finished_at,omitempty"`
}

var ErrGatewayUsageCleanupRunning = fmt.Errorf("usage cleanup already running")

// GatewayUsageLogs 使用记录仓储。
type GatewayUsageLogs struct {
	db         *gorm.DB
	cleanupMu  sync.Mutex
	cleanupJob *GatewayUsageCleanupJob
}

// NewGatewayUsageLogs 构造用量日志仓储。
func NewGatewayUsageLogs(db *gorm.DB) *GatewayUsageLogs { return &GatewayUsageLogs{db: db} }

// StartCleanup 启动一个后台清理任务；同一实例同时只允许一个大范围清理。
func (r *GatewayUsageLogs) StartCleanup(all bool, before *time.Time) (GatewayUsageCleanupJob, error) {
	if !all && (before == nil || before.IsZero()) {
		return GatewayUsageCleanupJob{}, fmt.Errorf("before time required")
	}
	r.cleanupMu.Lock()
	if r.cleanupJob != nil && r.cleanupJob.Status == GatewayUsageCleanupRunning {
		r.cleanupMu.Unlock()
		return GatewayUsageCleanupJob{}, ErrGatewayUsageCleanupRunning
	}
	var beforeCopy *time.Time
	if before != nil {
		t := *before
		beforeCopy = &t
	}
	job := &GatewayUsageCleanupJob{
		ID:        fmt.Sprintf("usage-cleanup-%d", time.Now().UnixNano()),
		Status:    GatewayUsageCleanupRunning,
		All:       all,
		Before:    beforeCopy,
		StartedAt: time.Now(),
	}
	r.cleanupJob = job
	snapshot := *job
	r.cleanupMu.Unlock()

	go r.runCleanup(all, beforeCopy)
	return snapshot, nil
}

// LatestCleanupJob 返回最近一次任务快照；进程重启后任务状态不保留。
func (r *GatewayUsageLogs) LatestCleanupJob() (GatewayUsageCleanupJob, bool) {
	r.cleanupMu.Lock()
	defer r.cleanupMu.Unlock()
	if r.cleanupJob == nil {
		return GatewayUsageCleanupJob{}, false
	}
	return *r.cleanupJob, true
}

func (r *GatewayUsageLogs) runCleanup(all bool, before *time.Time) {
	var deleted int64
	var err error
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("usage cleanup panic: %v", recovered)
		}
		r.cleanupMu.Lock()
		if r.cleanupJob != nil {
			r.cleanupJob.Deleted = deleted
			r.cleanupJob.Status = GatewayUsageCleanupSuccess
			if err != nil {
				r.cleanupJob.Status = GatewayUsageCleanupError
				r.cleanupJob.Error = err.Error()
			}
			now := time.Now()
			r.cleanupJob.FinishedAt = &now
		}
		r.cleanupMu.Unlock()
	}()

	progress := func(n int64) {
		deleted = n
		r.cleanupMu.Lock()
		if r.cleanupJob != nil {
			r.cleanupJob.Deleted = n
		}
		r.cleanupMu.Unlock()
	}
	if all {
		deleted, err = r.deleteAllWithProgress(progress)
	} else {
		deleted, err = r.deleteBeforeWithProgress(*before, progress)
	}
}

// Create 插入记录。
func (r *GatewayUsageLogs) Create(item *GatewayUsageLog) error {
	if item.CreatedAt.IsZero() {
		item.CreatedAt = time.Now()
	}
	return r.db.Create(item).Error
}

// CreateBatch 一个事务批量插入用量日志（网关后台批量写入用）。
func (r *GatewayUsageLogs) CreateBatch(items []*GatewayUsageLog) error {
	if len(items) == 0 {
		return nil
	}
	now := time.Now()
	for _, item := range items {
		if item.CreatedAt.IsZero() {
			item.CreatedAt = now
		}
	}
	// 每批 100 行：单条用量日志列很多，控制单条 INSERT 的参数个数
	return r.db.CreateInBatches(items, 100).Error
}

// CountBefore 统计 created_at < before 的记录数。
func (r *GatewayUsageLogs) CountBefore(before time.Time) (int64, error) {
	if before.IsZero() {
		return 0, fmt.Errorf("before time required")
	}
	var n int64
	q := r.db.Model(&GatewayUsageLog{})
	if isSQLite(r.db) {
		q = q.Where("CAST(strftime('%s', created_at) AS INTEGER) < ?", before.Unix())
	} else {
		q = q.Where("created_at < ?", before)
	}
	err := q.Count(&n).Error
	return n, err
}

// CountAll 统计全部使用记录数。
func (r *GatewayUsageLogs) CountAll() (int64, error) {
	var n int64
	err := r.db.Model(&GatewayUsageLog{}).Count(&n).Error
	return n, err
}

const gatewayUsageDeleteBatchSize = 5000

// DeleteBefore 删除 created_at < before 的使用记录，返回删除行数。
func (r *GatewayUsageLogs) DeleteBefore(before time.Time) (int64, error) {
	return r.deleteBeforeWithProgress(before, nil)
}

func (r *GatewayUsageLogs) deleteBeforeWithProgress(before time.Time, progress func(int64)) (int64, error) {
	if before.IsZero() {
		return 0, fmt.Errorf("before time required")
	}
	q := r.db.Model(&GatewayUsageLog{})
	if isSQLite(r.db) {
		q = q.Where("CAST(strftime('%s', created_at) AS INTEGER) < ?", before.Unix())
	} else {
		q = q.Where("created_at < ?", before)
	}
	return r.deleteInBatchesWithProgress(q, gatewayUsageDeleteBatchSize, progress)
}

// deleteInBatches 按主键分批删除，避免大表清理产生单条超长 DELETE 和长时间持锁。
// maxID 固定本次清理边界，避免持续写入时 DeleteAll 永远追不上新记录。
func (r *GatewayUsageLogs) deleteInBatches(scope *gorm.DB, batchSize int) (int64, error) {
	return r.deleteInBatchesWithProgress(scope, batchSize, nil)
}

func (r *GatewayUsageLogs) deleteInBatchesWithProgress(scope *gorm.DB, batchSize int, progress func(int64)) (int64, error) {
	if batchSize <= 0 {
		return 0, fmt.Errorf("delete batch size must be positive")
	}
	if !isSQLite(scope) {
		// 清理通常从最旧（最小 ID）记录开始；强制主键避免 created_at 索引带来逐批 filesort。
		scope = scope.Table("gateway_usage_logs FORCE INDEX (PRIMARY)")
	}
	var maxID uint
	if err := scope.Session(&gorm.Session{}).Select("COALESCE(MAX(id),0)").Scan(&maxID).Error; err != nil {
		return 0, err
	}
	if maxID == 0 {
		return 0, nil
	}
	scope = scope.Where("id <= ?", maxID)

	var total int64
	for {
		var ids []uint
		if err := scope.Session(&gorm.Session{}).Select("id").Order("id ASC").Limit(batchSize).Find(&ids).Error; err != nil {
			return total, err
		}
		if len(ids) == 0 {
			return total, nil
		}
		res := r.db.Where("id IN ?", ids).Delete(&GatewayUsageLog{})
		total += res.RowsAffected
		if res.Error != nil {
			return total, res.Error
		}
		if progress != nil {
			progress(total)
		}
		if len(ids) < batchSize {
			return total, nil
		}
	}
}

// DeleteAll 分批删除全部使用记录，返回删除行数。
func (r *GatewayUsageLogs) DeleteAll() (int64, error) {
	return r.deleteAllWithProgress(nil)
}

func (r *GatewayUsageLogs) deleteAllWithProgress(progress func(int64)) (int64, error) {
	return r.deleteInBatchesWithProgress(r.db.Model(&GatewayUsageLog{}), gatewayUsageDeleteBatchSize, progress)
}

func normalizeGatewayUsageIDs(ids []uint) ([]uint, error) {
	if len(ids) == 0 {
		return nil, fmt.Errorf("usage ids required")
	}
	out := make([]uint, 0, len(ids))
	seen := make(map[uint]struct{}, len(ids))
	for _, id := range ids {
		if id == 0 {
			return nil, fmt.Errorf("usage id must be greater than zero")
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out, nil
}

// CountByIDs 统计指定 ID 的使用记录数。
func (r *GatewayUsageLogs) CountByIDs(ids []uint) (int64, error) {
	ids, err := normalizeGatewayUsageIDs(ids)
	if err != nil {
		return 0, err
	}
	var n int64
	err = r.db.Model(&GatewayUsageLog{}).Where("id IN ?", ids).Count(&n).Error
	return n, err
}

// DeleteByIDs 删除指定 ID 的使用记录，返回实际删除行数。
func (r *GatewayUsageLogs) DeleteByIDs(ids []uint) (int64, error) {
	ids, err := normalizeGatewayUsageIDs(ids)
	if err != nil {
		return 0, err
	}
	res := r.db.Where("id IN ?", ids).Delete(&GatewayUsageLog{})
	return res.RowsAffected, res.Error
}

type GatewayUsageQuery struct {
	GatewayGroupID uint
	GatewayKeyID   uint
	ChannelID      uint
	Model          string
	// RequestID 模糊匹配 request_id
	RequestID   string
	RequestType *int
	SuccessOnly *bool
	// ResultMode 结果筛选（优先于 SuccessOnly）：
	//   "" / all — 全部
	//   success / fail — 单条成功/失败（success 不含客户端断开）
	//   client / client_disconnect — 客户端主动断开（error_type=client）
	//   multi — 含重试/顺延（同 request_id 多条 或 attempt>1）
	//   multi_success — 最终成功且链路含重试/顺延（如 2/2·顺延）
	//   multi_fail — 含重试/顺延且最终失败
	ResultMode string
	From       *time.Time
	To         *time.Time
	Page       int
	PageSize   int
	// SkipCostSum 跳过全量费用汇总；管理端翻页使用统计接口的费用数据。
	SkipCostSum bool
	// SkipTotal 跳过全量计数；管理端用 stats.total_requests 异步补齐总数。
	SkipTotal bool
}

// GatewayUsageLogItem 列表展示用：原始日志 + 关联名称（非多租户用户字段）。
// 源分组 / 上游密钥名优先用日志快照字段（GatewayUsageLog.Source*）；
// 旧数据无快照时再按 route_id 回填。
type GatewayUsageLogItem struct {
	GatewayUsageLog
	GatewayKeyName   string `json:"gateway_key_name,omitempty"`
	GatewayGroupName string `json:"gateway_group_name,omitempty"`
	ChannelName      string `json:"channel_name,omitempty"`
	// ProviderName 直连渠道名：优先日志快照，否则 enrich 回填
}

type GatewayUsagePage struct {
	Items    []GatewayUsageLogItem `json:"items"`
	Total    int64                 `json:"total"`
	Page     int                   `json:"page"`
	PageSize int                   `json:"page_size"`
	Pages    int                   `json:"pages"`
	SumCost  float64               `json:"sum_cost"`
	HasMore  bool                  `json:"has_more"`
}

type GatewayUsageStats struct {
	TotalRequests            int64   `json:"total_requests"`
	SuccessCount             int64   `json:"success_count"`
	ErrorCount               int64   `json:"error_count"`
	TotalInputTokens         int64   `json:"total_input_tokens"`
	TotalOutputTokens        int64   `json:"total_output_tokens"`
	TotalCacheCreationTokens int64   `json:"total_cache_creation_tokens"`
	TotalCacheReadTokens     int64   `json:"total_cache_read_tokens"`
	TotalTokens              int64   `json:"total_tokens"`
	TotalCost                float64 `json:"total_cost"`
	TotalActualCost          float64 `json:"total_actual_cost"`
	AverageDurationMS        float64 `json:"average_duration_ms"`
	// RPM/TPM：近 5 分钟均值（对齐 sub2api），与筛选时间范围无关；TPM 仅 input+output
	RPM       int64                 `json:"rpm"`
	TPM       int64                 `json:"tpm"`
	Endpoints []GatewayEndpointStat `json:"endpoints"`
}

// GatewayUsageModelOption 使用记录模型下拉选项（按 requested_model 聚合）。
type GatewayUsageModelOption struct {
	Model string `json:"model"`
	Count int64  `json:"count"`
}

type GatewayEndpointStat struct {
	Endpoint string `json:"endpoint"`
	Requests int64  `json:"requests"`
}

// applyFilters 应用用量查询过滤。
func (r *GatewayUsageLogs) applyFilters(db *gorm.DB, q GatewayUsageQuery) *gorm.DB {
	if q.GatewayGroupID > 0 {
		db = db.Where("gateway_group_id = ?", q.GatewayGroupID)
	}
	if q.GatewayKeyID > 0 {
		db = db.Where("gateway_key_id = ?", q.GatewayKeyID)
	}
	if q.ChannelID > 0 {
		db = db.Where("channel_id = ?", q.ChannelID)
	}
	if m := strings.TrimSpace(q.Model); m != "" {
		// 下拉精确匹配请求模型 / 上游模型（兼容历史模糊：含 * 或 % 时走 LIKE）
		if strings.ContainsAny(m, "*%") {
			like := strings.ReplaceAll(m, "*", "%")
			if !strings.Contains(like, "%") {
				like = "%" + like + "%"
			}
			db = db.Where("requested_model LIKE ? OR upstream_model LIKE ?", like, like)
		} else {
			db = db.Where("requested_model = ? OR upstream_model = ?", m, m)
		}
	}
	if rid := strings.TrimSpace(q.RequestID); rid != "" {
		db = db.Where("request_id LIKE ?", "%"+rid+"%")
	}
	if q.RequestType != nil {
		db = db.Where("request_type = ?", *q.RequestType)
	}
	mode := strings.ToLower(strings.TrimSpace(q.ResultMode))
	switch mode {
	case "success":
		// 纯成功：不含客户端断开（新逻辑 success=true + error_type=client）
		db = db.Where(
			"success = ? AND (error_type IS NULL OR error_type = '' OR error_type != ?)",
			true, "client",
		)
	case "fail", "false", "error":
		// 真失败：不含客户端断开（旧数据可能 success=false + client）
		db = db.Where(
			"success = ? AND (error_type IS NULL OR error_type = '' OR error_type != ?)",
			false, "client",
		)
	case "client", "client_disconnect", "disconnect":
		// 流式 commit 后客户端主动断开（新旧 success 取值都覆盖）
		db = db.Where("error_type = ?", "client")
	case "multi", "retry", "failover", "chain":
		// 含重试/顺延：返回整条链路的所有 attempt 行，便于前端「查看全部 N 次尝试」
		db = db.Where(
			`request_id != '' AND request_id IN (
				SELECT request_id FROM gateway_usage_logs
				WHERE request_id != '' AND request_id IS NOT NULL
				GROUP BY request_id
				HAVING COUNT(*) > 1 OR MAX(attempt) > 1
					OR SUM(CASE WHEN attempt_kind IN ('retry','failover') THEN 1 ELSE 0 END) > 0
			)`,
		)
	case "multi_success", "failover_success", "chain_success":
		// 最终成功且链路有多次尝试（展示上即「成功 2/2 · 顺延」一类）
		db = db.Where(
			`request_id != '' AND request_id IN (
				SELECT request_id FROM gateway_usage_logs
				WHERE request_id != '' AND request_id IS NOT NULL
				GROUP BY request_id
				HAVING (COUNT(*) > 1 OR MAX(attempt) > 1
					OR SUM(CASE WHEN attempt_kind IN ('retry','failover') THEN 1 ELSE 0 END) > 0)
					AND SUM(CASE WHEN success = 1 OR success = true THEN 1 ELSE 0 END) > 0
			)`,
		)
	case "multi_fail", "chain_fail":
		db = db.Where(
			`request_id != '' AND request_id IN (
				SELECT request_id FROM gateway_usage_logs
				WHERE request_id != '' AND request_id IS NOT NULL
				GROUP BY request_id
				HAVING (COUNT(*) > 1 OR MAX(attempt) > 1
					OR SUM(CASE WHEN attempt_kind IN ('retry','failover') THEN 1 ELSE 0 END) > 0)
					AND SUM(CASE WHEN success = 1 OR success = true THEN 1 ELSE 0 END) = 0
			)`,
		)
	default:
		// all 或空：兼容旧 SuccessOnly
		if q.SuccessOnly != nil {
			db = db.Where("success = ?", *q.SuccessOnly)
		}
	}
	// 时间过滤：SQLite 存的是带时区的文本（如 "2026-07-14 18:40:18+08:00"），
	// 若直接与 RFC3339（含 T 的 ISO）字符串比较会得到 0 行（"近1小时"失效）。
	// 统一用 unix 秒比较。注意：strftime('%s', …) 返回 TEXT，
	// 与整数绑定参数比较在 SQLite 下会得到 0 行，必须 CAST 成 INTEGER。
	if q.From != nil {
		if isSQLite(db) {
			db = db.Where("CAST(strftime('%s', created_at) AS INTEGER) >= ?", q.From.Unix())
		} else {
			db = db.Where("created_at >= ?", *q.From)
		}
	}
	if q.To != nil {
		if isSQLite(db) {
			db = db.Where("CAST(strftime('%s', created_at) AS INTEGER) <= ?", q.To.Unix())
		} else {
			db = db.Where("created_at <= ?", *q.To)
		}
	}
	return db
}

func isSQLite(db *gorm.DB) bool {
	if db == nil || db.Dialector == nil {
		return false
	}
	return strings.EqualFold(db.Dialector.Name(), "sqlite")
}

// List 分页列表。
func (r *GatewayUsageLogs) List(q GatewayUsageQuery) (*GatewayUsagePage, error) {
	if q.Page <= 0 {
		q.Page = 1
	}
	if q.PageSize <= 0 {
		q.PageSize = 20
	}
	if q.PageSize > 200 {
		q.PageSize = 200
	}
	db := r.applyFilters(r.db.Model(&GatewayUsageLog{}), q)
	var total int64
	if !q.SkipTotal {
		if err := db.Count(&total).Error; err != nil {
			return nil, err
		}
	}
	var sum float64
	if !q.SkipCostSum {
		_ = db.Session(&gorm.Session{}).Select("COALESCE(SUM(actual_cost),0)").Scan(&sum).Error
	}

	offset := (q.Page - 1) * q.PageSize
	queryLimit := q.PageSize
	if q.SkipTotal {
		// 多取一个 ID 判断是否有下一页，无需为了翻页扫描精确总数。
		queryLimit++
	}
	var pageIDs []uint
	if err := db.Session(&gorm.Session{}).
		Select("id").Order("id DESC").Offset(offset).Limit(queryLimit).Find(&pageIDs).Error; err != nil {
		return nil, err
	}
	hasMore := len(pageIDs) > q.PageSize
	if hasMore {
		pageIDs = pageIDs[:q.PageSize]
	}

	// 延迟关联：OFFSET 只扫描主键，再按本页 ID 回表，避免深分页读取大量完整日志行。
	var rows []GatewayUsageLog
	if len(pageIDs) > 0 {
		if err := r.db.Where("id IN ?", pageIDs).Order("id DESC").Find(&rows).Error; err != nil {
			return nil, err
		}
	}
	if !q.SkipTotal {
		hasMore = int64(offset+len(rows)) < total
	}
	items, err := r.enrichUsageItems(rows)
	if err != nil {
		return nil, err
	}
	pages := int(total) / q.PageSize
	if int(total)%q.PageSize != 0 {
		pages++
	}
	return &GatewayUsagePage{
		Items:    items,
		Total:    total,
		Page:     q.Page,
		PageSize: q.PageSize,
		Pages:    pages,
		SumCost:  sum,
		HasMore:  hasMore,
	}, nil
}

// enrichUsageItems 补全用量展示字段。
func (r *GatewayUsageLogs) enrichUsageItems(rows []GatewayUsageLog) ([]GatewayUsageLogItem, error) {
	if len(rows) == 0 {
		return []GatewayUsageLogItem{}, nil
	}
	keyIDs := map[uint]struct{}{}
	groupIDs := map[uint]struct{}{}
	channelIDs := map[uint]struct{}{}
	providerIDs := map[uint]struct{}{}
	routeIDs := map[uint]struct{}{}
	for _, row := range rows {
		if row.GatewayKeyID > 0 {
			keyIDs[row.GatewayKeyID] = struct{}{}
		}
		if row.GatewayGroupID > 0 {
			groupIDs[row.GatewayGroupID] = struct{}{}
		}
		if row.ChannelID > 0 {
			channelIDs[row.ChannelID] = struct{}{}
		}
		if row.GatewayProviderID > 0 {
			providerIDs[row.GatewayProviderID] = struct{}{}
		}
		if row.RouteID > 0 {
			routeIDs[row.RouteID] = struct{}{}
		}
	}

	keyNames := map[uint]string{}
	if len(keyIDs) > 0 {
		ids := uintKeys(keyIDs)
		var keys []GatewayKey
		if err := r.db.Select("id", "name").Where("id IN ?", ids).Find(&keys).Error; err != nil {
			return nil, err
		}
		for _, k := range keys {
			keyNames[k.ID] = k.Name
		}
	}
	groupNames := map[uint]string{}
	if len(groupIDs) > 0 {
		ids := uintKeys(groupIDs)
		var groups []GatewayGroup
		if err := r.db.Select("id", "name").Where("id IN ?", ids).Find(&groups).Error; err != nil {
			return nil, err
		}
		for _, g := range groups {
			groupNames[g.ID] = g.Name
		}
	}
	channelNames := map[uint]string{}
	if len(channelIDs) > 0 {
		ids := uintKeys(channelIDs)
		var channels []Channel
		if err := r.db.Select("id", "name").Where("id IN ?", ids).Find(&channels).Error; err != nil {
			return nil, err
		}
		for _, ch := range channels {
			channelNames[ch.ID] = ch.Name
		}
	}
	providerNames := map[uint]string{}
	if len(providerIDs) > 0 {
		ids := uintKeys(providerIDs)
		var providers []GatewayProvider
		if err := r.db.Select("id", "name").Where("id IN ?", ids).Find(&providers).Error; err != nil {
			return nil, err
		}
		for _, p := range providers {
			providerNames[p.ID] = p.Name
		}
	}
	// 仅对「快照为空 / 仅 id 占位」的旧日志按 route_id 回填
	needRouteLookup := false
	for _, row := range rows {
		sg := strings.TrimSpace(row.SourceGroupName)
		if strings.TrimSpace(row.SourceAPIKeyName) == "" ||
			sg == "" || isUsageSourceGroupIDPlaceholder(sg) ||
			(sg == "" && row.SourceGroupID == nil) {
			if row.RouteID > 0 {
				needRouteLookup = true
				break
			}
		}
	}
	routeMeta := map[uint]struct {
		SourceGroupName  string
		SourceGroupID    *int64
		SourceAPIKeyName string
		SourceAPIKeyID   int64
	}{}
	if needRouteLookup && len(routeIDs) > 0 {
		ids := uintKeys(routeIDs)
		var routes []GatewayRoute
		if err := r.db.Select(
			"id", "source_group_name", "source_group_id", "source_api_key_name", "source_api_key_id",
		).Where("id IN ?", ids).Find(&routes).Error; err != nil {
			return nil, err
		}
		for _, rt := range routes {
			sg := strings.TrimSpace(rt.SourceGroupName)
			// 路由上已是真实名则原样用；空名才回退 id:N
			if sg == "" && rt.SourceGroupID != nil {
				sg = fmt.Sprintf("id:%d", *rt.SourceGroupID)
			}
			routeMeta[rt.ID] = struct {
				SourceGroupName  string
				SourceGroupID    *int64
				SourceAPIKeyName string
				SourceAPIKeyID   int64
			}{
				SourceGroupName:  sg,
				SourceGroupID:    rt.SourceGroupID,
				SourceAPIKeyName: strings.TrimSpace(rt.SourceAPIKeyName),
				SourceAPIKeyID:   rt.SourceAPIKeyID,
			}
		}
	}

	out := make([]GatewayUsageLogItem, 0, len(rows))
	for _, row := range rows {
		// 规范化快照展示：有 id 无 name 时补 "id:N"
		if strings.TrimSpace(row.SourceGroupName) == "" && row.SourceGroupID != nil {
			row.SourceGroupName = fmt.Sprintf("id:%d", *row.SourceGroupID)
		}
		// 旧日志：无快照 / 仅 id 占位时，从仍存活的 route 回填真实分组名
		if m, ok := routeMeta[row.RouteID]; ok {
			if strings.TrimSpace(row.SourceAPIKeyName) == "" && m.SourceAPIKeyName != "" {
				row.SourceAPIKeyName = m.SourceAPIKeyName
			}
			if row.SourceAPIKeyID == 0 && m.SourceAPIKeyID != 0 {
				row.SourceAPIKeyID = m.SourceAPIKeyID
			}
			routeName := strings.TrimSpace(m.SourceGroupName)
			rowName := strings.TrimSpace(row.SourceGroupName)
			if routeName != "" && !isUsageSourceGroupIDPlaceholder(routeName) {
				if rowName == "" || isUsageSourceGroupIDPlaceholder(rowName) {
					row.SourceGroupName = routeName
				}
			} else if rowName == "" && routeName != "" {
				row.SourceGroupName = routeName
			}
			if row.SourceGroupID == nil && m.SourceGroupID != nil {
				row.SourceGroupID = m.SourceGroupID
			}
		}
		if strings.TrimSpace(row.ProviderName) == "" && row.GatewayProviderID > 0 {
			row.ProviderName = providerNames[row.GatewayProviderID]
		}
		// 直连渠道：无监控渠道名时用 provider 名填 channel_name，便于旧 UI 展示
		chName := channelNames[row.ChannelID]
		if chName == "" && row.ProviderName != "" {
			chName = row.ProviderName
		}
		out = append(out, GatewayUsageLogItem{
			GatewayUsageLog:  row,
			GatewayKeyName:   keyNames[row.GatewayKeyID],
			GatewayGroupName: groupNames[row.GatewayGroupID],
			ChannelName:      chName,
		})
	}
	return out, nil
}

func uintKeys(m map[uint]struct{}) []uint {
	ids := make([]uint, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	return ids
}

// isUsageSourceGroupIDPlaceholder 识别 usage 快照里「id:31」这类无真实分组名的占位。
func isUsageSourceGroupIDPlaceholder(s string) bool {
	s = strings.TrimSpace(s)
	if s == "" {
		return false
	}
	lower := strings.ToLower(strings.ReplaceAll(s, " ", ""))
	lower = strings.ReplaceAll(lower, "：", ":")
	if strings.HasPrefix(lower, "id:") {
		rest := strings.TrimPrefix(lower, "id:")
		return rest != "" && isAllASCIIDigits(rest)
	}
	if strings.HasPrefix(lower, "源id:") {
		rest := strings.TrimPrefix(lower, "源id:")
		return rest != "" && isAllASCIIDigits(rest)
	}
	return false
}

func isAllASCIIDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// Stats 用量聚合统计。
func (r *GatewayUsageLogs) Stats(q GatewayUsageQuery) (*GatewayUsageStats, error) {
	db := r.applyFilters(r.db.Model(&GatewayUsageLog{}), q)
	type aggRow struct {
		TotalRequests            int64
		SuccessCount             int64
		ErrorCount               int64
		TotalInputTokens         int64
		TotalOutputTokens        int64
		TotalCacheCreationTokens int64
		TotalCacheReadTokens     int64
		TotalCost                float64
		TotalActualCost          float64
		AvgDurationMS            float64
	}
	var row aggRow
	if err := db.Session(&gorm.Session{}).Select(`
		COUNT(*) as total_requests,
		COALESCE(SUM(CASE WHEN success THEN 1 ELSE 0 END),0) as success_count,
		COALESCE(SUM(CASE WHEN success THEN 0 ELSE 1 END),0) as error_count,
		COALESCE(SUM(input_tokens),0) as total_input_tokens,
		COALESCE(SUM(output_tokens),0) as total_output_tokens,
		COALESCE(SUM(cache_creation_tokens),0) as total_cache_creation_tokens,
		COALESCE(SUM(cache_read_tokens),0) as total_cache_read_tokens,
		COALESCE(SUM(total_cost),0) as total_cost,
		COALESCE(SUM(actual_cost),0) as total_actual_cost,
		COALESCE(AVG(duration_ms),0) as avg_duration_ms
	`).Scan(&row).Error; err != nil {
		return nil, err
	}
	var endpoints []GatewayEndpointStat
	_ = r.applyFilters(r.db.Model(&GatewayUsageLog{}), q).
		Select("inbound_endpoint as endpoint, COUNT(*) as requests").
		Where("inbound_endpoint <> ''").
		Group("inbound_endpoint").
		Order("requests DESC").
		Limit(20).
		Scan(&endpoints).Error

	totalTokens := row.TotalInputTokens + row.TotalOutputTokens + row.TotalCacheCreationTokens + row.TotalCacheReadTokens
	rpm, tpm := r.performanceRPMAndTPM(q)
	return &GatewayUsageStats{
		TotalRequests:            row.TotalRequests,
		SuccessCount:             row.SuccessCount,
		ErrorCount:               row.ErrorCount,
		TotalInputTokens:         row.TotalInputTokens,
		TotalOutputTokens:        row.TotalOutputTokens,
		TotalCacheCreationTokens: row.TotalCacheCreationTokens,
		TotalCacheReadTokens:     row.TotalCacheReadTokens,
		TotalTokens:              totalTokens,
		TotalCost:                row.TotalCost,
		TotalActualCost:          row.TotalActualCost,
		AverageDurationMS:        row.AvgDurationMS,
		RPM:                      rpm,
		TPM:                      tpm,
		Endpoints:                endpoints,
	}, nil
}

// ListModels 聚合使用记录中的 requested_model，供筛选下拉。
// 沿用组/密钥/时间筛选；忽略 model / result / request_id（避免自过滤）。
func (r *GatewayUsageLogs) ListModels(q GatewayUsageQuery) ([]GatewayUsageModelOption, error) {
	q.Model = ""
	q.RequestID = ""
	q.ResultMode = ""
	q.SuccessOnly = nil
	q.RequestType = nil

	type row struct {
		Model string
		Count int64
	}
	var rows []row
	db := r.applyFilters(r.db.Model(&GatewayUsageLog{}), q)
	if err := db.Session(&gorm.Session{}).
		Select("requested_model as model, COUNT(*) as count").
		Where("requested_model IS NOT NULL AND requested_model != ''").
		Group("requested_model").
		Order("count DESC, requested_model ASC").
		Limit(500).
		Scan(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]GatewayUsageModelOption, 0, len(rows))
	for _, row := range rows {
		m := strings.TrimSpace(row.Model)
		if m == "" {
			continue
		}
		out = append(out, GatewayUsageModelOption{Model: m, Count: row.Count})
	}
	return out, nil
}

// performanceRPMAndTPM 近 5 分钟平均：RPM = 请求数/5，TPM = (input+output)/5。
// 沿用组/密钥/模型等筛选，但忽略调用方传入的 From/To（实时吞吐与统计窗口无关）。
func (r *GatewayUsageLogs) performanceRPMAndTPM(q GatewayUsageQuery) (rpm, tpm int64) {
	const windowMinutes int64 = 5
	from := time.Now().Add(-time.Duration(windowMinutes) * time.Minute)
	qPerf := q
	qPerf.From = &from
	qPerf.To = nil
	type perfRow struct {
		RequestCount int64
		TokenCount   int64
	}
	var row perfRow
	db := r.applyFilters(r.db.Model(&GatewayUsageLog{}), qPerf)
	if err := db.Session(&gorm.Session{}).Select(`
		COUNT(*) as request_count,
		COALESCE(SUM(input_tokens + output_tokens), 0) as token_count
	`).Scan(&row).Error; err != nil {
		return 0, 0
	}
	return row.RequestCount / windowMinutes, row.TokenCount / windowMinutes
}

// ModelPriceOverrides 价格覆盖表。
type ModelPriceOverrides struct{ db *gorm.DB }

// NewModelPriceOverrides 构造模型价目覆盖仓储。
func NewModelPriceOverrides(db *gorm.DB) *ModelPriceOverrides {
	return &ModelPriceOverrides{db: db}
}

// List 分页列表。
func (r *ModelPriceOverrides) List() ([]ModelPriceOverride, error) {
	var list []ModelPriceOverride
	if err := r.db.Order("model_name ASC").Find(&list).Error; err != nil {
		return nil, err
	}
	return list, nil
}

func (r *ModelPriceOverrides) FindByModel(name string) (*ModelPriceOverride, error) {
	var item ModelPriceOverride
	if err := r.db.Where("model_name = ?", name).First(&item).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

// Upsert 按模型名插入或更新价目覆盖。
func (r *ModelPriceOverrides) Upsert(item *ModelPriceOverride) (err error) {
	defer bumpGatewayConfig(&err)
	item.ModelName = strings.TrimSpace(item.ModelName)
	if item.ID == 0 {
		var existing ModelPriceOverride
		if err := r.db.Where("model_name = ?", item.ModelName).First(&existing).Error; err == nil {
			item.ID = existing.ID
			item.CreatedAt = existing.CreatedAt
		}
	}
	return r.db.Save(item).Error
}

// Delete 按主键删除。
func (r *ModelPriceOverrides) Delete(id uint) (err error) {
	defer bumpGatewayConfig(&err)
	return r.db.Delete(&ModelPriceOverride{}, id).Error
}

// ListEnabledMap 返回启用中的价目覆盖 map。
func (r *ModelPriceOverrides) ListEnabledMap() (map[string]ModelPriceOverride, error) {
	list, err := r.List()
	if err != nil {
		return nil, err
	}
	out := make(map[string]ModelPriceOverride, len(list))
	for _, item := range list {
		if !item.Enabled {
			continue
		}
		out[item.ModelName] = item
	}
	return out, nil
}
