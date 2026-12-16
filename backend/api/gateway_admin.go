// 管理端网关 HTTP 适配层：路由注册与 handler 委托 gateway.Service / storage。
// 风格与 channels.go 等一致：func(c *gin.Context, d *Deps)，不引入 handler struct。
package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/gateway"
	"github.com/bejix/upstream-ops/backend/gateway/pricing"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

// registerGatewayAdmin 在管理 API 下注册 /gateway/* 路由。
func registerGatewayAdmin(g *gin.RouterGroup, d *Deps) {
	if d.Gateway == nil {
		return
	}
	gp := g.Group("/gateway")
	{
		// 运行指标快照（与 GET /metrics 同源，JSON 格式，走管理端鉴权）
		gp.GET("/metrics", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"data": d.Gateway.Snapshot()}) })

		// groups（reorder 须在 :id 之前注册，避免被当成 id）
		gp.GET("/groups", func(c *gin.Context) { listGatewayGroups(c, d) })
		gp.POST("/groups", func(c *gin.Context) { createGatewayGroup(c, d) })
		gp.PUT("/groups/reorder", func(c *gin.Context) { reorderGatewayGroups(c, d) })
		gp.GET("/groups/:id", func(c *gin.Context) { getGatewayGroup(c, d) })
		gp.PUT("/groups/:id", func(c *gin.Context) { updateGatewayGroup(c, d) })
		gp.DELETE("/groups/:id", func(c *gin.Context) { deleteGatewayGroup(c, d) })

		// keys under group
		gp.GET("/groups/:id/keys", func(c *gin.Context) { listGatewayGroupKeys(c, d) })
		gp.POST("/groups/:id/keys", func(c *gin.Context) { createGatewayGroupKey(c, d) })

		// routes under group
		gp.GET("/groups/:id/routes", func(c *gin.Context) { listGatewayGroupRoutes(c, d) })
		gp.PUT("/groups/:id/routes", func(c *gin.Context) { saveGatewayGroupRoutes(c, d) })
		gp.PUT("/groups/:id/routes/:route_id/key", func(c *gin.Context) { bindGatewayRouteKey(c, d) })
		gp.POST("/groups/:id/routes/ensure-keys", func(c *gin.Context) { ensureGatewayGroupRouteKeys(c, d) })
		gp.POST("/groups/:id/routes/fetch-models", func(c *gin.Context) { fetchGatewayRouteModels(c, d) })

		// models
		gp.GET("/groups/:id/models/preview", func(c *gin.Context) { previewGatewayGroupModels(c, d) })
		gp.POST("/groups/:id/models/sync", func(c *gin.Context) { syncGatewayGroupModels(c, d) })
		gp.POST("/groups/:id/models/test", func(c *gin.Context) { testGatewayGroupModel(c, d) })

		// key ops
		gp.PUT("/keys/:id", func(c *gin.Context) { updateGatewayKey(c, d) })
		gp.DELETE("/keys/:id", func(c *gin.Context) { deleteGatewayKey(c, d) })
		gp.POST("/keys/:id/reveal", func(c *gin.Context) { revealGatewayKey(c, d) })

		// route ops
		gp.POST("/routes/:id/clear-pause", func(c *gin.Context) { clearGatewayRoutePause(c, d) })

		// providers（直连渠道）— options 须在 :id 之前注册
		gp.GET("/providers/options", func(c *gin.Context) { listGatewayProviderOptions(c, d) })
		gp.GET("/providers", func(c *gin.Context) { listGatewayProviders(c, d) })
		gp.POST("/providers", func(c *gin.Context) { createGatewayProvider(c, d) })
		gp.PUT("/providers/:id", func(c *gin.Context) { updateGatewayProvider(c, d) })
		gp.DELETE("/providers/:id", func(c *gin.Context) { deleteGatewayProvider(c, d) })
		gp.POST("/providers/:id/reveal", func(c *gin.Context) { revealGatewayProvider(c, d) })

		// usage
		gp.GET("/usage", func(c *gin.Context) { listGatewayUsage(c, d) })
		gp.GET("/usage/stats", func(c *gin.Context) { statsGatewayUsage(c, d) })
		gp.GET("/usage/models", func(c *gin.Context) { listGatewayUsageModels(c, d) })
		gp.POST("/usage/cleanup", func(c *gin.Context) { cleanupGatewayUsage(c, d) })
		gp.GET("/usage/cleanup/status", func(c *gin.Context) { gatewayUsageCleanupStatus(c, d) })

		// prices
		gp.GET("/prices", func(c *gin.Context) { listGatewayPrices(c, d) })
		gp.GET("/prices/defaults", func(c *gin.Context) { listGatewayDefaultPrices(c, d) })
		gp.GET("/prices/unpriced", func(c *gin.Context) { listGatewayUnpricedModels(c, d) })
		gp.POST("/prices/sync", func(c *gin.Context) { syncGatewayRemotePrices(c, d) })
		gp.PUT("/prices", func(c *gin.Context) { upsertGatewayPrice(c, d) })
		gp.DELETE("/prices/:id", func(c *gin.Context) { deleteGatewayPrice(c, d) })
	}
}

func listGatewayProviders(c *gin.Context, d *Deps) {
	q := storage.GatewayProviderQuery{
		Q:        strings.TrimSpace(c.Query("q")),
		Page:     queryInt(c, "page", 1),
		PageSize: queryInt(c, "page_size", 20),
	}
	page, err := d.Gateway.Admin.ListProviders(q)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, page)
}

func listGatewayProviderOptions(c *gin.Context, d *Deps) {
	list, err := d.Gateway.Admin.ListProviderOptions(strings.TrimSpace(c.Query("q")))
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	// 轻量字段：不返回 cipher
	type opt struct {
		ID                 uint    `json:"id"`
		Name               string  `json:"name"`
		BaseURL            string  `json:"base_url"`
		APIKeyHint         string  `json:"api_key_hint"`
		UpstreamProtocol   string  `json:"upstream_protocol"`
		DefaultBillingRate float64 `json:"default_billing_rate"`
		Enabled            bool    `json:"enabled"`
	}
	items := make([]opt, 0, len(list))
	for _, p := range list {
		items = append(items, opt{
			ID: p.ID, Name: p.Name, BaseURL: p.BaseURL, APIKeyHint: p.APIKeyHint,
			UpstreamProtocol: p.UpstreamProtocol, DefaultBillingRate: p.DefaultBillingRate, Enabled: p.Enabled,
		})
	}
	c.JSON(http.StatusOK, gin.H{"items": items})
}

func createGatewayProvider(c *gin.Context, d *Deps) {
	var in gateway.CreateProviderInput
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	item, err := d.Gateway.Admin.CreateProvider(in)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, item)
}

func updateGatewayProvider(c *gin.Context, d *Deps) {
	id, err := parseUintParam(c, "id")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return
	}
	var in gateway.UpdateProviderInput
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	item, err := d.Gateway.Admin.UpdateProvider(id, in)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, item)
}

func deleteGatewayProvider(c *gin.Context, d *Deps) {
	id, err := parseUintParam(c, "id")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return
	}
	if err := d.Gateway.Admin.DeleteProvider(id); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func revealGatewayProvider(c *gin.Context, d *Deps) {
	id, err := parseUintParam(c, "id")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return
	}
	secret, err := d.Gateway.Admin.RevealProviderKey(id)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"secret": secret})
}

func listGatewayGroups(c *gin.Context, d *Deps) {
	list, err := d.Gateway.Admin.ListGroups()
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": list})
}

func reorderGatewayGroups(c *gin.Context, d *Deps) {
	var body struct {
		IDs []uint `json:"ids"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if err := d.Gateway.Admin.ReorderGroups(body.IDs); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	list, err := d.Gateway.Admin.ListGroups()
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": list})
}

func createGatewayGroup(c *gin.Context, d *Deps) {
	var in gateway.CreateGroupInput
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	item, err := d.Gateway.Admin.CreateGroup(in)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusCreated, item)
}

func getGatewayGroup(c *gin.Context, d *Deps) {
	id, err := parseUintParam(c, "id")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return
	}
	item, err := d.Gateway.Admin.GetGroup(id)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "not found"})
		return
	}
	c.JSON(http.StatusOK, item)
}

func updateGatewayGroup(c *gin.Context, d *Deps) {
	id, err := parseUintParam(c, "id")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return
	}
	var in gateway.UpdateGroupInput
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	item, err := d.Gateway.Admin.UpdateGroup(id, in)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, item)
}

func deleteGatewayGroup(c *gin.Context, d *Deps) {
	id, err := parseUintParam(c, "id")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return
	}
	if err := d.Gateway.Admin.DeleteGroup(id); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func listGatewayGroupKeys(c *gin.Context, d *Deps) {
	id, err := parseUintParam(c, "id")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return
	}
	list, err := d.Gateway.Admin.ListKeysByGroup(id)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": list})
}

func createGatewayGroupKey(c *gin.Context, d *Deps) {
	id, err := parseUintParam(c, "id")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return
	}
	var in gateway.CreateKeyInput
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	in.GroupID = id
	res, err := d.Gateway.Admin.CreateKey(in)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusCreated, res)
}

func listGatewayGroupRoutes(c *gin.Context, d *Deps) {
	id, err := parseUintParam(c, "id")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return
	}
	list, err := d.Gateway.Admin.ListRoutes(id)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": list})
}

func saveGatewayGroupRoutes(c *gin.Context, d *Deps) {
	id, err := parseUintParam(c, "id")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return
	}
	var body struct {
		Routes []gateway.RouteInput `json:"routes"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	list, err := d.Gateway.Admin.SaveRoutes(id, body.Routes)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	// 新加的、或换了源分组的监控渠道路由，保存后自动在上游生成 / 对齐密钥；
	// 单条失败不影响保存，结果放在 ensure_keys 里由前端提示
	ctx, cancel := context.WithTimeout(c.Request.Context(), 90*time.Second)
	defer cancel()
	resp := gin.H{"items": list}
	if ensured, err := d.Gateway.Admin.EnsureMissingRouteKeys(ctx, id); err != nil {
		resp["ensure_keys_error"] = err.Error()
	} else {
		resp["items"] = ensured.Items
		resp["ensure_keys"] = ensured
	}
	c.JSON(http.StatusOK, resp)
}

func bindGatewayRouteKey(c *gin.Context, d *Deps) {
	groupID, err := parseUintParam(c, "id")
	if err != nil || groupID == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid group id"})
		return
	}
	routeID, err := parseUintParam(c, "route_id")
	if err != nil || routeID == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid route id"})
		return
	}
	decoder := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, 4096))
	opening, err := decoder.Token()
	if err != nil || opening != json.Delim('{') {
		c.JSON(http.StatusBadRequest, gin.H{"error": "body must contain only a positive source_api_key_id"})
		return
	}
	field, err := decoder.Token()
	if err != nil || field != "source_api_key_id" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "body must contain only a positive source_api_key_id"})
		return
	}
	var in gateway.BindRouteKeyInput
	if err := decoder.Decode(&in.SourceAPIKeyID); err != nil || in.SourceAPIKeyID <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "body must contain only a positive source_api_key_id"})
		return
	}
	closing, err := decoder.Token()
	if err != nil || closing != json.Delim('}') {
		c.JSON(http.StatusBadRequest, gin.H{"error": "body must contain only a positive source_api_key_id"})
		return
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		c.JSON(http.StatusBadRequest, gin.H{"error": "body must contain a single JSON object"})
		return
	}
	var expectedUpdatedAt time.Time
	if values := c.Request.Header.Values("If-Match"); len(values) > 0 {
		if len(values) > 1 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid If-Match header"})
			return
		}
		parsed, err := parseRouteIfMatchHeader(values[0])
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid If-Match header"})
			return
		}
		expectedUpdatedAt = parsed
	}
	route, err := d.Gateway.Admin.BindRouteKeyAt(c.Request.Context(), groupID, routeID, in, expectedUpdatedAt)
	if err != nil {
		var bindingError *gateway.RouteKeyBindingError
		switch {
		case errors.Is(err, gorm.ErrRecordNotFound):
			c.JSON(http.StatusNotFound, gin.H{"error": "gateway group or route not found"})
		case errors.Is(err, storage.ErrGatewayRouteChanged):
			c.JSON(http.StatusConflict, gin.H{"error": "route changed during key binding; reload the route and retry"})
		case errors.As(err, &bindingError):
			c.JSON(http.StatusBadRequest, gin.H{"error": bindingError.Message, "code": bindingError.Code})
		default:
			c.JSON(http.StatusInternalServerError, gin.H{"error": "unable to bind route key"})
		}
		return
	}
	c.JSON(http.StatusOK, route)
}

func parseRouteIfMatchHeader(raw string) (time.Time, error) {
	v := strings.TrimSpace(raw)
	v = strings.TrimSpace(strings.Trim(v, `"`))
	if v == "" {
		return time.Time{}, errors.New("empty If-Match")
	}
	parsed, err := time.Parse(time.RFC3339Nano, v)
	if err != nil {
		return time.Time{}, err
	}
	if parsed.IsZero() {
		return time.Time{}, errors.New("zero If-Match timestamp")
	}
	return parsed, nil
}

// fetchGatewayRouteModels 拉取一条路由（含未保存的草稿）上游能访问的模型，供「转发模型」勾选。
func fetchGatewayRouteModels(c *gin.Context, d *Deps) {
	id, err := parseUintParam(c, "id")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return
	}
	var in gateway.RouteInput
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 60*time.Second)
	defer cancel()
	models, err := d.Gateway.Admin.FetchRouteModels(ctx, id, in)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"models": models})
}

func ensureGatewayGroupRouteKeys(c *gin.Context, d *Deps) {
	id, err := parseUintParam(c, "id")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return
	}
	// 单条失败跳过，结果在 routes 明细中；不因个别路由失败而整体 4xx
	res, err := d.Gateway.Admin.EnsureRouteKeys(c.Request.Context(), id)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, res)
}

func previewGatewayGroupModels(c *gin.Context, d *Deps) {
	id, err := parseUintParam(c, "id")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return
	}
	list, err := d.Gateway.Admin.PreviewGroupModels(c.Request.Context(), id)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": list})
}

func syncGatewayGroupModels(c *gin.Context, d *Deps) {
	id, err := parseUintParam(c, "id")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return
	}
	// body 可选；空 body / 非法 JSON 时仅保留库内已保存的 custom
	var in gateway.SyncGroupModelsInput
	_ = c.ShouldBindJSON(&in)
	// 单渠道失败会跳过并在 routes 明细中体现，不因个别渠道失败而整体 4xx
	res, err := d.Gateway.Admin.SyncGroupModels(c.Request.Context(), id, in)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, res)
}

func testGatewayGroupModel(c *gin.Context, d *Deps) {
	id, err := parseUintParam(c, "id")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return
	}
	var in gateway.TestModelInput
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	results, err := d.Gateway.Admin.TestGroupModel(c.Request.Context(), id, in)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	okCount := 0
	for _, r := range results {
		if r.OK {
			okCount++
		}
	}
	c.JSON(http.StatusOK, gin.H{
		"items":    results,
		"ok_count": okCount,
		"total":    len(results),
		"all_ok":   okCount == len(results) && len(results) > 0,
	})
}

func updateGatewayKey(c *gin.Context, d *Deps) {
	id, err := parseUintParam(c, "id")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return
	}
	var in gateway.UpdateKeyInput
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	item, err := d.Gateway.Admin.UpdateKey(id, in)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, item)
}

func deleteGatewayKey(c *gin.Context, d *Deps) {
	id, err := parseUintParam(c, "id")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return
	}
	if err := d.Gateway.Admin.DeleteKey(id); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func revealGatewayKey(c *gin.Context, d *Deps) {
	id, err := parseUintParam(c, "id")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return
	}
	secret, err := d.Gateway.Admin.RevealKey(id)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"secret": secret})
}

func clearGatewayRoutePause(c *gin.Context, d *Deps) {
	id, err := parseUintParam(c, "id")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return
	}
	if err := d.Gateway.Admin.ClearRoutePause(id); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func parseGatewayUsageQuery(c *gin.Context) storage.GatewayUsageQuery {
	q := storage.GatewayUsageQuery{
		Page:        queryInt(c, "page", 1),
		PageSize:    queryInt(c, "page_size", 20),
		SkipCostSum: c.Query("include_sum") == "false" || c.Query("include_sum") == "0",
		SkipTotal:   c.Query("include_total") == "false" || c.Query("include_total") == "0",
	}
	if v := c.Query("group_id"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil {
			q.GatewayGroupID = uint(n)
		}
	}
	if v := c.Query("gateway_key_id"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil {
			q.GatewayKeyID = uint(n)
		}
	}
	if v := c.Query("channel_id"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil {
			q.ChannelID = uint(n)
		}
	}
	q.Model = strings.TrimSpace(c.Query("model"))
	q.RequestID = strings.TrimSpace(c.Query("request_id"))
	if v := c.Query("request_type"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			q.RequestType = &n
		}
	}
	// result 优先：success | fail | client | multi | multi_success | multi_fail
	if v := strings.TrimSpace(c.Query("result")); v != "" {
		q.ResultMode = strings.ToLower(v)
	} else if v := c.Query("success"); v == "true" || v == "1" {
		q.ResultMode = "success"
		t := true
		q.SuccessOnly = &t
	} else if v == "false" || v == "0" {
		q.ResultMode = "fail"
		f := false
		q.SuccessOnly = &f
	}
	if v := c.Query("from"); v != "" {
		if t, ok := parseUsageTime(v); ok {
			q.From = &t
		}
	}
	if v := c.Query("to"); v != "" {
		if t, ok := parseUsageTime(v); ok {
			q.To = &t
		}
	}
	return q
}

// parseUsageTime 兼容前端 toISOString（含毫秒）与 datetime-local（无时区=本地）。
func parseUsageTime(v string) (time.Time, bool) {
	v = strings.TrimSpace(v)
	if v == "" {
		return time.Time{}, false
	}
	// JS Date.toISOString() → 带毫秒的 RFC3339，必须用 Nano
	if t, err := time.Parse(time.RFC3339Nano, v); err == nil {
		return t, true
	}
	if t, err := time.Parse(time.RFC3339, v); err == nil {
		return t, true
	}
	// datetime-local: 无时区，按服务器本地时区
	for _, layout := range []string{
		"2006-01-02T15:04:05",
		"2006-01-02T15:04",
		"2006-01-02 15:04:05",
		"2006-01-02",
	} {
		if t, err := time.ParseInLocation(layout, v, time.Local); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

func listGatewayUsage(c *gin.Context, d *Deps) {
	q := parseGatewayUsageQuery(c)
	page, err := d.GatewayUsage.List(q)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, page)
}

func statsGatewayUsage(c *gin.Context, d *Deps) {
	q := parseGatewayUsageQuery(c)
	stats, err := d.GatewayUsage.Stats(q)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, stats)
}

// listGatewayUsageModels 使用记录中出现过的模型聚合（下拉选项）。
// 支持 group_id / gateway_key_id / from / to；忽略 model / result。
func listGatewayUsageModels(c *gin.Context, d *Deps) {
	if d.GatewayUsage == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "usage storage unavailable"})
		return
	}
	q := parseGatewayUsageQuery(c)
	items, err := d.GatewayUsage.ListModels(q)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items})
}

// cleanupGatewayUsageReq 清理访问日志。
// - ids 非空：仅删除指定记录（与 all / before 互斥）
// - all=true：删除全部
// - all=false 且 ids 为空：删除 created_at < before 的记录（before 为 RFC3339 / datetime-local）
// confirm 必须为 true，防止误触。
type cleanupGatewayUsageReq struct {
	IDs     []uint `json:"ids"`
	All     bool   `json:"all"`
	Before  string `json:"before"`
	Confirm bool   `json:"confirm"`
	// DryRun 仅统计将删除的条数，不实际删除
	DryRun bool `json:"dry_run"`
	// Async 大范围清理在后台执行，立即返回任务 ID；与 DryRun 不共用。
	Async bool `json:"async"`
}

const maxGatewayUsageCleanupIDs = 2000

func cleanupGatewayUsage(c *gin.Context, d *Deps) {
	if d.GatewayUsage == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "usage storage unavailable"})
		return
	}
	var req cleanupGatewayUsageReq
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if !req.Confirm && !req.DryRun {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请确认清理操作（confirm=true）"})
		return
	}
	if req.Async && !req.DryRun {
		if len(req.IDs) > 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "按 ID 小批量删除请使用同步接口"})
			return
		}
		var before *time.Time
		if !req.All {
			parsed, ok := parseUsageTime(req.Before)
			if !ok {
				c.JSON(http.StatusBadRequest, gin.H{"error": "请提供有效的截止时间 before"})
				return
			}
			before = &parsed
		}
		job, err := d.GatewayUsage.StartCleanup(req.All, before)
		if errors.Is(err, storage.ErrGatewayUsageCleanupRunning) {
			c.JSON(http.StatusConflict, gin.H{"error": "已有后台清理任务正在执行"})
			return
		}
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusAccepted, job)
		return
	}
	if len(req.IDs) == 0 && !req.DryRun {
		if job, ok := d.GatewayUsage.LatestCleanupJob(); ok && job.Status == storage.GatewayUsageCleanupRunning {
			c.JSON(http.StatusConflict, gin.H{"error": "已有后台清理任务正在执行"})
			return
		}
	}

	var (
		count int64
		err   error
	)
	if len(req.IDs) > 0 {
		if req.All || strings.TrimSpace(req.Before) != "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "ids 不能与 all 或 before 同时使用"})
			return
		}
		if len(req.IDs) > maxGatewayUsageCleanupIDs {
			c.JSON(http.StatusBadRequest, gin.H{"error": "单次最多删除 2000 条使用记录"})
			return
		}
		for _, id := range req.IDs {
			if id == 0 {
				c.JSON(http.StatusBadRequest, gin.H{"error": "使用记录 ID 必须大于 0"})
				return
			}
		}
		if req.DryRun {
			count, err = d.GatewayUsage.CountByIDs(req.IDs)
		} else {
			count, err = d.GatewayUsage.DeleteByIDs(req.IDs)
		}
	} else if req.All {
		if req.DryRun {
			count, err = d.GatewayUsage.CountAll()
		} else {
			count, err = d.GatewayUsage.DeleteAll()
		}
	} else {
		before, ok := parseUsageTime(req.Before)
		if !ok {
			c.JSON(http.StatusBadRequest, gin.H{"error": "请提供有效的截止时间 before"})
			return
		}
		if req.DryRun {
			count, err = d.GatewayUsage.CountBefore(before)
		} else {
			count, err = d.GatewayUsage.DeleteBefore(before)
		}
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if req.DryRun {
		c.JSON(http.StatusOK, gin.H{"dry_run": true, "matched": count})
		return
	}
	c.JSON(http.StatusOK, gin.H{"deleted": count, "all": req.All})
}

func gatewayUsageCleanupStatus(c *gin.Context, d *Deps) {
	if d.GatewayUsage == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "usage storage unavailable"})
		return
	}
	job, ok := d.GatewayUsage.LatestCleanupJob()
	if !ok {
		c.JSON(http.StatusNotFound, gin.H{"error": "暂无后台清理任务"})
		return
	}
	c.JSON(http.StatusOK, job)
}

func listGatewayPrices(c *gin.Context, d *Deps) {
	list, err := d.ModelPrices.List()
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": list})
}

func listGatewayDefaultPrices(c *gin.Context, d *Deps) {
	if d.Gateway == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "gateway unavailable"})
		return
	}
	items := d.Gateway.ListDefaultPrices(c.Query("q"))
	c.JSON(http.StatusOK, gin.H{"items": items})
}

// unpricedModelItem 找不到价格的模型：近期用量 + 现在补上价格了没有。
type unpricedModelItem struct {
	storage.UnpricedModelStat
	// PricedNow 现在已经能找到价格（比如刚加了覆盖）；之前的记录仍按 0 记
	PricedNow bool `json:"priced_now"`
	// Reference 参考价目表里查到的价格（只在「从远程同步」时查），管理员确认后采用为价格覆盖
	Reference *pricing.ReferencePrice `json:"reference,omitempty"`
}

// unpricedDays 未定价模型统计的时间窗：days 参数，默认 30，最多 365。
func unpricedDays(c *gin.Context) int {
	days, _ := strconv.Atoi(c.DefaultQuery("days", "30"))
	if days <= 0 || days > 365 {
		days = 30
	}
	return days
}

// unpricedModelItems 最近 days 天计费时找不到价格的模型，并用当前价目重新查一遍。
func unpricedModelItems(d *Deps, days int) ([]unpricedModelItem, error) {
	stats, err := d.GatewayUsage.ListUnpricedModels(time.Now().AddDate(0, 0, -days), 200)
	if err != nil {
		return nil, err
	}
	items := make([]unpricedModelItem, 0, len(stats))
	for _, s := range stats {
		_, priced := d.Gateway.Pricing.Lookup(s.Model)
		items = append(items, unpricedModelItem{UnpricedModelStat: s, PricedNow: priced})
	}
	return items, nil
}

// listGatewayUnpricedModels 最近一段时间计费时找不到价格的模型。
func listGatewayUnpricedModels(c *gin.Context, d *Deps) {
	if d.GatewayUsage == nil || d.Gateway == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "gateway unavailable"})
		return
	}
	days := unpricedDays(c)
	items, err := unpricedModelItems(d, days)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "days": days})
}

// syncGatewayRemotePrices 「从远程同步价格」：先立即同步网关价目表，再给仍找不到价格的模型到参考价目表查参考价。
// 两步互不依赖，一步失败另一步照做，错误分别放在 sync_error / reference_error 里。
func syncGatewayRemotePrices(c *gin.Context, d *Deps) {
	if d.GatewayUsage == nil || d.Gateway == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "gateway unavailable"})
		return
	}
	result, syncErr := d.Gateway.Pricing.SyncNow()
	days := unpricedDays(c)
	items, err := unpricedModelItems(d, days)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	var pending []string
	for _, it := range items {
		if !it.PricedNow {
			pending = append(pending, it.Model)
		}
	}
	var refErr error
	if len(pending) > 0 {
		var refs map[string]pricing.ReferencePrice
		if refs, refErr = d.Gateway.Pricing.ReferencePrices(pending); refErr == nil {
			for i := range items {
				if ref, ok := refs[items[i].Model]; ok && !items[i].PricedNow {
					items[i].Reference = &ref
				}
			}
		}
	}
	if errors.Is(syncErr, pricing.ErrSyncDisabled) && (len(pending) == 0 || errors.Is(refErr, pricing.ErrReferenceDisabled)) {
		c.JSON(http.StatusConflict, gin.H{"error": "远程价目同步已关闭（pricing.enabled / pricing.remoteURL / pricing.referenceURL）"})
		return
	}
	hasPartialSync := result.LiteLLMSynced || result.ModelsDevSynced
	if syncErr != nil && !hasPartialSync && refErr != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": "同步远程价目表失败：" + syncErr.Error() + "；查参考价失败：" + refErr.Error()})
		return
	}
	resp := gin.H{"items": items, "days": days}
	if !errors.Is(syncErr, pricing.ErrSyncDisabled) && (syncErr == nil || hasPartialSync) {
		resp["sync"] = result
	}
	if syncErr != nil {
		resp["sync_error"] = syncErr.Error()
	} else if result.LiteLLMError != "" {
		resp["sync_error"] = result.LiteLLMError
	}
	if refErr != nil {
		resp["reference_error"] = refErr.Error()
	}
	c.JSON(http.StatusOK, resp)
}

func upsertGatewayPrice(c *gin.Context, d *Deps) {
	var item storage.ModelPriceOverride
	if err := c.ShouldBindJSON(&item); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if strings.TrimSpace(item.ModelName) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "model_name is required"})
		return
	}
	item.BillingMode = strings.ToLower(strings.TrimSpace(item.BillingMode))
	if item.BillingMode == "" {
		item.BillingMode = string(pricing.BillingModeToken)
	}
	switch pricing.BillingMode(item.BillingMode) {
	case pricing.BillingModeToken, pricing.BillingModePerRequest, pricing.BillingModeImage, pricing.BillingModeVideo:
	default:
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid billing_mode"})
		return
	}
	for _, price := range []float64{
		item.InputPricePerToken, item.OutputPricePerToken, item.CacheCreationPricePerToken, item.CacheReadPricePerToken,
		item.CacheCreation1hPricePerToken, item.CacheCreation12hPricePerToken, item.ReasoningPricePerToken,
		item.PerRequestPrice, item.ImagePrice1K, item.ImagePrice2K, item.ImagePrice4K,
		item.VideoPrice480P, item.VideoPrice720P, item.VideoPrice1080P,
	} {
		if price < 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "price must be >= 0"})
			return
		}
	}
	if strings.TrimSpace(item.PricingTiersJSON) != "" {
		var tiers []pricing.Tier
		if err := json.Unmarshal([]byte(item.PricingTiersJSON), &tiers); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid pricing_tiers_json"})
			return
		}
		for _, tier := range tiers {
			if tier.PerRequestPrice < 0 || tier.MinTokens < 0 || (tier.MaxTokens != nil && *tier.MaxTokens <= tier.MinTokens) {
				c.JSON(http.StatusBadRequest, gin.H{"error": "invalid pricing tier"})
				return
			}
		}
	}
	if _, err := pricing.ParseReasoningEffortMultipliers(item.ReasoningEffortMultipliersJSON); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid reasoning_effort_multipliers_json: " + err.Error()})
		return
	}
	if err := d.ModelPrices.Upsert(&item); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, item)
}

func deleteGatewayPrice(c *gin.Context, d *Deps) {
	id, err := parseUintParam(c, "id")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return
	}
	if err := d.ModelPrices.Delete(id); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func parseUintParam(c *gin.Context, name string) (uint, error) {
	n, err := strconv.ParseUint(c.Param(name), 10, 64)
	return uint(n), err
}

func queryInt(c *gin.Context, name string, def int) int {
	v := c.Query(name)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}
