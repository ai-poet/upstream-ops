package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/auth"
	"github.com/bejix/upstream-ops/backend/channel"
	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/gateway"
	"github.com/bejix/upstream-ops/backend/runtimeconfig"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

type bindingChannelAPI struct {
	keys         []connector.APIKey
	groups       []connector.APIKeyGroup
	listError    error
	revealError  error
	secret       string
	readCalls    int
	createCalls  int
	updateCalls  int
	revealedIDs  []int64
	beforeReveal func()
}

func (upstream *bindingChannelAPI) ListAPIKeys(_ context.Context, _ uint, query connector.APIKeyQuery) (*connector.APIKeyPage, error) {
	upstream.readCalls++
	return &connector.APIKeyPage{Items: upstream.keys, Total: int64(len(upstream.keys)), Page: query.Page, PageSize: query.PageSize, Pages: 1}, upstream.listError
}

func (upstream *bindingChannelAPI) ListAPIKeyGroups(context.Context, uint) ([]connector.APIKeyGroup, error) {
	upstream.readCalls++
	return upstream.groups, nil
}

func (upstream *bindingChannelAPI) CreateAPIKey(context.Context, uint, connector.APIKeyCreateRequest) (*connector.APIKey, error) {
	upstream.createCalls++
	return nil, errors.New("unexpected key creation")
}

func (upstream *bindingChannelAPI) UpdateAPIKey(context.Context, uint, int64, connector.APIKeyUpdateRequest) (*connector.APIKey, error) {
	upstream.updateCalls++
	return nil, errors.New("unexpected key update")
}

func (upstream *bindingChannelAPI) RevealAPIKey(_ context.Context, _ uint, keyID int64) (string, error) {
	upstream.revealedIDs = append(upstream.revealedIDs, keyID)
	if upstream.beforeReveal != nil {
		upstream.beforeReveal()
	}
	return upstream.secret, upstream.revealError
}

type routeBindingFixture struct {
	db       *gorm.DB
	router   *gin.Engine
	service  *gateway.Service
	upstream *bindingChannelAPI
	group    storage.GatewayGroup
	target   storage.GatewayRoute
	token    string
}

func newRouteBindingFixture(t *testing.T) *routeBindingFixture {
	t.Helper()
	gin.SetMode(gin.TestMode)
	db := openTestDB(t)
	cipher, err := crypto.NewCipher("test-route-key-binding")
	if err != nil {
		t.Fatal(err)
	}
	oldCipher, err := cipher.Encrypt("sk-previous-route-secret")
	if err != nil {
		t.Fatal(err)
	}
	sourceGroupID := int64(7)
	otherGroupID := int64(8)
	upstream := &bindingChannelAPI{
		keys: []connector.APIKey{
			{ID: 42, Name: "same-name", GroupID: &otherGroupID, GroupName: "other", Status: "active", UnlimitedQuota: true},
			{ID: 41, Name: "same-name", GroupID: &sourceGroupID, GroupName: "source", Status: "active", UnlimitedQuota: true},
		},
		groups: []connector.APIKeyGroup{{ID: &sourceGroupID, Name: "source", Ratio: 0.25}, {ID: &otherGroupID, Name: "other", Ratio: 0.5}},
		secret: "sk-selected-route-secret",
	}
	channel := storage.Channel{Name: "supplier", Type: storage.ChannelTypeSub2API, SiteURL: "https://supplier.example", Username: "test", PasswordCipher: "encrypted", MonitorEnabled: true}
	group := storage.GatewayGroup{Name: "test-models", ModelsJSON: `[{"id":"model-a"}]`}
	for _, item := range []any{&channel, &group} {
		if err := db.Create(item).Error; err != nil {
			t.Fatal(err)
		}
	}
	target := storage.GatewayRoute{GatewayGroupID: group.ID, SourceChannelID: channel.ID, SourceGroupID: &sourceGroupID, SourceGroupName: "source", SourceAPIKeyID: 31, SourceAPIKeyName: "old", SourceAPIKeyCipher: oldCipher, Enabled: true, Position: 0, Weight: 3, BillingRateMultiplier: 0.0385, ModelMappingJSON: `{"public":"private"}`, UserAgentMode: "custom", UserAgentCustom: "fixture"}
	if err := db.Create(&target).Error; err != nil {
		t.Fatal(err)
	}
	for position := 1; position <= 2; position++ {
		sibling := target
		sibling.ID = 0
		sibling.Position = position
		sibling.SourceAPIKeyID = int64(31 + position)
		if err := db.Create(&sibling).Error; err != nil {
			t.Fatal(err)
		}
		if position == 2 {
			if err := db.Model(&sibling).Update("enabled", false).Error; err != nil {
				t.Fatal(err)
			}
		}
	}
	service := gateway.NewService(storage.NewGatewayGroups(db), storage.NewGatewayKeys(db), storage.NewGatewayRoutes(db), storage.NewGatewayUsageLogs(db), storage.NewModelPriceOverrides(db), storage.NewChannels(db), upstream, cipher, nil)
	authService, err := auth.New("test-admin", "test-password", "test-auth-secret", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	token, _, err := authService.Login("test-admin", "test-password")
	if err != nil {
		t.Fatal(err)
	}
	runtime := runtimeconfig.New("", "", nil, nil, nil, service, authService, nil, config.ProxyConfig{}, config.UpstreamConfig{}, config.GatewayConfig{}, nil)
	router := gin.New()
	Register(router, &Deps{DB: db, Gateway: service, Runtime: runtime})
	return &routeBindingFixture{db: db, router: router, service: service, upstream: upstream, group: group, target: target, token: token}
}

func (fixture *routeBindingFixture) request(groupID, routeID uint, body, token string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodPut, fmt.Sprintf("/api/gateway/groups/%d/routes/%d/key", groupID, routeID), strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	response := httptest.NewRecorder()
	fixture.router.ServeHTTP(response, request)
	return response
}

func (fixture *routeBindingFixture) routes(t *testing.T) []storage.GatewayRoute {
	t.Helper()
	routes, err := fixture.service.Routes.ListByGroupID(fixture.group.ID)
	if err != nil {
		t.Fatal(err)
	}
	return routes
}

func TestBindGatewayRouteKeyRequiresAdminAuthentication(t *testing.T) {
	fixture := newRouteBindingFixture(t)
	before := fixture.routes(t)
	for _, token := range []string{"", "invalid-token"} {
		response := fixture.request(fixture.group.ID, fixture.target.ID, `{"source_api_key_id":41}`, token)
		if response.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
		}
	}
	if fixture.upstream.readCalls != 0 || !reflect.DeepEqual(before, fixture.routes(t)) {
		t.Fatal("unauthorized request accessed upstream or changed routes")
	}
}

func TestBindGatewayRouteKeyOnlyChangesSelectedRoute(t *testing.T) {
	fixture := newRouteBindingFixture(t)
	before := fixture.routes(t)
	response := fixture.request(fixture.group.ID, fixture.target.ID, `{"source_api_key_id":41}`, fixture.token)
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	after := fixture.routes(t)
	if len(after) != len(before) || !reflect.DeepEqual(before[1:], after[1:]) {
		t.Fatal("binding modified sibling routes, including a disabled route")
	}
	bound := after[0]
	secret, err := fixture.service.Cipher.Decrypt(bound.SourceAPIKeyCipher)
	if err != nil || secret != fixture.upstream.secret || bound.SourceAPIKeyID != 41 || bound.SourceAPIKeyName != "same-name" || bound.SourceSiteURL != "https://supplier.example" {
		t.Fatal("requested key was not bound correctly")
	}
	bound.SourceAPIKeyID, bound.SourceAPIKeyName, bound.SourceAPIKeyCipher, bound.SourceSiteURL, bound.UpdatedAt = before[0].SourceAPIKeyID, before[0].SourceAPIKeyName, before[0].SourceAPIKeyCipher, before[0].SourceSiteURL, before[0].UpdatedAt
	if !reflect.DeepEqual(before[0], bound) {
		t.Fatal("binding changed unrelated target route settings")
	}
	var returned storage.GatewayRoute
	if err := json.Unmarshal(response.Body.Bytes(), &returned); err != nil || returned.ID != fixture.target.ID || returned.SourceAPIKeyID != 41 {
		t.Fatalf("unexpected response: %s", response.Body.String())
	}
	for _, forbidden := range []string{fixture.upstream.secret, after[0].SourceAPIKeyCipher, "source_api_key_cipher", "sk-previous-route-secret"} {
		if strings.Contains(response.Body.String(), forbidden) {
			t.Fatal("response exposed a key or cipher")
		}
	}
	if fixture.upstream.createCalls != 0 || fixture.upstream.updateCalls != 0 || !reflect.DeepEqual(fixture.upstream.revealedIDs, []int64{41}) {
		t.Fatal("binding touched an unrequested upstream key")
	}
}

func TestBindGatewayRouteKeyRejectsInvalidBodies(t *testing.T) {
	fixture := newRouteBindingFixture(t)
	before := fixture.routes(t)
	for _, body := range []string{"", "{", "null", "[]", `{}`, `{"source_api_key_id":0}`, `{"source_api_key_id":-1}`, `{"source_api_key_id":1.5}`, `{"source_api_key_id":"41"}`, `{"source_api_key_id":null}`, `{"source_api_key_id":9223372036854775808}`, `{"source_api_key_id":41,"secret":"do-not-echo"}`, `{"secret":"do-not-echo","source_api_key_id":41}`, `{"source_api_key_id":41,"source_api_key_id":42}`, `{"SOURCE_API_KEY_ID":41}`, `{"source_api_key_id":41} {}`, `{"source_api_key_id":41} trailing`, `{"source_api_key_id":` + strings.Repeat(" ", 4096) + `41}`} {
		t.Run(body, func(t *testing.T) {
			response := fixture.request(fixture.group.ID, fixture.target.ID, body, fixture.token)
			if response.Code != http.StatusBadRequest || strings.Contains(response.Body.String(), "do-not-echo") {
				t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
			}
		})
	}
	if fixture.upstream.readCalls != 0 || !reflect.DeepEqual(before, fixture.routes(t)) {
		t.Fatal("invalid input accessed upstream or changed routes")
	}
}

func TestBindGatewayRouteKeyRejectsInvalidPathIDs(t *testing.T) {
	fixture := newRouteBindingFixture(t)
	for _, path := range []string{"/api/gateway/groups/0/routes/1/key", "/api/gateway/groups/1/routes/0/key", "/api/gateway/groups/invalid/routes/1/key", "/api/gateway/groups/1/routes/-1/key", "/api/gateway/groups/18446744073709551616/routes/1/key", "/api/gateway/groups/1/routes/18446744073709551616/key"} {
		request := httptest.NewRequest(http.MethodPut, path, strings.NewReader(`{"source_api_key_id":41}`))
		request.Header.Set("Authorization", "Bearer "+fixture.token)
		response := httptest.NewRecorder()
		fixture.router.ServeHTTP(response, request)
		if response.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
		}
	}
	if fixture.upstream.readCalls != 0 {
		t.Fatal("invalid target accessed upstream")
	}
}

func TestBindGatewayRouteKeyRejectsMissingOrWrongGroup(t *testing.T) {
	fixture := newRouteBindingFixture(t)
	otherGroup := storage.GatewayGroup{Name: "other-gateway-group"}
	if err := fixture.db.Create(&otherGroup).Error; err != nil {
		t.Fatal(err)
	}
	for _, target := range [][2]uint{{9999, fixture.target.ID}, {otherGroup.ID, fixture.target.ID}, {fixture.group.ID, 9999}} {
		response := fixture.request(target[0], target[1], `{"source_api_key_id":41}`, fixture.token)
		if response.Code != http.StatusNotFound {
			t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
		}
	}
	if fixture.upstream.readCalls != 0 {
		t.Fatal("missing target accessed upstream")
	}
}

func TestBindGatewayRouteKeyRejectsSameNameInOtherSource(t *testing.T) {
	fixture := newRouteBindingFixture(t)
	before := fixture.routes(t)
	response := fixture.request(fixture.group.ID, fixture.target.ID, `{"source_api_key_id":42}`, fixture.token)
	if response.Code != http.StatusBadRequest || !reflect.DeepEqual(before, fixture.routes(t)) || len(fixture.upstream.revealedIDs) != 0 {
		t.Fatalf("foreign source key was not rejected safely: status = %d, body = %s", response.Code, response.Body.String())
	}
}

func TestBindGatewayRouteKeyRejectsUnknownKeyID(t *testing.T) {
	fixture := newRouteBindingFixture(t)
	before := fixture.routes(t)
	response := fixture.request(fixture.group.ID, fixture.target.ID, `{"source_api_key_id":9999}`, fixture.token)
	if response.Code != http.StatusBadRequest || !reflect.DeepEqual(before, fixture.routes(t)) || len(fixture.upstream.revealedIDs) != 0 {
		t.Fatalf("unknown key was not rejected safely: status = %d, body = %s", response.Code, response.Body.String())
	}
}

func TestBindGatewayRouteKeyRedactsUpstreamErrors(t *testing.T) {
	for _, stage := range []string{"list", "reveal"} {
		t.Run(stage, func(t *testing.T) {
			fixture := newRouteBindingFixture(t)
			before := fixture.routes(t)
			upstreamError := errors.New("supplier failed: Authorization: Bearer sk-do-not-echo")
			if stage == "list" {
				fixture.upstream.listError = upstreamError
			} else {
				fixture.upstream.revealError = upstreamError
			}
			response := fixture.request(fixture.group.ID, fixture.target.ID, `{"source_api_key_id":41}`, fixture.token)
			if response.Code != http.StatusBadRequest || strings.Contains(response.Body.String(), "sk-do-not-echo") || strings.Contains(response.Body.String(), "Authorization") || !reflect.DeepEqual(before, fixture.routes(t)) {
				t.Fatalf("unsafe error response: status = %d, body = %s", response.Code, response.Body.String())
			}
		})
	}
}

func TestBindGatewayRouteKeyReportsConcurrentChange(t *testing.T) {
	fixture := newRouteBindingFixture(t)
	fixture.upstream.beforeReveal = func() {
		if err := fixture.db.Model(&storage.GatewayRoute{}).Where("id = ?", fixture.target.ID).Update("source_group_name", "changed-during-reveal").Error; err != nil {
			t.Fatal(err)
		}
	}
	response := fixture.request(fixture.group.ID, fixture.target.ID, `{"source_api_key_id":41}`, fixture.token)
	if response.Code != http.StatusConflict {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	stored, err := fixture.service.Routes.FindByID(fixture.target.ID)
	if err != nil || stored.SourceGroupName != "changed-during-reveal" || stored.SourceAPIKeyID != fixture.target.SourceAPIKeyID || stored.SourceAPIKeyCipher != fixture.target.SourceAPIKeyCipher {
		t.Fatal("concurrent change was overwritten")
	}
}

func (fixture *routeBindingFixture) requestWithIfMatch(groupID, routeID uint, body, token, ifMatch string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodPut, fmt.Sprintf("/api/gateway/groups/%d/routes/%d/key", groupID, routeID), strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	if ifMatch != "" {
		request.Header.Set("If-Match", ifMatch)
	}
	response := httptest.NewRecorder()
	fixture.router.ServeHTTP(response, request)
	return response
}

func TestBindGatewayRouteKeyIfMatch(t *testing.T) {
	fixture := newRouteBindingFixture(t)
	before := fixture.routes(t)

	// 1. 非法 If-Match 格式（含零时间戳）返回 400 且不访问上游、不回显输入。
	for _, bad := range []string{`""`, "not-a-timestamp", "2026-01-01", "secret-header-value", "0001-01-01T00:00:00Z", `"0001-01-01T00:00:00Z"`, "0001-01-01T08:00:00+08:00"} {
		response := fixture.requestWithIfMatch(fixture.group.ID, fixture.target.ID, `{"source_api_key_id":41}`, fixture.token, bad)
		if response.Code != http.StatusBadRequest || strings.Contains(response.Body.String(), "secret-header-value") {
			t.Fatalf("If-Match=%q: status=%d body=%s", bad, response.Code, response.Body.String())
		}
	}
	if fixture.upstream.readCalls != 0 || !reflect.DeepEqual(before, fixture.routes(t)) {
		t.Fatal("invalid If-Match accessed upstream or mutated routes")
	}

	// 2. 通过 GET routes 获取当前 updated_at。
	getReq := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/gateway/groups/%d/routes", fixture.group.ID), nil)
	getReq.Header.Set("Authorization", "Bearer "+fixture.token)
	getRec := httptest.NewRecorder()
	fixture.router.ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusOK {
		t.Fatalf("GET routes status = %d body = %s", getRec.Code, getRec.Body.String())
	}
	var routesResp struct {
		Items []struct {
			ID        uint   `json:"id"`
			UpdatedAt string `json:"updated_at"`
		} `json:"items"`
	}
	if err := json.Unmarshal(getRec.Body.Bytes(), &routesResp); err != nil {
		t.Fatalf("decode routes: %v", err)
	}
	var currentUpdatedAt string
	for _, item := range routesResp.Items {
		if item.ID == fixture.target.ID {
			currentUpdatedAt = item.UpdatedAt
			break
		}
	}
	if currentUpdatedAt == "" {
		t.Fatal("GET routes missing updated_at")
	}

	// 3. 过期的 If-Match 返回 409 Conflict 且不改动路由、不访问上游。
	readsBeforeStale := fixture.upstream.readCalls
	staleTime := fixture.target.UpdatedAt.Add(-time.Minute).Format(time.RFC3339Nano)
	staleResp := fixture.requestWithIfMatch(fixture.group.ID, fixture.target.ID, `{"source_api_key_id":41}`, fixture.token, staleTime)
	if staleResp.Code != http.StatusConflict {
		t.Fatalf("stale If-Match status = %d body = %s", staleResp.Code, staleResp.Body.String())
	}
	if fixture.upstream.readCalls != readsBeforeStale || !reflect.DeepEqual(before, fixture.routes(t)) {
		t.Fatal("stale If-Match accessed upstream or mutated routes")
	}

	// 4. 正确 If-Match（带双引号与空白）返回 200 并成功绑定。
	okResp := fixture.requestWithIfMatch(fixture.group.ID, fixture.target.ID, `{"source_api_key_id":41}`, fixture.token, ` "`+currentUpdatedAt+`" `)
	if okResp.Code != http.StatusOK {
		t.Fatalf("valid If-Match status = %d body = %s", okResp.Code, okResp.Body.String())
	}
	after, err := fixture.service.Routes.FindByID(fixture.target.ID)
	if err != nil || after.SourceAPIKeyID != 41 {
		t.Fatalf("route not bound with valid If-Match: %+v %v", after, err)
	}

	// 5. 复用已过期的旧 updated_at 再次请求返回 409。
	retryStale := fixture.requestWithIfMatch(fixture.group.ID, fixture.target.ID, `{"source_api_key_id":41}`, fixture.token, currentUpdatedAt)
	if retryStale.Code != http.StatusConflict {
		t.Fatalf("reused stale If-Match status = %d body = %s", retryStale.Code, retryStale.Body.String())
	}
}

func TestUpdateChannelSiteURLClearsGatewayBindingsAndInvalidatesCache(t *testing.T) {
	gin.SetMode(gin.TestMode)
	var leakedOldKey bool
	newSite := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.Header.Get("Authorization"), "sk-old-site-secret") {
			leakedOldKey = true
		}
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer newSite.Close()

	db := openTestDB(t)
	cipher, err := crypto.NewCipher("channel-site-change-test")
	if err != nil {
		t.Fatal(err)
	}
	channels := storage.NewChannels(db)
	chSvc := channel.NewService(
		channels,
		storage.NewAuthSessions(db),
		storage.NewCaptchas(db),
		storage.NewRates(db),
		storage.NewMonitorLogs(db),
		cipher,
	)
	encPass, err := cipher.Encrypt("pass")
	if err != nil {
		t.Fatal(err)
	}
	ch := &storage.Channel{
		Name:           "site-change-ch",
		Type:           storage.ChannelTypeNewAPI,
		SiteURL:        "https://old.example.com",
		Username:       "u",
		PasswordCipher: encPass,
		MonitorEnabled: true,
	}
	if err := channels.Create(ch); err != nil {
		t.Fatal(err)
	}
	group := &storage.GatewayGroup{Name: "site-change-group"}
	if err := db.Create(group).Error; err != nil {
		t.Fatal(err)
	}
	oldKeyCipher, err := cipher.Encrypt("sk-old-site-secret")
	if err != nil {
		t.Fatal(err)
	}
	route := &storage.GatewayRoute{
		GatewayGroupID:     group.ID,
		SourceKind:         storage.GatewayRouteSourceMonitor,
		SourceChannelID:    ch.ID,
		SourceGroupName:    "default",
		SourceAPIKeyID:     91,
		SourceAPIKeyName:   "old-key",
		SourceAPIKeyCipher: oldKeyCipher,
		SourceSiteURL:      "https://old.example.com",
		Enabled:            true,
	}
	if err := db.Create(route).Error; err != nil {
		t.Fatal(err)
	}
	upstream := &bindingChannelAPI{listError: errors.New("stop")}
	gwSvc := gateway.NewService(
		storage.NewGatewayGroups(db),
		storage.NewGatewayKeys(db),
		storage.NewGatewayRoutes(db),
		storage.NewGatewayUsageLogs(db),
		storage.NewModelPriceOverrides(db),
		channels,
		upstream,
		cipher,
		nil,
	)
	router := gin.New()
	Register(router, &Deps{
		DB:         db,
		Channels:   channels,
		ChannelSvc: chSvc,
		Gateway:    gwSvc,
	})

	putChannel := func(payload string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPut, fmt.Sprintf("/api/channels/%d", ch.ID), strings.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}

	// 1. 仅尾部斜杠变化不应误清绑定。
	if rec := putChannel(`{"site_url":"https://old.example.com/"}`); rec.Code != http.StatusOK {
		t.Fatalf("trailing slash update status = %d body = %s", rec.Code, rec.Body.String())
	}
	r1, err := gwSvc.Routes.FindByID(route.ID)
	if err != nil || r1.SourceAPIKeyID != 91 || r1.SourceAPIKeyCipher != oldKeyCipher {
		t.Fatalf("trailing slash update should preserve binding: %+v %v", r1, err)
	}

	// 2. 实际变更 SiteURL 必须清除路由绑定，且后续 FetchRouteModels 不得把旧密钥发往新站。
	if rec := putChannel(fmt.Sprintf(`{"site_url":%q}`, newSite.URL)); rec.Code != http.StatusOK {
		t.Fatalf("site_url update status = %d body = %s", rec.Code, rec.Body.String())
	}
	r2, err := gwSvc.Routes.FindByID(route.ID)
	if err != nil || r2.SourceAPIKeyID != 0 || r2.SourceAPIKeyName != "" || r2.SourceAPIKeyCipher != "" || r2.SourceSiteURL != "" {
		t.Fatalf("site_url change did not clear route binding: %+v %v", r2, err)
	}
	_, _ = gwSvc.Admin.FetchRouteModels(context.Background(), group.ID, gateway.RouteInput{
		ID:              route.ID,
		SourceKind:      storage.GatewayRouteSourceMonitor,
		SourceChannelID: ch.ID,
		SourceGroupName: "default",
	})
	if leakedOldKey {
		t.Fatal("old key was sent to new SiteURL after channel update")
	}

	// 3. 删除渠道后也必须清除残留路由密钥绑定。
	if err := gwSvc.Routes.UpdateSourceKey(route.ID, 92, "new-key", oldKeyCipher); err != nil {
		t.Fatal(err)
	}
	delReq := httptest.NewRequest(http.MethodDelete, fmt.Sprintf("/api/channels/%d", ch.ID), nil)
	delRec := httptest.NewRecorder()
	router.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusOK {
		t.Fatalf("delete channel status = %d body = %s", delRec.Code, delRec.Body.String())
	}
	r3, err := gwSvc.Routes.FindByID(route.ID)
	if err != nil || r3.SourceAPIKeyID != 0 || r3.SourceAPIKeyName != "" || r3.SourceAPIKeyCipher != "" || r3.SourceSiteURL != "" {
		t.Fatalf("channel delete did not clear route binding: %+v %v", r3, err)
	}
}

func TestUpdateAndDeleteChannelAbortWhenClearBindingsFails(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := openTestDB(t)
	cipher, err := crypto.NewCipher("channel-clear-fail-test")
	if err != nil {
		t.Fatal(err)
	}
	channels := storage.NewChannels(db)
	chSvc := channel.NewService(
		channels,
		storage.NewAuthSessions(db),
		storage.NewCaptchas(db),
		storage.NewRates(db),
		storage.NewMonitorLogs(db),
		cipher,
	)
	encPass, err := cipher.Encrypt("pass")
	if err != nil {
		t.Fatal(err)
	}
	ch := &storage.Channel{
		Name:           "clear-fail-ch",
		Type:           storage.ChannelTypeNewAPI,
		SiteURL:        "https://old.example.com",
		Username:       "u",
		PasswordCipher: encPass,
		MonitorEnabled: true,
	}
	if err := channels.Create(ch); err != nil {
		t.Fatal(err)
	}
	group := &storage.GatewayGroup{Name: "clear-fail-group"}
	if err := db.Create(group).Error; err != nil {
		t.Fatal(err)
	}
	oldKeyCipher, err := cipher.Encrypt("sk-old-site-secret")
	if err != nil {
		t.Fatal(err)
	}
	route := &storage.GatewayRoute{
		GatewayGroupID:     group.ID,
		SourceKind:         storage.GatewayRouteSourceMonitor,
		SourceChannelID:    ch.ID,
		SourceGroupName:    "default",
		SourceAPIKeyID:     91,
		SourceAPIKeyName:   "old-key",
		SourceAPIKeyCipher: oldKeyCipher,
		SourceSiteURL:      "https://old.example.com",
		Enabled:            true,
	}
	if err := db.Create(route).Error; err != nil {
		t.Fatal(err)
	}
	gwSvc := gateway.NewService(
		storage.NewGatewayGroups(db),
		storage.NewGatewayKeys(db),
		storage.NewGatewayRoutes(db),
		storage.NewGatewayUsageLogs(db),
		storage.NewModelPriceOverrides(db),
		channels,
		&bindingChannelAPI{},
		cipher,
		nil,
	)
	router := gin.New()
	Register(router, &Deps{
		DB:         db,
		Channels:   channels,
		ChannelSvc: chSvc,
		Gateway:    gwSvc,
	})

	// 通过 SQLite 触发器注入 gateway_routes 更新失败，模拟 ClearRouteKeyBindingsForChannel 失败。
	if err := db.Exec(`CREATE TRIGGER fail_route_clear BEFORE UPDATE ON gateway_routes BEGIN SELECT RAISE(ABORT, 'injected clear failure'); END;`).Error; err != nil {
		t.Fatalf("create trigger: %v", err)
	}

	// 1. SiteURL 变更时清绑定失败必须返回 500，且渠道 SiteURL 保持原值不被改写。
	putReq := httptest.NewRequest(http.MethodPut, fmt.Sprintf("/api/channels/%d", ch.ID), strings.NewReader(`{"site_url":"https://new.example.com"}`))
	putReq.Header.Set("Content-Type", "application/json")
	putRec := httptest.NewRecorder()
	router.ServeHTTP(putRec, putReq)
	if putRec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 when clear fails, got %d body=%s", putRec.Code, putRec.Body.String())
	}
	storedCh, err := channels.FindByID(ch.ID)
	if err != nil || storedCh.SiteURL != "https://old.example.com" {
		t.Fatalf("channel SiteURL was mutated despite clear failure: %+v err=%v", storedCh, err)
	}
	storedRoute, err := gwSvc.Routes.FindByID(route.ID)
	if err != nil || storedRoute.SourceAPIKeyID != 91 || storedRoute.SourceAPIKeyCipher != oldKeyCipher {
		t.Fatalf("route state unexpected after failed clear: %+v err=%v", storedRoute, err)
	}

	// 2. 删除渠道时清绑定失败也必须返回 500，且渠道不被删除。
	delReq := httptest.NewRequest(http.MethodDelete, fmt.Sprintf("/api/channels/%d", ch.ID), nil)
	delRec := httptest.NewRecorder()
	router.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 on delete when clear fails, got %d body=%s", delRec.Code, delRec.Body.String())
	}
	if _, err := channels.FindByID(ch.ID); err != nil {
		t.Fatalf("channel was deleted despite clear failure: %v", err)
	}

	// 3. 故障恢复后重试更新 SiteURL，因原 SiteURL 未被提前改写，重试仍会执行清理并更新成功。
	if err := db.Exec(`DROP TRIGGER fail_route_clear`).Error; err != nil {
		t.Fatalf("drop trigger: %v", err)
	}
	retryReq := httptest.NewRequest(http.MethodPut, fmt.Sprintf("/api/channels/%d", ch.ID), strings.NewReader(`{"site_url":"https://new.example.com"}`))
	retryReq.Header.Set("Content-Type", "application/json")
	retryRec := httptest.NewRecorder()
	router.ServeHTTP(retryRec, retryReq)
	if retryRec.Code != http.StatusOK {
		t.Fatalf("retry update status = %d body=%s", retryRec.Code, retryRec.Body.String())
	}
	updatedCh, err := channels.FindByID(ch.ID)
	if err != nil || updatedCh.SiteURL != "https://new.example.com" {
		t.Fatalf("retry did not update channel SiteURL: %+v err=%v", updatedCh, err)
	}
	clearedRoute, err := gwSvc.Routes.FindByID(route.ID)
	if err != nil || clearedRoute.SourceAPIKeyID != 0 || clearedRoute.SourceAPIKeyName != "" || clearedRoute.SourceAPIKeyCipher != "" || clearedRoute.SourceSiteURL != "" {
		t.Fatalf("retry did not clear route binding: %+v err=%v", clearedRoute, err)
	}

	// 4. 故障恢复后重试删除渠道：先清绑定再删渠道。
	if err := gwSvc.Routes.UpdateSourceKey(route.ID, 92, "rebound", oldKeyCipher); err != nil {
		t.Fatal(err)
	}
	retryDelReq := httptest.NewRequest(http.MethodDelete, fmt.Sprintf("/api/channels/%d", ch.ID), nil)
	retryDelRec := httptest.NewRecorder()
	router.ServeHTTP(retryDelRec, retryDelReq)
	if retryDelRec.Code != http.StatusOK {
		t.Fatalf("retry delete status = %d body=%s", retryDelRec.Code, retryDelRec.Body.String())
	}
	if _, err := channels.FindByID(ch.ID); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("channel still exists after retry delete: %v", err)
	}
	finalRoute, err := gwSvc.Routes.FindByID(route.ID)
	if err != nil || finalRoute.SourceAPIKeyID != 0 || finalRoute.SourceAPIKeyCipher != "" || finalRoute.SourceSiteURL != "" {
		t.Fatalf("route binding not cleared on retry delete: %+v err=%v", finalRoute, err)
	}
}
