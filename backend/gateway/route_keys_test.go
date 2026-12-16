package gateway

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/storage"
)

// fakeKeyAPI 记录上游 Key 的增改，模拟 NewAPI / Sub2API 的密钥管理接口。
type fakeKeyAPI struct {
	mu      sync.Mutex
	groups  []connector.APIKeyGroup
	keys    []connector.APIKey
	creates int
	updates int
}

func (f *fakeKeyAPI) ListAPIKeys(_ context.Context, _ uint, q connector.APIKeyQuery) (*connector.APIKeyPage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var matched []connector.APIKey
	for _, k := range f.keys {
		if q.Search == "" || strings.Contains(k.Name, q.Search) {
			matched = append(matched, k)
		}
	}
	page := q.Page
	if page <= 0 {
		page = 1
	}
	pageSize := q.PageSize
	if pageSize <= 0 {
		pageSize = 100
	}
	total := int64(len(matched))
	pages := int((total + int64(pageSize) - 1) / int64(pageSize))
	if pages == 0 {
		pages = 1
	}
	start := (page - 1) * pageSize
	if start > len(matched) {
		start = len(matched)
	}
	end := start + pageSize
	if end > len(matched) {
		end = len(matched)
	}
	return &connector.APIKeyPage{
		Items:    matched[start:end],
		Total:    total,
		Page:     page,
		PageSize: pageSize,
		Pages:    pages,
	}, nil
}

func (f *fakeKeyAPI) ListAPIKeyGroups(context.Context, uint) ([]connector.APIKeyGroup, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]connector.APIKeyGroup, len(f.groups))
	copy(out, f.groups)
	return out, nil
}

func (f *fakeKeyAPI) CreateAPIKey(_ context.Context, _ uint, req connector.APIKeyCreateRequest) (*connector.APIKey, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.creates++
	expiredTime := int64(-1)
	if req.ExpiredTime != nil {
		expiredTime = *req.ExpiredTime
	}
	k := connector.APIKey{
		ID:          int64(len(f.keys) + 1),
		Name:        req.Name,
		Status:      "active",
		Group:       req.Group,
		GroupID:     req.GroupID,
		ExpiredTime: expiredTime,
	}
	f.keys = append(f.keys, k)
	return &k, nil
}

func (f *fakeKeyAPI) UpdateAPIKey(_ context.Context, _ uint, id int64, req connector.APIKeyUpdateRequest) (*connector.APIKey, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updates++
	for i := range f.keys {
		if f.keys[i].ID == id {
			if req.Name != nil {
				f.keys[i].Name = *req.Name
			}
			k := f.keys[i]
			return &k, nil
		}
	}
	return nil, nil
}

func (f *fakeKeyAPI) RevealAPIKey(_ context.Context, _ uint, id int64) (string, error) {
	return "sk-upstream-" + strconv.FormatInt(id, 10), nil
}

// 保存路由后只给缺密钥的监控渠道路由生成密钥：新路由生成一次，再保存不重复调用上游，
// 换了源分组的路由清空旧绑定后为新源分组新建密钥（绝不修改任何已有上游密钥）。
func TestEnsureMissingRouteKeys(t *testing.T) {
	db := openGatewayTestDB(t)
	channels := storage.NewChannels(db)
	if err := channels.Create(&storage.Channel{Name: "up", Type: storage.ChannelTypeNewAPI, SiteURL: "https://up.example", Username: "u", PasswordCipher: "x"}); err != nil {
		t.Fatal(err)
	}
	cipher, err := crypto.NewCipher("route-keys-test")
	if err != nil {
		t.Fatal(err)
	}
	vip := int64(7)
	plus := int64(8)
	api := &fakeKeyAPI{
		groups: []connector.APIKeyGroup{
			{ID: &vip, Name: "vip"},
			{ID: &plus, Name: "plus"},
		},
	}
	groups := storage.NewGatewayGroups(db)
	svc := NewService(groups, storage.NewGatewayKeys(db), storage.NewGatewayRoutes(db), nil, nil, channels, api, cipher, nil)
	g := &storage.GatewayGroup{Name: "g", Status: storage.GatewayGroupStatusActive}
	if err := groups.Create(g); err != nil {
		t.Fatal(err)
	}

	saved, err := svc.Admin.SaveRoutes(g.ID, []RouteInput{{SourceKind: "monitor", SourceChannelID: 1, SourceGroupID: &vip, SourceGroupName: "vip", Weight: 1, Enabled: true}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := svc.Admin.EnsureMissingRouteKeys(context.Background(), g.ID)
	if err != nil || res.OKCount != 1 || api.creates != 1 || api.updates != 0 {
		t.Fatalf("first ensure: res=%+v err=%v creates=%d updates=%d", res, err, api.creates, api.updates)
	}
	route, _ := svc.Routes.FindByID(saved[0].ID)
	if route.SourceAPIKeyID != 1 || route.SourceAPIKeyName != stableUpstreamKeyName(1, &vip, "vip") || route.SourceAPIKeyCipher == "" {
		t.Fatalf("key not stored on route: %+v", route)
	}

	// 再保存一次（来源没变）：不再碰上游
	if _, err := svc.Admin.SaveRoutes(g.ID, []RouteInput{{ID: route.ID, SourceKind: "monitor", SourceChannelID: 1, SourceGroupID: &vip, SourceGroupName: "vip", Weight: 5, Enabled: true}}); err != nil {
		t.Fatal(err)
	}
	res, err = svc.Admin.EnsureMissingRouteKeys(context.Background(), g.ID)
	if err != nil || len(res.Routes) != 0 || api.creates != 1 || api.updates != 0 {
		t.Fatalf("second ensure touched upstream: res=%+v creates=%d updates=%d", res, api.creates, api.updates)
	}

	// 换源分组：SaveForGroup 清空旧绑定，EnsureMissingRouteKeys 为新分组新建密钥，绝不修改旧密钥
	savedAfterChange, err := svc.Admin.SaveRoutes(g.ID, []RouteInput{{ID: route.ID, SourceKind: "monitor", SourceChannelID: 1, SourceGroupID: &plus, SourceGroupName: "plus", Weight: 5, Enabled: true}})
	if err != nil {
		t.Fatal(err)
	}
	if savedAfterChange[0].SourceAPIKeyID != 0 || savedAfterChange[0].SourceAPIKeyName != "" || savedAfterChange[0].SourceAPIKeyCipher != "" {
		t.Fatalf("source group change did not clear previous key binding: %+v", savedAfterChange[0])
	}
	res, err = svc.Admin.EnsureMissingRouteKeys(context.Background(), g.ID)
	if err != nil || res.OKCount != 1 || api.creates != 2 || api.updates != 0 {
		t.Fatalf("ensure after source group change: res=%+v err=%v creates=%d updates=%d", res, err, api.creates, api.updates)
	}
	route, _ = svc.Routes.FindByID(route.ID)
	if route.SourceAPIKeyID != 2 || route.SourceAPIKeyName != stableUpstreamKeyName(1, &plus, "plus") || route.SourceAPIKeyCipher == "" {
		t.Fatalf("key not bound to new source group key: %+v", route)
	}
	if api.keys[0].Name != stableUpstreamKeyName(1, &vip, "vip") || api.keys[0].Group != "vip" {
		t.Fatalf("existing upstream key was mutated: %+v", api.keys[0])
	}
}

// 拉取路由模型：直连渠道用直连配置的 Key；监控渠道（未保存的草稿）在上游准备好统一 Key 后用它调 /v1/models。
func TestFetchRouteModels(t *testing.T) {
	var seenAuth []string
	up := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		seenAuth = append(seenAuth, r.Header.Get("Authorization"))
		_, _ = io.WriteString(w, `{"object":"list","data":[{"id":"gpt-image-1"},{"id":"gpt-x"},{"id":"gpt-x"}]}`)
	})
	h := newE2E(t, nil, e2eRouteSpec{Upstream: up, Protocol: "openai_chat"})

	models, err := h.svc.Admin.FetchRouteModels(context.Background(), h.group.ID, RouteInput{SourceKind: "provider", GatewayProviderID: h.routes[0].GatewayProviderID})
	if err != nil || strings.Join(models, ",") != "gpt-image-1,gpt-x" {
		t.Fatalf("provider: %v %v", models, err)
	}
	if seenAuth[0] != "Bearer sk-up-a" {
		t.Fatalf("provider key not used: %q", seenAuth[0])
	}

	// 监控渠道：渠道站点指向 mock，上游 Key 由 fakeKeyAPI 建出来
	vip := int64(7)
	api := &fakeKeyAPI{
		groups: []connector.APIKeyGroup{{ID: &vip, Name: "vip"}},
	}
	h.svc.ChannelAPI = api
	h.svc.Channels = storage.NewChannels(openGatewayTestDB(t))
	if err := h.svc.Channels.Create(&storage.Channel{Name: "up", Type: storage.ChannelTypeNewAPI, SiteURL: up.URL, Username: "u", PasswordCipher: "x"}); err != nil {
		t.Fatal(err)
	}
	draft := RouteInput{SourceKind: "monitor", SourceChannelID: 1, SourceGroupID: &vip, SourceGroupName: "vip"}
	if _, err := h.svc.Admin.FetchRouteModels(context.Background(), h.group.ID, draft); err != nil {
		t.Fatal(err)
	}
	if api.creates != 1 || api.updates != 0 || seenAuth[1] != "Bearer sk-upstream-1" {
		t.Fatalf("monitor draft: creates=%d updates=%d auth=%q", api.creates, api.updates, seenAuth[1])
	}
	if _, err := h.svc.Admin.FetchRouteModels(context.Background(), h.group.ID, RouteInput{SourceKind: "monitor"}); err == nil {
		t.Fatal("route without a channel should be rejected")
	}
}

// 已绑定自定义名称密钥的持久化路由调用 FetchRouteModels：必须直接使用该绑定的密钥明文，0 次新建、0 次更新。
func TestFetchRouteModelsUsesBoundCustomKeyWithoutMutation(t *testing.T) {
	var seenAuth []string
	up := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		seenAuth = append(seenAuth, r.Header.Get("Authorization"))
		_, _ = io.WriteString(w, `{"object":"list","data":[{"id":"gpt-4o"}]}`)
	})
	db := openGatewayTestDB(t)
	channels := storage.NewChannels(db)
	ch := &storage.Channel{Name: "up", Type: storage.ChannelTypeNewAPI, SiteURL: up.URL, Username: "u", PasswordCipher: "x"}
	if err := channels.Create(ch); err != nil {
		t.Fatal(err)
	}
	cipher, err := crypto.NewCipher("fetch-bound-custom")
	if err != nil {
		t.Fatal(err)
	}
	boundCipher, err := cipher.Encrypt("sk-custom-bound-secret")
	if err != nil {
		t.Fatal(err)
	}
	groups := storage.NewGatewayGroups(db)
	g := &storage.GatewayGroup{Name: "g", Status: storage.GatewayGroupStatusActive}
	if err := groups.Create(g); err != nil {
		t.Fatal(err)
	}
	routes := storage.NewGatewayRoutes(db)
	route := &storage.GatewayRoute{
		GatewayGroupID:     g.ID,
		SourceKind:         storage.GatewayRouteSourceMonitor,
		SourceChannelID:    ch.ID,
		SourceGroupName:    "vip",
		SourceAPIKeyID:     99,
		SourceAPIKeyName:   "owner-custom-name",
		SourceAPIKeyCipher: boundCipher,
		Enabled:            true,
	}
	if err := db.Create(route).Error; err != nil {
		t.Fatal(err)
	}

	api := &fakeKeyAPI{}
	svc := NewService(groups, storage.NewGatewayKeys(db), routes, nil, nil, channels, api, cipher, nil)
	models, err := svc.Admin.FetchRouteModels(context.Background(), g.ID, RouteInput{
		ID:              route.ID,
		SourceKind:      storage.GatewayRouteSourceMonitor,
		SourceChannelID: ch.ID,
		SourceGroupName: "vip",
	})
	if err != nil {
		t.Fatalf("FetchRouteModels: %v", err)
	}
	if strings.Join(models, ",") != "gpt-4o" {
		t.Fatalf("models = %v", models)
	}
	if len(seenAuth) != 1 || seenAuth[0] != "Bearer sk-custom-bound-secret" {
		t.Fatalf("expected bound custom secret, got %v", seenAuth)
	}
	if api.creates != 0 || api.updates != 0 {
		t.Fatalf("expected 0 creates and 0 updates, got creates=%d updates=%d", api.creates, api.updates)
	}
}

type perChannelFakeKeyAPI struct {
	mu          sync.Mutex
	groupsByCh  map[uint][]connector.APIKeyGroup
	keysByCh    map[uint][]connector.APIKey
	secretsByCh map[uint]map[int64]string
	createsByCh map[uint]int
	updates     int
}

func (f *perChannelFakeKeyAPI) ListAPIKeys(_ context.Context, channelID uint, q connector.APIKeyQuery) (*connector.APIKeyPage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	keys := f.keysByCh[channelID]
	page := q.Page
	if page <= 0 {
		page = 1
	}
	pageSize := q.PageSize
	if pageSize <= 0 {
		pageSize = 100
	}
	pages := (len(keys) + pageSize - 1) / pageSize
	if pages == 0 {
		pages = 1
	}
	start := (page - 1) * pageSize
	if start > len(keys) {
		start = len(keys)
	}
	end := start + pageSize
	if end > len(keys) {
		end = len(keys)
	}
	return &connector.APIKeyPage{
		Items:    keys[start:end],
		Total:    int64(len(keys)),
		Page:     page,
		PageSize: pageSize,
		Pages:    pages,
	}, nil
}

func (f *perChannelFakeKeyAPI) ListAPIKeyGroups(_ context.Context, channelID uint) ([]connector.APIKeyGroup, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]connector.APIKeyGroup(nil), f.groupsByCh[channelID]...), nil
}

func (f *perChannelFakeKeyAPI) CreateAPIKey(_ context.Context, channelID uint, req connector.APIKeyCreateRequest) (*connector.APIKey, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createsByCh[channelID]++
	id := int64(len(f.keysByCh[channelID]) + 100*int(channelID) + 1)
	k := connector.APIKey{
		ID:          id,
		Name:        req.Name,
		Status:      "active",
		Group:       req.Group,
		GroupID:     req.GroupID,
		ExpiredTime: -1,
	}
	f.keysByCh[channelID] = append(f.keysByCh[channelID], k)
	if f.secretsByCh[channelID] == nil {
		f.secretsByCh[channelID] = map[int64]string{}
	}
	f.secretsByCh[channelID][id] = "sk-ch" + strconv.FormatUint(uint64(channelID), 10) + "-" + strconv.FormatInt(id, 10)
	return &k, nil
}

func (f *perChannelFakeKeyAPI) UpdateAPIKey(context.Context, uint, int64, connector.APIKeyUpdateRequest) (*connector.APIKey, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updates++
	return nil, nil
}

func (f *perChannelFakeKeyAPI) RevealAPIKey(_ context.Context, channelID uint, keyID int64) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.secretsByCh[channelID][keyID], nil
}

// 跨渠道同名/稳定名冲突场景：渠道 A 路由绑定了与渠道 B 稳定名相同的密钥名，
// 渠道 B 草稿调用 FetchRouteModels 不得泄露 A 的密钥，且不调用 UpdateAPIKey、不写路由。
func TestFetchRouteModelsCrossChannelNoSecretLeak(t *testing.T) {
	var seenAuthB []string
	upA := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		_, _ = io.WriteString(w, `{"object":"list","data":[{"id":"model-a"}]}`)
	})
	upB := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		seenAuthB = append(seenAuthB, r.Header.Get("Authorization"))
		_, _ = io.WriteString(w, `{"object":"list","data":[{"id":"model-b"}]}`)
	})

	db := openGatewayTestDB(t)
	channels := storage.NewChannels(db)
	chA := &storage.Channel{Name: "chA", Type: storage.ChannelTypeNewAPI, SiteURL: upA.URL, Username: "ua", PasswordCipher: "x"}
	chB := &storage.Channel{Name: "chB", Type: storage.ChannelTypeNewAPI, SiteURL: upB.URL, Username: "ub", PasswordCipher: "x"}
	if err := channels.Create(chA); err != nil {
		t.Fatal(err)
	}
	if err := channels.Create(chB); err != nil {
		t.Fatal(err)
	}
	cipher, err := crypto.NewCipher("cross-channel-secret")
	if err != nil {
		t.Fatal(err)
	}
	secretACipher, err := cipher.Encrypt("sk-channel-a-secret")
	if err != nil {
		t.Fatal(err)
	}
	groups := storage.NewGatewayGroups(db)
	g := &storage.GatewayGroup{Name: "g", Status: storage.GatewayGroupStatusActive}
	if err := groups.Create(g); err != nil {
		t.Fatal(err)
	}
	routes := storage.NewGatewayRoutes(db)
	// 渠道 A 的持久化路由绑定了一把名字恰等于渠道 B 稳定名的密钥。
	collidingName := stableUpstreamKeyName(chB.ID, nil, "vip")
	if err := db.Create(&storage.GatewayRoute{
		GatewayGroupID:     g.ID,
		SourceKind:         storage.GatewayRouteSourceMonitor,
		SourceChannelID:    chA.ID,
		SourceGroupName:    "vip",
		SourceAPIKeyID:     10,
		SourceAPIKeyName:   collidingName,
		SourceAPIKeyCipher: secretACipher,
		Enabled:            true,
	}).Error; err != nil {
		t.Fatal(err)
	}

	api := &perChannelFakeKeyAPI{
		groupsByCh: map[uint][]connector.APIKeyGroup{
			chA.ID: {{Name: "vip"}},
			chB.ID: {{Name: "vip"}},
		},
		keysByCh:    map[uint][]connector.APIKey{},
		secretsByCh: map[uint]map[int64]string{},
		createsByCh: map[uint]int{},
	}
	svc := NewService(groups, storage.NewGatewayKeys(db), routes, nil, nil, channels, api, cipher, nil)

	models, err := svc.Admin.FetchRouteModels(context.Background(), g.ID, RouteInput{
		SourceKind:      storage.GatewayRouteSourceMonitor,
		SourceChannelID: chB.ID,
		SourceGroupName: "vip",
	})
	if err != nil {
		t.Fatalf("FetchRouteModels for chB: %v", err)
	}
	if strings.Join(models, ",") != "model-b" {
		t.Fatalf("models = %v", models)
	}
	if len(seenAuthB) != 1 {
		t.Fatalf("expected 1 request to chB, got %d", len(seenAuthB))
	}
	if seenAuthB[0] == "Bearer sk-channel-a-secret" {
		t.Fatalf("leaked channel A secret to channel B upstream!")
	}
	if !strings.HasPrefix(seenAuthB[0], "Bearer sk-ch2-") {
		t.Fatalf("expected channel B own secret, got %q", seenAuthB[0])
	}
	if api.createsByCh[chB.ID] != 1 || api.updates != 0 {
		t.Fatalf("expected 1 create on chB and 0 updates, got creates=%v updates=%d", api.createsByCh, api.updates)
	}
	// 草稿拉模型不得落库新增路由。
	persisted, err := routes.ListByGroupID(g.ID)
	if err != nil || len(persisted) != 1 {
		t.Fatalf("draft fetch must not persist routes: len=%d err=%v", len(persisted), err)
	}
}

// 草稿复用已有稳定名密钥时也不得调用 UpdateAPIKey。
func TestFetchRouteModelsDraftReusesStableKeyWithoutUpdate(t *testing.T) {
	var seenAuth []string
	up := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		seenAuth = append(seenAuth, r.Header.Get("Authorization"))
		_, _ = io.WriteString(w, `{"object":"list","data":[{"id":"claude-sonnet"}]}`)
	})
	db := openGatewayTestDB(t)
	channels := storage.NewChannels(db)
	ch := &storage.Channel{Name: "up", Type: storage.ChannelTypeNewAPI, SiteURL: up.URL, Username: "u", PasswordCipher: "x"}
	if err := channels.Create(ch); err != nil {
		t.Fatal(err)
	}
	cipher, err := crypto.NewCipher("draft-reuse-secret")
	if err != nil {
		t.Fatal(err)
	}
	groups := storage.NewGatewayGroups(db)
	g := &storage.GatewayGroup{Name: "g", Status: storage.GatewayGroupStatusActive}
	if err := groups.Create(g); err != nil {
		t.Fatal(err)
	}
	stableName := stableUpstreamKeyName(ch.ID, nil, "vip")
	api := &fakeKeyAPI{
		groups: []connector.APIKeyGroup{{Name: "vip"}},
		keys: []connector.APIKey{{
			ID:          55,
			Name:        stableName,
			Status:      "active",
			Group:       "vip",
			ExpiredTime: -1,
		}},
	}
	svc := NewService(groups, storage.NewGatewayKeys(db), storage.NewGatewayRoutes(db), nil, nil, channels, api, cipher, nil)
	models, err := svc.Admin.FetchRouteModels(context.Background(), g.ID, RouteInput{
		SourceKind:      storage.GatewayRouteSourceMonitor,
		SourceChannelID: ch.ID,
		SourceGroupName: "vip",
	})
	if err != nil {
		t.Fatalf("FetchRouteModels: %v", err)
	}
	if strings.Join(models, ",") != "claude-sonnet" || len(seenAuth) != 1 || seenAuth[0] != "Bearer sk-upstream-55" {
		t.Fatalf("unexpected models=%v auth=%v", models, seenAuth)
	}
	if api.creates != 0 || api.updates != 0 {
		t.Fatalf("expected 0 creates and 0 updates, got creates=%d updates=%d", api.creates, api.updates)
	}
}
