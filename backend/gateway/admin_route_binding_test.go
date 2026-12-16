package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/channel"
	"github.com/bejix/upstream-ops/backend/connector"
	_ "github.com/bejix/upstream-ops/backend/connector/newapi"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

type routeBindingUpstream struct {
	groups       []connector.APIKeyGroup
	keys         []connector.APIKey
	secret       string
	listCalls    int
	groupCalls   int
	createCalls  int
	updateCalls  int
	revealCalls  int
	beforeReveal func()
	beforeCreate func()
	pageOverride func(connector.APIKeyQuery) (*connector.APIKeyPage, error)
	createResult *connector.APIKey
	revealError  error
	groupsError  error
}

func (upstream *routeBindingUpstream) ListAPIKeys(_ context.Context, _ uint, query connector.APIKeyQuery) (*connector.APIKeyPage, error) {
	upstream.listCalls++
	if upstream.pageOverride != nil {
		return upstream.pageOverride(query)
	}
	start := (query.Page - 1) * query.PageSize
	if start > len(upstream.keys) {
		start = len(upstream.keys)
	}
	end := start + query.PageSize
	if end > len(upstream.keys) {
		end = len(upstream.keys)
	}
	pages := (len(upstream.keys) + query.PageSize - 1) / query.PageSize
	if pages == 0 {
		pages = 1
	}
	return &connector.APIKeyPage{Items: upstream.keys[start:end], Total: int64(len(upstream.keys)), Page: query.Page, PageSize: query.PageSize, Pages: pages}, nil
}

func (upstream *routeBindingUpstream) ListAPIKeyGroups(context.Context, uint) ([]connector.APIKeyGroup, error) {
	upstream.groupCalls++
	return upstream.groups, upstream.groupsError
}

func (upstream *routeBindingUpstream) CreateAPIKey(_ context.Context, _ uint, request connector.APIKeyCreateRequest) (*connector.APIKey, error) {
	upstream.createCalls++
	if upstream.beforeCreate != nil {
		upstream.beforeCreate()
	}
	if upstream.createResult != nil {
		return upstream.createResult, nil
	}
	key := connector.APIKey{ID: 800, Name: request.Name, Group: request.Group, GroupID: request.GroupID, Status: "active", ExpiredTime: -1}
	upstream.keys = append(upstream.keys, key)
	return &key, nil
}

func (upstream *routeBindingUpstream) UpdateAPIKey(context.Context, uint, int64, connector.APIKeyUpdateRequest) (*connector.APIKey, error) {
	upstream.updateCalls++
	return nil, errors.New("existing upstream keys must never be changed")
}

func (upstream *routeBindingUpstream) RevealAPIKey(context.Context, uint, int64) (string, error) {
	upstream.revealCalls++
	if upstream.beforeReveal != nil {
		upstream.beforeReveal()
	}
	return upstream.secret, upstream.revealError
}

type bindingTestFixture struct {
	db       *gorm.DB
	service  *Service
	upstream *routeBindingUpstream
	channel  storage.Channel
	group    storage.GatewayGroup
	route    storage.GatewayRoute
	sibling  storage.GatewayRoute
}

func newBindingTestFixture(t *testing.T, channelType storage.ChannelType) *bindingTestFixture {
	t.Helper()
	db := openGatewayTestDB(t)
	cipher, err := crypto.NewCipher("binding-test-secret")
	if err != nil {
		t.Fatal(err)
	}
	channel := storage.Channel{Name: "binding-supplier", Type: channelType, SiteURL: "https://upstream.example", Username: "fixture", PasswordCipher: "cipher"}
	group := storage.GatewayGroup{Name: "binding-group", ModelsJSON: `[{"id":"model-a"}]`}
	if err := db.Create(&channel).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&group).Error; err != nil {
		t.Fatal(err)
	}
	var sourceID *int64
	if channelType == storage.ChannelTypeSub2API {
		value := int64(7)
		sourceID = &value
	}
	route := storage.GatewayRoute{GatewayGroupID: group.ID, SourceChannelID: channel.ID, SourceGroupName: "source", SourceGroupID: sourceID, Weight: 9, BillingRateMultiplier: 0.035, ModelMappingJSON: `{"model-a":"private-a"}`, Enabled: true, Concurrency: 17, UserAgentMode: "custom", UserAgentCustom: "preserve-agent"}
	if err := db.Create(&route).Error; err != nil {
		t.Fatal(err)
	}
	sibling := route
	sibling.ID = 0
	sibling.Position = 1
	sibling.SourceAPIKeyID = 30
	sibling.SourceAPIKeyName = "other-route-key"
	sibling.SourceAPIKeyCipher, err = cipher.Encrypt("sk-sibling-secret")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&sibling).Error; err != nil {
		t.Fatal(err)
	}
	upstream := &routeBindingUpstream{
		groups: []connector.APIKeyGroup{{ID: sourceID, Name: "source", Ratio: 0.25}},
		keys:   []connector.APIKey{{ID: 41, Name: "user-managed-key", Status: "active", Group: "source", GroupID: sourceID, ExpiredTime: -1, Quota: 20, QuotaUsed: 3, RateLimit1d: 5, AllowIPs: "192.0.2.1", ModelLimits: "model-a", ModelLimitsEnabled: true}},
		secret: "sk-selected-secret",
	}
	service := NewService(storage.NewGatewayGroups(db), storage.NewGatewayKeys(db), storage.NewGatewayRoutes(db), nil, nil, storage.NewChannels(db), upstream, cipher, nil)
	if err := db.First(&route, route.ID).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.First(&sibling, sibling.ID).Error; err != nil {
		t.Fatal(err)
	}
	return &bindingTestFixture{db: db, service: service, upstream: upstream, channel: channel, group: group, route: route, sibling: sibling}
}

func TestBindRouteKeyOnlyChangesTargetBindingAndIsIdempotent(t *testing.T) {
	fixture := newBindingTestFixture(t, storage.ChannelTypeSub2API)
	beforeKeys, _ := json.Marshal(fixture.upstream.keys)
	fixture.service.modelsCache[fixture.group.ID] = modelsCacheEntry{body: []byte("target")}
	fixture.service.modelsCache[999] = modelsCacheEntry{body: []byte("other")}
	bound, err := fixture.service.Admin.BindRouteKey(context.Background(), fixture.group.ID, fixture.route.ID, BindRouteKeyInput{SourceAPIKeyID: 41})
	if err != nil {
		t.Fatal(err)
	}
	if bound.SourceAPIKeyID != 41 || bound.SourceAPIKeyName != "user-managed-key" || bound.SourceSiteURL != normalizeRouteSiteURL(fixture.channel.SiteURL) {
		t.Fatalf("incorrect bound identity: %+v", bound)
	}
	secret, err := fixture.service.Cipher.Decrypt(bound.SourceAPIKeyCipher)
	if err != nil || secret != fixture.upstream.secret {
		t.Fatalf("encrypted key mismatch: %v", err)
	}
	unchanged := *bound
	unchanged.SourceAPIKeyID = fixture.route.SourceAPIKeyID
	unchanged.SourceAPIKeyName = fixture.route.SourceAPIKeyName
	unchanged.SourceAPIKeyCipher = fixture.route.SourceAPIKeyCipher
	unchanged.SourceSiteURL = fixture.route.SourceSiteURL
	unchanged.UpdatedAt = fixture.route.UpdatedAt
	if !reflect.DeepEqual(unchanged, fixture.route) {
		t.Fatal("non-binding fields changed")
	}
	sibling, err := fixture.service.Routes.FindByID(fixture.sibling.ID)
	if err != nil || !reflect.DeepEqual(*sibling, fixture.sibling) {
		t.Fatalf("sibling changed: %v", err)
	}
	if _, exists := fixture.service.modelsCache[fixture.group.ID]; exists {
		t.Fatal("target models cache was not invalidated")
	}
	if _, exists := fixture.service.modelsCache[999]; !exists {
		t.Fatal("unrelated models cache was invalidated")
	}
	again, err := fixture.service.Admin.BindRouteKey(context.Background(), fixture.group.ID, fixture.route.ID, BindRouteKeyInput{SourceAPIKeyID: 41})
	if err != nil || !reflect.DeepEqual(bound, again) {
		t.Fatalf("binding not idempotent: %v", err)
	}
	afterKeys, _ := json.Marshal(fixture.upstream.keys)
	if string(beforeKeys) != string(afterKeys) || fixture.upstream.updateCalls != 0 || fixture.upstream.createCalls != 0 {
		t.Fatal("remote keys were mutated")
	}
	encoded, _ := json.Marshal(bound)
	if strings.Contains(string(encoded), fixture.upstream.secret) || strings.Contains(string(encoded), bound.SourceAPIKeyCipher) {
		t.Fatal("binding response exposed secret")
	}
}

func TestBindRouteKeyFindsKeyBeyondOneHundredPages(t *testing.T) {
	fixture := newBindingTestFixture(t, storage.ChannelTypeSub2API)
	template := fixture.upstream.keys[0]
	fixture.upstream.keys = make([]connector.APIKey, 10001)
	for index := range fixture.upstream.keys {
		fixture.upstream.keys[index] = template
		fixture.upstream.keys[index].ID = int64(index + 1)
	}
	bound, err := fixture.service.Admin.BindRouteKey(context.Background(), fixture.group.ID, fixture.route.ID, BindRouteKeyInput{SourceAPIKeyID: 10001})
	if err != nil || bound.SourceAPIKeyID != 10001 || fixture.upstream.listCalls != 101 {
		t.Fatalf("full pagination failed: calls=%d err=%v", fixture.upstream.listCalls, err)
	}
}

func TestBindRouteKeyRefreshesNameAndRejectsConcurrentDeletion(t *testing.T) {
	fixture := newBindingTestFixture(t, storage.ChannelTypeSub2API)
	input := BindRouteKeyInput{SourceAPIKeyID: 41}
	if _, err := fixture.service.Admin.BindRouteKey(context.Background(), fixture.group.ID, fixture.route.ID, input); err != nil {
		t.Fatal(err)
	}
	fixture.upstream.keys[0].Name = "renamed-by-owner"
	bound, err := fixture.service.Admin.BindRouteKey(context.Background(), fixture.group.ID, fixture.route.ID, input)
	if err != nil || bound.SourceAPIKeyName != "renamed-by-owner" || fixture.upstream.updateCalls != 0 {
		t.Fatalf("existing key rename did not refresh locally: %v", err)
	}
	fixture.upstream.beforeReveal = func() {
		if err := fixture.db.Delete(&storage.GatewayRoute{}, fixture.route.ID).Error; err != nil {
			t.Fatal(err)
		}
	}
	if _, err := fixture.service.Admin.BindRouteKey(context.Background(), fixture.group.ID, fixture.route.ID, input); !errors.Is(err, storage.ErrGatewayRouteChanged) {
		t.Fatalf("deletion during idempotent bind must conflict: %v", err)
	}
}

func TestRouteKeyOperationsRespectCancelledContext(t *testing.T) {
	fixture := newBindingTestFixture(t, storage.ChannelTypeNewAPI)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := fixture.service.Admin.BindRouteKey(ctx, fixture.group.ID, fixture.route.ID, BindRouteKeyInput{SourceAPIKeyID: 41}); !errors.Is(err, context.Canceled) {
		t.Fatalf("binding ignored cancellation: %v", err)
	}
	if _, err := fixture.service.Admin.EnsureRouteKeys(ctx, fixture.group.ID); !errors.Is(err, context.Canceled) {
		t.Fatalf("ensure ignored cancellation: %v", err)
	}
	if fixture.upstream.groupCalls != 0 || fixture.upstream.listCalls != 0 || fixture.upstream.revealCalls != 0 || fixture.upstream.createCalls != 0 {
		t.Fatal("cancelled operations contacted upstream")
	}
}

func TestBindRouteKeyRejectsInvalidIdentityOrState(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*bindingTestFixture)
		keyID  int64
	}{
		{"unknown key", func(*bindingTestFixture) {}, 999},
		{"zero key", func(*bindingTestFixture) {}, 0},
		{"same name different group id", func(fixture *bindingTestFixture) {
			wrongID := int64(8)
			fixture.upstream.keys[0].GroupID = &wrongID
			fixture.upstream.keys[0].GroupName = "source"
		}, 41},
		{"missing group id", func(fixture *bindingTestFixture) { fixture.upstream.keys[0].GroupID = nil }, 41},
		{"source group removed same name remains", func(fixture *bindingTestFixture) { wrongID := int64(8); fixture.upstream.groups[0].ID = &wrongID }, 41},
		{"disabled", func(fixture *bindingTestFixture) { fixture.upstream.keys[0].Status = "disabled" }, 41},
		{"unknown status", func(fixture *bindingTestFixture) { fixture.upstream.keys[0].Status = "" }, 41},
		{"expired", func(fixture *bindingTestFixture) {
			expired := time.Now().Add(-time.Minute)
			fixture.upstream.keys[0].ExpiresAt = &expired
		}, 41},
		{"unix expired", func(fixture *bindingTestFixture) {
			fixture.upstream.keys[0].ExpiredTime = time.Now().Add(-time.Minute).Unix()
		}, 41},
		{"ambiguous source group", func(fixture *bindingTestFixture) {
			fixture.upstream.groups = append(fixture.upstream.groups, fixture.upstream.groups[0])
		}, 41},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixture := newBindingTestFixture(t, storage.ChannelTypeSub2API)
			test.mutate(fixture)
			_, err := fixture.service.Admin.BindRouteKey(context.Background(), fixture.group.ID, fixture.route.ID, BindRouteKeyInput{SourceAPIKeyID: test.keyID})
			if err == nil || fixture.upstream.revealCalls != 0 || fixture.upstream.createCalls != 0 || fixture.upstream.updateCalls != 0 {
				t.Fatalf("unsafe invalid binding: %v", err)
			}
			current, _ := fixture.service.Routes.FindByID(fixture.route.ID)
			if !reflect.DeepEqual(*current, fixture.route) {
				t.Fatal("invalid bind changed route")
			}
		})
	}
}

func TestBindRouteKeyNewAPIRequiresExactTrimmedGroup(t *testing.T) {
	fixture := newBindingTestFixture(t, storage.ChannelTypeNewAPI)
	fixture.upstream.keys[0].Group = " source "
	if _, err := fixture.service.Admin.BindRouteKey(context.Background(), fixture.group.ID, fixture.route.ID, BindRouteKeyInput{SourceAPIKeyID: 41}); err != nil {
		t.Fatal(err)
	}
	fixture.upstream.keys[0].Group = "Source"
	if _, err := fixture.service.Admin.BindRouteKey(context.Background(), fixture.group.ID, fixture.route.ID, BindRouteKeyInput{SourceAPIKeyID: 41}); err == nil {
		t.Fatal("NewAPI group names matched case insensitively")
	}
}

func TestBindRouteKeyRejectsMaskedKeysAndSanitizesUpstreamErrors(t *testing.T) {
	fixture := newBindingTestFixture(t, storage.ChannelTypeSub2API)
	for _, secret := range []string{"", "sk-***", "sk-…", "sk-...", "sk-abc\n", "sk abc", "sk-\x00abc"} {
		fixture.upstream.secret = secret
		if _, err := fixture.service.Admin.BindRouteKey(context.Background(), fixture.group.ID, fixture.route.ID, BindRouteKeyInput{SourceAPIKeyID: 41}); err == nil {
			t.Fatalf("invalid secret was accepted: %q", secret)
		}
	}
	fixture.upstream.revealError = errors.New("provider body contains sk-private and token=private")
	_, err := fixture.service.Admin.BindRouteKey(context.Background(), fixture.group.ID, fixture.route.ID, BindRouteKeyInput{SourceAPIKeyID: 41})
	if err == nil || strings.Contains(err.Error(), "private") || strings.Contains(err.Error(), "token=") {
		t.Fatalf("unsafe upstream error: %v", err)
	}
}

func TestBindRouteKeyRejectsConcurrentRouteEdit(t *testing.T) {
	fixture := newBindingTestFixture(t, storage.ChannelTypeSub2API)
	fixture.upstream.beforeReveal = func() {
		if err := fixture.db.Model(&storage.GatewayRoute{}).Where("id = ?", fixture.route.ID).Update("source_group_id", 99).Error; err != nil {
			t.Fatal(err)
		}
	}
	_, err := fixture.service.Admin.BindRouteKey(context.Background(), fixture.group.ID, fixture.route.ID, BindRouteKeyInput{SourceAPIKeyID: 41})
	if !errors.Is(err, storage.ErrGatewayRouteChanged) {
		t.Fatalf("want conflict, got %v", err)
	}
	current, _ := fixture.service.Routes.FindByID(fixture.route.ID)
	if current.SourceAPIKeyID != 0 || *current.SourceGroupID != 99 {
		t.Fatal("concurrent route change overwritten")
	}
}

func TestEnsureRouteKeysSkipsExistingDisabledAndProvider(t *testing.T) {
	fixture := newBindingTestFixture(t, storage.ChannelTypeSub2API)
	fixture.upstream.keys[0].Name = stableUpstreamKeyName(fixture.channel.ID, fixture.route.SourceGroupID, fixture.route.SourceGroupName)
	beforeKeys, _ := json.Marshal(fixture.upstream.keys)
	disabled := fixture.route
	disabled.ID = 0
	disabled.Position = 2
	if err := fixture.db.Create(&disabled).Error; err != nil {
		t.Fatal(err)
	}
	if err := fixture.db.Model(&disabled).Update("enabled", false).Error; err != nil {
		t.Fatal(err)
	}
	provider := storage.GatewayRoute{GatewayGroupID: fixture.group.ID, Position: 3, SourceKind: storage.GatewayRouteSourceProvider, GatewayProviderID: 77, Enabled: true}
	if err := fixture.db.Create(&provider).Error; err != nil {
		t.Fatal(err)
	}
	result, err := fixture.service.Admin.EnsureRouteKeys(context.Background(), fixture.group.ID)
	if err != nil || result.OKCount != 1 || result.SkipCount != 3 || result.FailCount != 0 {
		t.Fatalf("unexpected ensure result: %+v %v", result, err)
	}
	afterKeys, _ := json.Marshal(fixture.upstream.keys)
	if string(beforeKeys) != string(afterKeys) || fixture.upstream.createCalls != 0 || fixture.upstream.updateCalls != 0 || fixture.upstream.revealCalls != 1 {
		t.Fatal("ensure mutated or inspected unrelated keys")
	}
	listCalls := fixture.upstream.listCalls
	result, err = fixture.service.Admin.EnsureRouteKeys(context.Background(), fixture.group.ID)
	if err != nil || result.SkipCount != 4 || fixture.upstream.listCalls != listCalls {
		t.Fatal("bound routes were not skipped on repeated ensure")
	}
}

func TestEnsureRouteKeysFailsClosedOnInvalidPagination(t *testing.T) {
	tests := []struct {
		name string
		page func(connector.APIKeyQuery) (*connector.APIKeyPage, error)
	}{
		{"error", func(connector.APIKeyQuery) (*connector.APIKeyPage, error) { return nil, errors.New("sk-private") }},
		{"nil", func(connector.APIKeyQuery) (*connector.APIKeyPage, error) { return nil, nil }},
		{"malformed", func(query connector.APIKeyQuery) (*connector.APIKeyPage, error) {
			return &connector.APIKeyPage{Page: query.Page, PageSize: query.PageSize, Pages: 1, Total: 0, Malformed: true}, nil
		}},
		{"missing total", func(query connector.APIKeyQuery) (*connector.APIKeyPage, error) {
			return &connector.APIKeyPage{Page: query.Page, PageSize: 100, Pages: 1, Items: []connector.APIKey{{ID: 1}}}, nil
		}},
		{"wrong page", func(connector.APIKeyQuery) (*connector.APIKeyPage, error) {
			return &connector.APIKeyPage{Page: 2, PageSize: 100, Pages: 1}, nil
		}},
		{"truncated", func(query connector.APIKeyQuery) (*connector.APIKeyPage, error) {
			return &connector.APIKeyPage{Page: query.Page, PageSize: 100, Pages: 2, Total: 101, Items: []connector.APIKey{{ID: 1}}}, nil
		}},
		{"duplicate", func(query connector.APIKeyQuery) (*connector.APIKeyPage, error) {
			return &connector.APIKeyPage{Page: query.Page, PageSize: 100, Pages: 1, Total: 2, Items: []connector.APIKey{{ID: 1}, {ID: 1}}}, nil
		}},
		{"cycle", func(query connector.APIKeyQuery) (*connector.APIKeyPage, error) {
			return &connector.APIKeyPage{Page: query.Page, PageSize: 1, Pages: 2, Total: 2, Items: []connector.APIKey{{ID: 1}}}, nil
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixture := newBindingTestFixture(t, storage.ChannelTypeSub2API)
			fixture.upstream.pageOverride = test.page
			result, err := fixture.service.Admin.EnsureRouteKeys(context.Background(), fixture.group.ID)
			if err != nil || result.FailCount != 1 || fixture.upstream.createCalls != 0 || fixture.upstream.updateCalls != 0 || fixture.upstream.revealCalls != 0 || strings.Contains(result.Routes[0].Error, "sk-private") {
				t.Fatalf("unsafe pagination handling: %+v %v", result, err)
			}
		})
	}
}

func TestEnsureRouteKeysRejectsStableNameInWrongGroup(t *testing.T) {
	fixture := newBindingTestFixture(t, storage.ChannelTypeSub2API)
	wrongID := int64(8)
	fixture.upstream.keys[0].Name = stableUpstreamKeyName(fixture.channel.ID, fixture.route.SourceGroupID, fixture.route.SourceGroupName)
	fixture.upstream.keys[0].GroupID = &wrongID
	result, err := fixture.service.Admin.EnsureRouteKeys(context.Background(), fixture.group.ID)
	if err != nil || result.FailCount != 1 || fixture.upstream.updateCalls != 0 || fixture.upstream.createCalls != 0 {
		t.Fatalf("same-name foreign key was modified: %+v %v", result, err)
	}
}

func TestEnsureRouteKeysConcurrentGroupsCreateOnlyOnce(t *testing.T) {
	fixture := newBindingTestFixture(t, storage.ChannelTypeNewAPI)
	fixture.upstream.keys = nil
	otherGroup := storage.GatewayGroup{Name: "other-group"}
	if err := fixture.db.Create(&otherGroup).Error; err != nil {
		t.Fatal(err)
	}
	otherRoute := fixture.route
	otherRoute.ID = 0
	otherRoute.GatewayGroupID = otherGroup.ID
	if err := fixture.db.Create(&otherRoute).Error; err != nil {
		t.Fatal(err)
	}
	var workers sync.WaitGroup
	results := make(chan error, 2)
	for _, groupID := range []uint{fixture.group.ID, otherGroup.ID} {
		workers.Add(1)
		go func(targetGroup uint) {
			defer workers.Done()
			result, err := fixture.service.Admin.EnsureRouteKeys(context.Background(), targetGroup)
			if err == nil && result.FailCount != 0 {
				err = fmt.Errorf("ensure failed: %+v", result.Routes)
			}
			results <- err
		}(groupID)
	}
	workers.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}
	if fixture.upstream.createCalls != 1 || fixture.upstream.updateCalls != 0 {
		t.Fatal("concurrent ensures created or changed multiple keys")
	}
	first, _ := fixture.service.Routes.FindByID(fixture.route.ID)
	second, _ := fixture.service.Routes.FindByID(otherRoute.ID)
	if first.SourceAPIKeyID != 800 || second.SourceAPIKeyID != 800 {
		t.Fatal("stable key was not shared")
	}
}

func TestEnsureRouteKeysCreateConflictRetainsAndReusesKey(t *testing.T) {
	fixture := newBindingTestFixture(t, storage.ChannelTypeNewAPI)
	fixture.upstream.keys = nil
	fixture.upstream.beforeReveal = func() {
		if err := fixture.db.Model(&storage.GatewayRoute{}).Where("id = ?", fixture.route.ID).Update("weight", 19).Error; err != nil {
			t.Fatal(err)
		}
	}
	result, err := fixture.service.Admin.EnsureRouteKeys(context.Background(), fixture.group.ID)
	if err != nil || result.FailCount != 1 || !strings.Contains(result.Routes[0].Error, "#800") || fixture.upstream.createCalls != 1 {
		t.Fatalf("created-key conflict not safely reported: %+v %v", result, err)
	}
	fixture.upstream.beforeReveal = nil
	result, err = fixture.service.Admin.EnsureRouteKeys(context.Background(), fixture.group.ID)
	if err != nil || result.OKCount != 1 || fixture.upstream.createCalls != 1 || fixture.upstream.updateCalls != 0 {
		t.Fatalf("retry did not reuse retained key: %+v %v", result, err)
	}
}

func TestEnsureRouteKeysDoesNotTrustCreateResult(t *testing.T) {
	fixture := newBindingTestFixture(t, storage.ChannelTypeNewAPI)
	fixture.upstream.createResult = &connector.APIKey{ID: 41, Name: stableUpstreamKeyName(fixture.channel.ID, nil, "source"), Group: "source", Status: "active", ExpiredTime: -1}
	result, err := fixture.service.Admin.EnsureRouteKeys(context.Background(), fixture.group.ID)
	if err != nil || result.FailCount != 1 || fixture.upstream.revealCalls != 0 || fixture.upstream.updateCalls != 0 {
		t.Fatalf("unexpected existing key from create was bound: %+v %v", result, err)
	}
}

// B4 集成测试：使用真实 channel.Service + 真实 newapi connector + httptest 上游，
// 当 /api/token/ 返回 {"success":true,"data":{}} 时，EnsureRouteKeys / EnsureMissingRouteKeys
// 不得发起 POST /api/token/ 创建密钥，且路由保持未绑定。
func TestEnsureRouteKeysRealNewAPIMalformedPaginationDoesNotCreateKey(t *testing.T) {
	var postCount int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/user/self":
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"id":1,"username":"u"}}`))
		case "/api/user/self/groups":
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"vip":{"ratio":1.2,"desc":"VIP"}}}`))
		case "/api/token/":
			if r.Method == http.MethodPost {
				atomic.AddInt32(&postCount, 1)
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	db := openGatewayTestDB(t)
	cipher, err := crypto.NewCipher("real-newapi-malformed-test")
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
	encCred, err := cipher.Encrypt(`{"access_token":"pat-tok","user_id":"1"}`)
	if err != nil {
		t.Fatal(err)
	}
	ch := &storage.Channel{
		Name:           "real-newapi",
		Type:           storage.ChannelTypeNewAPI,
		SiteURL:        srv.URL,
		Username:       "u",
		PasswordCipher: encCred,
		CredentialMode: storage.CredentialModeToken,
	}
	if err := channels.Create(ch); err != nil {
		t.Fatal(err)
	}
	groups := storage.NewGatewayGroups(db)
	g := &storage.GatewayGroup{Name: "g", Status: storage.GatewayGroupStatusActive}
	if err := groups.Create(g); err != nil {
		t.Fatal(err)
	}
	routes := storage.NewGatewayRoutes(db)
	route := &storage.GatewayRoute{
		GatewayGroupID:  g.ID,
		SourceKind:      storage.GatewayRouteSourceMonitor,
		SourceChannelID: ch.ID,
		SourceGroupName: "vip",
		Enabled:         true,
	}
	if err := db.Create(route).Error; err != nil {
		t.Fatal(err)
	}

	svc := NewService(groups, storage.NewGatewayKeys(db), routes, nil, nil, channels, chSvc, cipher, nil)

	res, err := svc.Admin.EnsureRouteKeys(context.Background(), g.ID)
	if err != nil {
		t.Fatalf("EnsureRouteKeys: %v", err)
	}
	if res.FailCount != 1 || res.OKCount != 0 {
		t.Fatalf("expected 1 failure, got %+v", res)
	}
	resMissing, err := svc.Admin.EnsureMissingRouteKeys(context.Background(), g.ID)
	if err != nil {
		t.Fatalf("EnsureMissingRouteKeys: %v", err)
	}
	if resMissing.FailCount != 1 || resMissing.OKCount != 0 {
		t.Fatalf("expected 1 failure on missing ensure, got %+v", resMissing)
	}
	if got := atomic.LoadInt32(&postCount); got != 0 {
		t.Fatalf("upstream POST /api/token/ was called %d times, want 0", got)
	}
	after, err := routes.FindByID(route.ID)
	if err != nil {
		t.Fatal(err)
	}
	if after.SourceAPIKeyID != 0 || after.SourceAPIKeyCipher != "" {
		t.Fatalf("route must remain unbound, got %+v", after)
	}
}

// B7 测试：
// (a) NewAPI 不绑定分组路由可保存且 ensure 自动创建/复用 Group 为空、名为 uops-ch{id}-default 的密钥，不修改已有密钥；
// (b) 已有非空分组密钥不会被无分组路由复用；
// (c) Sub2API 无分组路由 SaveRoutes 与 routeKeySource 均返回明确错误。
func TestUnboundGroupRoutesNewAPIAndSub2API(t *testing.T) {
	t.Run("newapi creates and reuses empty-group default key", func(t *testing.T) {
		db := openGatewayTestDB(t)
		cipher, err := crypto.NewCipher("unbound-newapi")
		if err != nil {
			t.Fatal(err)
		}
		channels := storage.NewChannels(db)
		ch := &storage.Channel{Name: "na", Type: storage.ChannelTypeNewAPI, SiteURL: "https://na.example", Username: "u", PasswordCipher: "x"}
		if err := channels.Create(ch); err != nil {
			t.Fatal(err)
		}
		groups := storage.NewGatewayGroups(db)
		g := &storage.GatewayGroup{Name: "g", Status: storage.GatewayGroupStatusActive}
		if err := groups.Create(g); err != nil {
			t.Fatal(err)
		}
		upstream := &routeBindingUpstream{
			groups: []connector.APIKeyGroup{{Name: "vip", Ratio: 1.5}},
			secret: "sk-default-secret",
		}
		svc := NewService(groups, storage.NewGatewayKeys(db), storage.NewGatewayRoutes(db), nil, nil, channels, upstream, cipher, nil)

		saved, err := svc.Admin.SaveRoutes(g.ID, []RouteInput{{
			SourceKind:      storage.GatewayRouteSourceMonitor,
			SourceChannelID: ch.ID,
			Enabled:         true,
		}})
		if err != nil || len(saved) != 1 {
			t.Fatalf("SaveRoutes newapi unbound: saved=%+v err=%v", saved, err)
		}
		res, err := svc.Admin.EnsureRouteKeys(context.Background(), g.ID)
		if err != nil || res.OKCount != 1 || res.FailCount != 0 {
			t.Fatalf("EnsureRouteKeys create: res=%+v err=%v", res, err)
		}
		wantName := fmt.Sprintf("uops-ch%d-default", ch.ID)
		if upstream.createCalls != 1 || upstream.updateCalls != 0 {
			t.Fatalf("creates=%d updates=%d", upstream.createCalls, upstream.updateCalls)
		}
		if len(upstream.keys) != 1 || upstream.keys[0].Name != wantName || upstream.keys[0].Group != "" || upstream.keys[0].GroupID != nil {
			t.Fatalf("created key mismatch: %+v", upstream.keys)
		}
		bound, err := svc.Routes.FindByID(saved[0].ID)
		if err != nil || bound.SourceAPIKeyName != wantName || bound.SourceAPIKeyID != 800 {
			t.Fatalf("bound route mismatch: %+v %v", bound, err)
		}

		// 第二条同渠道无分组路由：复用已有 uops-ch{id}-default，不再新建或修改。
		g2 := &storage.GatewayGroup{Name: "g2", Status: storage.GatewayGroupStatusActive}
		if err := groups.Create(g2); err != nil {
			t.Fatal(err)
		}
		if _, err := svc.Admin.SaveRoutes(g2.ID, []RouteInput{{
			SourceKind:      storage.GatewayRouteSourceMonitor,
			SourceChannelID: ch.ID,
			Enabled:         true,
		}}); err != nil {
			t.Fatal(err)
		}
		res2, err := svc.Admin.EnsureRouteKeys(context.Background(), g2.ID)
		if err != nil || res2.OKCount != 1 || upstream.createCalls != 1 || upstream.updateCalls != 0 {
			t.Fatalf("reuse default key failed: res=%+v creates=%d updates=%d err=%v", res2, upstream.createCalls, upstream.updateCalls, err)
		}
	})

	t.Run("newapi unbound route rejects non-empty group key with same stable name", func(t *testing.T) {
		db := openGatewayTestDB(t)
		cipher, err := crypto.NewCipher("unbound-newapi-reject")
		if err != nil {
			t.Fatal(err)
		}
		channels := storage.NewChannels(db)
		ch := &storage.Channel{Name: "na", Type: storage.ChannelTypeNewAPI, SiteURL: "https://na.example", Username: "u", PasswordCipher: "x"}
		if err := channels.Create(ch); err != nil {
			t.Fatal(err)
		}
		groups := storage.NewGatewayGroups(db)
		g := &storage.GatewayGroup{Name: "g", Status: storage.GatewayGroupStatusActive}
		if err := groups.Create(g); err != nil {
			t.Fatal(err)
		}
		wantName := fmt.Sprintf("uops-ch%d-default", ch.ID)
		upstream := &routeBindingUpstream{
			keys: []connector.APIKey{{
				ID:          51,
				Name:        wantName,
				Group:       "vip",
				Status:      "active",
				ExpiredTime: -1,
			}},
			secret: "sk-vip-secret",
		}
		svc := NewService(groups, storage.NewGatewayKeys(db), storage.NewGatewayRoutes(db), nil, nil, channels, upstream, cipher, nil)
		saved, err := svc.Admin.SaveRoutes(g.ID, []RouteInput{{
			SourceKind:      storage.GatewayRouteSourceMonitor,
			SourceChannelID: ch.ID,
			Enabled:         true,
		}})
		if err != nil {
			t.Fatal(err)
		}
		res, err := svc.Admin.EnsureRouteKeys(context.Background(), g.ID)
		if err != nil || res.FailCount != 1 || res.OKCount != 0 || upstream.createCalls != 0 || upstream.updateCalls != 0 || upstream.revealCalls != 0 {
			t.Fatalf("non-empty group key must not be reused: res=%+v err=%v creates=%d updates=%d reveals=%d", res, err, upstream.createCalls, upstream.updateCalls, upstream.revealCalls)
		}
		after, _ := svc.Routes.FindByID(saved[0].ID)
		if after.SourceAPIKeyID != 0 {
			t.Fatalf("route must remain unbound: %+v", after)
		}
	})

	t.Run("sub2api unbound route rejected on save and ensure", func(t *testing.T) {
		db := openGatewayTestDB(t)
		cipher, err := crypto.NewCipher("unbound-sub2api")
		if err != nil {
			t.Fatal(err)
		}
		channels := storage.NewChannels(db)
		ch := &storage.Channel{Name: "s2", Type: storage.ChannelTypeSub2API, SiteURL: "https://s2.example", Username: "u", PasswordCipher: "x"}
		if err := channels.Create(ch); err != nil {
			t.Fatal(err)
		}
		groups := storage.NewGatewayGroups(db)
		g := &storage.GatewayGroup{Name: "g", Status: storage.GatewayGroupStatusActive}
		if err := groups.Create(g); err != nil {
			t.Fatal(err)
		}
		upstream := &routeBindingUpstream{secret: "sk-sub2"}
		svc := NewService(groups, storage.NewGatewayKeys(db), storage.NewGatewayRoutes(db), nil, nil, channels, upstream, cipher, nil)

		if _, err := svc.Admin.SaveRoutes(g.ID, []RouteInput{{
			SourceKind:      storage.GatewayRouteSourceMonitor,
			SourceChannelID: ch.ID,
			Enabled:         true,
		}}); err == nil || !strings.Contains(err.Error(), "源分组") {
			t.Fatalf("expected SaveRoutes error for sub2api without source group, got %v", err)
		}

		// 历史库内若已存在无分组的 Sub2API 路由，routeKeySource / EnsureRouteKeys 也必须拒绝。
		legacy := &storage.GatewayRoute{
			GatewayGroupID:  g.ID,
			SourceKind:      storage.GatewayRouteSourceMonitor,
			SourceChannelID: ch.ID,
			Enabled:         true,
		}
		if err := db.Create(legacy).Error; err != nil {
			t.Fatal(err)
		}
		_, _, srcErr := svc.Admin.routeKeySource(context.Background(), legacy)
		var bindingErr *RouteKeyBindingError
		if !errors.As(srcErr, &bindingErr) || bindingErr.Code != "invalid_source_group" {
			t.Fatalf("expected invalid_source_group error, got %v", srcErr)
		}
		res, err := svc.Admin.EnsureRouteKeys(context.Background(), g.ID)
		if err != nil || res.FailCount != 1 || upstream.createCalls != 0 || upstream.updateCalls != 0 {
			t.Fatalf("sub2api unbound ensure should fail safely: res=%+v err=%v", res, err)
		}
	})
}

func TestClearRouteKeyBindingsForChannelInvalidatesCacheAndPreventsOldKeyLeak(t *testing.T) {
	var leakedOldKey atomic.Bool
	newSite := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.Header.Get("Authorization"), "sk-old-site-secret") {
			leakedOldKey.Store(true)
		}
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer newSite.Close()

	fixture := newBindingTestFixture(t, storage.ChannelTypeNewAPI)
	oldCipher, err := fixture.service.Cipher.Encrypt("sk-old-site-secret")
	if err != nil {
		t.Fatal(err)
	}
	if err := fixture.db.Model(&storage.GatewayRoute{}).Where("id = ?", fixture.route.ID).Updates(map[string]any{
		"source_api_key_id":     41,
		"source_api_key_name":   "old-key",
		"source_api_key_cipher": oldCipher,
	}).Error; err != nil {
		t.Fatal(err)
	}

	// 预热渠道缓存与源分组缓存，验证旧 SiteURL 已进入缓存。
	cachedBefore, err := fixture.service.cachedChannel(fixture.channel.ID)
	if err != nil || cachedBefore.SiteURL != "https://upstream.example" {
		t.Fatalf("cached before = %+v err=%v", cachedBefore, err)
	}
	fixture.service.storeChannelGroupsCache(fixture.channel.ID, []connector.APIKeyGroup{{Name: "source", Ratio: 1}})
	fixture.service.modelsCache[fixture.group.ID] = modelsCacheEntry{body: []byte("stale")}

	// 原地修改渠道 SiteURL 并调用 ClearRouteKeyBindingsForChannel。
	if err := fixture.db.Model(&storage.Channel{}).Where("id = ?", fixture.channel.ID).Update("site_url", newSite.URL).Error; err != nil {
		t.Fatal(err)
	}
	if err := fixture.service.ClearRouteKeyBindingsForChannel(fixture.channel.ID); err != nil {
		t.Fatalf("ClearRouteKeyBindingsForChannel: %v", err)
	}

	// 1. 路由绑定必须被清空。
	clearedRoute, err := fixture.service.Routes.FindByID(fixture.route.ID)
	if err != nil {
		t.Fatal(err)
	}
	if clearedRoute.SourceAPIKeyID != 0 || clearedRoute.SourceAPIKeyName != "" || clearedRoute.SourceAPIKeyCipher != "" {
		t.Fatalf("route key was not cleared: %+v", clearedRoute)
	}

	// 2. 网关渠道缓存必须立即返回新 SiteURL，不滞后 30s。
	cachedAfter, err := fixture.service.cachedChannel(fixture.channel.ID)
	if err != nil || cachedAfter.SiteURL != newSite.URL {
		t.Fatalf("cached channel did not refresh: got %+v err=%v, want %s", cachedAfter, err, newSite.URL)
	}
	if _, exists := fixture.service.modelsCache[fixture.group.ID]; exists {
		t.Fatal("models cache was not invalidated")
	}

	// 3. resolveUpstreamTarget 必须拒绝无密钥路由，重绑后立即指向新 SiteURL。
	if _, err := fixture.service.resolveUpstreamTarget(clearedRoute); err == nil {
		t.Fatal("resolveUpstreamTarget must fail after binding cleared")
	}

	// 4. FetchRouteModels 不得复用旧密钥发给新站点。
	fixture.upstream.keys = nil
	fixture.upstream.groupsError = errors.New("stop after binding check")
	_, _ = fixture.service.Admin.FetchRouteModels(context.Background(), fixture.group.ID, RouteInput{
		ID:              clearedRoute.ID,
		SourceKind:      storage.GatewayRouteSourceMonitor,
		SourceChannelID: fixture.channel.ID,
		SourceGroupName: clearedRoute.SourceGroupName,
	})
	if leakedOldKey.Load() {
		t.Fatal("FetchRouteModels sent old key to new SiteURL")
	}
}

func TestBindRouteKeyAtEnforcesExpectedUpdatedAt(t *testing.T) {
	fixture := newBindingTestFixture(t, storage.ChannelTypeSub2API)

	// 过期的 expectedUpdatedAt 必须返回 ErrGatewayRouteChanged，且不访问上游。
	stale := fixture.route.UpdatedAt.Add(-time.Second)
	if _, err := fixture.service.Admin.BindRouteKeyAt(context.Background(), fixture.group.ID, fixture.route.ID, BindRouteKeyInput{SourceAPIKeyID: 41}, stale); !errors.Is(err, storage.ErrGatewayRouteChanged) {
		t.Fatalf("want ErrGatewayRouteChanged for stale timestamp, got %v", err)
	}
	if fixture.upstream.listCalls != 0 || fixture.upstream.revealCalls != 0 {
		t.Fatal("stale BindRouteKeyAt contacted upstream")
	}

	// 匹配的 expectedUpdatedAt 必须成功绑定。
	bound, err := fixture.service.Admin.BindRouteKeyAt(context.Background(), fixture.group.ID, fixture.route.ID, BindRouteKeyInput{SourceAPIKeyID: 41}, fixture.route.UpdatedAt)
	if err != nil || bound.SourceAPIKeyID != 41 {
		t.Fatalf("matching BindRouteKeyAt failed: route=%+v err=%v", bound, err)
	}

	// 绑定后旧的 UpdatedAt 已过期，再次使用旧时间戳应返回 ErrGatewayRouteChanged。
	if _, err := fixture.service.Admin.BindRouteKeyAt(context.Background(), fixture.group.ID, fixture.route.ID, BindRouteKeyInput{SourceAPIKeyID: 41}, fixture.route.UpdatedAt); !errors.Is(err, storage.ErrGatewayRouteChanged) {
		t.Fatalf("want ErrGatewayRouteChanged after update, got %v", err)
	}
}

func TestEnsureRouteKeysRealNewAPIMalformedItemFieldsDoesNotCreateKey(t *testing.T) {
	cases := []struct {
		name string
		item string
	}{
		{name: "missing group field", item: `{"id":1,"name":"uops-ch1-sgn-vip","status":1,"expired_time":-1}`},
		{name: "null group field", item: `{"id":1,"name":"uops-ch1-sgn-vip","group":null,"status":1,"expired_time":-1}`},
		{name: "missing name field", item: `{"id":1,"group":"vip","status":1,"expired_time":-1}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var postCount int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/user/self":
					_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"id":1,"username":"u"}}`))
				case "/api/user/self/groups":
					_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"vip":{"ratio":1.2,"desc":"VIP"}}}`))
				case "/api/token/":
					if r.Method == http.MethodPost {
						atomic.AddInt32(&postCount, 1)
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
					_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"items":[` + tc.item + `],"total":1,"page":1,"page_size":100,"pages":1}}`))
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer srv.Close()

			db := openGatewayTestDB(t)
			cipher, err := crypto.NewCipher("real-newapi-malformed-item-test")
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
			encCred, err := cipher.Encrypt(`{"access_token":"pat-tok","user_id":"1"}`)
			if err != nil {
				t.Fatal(err)
			}
			ch := &storage.Channel{
				Name:           "real-newapi-item",
				Type:           storage.ChannelTypeNewAPI,
				SiteURL:        srv.URL,
				Username:       "u",
				PasswordCipher: encCred,
				CredentialMode: storage.CredentialModeToken,
			}
			if err := channels.Create(ch); err != nil {
				t.Fatal(err)
			}
			groups := storage.NewGatewayGroups(db)
			g := &storage.GatewayGroup{Name: "g", Status: storage.GatewayGroupStatusActive}
			if err := groups.Create(g); err != nil {
				t.Fatal(err)
			}
			routes := storage.NewGatewayRoutes(db)
			route := &storage.GatewayRoute{
				GatewayGroupID:  g.ID,
				SourceKind:      storage.GatewayRouteSourceMonitor,
				SourceChannelID: ch.ID,
				SourceGroupName: "vip",
				Enabled:         true,
			}
			if err := db.Create(route).Error; err != nil {
				t.Fatal(err)
			}

			svc := NewService(groups, storage.NewGatewayKeys(db), routes, nil, nil, channels, chSvc, cipher, nil)
			res, err := svc.Admin.EnsureRouteKeys(context.Background(), g.ID)
			if err != nil {
				t.Fatalf("EnsureRouteKeys: %v", err)
			}
			if res.FailCount != 1 || res.OKCount != 0 {
				t.Fatalf("expected 1 failure, got %+v", res)
			}
			if got := atomic.LoadInt32(&postCount); got != 0 {
				t.Fatalf("upstream POST /api/token/ was called %d times, want 0", got)
			}
			after, err := routes.FindByID(route.ID)
			if err != nil {
				t.Fatal(err)
			}
			if after.SourceAPIKeyID != 0 || after.SourceAPIKeyCipher != "" {
				t.Fatalf("route must remain unbound, got %+v", after)
			}
		})
	}
}

func TestRouteSourceSiteURLSnapshotBlocksStaleKeyOnSiteChange(t *testing.T) {
	var leakedOldKey atomic.Bool
	newSite := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.Header.Get("Authorization"), "sk-selected-secret") {
			leakedOldKey.Store(true)
		}
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer newSite.Close()

	fixture := newBindingTestFixture(t, storage.ChannelTypeNewAPI)
	bound, err := fixture.service.Admin.BindRouteKey(context.Background(), fixture.group.ID, fixture.route.ID, BindRouteKeyInput{SourceAPIKeyID: 41})
	if err != nil {
		t.Fatalf("BindRouteKey: %v", err)
	}
	if bound.SourceSiteURL != "https://upstream.example" {
		t.Fatalf("SourceSiteURL = %q, want https://upstream.example", bound.SourceSiteURL)
	}

	// 1. 站点匹配（忽略尾部斜杠）时 resolveUpstreamTarget 正常放行。
	target, err := fixture.service.resolveUpstreamTarget(bound)
	if err != nil || target.APIKey != "sk-selected-secret" || target.BaseURL != "https://upstream.example" {
		t.Fatalf("matching site resolveUpstreamTarget = %+v err=%v", target, err)
	}

	// 2. 历史兼容：SourceSiteURL 为空时 resolveUpstreamTarget 允许通过。
	legacyRoute := *bound
	legacyRoute.SourceSiteURL = ""
	if legacyTarget, legacyErr := fixture.service.resolveUpstreamTarget(&legacyRoute); legacyErr != nil || legacyTarget.APIKey != "sk-selected-secret" {
		t.Fatalf("legacy empty SourceSiteURL should be allowed: target=%+v err=%v", legacyTarget, legacyErr)
	}

	// 3. 绕过 API 直接更新数据库中的渠道 SiteURL，模拟并发读取旧路由快照 + 新站点。
	if err := fixture.db.Model(&storage.Channel{}).Where("id = ?", fixture.channel.ID).Update("site_url", newSite.URL).Error; err != nil {
		t.Fatal(err)
	}
	fixture.service.Admin.InvalidateChannelCache(fixture.channel.ID)

	if _, err := fixture.service.resolveUpstreamTarget(bound); err == nil {
		t.Fatal("resolveUpstreamTarget must reject stale SourceSiteURL after channel SiteURL changed")
	}

	// 4. FetchRouteModels 不得复用旧站点绑定密钥发往新站。
	fixture.upstream.groupsError = errors.New("stop before upstream fetch")
	_, _ = fixture.service.Admin.FetchRouteModels(context.Background(), fixture.group.ID, RouteInput{
		ID:              bound.ID,
		SourceKind:      storage.GatewayRouteSourceMonitor,
		SourceChannelID: fixture.channel.ID,
		SourceGroupName: bound.SourceGroupName,
	})
	if leakedOldKey.Load() {
		t.Fatal("FetchRouteModels reused stale site binding and leaked old key to new SiteURL")
	}

	// 5. 幂等绑定分支若检测到绑定记录的 SourceSiteURL 与当前渠道 SiteURL 不一致，返回 ErrGatewayRouteChanged。
	fixture.upstream.groupsError = nil
	if _, err := fixture.service.Admin.BindRouteKey(context.Background(), fixture.group.ID, bound.ID, BindRouteKeyInput{SourceAPIKeyID: 41}); !errors.Is(err, storage.ErrGatewayRouteChanged) {
		t.Fatalf("idempotent bind with mismatched SourceSiteURL = %v, want ErrGatewayRouteChanged", err)
	}
}
