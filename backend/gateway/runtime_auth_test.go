package gateway

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

func TestRequestAPIKey(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cases := []struct {
		name    string
		url     string
		headers map[string]string
		want    string
	}{
		{"bearer", "/v1/chat/completions", map[string]string{"Authorization": "Bearer sk-a"}, "sk-a"},
		{"bearer case-insensitive", "/v1/chat/completions", map[string]string{"Authorization": "bearer  sk-a "}, "sk-a"},
		{"x-api-key", "/v1/messages", map[string]string{"x-api-key": "sk-b"}, "sk-b"},
		{"x-goog-api-key", "/v1beta/models/gemini:generateContent", map[string]string{"x-goog-api-key": "sk-c"}, "sk-c"},
		{"gemini query key", "/v1beta/models/gemini:generateContent?key=sk-d", nil, "sk-d"},
		{"antigravity gemini query key", "/antigravity/v1beta/models/gemini:generateContent?key=sk-e", nil, "sk-e"},
		{"header wins over query", "/v1beta/models?key=sk-d", map[string]string{"x-goog-api-key": "sk-c"}, "sk-c"},
		{"query ignored outside v1beta", "/v1/chat/completions?key=sk-d", nil, ""},
		{"non-bearer authorization falls through", "/v1/messages", map[string]string{"Authorization": "Basic abc", "x-api-key": "sk-b"}, "sk-b"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, tc.url, nil)
			for k, v := range tc.headers {
				c.Request.Header.Set(k, v)
			}
			if got := requestAPIKey(c); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestAuthenticateInternalGatewayKey(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db, err := storage.Open(storage.DBConfig{
		Driver: storage.DBDriverSQLite,
		Path:   filepath.Join(t.TempDir(), "auth-test.db"),
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("db handle: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })

	cipher, err := crypto.NewCipher("auth-test-secret")
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	groups := storage.NewGatewayGroups(db)
	keys := storage.NewGatewayKeys(db)
	svc := NewService(
		groups,
		keys,
		storage.NewGatewayRoutes(db),
		storage.NewGatewayUsageLogs(db),
		storage.NewModelPriceOverrides(db),
		storage.NewChannels(db),
		nil,
		cipher,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)

	group := &storage.GatewayGroup{Name: "g-auth", Status: storage.GatewayGroupStatusActive}
	if err := groups.Create(group); err != nil {
		t.Fatalf("create group: %v", err)
	}
	rawKey := "sk-internal-auth-test"
	keyCipher, _ := cipher.Encrypt(rawKey)
	key := &storage.GatewayKey{
		GroupID:         group.ID,
		Name:            "k-auth",
		KeyHash:         HashAPIKey(rawKey),
		KeyPrefix:       "sk-int",
		KeyCipher:       keyCipher,
		Status:          storage.GatewayKeyStatusActive,
		Quota:           10,
		QuotaUsed:       2,
		IPWhitelistJSON: `["203.0.113.10"]`,
	}
	if err := keys.Create(key); err != nil {
		t.Fatalf("create key: %v", err)
	}

	makeCtx := func(ctx context.Context, rawAuth string) *gin.Context {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil).WithContext(ctx)
		req.RemoteAddr = "127.0.0.1:12345"
		if rawAuth != "" {
			req.Header.Set("Authorization", "Bearer "+rawAuth)
		}
		c.Request = req
		return c
	}

	// 外部请求：命中 IP 白名单限制
	if _, err := svc.Runtime.Authenticate(makeCtx(context.Background(), rawKey)); err == nil {
		t.Fatal("external auth should fail IP whitelist")
	}

	// 进程内鉴权：跳过 IP 白名单，且不需要明文密钥
	auth, err := svc.Runtime.Authenticate(makeCtx(WithInternalGatewayKey(context.Background(), key.ID), ""))
	if err != nil {
		t.Fatalf("internal auth failed: %v", err)
	}
	if auth.Key.ID != key.ID || auth.Group.ID != group.ID {
		t.Fatalf("unexpected auth result: %+v", auth)
	}

	// 进程内鉴权：不存在的密钥
	if _, err := svc.Runtime.Authenticate(makeCtx(WithInternalGatewayKey(context.Background(), 99999), "")); err == nil {
		t.Fatal("unknown internal key should fail")
	}

	// 进程内鉴权：计入未落库 pendingKeyQuota 触发额度上限
	wb := newWriteBehind(svc.Usage, svc.Keys, svc.Log)
	wb.addQuota(key.ID, 8)
	svc.writer.Store(wb)
	if _, err := svc.Runtime.Authenticate(makeCtx(WithInternalGatewayKey(context.Background(), key.ID), "")); err == nil || err.Error() != "api key quota exceeded" {
		t.Fatalf("expected quota exceeded with pending quota, got: %v", err)
	}
	svc.writer.Store(nil)

	// 进程内鉴权：停用的密钥（直查 DB 立即生效）
	if err := db.Model(&storage.GatewayKey{}).Where("id = ?", key.ID).Update("status", storage.GatewayKeyStatusDisabled).Error; err != nil {
		t.Fatalf("disable key: %v", err)
	}
	if _, err := svc.Runtime.Authenticate(makeCtx(WithInternalGatewayKey(context.Background(), key.ID), "")); err == nil || err.Error() != "api key disabled" {
		t.Fatalf("expected api key disabled, got: %v", err)
	}

	// 恢复密钥，停用分组
	if err := db.Model(&storage.GatewayKey{}).Where("id = ?", key.ID).Update("status", storage.GatewayKeyStatusActive).Error; err != nil {
		t.Fatalf("enable key: %v", err)
	}
	group.Status = storage.GatewayGroupStatusDisabled
	if err := groups.Update(group); err != nil {
		t.Fatalf("disable group: %v", err)
	}
	if _, err := svc.Runtime.Authenticate(makeCtx(WithInternalGatewayKey(context.Background(), key.ID), "")); err == nil || err.Error() != "gateway group disabled" {
		t.Fatalf("expected gateway group disabled, got: %v", err)
	}
}
