package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/auth"
	"github.com/bejix/upstream-ops/backend/channel"
	"github.com/bejix/upstream-ops/backend/config"
	_ "github.com/bejix/upstream-ops/backend/connector/newapi"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/runtimeconfig"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

func TestChannelUpstreamCatalogRedactsErrorsAndSerializesArrays(t *testing.T) {
	gin.SetMode(gin.TestMode)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/user/self":
			_, _ = w.Write([]byte(`{"success":true,"data":{"id":1,"username":"u"}}`))
		case "/api/pricing":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"boom-secret-upstream-token"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	db := openTestDB(t)
	cipher, err := crypto.NewCipher("catalog-api-test-secret")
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
	encCred, err := cipher.Encrypt(`{"access_token":"secret-pat","user_id":"1"}`)
	if err != nil {
		t.Fatal(err)
	}
	ch := &storage.Channel{
		Name:           "cat-api",
		Type:           storage.ChannelTypeNewAPI,
		SiteURL:        srv.URL,
		Username:       "u",
		PasswordCipher: encCred,
		CredentialMode: storage.CredentialModeToken,
	}
	if err := channels.Create(ch); err != nil {
		t.Fatal(err)
	}

	authSvc, err := auth.New("admin", "pass", "jwt-secret", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	token, _, err := authSvc.Login("admin", "pass")
	if err != nil {
		t.Fatal(err)
	}
	rt := runtimeconfig.New("", "", nil, nil, nil, nil, authSvc, nil, config.ProxyConfig{}, config.UpstreamConfig{}, config.GatewayConfig{}, nil)
	router := gin.New()
	Register(router, &Deps{DB: db, Channels: channels, ChannelSvc: chSvc, Runtime: rt})

	req := httptest.NewRequest(http.MethodGet, "/api/channels/1/upstream-catalog?fresh=1", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	rawBody := rec.Body.String()
	for _, leak := range []string{"boom", "secret-upstream-token", "secret-pat", srv.URL} {
		if strings.Contains(rawBody, leak) {
			t.Fatalf("API catalog response leaked %q: %s", leak, rawBody)
		}
	}

	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if errMsg, _ := resp["error"].(string); errMsg == "" {
		t.Fatalf("expected non-empty safe error field: %s", rawBody)
	}
	data, ok := resp["data"].(map[string]any)
	if !ok {
		t.Fatalf("expected data object: %s", rawBody)
	}
	for _, field := range []string{"groups", "models"} {
		if _, isArr := data[field].([]any); !isArr {
			t.Fatalf("data.%s = %#v (%T), want JSON array []", field, data[field], data[field])
		}
	}
}

func TestChannelUpstreamCatalogAuthFailureDoesNotLeakViaChannelsAPI(t *testing.T) {
	gin.SetMode(gin.TestMode)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"secret-upstream-body-leak"}`))
	}))
	defer srv.Close()

	db := openTestDB(t)
	cipher, err := crypto.NewCipher("catalog-api-auth-leak-test")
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
	encCred, err := cipher.Encrypt(`{"access_token":"secret-pat","user_id":"1"}`)
	if err != nil {
		t.Fatal(err)
	}
	ch := &storage.Channel{
		Name:           "cat-auth-fail",
		Type:           storage.ChannelTypeNewAPI,
		SiteURL:        srv.URL,
		Username:       "u",
		PasswordCipher: encCred,
		CredentialMode: storage.CredentialModeToken,
	}
	if err := channels.Create(ch); err != nil {
		t.Fatal(err)
	}

	authSvc, err := auth.New("admin", "pass", "jwt-secret", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	token, _, err := authSvc.Login("admin", "pass")
	if err != nil {
		t.Fatal(err)
	}
	rt := runtimeconfig.New("", "", nil, nil, nil, nil, authSvc, nil, config.ProxyConfig{}, config.UpstreamConfig{}, config.GatewayConfig{}, nil)
	router := gin.New()
	Register(router, &Deps{DB: db, Channels: channels, ChannelSvc: chSvc, Runtime: rt})

	// 1. 触发上游目录鉴权失败。
	catReq := httptest.NewRequest(http.MethodGet, "/api/channels/1/upstream-catalog?fresh=1", nil)
	catReq.Header.Set("Authorization", "Bearer "+token)
	catRec := httptest.NewRecorder()
	router.ServeHTTP(catRec, catReq)
	if catRec.Code != http.StatusOK {
		t.Fatalf("catalog status = %d, body = %s", catRec.Code, catRec.Body.String())
	}
	if strings.Contains(catRec.Body.String(), "secret-upstream-body-leak") {
		t.Fatalf("catalog response leaked raw upstream body: %s", catRec.Body.String())
	}

	// 2. 渠道列表与详情 API 也不得通过 last_error 泄露原始上游错误体。
	for _, path := range []string{"/api/channels", "/api/channels/1"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d, body = %s", path, rec.Code, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), "secret-upstream-body-leak") {
			t.Fatalf("GET %s leaked raw upstream error via last_error: %s", path, rec.Body.String())
		}
	}
}
