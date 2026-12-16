package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

func TestFetchGeminiUpstreamModels_PaginationFilterAuthAndSharedClient(t *testing.T) {
	var pages atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1beta/models" {
			http.NotFound(w, r)
			return
		}
		if got := r.Header.Get("x-goog-api-key"); got != "gem-secret" {
			http.Error(w, "bad key", http.StatusUnauthorized)
			return
		}
		if got := r.Header.Get("Authorization"); got != "" {
			http.Error(w, "unexpected Authorization header", http.StatusBadRequest)
			return
		}
		if got := r.Header.Get("Accept"); got != "application/json" {
			http.Error(w, "missing Accept", http.StatusBadRequest)
			return
		}
		if got := r.Header.Get("User-Agent"); got != "Custom-Gemini-UA/1.0" {
			http.Error(w, "unexpected UA: "+got, http.StatusBadRequest)
			return
		}
		if got := r.URL.Query().Get("pageSize"); got != "1000" {
			http.Error(w, "unexpected pageSize: "+got, http.StatusBadRequest)
			return
		}
		pages.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("pageToken") {
		case "":
			_, _ = w.Write([]byte(`{
				"models": [
					{"name":"models/gemini-2.5-pro","supportedGenerationMethods":["generateContent","countTokens"]},
					{"name":"models/text-embedding-004","supportedGenerationMethods":["embedContent"]},
					{"name":"models/gemini-2.5-flash","supportedGenerationMethods":["streamGenerateContent"]}
				],
				"nextPageToken": "page-2"
			}`))
		case "page-2":
			_, _ = w.Write([]byte(`{
				"models": [
					{"name":"models/gemini-2.5-flash-lite"},
					{"name":"gemini-bare","supportedGenerationMethods":[]},
					{"name":"models/tuned-only","supportedGenerationMethods":["createTunedModel"]}
				]
			}`))
		default:
			http.Error(w, "unexpected pageToken", http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	svc := NewService(nil, nil, nil, nil, nil, nil, nil, nil, nil)
	ch := &storage.Channel{SiteURL: srv.URL}
	wantTimeout := svc.gatewayRuntime().ForwardTimeout()
	sharedBefore := svc.httpClientForChannel(ch)

	models, err := svc.fetchGeminiUpstreamModels(context.Background(), ch, "gem-secret", "Custom-Gemini-UA/1.0")
	if err != nil {
		t.Fatalf("fetchGeminiUpstreamModels: %v", err)
	}
	want := []string{"gemini-2.5-pro", "gemini-2.5-flash", "gemini-2.5-flash-lite", "gemini-bare"}
	if !reflect.DeepEqual(models, want) {
		t.Fatalf("models = %v, want %v", models, want)
	}
	if pages.Load() != 2 {
		t.Fatalf("pages fetched = %d, want 2", pages.Load())
	}
	sharedAfter := svc.httpClientForChannel(ch)
	if sharedAfter != sharedBefore || sharedAfter.Timeout != wantTimeout {
		t.Fatalf("shared client mutated: timeout=%s want=%s", sharedAfter.Timeout, wantTimeout)
	}

	// 上游返回错误时透传状态码错误
	if _, err := svc.fetchGeminiUpstreamModels(context.Background(), ch, "wrong-key", "Custom-Gemini-UA/1.0"); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("expected 401 error, got %v", err)
	}
}

func TestFetchUpstreamModelsForProtocol_AdminAndPublicDiscovery(t *testing.T) {
	gin.SetMode(gin.TestMode)

	var geminiHits, openaiHits atomic.Int32
	geminiUp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1beta/models":
			geminiHits.Add(1)
			if r.Header.Get("x-goog-api-key") != "sk-gem-up" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"models":[{"name":"models/gemini-2.5-pro","supportedGenerationMethods":["generateContent"]},{"name":"models/gemini-embed","supportedGenerationMethods":["embedContent"]}]}`))
		case "/v1/models":
			openaiHits.Add(1)
			http.Error(w, "should not call openai /v1/models for gemini provider", http.StatusBadRequest)
		default:
			http.NotFound(w, r)
		}
	}))
	defer geminiUp.Close()

	openaiUp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" {
			http.NotFound(w, r)
			return
		}
		openaiHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"object":"list","data":[{"id":"gpt-4o"}]}`))
	}))
	defer openaiUp.Close()

	db := openGatewayTestDB(t)
	groupsRepo := storage.NewGatewayGroups(db)
	keysRepo := storage.NewGatewayKeys(db)
	routesRepo := storage.NewGatewayRoutes(db)
	providersRepo := storage.NewGatewayProviders(db)
	channelsRepo := storage.NewChannels(db)
	cipher, err := crypto.NewCipher("test-secret-gemini-discovery")
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}

	g := &storage.GatewayGroup{
		Name:              "gem-discovery",
		Status:            storage.GatewayGroupStatusActive,
		ModelsMode:        storage.GatewayModelsModeAuto,
		RateSortDirection: "asc",
	}
	if err := groupsRepo.Create(g); err != nil {
		t.Fatal(err)
	}

	gemCipher, _ := cipher.Encrypt("sk-gem-up")
	oaiCipher, _ := cipher.Encrypt("sk-oai-up")
	gemProv := &storage.GatewayProvider{
		Name:             "google-direct",
		BaseURL:          geminiUp.URL,
		APIKeyCipher:     gemCipher,
		APIKeyHint:       "sk-g…up",
		UpstreamProtocol: storage.GatewayUpstreamProtocolGemini,
		Enabled:          true,
	}
	if err := providersRepo.Create(gemProv); err != nil {
		t.Fatal(err)
	}
	oaiProv := &storage.GatewayProvider{
		Name:             "openai-direct",
		BaseURL:          openaiUp.URL,
		APIKeyCipher:     oaiCipher,
		APIKeyHint:       "sk-o…up",
		UpstreamProtocol: storage.GatewayUpstreamProtocolAuto,
		Enabled:          true,
	}
	if err := providersRepo.Create(oaiProv); err != nil {
		t.Fatal(err)
	}
	// 监控渠道显式声明 gemini 协议时也走 /v1beta/models
	gemCh := &storage.Channel{
		Name:    "gem-monitor",
		Type:    storage.ChannelTypeNewAPI,
		SiteURL: geminiUp.URL,
	}
	if err := channelsRepo.Create(gemCh); err != nil {
		t.Fatal(err)
	}

	if err := routesRepo.SaveForGroup(g.ID, []storage.GatewayRoute{
		{
			GatewayGroupID:    g.ID,
			Position:          0,
			SourceKind:        storage.GatewayRouteSourceProvider,
			GatewayProviderID: gemProv.ID,
			UpstreamProtocol:  storage.GatewayUpstreamProtocolAuto, // 继承 provider 的 gemini
			Weight:            10,
			Enabled:           true,
			RateConvertMode:   "custom",
			RateConvertValue:  1,
		},
		{
			GatewayGroupID:    g.ID,
			Position:          1,
			SourceKind:        storage.GatewayRouteSourceProvider,
			GatewayProviderID: oaiProv.ID,
			UpstreamProtocol:  storage.GatewayUpstreamProtocolAuto, // 保持 OpenAI /v1/models
			Weight:            5,
			Enabled:           true,
			RateConvertMode:   "custom",
			RateConvertValue:  1,
		},
		{
			GatewayGroupID:   g.ID,
			Position:         2,
			SourceKind:       storage.GatewayRouteSourceMonitor,
			SourceChannelID:  gemCh.ID,
			UpstreamProtocol: storage.GatewayUpstreamProtocolGemini,
			Weight:           1,
			Enabled:          true,
			RateConvertMode:  "custom",
			RateConvertValue: 1,
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&storage.GatewayRoute{}).
		Where("gateway_group_id = ? AND source_channel_id = ?", g.ID, gemCh.ID).
		Updates(map[string]any{
			"source_api_key_cipher": gemCipher,
			"source_site_url":       geminiUp.URL,
		}).Error; err != nil {
		t.Fatal(err)
	}

	svc := NewService(groupsRepo, keysRepo, routesRepo, nil, nil, channelsRepo, nil, cipher, nil)
	svc.SetProviders(providersRepo)

	// 1. 管理端 SyncGroupModels：gemini provider & monitor 走 /v1beta/models，auto provider 走 /v1/models
	syncRes, err := svc.Admin.SyncGroupModels(context.Background(), g.ID, SyncGroupModelsInput{})
	if err != nil {
		t.Fatalf("SyncGroupModels: %v", err)
	}
	if syncRes.OKCount != 3 || syncRes.FailCount != 0 {
		t.Fatalf("sync result = %+v", syncRes)
	}
	if geminiHits.Load() != 2 || openaiHits.Load() != 1 {
		t.Fatalf("hits gemini=%d openai=%d, want 2 and 1", geminiHits.Load(), openaiHits.Load())
	}

	// 2. 管理端 FetchRouteModels（直连 provider 继承 gemini，草稿监控路由显式 gemini）
	gotProv, err := svc.Admin.FetchRouteModels(context.Background(), g.ID, RouteInput{
		SourceKind:        storage.GatewayRouteSourceProvider,
		GatewayProviderID: gemProv.ID,
	})
	if err != nil || !reflect.DeepEqual(gotProv, []string{"gemini-2.5-pro"}) {
		t.Fatalf("FetchRouteModels(provider) = %v err=%v", gotProv, err)
	}
	savedRoutes, _ := routesRepo.ListByGroupID(g.ID)
	var monRouteID uint
	for _, r := range savedRoutes {
		if r.SourceKind == storage.GatewayRouteSourceMonitor {
			monRouteID = r.ID
		}
	}
	// 已保存监控路由即便调用方未传 upstream_protocol，也能沿用已落库协议走 /v1beta/models
	gotMon, err := svc.Admin.FetchRouteModels(context.Background(), g.ID, RouteInput{
		ID:              monRouteID,
		SourceKind:      storage.GatewayRouteSourceMonitor,
		SourceChannelID: gemCh.ID,
	})
	if err != nil || !reflect.DeepEqual(gotMon, []string{"gemini-2.5-pro"}) {
		t.Fatalf("FetchRouteModels(monitor saved) = %v err=%v", gotMon, err)
	}

	// 3. 数据面 /v1beta/models（auto 聚合）发现并合并两边的模型
	clientKey := "sk-gem-public-discovery"
	keyCipher, _ := cipher.Encrypt(clientKey)
	if err := keysRepo.Create(&storage.GatewayKey{
		GroupID:   g.ID,
		Name:      "client",
		KeyHash:   HashAPIKey(clientKey),
		KeyPrefix: KeyPrefix(clientKey),
		KeyCipher: keyCipher,
		Status:    storage.GatewayKeyStatusActive,
	}); err != nil {
		t.Fatal(err)
	}

	r := gin.New()
	RegisterPublic(r, svc)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1beta/models", nil)
	req.Header.Set("x-goog-api-key", clientKey)
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1beta/models status=%d body=%s", rec.Code, rec.Body.String())
	}
	var listResp struct {
		Models []struct {
			Name        string `json:"name"`
			BaseModelID string `json:"baseModelId"`
		} `json:"models"`
		NextPageToken string `json:"nextPageToken"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatal(err)
	}
	if listResp.NextPageToken != "" {
		t.Fatalf("unexpected nextPageToken without pageSize: %q", listResp.NextPageToken)
	}
	gotIDs := map[string]bool{}
	for _, m := range listResp.Models {
		gotIDs[m.BaseModelID] = true
	}
	if !gotIDs["gemini-2.5-pro"] || !gotIDs["gpt-4o"] || gotIDs["gemini-embed"] {
		t.Fatalf("unexpected public models = %+v", listResp.Models)
	}
}

func TestHandleGeminiModels_PaginationAndSingleLookup(t *testing.T) {
	gin.SetMode(gin.TestMode)

	db := openGatewayTestDB(t)
	groupsRepo := storage.NewGatewayGroups(db)
	keysRepo := storage.NewGatewayKeys(db)
	routesRepo := storage.NewGatewayRoutes(db)
	cipher, err := crypto.NewCipher("test-secret-gemini-pagination")
	if err != nil {
		t.Fatal(err)
	}

	modelsJSON, _ := json.Marshal([]ModelListItem{
		{ID: "gemini-2.5-pro", Source: "custom"},
		{ID: "gemini-2.5-flash", Source: "custom"},
		{ID: "gemini-2.5-flash-lite", Source: "custom"},
		{ID: "google/gemini-3-pro", Source: "custom"},
		{ID: "gemini-2.5-flash:free", Source: "custom"},
	})
	g := &storage.GatewayGroup{
		Name:              "gem-page",
		Status:            storage.GatewayGroupStatusActive,
		ModelsMode:        storage.GatewayModelsModeManual,
		ModelsJSON:        string(modelsJSON),
		RateSortDirection: "asc",
	}
	if err := groupsRepo.Create(g); err != nil {
		t.Fatal(err)
	}
	clientKey := "sk-gem-page-key"
	keyCipher, _ := cipher.Encrypt(clientKey)
	if err := keysRepo.Create(&storage.GatewayKey{
		GroupID:   g.ID,
		Name:      "client",
		KeyHash:   HashAPIKey(clientKey),
		KeyPrefix: KeyPrefix(clientKey),
		KeyCipher: keyCipher,
		Status:    storage.GatewayKeyStatusActive,
	}); err != nil {
		t.Fatal(err)
	}

	svc := NewService(groupsRepo, keysRepo, routesRepo, nil, nil, nil, nil, cipher, nil)
	router := gin.New()
	RegisterPublic(router, svc)

	get := func(path string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("x-goog-api-key", clientKey)
		router.ServeHTTP(rec, req)
		return rec
	}

	type listPayload struct {
		Models []struct {
			Name        string `json:"name"`
			BaseModelID string `json:"baseModelId"`
		} `json:"models"`
		NextPageToken string `json:"nextPageToken"`
	}

	// 1. 不传 pageSize 返回全部且无 nextPageToken
	rec := get("/v1beta/models")
	if rec.Code != http.StatusOK {
		t.Fatalf("all status=%d body=%s", rec.Code, rec.Body.String())
	}
	var all listPayload
	if err := json.Unmarshal(rec.Body.Bytes(), &all); err != nil {
		t.Fatal(err)
	}
	if len(all.Models) != 5 || all.NextPageToken != "" {
		t.Fatalf("all = len:%d next:%q", len(all.Models), all.NextPageToken)
	}

	// 2. pageSize=2 连续翻 3 页，拼回完整顺序且最后一页无 nextPageToken
	var collected []string
	token := ""
	for page := 1; page <= 3; page++ {
		path := "/v1beta/models?pageSize=2"
		if token != "" {
			path += "&pageToken=" + token
		}
		rec = get(path)
		if rec.Code != http.StatusOK {
			t.Fatalf("page %d status=%d body=%s", page, rec.Code, rec.Body.String())
		}
		var p listPayload
		if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
			t.Fatal(err)
		}
		for _, m := range p.Models {
			collected = append(collected, m.BaseModelID)
		}
		if page < 3 && p.NextPageToken == "" {
			t.Fatalf("page %d missing nextPageToken", page)
		}
		if page == 3 && p.NextPageToken != "" {
			t.Fatalf("last page should not have nextPageToken: %q", p.NextPageToken)
		}
		token = p.NextPageToken
	}
	wantAll := []string{"gemini-2.5-pro", "gemini-2.5-flash", "gemini-2.5-flash-lite", "google/gemini-3-pro", "gemini-2.5-flash:free"}
	if !reflect.DeepEqual(collected, wantAll) {
		t.Fatalf("paginated models = %v, want %v", collected, wantAll)
	}

	// 3. pageSize=0 按默认 50，pageSize>1000 裁剪到 1000（均正常返回 5 条且无 nextPageToken）
	for _, q := range []string{"pageSize=0", "pageSize=9999"} {
		rec = get("/v1beta/models?" + q)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status=%d body=%s", q, rec.Code, rec.Body.String())
		}
		var p listPayload
		_ = json.Unmarshal(rec.Body.Bytes(), &p)
		if len(p.Models) != 5 || p.NextPageToken != "" {
			t.Fatalf("%s got %+v", q, p)
		}
	}

	// 4. 非法 pageSize / pageToken 返回 400
	for _, bad := range []string{
		"/v1beta/models?pageSize=-1",
		"/v1beta/models?pageSize=abc",
		"/v1beta/models?pageToken=not-a-valid-token",
		"/v1beta/models?pageToken=" + encodeGeminiPageToken(999),
	} {
		rec = get(bad)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s status=%d, want 400 body=%s", bad, rec.Code, rec.Body.String())
		}
	}

	// 5. 单模型查询：普通名、models/ 前缀、推理后缀、含斜杠/冒号名、不存在
	for _, tc := range []struct {
		path     string
		wantName string
		wantBase string
	}{
		{"/v1beta/models/gemini-2.5-flash", "models/gemini-2.5-flash", "gemini-2.5-flash"},
		{"/v1beta/models/models/gemini-2.5-flash", "models/gemini-2.5-flash", "gemini-2.5-flash"},
		{"/v1beta/models/gemini-2.5-flash(high)", "models/gemini-2.5-flash(high)", "gemini-2.5-flash"},
		{"/v1beta/models/google/gemini-3-pro", "models/google/gemini-3-pro", "google/gemini-3-pro"},
		{"/v1beta/models/gemini-2.5-flash:free", "models/gemini-2.5-flash:free", "gemini-2.5-flash:free"},
	} {
		rec = get(tc.path)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status=%d body=%s", tc.path, rec.Code, rec.Body.String())
		}
		var obj struct {
			Name        string `json:"name"`
			BaseModelID string `json:"baseModelId"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &obj); err != nil {
			t.Fatal(err)
		}
		if obj.Name != tc.wantName || obj.BaseModelID != tc.wantBase {
			t.Fatalf("GET %s = %+v, want name=%q base=%q", tc.path, obj, tc.wantName, tc.wantBase)
		}
	}

	rec = get("/v1beta/models/does-not-exist")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing model status=%d, want 404 body=%s", rec.Code, rec.Body.String())
	}
}
