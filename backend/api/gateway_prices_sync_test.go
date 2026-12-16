package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/gateway"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

// 「从远程同步价格」：先同步网关价目表（远程表里有的模型直接有价格），
// 仍找不到的到参考价目表查参考价；同步与参考表都没配时回 409。
func TestSyncGatewayRemotePrices(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := openTestDB(t)
	usage := storage.NewGatewayUsageLogs(db)
	prices := storage.NewModelPriceOverrides(db)
	for _, model := range []string{"brand-new-model", "only-in-reference", "nowhere-model"} {
		if err := usage.Create(&storage.GatewayUsageLog{GatewayKeyID: 1, RouteID: 1, RequestedModel: model, UpstreamModel: model, Unpriced: true, Success: true, CreatedAt: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/prices.json":
			_, _ = w.Write([]byte(`{"vendor/brand-new-model":{"input_cost_per_token":0.000001,"output_cost_per_token":0.000002}}`))
		case "/prices.sha256":
			http.NotFound(w, r)
		case "/modelsdev.json":
			if r.Header.Get("If-None-Match") == `"md-v1"` {
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("ETag", `"md-v1"`)
			_, _ = w.Write([]byte(`{"openai":{"models":{"md-synced-model":{"cost":{"input":1,"output":2}}}}}`))
		case "/reference.json":
			_, _ = w.Write([]byte(`{
				"zai/only-in-reference":{"input_cost_per_token":0.0000006,"output_cost_per_token":0.0000022,"cache_read_input_token_cost":0.00000011},
				"openrouter/z-ai/only-in-reference":{"input_cost_per_token":0.000001,"output_cost_per_token":0.000003}
			}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer remote.Close()

	svc := gateway.NewService(nil, nil, nil, usage, prices, nil, nil, nil, nil)
	r := gin.New()
	registerGatewayAdmin(r.Group("/api"), &Deps{Gateway: svc, GatewayUsage: usage, ModelPrices: prices})
	post := func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/gateway/prices/sync", nil))
		return rec
	}

	if rec := post(); rec.Code != http.StatusConflict {
		t.Fatalf("sync while disabled: %d %s", rec.Code, rec.Body.String())
	}

	svc.StartPricing(config.PricingConfig{
		Enabled:                  true,
		RemoteURL:                remote.URL + "/prices.json",
		HashURL:                  remote.URL + "/prices.sha256",
		ModelsDevURL:             remote.URL + "/modelsdev.json",
		ReferenceURL:             remote.URL + "/reference.json",
		DataDir:                  t.TempDir(),
		HashCheckIntervalMinutes: 60,
		UpdateIntervalHours:      24,
	})
	defer svc.Stop()
	rec := post()
	if rec.Code != http.StatusOK {
		t.Fatalf("sync: %d %s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Sync struct {
			Models int `json:"models"`
		} `json:"sync"`
		Items []struct {
			Model     string `json:"model"`
			PricedNow bool   `json:"priced_now"`
			Reference *struct {
				SourceKey          string  `json:"source_key"`
				InputPricePerToken float64 `json:"input_price_per_token"`
			} `json:"reference"`
		} `json:"items"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	byModel := map[string]int{}
	for i, it := range resp.Items {
		byModel[it.Model] = i
	}
	brand, ref, nowhere := resp.Items[byModel["brand-new-model"]], resp.Items[byModel["only-in-reference"]], resp.Items[byModel["nowhere-model"]]
	if resp.Sync.Models != 1 || !brand.PricedNow || brand.Reference != nil {
		t.Fatalf("primary sync: %s", rec.Body.String())
	}
	if ref.PricedNow || ref.Reference == nil || ref.Reference.SourceKey != "zai/only-in-reference" || ref.Reference.InputPricePerToken != 6e-7 {
		t.Fatalf("reference (official provider first): %s", rec.Body.String())
	}
	if nowhere.PricedNow || nowhere.Reference != nil {
		t.Fatalf("unknown model: %s", rec.Body.String())
	}
}

func TestSyncGatewayRemotePrices_LiteLLMFailsButModelsDevSucceeds(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := openTestDB(t)
	usage := storage.NewGatewayUsageLogs(db)
	prices := storage.NewModelPriceOverrides(db)
	if err := usage.Create(&storage.GatewayUsageLog{
		GatewayKeyID: 1, RouteID: 1, RequestedModel: "md-only-model", UpstreamModel: "md-only-model",
		Unpriced: true, Success: true, CreatedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/prices.json":
			http.Error(w, "litellm error", http.StatusBadGateway)
		case "/modelsdev.json":
			w.Header().Set("ETag", `"md-only-v1"`)
			_, _ = w.Write([]byte(`{"openai":{"models":{"md-only-model":{"cost":{"input":1.5,"output":3.0}}}}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer remote.Close()

	svc := gateway.NewService(nil, nil, nil, usage, prices, nil, nil, nil, nil)
	svc.StartPricing(config.PricingConfig{
		Enabled:                  true,
		RemoteURL:                remote.URL + "/prices.json",
		ModelsDevURL:             remote.URL + "/modelsdev.json",
		DataDir:                  t.TempDir(),
		HashCheckIntervalMinutes: 60,
		UpdateIntervalHours:      24,
	})
	defer svc.Stop()

	r := gin.New()
	registerGatewayAdmin(r.Group("/api"), &Deps{Gateway: svc, GatewayUsage: usage, ModelPrices: prices})
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/gateway/prices/sync", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s, want 200 preserving models.dev result", rec.Code, rec.Body.String())
	}
	var resp struct {
		Sync *struct {
			LiteLLMSynced   bool   `json:"litellm_synced"`
			LiteLLMError    string `json:"litellm_error"`
			ModelsDevSynced bool   `json:"models_dev_synced"`
			ModelsDevModels int    `json:"models_dev_models"`
		} `json:"sync"`
		SyncError string `json:"sync_error"`
		Items     []struct {
			Model     string `json:"model"`
			PricedNow bool   `json:"priced_now"`
		} `json:"items"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Sync == nil || !resp.Sync.ModelsDevSynced || resp.Sync.ModelsDevModels != 1 {
		t.Fatalf("models.dev result lost: %s", rec.Body.String())
	}
	if resp.Sync.LiteLLMSynced || resp.Sync.LiteLLMError == "" || resp.SyncError == "" {
		t.Fatalf("expected litellm error reported: %s", rec.Body.String())
	}
	if len(resp.Items) != 1 || resp.Items[0].Model != "md-only-model" || !resp.Items[0].PricedNow {
		t.Fatalf("expected md-only-model priced via models.dev: %s", rec.Body.String())
	}
}

func TestUpsertGatewayPriceValidatesExtendedFields(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := openTestDB(t)
	prices := storage.NewModelPriceOverrides(db)
	svc := gateway.NewService(nil, nil, nil, nil, prices, nil, nil, nil, nil)
	r := gin.New()
	registerGatewayAdmin(r.Group("/api"), &Deps{Gateway: svc, ModelPrices: prices})

	put := func(payload string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPut, "/api/gateway/prices", bytes.NewBufferString(payload))
		req.Header.Set("Content-Type", "application/json")
		r.ServeHTTP(rec, req)
		return rec
	}

	for _, tc := range []struct {
		name string
		body string
	}{
		{"negative 1h cache", `{"model_name":"m1","cache_creation_1h_price_per_token":-1}`},
		{"negative 12h cache", `{"model_name":"m1","cache_creation_12h_price_per_token":-0.1}`},
		{"negative reasoning price", `{"model_name":"m1","reasoning_price_per_token":-2}`},
		{"invalid multiplier json", `{"model_name":"m1","reasoning_effort_multipliers_json":"{bad"}`},
		{"non-positive multiplier", `{"model_name":"m1","reasoning_effort_multipliers_json":"{\"high\":0}"}`},
		{"empty effort key", `{"model_name":"m1","reasoning_effort_multipliers_json":"{\" \":1.2}"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if rec := put(tc.body); rec.Code != http.StatusBadRequest {
				t.Fatalf("status=%d body=%s, want 400", rec.Code, rec.Body.String())
			}
		})
	}

	valid := `{"model_name":"m-ext","input_price_per_token":0.000001,"output_price_per_token":0.000002,"cache_creation_1h_price_per_token":0.0000025,"cache_creation_12h_price_per_token":0.000003,"reasoning_price_per_token":0.000004,"reasoning_effort_multipliers_json":"{\"high\":1.25}","enabled":true}`
	if rec := put(valid); rec.Code != http.StatusOK {
		t.Fatalf("valid upsert status=%d body=%s", rec.Code, rec.Body.String())
	}
	got, err := prices.FindByModel("m-ext")
	if err != nil {
		t.Fatal(err)
	}
	if got.CacheCreation1hPricePerToken != 2.5e-6 || got.CacheCreation12hPricePerToken != 3e-6 ||
		got.ReasoningPricePerToken != 4e-6 || got.ReasoningEffortMultipliersJSON != `{"high":1.25}` {
		t.Fatalf("stored override = %+v", got)
	}
}
