package pricing

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/config"
)

func approx(a, b float64) bool { return math.Abs(a-b) <= 1e-12*math.Max(1, math.Abs(b)) }

func TestEmbeddedModelsDevSnapshotFirstPartyOnly(t *testing.T) {
	providers, err := trimModelsDev(modelsDevSnapshotJSON)
	if err != nil {
		t.Fatal(err)
	}
	allowed := map[string]bool{}
	for _, p := range modelsDevFirstPartyProviders {
		allowed[p] = true
	}
	total := 0
	for id, p := range providers {
		if !allowed[id] {
			t.Fatalf("unexpected provider %s", id)
		}
		total += len(p.Models)
	}
	if total < 150 {
		t.Fatalf("snapshot models = %d, want first-party coverage", total)
	}
}

func TestResolvePrefersModelsDev(t *testing.T) {
	cat := NewCatalog(nil)
	cases := []struct {
		model, source string
		input, output float64
	}{
		{"gpt-5.4", "models.dev:openai/gpt-5.4", 2.5e-6, 15e-6},
		{"openai/gpt-5.4", "models.dev:openai/gpt-5.4", 2.5e-6, 15e-6},
		{"deepseek-v4-pro", "models.dev:deepseek/deepseek-v4-pro", 0.66e-6, 1.98e-6},
		{"claude-sonnet-4.6", "models.dev:anthropic/claude-sonnet-4-6", 3e-6, 15e-6},
		{"claude-sonnet-4-6-20260101", "models.dev:anthropic/claude-sonnet-4-6", 3e-6, 15e-6},
		{"grok-4.5-latest", "models.dev:xai/grok-4.5", 2e-6, 6e-6},
		// 原厂优先于 alibaba 的转售价
		{"kimi-k3.1-pro", "models.dev:moonshotai/kimi-k3.1-pro", 2e-6, 10e-6},
	}
	for _, tc := range cases {
		p, ok := cat.Lookup(tc.model)
		if !ok || !strings.HasPrefix(p.Source, tc.source) || !approx(p.InputPricePerToken, tc.input) || !approx(p.OutputPricePerToken, tc.output) {
			t.Errorf("%s: ok=%v source=%q in=%g out=%g", tc.model, ok, p.Source, p.InputPricePerToken, p.OutputPricePerToken)
		}
	}
}

func TestResolveFillsMissingFieldsFromLiteLLM(t *testing.T) {
	cat := NewCatalog(nil)
	cat.defaults = map[string]ModelPricing{
		"md-model":  {ModelName: "md-model", Source: PriceSourceLiteLLM, BillingMode: BillingModeToken, InputPricePerToken: 9e-6, OutputPricePerToken: 9e-6, InputPricePerTokenPriority: 5e-6, CacheCreation1hPricePerToken: 6e-6},
		"img-model": {ModelName: "img-model", Source: PriceSourceLiteLLM, BillingMode: BillingModeImage, OutputPricePerImage: 0.04},
	}
	cat.modelsDev = map[string]ModelPricing{
		"md-model":  {ModelName: "md-model", Source: "models.dev:openai/md-model", BillingMode: BillingModeToken, InputPricePerToken: 1e-6, OutputPricePerToken: 2e-6, CacheCreationPricePerToken: 3e-6},
		"img-model": {ModelName: "img-model", Source: "models.dev:openai/img-model", BillingMode: BillingModeToken, InputPricePerToken: 1e-6, OutputPricePerToken: 1e-6},
	}
	p := cat.Resolve("md-model")
	if p.InputPricePerToken != 1e-6 || p.OutputPricePerToken != 2e-6 || p.CacheCreationPricePerToken != 3e-6 {
		t.Fatalf("models.dev fields must win: %+v", p)
	}
	if p.InputPricePerTokenPriority != 5e-6 || p.CacheCreation1hPricePerToken != 6e-6 || p.Source != "models.dev:openai/md-model+litellm" {
		t.Fatalf("missing fields must be filled from litellm: %+v", p)
	}
	if img := cat.Resolve("img-model"); img.BillingMode != BillingModeImage || img.Source != PriceSourceLiteLLM {
		t.Fatalf("image billing must stay on litellm: %+v", img)
	}

	items := cat.ListDefaults("img-model")
	if len(items) != 1 || items[0].Source != PriceSourceLiteLLM {
		t.Fatalf("ListDefaults must keep image model on litellm: %+v", items)
	}
	mdItems := cat.ListDefaults("md-model")
	if len(mdItems) != 1 || mdItems[0].Source != "models.dev:openai/md-model+litellm" || mdItems[0].InputPricePerTokenPriority != 5e-6 {
		t.Fatalf("ListDefaults must merge models.dev + litellm: %+v", mdItems)
	}
}

func TestModelNameVariants(t *testing.T) {
	got := modelNameVariants("Anthropic/Claude-Opus-4-5-20251101-thinking")
	for _, want := range []string{"anthropic/claude-opus-4-5-20251101-thinking", "claude-opus-4-5-20251101-thinking", "claude-opus-4-5", "claude-opus-4.5"} {
		if !slices.Contains(got, want) {
			t.Fatalf("variants %v missing %q", got, want)
		}
	}
	if got[0] != "anthropic/claude-opus-4-5-20251101-thinking" {
		t.Fatalf("exact name must come first: %v", got)
	}
	if v := modelNameVariants("gpt-4o-2024-08-06"); !slices.Contains(v, "gpt-4o") {
		t.Fatalf("dashed date not stripped: %v", v)
	}
}

func TestCostContextTiers(t *testing.T) {
	p := ModelPricing{
		InputPricePerToken: 2e-6, OutputPricePerToken: 6e-6, CacheReadPricePerToken: 0.2e-6,
		ContextTiers: []ContextPriceTier{
			{AboveInputTokens: 100, InputPricePerToken: 4e-6, OutputPricePerToken: 9e-6},
			{AboveInputTokens: 200, InputPricePerToken: 6e-6, OutputPricePerToken: 12e-6, CacheReadPricePerToken: 1e-6},
		},
	}
	below := CalculateCost(p, UsageTokens{InputTokens: 100, OutputTokens: 10}, 1, 1)
	if !approx(below.InputCost, 100*2e-6) || !approx(below.OutputCost, 10*6e-6) {
		t.Fatalf("at threshold must use base price: %+v", below)
	}
	mid := CalculateCost(p, UsageTokens{InputTokens: 101, OutputTokens: 10, CacheReadTokens: 10}, 1, 1)
	// cache_read 未给档价：按输入同比例 ×2
	if !approx(mid.InputCost, 101*4e-6) || !approx(mid.OutputCost, 10*9e-6) || !approx(mid.CacheReadCost, 10*0.4e-6) {
		t.Fatalf("tier 1: %+v", mid)
	}
	// 缓存 token 计入上下文：150 + 100 > 200 → 第 2 档
	high := CalculateCost(p, UsageTokens{InputTokens: 150, CacheReadTokens: 100, OutputTokens: 1}, 1, 1)
	if !approx(high.InputCost, 150*6e-6) || !approx(high.CacheReadCost, 100*1e-6) || !approx(high.InputPrice, 6e-6) {
		t.Fatalf("tier 2: %+v", high)
	}
}

func TestCostReasoningPrice(t *testing.T) {
	p := ModelPricing{InputPricePerToken: 2e-6, OutputPricePerToken: 8e-6, ReasoningPricePerToken: 3e-6}
	c := CalculateCost(p, UsageTokens{OutputTokens: 100, ReasoningTokens: 40}, 1, 1)
	if !approx(c.OutputCost, 60*8e-6+40*3e-6) {
		t.Fatalf("output cost = %g", c.OutputCost)
	}
	same := ModelPricing{OutputPricePerToken: 8e-6, ReasoningPricePerToken: 8e-6}
	if c := CalculateCost(same, UsageTokens{OutputTokens: 100, ReasoningTokens: 40}, 1, 1); !approx(c.OutputCost, 100*8e-6) {
		t.Fatalf("equal reasoning price must not split: %g", c.OutputCost)
	}
}

func TestCostOpenAICacheWriteTTL(t *testing.T) {
	p := ModelPricing{InputPricePerToken: 1e-6, CacheCreationPricePerToken: 1.25e-6, CacheCreation12hPricePerToken: 2e-6}
	c := CalculateCost(p, UsageTokens{CacheCreationTokens: 100, CacheCreation30mTokens: 60, CacheCreation12hTokens: 40}, 1, 1)
	if !approx(c.CacheCreationCost, 60*1.25e-6+40*2e-6) {
		t.Fatalf("ttl cost = %g", c.CacheCreationCost)
	}
	// 拆分与总量不一致：退回总量 × 普通写入价
	bad := CalculateCost(p, UsageTokens{CacheCreationTokens: 100, CacheCreation30mTokens: 10, CacheCreation12hTokens: 40}, 1, 1)
	if !approx(bad.CacheCreationCost, 100*1.25e-6) {
		t.Fatalf("inconsistent breakdown cost = %g", bad.CacheCreationCost)
	}
	// 没有 12h 专属价：按普通写入价
	noLong := ModelPricing{CacheCreationPricePerToken: 1.25e-6}
	if c := CalculateCost(noLong, UsageTokens{CacheCreationTokens: 100, CacheCreation12hTokens: 100}, 1, 1); !approx(c.CacheCreationCost, 100*1.25e-6) {
		t.Fatalf("no 12h price cost = %g", c.CacheCreationCost)
	}
}

func TestCostReasoningEffortMultiplier(t *testing.T) {
	p := ModelPricing{InputPricePerToken: 1e-6, OutputPricePerToken: 2e-6, ReasoningEffortMultipliers: map[string]float64{"high": 1.5}}
	tokens := UsageTokens{InputTokens: 100, OutputTokens: 100}
	high := CalculateCostWithBillingInput(p, tokens, 1, 2, "", BillingInput{ReasoningEffort: "HIGH"})
	if !approx(high.TotalCost, 1.5*(100e-6+200e-6)) || !approx(high.ActualCost, high.TotalCost*2) || high.ReasoningEffortMultiplier != 1.5 {
		t.Fatalf("high = %+v", high)
	}
	low := CalculateCostWithBillingInput(p, tokens, 1, 1, "", BillingInput{ReasoningEffort: "low"})
	if !approx(low.TotalCost, 300e-6) || low.ReasoningEffortMultiplier != 1 {
		t.Fatalf("unconfigured effort must be 1x: %+v", low)
	}
	if _, err := ParseReasoningEffortMultipliers(`{"high":0}`); err == nil {
		t.Fatal("non-positive multiplier must be rejected")
	}
	if m, err := ParseReasoningEffortMultipliers(`{" High ":1.2}`); err != nil || !reflect.DeepEqual(m, map[string]float64{"high": 1.2}) {
		t.Fatalf("m=%v err=%v", m, err)
	}
}

const testModelsDevBody = `{"openai":{"models":{"sync-model":{"cost":{"input":1,"output":2}}}},"resale":{"models":{"sync-model":{"cost":{"input":0.1,"output":0.1}}}}}`

func TestSyncModelsDevConditionalRequest(t *testing.T) {
	var hits, notModified atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.Header.Get("If-None-Match") == `"v1"` {
			notModified.Add(1)
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"v1"`)
		_, _ = w.Write([]byte(testModelsDevBody))
	}))
	defer srv.Close()

	dir := t.TempDir()
	cat := NewCatalog(nil)
	cat.cfg = config.PricingConfig{Enabled: true, ModelsDevURL: srv.URL, DataDir: dir}
	cat.client = srv.Client()
	if err := cat.syncModelsDev(context.Background()); err != nil {
		t.Fatal(err)
	}
	if p := cat.Resolve("sync-model"); p.InputPricePerToken != 1e-6 || p.Source != "models.dev:openai/sync-model" {
		t.Fatalf("synced price = %+v", p)
	}
	// 索引整体替换：新数据里没有 gpt-5.4，回落到 LiteLLM
	if p := cat.Resolve("gpt-5.4"); strings.HasPrefix(p.Source, PriceSourceModelsDev) {
		t.Fatalf("index must be replaced as a whole: %+v", p)
	}
	cached, err := os.ReadFile(filepath.Join(dir, modelsDevCacheFile))
	if err != nil || strings.Contains(string(cached), "resale") {
		t.Fatalf("cache must hold trimmed first-party data: %s err=%v", cached, err)
	}
	if err := cat.syncModelsDev(context.Background()); err != nil || notModified.Load() != 1 {
		t.Fatalf("second sync err=%v notModified=%d", err, notModified.Load())
	}

	// 重启：从落盘缓存与 ETag 恢复
	restarted := NewCatalog(nil)
	restarted.cfg = cat.cfg
	if err := restarted.loadModelsDevCached(); err != nil {
		t.Fatal(err)
	}
	if restarted.modelsDevETag != `"v1"` || restarted.Resolve("sync-model").InputPricePerToken != 1e-6 {
		t.Fatalf("restored etag=%q", restarted.modelsDevETag)
	}
}

func TestSyncModelsDevKeepsIndexOnBadBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"resale":{"models":{}}}`))
	}))
	defer srv.Close()
	cat := NewCatalog(nil)
	cat.cfg = config.PricingConfig{Enabled: true, ModelsDevURL: srv.URL, DataDir: t.TempDir()}
	cat.client = srv.Client()
	if err := cat.syncModelsDev(context.Background()); err == nil {
		t.Fatal("expected parse error")
	}
	if p := cat.Resolve("gpt-5.4"); p.Source != "models.dev:openai/gpt-5.4" && !strings.HasPrefix(p.Source, "models.dev:openai/gpt-5.4+") {
		t.Fatalf("embedded index must survive a bad body: %+v", p)
	}
}

func TestPricingStopCancelsModelsDevDownload(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer srv.Close()
	defer close(release)

	notFound := httptest.NewServer(http.NotFoundHandler())
	defer notFound.Close()
	cat := NewCatalog(nil)
	cat.Start(config.PricingConfig{
		Enabled: true, RemoteURL: notFound.URL, HashURL: notFound.URL, ModelsDevURL: srv.URL,
		DataDir: t.TempDir(), FallbackFile: filepath.Join(t.TempDir(), "none.json"),
	}, nil)
	// 等后台 goroutine 发出请求后再 Stop
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	cat.Stop()
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("Stop waited %s for the in-flight download", elapsed)
	}
}

func TestSyncNowTriggersModelsDevAndConditional304(t *testing.T) {
	var (
		mu            sync.Mutex
		mdBody        = testModelsDevBody
		mdETag        = `"md-v1"`
		mdHits        int
		mdNotModified int
		liteBody      = []byte(`{"lite-only":{"input_cost_per_token":0.000001,"output_cost_per_token":0.000002}}`)
		liteHash      = fmt.Sprintf("%x", sha256.Sum256(liteBody))
		liteDownloads int
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.URL.Path {
		case "/prices.json":
			liteDownloads++
			_, _ = w.Write(liteBody)
		case "/prices.sha256":
			_, _ = w.Write([]byte(liteHash + " prices.json\n"))
		case "/modelsdev.json":
			mdHits++
			if r.Header.Get("If-None-Match") == mdETag {
				mdNotModified++
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("ETag", mdETag)
			_, _ = w.Write([]byte(mdBody))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cat := NewCatalog(nil)
	cat.cfg = config.PricingConfig{
		Enabled:      true,
		RemoteURL:    srv.URL + "/prices.json",
		HashURL:      srv.URL + "/prices.sha256",
		ModelsDevURL: srv.URL + "/modelsdev.json",
		DataDir:      t.TempDir(),
	}
	cat.client = srv.Client()

	// 首次手动同步：同时更新 LiteLLM 与 models.dev
	res1, err := cat.SyncNow()
	if err != nil {
		t.Fatalf("SyncNow #1: %v", err)
	}
	if !res1.Changed || res1.Models != 1 || !res1.ModelsDevSynced || !res1.ModelsDevChanged || res1.ModelsDevModels != 1 || res1.ModelsDevError != "" {
		t.Fatalf("SyncNow #1 res = %+v", res1)
	}
	if p := cat.Resolve("sync-model"); p.InputPricePerToken != 1e-6 || p.Source != "models.dev:openai/sync-model" {
		t.Fatalf("sync-model after SyncNow #1 = %+v", p)
	}

	// 第二次手动同步：两边都没变，models.dev 返回 304
	res2, err := cat.SyncNow()
	if err != nil {
		t.Fatalf("SyncNow #2: %v", err)
	}
	if res2.Changed || !res2.ModelsDevSynced || res2.ModelsDevChanged || res2.ModelsDevError != "" {
		t.Fatalf("SyncNow #2 res = %+v", res2)
	}
	mu.Lock()
	gotHits, got304, gotLite := mdHits, mdNotModified, liteDownloads
	mu.Unlock()
	if gotHits != 2 || got304 != 1 || gotLite != 1 {
		t.Fatalf("hits=%d notModified=%d liteDownloads=%d, want 2/1/1", gotHits, got304, gotLite)
	}

	// 仅 models.dev 更新时，SyncNow 也标记 Changed=true 并热更新
	mu.Lock()
	mdETag = `"md-v2"`
	mdBody = `{"openai":{"models":{"sync-model-v2":{"cost":{"input":3,"output":6}}}}}`
	mu.Unlock()
	res3, err := cat.SyncNow()
	if err != nil {
		t.Fatalf("SyncNow #3: %v", err)
	}
	if !res3.Changed || !res3.ModelsDevSynced || !res3.ModelsDevChanged {
		t.Fatalf("SyncNow #3 res = %+v", res3)
	}
	if p := cat.Resolve("sync-model-v2"); p.InputPricePerToken != 3e-6 {
		t.Fatalf("sync-model-v2 = %+v", p)
	}

	// ModelsDevURL 为空时 syncModelsDev 为 no-op，不发网络请求
	noMD := NewCatalog(nil)
	noMD.cfg = config.PricingConfig{Enabled: true, ModelsDevURL: "", DataDir: t.TempDir()}
	noMD.client = srv.Client()
	if err := noMD.syncModelsDev(context.Background()); err != nil {
		t.Fatalf("empty ModelsDevURL should be no-op: %v", err)
	}

	// Enabled=false 时 SyncNow 返回 ErrSyncDisabled，不触发 models.dev 同步
	disabled := NewCatalog(nil)
	disabled.cfg = config.PricingConfig{Enabled: false, RemoteURL: srv.URL + "/prices.json", ModelsDevURL: srv.URL + "/modelsdev.json", DataDir: t.TempDir()}
	disabled.client = srv.Client()
	if _, err := disabled.SyncNow(); !errors.Is(err, ErrSyncDisabled) {
		t.Fatalf("disabled SyncNow err = %v", err)
	}
}

func TestSyncModelsDevURLAndCacheDirChangeInvalidatesETag(t *testing.T) {
	var seenIfNoneMatchB []string
	var mu sync.Mutex

	srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("If-None-Match") == `"shared-etag"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"shared-etag"`)
		_, _ = w.Write([]byte(`{"openai":{"models":{"model-a":{"cost":{"input":1,"output":2}}}}}`))
	}))
	defer srvA.Close()

	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seenIfNoneMatchB = append(seenIfNoneMatchB, r.Header.Get("If-None-Match"))
		mu.Unlock()
		if r.Header.Get("If-None-Match") == `"shared-etag"` {
			// 若错误复用 A 的 ETag 会误返 304
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"shared-etag"`)
		_, _ = w.Write([]byte(`{"openai":{"models":{"model-b":{"cost":{"input":4,"output":8}}}}}`))
	}))
	defer srvB.Close()

	dir := t.TempDir()
	cat := NewCatalog(nil)
	cat.cfg = config.PricingConfig{Enabled: true, ModelsDevURL: srvA.URL, DataDir: dir}
	cat.client = srvA.Client()
	if err := cat.syncModelsDev(context.Background()); err != nil {
		t.Fatalf("sync A: %v", err)
	}
	if p := cat.Resolve("model-a"); p.InputPricePerToken != 1e-6 {
		t.Fatalf("model-a = %+v", p)
	}
	// 验证 etag 文件采用 JSON {url, etag} 格式
	etagRaw, err := os.ReadFile(filepath.Join(dir, modelsDevETagFile))
	if err != nil {
		t.Fatal(err)
	}
	var meta modelsDevETagMeta
	if err := json.Unmarshal(etagRaw, &meta); err != nil || meta.URL != srvA.URL || meta.ETag != `"shared-etag"` {
		t.Fatalf("etag file = %q err=%v", etagRaw, err)
	}

	// 新实例切到 srvB 但指着旧 dir：loadModelsDevCached 不得复用 srvA 的缓存索引与 ETag
	restartedB := NewCatalog(nil)
	restartedB.cfg = config.PricingConfig{Enabled: true, ModelsDevURL: srvB.URL, DataDir: dir}
	if err := restartedB.loadModelsDevCached(); err != nil {
		t.Fatalf("loadModelsDevCached with different url: %v", err)
	}
	if restartedB.modelsDevETag != "" {
		t.Fatalf("mismatched URL must clear etag, got %q", restartedB.modelsDevETag)
	}
	if _, ok := restartedB.Lookup("model-a"); ok {
		t.Fatalf("mismatched URL must not load cached model-a")
	}

	// 运行中切换 ModelsDevURL 从 A → B：不得带旧 ETag 访问 B
	cat.cfg.ModelsDevURL = srvB.URL
	if err := cat.syncModelsDev(context.Background()); err != nil {
		t.Fatalf("sync B: %v", err)
	}
	mu.Lock()
	firstHeaderB := seenIfNoneMatchB[0]
	mu.Unlock()
	if firstHeaderB != "" {
		t.Fatalf("URL change sent stale If-None-Match %q to srvB", firstHeaderB)
	}
	if p := cat.Resolve("model-b"); p.InputPricePerToken != 4e-6 {
		t.Fatalf("model-b after switch = %+v", p)
	}

	// 切换缓存目录也不复用旧 ETag
	cat.cfg.DataDir = t.TempDir()
	if err := cat.syncModelsDev(context.Background()); err != nil {
		t.Fatalf("sync B new dir: %v", err)
	}
	mu.Lock()
	secondHeaderB := seenIfNoneMatchB[1]
	mu.Unlock()
	if secondHeaderB != "" {
		t.Fatalf("DataDir change sent stale If-None-Match %q", secondHeaderB)
	}

	// 旧纯文本 etag 文件 + 自定义 URL：忽略不复用
	legacyDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(legacyDir, modelsDevCacheFile), []byte(`{"openai":{"models":{"legacy-m":{"cost":{"input":1,"output":2}}}}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(legacyDir, modelsDevETagFile), []byte("\"legacy-etag\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	legacyCat := NewCatalog(nil)
	legacyCat.cfg = config.PricingConfig{Enabled: true, ModelsDevURL: srvB.URL, DataDir: legacyDir}
	if err := legacyCat.loadModelsDevCached(); err != nil {
		t.Fatalf("legacy load: %v", err)
	}
	if legacyCat.modelsDevETag != "" {
		t.Fatalf("legacy etag should not be reused for custom URL, got %q", legacyCat.modelsDevETag)
	}
}

func TestSyncModelsDevCacheWriteFailureKeepsOldMemoryAndETag(t *testing.T) {
	var (
		mu   sync.Mutex
		etag = `"v1"`
		body = `{"openai":{"models":{"stable-v1":{"cost":{"input":1,"output":2}}}}}`
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Header.Get("If-None-Match") == etag {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", etag)
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()

	dir := t.TempDir()
	cat := NewCatalog(nil)
	cat.cfg = config.PricingConfig{Enabled: true, ModelsDevURL: srv.URL, DataDir: dir}
	cat.client = srv.Client()

	if err := cat.syncModelsDev(context.Background()); err != nil {
		t.Fatalf("initial sync: %v", err)
	}
	if p := cat.Resolve("stable-v1"); p.InputPricePerToken != 1e-6 || cat.modelsDevETag != `"v1"` {
		t.Fatalf("after v1: p=%+v etag=%q", p, cat.modelsDevETag)
	}

	// 模拟缓存落盘失败：把 etag 目标路径替换成非空目录，使 rename 失败
	etagPath := filepath.Join(dir, modelsDevETagFile)
	if err := os.Remove(etagPath); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(etagPath, "blocker"), 0o755); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	etag = `"v2"`
	body = `{"openai":{"models":{"broken-v2":{"cost":{"input":9,"output":18}}}}}`
	mu.Unlock()

	if err := cat.syncModelsDev(context.Background()); err == nil {
		t.Fatal("expected cache write error")
	}
	// 写缓存失败后：内存索引与内存 ETag 均保持旧版本 v1，且盘上缓存已回滚为 v1
	if p := cat.Resolve("stable-v1"); p.InputPricePerToken != 1e-6 {
		t.Fatalf("old model lost after cache write failure: %+v", p)
	}
	if _, ok := cat.Lookup("broken-v2"); ok {
		t.Fatal("new model must not be loaded into memory when cache write fails")
	}
	if cat.modelsDevETag != `"v1"` {
		t.Fatalf("memory etag changed on write failure: got %q, want \"v1\"", cat.modelsDevETag)
	}
	diskCache, err := os.ReadFile(filepath.Join(dir, modelsDevCacheFile))
	if err != nil || !strings.Contains(string(diskCache), "stable-v1") || strings.Contains(string(diskCache), "broken-v2") {
		t.Fatalf("disk cache not rolled back: %s err=%v", diskCache, err)
	}
}

func TestHasTokenPrice_ContextTiersAndReasoningAndLookupE2E(t *testing.T) {
	if (ModelPricing{}).HasTokenPrice() {
		t.Fatal("empty pricing must not have token price")
	}
	if (ModelPricing{OutputPricePerImage: 0.04}).HasTokenPrice() {
		t.Fatal("image-only pricing must not have token price")
	}
	if !(ModelPricing{ReasoningPricePerToken: 1e-6}).HasTokenPrice() {
		t.Fatal("reasoning-only pricing must have token price")
	}
	for _, tier := range []ContextPriceTier{
		{AboveInputTokens: 100000, InputPricePerToken: 2e-6},
		{AboveInputTokens: 100000, OutputPricePerToken: 8e-6},
		{AboveInputTokens: 100000, CacheReadPricePerToken: 0.5e-6},
		{AboveInputTokens: 100000, CacheCreationPricePerToken: 2.5e-6},
		{AboveInputTokens: 100000, ReasoningPricePerToken: 10e-6},
	} {
		if !(ModelPricing{ContextTiers: []ContextPriceTier{tier}}).HasTokenPrice() {
			t.Fatalf("tier %+v must satisfy HasTokenPrice", tier)
		}
	}

	// Catalog.Lookup -> CalculateCostWithBillingInput 端到端：基础价为 0、仅 ContextTiers 有正价的模型
	cat := NewCatalog(nil)
	if _, err := cat.loadModelsDev([]byte(`{
		"openai": {
			"models": {
				"tier-zero-base": {
					"cost": {
						"input": 0,
						"output": 0,
						"tiers": [
							{"tier": {"type": "context", "size": 100000}, "input": 2.0, "output": 8.0, "cache_read": 0.5, "cache_write": 2.5, "reasoning": 12.0}
						]
					}
				},
				"tier-only-no-base": {
					"cost": {
						"tiers": [
							{"tier": {"type": "context", "size": 50000}, "input": 1.0, "output": 4.0}
						]
					}
				}
			}
		}
	}`)); err != nil {
		t.Fatalf("loadModelsDev: %v", err)
	}
	// 同时在 LiteLLM 注入仅按图计费模型，确认不被误伤
	if err := cat.loadDefaults([]byte(`{
		"img-only-model": {"mode": "image_generation", "output_cost_per_image": 0.08},
		"img-token-mode-only-per-image": {"mode": "chat", "output_cost_per_image": 0.05}
	}`)); err != nil {
		t.Fatalf("loadDefaults: %v", err)
	}

	p, ok := cat.Lookup("tier-zero-base")
	if !ok {
		t.Fatal("tier-zero-base must be found by Lookup")
	}
	// 未达阈值：基础价 0，费用为 0
	under := CalculateCostWithBillingInput(p, UsageTokens{InputTokens: 50_000, OutputTokens: 1_000}, 1, 1, "", BillingInput{})
	if under.TotalCost != 0 || under.ActualCost != 0 {
		t.Fatalf("under threshold cost = %+v, want 0", under)
	}
	// 超过 100K 阈值：按档价计费（120K input + 1K output 含 400 reasoning + 10K cache_read + 5K cache_write）
	over := CalculateCostWithBillingInput(p, UsageTokens{
		InputTokens:         120_000,
		OutputTokens:        1_000,
		ReasoningTokens:     400,
		CacheReadTokens:     10_000,
		CacheCreationTokens: 5_000,
	}, 1, 1.5, "", BillingInput{})
	wantTotal := 120_000*2e-6 + 600*8e-6 + 400*12e-6 + 10_000*0.5e-6 + 5_000*2.5e-6
	if !approx(over.TotalCost, wantTotal) || !approx(over.ActualCost, wantTotal*1.5) {
		t.Fatalf("over threshold cost = %+v, want total=%v actual=%v", over, wantTotal, wantTotal*1.5)
	}

	p2, ok := cat.Lookup("tier-only-no-base")
	if !ok {
		t.Fatal("tier-only-no-base must be found by Lookup")
	}
	over2 := CalculateCostWithBillingInput(p2, UsageTokens{InputTokens: 60_000, OutputTokens: 1_000}, 1, 1, "", BillingInput{})
	if !approx(over2.TotalCost, 60_000*1e-6+1_000*4e-6) {
		t.Fatalf("tier-only-no-base cost = %+v", over2)
	}

	// 非 token / 仅按图模型不受影响
	if img, ok := cat.Lookup("img-only-model"); !ok || img.BillingMode != BillingModeImage || img.OutputPricePerImage != 0.08 {
		t.Fatalf("img-only-model = %+v ok=%v", img, ok)
	}
	if img2, ok := cat.Lookup("img-token-mode-only-per-image"); !ok || img2.OutputPricePerImage != 0.05 {
		t.Fatalf("img-token-mode-only-per-image = %+v ok=%v", img2, ok)
	}
}

func TestSyncNowPartialFailurePreservesModelsDevAndCacheHashValidation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/prices.json":
			http.Error(w, "litellm down", http.StatusBadGateway)
		case "/modelsdev.json":
			w.Header().Set("ETag", `"md-ok-1"`)
			_, _ = w.Write([]byte(`{"openai":{"models":{"md-partial-ok":{"cost":{"input":2,"output":4}}}}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	cat := NewCatalog(nil)
	cat.cfg = config.PricingConfig{
		Enabled:      true,
		RemoteURL:    srv.URL + "/prices.json",
		ModelsDevURL: srv.URL + "/modelsdev.json",
		DataDir:      dir,
	}
	cat.client = srv.Client()

	res, err := cat.SyncNow()
	if err != nil {
		t.Fatalf("partial success SyncNow should not discard models.dev result: err=%v res=%+v", err, res)
	}
	if res.LiteLLMSynced || res.LiteLLMError == "" {
		t.Fatalf("expected LiteLLM failure recorded independently: %+v", res)
	}
	if !res.ModelsDevSynced || !res.ModelsDevChanged || !res.Changed || res.ModelsDevModels != 1 {
		t.Fatalf("expected models.dev success preserved: %+v", res)
	}
	if p, ok := cat.Lookup("md-partial-ok"); !ok || p.InputPricePerToken != 2e-6 {
		t.Fatalf("md-partial-ok after partial sync = %+v ok=%v", p, ok)
	}

	// 验证落盘元数据带 sha256，篡改缓存文件后 loadModelsDevCached 拒绝加载并清空 ETag
	cachePath := filepath.Join(dir, modelsDevCacheFile)
	if err := os.WriteFile(cachePath, []byte(`{"openai":{"models":{"tampered":{"cost":{"input":9,"output":9}}}}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	cat2 := NewCatalog(nil)
	cat2.cfg = cat.cfg
	if err := cat2.loadModelsDevCached(); err == nil || !strings.Contains(err.Error(), "hash mismatch") {
		t.Fatalf("tampered cache err = %v, want hash mismatch", err)
	}
	if _, ok := cat2.Lookup("tampered"); ok {
		t.Fatal("tampered cache must not be loaded into memory")
	}
	if cat2.modelsDevETag != "" {
		t.Fatalf("etag must be cleared on hash mismatch, got %q", cat2.modelsDevETag)
	}
}
