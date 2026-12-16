package pricing

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/config"
)

// models.dev（https://models.dev，MIT，见 models_dev_LICENSE）是网关统一的官方参考价来源。
//
// 只收录原厂平台的价格，按下面的顺序决定同名模型归属（alibaba 会转售其它家的模型，放最后）。
// 不在转售平台之间投票，也不取最便宜的一家。
var modelsDevFirstPartyProviders = []string{
	"openai", "anthropic", "google", "xai", "deepseek",
	"mistral", "moonshotai", "zhipuai", "minimax", "alibaba",
}

// 内置快照：原厂平台中有价格的模型，仅保留 cost/status 字段。
// 刷新方式见 README.md。
//
//go:embed models_dev_snapshot.json
var modelsDevSnapshotJSON []byte

const (
	modelsDevCacheFile = "models_dev_prices.json"
	modelsDevETagFile  = "models_dev_prices.etag"
	// modelsDevMaxBytes 完整 api.json 2026-12 约 7MB，留足增长空间。
	modelsDevMaxBytes = 64 << 20
)

type modelsDevTier struct {
	Input      *float64 `json:"input,omitempty"`
	Output     *float64 `json:"output,omitempty"`
	CacheRead  *float64 `json:"cache_read,omitempty"`
	CacheWrite *float64 `json:"cache_write,omitempty"`
	Reasoning  *float64 `json:"reasoning,omitempty"`
	Tier       struct {
		Type string `json:"type"`
		Size int    `json:"size"`
	} `json:"tier"`
}

// modelsDevCost 单位：美元 / 百万 token。
type modelsDevCost struct {
	Input       *float64        `json:"input,omitempty"`
	Output      *float64        `json:"output,omitempty"`
	CacheRead   *float64        `json:"cache_read,omitempty"`
	CacheWrite  *float64        `json:"cache_write,omitempty"`
	Reasoning   *float64        `json:"reasoning,omitempty"`
	InputAudio  *float64        `json:"input_audio,omitempty"`
	OutputAudio *float64        `json:"output_audio,omitempty"`
	Tiers       []modelsDevTier `json:"tiers,omitempty"`
}

type modelsDevModel struct {
	Cost   *modelsDevCost `json:"cost,omitempty"`
	Status string         `json:"status,omitempty"`
}

type modelsDevProvider struct {
	Models map[string]modelsDevModel `json:"models"`
}

// trimModelsDev 从完整 api.json（或已裁剪的快照）取出原厂平台的有价模型。
func trimModelsDev(body []byte) (map[string]modelsDevProvider, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, err
	}
	out := make(map[string]modelsDevProvider, len(modelsDevFirstPartyProviders))
	total := 0
	for _, id := range modelsDevFirstPartyProviders {
		data, ok := raw[id]
		if !ok {
			continue
		}
		var p modelsDevProvider
		if err := json.Unmarshal(data, &p); err != nil {
			return nil, fmt.Errorf("provider %s: %w", id, err)
		}
		models := make(map[string]modelsDevModel, len(p.Models))
		for name, m := range p.Models {
			if m.Cost == nil {
				continue
			}
			if (m.Cost.Input == nil || m.Cost.Output == nil) && !modelsDevCostHasAnyPrice(m.Cost) {
				continue
			}
			models[name] = modelsDevModel{Cost: m.Cost, Status: m.Status}
		}
		out[id] = modelsDevProvider{Models: models}
		total += len(models)
	}
	if total == 0 {
		return nil, errors.New("no first-party priced models")
	}
	return out, nil
}

// buildModelsDevIndex 以小写模型 ID 为键；同名时按原厂顺序取第一个，已弃用的条目让位给未弃用的。
func buildModelsDevIndex(providers map[string]modelsDevProvider) map[string]ModelPricing {
	index := map[string]ModelPricing{}
	deprecated := map[string]bool{}
	for _, provider := range modelsDevFirstPartyProviders {
		p, ok := providers[provider]
		if !ok {
			continue
		}
		names := make([]string, 0, len(p.Models))
		for name := range p.Models {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			m := p.Models[name]
			key := strings.ToLower(strings.TrimSpace(name))
			isDeprecated := strings.EqualFold(m.Status, "deprecated")
			if _, exists := index[key]; exists && (isDeprecated || !deprecated[key]) {
				continue
			}
			index[key] = modelsDevPricing(provider, name, m.Cost)
			deprecated[key] = isDeprecated
		}
	}
	return index
}

func perToken(v *float64) float64 {
	if v == nil {
		return 0
	}
	return *v / 1e6
}

func positivePtr(v *float64) bool {
	return v != nil && *v > 0
}

func modelsDevCostHasAnyPrice(cost *modelsDevCost) bool {
	if cost == nil {
		return false
	}
	if positivePtr(cost.Input) || positivePtr(cost.Output) ||
		positivePtr(cost.CacheRead) || positivePtr(cost.CacheWrite) ||
		positivePtr(cost.Reasoning) {
		return true
	}
	for _, t := range cost.Tiers {
		if t.Tier.Type != "context" || t.Tier.Size <= 0 {
			continue
		}
		if positivePtr(t.Input) || positivePtr(t.Output) ||
			positivePtr(t.CacheRead) || positivePtr(t.CacheWrite) ||
			positivePtr(t.Reasoning) {
			return true
		}
	}
	return false
}

func modelsDevPricing(provider, name string, cost *modelsDevCost) ModelPricing {
	p := ModelPricing{
		ModelName:                  strings.ToLower(name),
		Source:                     PriceSourceModelsDev + ":" + provider + "/" + name,
		BillingMode:                BillingModeToken,
		InputPricePerToken:         perToken(cost.Input),
		OutputPricePerToken:        perToken(cost.Output),
		CacheReadPricePerToken:     perToken(cost.CacheRead),
		CacheCreationPricePerToken: perToken(cost.CacheWrite),
		ReasoningPricePerToken:     perToken(cost.Reasoning),
	}
	for _, t := range cost.Tiers {
		if t.Tier.Type != "context" || t.Tier.Size <= 0 {
			continue
		}
		p.ContextTiers = append(p.ContextTiers, ContextPriceTier{
			AboveInputTokens:           t.Tier.Size,
			InputPricePerToken:         perToken(t.Input),
			OutputPricePerToken:        perToken(t.Output),
			CacheReadPricePerToken:     perToken(t.CacheRead),
			CacheCreationPricePerToken: perToken(t.CacheWrite),
			ReasoningPricePerToken:     perToken(t.Reasoning),
		})
	}
	sort.Slice(p.ContextTiers, func(i, j int) bool {
		return p.ContextTiers[i].AboveInputTokens < p.ContextTiers[j].AboveInputTokens
	})
	return p
}

// loadModelsDev 解析并整体替换内存索引；解析失败或没有原厂价格时保留旧索引。
func (c *Catalog) loadModelsDev(body []byte) (map[string]modelsDevProvider, error) {
	providers, err := trimModelsDev(body)
	if err != nil {
		return nil, err
	}
	index := buildModelsDevIndex(providers)
	c.mu.Lock()
	c.modelsDev = index
	c.mu.Unlock()
	return providers, nil
}

type modelsDevETagMeta struct {
	URL    string `json:"url"`
	ETag   string `json:"etag"`
	SHA256 string `json:"sha256,omitempty"`
}

func parseModelsDevETagFile(raw []byte) (meta modelsDevETagMeta, structured bool) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return modelsDevETagMeta{}, false
	}
	if strings.HasPrefix(trimmed, "{") {
		var parsed modelsDevETagMeta
		if err := json.Unmarshal([]byte(trimmed), &parsed); err == nil {
			parsed.URL = strings.TrimSpace(parsed.URL)
			parsed.ETag = strings.TrimSpace(parsed.ETag)
			parsed.SHA256 = strings.TrimSpace(parsed.SHA256)
			return parsed, true
		}
	}
	return modelsDevETagMeta{ETag: trimmed}, false
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

// loadModelsDevCached 读取上次同步落盘的裁剪数据与 ETag（校验来源 URL 元数据，不匹配时不复用旧缓存与旧 ETag）。
func (c *Catalog) loadModelsDevCached() error {
	c.runMu.Lock()
	cfg := c.cfg
	c.runMu.Unlock()

	targetURL := strings.TrimSpace(cfg.ModelsDevURL)
	dataDir := cfg.DataDir
	cachePath := filepath.Join(dataDir, modelsDevCacheFile)
	etagPath := filepath.Join(dataDir, modelsDevETagFile)

	var (
		meta       modelsDevETagMeta
		structured bool
		hasETag    bool
	)
	if rawETag, err := os.ReadFile(etagPath); err == nil {
		meta, structured = parseModelsDevETagFile(rawETag)
		hasETag = true
	}

	if structured {
		// 新格式含来源 URL：URL 变化时不复用旧缓存索引与旧 ETag
		if targetURL != "" && meta.URL != targetURL {
			c.mu.Lock()
			c.modelsDevETag = ""
			c.modelsDevETagURL = ""
			c.modelsDevCacheDir = ""
			c.mu.Unlock()
			return nil
		}
	} else if targetURL != "" && targetURL != config.DefaultModelsDevURL {
		// 旧纯文本 ETag 文件或无 URL 元数据：配置了非默认 URL 时不复用，防止跨来源污染
		c.mu.Lock()
		c.modelsDevETag = ""
		c.modelsDevETagURL = ""
		c.modelsDevCacheDir = ""
		c.mu.Unlock()
		return nil
	}

	body, err := os.ReadFile(cachePath)
	if err != nil {
		c.mu.Lock()
		c.modelsDevETag = ""
		c.modelsDevETagURL = ""
		c.modelsDevCacheDir = ""
		c.mu.Unlock()
		return err
	}
	if structured && meta.SHA256 != "" {
		sum := sha256.Sum256(body)
		if !strings.EqualFold(fmt.Sprintf("%x", sum), meta.SHA256) {
			c.mu.Lock()
			c.modelsDevETag = ""
			c.modelsDevETagURL = ""
			c.modelsDevCacheDir = ""
			c.mu.Unlock()
			return errors.New("cached models.dev content hash mismatch")
		}
	}
	providers, err := trimModelsDev(body)
	if err != nil {
		return fmt.Errorf("parse cached models.dev prices: %w", err)
	}
	index := buildModelsDevIndex(providers)

	c.mu.Lock()
	c.modelsDev = index
	if structured && hasETag && meta.URL == targetURL {
		c.modelsDevETag = meta.ETag
		c.modelsDevETagURL = targetURL
		c.modelsDevCacheDir = dataDir
	} else {
		// 向后兼容旧纯文本 ETag 文件：缓存可加载，但不复用未绑定 URL 的旧 ETag（下次同步自动升级为 JSON 元数据）
		c.modelsDevETag = ""
		c.modelsDevETagURL = ""
		c.modelsDevCacheDir = ""
	}
	c.mu.Unlock()
	return nil
}

// syncModelsDev 条件请求 models.dev：304 不动；200 解析并原子落盘成功后才热替换内存索引与 ETag。
func (c *Catalog) syncModelsDev(parent context.Context) error {
	c.runMu.Lock()
	cfg, client := c.cfg, c.client
	c.runMu.Unlock()
	_, err := c.syncModelsDevWithClient(parent, cfg, client)
	return err
}

func (c *Catalog) syncModelsDevWithClient(parent context.Context, cfg config.PricingConfig, client *http.Client) (bool, error) {
	c.modelsDevSyncMu.Lock()
	defer c.modelsDevSyncMu.Unlock()

	targetURL := strings.TrimSpace(cfg.ModelsDevURL)
	if !cfg.Enabled || targetURL == "" || client == nil {
		return false, nil
	}

	// 来源 URL 或缓存目录变化时，不复用内存中的旧 ETag
	c.mu.Lock()
	if c.modelsDevETagURL != targetURL || c.modelsDevCacheDir != cfg.DataDir {
		c.modelsDevETag = ""
		c.modelsDevETagURL = ""
		c.modelsDevCacheDir = ""
	}
	etag := c.modelsDevETag
	c.mu.Unlock()

	ctx, cancel := context.WithTimeout(parent, 60*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return false, err
	}
	if etag != "" {
		req.Header.Set("If-None-Match", etag)
	}
	resp, err := client.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusNotModified:
		return false, nil
	case http.StatusOK:
	default:
		return false, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, modelsDevMaxBytes+1))
	if err != nil {
		return false, err
	}
	if len(body) > modelsDevMaxBytes {
		return false, fmt.Errorf("response exceeds %d bytes", modelsDevMaxBytes)
	}
	providers, err := trimModelsDev(body)
	if err != nil {
		return false, fmt.Errorf("parse models.dev: %w", err)
	}
	index := buildModelsDevIndex(providers)
	trimmed, err := json.Marshal(providers)
	if err != nil {
		return false, err
	}
	newETag := strings.TrimSpace(resp.Header.Get("ETag"))
	cacheSum := sha256.Sum256(trimmed)
	metaBytes, err := json.Marshal(modelsDevETagMeta{
		URL:    targetURL,
		ETag:   newETag,
		SHA256: fmt.Sprintf("%x", cacheSum),
	})
	if err != nil {
		return false, err
	}
	metaBytes = append(metaBytes, '\n')

	cachePath := filepath.Join(cfg.DataDir, modelsDevCacheFile)
	etagPath := filepath.Join(cfg.DataDir, modelsDevETagFile)
	prevCache, prevCacheErr := os.ReadFile(cachePath)

	// 先原子写缓存与 ETag 元数据，全部成功后再替换内存索引与 ETag，确保盘上缓存与内存一致。
	if err := writeFileAtomic(cachePath, trimmed, 0o644); err != nil {
		return false, fmt.Errorf("write models.dev cache: %w", err)
	}
	if err := writeFileAtomic(etagPath, metaBytes, 0o644); err != nil {
		if prevCacheErr == nil {
			_ = writeFileAtomic(cachePath, prevCache, 0o644)
		} else if errors.Is(prevCacheErr, os.ErrNotExist) {
			_ = os.Remove(cachePath)
		}
		return false, fmt.Errorf("write models.dev etag: %w", err)
	}

	c.mu.Lock()
	c.modelsDev = index
	c.modelsDevETag = newETag
	c.modelsDevETagURL = targetURL
	c.modelsDevCacheDir = cfg.DataDir
	c.mu.Unlock()
	return true, nil
}

// lookupModelsDev 调用方须持有 c.mu 读锁。
func (c *Catalog) lookupModelsDev(variants []string) (ModelPricing, bool) {
	for _, v := range variants {
		if p, ok := c.modelsDev[v]; ok && p.HasTokenPrice() {
			return p, true
		}
	}
	return ModelPricing{}, false
}

// fillMissingPricing 以 models.dev 记录为主，只用 LiteLLM 补它没有的字段
// （priority 价、1h 缓存写、图片 token 价；以及 models.dev 缺失的缓存读写价）。
func fillMissingPricing(primary, extra ModelPricing) ModelPricing {
	filled := false
	fill := func(dst *float64, src float64) {
		if *dst == 0 && src > 0 {
			*dst = src
			filled = true
		}
	}
	fill(&primary.InputPricePerTokenPriority, extra.InputPricePerTokenPriority)
	fill(&primary.OutputPricePerTokenPriority, extra.OutputPricePerTokenPriority)
	fill(&primary.CacheCreationPricePerTokenPriority, extra.CacheCreationPricePerTokenPriority)
	fill(&primary.CacheReadPricePerTokenPriority, extra.CacheReadPricePerTokenPriority)
	fill(&primary.CacheCreationPricePerToken, extra.CacheCreationPricePerToken)
	fill(&primary.CacheCreation1hPricePerToken, extra.CacheCreation1hPricePerToken)
	fill(&primary.CacheReadPricePerToken, extra.CacheReadPricePerToken)
	fill(&primary.ImageInputPricePerToken, extra.ImageInputPricePerToken)
	fill(&primary.ImageOutputPricePerToken, extra.ImageOutputPricePerToken)
	fill(&primary.ReasoningPricePerToken, extra.ReasoningPricePerToken)
	if len(primary.ContextTiers) == 0 && primary.LongContextInputThreshold == 0 && extra.LongContextInputThreshold > 0 {
		primary.LongContextInputThreshold = extra.LongContextInputThreshold
		primary.LongContextInputMultiplier = extra.LongContextInputMultiplier
		primary.LongContextOutputMultiplier = extra.LongContextOutputMultiplier
		primary.LongContextThresholdInclusive = extra.LongContextThresholdInclusive
		filled = true
	}
	if filled {
		primary.Source += "+" + PriceSourceLiteLLM
	}
	return primary
}
