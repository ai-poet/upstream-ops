package gateway

import (
	"bufio"
	"bytes"
	"encoding/json"
	"strings"

	"github.com/bejix/upstream-ops/backend/gateway/pricing"
	"github.com/bejix/upstream-ops/backend/gateway/protocol"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// 本文件 usage 解析对齐 sub2api：
//   - openAIUsageFromGJSON / openAICacheReadTokensFromUsage / openAICacheCreationTokensFromUsage
//     (tmp/sub2api/backend/internal/service/openai_gateway_response_handling.go)
//   - stream_options.include_usage 强制打开
//     (tmp/sub2api/backend/internal/service/openai_gateway_chat_completions_raw.go)
//   - SSE 按「空行分事件」拼 data: 行，再抽 usage
//     (extractCCStreamUsage：末帧 usage 覆盖)

// ParseOpenAIUsage 从 OpenAI 兼容 JSON（含 stream chunk）解析 usage。
func ParseOpenAIUsage(body []byte) pricing.UsageTokens {
	body = bytes.TrimSpace(body)
	if len(body) == 0 {
		return pricing.UsageTokens{}
	}
	var raw map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		return pricing.UsageTokens{}
	}
	usageObj, toolUsage := openAIUsageObjects(raw)
	if usageObj == nil {
		if hasAnyTokenField(raw) {
			usageObj = raw
		} else {
			return pricing.UsageTokens{}
		}
	}
	out := parseUsageMapSub2API(usageObj)
	mergeOpenAIImageToolUsage(&out, toolUsage)
	return out
}

// openAIUsageObjects 兼容 Chat 顶层 usage 与 Responses 终态的 response.usage。
func openAIUsageObjects(raw map[string]any) (usage, imageToolUsage map[string]any) {
	usage, _ = raw["usage"].(map[string]any)
	toolUsage, _ := raw["tool_usage"].(map[string]any)
	if toolUsage != nil {
		imageToolUsage, _ = toolUsage["image_gen"].(map[string]any)
	}
	if usage != nil {
		return usage, imageToolUsage
	}
	if response, ok := raw["response"].(map[string]any); ok {
		usage, _ = response["usage"].(map[string]any)
		if usage != nil {
			if toolUsage, _ := response["tool_usage"].(map[string]any); toolUsage != nil {
				imageToolUsage, _ = toolUsage["image_gen"].(map[string]any)
			}
			return usage, imageToolUsage
		}
	}
	if data, ok := raw["data"].(map[string]any); ok {
		usage, _ = data["usage"].(map[string]any)
		if usage != nil {
			return usage, imageToolUsage
		}
		if response, ok := data["response"].(map[string]any); ok {
			usage, _ = response["usage"].(map[string]any)
			if toolUsage, _ := response["tool_usage"].(map[string]any); toolUsage != nil {
				imageToolUsage, _ = toolUsage["image_gen"].(map[string]any)
			}
		}
	}
	return usage, imageToolUsage
}

func mergeOpenAIImageToolUsage(out *pricing.UsageTokens, imageToolUsage map[string]any) {
	if out == nil || imageToolUsage == nil || out.ImageOutputTokens > 0 {
		return
	}
	if details, ok := imageToolUsage["output_tokens_details"].(map[string]any); ok {
		out.ImageOutputTokens = max0(mapInt(details, "image_tokens"))
	}
}

func hasAnyTokenField(m map[string]any) bool {
	for _, k := range []string{
		"prompt_tokens", "completion_tokens", "input_tokens", "output_tokens",
		"cache_read_input_tokens", "cached_tokens", "cache_read_tokens",
		"prompt_tokens_details", "input_tokens_details",
		"prompt_cache_hit_tokens",
	} {
		if _, ok := m[k]; ok {
			return true
		}
	}
	return false
}

// parseUsageMapSub2API 对齐 sub2api openAIUsageFromGJSON。
func parseUsageMapSub2API(u map[string]any) pricing.UsageTokens {
	out := pricing.UsageTokens{}

	// input: 优先 input_tokens，否则 prompt_tokens
	if v := mapInt(u, "input_tokens"); v != 0 {
		out.InputTokens = max0(v)
	} else {
		out.InputTokens = max0(mapInt(u, "prompt_tokens"))
	}
	// output: 优先 output_tokens，否则 completion_tokens
	if v := mapInt(u, "output_tokens"); v != 0 {
		out.OutputTokens = max0(v)
	} else {
		out.OutputTokens = max0(mapInt(u, "completion_tokens"))
	}

	out.CacheReadTokens = openAICacheReadTokensFromUsage(u)
	out.CacheCreationTokens = openAICacheCreationTokensFromUsage(u)

	// 图像输出 + 推理 token（展示用，费用含在 output 内，不与 output 互斥拆分）
	if d, ok := u["output_tokens_details"].(map[string]any); ok {
		out.ImageOutputTokens = max0(mapInt(d, "image_tokens"))
		out.ReasoningTokens = max0(mapInt(d, "reasoning_tokens"))
	}
	if d, ok := u["completion_tokens_details"].(map[string]any); ok {
		if out.ImageOutputTokens == 0 {
			out.ImageOutputTokens = max0(mapInt(d, "image_tokens"))
		}
		if out.ReasoningTokens == 0 {
			out.ReasoningTokens = max0(mapInt(d, "reasoning_tokens"))
		}
	}

	c5 := max0(mapInt(u, "cache_creation_5m_input_tokens", "cache_creation_5m_tokens"))
	c1h := max0(mapInt(u, "cache_creation_1h_input_tokens", "cache_creation_1h_tokens"))
	// Anthropic 把缓存写入按 TTL 拆在 cache_creation 里：1 小时缓存的单价比 5 分钟的高
	if cc, ok := u["cache_creation"].(map[string]any); ok {
		if c5 == 0 {
			c5 = max0(mapInt(cc, "ephemeral_5m_input_tokens"))
		}
		if c1h == 0 {
			c1h = max0(mapInt(cc, "ephemeral_1h_input_tokens"))
		}
	}
	out.CacheCreation5mTokens = c5
	out.CacheCreation1hTokens = c1h
	if out.CacheCreationTokens == 0 && (c5 > 0 || c1h > 0) {
		out.CacheCreationTokens = c5 + c1h
	}
	out.CacheCreation30mTokens, out.CacheCreation12hTokens = openAICacheCreationTTLTokensFromUsage(u, out.CacheCreationTokens)
	return out
}

// openAICacheCreationTTLTokensFromUsage 读取 {input,prompt}_tokens_details.cache_write_tokens_details
// 的 ttl_30m_tokens / ttl_12h_tokens。两桶必须都是非负整数且合计等于总写入，否则视为无拆分。
func openAICacheCreationTTLTokensFromUsage(u map[string]any, aggregate int) (int, int) {
	for _, key := range []string{"input_tokens_details", "prompt_tokens_details"} {
		d, ok := u[key].(map[string]any)
		if !ok {
			continue
		}
		details, ok := d["cache_write_tokens_details"].(map[string]any)
		if !ok {
			continue
		}
		short, okShort := details["ttl_30m_tokens"].(float64)
		long, okLong := details["ttl_12h_tokens"].(float64)
		if !okShort || !okLong || short < 0 || long < 0 || short != float64(int(short)) || long != float64(int(long)) ||
			int(short)+int(long) != aggregate {
			return 0, 0
		}
		return int(short), int(long)
	}
	return 0, 0
}

// openAICacheReadTokensFromUsage 对齐 sub2api：
// nested Exists 即返回（含 0）；否则再看扁平正数字段。
func openAICacheReadTokensFromUsage(u map[string]any) int {
	for _, key := range []string{"input_tokens_details", "prompt_tokens_details"} {
		if d, ok := u[key].(map[string]any); ok {
			if _, exists := d["cached_tokens"]; exists {
				return max0(mapInt(d, "cached_tokens"))
			}
		}
	}
	return firstPositiveInt(u,
		"cache_read_input_tokens",
		"cache_read_tokens",
		"cached_tokens",
		"prompt_cache_hit_tokens",
		"cache_hit_tokens",
	)
}

func openAICacheCreationTokensFromUsage(u map[string]any) int {
	for _, key := range []string{"input_tokens_details", "prompt_tokens_details"} {
		if d, ok := u[key].(map[string]any); ok {
			if _, exists := d["cache_write_tokens"]; exists {
				return max0(mapInt(d, "cache_write_tokens"))
			}
			if _, exists := d["cache_creation_tokens"]; exists {
				return max0(mapInt(d, "cache_creation_tokens"))
			}
		}
	}
	return firstPositiveInt(u,
		"cache_write_tokens",
		"cache_creation_input_tokens",
		"cache_write_input_tokens",
		"cache_creation_tokens",
	)
}

func max0(n int) int {
	if n < 0 {
		return 0
	}
	return n
}

func mapInt(m map[string]any, keys ...string) int {
	v, _ := mapIntPresent(m, keys...)
	return v
}

func mapIntPresent(m map[string]any, keys ...string) (int, bool) {
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch n := v.(type) {
		case float64:
			return int(n), true
		case int:
			return n, true
		case int64:
			return int(n), true
		case json.Number:
			if i, err := n.Int64(); err == nil {
				return int(i), true
			}
		case string:
			// 少数上游把数字当字符串
			var f float64
			if err := json.Unmarshal([]byte(n), &f); err == nil {
				return int(f), true
			}
		}
	}
	return 0, false
}

func firstPositiveInt(m map[string]any, keys ...string) int {
	for _, k := range keys {
		if n := mapInt(m, k); n > 0 {
			return n
		}
	}
	return 0
}

// ParseAnthropicUsage 从 Anthropic messages JSON 解析 usage。
func ParseAnthropicUsage(body []byte) pricing.UsageTokens {
	var raw map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		return pricing.UsageTokens{}
	}
	usageObj, _ := raw["usage"].(map[string]any)
	if usageObj == nil {
		return pricing.UsageTokens{}
	}
	u := parseUsageMapSub2API(usageObj)
	if u.InputTokens == 0 {
		u.InputTokens = max0(mapInt(usageObj, "input_tokens"))
	}
	if u.OutputTokens == 0 {
		u.OutputTokens = max0(mapInt(usageObj, "output_tokens"))
	}
	if u.CacheReadTokens == 0 {
		u.CacheReadTokens = max0(mapInt(usageObj, "cache_read_input_tokens"))
	}
	if u.CacheCreationTokens == 0 {
		u.CacheCreationTokens = max0(mapInt(usageObj, "cache_creation_input_tokens"))
	}
	return u
}

// ParseOpenAISSEUsage 从 OpenAI SSE 提取 usage（按事件块解析，末次 usage 覆盖）。
func ParseOpenAISSEUsage(stream []byte) pricing.UsageTokens {
	var last pricing.UsageTokens
	var has bool

	// 先按标准 SSE 事件（空行分隔）解析
	for _, eventData := range splitSSEDataPayloads(stream) {
		if eventData == "[DONE]" {
			continue
		}
		// 优先：chunk 含 usage 对象则整段覆盖（sub2api extractCCStreamUsage）
		if chunkHasUsage([]byte(eventData)) {
			last = ParseOpenAIUsage([]byte(eventData))
			has = true
			continue
		}
		u := ParseOpenAIUsage([]byte(eventData))
		if usageNonEmpty(u) {
			last = mergeUsagePreferNewer(last, u)
			has = true
		}
	}

	// 兜底：整包当 JSON（上游误返回非 SSE）
	if !has {
		u := ParseOpenAIUsage(stream)
		if usageNonEmpty(u) {
			return u
		}
	}
	// 再兜底：全文扫 "usage":{...} 最后一个对象
	if !has || (last.CacheReadTokens == 0 && last.InputTokens > 0) {
		if u := extractLastUsageObject(stream); usageNonEmpty(u) {
			if !has {
				return u
			}
			// 已有主字段时只补 cache
			if last.CacheReadTokens == 0 && u.CacheReadTokens > 0 {
				last.CacheReadTokens = u.CacheReadTokens
			}
			if last.CacheCreationTokens == 0 && u.CacheCreationTokens > 0 {
				last.CacheCreationTokens = u.CacheCreationTokens
			}
			if last.InputTokens == 0 && u.InputTokens > 0 {
				last.InputTokens = u.InputTokens
			}
			if last.OutputTokens == 0 && u.OutputTokens > 0 {
				last.OutputTokens = u.OutputTokens
			}
		}
	}
	return last
}

func usageNonEmpty(u pricing.UsageTokens) bool {
	return u.InputTokens > 0 || u.OutputTokens > 0 || u.CacheReadTokens > 0 ||
		u.CacheCreationTokens > 0 || u.ImageOutputTokens > 0 || u.ReasoningTokens > 0
}

// splitSSEDataPayloads 按 SSE 事件拆分，合并同一事件多行 data:。
func splitSSEDataPayloads(stream []byte) []string {
	var out []string
	var dataLines []string
	flush := func() {
		if len(dataLines) == 0 {
			return
		}
		out = append(out, strings.Join(dataLines, "\n"))
		dataLines = dataLines[:0]
	}
	sc := bufio.NewScanner(bytes.NewReader(stream))
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimRight(sc.Text(), "\r")
		if line == "" {
			flush()
			continue
		}
		if strings.HasPrefix(line, "data:") {
			dataLines = append(dataLines, strings.TrimSpace(strings.TrimPrefix(line, "data:")))
		}
		// 忽略 event:/id:/retry: 等
	}
	flush()
	// 若完全不像 SSE，尝试按行 data:
	if len(out) == 0 {
		sc = bufio.NewScanner(bytes.NewReader(stream))
		sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
		for sc.Scan() {
			line := sc.Text()
			if strings.HasPrefix(line, "data:") {
				p := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
				if p != "" {
					out = append(out, p)
				}
			}
		}
	}
	return out
}

func chunkHasUsage(payload []byte) bool {
	var raw map[string]any
	if err := json.Unmarshal(payload, &raw); err != nil {
		return false
	}
	usage, toolUsage := openAIUsageObjects(raw)
	return usage != nil || toolUsage != nil
}

// extractLastUsageObject 从原始流里找最后一个 "usage":{...} 并解析（容错异常 SSE）。
func extractLastUsageObject(stream []byte) pricing.UsageTokens {
	key := []byte(`"usage"`)
	idx := bytes.LastIndex(stream, key)
	if idx < 0 {
		return pricing.UsageTokens{}
	}
	// 找到 usage 后的 {
	rest := stream[idx+len(key):]
	brace := bytes.IndexByte(rest, '{')
	if brace < 0 {
		return pricing.UsageTokens{}
	}
	obj, ok := extractJSONObject(rest[brace:])
	if !ok {
		return pricing.UsageTokens{}
	}
	var usage map[string]any
	if err := json.Unmarshal(obj, &usage); err != nil {
		return pricing.UsageTokens{}
	}
	return parseUsageMapSub2API(usage)
}

func extractJSONObject(b []byte) ([]byte, bool) {
	if len(b) == 0 || b[0] != '{' {
		return nil, false
	}
	depth := 0
	inStr := false
	esc := false
	for i := 0; i < len(b); i++ {
		c := b[i]
		if inStr {
			if esc {
				esc = false
				continue
			}
			if c == '\\' {
				esc = true
				continue
			}
			if c == '"' {
				inStr = false
			}
			continue
		}
		switch c {
		case '"':
			inStr = true
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				return b[:i+1], true
			}
		}
	}
	return nil, false
}

func mergeUsagePreferNewer(prev, next pricing.UsageTokens) pricing.UsageTokens {
	out := prev
	if next.InputTokens > 0 {
		out.InputTokens = next.InputTokens
	}
	if next.OutputTokens > 0 {
		out.OutputTokens = next.OutputTokens
	}
	if next.CacheReadTokens > 0 {
		out.CacheReadTokens = next.CacheReadTokens
	}
	if next.CacheCreationTokens > 0 {
		out.CacheCreationTokens = next.CacheCreationTokens
	}
	if next.CacheCreation5mTokens > 0 {
		out.CacheCreation5mTokens = next.CacheCreation5mTokens
	}
	if next.CacheCreation1hTokens > 0 {
		out.CacheCreation1hTokens = next.CacheCreation1hTokens
	}
	if next.CacheCreation30mTokens > 0 {
		out.CacheCreation30mTokens = next.CacheCreation30mTokens
	}
	if next.CacheCreation12hTokens > 0 {
		out.CacheCreation12hTokens = next.CacheCreation12hTokens
	}
	if next.ImageOutputTokens > 0 {
		out.ImageOutputTokens = next.ImageOutputTokens
	}
	if next.ReasoningTokens > 0 {
		out.ReasoningTokens = next.ReasoningTokens
	}
	if !usageNonEmpty(next) {
		return prev
	}
	return out
}

// ParseAnthropicSSEUsage 从 Anthropic SSE 解析 usage。
func ParseAnthropicSSEUsage(stream []byte) pricing.UsageTokens {
	var out pricing.UsageTokens
	for _, payload := range splitSSEDataPayloads(stream) {
		if payload == "" {
			continue
		}
		var evt struct {
			Type    string `json:"type"`
			Message *struct {
				Usage map[string]any `json:"usage"`
			} `json:"message"`
			Usage map[string]any `json:"usage"`
		}
		if err := json.Unmarshal([]byte(payload), &evt); err != nil {
			out = mergeUsagePreferNewer(out, ParseOpenAIUsage([]byte(payload)))
			continue
		}
		switch evt.Type {
		case "message_start":
			if evt.Message != nil && evt.Message.Usage != nil {
				out = mergeUsagePreferNewer(out, parseUsageMapSub2API(evt.Message.Usage))
			}
		case "message_delta":
			if evt.Usage != nil {
				out = mergeUsagePreferNewer(out, parseUsageMapSub2API(evt.Usage))
			}
		default:
			if evt.Usage != nil {
				out = mergeUsagePreferNewer(out, parseUsageMapSub2API(evt.Usage))
			}
		}
	}
	return out
}

// ParseUsage 按协议与是否 SSE 统一解析 usage（gateway 转发落库入口）。
func ParseUsage(body []byte, stream bool, kind protocol.Kind) pricing.UsageTokens {
	k := protocol.NormalizeKind(kind)
	if k == protocol.KindGemini {
		if stream {
			return ParseGeminiStreamUsage(body)
		}
		return ParseGeminiUsage(body)
	}
	if stream {
		if k == protocol.KindAnthropic {
			return ParseAnthropicSSEUsage(body)
		}
		// OpenAI Chat / Responses / 其它：按 SSE 抽 usage（sub2api 同款）
		return ParseOpenAISSEUsage(body)
	}
	if k == protocol.KindAnthropic {
		return ParseAnthropicUsage(body)
	}
	return ParseOpenAIUsage(body)
}

// EnsureStreamUsageOption 对齐 sub2api ensureOpenAIChatStreamUsage：
// 强制 stream_options.include_usage=true（覆盖 false），保证末帧带完整 usage。
func EnsureStreamUsageOption(body []byte, stream bool) []byte {
	if !stream || !looksLikeJSONObject(body) {
		return body
	}
	cur := gjson.GetBytes(body, "stream")
	if cur.Type == gjson.False {
		return body
	}
	// 已经是 stream=true 且 include_usage=true 时不动（转发路径会调用两次）
	if cur.Type == gjson.True && gjson.GetBytes(body, "stream_options.include_usage").Type == gjson.True {
		return body
	}
	out := body
	var err error
	if cur.Type != gjson.True {
		if out, err = sjson.SetBytes(out, "stream", true); err != nil {
			return body
		}
	}
	// stream_options 不是对象（如 null）时整体换成对象
	if so := gjson.GetBytes(out, "stream_options"); so.Exists() && !so.IsObject() {
		if out, err = sjson.SetRawBytes(out, "stream_options", []byte(`{}`)); err != nil {
			return body
		}
	}
	if out, err = sjson.SetBytes(out, "stream_options.include_usage", true); err != nil {
		return body
	}
	return out
}

// GeminiUsageAccumulator 按 Gemini usageMetadata 原始字段跨帧累计用量，
// 结束时一次性换算为本 fork 的互斥桶约定，避免跨帧分散字段时重复扣缓存或漏算 reasoning。
// 支持 camelCase / snake_case，以及后续帧用显式 0 覆盖旧值。
type GeminiUsageAccumulator struct {
	prompt            int
	toolUsePrompt     int
	cached            int
	candidates        int
	thoughts          int
	imageOutputTokens int

	hasPrompt        bool
	hasToolUsePrompt bool
	hasCached        bool
	hasCandidates    bool
	hasThoughts      bool
	hasImageOutput   bool
	seen             bool
}

// HasUsage 是否已从至少一帧中解析到 usageMetadata 字段。
func (a *GeminiUsageAccumulator) HasUsage() bool {
	return a != nil && a.seen
}

// ToUsageTokens 将累计后的原始字段一次性转换为本 fork 的互斥桶：
//
//	input        = max(0, promptTokenCount + toolUsePromptTokenCount - cachedContentTokenCount)
//	output       = candidatesTokenCount + thoughtsTokenCount（思考按输出计费）
//	cache_read   = cachedContentTokenCount
//	reasoning    = thoughtsTokenCount
//	image_output = candidatesTokensDetails[modality=IMAGE].tokenCount
func (a *GeminiUsageAccumulator) ToUsageTokens() pricing.UsageTokens {
	if a == nil || !a.seen {
		return pricing.UsageTokens{}
	}
	return pricing.UsageTokens{
		InputTokens:       max0(a.prompt + a.toolUsePrompt - a.cached),
		OutputTokens:      a.candidates + a.thoughts,
		CacheReadTokens:   a.cached,
		ReasoningTokens:   a.thoughts,
		ImageOutputTokens: a.imageOutputTokens,
	}
}

// MergeMeta 合并单条 Gemini 响应 map（含 usageMetadata / usage_metadata）或直接传入的 usageMetadata map。
// 以「最新帧出现过的字段为准」更新原始计数（支持显式 0 覆盖旧值）。
func (a *GeminiUsageAccumulator) MergeMeta(raw map[string]any) bool {
	if a == nil || len(raw) == 0 {
		return false
	}
	um, _ := raw["usageMetadata"].(map[string]any)
	if um == nil {
		um, _ = raw["usage_metadata"].(map[string]any)
	}
	if um == nil {
		if hasGeminiUsageField(raw) {
			um = raw
		} else {
			return false
		}
	}
	updated := false
	if v, ok := mapIntPresent(um, "promptTokenCount", "prompt_token_count"); ok {
		a.prompt = max0(v)
		a.hasPrompt = true
		updated = true
	}
	if v, ok := mapIntPresent(um, "toolUsePromptTokenCount", "tool_use_prompt_token_count"); ok {
		a.toolUsePrompt = max0(v)
		a.hasToolUsePrompt = true
		updated = true
	}
	if v, ok := mapIntPresent(um, "cachedContentTokenCount", "cached_content_token_count"); ok {
		a.cached = max0(v)
		a.hasCached = true
		updated = true
	}
	if v, ok := mapIntPresent(um, "candidatesTokenCount", "candidates_token_count"); ok {
		a.candidates = max0(v)
		a.hasCandidates = true
		updated = true
	}
	if v, ok := mapIntPresent(um, "thoughtsTokenCount", "thoughts_token_count"); ok {
		a.thoughts = max0(v)
		a.hasThoughts = true
		updated = true
	}
	details, _ := um["candidatesTokensDetails"].([]any)
	if details == nil {
		details, _ = um["candidates_tokens_details"].([]any)
	}
	if details != nil {
		imgTokens := 0
		sawImage := false
		for _, item := range details {
			d, _ := item.(map[string]any)
			if modality, _ := d["modality"].(string); strings.EqualFold(modality, "IMAGE") {
				if v, ok := mapIntPresent(d, "tokenCount", "token_count"); ok {
					imgTokens += max0(v)
					sawImage = true
				}
			}
		}
		if sawImage {
			a.imageOutputTokens = imgTokens
			a.hasImageOutput = true
			updated = true
		}
	}
	if updated {
		a.seen = true
	}
	return updated
}

func hasGeminiUsageField(m map[string]any) bool {
	for _, k := range []string{
		"promptTokenCount", "prompt_token_count",
		"toolUsePromptTokenCount", "tool_use_prompt_token_count",
		"cachedContentTokenCount", "cached_content_token_count",
		"candidatesTokenCount", "candidates_token_count",
		"thoughtsTokenCount", "thoughts_token_count",
		"candidatesTokensDetails", "candidates_tokens_details",
	} {
		if _, ok := m[k]; ok {
			return true
		}
	}
	return false
}

// MergeFrame 合并单帧 JSON、JSON 数组、NDJSON 或 SSE 文本中的 Gemini usageMetadata。
func (a *GeminiUsageAccumulator) MergeFrame(data []byte) bool {
	if a == nil {
		return false
	}
	trim := bytes.TrimSpace(data)
	if len(trim) == 0 {
		return false
	}
	if a.mergeJSON(trim) {
		return true
	}
	updated := false
	if payloads := splitSSEDataPayloads(trim); len(payloads) > 0 {
		for _, payload := range payloads {
			if a.mergeJSON([]byte(payload)) {
				updated = true
			}
		}
		return updated
	}
	for _, line := range bytes.Split(trim, []byte("\n")) {
		if a.mergeJSON(line) {
			updated = true
		}
	}
	return updated
}

func (a *GeminiUsageAccumulator) mergeJSON(data []byte) bool {
	trim := bytes.TrimSpace(data)
	if len(trim) == 0 {
		return false
	}
	if trim[0] == '[' {
		var items []map[string]any
		if json.Unmarshal(trim, &items) != nil {
			return false
		}
		updated := false
		for _, item := range items {
			if a.MergeMeta(item) {
				updated = true
			}
		}
		return updated
	}
	if trim[0] != '{' {
		return false
	}
	var raw map[string]any
	if json.Unmarshal(trim, &raw) != nil {
		return false
	}
	return a.MergeMeta(raw)
}

// ParseGeminiUsage 解析 Gemini usageMetadata（JSON、JSON 数组或 SSE 缓冲），输出已扣减 cached 的互斥桶：
//
//	input  = max(0, promptTokenCount + toolUsePromptTokenCount - cachedContentTokenCount)
//	output = candidatesTokenCount + thoughtsTokenCount（思考按输出计费）
//	cache_read = cachedContentTokenCount；image_output = candidatesTokensDetails[modality=IMAGE].tokenCount
func ParseGeminiUsage(body []byte) pricing.UsageTokens {
	var acc GeminiUsageAccumulator
	acc.MergeFrame(body)
	return acc.ToUsageTokens()
}

// ParseGeminiStreamUsage 从 Gemini 流解析 usage：SSE（alt=sse）、JSON 数组，或旁路收集的逐行 data。
// usageMetadata 在流中是累计值，按原始字段跨帧合并后一次性计算互斥桶（不重复扣 cached）。
func ParseGeminiStreamUsage(stream []byte) pricing.UsageTokens {
	var acc GeminiUsageAccumulator
	acc.MergeFrame(stream)
	return acc.ToUsageTokens()
}
