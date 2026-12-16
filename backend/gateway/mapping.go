package gateway

import (
	"encoding/json"
	"sort"
	"strings"

	"github.com/bejix/upstream-ops/backend/gateway/protocol"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// ModelMap 模型名映射（客户端 → 上游）；键 "*" 表示通配。
type ModelMap map[string]string

// ParseModelMapping 解析 JSON 对象为 ModelMap。
func ParseModelMapping(raw string) ModelMap {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "{}" || raw == "null" {
		return nil
	}
	var anyMap map[string]any
	if err := json.Unmarshal([]byte(raw), &anyMap); err != nil {
		// 也尝试直接 string map
		var strMap map[string]string
		if err2 := json.Unmarshal([]byte(raw), &strMap); err2 != nil {
			return nil
		}
		return ModelMap(strMap)
	}
	out := make(ModelMap, len(anyMap))
	for k, v := range anyMap {
		switch t := v.(type) {
		case string:
			if strings.TrimSpace(t) != "" {
				out[k] = t
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// Resolve 按本映射解析客户端模型名（精确匹配优先，其次 "*"）。
func (m ModelMap) Resolve(requested string) (upstream string, mapped bool) {
	upstream = strings.TrimSpace(requested)
	if upstream == "" || len(m) == 0 {
		return upstream, false
	}
	if v, ok := m[upstream]; ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v), true
	}
	if v, ok := m["*"]; ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v), true
	}
	return upstream, false
}

// ResolveModelWithIntent 按多层映射把客户端模型名解析为上游模型名，每完成一层映射即解析并剥离推理后缀，
// 避免 A→B(high)、B→C 时第二层拿 B(high) 匹配失败。
// 若多层映射中出现后缀，后一层映射目标后缀覆盖前一层；chain 保留完整映射过程（如 "A->B(high)->C"）便于展示。
func ResolveModelWithIntent(requested string, maps ...map[string]string) (upstream string, chain string, intent protocol.ReasoningIntent) {
	raw := strings.TrimSpace(requested)
	if raw == "" {
		return "", "", protocol.ReasoningIntent{}
	}
	current, parsed := protocol.ParseReasoningSuffix(raw)
	if parsed.IsSet() {
		intent = parsed
	}
	parts := []string{raw}
	for _, m := range maps {
		next, ok := ModelMap(m).Resolve(current)
		if !ok {
			continue
		}
		parts = append(parts, next)
		nextBase, nextIntent := protocol.ParseReasoningSuffix(next)
		if nextIntent.IsSet() {
			intent = nextIntent
		}
		current = nextBase
	}
	if len(parts) == 1 {
		return current, "", intent
	}
	return current, strings.Join(parts, "->"), intent
}

// ResolveModel 按多层映射把客户端模型名解析为上游模型名（每层自动剥离推理后缀）。
// 优先精确匹配，其次 "*" 通配；无映射时返回剥离后缀后的原名。
// chain 记录 "A->B" 便于 usage 展示。
func ResolveModel(requested string, maps ...map[string]string) (upstream string, chain string) {
	upstream, chain, _ = ResolveModelWithIntent(requested, maps...)
	return upstream, chain
}

// modelMappingBase 去掉空白、Gemini models/ 前缀与推理后缀，返回基础模型名。
func modelMappingBase(m string) string {
	m = protocol.GeminiModelID(m)
	base, _ := protocol.ParseReasoningSuffix(m)
	return strings.TrimSpace(base)
}

func modelMappingBaseEqual(a, b string) bool {
	ba, bb := modelMappingBase(a), modelMappingBase(b)
	return ba != "" && strings.EqualFold(ba, bb)
}

// reverseMapUpstreamModels 把上游返回的模型名反向映射回客户端模型名，
// 兼容带推理后缀的映射目标（如 alias -> gemini-2.5-pro(high)）与多层映射（routeMapping -> groupMapping）。
// 命中显式别名时返回按字典序排序的全部别名；无别名命中时返回上游基础模型名本身。
func reverseMapUpstreamModels(upstreamModel string, routeMapping, groupMapping ModelMap) []string {
	m := strings.TrimSpace(upstreamModel)
	if m == "" {
		return nil
	}
	keySet := make(map[string]struct{}, len(routeMapping)+len(groupMapping))
	for k := range routeMapping {
		if k = strings.TrimSpace(k); k != "" && k != "*" {
			keySet[k] = struct{}{}
		}
	}
	for k := range groupMapping {
		if k = strings.TrimSpace(k); k != "" && k != "*" {
			keySet[k] = struct{}{}
		}
	}
	if len(keySet) == 0 {
		return []string{m}
	}
	keys := make([]string, 0, len(keySet))
	for k := range keySet {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var aliases []string
	for _, alias := range keys {
		resolved, _ := ResolveModel(alias, routeMapping, groupMapping)
		if modelMappingBaseEqual(resolved, m) {
			aliases = append(aliases, alias)
		}
	}
	if len(aliases) > 0 {
		return aliases
	}
	return []string{m}
}

// matchGroupModelID 在组对外模型列表里查找单模型（兼容 models/ 前缀与推理后缀）：
// 精确匹配优先；否则按剥离推理后缀后的基础名匹配（同时兼容列表项带后缀的情况）。
// 返回 (对外展示 ID, baseModelId, 是否命中)。
func matchGroupModelID(ids []string, rawID string) (matchedID, baseModelID string, ok bool) {
	id := protocol.GeminiModelID(rawID)
	if id == "" {
		return "", "", false
	}
	for _, m := range ids {
		if m == id {
			base := modelMappingBase(m)
			if base == "" {
				base = m
			}
			return m, base, true
		}
	}
	if base, intent := protocol.ParseReasoningSuffix(id); intent.IsSet() && base != "" {
		for _, m := range ids {
			if m == base || modelMappingBase(m) == base {
				return id, base, true
			}
		}
	}
	for _, m := range ids {
		if modelMappingBase(m) == id {
			return id, id, true
		}
	}
	return "", "", false
}

// RewriteModelInBody 若 body 是 JSON 对象则改写 model 字段（原地替换，不重新编码整个 body）。
func RewriteModelInBody(body []byte, upstreamModel string) []byte {
	if len(body) == 0 || strings.TrimSpace(upstreamModel) == "" || !looksLikeJSONObject(body) {
		return body
	}
	if cur := gjson.GetBytes(body, "model"); cur.Type == gjson.String && cur.Str == upstreamModel {
		return body
	}
	out, err := sjson.SetBytes(body, "model", upstreamModel)
	if err != nil {
		return body
	}
	return out
}

// ExtractModelFromBody 从 JSON 请求体取 model。
func ExtractModelFromBody(body []byte) string {
	if !looksLikeJSONObject(body) {
		return ""
	}
	if r := gjson.GetBytes(body, "model"); r.Type == gjson.String {
		return strings.TrimSpace(r.Str)
	}
	return ""
}

// ExtractStreamFlag 从请求体判断是否 stream。
func ExtractStreamFlag(body []byte) bool {
	return looksLikeJSONObject(body) && gjson.GetBytes(body, "stream").Type == gjson.True
}

// ExtractMetaFromBody 提取 service_tier / reasoning_effort（尽力而为）。
// reasoning_effort 提取优先级对齐 sub2api：
//  0. 模型名括号后缀（如 gpt-5(high)、claude-sonnet-4-6(16384)）优先于 body 参数
//  1. reasoning.effort（Responses / Codex 嵌套）
//  2. reasoning_effort（Chat Completions 扁平）
//  3. output_config.effort（Claude / Claude Code）
//  4. Gemini generationConfig.thinkingConfig
//  5. 模型名末段推导（如 gpt-5-high / o3-xhigh）
//  6. 国产 thinking 开启但无档位时默认 "high"（见 ApplyThinkingEnabledEffortFallback；
//     此处仅用 body.model 做初判，路由映射后的上游模型在转发路径再补一次）
func ExtractMetaFromBody(body []byte) (serviceTier, reasoningEffort string) {
	f := scanRequestFacts("", body)
	return f.serviceTier, f.reasoningEffort
}

// bodyHasThinkingEnabled 检测入站 body 是否开启 thinking（Anthropic / 国产兼容）。
// 对齐 sub2api：thinking.type 为 enabled 或 adaptive。
func bodyHasThinkingEnabled(body []byte) bool {
	if !looksLikeJSONObject(body) {
		return false
	}
	typ := strings.ToLower(strings.TrimSpace(gjson.GetBytes(body, "thinking.type").String()))
	return typ == "enabled" || typ == "adaptive"
}

// ApplyThinkingEnabledEffortFallback 对齐 sub2api ApplyThinkingEnabledFallback：
// 已有 effort 不覆盖；thinking 未开不填；仅国产 passback-required 模型族默认 "high"。
// modelCandidates 按优先级尝试（通常 upstreamModel, requestedModel）。
func ApplyThinkingEnabledEffortFallback(effort string, thinkingEnabled bool, modelCandidates ...string) string {
	if strings.TrimSpace(effort) != "" {
		return effort
	}
	if !thinkingEnabled {
		return ""
	}
	for _, m := range modelCandidates {
		if e := defaultEffortForThinkingEnabled(m); e != "" {
			return e
		}
	}
	return ""
}

// defaultEffortForThinkingEnabled 对齐 sub2api DefaultEffortForThinkingEnabled。
// Kimi/GLM/MiniMax/Qwen-thinking 等无 effort 档位的国产模型，thinking 开启时 usage 记 "high"；
// DeepSeek 虽属 passback 族但有原生 reasoning_effort，不注入默认值。
func defaultEffortForThinkingEnabled(model string) string {
	if !isPassbackRequiredThinkingModel(model) {
		return ""
	}
	id := modelIDBase(model)
	if strings.HasPrefix(id, "deepseek-") {
		return ""
	}
	return "high"
}

// isPassbackRequiredThinkingModel 对齐 sub2api ResolveThinkingProtocol == PassbackRequired。
func isPassbackRequiredThinkingModel(model string) bool {
	id := modelIDBase(model)
	if id == "" {
		return false
	}
	switch {
	case strings.HasPrefix(id, "deepseek-"),
		strings.HasPrefix(id, "kimi-"),
		strings.HasPrefix(id, "moonshot-"),
		strings.HasPrefix(id, "glm-"):
		return true
	}
	// MiniMax M 系列：minimax-m2 / minimax-m2.5 等
	if strings.HasPrefix(id, "minimax-m") {
		return true
	}
	// Qwen thinking 变体：qwen-/qwen2-/qwen3-/qwen4- + 含 -thinking
	if (strings.HasPrefix(id, "qwen-") ||
		strings.HasPrefix(id, "qwen2-") ||
		strings.HasPrefix(id, "qwen3-") ||
		strings.HasPrefix(id, "qwen4-")) && strings.Contains(id, "-thinking") {
		return true
	}
	return false
}

// modelIDBase 取 provider/model 的最后一段并 lower。
func modelIDBase(model string) string {
	id := strings.TrimSpace(model)
	if id == "" {
		return ""
	}
	if strings.Contains(id, "/") {
		parts := strings.Split(id, "/")
		id = parts[len(parts)-1]
	}
	return strings.ToLower(strings.TrimSpace(id))
}

// normalizeOpenAIReasoningEffort 对齐 sub2api：仅保留已知档位；
// none/minimal 记空；x-high/x_high/extrahigh/max → xhigh。
func normalizeOpenAIReasoningEffort(raw string) string {
	value := strings.ToLower(strings.TrimSpace(raw))
	if value == "" {
		return ""
	}
	value = strings.NewReplacer("-", "", "_", "", " ", "").Replace(value)
	switch value {
	case "none", "minimal":
		return ""
	case "low", "medium", "high":
		return value
	case "xhigh", "extrahigh", "max":
		return "xhigh"
	default:
		return ""
	}
}

// normalizeClaudeOutputEffort 对齐 sub2api NormalizeClaudeOutputEffort：
// Claude 的 output_config.effort 允许 max（与 OpenAI 归一到 xhigh 不同）。
func normalizeClaudeOutputEffort(raw string) string {
	value := strings.ToLower(strings.TrimSpace(raw))
	if value == "" {
		return ""
	}
	value = strings.NewReplacer("-", "", "_", "", " ", "").Replace(value)
	switch value {
	case "low", "medium", "high", "xhigh", "max":
		return value
	case "extrahigh":
		return "xhigh"
	default:
		return ""
	}
}

// deriveReasoningEffortFromModel 从模型名末段推导 effort（如 o3-high、gpt-5-xhigh）。
// 对齐 sub2api deriveOpenAIReasoningEffortFromModel：取 path 最后一段，再按 -/_/空格拆分取末 token。
func deriveReasoningEffortFromModel(model string) string {
	modelID := strings.TrimSpace(model)
	if modelID == "" {
		return ""
	}
	if strings.Contains(modelID, "/") {
		parts := strings.Split(modelID, "/")
		modelID = parts[len(parts)-1]
	}
	parts := strings.FieldsFunc(strings.ToLower(modelID), func(r rune) bool {
		switch r {
		case '-', '_', ' ':
			return true
		default:
			return false
		}
	})
	if len(parts) == 0 {
		return ""
	}
	return normalizeOpenAIReasoningEffort(parts[len(parts)-1])
}
