package connector

import (
	"bytes"
	"encoding/json"
	"math"
	"strings"
)

// APIKeyItemValidation 指定单个上游密钥 JSON 条目必须满足的关键字段约束。
type APIKeyItemValidation struct {
	// RequireGroup 为 true 时（NewAPI），"group" 字段必须存在且为非 null 字符串（允许 ""）。
	RequireGroup bool
	// ValidateOptionalGroupID 为 true 时（Sub2API），"group_id" 允许省略或为 null，
	// 但若存在且非 null，则必须是正整数。
	ValidateOptionalGroupID bool
}

// APIKeyPageEnvelope 是上游密钥分页响应的结构化解析结果，保留字段存在性与非法分页标记。
type APIKeyPageEnvelope struct {
	RawItems  json.RawMessage
	HasItems  bool
	Total     int64
	Page      int
	PageSize  int
	Pages     int
	Malformed bool
}

// ParseAPIKeyPageEnvelope 解析上游密钥列表的 data JSON 对象：
//   - data 为空 / null / 非对象、缺少 items 或 total、items 不是数组、total < 0、
//     显式返回的 page/page_size <= 0 或 pages < 0 → 标记 Malformed=true，保留显式非法值不掩盖。
//   - 仅当 page / page_size / pages 字段缺失时才按请求参数或 total/page_size 推导。
func ParseAPIKeyPageEnvelope(body []byte, requestedPage, requestedPageSize int) (*APIKeyPageEnvelope, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return &APIKeyPageEnvelope{
			Page:      requestedPage,
			PageSize:  requestedPageSize,
			Pages:     1,
			Malformed: true,
		}, nil
	}
	if trimmed[0] != '{' {
		var anyVal any
		if err := json.Unmarshal(trimmed, &anyVal); err != nil {
			return nil, err
		}
		return &APIKeyPageEnvelope{
			Page:      requestedPage,
			PageSize:  requestedPageSize,
			Pages:     1,
			Malformed: true,
		}, nil
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &fields); err != nil {
		return nil, err
	}

	env := &APIKeyPageEnvelope{}

	if rawItems, ok := fields["items"]; ok {
		trimmedItems := bytes.TrimSpace(rawItems)
		if len(trimmedItems) > 0 && trimmedItems[0] == '[' {
			env.RawItems = trimmedItems
			env.HasItems = true
		} else {
			env.Malformed = true
		}
	} else {
		env.Malformed = true
	}

	if rawTotal, ok := fields["total"]; ok {
		if total, valid := decodeExplicitInt64(rawTotal); valid {
			env.Total = total
			if total < 0 {
				env.Malformed = true
			}
		} else {
			env.Malformed = true
		}
	} else {
		env.Malformed = true
	}

	if rawPage, ok := fields["page"]; ok {
		if p, valid := decodeExplicitInt(rawPage); valid {
			env.Page = p
			if p <= 0 {
				env.Malformed = true
			}
		} else {
			env.Malformed = true
		}
	} else {
		env.Page = requestedPage
	}

	if rawPageSize, ok := fields["page_size"]; ok {
		if ps, valid := decodeExplicitInt(rawPageSize); valid {
			env.PageSize = ps
			if ps <= 0 {
				env.Malformed = true
			}
		} else {
			env.Malformed = true
		}
	} else {
		env.PageSize = requestedPageSize
	}

	if rawPages, ok := fields["pages"]; ok {
		if pgs, valid := decodeExplicitInt(rawPages); valid {
			env.Pages = pgs
			if pgs < 0 {
				env.Malformed = true
			}
		} else {
			env.Malformed = true
		}
	} else if env.PageSize > 0 && env.Total >= 0 {
		env.Pages = calcPagesFromTotal(env.Total, env.PageSize)
	}

	return env, nil
}

func decodeExplicitInt(raw json.RawMessage) (int, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return 0, false
	}
	var v int
	if err := json.Unmarshal(trimmed, &v); err != nil {
		return 0, false
	}
	return v, true
}

func decodeExplicitInt64(raw json.RawMessage) (int64, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return 0, false
	}
	var v int64
	if err := json.Unmarshal(trimmed, &v); err != nil {
		return 0, false
	}
	return v, true
}

func calcPagesFromTotal(total int64, pageSize int) int {
	if pageSize <= 0 {
		pageSize = 20
	}
	pages := int(math.Ceil(float64(total) / float64(pageSize)))
	if pages < 1 {
		return 1
	}
	return pages
}

// ValidateAPIKeyItemsRaw 逐条校验 items 数组中的 JSON 对象及关键字段存在性。
// 返回所有可解析的 JSON 对象元素（跳过非对象项）与 malformed 标记（任一条目不满足约束即为 true）。
func ValidateAPIKeyItemsRaw(rawItems json.RawMessage, rules APIKeyItemValidation) ([]json.RawMessage, bool, error) {
	var elems []json.RawMessage
	if err := json.Unmarshal(rawItems, &elems); err != nil {
		return nil, true, err
	}
	objects := make([]json.RawMessage, 0, len(elems))
	malformed := false
	for _, elem := range elems {
		trimmed := bytes.TrimSpace(elem)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			malformed = true
			continue
		}
		objects = append(objects, trimmed)
		if !isValidAPIKeyItemObject(trimmed, rules) {
			malformed = true
		}
	}
	return objects, malformed, nil
}

func isValidAPIKeyItemObject(trimmed []byte, rules APIKeyItemValidation) bool {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &fields); err != nil || fields == nil {
		return false
	}
	rawID, hasID := fields["id"]
	if !hasID {
		return false
	}
	if id, ok := decodeExplicitInt64(rawID); !ok || id <= 0 {
		return false
	}
	rawName, hasName := fields["name"]
	if !hasName {
		return false
	}
	if name, ok := decodeExplicitString(rawName); !ok || strings.TrimSpace(name) == "" {
		return false
	}
	if rules.RequireGroup {
		rawGroup, hasGroup := fields["group"]
		if !hasGroup {
			return false
		}
		if _, ok := decodeExplicitString(rawGroup); !ok {
			return false
		}
	}
	if rules.ValidateOptionalGroupID {
		if rawGroupID, hasGroupID := fields["group_id"]; hasGroupID {
			trimmedGID := bytes.TrimSpace(rawGroupID)
			if len(trimmedGID) > 0 && !bytes.Equal(trimmedGID, []byte("null")) {
				if gid, ok := decodeExplicitInt64(trimmedGID); !ok || gid <= 0 {
					return false
				}
			}
		}
	}
	return true
}

func decodeExplicitString(raw json.RawMessage) (string, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || trimmed[0] != '"' {
		return "", false
	}
	var v string
	if err := json.Unmarshal(trimmed, &v); err != nil {
		return "", false
	}
	return v, true
}
