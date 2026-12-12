/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package identity

import (
	"encoding/json"
	"reflect"
)

// canonicalJSON 把 JSON 值重新编码成确定性的字节序列。
//
// 为什么不能直接 sha256(json.Marshal(template))：
//   - nil 切片编码成 null、空切片编码成 []，两者语义相同却产出不同字节；
//   - 嵌套 map 的编码顺序虽然由 encoding/json 保证排序，但 nil/empty 差异不会被抹平。
//
// 这里先把 nil 归一成「没写」，再交给 encoding/json 编码，同一份逻辑结构只剩一种表示。
func canonicalJSON(value any) ([]byte, error) {
	return json.Marshal(normalizeValue(value))
}

// normalizeValue 递归丢弃 nil 与 nil 容器。
//
// 只处理 nil：空字符串、0、false 是用户显式写的值，和没写在语义上可能不同
// （比如 replicas: 0），不能当成缺失。
func normalizeValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		normalized := make(map[string]any, len(typed))
		for key, item := range typed {
			converted := normalizeValue(item)
			if isMissing(converted) {
				continue
			}
			normalized[key] = converted
		}
		return normalized
	case []any:
		normalized := make([]any, len(typed))
		for i, item := range typed {
			normalized[i] = normalizeValue(item)
		}
		return normalized
	default:
		return value
	}
}

// isMissing 判断规范化后的值是否应被当作「没写」。
func isMissing(value any) bool {
	if value == nil {
		return true
	}
	kind := reflect.ValueOf(value).Kind()
	switch kind {
	case reflect.Map, reflect.Slice:
		return reflect.ValueOf(value).IsNil()
	default:
		return false
	}
}
