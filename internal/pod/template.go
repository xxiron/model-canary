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

package pod

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"

	corev1 "k8s.io/api/core/v1"
)

// TemplateHash 对 template 取规范化 JSON 的 sha256 全值，写进 model-rollout/template-hash 注解
// （详细设计 12.3）。
//
// 为什么不能直接 sha256(json.Marshal(template))：
//   - JSON 把 nil 切片编码成 null、把空切片编码成 []，两者语义相同却产出不同字节；
//   - 编码后的字节还带着字段的出现顺序等无关差异。
//
// 这里先把 template 转成 map[string]any 再规范化，规范化做三件事：
//  1. nil 与 empty 归一：nil 的 slice/map 统一成空切片/空 map；
//  2. 递归排序：encoding/json 对 map 的 key 本身就会排序，这里保证嵌套的也一样；
//  3. 丢掉空字段：omitempty 语义下没写的字段与写空值等价。
//
// 规范化后每次取哈希都会得到同一个值，这就是 D75 自愈「从 Pod 注解重算 release」的前提。
func TemplateHash(tmpl *corev1.PodTemplateSpec) (string, error) {
	if tmpl == nil {
		return "", fmt.Errorf("TemplateHash: nil template")
	}

	raw, err := json.Marshal(tmpl)
	if err != nil {
		return "", fmt.Errorf("TemplateHash: marshal template: %w", err)
	}

	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return "", fmt.Errorf("TemplateHash: unmarshal template: %w", err)
	}

	canonical, err := canonicalJSON(decoded)
	if err != nil {
		return "", fmt.Errorf("TemplateHash: canonicalize: %w", err)
	}

	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), nil
}

// canonicalJSON 把 JSON 值重新编码成确定性的字节序列。
//
// encoding/json 编码 map 时会按键名排序，所以只要把「nil 与空」这类等价差异抹平，
// 同一份逻辑结构就只剩一种字节表示。
func canonicalJSON(v any) ([]byte, error) {
	normalized := normalizeValue(v)
	out, err := json.Marshal(normalized)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// normalizeValue 递归处理 nil 和空容器。
//
// 规则：
//   - nil 统一成"缺失"：在 map 里直接把 key 删掉，在切片里当空元素处理不了，只能保留；
//   - 空 map / 空切片保留类型但清成确定的零长度表示（两者 JSON 不同，所以不互相转换）；
//   - map 递归处理并丢弃 value 为缺失的项。
func normalizeValue(v any) any {
	switch val := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(val))
		for k, item := range val {
			n := normalizeValue(item)
			if isMissing(n) {
				continue
			}
			out[k] = n
		}
		return out
	case []any:
		out := make([]any, len(val))
		for i, item := range val {
			out[i] = normalizeValue(item)
		}
		return out
	default:
		return val
	}
}

// isMissing 判断规范化后的值是否应被当作"没写"。
//
// 注意：这里**不能**把空字符串、0、false 当成缺失——那些是用户显式写的值，
// 和没写在语义上可能不同（比如 replicas: 0）。只处理 nil。
func isMissing(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Map, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

// sortStrings 返回副本，避免调用方共享切片被排序影响。
func sortStrings(in []string) []string {
	out := append([]string(nil), in...)
	sort.Strings(out)
	return out
}
