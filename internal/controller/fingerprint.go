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

package controller

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/xxiron/model-rollout/api/v1alpha1"
	"github.com/xxiron/model-rollout/internal/pod"
)

// 本文件是详细设计 12.3 的 spec 指纹。
//
// 硬规则：指纹**只覆盖 revision 和 template 两个字段**。
// replicas 单独用 status.observedReplicas 比对；servicePort 这类只影响 Service 的字段也不算。
// 两个维度分开判，混在一个指纹里会让扩缩容被当成发布意图，先按新副本数把旧版本扩容，
// 把 surge 需要的那份显存吃掉，进 Preflight 必然判不够（详细设计 4.1）。
//
// 指纹的字段范围必须和 lastFailedFingerprint 完全一致，否则两边永远比不出结果。

// specFingerprintInput 是指纹的唯一原像。
//
// 单独定义这个结构体（而不是直接 hash 整个 spec）是为了让「指纹覆盖哪些字段」这件事
// 在类型层面就写死：想往指纹里加字段，必须先改这里，review 时一眼能看见。
// 详细设计 12.3 明确它只含这两个字段。
type specFingerprintInput struct {
	Revision string          `json:"revision"`
	Template json.RawMessage `json:"template"`
}

// SpecFingerprint 返回 spec 的指纹，sha256 全 64 位十六进制（详细设计 12.3）。
//
// 算法：把 revision 和 template 规范序列化成 JSON，再取 sha256。
// template 的规范化复用 internal/pod.TemplateHash 那套逻辑（丢 nil、排序 key），
// 保证字段顺序和 map 遍历顺序都不影响结果——否则同一个 spec 每轮都会算出新指纹，
// 发布会被无休止地重新触发。
func SpecFingerprint(spec v1alpha1.ModelRolloutSpec) (string, error) {
	tmpl, err := spec.PodTemplate()
	if err != nil {
		return "", fmt.Errorf("SpecFingerprint: parse template: %w", err)
	}
	if tmpl == nil {
		return "", fmt.Errorf("SpecFingerprint: spec.template is empty")
	}

	// 必须用 TemplateContentHash 而不是 TemplateHash：webhook 会把 release 标签写进
	// template.metadata.labels，而 release 又是由 template hash 算出来的。算全部标签会形成
	// 循环依赖，让 mutating 每跑一遍都产出新的 release、spec 指纹一直漂。
	// webhook 的清洗、Pod 的 template-hash 注解、这里的指纹必须同口径。
	tmplHash, err := pod.TemplateContentHash(tmpl)
	if err != nil {
		return "", fmt.Errorf("SpecFingerprint: hash template: %w", err)
	}

	input := specFingerprintInput{
		Revision: spec.Revision,
		Template: json.RawMessage(`"` + tmplHash + `"`),
	}

	payload, err := json.Marshal(input)
	if err != nil {
		return "", fmt.Errorf("SpecFingerprint: marshal input: %w", err)
	}

	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:]), nil
}

// EngineFingerprint 是 Pod 上能独立重算的那一套：sha256(revision-full 注解 + template-hash 注解)。
//
// 注意它和 SpecFingerprint 的原像不同、截断长度也不同（这是全 64 位）。
// 详细设计 12.3 明确要求不要把 release 说成这套哈希的截断，原像不一样。
func EngineFingerprint(digest string, templateHash string) string {
	sum := sha256.Sum256([]byte(digest + templateHash))
	return hex.EncodeToString(sum[:])
}

// SameSpec 比较两份 spec 的指纹，供 Route 判定用。
func SameSpec(a, b v1alpha1.ModelRolloutSpec) (bool, error) {
	ha, err := SpecFingerprint(a)
	if err != nil {
		return false, err
	}
	hb, err := SpecFingerprint(b)
	if err != nil {
		return false, err
	}
	return ha == hb, nil
}
