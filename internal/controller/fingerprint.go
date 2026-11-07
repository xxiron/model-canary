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

	"github.com/sjx/model-rollout/api/v1alpha1"
)

// 本文件是详细设计 12.3 的 spec 指纹。
//
// 硬规则：指纹**只覆盖 revision 和 template 两个字段**。
// replicas 单独用 status.observedReplicas 比对；servicePort 这类只影响 Service 的字段也不算。
// 两个维度分开判，混在一个指纹里会让扩缩容被当成发布意图，先按新副本数把旧版本扩容，
// 把 surge 需要的那份显存吃掉，进 Preflight 必然判不够（详细设计 4.1）。
//
// 指纹的字段范围必须和 lastFailedFingerprint 完全一致，否则两边永远比不出结果。

// SpecFingerprint 返回 spec 的指纹，sha256 全 64 位十六进制。
// 算法：把 revision 和 template 序列化成规范化 JSON（map 按 key 排序）再取 sha256，
// 保证字段顺序不影响结果。
//
// TODO(coding): 实现规范化序列化。template 里的 map 要先按 key 排序（详细设计 12.3）。
func SpecFingerprint(_ v1alpha1.ModelRolloutSpec) (string, error) {
	return "", ErrNotImplemented
}

// EngineFingerprint 是 Pod 上能独立重算的那一套（revision-full 注解 + template-hash 注解）。
// 注意它和 SpecFingerprint 的原像不同、截断长度也不同，不要把 release 说成 SpecFingerprint 的截断。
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
