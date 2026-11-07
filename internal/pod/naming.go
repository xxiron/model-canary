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
	"fmt"
	"sort"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/sjx/model-rollout/api/v1alpha1"
)

// PodName 是 {CR 名}-{release 短哈希}-{序号}（详细设计 2.4）。
// 序号在同一个 release 内连续，重建时按序号对齐位置，不按创建时间对齐。
func PodName(crName string, release string, index int32) string {
	return fmt.Sprintf("%s-%s-%d", crName, release, index)
}

// RevisionShortHash 取 revision 完整 digest 的前 12 位，只写 model-rollout/revision 标签。
// 短哈希会碰撞（详细设计 2.3），判断「是不是同一个 revision」要比 revision-full 注解。
func RevisionShortHash(digest string) string {
	sum := sha256.Sum256([]byte(digest))
	return hex.EncodeToString(sum[:])[:shortHashLen]
}

// Release 由 revision 完整 digest 和 templateHash 算出部署单元短哈希（详细设计 2.3、12.3）。
// 公式只依赖 Pod 上已有的两个注解，自愈重算时不会再算出第二个值。
//
// TODO(coding): sha256(digest + templateHash)，取前 12 位小写十六进制。
func Release(digest string, templateHash string) string {
	sum := sha256.Sum256([]byte(digest + templateHash))
	return hex.EncodeToString(sum[:])[:shortHashLen]
}

// TemplateHash 对 template 取规范化 JSON 的 sha256 全值，写进 model-rollout/template-hash 注解。
// 规范化要求：map 按 key 排序，保证字段顺序不影响结果（详细设计 12.3）。
//
// TODO(coding): 先转成规范化 JSON 再 sha256，不要直接对 json.Marshal 的结果取哈希：
// PodTemplateSpec 里嵌的 map 和 omitempty 会让同一份逻辑模板产出不同字节。
func TemplateHash(_ *corev1.PodTemplateSpec) (string, error) {
	return "", ErrNotImplemented
}

// SlotOf 从 Pod 的 release 标签和名字后缀还原逻辑位置（详细设计 2.3、2.4）。
// 序号从名字的最后一个 "-" 取，不从标签取：序号不是标签。
// 解不出来说明标签或命名被改坏，调用方按「删 Pod 按当前 stable 版本重建」处理。
func SlotOf(p *corev1.Pod) (v1alpha1.Slot, bool) {
	rel := p.Labels[v1alpha1.LabelRelease]
	if rel == "" {
		return v1alpha1.Slot{}, false
	}
	i := strings.LastIndex(p.Name, "-")
	if i < 0 || i == len(p.Name)-1 {
		return v1alpha1.Slot{}, false
	}
	idx, err := strconv.ParseInt(p.Name[i+1:], 10, 32)
	if err != nil || idx < 0 {
		return v1alpha1.Slot{}, false
	}
	return v1alpha1.Slot{Release: rel, Index: int32(idx)}, true
}

// SortedKeys 返回 map 的有序键，规范化序列化和日志输出都要用。
func SortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

const shortHashLen = 12
