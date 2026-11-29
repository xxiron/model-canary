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
	"github.com/xxiron/model-rollout/api/v1alpha1"

	corev1 "k8s.io/api/core/v1"
)

// TemplateContentHash 对模板的**内容**取哈希，排除控制器自己管理的三个标签。
//
// 为什么必须排除（这是个不看就会踩的循环依赖）：
//
//	release = sha256(revision digest + templateHash) 的前 12 位（详细设计 2.3）
//
// 而 release 本身写在 template.metadata.labels 里（LabelRelease）。如果 templateHash
// 把这三个标签也算进去，就会出现：
//
//	hash(含 release 标签) -> release -> 写回标签 -> hash 变了 -> release 又变 -> ...
//
// 落到运行时有两个具体症状：
//  1. mutating webhook 每跑一遍都算出不同的 release，落盘内容一直在变，spec 指纹跟着漂；
//     表现是「只摘 finalizer」这种纯 metadata 更新也会被当成新版本发布；
//  2. 控制器建 Pod 时算出的 template-hash 注解与 Pod 上的 release 标签对不上，
//     D75 自愈「从 Pod 注解重算 release」会算出第二个 release，切流和缩容都判断错。
//
// 所以 webhook 的清洗、Pod 的 template-hash 注解、spec 指纹这三处必须用同一个口径：
// 先摘掉 name/revision/release 三个标签，再调 TemplateHash。
func TemplateContentHash(tmpl *corev1.PodTemplateSpec) (string, error) {
	return TemplateHash(stripManagedLabels(tmpl))
}

// stripManagedLabels 返回一份去掉受管标签的模板副本，不改调用方的对象。
func stripManagedLabels(tmpl *corev1.PodTemplateSpec) *corev1.PodTemplateSpec {
	if tmpl == nil {
		return nil
	}
	out := tmpl.DeepCopy()

	managed := []string{
		v1alpha1.LabelName,
		v1alpha1.LabelRevision,
		v1alpha1.LabelRelease,
	}
	for _, k := range managed {
		delete(out.Labels, k)
	}
	// 空 map 归零：nil 与空 map 在语义上等价，不归零会让两种写法产出不同字节。
	if len(out.Labels) == 0 {
		out.Labels = nil
	}
	if len(out.Annotations) == 0 {
		out.Annotations = nil
	}
	return out
}
