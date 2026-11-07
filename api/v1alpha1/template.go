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

package v1alpha1

import (
	"encoding/json"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// spec.template 和 status 里的两个模板快照都是 runtime.RawExtension，不是 corev1.PodTemplateSpec。
//
// 原因：PodTemplateSpec 会让 controller-gen 把整个内置 PodSpec schema（上百个字段）展开进 CRD，
// 生成结果 1.88MB。CRD 只做透传，不做逐字段校验（详细设计 2.3、8.3 的清洗在 mutating webhook），
// 所以用 RawExtension，CRD 里就是一个 preserve-unknown-fields 的对象，约 23KB。
//
// 代价是每次读模板都要反序列化一次，所以这些 helper 的结果应当缓存，不要在循环里反复调。

// PodTemplateSpecOf 把 RawExtension 反序列化成 PodTemplateSpec。
func PodTemplateSpecOf(raw *runtime.RawExtension) (*corev1.PodTemplateSpec, error) {
	if raw == nil || len(raw.Raw) == 0 {
		return nil, nil
	}
	out := &corev1.PodTemplateSpec{}
	if err := json.Unmarshal(raw.Raw, out); err != nil {
		return nil, err
	}
	return out, nil
}

// RawPodTemplateSpec 把 PodTemplateSpec 序列化成 RawExtension，用于写 status.stableTemplate。
func RawPodTemplateSpec(t *corev1.PodTemplateSpec) (*runtime.RawExtension, error) {
	if t == nil {
		return nil, nil
	}
	b, err := json.Marshal(t)
	if err != nil {
		return nil, err
	}
	return &runtime.RawExtension{Raw: b}, nil
}

// PodTemplate 取 spec.template 的 PodTemplateSpec 形式。
func (s *ModelRolloutSpec) PodTemplate() (*corev1.PodTemplateSpec, error) {
	return PodTemplateSpecOf(&s.Template)
}

// GPURequest 统计所有容器声明的 nvidia.com/gpu 之和（详细设计 8.3：必须等于 1）。
// 未声明按 0 计，直接拒。
func GPURequest(t *corev1.PodTemplateSpec) int64 {
	if t == nil {
		return 0
	}
	var total int64
	for i := range t.Spec.Containers {
		c := &t.Spec.Containers[i]
		if q, ok := c.Resources.Limits[corev1.ResourceName(ResourceNvidiaGPU)]; ok {
			total += q.Value()
		}
	}
	return total
}

// DeclaresPort 判断模板里是否至少有一个容器声明了 servicePort。
func DeclaresPort(t *corev1.PodTemplateSpec, port int32) bool {
	if t == nil {
		return false
	}
	for i := range t.Spec.Containers {
		for _, p := range t.Spec.Containers[i].Ports {
			if p.ContainerPort == port {
				return true
			}
		}
	}
	return false
}
