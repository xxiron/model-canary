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

// GPURequest 统计所有容器申请的 nvidia.com/gpu 之和（详细设计 8.3：必须等于 1）。
// 未声明按 0 计，直接拒。每个容器走 GPURequestOf，limits / requests 两种写法都能算到。
func GPURequest(t *corev1.PodTemplateSpec) int64 {
	if t == nil {
		return 0
	}
	var total int64
	for i := range t.Spec.Containers {
		total += GPURequestOf(&t.Spec.Containers[i])
	}
	return total
}

// GPURequestOf 返回容器申请的 nvidia.com/gpu 数量。
//
// extended resource 在 k8s 里 limits 必须等于 requests（API 强制），但用户可能只写一边
// （只在 requests 里写、或只在 limits 里写），所以两边都看、取较大值。
// 之前三处口径不一致（详细设计 8.3 的校验用 limits、容量占用看 requests），
// 只写 requests 的模板能通过准入却在容量计算里被当成「没申请卡」（CR 第 2 轮 #29）。
func GPURequestOf(c *corev1.Container) int64 {
	if c == nil {
		return 0
	}
	name := corev1.ResourceName(ResourceNvidiaGPU)

	var gpu int64
	if q, ok := c.Resources.Limits[name]; ok {
		gpu = q.Value()
	}
	if q, ok := c.Resources.Requests[name]; ok {
		if v := q.Value(); v > gpu {
			gpu = v
		}
	}
	return gpu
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

// ServicePortOf 返回 Pod 实际对外服务的端口，口径只有一个：spec.servicePort。
//
// fallback 就是 CR 的 spec.servicePort（调用方负责取，0 表示没拿到）。
// 详细设计 8.3 要求 template 里至少一个容器声明 containerPort 等于 spec.servicePort，
// 所以正常情况下直接返回 fallback —— 它是当前唯一权威的口径，模板声明只是这条约束的
// 结果，不是另一个来源。
//
// 不能退回「容器列表里的第一个端口」：Pod 里可能还有 metrics、管理端口的 sidecar，
// 第一个声明的端口和推理服务端口没有必然关系。之前 analyze 写死 8000、warmup 取
// 第一个容器端口、probe 用 spec.servicePort，servicePort=8080 这种合法配置必然失败
// （CR 第 2 轮 #9）。
//
// fallback 为 0（调用方还没拿到 spec，比如 Reconciler 没注入）时才做兜底推断：
// 模板里恰好只有一个声明端口就用它，否则用 DefaultServicePort。这一步只在
// 「字段没接上」的过渡期生效，接上之后永远走上面那条。
func ServicePortOf(t *corev1.PodTemplateSpec, fallback int32) int32 {
	if fallback > 0 {
		return fallback
	}
	if port, ok := soleDeclaredPort(t); ok {
		return port
	}
	return DefaultServicePort
}

// soleDeclaredPort 返回模板里唯一声明的容器端口。
// 声明了多个（含 sidecar 端口）就报 false：没有 spec 值的时候不能猜。
func soleDeclaredPort(t *corev1.PodTemplateSpec) (int32, bool) {
	if t == nil {
		return 0, false
	}
	var port int32
	for i := range t.Spec.Containers {
		for _, p := range t.Spec.Containers[i].Ports {
			if p.ContainerPort <= 0 || p.ContainerPort == port {
				continue
			}
			if port != 0 {
				return 0, false
			}
			port = p.ContainerPort
		}
	}
	return port, port != 0
}

// WarmupCountOrDefault 返回预热条数，nil 时用默认值。
//
// 为什么需要它：WarmupCount 是 *int32，nil 表示「用户没写」（CRD default=20 生效），
// 显式 0 表示「跳过预热」。两者语义不同，所有读取点都必须走这里。
func (s *ModelRolloutSpec) WarmupCountOrDefault() int32 {
	if s.WarmupCount == nil {
		return DefaultWarmupCount
	}
	return *s.WarmupCount
}

// SkipsWarmup 返回用户是否显式要求跳过预热。
func (s *ModelRolloutSpec) SkipsWarmup() bool {
	return s.WarmupCount != nil && *s.WarmupCount == 0
}
