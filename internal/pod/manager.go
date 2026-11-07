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
	"context"
	"errors"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/sjx/model-rollout/api/v1alpha1"
)

// ErrNotImplemented 是骨架阶段的占位错误。
var ErrNotImplemented = errors.New("not implemented")

// Manager 是 PodManager，详细设计 6.1 的类图。
type Manager struct {
	// Client 是写入入口；controller-runtime 的 client。
	Client client.Client
	// Namespace 是 CR 所在的 namespace，Pod 和 Service 都建在这里。
	Namespace string
}

// EnsureReplicas 把目标 release 的副本数补到 n 个，按 placements 写 nodeAffinity。
// 已经存在的位置跳过（建前先 Get）；template 由调用方给，回滚和扩容必须传 stableTemplate。
//
// TODO(coding): 实现 4.2 / 4.3 / 4.8 的建 Pod 逻辑。
func (m *Manager) EnsureReplicas(_ context.Context, _ v1alpha1.ModelRevision, _ corev1.PodTemplateSpec, _ int32, _ []Placement) error {
	return ErrNotImplemented
}

// DeleteByOrder 按详细设计 6.2 的三桶排序删 Pod，删到够数就停，返回删掉的位置。
// targets 是调用方给的候选集，先按它过滤，不先过滤会误删 selector 刚指过去的新版本。
//
// TODO(coding): 三个桶：release 不等于 stableRelease 且非 selector 指向的 / 未就绪的 / 其余按创建时间倒序。
func (m *Manager) DeleteByOrder(_ context.Context, _ []corev1.Pod, _ string, _ string, _ int32) ([]v1alpha1.Slot, error) {
	return nil, ErrNotImplemented
}

// Rebuild 删掉一个位置上的 Pod 再用 template 重建，计数不在这里加（Reconciler 管 rebuildAttempts）。
//
// TODO(coding): 实现删除 + 等消失 + 重建。
func (m *Manager) Rebuild(_ context.Context, _ corev1.PodTemplateSpec, _ v1alpha1.ModelRevision, _ v1alpha1.Slot) error {
	return ErrNotImplemented
}

// PatchPodLabels 把 name / revision / release 三个标签修回期望值，不动别的标签。
//
// TODO(coding): 带 resourceVersion 做乐观重试。
func (m *Manager) PatchPodLabels(_ context.Context, _ *corev1.Pod, _ v1alpha1.ModelRevision) error {
	return ErrNotImplemented
}

// PatchPodCondition 只写 readinessGate 的 model-rollout/ProbePassed 这一条 condition，
// 不改 kubelet 或别人维护的 condition。写之前先读一次现状。
//
// TODO(coding): 实现 5.2 的 gate 写入。
func (m *Manager) PatchPodCondition(_ context.Context, _ *corev1.Pod, _ corev1.ConditionStatus, _ string) error {
	return ErrNotImplemented
}

// Warm 给一批 Pod 发一波预热请求，按位置返回最新的 WarmupState（已发条数、连续失败数）。
// 一轮只发一波，剩余部分由 Reconciler 用 RequeueAfter 续跑（详细设计 5.2）。
//
// TODO(coding): 实现 2.2 / 12.2 的预热与计判据。
func (m *Manager) Warm(_ context.Context, _ []*corev1.Pod, _ []string, _ int32, _ map[string]v1alpha1.WarmupState) (map[string]v1alpha1.WarmupState, error) {
	return nil, ErrNotImplemented
}

// Placement 是 capacity.Placement 在本包的别名，避免调用方在两个包之间来回转换。
// 写代码时可以直接用 capacity.Placement，这里只是骨架阶段的占位。
type Placement = struct {
	Slot v1alpha1.Slot
	Node string
}
