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
	"fmt"
	"maps"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/xxiron/model-canary/api/v1alpha1"
)

// buildPod 按模板生成一个位置的 Pod（详细设计 2.3、2.4）。
//
// 只改三样东西，其余规格完全来自 template：
//   - 标签：强制覆盖 name / revision / release 三个，用户标签保留；
//   - 注解：强制覆盖 revision-full / template-hash / memory-bytes 三个，用户注解保留；
//   - 调度：按 placement 写 required nodeAffinity。
//
// 容器镜像、资源、环境变量这些一律不动（2.3、8.3 的清洗责任在 webhook）。
func (m *Manager) buildPod(crName string, rev v1alpha1.ModelRevision, template corev1.PodTemplateSpec, slot v1alpha1.Slot, node string) *corev1.Pod {
	labels := copyStringMap(template.Labels)
	labels[v1alpha1.LabelName] = crName
	labels[v1alpha1.LabelRevision] = rev.ShortHash
	labels[v1alpha1.LabelRelease] = slot.Release

	annotations := copyStringMap(template.Annotations)
	annotations[v1alpha1.AnnotationRevisionFull] = rev.Digest
	annotations[v1alpha1.AnnotationTemplateHash] = rev.TemplateHash
	annotations[v1alpha1.AnnotationMemoryBytes] = strconv.FormatInt(m.MemoryBytes, 10)

	spec := template.Spec.DeepCopy()
	applyNodePlacement(spec, node)

	meta := metav1.ObjectMeta{
		Name:        PodName(crName, slot.Release, slot.Index),
		Namespace:   m.Namespace,
		Labels:      labels,
		Annotations: annotations,
	}
	// 属主是 CR：删 CR 时 Pod 必须被级联回收（详细设计 D58）。
	//
	// 之前漏了这条，删 CR 之后 Pod 一直跑着占显卡，只能人工 `kubectl delete pod`。
	// 实跑里连续踩到两次（改名前删旧 CR、删鉴权用例 CR），才不会漏。
	if ref := m.ownerReference(); ref != nil {
		meta.OwnerReferences = []metav1.OwnerReference{*ref}
	}

	return &corev1.Pod{
		ObjectMeta: meta,
		Spec:       *spec,
	}
}

// ownerReference 按 Owner 拼出 controller 型 ownerReference。
//
// 手工拼而不是 controllerutil.SetControllerReference：后者要 Scheme 且会校验 GVK，
// 而 Manager 只持有 client；traffic.Manager 对 Service 也是同样的手工拼法，保持一致。
func (m *Manager) ownerReference() *metav1.OwnerReference {
	if m.Owner == nil {
		return nil
	}
	isController := true
	blockDeletion := true
	return &metav1.OwnerReference{
		APIVersion:         v1alpha1.GroupVersion.String(),
		Kind:               "ModelCanary",
		Name:               m.Owner.Name,
		UID:                m.Owner.UID,
		Controller:         &isController,
		BlockOwnerDeletion: &blockDeletion,
	}
}

// createPodIfAbsent 建前先按名字 Get，同名对象存在就跳过（详细设计 4.9）。
// 这一步防的是「apiserver 里对象还在，只是状态 Unknown」：此时不能再建一个。
func (m *Manager) createPodIfAbsent(ctx context.Context, crName string, rev v1alpha1.ModelRevision, template corev1.PodTemplateSpec, slot v1alpha1.Slot, node string) error {
	name := PodName(crName, slot.Release, slot.Index)

	var existing corev1.Pod
	switch err := m.Client.Get(ctx, client.ObjectKey{Namespace: m.Namespace, Name: name}, &existing); {
	case err == nil:
		return nil
	case !apierrors.IsNotFound(err):
		return fmt.Errorf("pod: 建前 Get %s: %w", name, err)
	}

	pod := m.buildPod(crName, rev, template, slot, node)
	if err := m.Client.Create(ctx, pod); err != nil {
		if apierrors.IsAlreadyExists(err) {
			// 并发下另一轮先建出来了，同样算这个位置已经有了。
			return nil
		}
		return fmt.Errorf("pod: 创建 %s: %w", name, err)
	}
	return nil
}

// applyNodePlacement 把逐副本的节点分配写成 required nodeAffinity（详细设计 5.1、6.1）。
//
// 用 hostname 钉住是因为节点选择已经由容量计算做完，scheduler 不能再挑别处。
// required 里的用户条件会被覆盖：真正权威的分配是 placements，用户模板里针对节点的话
// 会和分配打架。preferred（软偏好）保留。
func applyNodePlacement(spec *corev1.PodSpec, node string) {
	if node == "" {
		return
	}
	if spec.Affinity == nil {
		spec.Affinity = &corev1.Affinity{}
	}
	if spec.Affinity.NodeAffinity == nil {
		spec.Affinity.NodeAffinity = &corev1.NodeAffinity{}
	}
	spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution = &corev1.NodeSelector{
		NodeSelectorTerms: []corev1.NodeSelectorTerm{{
			MatchExpressions: []corev1.NodeSelectorRequirement{{
				Key:      corev1.LabelHostname,
				Operator: corev1.NodeSelectorOpIn,
				Values:   []string{node},
			}},
		}},
	}
}

// copyStringMap 返回副本，避免改模板自带的 map。
func copyStringMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in)+3)
	maps.Copy(out, in)
	return out
}

// rolloutName 取 CR 名：优先用 Manager.Name，其次退回模板上的 name 标签。
// 都取不到就没法按 2.4 拼 Pod 名，直接报错，不要猜。
func (m *Manager) rolloutName(template *corev1.PodTemplateSpec) (string, error) {
	if m.Name != "" {
		return m.Name, nil
	}
	if template != nil {
		if name := template.Labels[v1alpha1.LabelName]; name != "" {
			return name, nil
		}
	}
	return "", ErrRolloutNameMissing
}

// rolloutNameForPod 是 PatchPodLabels 用的版本：Manager.Name 为空时退回 Pod 上现有的 name 标签。
// 标签被删且 Manager.Name 也为空时只能报错，没有别的地方能还原 CR 名。
func (m *Manager) rolloutNameForPod(pod *corev1.Pod) (string, error) {
	if m.Name != "" {
		return m.Name, nil
	}
	if pod != nil {
		if name := pod.Labels[v1alpha1.LabelName]; name != "" {
			return name, nil
		}
	}
	return "", ErrRolloutNameMissing
}

// namespaceOf 优先用对象自己的 namespace，对象上没写时退回 Manager 的。
func namespaceOf(obj metav1.Object, fallback string) string {
	if ns := obj.GetNamespace(); ns != "" {
		return ns
	}
	return fallback
}

// labelsEqual 只比较期望的那几个键，额外标签不算不一致。
func labelsEqual(have, want map[string]string) bool {
	for k, v := range want {
		if have[k] != v {
			return false
		}
	}
	return true
}

// mergePatchFor 造一个带 resourceVersion 乐观锁的 merge patch（详细设计 6.3）。
// 对象还没有 resourceVersion 时（刚构造出来、没落盘）退化成普通 merge patch。
func mergePatchFor(base client.Object) client.Patch {
	if base.GetResourceVersion() == "" {
		return client.MergeFrom(base)
	}
	return client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})
}

// nextFreeIndex 返回最小的空闲副本序号。扩容时容量计算给的序号从 0 起（详细设计 5.1），
// 会和已有副本的序号重叠，需要把分配挪到空位；序号只要求同一 release 内连续，不要求全局对齐。
func nextFreeIndex(occupied map[int32]struct{}) (int32, bool) {
	for i := int32(0); i >= 0; i++ {
		if _, ok := occupied[i]; !ok {
			return i, true
		}
	}
	return 0, false
}
