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
	"cmp"
	"slices"

	corev1 "k8s.io/api/core/v1"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)

// 删除候选的三个桶，值越小越先删（详细设计 6.2）。
//
// 注意这是分桶，不是四个排序优先级：桶内只有一个维度（创建时间倒序）加一个平手规则
// （序号倒序）。6.2 明确说过别把「创建最晚/最早」写成第三、第四优先级，那样第四条永远不生效。
const (
	// deleteBucketForeign：release 既不等于 stableRelease 也不等于 selectorRelease。
	deleteBucketForeign = iota
	// deleteBucketUnready：属于 stable 或 selector，但 5.2 的探测结论不是 True。
	deleteBucketUnready
	// deleteBucketHealthy：属于 stable 或 selector，且 gate 为 True。
	deleteBucketHealthy
)

// deleteCandidate 是一个待排序的删除候选，带逻辑位置和桶号。
type deleteCandidate struct {
	pod    *corev1.Pod
	slot   v1alpha1.Slot
	bucket int
}

// deleteBucketOf 按 6.2 的三桶规则给 Pod 分桶。
func deleteBucketOf(p *corev1.Pod, stableRelease, selectorRelease string) int {
	release := p.Labels[v1alpha1.LabelRelease]
	if release != stableRelease && release != selectorRelease {
		return deleteBucketForeign
	}
	if !probeGatePassed(p) {
		return deleteBucketUnready
	}
	return deleteBucketHealthy
}

// probeGatePassed 是 5.2 的探测结论：只看 readinessGate 的 ProbePassed，不看 Ready。
// 注入 gate 之后 Ready 与它同向、不独立；没有这条 condition 也按未就绪算。
func probeGatePassed(p *corev1.Pod) bool {
	for i := range p.Status.Conditions {
		c := &p.Status.Conditions[i]
		if c.Type == corev1.PodConditionType(v1alpha1.ProbePassedCondition) {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// sortDeleteCandidates 按 6.2 排序：先桶序，再创建时间倒序，再序号倒序。
//
// 最后用名字兜底，只为了同一份输入每次删的顺序一致；正常情况下不会走到。
func sortDeleteCandidates(candidates []deleteCandidate) {
	slices.SortStableFunc(candidates, func(a, b deleteCandidate) int {
		if a.bucket != b.bucket {
			return cmp.Compare(a.bucket, b.bucket)
		}
		at, bt := a.pod.CreationTimestamp.Time, b.pod.CreationTimestamp.Time
		if !at.Equal(bt) {
			if at.After(bt) {
				return -1
			}
			return 1
		}
		if a.slot.Index != b.slot.Index {
			return cmp.Compare(b.slot.Index, a.slot.Index)
		}
		return cmp.Compare(a.pod.Name, b.pod.Name)
	})
}
