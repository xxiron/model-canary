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
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/sjx/model-rollout/api/v1alpha1"
	"github.com/sjx/model-rollout/internal/capacity"
	"github.com/sjx/model-rollout/internal/pod"
)

// 本文件放 Reconciler 各阶段共用的查询与工具函数。
//
// 一条贯穿全文件的原则：**列表一律带 model-rollout/name 标签过滤**（详细设计 2.3、5.1）。
// 不用 ownerReference 过滤，因为容量计算要统计所有带这个标签的 Pod；
// 也不用 Pod 名做键，因为 Pod 名每次重建都变。

// listPods 列出属于本 CR 的所有 Pod，包括标记了删除但还没消失的。
//
// 为什么要包含 terminating：它们的显存还没释放，不计入会判出并不存在的空闲，
// 紧接着建 Pod 必然 Pending（详细设计 5.1）。
//
// **必须返回 error，不许吞**。失败时返回空列表会被下游当成「一个 Pod 都没有」，
// 后果分别是：
//   - 容量预检按 0 占用判够 → 多建 Pod → Pending / 抢显存；
//   - cleanupStateMaps 把全部 probeState / warmupSent 删掉 → 探测计数从 0 重来；
//   - 回滚分支判成「旧 Pod 已被删」→ 走错分支（去重建本该还在的旧版本）。
//
// 一次 API 抖动就能同时触发上面三条，所以这里必须 fail-closed。
func (r *Reconciler) listPods(ctx context.Context, cr *v1alpha1.ModelRollout) (*corev1.PodList, error) {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods,
		client.InNamespace(cr.Namespace),
		client.MatchingLabels{v1alpha1.LabelName: cr.Name},
	); err != nil {
		return nil, fmt.Errorf("list pods for %s/%s: %w", cr.Namespace, cr.Name, err)
	}
	return pods, nil
}

// podsByRelease 按 release 分组。
func podsByRelease(pods *corev1.PodList) map[string][]*corev1.Pod {
	out := map[string][]*corev1.Pod{}
	for i := range pods.Items {
		p := &pods.Items[i]
		rel := p.Labels[v1alpha1.LabelRelease]
		if rel == "" {
			rel = "<unknown>"
		}
		out[rel] = append(out[rel], p)
	}
	return out
}

// ---- 加载窗口与目标 release（3.3 的「有进展」、4.1 的僵死重建排除）----

// containerStillLoading 判断 Pod 是否处在 5.2 的加载窗口内：
// 容器 Running、没有 terminated 记录、本次启动距今未超过 loadTimeoutSeconds。
//
// 这是 3.3 的「有进展」信号之一：控制器读不到容器 CPU/内存用量，只能按启动时长判断。
// 32B 量化权重冷加载可能超过 300 秒，这段时间 Pod 只有 Running 没有 Ready，
// 只按就绪状态会判成卡住。Pod 反复重启不算进展，restartCount 那条由 restartUnchanged 补。
func containerStillLoading(p *corev1.Pod, now time.Time, loadTimeout time.Duration) bool {
	if p.Status.Phase == corev1.PodPending {
		return false
	}
	sawTerminated := false
	running := false
	for i := range p.Status.ContainerStatuses {
		cs := &p.Status.ContainerStatuses[i]
		if cs.State.Terminated != nil || cs.LastTerminationState.Terminated != nil {
			sawTerminated = true
		}
		if cs.State.Running != nil {
			running = true
			if now.Sub(cs.State.Running.StartedAt.Time) > loadTimeout {
				return false
			}
		}
	}
	return running && !sawTerminated
}

// restartCountOf 累加 Pod 所有容器的重启次数。
func restartCountOf(p *corev1.Pod) int32 {
	var n int32
	for i := range p.Status.ContainerStatuses {
		n += p.Status.ContainerStatuses[i].RestartCount
	}
	return n
}

// restartUnchanged 判断 restartCount 与 status.probeState 里记的快照是否一致（3.3：restartCount 未涨）。
//
// 快照缺失时退一步：restartCount 为 0 等价于「还没观察到任何重启」，可以算作未涨；
// 非 0 时没有基线算不出速率，保守地不当作加载窗口——Pod 反复重启不算进展。
func restartUnchanged(cr *v1alpha1.ModelRollout, p *corev1.Pod) bool {
	restarts := restartCountOf(p)
	slot, ok := pod.SlotOf(p)
	if !ok {
		return restarts == 0
	}
	snapshot := cr.Status.ProbeState[slot.String()].RestartSnapshot
	if snapshot == nil {
		return restarts == 0
	}
	return snapshot.Count == restarts
}

// targetRelease 取本轮观察加载窗口的 release：
// activeRelease（本次发布）优先，status 还没写时退到 stableRelease，再退到 spec 对应的 release。
func targetRelease(cr *v1alpha1.ModelRollout) string {
	if cr.Status.ActiveRelease != "" {
		return cr.Status.ActiveRelease
	}
	if cr.Status.StableRelease != "" {
		return cr.Status.StableRelease
	}
	tmpl, err := cr.Spec.PodTemplate()
	if err != nil || tmpl == nil {
		return ""
	}
	rev, err := revisionFromTemplate(cr.Spec.Revision, tmpl)
	if err != nil {
		return ""
	}
	return rev.Release
}

// anyPodStillLoading 扫目标 release 的 Pod，判断是否还有 Pod 处在加载窗口内（3.3）。
//
// 任意一个满足「容器 Running、restartCount 与快照一致、无 terminated、本次启动未超
// loadTimeoutSeconds」就算本轮有进展，不判超时。
func (r *Reconciler) anyPodStillLoading(
	ctx context.Context,
	cr *v1alpha1.ModelRollout,
	now time.Time,
) bool {
	release := targetRelease(cr)
	if release == "" {
		return false
	}
	loadTimeout := time.Duration(secondsOrDefault(cr.Spec.LoadTimeoutSeconds,
		v1alpha1.DefaultLoadTimeoutSeconds)) * time.Second
	for _, p := range r.livePodsOfRelease(ctx, cr, release) {
		if !containerStillLoading(p, now, loadTimeout) {
			continue
		}
		if restartUnchanged(cr, p) {
			return true
		}
	}
	return false
}

// readyCount 数某个 release 里 gate 为 True 且不在删除中的 Pod 数。
//
// 可服务只看 gate（详细设计 5.2）：注入 readinessGates 之后 kubelet 会把 Ready 与 gate 对齐，
// 两者不独立，显式判 gate 更直接。切流断言、可用副本统计、回滚判据全部用 gate。
func readyCount(pods []*corev1.Pod) int32 {
	var n int32
	for _, p := range pods {
		if p.DeletionTimestamp != nil {
			continue
		}
		if gatePassed(p) {
			n++
		}
	}
	return n
}

// gatePassed 判断 Pod 的 readinessGate condition 是否为 True。
func gatePassed(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == v1alpha1.ProbePassedCondition && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// allReady 判断目标 release 的副本是否全部就绪（数量够且每个都过 gate）。
func allReady(pods []*corev1.Pod, want int32) bool {
	if want <= 0 {
		return true
	}
	return readyCount(pods) >= want
}

// nodeSnapshot 采集「节点名 -> 显存标签」映射，用于 Failed 的出口判定（详细设计 3.3 末段）。
// 读失败时返回空 map，调用方按「匹配」处理，避免因为一次 API 抖动把对象踢出 Failed。
func (r *Reconciler) nodeSnapshot(ctx context.Context) map[string]string {
	nodes := &corev1.NodeList{}
	if err := r.List(ctx, nodes); err != nil {
		return map[string]string{}
	}
	out := make(map[string]string, len(nodes.Items))
	for i := range nodes.Items {
		n := &nodes.Items[i]
		out[n.Name] = n.Labels[v1alpha1.LabelNodeGPUMemoryBytes]
	}
	return out
}

// capacityNodes 把集群里的 Node 转成容量计算的候选节点（详细设计 5.1）。
//
// 这里只搬运原始事实，不做任何扣减：哪个 release 的占用按 0 计是 PlanRequest 的一部分，
// 必须由 CapacityPlanner 自己扣，否则 release 模式实现不了。
func (r *Reconciler) capacityNodes(ctx context.Context) ([]capacity.NodeCandidate, error) {
	nodes := &corev1.NodeList{}
	if err := r.List(ctx, nodes); err != nil {
		return nil, err
	}

	out := make([]capacity.NodeCandidate, 0, len(nodes.Items))
	for i := range nodes.Items {
		n := &nodes.Items[i]

		labelValue := n.Labels[v1alpha1.LabelNodeGPUMemoryBytes]
		totalBytes, ok := parsePositiveInt64(labelValue)

		allocatable, hasGPU := n.Status.Allocatable[corev1.ResourceName(v1alpha1.ResourceNvidiaGPU)]

		multiplier := int32(1)
		if v, ok := n.Labels["nvidia.com/gpu.replicas"]; ok {
			if parsed, ok2 := parsePositiveInt64(v); ok2 && parsed > 0 {
				multiplier = int32(parsed)
			}
		}

		out = append(out, capacity.NodeCandidate{
			Name:             n.Name,
			TotalBytes:       totalBytes,
			GPUAllocatable:   allocatable.Value(),
			GPUMultiplier:    multiplier,
			HasCapacityLabel: ok && hasGPU,
		})
	}
	return out, nil
}


// occupants 把本 CR 的 Pod 转成容量计算的占用清单（详细设计 5.1）。
//
// 两条口径：
//   - 所有带 model-rollout/name 标签的 Pod 都算，包括 terminating 的；
//   - 只有申请了 nvidia.com/gpu 的 Pod 才占卡位，没申请的只计字节。
func (r *Reconciler) occupants(cr *v1alpha1.ModelRollout, pods *corev1.PodList) []capacity.Occupant {
	out := make([]capacity.Occupant, 0, len(pods.Items))
	for i := range pods.Items {
		p := &pods.Items[i]

		slot, ok := pod.SlotOf(p)
		if !ok {
			// 标签或命名被改坏：按位置未知处理，仍然计字节（它确实占着显存）。
			slot = v1alpha1.Slot{Release: p.Labels[v1alpha1.LabelRelease]}
		}

		out = append(out, capacity.Occupant{
			Slot:        slot,
			Release:     p.Labels[v1alpha1.LabelRelease],
			Node:        p.Spec.NodeName,
			Bytes:       declaredMemoryBytes(p),
			RequestsGPU: requestsGPU(p),
		})
	}
	return out
}


// declaredMemoryBytes 读 Pod 上建时写下的声明值注解（详细设计 2.3）。
// 读不到时退化为按容器 resources 求和，保证不会把占用算成 0。
func declaredMemoryBytes(p *corev1.Pod) int64 {
	if v, ok := parsePositiveInt64(p.Annotations[v1alpha1.AnnotationMemoryBytes]); ok {
		return v
	}
	var sum int64
	for i := range p.Spec.Containers {
		for name, q := range p.Spec.Containers[i].Resources.Limits {
			if name == corev1.ResourceMemory {
				sum += q.Value()
			}
		}
	}
	return sum
}

// requestsGPU 判断 Pod 是否申请了 nvidia.com/gpu。
// requestsGPU 判断 Pod 是否申请了 nvidia.com/gpu。
//
// 用 v1alpha1.GPURequestOf 统一口径（limits 与 requests 都看、取较大值），
// 不要只读 Limits：用户可能只写 requests，k8s 会把 extended resource 的 limits
// 补成等于 requests，但构造出来的 Pod 对象上未必有 limits，只读一边会漏判。
func requestsGPU(p *corev1.Pod) bool {
	for i := range p.Spec.Containers {
		if v1alpha1.GPURequestOf(&p.Spec.Containers[i]) > 0 {
			return true
		}
	}
	return false
}

// stableFingerprint 对 stableRevision + stableTemplate 算一次指纹，用于判断
// 「当前 spec 是否等于 stable」（人工回滚入口、RolledBack 刷基准的条件）。
//
// 注意它和 SpecFingerprint 必须同口径，只是数据来源不同（历史快照 vs 当前 spec）。
func stableFingerprint(revision string, raw *runtime.RawExtension) (string, error) {
	spec := v1alpha1.ModelRolloutSpec{Revision: revision}
	if raw != nil {
		spec.Template = *raw
	}
	return SpecFingerprint(spec)
}

// metav1Now 把 time.Time 转成 *metav1.Time。
func metav1Now(t time.Time) metav1.Time {
	return metav1.NewTime(t)
}

// isZeroTime 判断 metav1.Time 是否零值。
func isZeroTime(t *metav1.Time) bool {
	return t == nil || t.IsZero()
}

// parsePositiveInt64 解析正整数标签值。非数字、负数、0 都算非法。
func parsePositiveInt64(s string) (int64, bool) {
	if s == "" {
		return 0, false
	}
	var v int64
	for _, c := range s {
		if c < '0' || c > '9' {
			return 0, false
		}
		v = v*10 + int64(c-'0')
		if v < 0 {
			return 0, false
		}
	}
	if v <= 0 {
		return 0, false
	}
	return v, true
}
