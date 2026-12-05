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

// 本文件是稳态侧的阶段动作：稳态六件事、扩缩容（4.8）、人工回滚（4.6）、
// 回滚拦截（RollbackBlocked）、两个终态的收尾（Promoted / RolledBack）与失败保留现场（4.7）。

import (
	"context"
	cryptorand "crypto/rand"
	"errors"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	modelrolloutv1alpha1 "github.com/xxiron/model-rollout/api/v1alpha1"
	"github.com/xxiron/model-rollout/internal/capacity"
	"github.com/xxiron/model-rollout/internal/pod"
)

// ---- 稳态六件事（4.1 末段、12.4、12.6）----

// runSteadyState 是稳态路径：终态收尾交给各自的阶段函数，其余跑六件事。
//
// 六件事的顺序是按依赖排的：
//  1. Pod 标签一致性修复（每轮都做，不只在稳态）——修完标签，副本统计和 selector 判定才准；
//  2. 副本对齐；
//  3. Pod 僵死重建；
//  4. Service 漂移修复；
//  5. selector 自愈；
//  6. 容量与 condition 复核。
func (r *Reconciler) runSteadyState(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (ReconcileResult, error) {
	switch cr.Status.Phase {
	case modelrolloutv1alpha1.PhasePromoted:
		return r.runPromoted(ctx, cr)
	case modelrolloutv1alpha1.PhaseRolledBack:
		return r.runRolledBack(ctx, cr)
	case modelrolloutv1alpha1.PhaseFailed:
		return r.runFailed(ctx, cr)
	}

	// 1. Pod 标签一致性修复（4.1 末段）。
	if err := r.repairPodLabels(ctx, cr); err != nil {
		return ReconcileResult{}, err
	}

	if cr.Status.StableRevision == "" {
		// 首部署还没成功过：没有 stable 版本可对齐，只复核 condition。
		if err := r.recheckConditions(ctx, cr); err != nil {
			return ReconcileResult{}, err
		}
		return ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds}, nil
	}

	stableRev, stableTmpl, err := r.stableRevisionOf(cr)
	if err != nil {
		// stableTemplate 缺失或哈希对不上：禁止走重建分支，直接发 NoAvailableReplica（3.3 末段）。
		_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonNoAvailableReplica, err.Error())
		_ = r.setDegraded(ctx, cr, modelrolloutv1alpha1.ReasonNoAvailableReplica, err.Error())
		return ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds}, nil
	}

	// 2. 副本对齐。
	if err := r.alignReplicas(ctx, cr, stableRev, *stableTmpl); err != nil {
		return ReconcileResult{}, err
	}

	// 2.5 探测并补 gate（5.2：每一轮都要探）。
	//
	// 这一步不能省，而且必须在「僵死重建」之前。扩容、Pod 被删后补建、节点 drain 补建
	// 都发生在 Idle 下，这些新 Pod 没经过 ScaleOut/RollingBack 的探测，gate 一直是 False。
	// 少了这一步，它们看起来「一直未就绪」，notReadyTimeoutSeconds 一到就被当成僵死重建，
	// 重建出来的还是没人探 → 每 120 秒重建一次，直到 maxRebuildAttempts 用尽。
	//
	// 实跑里 3dd8f5604e23/1 就是这样被连着重建的：回滚时建出来，回滚结束进 Idle 后
	// 再没有一轮探测碰过它，120 秒后开始重建循环。
	if err := r.probeRelease(ctx, cr, stableRev.Release); err != nil {
		return ReconcileResult{}, err
	}

	// 3. Pod 僵死重建。探测会写 gate，所以这里重新列一次，别用探测前的缓存。
	pods := r.livePodsOfRelease(ctx, cr, stableRev.Release)
	gatePending := false
	for _, p := range pods {
		if p.DeletionTimestamp == nil && !gatePassed(p) {
			gatePending = true
			break
		}
	}
	if _, _, err := r.rebuildStalePods(ctx, cr, stableRev, *stableTmpl, pods); err != nil {
		return ReconcileResult{}, err
	}
	// 重建之后 gate 已经为 True 的位置要把重建计数清零（12.7：重建成功就清）。
	if err := r.clearRebuildAttemptsForReady(ctx, cr, stableRev.Release); err != nil {
		return ReconcileResult{}, err
	}

	// 4. Service 漂移修复：selector 被外部改掉就校准回来（4.1 六件事之一）。
	serviceRelease := r.selectorRelease(cr)
	if serviceRelease == "" {
		serviceRelease = stableRev.Release
	}
	if err := r.ensureService(ctx, cr, serviceRelease); err != nil {
		if errors.Is(err, errServiceConflict) {
			return ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds}, nil
		}
		return ReconcileResult{}, err
	}

	// 5. selector 自愈（D74，3.2 跨阶段表最后一行）。
	if err := r.selfHealSelector(ctx, cr); err != nil {
		return ReconcileResult{}, err
	}

	// 6. 容量与 condition 复核（12.4：双向刷新，不是只置 False）。
	if err := r.recheckConditions(ctx, cr); err != nil {
		return ReconcileResult{}, err
	}

	// 有位置还没拿到 gate：按探测重试间隔回来，别等满 30 秒的稳态巡检。
	// 刚扩容出来的 Pod 要在这里尽快走完探测，否则用户看到的就是「加了副本但一直不 Ready」。
	after := steadyIntervalSeconds
	if gatePending {
		after = mergeRequeue(steadyIntervalSeconds, probeRetrySeconds)
	}
	return ReconcileResult{Requeue: true, AfterSeconds: after}, nil
}

// alignReplicas 把 stable release 的副本数对齐到 spec.replicas：缺的补，多的按 6.2 删。
//
// 补齐前先过容量预检（4.8 的口径）：跳过预检直接把 Pod 建出来，Pending 了才发现容量不够，
// 会多绕一轮，而且中途把本来就不多的容量占满。
func (r *Reconciler) alignReplicas(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	rev modelrolloutv1alpha1.ModelRevision,
	tmpl corev1.PodTemplateSpec,
) error {
	want := cr.Spec.Replicas
	existing := r.existingCount(ctx, cr, rev.Release)

	switch {
	case existing < want:
		plan, _, err := r.planCapacity(ctx, cr, planRequest{
			mode:          capacity.ModePreflight,
			targetRelease: rev.Release,
			pending:       want - existing,
		})
		if err != nil {
			return err
		}
		if !plan.Sufficient {
			message := fmt.Sprintf("稳态副本不足：%d/%d，容量还差 %d 字节",
				existing, want, plan.ShortageBytes)
			_ = r.setDegraded(ctx, cr, modelrolloutv1alpha1.ReasonReplicaShortfall, message)
			_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonReplicaShortfall, message)
			return nil
		}
		return r.ensureReplicas(ctx, cr, rev, tmpl, want, plan.Assignments)

	case existing > want:
		if err := r.shrinkRelease(ctx, cr, rev.Release, want); err != nil {
			return err
		}
	}
	return nil
}

// clearRebuildAttemptsForReady 把「已经就绪」的位置的重建计数清零（12.7）。
//
// 不清的话「连续重建」会数成历史累计，一个位置永远碰不到上限以后的恢复通道。
func (r *Reconciler) clearRebuildAttemptsForReady(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	release string,
) error {
	if len(cr.Status.RebuildAttempts) == 0 {
		return nil
	}
	ready := make(map[string]struct{}, len(cr.Status.RebuildAttempts))
	for _, p := range r.livePodsOfRelease(ctx, cr, release) {
		slot, ok := pod.SlotOf(p)
		if !ok || !gatePassed(p) {
			continue
		}
		ready[slot.String()] = struct{}{}
	}

	return r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		for key := range st.RebuildAttempts {
			if _, ok := ready[key]; ok {
				delete(st.RebuildAttempts, key)
			}
		}
	})
}

// recheckConditions 复核三条 condition（详细设计 12.4）。
//
// 这是「只写 condition，不建 Pod 也不删 Pod」的复核：true 要能置回 true，
// 否则一次扩容被拒之后 CapacityAvailable 会永久是 False。
func (r *Reconciler) recheckConditions(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) error {
	if cr.Status.StableRevision != "" {
		plan, _, err := r.planCapacity(ctx, cr, planRequest{
			mode:          capacity.ModePreflight,
			targetRelease: cr.Status.StableRelease,
			pending:       0, // 5.1 末段：稳态复核取 0，只回答「现有副本是否仍装得下」
		})
		if err != nil {
			return err
		}
		switch {
		case plan.Sufficient:
			if err := r.setCapacityCondition(ctx, cr, true, "", ""); err != nil {
				return err
			}
		case plan.MissingCapacityLabel:
			// 缺标签要补标签，不是加卡（5.1 末段）。
			if err := r.setCapacityCondition(ctx, cr, false,
				modelrolloutv1alpha1.ReasonNodeCapacityUnknown, "节点缺显存标签或标签值非法"); err != nil {
				return err
			}
		default:
			if err := r.setCapacityCondition(ctx, cr, false,
				modelrolloutv1alpha1.ReasonCapacityInsufficient, "现有副本已装不下"); err != nil {
				return err
			}
		}
	}

	if err := r.refreshServiceReady(ctx, cr); err != nil {
		return err
	}

	// Degraded 复核：可用副本为 0 时写 NoAvailableReplica，其余情况按「原来那几条原因
	// 都不成立了就置回 False」处理（12.4）。
	if reason := r.unavailableReason(ctx, cr); reason != "" {
		return r.setDegraded(ctx, cr, reason, "可用副本为 0")
	}
	return r.clearDegradedUnless(ctx, cr, "")
}

// unavailableReason 判断 selector 指向的 release 是否一个可服务副本都没有。
func (r *Reconciler) unavailableReason(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) string {
	release := r.selectorRelease(cr)
	if release == "" {
		return ""
	}
	if readyCount(r.podsOfRelease(ctx, cr, release)) > 0 {
		return ""
	}
	return modelrolloutv1alpha1.ReasonNoAvailableReplica
}

// selfHealSelector 实现 selector 自愈（D74、3.2 跨阶段表最后一行）：
// selector 指向的 release 没有可服务副本时，按 stableRelease 优先、其余 release 按创建时间
// 从新到旧找一个有可用副本的版本切过去，并同步写 status.serviceSelector。
//
// 一个都没有时不乱切：只发 NoAvailableReplica 并写 Degraded。节点失联时更要这样——
// 别的版本也没有可用实例，切过去只是把原本正确的 selector 弄乱（4.9）。
func (r *Reconciler) selfHealSelector(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) error {
	selectorRelease := r.selectorRelease(cr)
	if selectorRelease != "" && readyCount(r.podsOfRelease(ctx, cr, selectorRelease)) > 0 {
		return nil
	}

	// 收集「哪些 release 有可用副本」和它们的最近创建时间。
	readyByRelease := map[string]int32{}
	newest := map[string]time.Time{}
	allPods, err := r.listPods(ctx, cr)
	if err != nil {
		return err
	}
	for _, p := range allPods.Items {
		release := p.Labels[modelrolloutv1alpha1.LabelRelease]
		if release == "" || p.DeletionTimestamp != nil {
			continue
		}
		if t, ok := newest[release]; !ok || p.CreationTimestamp.After(t) {
			newest[release] = p.CreationTimestamp.Time
		}
		if gatePassed(&p) {
			readyByRelease[release]++
		}
	}

	order := make([]string, 0, len(readyByRelease))
	for release := range readyByRelease {
		if release == selectorRelease {
			continue
		}
		order = append(order, release)
	}
	slices.SortStableFunc(order, func(a, b string) int {
		// stableRelease 永远排第一：它是当前稳定版本。
		if a == cr.Status.StableRelease {
			return -1
		}
		if b == cr.Status.StableRelease {
			return 1
		}
		switch {
		case newest[a].After(newest[b]):
			return -1
		case newest[b].After(newest[a]):
			return 1
		default:
			return 0
		}
	})

	for _, release := range order {
		if readyByRelease[release] == 0 {
			continue
		}
		if err := r.switchSelector(ctx, cr, release); err != nil {
			if errors.Is(err, errServiceConflict) {
				return nil
			}
			return err
		}
		_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonSelectorSelfHealed,
			fmt.Sprintf("selector 指向的版本没有可用副本，已切到 release %s", release))
		return nil
	}

	// 一个可用版本都没有。节点失联时 Pod 的 condition 不可信，只报 NoAvailableReplica（4.9）。
	message := "所有 release 都没有可服务副本"
	if r.podsOnNotReadyNodes(ctx, cr) {
		message = "Pod 所在节点 NotReady，kubelet 不上报状态；按 4.9 不删 Pod、不动 selector"
	}
	_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonNoAvailableReplica, message)
	return r.setDegraded(ctx, cr, modelrolloutv1alpha1.ReasonNoAvailableReplica, message)
}

// podsOnNotReadyNodes 判断本 CR 的 Pod 是不是都落在 NotReady 的节点上（4.9）。
//
// 判据落在 Node 上而不是 Pod 的 condition：kubelet 失联后 Pod 的 condition 不再更新。
func (r *Reconciler) podsOnNotReadyNodes(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) bool {
	pods, err := r.listPods(ctx, cr)
	if err != nil {
		// 这个函数只用来给 Event message 拼「哪些 Pod 在失联节点上」，
		// 读失败不该中断本轮，返回 false 即可。
		r.logError(ctx, cr, err, "列出 Pod 失败，跳过节点失联检查")
		return false
	}
	if len(pods.Items) == 0 {
		return false
	}

	nodes := &corev1.NodeList{}
	if err := r.List(ctx, nodes); err != nil {
		return false
	}
	notReady := map[string]bool{}
	for i := range nodes.Items {
		n := &nodes.Items[i]
		ready := true
		for _, cond := range n.Status.Conditions {
			if cond.Type == corev1.NodeReady {
				ready = cond.Status == corev1.ConditionTrue
				break
			}
		}
		notReady[n.Name] = !ready
	}

	scheduled := 0
	for i := range pods.Items {
		node := pods.Items[i].Spec.NodeName
		if node == "" {
			continue
		}
		scheduled++
		if !notReady[node] {
			return false
		}
	}
	return scheduled > 0
}

// ---- 4.8 扩缩容 ----

// runScaling 处理「只改 replicas」的情况（详细设计 4.8）。
//
// 三条不能错的：
//   - 用的版本是 status.stableRevision，不是 spec.revision（spec 可能还是上一回滚掉的值）；
//   - 扩容先过容量预检，pendingCount 按 stableRelease 过滤现有 Pod 后再算；
//   - 不够就不建，CapacityAvailable 置 False 并发同名 Event，phase 保持 Idle。
//
// 另外它还是 ScaleIn 阶段 spec 变更的出口（G9）：停止缩容、把 stable 补回 replicas、回 Idle。
func (r *Reconciler) runScaling(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (ReconcileResult, error) {
	if cr.Status.Phase == modelrolloutv1alpha1.PhaseScaleIn {
		return r.abortScaleIn(ctx, cr)
	}

	stableRev, stableTmpl, err := r.stableRevisionOf(cr)
	if err != nil {
		_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonNoAvailableReplica, err.Error())
		_ = r.setDegraded(ctx, cr, modelrolloutv1alpha1.ReasonNoAvailableReplica, err.Error())
		return ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds}, nil
	}

	want := cr.Spec.Replicas
	existing := r.existingCount(ctx, cr, stableRev.Release)

	if existing < want {
		// 4.8：按 stableRelease 过滤现有 Pod，待创建数等于 replicas 减这个 release 已有的副本。
		plan, _, perr := r.planCapacity(ctx, cr, planRequest{
			mode:          capacity.ModePreflight,
			targetRelease: stableRev.Release,
			pending:       want - existing,
		})
		if perr != nil {
			return ReconcileResult{}, perr
		}
		if !plan.Sufficient {
			message := fmt.Sprintf("扩容被拒：%d → %d 个副本，容量还差 %d 字节",
				existing, want, plan.ShortageBytes)
			_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonCapacityInsufficient, message)
			if err := r.setCapacityCondition(ctx, cr, false,
				modelrolloutv1alpha1.ReasonCapacityInsufficient, message); err != nil {
				return ReconcileResult{}, err
			}
			// phase 保持 Idle，等用户加卡或改小 replicas（4.8）。
			return ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds}, nil
		}
		if err := r.ensureReplicas(ctx, cr, stableRev, *stableTmpl, want, plan.Assignments); err != nil {
			return ReconcileResult{}, err
		}
		if err := r.setCapacityCondition(ctx, cr, true, "", ""); err != nil {
			return ReconcileResult{}, err
		}
	} else if existing > want {
		// 4.8：按 6.2 的优先级删到目标数量；不等 Pod 真正终止就直接算下一轮会重复计数。
		if err := r.shrinkRelease(ctx, cr, stableRev.Release, want); err != nil {
			return ReconcileResult{}, err
		}
		return ReconcileResult{Requeue: true, AfterSeconds: probeRetrySeconds}, nil
	}

	return ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds}, nil
}

// abortScaleIn 实现 4.1 的 G9：ScaleIn 阶段 spec 变了就停止缩容，把 stable 补回 replicas，
// 清 activeRevision 回 Idle，phaseReason 与 Event 写 SpecConflict，且不刷新基准。
func (r *Reconciler) abortScaleIn(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (ReconcileResult, error) {
	_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonSpecConflict,
		"缩容过程中 spec 变更，停止缩容并把 stable 副本补回 replicas")

	if stableRev, stableTmpl, err := r.stableRevisionOf(cr); err == nil {
		if err := r.ensureStableReplicas(ctx, cr, stableRev, *stableTmpl, cr.Spec.Replicas); err != nil {
			return ReconcileResult{}, err
		}
	}

	// 12.7：activeRevision / activeRelease 在回 Idle 时清。
	if err := r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		st.ActiveRevision = ""
		st.ActiveRelease = ""
		st.ActiveTemplate = nil
		st.ActiveRuntime = nil
	}); err != nil {
		return ReconcileResult{}, err
	}
	return r.transition(ctx, cr, modelrolloutv1alpha1.PhaseIdle, modelrolloutv1alpha1.ReasonSpecConflict)
}

// ---- 4.6 人工回滚 ----

// runManualRollback 处理「selector 之外还指向 stable」的人工回滚路径（详细设计 4.6）。
//
// 四种入口：
//   - Idle + 指纹等于 stable：真正的人工回滚，进 RollingBack（重置起点的规则同 Preflight）；
//   - 进行中 + 用户改回 stable 或改成第三个版本：中止本次发布进 RollingBack（4.5）；
//   - 回滚两阶段：spec 变更一律拒绝，只发 Event，不改 phase（3.2、4.5）；
//   - Failed + 已切流且旧 release 被缩掉：按 stableTemplate 重建（4.7 第四支）。
func (r *Reconciler) runManualRollback(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (ReconcileResult, error) {
	// A2/3.3：回滚两阶段也要走超时判定。
	// route.go 对 IsRollback() 只回 PathManualRollback，而只有 advance 调 CheckTimeout；
	// 不在这里补一次的话，回滚卡死永远不会转 Failed，整个对象就停在那里。
	// 3.2 的出口：RollingBack / Rebuilding 超时 → Failed，reason=Timeout（总超时同理）。
	now := r.now()
	verdict, err := r.CheckTimeout(cr, now, r.progressNow(ctx, cr, now))
	if err != nil {
		return ReconcileResult{}, err
	}
	if verdict.Exempted {
		if err := r.applyExemption(ctx, cr, now); err != nil {
			return ReconcileResult{}, err
		}
		return ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds}, nil
	}
	if verdict.TimedOut {
		return r.onTimeout(ctx, cr, verdict)
	}

	switch {
	case cr.Status.Phase.IsRollback():
		// 4.5/3.2：回滚期间 spec 变更一律拒绝，只发 reason 为 SpecConflict 的 Event。
		if r.specChangedSinceObserved(cr) || r.retryChangedSinceObserved(cr) {
			_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonSpecConflict,
				"回滚进行中，忽略本次 spec 变更")
		}
		if cr.Status.Phase == modelrolloutv1alpha1.PhaseRollingBack {
			return r.runRollingBack(ctx, cr)
		}
		return r.runRebuilding(ctx, cr)

	case cr.Status.Phase == modelrolloutv1alpha1.PhaseFailed:
		// 4.7 第四支：已切流且旧 release 的 Pod 已被缩掉，按 stableTemplate 重建。
		next, err := r.SM.Next(modelrolloutv1alpha1.PhaseFailed,
			FailedRecoverEvent{SwitchedOver: true})
		if err != nil {
			return ReconcileResult{}, err
		}
		return r.transition(ctx, cr, next, "")

	case cr.Status.Phase == modelrolloutv1alpha1.PhaseIdle:
		return r.enterManualRollback(ctx, cr)

	default:
		// 进行中的阶段：selector 已经指向 canary，删掉就是线上事故，只能转回滚（4.6）。
		return r.enterRollingBackFromInFlight(ctx, cr)
	}
}

// enterManualRollback 从 Idle 进入 RollingBack（详细设计 4.6）：
// 不建 canary，直接走 4.5 的三支；result 记 Aborted，不写 lastFailedFingerprint。
func (r *Reconciler) enterManualRollback(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (ReconcileResult, error) {
	if err := r.enterRollbackState(ctx, cr); err != nil {
		return ReconcileResult{}, err
	}
	return r.transition(ctx, cr, modelrolloutv1alpha1.PhaseRollingBack, modelrolloutv1alpha1.ReasonAborted)
}

// enterRollingBackFromInFlight 处理进行中的发布被用户中止（改回 stable 或改成第三个版本）。
func (r *Reconciler) enterRollingBackFromInFlight(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (ReconcileResult, error) {
	if err := r.enterRollbackState(ctx, cr); err != nil {
		return ReconcileResult{}, err
	}
	return r.transition(ctx, cr, modelrolloutv1alpha1.PhaseRollingBack, modelrolloutv1alpha1.ReasonAborted)
}

// enterRollbackState 做「进入回滚」那一轮的重置（详细设计 4.1）：
// 人工回滚不经过 Preflight，不重置 rolloutStartedAt 的话第一轮就拿上一次发布的起点去比总超时；
// rolloutID 也要换新的，否则回滚的日志会挂在上一轮 ID 下面。
func (r *Reconciler) enterRollbackState(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) error {
	now := r.now()
	rolloutID := newRolloutID(r.now(), cryptorand.Reader)
	return r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		mt := metav1.NewTime(now)
		st.RolloutStartedAt = &mt
		st.RolloutID = rolloutID
		st.AnalysisState = &modelrolloutv1alpha1.AnalysisState{}
		st.RetryCount = 0
	})
}

// ---- RollbackBlocked（3.2、4.1 的 M 分支）----

// runRollbackBlocked 处理「指纹命中 lastFailedFingerprint」：跑稳态六件事，
// 拦一次发一条 Event，phase 保持 Idle，phaseReason 写 RollbackBlocked（12.8 的例外之一）。
func (r *Reconciler) runRollbackBlocked(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (ReconcileResult, error) {
	_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonRollbackBlocked,
		"当前 spec 命中上一次失败版本的指纹，已停止重复发布；改 retry 注解可强制重试")

	if err := r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		// phase 已由路由保证是 Idle，这里只补 phaseReason（12.8 的例外之一）。
		st.PhaseReason = modelrolloutv1alpha1.ReasonRollbackBlocked
	}); err != nil {
		return ReconcileResult{}, err
	}

	return r.runSteadyState(ctx, cr)
}

// ---- 终态收尾（4.1 的 FS 分支、12.7 的 revisionHistory）----

// runPromoted 写 revisionHistory（Succeeded），清 activeRevision，转 Idle。
//
// 记的历史版本是本次发布的版本（stableRevision），不是当时 spec 的指纹：
// 发布后期用户可以再提交一次 spec，被 reject 挡在门外，记当前 spec 会把新意图静默吞掉（4.1 末段）。
func (r *Reconciler) runPromoted(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (ReconcileResult, error) {
	revision := cr.Status.ActiveRevision
	if revision == "" {
		revision = cr.Status.StableRevision
	}

	// Promoted 记的是本次发布版本的指纹（4.1 末段）。
	fingerprint := r.releaseFingerprint(cr)
	if fingerprint == "" {
		if fp, err := stableFingerprint(cr.Status.StableRevision, cr.Status.StableTemplate); err == nil {
			fingerprint = fp
		}
	}

	record := modelrolloutv1alpha1.RevisionRecord{
		Revision:  revision,
		Phase:     modelrolloutv1alpha1.PhasePromoted,
		StartedAt: cr.Status.RolloutStartedAt,
		Result:    modelrolloutv1alpha1.ResultSucceeded,
	}
	// 幂等：历史里已经有这条记录时不再打点。否则「写历史成功、patch 失败」的重入
	// 会把一次发布记成两次（9.1 的 rollout_total 是终局计数，不能虚高）。
	alreadyRecorded := historyHasRecord(cr.Status.RevisionHistory, record)
	if err := r.Status.AppendHistory(ctx, keyOf(cr), record, r.now()); err != nil {
		return ReconcileResult{}, err
	}

	if err := r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		if fingerprint != "" {
			st.ObservedSpecHash = fingerprint
		}
		// 12.7：activeRevision / activeRelease / activeTemplate 在 Promoted 收尾时清。
		st.ActiveRevision = ""
		st.ActiveRelease = ""
		st.ActiveTemplate = nil
		st.ActiveRuntime = nil
	}); err != nil {
		return ReconcileResult{}, err
	}

	// 9.1：走到这里才算这次发布真的成了，记终局与耗时。
	if !alreadyRecorded {
		r.observeRolloutFinished(string(modelrolloutv1alpha1.ResultSucceeded), cr.Status.RolloutStartedAt, r.now())
	}

	next, err := r.SM.Next(modelrolloutv1alpha1.PhasePromoted, HistoryWrittenEvent{})
	if err != nil {
		return ReconcileResult{}, err
	}
	return r.transition(ctx, cr, next, "")
}

// runRolledBack 写 revisionHistory 并转 Idle（4.6、4.7）。
//
// 两条区别（4.6）：自动回滚 result 记 Failed 并写 lastFailedFingerprint（拦重复发布）；
// 人工回滚 result 记 Aborted，不写 lastFailedFingerprint（目标本来就是 stable）。
//
// 基准按 12.7 处理：observedSpecHash 回退到本次发布版本的指纹；如果当前指纹等于 stable
// （人工回滚后的正常状态），改成刷新——不刷的话下一轮 Idle 又判「指纹变了且等于 stable」，
// 再次进人工回滚，无限循环。
func (r *Reconciler) runRolledBack(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (ReconcileResult, error) {
	// 是否人工回滚：自动回滚时 activeRevision 一定是坏版本且和 stable 不同；
	// 人工回滚从 Idle 进来，activeRevision 为空（上一轮收尾已经清掉）。
	manual := cr.Status.ActiveRevision == "" ||
		cr.Status.ActiveRevision == cr.Status.StableRevision

	revision := cr.Status.ActiveRevision
	if revision == "" {
		revision = cr.Status.StableRevision
	}
	fingerprint := r.releaseFingerprint(cr)
	if fingerprint == "" {
		if fp, err := stableFingerprint(cr.Status.StableRevision, cr.Status.StableTemplate); err == nil {
			fingerprint = fp
		}
	}

	// 12.7：指纹等于 stable 才刷。
	if specFingerprint, err := SpecFingerprint(cr.Spec); err == nil && r.specEqualsStable(cr) {
		fingerprint = specFingerprint
	}

	result := modelrolloutv1alpha1.ResultFailed
	if manual {
		result = modelrolloutv1alpha1.ResultAborted
	}
	record := modelrolloutv1alpha1.RevisionRecord{
		Revision:  revision,
		Phase:     modelrolloutv1alpha1.PhaseRolledBack,
		StartedAt: cr.Status.RolloutStartedAt,
		Result:    result,
	}
	// 幂等：同 runPromoted，历史已有这条记录时不再打点。
	alreadyRecorded := historyHasRecord(cr.Status.RevisionHistory, record)
	if err := r.Status.AppendHistory(ctx, keyOf(cr), record, r.now()); err != nil {
		return ReconcileResult{}, err
	}

	var lastFailedFingerprint string
	if !manual {
		lastFailedFingerprint = fingerprint
	}

	if err := r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		if fingerprint != "" {
			st.ObservedSpecHash = fingerprint
		}
		if lastFailedFingerprint != "" {
			st.LastFailedFingerprint = lastFailedFingerprint
		}
		// 12.7：回滚完成后 rebuildAttempts 清零、retryCount 清零。
		st.RebuildAttempts = nil
		st.RetryCount = 0
		// 12.7：activeRevision / activeRelease / activeTemplate 在 RolledBack 收尾时清。
		st.ActiveRevision = ""
		st.ActiveRelease = ""
		st.ActiveTemplate = nil
		st.ActiveRuntime = nil
	}); err != nil {
		return ReconcileResult{}, err
	}

	// 9.1：回滚到终局，记结果（失败/人工中止）与两端耗时。
	// rollback_duration_seconds 从进 RollingBack 起算，不从 RolloutStartedAt 起算：
	// 自动回滚通常发生在观察期之后，用发布起点量会把观察期也算进回滚耗时。
	if !alreadyRecorded {
		now := r.now()
		r.observeRolloutFinished(result, cr.Status.RolloutStartedAt, now)
		source := "Auto"
		if manual {
			source = "Manual"
		}
		r.observeRollbackFinished(source, cr.Status.RollbackStartedAt, now)
	}

	next, err := r.SM.Next(modelrolloutv1alpha1.PhaseRolledBack, HistoryWrittenEvent{})
	if err != nil {
		return ReconcileResult{}, err
	}
	return r.transition(ctx, cr, next, "")
}

// ---- 4.7 失败保留现场 ----

// runFailed 执行 4.7：
//
//   - 有出口（spec / retry / 节点快照变了）时先删上一次失败留下的 canary、等它从列表消失、
//     清 activeRevision、转 Idle。不删的话容量计算把它算进占用，新发布按默认策略必然判不够；
//   - 没出口时保留现场：selector 已指向 canary 且 stable 有可用副本就切回去；
//     stable 没有可用副本时这一轮不切（切到没有可用 Pod 的 release 就是断流）；
//   - 分析失败且关掉自动回滚时，canary 留到 failedTTLSeconds 到期再删，删完才补副本。
//
//nolint:gocyclo // 4.7 的失败保留现场分五支（TTL 到期、canary 还在、要补副本…），拆开反而看不出顺序。
func (r *Reconciler) runFailed(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (ReconcileResult, error) {
	if r.specChangedSinceObserved(cr) || r.retryChangedSinceObserved(cr) ||
		r.nodeSnapshotChanged(ctx, cr) {
		return r.exitFailed(ctx, cr)
	}

	if cr.Status.StableRevision == "" {
		// 首部署失败：没有旧版本可切可扩，不动 selector（4.7）。
		if err := r.recheckConditions(ctx, cr); err != nil {
			return ReconcileResult{}, err
		}
		return ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds}, nil
	}

	stableRelease := cr.Status.StableRelease
	selectorRelease := r.selectorRelease(cr)
	stableReady := readyCount(r.podsOfRelease(ctx, cr, stableRelease)) > 0

	// 已切流但旧版本没有可用 Pod：这一轮不切，canary 继续服务（4.7 第四支）。
	if selectorRelease != "" && selectorRelease != stableRelease && !stableReady {
		_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonNoAvailableReplica,
			"stable 没有可服务副本，暂不切回；canary 继续服务")
		if err := r.setDegraded(ctx, cr, modelrolloutv1alpha1.ReasonNoAvailableReplica,
			"stable 没有可服务副本"); err != nil {
			return ReconcileResult{}, err
		}
		return ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds}, nil
	}

	// 已切流且旧版本有可用 Pod：切回去，线上先恢复（4.7）。
	if selectorRelease != "" && selectorRelease != stableRelease && stableReady {
		if err := r.switchSelector(ctx, cr, stableRelease); err != nil {
			if errors.Is(err, errServiceConflict) {
				return ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds}, nil
			}
			return ReconcileResult{}, err
		}
		// 等 kube-proxy 传播（4.3）。没等够不是失败，是「下一轮再来」。
		if res, waiting, werr := r.awaitPropagation(ctx, cr); werr != nil {
			return ReconcileResult{}, werr
		} else if waiting {
			return res, nil
		}
		if err := r.settleInterruptWindow(ctx, cr); err != nil {
			return ReconcileResult{}, err
		}
	}

	// canary 还在：保留现场，等情况见 4.7（分析失败 + 关掉自动回滚走 TTL）。
	canary := cr.Status.ActiveRelease
	if canary != "" && canary != stableRelease {
		ttl := cr.Spec.FailedTTLSeconds
		if ttl <= 0 || cr.Status.FailedSince == nil {
			// TTL 为 0 表示不自动清理：补齐不会发生，服务停在 rollbackReplicas 个副本上。
			if err := r.setDegraded(ctx, cr, modelrolloutv1alpha1.ReasonReplicaShortfall,
				"失败现场保留中（failedTTLSeconds=0），副本数不足"); err != nil {
				return ReconcileResult{}, err
			}
			return ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds}, nil
		}
		if r.now().Sub(cr.Status.FailedSince.Time) < time.Duration(ttl)*time.Second {
			// TTL 未到：先不补副本，canary 还占着显存（4.7）。
			return ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds}, nil
		}

		// TTL 到期：先删 canary 释放显存，下一轮再补副本（4.7）。
		// 要等 terminating 的 Pod 真正消失：它们的显存还没释放。
		if len(r.podsOfRelease(ctx, cr, canary)) > 0 {
			if err := r.shrinkRelease(ctx, cr, canary, 0); err != nil {
				return ReconcileResult{}, err
			}
			return ReconcileResult{Requeue: true, AfterSeconds: probeRetrySeconds}, nil
		}

		// 现场已经清干净：记 lastFailedFingerprint（12.7：TTL 到期清完现场那一轮也写）。
		fingerprint := r.releaseFingerprint(cr)
		if err := r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
			if fingerprint != "" {
				st.LastFailedFingerprint = fingerprint
			}
			st.ActiveRelease = ""
			st.ActiveTemplate = nil
			st.ActiveRuntime = nil
		}); err != nil {
			return ReconcileResult{}, err
		}
		return ReconcileResult{Requeue: true, AfterSeconds: probeRetrySeconds}, nil
	}

	// 没有 canary 遗留：按 stableTemplate 把副本补回 replicas（4.7）。
	stableRev, stableTmpl, err := r.stableRevisionOf(cr)
	if err == nil {
		if err := r.ensureStableReplicas(ctx, cr, stableRev, *stableTmpl, cr.Spec.Replicas); err != nil {
			return ReconcileResult{}, err
		}
	}

	if err := r.recheckConditions(ctx, cr); err != nil {
		return ReconcileResult{}, err
	}
	return ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds}, nil
}

// exitFailed 执行 3.2 的 Failed 出口：先删遗留 canary、等它从 Pod 列表消失，
// 再清 activeRevision 回 Idle（不等就重走的话，terminating 的 Pod 还占着显存）。
func (r *Reconciler) exitFailed(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (ReconcileResult, error) {
	canary := cr.Status.ActiveRelease
	if canary != "" && canary != cr.Status.StableRelease {
		if len(r.podsOfRelease(ctx, cr, canary)) > 0 {
			if err := r.shrinkRelease(ctx, cr, canary, 0); err != nil {
				return ReconcileResult{}, err
			}
			return ReconcileResult{Requeue: true, AfterSeconds: probeRetrySeconds}, nil
		}
	}

	// 12.7：Failed 出口回 Idle 时清 activeRevision / activeRelease / activeTemplate。
	if err := r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		st.ActiveRevision = ""
		st.ActiveRelease = ""
		st.ActiveTemplate = nil
		st.ActiveRuntime = nil
	}); err != nil {
		return ReconcileResult{}, err
	}

	// 迁移仍然走状态机（3.2：Failed + spec/retry/节点快照变更 → Idle）。
	next, err := r.SM.Next(modelrolloutv1alpha1.PhaseFailed, SpecChangedEvent{
		FirstDeploy: cr.Status.StableRevision == "",
	})
	if err != nil {
		return ReconcileResult{}, err
	}
	return r.transition(ctx, cr, next, "")
}
