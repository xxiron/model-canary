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
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/sjx/model-rollout/api/v1alpha1"
)

// 本文件是详细设计 4.1 路由图的实现：回答「这一轮该走哪条路」。
//
// 判定顺序是死的，不能换（4.1 第二步）：
//  1. 先看 retry 变没变，变了就先清 lastFailedFingerprint（用户的强制重试信号）；
//  2. 再看指纹有没有命中 lastFailedFingerprint，命中就只写 condition 不动作；
//  3. 最后看指纹变没变：变了进回滚或发布，没变就是稳态。
//
// 还有两条容易写错的：
//   - 先看要不要发布、再看要不要扩缩容。反过来会先按新副本数把旧版本扩容，
//     把 surge 需要的那份显存吃掉，进 Preflight 必然判不够；
//   - Failed 是终态，三个基准任一变化都算重启信号，包括只改 replicas，这时不看 conflictPolicy。

// Route 返回这一轮该走的路（详细设计 4.1）。
func (r *Reconciler) Route(ctx context.Context, cr *v1alpha1.ModelRollout) (Path, error) {
	st := cr.Status

	// phase 为空要当成 Idle。全新对象在 status 还没写之前 phase 就是零值，
	// 而 CRD schema 的 default 只在 apiserver 落盘时生效——fake client 和
	// 某些 PATCH 场景下读到的就是 ""。不兜的话它会走进「进行中的阶段」分支，
	// 进而落到 advance 的 switch 里没有 case 的默认分支，每轮 requeue 空转。
	phase := st.Phase
	if phase == "" {
		phase = v1alpha1.PhaseIdle
	}

	// ---- 终态与回滚中的阶段优先（4.1 的 F0 分支）----
	switch {
	case phase == v1alpha1.PhaseFailed:
		return r.routeFailed(ctx, cr)
	case phase.IsRollback():
		// 回滚两阶段一律推进回滚；spec 变更只发 SpecConflict Event，不改 phase。
		if r.specChangedSinceObserved(cr) {
			r.Events.EmitWarning(cr, v1alpha1.ReasonSpecConflict,
				"回滚进行中，忽略本次 spec 变更")
		}
		return PathManualRollback, nil
	case phase == v1alpha1.PhasePromoted, phase == v1alpha1.PhaseRolledBack:
		// 终态收尾：写 history、清 activeRevision、转 Idle（在本轮 Step 里做）。
		return PathSteady, nil
	}

	// ---- 进行中的阶段：先判 spec 要不要中断（4.1 的 G 分支）----
	if phase != v1alpha1.PhaseIdle {
		if r.specChangedSinceObserved(cr) {
			return r.routeInFlightSpecChange(ctx, cr)
		}
		return PathRollout, nil
	}

	// ---- Idle：入口分流（4.1 的 F / H 分支）----
	return r.routeIdle(ctx, cr)
}

// routeIdle 实现 4.1 路由图里 F/H/J 那一片。
func (r *Reconciler) routeIdle(ctx context.Context, cr *v1alpha1.ModelRollout) (Path, error) {
	st := cr.Status

	// 首次创建：还没有任何基准。
	if st.ObservedSpecHash == "" && st.StableRevision == "" {
		return PathFirstDeploy, nil
	}

	// 只改 replicas 且已有 stable：走 4.8，不换阶段。
	if st.StableRevision != "" && !r.specChangedSinceObserved(cr) && r.replicasChangedSinceObserved(cr) {
		return PathScaling, nil
	}

	retryChanged := r.retryChangedSinceObserved(cr)
	fingerprint, err := SpecFingerprint(cr.Spec)
	if err != nil {
		return "", err
	}
	specChanged := st.ObservedSpecHash != "" && st.ObservedSpecHash != fingerprint

	// H：指纹或 retry 变了，或指纹命中 lastFailedFingerprint。
	if !specChanged && !retryChanged {
		// F1：没变。有 stable 就稳态，没有就说明首部署没成功过，按发布路径重发。
		if st.StableRevision != "" {
			return PathSteady, nil
		}
		return PathFirstDeploy, nil
	}

	// J：retry 变了吗？变了先清 lastFailedFingerprint（用户的强制重试信号）。
	if retryChanged {
		r.clearLastFailedFingerprint(ctx, cr)
	} else {
		// J1：指纹命中失败版本 -> 只发 Event，跑稳态六件事，不动作。
		if st.LastFailedFingerprint != "" && st.LastFailedFingerprint == fingerprint {
			return PathRollbackBlocked, nil
		}
	}

	// J2：指纹变了吗？
	if specChanged {
		// 变，且 revision 与 template 都等于 stable 的 -> 人工回滚。
		if r.specEqualsStable(cr) {
			return PathManualRollback, nil
		}
		return PathRollout, nil
	}

	// J3：没变。指纹等于 stable 的 -> 稳态；否则 stable 缺失或落后 -> 发布。
	if r.specEqualsStable(cr) {
		return PathSteady, nil
	}
	if st.StableRevision == "" {
		return PathFirstDeploy, nil
	}
	return PathRollout, nil
}

// routeInFlightSpecChange 处理进行中阶段收到 spec 变更（4.1 的 G2/G3/G7/G9）。
func (r *Reconciler) routeInFlightSpecChange(ctx context.Context, cr *v1alpha1.ModelRollout) (Path, error) {
	st := cr.Status

	// G9：ScaleIn 阶段 spec 变了 -> 停止缩容，按 4.8 把 stable 补回 replicas，回 Idle。
	if st.Phase == v1alpha1.PhaseScaleIn {
		return PathScaling, nil
	}

	// G7：首部署中（stableRevision 为空）-> 删本次已建的 Pod，回 Idle，不看 conflictPolicy。
	if st.StableRevision == "" {
		return PathFirstDeploy, nil
	}

	// G2：已经切流（selector 指向的不是 stable）-> 转 RollingBack。
	// 删掉 canary 就是线上事故，不能 abort。
	if r.selectorPointsToCanary(cr) {
		return PathManualRollback, nil
	}

	// G3：selector 还指向 stable -> 按 conflictPolicy。abort 由 Step 处理，reject 只发 Event。
	return PathRollout, nil
}

// routeFailed 处理 Failed 终态的三个出口（详细设计 3.2、4.7）。
func (r *Reconciler) routeFailed(ctx context.Context, cr *v1alpha1.ModelRollout) (Path, error) {
	st := cr.Status

	// 出口一：spec 或 retry 注解变更。
	if r.specChangedSinceObserved(cr) || r.retryChangedSinceObserved(cr) {
		return PathFirstDeploy, nil
	}

	// 出口二：节点集合或容量标签映射变了（为 NodeCapacityUnknown 准备）。
	if r.nodeSnapshotChanged(ctx, cr) {
		return PathFirstDeploy, nil
	}

	// 出口三：已切流、stableRevision 非空且旧 release 的 Pod 已被缩掉 -> Rebuilding。
	if st.StableRevision != "" && r.selectorPointsToCanary(cr) && r.noPodsForRelease(ctx, cr, st.StableRelease) {
		return PathManualRollback, nil
	}

	// 没有出口：执行 4.7 的失败保留现场。
	return PathSteady, nil
}

// ---- 基准比对 ----

// specChangedSinceObserved 判断 spec 指纹是否与 status 里记的不同。
// observedSpecHash 为空视为首次处理，跳过冲突判定（详细设计 3.3 末段）。
func (r *Reconciler) specChangedSinceObserved(cr *v1alpha1.ModelRollout) bool {
	if cr.Status.ObservedSpecHash == "" {
		return false
	}
	f, err := SpecFingerprint(cr.Spec)
	if err != nil {
		return false
	}
	return cr.Status.ObservedSpecHash != f
}

// replicasChangedSinceObserved 判断副本数是否与快照不同。
func (r *Reconciler) replicasChangedSinceObserved(cr *v1alpha1.ModelRollout) bool {
	return cr.Status.ObservedReplicas != cr.Spec.Replicas
}

// retryChangedSinceObserved 判断 retry 注解是否与快照不同（详细设计 4.1）。
// retry 是 Failed 唯一的软出口：用户改注解说不了 spec，只比指纹的话改动无任何反应。
func (r *Reconciler) retryChangedSinceObserved(cr *v1alpha1.ModelRollout) bool {
	return cr.Annotations[v1alpha1.AnnotationRetry] != cr.Status.ObservedRetry
}

// specEqualsStable 判断当前 spec 是否「revision 与 template 都等于 stable 的」（人工回滚入口）。
func (r *Reconciler) specEqualsStable(cr *v1alpha1.ModelRollout) bool {
	st := cr.Status
	if st.StableRevision == "" || st.StableTemplate == nil {
		return false
	}
	if cr.Spec.Revision != st.StableRevision {
		return false
	}
	cur, err := SpecFingerprint(cr.Spec)
	if err != nil {
		return false
	}
	// stableTemplate 单独算一次哈希来比对（详细设计 12.3：stableTemplateHash 只对 stableTemplate 算）。
	stableHash, err := stableFingerprint(st.StableRevision, st.StableTemplate)
	if err != nil {
		return false
	}
	return cur == stableHash
}

// selectorPointsToCanary 判断 Service 现在的 selector 是否已经不指向 stable release。
// 优先用 status.serviceSelector（控制器自己写的基准），没有就退化为「有 activeRelease 且不等于 stable」。
func (r *Reconciler) selectorPointsToCanary(cr *v1alpha1.ModelRollout) bool {
	st := cr.Status
	sel := st.ServiceSelector
	if rel, ok := sel[v1alpha1.LabelRelease]; ok && rel != "" {
		return st.StableRelease != "" && rel != st.StableRelease
	}
	return st.ActiveRelease != "" && st.StableRelease != "" && st.ActiveRelease != st.StableRelease
}

// clearLastFailedFingerprint 在 retry 变化时清掉失败指纹（详细设计 4.1）。
//
// 必须用调用方传下来的 ctx，不能用 context.Background()：后者丢掉取消信号和 trace，
// 一旦 apiserver 卡住，这一轮 reconcile 就没有办法被打断。
//
// 返回值故意忽略：清指纹是「尽力而为」的辅助动作，清不掉不影响本轮路由结论——
// 指纹仍然命中时 Route 会返回 RollbackBlocked，下一轮还会再试一次，不会误发布。
func (r *Reconciler) clearLastFailedFingerprint(ctx context.Context, cr *v1alpha1.ModelRollout) {
	if cr.Status.LastFailedFingerprint == "" {
		return
	}
	_ = r.Status.Patch(ctx, client.ObjectKeyFromObject(cr),
		func(st *v1alpha1.ModelRolloutStatus) {
			st.LastFailedFingerprint = ""
			st.RetryCount = 0
			st.RebuildAttempts = nil
		})
}

// noPodsForRelease 判断某个 release 是否已经没有 Pod（包括 terminating 的）。
func (r *Reconciler) noPodsForRelease(ctx context.Context, cr *v1alpha1.ModelRollout, release string) bool {
	if release == "" {
		return true
	}
	pods := r.listPods(ctx, cr)
	for i := range pods.Items {
		if pods.Items[i].Labels[v1alpha1.LabelRelease] == release {
			return false
		}
	}
	return true
}

// nodeSnapshotChanged 比较节点集合与「节点名 -> 显存标签」映射（详细设计 3.3 末段）。
// 空值按匹配处理：按不匹配的话每轮都会判「节点变了」直接回 Idle，
// 容量不够时形成 Failed 和 Idle 反复抖，TTL 永远到不了。
func (r *Reconciler) nodeSnapshotChanged(ctx context.Context, cr *v1alpha1.ModelRollout) bool {
	current := r.nodeSnapshot(ctx)
	recorded := cr.Status.NodeSnapshot

	if len(recorded) == 0 {
		return false
	}
	if len(current) != len(recorded) {
		return true
	}
	for name, v := range recorded {
		if current[name] != v {
			return true
		}
	}
	return false
}

// ---- 其它小工具 ----

var _ = types.NamespacedName{}
var _ = apierrors.IsNotFound
var _ = time.Now
