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

// 本文件是分派层的公共部分：各阶段共用的工具、删除流程、finalizer、
// 8.1 的错误分类与恢复期只读巡检，以及 4.1/12.7 的基准刷新。
//
// 三条贯穿全文件的约束：
//  1. phase 只由 r.transition 写（它调 StateMachine 的结论），这里一处都不直接赋值；
//  2. 时间一律取 r.Clock.Now()，绝不调 time.Now（详细设计第 10 节）；
//  3. 所有 status 写走 StatusStore 的字段级 Patch，不整对象覆盖（详细设计 6.3）。

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	modelrolloutv1alpha1 "github.com/xxiron/model-rollout/api/v1alpha1"
	"github.com/xxiron/model-rollout/internal/capacity"
	"github.com/xxiron/model-rollout/internal/clock"
	"github.com/xxiron/model-rollout/internal/pod"
	"github.com/xxiron/model-rollout/internal/traffic"
)

// 本轮算出来的几个「下次时间」（详细设计 12.6）。同一轮里取最小值，用 mergeRequeue。
const (
	// steadyIntervalSeconds 是稳态巡检间隔（12.6）。
	steadyIntervalSeconds int32 = modelrolloutv1alpha1.DefaultSteadyStateIntervalSeconds
	// probeRetrySeconds 是探测失败后的重试间隔（8.2：固定 5 秒）。
	probeRetrySeconds int32 = modelrolloutv1alpha1.DefaultProbeRetryIntervalSeconds
	// analysisSampleSeconds 是观察期采样间隔（5.3：每 10 秒一次）。
	analysisSampleSeconds int32 = modelrolloutv1alpha1.DefaultAnalysisSampleIntervalSeconds
	// warmupWaveSeconds 是预热波次间隔（5.2：发完一波 RequeueAfter 3 秒）。
	warmupWaveSeconds int32 = modelrolloutv1alpha1.DefaultWarmupWaveIntervalSeconds
	// apiErrorIntervalSeconds 是 4xx / 退避耗尽后的固定重排间隔（8.1：30 秒）。
	apiErrorIntervalSeconds int32 = 30
)

// retryExhaustedThreshold 是 8.1 的可重试错误上限：满 5 次写 Degraded=RetryExhausted。
const retryExhaustedThreshold int32 = 5

// maxRetryBackoffSeconds 是 8.2 的退避上限（1 秒起，指数，上限 5 秒）。
const maxRetryBackoffSeconds int32 = 5

// errStableTemplateHashMismatch 表示 status.stableTemplateHash 与 stableTemplate 对不上。
// 12.3 要求拒绝按这个模板重建：status 被改坏时重建出来的对象和 selector 对不上。
var errStableTemplateHashMismatch = errors.New(
	"controller: stableTemplateHash 与 stableTemplate 对不上（详细设计 12.3）")

// ---- 删除流程与 finalizer（详细设计 4.1）----

// finalize 处理删除：先中止进行中的发布，再摘 finalizer。
//
// 「中止发布」只删本次发布创建的 Pod（activeRelease 与 stableRelease 不同时才存在这种 Pod）。
// 不删正在服务的 stable 副本：删 CR 不该顺带把线上打空，Pod 会随 namespace 一起清掉。
func (r *Reconciler) finalize(ctx context.Context, cr *modelrolloutv1alpha1.ModelRollout) error {
	if err := r.abortInFlight(ctx, cr); err != nil {
		return err
	}

	base := cr.DeepCopy()
	kept := make([]string, 0, len(cr.Finalizers))
	for _, f := range cr.Finalizers {
		if f != modelrolloutv1alpha1.Finalizer {
			kept = append(kept, f)
		}
	}
	cr.Finalizers = kept

	if err := r.Patch(ctx, cr, client.MergeFrom(base)); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("controller: 摘 finalizer: %w", err)
	}
	return nil
}

// abortInFlight 删掉本次发布创建、还没转正的 Pod（详细设计 4.1 的 abort / 删除流程）。
// 只用 activeRelease 判定，不看 phase：phase 可能已经被改成 Idle，遗留的 canary 还在。
func (r *Reconciler) abortInFlight(ctx context.Context, cr *modelrolloutv1alpha1.ModelRollout) error {
	release := cr.Status.ActiveRelease
	if release == "" || release == cr.Status.StableRelease {
		return nil
	}
	pods := r.podsOfRelease(ctx, cr, release)
	deleted := 0
	for i := range pods {
		p := pods[i]
		if p.DeletionTimestamp != nil {
			continue
		}
		if err := r.Delete(ctx, p); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("controller: 中止发布时删除 %s: %w", p.Name, err)
		}
		deleted++
	}
	if deleted > 0 {
		// 3.3：删了 Pod 算进展（abort 的等待窗口因此不会被误判成卡住）。
		r.markProgress(ctx, cr, r.now())
	}
	return nil
}

// ensureFinalizer 加 finalizer 并写初始 status（详细设计 4.1 的第二步、12.7 的 phase 行）。
//
// 初始 status 只有两件事：phase 写 Idle（12.7 规定 Idle 也要写），observedGeneration 给 kubectl 看。
// phase 仍然只走 r.transition 这一个出口——直接赋值会绕开 3.2 的唯一出口约束。
// 不在这里写其它字段：进 Preflight 那一轮才填 activeRevision / analysisState 这些。
func (r *Reconciler) ensureFinalizer(ctx context.Context, cr *modelrolloutv1alpha1.ModelRollout) error {
	if !hasFinalizer(cr) {
		base := cr.DeepCopy()
		cr.Finalizers = append(cr.Finalizers, modelrolloutv1alpha1.Finalizer)
		if err := r.Patch(ctx, cr, client.MergeFrom(base)); err != nil {
			return fmt.Errorf("controller: 加 finalizer: %w", err)
		}
	}

	if cr.Status.Phase == "" {
		// CRD 的 schema 默认值已经填了 Idle，这里兜的是「默认值没生效」和单测直接构造的对象。
		if _, err := r.transition(ctx, cr, modelrolloutv1alpha1.PhaseIdle, ""); err != nil {
			return err
		}
		return r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
			st.ObservedGeneration = cr.Generation
		})
	}

	return r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		st.ObservedGeneration = cr.Generation
	})
}

// ---- 8.1 错误分类与恢复期只读巡检 ----

// handleRetryExhausted 实现 8.1 的「耗尽期只跑只读巡检」。
//
// 判定放在每轮 reconcile 开头（由 Reconcile 调用），不能等 8.1 被调用才减一：
// 只读期副作用已经停了，下一轮没有错误，根本进不来，计数永远到不了 0。
//
// 语义：Degraded 的 reason 是 RetryExhausted 时只读巡检；本轮没有新的 API 错误就把
// retryCount 减一，减到 0 清 Degraded、恢复正常流程；期间再出错就重新记回 5。
func (r *Reconciler) handleRetryExhausted(ctx context.Context, cr *modelrolloutv1alpha1.ModelRollout) (ReconcileResult, bool) {
	cond, ok := conditionOf(cr, modelrolloutv1alpha1.ConditionDegraded)
	if !ok || cond.Status != modelrolloutv1alpha1.ConditionTrue ||
		cond.Reason != modelrolloutv1alpha1.ReasonRetryExhausted {
		return ReconcileResult{}, false
	}

	now := r.now()
	inspectErr := r.readOnlyInspect(ctx, cr)

	next := cr.Status.RetryCount
	switch {
	case inspectErr != nil:
		// 期间再出错：重新记回 5，恢复计时从头开始。
		next = retryExhaustedThreshold
	case next > 0:
		next--
	}

	err := r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		st.RetryCount = next
		mt := metav1.NewTime(now)
		st.LastReconcileAt = &mt
		st.ObservedGeneration = cr.Generation
		if next == 0 && inspectErr == nil {
			// 减到 0：清 Degraded，恢复副作用（8.1）。
			upsertCondition(st, modelrolloutv1alpha1.ConditionDegraded,
				modelrolloutv1alpha1.ConditionFalse, "", "重试计数已清零，恢复副作用", cr.Generation, now)
		}
	})
	if err != nil {
		// 恢复期写 status 失败也不返回 error（8.1：不能返回空 result，否则巡检停了）。
		return ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds}, true
	}

	return ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds}, true
}

// readOnlyInspect 是耗尽期的只读巡检：只读集群，不动任何工作负载。
func (r *Reconciler) readOnlyInspect(ctx context.Context, cr *modelrolloutv1alpha1.ModelRollout) error {
	if _, err := r.capacityNodes(ctx); err != nil {
		return err
	}
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods,
		client.InNamespace(cr.Namespace),
		client.MatchingLabels{modelrolloutv1alpha1.LabelName: cr.Name}); err != nil {
		return err
	}
	return nil
}

// classifyError 实现 8.1 的错误分类。
//
// 判定原则是「重试有没有可能成功」：
//   - 409 冲突、网络/超时、5xx、429：计数重试，退避 1 秒起、上限 5 秒；满 5 次写 Degraded=RetryExhausted；
//   - 4xx（非 409）：不重试，写 Degraded=ApiError，但仍返回 30 秒 RequeueAfter；
//   - 业务失败（容量不足、加载失败、就绪超时）：phase 由状态机决定，这里不写 condition，
//     只保证对象继续被巡检——绝不返回 error，否则 controller-runtime 的退避停不下来。
func (r *Reconciler) classifyError(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	err error,
	result ReconcileResult,
) ReconcileResult {
	if err == nil {
		return result
	}

	now := r.now()

	switch {
	case apierrors.IsConflict(err), isRetryableAPIError(err):
		return r.countRetry(ctx, cr, now, result)

	case isClientError(err):
		// 4xx 非 409：重试一万次也一样，只会刷日志（8.1）。
		_ = r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
			st.RetryCount = 0
			upsertCondition(st, modelrolloutv1alpha1.ConditionDegraded,
				modelrolloutv1alpha1.ConditionTrue, modelrolloutv1alpha1.ReasonApiError,
				err.Error(), cr.Generation, now)
		})
		return ReconcileResult{Requeue: true, AfterSeconds: apiErrorIntervalSeconds}

	default:
		// 业务失败：交给状态机，8.1 只负责不把它扔回队列（8.1 第 3 段）。
		return ReconcileResult{
			Requeue:      true,
			AfterSeconds: steadyIntervalSeconds,
			Progressed:   result.Progressed,
		}
	}
}

// countRetry 给可重试错误计数并按 8.1/8.2 决定退避。
func (r *Reconciler) countRetry(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	now time.Time,
	result ReconcileResult,
) ReconcileResult {
	next := cr.Status.RetryCount + 1

	if next >= retryExhaustedThreshold {
		// 第 5 次（含）写 Degraded=RetryExhausted，之后只跑只读巡检。
		_ = r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
			st.RetryCount = retryExhaustedThreshold
			upsertCondition(st, modelrolloutv1alpha1.ConditionDegraded,
				modelrolloutv1alpha1.ConditionTrue, modelrolloutv1alpha1.ReasonRetryExhausted,
				"可重试错误连续 5 次，停止副作用，只做只读巡检", cr.Generation, now)
		})
		return ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds}
	}

	_ = r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		st.RetryCount = next
	})
	return ReconcileResult{
		Requeue:      true,
		AfterSeconds: backoffSeconds(next),
		Progressed:   result.Progressed,
	}
}

// backoffSeconds 按 8.2 算退避：1 秒起，指数，上限 5 秒。
func backoffSeconds(attempt int32) int32 {
	if attempt <= 1 {
		return 1
	}
	v := int32(1)
	for i := int32(1); i < attempt; i++ {
		v *= 2
		if v >= maxRetryBackoffSeconds {
			return maxRetryBackoffSeconds
		}
	}
	return v
}

// isRetryableAPIError 判断错误是否属于「重试可能成功」的那几类（8.1、8.2）。
func isRetryableAPIError(err error) bool {
	if err == nil {
		return false
	}
	if apierrors.IsTimeout(err) || apierrors.IsServerTimeout(err) ||
		apierrors.IsTooManyRequests(err) || apierrors.IsServiceUnavailable(err) ||
		apierrors.IsInternalError(err) {
		return true
	}
	// 注意：context.Canceled 不算可重试错误，见 isRetryableError 的调用方。
	// 优雅停机 / leader 切换时每个 in-flight reconcile 都会返回 canceled，
	// 把它计入错误预算会留下脏计数（虽然那时 patch 多半也失败，但一旦成功就污染了）。
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var apiStatus apierrors.APIStatus
	if errors.As(err, &apiStatus) && int(apiStatus.Status().Code) >= 500 {
		return true
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return true
	}
	if _, ok := errors.AsType[*url.Error](err); ok {
		return true
	}
	return false
}

// isClientError 判断是否 4xx（409 已在前面单独分支处理）。
func isClientError(err error) bool {
	if err == nil {
		return false
	}
	var apiStatus apierrors.APIStatus
	if errors.As(err, &apiStatus) {
		code := int(apiStatus.Status().Code)
		if code >= 400 && code < 500 {
			return true
		}
	}
	return apierrors.IsBadRequest(err) || apierrors.IsForbidden(err) ||
		apierrors.IsUnauthorized(err) || apierrors.IsNotFound(err) ||
		apierrors.IsInvalid(err) || apierrors.IsAlreadyExists(err)
}

// patchLastReconcileAt 只写 lastReconcileAt 和 observedGeneration，不动任何基准。
// 用在「读不到本轮结束时的 status」这个分支上：基准宁可不刷，也不能按入口视图刷错。
func (r *Reconciler) patchLastReconcileAt(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	now time.Time,
) error {
	return r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		mt := metav1.NewTime(now)
		st.LastReconcileAt = &mt
		st.ObservedGeneration = cr.Generation
	})
}

// ---- 3.3 的排队豁免与末尾写 lastReconcileAt ----

// applyExemption 处理排队豁免：把 lastProgressAt 推到现在，reconcileSkips 加一（详细设计 3.3）。
//
// 写失败必须向上返回：豁免的全部作用就是把 lastProgressAt 往前推、把 skips 加上去。
// 写不进去等于这一轮豁免没发生，下一轮会照样判超时；而调用方如果当成功处理，
// 就会跳过本该重试的动作，症状是「超时提前触发」且现场查不到痕迹。
func (r *Reconciler) applyExemption(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	now time.Time,
) error {
	return r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		mt := metav1.NewTime(now)
		st.LastProgressAt = &mt
		st.ReconcileSkips++
		st.ObservedGeneration = cr.Generation
	})
}

// markProgress 记录本轮有实质进展：推进 lastProgressAt 并清零 reconcileSkips。
// 详细设计 3.3 末段：lastProgressAt 记最后一次推进时间，控制器重启后从它继续算。
//
// 只在这些「真做事」之后调用：写入了 gate condition、预热发出去一波、采到有效点、
// 建了/删了 Pod、切了 selector、phase 迁移。不写失败只记日志：
// 进展是尽力记录，记不上最多让下一轮多判一次超时，不该中断本轮已完成的动作。
func (r *Reconciler) markProgress(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	now time.Time,
) {
	_ = r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		mt := metav1.NewTime(now)
		st.LastProgressAt = &mt
		// 真进展把排队豁免次数清零（3.3：任何一次真进展都清）。
		st.ReconcileSkips = 0
	})
}

// touchLastReconcile 是本轮末尾的统一收尾：
//   - 写 lastReconcileAt / observedGeneration，有进展时推进 lastProgressAt 并清 reconcileSkips（3.3）；
//   - 按 12.7 刷基准（含全部例外）；
//   - 跑每轮都要做的 Pod 标签一致性修复（4.1 末段）；
//   - 清 status 里三个 Map 的过期键（12.2、5.2 末段）。
//
// 读写时机是刻意的：本轮开头读上一轮写下的 lastReconcileAt 判豁免，本轮结尾统一写当前时刻。
// 开头就写的话 now 减它恒为 0，豁免永远触发不了（3.3）。
func (r *Reconciler) touchLastReconcile(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	result ReconcileResult,
) error {
	now := r.now()

	// 4.1 末段：Pod 标签一致性修复是每轮都做的通用动作，不只在稳态跑。
	// 失败只记日志：它是自愈动作，失败不影响本轮结论，下一轮还会再试。
	if err := r.repairPodLabels(ctx, cr); err != nil {
		r.logError(ctx, cr, err, "修复 Pod 标签失败")
	}

	// 本轮结束时的 status 才是刷新基准的依据。
	//
	// 读失败时**不能**退回入口视图：baselinePlanFor 靠「阶段是否变化」决定刷不刷，
	// 两者相同时会命中默认分支把三个基准全刷一遍，于是 abort / ScaleIn 中断退回
	// 那一轮的保护被绕过，用户改的新 spec 被静默吞掉（症状是「改了 spec 控制器一直不动」，
	// 且没有任何错误日志）。读不到就当「本轮不刷」。
	fresh, err := r.Status.Get(ctx, client.ObjectKeyFromObject(cr))
	if err != nil {
		r.logError(ctx, cr, err, "重读 ModelRollout 失败，本轮跳过基准刷新")
		return r.patchLastReconcileAt(ctx, cr, now)
	}
	plan := r.baselinePlanFor(cr, fresh)
	if suppressedByDegraded(fresh) {
		// 8.1 的 ApiError / RetryExhausted 说明这一轮副作用没做成，
		// 刷新基准等于把用户意图标记成「已处理」，所以这轮一个都不刷。
		plan = baselinePlan{}
	}

	fingerprint := ""
	if plan.hash {
		if fp, ferr := SpecFingerprint(cr.Spec); ferr == nil {
			fingerprint = fp
		}
	}

	err = r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		mt := metav1.NewTime(now)
		st.LastReconcileAt = &mt
		st.ObservedGeneration = cr.Generation

		if result.Progressed {
			// 真进展：推进 lastProgressAt 并清 reconcileSkips（3.3）。
			pmt := metav1.NewTime(now)
			st.LastProgressAt = &pmt
			st.ReconcileSkips = 0
		}
		if plan.rollbackHash != "" {
			st.ObservedSpecHash = plan.rollbackHash
		}
		if plan.hash && fingerprint != "" {
			st.ObservedSpecHash = fingerprint
		}
		if plan.replicas {
			st.ObservedReplicas = cr.Spec.Replicas
		}
		if plan.retry {
			st.ObservedRetry = cr.Annotations[modelrolloutv1alpha1.AnnotationRetry]
		}
	})
	if err != nil {
		return err
	}

	// 12.2 / 5.2 末段：把当前没有 Pod 的位置从三个 Map 里删掉。
	// 它只影响 status 的体积，失败不该让整轮结论作废，但要留下痕迹——
	// 清不掉的 Map 会随重建一直变大，最终撞上 etcd 的单对象大小上限。
	if cerr := r.cleanupStateMaps(ctx, cr); cerr != nil {
		r.logError(ctx, cr, cerr, "清理 status 里的过期位置失败")
	}
	return nil
}

// baselinePlan 描述一轮结束时三个基准各刷不刷（详细设计 12.7 的表格与例外）。
type baselinePlan struct {
	hash     bool
	replicas bool
	retry    bool
	// rollbackHash 非空时直接把 observedSpecHash 写成这个值：
	// 进 Failed 那一轮要回退到「本次发布版本」的指纹（4.1 末段）。
	rollbackHash string
}

// baselinePlanFor 按 12.7 逐条判例外。entered 是本轮入口读到的对象（带入口时的 phase），
// current 是本轮结束时的对象。
//
// 例外清单（12.7 原文）：
//   - 进行中的阶段不刷 observedReplicas（进 Preflight 那一轮除外，那一次就是发布期快照）；
//   - 回滚两阶段一个都不刷；
//   - Failed 转 Idle 那一轮不刷；
//   - abort（含 ScaleIn 中断退回）三个基准一个都不刷；
//   - reject 只刷 observedSpecHash 和 observedRetry（由「进行中不刷 replicas」覆盖）；
//   - RolledBack 那一轮按指纹是否等于 stable 决定刷不刷（由 runRolledBack 直接写）。
func (r *Reconciler) baselinePlanFor(
	entered, current *modelrolloutv1alpha1.ModelRollout,
) baselinePlan {
	oldPhase := entered.Status.Phase
	newPhase := current.Status.Phase

	switch {
	case newPhase.IsRollback():
		// 回滚两阶段不刷新任何基准：回滚期间不消费 spec，也不吞 retry（12.7）。
		return baselinePlan{}

	case oldPhase == modelrolloutv1alpha1.PhaseFailed && newPhase == modelrolloutv1alpha1.PhaseIdle:
		// Failed 转 Idle 那一轮不刷新。清 activeRevision 只是解除锁定，新意图还在（4.1 末段）。
		return baselinePlan{}

	case newPhase == modelrolloutv1alpha1.PhaseIdle && oldPhase != modelrolloutv1alpha1.PhaseIdle &&
		!oldPhase.IsTerminal():
		// abort / ScaleIn 中断退回：三个基准一个都不刷，否则下一轮会落进稳态，
		// 新版本永远发不出去（4.1 末段）。
		return baselinePlan{}

	case oldPhase == modelrolloutv1alpha1.PhasePromoted && newPhase == modelrolloutv1alpha1.PhaseIdle:
		// Promoted 记的是本次发布那个版本的指纹，不是当时 spec 的指纹（4.1 末段）。
		// 阶段自己已经写好 observedSpecHash，这里只刷 replicas / retry。
		return baselinePlan{replicas: true, retry: true}

	case newPhase == modelrolloutv1alpha1.PhasePromoted:
		// 刚进 Promoted 的那一轮（可能是 Warming → Promoted，也可能是 Analysis → Promoted）：
		// promote 自己写了发布版本的指纹，这里别再拿当前 spec 的指纹盖掉。
		return baselinePlan{retry: true}

	case newPhase == modelrolloutv1alpha1.PhaseRolledBack && oldPhase != modelrolloutv1alpha1.PhaseRolledBack:
		// 刚进 RolledBack 的那一轮（Rebuilding → RolledBack）：同 Failed，
		// observedSpecHash 回退到本次发布版本的指纹（12.7）。
		return baselinePlan{
			replicas:     true,
			retry:        true,
			rollbackHash: r.releaseFingerprint(entered),
		}

	case oldPhase == modelrolloutv1alpha1.PhaseRolledBack && newPhase == modelrolloutv1alpha1.PhaseIdle:
		// RolledBack 那一轮由 runRolledBack 按「指纹是否等于 stable」写好了，这里不动 hash。
		return baselinePlan{replicas: true, retry: true}

	case newPhase == modelrolloutv1alpha1.PhaseFailed && oldPhase != modelrolloutv1alpha1.PhaseFailed:
		// 进 Failed：observedSpecHash 回退到本次发布版本的指纹（12.7），repicas/retry 照常刷。
		return baselinePlan{
			replicas:     true,
			retry:        true,
			rollbackHash: r.releaseFingerprint(entered),
		}

	case isInFlightPhase(oldPhase) && newPhase == oldPhase &&
		entered.Spec.ConflictPolicy != modelrolloutv1alpha1.ConflictPolicyReject &&
		r.specChangedSinceObserved(entered) &&
		current.Status.PhaseReason == modelrolloutv1alpha1.ReasonSpecConflict:
		// abort 进行中：canary 还在 terminating，本轮没回到 Idle（4.1 第 560 行要求等它消失）。
		// 这一轮一个基准都不刷——刷了下一轮 Route 会判「指纹没变」落进稳态，新 spec 发不出去。
		// 判据用 phaseReason=SpecConflict + phase 没变：reject 也是这个 phaseReason，但它必须
		// 刷 hash 与 retry，所以在上面用 conflictPolicy 排除掉。
		return baselinePlan{}

	case newPhase == modelrolloutv1alpha1.PhasePreflight:
		// 进 Preflight 那一轮：observedReplicas 就是发布期快照（4.1）。
		return baselinePlan{hash: true, replicas: true, retry: true}

	case newPhase != modelrolloutv1alpha1.PhaseIdle:
		// 其余进行中的阶段：刷 hash / retry，不刷 replicas（改名后的 reject 也落这里）。
		return baselinePlan{hash: true, retry: true}

	default:
		// 稳态 / 扩缩容 / RollbackBlocked：其他分支一律刷新。
		return baselinePlan{hash: true, replicas: true, retry: true}
	}
}

// releaseFingerprint 算「本次发布版本」的指纹（activeRevision + activeTemplate）。
// 进 Failed 时用它回退 observedSpecHash（12.7），这样回退之后 spec 的新意图还能被下一轮判出来。
func (r *Reconciler) releaseFingerprint(cr *modelrolloutv1alpha1.ModelRollout) string {
	if cr.Status.ActiveRevision == "" {
		return ""
	}
	fp, err := stableFingerprint(cr.Status.ActiveRevision, cr.Status.ActiveTemplate)
	if err != nil {
		return ""
	}
	return fp
}

// suppressedByDegraded 判断本轮是否处在 8.1 的故障期（ApiError / RetryExhausted）。
func suppressedByDegraded(cr *modelrolloutv1alpha1.ModelRollout) bool {
	cond, ok := conditionOf(cr, modelrolloutv1alpha1.ConditionDegraded)
	if !ok || cond.Status != modelrolloutv1alpha1.ConditionTrue {
		return false
	}
	return cond.Reason == modelrolloutv1alpha1.ReasonApiError ||
		cond.Reason == modelrolloutv1alpha1.ReasonRetryExhausted
}

// ---- status / condition 工具 ----

// patchStatus 是本文件里唯一的 status 写入口：走 StatusStore 的字段级 Patch，
// 同时把同一个 mutate 应用到内存里的 cr，避免同一个阶段里「刚写完又读到旧值」。
//
// mutate 必须是「设置字段」而不是「累加」：StatusStore 内部遇到 409 会基于最新对象重放它。
func (r *Reconciler) patchStatus(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	mutate func(*modelrolloutv1alpha1.ModelRolloutStatus),
) error {
	if cr == nil {
		return errors.New("controller: patchStatus 收到 nil ModelRollout")
	}
	if err := r.Status.Patch(ctx, client.ObjectKeyFromObject(cr), mutate); err != nil {
		return err
	}
	mutate(&cr.Status)
	return nil
}

// conditionOf 按类型取一条 condition。
func conditionOf(
	cr *modelrolloutv1alpha1.ModelRollout,
	condType string,
) (modelrolloutv1alpha1.Condition, bool) {
	for i := range cr.Status.Conditions {
		if cr.Status.Conditions[i].Type == condType {
			return cr.Status.Conditions[i], true
		}
	}
	return modelrolloutv1alpha1.Condition{}, false
}

// upsertCondition 写一条 condition：结论没变时不刷新 LastTransitionTime
// （它的含义是「上次状态迁移」，不是「上次复核」，详细设计 12.4）。
func upsertCondition(
	st *modelrolloutv1alpha1.ModelRolloutStatus,
	condType, status, reason, message string,
	generation int64,
	now time.Time,
) {
	for i := range st.Conditions {
		c := &st.Conditions[i]
		if c.Type != condType {
			continue
		}
		if c.Status != status {
			mt := metav1.NewTime(now)
			c.LastTransitionTime = &mt
		}
		c.Status = status
		c.Reason = reason
		c.Message = message
		c.ObservedGeneration = generation
		return
	}
	mt := metav1.NewTime(now)
	st.Conditions = append(st.Conditions, modelrolloutv1alpha1.Condition{
		Type:               condType,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: generation,
		LastTransitionTime: &mt,
	})
}

// setCondition 写一条 condition 到 status。
func (r *Reconciler) setCondition(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	condType, status, reason, message string,
) error {
	now := r.now()
	gen := cr.Generation
	return r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		upsertCondition(st, condType, status, reason, message, gen, now)
	})
}

// setDegraded 把 Degraded 置 True（reason 取 12.4 的闭集）。
func (r *Reconciler) setDegraded(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	reason, message string,
) error {
	return r.setCondition(ctx, cr, modelrolloutv1alpha1.ConditionDegraded,
		modelrolloutv1alpha1.ConditionTrue, reason, message)
}

// clearDegradedUnless 按 12.4 复核 Degraded：原来那几条原因都不成立了才置回 False。
//
// keepReason 非空时表示这一类问题还在，保持 True 不跟着复位（否则下一轮又置 True，Event 反复刷）。
func (r *Reconciler) clearDegradedUnless(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	keepReason string,
) error {
	cond, ok := conditionOf(cr, modelrolloutv1alpha1.ConditionDegraded)
	if !ok {
		return nil
	}
	if cond.Status != modelrolloutv1alpha1.ConditionTrue {
		return nil
	}
	if cond.Reason == modelrolloutv1alpha1.ReasonApiError ||
		cond.Reason == modelrolloutv1alpha1.ReasonRetryExhausted {
		// 这两条由 8.1 自己复位，阶段复核不该碰。
		return nil
	}
	if keepReason != "" && cond.Reason == keepReason {
		return nil
	}
	return r.setCondition(ctx, cr, modelrolloutv1alpha1.ConditionDegraded,
		modelrolloutv1alpha1.ConditionFalse, "", "相关原因已消失")
}

// setCapacityCondition 按容量结论双向刷新 CapacityAvailable（12.4：不是只置 False）。
func (r *Reconciler) setCapacityCondition(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	sufficient bool,
	reason, message string,
) error {
	if sufficient {
		return r.setCondition(ctx, cr, modelrolloutv1alpha1.ConditionCapacityAvailable,
			modelrolloutv1alpha1.ConditionTrue, "", "")
	}
	// 9.1：只在「从可用变为不可用、或原因变了」时计一次。
	// 稳态巡检每 30 秒复核一次容量，无条件计数会让计数器涨成时间的函数，
	// 而不是「被拒了几次」。
	if reason != "" {
		prev, ok := conditionOf(cr, modelrolloutv1alpha1.ConditionCapacityAvailable)
		if !ok || prev.Status != modelrolloutv1alpha1.ConditionFalse || prev.Reason != reason {
			r.observeCapacityRejected(reason)
		}
	}
	return r.setCondition(ctx, cr, modelrolloutv1alpha1.ConditionCapacityAvailable,
		modelrolloutv1alpha1.ConditionFalse, reason, message)
}

// refreshServiceReady 按「selector 指向的 release 有没有 gate 为 True 的 Pod」双向刷新
// ServiceReady（12.4：首部署不经过 TrafficShift，按 TrafficShift 判永远写不出 True）。
func (r *Reconciler) refreshServiceReady(ctx context.Context, cr *modelrolloutv1alpha1.ModelRollout) error {
	release := r.selectorRelease(cr)
	if release == "" {
		return nil
	}
	if n := readyCount(r.podsOfRelease(ctx, cr, release)); n > 0 {
		return r.setCondition(ctx, cr, modelrolloutv1alpha1.ConditionServiceReady,
			modelrolloutv1alpha1.ConditionTrue, "", "")
	}
	return r.setCondition(ctx, cr, modelrolloutv1alpha1.ConditionServiceReady,
		modelrolloutv1alpha1.ConditionFalse, modelrolloutv1alpha1.ReasonNoAvailableReplica,
		"selector 指向的 release 没有 gate 为 True 的 Pod")
}

// ---- 版本与模板工具 ----

// revisionFromTemplate 从 revision 与模板算出一次发布用的 ModelRevision（详细设计 2.3、12.3）。
//
// 模板内容哈希必须用 pod.TemplateContentHash：它先摘掉 name/revision/release 三个受管标签，
// 否则 release 由 hash 算出、hash 又含 release，形成循环依赖。
// release 优先取 webhook 已落盘的标签（保证与落盘一致），没有才自己算。
func revisionFromTemplate(
	revision string,
	tmpl *corev1.PodTemplateSpec,
) (modelrolloutv1alpha1.ModelRevision, error) {
	if tmpl == nil {
		return modelrolloutv1alpha1.ModelRevision{}, errors.New("controller: 模板为空")
	}
	templateHash, err := pod.TemplateContentHash(tmpl)
	if err != nil {
		return modelrolloutv1alpha1.ModelRevision{}, fmt.Errorf("controller: 算模板内容哈希: %w", err)
	}
	release := tmpl.Labels[modelrolloutv1alpha1.LabelRelease]
	if release == "" {
		release = pod.Release(revision, templateHash)
	}
	return modelrolloutv1alpha1.ModelRevision{
		Digest:       revision,
		ShortHash:    pod.RevisionShortHash(revision),
		Release:      release,
		TemplateHash: templateHash,
	}, nil
}

// activeRevisionOf 取「本次发布」的版本与模板。
// status 还没写时退到 spec（防御 status 被外部 PATCH 覆盖，详细设计 3.3 末段）。
func (r *Reconciler) activeRevisionOf(
	cr *modelrolloutv1alpha1.ModelRollout,
) (modelrolloutv1alpha1.ModelRevision, *corev1.PodTemplateSpec, error) {
	revision := cr.Status.ActiveRevision
	raw := cr.Status.ActiveTemplate
	if revision == "" {
		revision = cr.Spec.Revision
	}
	if raw == nil || len(raw.Raw) == 0 {
		raw = &cr.Spec.Template
	}
	tmpl, err := modelrolloutv1alpha1.PodTemplateSpecOf(raw)
	if err != nil || tmpl == nil {
		return modelrolloutv1alpha1.ModelRevision{}, nil, fmt.Errorf(
			"controller: 读 activeTemplate: %w", err)
	}
	rev, err := revisionFromTemplate(revision, tmpl)
	return rev, tmpl, err
}

// stableRevisionOf 取「稳定版本」的版本与模板，回滚重建和扩容必须用它而不是 spec。
//
// 12.3 要求重建前把 stableTemplateHash 比一次：对不上说明 status 被改坏，
// 按这个模板重建会让 Pod 标签和 selector 对不上，只能置 Failed。
func (r *Reconciler) stableRevisionOf(
	cr *modelrolloutv1alpha1.ModelRollout,
) (modelrolloutv1alpha1.ModelRevision, *corev1.PodTemplateSpec, error) {
	if cr.Status.StableRevision == "" || cr.Status.StableTemplate == nil {
		return modelrolloutv1alpha1.ModelRevision{}, nil,
			errors.New("controller: status 里没有 stableTemplate，不能重建（详细设计 3.3 末段）")
	}
	tmpl, err := modelrolloutv1alpha1.PodTemplateSpecOf(cr.Status.StableTemplate)
	if err != nil || tmpl == nil {
		return modelrolloutv1alpha1.ModelRevision{}, nil,
			fmt.Errorf("controller: 读 stableTemplate: %w", err)
	}
	templateHash, err := pod.TemplateContentHash(tmpl)
	if err != nil {
		return modelrolloutv1alpha1.ModelRevision{}, nil,
			fmt.Errorf("controller: 算 stableTemplate 哈希: %w", err)
	}
	if cr.Status.StableTemplateHash != "" && templateHash != cr.Status.StableTemplateHash {
		return modelrolloutv1alpha1.ModelRevision{}, nil, errStableTemplateHashMismatch
	}
	release := cr.Status.StableRelease
	if release == "" {
		// stableRelease 为空时按 stableRevision 重算一次（3.3 末段）。
		release = pod.Release(cr.Status.StableRevision, templateHash)
	}
	return modelrolloutv1alpha1.ModelRevision{
		Digest:       cr.Status.StableRevision,
		ShortHash:    pod.RevisionShortHash(cr.Status.StableRevision),
		Release:      release,
		TemplateHash: templateHash,
	}, tmpl, nil
}

// newRolloutID 生成一次发布的短随机串（12.5：进 Preflight 生成，回滚也生成）。
// newRolloutID 生成一次发布的短随机串（详细设计 12.5：进 Preflight 生成，回滚也生成）。
//
// 随机源和时钟都作为参数传入，便于测试注入：
//   - reader 生产用 crypto/rand.Reader，测试用固定 reader 可以断言 ID 稳定；
//   - 取不到随机数时退回「纳秒时间戳」，用注入的时钟而不是 time.Now()，
//     否则快进假时钟的用例会拿到与时间轴无关的值。
func newRolloutID(now time.Time, reader io.Reader) string {
	var b [4]byte
	if _, err := io.ReadFull(reader, b[:]); err != nil {
		return strconv.FormatInt(now.UnixNano()%1_000_000, 10)
	}
	return hex.EncodeToString(b[:])
}

// ---- Pod / 节点查询 ----

// podsFor 按 CR 复制一份 pod.Manager。
// Manager 是共享实例，Name / Namespace / MemoryBytes 每个 CR 都不同，不能直接改共享字段。
func (r *Reconciler) podsFor(cr *modelrolloutv1alpha1.ModelRollout) *pod.Manager {
	base := r.Pods
	if base == nil {
		base = &pod.Manager{Client: r.Client}
	}
	pm := *base
	pm.Namespace = cr.Namespace
	pm.Name = cr.Name
	pm.MemoryBytes = cr.Spec.ModelMemoryBytes
	// ServicePort 是预热的端口来源。不注入的话 pod.Manager 只能猜「容器声明的第一个端口」，
	// 而模板里经常先声明 metrics 端口、后声明服务端口，猜错就会把预热打到 metrics 上，
	// 连挂 3 条判 WarmupFailed，一次正常发布直接回滚（CR2 #9）。
	pm.ServicePort = cr.Spec.ServicePort
	pm.Now = r.now
	pm.WarmupPath = cr.Spec.ReadinessPath
	if pm.WarmupModel == "" {
		pm.WarmupModel = probeModelID(cr)
	}
	return &pm
}

// probeModelID 取预热请求体要用的模型 id，和探测阶段保持一致。
//
// 顺序：
//  1. spec.runtime.model 写了就用它（多模型服务上唯一可靠的写法）；
//  2. 否则取**本次发布 release** 的 Pod 观测到的 id。原来遍历整个 probeState
//     取第一个非空值，map 迭代顺序是随机的，多副本 / 多 release 并存时
//     预热可能打到别的版本的模型名上；
//  3. 本次 release 还没有记录（首部署第一轮）才退到任意一条。
func probeModelID(cr *modelrolloutv1alpha1.ModelRollout) string {
	if model := strings.TrimSpace(cr.Spec.Runtime.Model); model != "" {
		return model
	}

	release := cr.Status.ActiveRelease
	fallback := ""
	for key, st := range cr.Status.ProbeState {
		model := strings.TrimSpace(st.ModelID)
		if model == "" {
			continue
		}
		if release != "" && strings.HasPrefix(key, release+"/") {
			return model
		}
		if fallback == "" {
			fallback = model
		}
	}
	return fallback
}

// podsOfRelease 列某个 release 的 Pod（含 terminating 的，5.1 要求它们继续占显存）。
func (r *Reconciler) podsOfRelease(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	release string,
) []*corev1.Pod {
	out := make([]*corev1.Pod, 0, 4)
	if release == "" {
		return out
	}
	pods, err := r.listPods(ctx, cr)
	if err != nil {
		r.logError(ctx, cr, err, "列出 Pod 失败")
		return nil
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Labels[modelrolloutv1alpha1.LabelRelease] == release {
			out = append(out, p)
		}
	}
	return out
}

// livePodsOfRelease 只要没在删除中的 Pod（探测、预热、就绪统计用）。
func (r *Reconciler) livePodsOfRelease(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	release string,
) []*corev1.Pod {
	all := r.podsOfRelease(ctx, cr, release)
	out := make([]*corev1.Pod, 0, len(all))
	for _, p := range all {
		if p.DeletionTimestamp != nil {
			continue
		}
		out = append(out, p)
	}
	return out
}

// existingCount 数某个 release 已有多少个副本（含 terminating：5.1 说它们还占着显存，
// 所以待创建数不能把它们算成「已经有了」以外的第二种口径，否则会重复扣一遍）。
func (r *Reconciler) existingCount(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	release string,
) int32 {
	return int32(len(r.podsOfRelease(ctx, cr, release)))
}

// ensureReplicas 调 PodManager.EnsureReplicas，并在真的建出 Pod 时记一次进展（3.3：建了 Pod）。
//
// 用「建前/建后的副本数」判断有没有真建，而不是看 EnsureReplicas 的返回值：它只回 error，
// 幂等调用时什么都没建，不算进展。
func (r *Reconciler) ensureReplicas(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	rev modelrolloutv1alpha1.ModelRevision,
	tmpl corev1.PodTemplateSpec,
	want int32,
	placements []capacity.Placement,
) error {
	before := r.existingCount(ctx, cr, rev.Release)
	if err := r.podsFor(cr).EnsureReplicas(ctx, rev, tmpl, want, placements); err != nil {
		return err
	}
	if r.existingCount(ctx, cr, rev.Release) > before {
		r.markProgress(ctx, cr, r.now())
	}
	return nil
}

// replicasOf 取本轮该用的副本数：进行中的阶段用进 Preflight 时的快照，
// Idle 和终态用 spec 当前值（详细设计 4.1）。
func replicasOf(cr *modelrolloutv1alpha1.ModelRollout) int32 {
	if cr.Status.Phase == modelrolloutv1alpha1.PhaseIdle || cr.Status.Phase.IsTerminal() {
		return cr.Spec.Replicas
	}
	if cr.Status.ObservedReplicas > 0 {
		return cr.Status.ObservedReplicas
	}
	return cr.Spec.Replicas
}

// selectorRelease 取「Service selector 当前指向的 release」：
// 优先 status.serviceSelector（控制器自己写的基准），没有就用 activeRelease，再没有用 stableRelease。
func (r *Reconciler) selectorRelease(cr *modelrolloutv1alpha1.ModelRollout) string {
	if rel := cr.Status.ServiceSelector[modelrolloutv1alpha1.LabelRelease]; rel != "" {
		return rel
	}
	if cr.Status.ActiveRelease != "" && cr.Status.ActiveRelease != cr.Status.StableRelease {
		return cr.Status.ActiveRelease
	}
	return cr.Status.StableRelease
}

// ---- 容量计算 ----

// planRequest 是填 capacity.PlanRequest 需要的业务字段（5.1）。
type planRequest struct {
	mode          capacity.Mode
	targetRelease string
	releaseToFree string
	pending       int32
}

// planCapacity 组装一次容量计算（详细设计 5.1）。
//
// Planner 是纯函数：所有输入都在这里凑齐，它不读 CR、不读集群。
// 占用清单一律包含 terminating 的 Pod（它们的显存还没释放）。
func (r *Reconciler) planCapacity(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	req planRequest,
) (capacity.Plan, []capacity.NodeCandidate, error) {
	nodes, err := r.capacityNodes(ctx)
	if err != nil {
		return capacity.Plan{}, nil, fmt.Errorf("controller: 列节点: %w", err)
	}

	// 占用清单必须先列出来并检查错误。列失败时返回空清单会被 Planner 当成
	// 「0 占用」判够，然后真的去建 Pod —— 多建的那些抢不到显存，整批 Pending。
	allPods, err := r.listPods(ctx, cr)
	if err != nil {
		return capacity.Plan{}, nil, err
	}

	plan := r.Capacity.Plan(capacity.PlanRequest{
		Mode:          req.mode,
		TargetRelease: req.targetRelease,
		ReleaseToFree: req.releaseToFree,
		MemoryBytes:   cr.Spec.ModelMemoryBytes,
		PendingCount:  req.pending,
		Occupants:     r.occupants(allPods),
		Nodes:         nodes,
	})
	return plan, nodes, nil
}

// anyNodeUsable 判断是否至少有一个节点能参与分配。
// 全都没标签时 reason 要用 NodeCapacityUnknown 而不是 CapacityInsufficient（5.1 末段）。
func anyNodeUsable(nodes []capacity.NodeCandidate) bool {
	for _, n := range nodes {
		if n.HasCapacityLabel && n.TotalBytes > 0 && n.GPUAllocatable > 0 {
			return true
		}
	}
	return false
}

// ---- 每轮通用动作与 Map 清理 ----

// repairPodLabels 实现 4.1 末段的「Pod 标签一致性修复」（D74）。
//
// 比对 name / revision / release 三个标签，期望值由 Pod 上的 revision-full 与 template-hash
// 注解重算，不能按 CR 当前的 release 回写：那个 release 可能已经是待发布的新版本。
// 重算不出来（注解丢失）就删掉 Pod，按当前 stable 版本重建。
func (r *Reconciler) repairPodLabels(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) error {
	pm := r.podsFor(cr)
	pods, err := r.listPods(ctx, cr)
	if err != nil {
		r.logError(ctx, cr, err, "列出 Pod 失败")
		return nil
	}

	for i := range pods.Items {
		p := &pods.Items[i]
		if p.DeletionTimestamp != nil {
			continue
		}

		digest := p.Annotations[modelrolloutv1alpha1.AnnotationRevisionFull]
		templateHash := p.Annotations[modelrolloutv1alpha1.AnnotationTemplateHash]
		if digest == "" || templateHash == "" {
			// 重算不出来：删掉，交给重建路径按当前 stable 版本拉起（D74）。
			if err := r.Delete(ctx, p); err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("controller: 删掉无法重算 release 的 %s: %w", p.Name, err)
			}
			continue
		}

		want := modelrolloutv1alpha1.ModelRevision{
			Digest:       digest,
			ShortHash:    pod.RevisionShortHash(digest),
			Release:      pod.Release(digest, templateHash),
			TemplateHash: templateHash,
		}
		if podLabelsMatch(p, cr.Name, want) {
			continue
		}
		if err := pm.PatchPodLabels(ctx, p, want); err != nil {
			return fmt.Errorf("controller: 修 %s 的标签: %w", p.Name, err)
		}
	}
	return nil
}

// podLabelsMatch 判断 Pod 的三个受管标签是否都是期望值。
func podLabelsMatch(
	p *corev1.Pod,
	crName string,
	want modelrolloutv1alpha1.ModelRevision,
) bool {
	return p.Labels[modelrolloutv1alpha1.LabelName] == crName &&
		p.Labels[modelrolloutv1alpha1.LabelRevision] == want.ShortHash &&
		p.Labels[modelrolloutv1alpha1.LabelRelease] == want.Release
}

// cleanupStateMaps 每轮末尾清一次 status 里的三个 Map（12.2、5.2 末段）。
//
// probeState / warmupSent 按「当前位置还有没有 Pod」清；rebuildAttempts 按 12.2 的口径清：
// 该位置不再属于期望 release 才删，重建进行中（已删未建）不清。
func (r *Reconciler) cleanupStateMaps(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) error {
	pods, err := r.listPods(ctx, cr)
	if err != nil {
		r.logError(ctx, cr, err, "列出 Pod 失败")
		return nil
	}

	slots := make(map[string]struct{}, len(pods.Items))
	releases := make(map[string]struct{}, len(pods.Items))
	for i := range pods.Items {
		p := &pods.Items[i]
		if slot, ok := pod.SlotOf(p); ok {
			slots[slot.String()] = struct{}{}
		}
		if rel := p.Labels[modelrolloutv1alpha1.LabelRelease]; rel != "" {
			releases[rel] = struct{}{}
		}
	}

	return r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		for key := range st.ProbeState {
			if _, ok := slots[key]; !ok {
				delete(st.ProbeState, key)
			}
		}
		for key := range st.WarmupSent {
			if _, ok := slots[key]; !ok {
				delete(st.WarmupSent, key)
			}
		}
		for key := range st.RebuildAttempts {
			rel := rebuildKeyRelease(key)
			if rel == "" {
				continue
			}
			if _, ok := releases[rel]; ok {
				continue
			}
			// 期望 release 还有 Pod 在时不动；stable / active 都是期望 release。
			if rel == cr.Status.StableRelease || rel == cr.Status.ActiveRelease {
				continue
			}
			delete(st.RebuildAttempts, key)
		}
	})
}

// rebuildKeyRelease 从 "release/index" 键里取出 release。
func rebuildKeyRelease(key string) string {
	idx := -1
	for i := 0; i < len(key); i++ {
		if key[i] == '/' {
			idx = i
			break
		}
	}
	if idx <= 0 {
		return ""
	}
	return key[:idx]
}

// ---- 时间工具 ----

// now 取注入的时钟。测试里换成可快进的假时钟（详细设计第 10 节）。
// 没注入时退回 clock.Real，绝不直接调 time.Now：这条约束让 envtest 能把时间快进。
func (r *Reconciler) now() time.Time {
	if r.Clock == nil {
		return clock.Real{}.Now()
	}
	return r.Clock.Now()
}

// keyOf 是 client.ObjectKeyFromObject 的短别名。
func keyOf(cr *modelrolloutv1alpha1.ModelRollout) types.NamespacedName {
	return client.ObjectKeyFromObject(cr)
}

// timePtrFrom 把 time.Time 转成 *metav1.Time（reconciler.go 的 transition 用它记 failedSince）。
func timePtrFrom(t time.Time) *metav1.Time {
	mt := metav1.NewTime(t)
	return &mt
}

// awaitPropagation 等 kube-proxy 的转发规则收敛（详细设计 4.3）。
//
// 起点是 status.selectorSwitchedAt（已持久化），不是内存计时：控制器中途重启会重读这个值
// 继续等，不会把等待窗口重置掉。
//
// 三个返回值：
//   - waiting=true：还没等够，调用方应直接把 res 当作本轮结果返回（带 RequeueAfter）；
//   - err != nil：真的出错（读 Service/CR 失败之类），调用方按 8.1 处理；
//   - 都为空：等够了，调用方继续做 EndpointSlice 断言。
//
// 为什么单独抽出来：四处调用（TrafficShift、Rebuilding 切回、回滚切回、失败保留切回）
// 原来是同一段 13 行的复制粘贴。它们的语义完全一致，任何一处改动漏了同步都会造成
// 「某条回滚路径等不够传播延迟就断言」这种很难发现的 bug。
func (r *Reconciler) awaitPropagation(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (ReconcileResult, bool, error) {
	delay := time.Duration(cr.Spec.TrafficShiftDelaySeconds) * time.Second
	err := r.trafficFor(cr).WaitPropagation(ctx, cr, delay)

	if pending, ok := errors.AsType[*traffic.PropagationPendingError](err); ok {
		return ReconcileResult{
			Requeue:      true,
			AfterSeconds: int32(pending.RequeueAfter() / time.Second),
		}, true, nil
	}
	if err != nil {
		return ReconcileResult{}, false, err
	}
	return ReconcileResult{}, false, nil
}
