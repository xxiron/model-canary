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
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	modelrolloutv1alpha1 "github.com/xxiron/model-rollout/api/v1alpha1"
	"github.com/xxiron/model-rollout/internal/analyze"
	"github.com/xxiron/model-rollout/internal/capacity"
	"github.com/xxiron/model-rollout/internal/clock"
	"github.com/xxiron/model-rollout/internal/pod"
	"github.com/xxiron/model-rollout/internal/probe"
	"github.com/xxiron/model-rollout/internal/rollback"
	"github.com/xxiron/model-rollout/internal/traffic"
)

// Reconciler 是 ModelRollout 的协调器（详细设计 6.1 的类图）。
//
// 依赖全部通过接口注入，尤其是下面这三个：
//   - Clock：时间注入，envtest 里换成可快进的假时钟；
//   - Prober：就绪探测，envtest 里换成 stub（Pod 拿不到 IP，真探测会把所有 Pod 判成未就绪）；
//   - Analyzer：观察期采样，envtest 里换成 stub。
//
// 这三个不做成接口，envtest 根本推不动发布流程（详细设计第 10 节）。
type Reconciler struct {
	client.Client
	Scheme *runtime.Scheme

	Status *StatusStore
	Events *EventRecorder
	Clock  clock.Clock
	SM     StateMachine

	Capacity capacity.CapacityPlanner
	Pods     *pod.Manager
	Traffic  *traffic.Manager
	Prober   probe.Prober
	Analyzer analyze.Analyzer
	Backer   *rollback.Rollbacker
}

// +kubebuilder:rbac:groups=modelrollout.model-rollout.io,resources=modelrollouts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=modelrollout.model-rollout.io,resources=modelrollouts/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=modelrollout.model-rollout.io,resources=modelrollouts/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=pods/status,verbs=get;patch
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=discovery.k8s.io,resources=endpointslices,verbs=get;list;watch
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get;list;watch;create;update;patch;delete

// Reconcile 是主循环入口（详细设计 4.1）。
//
// 步骤固定：
//  1. 读对象；删除中则中止发布、摘 finalizer；
//  2. 没有 finalizer 则加上并写初始 status；
//  3. 8.1 的错误恢复前置检查（Degraded 为 RetryExhausted 时只做只读巡检）；
//  4. 路由（Route）决定这一轮走哪条路；
//  5. 推进（Step）；
//  6. 末尾统一刷新基准，写 lastReconcileAt。
//
// 出错也返回带 RequeueAfter 的 result，不返回 error（详细设计 8.1）：
// 返回 error 的话 controller-runtime 会无限退避，对象的定时巡检也停了。
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx).WithValues("rollout", req.String())

	cr, err := r.Status.Get(ctx, req.NamespacedName)
	if err != nil {
		// 对象被删了：正常结束。
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// 日志固定带 rollout / phase / revision / pod 四个 kv（详细设计 12.5）。
	log = log.WithValues("phase", cr.Status.Phase, "revision", shortDigest(cr.Status.ActiveRevision))

	// ---- 删除流程：中止发布、摘 finalizer ----
	if cr.DeletionTimestamp != nil {
		if err := r.finalize(ctx, cr); err != nil {
			log.Error(err, "Failed to finalize ModelRollout")
			return ReconcileResult{Requeue: true, AfterSeconds: 30}.Result(), nil
		}
		return ctrl.Result{}, nil
	}

	// ---- finalizer ----
	if !hasFinalizer(cr) {
		if err := r.ensureFinalizer(ctx, cr); err != nil {
			log.Error(err, "Failed to add finalizer")
			return ReconcileResult{Requeue: true, AfterSeconds: 30}.Result(), nil
		}
		return ReconcileResult{Requeue: true}.Result(), nil
	}

	// ---- 8.1：retryCount 耗尽时只跑只读巡检 ----
	if exhausted, done := r.handleRetryExhausted(ctx, cr); done {
		return exhausted.Result(), nil
	}

	// ---- 路由 + 推进 ----
	result, err := r.reconcileOnce(ctx, cr, log)
	if err != nil {
		result = r.classifyError(ctx, cr, err, result)
	}

	// ---- 末尾统一刷新 lastReconcileAt ----
	// 读写时机固定：本轮开头读上一轮写下的值判豁免，本轮结尾统一写当前时刻。
	// 开头就写的话 now 减它恒为 0，豁免永远触发不了（详细设计 3.3）。
	if terr := r.touchLastReconcile(ctx, cr, result); terr != nil {
		// 末尾写失败不能让整轮结果丢掉（副作用已经做过了），
		// 但必须计入错误预算：写不进去下一轮会重复判定。
		result = r.classifyError(ctx, cr, terr, result)
	}

	log.V(1).Info("Reconciled", "path", result.AfterSeconds, "progressed", result.Progressed)
	return result.Result(), nil
}

// reconcileOnce 是路由 + 推进 + 刷新基准的一次完整轮次。
func (r *Reconciler) reconcileOnce(ctx context.Context, cr *modelrolloutv1alpha1.ModelRollout, log logrLike) (ReconcileResult, error) {
	path, err := r.Route(ctx, cr)
	if err != nil {
		return ReconcileResult{}, err
	}

	var result ReconcileResult
	switch path {
	case PathSteady:
		result, err = r.runSteadyState(ctx, cr)
	case PathScaling:
		result, err = r.runScaling(ctx, cr)
	case PathFirstDeploy, PathRollout:
		result, err = r.advance(ctx, cr)
	case PathManualRollback:
		result, err = r.runManualRollback(ctx, cr)
	case PathRollbackBlocked:
		result, err = r.runRollbackBlocked(ctx, cr)
	default:
		result, err = r.advance(ctx, cr)
	}
	_ = log
	return result, err
}

// advance 推进当前 phase：先跑超时判定，再处理 spec 冲突，最后按 phase 分派（详细设计 4.1）。
func (r *Reconciler) advance(ctx context.Context, cr *modelrolloutv1alpha1.ModelRollout) (ReconcileResult, error) {
	now := r.Clock.Now()

	// 第一步：超时判定。Progress 里的加载窗口必须在本轮即时算出来（3.3）：
	// 只靠「上一轮结果」的话，Pod 冷加载期间没有任何就绪变化，会被判成卡住。
	// 其余进展信号在真正发生的那一轮由 markProgress 推进 lastProgressAt，从 status 继续算。
	verdict, err := r.CheckTimeout(cr, now, r.progressNow(ctx, cr, now))
	if err != nil {
		return ReconcileResult{}, err
	}
	if verdict.Exempted {
		// 排队豁免：推进 lastProgressAt 并把 reconcileSkips 加一（详细设计 3.3）。
		if err := r.applyExemption(ctx, cr, now); err != nil {
			return ReconcileResult{}, err
		}
		return ReconcileResult{Requeue: true, AfterSeconds: int32(modelrolloutv1alpha1.DefaultSteadyStateIntervalSeconds)}, nil
	}
	if verdict.TimedOut {
		return r.onTimeout(ctx, cr, verdict)
	}

	// 第二步：处理进行中阶段的 spec 变更（4.1 的 G2/G3/G7，按 conflictPolicy 分派）。
	if handled, res, herr := r.handleInFlightSpecChange(ctx, cr); handled || herr != nil {
		return res, herr
	}

	// 第三步：按 phase 分派。
	switch cr.Status.Phase {
	case modelrolloutv1alpha1.PhaseIdle:
		return r.runIdle(ctx, cr)
	case modelrolloutv1alpha1.PhasePreflight:
		return r.runPreflight(ctx, cr)
	case modelrolloutv1alpha1.PhaseScaleIn:
		return r.runScaleIn(ctx, cr)
	case modelrolloutv1alpha1.PhaseScaleOut:
		return r.runScaleOut(ctx, cr)
	case modelrolloutv1alpha1.PhaseWarming:
		return r.runWarming(ctx, cr)
	case modelrolloutv1alpha1.PhaseTrafficShift:
		return r.runTrafficShift(ctx, cr)
	case modelrolloutv1alpha1.PhaseAnalysis:
		return r.runAnalysis(ctx, cr)
	case modelrolloutv1alpha1.PhaseRollingBack:
		return r.runRollingBack(ctx, cr)
	case modelrolloutv1alpha1.PhaseRebuilding:
		return r.runRebuilding(ctx, cr)
	case modelrolloutv1alpha1.PhasePromoted:
		return r.runPromoted(ctx, cr)
	case modelrolloutv1alpha1.PhaseRolledBack:
		return r.runRolledBack(ctx, cr)
	case modelrolloutv1alpha1.PhaseFailed:
		return r.runFailed(ctx, cr)
	default:
		// 未知 phase（status 被外部改坏，或未来新增阶段回滚到旧版本控制器）：
		// 真的重置回 Idle 重新判定。
		//
		// 只 requeue 不改 phase 的话，对象会进入 5 秒一次的热循环：既不自愈也不报错，
		// 只能人工改 status。走 transition 还能留下一条 Event 和 phaseStartedAt。
		r.logError(ctx, cr, nil, "未知 phase，重置回 Idle 重新判定",
			"unknownPhase", string(cr.Status.Phase))
		_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonSpecConflict,
			"status.phase 是一个未知值（"+string(cr.Status.Phase)+"），已重置回 Idle")
		return r.transition(ctx, cr, modelrolloutv1alpha1.PhaseIdle, "")
	}
}

// onTimeout 把超时结论交给状态机决定去向（详细设计 3.3、3.2）。
func (r *Reconciler) onTimeout(ctx context.Context, cr *modelrolloutv1alpha1.ModelRollout, v TimeoutVerdict) (ReconcileResult, error) {
	next, err := r.SM.Next(cr.Status.Phase, TimeoutEvent{
		Reason:       v.Reason,
		FirstDeploy:  cr.Status.StableRevision == "",
		AutoRollback: cr.Spec.AutoRollback,
	})
	if err != nil {
		return ReconcileResult{}, err
	}

	_ = r.Events.EmitWarning(cr, v.Reason, "阶段超时")
	return r.transition(ctx, cr, next, v.Reason)
}

// transition 是唯一改 phase 的地方：写 phase、phaseReason、phaseStartedAt，
// 并在进入 Failed 时记下失败现场（详细设计 12.7）。
func (r *Reconciler) transition(ctx context.Context, cr *modelrolloutv1alpha1.ModelRollout, next modelrolloutv1alpha1.Phase, reason string) (ReconcileResult, error) {
	now := r.Clock.Now()
	prev := cr.Status.Phase

	// 9.1：阶段迁移的指标。放在状态写入之前打点：指标是旁路，
	// 它失败不该影响状态机唯一的写入口。
	if next != prev {
		r.observePhase(prev, next)
		r.observePhaseStalled(prev, cr.Status.PhaseStartedAt, now)
	}

	err := r.Status.Patch(ctx, client.ObjectKeyFromObject(cr), func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		if next != prev {
			st.Phase = next
			mt := metav1Now(now)
			st.PhaseStartedAt = &mt
			// 进阶段写阶段名，阶段内出异常才改写成 Event reason（详细设计 12.8）。
			if reason == "" || next != prev {
				st.PhaseReason = phaseReasonFor(next, reason)
			}
		} else if reason != "" {
			st.PhaseReason = reason
		}

		// 进 Failed 时记现场：nodeSnapshot、failedSince、lastFailedRevision。
		if next == modelrolloutv1alpha1.PhaseFailed && prev != modelrolloutv1alpha1.PhaseFailed {
			st.FailedSince = timePtrFrom(now)
			st.NodeSnapshot = r.nodeSnapshot(ctx)
			st.LastFailedRevision = cr.Status.ActiveRevision
		}
		// 离开 Failed 时清现场。
		if prev == modelrolloutv1alpha1.PhaseFailed && next != modelrolloutv1alpha1.PhaseFailed {
			st.FailedSince = nil
			st.NodeSnapshot = nil
		}
		// 9.1：回滚耗时的起点。只有第一次进 RollingBack 才算数，
		// RollingBack 内部的重入不改它（否则耗时会一直归零）。
		if next == modelrolloutv1alpha1.PhaseRollingBack && prev != modelrolloutv1alpha1.PhaseRollingBack {
			st.RollbackStartedAt = timePtrFrom(now)
		}
		// 发布起点和回滚起点都在 Preflight/Idle 处清：一次发布只有一段回滚，
		// 不清理的话下一次发布量到的回滚耗时会从前一次算起。
		if next == modelrolloutv1alpha1.PhasePreflight || next == modelrolloutv1alpha1.PhaseIdle {
			st.RollbackStartedAt = nil
		}
	})
	if err != nil {
		return ReconcileResult{}, err
	}

	_ = r.Events.Emit(cr, reasonOrPhase(reason, next), transitionMessage(prev, next, reason))

	// phase 迁移本身就是 3.3 定义的「有进展」之一，显式推进一次 lastProgressAt。
	if next != prev {
		r.markProgress(ctx, cr, now)
	}

	return ReconcileResult{
		Requeue:      true,
		AfterSeconds: int32(modelrolloutv1alpha1.DefaultSteadyStateIntervalSeconds),
		Progressed:   next != prev,
	}, nil
}

// phaseReasonFor 按 12.8 的规则算出 phaseReason：
// 进阶段写阶段名，阶段内出异常才改写成 Event reason；回 Idle 清空。
func phaseReasonFor(phase modelrolloutv1alpha1.Phase, reason string) string {
	if reason != "" {
		return reason
	}
	if phase == modelrolloutv1alpha1.PhaseIdle {
		return ""
	}
	return string(phase)
}

// reasonOrPhase 给成功迁移取阶段名当 reason（详细设计 9.2 首段）。
func reasonOrPhase(reason string, phase modelrolloutv1alpha1.Phase) string {
	if reason != "" {
		return reason
	}
	return string(phase)
}

func transitionMessage(prev, next modelrolloutv1alpha1.Phase, reason string) string {
	msg := "阶段从 " + string(prev) + " 迁移到 " + string(next)
	if reason != "" {
		msg += "，reason=" + reason
	}
	return msg
}

// injectAnalyzerPort 把 CR 的 spec.servicePort 注入单例 Analyzer1。
//
// 为什么用「每次调用前设置」而不是给 Sample 加参数：Sample 的签名受 analyze.Analyzer
// 接口约束，而那个接口是给 envtest 换 stub 用的，加参数会波及所有实现。
//
// 前提是 MaxConcurrentReconciles 保持 1（详细设计 7 的单 worker 要求）。
// 一旦调大，MetricsPort 会跨 CR 串值，必须改成通过 Pod 注解或接口参数传递。
func (r *Reconciler) injectAnalyzerPort(cr *modelrolloutv1alpha1.ModelRollout) {
	if a, ok := r.Analyzer.(*analyze.Analyzer1); ok {
		a.MetricsPort = cr.Spec.ServicePort
	}
}

// SetupWithManager 注册 controller、watch 和 predicate。
//
// Predicate 有三条容易漏的（详细设计 7）：
//   - ModelRollout 只看 generation 不够，改 retry 注解只 bump resourceVersion，事件会被滤掉，
//     必须「generation 或 retry 注解值任一变化」都放行；
//   - Pod 事件要带 model-rollout/name 标签或 owner 指向本 CR；
//   - Node 只看 gpu-memory-bytes 变化，创建/删除直接放行。
//
// 单 worker 是刻意的（MaxConcurrentReconciles 为 1），理由见包注释：
// 容量计算依赖全局剩余显存，并发 reconcile 会让两个对象读到同一个剩余值，
// 各自判断都够，实际不够（详细设计 7）。
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	b := ctrl.NewControllerManagedBy(mgr).
		For(&modelrolloutv1alpha1.ModelRollout{}, builder.WithPredicates(modelRolloutPredicate{})).
		Named("modelrollout").
		WithOptions(controller.Options{MaxConcurrentReconciles: 1})

	// 详细设计第 7 节的四个事件源。Pod / Node / Service 的变更以前只能靠 RequeueAfter
	// 轮询（稳态 30 秒、发布中 5 秒）才发现，故障响应慢一拍；接上之后是即时唤醒。
	//
	// 注意 watch 不替代 RequeueAfter：需要「等」的路径（阶段超时、观察期采样、传播延迟、
	// 探测重试、Pending 重算、Failed TTL）仍然靠定时重排，见 3.3 与 12.6。
	if r.Pods != nil && r.Pods.Client != nil {
		b = b.Watches(&corev1.Pod{}, podToModelRollout(), builder.WithPredicates(podPredicate{}))
	}
	if r.Traffic != nil && r.Traffic.Client != nil {
		b = b.Watches(&corev1.Service{}, serviceToModelRollout(), builder.WithPredicates(servicePredicate{}))
	}
	if r.Client != nil {
		// Node 事件要分发到所有 CR（容量是全局口径），所以传一个 Reader 进去列对象。
		b = b.Watches(&corev1.Node{}, nodeToModelRollouts(r.Client), builder.WithPredicates(nodePredicate{}))
	}

	return b.Complete(r)
}

// ---- 小工具 ----

// logrLike 只约束我们用到的日志方法，避免把整个 logr.Logger 类型写进签名。
type logrLike interface {
	Info(msg string, keysAndValues ...any)
}

func hasFinalizer(cr *modelrolloutv1alpha1.ModelRollout) bool {
	f := modelrolloutv1alpha1.Finalizer
	return slices.Contains(cr.Finalizers, f)
}

// shortDigest 取 digest 前 12 位给日志用。
func shortDigest(d string) string {
	if len(d) <= 12 {
		return d
	}
	return d[:12]
}
