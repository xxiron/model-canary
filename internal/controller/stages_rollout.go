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

// 本文件是发布链路上的各阶段动作：Idle、Preflight、ScaleIn、ScaleOut、Warming、
// TrafficShift、Analysis、RollingBack、Rebuilding（详细设计 4.2 到 4.5、5.1 到 5.3）。

import (
	"context"
	cryptorand "crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	modelrolloutv1alpha1 "github.com/xxiron/model-rollout/api/v1alpha1"
	"github.com/xxiron/model-rollout/internal/capacity"
	"github.com/xxiron/model-rollout/internal/pod"
	"github.com/xxiron/model-rollout/internal/traffic"
)

// errServiceConflict 是内部信号：同名 Service 不归本 CR 管，已经置 Failed 并发过 Event。
// 调用方看到它只需要「本轮正常结束」，不要当普通错误继续往上冒。
var errServiceConflict = errors.New("controller: Service 归属冲突，已置 Failed")

// ---- Idle：入口分流（4.1）----

// runIdle 是 Idle 阶段的动作：先查短哈希撞车，再决定进 Preflight 还是走稳态。
//
// 路由（route.go）只回答「该走哪条路」，真正的迁移结论仍然来自状态机，
// 所以这里只把输入包成事件交给 SM.Next，phase 由 transition 写。
func (r *Reconciler) runIdle(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (ReconcileResult, error) {
	// 2.4 / 3.2：两个不同的 (revision-full, template-hash) 组合映射到同一个 release 短哈希时
	// 不建 Pod，直接置 Failed。检查放在容量计算之前，否则会先建一堆 Pod 再发现冲突。
	collided, err := r.detectRevisionCollision(ctx, cr)
	if err != nil {
		return ReconcileResult{}, err
	}
	if collided {
		_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonRevisionCollision,
			"release 短哈希撞车：同一个 release 上出现两个不同的 (revision-full, template-hash) 组合，需人工处理")
		return r.transition(ctx, cr, modelrolloutv1alpha1.PhaseFailed,
			modelrolloutv1alpha1.ReasonRevisionCollision)
	}

	event := r.idleEvent(cr)
	next, err := r.SM.Next(modelrolloutv1alpha1.PhaseIdle, event)
	if err != nil {
		return ReconcileResult{}, err
	}

	switch next {
	case modelrolloutv1alpha1.PhaseIdle:
		// 只改 retry 且指纹等于 stable：配置本来就是好的，重试没什么可做（3.2）。
		// 清计数（retry 是该状态唯一的恢复通道）后按稳态跑。
		if err := r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
			st.RetryCount = 0
			st.RebuildAttempts = nil
			st.LastFailedFingerprint = ""
		}); err != nil {
			return ReconcileResult{}, err
		}
		return r.runSteadyState(ctx, cr)

	case modelrolloutv1alpha1.PhasePreflight:
		if err := r.enterPreflight(ctx, cr); err != nil {
			return ReconcileResult{}, err
		}
		return r.transition(ctx, cr, modelrolloutv1alpha1.PhasePreflight, "")

	case modelrolloutv1alpha1.PhaseRollingBack:
		// 人工回滚：revision 与 template 都改回 stable（4.6）。
		return r.enterManualRollback(ctx, cr)

	default:
		return r.transition(ctx, cr, next, "")
	}
}

// idleEvent 按 4.1/3.2 的判定顺序产出迁移事件。判定顺序是死的，不能换：
// 先看要不要发布，再看要不要扩缩容；先看 retry 变没变，再看指纹。
func (r *Reconciler) idleEvent(cr *modelrolloutv1alpha1.ModelRollout) Event {
	retryChanged := r.retryChangedSinceObserved(cr)
	specChanged := r.specChangedSinceObserved(cr)
	firstDeploy := cr.Status.StableRevision == ""

	switch {
	case cr.Status.ObservedSpecHash == "" && cr.Status.StableRevision == "":
		// 首次创建：还没有任何基准（4.2）。
		return FirstDeployEvent{}

	case specChanged:
		if r.specEqualsStable(cr) {
			// revision 与 template 都改回 stable：人工回滚，不建 canary（4.6）。
			return RevertedToStableEvent{}
		}
		return SpecChangedEvent{FirstDeploy: firstDeploy}

	case retryChanged:
		// 只改 retry：指纹等于 stable 说明没什么可重试的（4.1 末段）。
		return RetryChangedEvent{FingerprintIsStable: r.specEqualsStable(cr)}

	default:
		// 只改 replicas（4.8）；stable 为空时按新 spec 重发（3.2）。
		return ReplicasChangedEvent{HasStable: !firstDeploy}
	}
}

// detectRevisionCollision 检查 release 短哈希撞车（详细设计 2.4、3.2）。
func (r *Reconciler) detectRevisionCollision(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (bool, error) {
	pods, err := r.listPods(ctx, cr)
	if err != nil {
		return false, err
	}

	seen := make(map[string]string, len(pods.Items))
	for i := range pods.Items {
		p := &pods.Items[i]
		release := p.Labels[modelrolloutv1alpha1.LabelRelease]
		digest := p.Annotations[modelrolloutv1alpha1.AnnotationRevisionFull]
		templateHash := p.Annotations[modelrolloutv1alpha1.AnnotationTemplateHash]
		if release == "" || digest == "" || templateHash == "" {
			continue
		}
		fp := EngineFingerprint(digest, templateHash)
		if prev, ok := seen[release]; ok && prev != fp {
			return true, nil
		}
		seen[release] = fp
	}

	// 再和本轮要处理的版本比一次：新 spec 与在跑的版本撞同一个 release 但内容不同。
	revision := cr.Spec.Revision
	raw := &cr.Spec.Template
	if cr.Status.ActiveRevision != "" {
		revision = cr.Status.ActiveRevision
		if cr.Status.ActiveTemplate != nil {
			raw = cr.Status.ActiveTemplate
		}
	}
	tmpl, err := modelrolloutv1alpha1.PodTemplateSpecOf(raw)
	if err != nil || tmpl == nil {
		return false, nil
	}
	templateHash, err := pod.TemplateContentHash(tmpl)
	if err != nil {
		return false, nil
	}
	candidate := tmpl.Labels[modelrolloutv1alpha1.LabelRelease]
	if candidate == "" {
		candidate = pod.Release(revision, templateHash)
	}
	if prev, ok := seen[candidate]; ok && prev != EngineFingerprint(revision, templateHash) {
		return true, nil
	}
	return false, nil
}

// ---- Preflight：进阶段重置 + 容量判定（4.1、5.1）----

// enterPreflight 做「进 Preflight」那一轮的全部重置（详细设计 4.1、5.3、12.7）：
//
//   - analysisState 重置成空（overLimitStreak / validSamples 不清零的话，上一次发布攒下的
//     点数会让「至少 3 个点」提前满足，前一轮的超标计数也会带进新一轮）；
//   - rolloutStartedAt 重置、rolloutID 换新（否则日志挂在上一轮 ID 下）；
//   - interruptStartedAt 重置前先把 now 减它的差值累加进 interruptWindowSeconds
//     （否则被 abort 打断的那段中断会永久丢掉）；重置后如果 selector 指向的版本已经
//     没有可用 Pod，立刻把当前时刻记成新起点；
//   - activeRevision / activeRelease / activeTemplate 写成本次发布的内容，observedReplicas
//     写成发布期快照（这是发布期间唯一允许刷新它的时点）；
//   - CapacityAvailable / ServiceReady 置 Unknown（12.4：上一次的结论对新版本没有意义）。
func (r *Reconciler) enterPreflight(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) error {
	now := r.now()

	tmpl, err := cr.Spec.PodTemplate()
	if err != nil || tmpl == nil {
		return fmt.Errorf("controller: 解析 spec.template: %w", err)
	}
	rev, err := revisionFromTemplate(cr.Spec.Revision, tmpl)
	if err != nil {
		return err
	}
	raw, err := modelrolloutv1alpha1.RawPodTemplateSpec(tmpl)
	if err != nil {
		return fmt.Errorf("controller: 序列化 spec.template: %w", err)
	}

	// 重置起点前先把已经发生的中断结账。
	interruptStartedAt := cr.Status.InterruptStartedAt
	selectorRelease := r.selectorRelease(cr)
	selectorHasPod := false
	if selectorRelease != "" {
		selectorHasPod = len(r.podsOfRelease(ctx, cr, selectorRelease)) > 0
	}

	rolloutID := newRolloutID(r.now(), cryptorand.Reader)

	// 4.2：运行配置快照在进 Preflight 时定格。读 Secret 失败直接返回错误，
	// 不带半截快照进发布——凭据不可用的发布只会卡在探测阶段。
	snapshot, err := r.runtimeSnapshotOf(ctx, cr)
	if err != nil {
		return err
	}

	return r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		if interruptStartedAt != nil {
			st.InterruptWindowSeconds += int64(now.Sub(interruptStartedAt.Time) / time.Second)
		}
		st.InterruptStartedAt = nil
		if selectorRelease != "" && !selectorHasPod {
			// 新发布一开始就是中断状态：立刻记起点（4.1）。
			// 首部署没有 selector，不记：那时线上本来就没有服务，不算「中断」。
			mt := metav1.NewTime(now)
			st.InterruptStartedAt = &mt
		}

		st.AnalysisState = &modelrolloutv1alpha1.AnalysisState{}
		mt := metav1.NewTime(now)
		st.RolloutStartedAt = &mt
		st.RolloutID = rolloutID

		st.ActiveRevision = rev.Digest
		st.ActiveRelease = rev.Release
		st.ActiveTemplate = raw
		st.ActiveRuntime = snapshot
		st.ObservedReplicas = cr.Spec.Replicas

		// 12.7：lastFailedRevision 在 promote 成功或下次 Preflight 时清。
		st.LastFailedRevision = ""
		st.RetryCount = 0
		st.RebuildAttempts = nil

		upsertCondition(st, modelrolloutv1alpha1.ConditionCapacityAvailable,
			modelrolloutv1alpha1.ConditionUnknown, "", "新版本开始预检", cr.Generation, now)
		upsertCondition(st, modelrolloutv1alpha1.ConditionServiceReady,
			modelrolloutv1alpha1.ConditionUnknown, "", "新版本开始预检", cr.Generation, now)
	})
}

// runPreflight 做容量判定（详细设计 5.1 的 preflight 模式）。
//
// 两条出口：
//   - 够 → ScaleOut；
//   - 不够 → capacityPolicy 为 scale-in-first 且「全部让出之后装得下」才走 ScaleIn，
//     否则直接 Failed（首发没得退；fail 策略一缩就断流）。
func (r *Reconciler) runPreflight(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (ReconcileResult, error) {
	collided, err := r.detectRevisionCollision(ctx, cr)
	if err != nil {
		return ReconcileResult{}, err
	}
	if collided {
		_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonRevisionCollision,
			"release 短哈希撞车，停止本次发布")
		return r.transition(ctx, cr, modelrolloutv1alpha1.PhaseFailed,
			modelrolloutv1alpha1.ReasonRevisionCollision)
	}

	rev, _, err := r.activeRevisionOf(cr)
	if err != nil {
		return ReconcileResult{}, err
	}
	replicas := replicasOf(cr)
	// 5.1：preflight 的 pendingCount = replicas 减 targetRelease 已有副本数。
	// 把 stable 的副本也算进待创建，surge 判断会形同虚设（4.3）。
	pending := max(replicas-r.existingCount(ctx, cr, rev.Release), 0)

	plan, nodes, err := r.planCapacity(ctx, cr, planRequest{
		mode:          capacity.ModePreflight,
		targetRelease: rev.Release,
		pending:       pending,
	})
	if err != nil {
		return ReconcileResult{}, err
	}

	if plan.Sufficient {
		if err := r.setCapacityCondition(ctx, cr, true, "", ""); err != nil {
			return ReconcileResult{}, err
		}
		next, err := r.SM.Next(modelrolloutv1alpha1.PhasePreflight,
			CapacityEvent{Sufficient: true})
		if err != nil {
			return ReconcileResult{}, err
		}
		return r.transition(ctx, cr, next, "")
	}

	// ---- 容量不够 ----
	// 全部节点缺标签时 reason 用 NodeCapacityUnknown：它要补标签，CapacityInsufficient 要加卡（5.1）。
	reason := modelrolloutv1alpha1.ReasonCapacityInsufficient
	message := fmt.Sprintf("容量不足：还差 %d 字节（pending=%d，声明值=%d）",
		plan.ShortageBytes, pending, cr.Spec.ModelMemoryBytes)
	if plan.MissingCapacityLabel && !anyNodeUsable(nodes) {
		reason = modelrolloutv1alpha1.ReasonNodeCapacityUnknown
		message = "所有节点都缺 model-rollout/gpu-memory-bytes 标签或标签值非法"
	}

	if err := r.setCapacityCondition(ctx, cr, false, reason, message); err != nil {
		return ReconcileResult{}, err
	}
	if reason == modelrolloutv1alpha1.ReasonNodeCapacityUnknown {
		// 全部节点缺标签还要置 Degraded：否则看起来和真的没容量一样（5.1 末段）。
		if err := r.setDegraded(ctx, cr, modelrolloutv1alpha1.ReasonNodeCapacityUnknown, message); err != nil {
			return ReconcileResult{}, err
		}
	}
	_ = r.Events.EmitWarning(cr, reason, message)

	scaleInFirst := false
	if cr.Spec.CapacityPolicy == modelrolloutv1alpha1.CapacityPolicyScaleInFirst &&
		cr.Status.StableRevision != "" {
		// 4.4：缩之前先用 release 模式确认「全部让出之后装得下」。
		// 新版本需求超过节点容量时，缩到 0 也放不下，那时服务已经没了。
		released, _, rerr := r.planCapacity(ctx, cr, planRequest{
			mode:          capacity.ModeRelease,
			targetRelease: rev.Release,
			releaseToFree: cr.Status.StableRelease,
			pending:       replicas,
		})
		if rerr != nil {
			return ReconcileResult{}, rerr
		}
		scaleInFirst = released.Sufficient
		if !scaleInFirst {
			_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonCapacityInsufficient,
				"即使把旧版本全部让出也装不下新版本，不做先缩后扩")
		}
	}

	next, err := r.SM.Next(modelrolloutv1alpha1.PhasePreflight, CapacityEvent{
		Sufficient:   false,
		FirstDeploy:  cr.Status.StableRevision == "",
		ScaleInFirst: scaleInFirst,
	})
	if err != nil {
		return ReconcileResult{}, err
	}
	return r.transition(ctx, cr, next, reason)
}

// ---- ScaleIn：先缩后扩（4.4）----

// runScaleIn 把旧 release 缩到 0，缩完进 ScaleOut。
//
// 中断窗口（4.4）：起点是最后一个 stable Pod 被删掉那一刻（可用副本归零），
// 终点是 selector 切回并等过传播延迟；这里只负责记起点。
func (r *Reconciler) runScaleIn(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (ReconcileResult, error) {
	stable := cr.Status.StableRelease
	if stable == "" || stable == cr.Status.ActiveRelease {
		// 没有旧版本可缩（status 被改坏），直接进 ScaleOut。
		next, err := r.SM.Next(modelrolloutv1alpha1.PhaseScaleIn, ScaleInDoneEvent{})
		if err != nil {
			return ReconcileResult{}, err
		}
		return r.transition(ctx, cr, next, "")
	}

	live := int32(0)
	for _, p := range r.podsOfRelease(ctx, cr, stable) {
		if p.DeletionTimestamp == nil {
			live++
		}
	}
	if live > 0 {
		if err := r.shrinkRelease(ctx, cr, stable, 0); err != nil {
			return ReconcileResult{}, err
		}
		return ReconcileResult{Requeue: true, AfterSeconds: probeRetrySeconds}, nil
	}

	// 旧副本已经全部消失：服务在这个时刻完全中断，记中断起点（4.4）。
	if cr.Status.InterruptStartedAt == nil {
		now := metav1.NewTime(r.now())
		if err := r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
			st.InterruptStartedAt = &now
		}); err != nil {
			return ReconcileResult{}, err
		}
	}

	next, err := r.SM.Next(modelrolloutv1alpha1.PhaseScaleIn, ScaleInDoneEvent{})
	if err != nil {
		return ReconcileResult{}, err
	}
	return r.transition(ctx, cr, next, "")
}

// ---- ScaleOut：建 Pod、探测、判就绪（4.2 / 4.3 / 4.4）----

// runScaleOut 把目标 release 的副本补齐并探测，全部就绪后进 Warming。
//
// 它是「建 N 个 Pod」和「扩容」的同一个动作：都先过容量预检，不绕过（详细设计 4.2）。
func (r *Reconciler) runScaleOut(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (ReconcileResult, error) {
	rev, tmpl, err := r.activeRevisionOf(cr)
	if err != nil {
		return ReconcileResult{}, err
	}
	replicas := replicasOf(cr)

	// 4.2：确认 Service。首部署把 selector 校准到本次发布；换版本时校准到 stable，
	// 切流由 TrafficShift 那一轮自己做（提前切会绕过预热和传播延迟）。
	serviceRelease := rev.Release
	if cr.Status.StableRevision != "" && cr.Status.StableRelease != "" {
		serviceRelease = cr.Status.StableRelease
	}
	if err := r.ensureService(ctx, cr, serviceRelease); err != nil {
		if errors.Is(err, errServiceConflict) {
			return ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds}, nil
		}
		return ReconcileResult{}, err
	}

	// 5.1 preflight：只算还没建的那些。
	pending := max(replicas-r.existingCount(ctx, cr, rev.Release), 0)
	plan, _, err := r.planCapacity(ctx, cr, planRequest{
		mode:          capacity.ModePreflight,
		targetRelease: rev.Release,
		pending:       pending,
	})
	if err != nil {
		return ReconcileResult{}, err
	}
	if !plan.Sufficient {
		_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonCapacityInsufficient,
			fmt.Sprintf("ScaleOut 前容量不足：还差 %d 字节", plan.ShortageBytes))
		_ = r.setCapacityCondition(ctx, cr, false, modelrolloutv1alpha1.ReasonCapacityInsufficient,
			"ScaleOut 前容量不足")
		next, nerr := r.SM.Next(modelrolloutv1alpha1.PhaseScaleOut, CapacityEvent{
			Sufficient:  false,
			FirstDeploy: cr.Status.StableRevision == "",
		})
		if nerr != nil {
			return ReconcileResult{}, nerr
		}
		return r.transition(ctx, cr, next, modelrolloutv1alpha1.ReasonCapacityInsufficient)
	}
	if err := r.setCapacityCondition(ctx, cr, true, "", ""); err != nil {
		return ReconcileResult{}, err
	}

	// 建 Pod：placements 是容量计算给出的逐副本分配，序号重叠由 PodManager 自己挪。
	if err := r.ensureReplicas(ctx, cr, rev, *tmpl, replicas, plan.Assignments); err != nil {
		return ReconcileResult{}, err
	}

	// 5.2：探测并写 readinessGate。
	if err := r.probeRelease(ctx, cr, rev.Release); err != nil {
		return ReconcileResult{}, err
	}

	// 5.4：Pod 失败检测，判出来直接交给状态机（首发 Failed、换版本 RollingBack）。
	if handled, res, err := r.handlePodFailure(ctx, cr); handled || err != nil {
		return res, err
	}

	// 5.1：Pending 超过 pendingTimeoutSeconds 的位置重算一次容量。
	if pendingExists(r.livePodsOfRelease(ctx, cr, rev.Release)) {
		if handled, res, err := r.recalcPending(ctx, cr, rev); handled || err != nil {
			return res, err
		}
	}

	pods := r.livePodsOfRelease(ctx, cr, rev.Release)
	if allReady(pods, replicas) {
		next, err := r.SM.Next(modelrolloutv1alpha1.PhaseScaleOut, AllReadyEvent{
			FirstDeploy: cr.Status.StableRevision == "",
		})
		if err != nil {
			return ReconcileResult{}, err
		}
		return r.transition(ctx, cr, next, "")
	}

	// 8.2：就绪未达成固定 5 秒；同时保留稳态巡检的 30 秒兜底，取最小。
	return ReconcileResult{
		Requeue:      true,
		AfterSeconds: mergeRequeue(probeRetrySeconds, steadyIntervalSeconds),
	}, nil
}

// topUpInFlightReplicas 在发布中的阶段（Warming、Analysis）按 status.observedReplicas 对齐副本。
//
// 4.1 末段：发布中的阶段不跑 selector 自愈，但「从 ScaleOut 起每轮都按 observedReplicas 对齐，
// 只补不删」要跑——Analysis 期间 canary 被删掉的话没人补，replicas 为 1 时可用数直接归零，
// 得等采集连续失败才触发回滚；关掉自动回滚就一直空着。
//
// 补不上（容量不够）就静默跳过：当前阶段不该因为补副本失败而中断，下一轮再试。
func (r *Reconciler) topUpInFlightReplicas(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	rev modelrolloutv1alpha1.ModelRevision,
	tmpl *corev1.PodTemplateSpec,
) error {
	want := replicasOf(cr)
	existing := r.existingCount(ctx, cr, rev.Release)
	if existing >= want || tmpl == nil {
		return nil
	}
	plan, _, err := r.planCapacity(ctx, cr, planRequest{
		mode:          capacity.ModePreflight,
		targetRelease: rev.Release,
		pending:       want - existing,
	})
	if err != nil {
		return err
	}
	if !plan.Sufficient {
		return nil
	}
	return r.ensureReplicas(ctx, cr, rev, *tmpl, want, plan.Assignments)
}

// ---- Warming：发预热（4.2、5.2、12.2）----

// runWarming 每轮发一波预热请求，发满 warmupCount 后按首部署/换版本分别去 Promoted / TrafficShift。
//
// 完成条件（4.3 末段）必须同时满足三条：每个位置都有 Pod、UID 与记录一致、已发条数达到
// warmupCount。只看已发够数的话，同一轮补出来的新 Pod 会被判成已完成，带着没预热的副本去切流。
func (r *Reconciler) runWarming(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (ReconcileResult, error) {
	rev, tmpl, err := r.activeRevisionOf(cr)
	if err != nil {
		return ReconcileResult{}, err
	}

	// 4.1：发布中的阶段每轮按发布期快照对齐副本，只补不删。
	if err := r.topUpInFlightReplicas(ctx, cr, rev, tmpl); err != nil {
		return ReconcileResult{}, err
	}

	pods := r.livePodsOfRelease(ctx, cr, rev.Release)
	if len(pods) == 0 {
		return ReconcileResult{Requeue: true, AfterSeconds: probeRetrySeconds}, nil
	}

	prompts := cr.Spec.WarmupPrompts
	if len(prompts) == 0 {
		prompts = modelrolloutv1alpha1.DefaultWarmupPrompts
	}

	sentBefore := warmupSentTotal(cr.Status.WarmupSent)
	state, err := r.podsFor(cr).Warm(ctx, pods, prompts, cr.Spec.WarmupCountOrDefault(), cr.Status.WarmupSent)
	if err != nil {
		// 5.2 的请求失败不是错误，只有配置错误（warmupCount>0 但 prompts 为空）会到这。
		return ReconcileResult{}, err
	}
	if err := r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		st.WarmupSent = state
	}); err != nil {
		return ReconcileResult{}, err
	}
	// 3.3：预热条数真的增加了才算进展（Warm 每轮都返回一份新 map，不能无条件记）。
	if warmupSentTotal(state) > sentBefore {
		r.markProgress(ctx, cr, r.now())
	}

	// 12.2：失败位置数 ≥ max(1, ceil(位置数/2)) 判预热失败。
	if bad := warmupFailedPositions(pods, state); bad >= warmupFailureThreshold(len(pods)) {
		_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonWarmupFailed,
			fmt.Sprintf("预热失败：%d/%d 个位置连续 3 条请求失败", bad, len(pods)))
		next, nerr := r.SM.Next(modelrolloutv1alpha1.PhaseWarming, WarmupFailedEvent{
			FirstDeploy: cr.Status.StableRevision == "",
		})
		if nerr != nil {
			return ReconcileResult{}, nerr
		}
		return r.transition(ctx, cr, next, modelrolloutv1alpha1.ReasonWarmupFailed)
	}

	if !warmupComplete(pods, state, cr.Spec.WarmupCountOrDefault()) {
		// 5.2：一轮只发一波，发完 RequeueAfter 3 秒。
		//
		// Progressed 必须看「预热条数有没有真的涨」，不能无条件写 true。
		// 无条件 true 会让 3.3 每轮都判「有进展」，于是「预热一直发不出去」
		// （PodIP 还没分配、CNI 故障、请求全超时）永远不会进超时出口，
		// 对象在 Warming 上无限热循环 —— envtest 里实际撞到过。
		//
		// 真正在涨的情况已经在上面的 markProgress 里推进过 lastProgressAt 了，
		// 这里的 Progressed 只用于让本轮末尾再确认一次。
		return ReconcileResult{
			Requeue:      true,
			AfterSeconds: warmupWaveSeconds,
			Progressed:   warmupSentTotal(state) > sentBefore,
		}, nil
	}

	if cr.Status.StableRevision == "" {
		// 4.2：首部署预热完成 → 写 stable* → Promoted。
		if err := r.promote(ctx, cr); err != nil {
			return ReconcileResult{}, err
		}
		next, nerr := r.SM.Next(modelrolloutv1alpha1.PhaseWarming, WarmupDoneEvent{FirstDeploy: true})
		if nerr != nil {
			return ReconcileResult{}, nerr
		}
		return r.transition(ctx, cr, next, "")
	}

	next, err := r.SM.Next(modelrolloutv1alpha1.PhaseWarming, WarmupDoneEvent{FirstDeploy: false})
	if err != nil {
		return ReconcileResult{}, err
	}
	return r.transition(ctx, cr, next, "")
}

// ---- TrafficShift：切流、等传播、断言、缩旧版本（4.3）----

// runTrafficShift 把 selector 切到 canary，等够传播延迟后断言 EndpointSlice，
// 再把旧 release 缩到 rollbackReplicas（4.3）。
func (r *Reconciler) runTrafficShift(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (ReconcileResult, error) {
	rev, _, err := r.activeRevisionOf(cr)
	if err != nil {
		return ReconcileResult{}, err
	}

	// 1. 切 selector，同一轮写 status.serviceSelector 与 selectorSwitchedAt（12.7）。
	if err := r.switchSelector(ctx, cr, rev.Release); err != nil {
		if errors.Is(err, errServiceConflict) {
			return ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds}, nil
		}
		return ReconcileResult{}, err
	}

	// 2. 等传播延迟。等待的起点是 status.selectorSwitchedAt，不靠内存计时（4.3）。
	// 等 kube-proxy 传播（4.3）。没等够不是失败，是「下一轮再来」。
	if res, waiting, werr := r.awaitPropagation(ctx, cr); werr != nil {
		return ReconcileResult{}, werr
	} else if waiting {
		return res, nil
	}

	// 3. 断言 EndpointSlice：数量对不上说明 selector 写错、标签不匹配或端口解析错（4.3）。
	ready := readyCount(r.livePodsOfRelease(ctx, cr, rev.Release))
	tm := r.trafficFor(cr)
	if err := tm.AssertEndpoints(ctx, cr, rev.Release, ready); err != nil {
		if _, ok := errors.AsType[*traffic.EndpointAssertionError](err); ok {
			_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonPropagationTimeout, err.Error())
			next, nerr := r.SM.Next(modelrolloutv1alpha1.PhaseTrafficShift, PropagationFailedEvent{})
			if nerr != nil {
				return ReconcileResult{}, nerr
			}
			return r.transition(ctx, cr, next, modelrolloutv1alpha1.ReasonPropagationTimeout)
		}
		return ReconcileResult{}, err
	}

	// 4. 传播完成，服务已经恢复：中断窗口结账（4.4）。
	if err := r.settleInterruptWindow(ctx, cr); err != nil {
		return ReconcileResult{}, err
	}

	// 5. 旧 release 缩到 rollbackReplicas：保留能秒级切回的实例（4.3）。
	stable := cr.Status.StableRelease
	if stable != "" && stable != rev.Release {
		if err := r.shrinkRelease(ctx, cr, stable, cr.Spec.RollbackReplicas); err != nil {
			return ReconcileResult{}, err
		}
	}

	next, err := r.SM.Next(modelrolloutv1alpha1.PhaseTrafficShift, PropagationDoneEvent{})
	if err != nil {
		return ReconcileResult{}, err
	}
	return r.transition(ctx, cr, next, "")
}

// ---- Analysis：观察期采样与判定（5.3）----

// runAnalysis 每个点采一次 /metrics，按 5.3 记账，满足条件后通过或回滚。
//
// 记账规则（5.3、以及 analyze 包的接口约定）：
//   - 没有 gate 为 True 的 Pod：本点无效，validSamples 不加、overLimitStreak 不动；
//   - 有 Pod 但 Collected=false 且此前一个有效点都没有：这个点丢弃（首个采样点、
//     观察期内补出来的新 Pod、histogram 累计值回退），两个计数都不动；
//   - 其余 Collected=false：记有效且不达标，validSamples 与 overLimitStreak 都加一；
//   - Collected=true：validSamples 加一；达标清零 overLimitStreak，不达标加一。
func (r *Reconciler) runAnalysis(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (ReconcileResult, error) {
	rev, tmpl, err := r.activeRevisionOf(cr)
	if err != nil {
		return ReconcileResult{}, err
	}

	// 4.1：Analysis 期间 canary 被删掉没人补的话，可用数会直接归零。
	if err := r.topUpInFlightReplicas(ctx, cr, rev, tmpl); err != nil {
		return ReconcileResult{}, err
	}

	// 方案 2 节：analysis.enabled=false 表示整段跳过，连 /metrics 都不抓。
	// 与「metrics 置空」不同：置空仍然会去抓，只是没有判据；这里是连抓都不抓，
	// 面向的正是「服务根本没暴露 /metrics」的场景。
	if !cr.Spec.Analysis.EnabledOrDefault() {
		return r.finishAnalysisPass(ctx, cr, rev)
	}

	// 采样对象是 selector 当前指向的 release 中 gate 为 True 的 Pod（5.3）。
	sampling := make([]*corev1.Pod, 0, 4)
	for _, p := range r.livePodsOfRelease(ctx, cr, rev.Release) {
		if gatePassed(p) {
			sampling = append(sampling, p)
		}
	}
	if len(sampling) == 0 {
		// 5.3：没有 gate 为 True 的 Pod → 本点无效。
		return r.analysisRequeue(ctx, cr, rev, nil, false)
	}

	rules := cr.Spec.Analysis.Metrics

	// 采样端口取 spec.servicePort（CR2 #9）。Analyzer1 是跨 CR 共用的单例，
	// 所以每轮采样前注入一次；不注入就固定打 8000，servicePort 配成别的值必然全点失败。
	r.injectAnalyzerPort(cr)
	sample := r.Analyzer.Sample(ctx, sampling, rules)

	state := &modelrolloutv1alpha1.AnalysisState{}
	if cr.Status.AnalysisState != nil {
		*state = *cr.Status.AnalysisState
	}

	discard := !sample.Collected && state.ValidSamples == 0 && state.LastVerdict == ""
	if discard {
		return r.analysisRequeue(ctx, cr, rev, state, false)
	}

	verdict := r.Analyzer.Judge(sample, rules)
	state.ValidSamples++
	if sample.Collected && verdict.Pass {
		state.OverLimitStreak = 0
		state.LastVerdict = "pass"
	} else {
		state.OverLimitStreak++
		state.LastVerdict = "fail"
		if sample.Collected {
			state.LastMetric = verdict.Metric
			state.LastObserved = verdict.Observed
		} else {
			state.LastMetric = analysisMetricsUnavailable
			state.LastObserved = 0
		}
	}

	threshold := cr.Spec.Analysis.FailureThreshold
	if threshold <= 0 {
		threshold = modelrolloutv1alpha1.DefaultAnalysisFailureThreshold
	}

	if err := r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		st.AnalysisState = state
	}); err != nil {
		return ReconcileResult{}, err
	}
	// 3.3：采到一个有效点算进展（discard 分支已经在上面提前返回，走不到这里）。
	r.markProgress(ctx, cr, r.now())

	// 5.3：连续 failureThreshold 个点不达标 → 回滚（或保留现场）。
	if state.OverLimitStreak >= threshold {
		_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonAnalysisFailed,
			analysisFailureMessage(state, rules, threshold))
		next, nerr := r.SM.Next(modelrolloutv1alpha1.PhaseAnalysis, AnalysisFailedEvent{
			AutoRollback: cr.Spec.AutoRollback,
		})
		if nerr != nil {
			return ReconcileResult{}, nerr
		}
		return r.transition(ctx, cr, next, modelrolloutv1alpha1.ReasonAnalysisFailed)
	}

	// 5.3：观察期按时间到期，不按点数凑满。
	if r.analysisExpired(cr) {
		if state.ValidSamples < minValidSamples {
			// 证据不足不判失败（方案 2 节）：放行 + 告警，让人工决定要不要回滚。
			// 这里**不是**「按不通过处理」——把「没测到」当成「测到不合格」，
			// 会让一次指标端点配错变成一次误回滚，而回滚重建权重要几十分钟。
			return r.finishAnalysisInconclusive(ctx, cr, rev, state.ValidSamples)
		}
		return r.finishAnalysisPass(ctx, cr, rev)
	}

	return ReconcileResult{Requeue: true, AfterSeconds: analysisSampleSeconds, Progressed: true}, nil
}

// minValidSamples 是「能下结论」的最小有效点数（5.3：少于 3 个点无法下结论）。
const minValidSamples int32 = 3

// lastVerdictInconclusive 是「证据不足、无法下结论」的结论值。
//
// 记在 analysisState 而不是新增一条 Condition：详细设计 12.4 明确 conditions 只有
// CapacityAvailable / ServiceReady / Degraded 三条，为一次发布的观察结论再加第四条
// 会污染所有 `kubectl get mr -o yaml` 的阅读路径，而 analysisState 本来就是它的归属。
const lastVerdictInconclusive = "inconclusive"

// finishAnalysisPass 是「分析通过」的收尾：缩旧到 0、落 stable*、转 Promoted（4.3）。
func (r *Reconciler) finishAnalysisPass(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	rev modelrolloutv1alpha1.ModelRevision,
) (ReconcileResult, error) {
	// 先记下旧 release：promote 会把 stableRelease 改成新版本。
	oldStable := cr.Status.StableRelease
	if err := r.promote(ctx, cr); err != nil {
		return ReconcileResult{}, err
	}
	if oldStable != "" && oldStable != rev.Release {
		if err := r.shrinkRelease(ctx, cr, oldStable, 0); err != nil {
			return ReconcileResult{}, err
		}
	}
	next, err := r.SM.Next(modelrolloutv1alpha1.PhaseAnalysis, AnalysisPassedEvent{})
	if err != nil {
		return ReconcileResult{}, err
	}
	return r.transition(ctx, cr, next, "")
}

// finishAnalysisInconclusive 处理「观察期到期但证据不足」。
//
// 处置是**放行 + 告警**（方案 2 节）：证据不足不构成失败判定。
// 把「没测到」当成「测到不合格」会让一次指标端点配错变成一次误回滚，
// 而回滚要重建权重、耗时以十分钟计。代价是发布可能带着没人验过的版本上线，
// 所以必须留痕：写 analysisState.lastVerdict=inconclusive、发 Warning、并提示人工回滚。
func (r *Reconciler) finishAnalysisInconclusive(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	rev modelrolloutv1alpha1.ModelRevision,
	samples int32,
) (ReconcileResult, error) {
	_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonAnalysisInconclusive,
		fmt.Sprintf("观察期结束但只有 %d 个有效采样点（下限 %d），证据不足，无法判定性能是否回退。"+
			"按放行处理并保留现场：请确认服务与指标端点后人工复核；确认有问题请手动回滚", samples, minValidSamples))

	if err := r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		if st.AnalysisState == nil {
			st.AnalysisState = &modelrolloutv1alpha1.AnalysisState{}
		}
		st.AnalysisState.LastVerdict = lastVerdictInconclusive
	}); err != nil {
		return ReconcileResult{}, err
	}
	return r.finishAnalysisPass(ctx, cr, rev)
}

// analysisRequeue 在「本点无效 / 本点丢弃」时按 5.3 的间隔重排。
// state 为 nil 表示本轮不动 analysisState；非 nil 时把它写回去（新 Pod 场景要把基线记下来）。
func (r *Reconciler) analysisRequeue(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	rev modelrolloutv1alpha1.ModelRevision,
	state *modelrolloutv1alpha1.AnalysisState,
	progressed bool,
) (ReconcileResult, error) {
	if state != nil {
		if err := r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
			st.AnalysisState = state
		}); err != nil {
			return ReconcileResult{}, err
		}
	}
	if r.analysisExpired(cr) {
		// 到期还没攒够证据：同样不判失败，放行 + 告警（见 finishAnalysisInconclusive）。
		// 已经够 3 个点的按通过收尾——补出来的 Pod 没有新样本不代表之前的结论失效。
		samples := int32(0)
		if cr.Status.AnalysisState != nil {
			samples = cr.Status.AnalysisState.ValidSamples
		}
		if samples < minValidSamples {
			return r.finishAnalysisInconclusive(ctx, cr, rev, samples)
		}
		return r.finishAnalysisPass(ctx, cr, rev)
	}
	return ReconcileResult{Requeue: true, AfterSeconds: analysisSampleSeconds, Progressed: progressed}, nil
}

// analysisExpired 判断观察期是否已到期（从进 Analysis 起算，12.7 的 phaseStartedAt）。
func (r *Reconciler) analysisExpired(cr *modelrolloutv1alpha1.ModelRollout) bool {
	duration := cr.Spec.Analysis.Duration
	if duration <= 0 {
		duration = modelrolloutv1alpha1.DefaultAnalysisDurationSeconds
	}
	startedAt := firstMetaTime(cr.Status.PhaseStartedAt, cr.Status.LastReconcileAt)
	if startedAt == nil {
		return false
	}
	return r.now().Sub(startedAt.Time) >= time.Duration(duration)*time.Second
}

// analysisMetricsUnavailable 是「这个点压根没采到指标」时 status.lastMetric 的取值。
// 它不是指标名，Event 文案里不能按指标名去查阈值。
const analysisMetricsUnavailable = "metrics"

// analysisFailureMessage 组装 5.3 的 AnalysisFailed Event 文案。
//
// 设计 5.3 末段要求「写清哪条指标、阈值、实测值」三个数，只给指标名不够定位。
// 这里的坑是「阈值」有两个：metricRule.threshold（毫秒）和 analysis.failureThreshold
// （连续几个点回滚）。两者都叫 threshold，混用会写出「实测 4875，阈值 3」这种
// 自相矛盾的告警 —— 实跑时打出来的就是这句。
func analysisFailureMessage(state *modelrolloutv1alpha1.AnalysisState, rules []modelrolloutv1alpha1.MetricRule, streakThreshold int32) string {
	head := fmt.Sprintf("观察期连续 %d 个点不达标（连续 %d 个点即回滚）", state.OverLimitStreak, streakThreshold)
	if state.LastMetric == analysisMetricsUnavailable {
		return head + "：期间指标一直采不到数据"
	}
	return fmt.Sprintf("%s：指标 %s 实测 %d，阈值 %d",
		head, state.LastMetric, state.LastObserved, metricThresholdOf(rules, state.LastMetric))
}

// metricThresholdOf 按指标名取规则里的阈值；规则里没有这个名字时返回 0。
func metricThresholdOf(rules []modelrolloutv1alpha1.MetricRule, name string) int64 {
	for i := range rules {
		if rules[i].Name == name {
			return rules[i].Threshold
		}
	}
	return 0
}

// ---- RollingBack：4.5 的三支 ----

// runRollingBack 按「旧 release 的 Pod 现在是什么状态」分三支（4.5）。
// 判据是旧 Pod 的状态，不是 spec 是什么；三支顺序不能交换。
func (r *Reconciler) runRollingBack(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (ReconcileResult, error) {
	stableRev, stableTmpl, err := r.stableRevisionOf(cr)
	if err != nil {
		// 没有 stableTemplate 或哈希对不上：不能重建，直接置 Failed（4.7、12.3）。
		reason := modelrolloutv1alpha1.ReasonNoAvailableReplica
		if errors.Is(err, errStableTemplateHashMismatch) {
			reason = modelrolloutv1alpha1.ReasonSpecConflict
		}
		_ = r.Events.EmitWarning(cr, reason, err.Error())
		return r.transition(ctx, cr, modelrolloutv1alpha1.PhaseFailed, reason)
	}

	// 回滚用的是 stableRuntime 里的凭据，不是当前 spec 的。如果那个 Secret 在发布期间
	// 被改过或删了，继续回滚就会拿一套和当初不同的凭据去发布，而且没有任何迹象。
	// 这里比对哈希，对不上就明确失败，让人先把凭据恢复回来（详细设计 4.2 的「可重现」）。
	if err := r.verifyStableCredential(ctx, cr); err != nil {
		_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonAuthSecretChanged, err.Error())
		return r.transition(ctx, cr, modelrolloutv1alpha1.PhaseFailed,
			modelrolloutv1alpha1.ReasonAuthSecretChanged)
	}

	replicas := replicasOf(cr)
	oldPods := r.livePodsOfRelease(ctx, cr, stableRev.Release)

	// 旧 Pod 全在 terminating 时**等**，不缩 canary 也不重建。
	//
	// 这支之前漏了：livePodsOfRelease 排除 terminating，于是「旧 Pod 只剩 terminating」
	// 会被判成「已删」，直接走第三支 —— 缩掉 canary（唯一在服务的版本）+ 立刻重建旧版本。
	// 但 terminating 的 Pod 还没释放显存，重建出来的旧 Pod 抢不到卡会一直 Pending，
	// 而 canary 已经被缩了，等于自己制造一次断流。
	//
	// rollback.Classify 的口径是对的（exists 含 terminating → OldNotReady → 不缩 canary），
	// 这里按同一口径统一。等它们真的从列表消失，下一轮自然进第三支。
	if len(oldPods) == 0 {
		if hasTerminatingPods(r.podsOfRelease(ctx, cr, stableRev.Release)) {
			r.logInfo(ctx, cr, "旧版本 Pod 正在终止，等它消失后再决定回滚分支",
				"release", stableRev.Release)
			return ReconcileResult{Requeue: true, AfterSeconds: probeRetrySeconds}, nil
		}
	}

	if len(oldPods) == 0 {
		// 第三支：旧 Pod 已被删。先按 release 模式预检，装不下直接 Failed（canary 继续服务）。
		plan, _, perr := r.planCapacity(ctx, cr, planRequest{
			mode:          capacity.ModeRelease,
			targetRelease: stableRev.Release,
			releaseToFree: cr.Status.ActiveRelease,
			pending:       replicas,
		})
		if perr != nil {
			return ReconcileResult{}, perr
		}
		if !plan.Sufficient {
			_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonCapacityInsufficient,
				"旧版本单独装不下，不做重建，canary 继续服务")
			_ = r.setCapacityCondition(ctx, cr, false,
				modelrolloutv1alpha1.ReasonCapacityInsufficient, "回滚重建前容量不足")
			return r.transition(ctx, cr, modelrolloutv1alpha1.PhaseFailed,
				modelrolloutv1alpha1.ReasonCapacityInsufficient)
		}
		next, nerr := r.SM.Next(modelrolloutv1alpha1.PhaseRollingBack, RollbackOldGoneEvent{})
		if nerr != nil {
			return ReconcileResult{}, nerr
		}
		return r.transition(ctx, cr, next, "")
	}

	if readyCount(oldPods) == 0 {
		// 第二支：旧 Pod 在跑但没有 ready 实例。canary 是唯一服务方，不缩也不切 selector。
		if err := r.probeRelease(ctx, cr, stableRev.Release); err != nil {
			return ReconcileResult{}, err
		}
		oldPods = r.livePodsOfRelease(ctx, cr, stableRev.Release)
		if readyCount(oldPods) == 0 {
			// 超过 notReadyTimeoutSeconds 仍不 ready 的位置按 stableTemplate 原地重建（4.5）。
			handled, res, rerr := r.rebuildStalePods(ctx, cr, stableRev, *stableTmpl, oldPods)
			if handled || rerr != nil {
				return res, rerr
			}
			next, nerr := r.SM.Next(modelrolloutv1alpha1.PhaseRollingBack, RollbackWaitingEvent{})
			if nerr != nil {
				return ReconcileResult{}, nerr
			}
			if next == modelrolloutv1alpha1.PhaseRollingBack {
				return ReconcileResult{
					Requeue:      true,
					AfterSeconds: mergeRequeue(probeRetrySeconds, steadyIntervalSeconds),
				}, nil
			}
			return r.transition(ctx, cr, next, "")
		}
	}

	// 第一支（或第二支刚恢复）：零中断切回 stable。
	if err := r.switchSelector(ctx, cr, stableRev.Release); err != nil {
		if errors.Is(err, errServiceConflict) {
			return ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds}, nil
		}
		return ReconcileResult{}, err
	}

	// 切回之后仍要等够传播延迟，否则未收敛的节点还在往已删的 canary 转发（4.5）。
	// 等 kube-proxy 传播（4.3）。没等够不是失败，是「下一轮再来」。
	if res, waiting, werr := r.awaitPropagation(ctx, cr); werr != nil {
		return ReconcileResult{}, werr
	} else if waiting {
		return res, nil
	}

	// selector 已经切回并收敛：中断窗口结账（4.5 末段）。
	if err := r.settleInterruptWindow(ctx, cr); err != nil {
		return ReconcileResult{}, err
	}

	// canary 缩到 0，stable 扩回 replicas。顺序不能反：canary 不让出显存，扩容会判不够。
	if canary := cr.Status.ActiveRelease; canary != "" && canary != stableRev.Release {
		if err := r.shrinkRelease(ctx, cr, canary, 0); err != nil {
			return ReconcileResult{}, err
		}
	}
	if err := r.ensureStableReplicas(ctx, cr, stableRev, *stableTmpl, replicas); err != nil {
		return ReconcileResult{}, err
	}

	next, err := r.SM.Next(modelrolloutv1alpha1.PhaseRollingBack, RollbackOldReadyEvent{})
	if err != nil {
		return ReconcileResult{}, err
	}
	if next == modelrolloutv1alpha1.PhaseRollingBack {
		return ReconcileResult{Requeue: true, AfterSeconds: probeRetrySeconds}, nil
	}
	return r.transition(ctx, cr, next, "")
}

// ---- Rebuilding：4.5 第三支 ----

// runRebuilding 先缩掉 canary 等它消失，再按 stableTemplate 重建旧版本，探测通过后切回。
func (r *Reconciler) runRebuilding(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (ReconcileResult, error) {
	stableRev, stableTmpl, err := r.stableRevisionOf(cr)
	if err != nil {
		reason := modelrolloutv1alpha1.ReasonNoAvailableReplica
		if errors.Is(err, errStableTemplateHashMismatch) {
			reason = modelrolloutv1alpha1.ReasonSpecConflict
		}
		_ = r.Events.EmitWarning(cr, reason, err.Error())
		return r.transition(ctx, cr, modelrolloutv1alpha1.PhaseFailed, reason)
	}

	replicas := replicasOf(cr)

	// 1. canary 缩到 0 并等它从列表消失：terminating 的还占着显存（4.5）。
	if canary := cr.Status.ActiveRelease; canary != "" && canary != stableRev.Release {
		live := int32(0)
		for _, p := range r.podsOfRelease(ctx, cr, canary) {
			if p.DeletionTimestamp == nil {
				live++
			}
		}
		if live > 0 {
			if err := r.shrinkRelease(ctx, cr, canary, 0); err != nil {
				return ReconcileResult{}, err
			}
			return ReconcileResult{Requeue: true, AfterSeconds: probeRetrySeconds}, nil
		}
		if len(r.podsOfRelease(ctx, cr, canary)) > 0 {
			// 还有 terminating 的，等它们真正消失再建。
			return ReconcileResult{Requeue: true, AfterSeconds: probeRetrySeconds}, nil
		}
	}

	// 2. release 模式预检 + 重建（4.5 第三支、5.1）。
	plan, _, perr := r.planCapacity(ctx, cr, planRequest{
		mode:          capacity.ModeRelease,
		targetRelease: stableRev.Release,
		releaseToFree: cr.Status.ActiveRelease,
		pending:       replicas - r.existingCount(ctx, cr, stableRev.Release),
	})
	if perr != nil {
		return ReconcileResult{}, perr
	}
	if !plan.Sufficient {
		_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonCapacityInsufficient,
			"重建前容量不足，置 Failed")
		_ = r.setCapacityCondition(ctx, cr, false,
			modelrolloutv1alpha1.ReasonCapacityInsufficient, "重建前容量不足")
		return r.transition(ctx, cr, modelrolloutv1alpha1.PhaseFailed,
			modelrolloutv1alpha1.ReasonCapacityInsufficient)
	}
	if err := r.setCapacityCondition(ctx, cr, true, "", ""); err != nil {
		return ReconcileResult{}, err
	}

	if err := r.ensureReplicas(ctx, cr, stableRev, *stableTmpl, replicas, plan.Assignments); err != nil {
		return ReconcileResult{}, err
	}

	// 3. 探测重建出来的旧 Pod（5.2）。
	if err := r.probeRelease(ctx, cr, stableRev.Release); err != nil {
		return ReconcileResult{}, err
	}

	pods := r.livePodsOfRelease(ctx, cr, stableRev.Release)
	if !allReady(pods, replicas) {
		if handled, res, rerr := r.rebuildStalePods(ctx, cr, stableRev, *stableTmpl, pods); handled || rerr != nil {
			return res, rerr
		}
		return ReconcileResult{Requeue: true, AfterSeconds: probeRetrySeconds}, nil
	}

	// 4. 切 selector 并等传播延迟，然后进 RolledBack（3.2 的 Rebuilding 行）。
	if err := r.switchSelector(ctx, cr, stableRev.Release); err != nil {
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

	next, err := r.SM.Next(modelrolloutv1alpha1.PhaseRebuilding, RebuildDoneEvent{})
	if err != nil {
		return ReconcileResult{}, err
	}
	return r.transition(ctx, cr, next, "")
}

// ---- 发布链路的公共动作 ----

// runtimeSnapshotOf 生成本次发布的运行配置快照（详细设计 4.2）。
//
// 比 spec.SnapshotOf 多做一件事：Secret 有引用时读它并算 sha256。
// 只存哈希不存明文——哈希用来回答「回滚要用的还是这套凭据吗」，
// 而明文一旦写进 status 就是凭据泄漏（etcd、kubectl get -o yaml、备份全都会带上）。
func (r *Reconciler) runtimeSnapshotOf(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (*modelrolloutv1alpha1.RuntimeSnapshot, error) {
	snap := cr.Spec.SnapshotOf()
	if snap.AuthSecretRef == "" {
		return snap, nil
	}

	var secret corev1.Secret
	key := types.NamespacedName{Namespace: cr.Namespace, Name: snap.AuthSecretRef}
	if err := r.Get(ctx, key, &secret); err != nil {
		return nil, fmt.Errorf("controller: 读取 spec.runtime.authSecretRef=%q: %w", snap.AuthSecretRef, err)
	}
	sum := sha256.Sum256(secret.Data[modelrolloutv1alpha1.AuthTokenKey])
	snap.AuthSecretHash = hex.EncodeToString(sum[:])
	return snap, nil
}

// verifyStableCredential 比对稳定版本的凭据哈希与当前 Secret 内容。
//
// 没有快照（老对象，升级前发布的）或发布时没配凭据时直接放行：
// 不能因为缺少快照就把已有的回滚路径全部拒掉。
func (r *Reconciler) verifyStableCredential(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) error {
	snap := cr.Status.StableRuntime
	if snap == nil || snap.AuthSecretRef == "" || snap.AuthSecretHash == "" {
		return nil
	}

	var secret corev1.Secret
	key := types.NamespacedName{Namespace: cr.Namespace, Name: snap.AuthSecretRef}
	if err := r.Get(ctx, key, &secret); err != nil {
		return fmt.Errorf("回滚要用的 Secret %q 已不可读（%v）。回滚会用这套凭据发布，凭据不可用时不继续；请恢复 Secret %q 后重试",
			snap.AuthSecretRef, err, snap.AuthSecretRef)
	}
	sum := sha256.Sum256(secret.Data[modelrolloutv1alpha1.AuthTokenKey])
	if hex.EncodeToString(sum[:]) != snap.AuthSecretHash {
		return fmt.Errorf("回滚要用的 Secret %q 内容已经变了（与发布时的哈希不一致）。继续回滚会用一套和当初不同的凭据，而这不该被静默容忍；请把 Secret 恢复成发布时的内容，或确认无误后手动回滚到别的版本",
			snap.AuthSecretRef)
	}
	return nil
}

// promote 把本次发布转正：写 stableRevision / stableRelease / stableTemplate /
// stableTemplateHash，并清掉只属于「上一次失败」的字段（详细设计 4.2、4.3、12.7）。
func (r *Reconciler) promote(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) error {
	rev, tmpl, err := r.activeRevisionOf(cr)
	if err != nil {
		return err
	}
	raw, err := modelrolloutv1alpha1.RawPodTemplateSpec(tmpl)
	if err != nil {
		return fmt.Errorf("controller: 序列化 activeTemplate: %w", err)
	}
	now := r.now()

	// 4.1 末段：Promoted 记的是本次发布那个版本的指纹，不是当时 spec 的指纹。
	// 发布后期用户可以再提交一次 spec（被 reject 挡在门外），记当前 spec 会把新意图静默吞掉。
	fingerprint, err := stableFingerprint(rev.Digest, raw)
	if err != nil {
		fingerprint = ""
	}

	return r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		st.StableRevision = rev.Digest
		st.StableRelease = rev.Release
		st.StableTemplate = raw
		st.StableTemplateHash = rev.TemplateHash
		// 4.2：stable* 与运行配置快照一起转正。回滚读的是 stableRuntime，
		// 不是当时的 spec——发布后期用户可以改 spec（被 reject 挡在门外），
		// 回滚跟着用新值就等于没快照。
		if st.ActiveRuntime != nil {
			snap := *st.ActiveRuntime
			st.StableRuntime = &snap
		}
		if fingerprint != "" {
			st.ObservedSpecHash = fingerprint
		}

		// 12.7：promote 成功要清 lastFailedRevision / lastFailedFingerprint，
		// 那个版本已经成了 stable，再拿它比对没有意义（4.1 末段）。
		st.LastFailedRevision = ""
		st.LastFailedFingerprint = ""
		st.RetryCount = 0
		st.RebuildAttempts = nil

		// 4.2：首部署不经过 TrafficShift，ServiceReady 必须在 promote 这一轮写出来。
		upsertCondition(st, modelrolloutv1alpha1.ConditionServiceReady,
			modelrolloutv1alpha1.ConditionTrue, "", "本次发布已转正", cr.Generation, now)
	})
}

// serviceSelectorNow 读 Service 当前**实际**的 selector。
// Service 不存在（或读失败）时返回 nil：调用方用 maps.Equal(nil, target) 得到 false，
// 从而走「必须写新时间戳」的分支 —— 建 Service 本身就是一次写，这个结论是对的。
func (r *Reconciler) serviceSelectorNow(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) map[string]string {
	var svc corev1.Service
	err := r.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}, &svc)
	if err != nil {
		return nil
	}
	return svc.Spec.Selector
}

// switchSelector 把 Service selector 切到 release，并保证 status.serviceSelector 与
// status.selectorSwitchedAt 同轮写对（详细设计 4.3、12.7）。
//
// 关键点：只有「这次真的改了 selector」才把 selectorSwitchedAt 写成当前时刻。
// 已经指向目标时沿用持久化的时刻，否则每一轮都会把传播延迟的起点往后推，永远等不够；
// 反过来，如果这次是从 canary 切回 stable（回滚），却沿用上一次切到 canary 的时刻，
// 传播延迟会被判成早就等够了——那等于绕过 4.5 要求的那段等待。
func (r *Reconciler) switchSelector(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	release string,
) error {
	target := traffic.SelectorFor(cr.Name, release)

	// 「已经在目标上」必须基于 **Service 的现况**判断，不能基于 status。
	//
	// 踩过的坑：status 里记着目标 selector，但 Service 被外部改到了别的 release。
	// 这时如果按 status 判 already=true，ensureService 会把 Service 改回来（这是写操作），
	// 而我们又直接 return 不更新 selectorSwitchedAt —— 传播延迟仍按旧时间戳算，
	// AssertEndpoints 以为早就等够了，立刻执行 → EndpointSlice 还没收敛
	// → 判 PropagationTimeout → **把一次正常切流打成回滚**。
	//
	// 读不到 Service（还没建）时返回 nil，maps.Equal(nil, target) 为 false，
	// 于是走「必须写新时间戳」的分支 —— 这也是对的：建 Service 本身就是一次写。
	onTargetBefore := maps.Equal(r.serviceSelectorNow(ctx, cr), target) &&
		cr.Status.SelectorSwitchedAt != nil

	// 先保证 Service 存在（被删掉时恢复不了流量），它会顺带把 selector 校准到 release。
	if err := r.ensureService(ctx, cr, release); err != nil {
		return err
	}

	tm := r.trafficFor(cr)
	if _, err := tm.SwitchTo(ctx, cr, release); err != nil {
		if errors.Is(err, traffic.ErrServiceConflict) {
			_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonServiceConflict,
				"同名 Service 不归本 CR 管，拒绝接管")
			_, terr := r.transition(ctx, cr, modelrolloutv1alpha1.PhaseFailed,
				modelrolloutv1alpha1.ReasonServiceConflict)
			if terr != nil {
				return terr
			}
			return errServiceConflict
		}
		return err
	}

	if onTargetBefore {
		// 前后都在目标上，且已持久化过时间戳：本轮没有发生 Service 写入，
		// 沿用旧时刻，不要每轮把传播起点往后推。
		return nil
	}
	now := r.now()
	st := metav1.NewTime(now)
	if err := r.patchStatus(ctx, cr, func(status *modelrolloutv1alpha1.ModelRolloutStatus) {
		// 自愈/回滚改的 selector 也要同步写，否则下一轮会拿旧基准改回去（4.1 末段）。
		status.ServiceSelector = target
		status.SelectorSwitchedAt = &st
	}); err != nil {
		return err
	}
	// 3.3：真的切了 selector 才算进展。
	r.markProgress(ctx, cr, now)
	return nil
}

// ensureService 确认 Service 存在并把 selector 校准到 release（详细设计 4.2）。
//
// 同名对象 ownerReference 不是本 CR 时返回 errServiceConflict，并且已经置 Failed、发过 Event：
// 这种冲突重试一万次也一样，不能接管。
func (r *Reconciler) ensureService(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	release string,
) error {
	tm := r.trafficFor(cr)
	selector, err := tm.EnsureService(ctx, cr, release)
	if err != nil {
		if errors.Is(err, traffic.ErrServiceConflict) {
			_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonServiceConflict,
				"同名 Service 已存在且 ownerReference 不是本 CR，拒绝接管")
			_, terr := r.transition(ctx, cr, modelrolloutv1alpha1.PhaseFailed,
				modelrolloutv1alpha1.ReasonServiceConflict)
			if terr != nil {
				return terr
			}
			return errServiceConflict
		}
		return err
	}

	if !maps.Equal(cr.Status.ServiceSelector, selector) {
		if err := r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
			st.ServiceSelector = selector
		}); err != nil {
			return err
		}
	}
	return nil
}

// trafficFor 按 CR 复制一份 traffic.Manager（Namespace / Now 每个 CR 都要单独设）。
func (r *Reconciler) trafficFor(cr *modelrolloutv1alpha1.ModelRollout) *traffic.Manager {
	base := r.Traffic
	if base == nil {
		base = &traffic.Manager{Client: r.Client}
	}
	tm := *base
	tm.Namespace = cr.Namespace
	tm.Now = r.now
	return &tm
}

// probeRelease 探测某个 release 的 Pod 并把结论写进 gate（详细设计 5.2）。
//
// ProbeAll 的第二个返回值是「输入 state 的完整副本 + 本轮更新」，直接回写 status.probeState；
// 它不删已经不存在的位置，清理放在每轮末尾统一做（12.2）。
func (r *Reconciler) probeRelease(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	release string,
) error {
	pods := r.livePodsOfRelease(ctx, cr, release)
	if len(pods) == 0 || r.Prober == nil {
		return nil
	}

	result, err := r.Prober.ProbeAll(ctx, pods, cr.Spec, cr.Status.ProbeState)
	if err != nil {
		return fmt.Errorf("controller: 探测 release %s: %w", release, err)
	}

	if result.States != nil {
		states := result.States
		if err := r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
			st.ProbeState = states
		}); err != nil {
			return err
		}
	}

	byName := make(map[string]*corev1.Pod, len(pods))
	for _, p := range pods {
		byName[p.Name] = p
	}

	pm := r.podsFor(cr)
	gateChanged := false
	for _, res := range result.Results {
		p, ok := byName[res.PodName]
		if !ok {
			continue
		}
		status := corev1.ConditionFalse
		reason := res.Reason
		if res.Ready {
			status = corev1.ConditionTrue
			if reason == "" {
				reason = "Ready"
			}
		} else if reason == "" {
			reason = "NotReady"
		}
		// 5.2：写 gate 才能让探测结论传到 EndpointSlice。
		before := gatePassed(p)
		if err := pm.PatchPodCondition(ctx, p, status, reason); err != nil {
			return fmt.Errorf("controller: 写 %s 的 gate: %w", p.Name, err)
		}
		// 3.3：就绪状态真的变了才算进展。每轮无条件写 gate 不算。
		if gatePassed(p) != before {
			gateChanged = true
		}
	}
	if gateChanged {
		r.markProgress(ctx, cr, r.now())
	}
	return nil
}

// handlePodFailure 实现 5.4 的失败检测，判出来就交给状态机（首发 Failed、换版本 RollingBack）。
func (r *Reconciler) handlePodFailure(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) (bool, ReconcileResult, error) {
	phase := cr.Status.Phase
	if phase != modelrolloutv1alpha1.PhaseScaleOut && phase != modelrolloutv1alpha1.PhaseWarming {
		return false, ReconcileResult{}, nil
	}

	rev, _, err := r.activeRevisionOf(cr)
	if err != nil {
		return false, ReconcileResult{}, err
	}

	reason, message := r.detectPodFailure(ctx, cr, rev.Release)
	if reason == "" {
		return false, ReconcileResult{}, nil
	}

	_ = r.Events.EmitWarning(cr, reason, message)
	next, nerr := r.SM.Next(phase, PodFailureEvent{
		Reason:      reason,
		FirstDeploy: cr.Status.StableRevision == "",
	})
	if nerr != nil {
		return true, ReconcileResult{}, nerr
	}
	res, terr := r.transition(ctx, cr, next, reason)
	return true, res, terr
}

// detectPodFailure 按 5.4 的四类现象判 Pod 失败，返回 (reason, message)。判不出来返回空。
func (r *Reconciler) detectPodFailure(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	release string,
) (string, string) {
	pendingTimeout := time.Duration(secondsOrDefault(cr.Spec.PendingTimeoutSeconds,
		modelrolloutv1alpha1.DefaultPendingTimeoutSeconds)) * time.Second

	for _, p := range r.livePodsOfRelease(ctx, cr, release) {
		for i := range p.Status.ContainerStatuses {
			cs := &p.Status.ContainerStatuses[i]

			// 镜像拉不下来：waiting reason 为 ImagePullBackOff / ErrImagePull，且超过 pendingTimeout。
			if cs.State.Waiting != nil {
				switch cs.State.Waiting.Reason {
				case "ImagePullBackOff", "ErrImagePull":
					if r.now().Sub(p.CreationTimestamp.Time) > pendingTimeout {
						return modelrolloutv1alpha1.ReasonImagePullFailed, fmt.Sprintf(
							"容器 %s 镜像拉取失败（reason=%s，已持续 %s）",
							cs.Name, cs.State.Waiting.Reason, r.now().Sub(p.CreationTimestamp.Time))
					}
				}
			}

			last := cs.LastTerminationState.Terminated
			if last == nil {
				continue
			}
			// 容器内存超限：lastState.terminated.reason 为 OOMKilled。
			if last.Reason == "OOMKilled" {
				return modelrolloutv1alpha1.ReasonContainerOOM, fmt.Sprintf(
					"容器 %s 被 OOMKilled（restartCount=%d）", cs.Name, cs.RestartCount)
			}
			// 权重加载失败：非 0 退出且不是 OOMKilled。
			if last.ExitCode != 0 {
				return modelrolloutv1alpha1.ReasonWeightLoadFailed, fmt.Sprintf(
					"容器 %s 退出码 %d（restartCount=%d，modelMemoryBytes=%d）",
					cs.Name, last.ExitCode, cs.RestartCount, cr.Spec.ModelMemoryBytes)
			}
		}

		// CrashLoop：restartCount 在一个 notReadyTimeoutSeconds 窗口内涨了 3 次以上。
		if reason := r.detectCrashLoop(cr, p); reason != "" {
			return modelrolloutv1alpha1.ReasonCrashLoopBackOff, reason
		}
	}
	return "", ""
}

// detectCrashLoop 用 status.probeState 里的 restartSnapshot 算重启速率（5.4）。
//
// 没有快照就算不出速率，只能看到一个累计值，所以先记快照再判。
func (r *Reconciler) detectCrashLoop(
	cr *modelrolloutv1alpha1.ModelRollout,
	p *corev1.Pod,
) string {
	slot, ok := pod.SlotOf(p)
	if !ok {
		return ""
	}
	key := slot.String()
	now := r.now()

	var restarts int32
	for i := range p.Status.ContainerStatuses {
		restarts += p.Status.ContainerStatuses[i].RestartCount
	}

	st := cr.Status.ProbeState[key]
	snapshot := st.RestartSnapshot
	if snapshot == nil || snapshot.SeenAt == nil {
		return ""
	}

	window := time.Duration(secondsOrDefault(cr.Spec.NotReadyTimeoutSeconds,
		modelrolloutv1alpha1.DefaultNotReadyTimeoutSeconds)) * time.Second
	if now.Sub(snapshot.SeenAt.Time) > window {
		return ""
	}
	if restarts-snapshot.Count >= 3 {
		return fmt.Sprintf("位置 %s 在 %s 内重启了 %d 次（累计 %d）",
			key, window, restarts-snapshot.Count, restarts)
	}
	return ""
}

// hasTerminatingPods 判断这批 Pod 里有没有正在终止的（deletionTimestamp 非空）。
//
// 和 pendingExists 不是一回事：pendingExists 看的是 Pod 的 Phase 是 Pending（等调度），
// 这里看的是「已经被删、但还没从列表里消失」。回滚分支判定要的是后者 ——
// terminating 的 Pod 还占着显存，不能当成「已删」去重建。
func hasTerminatingPods(pods []*corev1.Pod) bool {
	for _, p := range pods {
		if p.DeletionTimestamp != nil {
			return true
		}
	}
	return false
}

// pendingExists 判断有没有 Pod 还在 Pending（5.1：Pending 超时要重算容量）。
func pendingExists(pods []*corev1.Pod) bool {
	for _, p := range pods {
		if p.Status.Phase == corev1.PodPending {
			return true
		}
	}
	return false
}

// recalcPending 实现 5.1 的「Pod 连续 Pending 超过 pendingTimeoutSeconds 就重算一次容量」。
//
// 触发条件落在 PodScheduled 的 Unschedulable 上（调度器不感知显存，只能看卡数）：
// 不判这个条件的话，暂停调度、镜像拉取失败、PVC 挂不上的 Pending 也会走重算，白跑一轮。
func (r *Reconciler) recalcPending(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	rev modelrolloutv1alpha1.ModelRevision,
) (bool, ReconcileResult, error) {
	timeout := time.Duration(secondsOrDefault(cr.Spec.PendingTimeoutSeconds,
		modelrolloutv1alpha1.DefaultPendingTimeoutSeconds)) * time.Second

	var pending int32
	for _, p := range r.livePodsOfRelease(ctx, cr, rev.Release) {
		if p.Status.Phase != corev1.PodPending {
			continue
		}
		cond := podScheduledUnschedulable(p)
		if cond == nil || r.now().Sub(cond.Time) <= timeout {
			continue
		}
		pending++
	}
	if pending == 0 {
		return false, ReconcileResult{}, nil
	}

	// 5.1 recalc：pendingCount 取 Pending 副本数，未绑定节点的本 CR Pod 由 Planner 之外的
	// 口径处理——这里直接把占用清单里的未绑定 Pod 排除（否则每个候选节点都会替它扣一次）。
	plan, _, err := r.planCapacity(ctx, cr, planRequest{
		mode:          capacity.ModeRecalc,
		targetRelease: rev.Release,
		pending:       pending,
	})
	if err != nil {
		return true, ReconcileResult{}, err
	}

	if plan.Sufficient {
		// 结论仍然够：不是显存问题，是调度或镜像问题（5.1）。
		// 9.1：pending_total 的唯一来源——卡在 Pending 但不是容量问题。
		r.observePending(modelrolloutv1alpha1.ReasonPendingTooLong)
		_ = r.setDegraded(ctx, cr, modelrolloutv1alpha1.ReasonPendingTooLong,
			fmt.Sprintf("%d 个副本 Pending 超过 %s，但容量仍然够，检查调度与镜像", pending, timeout))
		return false, ReconcileResult{}, nil
	}

	// 结论还不够：ScaleOut 已经是发布中途，不再走 capacityPolicy，直接按失败处理（5.1）。
	_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonCapacityInsufficient,
		fmt.Sprintf("Pending 重算后容量仍然不足（%d 个副本）", pending))
	_ = r.setCapacityCondition(ctx, cr, false,
		modelrolloutv1alpha1.ReasonCapacityInsufficient, "Pending 重算后容量仍然不足")
	next, nerr := r.SM.Next(modelrolloutv1alpha1.PhaseScaleOut, CapacityEvent{
		Sufficient:  false,
		FirstDeploy: cr.Status.StableRevision == "",
	})
	if nerr != nil {
		return true, ReconcileResult{}, nerr
	}
	res, terr := r.transition(ctx, cr, next, modelrolloutv1alpha1.ReasonCapacityInsufficient)
	return true, res, terr
}

// podScheduledUnschedulable 返回 PodScheduled=False 且 reason 为 Unschedulable 的迁移时刻。
func podScheduledUnschedulable(p *corev1.Pod) *metav1.Time {
	for i := range p.Status.Conditions {
		c := &p.Status.Conditions[i]
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason == "Unschedulable" {
			return &c.LastTransitionTime
		}
	}
	return nil
}

// shrinkRelease 按 6.2 的三桶顺序把某个 release 删到 want 个，返回实际删掉的数量。
//
// targets 只放这个 release 的 Pod：不先过滤的话 selector 指向的版本会落进桶三被优先删掉（6.2）。
func (r *Reconciler) shrinkRelease(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	release string,
	want int32,
) error {
	pods := r.podsOfRelease(ctx, cr, release)
	live := int32(0)
	for _, p := range pods {
		if p.DeletionTimestamp == nil {
			live++
		}
	}
	if live <= want {
		return nil
	}

	targets := make([]corev1.Pod, 0, len(pods))
	for _, p := range pods {
		targets = append(targets, *p)
	}
	deleted, err := r.podsFor(cr).DeleteByOrder(ctx, targets,
		cr.Status.StableRelease, r.selectorRelease(cr), live-want)
	if err != nil {
		return fmt.Errorf("controller: 缩容 release %s: %w", release, err)
	}
	// 3.3：真删掉了 Pod 才算进展。
	if len(deleted) > 0 {
		r.markProgress(ctx, cr, r.now())
	}
	return nil
}

// ensureStableReplicas 把 stable release 扩到 want 个（4.5、4.7 的副本补齐）。
//
// 容量不够只写 Degraded=ReplicaShortfall，不阻塞回滚：现场保住了，等人处理（4.7）。
func (r *Reconciler) ensureStableReplicas(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	rev modelrolloutv1alpha1.ModelRevision,
	tmpl corev1.PodTemplateSpec,
	want int32,
) error {
	existing := r.existingCount(ctx, cr, rev.Release)
	if existing >= want {
		return nil
	}
	plan, _, err := r.planCapacity(ctx, cr, planRequest{
		mode:          capacity.ModePreflight,
		targetRelease: rev.Release,
		pending:       want - existing,
	})
	if err != nil {
		return err
	}
	if !plan.Sufficient {
		// 4.7：canary 还占着显存时判不够是设计意图，先不补。
		return r.setDegraded(ctx, cr, modelrolloutv1alpha1.ReasonReplicaShortfall,
			fmt.Sprintf("副本补齐暂缓：还差 %d 字节，等 canary 让出显存", plan.ShortageBytes))
	}
	if err := r.ensureReplicas(ctx, cr, rev, tmpl, want, plan.Assignments); err != nil {
		return err
	}
	return nil
}

// settleInterruptWindow 在「selector 指向的 release 重新出现 gate 为 True 的 Pod，
// 且传播延迟已过」时把中断窗口结账（12.7）。
func (r *Reconciler) settleInterruptWindow(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
) error {
	startedAt := cr.Status.InterruptStartedAt
	if startedAt == nil {
		return nil
	}
	now := r.now()
	return r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
		if st.InterruptStartedAt == nil {
			return
		}
		st.InterruptWindowSeconds += int64(now.Sub(st.InterruptStartedAt.Time) / time.Second)
		st.InterruptStartedAt = nil
	})
}

// warmupComplete 判断每个位置是否都已发满 warmupCount 条（4.3）。
func warmupComplete(
	pods []*corev1.Pod,
	state map[string]modelrolloutv1alpha1.WarmupState,
	count int32,
) bool {
	if len(pods) == 0 {
		return false
	}
	if count <= 0 {
		// warmupCount=0 是文档明确支持的「跳过预热」（8.3：显式置空 warmupPrompts 时把 count 设 0）。
		// 此时不需要预热，只要每个位置都有 Pod 就算完成，不能去比对 PodUID——
		// Warm 在 count<=0 时不发请求，也就不会写 PodUID（那是 pod.Manager 的正确行为，不改它）。
		return allSlotsResolvable(pods)
	}
	for _, p := range pods {
		slot, ok := pod.SlotOf(p)
		if !ok {
			return false
		}
		st := state[slot.String()]
		if st.PodUID != string(p.UID) {
			// 位置换了新 Pod，计数从 0 重记（12.2）。
			return false
		}
		if st.Sent < count {
			return false
		}
	}
	return true
}

// allSlotsResolvable 判断每个 Pod 都能还原出逻辑位置（标签与命名没被改坏）。
func allSlotsResolvable(pods []*corev1.Pod) bool {
	for _, p := range pods {
		if _, ok := pod.SlotOf(p); !ok {
			return false
		}
	}
	return true
}

// warmupSentTotal 累计所有位置已经发出的预热条数（3.3 的「预热条数在增加」）。
func warmupSentTotal(state map[string]modelrolloutv1alpha1.WarmupState) int32 {
	var n int32
	for _, st := range state {
		n += st.Sent
	}
	return n
}

// warmupFailedPositions 数连续失败满 3 条的位置数（12.2）。
func warmupFailedPositions(
	pods []*corev1.Pod,
	state map[string]modelrolloutv1alpha1.WarmupState,
) int {
	bad := 0
	for _, p := range pods {
		slot, ok := pod.SlotOf(p)
		if !ok {
			continue
		}
		if state[slot.String()].FailStreak >= 3 {
			bad++
		}
	}
	return bad
}

// warmupFailureThreshold 是 12.2 的阈值：max(1, ceil(位置数/2))。
func warmupFailureThreshold(n int) int {
	if n <= 1 {
		return 1
	}
	return (n + 1) / 2
}

// rebuildStalePods 把超过 notReadyTimeoutSeconds 仍未就绪的位置按 stableTemplate 重建（4.1、4.5）。
//
// 重建前先排除「正在加载」：容器 Running、restartCount 未涨、没有 terminated 记录，
// 且本次启动距现在未超过 loadTimeoutSeconds。四条同时成立就继续等，只推进 lastProgressAt。
func (r *Reconciler) rebuildStalePods(
	ctx context.Context,
	cr *modelrolloutv1alpha1.ModelRollout,
	rev modelrolloutv1alpha1.ModelRevision,
	tmpl corev1.PodTemplateSpec,
	pods []*corev1.Pod,
) (bool, ReconcileResult, error) {
	notReadyTimeout := time.Duration(secondsOrDefault(cr.Spec.NotReadyTimeoutSeconds,
		modelrolloutv1alpha1.DefaultNotReadyTimeoutSeconds)) * time.Second
	loadTimeout := time.Duration(secondsOrDefault(cr.Spec.LoadTimeoutSeconds,
		modelrolloutv1alpha1.DefaultLoadTimeoutSeconds)) * time.Second
	maxAttempts := cr.Spec.MaxRebuildAttempts
	if maxAttempts <= 0 {
		maxAttempts = modelrolloutv1alpha1.DefaultMaxRebuildAttempts
	}

	pm := r.podsFor(cr)
	now := r.now()

	for _, p := range pods {
		if gatePassed(p) || p.DeletionTimestamp != nil {
			continue
		}
		if containerStillLoading(p, now, loadTimeout) {
			// 加载期不判僵死：32B 权重冷加载可能超过 300 秒（4.1 末段）。
			continue
		}
		if now.Sub(p.CreationTimestamp.Time) <= notReadyTimeout {
			continue
		}

		slot, ok := pod.SlotOf(p)
		if !ok {
			continue
		}
		key := slot.String()
		if cr.Status.RebuildAttempts[key] >= maxAttempts {
			// 4.1：达上限就停止重建，写 Degraded=RebuildExhausted，phase 保持不动。
			_ = r.setDegraded(ctx, cr, modelrolloutv1alpha1.ReasonRebuildExhausted,
				fmt.Sprintf("位置 %s 连续重建 %d 次仍未就绪，已停止重建", key, maxAttempts))
			_ = r.Events.EmitWarning(cr, modelrolloutv1alpha1.ReasonRebuildExhausted,
				fmt.Sprintf("位置 %s 重建次数用尽（%d 次），等用户改 retry 注解或换版本", key, maxAttempts))
			return false, ReconcileResult{}, nil
		}

		attempts := cr.Status.RebuildAttempts[key] + 1

		// **先写计数，再动手重建。**
		//
		// maxRebuildAttempts 是唯一的重建熔断。原来的顺序是「重建成功后才写计数」，
		// 一旦那次 status 写失败，下一轮读到的还是旧值 → 同一个位置被无限次删掉重建，
		// 而每次 Rebuild 还要等 waitPodGone（最多 30 秒），单 worker 直接被卡死。
		//
		// 先写后动的最坏情况是「消耗了一次计数但重建没成功」，比无限重建安全得多；
		// 重建失败时下面会把这一格退回去，不让用户白占熔断预算。
		if err := r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
			if st.RebuildAttempts == nil {
				st.RebuildAttempts = map[string]int32{}
			}
			st.RebuildAttempts[key] = attempts
		}); err != nil {
			return true, ReconcileResult{}, err
		}

		if err := pm.Rebuild(ctx, tmpl, rev, slot); err != nil {
			// 重建没成，把这一格退回去：失败的原因通常是暂时性的（对象还在终止中），
			// 不该记成这个位置的「连续重建」。
			_ = r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
				if st.RebuildAttempts != nil {
					st.RebuildAttempts[key] = attempts - 1
				}
			})
			return true, ReconcileResult{}, err
		}

		// 重建成功：换 Pod 之后这个位置的探测计数必须整体重置（5.2）。
		// 放在 Rebuild 之后写，避免重建失败时把还在跑的那个 Pod 的探测历史清掉。
		if err := r.patchStatus(ctx, cr, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
			delete(st.ProbeState, key)
			delete(st.WarmupSent, key)
		}); err != nil {
			return true, ReconcileResult{}, err
		}
		return true, ReconcileResult{Requeue: true, AfterSeconds: probeRetrySeconds}, nil
	}
	return false, ReconcileResult{}, nil
}
