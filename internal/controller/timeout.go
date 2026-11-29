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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)



// TimeoutVerdict 是一次超时判定的结论（详细设计 3.3、6.1）。
//
// 只回要不要超时、是不是被豁免、以及 reason。**不回目标阶段**：
// 目标阶段由 StateMachine 收到 TimeoutEvent 后决定，保证 phase 的产出只有一个出口。
type TimeoutVerdict struct {
	TimedOut bool
	// Exempted 表示这一轮因为排队被豁免。调用方要推进 lastProgressAt 并把 reconcileSkips 加一。
	Exempted bool
	// Reason 是写进 phaseReason 的值：Timeout、ReadinessTimeout、AnalysisFailed。
	Reason string
}

// Progress 是「这一轮有没有进展」的输入，由 Reconciler 汇总后传进来。
//
// 详细设计 3.3 对「有进展」的定义：phase 变了、Pod 就绪状态变了、采到了新指标、
// 容器 Running 且本次启动未超过 loadTimeoutSeconds 且 restartCount 未涨、预热条数在增加。
// **Pod 反复重启不算进展**。
type Progress struct {
	PhaseChanged      bool
	PodReadinessDelta bool
	NewSample         bool
	// StillLoading 表示有容器 Running、restartCount 未涨、本次启动未超 loadTimeoutSeconds。
	// 这条是给加载期准备的：控制器读不到容器用量，只能按启动时长和 restartCount 判断，
	// 否则 32B 权重冷加载超过 300 秒会被判成卡住。
	StillLoading   bool
	WarmupAdvanced bool
}

// Any 返回这一轮是否算有进展。
func (p Progress) Any() bool {
	return p.PhaseChanged || p.PodReadinessDelta || p.NewSample || p.StillLoading || p.WarmupAdvanced
}

// progressNow 汇总这一轮能**即时算出**的「有进展」信号（详细设计 3.3）。
//
// 目前只有加载窗口这一条能即时算：其余信号（就绪状态变化、采到新指标、预热条数增加、
// 建/删 Pod、切 selector）在真正发生的那一轮由 markProgress 直接推进 lastProgressAt，
// 不需要每轮重新推导，控制器重启后也从 status.lastProgressAt 继续算。
//
// 不在这里扫 Pod 会怎样：换版本发布时新 Pod 冷加载 32B 权重，只有 Running 没有 Ready，
// 默认 progressDeadlineSeconds=600 会被判成卡住，每次发布都在 600 秒被误判超时回滚。
func (r *Reconciler) progressNow(
	ctx context.Context,
	cr *v1alpha1.ModelRollout,
	now time.Time,
) Progress {
	return Progress{StillLoading: r.anyPodStillLoading(ctx, cr, now)}
}

// isInFlightPhase 返回该阶段是否属于 4.1 第二步说的「进行中的阶段」：
// Preflight 到 Analysis（含 TrafficShift），不含 Idle、终态、回滚两阶段与 ScaleIn。
//
// ScaleIn 单独排除：3.2 跨阶段表明确 abort 规则「phase 不是 ScaleIn」，
// ScaleIn 的 spec 变更走 G9（停止缩容、把 stable 补回 replicas、回 Idle），不删 canary。
func isInFlightPhase(p v1alpha1.Phase) bool {
	switch p {
	case v1alpha1.PhasePreflight, v1alpha1.PhaseScaleOut, v1alpha1.PhaseWarming,
		v1alpha1.PhaseTrafficShift, v1alpha1.PhaseAnalysis:
		return true
	default:
		return false
	}
}

// 排队豁免的次数上限（详细设计 3.3）。达到之后不再豁免，正常判超时。
const maxReconcileSkips = 3

// CheckTimeout 按详细设计 3.3 判定这一轮要不要超时。
//
// 判定顺序是死的，不能换：
//  1. 首次部署（stableRevision 为空且 phase 是 Preflight/ScaleOut/Warming）看 deployDeadlineSeconds；
//  2. Idle 和三个终态豁免；
//  3. 总超时 rolloutTimeoutSeconds；
//  4. 有进展就不判；
//  5. 无进展且超过 progressDeadlineSeconds 时，先看 now 减 lastReconcileAt 是否超过一半：
//     是且 reconcileSkips < 3，则豁免（调用方推进 lastProgressAt、skips 加一），本轮不判超时；
//  6. 否则按阶段决定 reason：回滚阶段/ScaleIn/Preflight/首部署用 Timeout；
//     Analysis 且 autoRollback 为 false 用 AnalysisFailed；其余用 Timeout。
//
// now 必须由调用方从 clock 取（这个函数不调 time.Now），否则 envtest 里
// 一条「阶段超时」用例要真等 600 秒。
//
// 这个函数**不写 status**：它只回结论，写 lastProgressAt / reconcileSkips 的副作用
// 由 Reconciler 在这一轮末尾统一做——读写时机必须固定，见详细设计 3.3。
func (r *Reconciler) CheckTimeout(cr *v1alpha1.ModelRollout, now time.Time, progress Progress) (TimeoutVerdict, error) {
	spec := cr.Spec
	status := cr.Status

	// 兜住空值（详细设计 3.3 末段）：phaseStartedAt 为空取 lastReconcileAt。
	// 不兜的话，一个空字段会被当成「时间到了」，把正常发布推进 Failed。
	phaseStartedAt := firstMetaTime(status.PhaseStartedAt, status.LastReconcileAt)
	lastProgressAt := firstMetaTime(status.LastProgressAt, phaseStartedAt)

	// ---- 1. 首次部署：用 deployDeadlineSeconds 单独计时 ----
	// 首部署没有旧版本可退，混用 progressDeadline 会被 Pod 事件反复重置，
	// 卡死时反而判不出来（详细设计 3.3 首段）。
	firstDeploy := status.StableRevision == "" && isFirstDeployPhase(status.Phase)
	if firstDeploy {
		deployDeadline := secondsOrDefault(spec.DeployDeadlineSeconds, v1alpha1.DefaultDeployDeadlineSeconds)
		// 起点是进 Preflight 的时刻；为空时退回阶段起点。
		startedAt := firstMetaTime(status.RolloutStartedAt, phaseStartedAt)
		if startedAt != nil && now.Sub(startedAt.Time) > time.Duration(deployDeadline)*time.Second {
			return TimeoutVerdict{TimedOut: true, Reason: v1alpha1.ReasonReadinessTimeout}, nil
		}
		// 首部署阶段不参与后面的 progressDeadline 判定。
		return TimeoutVerdict{}, nil
	}

	// ---- 2. Idle 和三个终态豁免 ----
	if status.Phase == v1alpha1.PhaseIdle || status.Phase.IsTerminal() {
		return TimeoutVerdict{}, nil
	}

	// ---- 3. 总超时 ----
	rolloutTimeout := secondsOrDefault(spec.RolloutTimeoutSeconds, v1alpha1.DefaultRolloutTimeoutSeconds)
	if status.RolloutStartedAt != nil &&
		now.Sub(status.RolloutStartedAt.Time) > time.Duration(rolloutTimeout)*time.Second {
		return TimeoutVerdict{TimedOut: true, Reason: v1alpha1.ReasonTimeout}, nil
	}

	// ---- 4. 有进展就不判 ----
	if progress.Any() {
		return TimeoutVerdict{}, nil
	}

	progressDeadline := secondsOrDefault(spec.ProgressDeadlineSeconds, v1alpha1.DefaultProgressDeadlineSeconds)
	if lastProgressAt == nil || now.Sub(lastProgressAt.Time) <= time.Duration(progressDeadline)*time.Second {
		return TimeoutVerdict{}, nil
	}

	// ---- 5. 排队豁免 ----
	// 单 worker 串行处理，多个对象同时等探测时，一个对象可能几分钟没被调度到，
	// 醒来时 now-lastProgressAt 已经超了，但它其实什么都没做错，只是排队。
	//
	// 前提是真的被处理过：lastReconcileAt 为空说明这一轮是第一次处理，不存在排队，
	// 不能豁免。用 phaseStartedAt 兜底的话，markProgress 清零 reconcileSkips 之后
	// 一个从未落过 lastReconcileAt 的现场会被反复豁免，超时永远判不出来。
	if status.LastReconcileAt != nil &&
		now.Sub(status.LastReconcileAt.Time) > time.Duration(progressDeadline)*time.Second/2 &&
		status.ReconcileSkips < maxReconcileSkips {
		return TimeoutVerdict{Exempted: true}, nil
	}

	// ---- 6. 按阶段决定 reason ----
	reason := v1alpha1.ReasonTimeout
	// Analysis 且关掉自动回滚：置 Failed 并发 AnalysisFailed，不自动回滚、保留现场。
	if status.Phase == v1alpha1.PhaseAnalysis && !spec.AutoRollback {
		reason = v1alpha1.ReasonAnalysisFailed
	}
	return TimeoutVerdict{TimedOut: true, Reason: reason}, nil
}

// isFirstDeployPhase 返回该阶段是否属于「首次部署」的三个阶段。
// 只有它们用 deployDeadlineSeconds 计时，其它阶段用 progressDeadlineSeconds。
func isFirstDeployPhase(p v1alpha1.Phase) bool {
	switch p {
	case v1alpha1.PhasePreflight, v1alpha1.PhaseScaleOut, v1alpha1.PhaseWarming:
		return true
	default:
		return false
	}
}

// firstMetaTime 返回第一个非 nil 的 metav1.Time。
// 这些字段可能被外部 PATCH 覆盖成空，读之前必须兜住（详细设计 3.3 末段）。
func firstMetaTime(times ...*metav1.Time) *metav1.Time {
	for _, t := range times {
		if t != nil {
			return t
		}
	}
	return nil
}

// secondsOrDefault 在值为 0 时取默认值。
// CRD schema 已经填了默认值，这里兜的是「status 被外部 PATCH 覆盖」和单测直接构造的零值。
func secondsOrDefault(v, def int32) int32 {
	if v <= 0 {
		return def
	}
	return v
}
