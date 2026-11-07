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
	"time"

	"github.com/sjx/model-rollout/api/v1alpha1"
)

// TimeoutVerdict 是一次超时判定的结论（详细设计 3.3、6.1）。
// 只回要不要超时和 reason，不回目标阶段：目标阶段由 StateMachine 决定。
type TimeoutVerdict struct {
	TimedOut bool
	// Exempted 表示这一轮因为排队被豁免，调用方要推进 lastProgressAt 并把 reconcileSkips 加一。
	Exempted bool
	// Reason 是 Timeout、AnalysisFailed 这类写进 phaseReason 的值。
	Reason string
}

// Progress 是「这一轮有没有进展」的输入，由 Reconciler 汇总后传进来。
// 详细设计 3.3：「有进展」指 phase 变了、Pod 就绪状态变了、采到了新指标、
// 容器 Running 且本次启动未超过 loadTimeoutSeconds 且 restartCount 未涨、预热条数增加。
// Pod 反复重启不算进展。
type Progress struct {
	PhaseChanged      bool
	PodReadinessDelta bool
	NewSample         bool
	// StillLoading 为 true 表示有容器 Running、restartCount 未涨、本次启动未超 loadTimeoutSeconds。
	StillLoading   bool
	WarmupAdvanced bool
}

// Any 返回这一轮是否算有进展。
func (p Progress) Any() bool {
	return p.PhaseChanged || p.PodReadinessDelta || p.NewSample || p.StillLoading || p.WarmupAdvanced
}

// CheckTimeout 按详细设计 3.3 判定这一轮要不要超时。
//
// 判定顺序是死的：
//  1. 首次部署（stableRevision 为空且 phase 是 Preflight/ScaleOut/Warming）看 deployDeadlineSeconds；
//  2. Idle 和三个终态豁免；
//  3. 总超时 rolloutTimeoutSeconds；
//  4. 有进展就不判；
//  5. 无进展且超过 progressDeadlineSeconds 时，先看 now 减 lastReconcileAt 是否超过一半：
//     是且 reconcileSkips < 3，则豁免（推进 lastProgressAt、skips 加一），本轮不判超时；
//  6. 否则按阶段决定去向：回滚阶段/ScaleIn/Preflight/首部署直接 Failed；
//     Analysis 且 autoRollback 为 false 发 AnalysisFailed；其余转 RollingBack。
//
// lastReconcileAt 的读写时机固定：本轮开头读上一轮写下的值来判豁免，本轮结尾统一写当前时刻。
// 开头就写的话 now 减它恒为 0，豁免永远触发不了。
//
// TODO(coding): 实现上面六步。注意「进 Preflight 时把 lastProgressAt 设为 now」不在这个函数里，
// 由 StateMachine 迁移那一轮负责；这个函数只读。
func (r *Reconciler) CheckTimeout(_ *v1alpha1.ModelRollout, _ time.Time, _ Progress) (TimeoutVerdict, error) {
	return TimeoutVerdict{}, ErrNotImplemented
}
