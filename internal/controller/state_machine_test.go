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
	"errors"
	"testing"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)

// 状态机是详细设计 3.2 迁移表的唯一实现。这张表是 phase 的唯一写入口，
// 所以测试必须逐行覆盖，不能只测主干路径。
//
// 每条用例写成 {from, event} -> want，want 可以是：
//   - 目标阶段
//   - 原阶段（这一轮不动）
//   - ErrTransitionRejected（只发 Event，不改 phase）

func TestStateMachineTransitionTable(t *testing.T) {
	sm := StateMachine{}

	cases := []struct {
		name  string
		from  v1alpha1.Phase
		event Event
		want  v1alpha1.Phase
		// rejected 为 true 表示期望 ErrTransitionRejected。
		rejected bool
	}{
		// ---- Idle：入口分流（3.2 前七行）----
		{"Idle 首次创建 -> Preflight", v1alpha1.PhaseIdle,
			FirstDeployEvent{}, v1alpha1.PhasePreflight, false},
		{"Idle 版本或模板变了 -> Preflight", v1alpha1.PhaseIdle,
			SpecChangedEvent{}, v1alpha1.PhasePreflight, false},
		{"Idle 改回 stable -> 人工回滚", v1alpha1.PhaseIdle,
			RevertedToStableEvent{}, v1alpha1.PhaseRollingBack, false},
		{"Idle 只改 replicas 且已有 stable -> 不动", v1alpha1.PhaseIdle,
			ReplicasChangedEvent{HasStable: true}, v1alpha1.PhaseIdle, false},
		{"Idle 只改 replicas 且无 stable -> Preflight", v1alpha1.PhaseIdle,
			ReplicasChangedEvent{HasStable: false}, v1alpha1.PhasePreflight, false},
		{"Idle retry 变且指纹不等于 stable -> Preflight", v1alpha1.PhaseIdle,
			RetryChangedEvent{FingerprintIsStable: false}, v1alpha1.PhasePreflight, false},
		{"Idle retry 变且指纹等于 stable -> 不动", v1alpha1.PhaseIdle,
			RetryChangedEvent{FingerprintIsStable: true}, v1alpha1.PhaseIdle, false},
		{"Idle 命中失败指纹 -> 不动", v1alpha1.PhaseIdle,
			FingerprintBlockedEvent{}, v1alpha1.PhaseIdle, false},
		{"Idle 稳态重建达上限 -> 不动", v1alpha1.PhaseIdle,
			RebuildExhaustedEvent{}, v1alpha1.PhaseIdle, false},

		// ---- Preflight ----
		{"Preflight 容量够且首部署 -> ScaleOut", v1alpha1.PhasePreflight,
			CapacityEvent{Sufficient: true, FirstDeploy: true}, v1alpha1.PhaseScaleOut, false},
		{"Preflight 容量够且已有 stable -> ScaleOut", v1alpha1.PhasePreflight,
			CapacityEvent{Sufficient: true, FirstDeploy: false}, v1alpha1.PhaseScaleOut, false},
		{"Preflight 不够且首部署 -> Failed", v1alpha1.PhasePreflight,
			CapacityEvent{Sufficient: false, FirstDeploy: true}, v1alpha1.PhaseFailed, false},
		{"Preflight 不够且策略 scale-in-first -> ScaleIn", v1alpha1.PhasePreflight,
			CapacityEvent{Sufficient: false, FirstDeploy: false, ScaleInFirst: true}, v1alpha1.PhaseScaleIn, false},
		{"Preflight 不够且策略 fail -> Failed", v1alpha1.PhasePreflight,
			CapacityEvent{Sufficient: false, FirstDeploy: false, ScaleInFirst: false}, v1alpha1.PhaseFailed, false},
		{"Preflight 首部署中改 spec -> Idle", v1alpha1.PhasePreflight,
			SpecChangedEvent{FirstDeploy: true}, v1alpha1.PhaseIdle, false},
		{"Preflight abort -> Idle", v1alpha1.PhasePreflight,
			SpecConflictEvent{Policy: v1alpha1.ConflictPolicyAbort}, v1alpha1.PhaseIdle, false},

		// ---- ScaleIn ----
		{"ScaleIn 旧副本归零 -> ScaleOut", v1alpha1.PhaseScaleIn,
			ScaleInDoneEvent{}, v1alpha1.PhaseScaleOut, false},
		{"ScaleIn spec 变更 -> Idle", v1alpha1.PhaseScaleIn,
			SpecChangedEvent{}, v1alpha1.PhaseIdle, false},

		// ---- ScaleOut ----
		{"ScaleOut 首部署全就绪 -> Warming", v1alpha1.PhaseScaleOut,
			AllReadyEvent{FirstDeploy: true}, v1alpha1.PhaseWarming, false},
		{"ScaleOut 换版本全就绪 -> Warming", v1alpha1.PhaseScaleOut,
			AllReadyEvent{FirstDeploy: false}, v1alpha1.PhaseWarming, false},
		{"ScaleOut 首部署就绪超时 -> Failed", v1alpha1.PhaseScaleOut,
			ReadinessTimeoutEvent{FirstDeploy: true}, v1alpha1.PhaseFailed, false},
		{"ScaleOut 换版本就绪超时 -> RollingBack", v1alpha1.PhaseScaleOut,
			ReadinessTimeoutEvent{FirstDeploy: false}, v1alpha1.PhaseRollingBack, false},
		{"ScaleOut 首部署 Pod 失败 -> Failed", v1alpha1.PhaseScaleOut,
			PodFailureEvent{Reason: v1alpha1.ReasonCrashLoopBackOff, FirstDeploy: true}, v1alpha1.PhaseFailed, false},
		{"ScaleOut 换版本 Pod 失败 -> RollingBack", v1alpha1.PhaseScaleOut,
			PodFailureEvent{Reason: v1alpha1.ReasonCrashLoopBackOff, FirstDeploy: false}, v1alpha1.PhaseRollingBack, false},

		// ---- Warming ----
		{"Warming 首部署预热完成 -> Promoted", v1alpha1.PhaseWarming,
			WarmupDoneEvent{FirstDeploy: true}, v1alpha1.PhasePromoted, false},
		{"Warming 换版本预热完成 -> TrafficShift", v1alpha1.PhaseWarming,
			WarmupDoneEvent{FirstDeploy: false}, v1alpha1.PhaseTrafficShift, false},
		{"Warming 首部署预热失败 -> Failed", v1alpha1.PhaseWarming,
			WarmupFailedEvent{FirstDeploy: true}, v1alpha1.PhaseFailed, false},
		{"Warming 换版本预热失败 -> RollingBack", v1alpha1.PhaseWarming,
			WarmupFailedEvent{FirstDeploy: false}, v1alpha1.PhaseRollingBack, false},
		{"Warming 换版本超时 -> RollingBack", v1alpha1.PhaseWarming,
			ReadinessTimeoutEvent{FirstDeploy: false}, v1alpha1.PhaseRollingBack, false},

		// ---- TrafficShift ----
		{"TrafficShift 传播完成 -> Analysis", v1alpha1.PhaseTrafficShift,
			PropagationDoneEvent{}, v1alpha1.PhaseAnalysis, false},
		{"TrafficShift 断言不通过 -> RollingBack", v1alpha1.PhaseTrafficShift,
			PropagationFailedEvent{}, v1alpha1.PhaseRollingBack, false},
		{"TrafficShift 用户改回 stable -> RollingBack", v1alpha1.PhaseTrafficShift,
			UserRevertedEvent{}, v1alpha1.PhaseRollingBack, false},

		// ---- Analysis ----
		{"Analysis 通过 -> Promoted", v1alpha1.PhaseAnalysis,
			AnalysisPassedEvent{}, v1alpha1.PhasePromoted, false},
		{"Analysis 失败且自动回滚 -> RollingBack", v1alpha1.PhaseAnalysis,
			AnalysisFailedEvent{AutoRollback: true}, v1alpha1.PhaseRollingBack, false},
		{"Analysis 失败且关自动回滚 -> Failed", v1alpha1.PhaseAnalysis,
			AnalysisFailedEvent{AutoRollback: false}, v1alpha1.PhaseFailed, false},
		{"Analysis 用户改回 stable -> RollingBack", v1alpha1.PhaseAnalysis,
			UserRevertedEvent{}, v1alpha1.PhaseRollingBack, false},

		// ---- RollingBack（4.5 三支）----
		{"RollingBack 旧版本可直接用 -> RolledBack", v1alpha1.PhaseRollingBack,
			RollbackOldReadyEvent{}, v1alpha1.PhaseRolledBack, false},
		{"RollingBack 旧版本已被缩掉 -> Rebuilding", v1alpha1.PhaseRollingBack,
			RollbackOldGoneEvent{}, v1alpha1.PhaseRebuilding, false},
		{"RollingBack 旧 Pod 未就绪 -> 不动", v1alpha1.PhaseRollingBack,
			RollbackWaitingEvent{}, v1alpha1.PhaseRollingBack, false},
		{"RollingBack spec 变更 -> 拒绝", v1alpha1.PhaseRollingBack,
			SpecChangedEvent{}, "", true},

		// ---- Rebuilding ----
		{"Rebuilding 重建并探测通过 -> RolledBack", v1alpha1.PhaseRebuilding,
			RebuildDoneEvent{}, v1alpha1.PhaseRolledBack, false},
		{"Rebuilding spec 变更 -> 拒绝", v1alpha1.PhaseRebuilding,
			SpecChangedEvent{}, "", true},
		{"Rebuilding 容量不够 -> Failed", v1alpha1.PhaseRebuilding,
			CapacityEvent{Sufficient: false, FirstDeploy: false}, v1alpha1.PhaseFailed, false},

		// ---- 终态出口 ----
		{"Promoted 写完历史 -> Idle", v1alpha1.PhasePromoted,
			HistoryWrittenEvent{}, v1alpha1.PhaseIdle, false},
		{"RolledBack 写完历史 -> Idle", v1alpha1.PhaseRolledBack,
			HistoryWrittenEvent{}, v1alpha1.PhaseIdle, false},
		{"Failed spec 变更 -> Idle", v1alpha1.PhaseFailed,
			SpecChangedEvent{}, v1alpha1.PhaseIdle, false},
		{"Failed retry 变更 -> Idle", v1alpha1.PhaseFailed,
			RetryChangedEvent{FingerprintIsStable: false}, v1alpha1.PhaseIdle, false},
		{"Failed 节点快照变化 -> Idle", v1alpha1.PhaseFailed,
			NodeSnapshotChangedEvent{}, v1alpha1.PhaseIdle, false},
		{"Failed 已切流且旧 release 被缩掉 -> Rebuilding", v1alpha1.PhaseFailed,
			FailedRecoverEvent{SwitchedOver: true}, v1alpha1.PhaseRebuilding, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := sm.Next(tc.from, tc.event)

			if tc.rejected {
				if !errors.Is(err, ErrTransitionRejected) {
					t.Fatalf("Next(%s, %s) error = %v, want ErrTransitionRejected", tc.from, tc.event.Kind(), err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Next(%s, %s) unexpected error: %v", tc.from, tc.event.Kind(), err)
			}
			if got != tc.want {
				t.Fatalf("Next(%s, %s) = %s, want %s", tc.from, tc.event.Kind(), got, tc.want)
			}
		})
	}
}

// 超时的出口不能一视同仁（详细设计 3.3）：
//   - 回滚中的两阶段、ScaleIn、Preflight、首部署：直接 Failed（没有退路）
//   - Analysis 且关掉自动回滚：Failed，reason 写 AnalysisFailed
//   - 其余：转 RollingBack
func TestStateMachineTimeoutExits(t *testing.T) {
	sm := StateMachine{}

	cases := []struct {
		from  v1alpha1.Phase
		first bool
		want  v1alpha1.Phase
	}{
		{v1alpha1.PhasePreflight, true, v1alpha1.PhaseFailed},
		{v1alpha1.PhaseScaleIn, false, v1alpha1.PhaseFailed},
		{v1alpha1.PhaseRollingBack, false, v1alpha1.PhaseFailed},
		{v1alpha1.PhaseRebuilding, false, v1alpha1.PhaseFailed},
		{v1alpha1.PhaseScaleOut, true, v1alpha1.PhaseFailed},
		{v1alpha1.PhaseWarming, true, v1alpha1.PhaseFailed},
		{v1alpha1.PhaseScaleOut, false, v1alpha1.PhaseRollingBack},
		{v1alpha1.PhaseWarming, false, v1alpha1.PhaseRollingBack},
		{v1alpha1.PhaseTrafficShift, false, v1alpha1.PhaseRollingBack},
		// Analysis 不放在这个表里：它的去向取决于 autoRollback（3.3 的 G1 分支），
		// 下面单独测两种取值。
	}

	for _, tc := range cases {
		name := string(tc.from)
		if tc.first {
			name += "/首部署"
		}
		t.Run(name, func(t *testing.T) {
			got, err := sm.Next(tc.from, TimeoutEvent{Reason: v1alpha1.ReasonTimeout, FirstDeploy: tc.first})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("timeout from %s (firstDeploy=%v) = %s, want %s", tc.from, tc.first, got, tc.want)
			}
		})
	}

	// Analysis 且关掉自动回滚时超时走 Failed（3.3 的 G1 分支）。
	got, err := sm.Next(v1alpha1.PhaseAnalysis,
		TimeoutEvent{Reason: v1alpha1.ReasonAnalysisFailed, AutoRollback: false})
	if err != nil {
		t.Fatal(err)
	}
	if got != v1alpha1.PhaseFailed {
		t.Fatalf("analysis timeout with autoRollback=false = %s, want Failed", got)
	}

	// 同样在 Analysis，开着自动回滚就转回滚。
	got, err = sm.Next(v1alpha1.PhaseAnalysis,
		TimeoutEvent{Reason: v1alpha1.ReasonTimeout, AutoRollback: true})
	if err != nil {
		t.Fatal(err)
	}
	if got != v1alpha1.PhaseRollingBack {
		t.Fatalf("analysis timeout with autoRollback=true = %s, want RollingBack", got)
	}
}

// 终态和 Idle 不做超时判定，收到超时事件应该原地不动（3.3 说它们豁免）。
func TestStateMachineTimeoutIsNoopForExemptPhases(t *testing.T) {
	sm := StateMachine{}
	for _, p := range []v1alpha1.Phase{
		v1alpha1.PhaseIdle, v1alpha1.PhasePromoted, v1alpha1.PhaseRolledBack,
	} {
		got, err := sm.Next(p, TimeoutEvent{Reason: v1alpha1.ReasonTimeout})
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", p, err)
		}
		if got != p {
			t.Fatalf("%s: timeout must be a no-op, got %s", p, got)
		}
	}
}

// 未知事件不能静默吞掉，返回错误让调用方发现表漏了分支。
func TestStateMachineUnknownEventIsError(t *testing.T) {
	sm := StateMachine{}
	if _, err := sm.Next(v1alpha1.PhaseIdle, unknownEvent{}); err == nil {
		t.Fatal("unknown event must return an error")
	}
}

type unknownEvent struct{}

func (unknownEvent) Kind() string { return "Unknown" }
