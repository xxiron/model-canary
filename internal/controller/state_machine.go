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
	"fmt"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)

// ErrTransitionRejected 表示迁移表拒绝这次迁移。调用方按「只发 Event 不改 phase」处理
// （典型是回滚两阶段收到 spec 变更，详细设计 3.2、4.5）。
var ErrTransitionRejected = errors.New("state machine: transition rejected")

// ErrUnknownEvent 表示事件类型没有进迁移表。返回错误而不是静默原地不动，
// 这样漏掉一条分支能在测试里立刻发现。
var ErrUnknownEvent = errors.New("state machine: unknown event")

// StateMachine 是阶段迁移唯一入口。
type StateMachine struct{}

// Next 返回 from 阶段收到 event 后的目标阶段（详细设计 3.2）。
//
// 返回值语义：
//   - 目标阶段（可能等于 from）：正常的迁移结论；
//   - ErrTransitionRejected：这次迁移被明确拒绝，调用方只发 Event；
//   - ErrUnknownEvent：事件没进表，属于实现漏了分支。
//
// 这个函数必须是纯的：没有副作用、不读集群、不读时间。
// 超时判定在 Reconciler.checkTimeout（它要写 lastProgressAt，表达不成纯函数），
// 判定结果以 TimeoutEvent 的形式回到这里，phase 的产出仍然只有这一个出口。
//
//nolint:gocyclo // 12 个阶段 × 十几种事件的迁移表，拆成子函数会让「这张表长什么样」更难看清。
func (StateMachine) Next(from v1alpha1.Phase, event Event) (v1alpha1.Phase, error) {
	switch ev := event.(type) {

	// ---- 超时出口（详细设计 3.3）----
	case TimeoutEvent:
		return nextOnTimeout(from, ev)

	// ---- 容量结论（Preflight，详细设计 3.2）----
	case CapacityEvent:
		return nextOnCapacity(from, ev)

	// ---- spec 变更：分支最多的一条，按阶段和上下文分流 ----
	case SpecChangedEvent:
		return nextOnSpecChanged(from, ev)

	case SpecConflictEvent:
		return nextOnSpecConflict(from, ev)

	case RetryChangedEvent:
		return nextOnRetryChanged(from, ev)

	case FirstDeployEvent:
		if from == v1alpha1.PhaseIdle {
			return v1alpha1.PhasePreflight, nil
		}
		return from, nil

	case RevertedToStableEvent:
		// 人工回滚只从 Idle 进入（详细设计 4.6）。
		if from == v1alpha1.PhaseIdle {
			return v1alpha1.PhaseRollingBack, nil
		}
		return from, nil

	case ReplicasChangedEvent:
		if from != v1alpha1.PhaseIdle {
			return from, nil
		}
		if ev.HasStable {
			// 已有 stable：走 4.8 扩缩容，不换阶段。
			return v1alpha1.PhaseIdle, nil
		}
		// 首部署没成功过，按新 spec 重发。
		return v1alpha1.PhasePreflight, nil

	case FingerprintBlockedEvent, RebuildExhaustedEvent:
		// 都停在当前阶段，只写 condition / 发 Event（详细设计 4.1）。
		return from, nil

	case ScaleInDoneEvent:
		if from == v1alpha1.PhaseScaleIn {
			return v1alpha1.PhaseScaleOut, nil
		}
		return from, nil

	case AllReadyEvent:
		if from == v1alpha1.PhaseScaleOut {
			// 首部署和换版本都进 Warming（只是后面那一跳不同）。
			return v1alpha1.PhaseWarming, nil
		}
		return from, nil

	case ReadinessTimeoutEvent:
		return nextOnFailureExit(from, ev.FirstDeploy)

	case PodFailureEvent:
		return nextOnFailureExit(from, ev.FirstDeploy)

	case WarmupDoneEvent:
		if from != v1alpha1.PhaseWarming {
			return from, nil
		}
		if ev.FirstDeploy {
			// 首次部署跳过 TrafficShift 和 Analysis（详细设计 4.2）。
			return v1alpha1.PhasePromoted, nil
		}
		return v1alpha1.PhaseTrafficShift, nil

	case WarmupFailedEvent:
		return nextOnFailureExit(from, ev.FirstDeploy)

	case PropagationDoneEvent:
		if from == v1alpha1.PhaseTrafficShift {
			return v1alpha1.PhaseAnalysis, nil
		}
		return from, nil

	case PropagationFailedEvent:
		if from == v1alpha1.PhaseTrafficShift {
			return v1alpha1.PhaseRollingBack, nil
		}
		return from, nil

	case UserRevertedEvent:
		// 只有切流中或观察期才可能「用户改了 revision」触发回滚；
		// 之前阶段是 abort（SpecChangedEvent），之后是回滚中，都不走这条。
		if from == v1alpha1.PhaseTrafficShift || from == v1alpha1.PhaseAnalysis {
			return v1alpha1.PhaseRollingBack, nil
		}
		return from, nil

	case AnalysisPassedEvent:
		if from == v1alpha1.PhaseAnalysis {
			return v1alpha1.PhasePromoted, nil
		}
		return from, nil

	case AnalysisFailedEvent:
		if from != v1alpha1.PhaseAnalysis {
			return from, nil
		}
		if ev.AutoRollback {
			return v1alpha1.PhaseRollingBack, nil
		}
		return v1alpha1.PhaseFailed, nil

	case RollbackOldReadyEvent:
		if from == v1alpha1.PhaseRollingBack {
			return v1alpha1.PhaseRolledBack, nil
		}
		return from, nil

	case RollbackOldGoneEvent:
		if from == v1alpha1.PhaseRollingBack {
			return v1alpha1.PhaseRebuilding, nil
		}
		return from, nil

	case RollbackWaitingEvent:
		// 旧 Pod 在跑但没 ready：不动 selector，等它就绪（4.5 第二支）。
		return from, nil

	case RebuildDoneEvent:
		if from == v1alpha1.PhaseRebuilding {
			return v1alpha1.PhaseRolledBack, nil
		}
		return from, nil

	case HistoryWrittenEvent:
		if from == v1alpha1.PhasePromoted || from == v1alpha1.PhaseRolledBack {
			return v1alpha1.PhaseIdle, nil
		}
		return from, nil

	case NodeSnapshotChangedEvent:
		if from == v1alpha1.PhaseFailed {
			return v1alpha1.PhaseIdle, nil
		}
		return from, nil

	case FailedRecoverEvent:
		// Failed 的恢复路径：已切流且旧 release 被缩掉，按 stableTemplate 重建（详细设计 4.7）。
		if from == v1alpha1.PhaseFailed && ev.SwitchedOver {
			return v1alpha1.PhaseRebuilding, nil
		}
		return from, nil

	case PhaseEvent:
		// 阶段内部自己推进的阶段交由调用方校验，这里原样返回。
		if ev.To == "" {
			return from, nil
		}
		return ev.To, nil

	default:
		return "", fmt.Errorf("%w: %s", ErrUnknownEvent, event.Kind())
	}
}

// nextOnTimeout 实现详细设计 3.3 的六个出口。
//
// 顺序不能换：先看要不要豁免，再看回滚/ScaleIn/Preflight/首部署这些「没有退路」的，
// 最后才落到「转回滚」。
func nextOnTimeout(from v1alpha1.Phase, ev TimeoutEvent) (v1alpha1.Phase, error) {
	// Idle 和三个终态豁免超时判定，收到事件也原地不动。
	if from == v1alpha1.PhaseIdle || from.IsTerminal() {
		return from, nil
	}

	// Analysis 且关掉自动回滚：置 Failed，reason 由调用方写 AnalysisFailed。
	if from == v1alpha1.PhaseAnalysis && !ev.AutoRollback {
		return v1alpha1.PhaseFailed, nil
	}

	// 回滚两阶段、ScaleIn、Preflight、首部署：没有干净的退路，直接 Failed。
	if from.IsRollback() || from == v1alpha1.PhaseScaleIn || from == v1alpha1.PhasePreflight {
		return v1alpha1.PhaseFailed, nil
	}
	if ev.FirstDeploy {
		// 首部署没有旧版本可退（3.2 跨阶段表）。
		return v1alpha1.PhaseFailed, nil
	}

	// 其余：转回滚，坏版本不接流量。
	return v1alpha1.PhaseRollingBack, nil
}

// nextOnCapacity 处理 Preflight 的容量结论（详细设计 3.2）。
func nextOnCapacity(from v1alpha1.Phase, ev CapacityEvent) (v1alpha1.Phase, error) {
	// 容量事件也可能出现在 Rebuilding（回滚重建前预检，详细设计 4.5 第三支）。
	if from == v1alpha1.PhaseRebuilding {
		if ev.Sufficient {
			return from, nil
		}
		return v1alpha1.PhaseFailed, nil
	}

	// ScaleOut 阶段的容量事件来自 Pending 超时重算（详细设计 5.1 末段）。
	//
	// 重算仍不够时**不再走 capacityPolicy**：ScaleOut 已经是发布中途，缩旧版本要重走一遍
	// 释放显存的流程，状态机会绕回去。直接按失败处理：首部署 Failed，换版本 RollingBack。
	//
	// 这条如果写成「原样返回」，transition 只会写个 phaseReason，phase 一动不动 ——
	// 确认装不下的发布会一直干等到 deployDeadline(1800s) 或 rolloutTimeout(3600s)
	// 才被超时接管，换版本期间旧版本还一直停在 rollbackReplicas。
	if from == v1alpha1.PhaseScaleOut {
		if ev.Sufficient {
			return from, nil
		}
		if ev.FirstDeploy {
			return v1alpha1.PhaseFailed, nil
		}
		return v1alpha1.PhaseRollingBack, nil
	}

	if from != v1alpha1.PhasePreflight {
		return from, nil
	}

	if ev.Sufficient {
		return v1alpha1.PhaseScaleOut, nil
	}
	// 不够：首部署没得退；有 stable 时看 capacityPolicy。
	if ev.FirstDeploy || !ev.ScaleInFirst {
		return v1alpha1.PhaseFailed, nil
	}
	return v1alpha1.PhaseScaleIn, nil
}

// nextOnSpecChanged 是分支最密的一条（详细设计 3.2、4.1 第二步）。
//
// 判定顺序：
//  1. 首部署中改 spec -> 删本次建的 Pod、回 Idle，不看 conflictPolicy；
//  2. 回滚两阶段 -> 拒绝；
//  3. Failed -> 终态，任何变化都算重启信号，回 Idle；
//  4. ScaleIn -> 停止缩容回 Idle（把 stable 补回 replicas 由调用方做）；
//  5. 其余进行中的阶段 -> 由调用方按 conflictPolicy 决定（这里回到 from，
//     真正的 abort/reject 由 SpecConflictEvent 表达）。
func nextOnSpecChanged(from v1alpha1.Phase, ev SpecChangedEvent) (v1alpha1.Phase, error) {
	if ev.FirstDeploy {
		switch from {
		case v1alpha1.PhasePreflight, v1alpha1.PhaseScaleOut, v1alpha1.PhaseWarming:
			return v1alpha1.PhaseIdle, nil
		}
	}

	switch from {
	case v1alpha1.PhaseIdle:
		return v1alpha1.PhasePreflight, nil
	case v1alpha1.PhaseFailed:
		return v1alpha1.PhaseIdle, nil
	case v1alpha1.PhaseScaleIn:
		return v1alpha1.PhaseIdle, nil
	case v1alpha1.PhaseRollingBack, v1alpha1.PhaseRebuilding:
		return "", ErrTransitionRejected
	default:
		// 进行中的其它阶段：交给 conflictPolicy 分支（SpecConflictEvent）。
		return from, nil
	}
}

// nextOnSpecConflict 处理发布中 spec 变更的两种策略（详细设计 4.1、3.2 跨阶段表）。
func nextOnSpecConflict(from v1alpha1.Phase, ev SpecConflictEvent) (v1alpha1.Phase, error) {
	if from == v1alpha1.PhaseRollingBack || from == v1alpha1.PhaseRebuilding {
		return "", ErrTransitionRejected
	}
	switch ev.Policy {
	case v1alpha1.ConflictPolicyReject:
		// 只发 Event，phase 不动，基准只刷 hash 和 retry。
		return from, nil
	default:
		// abort：删 canary 回 Idle，等它从列表消失后重走（调用方负责等）。
		if from == v1alpha1.PhasePreflight || from == v1alpha1.PhaseScaleOut ||
			from == v1alpha1.PhaseWarming || from == v1alpha1.PhaseScaleIn {
			return v1alpha1.PhaseIdle, nil
		}
		return from, nil
	}
}

// nextOnRetryChanged 处理 retry 注解变化（Failed 的软出口，详细设计 4.1）。
//
// 注意这里是**两步**，不能一步跳到 Preflight：
// 3.2 规定 Failed + retry 变更先回 Idle（先删上一次失败留下的 canary、等它从列表消失、
// 清 activeRevision），下一轮 Idle + retry 才进 Preflight 按新 spec 重发。
// 一步跳过去的话，遗留 canary 还占着显存，容量计算必然判不够。
func nextOnRetryChanged(from v1alpha1.Phase, ev RetryChangedEvent) (v1alpha1.Phase, error) {
	if from == v1alpha1.PhaseFailed {
		return v1alpha1.PhaseIdle, nil
	}
	if ev.FingerprintIsStable {
		// 指纹等于 stable：配置本来就是好的，重试没什么可做，走稳态。
		return from, nil
	}
	if from == v1alpha1.PhaseIdle {
		return v1alpha1.PhasePreflight, nil
	}
	return from, nil
}

// nextOnFailureExit 统一处理「就绪/预热/Pod 失败」的出口（详细设计 3.2 跨阶段表）：
// 首部署进 Failed，换版本进 RollingBack。
func nextOnFailureExit(from v1alpha1.Phase, firstDeploy bool) (v1alpha1.Phase, error) {
	switch from {
	case v1alpha1.PhaseScaleOut, v1alpha1.PhaseWarming:
		if firstDeploy {
			return v1alpha1.PhaseFailed, nil
		}
		return v1alpha1.PhaseRollingBack, nil
	case v1alpha1.PhasePreflight:
		// Preflight 阶段的失败基本都是容量问题，由 CapacityEvent 表达。
		return v1alpha1.PhaseFailed, nil
	default:
		return from, nil
	}
}
