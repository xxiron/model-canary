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

import "github.com/xxiron/model-rollout/api/v1alpha1"

// 本文件是详细设计 3.2 迁移表的唯一实现位置。
//
// 三条硬规则：
//  1. StateMachine 只回答「下一阶段是什么」和「这次迁移被不被允许」，**不做任何副作用**；
//  2. phase 只允许由这里写出，Reconciler 不许直接赋值 status.phase；
//  3. 事件里带足够的上下文（首部署与否、自动回滚开关等），让表本身保持纯函数。
//
// 迁移表按 3.2 的行逐条实现，下图那些「跨阶段规则」也在 Client 侧用同一批事件表达。

// Event 是触发迁移的事件。
type Event interface {
	// Kind 返回事件类型，日志和表驱动测试都用它。
	Kind() string
}

// FirstDeployEvent 表示首次创建（stableRevision 为空）。
type FirstDeployEvent struct{}

// Kind 实现 Event。
func (FirstDeployEvent) Kind() string { return "FirstDeploy" }

// SpecChangedEvent 表示 spec 里影响 Pod 的字段变了（revision 或 template）。
type SpecChangedEvent struct {
	// FirstDeploy 为 true 时，迁移表走「首部署中改 spec -> 删本次 Pod 回 Idle」这一行，
	// 不看 conflictPolicy（详细设计 3.2）。
	FirstDeploy bool
}

// Kind 实现 Event。
func (SpecChangedEvent) Kind() string { return "SpecChanged" }

// RevertedToStableEvent 表示 revision 与 template 都改回了 stable：人工回滚。
type RevertedToStableEvent struct{}

// Kind 实现 Event。
func (RevertedToStableEvent) Kind() string { return "RevertedToStable" }

// ReplicasChangedEvent 表示只有 replicas 变了。它不进发布路径（详细设计 4.8）。
type ReplicasChangedEvent struct {
	// HasStable 表示 stableRevision 非空。为空时是首部署没成功过，按新 spec 重发。
	HasStable bool
}

// Kind 实现 Event。
func (ReplicasChangedEvent) Kind() string { return "ReplicasChanged" }

// RetryChangedEvent 表示 CR 上的 retry 注解变了（Failed 的软出口，详细设计 4.1）。
type RetryChangedEvent struct {
	// FingerprintIsStable 表示当前 spec 的指纹等于 stable 的：
	// 配置本来就是好的，重试没什么可做，走稳态。
	FingerprintIsStable bool
}

// Kind 实现 Event。
func (RetryChangedEvent) Kind() string { return "RetryChanged" }

// FingerprintBlockedEvent 表示指纹命中了 lastFailedFingerprint：
// 只拦一次并发一条 Event，不重复发布（详细设计 4.1）。
type FingerprintBlockedEvent struct{}

// Kind 实现 Event。
func (FingerprintBlockedEvent) Kind() string { return "FingerprintBlocked" }

// RebuildExhaustedEvent 表示同一位置重建次数用尽（详细设计 4.1）。
type RebuildExhaustedEvent struct{}

// Kind 实现 Event。
func (RebuildExhaustedEvent) Kind() string { return "RebuildExhausted" }

// CapacityEvent 是容量计算的结论。
type CapacityEvent struct {
	Sufficient bool
	// FirstDeploy 表示 stableRevision 为空。容量不够且首部署时只能 Failed，没有旧版本可退。
	FirstDeploy bool
	// ScaleInFirst 表示 capacityPolicy 为 scale-in-first。
	// 只有它才允许走先缩后扩；fail 策略直接 Failed。
	ScaleInFirst bool
}

// Kind 实现 Event。
func (CapacityEvent) Kind() string { return "Capacity" }

// ScaleInDoneEvent 表示旧 release 的副本已经缩到 0。
type ScaleInDoneEvent struct{}

// Kind 实现 Event。
func (ScaleInDoneEvent) Kind() string { return "ScaleInDone" }

// AllReadyEvent 表示目标 release 的全部副本都就绪了。
type AllReadyEvent struct {
	FirstDeploy bool
}

// Kind 实现 Event。
func (AllReadyEvent) Kind() string { return "AllReady" }

// ReadinessTimeoutEvent 表示就绪或预热超时。
type ReadinessTimeoutEvent struct {
	FirstDeploy bool
}

// Kind 实现 Event。
func (ReadinessTimeoutEvent) Kind() string { return "ReadinessTimeout" }

// PodFailureEvent 表示 5.4 判出了镜像拉取失败、权重加载失败、CrashLoop、容器 OOM。
type PodFailureEvent struct {
	Reason      string
	FirstDeploy bool
}

// Kind 实现 Event。
func (PodFailureEvent) Kind() string { return "PodFailure" }

// WarmupDoneEvent 表示所有 Pod 都发满了 warmupCount 条。
type WarmupDoneEvent struct {
	FirstDeploy bool
}

// Kind 实现 Event。
func (WarmupDoneEvent) Kind() string { return "WarmupDone" }

// WarmupFailedEvent 表示预热失败的位置数达到阈值（详细设计 2.2、12.2）。
type WarmupFailedEvent struct {
	FirstDeploy bool
}

// Kind 实现 Event。
func (WarmupFailedEvent) Kind() string { return "WarmupFailed" }

// PropagationDoneEvent 表示传播延迟已过且旧版本处理完。
type PropagationDoneEvent struct{}

// Kind 实现 Event。
func (PropagationDoneEvent) Kind() string { return "PropagationDone" }

// PropagationFailedEvent 表示 EndpointSlice 断言不通过（详细设计 4.3）。
type PropagationFailedEvent struct{}

// Kind 实现 Event。
func (PropagationFailedEvent) Kind() string { return "PropagationFailed" }

// UserRevertedEvent 表示发布过程中用户把 revision 改回 stable 或改成第三个版本。
type UserRevertedEvent struct{}

// Kind 实现 Event。
func (UserRevertedEvent) Kind() string { return "UserReverted" }

// AnalysisPassedEvent 表示观察期通过。
type AnalysisPassedEvent struct{}

// Kind 实现 Event。
func (AnalysisPassedEvent) Kind() string { return "AnalysisPassed" }

// AnalysisFailedEvent 表示观察期连续不达标。
type AnalysisFailedEvent struct {
	AutoRollback bool
}

// Kind 实现 Event。
func (AnalysisFailedEvent) Kind() string { return "AnalysisFailed" }

// RollbackOldReadyEvent 表示旧版本有 ready 实例，可以零中断切回（4.5 第一支）。
type RollbackOldReadyEvent struct{}

// Kind 实现 Event。
func (RollbackOldReadyEvent) Kind() string { return "RollbackOldReady" }

// RollbackOldGoneEvent 表示旧版本 Pod 已被缩掉，要先重建（4.5 第三支）。
type RollbackOldGoneEvent struct{}

// Kind 实现 Event。
func (RollbackOldGoneEvent) Kind() string { return "RollbackOldGone" }

// RollbackWaitingEvent 表示旧 Pod 在跑但没有 ready 实例，等它就绪（4.5 第二支）。
type RollbackWaitingEvent struct{}

// Kind 实现 Event。
func (RollbackWaitingEvent) Kind() string { return "RollbackWaiting" }

// RebuildDoneEvent 表示重建出来的旧 Pod 探测通过。
type RebuildDoneEvent struct{}

// Kind 实现 Event。
func (RebuildDoneEvent) Kind() string { return "RebuildDone" }

// HistoryWrittenEvent 表示终态写完了 revisionHistory。
type HistoryWrittenEvent struct{}

// Kind 实现 Event。
func (HistoryWrittenEvent) Kind() string { return "HistoryWritten" }

// NodeSnapshotChangedEvent 表示节点集合或显存标签映射与 status.nodeSnapshot 不同。
// 它是 Failed 的第三个出口，为 NodeCapacityUnknown 准备：运维补上标签不该还要用户碰 spec。
type NodeSnapshotChangedEvent struct{}

// Kind 实现 Event。
func (NodeSnapshotChangedEvent) Kind() string { return "NodeSnapshotChanged" }

// FailedRecoverEvent 表示已切流、stableRevision 非空且旧 release 的 Pod 已被缩掉，
// 失败后的恢复路径（详细设计 3.2 最后一行）。它不算自动出口。
type FailedRecoverEvent struct {
	SwitchedOver bool
}

// Kind 实现 Event。
func (FailedRecoverEvent) Kind() string { return "FailedRecover" }

// PhaseEvent 是阶段内部的推进结果。
type PhaseEvent struct {
	// To 是这一轮推进到的新阶段；为空表示原地不动。
	To v1alpha1.Phase
	// Reason 是写进 phaseReason 和 Event 的 reason，取 9.2 的枚举。
	Reason string
}

// Kind 实现 Event。
func (PhaseEvent) Kind() string { return "Phase" }

// TimeoutEvent 是超时判定（详细设计 3.3）的出口事件。
//
// 它带够上下文让迁移表自己决定去向，Reconciler 不挑目标阶段：
//   - FirstDeploy：首部署没有旧版本可退
//   - AutoRollback：Analysis 超时时区分 Failed 和 RollingBack
type TimeoutEvent struct {
	Reason       string
	FirstDeploy  bool
	AutoRollback bool
}

// Kind 实现 Event。
func (TimeoutEvent) Kind() string { return "Timeout" }

// SpecConflictEvent 表示发布中 spec 又变了，按 conflictPolicy 处理。
type SpecConflictEvent struct {
	// Policy 取 abort 或 reject。
	Policy string
}

// Kind 实现 Event。
func (SpecConflictEvent) Kind() string { return "SpecConflict" }
