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
	"fmt"

	"github.com/sjx/model-rollout/api/v1alpha1"
)

// 本文件是详细设计 3.2 迁移表的唯一实现位置。
// 规则：StateMachine 只回目标阶段和「被拒绝」，不做任何副作用；
// 副作用（建 Pod、切 selector、写 status）全部在 Reconciler 的分派里做。

// Event 是触发迁移的事件。
type Event interface {
	// Kind 返回事件类型，日志和表驱动测试都用它。
	Kind() string
}

// SpecChangedEvent 表示 spec 里影响 Pod 的字段变了（revision 或 template）。
type SpecChangedEvent struct{}

// Kind 实现 Event。
func (SpecChangedEvent) Kind() string { return "SpecChanged" }

// ReplicasChangedEvent 表示只有 replicas 变了，不进发布路径。
type ReplicasChangedEvent struct{}

// Kind 实现 Event。
func (ReplicasChangedEvent) Kind() string { return "ReplicasChanged" }

// RetryChangedEvent 表示 CR 上的 retry 注解变了。
type RetryChangedEvent struct{}

// Kind 实现 Event。
func (RetryChangedEvent) Kind() string { return "RetryChanged" }

// CapacityEvent 是容量计算的结论。
type CapacityEvent struct {
	// Sufficient 为 false 时按 capacityPolicy 分流。
	Sufficient bool
	// FirstDeploy 表示 stableRevision 为空。
	FirstDeploy bool
}

// Kind 实现 Event。
func (CapacityEvent) Kind() string { return "Capacity" }

// PhaseEvent 是阶段内部的推进结果，由各阶段实现返回。
type PhaseEvent struct {
	// To 是这一轮推进到的新阶段；为空表示原地不动。
	To v1alpha1.Phase
	// Reason 是写进 phaseReason 和 Event 的 reason，取 9.2 的枚举。
	Reason string
}

// Kind 实现 Event。
func (PhaseEvent) Kind() string { return "Phase" }

// TimeoutEvent 是超时判定（详细设计 3.3）的出口事件。
// 目标阶段由这里的 Reason 和当前 phase 决定，Reconciler 不自己挑目标。
type TimeoutEvent struct {
	Reason string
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

// TransitionRejected 表示迁移表拒绝这次迁移，Reconciler 只发 Event 不改 phase。
var TransitionRejected = fmt.Errorf("state machine: transition rejected")

// StateMachine 是阶段迁移唯一入口。
type StateMachine struct{}

// Next 返回 from 阶段收到 event 后的目标阶段（详细设计 3.2）。
// 返回 from 本身表示这一轮不换阶段；返回 TransitionRejected 表示这次迁移被拒绝，
// 调用方按「只发 Event」处理（典型是回滚两阶段收到 spec 变更）。
//
// 这张表是**唯一**允许写 phase 的地方。Reconciler 不许直接把 status.phase 设成某个值。
//
// TODO(coding): 按详细设计 3.2 的迁移表逐行实现，表驱动测试放 state_machine_test.go。
func (StateMachine) Next(_ v1alpha1.Phase, _ Event) (v1alpha1.Phase, error) {
	return "", ErrNotImplemented
}
