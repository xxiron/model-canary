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

package capacity

import "github.com/sjx/model-rollout/api/v1alpha1"

// Mode 是容量计算的调用场景（详细设计 5.1）。
type Mode string

const (
	// ModePreflight：首次进 Preflight 和换版本进 Preflight。
	// pendingCount = replicas - targetRelease 已有副本数，未绑定 Pod 计入每个候选节点。
	ModePreflight Mode = "preflight"
	// ModeRecalc：Pod Pending 超时重算。
	// 不计入本 CR 未绑定节点的 Pod，pendingCount 取 Pending 副本数。
	ModeRecalc Mode = "recalc"
	// ModeRelease：先缩后扩动手前的预检，和回滚重建前的检查。
	// 比 preflight 多一个 releaseToFree，它的占用按 0 计。
	ModeRelease Mode = "release"
)

// Occupant 是占用清单的一项，由 Reconciler 列 Pod 得到。
type Occupant struct {
	// Slot 是这个 Pod 占的逻辑位置。
	Slot v1alpha1.Slot
	// Release 是这个 Pod 所属的 release 短哈希。
	Release string
	// Node 是它当前所在的节点，未绑定节点时为空。
	Node string
	// Bytes 是它建 Pod 时写进 model-rollout/memory-bytes 注解的声明值。
	Bytes int64
}

// NodeCandidate 是一个可放置的节点。
type NodeCandidate struct {
	Name string
	// AvailableBytes 是节点总显存减已占用后的剩余字节。
	AvailableBytes int64
	// GPUSlotCount 是物理卡数（nvidia.com/gpu 可分配量 / nvidia.com/gpu.replicas）。
	GPUSlotCount int32
	// SharingMultiplier 是 nvidia.com/gpu.replicas 的值，至少为 1。
	SharingMultiplier int32
	// UsedSlots 是该节点上已占的卡位数。
	UsedSlots int32
}

// Placement 是一个副本落到哪台机器。
type Placement struct {
	Slot v1alpha1.Slot
	Node string
}

// Plan 是容量计算的结果。不持久化，每轮重算（节点剩余显存在两次 reconcile 之间会变）。
type Plan struct {
	// Sufficient 表示每个副本都分配成功了。
	Sufficient bool
	// Assignments 是逐副本的节点分配，不是节点级权重。
	Assignments []Placement
	// ShortageBytes 是装不下时差的字节数，用于 Event message。
	ShortageBytes int64
	// Candidates 是排序后的候选节点，Event message 要带出结论依据。
	Candidates []NodeCandidate
	// MissingCapacityLabel 表示有节点缺显存标签或被判为 NodeCapacityUnknown。
	MissingCapacityLabel bool
}

// PlanRequest 必须自带全部输入（详细设计 5.1）。
type PlanRequest struct {
	Mode           Mode
	TargetRelease  string
	ReleaseToFree  string
	MemoryBytes    int64
	PendingCount   int32
	Occupants      []Occupant
	Nodes          []NodeCandidate
	AssignedToTarget []v1alpha1.Slot
}

// CapacityPlanner 是容量计算器。纯函数，不读 CR 也不读集群。
type CapacityPlanner struct{}

// Plan 按请求算一次容量，结论只来自 req 本身。
//
// TODO(coding): 实现详细设计 5.1 的流程图。
func (CapacityPlanner) Plan(req PlanRequest) (Plan, error) {
	return Plan{}, ErrNotImplemented
}
