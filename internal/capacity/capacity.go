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

import (
	"sort"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)

// Mode 是容量计算的调用场景（详细设计 5.1）。
type Mode string

const (
	// ModePreflight：首次进 Preflight 和换版本进 Preflight。
	ModePreflight Mode = "preflight"
	// ModeRecalc：Pod Pending 超时重算。
	// 调用方负责排除本 CR 未绑定节点的 Pod，并把 pendingCount 填成 Pending 副本数。
	ModeRecalc Mode = "recalc"
	// ModeRelease：先缩后扩动手前的预检，和回滚重建前的检查。
	// 比 preflight 多一个 releaseToFree，它的占用按 0 计。
	ModeRelease Mode = "release"
)

// Occupant 是占用清单的一项，由 Reconciler 列 Pod 得到。
//
// 统计口径（详细设计 5.1）：
//   - 所有带 model-rollout/name 标签的 Pod 都要出现在这里，包括标记了删除但还没消失的，
//     它们的显存还没释放，不计入会判出并不存在的空闲；
//   - RequestsGPU 为 false 的 Pod（没申请 nvidia.com/gpu）只计字节，不占卡位。
type Occupant struct {
	// Slot 是这个 Pod 占的逻辑位置。
	Slot v1alpha1.Slot
	// Release 是这个 Pod 所属的 release 短哈希。
	Release string
	// Node 是它当前所在的节点，未绑定节点时为空。
	Node string
	// Bytes 是它建 Pod 时写进 model-rollout/memory-bytes 注解的声明值。
	Bytes int64
	// RequestsGPU 表示这个 Pod 申请了 nvidia.com/gpu，会占一个卡位。
	RequestsGPU bool
}

// NodeCandidate 是一个候选节点。
//
// 这里传的是原始事实而不是算好的剩余量：因为「哪个 release 的占用按 0 计」是
// PlanRequest 的一部分（releaseToFree），必须由 Planner 自己扣，Reconciler 扣的话
// release 模式就没法实现。这样 Planner 仍然是纯函数，能单测（详细设计 5.1）。
type NodeCandidate struct {
	Name string
	// TotalBytes 是 model-rollout/gpu-memory-bytes 标签的值。
	TotalBytes int64
	// GPUAllocatable 是 nvidia.com/gpu 的可分配量。
	// 开了共享之后 device plugin 会把它放大成 物理卡数 × 倍数，不能直接当卡数用。
	GPUAllocatable int64
	// GPUMultiplier 是 nvidia.com/gpu.replicas 的值，至少为 1。
	GPUMultiplier int32
	// HasCapacityLabel 为 false 表示节点缺 model-rollout/gpu-memory-bytes 标签，
	// 或标签值不是正整数。这种节点跳过，reason 用 NodeCapacityUnknown。
	HasCapacityLabel bool
}

// Placement 是一个副本落到哪台机器。
type Placement struct {
	Slot v1alpha1.Slot
	Node string
}

// Plan 是容量计算的结果。不持久化，每轮重算。
type Plan struct {
	// Sufficient 表示每个副本都分配成功了。
	Sufficient bool
	// Assignments 是逐副本的节点分配，不是节点级权重。
	Assignments []Placement
	// ShortageBytes 是装不下时差的字节数，Event message 用。
	ShortageBytes int64
	// MissingCapacityLabel 表示有节点被判为 NodeCapacityUnknown（缺标签或标签非法）。
	// 调用方据此区分 reason：它要补标签，CapacityInsufficient 要加卡。
	MissingCapacityLabel bool
}

// PlanRequest 必须自带全部输入，Planner 不读 CR、不读集群（详细设计 5.1）。
type PlanRequest struct {
	Mode Mode
	// TargetRelease 是这次要放的 release，决定 assignment 的 slot 前缀。
	TargetRelease string
	// ReleaseToFree 只对 release 模式有意义：它的占用按 0 计。
	ReleaseToFree string
	// MemoryBytes 是单个副本的显存声明值。
	MemoryBytes int64
	// PendingCount 是这次要新放的副本数，由调用方算好（Planner 不做减法）。
	PendingCount int32
	Occupants    []Occupant
	Nodes        []NodeCandidate
}

// CapacityPlanner 是容量计算器。纯函数，不读 CR 也不读集群。
type CapacityPlanner struct{}

// nodeState 是计算过程中每个节点的可变状态。
type nodeState struct {
	name string
	// remainingBytes 是扣除占用后的剩余字节。
	remainingBytes int64
	// freeSlots 是还空着的卡位数。
	freeSlots int64
	// usable 表示这个节点能参与分配。
	usable bool
}

// Plan 按请求算一次容量（详细设计 5.1 的流程图）。
//
// 算法要点：
//  1. 缺显存标签的节点直接跳过，并记 MissingCapacityLabel；
//  2. 卡位还原：物理卡数 = 可分配量 / 倍数；单卡显存 = 节点显存 / 物理卡数；
//     每卡副本上限 = min(floor(单卡显存 / 声明值), 倍数)。
//     倍数为 1 时上限恒为 1 —— 申请了 nvidia.com/gpu 的 Pod 一张卡只能放一个，与显存余量无关；
//  3. 剩余字节 = 节点显存 - 所有占用（release 模式下 releaseToFree 的按 0 计）；
//  4. 剩余降序排序，等值按节点名字典序；排序只做一次，不重排；
//  5. 逐个副本分配：从头挑第一个「字节够 且 槽位够」的节点，分一个扣一次字节和槽位；
//     某节点放不下就跳过看下一个，全部节点都放不下才判不足。
func (CapacityPlanner) Plan(req PlanRequest) Plan {
	plan := Plan{}

	// MemoryBytes 是后面所有除法的分母，必须自己校验。
	//
	// 这是整个 operator 唯一的 panic 风险点，而 manager 是单进程单 worker：
	// 一次除零 panic 会让 manager 崩溃重启，**所有** ModelRollout 一起停摆。
	// 正常路径上 validating webhook 会拒绝 modelMemoryBytes<=0，但 webhook 可以被关掉
	// （cmd/main.go 的 ENABLE_WEBHOOKS=false），也可能有对象在 webhook 上线之前就落盘了。
	// 纯函数必须自带断言，不能依赖调用方。
	if req.MemoryBytes <= 0 {
		return Plan{
			Sufficient:    false,
			ShortageBytes: 0,
		}
	}

	// ---- 1/3. 逐节点算剩余 ----
	states := make([]nodeState, 0, len(req.Nodes))
	for _, node := range req.Nodes {
		if !node.HasCapacityLabel || node.TotalBytes <= 0 {
			plan.MissingCapacityLabel = true
			continue
		}

		multiplier := node.GPUMultiplier
		if multiplier < 1 {
			multiplier = 1
		}

		// 物理卡数：可分配量已经乘过倍数，要除回去。没有任何 GPU 的节点不可用。
		physicalCards := node.GPUAllocatable / int64(multiplier)
		if physicalCards <= 0 {
			continue
		}

		perCardBytes := node.TotalBytes / physicalCards
		perCardCap := perCardBytes / req.MemoryBytes
		if perCardCap > int64(multiplier) {
			perCardCap = int64(multiplier)
		}
		if perCardCap <= 0 {
			// 声明值比单卡显存还大（或卡数算不出来），这个节点放不下任何副本。
			continue
		}

		var occupiedBytes int64
		var usedSlots int64
		for _, occ := range req.Occupants {
			if occ.Node != node.Name {
				continue
			}
			// release 模式：要让出的那个 release 不占字节也不占槽位。
			if req.Mode == ModeRelease && req.ReleaseToFree != "" && occ.Release == req.ReleaseToFree {
				continue
			}
			occupiedBytes += occ.Bytes
			if occ.RequestsGPU {
				usedSlots++
			}
		}

		states = append(states, nodeState{
			name:           node.Name,
			remainingBytes: node.TotalBytes - occupiedBytes,
			freeSlots:      physicalCards*perCardCap - usedSlots,
			usable:         true,
		})
	}

	// ---- 4. 排序：剩余降序，等值按名字升序 ----
	// 排序只做一次。分配过程中不重排：否则同一份输入会因为扣减顺序不同算出两种结论。
	sort.SliceStable(states, func(i, j int) bool {
		if states[i].remainingBytes != states[j].remainingBytes {
			return states[i].remainingBytes > states[j].remainingBytes
		}
		return states[i].name < states[j].name
	})

	// ---- 5. 逐个副本分配 ----
	if req.PendingCount <= 0 {
		// 没有待创建的副本，结论必然是够（稳态容量复核用这个形态）。
		plan.Sufficient = true
		return plan
	}

	if len(states) == 0 {
		plan.Sufficient = false
		plan.ShortageBytes = req.MemoryBytes * int64(req.PendingCount)
		return plan
	}

	plan.Assignments = make([]Placement, 0, req.PendingCount)
	for i := int32(0); i < req.PendingCount; i++ {
		assigned := false
		for idx := range states {
			n := &states[idx]
			if !n.usable {
				continue
			}
			if n.remainingBytes < req.MemoryBytes || n.freeSlots < 1 {
				continue
			}
			plan.Assignments = append(plan.Assignments, Placement{
				Slot: v1alpha1.Slot{Release: req.TargetRelease, Index: i},
				Node: n.name,
			})
			n.remainingBytes -= req.MemoryBytes
			n.freeSlots--
			assigned = true
			break
		}
		if !assigned {
			// 这个副本在所有候选节点上都放不下，剩下的副本也不用试了。
			plan.Sufficient = false
			plan.ShortageBytes = req.MemoryBytes * int64(req.PendingCount-i)
			return plan
		}
	}

	plan.Sufficient = true
	return plan
}
