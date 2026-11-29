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
	"testing"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)

const gib = int64(1) << 30

// 详细设计 5.1 点名了若干必须成立的固定用例。它们是容量模型的判据，
// 每条都对应一个「按字节总量算会算错」的陷阱。

// 2 张 24G 卡、每张只能放 1 个（倍数为 1），放 3 个 16G 副本必须判不足。
//
// 按节点字节总量算 48/16 = 3 会判够，这是详细设计 5.1 明确要避免的错误结论：
// 申请了 nvidia.com/gpu 的 Pod 一张卡只能放一个，跟显存余量无关。
func TestTwoGPUsCannotHostThreeReplicas(t *testing.T) {
	plan := mustPlan(t, PlanRequest{
		Mode:          ModePreflight,
		TargetRelease: "new",
		MemoryBytes:   16 * gib,
		PendingCount:  3,
		Nodes:         []NodeCandidate{gpuNode("node-a", 48*gib, 2, 1)},
	})

	if plan.Sufficient {
		t.Fatalf("3x16G on 2x24G (no sharing) must be insufficient; assignments=%v", plan.Assignments)
	}
}

// 多卡节点上其他卡是空的，surge 仍然可行（详细设计 5.1）。
// 倍数为 1 时不能一刀切判不足。
func TestMultiGPUNodeStillAllowsSurge(t *testing.T) {
	plan := mustPlan(t, PlanRequest{
		Mode:          ModePreflight,
		TargetRelease: "new",
		MemoryBytes:   16 * gib,
		PendingCount:  1,
		Nodes:         []NodeCandidate{gpuNode("node-a", 48*gib, 2, 1)},
		Occupants: []Occupant{
			// 已有一个旧版本的副本占着 1 张卡。
			{Slot: v1alpha1.Slot{Release: "old", Index: 0}, Release: "old", Node: "node-a", Bytes: 16 * gib, RequestsGPU: true},
		},
	})

	if !plan.Sufficient {
		t.Fatalf("1x16G on a 2x24G node with 1 card already used must fit; plan=%+v", plan)
	}
}

// 单卡节点上旧 Pod 占满唯一卡位，新副本必须判不足：这个场景只能先缩后扩。
func TestSingleGPUNodeWithOccupiedSlotIsInsufficient(t *testing.T) {
	plan := mustPlan(t, PlanRequest{
		Mode:          ModePreflight,
		TargetRelease: "new",
		MemoryBytes:   16 * gib,
		PendingCount:  1,
		Nodes:         []NodeCandidate{gpuNode("node-a", 24*gib, 1, 1)},
		Occupants: []Occupant{
			{Slot: v1alpha1.Slot{Release: "old", Index: 0}, Release: "old", Node: "node-a", Bytes: 16 * gib, RequestsGPU: true},
		},
	})

	if plan.Sufficient {
		t.Fatal("the only card slot is taken; surge must be judged insufficient")
	}
}

// 2 张 24G 卡、声明 8G、共享倍数 2，每卡上限 min(3, 2) = 2，总槽位 4；
// 已有 1 个副本时还剩 3 个，再建 3 个要放得下（详细设计 5.1）。
//
// 不能按「有 Pod 的整张卡不能再用」判不足。
func TestGPUSharingFitsReplicas(t *testing.T) {
	plan := mustPlan(t, PlanRequest{
		Mode:          ModePreflight,
		TargetRelease: "new",
		MemoryBytes:   8 * gib,
		PendingCount:  3,
		Nodes:         []NodeCandidate{gpuNode("node-a", 48*gib, 2, 2)},
		Occupants: []Occupant{
			{Slot: v1alpha1.Slot{Release: "old", Index: 0}, Release: "old", Node: "node-a", Bytes: 8 * gib, RequestsGPU: true},
		},
	})

	if !plan.Sufficient {
		t.Fatalf("3x8G on 2x24G with sharing x2 and 1 used slot must fit; plan=%+v", plan)
	}
}

// 倍数为 1 时每卡只能放 1 个：2 张 24G 卡放 6 个 8G 副本必须判不足。
// 只看字节会得出「48/8=6 放得下」这种结论（详细设计 5.1 的固定用例）。
func TestNoSharingCannotPackSixSmallReplicas(t *testing.T) {
	plan := mustPlan(t, PlanRequest{
		Mode:          ModePreflight,
		TargetRelease: "new",
		MemoryBytes:   8 * gib,
		PendingCount:  6,
		Nodes:         []NodeCandidate{gpuNode("node-a", 48*gib, 2, 1)},
	})

	if plan.Sufficient {
		t.Fatal("6 replicas need 6 cards when sharing is off")
	}
}

// 三台机器各空 8G，装不下一个要 20G 的副本：不能把全局剩余加总
// （详细设计 5.1：它必须按卡打包算）。
func TestCannotSumAcrossNodes(t *testing.T) {
	plan := mustPlan(t, PlanRequest{
		Mode:          ModePreflight,
		TargetRelease: "new",
		MemoryBytes:   20 * gib,
		PendingCount:  1,
		Nodes: []NodeCandidate{
			gpuNode("node-a", 8*gib, 1, 1),
			gpuNode("node-b", 8*gib, 1, 1),
			gpuNode("node-c", 8*gib, 1, 1),
		},
	})

	if plan.Sufficient {
		t.Fatal("24G total spread over 3 nodes must not host a 20G replica")
	}
	if plan.ShortageBytes <= 0 {
		t.Fatalf("ShortageBytes must be positive when insufficient, got %d", plan.ShortageBytes)
	}
}

// 剩余字节够但槽位用完时同样跳过这个节点（详细设计 5.1）。
func TestRemainingBytesEnoughButNoSlotLeft(t *testing.T) {
	// 24G 单卡，已占 1 个槽位但只用了 1G：字节还剩 23G，槽位已满。
	plan := mustPlan(t, PlanRequest{
		Mode:          ModePreflight,
		TargetRelease: "new",
		MemoryBytes:   1 * gib,
		PendingCount:  1,
		Nodes:         []NodeCandidate{gpuNode("node-a", 24*gib, 1, 1)},
		Occupants: []Occupant{
			{Slot: v1alpha1.Slot{Release: "old", Index: 0}, Release: "old", Node: "node-a", Bytes: 1 * gib, RequestsGPU: true},
		},
	})

	if plan.Sufficient {
		t.Fatal("bytes are left but the only card slot is taken")
	}
}

// 不申请 nvidia.com/gpu 的 Pod 只计字节，不占卡位（详细设计 5.1）。
func TestNonGPUPodConsumesBytesButNotSlot(t *testing.T) {
	plan := mustPlan(t, PlanRequest{
		Mode:          ModePreflight,
		TargetRelease: "new",
		MemoryBytes:   8 * gib,
		PendingCount:  1,
		Nodes:         []NodeCandidate{gpuNode("node-a", 24*gib, 1, 1)},
		Occupants: []Occupant{
			{Slot: v1alpha1.Slot{Release: "cpu", Index: 0}, Release: "cpu", Node: "node-a", Bytes: 1 * gib, RequestsGPU: false},
		},
	})

	if !plan.Sufficient {
		t.Fatal("a non-GPU pod must not consume a card slot")
	}
}

// 节点缺显存标签要单独标记，不能用 CapacityInsufficient 混过去：
// 前者补标签就行，后者要加卡（详细设计 5.1）。
func TestMissingCapacityLabelIsReportedSeparately(t *testing.T) {
	plan := mustPlan(t, PlanRequest{
		Mode:          ModePreflight,
		TargetRelease: "new",
		MemoryBytes:   16 * gib,
		PendingCount:  1,
		Nodes: []NodeCandidate{{
			Name:   "node-a",
			// HasCapacityLabel 为 false：model-rollout/gpu-memory-bytes 缺失或非法。
		}},
	})

	if plan.Sufficient {
		t.Fatal("a node without the capacity label must not be used")
	}
	if !plan.MissingCapacityLabel {
		t.Fatal("MissingCapacityLabel must be set so the caller can emit NodeCapacityUnknown")
	}
}

// release 模式：releaseToFree 的占用按 0 计（先缩后扩的预检、回滚重建前的检查）。
func TestReleaseModeFreesTargetRelease(t *testing.T) {
	req := PlanRequest{
		Mode:          ModeRelease,
		TargetRelease: "new",
		ReleaseToFree: "old",
		MemoryBytes:   16 * gib,
		PendingCount:  1,
		Nodes:         []NodeCandidate{gpuNode("node-a", 24*gib, 1, 1)},
		Occupants: []Occupant{
			{Slot: v1alpha1.Slot{Release: "old", Index: 0}, Release: "old", Node: "node-a", Bytes: 16 * gib, RequestsGPU: true},
		},
	}

	if !mustPlan(t, req).Sufficient {
		t.Fatal("release mode must count the released release as 0 occupancy")
	}

	// 同一个场景在 preflight 模式下必须判不足，证明上面那条不是因为算法太松。
	req.Mode = ModePreflight
	req.ReleaseToFree = ""
	if mustPlan(t, req).Sufficient {
		t.Fatal("preflight mode with the same inputs must be insufficient")
	}
}

// 排序稳定性：剩余量相同时按节点名字典序（详细设计 5.1）。
// 节点列表顺序变了，分配结论不能跟着变。
func TestTieBreaksByName(t *testing.T) {
	nodes := []NodeCandidate{
		gpuNode("node-b", 24*gib, 1, 1),
		gpuNode("node-a", 24*gib, 1, 1),
	}
	plan := mustPlan(t, PlanRequest{
		Mode:          ModePreflight,
		TargetRelease: "new",
		MemoryBytes:   16 * gib,
		PendingCount:  2,
		Nodes:         nodes,
	})

	if !plan.Sufficient {
		t.Fatal("two empty single-GPU nodes must host two replicas")
	}
	// 两个副本都要分配出去。
	if len(plan.Assignments) != 2 {
		t.Fatalf("want 2 assignments, got %d", len(plan.Assignments))
	}
	// 第一个副本应该落到名字更小的 node-a 上。
	if plan.Assignments[0].Node != "node-a" {
		t.Fatalf("tie must break by node name; first assignment went to %q", plan.Assignments[0].Node)
	}
}

// 分配是逐副本的节点分配，不是节点级权重（详细设计 5.1）。
func TestAssignmentsArePerReplica(t *testing.T) {
	plan := mustPlan(t, PlanRequest{
		Mode:          ModePreflight,
		TargetRelease: "new",
		MemoryBytes:   8 * gib,
		PendingCount:  3,
		Nodes: []NodeCandidate{
			// 2 张 24G 卡 = 总显存 48G；共享倍数 2 时每卡上限 min(24/8, 2) = 2，共 4 个槽位。
			gpuNode("node-a", 48*gib, 2, 2),
		},
	})

	if !plan.Sufficient {
		t.Fatal("2x24G with sharing x2 has 4 slots, 3 replicas must fit")
	}
	if len(plan.Assignments) != 3 {
		t.Fatalf("want 3 per-replica assignments, got %d", len(plan.Assignments))
	}
	for _, a := range plan.Assignments {
		if a.Node != "node-a" {
			t.Fatalf("assignment on unexpected node %q", a.Node)
		}
	}
}

// 每个副本对应一个不同的序号，不能都记成 0。
func TestAssignmentSlotsAreDistinct(t *testing.T) {
	plan := mustPlan(t, PlanRequest{
		Mode:          ModePreflight,
		TargetRelease: "rel-abc",
		MemoryBytes:   8 * gib,
		PendingCount:  3,
		Nodes:         []NodeCandidate{gpuNode("node-a", 48*gib, 2, 2)},
	})

	seen := map[int32]bool{}
	for _, a := range plan.Assignments {
		if a.Slot.Release != "rel-abc" {
			t.Fatalf("assignment slot release = %q, want rel-abc", a.Slot.Release)
		}
		if seen[a.Slot.Index] {
			t.Fatalf("duplicate slot index %d", a.Slot.Index)
		}
		seen[a.Slot.Index] = true
	}
}

// pendingCount 为 0 时不建副本，结论是够（稳态容量复核用这个形态）。
func TestZeroPendingIsSufficient(t *testing.T) {
	plan := mustPlan(t, PlanRequest{
		Mode:          ModePreflight,
		TargetRelease: "stable",
		MemoryBytes:   16 * gib,
		PendingCount:  0,
		Nodes:         []NodeCandidate{gpuNode("node-a", 24*gib, 1, 1)},
		Occupants: []Occupant{
			{Slot: v1alpha1.Slot{Release: "stable", Index: 0}, Release: "stable", Node: "node-a", Bytes: 16 * gib, RequestsGPU: true},
		},
	})

	if !plan.Sufficient {
		t.Fatal("zero pending replicas is always sufficient")
	}
}

// 没有任何节点时判不足，且要能区分「节点缺标签」。
func TestNoNodesIsInsufficient(t *testing.T) {
	plan := mustPlan(t, PlanRequest{
		Mode:          ModePreflight,
		TargetRelease: "new",
		MemoryBytes:   16 * gib,
		PendingCount:  1,
	})

	if plan.Sufficient {
		t.Fatal("no candidate nodes must be insufficient")
	}
	if plan.MissingCapacityLabel {
		t.Fatal("no nodes at all is not the same as nodes missing the label")
	}
}

// 声明值大于单卡显存时该节点放不下（每卡副本上限为 0）。
func TestReplicaLargerThanCardDoesNotFit(t *testing.T) {
	plan := mustPlan(t, PlanRequest{
		Mode:          ModePreflight,
		TargetRelease: "new",
		MemoryBytes:   32 * gib,
		PendingCount:  1,
		Nodes:         []NodeCandidate{gpuNode("node-a", 24*gib, 1, 1)},
	})

	if plan.Sufficient {
		t.Fatal("a replica larger than a single card cannot fit")
	}
}

// ---- helpers ----

func mustPlan(t *testing.T, req PlanRequest) Plan {
	t.Helper()
	return CapacityPlanner{}.Plan(req)
}

// gpuNode 造一个声明了总显存的节点，参数按设计文档的自然表述来：
//   - totalBytes：model-rollout/gpu-memory-bytes 标签的值（节点总显存）
//   - physicalCards：物理卡数，就是文档里说的「2 张 24G 卡」的 2
//   - multiplier：nvidia.com/gpu.replicas 的值，1 表示不开共享
//
// nvidia.com/gpu 的可分配量在开共享后会被 device plugin 放大成 物理卡数 × 倍数，
// 这里按那个口径算出来，避免调用方在两种语义之间搞混。
func gpuNode(name string, totalBytes int64, physicalCards int64, multiplier int32) NodeCandidate {
	if multiplier < 1 {
		multiplier = 1
	}
	return NodeCandidate{
		Name:             name,
		TotalBytes:       totalBytes,
		GPUAllocatable:   physicalCards * int64(multiplier),
		GPUMultiplier:    multiplier,
		HasCapacityLabel: true,
	}
}

// MemoryBytes 是容量算法里所有除法的分母，为 0 必须安全返回而不是 panic。
//
// 这是整个 operator 唯一的 panic 风险点：manager 单进程单 worker，
// 一次 panic 会让所有 CR 一起停摆。webhook 会拒 0 但可以被关掉，
// 所以纯函数必须自带断言。
func TestPlanRejectsZeroMemoryBytes(t *testing.T) {
	cases := []int64{0, -1, -1 << 30}
	for _, mb := range cases {
		plan := mustPlan(t, PlanRequest{
			Mode:          ModePreflight,
			TargetRelease: "new",
			MemoryBytes:   mb,
			PendingCount:  1,
			Nodes:         []NodeCandidate{gpuNode("node-a", 48*gib, 2, 1)},
		})
		if plan.Sufficient {
			t.Fatalf("MemoryBytes=%d 时不能判够（分母非法），否则调用方会真的去建 Pod", mb)
		}
	}
}

// 分母非法时即使 PendingCount=0 也要判不足：调用方拿到「够」就会继续往下走。
func TestPlanRejectsZeroMemoryBytesEvenWithNoPending(t *testing.T) {
	plan := mustPlan(t, PlanRequest{
		Mode:          ModePreflight,
		TargetRelease: "new",
		MemoryBytes:   0,
		PendingCount:  0,
		Nodes:         []NodeCandidate{gpuNode("node-a", 48*gib, 2, 1)},
	})
	if plan.Sufficient {
		t.Fatal("分母非法时不能判够")
	}
}