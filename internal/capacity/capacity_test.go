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
	"errors"
	"testing"
)

// 详细设计 5.1 点名了几条必须成立的固定用例，骨架阶段先用它们把接口形状钉死。
// 实现 Plan 之后这些用例要全部跑绿，里面每条注释都写了「为什么」。

func TestPlannerIsNotImplementedYet(t *testing.T) {
	// 骨架阶段：Planner 必须返回 ErrNotImplemented，防止有人误以为它在算。
	// 实现之后删掉这个用例。
	_, err := CapacityPlanner{}.Plan(PlanRequest{})
	if !errors.Is(err, ErrNotImplemented) {
		t.Fatalf("Plan() error = %v, want ErrNotImplemented", err)
	}
}

// 2 张 24G 卡、每张只能放 1 个（倍数为 1），放 3 个 16G 副本必须判不足。
//
// 按节点字节总量算 48/16 = 3 会判够，这是详细设计 5.1 明确要避免的错误结论：
// 申请了 nvidia.com/gpu 的 Pod 一张卡只能放一个，跟显存余量无关。
func TestTwoGPUsCannotHostThreeReplicas(t *testing.T) {
	req := PlanRequest{
		Mode:          ModePreflight,
		TargetRelease: "rel-1",
		MemoryBytes:   16 * gib,
		PendingCount:  3,
		Nodes: []NodeCandidate{{
			Name:              "node-a",
			AvailableBytes:    48 * gib,
			GPUSlotCount:      2,
			SharingMultiplier: 1,
			UsedSlots:         0,
		}},
	}

	// TODO(coding): 实现 Plan 后去掉 Skip，改成断言 Sufficient == false。
	t.Skip("capacity.Plan not implemented yet; enable after wiring")
	_ = req
}

// 2 张 24G 卡、声明 8G、共享倍数 2，每卡上限 min(3, 2) = 2，总槽位 4；
// 已有 1 个副本时还剩 3 个，再建 3 个要放得下。
//
// 不能按「有 Pod 的整张卡不能再用」判不足。
func TestGPUSharingFitsReplicas(t *testing.T) {
	req := PlanRequest{
		Mode:          ModePreflight,
		TargetRelease: "rel-1",
		MemoryBytes:   8 * gib,
		PendingCount:  3,
		Nodes: []NodeCandidate{{
			Name:              "node-a",
			AvailableBytes:    48 * gib,
			GPUSlotCount:      2,
			SharingMultiplier: 2,
			UsedSlots:         1,
		}},
	}

	t.Skip("capacity.Plan not implemented yet; enable after wiring")
	_ = req
}

// 三台机器各空 8G，装不下一个要 20G 的副本，不能把全局剩余加总。
func TestCannotSumAcrossNodes(t *testing.T) {
	nodes := []NodeCandidate{}
	for _, name := range []string{"node-a", "node-b", "node-c"} {
		nodes = append(nodes, NodeCandidate{
			Name:              name,
			AvailableBytes:    8 * gib,
			GPUSlotCount:      1,
			SharingMultiplier: 1,
		})
	}
	req := PlanRequest{
		Mode:          ModePreflight,
		TargetRelease: "rel-1",
		MemoryBytes:   20 * gib,
		PendingCount:  1,
		Nodes:         nodes,
	}

	t.Skip("capacity.Plan not implemented yet; enable after wiring")
	_ = req
}

const gib = int64(1) << 30
