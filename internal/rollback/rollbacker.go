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

package rollback

import (
	"context"
	"fmt"

	"github.com/sjx/model-rollout/api/v1alpha1"
)

// Branch 是回滚的三种状态分支（详细设计 4.5）。
//
// 判据是旧 release 的 Pod 处于什么状态，**不是 spec 是什么**。三种状态对应三条路，
// 顺序不能交换：先看有没有 ready（零中断），再看在不在（等它就绪），最后才是已删（重建）。
type Branch string

const (
	// BranchOldReady：旧版本有 ready 实例，零中断切回。
	// 这一步不需要等显存，因为旧版本从来没释放过。
	BranchOldReady Branch = "OldReady"
	// BranchOldNotReady：旧 Pod 在跑但没有 ready 实例。
	// **不缩 canary**：它是唯一的服务方，缩了就是主动断流。
	BranchOldNotReady Branch = "OldNotReady"
	// BranchOldGone：旧 Pod 已被缩掉，要先缩 canary 腾显存再重建。
	BranchOldGone Branch = "OldGone"
)

// Classify 按旧 release 的 Pod 现状判定走哪一支（详细设计 4.5）。
//
// 参数：
//   - exists：旧 release 还有几个 Pod（包括 terminating 的）
//   - ready：其中 gate 为 True 且不在删除中的有几个
//
// 三种情况的顺序是文档明确的「顺序不能交换」：
// 先看有没有 ready（第一支），再看在不在（第二支），最后才是已删（第三支）。
func Classify(exists, ready int32) Branch {
	if ready >= 1 {
		return BranchOldReady
	}
	if exists >= 1 {
		return BranchOldNotReady
	}
	return BranchOldGone
}

// Rollbacker 是回滚执行器。
//
// 职责边界（详细设计 1.2、4.5）：
//   - 只执行三步回滚，**不决定要不要回滚**（判定在 Analyzer 和各阶段）；
//   - **不自己写 status**：写入口是 StatusStore，回滚结论以 Branch + 下一步动作的形式返回；
//   - 不做 selector 自愈（D74 的自愈在稳态和 Failed 跑，回滚两阶段不跑，
//     否则会把最近一次失败的版本拉起来，跟正在重建的旧版本抢显存）。
//
// 依赖由调用方（Reconciler）持有，这里只保留分类与顺序决策这两件纯逻辑，
// 实际的 Pod/Service 操作由 stages 层按返回的 Branch 执行。
// 这样设计的好处是回滚的三分支判定可以完全单测，不必起集群。
type Rollbacker struct{}

// Decision 是回滚一次的决策结果。
type Decision struct {
	// Branch 是走哪一支。
	Branch Branch
	// NeedPrecheck 表示动手前要先按 release 模式预检容量。
	// 只有第三支需要：缩 canary 之前必须先确认旧版本单独装得下，
	// 不确认就缩的话，重建出来的旧 Pod 没有显存可用，会一直 Pending（详细设计 4.5）。
	NeedPrecheck bool
	// NeedSwitchSelector 表示这一轮要改 selector 回 stable。
	NeedSwitchSelector bool
	// NeedShrinkCanary 表示这一轮要缩 canary。
	NeedShrinkCanary bool
	// NeedGrowOld 表示这一轮要把旧版本扩到 replicas。
	NeedGrowOld bool
	// NeedRebuild 表示这一轮要按 stableTemplate 重建旧 Pod。
	NeedRebuild bool
	// TrackInterrupt 表示这一支会降低可用副本数，需要记中断窗口。
	//
	// 三支里只有后两支会把可用副本降到 0：第一支旧版本从来没释放过显存，
	// 可用副本一直是满的，中断记 0，不写起点（详细设计 4.5 末段）。
	TrackInterrupt bool
}

// Decide 按旧 release 的现状给出这一轮的回滚动作（详细设计 4.5）。
//
// precheckOK 只在第三支有意义：调用方要先跑 release 模式预检再把结果传进来。
// 传 false 表示装不下，这时**不缩 canary**，直接置 Failed，canary 继续服务。
func Decide(exists, ready int32, precheckOK bool) (Decision, error) {
	branch := Classify(exists, ready)

	switch branch {
	case BranchOldReady:
		// 第一支：旧 Pod 在跑且至少一个 ready，零中断。
		// 改 selector 回 stable -> 等传播延迟 -> canary 缩到 0 -> stable 扩到 replicas。
		return Decision{
			Branch:             branch,
			NeedSwitchSelector: true,
			NeedShrinkCanary:   true,
			NeedGrowOld:        true,
			TrackInterrupt:     false, // 旧版本一直在服务，中断记 0
		}, nil

	case BranchOldNotReady:
		// 第二支：旧 Pod 在跑但没有 ready 实例。
		// 不缩 canary（它是唯一服务方），等旧 Pod 就绪；
		// 超过 notReadyTimeoutSeconds 仍不 ready 的位置按 stableTemplate 原地重建。
		return Decision{
			Branch:         branch,
			NeedRebuild:    true,
			TrackInterrupt: true,
		}, nil

	case BranchOldGone:
		// 第三支：旧 Pod 已被删。
		// 先用 release 模式确认旧版本单独装得下；不够就直接 Failed，canary 留着继续服务。
		if !precheckOK {
			return Decision{}, fmt.Errorf("rebuild precheck failed: %w", ErrCapacityInsufficient)
		}
		return Decision{
			Branch:           branch,
			NeedShrinkCanary: true,
			NeedRebuild:      true,
			NeedGrowOld:      true,
			TrackInterrupt:   true,
		}, nil

	default:
		return Decision{}, fmt.Errorf("rollback: unknown branch %q", branch)
	}
}

// ErrCapacityInsufficient 表示回滚重建时的容量预检不通过。
var ErrCapacityInsufficient = fmt.Errorf("capacity insufficient for rollback rebuild")

// planRequestForRebuild 说明第三支预检的两个参数（给调用方用，不在这里执行）。
//
// 详细设计 5.1 末段：4.5 重建时 targetRelease = stableRelease、releaseToFree = activeRelease，
// 旧 Pod 已经删掉，所以 pendingCount 等于 replicas。这里只做说明，避免调用方填错。
func planRequestForRebuild(cr *v1alpha1.ModelRollout) (targetRelease, releaseToFree string, pending int32) {
	return cr.Status.StableRelease, cr.Status.ActiveRelease, cr.Spec.Replicas
}

// 让 planRequestForRebuild 不被当成死代码（它只用于文档化）。
var _ = planRequestForRebuild
var _ = context.Background
