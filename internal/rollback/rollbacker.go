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
	"errors"

	"github.com/sjx/model-rollout/api/v1alpha1"
)

// ErrNotImplemented 是骨架阶段的占位错误。
var ErrNotImplemented = errors.New("not implemented")

// Branch 是回滚的三种状态分支（详细设计 4.5）。
type Branch string

const (
	// BranchOldReady：旧版本有 ready 实例，零中断。
	BranchOldReady Branch = "OldReady"
	// BranchOldNotReady：旧 Pod 在跑但没有 ready 实例，等它就绪。
	BranchOldNotReady Branch = "OldNotReady"
	// BranchOldGone：旧 Pod 已被缩掉，要先缩 canary 再重建。
	BranchOldGone Branch = "OldGone"
)

// Rollbacker 是回滚执行器。
//
// 依赖 StatusStore / PodManager / TrafficManager / CapacityPlanner / ReadinessProbe。
// 这些依赖在写实现时再补进结构体，现在不提前定死，避免和 controller.Reconciler 的构造顺序打架。
type Rollbacker struct{}

// Run 从 from 阶段推进一次回滚，返回下一轮应该在的阶段。
//
// TODO(coding): 实现 4.5 的三支。注意：
//   - 每支结尾都要等够 trafficShiftDelaySeconds 再断言/缩容；
//   - 缩 canary 前必须确认它从 Pod 列表消失，terminating 的还占着显存；
//   - 回滚期间 spec 变更一律拒绝，只发 reason 为 SpecConflict 的 Event。
func (r *Rollbacker) Run(_ context.Context, _ *v1alpha1.ModelRollout, _ v1alpha1.Phase) (v1alpha1.Phase, error) {
	return "", ErrNotImplemented
}
