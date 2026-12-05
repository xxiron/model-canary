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

// 控制面重启（详细设计 12.5、方案 6.2 的「控制面重启后能接着跑，并计为恢复」）。
//
// 重启后进程内一切状态都没了：没有内存里的阶段游标、没有「这一轮做到哪了」。
// 能接着跑的唯一依据是 status 本身。这条用例就是把这个依据验一遍：
// 发布做到一半换一个全新的 Reconciler（同一个 apiserver），流程必须继续，
// 而不是从头再来或者卡住。

import (
	"testing"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)

func TestControllerRestartResumesRollout(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	cr.Spec.WarmupCount = int32Ptr(0)
	cr.Status.Phase = v1alpha1.PhaseIdle

	f := newStageFixture(t, cr, testNode("n1", 80<<30, 2, 1))

	// 走到 ScaleOut：已经建了 Pod、写了 activeRevision / activeRelease / activeTemplate。
	f.reconcile()
	f.reconcile()
	f.reconcile()
	f.reconcile()

	got := f.get()
	if got.Status.ActiveRelease == "" || got.Status.RolloutID == "" {
		t.Fatalf("预期发布已在进行，实际 phase=%q activeRelease=%q", got.Status.Phase, got.Status.ActiveRelease)
	}
	podsBefore := len(f.pods())
	rolloutIDBefore := got.Status.RolloutID

	// 重启：丢掉旧的 Reconciler（连同它所有的内存状态），用同一个 client 新建一个。
	f.r = NewTestReconciler(f.r.Scheme, f.c, f.clk)

	f.reconcile()
	f.reconcile()
	f.reconcile()
	f.reconcile()

	after := f.get()
	// rolloutID 不能换：换了说明它被当成一次新发布重来了。
	if after.Status.RolloutID != rolloutIDBefore {
		t.Fatalf("重启后 rolloutID 从 %q 变成 %q，等于重开了一次发布",
			rolloutIDBefore, after.Status.RolloutID)
	}
	// Pod 不能重建：重建说明它把已有副本当成不存在。
	if n := len(f.pods()); n < podsBefore {
		t.Fatalf("重启后 Pod 从 %d 个变成 %d 个，不该丢掉已有副本", podsBefore, n)
	}
	// 必须走到收尾：有成功记录或已经在稳态。
	finished := after.Status.Phase == v1alpha1.PhaseIdle || after.Status.Phase == v1alpha1.PhasePromoted
	if !finished {
		t.Fatalf("重启后没能接着跑完，停在 phase=%q phaseReason=%q", after.Status.Phase, after.Status.PhaseReason)
	}
	if len(after.Status.RevisionHistory) == 0 {
		t.Fatalf("重启后收尾了但 revisionHistory 是空的，等于这次发布没留下结果")
	}
}
