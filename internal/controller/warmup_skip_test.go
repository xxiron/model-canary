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

// warmupCount=0 表示跳过预热（详细设计 8.3）。跳过有两层含义，两层都要成立：
//  1. 一条预热请求都不发；
//  2. 阶段推进不被预热卡住——不能因为「没有预热记录」就停在 Warming。
//
// 第 2 条是容易写错的：如果推进条件写成「每个位置都有成功记录」，
// 跳过预热的位置永远没有记录，就会一直等下去。

import (
	"testing"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)

func TestWarmupCountZeroSkipsWarmupAndAdvances(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	cr.Spec.WarmupCount = int32Ptr(0)
	cr.Status.Phase = v1alpha1.PhaseIdle

	f := newStageFixture(t, cr, testNode("n1", 80<<30, 2, 1))

	// finalizer -> Preflight -> ScaleOut -> 建 Pod -> Warming
	f.reconcile()
	f.reconcile()
	f.reconcile()
	f.reconcile()

	got := f.get()
	if got.Status.Phase != v1alpha1.PhaseWarming && got.Status.Phase != v1alpha1.PhasePromoted {
		t.Fatalf("建完 Pod 后 phase = %q，应在 Warming 或已经推进", got.Status.Phase)
	}
	// 关键：不补 PodIP 也能继续。补了反而会掩盖「预热被跳过」这件事。
	f.reconcile()

	got = f.get()
	if got.Status.Phase != v1alpha1.PhasePromoted && got.Status.Phase != v1alpha1.PhaseIdle {
		t.Fatalf("跳过预热后应推进到 Promoted/Idle，实际 %q（warmupSent=%+v）",
			got.Status.Phase, got.Status.WarmupSent)
	}
	if len(got.Status.WarmupSent) != 0 {
		t.Fatalf("warmupCount=0 时不该产生预热记录，实际 %+v", got.Status.WarmupSent)
	}
}
