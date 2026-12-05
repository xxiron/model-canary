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

// 多副本：replicas=N 就是 N 个副本，每个副本独占一张 nvidia.com/gpu，
// 互相独立探活、独立预热、独立拿 ProbePassed gate（口径修正记录「修正 1」）。
//
// 这里盯三件容易只对单副本成立的事：
//   - 每个 Pod 都必须拿到 gate，不能只等第一个；
//   - 预热记录按位置（{release}/{index}）分开，不能被后一个 Pod 覆盖；
//   - 容量预判按 replicas 份显存算，装不下要在 Preflight 就拒。

import (
	"testing"
	"time"

	"github.com/xxiron/model-rollout/api/v1alpha1"
	"github.com/xxiron/model-rollout/internal/traffic"
)

func TestMultiReplicaFirstDeploy(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 2
	cr.Spec.WarmupCount = int32Ptr(1)
	cr.Spec.WarmupPrompts = []string{"hi"}
	cr.Status.Phase = v1alpha1.PhaseIdle

	f := newStageFixture(t, cr, testNode("n1", 80<<30, 4, 1))

	// finalizer -> Preflight -> ScaleOut -> 建 2 个 Pod
	f.reconcile()
	f.reconcile()
	f.reconcile()
	f.reconcile()

	got := f.get()
	if got.Status.Phase != v1alpha1.PhaseWarming && got.Status.Phase != v1alpha1.PhasePromoted {
		t.Fatalf("phase = %q，应在 Warming 之后", got.Status.Phase)
	}
	release := got.Status.ActiveRelease
	pods := f.podsOf(release)
	if len(pods) != 2 {
		t.Fatalf("建了 %d 个 Pod，应为 2", len(pods))
	}

	// 每个 Pod 都要有自己的 gate，而不是只给第一个写。
	f.givePodsIPAndGate(release)
	f.reconcile()

	got = f.get()
	if got.Status.Phase != v1alpha1.PhasePromoted && got.Status.Phase != v1alpha1.PhaseIdle {
		t.Fatalf("phase = %q，应为 Promoted/Idle", got.Status.Phase)
	}
	for _, p := range f.podsOf(release) {
		if !gatePassed(&p) {
			t.Fatalf("Pod %s 没有 ProbePassed gate", p.Name)
		}
	}

	// 预热记录按位置分开：两个副本各一条，不能合并成一条。
	if n := len(got.Status.WarmupSent); n != 2 {
		t.Fatalf("warmupSent 有 %d 条，应为 2（各自按 {release}/{index} 记）: %+v",
			n, got.Status.WarmupSent)
	}
	if got.Status.ObservedReplicas != 2 {
		t.Fatalf("observedReplicas = %d，应为 2（发布期副本数快照）", got.Status.ObservedReplicas)
	}
}

// 多副本在容量不够时要在 Preflight 就拒：需求是 replicas 份显存，不是 1 份。
func TestMultiReplicaCapacityCountsEveryReplica(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 2
	cr.Spec.ModelMemoryBytes = 40 << 30 // 每份 40G
	cr.Spec.CapacityPolicy = v1alpha1.CapacityPolicyFail
	cr.Status.Phase = v1alpha1.PhaseIdle

	// 节点只有一张可用卡、64G：装得下一个 40G，装不下两个。
	f := newStageFixture(t, cr, testNode("n1", 64<<30, 1, 1))

	f.reconcile()
	f.reconcile()
	f.reconcile()

	got := f.get()
	if got.Status.Phase == v1alpha1.PhaseScaleOut || got.Status.Phase == v1alpha1.PhaseWarming {
		t.Fatalf("两份装不下时不该进 ScaleOut，phase = %q", got.Status.Phase)
	}
	if got.Status.PhaseReason != v1alpha1.ReasonCapacityInsufficient {
		t.Fatalf("phaseReason = %q，应为 %q", got.Status.PhaseReason, v1alpha1.ReasonCapacityInsufficient)
	}
	if len(f.pods()) != 0 {
		t.Fatalf("容量不足时不该建 Pod，实际 %d 个", len(f.pods()))
	}
}

// 多副本换版本：旧版本 2 个 Pod 都要缩掉，新版本 2 个都要拿到 gate。
func TestMultiReplicaRollout(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 2
	cr.Spec.WarmupCount = int32Ptr(0)
	cr.Spec.TrafficShiftDelaySeconds = 0
	stable := makeStable(t, cr, cr.Spec.Revision)
	canary := makePublication(t, cr, "sha256:1122334455667788112233445566778811223344556677881122334455667788")
	cr.Status.Phase = v1alpha1.PhaseAnalysis
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, canary)
	cr.Status.AnalysisState = &v1alpha1.AnalysisState{ValidSamples: 5, LastVerdict: "pass"}
	cr.Status.PhaseStartedAt = timePtr(fixtureClock().Add(-400 * time.Second))

	f := newStageFixture(t, cr, testNode("n1", 200<<30, 8, 1),
		testPod(cr, stable, 0, true, fixtureClock()),
		testPod(cr, stable, 1, true, fixtureClock()),
		testPod(cr, canary, 0, true, fixtureClock()),
		testPod(cr, canary, 1, true, fixtureClock()))

	if _, err := f.r.runAnalysis(f.ctx(), f.get()); err != nil {
		t.Fatalf("runAnalysis: %v", err)
	}

	after := f.get()
	if after.Status.Phase != v1alpha1.PhasePromoted {
		t.Fatalf("phase = %q，应为 Promoted", after.Status.Phase)
	}
	if n := len(f.podsOf(stable)); n != 0 {
		t.Fatalf("旧 release 还剩 %d 个 Pod，应全部缩掉", n)
	}
	if n := len(f.podsOf(canary)); n != 2 {
		t.Fatalf("新 release 有 %d 个 Pod，应为 2", n)
	}
}
