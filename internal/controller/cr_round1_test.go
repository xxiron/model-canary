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

// 本文件是 CR 第 1 轮四个阻断项（A1-A4）的回归测试。
//
// 用法与 stages_test.go 一致：fake client 造现场，stub Prober/Analyzer 出结论，
// clock.Fake 控时间。每个用例都对应修复规格里给出的测试名。

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/xxiron/model-rollout/api/v1alpha1"
	"github.com/xxiron/model-rollout/internal/traffic"
)

// ---- 夹具补充 ----

// changeSpec 模拟用户 kubectl apply 改 spec，返回改后的入口视图。
func (f *stageFixture) changeSpec(mutate func(*v1alpha1.ModelRolloutSpec)) *v1alpha1.ModelRollout {
	f.t.Helper()
	cr := f.get()
	mutate(&cr.Spec)
	if err := f.c.Update(f.ctx(), cr); err != nil {
		f.t.Fatalf("改 spec: %v", err)
	}
	return f.get()
}

// syncObservedSpecHash 把 observedSpecHash 对齐到当前 spec，模拟「本轮发布规格就是当前 spec」。
func syncObservedSpecHash(t *testing.T, cr *v1alpha1.ModelRollout) {
	t.Helper()
	fp, err := SpecFingerprint(cr.Spec)
	if err != nil {
		t.Fatalf("算指纹: %v", err)
	}
	cr.Status.ObservedSpecHash = fp
}

// stalledTimes 把「阶段已经停够久」的三个时间字段写成同一时刻，
// 并把 lastReconcileAt 留在当下（排除排队豁免，3.3）。
func stalledTimes(cr *v1alpha1.ModelRollout, stalledFor time.Duration) {
	start := fixtureClock().Add(-stalledFor)
	cr.Status.PhaseStartedAt = timePtr(start)
	cr.Status.LastProgressAt = timePtr(start)
	cr.Status.RolloutStartedAt = timePtr(start)
	cr.Status.LastReconcileAt = timePtr(fixtureClock())
}

// runningNotReadyPod 造一个「容器 Running、还没过 gate」的 Pod（加载期现场，5.2）。
// testPod 的 Status 里只有 gate condition；加载期判定要看 ContainerStatuses。
func runningNotReadyPod(cr *v1alpha1.ModelRollout, release string, index int32, startedAt time.Time) *corev1.Pod {
	p := testPod(cr, release, index, false, startedAt)
	p.Status.Phase = corev1.PodRunning
	p.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "vllm",
		State: corev1.ContainerState{
			Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(startedAt)},
		},
		RestartCount: 0,
	}}
	return p
}

// ---- A1：Progress 接线 ----
// 加载窗口内不能判超时（3.3：容器 Running 且本次启动未超过 loadTimeoutSeconds 算有进展）。
// 这是 A1 的核心现场：默认配置下换版本发布，32B 权重冷加载超过 600 秒很常见。
func TestScaleOutDoesNotTimeoutWhilePodsAreLoading(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	stable := makeStable(t, cr, cr.Spec.Revision)
	canary := makePublication(t, cr,
		"sha256:aaaabbbbccccddddaaaabbbbccccddddaaaabbbbccccddddaaaabbbbcccc1111")
	syncObservedSpecHash(t, cr)
	cr.Status.Phase = v1alpha1.PhaseScaleOut
	cr.Status.ObservedReplicas = 1
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, stable)
	// 阶段无进展已经超过 progressDeadlineSeconds，唯一能救它的是「容器还在加载」。
	stalledTimes(cr, time.Duration(v1alpha1.DefaultProgressDeadlineSeconds+100)*time.Second)
	cr.Status.RolloutStartedAt = timePtr(fixtureClock()) // 总超时还远，别混进来
	cr.Status.ReconcileSkips = maxReconcileSkips         // 豁免次数用尽，确保不是靠排队豁免

	loading := runningNotReadyPod(cr, canary, 0, fixtureClock())
	f := newStageFixture(t, cr, testNode("n1", 120<<30, 4, 1),
		testPod(cr, stable, 0, true, fixtureClock()), loading)
	f.r.Prober = stubProber{ready: false}

	// 推过 progressDeadlineSeconds（600s），但 Pod 启动至今仍小于 loadTimeoutSeconds（1200s）。
	f.clk.Advance(time.Duration(v1alpha1.DefaultProgressDeadlineSeconds+10) * time.Second)

	got := f.get()
	if _, err := f.r.advance(f.ctx(), got); err != nil {
		t.Fatalf("advance: %v", err)
	}

	after := f.get()
	if after.Status.Phase != v1alpha1.PhaseScaleOut {
		t.Fatalf("phase = %q（phaseReason=%q），加载窗口内不该判超时；events=%v",
			after.Status.Phase, after.Status.PhaseReason, f.events())
	}
	if f.hasEvent(v1alpha1.ReasonTimeout) {
		t.Fatalf("加载窗口内不该发 Timeout Event: %v", f.events())
	}
}

// markProgress 是「有进展」的显式记录：推进 lastProgressAt 并清零 reconcileSkips（3.3）。
func TestProgressAdvancesLastProgressAt(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Status.Phase = v1alpha1.PhaseScaleOut
	cr.Status.StableRevision = cr.Spec.Revision
	old := fixtureClock().Add(-time.Hour)
	cr.Status.LastProgressAt = timePtr(old)
	cr.Status.ReconcileSkips = 2

	f := newStageFixture(t, cr)
	got := f.get()

	f.r.markProgress(f.ctx(), got, fixtureClock())

	after := f.get()
	if after.Status.LastProgressAt == nil || !after.Status.LastProgressAt.Time.Equal(fixtureClock()) {
		t.Fatalf("lastProgressAt = %v，应为 %v", after.Status.LastProgressAt, fixtureClock())
	}
	if after.Status.ReconcileSkips != 0 {
		t.Fatalf("reconcileSkips = %d，应为 0（真进展要清零）", after.Status.ReconcileSkips)
	}
}

// ---- A2：回滚两阶段也走超时判定 ----

// RollingBack 停过 progressDeadlineSeconds -> Failed + reason Timeout（3.2、3.3）。
func TestRollingBackTimeoutGoesFailed(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	stable := makeStable(t, cr, cr.Spec.Revision)
	canary := makePublication(t, cr,
		"sha256:1111222233334444111122223333444411112222333344441111222233334444")
	cr.Status.Phase = v1alpha1.PhaseRollingBack
	cr.Status.PhaseReason = v1alpha1.ReasonAnalysisFailed
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, canary)
	cr.Status.ObservedReplicas = 1
	stalledTimes(cr, time.Duration(v1alpha1.DefaultProgressDeadlineSeconds+100)*time.Second)

	f := newStageFixture(t, cr, testNode("n1", 120<<30, 4, 1),
		testPod(cr, stable, 0, true, fixtureClock()),
		testPod(cr, canary, 0, true, fixtureClock()))

	got := f.get()
	if _, err := f.r.runManualRollback(f.ctx(), got); err != nil {
		t.Fatalf("runManualRollback: %v", err)
	}

	after := f.get()
	if after.Status.Phase != v1alpha1.PhaseFailed {
		t.Fatalf("phase = %q（phaseReason=%q），RollingBack 超时应进 Failed",
			after.Status.Phase, after.Status.PhaseReason)
	}
	if after.Status.PhaseReason != v1alpha1.ReasonTimeout {
		t.Fatalf("phaseReason = %q，应为 Timeout", after.Status.PhaseReason)
	}
	if !f.hasEvent(v1alpha1.ReasonTimeout) {
		t.Fatalf("缺 Timeout Event: %v", f.events())
	}
}

// Rebuilding 停过 progressDeadlineSeconds -> Failed + reason Timeout（3.2、3.3）。
func TestRebuildingTimeoutGoesFailed(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	makeStable(t, cr, cr.Spec.Revision)
	canary := makePublication(t, cr,
		"sha256:5555666677778888555566667777888855556666777788885555666677778888")
	cr.Status.Phase = v1alpha1.PhaseRebuilding
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, canary)
	cr.Status.ObservedReplicas = 1
	stalledTimes(cr, time.Duration(v1alpha1.DefaultProgressDeadlineSeconds+100)*time.Second)

	f := newStageFixture(t, cr, testNode("n1", 120<<30, 4, 1),
		testPod(cr, canary, 0, true, fixtureClock()))

	got := f.get()
	if _, err := f.r.runManualRollback(f.ctx(), got); err != nil {
		t.Fatalf("runManualRollback: %v", err)
	}

	after := f.get()
	if after.Status.Phase != v1alpha1.PhaseFailed {
		t.Fatalf("phase = %q（phaseReason=%q），Rebuilding 超时应进 Failed",
			after.Status.Phase, after.Status.PhaseReason)
	}
	if after.Status.PhaseReason != v1alpha1.ReasonTimeout {
		t.Fatalf("phaseReason = %q，应为 Timeout", after.Status.PhaseReason)
	}
}

// 回滚期间 rolloutTimeoutSeconds 总超时也生效（3.3 第 3 步，先于阶段超时）。
func TestRollbackOverallTimeoutGoesFailed(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	stable := makeStable(t, cr, cr.Spec.Revision)
	canary := makePublication(t, cr,
		"sha256:9999000099990000999900009999000099990000999900009999000099990001")
	cr.Status.Phase = v1alpha1.PhaseRollingBack
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, canary)
	cr.Status.ObservedReplicas = 1
	// 阶段本身刚有进展，但整次回滚已经超过总超时。
	cr.Status.PhaseStartedAt = timePtr(fixtureClock())
	cr.Status.LastProgressAt = timePtr(fixtureClock())
	cr.Status.LastReconcileAt = timePtr(fixtureClock())
	cr.Status.RolloutStartedAt = timePtr(fixtureClock().Add(
		-(time.Duration(v1alpha1.DefaultRolloutTimeoutSeconds) + 10) * time.Second))

	f := newStageFixture(t, cr, testNode("n1", 120<<30, 4, 1),
		testPod(cr, stable, 0, true, fixtureClock()))

	got := f.get()
	if _, err := f.r.runManualRollback(f.ctx(), got); err != nil {
		t.Fatalf("runManualRollback: %v", err)
	}

	after := f.get()
	if after.Status.Phase != v1alpha1.PhaseFailed {
		t.Fatalf("phase = %q（phaseReason=%q），总超时应进 Failed",
			after.Status.Phase, after.Status.PhaseReason)
	}
	if after.Status.PhaseReason != v1alpha1.ReasonTimeout {
		t.Fatalf("phaseReason = %q，应为 Timeout", after.Status.PhaseReason)
	}
}

// ---- A3：warmupCount=0 时 Warming 必须能完成 ----

// warmupCount=0 是文档支持的「跳过预热」：只要每个位置都有 Pod 就算完成（4.3、8.3）。
func TestWarmupZeroCountCompletesWarming(t *testing.T) {
	t.Run("first-deploy", func(t *testing.T) {
		cr := newTestCR(fixtureName, fixtureNamespace)
		cr.Spec.Replicas = 1
		cr.Spec.WarmupCount = int32Ptr(0)
		cr.Spec.WarmupPrompts = nil
		release := makePublication(t, cr, cr.Spec.Revision)
		cr.Status.Phase = v1alpha1.PhaseWarming
		cr.Status.ObservedReplicas = 1

		f := newStageFixture(t, cr, testNode("n1", 120<<30, 4, 1),
			testPod(cr, release, 0, true, fixtureClock()))

		got := f.get()
		if _, err := f.r.runWarming(f.ctx(), got); err != nil {
			t.Fatalf("runWarming: %v", err)
		}

		after := f.get()
		if after.Status.Phase != v1alpha1.PhasePromoted {
			t.Fatalf("phase = %q，warmupCount=0 时首部署应直接进 Promoted", after.Status.Phase)
		}
		if after.Status.StableRelease != release {
			t.Fatalf("stableRelease = %q，应为 %q", after.Status.StableRelease, release)
		}
	})

	t.Run("upgrade", func(t *testing.T) {
		cr := newTestCR(fixtureName, fixtureNamespace)
		cr.Spec.Replicas = 1
		cr.Spec.WarmupCount = int32Ptr(0)
		cr.Spec.WarmupPrompts = nil
		stable := makeStable(t, cr, cr.Spec.Revision)
		canary := makePublication(t, cr,
			"sha256:abcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcd1234")
		syncObservedSpecHash(t, cr)
		cr.Status.Phase = v1alpha1.PhaseWarming
		cr.Status.ObservedReplicas = 1
		cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, stable)

		f := newStageFixture(t, cr, testNode("n1", 120<<30, 4, 1),
			testPod(cr, stable, 0, true, fixtureClock()),
			testPod(cr, canary, 0, true, fixtureClock()))

		got := f.get()
		if _, err := f.r.runWarming(f.ctx(), got); err != nil {
			t.Fatalf("runWarming: %v", err)
		}

		after := f.get()
		if after.Status.Phase != v1alpha1.PhaseTrafficShift {
			t.Fatalf("phase = %q，warmupCount=0 时换版本应进 TrafficShift", after.Status.Phase)
		}
	})
}

// ---- A4：conflictPolicy（abort / reject）----

// fixture 把一张 CR 摆到「换版本发布中的 ScaleOut，selector 仍指向 stable」。
//
// 两个 Pod 分别在改 spec 之前/之后造：testPod 会把「当时的 spec.revision」写进注解，
// 先造 stable 再改 spec 才能让 D74 的标签重算得出 stable 的 release（否则 repairPodLabels
// 会把 stable Pod 的 release 改成 canary，和真实现场不一致）。
func inflightScaleOutFixture(t *testing.T, policy string) (*stageFixture, string, string) {
	t.Helper()
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	cr.Spec.ConflictPolicy = policy
	stable := makeStable(t, cr, cr.Spec.Revision)
	stablePod := testPod(cr, stable, 0, true, fixtureClock())
	canary := makePublication(t, cr,
		"sha256:aaaabbbbccccddddaaaabbbbccccddddaaaabbbbccccddddaaaabbbbcccc2222")
	canaryPod := testPod(cr, canary, 0, true, fixtureClock())
	syncObservedSpecHash(t, cr)
	cr.Status.Phase = v1alpha1.PhaseScaleOut
	cr.Status.ObservedReplicas = 1
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, stable)
	cr.Status.PhaseStartedAt = timePtr(fixtureClock())
	cr.Status.LastProgressAt = timePtr(fixtureClock())
	cr.Status.RolloutStartedAt = timePtr(fixtureClock())
	cr.Status.LastReconcileAt = timePtr(fixtureClock())
	cr.Finalizers = []string{v1alpha1.Finalizer}

	f := newStageFixture(t, cr, testNode("n1", 120<<30, 4, 1), stablePod, canaryPod)
	return f, stable, canary
}

// abort：删 canary、清 activeRevision、回 Idle，且不刷 observedSpecHash（4.1 第 496-500 行）。
func TestAbortDeletesCanaryAndReturnsToIdle(t *testing.T) {
	f, stable, canary := inflightScaleOutFixture(t, v1alpha1.ConflictPolicyAbort)
	before := f.get()
	oldHash := before.Status.ObservedSpecHash

	// 用户改了 revision：新 spec 要重新走 Preflight。
	f.changeSpec(func(s *v1alpha1.ModelRolloutSpec) {
		s.Revision = "sha256:ccccddddeeeeffffccccddddeeeeffffccccddddeeeeffffccccddddeeeeff33"
	})
	// 走完整一轮 Reconcile（路由 + 推进 + 末尾刷基准），abort 的「不刷基准」必须端到端成立。
	f.reconcile()

	after := f.get()
	if n := len(f.podsOf(canary)); n != 0 {
		t.Fatalf("canary Pod 还剩 %d 个，abort 应全删", n)
	}
	if n := len(f.podsOf(stable)); n != 1 {
		t.Fatalf("stable Pod 剩 %d 个，abort 不能删正在服务的副本", n)
	}
	if after.Status.ActiveRevision != "" {
		t.Fatalf("activeRevision = %q，abort 要清空", after.Status.ActiveRevision)
	}
	if after.Status.Phase != v1alpha1.PhaseIdle {
		t.Fatalf("phase = %q，abort 应回 Idle", after.Status.Phase)
	}
	if after.Status.ObservedSpecHash != oldHash {
		t.Fatalf("observedSpecHash 被刷成 %q（原 %q）：刷了下一轮会落进稳态，新版本发不出去",
			after.Status.ObservedSpecHash, oldHash)
	}
	if !f.hasEvent(v1alpha1.ReasonSpecConflict) {
		t.Fatalf("缺 SpecConflict Event: %v", f.events())
	}

	// 下一轮必须能按新 spec 重新进 Preflight。
	f.reconcile()
	if phase := f.get().Status.Phase; phase != v1alpha1.PhasePreflight {
		t.Fatalf("abort 后下一轮 phase = %q，应重新进 Preflight", phase)
	}
}

// reject：phase 不变、发 SpecConflict Event、只刷 observedSpecHash 与 observedRetry（4.1 第 497 行）。
func TestRejectEmitsEventAndKeepsPhase(t *testing.T) {
	f, _, canary := inflightScaleOutFixture(t, v1alpha1.ConflictPolicyReject)
	// 同时改副本数：进行中的阶段不响应它，observedReplicas 不能被刷。
	got := f.changeSpec(func(s *v1alpha1.ModelRolloutSpec) {
		s.Revision = "sha256:ddddddddddddddddeeeeeeeeeeeeeeeeffffffffffffffff000000000000000044"
		s.Replicas = 3
	})
	// 用户也改了 retry 注解：reject 要把它一起刷进基准。
	annotated := f.get()
	annotated.Annotations = map[string]string{v1alpha1.AnnotationRetry: "please-retry"}
	if err := f.c.Update(f.ctx(), annotated); err != nil {
		t.Fatalf("写 retry 注解: %v", err)
	}
	got = f.get()

	if _, err := f.r.advance(f.ctx(), got); err != nil {
		t.Fatalf("advance: %v", err)
	}

	after := f.get()
	if after.Status.Phase != v1alpha1.PhaseScaleOut {
		t.Fatalf("phase = %q，reject 不该改阶段", after.Status.Phase)
	}
	if after.Status.PhaseReason != v1alpha1.ReasonSpecConflict {
		t.Fatalf("phaseReason = %q，应为 SpecConflict", after.Status.PhaseReason)
	}
	if !f.hasEvent(v1alpha1.ReasonSpecConflict) {
		t.Fatalf("缺 SpecConflict Event: %v", f.events())
	}
	if n := len(f.podsOf(canary)); n != 1 {
		t.Fatalf("canary Pod 剩 %d 个，reject 不该删 canary", n)
	}

	wantFP, err := SpecFingerprint(after.Spec)
	if err != nil {
		t.Fatalf("算指纹: %v", err)
	}
	if after.Status.ObservedSpecHash != wantFP {
		t.Fatalf("observedSpecHash = %q，应为新 spec 的指纹 %q", after.Status.ObservedSpecHash, wantFP)
	}
	if after.Status.ObservedRetry != "please-retry" {
		t.Fatalf("observedRetry = %q，reject 要刷新它", after.Status.ObservedRetry)
	}
	if after.Status.ObservedReplicas != 1 {
		t.Fatalf("observedReplicas = %d，reject 不能动它（发布期快照）", after.Status.ObservedReplicas)
	}
}

// 首部署中改 spec：删本次创建的 Pod、清 activeRevision、回 Idle，不看 conflictPolicy（4.1 第 493 行）。
func TestFirstDeploySpecChangeDeletesPodsAndReturnsToIdle(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	cr.Spec.ConflictPolicy = v1alpha1.ConflictPolicyReject // 首部署不看它
	release := makePublication(t, cr, cr.Spec.Revision)
	syncObservedSpecHash(t, cr)
	oldHash := cr.Status.ObservedSpecHash
	cr.Status.Phase = v1alpha1.PhaseScaleOut
	cr.Status.ObservedReplicas = 1
	cr.Status.PhaseStartedAt = timePtr(fixtureClock())
	cr.Status.LastProgressAt = timePtr(fixtureClock())
	cr.Status.RolloutStartedAt = timePtr(fixtureClock())
	cr.Status.LastReconcileAt = timePtr(fixtureClock())

	f := newStageFixture(t, cr, testNode("n1", 120<<30, 4, 1),
		testPod(cr, release, 0, false, fixtureClock()))

	got := f.changeSpec(func(s *v1alpha1.ModelRolloutSpec) {
		s.Revision = "sha256:eeeeffff00001111eeeeffff00001111eeeeffff00001111eeeeffff00001155"
	})
	if _, err := f.r.advance(f.ctx(), got); err != nil {
		t.Fatalf("advance: %v", err)
	}

	after := f.get()
	if n := len(f.podsOf(release)); n != 0 {
		t.Fatalf("本次创建的 Pod 还剩 %d 个，首部署改 spec 应全删", n)
	}
	if after.Status.ActiveRevision != "" {
		t.Fatalf("activeRevision = %q，应清空", after.Status.ActiveRevision)
	}
	if after.Status.Phase != v1alpha1.PhaseIdle {
		t.Fatalf("phase = %q，应回 Idle", after.Status.Phase)
	}
	if after.Status.ObservedSpecHash != oldHash {
		t.Fatalf("observedSpecHash 被刷成 %q（原 %q），首部署 abort 不刷基准",
			after.Status.ObservedSpecHash, oldHash)
	}
}

// 已切流时改 spec：转 RollingBack，绝不能删 canary（4.1 第 488 行、第 556 行）。
func TestPostSwitchSpecChangeRollsBack(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	stable := makeStable(t, cr, cr.Spec.Revision)
	canary := makePublication(t, cr,
		"sha256:1234123412341234123412341234123412341234123412341234123412349999")
	syncObservedSpecHash(t, cr)
	cr.Status.Phase = v1alpha1.PhaseAnalysis
	cr.Status.ObservedReplicas = 1
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, canary) // 已经切到 canary
	cr.Status.PhaseStartedAt = timePtr(fixtureClock())
	cr.Status.LastProgressAt = timePtr(fixtureClock())
	cr.Status.RolloutStartedAt = timePtr(fixtureClock())
	cr.Status.LastReconcileAt = timePtr(fixtureClock())

	f := newStageFixture(t, cr, testNode("n1", 120<<30, 4, 1),
		testPod(cr, stable, 0, true, fixtureClock()),
		testPod(cr, canary, 0, true, fixtureClock()))

	got := f.changeSpec(func(s *v1alpha1.ModelRolloutSpec) {
		s.Revision = "sha256:0000111122223333000011112222333300001111222233330000111122226666"
	})
	if _, err := f.r.advance(f.ctx(), got); err != nil {
		t.Fatalf("advance: %v", err)
	}

	after := f.get()
	if after.Status.Phase != v1alpha1.PhaseRollingBack {
		t.Fatalf("phase = %q，已切流的 spec 变更应转 RollingBack", after.Status.Phase)
	}
	if n := len(f.podsOf(canary)); n != 1 {
		t.Fatalf("canary Pod 剩 %d 个：已切流时删 canary 就是线上事故", n)
	}
}

// abort 必须等 canary 的 Pod 从列表里消失才回 Idle（4.1 第 560 行）：
// terminating 的 Pod 还占着显存，这时重走 Preflight 会立刻判容量不够。
// 这一轮既不能改 phase，也不能刷任何基准（否则下一轮会落进稳态）。
func TestAbortWaitsForTerminatingCanary(t *testing.T) {
	f, _, canary := inflightScaleOutFixture(t, v1alpha1.ConflictPolicyAbort)
	before := f.get()
	oldHash := before.Status.ObservedSpecHash
	oldActive := before.Status.ActiveRevision

	// 模拟「Pod 已收到删除但 kubelet 还没摘 finalizer」：fake client 会保留对象并置 deletionTimestamp。
	for _, p := range f.podsOf(canary) {
		p := p
		p.Finalizers = []string{"test/hold"}
		if err := f.c.Update(f.ctx(), &p); err != nil {
			t.Fatalf("给 canary Pod 加 finalizer: %v", err)
		}
	}

	got := f.changeSpec(func(s *v1alpha1.ModelRolloutSpec) {
		s.Revision = "sha256:7777888899990000777788889999000077778888999900007777888899990011"
	})
	if _, err := f.r.advance(f.ctx(), got); err != nil {
		t.Fatalf("advance: %v", err)
	}

	after := f.get()
	if after.Status.Phase != v1alpha1.PhaseScaleOut {
		t.Fatalf("phase = %q，canary 还没消失时不能回 Idle", after.Status.Phase)
	}
	if after.Status.PhaseReason != v1alpha1.ReasonSpecConflict {
		t.Fatalf("phaseReason = %q，等待期间应写 SpecConflict", after.Status.PhaseReason)
	}
	if after.Status.ActiveRevision != oldActive {
		t.Fatalf("activeRevision = %q，等 canary 消失前不能清", after.Status.ActiveRevision)
	}
	pods := f.podsOf(canary)
	if len(pods) != 1 || pods[0].DeletionTimestamp == nil {
		t.Fatalf("canary Pod 应停在 terminating，实际 %d 个", len(pods))
	}
	if after.Status.ObservedSpecHash != oldHash {
		t.Fatalf("observedSpecHash 被刷成 %q（原 %q）：abort 等待期间不刷基准",
			after.Status.ObservedSpecHash, oldHash)
	}
}

// abort 进行中（phase 没变、phaseReason=SpecConflict）那一轮，三个基准一个都不刷（12.7）。
func TestBaselineAbortInProgressRefreshesNothing(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.ConflictPolicy = v1alpha1.ConflictPolicyAbort
	cr.Spec.Replicas = 3
	cr.Status.Phase = v1alpha1.PhaseWarming
	cr.Status.ObservedSpecHash = "old-hash"
	cr.Status.ObservedReplicas = 1
	cr.Status.ObservedRetry = "old-retry"

	f := newStageFixture(t, cr)
	f.setStatus(func(st *v1alpha1.ModelRolloutStatus) {
		// abort 等待轮：阶段没变，只把原因写成 SpecConflict。
		st.PhaseReason = v1alpha1.ReasonSpecConflict
	})
	entered := f.get()
	entered.Status.PhaseReason = "" // 入口视图（本轮还没写）

	f.r.touchLastReconcile(f.ctx(), entered, ReconcileResult{Requeue: true, AfterSeconds: probeRetrySeconds})

	after := f.get()
	if after.Status.ObservedSpecHash != "old-hash" ||
		after.Status.ObservedReplicas != 1 || after.Status.ObservedRetry != "old-retry" {
		t.Fatalf("abort 进行中不该刷新任何基准: %+v", after.Status)
	}
}

// 从未落过 lastReconcileAt 的对象不能靠排队豁免逃过超时（3.3 第 5 步）。
func TestCheckTimeoutNoExemptionWithoutLastReconcileAt(t *testing.T) {
	cr := timeoutCR(v1alpha1.PhaseScaleOut, 700*time.Second, 0)
	cr.Status.LastReconcileAt = nil // 第一次处理：没有「排队」这回事

	got := mustCheck(t, cr, mustTime(t, baseTime), Progress{})
	if !got.TimedOut {
		t.Fatal("lastReconcileAt 为空时必须正常判超时，不能豁免")
	}
	if got.Exempted {
		t.Fatal("lastReconcileAt 为空时不该给排队豁免")
	}
}
