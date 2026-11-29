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

import (
	"context"
	"testing"
	"time"

	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/xxiron/model-rollout/api/v1alpha1"
	"github.com/xxiron/model-rollout/internal/clock"
	"github.com/xxiron/model-rollout/internal/pod"
)

// Route 是详细设计 4.1 的路由图。判定顺序是死的：
// 先看 retry，再看失败指纹，最后看指纹变没变。
// 顺序错了的后果：改了 retry 也被当成「指纹没变」落进稳态，Failed 永远出不来。

func TestRouteFirstCreateIsFirstDeploy(t *testing.T) {
	// 全新对象：没有任何基准。
	cr := newTestCR("t", "default")

	if got := mustRoute(t, cr); got != PathFirstDeploy {
		t.Fatalf("brand new CR routed to %s, want FirstDeploy", got)
	}
}

// spec 变了且不是改回 stable -> 发布。
func TestRouteSpecChangeIsRollout(t *testing.T) {
	cr := routedCR()
	cr.Spec.Revision = "sha256:new"

	if got := mustRoute(t, cr); got != PathRollout {
		t.Fatalf("spec change routed to %s, want Rollout", got)
	}
}

// 只改 replicas -> 扩缩容，不进发布路径（详细设计 4.8）。
func TestRouteReplicasOnlyIsScaling(t *testing.T) {
	cr := routedCR()
	cr.Spec.Replicas = 5

	if got := mustRoute(t, cr); got != PathScaling {
		t.Fatalf("replicas-only change routed to %s, want Scaling", got)
	}
}

// 什么都没变 -> 稳态。
func TestRouteNoChangeIsSteady(t *testing.T) {
	cr := routedCR()

	if got := mustRoute(t, cr); got != PathSteady {
		t.Fatalf("unchanged CR routed to %s, want Steady", got)
	}
}

// 指纹命中 lastFailedFingerprint -> 拦住，不重复发布（详细设计 4.1）。
func TestRouteBlockedFingerprint(t *testing.T) {
	cr := routedCR()
	cr.Spec.Revision = "sha256:failed"
	fp, err := SpecFingerprint(cr.Spec)
	if err != nil {
		t.Fatal(err)
	}
	cr.Status.LastFailedFingerprint = fp

	if got := mustRoute(t, cr); got != PathRollbackBlocked {
		t.Fatalf("blocked fingerprint routed to %s, want RollbackBlocked", got)
	}
}

// retry 变了要先清失败指纹，然后放行成正常发布——即使指纹还是那个失败版本。
// 这是 Failed 的软出口，写错的后果是用户改 retry 毫无反应。
func TestRouteRetryChangeClearsBlockedFingerprint(t *testing.T) {
	cr := routedCR()
	cr.Spec.Revision = "sha256:failed"
	fp, err := SpecFingerprint(cr.Spec)
	if err != nil {
		t.Fatal(err)
	}
	cr.Status.LastFailedFingerprint = fp

	// 用户改了 retry 注解。
	cr.Annotations = map[string]string{v1alpha1.AnnotationRetry: "please-retry"}

	got := mustRoute(t, cr)
	if got != PathRollout {
		t.Fatalf("retry change must clear the blocked fingerprint and route to Rollout, got %s", got)
	}
}

// revision 与 template 都改回 stable -> 人工回滚（详细设计 4.6）。
func TestRouteRevertToStableIsManualRollback(t *testing.T) {
	cr := routedCR()
	// 让 active 版本是新版本，spec 改回 stable 的 revision + template。
	cr.Spec.Revision = cr.Status.StableRevision
	// 把 observedSpecHash 设成「另一个版本」的指纹，模拟指纹变了。
	cr.Status.ObservedSpecHash = "some-other-fingerprint"

	if got := mustRoute(t, cr); got != PathManualRollback {
		t.Fatalf("revert-to-stable routed to %s, want ManualRollback", got)
	}
}

// Failed 收到 spec 变化 -> 回 Idle 重新判定（3.2：三个基准任一变化都算重启信号）。
func TestRouteFailedWithSpecChangeExitsToFirstDeploy(t *testing.T) {
	cr := routedCR()
	cr.Status.Phase = v1alpha1.PhaseFailed
	cr.Spec.Revision = "sha256:new"

	if got := mustRoute(t, cr); got != PathFirstDeploy {
		t.Fatalf("Failed + spec change routed to %s, want FirstDeploy (exit via Idle)", got)
	}
}

// Failed 且没有任何变化 -> 执行 4.7 的失败保留现场。
func TestRouteFailedWithoutChangeStays(t *testing.T) {
	cr := routedCR()
	cr.Status.Phase = v1alpha1.PhaseFailed

	if got := mustRoute(t, cr); got != PathSteady {
		t.Fatalf("Failed without change routed to %s, want Steady (4.7 retention)", got)
	}
}

// 回滚两阶段一律推进回滚，spec 变更只发 Event 不改路。
func TestRouteRollbackPhasesKeepRollingBack(t *testing.T) {
	for _, phase := range []v1alpha1.Phase{v1alpha1.PhaseRollingBack, v1alpha1.PhaseRebuilding} {
		cr := routedCR()
		cr.Status.Phase = phase
		cr.Spec.Revision = "sha256:third-version"

		if got := mustRoute(t, cr); got != PathManualRollback {
			t.Fatalf("%s routed to %s, want ManualRollback", phase, got)
		}
	}
}

// 进行中的阶段 spec 变了且已切流 -> 转回滚（不能 abort，删 canary 就是线上事故）。
func TestRouteInFlightSpecChangeAfterSwitchRollsBack(t *testing.T) {
	cr := routedCR()
	cr.Status.Phase = v1alpha1.PhaseAnalysis
	// 已切流：active 是新版本，selector 指向它，与 stable 不同。
	cr.Status.ActiveRelease = "canaryrelease"
	cr.Status.ServiceSelector = map[string]string{
		v1alpha1.LabelRelease: cr.Status.ActiveRelease,
	}
	cr.Spec.Revision = "sha256:new"

	if got := mustRoute(t, cr); got != PathManualRollback {
		t.Fatalf("post-switch spec change routed to %s, want ManualRollback", got)
	}
}

// 进行中的阶段 spec 变了但还没切流 -> 留在发布路径（abort 由 Step 按 conflictPolicy 处理）。
func TestRouteInFlightSpecChangeBeforeSwitchStaysRollout(t *testing.T) {
	cr := routedCR()
	cr.Status.Phase = v1alpha1.PhaseScaleOut
	cr.Status.ServiceSelector = map[string]string{
		v1alpha1.LabelRelease: cr.Status.StableRelease,
	}
	cr.Spec.Revision = "sha256:new"

	if got := mustRoute(t, cr); got != PathRollout {
		t.Fatalf("pre-switch spec change routed to %s, want Rollout", got)
	}
}

// ---- helpers ----

func mustRoute(t *testing.T, cr *v1alpha1.ModelRollout) Path {
	t.Helper()
	r := newRouterFor(cr)
	got, err := r.Route(context.Background(), cr)
	if err != nil {
		t.Fatalf("Route() error = %v", err)
	}
	return got
}

// routedCR 造一个「已经在稳态运行」的对象：stable 存在，基准都已对齐。
func routedCR() *v1alpha1.ModelRollout {
	cr := newTestCR("t", "default")

	// stable 的 revision 与当前 spec 一致，stableTemplate 与当前模板一致。
	tmpl := cr.Spec.Template
	cr.Status = v1alpha1.ModelRolloutStatus{
		Phase:            v1alpha1.PhaseIdle,
		StableRevision:   cr.Spec.Revision,
		StableRelease:    "stablerelease",
		ActiveRelease:    "stablerelease",
		StableTemplate:   &tmpl,
		ObservedReplicas: cr.Spec.Replicas,
		ObservedRetry:    "",
	}
	// 基准指纹与当前 spec 对齐。
	fp, err := SpecFingerprint(cr.Spec)
	if err != nil {
		panic(err)
	}
	cr.Status.ObservedSpecHash = fp
	// StableTemplateHash 的语义是 pod.TemplateContentHash(stableTemplate)，不是 spec 指纹：
	// 两者原像不同（前者只看模板内容、摘掉受管标签；后者是 revision + 模板哈希再 sha256），
	// 填错会让 stableRevisionOf 的 12.3 校验把一份没被改坏的 status 判成哈希对不上。
	parsed, err := v1alpha1.PodTemplateSpecOf(&tmpl)
	if err != nil || parsed == nil {
		panic("routedCR: 解析 spec.template 失败")
	}
	th, err := pod.TemplateContentHash(parsed)
	if err != nil {
		panic(err)
	}
	cr.Status.StableTemplateHash = th
	return cr
}

func newRouterFor(cr *v1alpha1.ModelRollout) *Reconciler {
	scheme := NewTestScheme()
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(cr).
		WithStatusSubresource(&v1alpha1.ModelRollout{}).
		Build()

	return &Reconciler{
		Client: c,
		Scheme: scheme,
		Clock:  clock.NewFake(mustTimeNoT(baseTime)),
		Status: &StatusStore{Client: c},
		Events: NewEventRecorder(record.NewFakeRecorder(100), func() time.Time { return mustTimeNoT(baseTime) }),
		SM:     StateMachine{},
	}
}

// mustTimeNoT 是不带 *testing.T 的版本，给测试构造器用。
func mustTimeNoT(s string) time.Time {
	parsed, _ := time.Parse(time.RFC3339, s)
	return parsed
}
