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

// 运行配置快照（详细设计 4.2）的意义是「回滚可重现」：
// 回滚读的是发布当时记下的 stableRuntime，不是回滚那一刻的 spec。
//
// 只存 Secret 引用是不够的：Secret 在发布期间被改过的话，
// 回滚会拿一套和当初不同的凭据去发布，而且没有任何迹象。
// 所以快照里存 token 的 sha256，回滚前比对。

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/xxiron/model-rollout/api/v1alpha1"
	"github.com/xxiron/model-rollout/internal/traffic"
)

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func tokenSecret(name, token string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fixtureNamespace},
		Data:       map[string][]byte{v1alpha1.AuthTokenKey: []byte(token)},
	}
}

// 进 Preflight 时把运行配置定格成快照，含 Secret 的哈希（不是明文）。
func TestPreflightSnapshotsRuntimeConfig(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	cr.Spec.Runtime.Model = "qwen-7b"
	cr.Spec.Runtime.AuthSecretRef = "qwen-token"
	cr.Status.Phase = v1alpha1.PhaseIdle

	f := newStageFixture(t, cr, testNode("n1", 80<<30, 2, 1), tokenSecret("qwen-token", "s3cret"))

	// finalizer + Idle -> Preflight
	f.reconcile()
	f.reconcile()

	got := f.get()
	if got.Status.Phase != v1alpha1.PhasePreflight {
		t.Fatalf("phase = %q，应为 Preflight", got.Status.Phase)
	}
	snap := got.Status.ActiveRuntime
	if snap == nil {
		t.Fatal("进 Preflight 要写 activeRuntime")
	}
	if snap.Model != "qwen-7b" || snap.AuthSecretRef != "qwen-token" {
		t.Fatalf("快照内容不对: %+v", snap)
	}
	if snap.Protocol != v1alpha1.ProtocolOpenAI {
		t.Fatalf("protocol = %q，应折成 %q", snap.Protocol, v1alpha1.ProtocolOpenAI)
	}
	if snap.AuthSecretHash != sha256Hex("s3cret") {
		t.Fatalf("authSecretHash 不是 token 的 sha256")
	}
}

// Secret 不存在时进不了 Preflight：拿不到凭据的发布只会卡在探测阶段。
func TestPreflightFailsWhenAuthSecretMissing(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	cr.Spec.Runtime.AuthSecretRef = "no-such-secret"
	cr.Status.Phase = v1alpha1.PhaseIdle

	f := newStageFixture(t, cr, testNode("n1", 80<<30, 2, 1))

	if err := f.r.enterPreflight(f.ctx(), f.get()); err == nil {
		t.Fatal("Secret 读不到时 enterPreflight 应当报错")
	}
	if got := f.get(); got.Status.ActiveRuntime != nil {
		t.Fatalf("Secret 读不到时不该留下半截快照: %+v", got.Status.ActiveRuntime)
	}
}

// promote 时快照一起转正：stableRuntime 就是 activeRuntime 的内容。
func TestPromoteCopiesRuntimeSnapshotToStable(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	release := makePublication(t, cr, cr.Spec.Revision)
	cr.Status.ActiveRuntime = &v1alpha1.RuntimeSnapshot{
		Protocol:       v1alpha1.ProtocolOpenAI,
		Model:          "qwen-7b",
		AuthSecretRef:  "qwen-token",
		AuthSecretHash: sha256Hex("s3cret"),
	}

	f := newStageFixture(t, cr)
	if err := f.r.promote(f.ctx(), f.get()); err != nil {
		t.Fatalf("promote: %v", err)
	}

	got := f.get()
	if got.Status.StableRelease != release {
		t.Fatalf("stableRelease = %q，应为 %q", got.Status.StableRelease, release)
	}
	if got.Status.StableRuntime == nil || got.Status.StableRuntime.Model != "qwen-7b" {
		t.Fatalf("stableRuntime = %+v，应复制自 activeRuntime", got.Status.StableRuntime)
	}
}

// 回滚前比对凭据：Secret 内容变了就明确失败，不静默用新凭据回滚。
func TestRollbackFailsWhenAuthSecretChanged(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	stable := makeStable(t, cr, cr.Spec.Revision)
	canary := makePublication(t, cr, "sha256:1122334455667788112233445566778811223344556677881122334455667788")
	cr.Status.Phase = v1alpha1.PhaseRollingBack
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, canary)
	cr.Status.StableRuntime = &v1alpha1.RuntimeSnapshot{
		Protocol:       v1alpha1.ProtocolOpenAI,
		AuthSecretRef:  "qwen-token",
		AuthSecretHash: sha256Hex("old-token"),
	}

	f := newStageFixture(t, cr, testNode("n1", 120<<30, 4, 1),
		testPod(cr, stable, 0, true, fixtureClock()),
		tokenSecret("qwen-token", "new-token"))

	if _, err := f.r.runRollingBack(f.ctx(), f.get()); err != nil {
		t.Fatalf("runRollingBack: %v", err)
	}

	after := f.get()
	if after.Status.Phase != v1alpha1.PhaseFailed {
		t.Fatalf("凭据变更时回滚应明确失败，phase = %q", after.Status.Phase)
	}
	if after.Status.PhaseReason != v1alpha1.ReasonAuthSecretChanged {
		t.Fatalf("phaseReason = %q，应为 %q", after.Status.PhaseReason, v1alpha1.ReasonAuthSecretChanged)
	}
	if !f.hasEvent(v1alpha1.ReasonAuthSecretChanged) {
		t.Fatalf("缺 %s 事件：%v", v1alpha1.ReasonAuthSecretChanged, f.events())
	}
}

// 凭据没变时回滚照常进行。
func TestRollbackProceedsWhenAuthSecretUnchanged(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	cr.Spec.TrafficShiftDelaySeconds = 0
	stable := makeStable(t, cr, cr.Spec.Revision)
	canary := makePublication(t, cr, "sha256:1122334455667788112233445566778811223344556677881122334455667788")
	cr.Status.Phase = v1alpha1.PhaseRollingBack
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, canary)
	cr.Status.ObservedReplicas = 1
	cr.Status.StableRuntime = &v1alpha1.RuntimeSnapshot{
		Protocol:       v1alpha1.ProtocolOpenAI,
		AuthSecretRef:  "qwen-token",
		AuthSecretHash: sha256Hex("s3cret"),
	}

	f := newStageFixture(t, cr, testNode("n1", 120<<30, 4, 1),
		testPod(cr, stable, 0, true, fixtureClock()),
		testPod(cr, canary, 0, true, fixtureClock()),
		tokenSecret("qwen-token", "s3cret"))

	if _, err := f.r.runRollingBack(f.ctx(), f.get()); err != nil {
		t.Fatalf("runRollingBack: %v", err)
	}

	if got := f.get(); got.Status.Phase == v1alpha1.PhaseFailed {
		t.Fatalf("凭据没变时不该失败，phaseReason=%q", got.Status.PhaseReason)
	}
}

// ctrlRequest 把测试用的 key 包成 Reconcile 的入参。
