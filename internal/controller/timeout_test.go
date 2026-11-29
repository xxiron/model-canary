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
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/xxiron/model-rollout/api/v1alpha1"
	"github.com/xxiron/model-rollout/internal/clock"
)

// CheckTimeout 是详细设计 3.3 的实现。它的判定顺序是死的，测试要逐条钉住。
//
// 几个必须成立的性质：
//   - 首次部署用 deployDeadlineSeconds，不看 progressDeadlineSeconds；
//   - Idle 和三个终态豁免；
//   - 排队豁免：now-lastReconcileAt 超过 progressDeadline 一半且 skips<3 -> 豁免；
//   - 豁免有次数上限，skips 到 3 就不再豁免；
//   - 有进展就不判超时。

const baseTime = "2026-11-07T12:00:00Z"

func TestCheckTimeoutExemptsIdleAndTerminal(t *testing.T) {
	for _, phase := range []v1alpha1.Phase{
		v1alpha1.PhaseIdle, v1alpha1.PhasePromoted,
		v1alpha1.PhaseRolledBack, v1alpha1.PhaseFailed,
	} {
		t.Run(string(phase), func(t *testing.T) {
			// 停了 10 小时，远超任何超时。
			cr := timeoutCR(phase, time.Hour*10, 0)
			now := mustTime(t, baseTime)

			got := mustCheck(t, cr, now, Progress{})
			if got.TimedOut {
				t.Fatalf("%s must be exempt from timeout checks", phase)
			}
		})
	}
}

// 首次部署用 deployDeadlineSeconds：从 rolloutStartedAt 起算，不是 progressDeadlineSeconds。
func TestCheckTimeoutFirstDeployUsesDeployDeadline(t *testing.T) {
	// deployDeadline 默认 1800 秒；progressDeadline 默认 600 秒。
	// 停了 900 秒：没到 deployDeadline，但早已超过 progressDeadline。
	// 如果实现误用 progressDeadline，会判超时。
	cr := firstDeployCR(v1alpha1.PhaseWarming, 900*time.Second)
	now := mustTime(t, baseTime)

	got := mustCheck(t, cr, now, Progress{})
	if got.TimedOut {
		t.Fatal("first deploy under deployDeadlineSeconds must not time out, even past progressDeadlineSeconds")
	}

	// 超过 deployDeadline 就要判，reason 是 ReadinessTimeout（详细设计 3.3）。
	cr = firstDeployCR(v1alpha1.PhaseWarming, 2000*time.Second)
	got = mustCheck(t, cr, now, Progress{})
	if !got.TimedOut {
		t.Fatal("first deploy past deployDeadlineSeconds must time out")
	}
	if got.Reason != v1alpha1.ReasonReadinessTimeout {
		t.Fatalf("first deploy timeout reason = %q, want %s", got.Reason, v1alpha1.ReasonReadinessTimeout)
	}
}

// 有进展就不判超时。
func TestCheckTimeoutProgressSkipsVerdict(t *testing.T) {
	cr := timeoutCR(v1alpha1.PhaseScaleOut, time.Hour, 0)
	now := mustTime(t, baseTime)

	got := mustCheck(t, cr, now, Progress{PodReadinessDelta: true})
	if got.TimedOut {
		t.Fatal("a round with progress must not time out")
	}
}

// 阶段无进展超过 progressDeadlineSeconds 就要判。
func TestCheckTimeoutStageStalled(t *testing.T) {
	cr := timeoutCR(v1alpha1.PhaseScaleOut, 700*time.Second, 0)
	// lastReconcileAt 设为刚刚，保证不是排队豁免的场景。
	cr.Status.LastReconcileAt = mustMetaTime(t, baseTime)
	now := mustTime(t, baseTime)

	got := mustCheck(t, cr, now, Progress{})
	if !got.TimedOut {
		t.Fatal("stalled stage past progressDeadlineSeconds must time out")
	}
	if got.Reason != v1alpha1.ReasonTimeout {
		t.Fatalf("reason = %q, want %s", got.Reason, v1alpha1.ReasonTimeout)
	}
}

// 排队豁免：now 减 lastReconcileAt 超过 progressDeadlineSeconds 的一半，
// 说明是排队不是卡住，本轮不判超时并要求调用方推进 lastProgressAt（详细设计 3.3）。
func TestCheckTimeoutQueueExemption(t *testing.T) {
	cr := timeoutCR(v1alpha1.PhaseScaleOut, 700*time.Second, 0)
	// 上一轮是 400 秒前处理的：超过 600/2=300，判定为排队。
	cr.Status.LastReconcileAt = mustMetaTime(t, "2026-11-07T11:53:20Z")
	now := mustTime(t, baseTime)

	got := mustCheck(t, cr, now, Progress{})
	if got.TimedOut {
		t.Fatal("a skipped round must be exempted, not timed out")
	}
	if !got.Exempted {
		t.Fatal("Exempted must be set so the caller can bump lastProgressAt and reconcileSkips")
	}
}

// 豁免有次数上限：reconcileSkips 到 3 之后不再豁免，正常判超时（详细设计 3.3）。
func TestCheckTimeoutExemptionHasLimit(t *testing.T) {
	cr := timeoutCR(v1alpha1.PhaseScaleOut, 700*time.Second, 3)
	cr.Status.LastReconcileAt = mustMetaTime(t, "2026-11-07T11:53:20Z")
	now := mustTime(t, baseTime)

	got := mustCheck(t, cr, now, Progress{})
	if !got.TimedOut {
		t.Fatal("queue exemption must stop after 3 skips")
	}
	if got.Exempted {
		t.Fatal("Exempted must not be set once the skip budget is spent")
	}
}

// 总超时 rolloutTimeoutSeconds 优先于阶段超时。
func TestCheckTimeoutOverallTimeout(t *testing.T) {
	cr := timeoutCR(v1alpha1.PhaseTrafficShift, 100*time.Second, 0)
	cr.Status.LastReconcileAt = mustMetaTime(t, baseTime)
	// 整次发布已经跑了 2 小时。
	cr.Status.RolloutStartedAt = mustMetaTime(t, "2026-11-07T10:00:00Z")
	now := mustTime(t, baseTime)

	got := mustCheck(t, cr, now, Progress{})
	if !got.TimedOut {
		t.Fatal("overall rollout timeout must fire")
	}
	if got.Reason != v1alpha1.ReasonTimeout {
		t.Fatalf("reason = %q, want %s", got.Reason, v1alpha1.ReasonTimeout)
	}
}

// Analysis 且关掉自动回滚时，超时的 reason 是 AnalysisFailed，不是 Timeout
// （详细设计 3.3 的 G1 分支）。
func TestCheckTimeoutAnalysisWithoutAutoRollback(t *testing.T) {
	cr := timeoutCR(v1alpha1.PhaseAnalysis, 700*time.Second, 0)
	cr.Spec.AutoRollback = false
	cr.Status.LastReconcileAt = mustMetaTime(t, baseTime)
	now := mustTime(t, baseTime)

	got := mustCheck(t, cr, now, Progress{})
	if !got.TimedOut {
		t.Fatal("stalled analysis must time out")
	}
	if got.Reason != v1alpha1.ReasonAnalysisFailed {
		t.Fatalf("reason = %q, want %s", got.Reason, v1alpha1.ReasonAnalysisFailed)
	}
}

// 开着自动回滚的 Analysis 超时，reason 走普通的 Timeout（调用方据此转回滚）。
func TestCheckTimeoutAnalysisWithAutoRollback(t *testing.T) {
	cr := timeoutCR(v1alpha1.PhaseAnalysis, 700*time.Second, 0)
	cr.Spec.AutoRollback = true
	cr.Status.LastReconcileAt = mustMetaTime(t, baseTime)

	got := mustCheck(t, cr, mustTime(t, baseTime), Progress{})
	if !got.TimedOut {
		t.Fatal("stalled analysis must time out")
	}
	if got.Reason != v1alpha1.ReasonTimeout {
		t.Fatalf("reason = %q, want %s", got.Reason, v1alpha1.ReasonTimeout)
	}
}

// 时长为空的字段要兜住（详细设计 3.3 末段）：phaseStartedAt 为空取 lastReconcileAt，
// 不兜的话空值会被当成「时间到了」，把正常发布推进 Failed。
func TestCheckTimeoutToleratesEmptyTimestamps(t *testing.T) {
	cr := &v1alpha1.ModelRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "t", Namespace: "default"},
		Spec:       defaultSpec(),
		Status: v1alpha1.ModelRolloutStatus{
			Phase: v1alpha1.PhaseScaleOut,
			// 所有时间字段都是 nil。
		},
	}

	got := mustCheck(t, cr, mustTime(t, baseTime), Progress{})
	if got.TimedOut {
		t.Fatal("empty timestamps must not be treated as 'deadline reached'")
	}
}

// 时钟必须来自注入的 Clock，不能直接调 time.Now。
func TestCheckTimeoutUsesInjectedClock(t *testing.T) {
	cr := timeoutCR(v1alpha1.PhaseScaleOut, 700*time.Second, 0)
	cr.Status.LastReconcileAt = mustMetaTime(t, baseTime)

	fake := clock.NewFake(mustTime(t, baseTime))
	r := newTestReconcilerWithClock(fake)

	got, err := r.CheckTimeout(cr, fake.Now(), Progress{})
	if err != nil {
		t.Fatal(err)
	}
	if !got.TimedOut {
		t.Fatal("must time out based on the injected clock")
	}

	// 把假时钟拨到「阶段才停了 100 秒」的位置，同样的对象不该再判超时。
	// 注意不能只拨回 60 秒：三个时间戳都是 baseTime-700s，拨到 baseTime-60s 时
	// 间隔仍有 640s > progressDeadline(600s)，结论不会翻转。
	fake.Set(mustTime(t, "2026-11-07T11:50:00Z")) // baseTime-600s → 间隔 100s
	got, err = r.CheckTimeout(cr, fake.Now(), Progress{})
	if err != nil {
		t.Fatal(err)
	}
	if got.TimedOut {
		t.Fatal("verdict must follow the injected clock, not wall time")
	}
}

// ---- helpers ----

func mustCheck(t *testing.T, cr *v1alpha1.ModelRollout, now time.Time, p Progress) TimeoutVerdict {
	t.Helper()
	r := newTestReconcilerWithClock(clock.NewFake(now))
	got, err := r.CheckTimeout(cr, now, p)
	if err != nil {
		t.Fatalf("CheckTimeout() error = %v", err)
	}
	return got
}

func newTestReconcilerWithClock(c clock.Clock) *Reconciler {
	return &Reconciler{Clock: c, SM: StateMachine{}}
}

// timeoutCR 造一个「阶段已经停了 stalled 那么久」的对象。
func timeoutCR(phase v1alpha1.Phase, stalled time.Duration, skips int32) *v1alpha1.ModelRollout {
	start, _ := time.Parse(time.RFC3339, baseTime)
	start = start.Add(-stalled)
	return &v1alpha1.ModelRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "t", Namespace: "default"},
		Spec:       defaultSpec(),
		Status: v1alpha1.ModelRolloutStatus{
			Phase:              phase,
			PhaseStartedAt:     timePtr(start),
			LastProgressAt:     timePtr(start),
			LastReconcileAt:    timePtr(start),
			RolloutStartedAt:   timePtr(start),
			ReconcileSkips:     skips,
			StableRevision:     "sha256:stable",
			ObservedSpecHash:   "hash",
			ObservedReplicas:   1,
		},
	}
}

// firstDeployCR 造一个首部署中的对象：stableRevision 为空，只有 rolloutStartedAt 有值。
func firstDeployCR(phase v1alpha1.Phase, elapsed time.Duration) *v1alpha1.ModelRollout {
	start, _ := time.Parse(time.RFC3339, baseTime)
	start = start.Add(-elapsed)
	return &v1alpha1.ModelRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "t", Namespace: "default"},
		Spec:       defaultSpec(),
		Status: v1alpha1.ModelRolloutStatus{
			Phase:            phase,
			PhaseStartedAt:   timePtr(start),
			LastProgressAt:   timePtr(start),
			LastReconcileAt:  timePtr(start),
			RolloutStartedAt: timePtr(start),
		},
	}
}

func timePtr(t time.Time) *metav1.Time {
	mt := metav1.NewTime(t)
	return &mt
}

func mustTime(t *testing.T, s string) time.Time {
	t.Helper()
	parsed, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatalf("parse %q: %v", s, err)
	}
	return parsed
}

// mustMetaTime 返回 *metav1.Time，因为 status 里的时间字段都是指针。
func mustMetaTime(t *testing.T, s string) *metav1.Time {
	v := mustTime(t, s)
	mt := metav1.NewTime(v)
	return &mt
}
