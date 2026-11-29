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
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)

// ---- StatusStore ----

// status 只能按字段级 patch 写：整对象覆盖会把同一轮并行算出的采样进度和计数器清掉
// （详细设计 6.3）。
func TestStatusStorePatchesOnlyMutatedFields(t *testing.T) {
	ctx := context.Background()
	cr := newTestCR("t", "default")
	cr.Status.AnalysisState = &v1alpha1.AnalysisState{ValidSamples: 7, OverLimitStreak: 2}
	cr.Status.Phase = v1alpha1.PhaseAnalysis
	cr.Status.RetryCount = 3

	scheme := NewTestScheme()
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(cr).
		WithStatusSubresource(&v1alpha1.ModelRollout{}).
		Build()

	store := &StatusStore{Client: c}
	key := types.NamespacedName{Name: "t", Namespace: "default"}

	// 只改 phase，别的字段一个都不碰。
	if err := store.Patch(ctx, key, func(st *v1alpha1.ModelRolloutStatus) {
		st.Phase = v1alpha1.PhasePromoted
	}); err != nil {
		t.Fatal(err)
	}

	got, err := store.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != v1alpha1.PhasePromoted {
		t.Fatalf("phase = %q, want Promoted", got.Status.Phase)
	}
	// 这三项必须原样保留——它们是同一轮里另外算出来的。
	if got.Status.AnalysisState == nil || got.Status.AnalysisState.ValidSamples != 7 {
		t.Fatalf("analysisState was clobbered: %+v", got.Status.AnalysisState)
	}
	if got.Status.RetryCount != 3 {
		t.Fatalf("retryCount = %d, want 3 (must not be clobbered)", got.Status.RetryCount)
	}
}

// AppendHistory 超过 5 条丢最早（详细设计 12.7）。
func TestStatusStoreAppendHistoryCapsAtFive(t *testing.T) {
	ctx := context.Background()
	cr := newTestCR("t", "default")

	c := fake.NewClientBuilder().
		WithScheme(NewTestScheme()).
		WithObjects(cr).
		WithStatusSubresource(&v1alpha1.ModelRollout{}).
		Build()

	store := &StatusStore{Client: c}
	key := types.NamespacedName{Name: "t", Namespace: "default"}

	for i := 0; i < 8; i++ {
		rec := v1alpha1.RevisionRecord{
			Revision: "rev-" + string(rune('a'+i)),
			Result:   v1alpha1.ResultSucceeded,
		}
		if err := store.AppendHistory(ctx, key, rec, mustTime(t, baseTime)); err != nil {
			t.Fatal(err)
		}
	}

	got, err := store.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Status.RevisionHistory) != v1alpha1.MaxRevisionHistory {
		t.Fatalf("history length = %d, want %d", len(got.Status.RevisionHistory), v1alpha1.MaxRevisionHistory)
	}
	// 丢的是最早的：留下 d,e,f,g,h 这 5 条。
	if got.Status.RevisionHistory[0].Revision != "rev-d" {
		t.Fatalf("oldest kept record = %q, want rev-d", got.Status.RevisionHistory[0].Revision)
	}
	if got.Status.RevisionHistory[len(got.Status.RevisionHistory)-1].Revision != "rev-h" {
		t.Fatalf("newest record = %q, want rev-h", got.Status.RevisionHistory[len(got.Status.RevisionHistory)-1].Revision)
	}
}

// AppendHistory 没给 FinishedAt 时要补上当前时刻。
func TestStatusStoreAppendHistoryFillsFinishedAt(t *testing.T) {
	ctx := context.Background()
	cr := newTestCR("t", "default")

	c := fake.NewClientBuilder().
		WithScheme(NewTestScheme()).
		WithObjects(cr).
		WithStatusSubresource(&v1alpha1.ModelRollout{}).
		Build()

	store := &StatusStore{Client: c}
	key := types.NamespacedName{Name: "t", Namespace: "default"}

	if err := store.AppendHistory(ctx, key, v1alpha1.RevisionRecord{Revision: "r", Result: v1alpha1.ResultFailed}, mustTime(t, baseTime)); err != nil {
		t.Fatal(err)
	}
	got, err := store.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status.RevisionHistory[0].FinishedAt == nil {
		t.Fatal("FinishedAt must be filled when the caller omits it")
	}
}

// ---- EventRecorder ----

// 同一个对象同一 reason 在 5 分钟内只发一次（详细设计 9.1）。
func TestEventRecorderDeduplicatesWithinWindow(t *testing.T) {
	rec := &countingRecorder{}
	now := mustTime(t, baseTime)
	er := NewEventRecorder(rec, func() time.Time { return now })

	obj := newTestCR("t", "default")
	for i := 0; i < 5; i++ {
		if err := er.EmitWarning(obj, v1alpha1.ReasonCapacityInsufficient, "no room"); err != nil {
			t.Fatal(err)
		}
	}
	if rec.count() != 1 {
		t.Fatalf("emitted %d times within the window, want 1", rec.count())
	}

	// 窗口过去之后再发一次，应该放行。
	now = now.Add(6 * time.Minute)
	if err := er.EmitWarning(obj, v1alpha1.ReasonCapacityInsufficient, "still no room"); err != nil {
		t.Fatal(err)
	}
	if rec.count() != 2 {
		t.Fatalf("emitted %d times after the window, want 2", rec.count())
	}
}

// 不同 reason 互不影响。
func TestEventRecorderDifferentReasonsAreIndependent(t *testing.T) {
	rec := &countingRecorder{}
	now := mustTime(t, baseTime)
	er := NewEventRecorder(rec, func() time.Time { return now })

	obj := newTestCR("t", "default")
	_ = er.EmitWarning(obj, v1alpha1.ReasonCapacityInsufficient, "a")
	_ = er.EmitWarning(obj, v1alpha1.ReasonNodeCapacityUnknown, "b")
	_ = er.EmitWarning(obj, v1alpha1.ReasonTimeout, "c")

	if rec.count() != 3 {
		t.Fatalf("emitted %d events, want 3", rec.count())
	}
}

// 不同对象的同一个 reason 互不影响。
func TestEventRecorderPerObjectDedup(t *testing.T) {
	rec := &countingRecorder{}
	now := mustTime(t, baseTime)
	er := NewEventRecorder(rec, func() time.Time { return now })

	_ = er.EmitWarning(newTestCR("a", "default"), v1alpha1.ReasonCapacityInsufficient, "x")
	_ = er.EmitWarning(newTestCR("b", "default"), v1alpha1.ReasonCapacityInsufficient, "x")

	if rec.count() != 2 {
		t.Fatalf("emitted %d events, want 2 (dedup must be per object)", rec.count())
	}
}

// 去重要并发安全：Reconciler 里可能有多个 goroutine 触发。
func TestEventRecorderIsConcurrencySafe(t *testing.T) {
	rec := &countingRecorder{}
	now := mustTime(t, baseTime)
	er := NewEventRecorder(rec, func() time.Time { return now })

	obj := newTestCR("t", "default")
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = er.EmitWarning(obj, v1alpha1.ReasonTimeout, "x")
		}()
	}
	wg.Wait()

	if rec.count() != 1 {
		t.Fatalf("emitted %d events under concurrency, want 1", rec.count())
	}
}

// countingRecorder 是只计数的 EventRecorder，检查发了几条。
type countingRecorder struct {
	mu     sync.Mutex
	events []string
}

func (c *countingRecorder) Event(_ runtime.Object, _ string, reason string, _ string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, reason)
}

func (c *countingRecorder) Eventf(obj runtime.Object, eventtype, reason, messageFmt string, args ...any) {
	c.Event(obj, eventtype, reason, messageFmt)
}

func (c *countingRecorder) AnnotatedEventf(obj runtime.Object, _ map[string]string, eventtype, reason, messageFmt string, args ...any) {
	c.Event(obj, eventtype, reason, messageFmt)
}

func (c *countingRecorder) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.events)
}

var _ record.EventRecorder = (*countingRecorder)(nil)

// 让 fake client 的 status 子资源生效需要 scheme 里注册类型，NewTestScheme 已经做了。
var _ = corev1.Event{}
var _ = metav1.Now
