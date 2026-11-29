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

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)

// CR2 #11：AppendHistory 必须幂等。
//
// 调用方的顺序是「先 append history，再 patch active*/phase」，任何一步失败后重入
// 都会再 append 一条。历史上限只有 5 条，一次发布重复两三次就能把真正的历史挤掉，
// 「这个版本到底发了几次」完全不可信。
func TestAppendHistoryIsIdempotent(t *testing.T) {
	ctx := context.Background()
	cr := newTestCR("t", "default")

	c := fake.NewClientBuilder().
		WithScheme(NewTestScheme()).
		WithObjects(cr).
		WithStatusSubresource(&v1alpha1.ModelRollout{}).
		Build()

	store := &StatusStore{Client: c}
	key := types.NamespacedName{Name: "t", Namespace: "default"}
	now := mustTime(t, baseTime)

	rec := v1alpha1.RevisionRecord{
		Revision: "sha256:aaa",
		Phase:    v1alpha1.PhasePromoted,
		Result:   v1alpha1.ResultSucceeded,
	}

	// 重放 4 次同一条记录。
	for i := 0; i < 4; i++ {
		if err := store.AppendHistory(ctx, key, rec, now); err != nil {
			t.Fatal(err)
		}
	}

	got, err := store.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Status.RevisionHistory) != 1 {
		t.Fatalf("history 长度 = %d，重放同一条记录只能留 1 条", len(got.Status.RevisionHistory))
	}
}

// 不同版本 / 不同阶段的记录必须都能留下。
func TestAppendHistoryKeepsDistinctRecords(t *testing.T) {
	ctx := context.Background()
	cr := newTestCR("t", "default")

	c := fake.NewClientBuilder().
		WithScheme(NewTestScheme()).
		WithObjects(cr).
		WithStatusSubresource(&v1alpha1.ModelRollout{}).
		Build()

	store := &StatusStore{Client: c}
	key := types.NamespacedName{Name: "t", Namespace: "default"}
	now := mustTime(t, baseTime)

	records := []v1alpha1.RevisionRecord{
		{Revision: "sha256:aaa", Phase: v1alpha1.PhasePromoted, Result: v1alpha1.ResultSucceeded},
		{Revision: "sha256:bbb", Phase: v1alpha1.PhasePromoted, Result: v1alpha1.ResultSucceeded},
		{Revision: "sha256:ccc", Phase: v1alpha1.PhaseFailed, Result: v1alpha1.ResultFailed},
	}
	for _, r := range records {
		if err := store.AppendHistory(ctx, key, r, now); err != nil {
			t.Fatal(err)
		}
	}

	got, err := store.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Status.RevisionHistory) != 3 {
		t.Fatalf("history 长度 = %d，三条不同记录都该留下", len(got.Status.RevisionHistory))
	}
}

// FinishedAt 必须来自注入的时钟，不能用 metav1.Now()：
// envtest 快进假时钟时，它要和 StartedAt 落在同一条时间轴上。
func TestAppendHistoryUsesInjectedClock(t *testing.T) {
	ctx := context.Background()
	cr := newTestCR("t", "default")

	c := fake.NewClientBuilder().
		WithScheme(NewTestScheme()).
		WithObjects(cr).
		WithStatusSubresource(&v1alpha1.ModelRollout{}).
		Build()

	store := &StatusStore{Client: c}
	key := types.NamespacedName{Name: "t", Namespace: "default"}
	fixed := mustTime(t, baseTime)

	if err := store.AppendHistory(ctx, key, v1alpha1.RevisionRecord{Revision: "r"}, fixed); err != nil {
		t.Fatal(err)
	}
	got, err := store.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	fin := got.Status.RevisionHistory[0].FinishedAt
	if fin == nil {
		t.Fatal("FinishedAt 必须被填上")
	}
	if !fin.Time.Equal(fixed) {
		t.Fatalf("FinishedAt = %v，应该等于注入的时钟 %v", fin.Time, fixed)
	}
}

// ---- Event 去重（CR2 #12） ----

// 去重键必须带 namespace：两个 namespace 的同名 CR 不能互相压制事件。
func TestEventDedupIsPerNamespace(t *testing.T) {
	rec := &nsCountingRecorder{}
	now := mustTime(t, baseTime)
	er := NewEventRecorder(rec, func() time.Time { return now })

	a := newTestCR("same-name", "ns-a")
	b := newTestCR("same-name", "ns-b")

	_ = er.EmitWarning(a, v1alpha1.ReasonCapacityInsufficient, "x")
	_ = er.EmitWarning(b, v1alpha1.ReasonCapacityInsufficient, "x")

	if rec.count() != 2 {
		t.Fatalf("发了 %d 条，两个 namespace 的同名对象各该发一条", rec.count())
	}
}

// 去重表不能无界增长：过期的条目要在 shouldEmit 里被清掉。
func TestEventDedupMapDoesNotGrow(t *testing.T) {
	rec := &nsCountingRecorder{}
	now := mustTime(t, baseTime)
	er := NewEventRecorder(rec, func() time.Time { return now })

	// 造 50 个不同的对象各发一条。
	for i := 0; i < 50; i++ {
		cr := newTestCR("cr-"+string(rune('a'+i%26))+"-"+string(rune('0'+i/26)), "default")
		_ = er.EmitWarning(cr, v1alpha1.ReasonTimeout, "x")
	}

	er.mu.Lock()
	sizeBefore := len(er.last)
	er.mu.Unlock()
	if sizeBefore == 0 {
		t.Fatal("去重表应该有条目")
	}

	// 推进超过去重窗口，再发一条：旧条目应该被清掉。
	now = now.Add(2 * eventDedupWindow)
	_ = er.EmitWarning(newTestCR("fresh", "default"), v1alpha1.ReasonTimeout, "y")

	er.mu.Lock()
	sizeAfter := len(er.last)
	er.mu.Unlock()
	if sizeAfter >= sizeBefore {
		t.Fatalf("去重表没有清理：之前 %d 条，推进时钟后还有 %d 条", sizeBefore, sizeAfter)
	}
}

// nsCountingRecorder 记录发出了几条事件。
type nsCountingRecorder struct {
	mu     sync.Mutex
	events []string
}

func (c *nsCountingRecorder) Event(obj runtime.Object, _ string, reason string, _ string) {
	acc, err := meta.Accessor(obj)
	name := ""
	ns := ""
	if err == nil {
		name = acc.GetName()
		ns = acc.GetNamespace()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, ns+"/"+name+"/"+reason)
}

func (c *nsCountingRecorder) Eventf(obj runtime.Object, eventtype, reason, messageFmt string, args ...any) {
	c.Event(obj, eventtype, reason, messageFmt)
}

func (c *nsCountingRecorder) AnnotatedEventf(obj runtime.Object, _ map[string]string, eventtype, reason, messageFmt string, args ...any) {
	c.Event(obj, eventtype, reason, messageFmt)
}

func (c *nsCountingRecorder) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.events)
}
