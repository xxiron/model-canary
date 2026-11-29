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

package pod

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)

// testNow 是固定的测试时刻，避免 LastTransitionTime 随真实时间漂移。
var testNow = time.Date(2026, 2, 1, 12, 0, 0, 0, time.UTC)

// newManagerForTest 用 controller-runtime 的 fake client 组一个 Manager。
// Pod 的 status 是真集群里的子资源，这里同样开 WithStatusSubresource，保证
// PatchPodCondition 走的是 status 子资源路径。
func newManagerForTest(t *testing.T, objs ...client.Object) (*Manager, client.Client) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("register corev1 scheme: %v", err)
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&corev1.Pod{}).
		WithObjects(objs...).
		Build()
	return &Manager{
		Client:      c,
		Namespace:   "default",
		Name:        "demo",
		MemoryBytes: 8 << 30,
		Now:         func() time.Time { return testNow },
	}, c
}

// testRevision 造一个 ModelRevision。release 是部署单元短哈希，shortHash 是 revision 短哈希，
// 两者故意取不同值，任何混用都会在断言里暴露（详细设计 2.3）。
func testRevision(release string) v1alpha1.ModelRevision {
	return v1alpha1.ModelRevision{
		Digest:       "sha256:deadbeefdeadbeef",
		ShortHash:    "abcdef123456",
		Release:      release,
		TemplateHash: "0123456789abcdef0123456789abcdef",
	}
}

// testTemplate 造一个最小模板，容器镜像可替换。
func testTemplate(image string) corev1.PodTemplateSpec {
	return corev1.PodTemplateSpec{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "vllm", Image: image}},
		},
	}
}

// testPod 造一个逻辑位置为 {release}/{index} 的 Pod，名字按 2.4 的格式拼。
func testPod(release string, index int32, created time.Time, conds ...corev1.PodCondition) *corev1.Pod {
	p := podForTest(PodName("demo", release, index), map[string]string{
		v1alpha1.LabelName:     "demo",
		v1alpha1.LabelRevision: "aaaaaaaaaaaa",
		v1alpha1.LabelRelease:  release,
	})
	p.CreationTimestamp = metav1.NewTime(created)
	if len(conds) > 0 {
		p.Status.Conditions = append([]corev1.PodCondition(nil), conds...)
	}
	return p
}

// gateCond 造一条 readinessGate 的 condition（详细设计 5.2）。
func gateCond(status corev1.ConditionStatus, reason string) corev1.PodCondition {
	return corev1.PodCondition{
		Type:   corev1.PodConditionType(v1alpha1.ProbePassedCondition),
		Status: status,
		Reason: reason,
	}
}

func listPods(t *testing.T, c client.Client) []corev1.Pod {
	t.Helper()
	var list corev1.PodList
	if err := c.List(context.Background(), &list, client.InNamespace("default")); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	return list.Items
}

func mustGetPod(t *testing.T, c client.Client, release string, index int32) *corev1.Pod {
	t.Helper()
	var p corev1.Pod
	key := client.ObjectKey{Namespace: "default", Name: PodName("demo", release, index)}
	if err := c.Get(context.Background(), key, &p); err != nil {
		t.Fatalf("get pod %s/%d: %v", release, index, err)
	}
	return &p
}

func requirePodAbsent(t *testing.T, c client.Client, release string, index int32) {
	t.Helper()
	var p corev1.Pod
	key := client.ObjectKey{Namespace: "default", Name: PodName("demo", release, index)}
	err := c.Get(context.Background(), key, &p)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("pod %s/%d 应已删除，Get 返回 %v", release, index, err)
	}
}

func requireSlotOrder(t *testing.T, got, want []v1alpha1.Slot) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("删除位置数不符: got=%v want=%v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("删除顺序在第 %d 位不符: got=%v want=%v", i, got, want)
		}
	}
}

// ---------------------------------------------------------------------------
// EnsureReplicas（详细设计 4.2 / 4.3 / 4.8 / 4.9）
// ---------------------------------------------------------------------------

// 建 Pod 要写三个标签、三个注解、nodeAffinity；同名对象已存在就跳过（4.9）。
func TestEnsureReplicasCreatesMissingPodsWithOwnedMetadata(t *testing.T) {
	tmpl := testTemplate("vllm:new")
	tmpl.Labels = map[string]string{
		"team":                 "inference",
		v1alpha1.LabelRelease:  "stale-release",
		v1alpha1.LabelRevision: "stale-revision",
	}
	tmpl.Annotations = map[string]string{"user-annotation": "keep"}

	// 4.9 的场景：apiserver 里对象还在，只是状态没上报（这里连 status 都为空），不能重建。
	existing := testPod("rel-a", 0, testNow.Add(-time.Hour))

	m, c := newManagerForTest(t, existing)
	rev := testRevision("rel-a")
	placements := []Placement{
		{Slot: v1alpha1.Slot{Release: "rel-a", Index: 0}, Node: "node-a"},
		{Slot: v1alpha1.Slot{Release: "rel-a", Index: 1}, Node: "node-b"},
	}

	if err := m.EnsureReplicas(context.Background(), rev, tmpl, 2, placements); err != nil {
		t.Fatalf("EnsureReplicas: %v", err)
	}

	if pods := listPods(t, c); len(pods) != 2 {
		t.Fatalf("期望 2 个 Pod（已存在的 1 个 + 新建的 1 个），实际 %d 个", len(pods))
	}

	created := mustGetPod(t, c, "rel-a", 1)

	// 三个标签强制覆盖模板里的旧值（2.3）。
	if created.Labels[v1alpha1.LabelName] != "demo" {
		t.Errorf("LabelName=%q，期望 demo", created.Labels[v1alpha1.LabelName])
	}
	if created.Labels[v1alpha1.LabelRevision] != rev.ShortHash {
		t.Errorf("LabelRevision=%q，期望 %q（revision 短哈希，不是 release）", created.Labels[v1alpha1.LabelRevision], rev.ShortHash)
	}
	if created.Labels[v1alpha1.LabelRelease] != "rel-a" {
		t.Errorf("LabelRelease=%q，期望 rel-a", created.Labels[v1alpha1.LabelRelease])
	}
	if created.Labels["team"] != "inference" {
		t.Errorf("用户标签被覆盖: %v", created.Labels)
	}

	// 三个注解：revision-full、template-hash、memory-bytes（2.3）。
	if got := created.Annotations[v1alpha1.AnnotationRevisionFull]; got != rev.Digest {
		t.Errorf("revision-full=%q，期望完整 digest %q", got, rev.Digest)
	}
	if got := created.Annotations[v1alpha1.AnnotationTemplateHash]; got != rev.TemplateHash {
		t.Errorf("template-hash=%q，期望 %q", got, rev.TemplateHash)
	}
	if got := created.Annotations[v1alpha1.AnnotationMemoryBytes]; got != "8589934592" {
		t.Errorf("memory-bytes=%q，期望 8589934592", got)
	}
	if created.Annotations["user-annotation"] != "keep" {
		t.Errorf("用户注解被覆盖: %v", created.Annotations)
	}

	// nodeAffinity 钉到 placement 给的节点（5.1 的 assignments 是逐副本分配）。
	na := created.Spec.Affinity
	if na == nil || na.NodeAffinity == nil || na.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		t.Fatalf("新建 Pod 缺少 required nodeAffinity: %+v", created.Spec.Affinity)
	}
	terms := na.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	if len(terms) != 1 || len(terms[0].MatchExpressions) != 1 {
		t.Fatalf("nodeAffinity 形状不符: %+v", terms)
	}
	expr := terms[0].MatchExpressions[0]
	if expr.Key != corev1.LabelHostname || expr.Operator != corev1.NodeSelectorOpIn ||
		len(expr.Values) != 1 || expr.Values[0] != "node-b" {
		t.Errorf("nodeAffinity 未指向 node-b: %+v", expr)
	}
	if created.Spec.Containers[0].Image != "vllm:new" {
		t.Errorf("容器镜像=%q，期望来自 template 的 vllm:new", created.Spec.Containers[0].Image)
	}

	// 已存在的 Pod 原样保留，不能被 EnsureReplicas 改标签或改规格（4.9）。
	kept := mustGetPod(t, c, "rel-a", 0)
	if kept.Spec.Affinity != nil {
		t.Errorf("已存在的 Pod 被改了 nodeAffinity: %+v", kept.Spec.Affinity)
	}
	if len(kept.Spec.Containers) != 0 {
		t.Errorf("已存在的 Pod 被改了规格: %+v", kept.Spec.Containers)
	}
	if kept.Labels[v1alpha1.LabelRevision] != "aaaaaaaaaaaa" {
		t.Errorf("已存在的 Pod 标签被改写: %v", kept.Labels)
	}
}

// 建前先按名字 Get：同名对象在 apiserver 里但标签被改坏（List 看不到）时也必须跳过（4.9）。
func TestEnsureReplicasSkipsExistingObjectNotInList(t *testing.T) {
	// 名字已经是 demo/rel-b/1，但 release 标签丢了，按 release 的 List 不会返回它。
	orphan := podForTest(PodName("demo", "rel-b", 1), map[string]string{
		v1alpha1.LabelName: "demo",
	})
	orphan.Spec.Containers = []corev1.Container{{Name: "vllm", Image: "vllm:orphan"}}

	m, c := newManagerForTest(t, orphan)
	rev := testRevision("rel-b")
	placements := []Placement{
		{Slot: v1alpha1.Slot{Release: "rel-b", Index: 0}, Node: "node-a"},
		{Slot: v1alpha1.Slot{Release: "rel-b", Index: 1}, Node: "node-b"},
	}

	if err := m.EnsureReplicas(context.Background(), rev, testTemplate("vllm:new"), 2, placements); err != nil {
		t.Fatalf("EnsureReplicas: %v", err)
	}

	// 只新建了 slot 0；slot 1 被 Get 跳过，没有第二个同名对象。
	if pods := listPods(t, c); len(pods) != 2 {
		t.Fatalf("期望 2 个 Pod（新建的 slot 0 + 原样保留的 slot 1），实际 %d 个", len(pods))
	}
	got := mustGetPod(t, c, "rel-b", 1)
	if got.Spec.Containers[0].Image != "vllm:orphan" {
		t.Errorf("同名对象被重建成了 %q，4.9 要求跳过", got.Spec.Containers[0].Image)
	}
	mustGetPod(t, c, "rel-b", 0)
}

// 5.1 的 Plan.assignments 按「待创建的第几个」从 0 编号，已有副本的序号也从 0 起，
// 扩容时两者会重叠。位置本身不重建，但这份节点分配要挪到空出来的序号上，否则永远补不满。
func TestEnsureReplicasRemapsOccupiedPlacementIndexes(t *testing.T) {
	existing0 := testPod("rel", 0, testNow.Add(-2*time.Hour))
	existing1 := testPod("rel", 1, testNow.Add(-time.Hour))

	m, c := newManagerForTest(t, existing0, existing1)
	rev := testRevision("rel")
	// 容量计算给的是两个「待创建副本」的分配，序号仍是 0、1。
	placements := []Placement{
		{Slot: v1alpha1.Slot{Release: "rel", Index: 0}, Node: "node-a"},
		{Slot: v1alpha1.Slot{Release: "rel", Index: 1}, Node: "node-b"},
	}

	if err := m.EnsureReplicas(context.Background(), rev, testTemplate("vllm:new"), 3, placements); err != nil {
		t.Fatalf("EnsureReplicas: %v", err)
	}
	if pods := listPods(t, c); len(pods) != 3 {
		t.Fatalf("扩容到 3 个副本，实际 %d 个", len(pods))
	}
	created := mustGetPod(t, c, "rel", 2)
	if created.Spec.Containers[0].Image != "vllm:new" {
		t.Errorf("挪位后建出来的 Pod 镜像=%q", created.Spec.Containers[0].Image)
	}
}

// ---------------------------------------------------------------------------
// DeleteByOrder（详细设计 6.2）
// ---------------------------------------------------------------------------

// 三桶排序：桶一（非 stable 且非 selector）→ 桶二（gate 不为 True）→ 桶三（健康）。
// 桶内按创建时间倒序，时间相同按序号倒序；删到够数就停，不跨桶多删。
func TestDeleteByOrderAcrossThreeBuckets(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	at := func(minutes int) time.Time { return base.Add(time.Duration(minutes) * time.Minute) }

	// 桶一：release 既不等于 stableRelease 也不等于 selectorRelease。
	oldOldest := testPod("old", 0, at(0))
	oldNewest := testPod("old", 1, at(20))
	// 桶二：stable 的 Pod，但探测结论不是 True。缺 condition 也算未就绪。
	unreadyNoGate := testPod("stable", 3, at(30))
	unreadyFalseGate := testPod("stable", 2, at(10), gateCond(corev1.ConditionFalse, "ProbeFailed"))
	// 桶三：stable 且 gate 为 True。
	healthyNewest := testPod("stable", 4, at(40), gateCond(corev1.ConditionTrue, "ProbePassed"))
	healthyOldest := testPod("stable", 5, at(5), gateCond(corev1.ConditionTrue, "ProbePassed"))

	targets := []corev1.Pod{
		*oldOldest, *oldNewest, *unreadyNoGate, *unreadyFalseGate, *healthyNewest, *healthyOldest,
	}
	m, c := newManagerForTest(t, oldOldest, oldNewest, unreadyNoGate, unreadyFalseGate, healthyNewest, healthyOldest)

	deleted, err := m.DeleteByOrder(context.Background(), targets, "stable", "stable", 5)
	if err != nil {
		t.Fatalf("DeleteByOrder: %v", err)
	}

	want := []v1alpha1.Slot{
		{Release: "old", Index: 1},    // 桶一，较新
		{Release: "old", Index: 0},    // 桶一，较旧
		{Release: "stable", Index: 3}, // 桶二，较新（缺 gate）
		{Release: "stable", Index: 2}, // 桶二，较旧（gate=False）
		{Release: "stable", Index: 4}, // 桶三，较新
	}
	requireSlotOrder(t, deleted, want)

	for _, slot := range want {
		requirePodAbsent(t, c, slot.Release, slot.Index)
	}
	// n=5，桶三还剩较旧的那个健康副本。
	if got := mustGetPod(t, c, "stable", 5); got == nil {
		t.Fatal("stable/5 不该被删（删到够数就停）")
	}
}

// 桶内创建时间相同时按序号倒序（6.2）。
func TestDeleteByOrderBreaksTiesByIndexDesc(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	p0 := testPod("old", 0, base)
	p1 := testPod("old", 1, base)
	p2 := testPod("old", 2, base)

	m, _ := newManagerForTest(t, p0, p1, p2)
	deleted, err := m.DeleteByOrder(context.Background(), []corev1.Pod{*p0, *p1, *p2}, "stable", "stable", 2)
	if err != nil {
		t.Fatalf("DeleteByOrder: %v", err)
	}
	requireSlotOrder(t, deleted, []v1alpha1.Slot{
		{Release: "old", Index: 2},
		{Release: "old", Index: 1},
	})
}

// targets 过滤必须先做：缩旧版本时只能把旧版本交给 DeleteByOrder，
// 否则 selector 刚指过去的新版本会落进桶三（创建最晚）被最先删掉（6.2 点名的坑）。
func TestDeleteByOrderFiltersByTargets(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	old0 := testPod("old", 0, base, gateCond(corev1.ConditionTrue, "ProbePassed"))
	old1 := testPod("old", 1, base.Add(time.Minute), gateCond(corev1.ConditionTrue, "ProbePassed"))
	canary := testPod("new", 0, base.Add(100*time.Minute), gateCond(corev1.ConditionTrue, "ProbePassed"))

	m, c := newManagerForTest(t, old0, old1, canary)

	// 只把旧 release 作为候选，selector 指向的新版本不在 targets 里。
	deleted, err := m.DeleteByOrder(context.Background(), []corev1.Pod{*old0, *old1}, "old", "new", 1)
	if err != nil {
		t.Fatalf("DeleteByOrder: %v", err)
	}
	requireSlotOrder(t, deleted, []v1alpha1.Slot{{Release: "old", Index: 1}})

	// 新版本必须还在，且 selects 的副本一个都不能少。
	mustGetPod(t, c, "new", 0)
	mustGetPod(t, c, "old", 0)
	requirePodAbsent(t, c, "old", 1)
}

// 已经在删除中的 Pod 也算「够数」的一部分，不能因为它腾不出新名额就多删一个健康副本。
func TestDeleteByOrderCountsTerminatingPods(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	terminating := testPod("old", 0, base)
	terminating.DeletionTimestamp = &metav1.Time{Time: base.Add(time.Minute)}
	terminating.Finalizers = []string{"test/finalizer"}
	healthy := testPod("old", 1, base.Add(time.Minute), gateCond(corev1.ConditionTrue, "ProbePassed"))

	m, c := newManagerForTest(t, terminating, healthy)
	deleted, err := m.DeleteByOrder(
		context.Background(),
		[]corev1.Pod{*terminating, *healthy},
		"old", "old", 1,
	)
	if err != nil {
		t.Fatalf("DeleteByOrder: %v", err)
	}
	if len(deleted) != 0 {
		t.Fatalf("已有一个删除中的 Pod，不该再删健康副本，实际删了 %v", deleted)
	}
	mustGetPod(t, c, "old", 1)
}

// ---------------------------------------------------------------------------
// Rebuild（详细设计 4.5 / 4.7）
// ---------------------------------------------------------------------------

// 删掉位置上的 Pod 再用 template 重建，镜像等规格来自 template。
func TestRebuildReplacesPodFromTemplate(t *testing.T) {
	existing := testPod("rel", 1, testNow)
	existing.Spec.Containers = []corev1.Container{{Name: "vllm", Image: "vllm:old"}}

	m, c := newManagerForTest(t, existing)
	rev := testRevision("rel")
	slot := v1alpha1.Slot{Release: "rel", Index: 1}

	if err := m.Rebuild(context.Background(), testTemplate("vllm:new"), rev, slot); err != nil {
		t.Fatalf("Rebuild: %v", err)
	}

	got := mustGetPod(t, c, "rel", 1)
	if got.Spec.Containers[0].Image != "vllm:new" {
		t.Errorf("镜像=%q，期望 vllm:new", got.Spec.Containers[0].Image)
	}
	if got.Labels[v1alpha1.LabelName] != "demo" ||
		got.Labels[v1alpha1.LabelRevision] != rev.ShortHash ||
		got.Labels[v1alpha1.LabelRelease] != "rel" {
		t.Errorf("重建后的标签不符: %v", got.Labels)
	}
	if got.Annotations[v1alpha1.AnnotationRevisionFull] != rev.Digest ||
		got.Annotations[v1alpha1.AnnotationTemplateHash] != rev.TemplateHash {
		t.Errorf("重建后的注解不符: %v", got.Annotations)
	}
	if got.Annotations[v1alpha1.AnnotationMemoryBytes] != "8589934592" {
		t.Errorf("memory-bytes=%q", got.Annotations[v1alpha1.AnnotationMemoryBytes])
	}
}

// 位置上的 Pod 已经不存在时，Rebuild 直接补建。
func TestRebuildCreatesWhenPodMissing(t *testing.T) {
	m, c := newManagerForTest(t)
	rev := testRevision("rel")
	slot := v1alpha1.Slot{Release: "rel", Index: 2}

	if err := m.Rebuild(context.Background(), testTemplate("vllm:new"), rev, slot); err != nil {
		t.Fatalf("Rebuild: %v", err)
	}
	mustGetPod(t, c, "rel", 2)
}

// ---------------------------------------------------------------------------
// PatchPodLabels（详细设计 4.1 / 6.1）
// ---------------------------------------------------------------------------

// 只修 name / revision / release 三个标签，别的标签、注解、规格、condition 都不动。
func TestPatchPodLabelsOnlyTouchesThreeLabels(t *testing.T) {
	p := podForTest(PodName("demo", "rel", 0), map[string]string{
		v1alpha1.LabelRevision: "wrong-revision",
		v1alpha1.LabelRelease:  "wrong-release",
		"team":                 "inference",
	})
	p.Annotations = map[string]string{"user-annotation": "keep"}
	p.Spec.Containers = []corev1.Container{{Name: "vllm", Image: "vllm:keep"}}
	p.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.PodReady, Status: corev1.ConditionTrue, Reason: "ContainersReady"},
	}

	m, c := newManagerForTest(t, p)
	want := testRevision("rel")

	var got corev1.Pod
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(p), &got); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if err := m.PatchPodLabels(context.Background(), &got, want); err != nil {
		t.Fatalf("PatchPodLabels: %v", err)
	}

	fresh := mustGetPod(t, c, "rel", 0)
	// name 标签被删了，也要能按 Manager.Name 补回来。
	if fresh.Labels[v1alpha1.LabelName] != "demo" {
		t.Errorf("LabelName=%q，期望 demo", fresh.Labels[v1alpha1.LabelName])
	}
	if fresh.Labels[v1alpha1.LabelRevision] != want.ShortHash {
		t.Errorf("LabelRevision=%q，期望 %q", fresh.Labels[v1alpha1.LabelRevision], want.ShortHash)
	}
	if fresh.Labels[v1alpha1.LabelRelease] != want.Release {
		t.Errorf("LabelRelease=%q，期望 %q", fresh.Labels[v1alpha1.LabelRelease], want.Release)
	}
	if fresh.Labels["team"] != "inference" {
		t.Errorf("用户标签被动了: %v", fresh.Labels)
	}
	if len(fresh.Annotations) != 1 || fresh.Annotations["user-annotation"] != "keep" {
		t.Errorf("注解被动了: %v", fresh.Annotations)
	}
	if fresh.Spec.Containers[0].Image != "vllm:keep" {
		t.Errorf("容器规格被动了: %+v", fresh.Spec.Containers)
	}
	if len(fresh.Status.Conditions) != 1 || fresh.Status.Conditions[0].Type != corev1.PodReady {
		t.Errorf("condition 被动了: %+v", fresh.Status.Conditions)
	}

	// 幂等：再跑一次不应该出错，值也不变。
	if err := m.PatchPodLabels(context.Background(), &got, want); err != nil {
		t.Fatalf("PatchPodLabels 幂等调用: %v", err)
	}
	if again := mustGetPod(t, c, "rel", 0); again.Labels[v1alpha1.LabelRelease] != want.Release {
		t.Errorf("幂等调用后标签变了: %v", again.Labels)
	}
}

// ---------------------------------------------------------------------------
// PatchPodCondition（详细设计 5.2 末尾）
// ---------------------------------------------------------------------------

// 只写 readinessGate 的 ProbePassed 一条，kubelet 维护的 Ready 原样保留；
// 结论没变时不刷新 LastTransitionTime。
func TestPatchPodConditionOnlyTouchesProbeGate(t *testing.T) {
	readyAt := metav1.NewTime(testNow.Add(-time.Hour))
	p := testPod("rel", 0, testNow,
		corev1.PodCondition{
			Type:               corev1.PodReady,
			Status:             corev1.ConditionTrue,
			Reason:             "ContainersReady",
			LastTransitionTime: readyAt,
		},
		gateCond(corev1.ConditionFalse, "ProbeFailed"),
	)
	p.Status.Conditions[1].LastTransitionTime = readyAt

	m, c := newManagerForTest(t, p)

	var got corev1.Pod
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(p), &got); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if err := m.PatchPodCondition(context.Background(), &got, corev1.ConditionTrue, "ProbePassed"); err != nil {
		t.Fatalf("PatchPodCondition: %v", err)
	}

	fresh := mustGetPod(t, c, "rel", 0)
	if len(fresh.Status.Conditions) != 2 {
		t.Fatalf("condition 条数=%d，期望 2（Ready 和 gate 各一条）", len(fresh.Status.Conditions))
	}
	ready := fresh.Status.Conditions[0]
	if ready.Type != corev1.PodReady || ready.Status != corev1.ConditionTrue || ready.Reason != "ContainersReady" {
		t.Errorf("kubelet 维护的 Ready 被改了: %+v", ready)
	}
	if !ready.LastTransitionTime.Equal(&readyAt) {
		t.Errorf("Ready 的 LastTransitionTime 被改了: %v", ready.LastTransitionTime)
	}
	gate := fresh.Status.Conditions[1]
	if gate.Type != corev1.PodConditionType(v1alpha1.ProbePassedCondition) {
		t.Errorf("第二条不是 gate: %+v", gate)
	}
	if gate.Status != corev1.ConditionTrue || gate.Reason != "ProbePassed" {
		t.Errorf("gate 未更新: %+v", gate)
	}
	if !gate.LastTransitionTime.Time.Equal(testNow) {
		t.Errorf("gate 的 LastTransitionTime=%v，期望 %v", gate.LastTransitionTime.Time, testNow)
	}

	// 同一结论再写一次：不刷新 LastTransitionTime（结论没变化就不是一次 transition）。
	m.Now = func() time.Time { return testNow.Add(time.Hour) }
	var got2 corev1.Pod
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(p), &got2); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if err := m.PatchPodCondition(context.Background(), &got2, corev1.ConditionTrue, "ProbePassed"); err != nil {
		t.Fatalf("PatchPodCondition 幂等调用: %v", err)
	}
	again := mustGetPod(t, c, "rel", 0)
	if !again.Status.Conditions[1].LastTransitionTime.Time.Equal(testNow) {
		t.Errorf("结论未变却刷新了 LastTransitionTime: %v", again.Status.Conditions[1].LastTransitionTime.Time)
	}
}

// 探测期间位置换了新 Pod：旧 Pod 的结论不能写到新对象上（5.2 的 UID 变化语义）。
func TestPatchPodConditionSkipsIfPodWasReplaced(t *testing.T) {
	oldPod := testPod("rel", 0, testNow, gateCond(corev1.ConditionFalse, "ProbeFailed"))
	oldPod.UID = types.UID("uid-old")

	// apiserver 里这个名字已经属于一个新 Pod。
	replacement := testPod("rel", 0, testNow, gateCond(corev1.ConditionFalse, "ProbeFailed"))
	replacement.UID = types.UID("uid-new")

	m, c := newManagerForTest(t, replacement)
	if err := m.PatchPodCondition(context.Background(), oldPod, corev1.ConditionTrue, "ProbePassed"); err != nil {
		t.Fatalf("PatchPodCondition: %v", err)
	}

	fresh := mustGetPod(t, c, "rel", 0)
	if fresh.UID != types.UID("uid-new") {
		t.Fatalf("测试前提不成立，UID=%q", fresh.UID)
	}
	if probeGatePassed(fresh) {
		t.Error("旧 Pod 的探测结论被写到了新 Pod 上")
	}
}

// Pod 上还没有 gate condition 时（kubelet 可能还没补），追加一条，不动已有的。
func TestPatchPodConditionAppendsProbeGate(t *testing.T) {
	p := testPod("rel", 0, testNow, corev1.PodCondition{
		Type:   corev1.PodReady,
		Status: corev1.ConditionTrue,
		Reason: "ContainersReady",
	})
	m, c := newManagerForTest(t, p)

	var got corev1.Pod
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(p), &got); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if err := m.PatchPodCondition(context.Background(), &got, corev1.ConditionTrue, "ProbePassed"); err != nil {
		t.Fatalf("PatchPodCondition: %v", err)
	}

	fresh := mustGetPod(t, c, "rel", 0)
	if len(fresh.Status.Conditions) != 2 {
		t.Fatalf("condition 条数=%d，期望 2", len(fresh.Status.Conditions))
	}
	if fresh.Status.Conditions[0].Type != corev1.PodReady {
		t.Errorf("已有 condition 顺序被改了: %+v", fresh.Status.Conditions)
	}
	gate := fresh.Status.Conditions[1]
	if gate.Type != corev1.PodConditionType(v1alpha1.ProbePassedCondition) ||
		gate.Status != corev1.ConditionTrue || gate.Reason != "ProbePassed" {
		t.Errorf("追加的 gate 不符: %+v", gate)
	}
}

// ---------------------------------------------------------------------------
// Warm（详细设计 5.2 / 12.2）
// ---------------------------------------------------------------------------

type warmupRecorder struct {
	mu       sync.Mutex
	prompts  []string
	requests int
}

func (r *warmupRecorder) record(prompt string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.requests++
	r.prompts = append(r.prompts, prompt)
}

func (r *warmupRecorder) snapshot() (int, []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := append([]string(nil), r.prompts...)
	return r.requests, out
}

// promptFromBody 按 OpenAI 兼容协议从 chat / completions 两种请求体里取 prompt。
func promptFromBody(r *http.Request) string {
	var body struct {
		Prompt   string `json:"prompt"`
		Messages []struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"messages"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		return ""
	}
	if body.Prompt != "" {
		return body.Prompt
	}
	if len(body.Messages) > 0 {
		return body.Messages[0].Content
	}
	return ""
}

func newWarmupServer(t *testing.T, respond func(prompt string) int) (*httptest.Server, *warmupRecorder) {
	t.Helper()
	rec := &warmupRecorder{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		prompt := promptFromBody(r)
		rec.record(prompt)
		status := http.StatusOK
		if respond != nil {
			status = respond(prompt)
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return srv, rec
}

func serverPort(t *testing.T, srv *httptest.Server) int32 {
	t.Helper()
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse httptest url: %v", err)
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatalf("parse httptest port: %v", err)
	}
	return int32(port)
}

// closedTCPPort 返回一个刚关闭的本地端口，连它会立刻被拒，用来造传输层失败。
func closedTCPPort(t *testing.T) int32 {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := int32(ln.Addr().(*net.TCPAddr).Port)
	if err := ln.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	return port
}

// warmupPod 造一个可直接发预热请求的 Pod：有 IP、有容器端口、有 UID。
func warmupPod(release string, index int32, uid string, port int32) *corev1.Pod {
	p := testPod(release, index, testNow)
	p.UID = types.UID(uid)
	p.Status.PodIP = "127.0.0.1"
	p.Spec.Containers = []corev1.Container{{
		Name:  "vllm",
		Image: "vllm:test",
		Ports: []corev1.ContainerPort{{ContainerPort: port}},
	}}
	return p
}

// 一轮只发一波：warmupCount=20、并发 4，第一次调用只该发 4 条（5.2、4.3）。
func TestWarmSendsSingleWavePerPod(t *testing.T) {
	srv, rec := newWarmupServer(t, func(string) int { return http.StatusOK })
	pod := warmupPod("rel", 0, "uid-1", serverPort(t, srv))

	m, _ := newManagerForTest(t)
	prompts := []string{"p0", "p1", "p2", "p3"}
	state, err := m.Warm(context.Background(), []*corev1.Pod{pod}, prompts, 20, map[string]v1alpha1.WarmupState{})
	if err != nil {
		t.Fatalf("Warm: %v", err)
	}

	st := state["rel/0"]
	if st.PodUID != "uid-1" || st.Sent != 4 || st.FailStreak != 0 {
		t.Errorf("WarmupState=%+v，期望 UID=uid-1 Sent=4 FailStreak=0", st)
	}
	requests, gotPrompts := rec.snapshot()
	if requests != 4 {
		t.Fatalf("发了 %d 条预热请求，一轮只该发一波 4 条", requests)
	}
	slices.Sort(gotPrompts)
	if len(gotPrompts) != 4 || gotPrompts[0] != "p0" || gotPrompts[3] != "p3" {
		t.Errorf("首波 prompt=%v，期望 p0..p3", gotPrompts)
	}
}

// Pod 内部并发上限 4（5.2）。
func TestWarmCapsPodInternalConcurrencyAtFour(t *testing.T) {
	var active, maxActive, requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := active.Add(1)
		for {
			old := maxActive.Load()
			if n <= old || maxActive.CompareAndSwap(old, n) {
				break
			}
		}
		requests.Add(1)
		time.Sleep(30 * time.Millisecond)
		active.Add(-1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	pod := warmupPod("rel", 0, "uid-1", serverPort(t, srv))
	m, _ := newManagerForTest(t)
	if _, err := m.Warm(context.Background(), []*corev1.Pod{pod}, []string{"p"}, 20, nil); err != nil {
		t.Fatalf("Warm: %v", err)
	}

	if requests.Load() != 4 {
		t.Errorf("请求数=%d，期望一波 4 条", requests.Load())
	}
	if got := maxActive.Load(); got > 4 {
		t.Errorf("Pod 内部并发=%d，上限应为 4", got)
	}
}

// Pod UID 变化时 sent 和 failStreak 一起清零（12.2）。
func TestWarmResetsSentAndFailStreakOnPodUIDChange(t *testing.T) {
	srv, rec := newWarmupServer(t, func(string) int { return http.StatusOK })
	pod := warmupPod("rel", 0, "uid-new", serverPort(t, srv))

	m, _ := newManagerForTest(t)
	in := map[string]v1alpha1.WarmupState{
		"rel/0":   {PodUID: "uid-old", Sent: 10, FailStreak: 2},
		"other/0": {PodUID: "uid-x", Sent: 1},
	}

	out, err := m.Warm(context.Background(), []*corev1.Pod{pod}, []string{"p"}, 20, in)
	if err != nil {
		t.Fatalf("Warm: %v", err)
	}

	st := out["rel/0"]
	if st.PodUID != "uid-new" || st.Sent != 4 || st.FailStreak != 0 {
		t.Errorf("UID 变化后 WarmupState=%+v，期望 UID=uid-new Sent=4 FailStreak=0", st)
	}
	if requests, _ := rec.snapshot(); requests != 4 {
		t.Errorf("请求数=%d，期望清除旧计数后重发一波 4 条", requests)
	}
	// 入参不能被就地改掉：Reconciler 要拿旧值做合并判断。
	if in["rel/0"].Sent != 10 || in["rel/0"].FailStreak != 2 {
		t.Errorf("Warm 改写了入参 state: %+v", in["rel/0"])
	}
	// 本轮没出现在 pods 里的位置原样带回，清理由 Reconciler 负责（12.2）。
	if out["other/0"].Sent != 1 {
		t.Errorf("未参与本轮的位置被丢了: %+v", out["other/0"])
	}
}

// 同一位置连续 3 条失败才算这个位置失败：清点失败连击，满了就不再发。
func TestWarmTracksConsecutiveFailures(t *testing.T) {
	srv, rec := newWarmupServer(t, func(string) int { return http.StatusInternalServerError })
	pod := warmupPod("rel", 0, "uid-1", serverPort(t, srv))

	m, _ := newManagerForTest(t)
	state, err := m.Warm(context.Background(), []*corev1.Pod{pod}, []string{"p"}, 3, map[string]v1alpha1.WarmupState{})
	if err != nil {
		t.Fatalf("Warm: %v", err)
	}
	st := state["rel/0"]
	if st.Sent != 3 || st.FailStreak != 3 {
		t.Fatalf("WarmupState=%+v，期望 Sent=3 FailStreak=3", st)
	}

	// 已经判失败的位置不再浪费请求，交给 Reconciler 按 12.2 的判据处置。
	if _, err := m.Warm(context.Background(), []*corev1.Pod{pod}, []string{"p"}, 3, state); err != nil {
		t.Fatalf("Warm 第二次: %v", err)
	}
	if requests, _ := rec.snapshot(); requests != 3 {
		t.Errorf("失败位置仍在发请求，总请求数=%d", requests)
	}
}

// 中间成功一条就把连续失败清零（12.2 的「连续」语义）。
func TestWarmSuccessResetsFailStreak(t *testing.T) {
	srv, _ := newWarmupServer(t, func(prompt string) int {
		if prompt == "good" {
			return http.StatusOK
		}
		return http.StatusInternalServerError
	})
	pod := warmupPod("rel", 0, "uid-1", serverPort(t, srv))

	m, _ := newManagerForTest(t)
	// 按派发顺序是 bad、bad、bad、good：第四条成功，连击清零。
	state, err := m.Warm(context.Background(), []*corev1.Pod{pod}, []string{"bad", "bad", "bad", "good"}, 4, nil)
	if err != nil {
		t.Fatalf("Warm: %v", err)
	}
	st := state["rel/0"]
	if st.Sent != 4 || st.FailStreak != 0 {
		t.Errorf("WarmupState=%+v，期望成功把 FailStreak 清零", st)
	}
}

// 剩余条数不足一波时只发剩余的那几条。
func TestWarmSendsOnlyRemainingRequests(t *testing.T) {
	srv, rec := newWarmupServer(t, func(string) int { return http.StatusOK })
	pod := warmupPod("rel", 0, "uid-1", serverPort(t, srv))

	m, _ := newManagerForTest(t)
	in := map[string]v1alpha1.WarmupState{"rel/0": {PodUID: "uid-1", Sent: 4}}
	out, err := m.Warm(context.Background(), []*corev1.Pod{pod}, []string{"p"}, 5, in)
	if err != nil {
		t.Fatalf("Warm: %v", err)
	}
	if st := out["rel/0"]; st.Sent != 5 {
		t.Errorf("Sent=%d，期望 5", st.Sent)
	}
	if requests, _ := rec.snapshot(); requests != 1 {
		t.Errorf("请求数=%d，只该补最后 1 条", requests)
	}
}

// 传输层失败也计入连击（5.2）。
func TestWarmCountsTransportFailures(t *testing.T) {
	pod := warmupPod("rel", 0, "uid-1", closedTCPPort(t))
	m, _ := newManagerForTest(t)

	state, err := m.Warm(context.Background(), []*corev1.Pod{pod}, []string{"p"}, 3, nil)
	if err != nil {
		t.Fatalf("Warm: %v", err)
	}
	st := state["rel/0"]
	if st.Sent != 3 || st.FailStreak != 3 {
		t.Errorf("WarmupState=%+v，连接失败应计入 Sent 和 FailStreak", st)
	}
}

// deletionTimestamp 非空的 Pod 不参与预热（5.2）。
func TestWarmSkipsTerminatingPods(t *testing.T) {
	srv, rec := newWarmupServer(t, func(string) int { return http.StatusOK })
	pod := warmupPod("rel", 0, "uid-1", serverPort(t, srv))
	pod.DeletionTimestamp = &metav1.Time{Time: testNow}
	pod.Finalizers = []string{"test/finalizer"}

	m, _ := newManagerForTest(t)
	state, err := m.Warm(context.Background(), []*corev1.Pod{pod}, []string{"p"}, 4, nil)
	if err != nil {
		t.Fatalf("Warm: %v", err)
	}
	if st := state["rel/0"]; st.Sent != 0 {
		t.Errorf("删除中的 Pod 被发了预热: %+v", st)
	}
	if requests, _ := rec.snapshot(); requests != 0 {
		t.Errorf("删除中的 Pod 发了 %d 条请求", requests)
	}
}

// 预热端口必须是 CR 的 spec.servicePort，不是「容器第一个声明的端口」（CR 第 2 轮 #9）。
//
// 旧实现取第一个 ContainerPort：模板里第一个端口是 8000 的 metrics/管理端口时，
// 预热会打到错误端口上，servicePort=8080 这类合法配置必然失败。
func TestWarmupUsesServicePort(t *testing.T) {
	srv, rec := newWarmupServer(t, func(string) int { return http.StatusOK })
	servicePort := serverPort(t, srv)
	wrongPort := closedTCPPort(t) // 容器里第一个声明的端口，故意连不上

	t.Run("spec.servicePort 优先于容器第一个端口", func(t *testing.T) {
		pod := warmupPod("rel", 0, "uid-1", wrongPort)
		pod.Spec.Containers[0].Ports = append(pod.Spec.Containers[0].Ports,
			corev1.ContainerPort{Name: "http", ContainerPort: servicePort})

		m, _ := newManagerForTest(t)
		m.ServicePort = servicePort // Reconciler 每轮按 CR 的 spec.servicePort 注入

		state, err := m.Warm(context.Background(), []*corev1.Pod{pod}, []string{"p"}, 4, nil)
		if err != nil {
			t.Fatalf("Warm: %v", err)
		}
		if st := state["rel/0"]; st.Sent != 4 || st.FailStreak != 0 {
			t.Fatalf("预热应打到 servicePort=%d 上并全部成功，得到 %+v", servicePort, st)
		}
		if requests, _ := rec.snapshot(); requests != 4 {
			t.Fatalf("servicePort=%d 上应收到 4 条预热请求，得到 %d 条（打到别的端口了）",
				servicePort, requests)
		}
	})

	t.Run("模板没声明 servicePort 时仍以 spec 为准", func(t *testing.T) {
		// webhook 关掉时模板可能不声明 servicePort；预热仍要打 spec 值。
		pod := warmupPod("rel", 0, "uid-2", wrongPort)

		m, _ := newManagerForTest(t)
		m.ServicePort = servicePort

		state, err := m.Warm(context.Background(), []*corev1.Pod{pod}, []string{"p"}, 4, nil)
		if err != nil {
			t.Fatalf("Warm: %v", err)
		}
		if st := state["rel/0"]; st.FailStreak != 0 {
			t.Fatalf("模板没声明端口时也必须用 spec.servicePort=%d，得到 %+v", servicePort, st)
		}
	})
}
