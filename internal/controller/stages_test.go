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

// 本文件是分派层（stages*.go）的单元测试，用 controller-runtime 的 fake client 跑，
// 不依赖 envtest（详细设计第 10 节：探测/采样/时间都注入）。
//
// 覆盖要求：首次部署全流程、换版本发布、容量不足拒绝、就绪超时回滚、稳态 Pod 僵死重建、
// 扩缩容，以及 12.7 的基准刷新例外。

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/xxiron/model-rollout/api/v1alpha1"
	"github.com/xxiron/model-rollout/internal/analyze"
	"github.com/xxiron/model-rollout/internal/capacity"
	"github.com/xxiron/model-rollout/internal/clock"
	"github.com/xxiron/model-rollout/internal/pod"
	"github.com/xxiron/model-rollout/internal/traffic"
)

// discardAnalyzer 造 5.3 的「这个点丢弃」现场（首个采样点 / histogram 回退）。
// Collected=false 有两种含义，接口上分不出来，只能由阶段层按 5.3 区分。
type discardAnalyzer struct{}

var _ analyze.Analyzer = discardAnalyzer{}

func (discardAnalyzer) Sample(_ context.Context, _ []*corev1.Pod, _ []v1alpha1.MetricRule) analyze.Sample {
	return analyze.Sample{Collected: false}
}

func (discardAnalyzer) Judge(_ analyze.Sample, _ []v1alpha1.MetricRule) analyze.Verdict {
	return analyze.Verdict{Pass: false, Reason: "未采到数据"}
}

// ---- 夹具 ----

const (
	fixtureName      = "demo"
	fixtureNamespace = "default"
)

// fixtureClock 是所有用例的固定起点，与 suite_test.go 的 NovFixedClock 保持一致。
func fixtureClock() time.Time {
	return time.Date(2026, 11, 7, 12, 0, 0, 0, time.UTC)
}

type stageFixture struct {
	t   *testing.T
	c   client.Client
	r   *Reconciler
	clk *clock.Fake
	rec *countingRecorder
}

// newStageFixture 装配一套 fake-client 环境。objs 是预置对象（CR / Node / Pod / Service）。
func newStageFixture(t *testing.T, objs ...client.Object) *stageFixture {
	t.Helper()

	scheme := NewTestScheme()
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(objs...).
		WithStatusSubresource(&v1alpha1.ModelRollout{}).
		Build()

	clk := clock.NewFake(fixtureClock())
	rec := &countingRecorder{}

	r := &Reconciler{
		Client:   c,
		Scheme:   scheme,
		Status:   &StatusStore{Client: c},
		Events:   NewEventRecorder(rec, clk.Now),
		Clock:    clk,
		SM:       StateMachine{},
		Capacity: capacity.CapacityPlanner{},
		Pods: &pod.Manager{
			Client:     c,
			Namespace:  fixtureNamespace,
			HTTPClient: warmingHTTPClient(),
		},
		Traffic:  &traffic.Manager{Client: c, Namespace: fixtureNamespace, Now: clk.Now},
		Prober:   stubProber{ready: true},
		Analyzer: stubAnalyzer{pass: true},
	}

	return &stageFixture{t: t, c: c, r: r, clk: clk, rec: rec}
}

func (f *stageFixture) ctx() context.Context { return context.Background() }

func (f *stageFixture) key() types.NamespacedName {
	return types.NamespacedName{Name: fixtureName, Namespace: fixtureNamespace}
}

// get 重新读一份 CR，模拟下一轮 reconcile 的入口视图。
func (f *stageFixture) get() *v1alpha1.ModelRollout {
	f.t.Helper()
	cr := &v1alpha1.ModelRollout{}
	if err := f.c.Get(f.ctx(), f.key(), cr); err != nil {
		f.t.Fatalf("读 CR: %v", err)
	}
	return cr
}

// setStatus 直接改 status 子资源，用来把对象摆到某个阶段的现场。
func (f *stageFixture) setStatus(mutate func(*v1alpha1.ModelRolloutStatus)) {
	f.t.Helper()
	cr := f.get()
	mutate(&cr.Status)
	if err := f.c.Status().Update(f.ctx(), cr); err != nil {
		f.t.Fatalf("写 status: %v", err)
	}
}

// reconcile 跑一轮 Reconcile。返回的 error 必须为 nil（详细设计 8.1：出错也返回 result）。
func (f *stageFixture) reconcile() ctrl.Result {
	f.t.Helper()
	res, err := f.r.Reconcile(f.ctx(), ctrl.Request{NamespacedName: f.key()})
	if err != nil {
		f.t.Fatalf("Reconcile 返回了 error（8.1 要求返回 result）: %v", err)
	}
	return res
}

// pods 列出本 CR 的所有 Pod。
func (f *stageFixture) pods() []corev1.Pod {
	f.t.Helper()
	return f.podsOf("")
}

// podsOf 列出某个 release 的 Pod，release 为空时列全部。
func (f *stageFixture) podsOf(release string) []corev1.Pod {
	f.t.Helper()
	var list corev1.PodList
	if err := f.c.List(f.ctx(), &list, client.InNamespace(fixtureNamespace)); err != nil {
		f.t.Fatalf("列 Pod: %v", err)
	}
	out := make([]corev1.Pod, 0, len(list.Items))
	for _, p := range list.Items {
		if release == "" || p.Labels[v1alpha1.LabelRelease] == release {
			out = append(out, p)
		}
	}
	return out
}

// givePodsIPAndGate 给 Pod 补上 PodIP（fake client 没有 kubelet，5.2 要求非空才探测/预热）。
//
// Pod 是 in-tree 类型，fake client 默认带 status 子资源，所以必须走 Status().Update 才写得进去。
func (f *stageFixture) givePodsIPAndGate(release string) {
	f.t.Helper()
	for _, p := range f.podsOf(release) {
		p := p
		if p.Status.PodIP == "" {
			p.Status.PodIP = "10.0.0." + strconv.Itoa(len(p.Name)%200+1)
		}
		ready := corev1.ConditionTrue
		p.Status.Conditions = append(p.Status.Conditions, corev1.PodCondition{
			Type:   corev1.PodConditionType(v1alpha1.ProbePassedCondition),
			Status: ready,
			Reason: "Ready",
		})
		if err := f.c.Status().Update(f.ctx(), &p); err != nil {
			f.t.Fatalf("给 Pod 补 IP: %v", err)
		}
	}
}

// markPodsNotReady 把 gate 写成 False，用来造「卡住」的现场。
func (f *stageFixture) markPodsNotReady(release string) {
	f.t.Helper()
	for _, p := range f.podsOf(release) {
		p := p
		p.Status.Conditions = nil
		p.Status.Conditions = append(p.Status.Conditions, corev1.PodCondition{
			Type:   corev1.PodConditionType(v1alpha1.ProbePassedCondition),
			Status: corev1.ConditionFalse,
			Reason: "NotReady",
		})
		if err := f.c.Status().Update(f.ctx(), &p); err != nil {
			f.t.Fatalf("改 gate: %v", err)
		}
	}
}

func (f *stageFixture) events() []string {
	f.t.Helper()
	f.rec.mu.Lock()
	defer f.rec.mu.Unlock()
	return append([]string(nil), f.rec.events...)
}

func (f *stageFixture) hasEvent(reason string) bool {
	for _, e := range f.events() {
		if e == reason {
			return true
		}
	}
	return false
}

// ---- 测试用的对象工厂 ----

// warmingHTTPClient 让 pod.Manager.Warm 不发真实 HTTP（5.2 的预热只关心 2xx）。
func warmingHTTPClient() *http.Client {
	return &http.Client{Transport: warmTransport{}}
}

type warmTransport struct{}

func (warmTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader("{}")),
	}, nil
}

// testNode 造一个带容量标签的节点。mult 是 nvidia.com/gpu.replicas（共享倍数）。
func testNode(name string, totalBytes int64, gpus, mult int64) *corev1.Node {
	labels := map[string]string{
		v1alpha1.LabelNodeGPUMemoryBytes: strconv.FormatInt(totalBytes, 10),
	}
	if mult > 1 {
		labels["nvidia.com/gpu.replicas"] = strconv.FormatInt(mult, 10)
	}
	n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
	n.Status.Allocatable = corev1.ResourceList{
		corev1.ResourceName(v1alpha1.ResourceNvidiaGPU): *resource.NewQuantity(gpus, resource.DecimalSI),
	}
	return n
}

// templateOf 取 spec.template。
func templateOf(t *testing.T, cr *v1alpha1.ModelRollout) *corev1.PodTemplateSpec {
	t.Helper()
	tmpl, err := cr.Spec.PodTemplate()
	if err != nil || tmpl == nil {
		t.Fatalf("解析 spec.template: %v", err)
	}
	return tmpl
}

// publicationOf 按实现同口径算一次发布的 (digest, release, templateHash, 落盘模板)。
func publicationOf(t *testing.T, cr *v1alpha1.ModelRollout) (string, string, string, *runtime.RawExtension) {
	t.Helper()
	tmpl := templateOf(t, cr)
	th, err := pod.TemplateContentHash(tmpl)
	if err != nil {
		t.Fatalf("算模板内容哈希: %v", err)
	}
	raw, err := v1alpha1.RawPodTemplateSpec(tmpl)
	if err != nil {
		t.Fatalf("序列化模板: %v", err)
	}
	return cr.Spec.Revision, pod.Release(cr.Spec.Revision, th), th, raw
}

// makePublication 把 CR 摆到「已经进过 Preflight」的现场（activeRevision 等已写）。
func makePublication(t *testing.T, cr *v1alpha1.ModelRollout, revision string) string {
	t.Helper()
	cr.Spec.Revision = revision
	digest, release, th, raw := publicationOf(t, cr)
	cr.Status.ActiveRevision = digest
	cr.Status.ActiveRelease = release
	cr.Status.ActiveTemplate = raw
	cr.Status.StableTemplateHash = th
	return release
}

// makeStable 把 CR 摆到「已经有一次成功的发布」的现场。
func makeStable(t *testing.T, cr *v1alpha1.ModelRollout, revision string) string {
	t.Helper()
	release := makePublication(t, cr, revision)
	tmpl := templateOf(t, cr)
	th, err := pod.TemplateContentHash(tmpl)
	if err != nil {
		t.Fatalf("算模板内容哈希: %v", err)
	}
	raw, err := v1alpha1.RawPodTemplateSpec(tmpl)
	if err != nil {
		t.Fatalf("序列化模板: %v", err)
	}
	cr.Status.StableRevision = revision
	cr.Status.StableRelease = release
	cr.Status.StableTemplate = raw
	cr.Status.StableTemplateHash = th
	fp, err := SpecFingerprint(cr.Spec)
	if err != nil {
		t.Fatalf("算指纹: %v", err)
	}
	cr.Status.ObservedSpecHash = fp
	cr.Status.ObservedReplicas = cr.Spec.Replicas
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, release)
	return release
}

// testPod 造一个属于某 release 某序号的 Pod（标签与注解齐全，可按 D75 重算 release）。
func testPod(cr *v1alpha1.ModelRollout, release string, index int32, ready bool, seenAt time.Time) *corev1.Pod {
	tmpl := &corev1.PodTemplateSpec{}
	if raw, err := cr.Spec.PodTemplate(); err == nil && raw != nil {
		tmpl = raw
	}
	th, _ := pod.TemplateContentHash(tmpl)

	cond := corev1.ConditionFalse
	if ready {
		cond = corev1.ConditionTrue
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pod.PodName(cr.Name, release, index),
			Namespace: cr.Namespace,
			UID:       types.UID(pod.PodName(cr.Name, release, index)),
			Labels: map[string]string{
				v1alpha1.LabelName:     cr.Name,
				v1alpha1.LabelRevision: pod.RevisionShortHash(cr.Spec.Revision),
				v1alpha1.LabelRelease:  release,
			},
			Annotations: map[string]string{
				v1alpha1.AnnotationRevisionFull: cr.Spec.Revision,
				v1alpha1.AnnotationTemplateHash: th,
				v1alpha1.AnnotationMemoryBytes:  strconv.FormatInt(cr.Spec.ModelMemoryBytes, 10),
			},
			CreationTimestamp: metav1.NewTime(seenAt),
		},
		Spec: *tmpl.Spec.DeepCopy(),
		Status: corev1.PodStatus{
			PodIP: "10.0.0.7",
			Conditions: []corev1.PodCondition{{
				Type:   corev1.PodConditionType(v1alpha1.ProbePassedCondition),
				Status: cond,
				Reason: "Test",
			}},
		},
	}
}

// ---- 1. finalizer ----

// ensureFinalizer 要加 finalizer 并写初始 status（Phase=Idle，详细设计 4.1）。
func TestEnsureFinalizerWritesInitialStatus(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	f := newStageFixture(t, cr)

	got := f.get()
	if err := f.r.ensureFinalizer(f.ctx(), got); err != nil {
		t.Fatalf("ensureFinalizer: %v", err)
	}

	after := f.get()
	if !hasFinalizer(after, v1alpha1.Finalizer) {
		t.Fatal("finalizer 没加上")
	}
	if after.Status.Phase != v1alpha1.PhaseIdle {
		t.Fatalf("phase = %q，应为 Idle", after.Status.Phase)
	}
}

// finalize 要删掉本次发布创建的 Pod，然后摘 finalizer（详细设计 4.1 的删除流程）。
func TestFinalizeDeletesCanaryAndRemovesFinalizer(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	stable := makeStable(t, cr, cr.Spec.Revision)
	// 换版本：activeRelease 是 canary，和 stableRelease 不同。
	canary := makePublication(t, cr, "sha256:feedfacefeedfacefeedfacefeedfacefeedfacefeedfacefeedfacefeedface")
	cr.Finalizers = []string{v1alpha1.Finalizer}
	cr.Status.Phase = v1alpha1.PhaseWarming

	f := newStageFixture(t, cr,
		testPod(cr, stable, 0, true, fixtureClock()),
		testPod(cr, canary, 0, false, fixtureClock()),
	)

	got := f.get()
	if err := f.r.finalize(f.ctx(), got); err != nil {
		t.Fatalf("finalize: %v", err)
	}

	after := f.get()
	if hasFinalizer(after, v1alpha1.Finalizer) {
		t.Fatal("finalizer 没摘掉")
	}
	if left := f.podsOf(canary); len(left) != 0 {
		t.Fatalf("canary Pod 还剩 %d 个，应全删", len(left))
	}
	// 稳定版本的副本不能被删：删除流程只中止本次发布。
	if left := f.podsOf(stable); len(left) != 1 {
		t.Fatalf("stable Pod 剩 %d 个，应为 1（不能删正在服务的副本）", len(left))
	}
}

// ---- 2. 首次部署全流程 ----

// 首次部署要依次走 finalizer → Preflight → ScaleOut → Warming → Promoted → Idle（详细设计 4.2）。
func TestFirstDeployFullFlow(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	cr.Spec.WarmupCount = int32Ptr(1)
	cr.Spec.WarmupPrompts = []string{"hi"}
	cr.Status.Phase = v1alpha1.PhaseIdle

	f := newStageFixture(t, cr, testNode("n1", 80<<30, 2, 1))

	// 第 1 轮：加 finalizer、写初始 status。
	f.reconcile()
	if got := f.get(); !hasFinalizer(got, v1alpha1.Finalizer) || got.Status.Phase != v1alpha1.PhaseIdle {
		t.Fatalf("第 1 轮后 finalizer/phase 不对: %+v", got.Status)
	}

	// 第 2 轮：Idle → Preflight，并做进阶段的全部重置（详细设计 4.1、12.7）。
	f.reconcile()
	got := f.get()
	if got.Status.Phase != v1alpha1.PhasePreflight {
		t.Fatalf("phase = %q，应为 Preflight", got.Status.Phase)
	}
	if got.Status.ActiveRevision != cr.Spec.Revision || got.Status.ActiveRelease == "" {
		t.Fatalf("activeRevision/activeRelease 没写: %q/%q", got.Status.ActiveRevision, got.Status.ActiveRelease)
	}
	if got.Status.AnalysisState == nil {
		t.Fatal("进 Preflight 要重置 analysisState（不能为 nil）")
	}
	if got.Status.RolloutStartedAt == nil {
		t.Fatal("进 Preflight 要写 rolloutStartedAt")
	}
	if got.Status.ObservedReplicas != cr.Spec.Replicas {
		t.Fatalf("observedReplicas = %d，应为 %d（发布期快照）", got.Status.ObservedReplicas, cr.Spec.Replicas)
	}
	if got.Status.RolloutID == "" {
		t.Fatal("进 Preflight 要生成 rolloutID")
	}

	// 第 3 轮：Preflight → ScaleOut（容量够）。
	f.reconcile()
	if got = f.get(); got.Status.Phase != v1alpha1.PhaseScaleOut {
		t.Fatalf("phase = %q，应为 ScaleOut", got.Status.Phase)
	}

	// 第 4 轮：ScaleOut 建 Pod、探测、写 gate，全就绪后进 Warming（4.2）。
	f.reconcile()
	got = f.get()
	if len(f.pods()) != 1 {
		t.Fatalf("建了 %d 个 Pod，应为 1", len(f.pods()))
	}
	if got.Status.Phase != v1alpha1.PhaseWarming {
		t.Fatalf("phase = %q，应为 Warming", got.Status.Phase)
	}
	// Service 要建出来，selector 指向本次发布（4.2）。
	var svc corev1.Service
	if err := f.c.Get(f.ctx(), client.ObjectKey{Namespace: fixtureNamespace, Name: fixtureName}, &svc); err != nil {
		t.Fatalf("Service 没建出来: %v", err)
	}
	if svc.Spec.Selector[v1alpha1.LabelRelease] != got.Status.ActiveRelease {
		t.Fatalf("Service selector release = %q，应为 %q",
			svc.Spec.Selector[v1alpha1.LabelRelease], got.Status.ActiveRelease)
	}

	// 补 PodIP：fake client 没有 kubelet，5.2 要求 PodIP 非空才预热。
	f.givePodsIPAndGate(got.Status.ActiveRelease)

	// 第 5 轮：发一波预热（warmupCount 为 1），完成后置 Promoted 并落 stable*（4.2）。
	f.reconcile()
	got = f.get()
	if got.Status.Phase != v1alpha1.PhasePromoted {
		t.Fatalf("phase = %q，应为 Promoted（warmupSent=%+v）", got.Status.Phase, got.Status.WarmupSent)
	}
	if got.Status.StableRevision != cr.Spec.Revision {
		t.Fatalf("stableRevision = %q，应为 %q", got.Status.StableRevision, cr.Spec.Revision)
	}
	if got.Status.StableRelease != got.Status.ActiveRelease {
		t.Fatalf("stableRelease = %q，应与 activeRelease %q 一致", got.Status.StableRelease, got.Status.ActiveRelease)
	}
	if got.Status.StableTemplate == nil || got.Status.StableTemplateHash == "" {
		t.Fatal("Promoted 要落 stableTemplate 与 stableTemplateHash")
	}

	// 第 6 轮：写 history、清 activeRevision、回 Idle（4.1 末段）。
	f.reconcile()
	got = f.get()
	if got.Status.Phase != v1alpha1.PhaseIdle {
		t.Fatalf("phase = %q，应为 Idle", got.Status.Phase)
	}
	if got.Status.ActiveRevision != "" {
		t.Fatalf("回 Idle 要清 activeRevision，实际 %q", got.Status.ActiveRevision)
	}
	if len(got.Status.RevisionHistory) != 1 || got.Status.RevisionHistory[0].Result != v1alpha1.ResultSucceeded {
		t.Fatalf("revisionHistory 不对: %+v", got.Status.RevisionHistory)
	}

	// 第 7 轮：稳态，不该再建 Pod 也不该变阶段。
	f.reconcile()
	if got = f.get(); got.Status.Phase != v1alpha1.PhaseIdle || len(f.pods()) != 1 {
		t.Fatalf("稳态轮次异常: phase=%q pods=%d", got.Status.Phase, len(f.pods()))
	}
}

// ---- 3. 容量 ----

// 容量不够且策略为 fail 时置 Failed 并写 CapacityAvailable=False（详细设计 3.2、12.4）。
func TestPreflightCapacityInsufficient(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 2
	cr.Status.Phase = v1alpha1.PhasePreflight
	makePublication(t, cr, cr.Spec.Revision)

	// 单卡 16Gi 放不下 20Gi 的副本。
	f := newStageFixture(t, cr, testNode("n1", 16<<30, 1, 1))
	got := f.get()

	if _, err := f.r.runPreflight(f.ctx(), got); err != nil {
		t.Fatalf("runPreflight: %v", err)
	}

	after := f.get()
	if after.Status.Phase != v1alpha1.PhaseFailed {
		t.Fatalf("phase = %q，应为 Failed", after.Status.Phase)
	}
	if after.Status.PhaseReason != v1alpha1.ReasonCapacityInsufficient {
		t.Fatalf("phaseReason = %q，应为 CapacityInsufficient", after.Status.PhaseReason)
	}
	cond, ok := conditionOf(after, v1alpha1.ConditionCapacityAvailable)
	if !ok || cond.Status != v1alpha1.ConditionFalse || cond.Reason != v1alpha1.ReasonCapacityInsufficient {
		t.Fatalf("CapacityAvailable 不对: %+v (ok=%v)", cond, ok)
	}
	if !f.hasEvent(v1alpha1.ReasonCapacityInsufficient) {
		t.Fatal("缺 CapacityInsufficient Event")
	}
}

// 全部节点缺显存标签时 reason 用 NodeCapacityUnknown，并把 Degraded 置 True（详细设计 5.1 末段）。
func TestPreflightNodeCapacityUnknownDegrades(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Status.Phase = v1alpha1.PhasePreflight
	makePublication(t, cr, cr.Spec.Revision)

	bare := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "bare"}}
	bare.Status.Allocatable = corev1.ResourceList{
		corev1.ResourceName(v1alpha1.ResourceNvidiaGPU): *resource.NewQuantity(1, resource.DecimalSI),
	}

	f := newStageFixture(t, cr, bare)
	got := f.get()
	if _, err := f.r.runPreflight(f.ctx(), got); err != nil {
		t.Fatalf("runPreflight: %v", err)
	}

	after := f.get()
	if after.Status.Phase != v1alpha1.PhaseFailed {
		t.Fatalf("phase = %q，应为 Failed", after.Status.Phase)
	}
	if after.Status.PhaseReason != v1alpha1.ReasonNodeCapacityUnknown {
		t.Fatalf("phaseReason = %q，应为 NodeCapacityUnknown", after.Status.PhaseReason)
	}
	if cond, ok := conditionOf(after, v1alpha1.ConditionDegraded); !ok || cond.Status != v1alpha1.ConditionTrue {
		t.Fatalf("全部节点缺标签要置 Degraded=True: %+v ok=%v", cond, ok)
	}
}

// ---- 4. 换版本发布 ----

// 换版本时在 ScaleOut 建 canary，且不动正在服务的 stable（详细设计 4.3）。
func TestRolloutCreatesCanaryOnly(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	stable := makeStable(t, cr, cr.Spec.Revision)
	stablePod := testPod(cr, stable, 0, true, fixtureClock())

	// 用户把 revision 换掉。
	canary := makePublication(t, cr, "sha256:aaaabbbbccccddddeeeeffff0000111122223333444455556666777788889999")
	cr.Status.Phase = v1alpha1.PhaseScaleOut
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, stable)

	f := newStageFixture(t, cr, testNode("n1", 80<<30, 2, 1), stablePod)
	got := f.get()

	if _, err := f.r.runScaleOut(f.ctx(), got); err != nil {
		t.Fatalf("runScaleOut: %v", err)
	}

	if n := len(f.podsOf(canary)); n != 1 {
		t.Fatalf("canary Pod 有 %d 个，应为 1", n)
	}
	if n := len(f.podsOf(stable)); n != 1 {
		t.Fatalf("stable Pod 有 %d 个，应为 1（发布中不能动旧版本）", n)
	}
	// 换版本阶段 Service 仍指向 stable，不能提前切流（4.3：切流在 TrafficShift）。
	var svc corev1.Service
	if err := f.c.Get(f.ctx(), client.ObjectKey{Namespace: fixtureNamespace, Name: fixtureName}, &svc); err != nil {
		t.Fatalf("Service: %v", err)
	}
	if svc.Spec.Selector[v1alpha1.LabelRelease] != stable {
		t.Fatalf("ScaleOut 阶段 selector 应仍指向 stable %q，实际 %q",
			stable, svc.Spec.Selector[v1alpha1.LabelRelease])
	}
}

// 换版本就绪超时转 RollingBack（详细设计 3.2、4.3）。
func TestScaleOutReadinessTimeoutGoesRollingBack(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	stable := makeStable(t, cr, cr.Spec.Revision)
	canary := makePublication(t, cr, "sha256:1111222233334444555566667777888899990000aaaabbbbccccddddeeeeffff")
	cr.Status.Phase = v1alpha1.PhaseScaleOut
	cr.Status.RolloutStartedAt = timePtr(fixtureClock())
	cr.Status.PhaseStartedAt = timePtr(fixtureClock())
	// 豁免次数用尽，避免这一轮被判成排队（3.3）。
	cr.Status.ReconcileSkips = maxReconcileSkips

	f := newStageFixture(t, cr, testNode("n1", 80<<30, 2, 1),
		testPod(cr, stable, 0, true, fixtureClock()))
	// Pod 建出来但永远不就绪。
	f.r.Prober = stubProber{ready: false}

	got := f.get()
	if _, err := f.r.runScaleOut(f.ctx(), got); err != nil {
		t.Fatalf("runScaleOut: %v", err)
	}
	// 无进展超过 progressDeadlineSeconds 后由超时判定接管（3.3）。
	f.clk.Advance(time.Duration(v1alpha1.DefaultProgressDeadlineSeconds+10) * time.Second)
	got = f.get()
	if _, err := f.r.advance(f.ctx(), got); err != nil {
		t.Fatalf("advance: %v", err)
	}

	after := f.get()
	if after.Status.Phase != v1alpha1.PhaseRollingBack {
		t.Fatalf("phase = %q，应为 RollingBack（换版本就绪超时不进 Failed）", after.Status.Phase)
	}
	if !f.hasEvent(v1alpha1.ReasonTimeout) && !f.hasEvent(v1alpha1.ReasonReadinessTimeout) {
		t.Fatalf("缺超时 Event: %v", f.events())
	}
	// canary 的 Pod 必须真的建出来了：超时判的是「建出来了但一直不就绪」，
	// 建不出来属于另一类故障（容量 / 准入），不能靠超时来兜。
	if n := len(f.podsOf(canary)); n != 1 {
		t.Fatalf("canary Pod 有 %d 个，应为 1", n)
	}
}

// ---- 5. 观察期 ----

// 观察期连续不达标满 failureThreshold 时转回滚（详细设计 5.3）。
func TestAnalysisFailureRollsBack(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	stable := makeStable(t, cr, cr.Spec.Revision)
	canary := makePublication(t, cr, "sha256:9999888877776666555544443333222211110000aaaabbbbccccddddeeeeffff")
	cr.Status.Phase = v1alpha1.PhaseAnalysis
	cr.Status.AnalysisState = &v1alpha1.AnalysisState{}
	cr.Status.PhaseStartedAt = timePtr(fixtureClock())

	f := newStageFixture(t, cr, testNode("n1", 80<<30, 2, 1),
		testPod(cr, stable, 0, true, fixtureClock()),
		testPod(cr, canary, 0, true, fixtureClock()))
	f.r.Analyzer = stubAnalyzer{pass: false}

	for i := 0; i < int(v1alpha1.DefaultAnalysisFailureThreshold); i++ {
		got := f.get()
		if _, err := f.r.runAnalysis(f.ctx(), got); err != nil {
			t.Fatalf("runAnalysis 第 %d 轮: %v", i+1, err)
		}
		f.clk.Advance(time.Duration(v1alpha1.DefaultAnalysisSampleIntervalSeconds+1) * time.Second)
	}

	after := f.get()
	if after.Status.AnalysisState == nil ||
		after.Status.AnalysisState.OverLimitStreak < v1alpha1.DefaultAnalysisFailureThreshold {
		t.Fatalf("overLimitStreak 未累计: %+v", after.Status.AnalysisState)
	}
	if after.Status.Phase != v1alpha1.PhaseRollingBack {
		t.Fatalf("phase = %q，应为 RollingBack（autoRollback=true）", after.Status.Phase)
	}
	if !f.hasEvent(v1alpha1.ReasonAnalysisFailed) {
		t.Fatalf("缺 AnalysisFailed Event: %v", f.events())
	}
}

// 判失败时 Event 要写清「指标、阈值、实测值」三个数（5.3 末段）。
//
// 这里的坑是「阈值」有两个：指标阈值（毫秒）和连续点数阈值。实跑时打出来的告警是
// 「实测 4875，阈值 3」—— 3 是连续点数，不是毫秒阈值，读的人会以为阈值配错了。
func TestAnalysisFailureEventCarriesMetricNumbers(t *testing.T) {
	state := &v1alpha1.AnalysisState{OverLimitStreak: 3, LastMetric: "vllm:time_to_first_token_seconds", LastObserved: 4875}
	rules := []v1alpha1.MetricRule{{Name: "vllm:time_to_first_token_seconds", Unit: v1alpha1.UnitMillisecond, Threshold: 2000}}

	msg := analysisFailureMessage(state, rules, 3)

	for _, want := range []string{"vllm:time_to_first_token_seconds", "4875", "2000"} {
		if !strings.Contains(msg, want) {
			t.Fatalf("message 缺 %q：%s", want, msg)
		}
	}
	if strings.Contains(msg, "阈值 3") {
		t.Fatalf("阈值写成了连续点数阈值：%s", msg)
	}
}

// 采不到指标的点没有阈值可写，文案不能编一个指标名出来。
func TestAnalysisFailureEventForUncollectedMetrics(t *testing.T) {
	state := &v1alpha1.AnalysisState{OverLimitStreak: 3, LastMetric: analysisMetricsUnavailable}

	msg := analysisFailureMessage(state, nil, 3)

	if !strings.Contains(msg, "采不到") {
		t.Fatalf("采不到指标时要说清楚：%s", msg)
	}
	if strings.Contains(msg, "阈值") {
		t.Fatalf("没有指标阈值时不该写阈值：%s", msg)
	}
}

// 首个采不到数据的点按「丢弃」处理：不加 validSamples，也不加 overLimitStreak（5.3）。
func TestAnalysisDiscardsFirstUncollectedSample(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	stable := makeStable(t, cr, cr.Spec.Revision)
	canary := makePublication(t, cr, "sha256:deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef")
	cr.Status.Phase = v1alpha1.PhaseAnalysis
	cr.Status.AnalysisState = &v1alpha1.AnalysisState{}
	cr.Status.PhaseStartedAt = timePtr(fixtureClock())

	f := newStageFixture(t, cr, testNode("n1", 80<<30, 2, 1),
		testPod(cr, stable, 0, true, fixtureClock()),
		testPod(cr, canary, 0, true, fixtureClock()))
	f.r.Analyzer = discardAnalyzer{}

	got := f.get()
	if _, err := f.r.runAnalysis(f.ctx(), got); err != nil {
		t.Fatalf("runAnalysis: %v", err)
	}

	after := f.get()
	if after.Status.AnalysisState == nil {
		t.Fatal("analysisState 不该为 nil")
	}
	if after.Status.AnalysisState.ValidSamples != 0 || after.Status.AnalysisState.OverLimitStreak != 0 {
		t.Fatalf("首个未采到的点应丢弃，实际 %+v", after.Status.AnalysisState)
	}
	if after.Status.Phase != v1alpha1.PhaseAnalysis {
		t.Fatalf("丢一个点不该换阶段，实际 %q", after.Status.Phase)
	}
}

// ---- 6. 稳态：僵死重建 ----

// 稳态下超过 notReadyTimeoutSeconds 仍未就绪的位置按 stableTemplate 重建，计数写进 rebuildAttempts（4.1）。
func TestSteadyStateRebuildsZombiePod(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	cr.Spec.WarmupCount = int32Ptr(0)
	stable := makeStable(t, cr, cr.Spec.Revision)
	cr.Status.Phase = v1alpha1.PhaseIdle

	zombie := testPod(cr, stable, 0, false, fixtureClock().Add(-time.Hour))
	f := newStageFixture(t, cr, testNode("n1", 80<<30, 2, 1), zombie)
	// 稳态会先探测一轮再判僵死。僵尸的探测结论必须是「未就绪」，
	// 否则它按定义就不是僵尸 —— 那是 fixture 自相矛盾，不是产品行为。
	f.r.Prober = stubProber{ready: false}

	// 时钟推过 notReadyTimeoutSeconds 且超过 loadTimeoutSeconds（不在加载窗口内）。
	f.clk.Advance(time.Duration(v1alpha1.DefaultLoadTimeoutSeconds+60) * time.Second)

	got := f.get()
	if _, err := f.r.runSteadyState(f.ctx(), got); err != nil {
		t.Fatalf("runSteadyState: %v", err)
	}

	after := f.get()
	slot := v1alpha1.Slot{Release: stable, Index: 0}.String()
	if after.Status.RebuildAttempts[slot] != 1 {
		t.Fatalf("rebuildAttempts[%s] = %d，应为 1（%+v）", slot, after.Status.RebuildAttempts[slot], after.Status.RebuildAttempts)
	}
	// 重建后仍是 1 个副本（删了再建）。
	if n := len(f.podsOf(stable)); n != 1 {
		t.Fatalf("重建后 Pod 数 = %d，应为 1", n)
	}
}

// 稳态必须自己探一轮：扩容、补建、drain 补建出来的 Pod 都没经过 ScaleOut 的探测，
// 稳态不补 gate 它们就永远不 Ready，还会被僵死重建反复删。
//
// 实跑里就是这个现象：回滚补出来的 3dd8f5604e23/1 在进 Idle 后再没有一轮探测碰过它，
// 120 秒后被重建，重建出来的还是没人探，rebuildAttempts 打到上限。
func TestSteadyStateProbesAndSetsGate(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	cr.Spec.WarmupCount = int32Ptr(0)
	stable := makeStable(t, cr, cr.Spec.Revision)
	cr.Status.Phase = v1alpha1.PhaseIdle

	// 刚补建出来的 Pod：没有 gate。
	fresh := testPod(cr, stable, 0, false, fixtureClock())
	f := newStageFixture(t, cr, testNode("n1", 80<<30, 2, 1), fresh)

	got := f.get()
	if _, err := f.r.runSteadyState(f.ctx(), got); err != nil {
		t.Fatalf("runSteadyState: %v", err)
	}

	pods := f.podsOf(stable)
	if len(pods) != 1 {
		t.Fatalf("Pod 数 = %d，应为 1", len(pods))
	}
	if !gatePassed(&pods[0]) {
		t.Fatalf("稳态探测后 gate 应为 True，实际 conditions=%+v", pods[0].Status.Conditions)
	}
	if n := f.get().Status.RebuildAttempts[v1alpha1.Slot{Release: stable, Index: 0}.String()]; n != 0 {
		t.Fatalf("刚会就绪的 Pod 不该被重建，rebuildAttempts=%d", n)
	}
}

// ---- 7. 扩缩容 ----

// 扩容用 status.stableRevision 而不是 spec.revision（详细设计 4.8）。
func TestScalingUsesStableRevision(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 2
	cr.Spec.WarmupCount = int32Ptr(0)
	stableRevision := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	stable := makeStable(t, cr, stableRevision)
	// 先按 stable 版本造出已有副本，再把 spec.revision 改成另一版本（还没发布）。
	existing := testPod(cr, stable, 0, true, fixtureClock())
	cr.Spec.Revision = "sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	cr.Status.Phase = v1alpha1.PhaseIdle
	cr.Status.ObservedReplicas = 2

	f := newStageFixture(t, cr, testNode("n1", 120<<30, 4, 1), existing)

	got := f.get()
	if _, err := f.r.runScaling(f.ctx(), got); err != nil {
		t.Fatalf("runScaling: %v", err)
	}

	if n := len(f.podsOf(stable)); n != 2 {
		t.Fatalf("stable release 有 %d 个 Pod，应为 2", n)
	}
	for _, p := range f.pods() {
		if p.Labels[v1alpha1.LabelRevision] == pod.RevisionShortHash(cr.Spec.Revision) {
			t.Fatal("扩容用了 spec.revision 建 Pod，应按 status.stableRevision")
		}
	}
	after := f.get()
	if cond, ok := conditionOf(after, v1alpha1.ConditionCapacityAvailable); !ok || cond.Status != v1alpha1.ConditionTrue {
		t.Fatalf("扩容成功后 CapacityAvailable 应置 True: %+v ok=%v", cond, ok)
	}
}

// 扩容前容量不够就不建 Pod，容量 condition 置 False、phase 保持 Idle（详细设计 4.8）。
func TestScalingRejectedWhenCapacityInsufficient(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 3
	cr.Spec.WarmupCount = int32Ptr(0)
	stable := makeStable(t, cr, cr.Spec.Revision)
	cr.Status.Phase = v1alpha1.PhaseIdle

	// 只有一个卡位，已有 1 个副本，扩到 3 装不下。
	f := newStageFixture(t, cr, testNode("n1", 80<<30, 1, 1),
		testPod(cr, stable, 0, true, fixtureClock()))

	got := f.get()
	if _, err := f.r.runScaling(f.ctx(), got); err != nil {
		t.Fatalf("runScaling: %v", err)
	}

	if n := len(f.podsOf(stable)); n != 1 {
		t.Fatalf("容量不够时不该建 Pod，实际 %d 个", n)
	}
	after := f.get()
	if after.Status.Phase != v1alpha1.PhaseIdle {
		t.Fatalf("phase = %q，应保持 Idle", after.Status.Phase)
	}
	if cond, ok := conditionOf(after, v1alpha1.ConditionCapacityAvailable); !ok ||
		cond.Status != v1alpha1.ConditionFalse || cond.Reason != v1alpha1.ReasonCapacityInsufficient {
		t.Fatalf("CapacityAvailable 应为 False/CapacityInsufficient: %+v", cond)
	}
	if !f.hasEvent(v1alpha1.ReasonCapacityInsufficient) {
		t.Fatal("缺 CapacityInsufficient Event")
	}
}

// ---- 8. 12.7 基准刷新例外 ----

// 进行中的阶段不刷 observedReplicas，但要刷 observedSpecHash / observedRetry（12.7）。
func TestBaselineInFlightKeepsObservedReplicas(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Status.Phase = v1alpha1.PhaseWarming
	cr.Status.ObservedReplicas = 1
	cr.Status.ObservedSpecHash = "old-hash"
	cr.Status.ObservedRetry = "old-retry"
	cr.Spec.Replicas = 5

	f := newStageFixture(t, cr)
	got := f.get() // 入口视图：phase=Warming

	f.r.touchLastReconcile(f.ctx(), got, ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds})

	after := f.get()
	if after.Status.ObservedReplicas != 1 {
		t.Fatalf("observedReplicas = %d，进行中的阶段不该刷新", after.Status.ObservedReplicas)
	}
	if after.Status.ObservedSpecHash == "old-hash" {
		t.Fatal("observedSpecHash 应刷新")
	}
	if after.Status.ObservedRetry == "old-retry" {
		t.Fatal("observedRetry 应刷新")
	}
	if after.Status.LastReconcileAt == nil {
		t.Fatal("lastReconcileAt 必须写")
	}
}

// 回滚两阶段一个基准都不刷（12.7）。
func TestBaselineRollbackPhasesRefreshNothing(t *testing.T) {
	for _, phase := range []v1alpha1.Phase{v1alpha1.PhaseRollingBack, v1alpha1.PhaseRebuilding} {
		cr := newTestCR(fixtureName, fixtureNamespace)
		cr.Spec.Replicas = 7
		cr.Status.Phase = phase
		cr.Status.ObservedReplicas = 1
		cr.Status.ObservedSpecHash = "old-hash"
		cr.Status.ObservedRetry = "old-retry"

		f := newStageFixture(t, cr)
		got := f.get()
		f.r.touchLastReconcile(f.ctx(), got, ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds})

		after := f.get()
		if after.Status.ObservedReplicas != 1 || after.Status.ObservedSpecHash != "old-hash" ||
			after.Status.ObservedRetry != "old-retry" {
			t.Fatalf("%s 阶段不该刷新任何基准: %+v", phase, after.Status)
		}
	}
}

// abort 之后回到 Idle 的那一轮不刷基准（12.7：刷了下一轮会落进稳态，新版本发不出去）。
func TestBaselineAbortRoundRefreshNothing(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Status.Phase = v1alpha1.PhaseWarming
	cr.Status.ObservedReplicas = 1
	cr.Status.ObservedSpecHash = "old-hash"
	cr.Status.ObservedRetry = "old-retry"
	cr.Spec.Replicas = 3

	f := newStageFixture(t, cr)
	// 模拟 abort：本轮已经把 phase 写回 Idle 并清了 activeRevision。
	f.setStatus(func(st *v1alpha1.ModelRolloutStatus) {
		st.Phase = v1alpha1.PhaseIdle
		st.ActiveRevision = ""
		st.ActiveRelease = ""
	})
	entered := f.get()
	entered.Status.Phase = v1alpha1.PhaseWarming // 入口视图

	f.r.touchLastReconcile(f.ctx(), entered, ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds})

	after := f.get()
	if after.Status.ObservedSpecHash != "old-hash" || after.Status.ObservedReplicas != 1 {
		t.Fatalf("abort 轮次不该刷新基准: hash=%q replicas=%d",
			after.Status.ObservedSpecHash, after.Status.ObservedReplicas)
	}
}

// Failed 转 Idle 那一轮不刷新（12.7）。
func TestBaselineFailedToIdleRefreshNothing(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Status.Phase = v1alpha1.PhaseFailed
	cr.Status.ObservedSpecHash = "failed-hash"
	cr.Status.ObservedReplicas = 1

	f := newStageFixture(t, cr)
	f.setStatus(func(st *v1alpha1.ModelRolloutStatus) {
		st.Phase = v1alpha1.PhaseIdle
	})
	entered := f.get()
	entered.Status.Phase = v1alpha1.PhaseFailed

	f.r.touchLastReconcile(f.ctx(), entered, ReconcileResult{Requeue: true, AfterSeconds: steadyIntervalSeconds})

	after := f.get()
	if after.Status.ObservedSpecHash != "failed-hash" {
		t.Fatalf("Failed→Idle 那一轮不该刷新 observedSpecHash，实际 %q", after.Status.ObservedSpecHash)
	}
}

// RolledBack 写历史那一轮：指纹等于 stable 才刷（12.7）。
func TestRolledBackRefreshesOnlyWhenSpecEqualsStable(t *testing.T) {
	// 情形一：spec 已经等于 stable（人工回滚后的正常状态）→ 刷。
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.WarmupCount = int32Ptr(0)
	stable := makeStable(t, cr, cr.Spec.Revision)
	cr.Status.Phase = v1alpha1.PhaseRolledBack
	cr.Status.ActiveRelease = "some-canary"
	cr.Status.ObservedSpecHash = "obsolete"

	f := newStageFixture(t, cr, testNode("n1", 80<<30, 2, 1), testPod(cr, stable, 0, true, fixtureClock()))
	got := f.get()
	if _, err := f.r.runRolledBack(f.ctx(), got); err != nil {
		t.Fatalf("runRolledBack: %v", err)
	}
	after := f.get()
	wantFP, err := SpecFingerprint(after.Spec)
	if err != nil {
		t.Fatalf("算指纹: %v", err)
	}
	if after.Status.ObservedSpecHash != wantFP {
		t.Fatalf("指纹等于 stable 时应刷新 observedSpecHash，实际 %q，应为 %q",
			after.Status.ObservedSpecHash, wantFP)
	}
	if after.Status.Phase != v1alpha1.PhaseIdle {
		t.Fatalf("phase = %q，应为 Idle", after.Status.Phase)
	}

	// 情形二：用户回滚期间改成第三个版本 → 不刷（保留新意图）。
	cr2 := newTestCR(fixtureName, fixtureNamespace)
	cr2.Spec.WarmupCount = int32Ptr(0)
	stable2 := makeStable(t, cr2, cr2.Spec.Revision)
	cr2.Spec.Revision = "sha256:aaaa0000aaaa0000aaaa0000aaaa0000aaaa0000aaaa0000aaaa0000aaaa0000"
	cr2.Status.Phase = v1alpha1.PhaseRolledBack
	cr2.Status.ObservedSpecHash = "obsolete"

	f2 := newStageFixture(t, cr2, testNode("n1", 80<<30, 2, 1), testPod(cr2, stable2, 0, true, fixtureClock()))
	got2 := f2.get()
	if _, err := f2.r.runRolledBack(f2.ctx(), got2); err != nil {
		t.Fatalf("runRolledBack: %v", err)
	}
	after2 := f2.get()
	specFP, err := SpecFingerprint(after2.Spec)
	if err != nil {
		t.Fatalf("算指纹: %v", err)
	}
	if after2.Status.ObservedSpecHash == specFP {
		t.Fatal("第三个版本不该被记成已处理（12.7：指纹不等于 stable 时不刷）")
	}
}

// ---- 9. 8.1 错误分类 ----

// 4xx（非 409）置 Degraded=ApiError，返回 30 秒 RequeueAfter，不增加 retryCount。
func TestClassifyError4xxSetsApiError(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	f := newStageFixture(t, cr)
	got := f.get()

	bad := apierrors.NewBadRequest("webhook 拒绝")
	res := f.r.classifyError(f.ctx(), got, bad, ReconcileResult{})

	if res.AfterSeconds != apiErrorIntervalSeconds {
		t.Fatalf("AfterSeconds = %d，应为 %d", res.AfterSeconds, apiErrorIntervalSeconds)
	}
	after := f.get()
	if after.Status.RetryCount != 0 {
		t.Fatalf("4xx 不该计入 retryCount，实际 %d", after.Status.RetryCount)
	}
	cond, ok := conditionOf(after, v1alpha1.ConditionDegraded)
	if !ok || cond.Status != v1alpha1.ConditionTrue || cond.Reason != v1alpha1.ReasonApiError {
		t.Fatalf("Degraded 应为 True/ApiError: %+v ok=%v", cond, ok)
	}
}

// 409/5xx 计数，满 5 次置 Degraded=RetryExhausted（8.1）。
func TestClassifyErrorRetriesThenExhausts(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	f := newStageFixture(t, cr)

	// 记下每一轮的可重试退避：8.2 要求 1 秒起、每次翻倍、上限 5 秒，
	// 第 5 次满阈值之后改成 30 秒的稳态巡检（只读期由 handleRetryExhausted 接管）。
	var backoff []int32
	for i := 0; i < 5; i++ {
		got := f.get()
		conflict := apierrors.NewConflict(schema.GroupResource{Group: "modelrollout", Resource: "modelrollouts"}, "demo", nil)
		res := f.r.classifyError(f.ctx(), got, conflict, ReconcileResult{})
		backoff = append(backoff, res.AfterSeconds)
		f.clk.Advance(time.Second)
	}
	wantBackoff := []int32{1, 2, 4, 5, steadyIntervalSeconds}
	if len(backoff) != len(wantBackoff) {
		t.Fatalf("记到 %d 次退避，应为 %d 次: %v", len(backoff), len(wantBackoff), backoff)
	}
	for i := range wantBackoff {
		if backoff[i] != wantBackoff[i] {
			t.Fatalf("第 %d 次的可重试退避 = %d 秒，应为 %d 秒（8.2）: %v",
				i+1, backoff[i], wantBackoff[i], backoff)
		}
	}

	after := f.get()
	if after.Status.RetryCount != 5 {
		t.Fatalf("retryCount = %d，应为 5", after.Status.RetryCount)
	}
	cond, ok := conditionOf(after, v1alpha1.ConditionDegraded)
	if !ok || cond.Reason != v1alpha1.ReasonRetryExhausted {
		t.Fatalf("Degraded 应为 RetryExhausted: %+v ok=%v", cond, ok)
	}
	if last := f.r.classifyError(f.ctx(), f.get(), apierrors.NewConflict(
		schema.GroupResource{Resource: "x"}, "y", nil), ReconcileResult{}); last.AfterSeconds != steadyIntervalSeconds {
		t.Fatalf("耗尽后 AfterSeconds = %d，应为 %d", last.AfterSeconds, steadyIntervalSeconds)
	}
}

// Degraded=RetryExhausted 时只做只读巡检：无错则 retryCount 减一，减到 0 清 Degraded（8.1）。
func TestHandleRetryExhaustedDecrements(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Status.RetryCount = 2
	cr.Status.Phase = v1alpha1.PhaseIdle
	cr.Status.Conditions = []v1alpha1.Condition{{
		Type:   v1alpha1.ConditionDegraded,
		Status: v1alpha1.ConditionTrue,
		Reason: v1alpha1.ReasonRetryExhausted,
	}}

	f := newStageFixture(t, cr)

	// 第一次：2 → 1，仍是 Degraded。
	res, done := f.r.handleRetryExhausted(f.ctx(), f.get())
	if !done || res.AfterSeconds != steadyIntervalSeconds {
		t.Fatalf("耗尽期应返回 done=true 且 30 秒重排，实际 done=%v after=%d", done, res.AfterSeconds)
	}
	if got := f.get(); got.Status.RetryCount != 1 {
		t.Fatalf("retryCount = %d，应为 1", got.Status.RetryCount)
	}
	// 第二次：1 → 0，清 Degraded。
	if _, done := f.r.handleRetryExhausted(f.ctx(), f.get()); !done {
		t.Fatal("耗尽期必须返回 done=true")
	}
	after := f.get()
	if after.Status.RetryCount != 0 {
		t.Fatalf("retryCount = %d，应为 0", after.Status.RetryCount)
	}
	cond, ok := conditionOf(after, v1alpha1.ConditionDegraded)
	if !ok || cond.Status != v1alpha1.ConditionFalse {
		t.Fatalf("Degraded 应复位为 False: %+v ok=%v", cond, ok)
	}
	// 复位之后不再拦截正常流程。
	if _, done := f.r.handleRetryExhausted(f.ctx(), f.get()); done {
		t.Fatal("Degraded 已复位，不该继续只读巡检")
	}
}

// ---- 10. RollbackBlocked ----

// 指纹命中 lastFailedFingerprint 时只发 Event，reason 写 RollbackBlocked（3.2、9.2）。
func TestRollbackBlockedEmitsEvent(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.WarmupCount = int32Ptr(0)
	stable := makeStable(t, cr, cr.Spec.Revision)
	fp, err := SpecFingerprint(cr.Spec)
	if err != nil {
		t.Fatalf("算指纹: %v", err)
	}
	cr.Status.Phase = v1alpha1.PhaseIdle
	cr.Status.LastFailedFingerprint = fp
	// 模拟用户又提交了同一个失败版本：指纹与基准不同，但命中失败指纹。
	cr.Status.ObservedSpecHash = "previous"

	f := newStageFixture(t, cr, testNode("n1", 80<<30, 2, 1), testPod(cr, stable, 0, true, fixtureClock()))
	got := f.get()
	if _, err := f.r.runRollbackBlocked(f.ctx(), got); err != nil {
		t.Fatalf("runRollbackBlocked: %v", err)
	}

	if !f.hasEvent(v1alpha1.ReasonRollbackBlocked) {
		t.Fatalf("缺 RollbackBlocked Event: %v", f.events())
	}
	after := f.get()
	if after.Status.PhaseReason != v1alpha1.ReasonRollbackBlocked {
		t.Fatalf("phaseReason = %q，应为 RollbackBlocked（12.8 停在 Idle 的例外）", after.Status.PhaseReason)
	}
	if after.Status.Phase != v1alpha1.PhaseIdle {
		t.Fatalf("phase = %q，应保持 Idle", after.Status.Phase)
	}
}

// ---- 11. 人工回滚 ----

// 人工回滚从 Idle 进 RollingBack，并重置 rolloutStartedAt / rolloutID（4.6、4.1）。
func TestManualRollbackEntersRollingBack(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.WarmupCount = int32Ptr(0)
	stable := makeStable(t, cr, cr.Spec.Revision)
	cr.Status.Phase = v1alpha1.PhaseIdle
	cr.Status.RolloutStartedAt = nil
	cr.Status.RolloutID = "old-rollout-id"

	f := newStageFixture(t, cr, testNode("n1", 80<<30, 2, 1), testPod(cr, stable, 0, true, fixtureClock()))

	got := f.get()
	if _, err := f.r.runManualRollback(f.ctx(), got); err != nil {
		t.Fatalf("runManualRollback: %v", err)
	}

	after := f.get()
	if after.Status.Phase != v1alpha1.PhaseRollingBack {
		t.Fatalf("phase = %q，应为 RollingBack", after.Status.Phase)
	}
	if after.Status.RolloutStartedAt == nil {
		t.Fatal("进 RollingBack 要重置 rolloutStartedAt（4.1）")
	}
	if after.Status.RolloutID == "old-rollout-id" {
		t.Fatal("进 RollingBack 要换新的 rolloutID（4.1）")
	}
	if after.Status.PhaseReason != v1alpha1.ReasonAborted {
		t.Fatalf("phaseReason = %q，应为 Aborted（9.2）", after.Status.PhaseReason)
	}
}

// ---- 12. 预热失败 ----
// 失败位置数 ≥ max(1, ceil(位置数/2)) 判预热失败，首部署进 Failed（12.2、3.2）。
func TestWarmingFailedOnHalfPositions(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 2
	cr.Spec.WarmupCount = int32Ptr(3)
	cr.Spec.WarmupPrompts = []string{"hi", "there", "you"}

	release := makePublication(t, cr, cr.Spec.Revision)
	cr.Status.Phase = v1alpha1.PhaseWarming
	cr.Status.ObservedReplicas = 2

	pods := []client.Object{
		testPod(cr, release, 0, true, fixtureClock()),
		testPod(cr, release, 1, true, fixtureClock()),
	}

	f := newStageFixture(t, append(pods, testNode("n1", 120<<30, 4, 1), cr)...)
	// 预热永远打不通。
	f.r.Pods.HTTPClient = &http.Client{Transport: failTransport{}}

	// 一轮发满 3 条（并发上限 4），3 条全失败 → 两个位置都判失败 → 首部署进 Failed。
	got := f.get()
	if _, err := f.r.runWarming(f.ctx(), got); err != nil {
		t.Fatalf("runWarming: %v", err)
	}

	after := f.get()
	if after.Status.Phase != v1alpha1.PhaseFailed {
		t.Fatalf("首部署预热失败应进 Failed，实际 %q", after.Status.Phase)
	}
	if !f.hasEvent(v1alpha1.ReasonWarmupFailed) {
		t.Fatalf("缺 WarmupFailed Event: %v", f.events())
	}
}

type failTransport struct{}

func (failTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusInternalServerError,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader("")),
	}, nil
}

// ---- 13. 观察期通过 → Promoted ----

// 观察期到期且有效点够时通过：同一轮缩旧到 0、落 stable*、置 Promoted（4.3、5.3）。
func TestAnalysisPassedPromotesAndShrinksOld(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	cr.Spec.TrafficShiftDelaySeconds = 0
	stable := makeStable(t, cr, cr.Spec.Revision)
	canary := makePublication(t, cr, "sha256:1122334455667788112233445566778811223344556677881122334455667788")
	cr.Status.Phase = v1alpha1.PhaseAnalysis
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, canary)
	cr.Status.AnalysisState = &v1alpha1.AnalysisState{ValidSamples: 5, LastVerdict: "pass"}
	// 观察期已经到期（默认 300 秒）。
	cr.Status.PhaseStartedAt = timePtr(fixtureClock().Add(-400 * time.Second))

	f := newStageFixture(t, cr, testNode("n1", 120<<30, 4, 1),
		testPod(cr, stable, 0, true, fixtureClock()),
		testPod(cr, canary, 0, true, fixtureClock()))

	got := f.get()
	if _, err := f.r.runAnalysis(f.ctx(), got); err != nil {
		t.Fatalf("runAnalysis: %v", err)
	}

	after := f.get()
	if after.Status.Phase != v1alpha1.PhasePromoted {
		t.Fatalf("phase = %q，应为 Promoted", after.Status.Phase)
	}
	if after.Status.StableRelease != canary {
		t.Fatalf("stableRelease = %q，应为 canary 的 %q", after.Status.StableRelease, canary)
	}
	if n := len(f.podsOf(stable)); n != 0 {
		t.Fatalf("旧 release 还剩 %d 个 Pod，应缩到 0", n)
	}
	if n := len(f.podsOf(canary)); n != 1 {
		t.Fatalf("新 release 有 %d 个 Pod，应为 1", n)
	}
}

// ---- 14. 回滚装配：RollingBack → RolledBack → Idle ----

// 旧版本有可用副本时零中断切回：切 selector、缩 canary、扩旧版本，然后进 RolledBack（4.5 第一支）。
func TestRollingBackOldReadyThenRolledBack(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	cr.Spec.TrafficShiftDelaySeconds = 0
	stable := makeStable(t, cr, cr.Spec.Revision)
	canary := makePublication(t, cr, "sha256:aaaabbbbccccddddaaaabbbbccccddddaaaabbbbccccddddaaaabbbbccccdddd")
	cr.Status.Phase = v1alpha1.PhaseRollingBack
	cr.Status.PhaseReason = v1alpha1.ReasonAnalysisFailed
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, canary)
	cr.Status.ObservedReplicas = 1

	f := newStageFixture(t, cr, testNode("n1", 120<<30, 4, 1),
		testPod(cr, stable, 0, true, fixtureClock()),
		testPod(cr, canary, 0, true, fixtureClock()))

	got := f.get()
	if _, err := f.r.runRollingBack(f.ctx(), got); err != nil {
		t.Fatalf("runRollingBack: %v", err)
	}

	after := f.get()
	if after.Status.Phase != v1alpha1.PhaseRolledBack {
		t.Fatalf("phase = %q，应为 RolledBack", after.Status.Phase)
	}
	if after.Status.ServiceSelector[v1alpha1.LabelRelease] != stable {
		t.Fatalf("selector 没切回 stable：%+v", after.Status.ServiceSelector)
	}
	if n := len(f.podsOf(canary)); n != 0 {
		t.Fatalf("canary 还剩 %d 个 Pod，应缩到 0", n)
	}

	// 自动回滚的收尾：记 Failed 历史 + lastFailedFingerprint，转 Idle（4.5、12.7）。
	got = f.get()
	if _, err := f.r.runRolledBack(f.ctx(), got); err != nil {
		t.Fatalf("runRolledBack: %v", err)
	}
	final := f.get()
	if final.Status.Phase != v1alpha1.PhaseIdle {
		t.Fatalf("phase = %q，应为 Idle", final.Status.Phase)
	}
	if len(final.Status.RevisionHistory) != 1 ||
		final.Status.RevisionHistory[0].Result != v1alpha1.ResultFailed {
		t.Fatalf("自动回滚的 history 结果应为 Failed: %+v", final.Status.RevisionHistory)
	}
	if final.Status.LastFailedFingerprint == "" {
		t.Fatal("自动回滚要写 lastFailedFingerprint（拦重复发布）")
	}
}

// 旧版本 Pod 已被缩掉时先进 Rebuilding，按 stableTemplate 重建后再切回（4.5 第三支）。
func TestRebuildingRestoresStableThenRolledBack(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	cr.Spec.TrafficShiftDelaySeconds = 0
	cr.Spec.WarmupCount = int32Ptr(0)
	stable := makeStable(t, cr, cr.Spec.Revision)
	canary := makePublication(t, cr, "sha256:9999000099990000999900009999000099990000999900009999000099990000")
	cr.Status.Phase = v1alpha1.PhaseRebuilding
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, canary)
	cr.Status.ObservedReplicas = 1

	f := newStageFixture(t, cr, testNode("n1", 120<<30, 4, 1))

	got := f.get()
	if _, err := f.r.runRebuilding(f.ctx(), got); err != nil {
		t.Fatalf("runRebuilding: %v", err)
	}
	after := f.get()
	if n := len(f.podsOf(stable)); n != 1 {
		t.Fatalf("重建出 %d 个 stable Pod，应为 1", n)
	}
	if after.Status.Phase != v1alpha1.PhaseRolledBack {
		t.Fatalf("phase = %q，应为 RolledBack（重建并探测通过）", after.Status.Phase)
	}
	if after.Status.ServiceSelector[v1alpha1.LabelRelease] != stable {
		t.Fatalf("重建后 selector 应指回 stable：%+v", after.Status.ServiceSelector)
	}
}
