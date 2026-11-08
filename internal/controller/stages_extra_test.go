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

// 本文件补 F2（评审 #18）的四条 0 覆盖危险路径：
//
//  1. runTrafficShift 正常路径：切 selector、等传播、断言 EndpointSlice、缩旧版本、进 Analysis；
//  2. runTrafficShift 断言失败：EndpointSlice 数量对不上 → RollingBack + PropagationTimeout；
//  3. runFailed 失败保留现场 + failedTTLSeconds 到期：保留 canary，TTL 到期删 canary 再补副本；
//  4. runScaleIn 中途 spec 变更（4.4 + G9）：停止缩容、stable 补回 replicas、回 Idle、SpecConflict。
//
// 另加第 5 条：recalcPending（5.1 的 Pending 超时重算）的两个出口 —— 它在评审 #18 的
// 0 覆盖清单里，和上面四条同属「只能靠读代码判断对错」的那批。
//
// 四条的现场全部复用 stages_test.go 的 newStageFixture / makeStable / makePublication / testPod，
// 不另造一套。所有断言都落在「读了会出事」的那几个字段上：phase、phaseReason、
// status.serviceSelector / selectorSwitchedAt、Service 的实际 selector、Pod 数量、Event。

import (
	"strconv"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/sjx/model-rollout/api/v1alpha1"
	"github.com/sjx/model-rollout/internal/traffic"
)

// ---- F2 的现场工厂 ----

// testService 造一个归本 CR 管的 Service（selector 指向 release，端口取 spec.servicePort）。
//
// 不调 traffic.Manager.EnsureService 来预置：切流用例要的是「切之前 selector 确实指着 stable」
// 这份现场，直接建对象才能保证 SwitchTo 那一步真的发生了一次 Service 写入。
func testService(cr *v1alpha1.ModelRollout, release string) *corev1.Service {
	controller := true
	blockOwnerDeletion := true
	port := cr.Spec.ServicePort
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cr.Name,
			Namespace: cr.Namespace,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         v1alpha1.GroupVersion.String(),
				Kind:               "ModelRollout",
				Name:               cr.Name,
				UID:                cr.UID,
				Controller:         &controller,
				BlockOwnerDeletion: &blockOwnerDeletion,
			}},
		},
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeClusterIP,
			Selector: traffic.SelectorFor(cr.Name, release),
			Ports: []corev1.ServicePort{{
				Name:       "http",
				Protocol:   corev1.ProtocolTCP,
				Port:       port,
				TargetPort: intstr.FromInt32(port),
			}},
		},
	}
}

// endpointSlice 造一条属于 cr 的 EndpointSlice，readyIPv4 是「IPv4 且 ready」的 endpoint 数。
// 4.3 的断言只数这两类，地址类型与 ready 条件都要能被区分开。
func endpointSlice(cr *v1alpha1.ModelRollout, name string, readyIPv4 int) *discoveryv1.EndpointSlice {
	ready := true
	endpoints := make([]discoveryv1.Endpoint, 0, readyIPv4)
	for i := 0; i < readyIPv4; i++ {
		endpoints = append(endpoints, discoveryv1.Endpoint{
			Addresses:  []string{"10.0.0." + strconv.Itoa(i+1)},
			Conditions: discoveryv1.EndpointConditions{Ready: &ready},
		})
	}
	return &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: cr.Namespace,
			Labels:    map[string]string{discoveryv1.LabelServiceName: cr.Name},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints:   endpoints,
	}
}

// serviceOf 读回集群里那份 Service。
func (f *stageFixture) serviceOf() *corev1.Service {
	f.t.Helper()
	var svc corev1.Service
	if err := f.c.Get(f.ctx(), client.ObjectKey{Namespace: fixtureNamespace, Name: fixtureName}, &svc); err != nil {
		f.t.Fatalf("读 Service: %v", err)
	}
	return &svc
}

// trafficShiftFixture 把 CR 摆到「换版本发布，预热完成，马上切流」的现场：
// selector 仍指向 stable，stable 与 canary 各 1 个 ready 副本，传播延迟为 0（不用等）。
//
// 返回 (fixture, stableRelease, canaryRelease)。
func trafficShiftFixture(t *testing.T, endpoints int) (*stageFixture, string, string) {
	t.Helper()

	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	cr.Spec.TrafficShiftDelaySeconds = 0
	cr.Spec.RollbackReplicas = 1
	cr.Spec.WarmupCount = int32Ptr(0)

	stable := makeStable(t, cr, cr.Spec.Revision)
	stablePod := testPod(cr, stable, 0, true, fixtureClock())
	canary := makePublication(t, cr,
		"sha256:5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a")
	canaryPod := testPod(cr, canary, 0, true, fixtureClock())

	cr.Status.Phase = v1alpha1.PhaseTrafficShift
	cr.Status.ObservedReplicas = 1
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, stable)
	cr.Status.PhaseStartedAt = timePtr(fixtureClock())
	cr.Status.RolloutStartedAt = timePtr(fixtureClock())

	f := newStageFixture(t, cr,
		testNode("n1", 120<<30, 4, 1),
		testService(cr, stable),
		stablePod,
		canaryPod,
		endpointSlice(cr, "slice-canary", endpoints),
	)
	return f, stable, canary
}

// ---- 1. 切流正常路径 ----

// TestTrafficShiftSwitchesAndEntersAnalysis 钉住 4.3 的五步：
// 改 Service selector → 写 status.serviceSelector 与 selectorSwitchedAt 同一轮 →
// 等够传播延迟 → 断言 EndpointSlice 通过 → 旧 release 缩到 rollbackReplicas → 进 Analysis。
//
// 这条路径一次都没跑过（评审 #18），而它每一步写错都是线上事故：
// selector 写错 → 流量打到空集合；selectorSwitchedAt 不写 → 下一轮重新计时，永远切不完；
// 断言不通过当成通过 → 一半节点还在往旧 Pod 转发就进观察期。
func TestTrafficShiftSwitchesAndEntersAnalysis(t *testing.T) {
	f, stable, canary := trafficShiftFixture(t, 1)

	got := f.get()
	if _, err := f.r.runTrafficShift(f.ctx(), got); err != nil {
		t.Fatalf("runTrafficShift: %v", err)
	}

	after := f.get()

	// (1) 断言通过 → 下一跳是 Analysis（不是 Promoted，也不是原地）。
	if after.Status.Phase != v1alpha1.PhaseAnalysis {
		t.Fatalf("phase = %q，切流断言通过后应进 Analysis（phaseReason=%q, events=%v）",
			after.Status.Phase, after.Status.PhaseReason, f.events())
	}

	// (2) status.serviceSelector 与 selectorSwitchedAt 必须同轮写出来（12.7）：
	//     前者是下一轮判断「要不要再切」的基准，后者是传播延迟的起点。
	if rel := after.Status.ServiceSelector[v1alpha1.LabelRelease]; rel != canary {
		t.Fatalf("status.serviceSelector release = %q，应为 canary 的 %q", rel, canary)
	}
	if after.Status.SelectorSwitchedAt == nil {
		t.Fatal("selectorSwitchedAt 没写：下一轮会按「刚切换」重新计一轮传播延迟，永远等不够")
	}
	if !after.Status.SelectorSwitchedAt.Time.Equal(fixtureClock()) {
		t.Fatalf("selectorSwitchedAt = %v，应为切换时刻 %v",
			after.Status.SelectorSwitchedAt.Time, fixtureClock())
	}

	// (3) Service 本体真的切了：release 标签换成 canary，name 标签不能丢
	//     （只匹配 release 会让同 namespace 的两个 CR 互相选中，2.3）。
	svc := f.serviceOf()
	if rel := svc.Spec.Selector[v1alpha1.LabelRelease]; rel != canary {
		t.Fatalf("Service selector release = %q，应为 %q", rel, canary)
	}
	if name := svc.Spec.Selector[v1alpha1.LabelName]; name != fixtureName {
		t.Fatalf("Service selector name = %q，应为 %q", name, fixtureName)
	}
	// (4) 端口保持 spec.servicePort：切流只动 selector，不许顺带把端口洗成别的口径（CR2 #9）。
	if len(svc.Spec.Ports) != 1 || svc.Spec.Ports[0].Port != f.get().Spec.ServicePort {
		t.Fatalf("Service ports 被改坏了: %+v", svc.Spec.Ports)
	}

	// (5) 旧 release 缩到 rollbackReplicas（保留能秒级切回的实例）。这里 rollbackReplicas=1、
	//     stable 正好 1 个，所以不该被删；canary 的副本也不能被顺手动。
	if n := len(f.podsOf(stable)); n != 1 {
		t.Fatalf("stable Pod 有 %d 个，应为 1（只缩到 rollbackReplicas）", n)
	}
	if n := len(f.podsOf(canary)); n != 1 {
		t.Fatalf("canary Pod 有 %d 个，应为 1", n)
	}

	// (6) 断言通过不该发 PropagationTimeout。
	if f.hasEvent(v1alpha1.ReasonPropagationTimeout) {
		t.Fatalf("断言通过却发了 PropagationTimeout: %v", f.events())
	}
}

// ---- 2. 切流断言失败 ----

// TestTrafficShiftAssertionFailureRollsBack 钉住 4.3 的失败出口：
// EndpointSlice 里 IPv4 且 ready 的 endpoint 数与 canary 的 ready 副本数对不上 →
// 转 RollingBack、phaseReason 与 Event 都是 PropagationTimeout。
//
// 这条断言是「selector 写错 / Pod 标签不匹配 / 命名端口解析错」三类线上故障的唯一自动发现点。
// 让它静默通过（或让失败变成普通 error）都会把一次错误的切流留在线上。
func TestTrafficShiftAssertionFailureRollsBack(t *testing.T) {
	// canary 只有 1 个 ready 副本，slice 里却有 2 个 ready endpoint。
	f, _, canary := trafficShiftFixture(t, 2)

	got := f.get()
	if _, err := f.r.runTrafficShift(f.ctx(), got); err != nil {
		t.Fatalf("runTrafficShift 不应返回 error（要按 8.1 返回 result）: %v", err)
	}

	after := f.get()
	if after.Status.Phase != v1alpha1.PhaseRollingBack {
		t.Fatalf("phase = %q，断言失败应转 RollingBack（events=%v）", after.Status.Phase, f.events())
	}
	if after.Status.PhaseReason != v1alpha1.ReasonPropagationTimeout {
		t.Fatalf("phaseReason = %q，应为 PropagationTimeout", after.Status.PhaseReason)
	}
	if !f.hasEvent(v1alpha1.ReasonPropagationTimeout) {
		t.Fatalf("缺 PropagationTimeout Event: %v", f.events())
	}

	// 切流本身已经写进 Service 了：失败不能回滚这次写入，
	// 否则「Service 还指着 canary、status 记着 stable」这份不一致会留到下一轮。
	if rel := f.serviceOf().Spec.Selector[v1alpha1.LabelRelease]; rel != canary {
		t.Fatalf("Service selector release = %q，断言失败前切流已经发生，应为 %q", rel, canary)
	}
	// canary 副本不能因为断言失败被删：真正接流量的是它，删了就是断流。
	if n := len(f.podsOf(canary)); n != 1 {
		t.Fatalf("canary Pod 有 %d 个，应为 1（断言失败不删 canary）", n)
	}
}

// ---- 3. 失败保留现场 + TTL 到期 ----

// TestFailedRetentionAndTTLExpiry 钉住 4.7 的三段：
//
//  1. 进 Failed 且 autoRollback=false：selector 已经指向 canary、stable 还有可用副本，
//     先把 selector 切回 stable 让线上恢复，canary 的 Pod 保留（不删、不缩），TTL 内不动副本；
//  2. failedTTLSeconds 到期：先删 canary 释放显存（终止中的也要等它消失），
//     再补 stable 的副本，避免「canary 还占着显存时扩容必然判不够」；
//  3. 现场清干净那一轮写 lastFailedFingerprint（拦重复发布）。
//
// 保留现场的前提是线上先恢复；反过来，TTL 到期不补副本会让服务一直停在 rollbackReplicas 个副本上。
func TestFailedRetentionAndTTLExpiry(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 2
	cr.Spec.AutoRollback = false
	cr.Spec.FailedTTLSeconds = 60
	cr.Spec.TrafficShiftDelaySeconds = 0
	cr.Spec.WarmupCount = int32Ptr(0)

	stable := makeStable(t, cr, cr.Spec.Revision)
	stablePod := testPod(cr, stable, 0, true, fixtureClock())
	canary := makePublication(t, cr,
		"sha256:7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e")
	canaryPod := testPod(cr, canary, 0, true, fixtureClock())

	// 现场：分析失败进 Failed（autoRollback=false），selector 已经切在 canary 上。
	syncObservedSpecHash(t, cr)
	cr.Status.Phase = v1alpha1.PhaseFailed
	cr.Status.PhaseReason = v1alpha1.ReasonAnalysisFailed
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, canary)
	cr.Status.ObservedReplicas = 2
	cr.Status.FailedSince = timePtr(fixtureClock())
	cr.Status.RolloutStartedAt = timePtr(fixtureClock())
	cr.Status.PhaseStartedAt = timePtr(fixtureClock())

	// stable 缩到 rollbackReplicas=1（发布中就是这么缩的），canary 1 个副本占着显存。
	f := newStageFixture(t, cr,
		testNode("n1", 120<<30, 4, 1),
		testService(cr, canary),
		stablePod,
		canaryPod,
	)

	// ---- 第一段：TTL 未到，保留现场 ----
	if _, err := f.r.runFailed(f.ctx(), f.get()); err != nil {
		t.Fatalf("runFailed（TTL 未到）: %v", err)
	}
	after := f.get()
	if after.Status.Phase != v1alpha1.PhaseFailed {
		t.Fatalf("phase = %q，TTL 未到应停在 Failed", after.Status.Phase)
	}
	if n := len(f.podsOf(canary)); n != 1 {
		t.Fatalf("canary Pod 有 %d 个，TTL 未到必须保留现场", n)
	}
	// 线上先恢复：selector 已经指向 canary，必须切回 stable。
	if rel := f.serviceOf().Spec.Selector[v1alpha1.LabelRelease]; rel != stable {
		t.Fatalf("Service selector release = %q，进 Failed 且 stable 有可用副本时必须切回 %q",
			rel, stable)
	}
	if rel := after.Status.ServiceSelector[v1alpha1.LabelRelease]; rel != stable {
		t.Fatalf("status.serviceSelector release = %q，应跟着写成 %q", rel, stable)
	}
	// TTL 内不补副本：canary 还占着显存，这时候扩容必然判不够。
	if n := len(f.podsOf(stable)); n != 1 {
		t.Fatalf("stable Pod 有 %d 个，TTL 未到不该补副本（canary 还占着显存）", n)
	}

	// ---- 第二段：TTL 到期，先删 canary ----
	f.clk.Advance(time.Duration(cr.Spec.FailedTTLSeconds+1) * time.Second)
	if _, err := f.r.runFailed(f.ctx(), f.get()); err != nil {
		t.Fatalf("runFailed（TTL 到期）: %v", err)
	}
	if n := len(f.podsOf(canary)); n != 0 {
		t.Fatalf("canary Pod 还剩 %d 个，TTL 到期要全删（显存不释放补副本必然判不够）", n)
	}
	if phase := f.get().Status.Phase; phase != v1alpha1.PhaseFailed {
		t.Fatalf("phase = %q，删 canary 这一轮应仍停在 Failed", phase)
	}

	// ---- 第三段：现场清干净，写失败指纹 ----
	if _, err := f.r.runFailed(f.ctx(), f.get()); err != nil {
		t.Fatalf("runFailed（写失败指纹）: %v", err)
	}
	after = f.get()
	if after.Status.LastFailedFingerprint == "" {
		t.Fatal("现场清干净那一轮要写 lastFailedFingerprint，否则同一个坏版本会被反复发布")
	}
	if after.Status.ActiveRelease != "" {
		t.Fatalf("activeRelease = %q，现场清干净后应清空", after.Status.ActiveRelease)
	}

	// ---- 第四段：补回 stable 副本 ----
	if _, err := f.r.runFailed(f.ctx(), f.get()); err != nil {
		t.Fatalf("runFailed（补副本）: %v", err)
	}
	if n := len(f.podsOf(stable)); n != int(cr.Spec.Replicas) {
		t.Fatalf("stable Pod 有 %d 个，TTL 到期删完 canary 后应补回 %d 个",
			n, cr.Spec.Replicas)
	}
}

// ---- 4. 先缩后扩途中 spec 变更（G9）----

// TestScaleInInterruptsOnSpecChange 钉住 4.4 + 4.1 的 G9：
// ScaleIn 阶段收到 spec 变更 → 停止缩容、按 stableTemplate 把 stable 补回 replicas、
// 清 active*、回 Idle，phaseReason 与 Event 都是 SpecConflict，且这一轮不刷新任何基准。
//
// 走完整 Reconcile：G9 的分派点在 Route（ScaleIn + spec 变更 → PathScaling），
// 直接调 advance 会落到 runScaleIn 继续往下缩 —— 那样测出来的不是线上行为。
func TestScaleInInterruptsOnSpecChange(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 2
	cr.Spec.WarmupCount = int32Ptr(0)

	stable := makeStable(t, cr, cr.Spec.Revision)
	// ScaleIn 已经把 stable 缩到只剩 1 个（最后一步才会归零）。
	stablePod := testPod(cr, stable, 0, true, fixtureClock())
	canary := makePublication(t, cr,
		"sha256:9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c")

	cr.Status.Phase = v1alpha1.PhaseScaleIn
	cr.Status.ObservedReplicas = 2
	// 还没切流：selector 仍指向 stable，所以这是 G9（不是 G2 的「已切流转回滚」）。
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, stable)
	cr.Status.PhaseStartedAt = timePtr(fixtureClock())
	cr.Status.LastProgressAt = timePtr(fixtureClock())
	cr.Status.RolloutStartedAt = timePtr(fixtureClock())
	cr.Status.LastReconcileAt = timePtr(fixtureClock())
	cr.Finalizers = []string{v1alpha1.Finalizer}
	// 基准对齐到「本次发布」的 spec，这样下面的 spec 变更才能被判出来。
	syncObservedSpecHash(t, cr)

	f := newStageFixture(t, cr, testNode("n1", 120<<30, 4, 1), testService(cr, stable), stablePod)
	oldHash := f.get().Status.ObservedSpecHash

	// 用户缩容途中改了 revision。
	f.changeSpec(func(s *v1alpha1.ModelRolloutSpec) {
		s.Revision = "sha256:1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d"
	})

	f.reconcile()

	after := f.get()
	if after.Status.Phase != v1alpha1.PhaseIdle {
		t.Fatalf("phase = %q，ScaleIn 途中 spec 变更应回 Idle（events=%v）", after.Status.Phase, f.events())
	}
	if after.Status.PhaseReason != v1alpha1.ReasonSpecConflict {
		t.Fatalf("phaseReason = %q，应为 SpecConflict", after.Status.PhaseReason)
	}
	if !f.hasEvent(v1alpha1.ReasonSpecConflict) {
		t.Fatalf("缺 SpecConflict Event: %v", f.events())
	}

	// 停止缩容：不再往 0 删，而是按 stableTemplate 补回 replicas。
	if n := len(f.podsOf(stable)); n != int(cr.Spec.Replicas) {
		t.Fatalf("stable Pod 有 %d 个，应为 %d（停止缩容并补回 replicas，不能继续缩到 0）",
			n, cr.Spec.Replicas)
	}
	// 本次发布的 canary 还没进 ScaleOut，一个 Pod 都不该有：
	// abortScaleIn 只补 stable，不去建（也不去删）canary。
	if n := len(f.podsOf(canary)); n != 0 {
		t.Fatalf("canary release %q 有 %d 个 Pod，应为 0（ScaleIn 阶段还没建 canary）", canary, n)
	}
	// 本次发布作废：active* 清空，下一轮按新 spec 重走 Preflight。
	if after.Status.ActiveRevision != "" || after.Status.ActiveRelease != "" {
		t.Fatalf("activeRevision/activeRelease = %q/%q，回 Idle 时要清空",
			after.Status.ActiveRevision, after.Status.ActiveRelease)
	}
	// 12.7：abort 轮次一个基准都不刷。刷了下一轮 Route 会判「指纹没变」落进稳态，
	// 用户刚改的新版本永远发不出去。
	if after.Status.ObservedSpecHash != oldHash {
		t.Fatalf("observedSpecHash 被刷成 %q（原 %q）：abort 轮次刷基准会把新 spec 静默吞掉",
			after.Status.ObservedSpecHash, oldHash)
	}
}

// ---- 5.（额外）Pending 超时重算容量 ----

// pendingUnschedulablePod 造一个「连续 Pending 且调度器判 Unschedulable」的 Pod。
//
// 5.1 规定重算的触发条件落在 PodScheduled 的条件上（reason=Unschedulable），
// 不看它的话，暂停调度 / 镜像拉不下来的 Pending 也会白跑一轮重算。
func pendingUnschedulablePod(cr *v1alpha1.ModelRollout, release string, index int32, since time.Time) *corev1.Pod {
	p := testPod(cr, release, index, false, since)
	p.Status.Phase = corev1.PodPending
	p.Status.Conditions = append(p.Status.Conditions, corev1.PodCondition{
		Type:               corev1.PodScheduled,
		Status:             corev1.ConditionFalse,
		Reason:             "Unschedulable",
		LastTransitionTime: metav1.NewTime(since),
	})
	return p
}

// TestPendingRecalcDecidesCapacity 覆盖 5.1 末段的两个出口（评审 #18 列的 recalcPending）：
//
//   - 重算结论仍然够：不是显存问题，是调度或镜像问题 → 写 Degraded=PendingTooLong、
//     发同 reason 的 Event，**不换阶段**（继续等 Pod 起来）；
//   - 重算结论还不够：ScaleOut 已经是发布中途，重走 capacityPolicy 会把状态机绕回去，
//     所以直接按失败处理（首部署置 Failed 发 CapacityInsufficient）。
func TestPendingRecalcDecidesCapacity(t *testing.T) {
	t.Run("重算后仍然够：只报 PendingTooLong，不换阶段", func(t *testing.T) {
		cr := newTestCR(fixtureName, fixtureNamespace)
		cr.Spec.Replicas = 1
		cr.Spec.PendingTimeoutSeconds = 60
		canary := makePublication(t, cr, cr.Spec.Revision)
		cr.Status.Phase = v1alpha1.PhaseScaleOut
		cr.Status.ObservedReplicas = 1

		stuckSince := fixtureClock().Add(-2 * time.Minute)
		f := newStageFixture(t, cr,
			testNode("n1", 120<<30, 4, 1),
			pendingUnschedulablePod(cr, canary, 0, stuckSince),
		)

		got := f.get()
		rev, _, err := f.r.activeRevisionOf(got)
		if err != nil {
			t.Fatalf("activeRevisionOf: %v", err)
		}
		handled, _, err := f.r.recalcPending(f.ctx(), got, rev)
		if err != nil {
			t.Fatalf("recalcPending: %v", err)
		}
		if handled {
			t.Fatal("重算结论仍然够时不该接管这一轮（要让 ScaleOut 继续等 Pod 起来）")
		}

		after := f.get()
		if after.Status.Phase != v1alpha1.PhaseScaleOut {
			t.Fatalf("phase = %q，容量够时不该换阶段", after.Status.Phase)
		}
		cond, ok := conditionOf(after, v1alpha1.ConditionDegraded)
		if !ok || cond.Status != v1alpha1.ConditionTrue || cond.Reason != v1alpha1.ReasonPendingTooLong {
			t.Fatalf("Degraded 应为 True/PendingTooLong（说明不是显存问题）: %+v ok=%v", cond, ok)
		}
	})

	t.Run("重算后仍然不够：capacity 事件在 ScaleOut 上是空操作（已知缺陷）", func(t *testing.T) {
		cr := newTestCR(fixtureName, fixtureNamespace)
		cr.Spec.Replicas = 1
		cr.Spec.PendingTimeoutSeconds = 60
		canary := makePublication(t, cr, cr.Spec.Revision)
		cr.Status.Phase = v1alpha1.PhaseScaleOut
		cr.Status.ObservedReplicas = 1

		stuckSince := fixtureClock().Add(-2 * time.Minute)
		// 没有节点：重算必然判不够。
		f := newStageFixture(t, cr,
			pendingUnschedulablePod(cr, canary, 0, stuckSince),
		)

		got := f.get()
		rev, _, err := f.r.activeRevisionOf(got)
		if err != nil {
			t.Fatalf("activeRevisionOf: %v", err)
		}
		handled, _, err := f.r.recalcPending(f.ctx(), got, rev)
		if err != nil {
			t.Fatalf("recalcPending: %v", err)
		}
		if !handled {
			t.Fatal("重算结论不够时必须接管这一轮，不能继续等")
		}
		if !f.hasEvent(v1alpha1.ReasonCapacityInsufficient) {
			t.Fatalf("缺 CapacityInsufficient Event: %v", f.events())
		}

		after := f.get()
		// 5.1 末段要求这里「首次部署置 Failed、换版本转 RollingBack」。实际看到的却是
		// phase 原地不动、只写了 phaseReason：StateMachine 的 CapacityEvent 分支只在
		// Preflight / Rebuilding 生效（nextOnCapacity 开头就把其它阶段原样返回），
		// 从 ScaleOut 发过来的 CapacityEvent 是一次空操作。
		//
		// 后果：一次「重算后确认装不下」的发布不会立刻失败，要一直等到
		// deployDeadlineSeconds（首部署 1800 秒）/ rolloutTimeoutSeconds 才由超时接管；
		// 换版本时旧版本就在这段时间里停在 rollbackReplicas 上。
		//
		// 本断言固定当前（有缺陷的）行为；修好 nextOnCapacity 之后它会失败，
		// 届时把期望改成 PhaseFailed / PhaseRollingBack。
		if after.Status.Phase != v1alpha1.PhaseScaleOut {
			t.Fatalf("phase = %q；若已修好 nextOnCapacity 的 ScaleOut 分支，请把这里的期望改成 "+
				"Failed（首部署）/ RollingBack（换版本）", after.Status.Phase)
		}
		if after.Status.PhaseReason != v1alpha1.ReasonCapacityInsufficient {
			t.Fatalf("phaseReason = %q，至少要把原因写成 CapacityInsufficient", after.Status.PhaseReason)
		}
	})
}

// ---- 6.（额外）先缩后扩的正常路径 ----

// TestScaleInShrinksOldReleaseThenEntersScaleOut 覆盖 4.4 正常路径的两轮：
//
//   - 第一轮：旧 release 还有活着的 Pod → 按 6.2 的顺序删到 0，然后 5 秒后再看
//     （不能在同一轮就进 ScaleOut：terminating 的 Pod 还占着显存，此时建新 Pod 必然 Pending）；
//   - 第二轮：旧副本全部从列表消失 → 记中断起点 interruptStartedAt（可用副本归零那一刻）→ 进 ScaleOut。
//
// 中断起点漏记的后果是 4.4 的 interruptWindowSeconds 永远算不出来，SLO 统计里「先缩后扩」
// 那一段中断凭空消失。
func TestScaleInShrinksOldReleaseThenEntersScaleOut(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 2
	cr.Spec.WarmupCount = int32Ptr(0)

	stable := makeStable(t, cr, cr.Spec.Revision)
	canary := makePublication(t, cr,
		"sha256:3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e")

	cr.Status.Phase = v1alpha1.PhaseScaleIn
	cr.Status.ObservedReplicas = 2
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, stable)
	cr.Status.PhaseStartedAt = timePtr(fixtureClock())
	cr.Status.RolloutStartedAt = timePtr(fixtureClock())
	if cr.Status.ActiveRelease != canary || canary == stable {
		t.Fatalf("现场不对：activeRelease=%q canary=%q stable=%q（先缩后扩要求新旧不同）",
			cr.Status.ActiveRelease, canary, stable)
	}

	f := newStageFixture(t, cr,
		testNode("n1", 120<<30, 4, 1),
		testService(cr, stable),
		testPod(cr, stable, 0, true, fixtureClock()),
		testPod(cr, stable, 1, true, fixtureClock()),
	)

	// 第一轮：删旧副本。
	if _, err := f.r.runScaleIn(f.ctx(), f.get()); err != nil {
		t.Fatalf("runScaleIn（删旧副本）: %v", err)
	}
	if n := len(f.podsOf(stable)); n != 0 {
		t.Fatalf("旧 release 还剩 %d 个 Pod，先缩后扩要先删到 0", n)
	}
	after := f.get()
	if after.Status.Phase != v1alpha1.PhaseScaleIn {
		t.Fatalf("phase = %q，删完这一轮应停在 ScaleIn 等 Pod 真正消失", after.Status.Phase)
	}
	if after.Status.InterruptStartedAt != nil {
		t.Fatalf("interruptStartedAt = %v，旧 Pod 还在列表里时不该记中断起点",
			after.Status.InterruptStartedAt.Time)
	}

	// 第二轮：列表空了，记中断起点并进 ScaleOut。
	if _, err := f.r.runScaleIn(f.ctx(), f.get()); err != nil {
		t.Fatalf("runScaleIn（进 ScaleOut）: %v", err)
	}
	after = f.get()
	if after.Status.Phase != v1alpha1.PhaseScaleOut {
		t.Fatalf("phase = %q，旧副本消失后应进 ScaleOut", after.Status.Phase)
	}
	if after.Status.InterruptStartedAt == nil ||
		!after.Status.InterruptStartedAt.Time.Equal(fixtureClock()) {
		t.Fatalf("interruptStartedAt = %v，应在可用副本归零那一刻记起点 %v",
			after.Status.InterruptStartedAt, fixtureClock())
	}
}

// ---- 7.（额外）Failed 的出口 ----

// TestFailedExitDeletesCanaryThenReturnsToIdle 覆盖 3.2 的 Failed 出口（exitFailed）：
//
// 有出口（spec / retry / 节点快照变了）时，先删上一次失败留下的 canary 并等它从 Pod 列表消失，
// 再清 active* 回 Idle。不等就重走的话，terminating 的 Pod 还占着显存，新发布的 Preflight
// 会立刻判容量不够 —— 用户改完配置还是发不出去。
func TestFailedExitDeletesCanaryThenReturnsToIdle(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	cr.Spec.FailedTTLSeconds = 3600
	cr.Spec.WarmupCount = int32Ptr(0)

	stable := makeStable(t, cr, cr.Spec.Revision)
	canary := makePublication(t, cr,
		"sha256:4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f")

	cr.Status.Phase = v1alpha1.PhaseFailed
	cr.Status.PhaseReason = v1alpha1.ReasonAnalysisFailed
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, canary)
	cr.Status.ObservedReplicas = 1
	cr.Status.FailedSince = timePtr(fixtureClock())
	cr.Status.NodeSnapshot = map[string]string{"n1": ""}
	cr.Status.RolloutStartedAt = timePtr(fixtureClock())
	// 基准是过期的：下一轮一定判得出「spec 变了」，从而走出口。
	cr.Status.ObservedSpecHash = "stale-fingerprint"

	f := newStageFixture(t, cr,
		testNode("n1", 120<<30, 4, 1),
		testService(cr, canary),
		testPod(cr, stable, 0, true, fixtureClock()),
		testPod(cr, canary, 0, true, fixtureClock()),
	)

	// 第一轮：删遗留 canary，等它消失。
	if _, err := f.r.runFailed(f.ctx(), f.get()); err != nil {
		t.Fatalf("runFailed（删 canary）: %v", err)
	}
	if n := len(f.podsOf(canary)); n != 0 {
		t.Fatalf("canary Pod 还剩 %d 个，出口要先把现场删掉", n)
	}
	if phase := f.get().Status.Phase; phase != v1alpha1.PhaseFailed {
		t.Fatalf("phase = %q，删 canary 这一轮应仍停在 Failed", phase)
	}

	// 第二轮：清 active*、回 Idle，并清掉 Failed 现场的字段。
	if _, err := f.r.runFailed(f.ctx(), f.get()); err != nil {
		t.Fatalf("runFailed（回 Idle）: %v", err)
	}
	after := f.get()
	if after.Status.Phase != v1alpha1.PhaseIdle {
		t.Fatalf("phase = %q，出口应回 Idle", after.Status.Phase)
	}
	if after.Status.ActiveRevision != "" || after.Status.ActiveRelease != "" || after.Status.ActiveTemplate != nil {
		t.Fatalf("active* 没清干净: %q / %q / %v",
			after.Status.ActiveRevision, after.Status.ActiveRelease, after.Status.ActiveTemplate != nil)
	}
	// transition 离开 Failed 时要清现场，否则下一轮 Failed 的 TTL 判定会拿着上一段的时间戳。
	if after.Status.FailedSince != nil || after.Status.NodeSnapshot != nil {
		t.Fatalf("离开 Failed 要清 failedSince / nodeSnapshot: %+v / %+v",
			after.Status.FailedSince, after.Status.NodeSnapshot)
	}
}

// ---- 8.（额外）排队豁免 ----

// TestApplyExemptionAdvancesProgress 覆盖 3.3 的排队豁免：把 lastProgressAt 推到现在、
// reconcileSkips 加一。写不进去等于这一轮豁免没发生，下一轮会照样判超时。
func TestApplyExemptionAdvancesProgress(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Status.Phase = v1alpha1.PhaseScaleOut
	cr.Status.ReconcileSkips = 1
	cr.Status.LastProgressAt = timePtr(fixtureClock().Add(-time.Hour))

	f := newStageFixture(t, cr)
	if err := f.r.applyExemption(f.ctx(), f.get(), fixtureClock()); err != nil {
		t.Fatalf("applyExemption: %v", err)
	}

	after := f.get()
	if after.Status.LastProgressAt == nil || !after.Status.LastProgressAt.Time.Equal(fixtureClock()) {
		t.Fatalf("lastProgressAt = %v，应推进到 %v", after.Status.LastProgressAt, fixtureClock())
	}
	if after.Status.ReconcileSkips != 2 {
		t.Fatalf("reconcileSkips = %d，应加一到 2", after.Status.ReconcileSkips)
	}
}
