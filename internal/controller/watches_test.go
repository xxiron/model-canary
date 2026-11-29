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

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)

// 详细设计第 7 节：predicate 决定哪些事件值得唤醒 reconcile。
// 判错的两种代价都很直接：
//   - 漏放行：事件被静默吞掉，对象躺在那里没人管（例如改 retry 注解救不出 Failed）；
//   - 多放行：队列被无关事件灌满，单 worker 下会挤掉真正该处理的。

func TestModelRolloutPredicateAllowsGenerationChange(t *testing.T) {
	old := newTestCR("t", "default")
	old.Generation = 1
	newCR := old.DeepCopy()
	newCR.Generation = 2

	if !(modelRolloutPredicate{}).Update(event.UpdateEvent{ObjectOld: old, ObjectNew: newCR}) {
		t.Fatal("spec 变了（generation bump）必须放行")
	}
}

// 改 retry 注解只 bump resourceVersion、不动 generation。漏掉这条，
// Failed 的软出口和 RebuildExhausted 的恢复通道会一起断（7 的末段明确点了）。
func TestModelRolloutPredicateAllowsRetryAnnotationChange(t *testing.T) {
	old := newTestCR("t", "default")
	old.Annotations = map[string]string{v1alpha1.AnnotationRetry: "1"}
	newCR := old.DeepCopy()
	newCR.Annotations[v1alpha1.AnnotationRetry] = "2"

	if !(modelRolloutPredicate{}).Update(event.UpdateEvent{ObjectOld: old, ObjectNew: newCR}) {
		t.Fatal("retry 注解变了必须放行，否则 Failed 永远出不来")
	}
}

func TestModelRolloutPredicateAllowsDeletionAndFinalizer(t *testing.T) {
	old := newTestCR("t", "default")

	// DeletionTimestamp 由空变非空 -> 要跑 finalizer。
	deleting := old.DeepCopy()
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	if !(modelRolloutPredicate{}).Update(event.UpdateEvent{ObjectOld: old, ObjectNew: deleting}) {
		t.Fatal("开始删除必须放行")
	}

	// finalizers 变化 -> 加完 finalizer 那一轮要回来继续跑。
	withFin := old.DeepCopy()
	withFin.Finalizers = []string{v1alpha1.Finalizer}
	if !(modelRolloutPredicate{}).Update(event.UpdateEvent{ObjectOld: old, ObjectNew: withFin}) {
		t.Fatal("finalizers 变化必须放行")
	}
}

// 只有 status 变化（控制器自己写的）不能放行，否则会自旋。
func TestModelRolloutPredicateIgnoresStatusOnlyUpdate(t *testing.T) {
	old := newTestCR("t", "default")
	old.Status.Phase = v1alpha1.PhasePreflight
	newCR := old.DeepCopy()
	newCR.Status.Phase = v1alpha1.PhaseScaleOut
	newCR.Status.ObservedSpecHash = "x"

	if (modelRolloutPredicate{}).Update(event.UpdateEvent{ObjectOld: old, ObjectNew: newCR}) {
		t.Fatal("纯 status 变化不能唤醒 reconcile，否则控制器会自旋")
	}
}

// ---- Node ----

func TestNodePredicateOnlyWatchesCapacityLabel(t *testing.T) {
	p := nodePredicate{}

	old := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name:   "n1",
		Labels: map[string]string{v1alpha1.LabelNodeGPUMemoryBytes: "25769803776"},
	}}

	// 无关标签变化：不放行。
	other := old.DeepCopy()
	other.Labels["team"] = "infer"
	if p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: other}) {
		t.Fatal("与容量无关的标签变化不该唤醒 reconcile")
	}

	// gpu-memory-bytes 变化：放行（运维补标签/换卡）。
	changed := old.DeepCopy()
	changed.Labels[v1alpha1.LabelNodeGPUMemoryBytes] = "51539607552"
	if !p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: changed}) {
		t.Fatal("gpu-memory-bytes 变化必须放行")
	}

	// 创建与删除直接放行（加节点/下线节点都改容量结论）。
	if !p.Create(event.CreateEvent{Object: old}) {
		t.Fatal("节点创建必须放行")
	}
	if !p.Delete(event.DeleteEvent{Object: old}) {
		t.Fatal("节点删除必须放行")
	}
}

// ---- Pod ----

// gatePod 造一个带 probe gate 的 Pod，用来验 Pod predicate。
func gatePod(gateStatus corev1.ConditionStatus, reason string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "t-aaaaaaaaaaaa-0",
			Namespace: "default",
			Labels:    map[string]string{v1alpha1.LabelName: "t"},
		},
		Spec: corev1.PodSpec{NodeName: "n1"},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.244.0.10",
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  "vllm",
				Ready: true,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
			Conditions: []corev1.PodCondition{
				{
					Type:   corev1.PodConditionType(v1alpha1.ProbePassedCondition),
					Status: gateStatus,
					Reason: reason,
				},
				{Type: corev1.PodReady, Status: corev1.ConditionFalse},
			},
		},
	}
}

// 控制器自己写 gate 造成的那次更新必须被滤掉。
//
// 探测失败时 reason 里带连续失败次数，每轮都在变，PatchPodCondition 每次都会真写一次。
// 这次写如果又把 CR 入队，下一轮立刻再探测 —— 探测频率就等于 reconcile 频率。
// 实跑里 Pod 加载的那 20 秒探测了约 265 次（~13 次/秒），这是自旋。
func TestPodPredicateIgnoresOwnGateWrites(t *testing.T) {
	p := podPredicate{}

	old := gatePod(corev1.ConditionFalse, "连续 12 次探测失败，判未就绪：取模型 id：/v1/models 返回 HTTP 503")
	newPod := old.DeepCopy()
	// 这就是 PatchPodCondition 写进去的全部内容：状态没变，reason 的计数和探测时间变了。
	newPod.Status.Conditions[0].Reason = "连续 13 次探测失败，判未就绪：取模型 id：/v1/models 返回 HTTP 503"
	newPod.Status.Conditions[0].LastProbeTime = metav1.Now()

	if p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: newPod}) {
		t.Fatal("只改了控制器自己写的 gate condition，不能唤醒 reconcile，否则探测会自旋")
	}
}

// kubelet 维护的 condition 变了要放行：gate 置 True 之后 kubelet 会把 PodReady 翻过来，
// 稳态巡检和发布推进都要看这个。
func TestPodPredicateAllowsKubeletConditionChange(t *testing.T) {
	p := podPredicate{}

	old := gatePod(corev1.ConditionTrue, "")
	newPod := old.DeepCopy()
	newPod.Status.Conditions[1].Status = corev1.ConditionTrue

	if !p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: newPod}) {
		t.Fatal("kubelet 的 PodReady 翻转必须放行")
	}
}

// 容器就绪/重启、PodIP、阶段这些「控制器真正依赖的事实」变了必须放行。
func TestPodPredicateAllowsRealStateChanges(t *testing.T) {
	p := podPredicate{}
	old := gatePod(corev1.ConditionFalse, "x")

	cases := []struct {
		name string
		edit func(*corev1.Pod)
		want bool
	}{
		{"容器变就绪", func(pod *corev1.Pod) { pod.Status.ContainerStatuses[0].Ready = false }, true},
		{"重启次数变化", func(pod *corev1.Pod) { pod.Status.ContainerStatuses[0].RestartCount = 1 }, true},
		{"容器 Waiting", func(pod *corev1.Pod) {
			pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}
		}, true},
		{"PodIP 变化", func(pod *corev1.Pod) { pod.Status.PodIP = "10.244.0.11" }, true},
		{"Pod 阶段变化", func(pod *corev1.Pod) { pod.Status.Phase = corev1.PodPending }, true},
		{"删除中", func(pod *corev1.Pod) { now := metav1.Now(); pod.DeletionTimestamp = &now }, true},
		{"注解变化与本轮无关", func(pod *corev1.Pod) {
			pod.Annotations = map[string]string{"x": "y"}
		}, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			newPod := old.DeepCopy()
			tc.edit(newPod)
			if got := p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: newPod}); got != tc.want {
				t.Fatalf("want %v, got %v", tc.want, got)
			}
		})
	}
}

// Pod 的创建/删除永远要放行：删除是「副本没了」的即时信号。
func TestPodPredicateAllowsCreateAndDelete(t *testing.T) {
	p := podPredicate{}
	pod := gatePod(corev1.ConditionTrue, "")

	if !p.Create(event.CreateEvent{Object: pod}) {
		t.Fatal("Pod 创建必须放行")
	}
	if !p.Delete(event.DeleteEvent{Object: pod}) {
		t.Fatal("Pod 删除必须放行")
	}
}

// ---- Service ----

func TestServicePredicateWatchesSelectorOnly(t *testing.T) {
	p := servicePredicate{}

	old := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "t", Namespace: "default"},
		Spec: corev1.ServiceSpec{Selector: map[string]string{
			v1alpha1.LabelName:    "t",
			v1alpha1.LabelRelease: "rel-a",
		}}}

	// selector 被外部改掉：放行（稳态的漂移修复要抓这个）。
	mangled := old.DeepCopy()
	mangled.Spec.Selector[v1alpha1.LabelRelease] = "rel-b"
	if !p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: mangled}) {
		t.Fatal("selector 变化必须放行")
	}

	// 端口等无关字段变化：不放行。
	portChanged := old.DeepCopy()
	portChanged.Spec.Ports = []corev1.ServicePort{{Port: 9000}}
	if p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: portChanged}) {
		t.Fatal("端口变化不影响控制器的判断，不该唤醒")
	}

	// 创建/删除放行：Service 被删掉要重建（4.3）。
	if !p.Create(event.CreateEvent{Object: old}) {
		t.Fatal("Service 创建必须放行")
	}
	if !p.Delete(event.DeleteEvent{Object: old}) {
		t.Fatal("Service 删除必须放行（被删掉要重建，否则流量断了没人管）")
	}
}
