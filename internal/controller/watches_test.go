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

	"github.com/sjx/model-rollout/api/v1alpha1"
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
