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
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	modelrolloutv1alpha1 "github.com/xxiron/model-rollout/api/v1alpha1"
)

// 本文件实现详细设计第 7 节的事件源与 predicate。
//
// 为什么需要它们：只有 For(ModelRollout) 的话，Pod 被删、Node 加标签、Service 的 selector
// 被外部改掉这些事都只能等 RequeueAfter 轮询才发现 —— 稳态 30 秒、发布中 5 秒。
// 对「故障响应」来说 30 秒太慢，而第 7 节本来就列了这些事件源。
//
// 注意：**watch 与 RequeueAfter 不是二选一**。所有需要「等」的路径仍然靠 RequeueAfter
// （阶段超时、观察期采样、传播延迟、探测重试、Pending 重算、Failed TTL），
// watch 只是把「本来要等 30 秒才知道」的变更变成即时。设计 7 的图里 E4 和 E1/E2/E3 是并行的。

// ---- ModelRollout 自身的 predicate（第 7 节 F1）----

// modelRolloutPredicate 决定哪些 CR 事件值得唤醒 reconcile。
//
// 只看 generation 是不够的：改 retry 注解只 bump resourceVersion、不动 generation，
// 事件会被滤掉，于是 Failed 的软出口和 RebuildExhausted 的恢复通道一起断，
// 对象就永远躺在那里（详细设计 7 最后一段明确点了这条）。
type modelRolloutPredicate struct{}

func (modelRolloutPredicate) Create(event.CreateEvent) bool {
	return true
}

func (modelRolloutPredicate) Delete(event.DeleteEvent) bool {
	return true
}

func (modelRolloutPredicate) Update(e event.UpdateEvent) bool {
	oldCR, okOld := e.ObjectOld.(*modelrolloutv1alpha1.ModelRollout)
	newCR, okNew := e.ObjectNew.(*modelrolloutv1alpha1.ModelRollout)
	if !okOld || !okNew {
		return true
	}

	// 1. generation 变了：任何 spec 字段的改动都会 bump（含 replicas）。
	if oldCR.Generation != newCR.Generation {
		return true
	}

	// 2. retry 注解变了：这是 Failed 和 RebuildExhausted 的唯一软出口，必须放行。
	if newCR.Annotations[modelrolloutv1alpha1.AnnotationRetry] !=
		oldCR.Annotations[modelrolloutv1alpha1.AnnotationRetry] {
		return true
	}

	// 3. DeletionTimestamp 由空变非空：要跑 finalizer。
	if oldCR.DeletionTimestamp == nil && newCR.DeletionTimestamp != nil {
		return true
	}

	// 4. finalizers 变了：自己加完 finalizer 那一轮要回来继续跑。
	if !sameStrings(oldCR.Finalizers, newCR.Finalizers) {
		return true
	}

	// 5. 别的事件源不管：status 由控制器自己写，没必要唤回自己（会自旋）。
	return false
}

func (modelRolloutPredicate) Generic(event.GenericEvent) bool { return true }

// ---- Pod（第 7 节 F2）----

// podToModelRollout 把 Pod 的变更映射到它所属的 CR。
//
// 判据：带本项目的 name 标签（PodManager 一定会写），或者 ownerReference 指向本 CR。
// 两条都认是因为历史对象可能只满足其中一条；只认一条会让一部分 Pod 的变更静默丢失。
func podToModelRollout() handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		pod, ok := obj.(*corev1.Pod)
		if !ok || pod == nil {
			return nil
		}

		// 只处理本项目的 Pod：带 name 标签就够（2.3 规定这三个标签是控制器管理的）。
		crName := pod.Labels[modelrolloutv1alpha1.LabelName]
		if crName == "" {
			// 没有 name 标签时退回 ownerReference。
			if ref := controllerOwnerName(pod); ref != "" {
				crName = ref
			}
		}
		if crName == "" {
			return nil
		}

		return []reconcile.Request{{
			NamespacedName: types.NamespacedName{Namespace: pod.Namespace, Name: crName},
		}}
	})
}

// podPredicate 决定哪些 Pod 变更值得唤醒 reconcile。
//
// 必须滤掉控制器**自己写 gate 造成的那次更新**，否则就是自旋：
// 探测失败时 reason 里带连续失败次数（「连续 12 次探测失败」），每轮都在变，
// PatchPodCondition 每次都会真的写一次；这次写又触发 Pod 事件、把 CR 立刻重新入队，
// 下一轮马上再探测 —— 探测频率从设计的 5 秒一次变成 reconcile 速度。
//
// 实跑数据（docker-desktop，单节点，2 副本）：一个版本从 Preflight 到 Idle 共 594 次
// requeue_after，其中 Pod 加载的那 20 秒里探测了约 265 次，即 ~13 次/秒。
// 后果不只是 API 压力：每次探测都会真的打到模型服务上，观察期采样拿到的分布被探测器污染，
// 而探测本来就是「只读一下有没有 token」，不该变成压测。
//
// 注意判据不是「只放过 status 变化」——gate 本身就在 status 里。这里比的是
// **去掉自己那条 condition 之后**的可观测状态：阶段、PodIP、容器就绪/重启/状态、别的 condition。
// 控制器写 gate 引起的更新被滤掉，kubelet 引起的（容器 Running、Ready 翻转）照常放行。
type podPredicate struct{}

func (podPredicate) Create(event.CreateEvent) bool { return true }

func (podPredicate) Delete(event.DeleteEvent) bool { return true }

func (podPredicate) Generic(event.GenericEvent) bool { return true }

func (podPredicate) Update(e event.UpdateEvent) bool {
	oldPod, okOld := e.ObjectOld.(*corev1.Pod)
	newPod, okNew := e.ObjectNew.(*corev1.Pod)
	if !okOld || !okNew {
		// 类型对不上不是我们能判断的场景，放行比静默丢掉安全。
		return true
	}
	return podObservableState(oldPod) != podObservableState(newPod)
}

// podObservableState 把「控制器关心的 Pod 事实」拼成一个可比较的串。
//
// 只有这里列出来的字段变化才值得重排：它们要么改变就绪结论（容器就绪/重启/终止），
// 要么改变容量或探测结论（PodIP、NodeName），要么改变路由（Phase、删除中）。
func podObservableState(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}
	var b strings.Builder
	if pod.DeletionTimestamp != nil {
		b.WriteString("deleting|")
	}
	b.WriteString(pod.Spec.NodeName)
	b.WriteByte('|')
	b.WriteString(string(pod.Status.Phase))
	b.WriteByte('|')
	b.WriteString(pod.Status.PodIP)
	b.WriteByte('|')

	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		fmt.Fprintf(&b, "%s:%t:%d:%s|", cs.Name, cs.Ready, cs.RestartCount, containerStateKey(cs))
	}

	for i := range pod.Status.Conditions {
		c := &pod.Status.Conditions[i]
		// 自己写的那条不算：它就是自旋的来源（见 podPredicate 的注释）。
		if c.Type == corev1.PodConditionType(modelrolloutv1alpha1.ProbePassedCondition) {
			continue
		}
		fmt.Fprintf(&b, "%s=%s|", c.Type, c.Status)
	}
	return b.String()
}

// containerStateKey 只取状态里稳定的部分：Running/Waiting/Terminated 与它们的原因。
// 时间戳一律不进，否则容器一运行就每次心跳都「变化」。
func containerStateKey(cs *corev1.ContainerStatus) string {
	switch {
	case cs.State.Running != nil:
		return "running"
	case cs.State.Waiting != nil:
		return "waiting:" + cs.State.Waiting.Reason
	case cs.State.Terminated != nil:
		return fmt.Sprintf("terminated:%s:%d", cs.State.Terminated.Reason, cs.State.Terminated.ExitCode)
	default:
		return "unknown"
	}
}

// controllerOwnerName 取 Pod 的 controller ownerReference 里 Kind 为本 CR 的名字。
func controllerOwnerName(obj client.Object) string {
	for _, ref := range obj.GetOwnerReferences() {
		if ref.Kind != "ModelRollout" {
			continue
		}
		if ref.Controller != nil && !*ref.Controller {
			continue
		}
		return ref.Name
	}
	return ""
}

// ---- Node（第 7 节 F3）----

// nodeToModelRollouts 把 Node 的变更映射到需要重算容量的所有 CR。
//
// 为什麼是「所有」：容量计算依赖全局剩余显存（7 的末段解释了为什么单 worker），
// 一台节点上的显存标签变了，同 namespace 里每个 CR 的容量结论都可能变。
//
// 代价：节点事件会把所有 CR 入队一次。这在单 worker 下是可以接受的 ——
// 节点事件本来就很低频（打标签、加节点、删节点），而 predicate 已经把无关的 Node 变更
// 滤掉了（只看 gpu-memory-bytes 与创建/删除）。
func nodeToModelRollouts(c client.Reader) handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		node, ok := obj.(*corev1.Node)
		if !ok || node == nil {
			return nil
		}

		var list modelrolloutv1alpha1.ModelRolloutList
		if err := c.List(ctx, &list); err != nil {
			logf.FromContext(ctx).Error(err, "列出 ModelRollout 失败，节点事件无法分发",
				"node", node.Name)
			return nil
		}

		out := make([]reconcile.Request, 0, len(list.Items))
		for i := range list.Items {
			cr := &list.Items[i]
			out = append(out, reconcile.Request{
				NamespacedName: types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name},
			})
		}
		return out
	})
}

// nodePredicate 决定哪些 Node 事件值得唤醒 reconcile。
//
// 只看 model-rollout/gpu-memory-bytes 的变化，创建和删除直接放行（7 的 F3）：
// 运维补标签、加节点、下线节点都会改变容量结论；而节点的其它状态变化（心跳、条件）
// 与容量无关，放进来只会让队列变吵。
type nodePredicate struct{}

func (nodePredicate) Create(event.CreateEvent) bool { return true }

func (nodePredicate) Delete(event.DeleteEvent) bool { return true }

func (nodePredicate) Update(e event.UpdateEvent) bool {
	oldNode, okOld := e.ObjectOld.(*corev1.Node)
	newNode, okNew := e.ObjectNew.(*corev1.Node)
	if !okOld || !okNew {
		return true
	}
	return oldNode.Labels[modelrolloutv1alpha1.LabelNodeGPUMemoryBytes] !=
		newNode.Labels[modelrolloutv1alpha1.LabelNodeGPUMemoryBytes]
}

func (nodePredicate) Generic(event.GenericEvent) bool { return false }

// ---- Service（第 7 节 F5）----

// serviceToModelRollout 把 Service 的变更映射到同名 CR。
//
// Service 名就是 CR 名（4.2：同名 Service 不归本 CR 管时置 Failed），所以这里直接按名字映射。
func serviceToModelRollout() handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		if obj == nil {
			return nil
		}
		return []reconcile.Request{{
			NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: obj.GetName()},
		}}
	})
}

// servicePredicate 决定哪些 Service 事件值得唤醒 reconcile。
//
// 只关心 selector 被外部改掉（7 的 F5）：这是稳态「Service 漂移修复」和
// 「selector 自愈」要抓的异常。别的字段（端口、注解）改了不影响控制器的判断，
// 而且控制器自己写 selector 也会触发 update 事件 —— 那种要靠 Reconcile 内部的
// 「already 基于 Service 现况」判断来避免自旋，predicate 这里没法区分是谁改的。
type servicePredicate struct{}

func (servicePredicate) Create(event.CreateEvent) bool { return true }

func (servicePredicate) Delete(event.DeleteEvent) bool { return true }

func (servicePredicate) Update(e event.UpdateEvent) bool {
	oldSvc, okOld := e.ObjectOld.(*corev1.Service)
	newSvc, okNew := e.ObjectNew.(*corev1.Service)
	if !okOld || !okNew {
		return true
	}
	if len(oldSvc.Spec.Selector) != len(newSvc.Spec.Selector) {
		return true
	}
	for k, v := range oldSvc.Spec.Selector {
		if newSvc.Spec.Selector[k] != v {
			return true
		}
	}
	return false
}

func (servicePredicate) Generic(event.GenericEvent) bool { return false }

// sameStrings 比较两个字符串切片是否相同（顺序敏感：finalizer 顺序理论上有意义）。
func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
