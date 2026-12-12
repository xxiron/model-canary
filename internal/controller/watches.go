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

	discoveryv1 "k8s.io/api/discovery/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/xxiron/model-cutover/api/v1alpha1"
)

// modelCutoverPredicate 只在 spec generation 或重试标识变化时触发调谐。
//
// 其余事件类型沿用 predicate.Funcs 的默认行为（放行）。status 自身更新不 bump generation，
// 所以必须滤掉，否则每轮写 status 都会再触发一轮。
type modelCutoverPredicate struct {
	predicate.Funcs
}

// Update 只在 spec generation 或重试标识变化时放行。
func (modelCutoverPredicate) Update(updateEvent event.UpdateEvent) bool {
	oldObject, ok := updateEvent.ObjectOld.(*v1alpha1.ModelCutover)
	if !ok {
		return true
	}
	newObject, ok := updateEvent.ObjectNew.(*v1alpha1.ModelCutover)
	if !ok {
		return true
	}
	return oldObject.Generation != newObject.Generation ||
		oldObject.Spec.RetryToken != newObject.Spec.RetryToken
}

// podToModelCutover 把受管 Pod 的事件映射到所属 CR。
//
// 映射只用受管标签（CR 名 + namespace），Pod 的归属链核对在 Observe 里做：
// 这里只决定「叫醒谁」，不决定「它属于谁」。
func podToModelCutover() handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(_ context.Context, object client.Object) []reconcile.Request {
		crName := object.GetLabels()[v1alpha1.LabelName]
		if crName == "" || object.GetLabels()[v1alpha1.LabelRelease] == "" {
			return nil
		}
		return []reconcile.Request{{
			NamespacedName: client.ObjectKey{Namespace: object.GetNamespace(), Name: crName},
		}}
	})
}

// endpointSliceToModelCutover 把稳定 Service 的 EndpointSlice 事件映射到 CR。
func endpointSliceToModelCutover() handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(_ context.Context, object client.Object) []reconcile.Request {
		slice, ok := object.(*discoveryv1.EndpointSlice)
		if !ok {
			return nil
		}
		serviceName := slice.Labels[discoveryv1.LabelServiceName]
		if serviceName == "" {
			return nil
		}
		return []reconcile.Request{{
			NamespacedName: client.ObjectKey{Namespace: slice.Namespace, Name: serviceName},
		}}
	})
}
