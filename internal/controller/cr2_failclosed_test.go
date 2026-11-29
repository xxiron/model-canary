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
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/xxiron/model-rollout/api/v1alpha1"
	"github.com/xxiron/model-rollout/internal/capacity"
	"github.com/xxiron/model-rollout/internal/clock"
)

// 这一组测试钉住 CR2 #3 的修复：listPods 失败必须 fail-closed。
//
// 吞掉 List 错误会让空列表被下游当成「一个 Pod 都没有」，一次 API 抖动就能同时造成：
//   - 容量预检按 0 占用判够 → 多建 Pod → 抢显存 / Pending；
//   - cleanupStateMaps 把全部 probeState 清掉 → 探测计数从 0 重来；
//   - 回滚分支判成「旧 Pod 已被删」→ 去重建一个还在跑的旧版本。

// failingListClient 让所有 Pod List 失败，其余操作正常。
func failingListClient(t *testing.T, base client.Client) client.Client {
	t.Helper()
	return fake.NewClientBuilder().
		WithScheme(NewTestScheme()).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, ok := list.(*corev1.PodList); ok {
					return errors.New("simulated apiserver failure")
				}
				return c.List(ctx, list, opts...)
			},
		}).
		Build()
}


func TestListPodsPropagatesError(t *testing.T) {
	cr := newTestCR("t", "default")
	r := &Reconciler{Client: failingListClient(t, nil), Clock: clock.NewFake(fixtureClock())}

	if _, err := r.listPods(context.Background(), cr); err == nil {
		t.Fatal("List 失败时必须返回 error，不能返回空列表让下游当成「没有 Pod」")
	}
}

// 容量预检必须 fail-closed：占用清单列不出来就不许判「够」。
func TestPlanCapacityFailsClosedWhenPodsUnlistable(t *testing.T) {
	cr := newTestCR("t", "default")
	c := fake.NewClientBuilder().
		WithScheme(NewTestScheme()).
		WithObjects(cr).
		WithStatusSubresource(&v1alpha1.ModelRollout{}).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, ok := list.(*corev1.PodList); ok {
					return errors.New("simulated apiserver failure")
				}
				return cl.List(ctx, list, opts...)
			},
		}).
		Build()

	r := &Reconciler{
		Client:   c,
		Scheme:   NewTestScheme(),
		Clock:    clock.NewFake(fixtureClock()),
		Capacity: capacity.CapacityPlanner{},
	}

	_, _, err := r.planCapacity(context.Background(), cr, planRequest{
		mode:          capacity.ModePreflight,
		targetRelease: "rel",
		pending:       1,
	})
	if err == nil {
		t.Fatal("列不出占用清单时必须返回错误：按 0 占用判够会多建 Pod 抢显存")
	}
}

// 回滚分支的 noPodsForRelease 读不到时不能返回「没有 Pod」：
// 那会让调用方认为旧 release 已被缩掉，进而去重建一个还在跑的版本。
func TestNoPodsForReleaseFailClosed(t *testing.T) {
	cr := newTestCR("t", "default")
	r := &Reconciler{Client: failingListClient(t, nil), Clock: clock.NewFake(fixtureClock())}

	if r.noPodsForRelease(context.Background(), cr, "some-release") {
		t.Fatal("读不到 Pod 时必须保守返回 false（还有 Pod），不能返回 true")
	}
}


