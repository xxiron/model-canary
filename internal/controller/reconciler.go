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

	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	modelrolloutv1alpha1 "github.com/sjx/model-rollout/api/v1alpha1"
	"github.com/sjx/model-rollout/internal/analyze"
	"github.com/sjx/model-rollout/internal/capacity"
	"github.com/sjx/model-rollout/internal/clock"
	"github.com/sjx/model-rollout/internal/pod"
	"github.com/sjx/model-rollout/internal/probe"
	"github.com/sjx/model-rollout/internal/rollback"
	"github.com/sjx/model-rollout/internal/traffic"
)

// ErrNotImplemented 是骨架阶段的占位错误。写代码时逐个替换掉。
var ErrNotImplemented = errors.New("not implemented")

// Reconciler 是 ModelRollout 的协调器（详细设计 6.1 的类图）。
//
// 依赖全部通过接口注入，尤其是下面这几个：
//   - Clock：时间注入，envtest 里换成可快进的假时钟；
//   - Prober：就绪探测，envtest 里换成 stub（Pod 拿不到 IP，真探测会把所有 Pod 判成未就绪）；
//   - Analyzer：观察期采样，envtest 里换成 stub。
//
// 这三个不做成接口，envtest 根本推不动发布流程（详细设计第 10 节）。
type Reconciler struct {
	client.Client
	Scheme *runtime.Scheme

	Status *StatusStore
	Events *EventRecorder
	Clock  clock.Clock
	SM     StateMachine

	Capacity capacity.CapacityPlanner
	Pods     *pod.Manager
	Traffic  *traffic.Manager
	Prober   probe.Prober
	Analyzer analyze.Analyzer
	Backer   *rollback.Rollbacker
}

// +kubebuilder:rbac:groups=modelrollout.model-rollout.io,resources=modelrollouts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=modelrollout.model-rollout.io,resources=modelrollouts/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=modelrollout.model-rollout.io,resources=modelrollouts/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=pods/status,verbs=get;patch
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=discovery.k8s.io,resources=endpointslices,verbs=get;list;watch
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get;list;watch;create;update;patch;delete

// Reconcile 是主循环入口（详细设计 4.1）。
//
// 步骤固定：入口兜底空值 -> Route -> Step -> 超时判定 -> 末尾统一刷新基准。
// 基准（observedSpecHash、observedReplicas、observedRetry）每轮末尾统一刷新，
// 但有几个例外：进行中的阶段不刷 observedReplicas；回滚两阶段一个都不刷；
// Failed 转 Idle 那一轮不刷；abort 三个都不刷；reject 只刷 hash 和 retry。
// 例外清单见详细设计 12.7，不要在这里简写成「统一刷新」。
//
// TODO(coding): 实现入口逻辑、finalizer 增删、以及 8.1 的错误分类与 retryCount 记账。
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx).WithValues("rollout", req.NamespacedName.String())
	_ = log

	// 骨架阶段先把 CR 读出来，保证 watch/缓存链路是通的，其余逻辑留占位。
	cr := &modelrolloutv1alpha1.ModelRollout{}
	if err := r.Get(ctx, req.NamespacedName, cr); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	return ReconcileResult{
		Requeue:      true,
		AfterSeconds: int32(modelrolloutv1alpha1.DefaultSteadyStateIntervalSeconds),
	}.Result(), nil
}

// SetupWithManager 注册 controller、watch 和 predicate。
//
// Predicate 有三条容易漏的（详细设计 7）：
//   - ModelRollout 只看 generation 不够，改 retry 注解只 bump resourceVersion，事件会被滤掉，
//     必须「generation 或 retry 注解值任一变化」都放行；
//   - Pod 事件要带 model-rollout/name 标签或 owner 指向本 CR；
//   - Node 只看 gpu-memory-bytes 变化，创建/删除直接放行。
//
// 单 worker 是刻意的（MaxConcurrentReconciles 保持默认 1），理由见包注释。
//
// TODO(coding): 补 For/Owns/Watches 与 predicate。
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&modelrolloutv1alpha1.ModelRollout{}).
		Named("modelrollout").
		Complete(r)
}
