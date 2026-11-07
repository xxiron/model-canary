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
	"time"

	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/sjx/model-rollout/internal/analyze"
	"github.com/sjx/model-rollout/internal/clock"
	"github.com/sjx/model-rollout/internal/pod"
	"github.com/sjx/model-rollout/internal/probe"
	"github.com/sjx/model-rollout/internal/rollback"
	"github.com/sjx/model-rollout/internal/traffic"
)

// Path 是 Reconciler 内部的路由结论，不进 status（详细设计 6.1）。
type Path string

const (
	PathFirstDeploy     Path = "FirstDeploy"
	PathRollout         Path = "Rollout"
	PathScaling         Path = "Scaling"
	PathSteady          Path = "Steady"
	PathManualRollback  Path = "ManualRollback"
	PathRollbackBlocked Path = "RollbackBlocked"
)

// ReconcileResult 是每条路径的返回值。比 ctrl.Result 多一个 Progressed，
// 给 checkTimeout 的 Progress 判定供货（详细设计 3.3「有进展」的定义）。
type ReconcileResult struct {
	Requeue      bool
	AfterSeconds int32
	// Progressed 表示这一轮算有进展。
	Progressed bool
}

// Result 把 ReconcileResult 转成 controller-runtime 的返回值。
//
// 8.1 的要求：出错也要返回带 RequeueAfter 的 result，不能返回 error，
// 否则对象的定时巡检就停了，Degraded 也不会再被复核。
func (r ReconcileResult) Result() ctrl.Result {
	return ctrl.Result{RequeueAfter: secondsToDuration(r.AfterSeconds)}
}

// NewReconciler 是生产环境的组装点：所有依赖在这里一次性注入。
// cmd/main.go 只调这个函数，不直接拼字段，保证 envtest 里的 NewTestReconciler
// 和生产路径注入的是同一组接口（详细设计第 10 节）。
func NewReconciler(mgr ctrl.Manager) *Reconciler {
	return &Reconciler{
		Client:  mgr.GetClient(),
		Scheme:  mgr.GetScheme(),
		Clock:   clock.Real{},
		Status:  &StatusStore{Client: mgr.GetClient()},
		Events:  NewEventRecorder(mgr.GetEventRecorderFor("modelrollout-controller"), nil),
		SM:      StateMachine{},
		Pods:    &pod.Manager{Client: mgr.GetClient(), Namespace: ""},
		Traffic: &traffic.Manager{Client: mgr.GetClient()},
		Prober:  &probe.Prober1{},
		Analyzer: &analyze.Analyzer1{},
		Backer:  &rollback.Rollbacker{},
	}
}

// Route 是 4.1 路由图的实现：读 CR，按 finalizer / 阶段 / 指纹与基准的差异决定这一轮走哪条路。
//
// 判定顺序是死的，不能换（详细设计 4.1 第二步）：
//  1. 先看 retry 变没变，变了就先清 lastFailedFingerprint；
//  2. 再看指纹有没有命中 lastFailedFingerprint，命中就只写 condition 不动作；
//  3. 最后看指纹变没变：变了进回滚或发布，没变就是稳态。
//
// 另有两条容易写错的：先看要不要发布、再看要不要扩缩容（反过来会先按新副本数把旧版本扩容，
// 吃掉 surge 需要的显存）；Failed 是终态，三个基准任一变化都算重启信号，包括只改 replicas，
// 这时不看 conflictPolicy。
//
// TODO(coding): 实现 4.1 的路由图，包括 abort/reject 分支和「等 canary 从列表消失再回入口重走」。
func (r *Reconciler) Route(_ context.Context, _ ctrl.Request) (Path, error) {
	return "", ErrNotImplemented
}

// Step 是 4.1 第三步的分派：按当前 phase 调对应阶段的实现（4.2 到 4.9、5.3）。
//
// TODO(coding): 按详细设计 4.1 末段的分派表实现。
func (r *Reconciler) Step(_ context.Context, _ ctrl.Request) (ReconcileResult, error) {
	return ReconcileResult{}, ErrNotImplemented
}

// secondsToDuration 把秒数转成 Duration，0 表示不重排。
func secondsToDuration(s int32) time.Duration {
	if s <= 0 {
		return 0
	}
	return time.Duration(s) * time.Second
}

// 便于测试直接构造 key。
var _ = struct{}{}
