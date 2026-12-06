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
	"time"

	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/xxiron/model-canary/internal/analyze"
	"github.com/xxiron/model-canary/internal/auth"
	"github.com/xxiron/model-canary/internal/clock"
	"github.com/xxiron/model-canary/internal/pod"
	"github.com/xxiron/model-canary/internal/probe"
	"github.com/xxiron/model-canary/internal/traffic"
)

// Path 是 Reconciler 内部的路由结论，不进 status（详细设计 6.1）。
type Path string

const (
	// PathFirstDeploy：stableRevision 为空，走 4.2。
	PathFirstDeploy Path = "FirstDeploy"
	// PathRollout：换版本发布，走 4.3 或 4.4。
	PathRollout Path = "Rollout"
	// PathScaling：只改 replicas，走 4.8。
	PathScaling Path = "Scaling"
	// PathSteady：稳态六件事。
	PathSteady Path = "Steady"
	// PathManualRollback：人工回滚，走 4.6。
	PathManualRollback Path = "ManualRollback"
	// PathRollbackBlocked：指纹命中 lastFailedFingerprint，只发 Event。
	PathRollbackBlocked Path = "RollbackBlocked"
)

// ReconcileResult 是每条路径的返回值。
//
// 比 ctrl.Result 多一个 Progressed：checkTimeout 需要「这一轮有没有进展」这个输入，
// 而进展的定义（详细设计 3.3）跨了阶段、Pod、指标、预热四类信号，只有各阶段自己知道。
type ReconcileResult struct {
	// Requeue 表示要重排；配合 AfterSeconds 决定多久后。
	Requeue bool
	// AfterSeconds 是下次重排的延迟。0 表示不重排。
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
// cmd/main.go 只调这个函数，保证 envtest 里的 NewTestReconciler 和生产路径
// 注入的是同一组接口（详细设计第 10 节）。
func NewReconciler(mgr ctrl.Manager) *Reconciler {
	clk := clock.Real{}

	// 鉴权 token 的来源：探测与预热共用同一个实例，缓存也共用。
	// 用 APIReader 而不是缓存 Client：为 Secret 建全量 informer 等于把集群里所有
	// Secret 拉进内存，为了一个 token 不值得。
	tokens := &auth.FromSecret{Reader: mgr.GetAPIReader()}

	r := &Reconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
		Clock:  clk,
		// Reader 必须是 APIReader（直读 apiserver），不能是带缓存的 Client：
		// 409 冲突后从缓存重读很可能拿到同一份陈旧对象，5 次重试全空转。
		Status: &StatusStore{Client: mgr.GetClient(), Reader: mgr.GetAPIReader()},
		// 读 Secret 也走直读：带缓存会逼出全集群 Secret 的 informer（见 Reconciler.APIReader）。
		APIReader: mgr.GetAPIReader(),
		// GetEventRecorderFor 是旧 events API，新的 GetEventRecorder 换的是另一套类型，
		// 事件记录器整条链路（去重、9.1 计数）都建在旧接口上，迁移要一起改，单开一轮做。
		//nolint:staticcheck // 见上
		Events:  NewEventRecorder(mgr.GetEventRecorderFor("modelcanary-controller"), nil),
		SM:      StateMachine{},
		Pods:    &pod.Manager{Client: mgr.GetClient(), Tokens: tokens},
		Traffic: &traffic.Manager{Client: mgr.GetClient()},
		// 探测和采样都依赖时间（加载窗口、基线 TTL）。不注入时钟的话，
		// envtest 快进假时钟时它们仍按真实时间算，用例表现与生产不一致。
		Prober:   &probe.Prober1{Now: clk.Now, Tokens: tokens},
		Analyzer: &analyze.Analyzer1{Clock: clk},
	}
	// 9.1 的 status_write_total 从 StatusStore 内部打点，用回调接回来，
	// 不让 StatusStore 反向依赖 Reconciler（见 StatusStore.OnWrite）。
	r.Status.OnWrite = r.observeStatusWrite
	return r
}

// secondsToDuration 把秒数转成 Duration，0 表示不重排。
func secondsToDuration(s int32) time.Duration {
	if s <= 0 {
		return 0
	}
	return time.Duration(s) * time.Second
}

// mergeRequeue 取多个「下次时间」里最小的那个（详细设计 12.6）。
//
// 同一轮里可能算出多个不同的下次时间，比如探测失败要 5 秒后重试、稳态巡检 30 秒。
// 取大的会把紧急的重试拖成 30 秒。
func mergeRequeue(after ...int32) int32 {
	best := int32(0)
	for _, v := range after {
		if v <= 0 {
			continue
		}
		if best == 0 || v < best {
			best = v
		}
	}
	return best
}
