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

	"github.com/prometheus/client_golang/prometheus"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)

// 本文件实现详细设计 9.1 的 model_rollout_* 指标。
//
// 只定义设计里列出的那些，**不重复实现 controller-runtime / client-go 已有的**
// （reconcile_total、reconcile_errors_total、workqueue_depth、reconcile_time_seconds、
// workqueue_adds_total、workqueue_queue_duration_seconds）—— 那些挂在同一个 registry 上，
// 用现成的就行（9.1 的图里 M2 那一组明确写了「直接复用」）。
//
// 指标是**可观测性**而不是判定依据：控制器不读自己的指标做决策。
// 因此这里的计数失败不该影响 reconcile（prometheus 的 Counter.Add 本身也不会返回错误）。

var (
	// rolloutTotal 按结果计数一次发布的终局（Succeeded / Failed / Aborted，对应
	// revisionHistory 的 result 枚举）。中途的阶段迁移不计。
	rolloutTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "model_rollout_rollout_total",
			Help: "ModelRollout 发布完成次数，按 result 分（Succeeded/Failed/Aborted）。",
		},
		[]string{"result"},
	)

	// rolloutDurationSeconds 是一次发布从进 Preflight 到终局的耗时（9.1）。
	// 用 status.rolloutStartedAt 到写入历史的时刻，跨控制器重启仍然正确。
	rolloutDurationSeconds = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "model_rollout_rollout_duration_seconds",
			Help:    "ModelRollout 发布耗时（秒），从进 Preflight 到终局。",
			Buckets: []float64{30, 60, 120, 300, 600, 1200, 1800, 3600, 7200},
		},
		[]string{"result"},
	)

	// rollbackTotal 按触发来源计数回滚（自动失败回滚 / 人工中止）。
	rollbackTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "model_rollout_rollback_total",
			Help: "ModelRollout 回滚次数，按 source 分（Auto/Manual）。",
		},
		[]string{"source"},
	)

	// rollbackDurationSeconds 是一次回滚从进 RollingBack 到 RolledBack 的耗时。
	rollbackDurationSeconds = prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "model_rollout_rollback_duration_seconds",
			Help:    "ModelRollout 回滚耗时（秒），从进 RollingBack 到 RolledBack。",
			Buckets: []float64{10, 30, 60, 120, 300, 600, 1200, 1800},
		},
	)

	// capacityRejectedTotal 按 reason 计数容量拒绝（CapacityInsufficient / NodeCapacityUnknown）。
	// 两者处置完全不同，所以要分开：前者加卡，后者补节点标签（12.4）。
	capacityRejectedTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "model_rollout_capacity_rejected_total",
			Help: "ModelRollout 容量拒绝次数，按 reason 分（CapacityInsufficient/NodeCapacityUnknown）。",
		},
		[]string{"reason"},
	)

	// pendingTotal 按原因计数 Pod 长时间 Pending（显存不够 / 调度 / 镜像）。
	pendingTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "model_rollout_pending_total",
			Help: "ModelRollout 的 Pod 长时间 Pending 次数，按 reason 分。",
		},
		[]string{"reason"},
	)

	// phaseGauge 按阶段标出每个阶段的 CR 数量。
	//
	// 只有计数指标看不出卡在哪个阶段，所以这条必须有（9.1 末段）。
	// 用 GaugeVec + 每轮 Set 会互相覆盖，所以这里按「CR 名」记最近一次观察到的阶段，
	// 再用 phaseGauge 汇总 —— 见 observePhase。
	phaseGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "model_rollout_phase",
			Help: "当前处于各阶段的 ModelRollout 数量。",
		},
		[]string{"phase"},
	)

	// phaseStalledSeconds 记某个 CR 在当前阶段停留了多久。
	// label 只有 phase，不带 CR 名：CR 数量本身可能很多，逐 CR 打点会让 cardinality 失控。
	phaseStalledSeconds = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "model_rollout_phase_stalled_seconds",
			Help:    "ModelRollout 在进入下一阶段前停留的时长（秒），按 phase 分。",
			Buckets: []float64{30, 60, 120, 300, 600, 1200, 1800, 3600},
		},
		[]string{"phase"},
	)

	// statusWriteTotal 按动作计数 status 写（patch / history）。
	// 写失败率高说明 apiserver 有压力或对象在频繁冲突（6.3）。
	statusWriteTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "model_rollout_status_write_total",
			Help: "ModelRollout 的 status 写入次数，按 action/outcome 分。",
		},
		[]string{"action", "outcome"},
	)

	// eventTotal 按 reason 计数发出的 Event（含被去重丢掉的）。
	// suppressed 这一维很关键：它能量化「9.1 的 5 分钟去重到底压掉了多少」。
	eventTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "model_rollout_event_total",
			Help: "ModelRollout 的 Event 发送次数，按 reason/outcome 分（emitted/suppressed）。",
		},
		[]string{"reason", "outcome"},
	)
)

func init() {
	// 注册到 controller-runtime 的 registry，跟内置指标共用一个 /metrics 端点。
	metrics.Registry.MustRegister(
		rolloutTotal,
		rolloutDurationSeconds,
		rollbackTotal,
		rollbackDurationSeconds,
		capacityRejectedTotal,
		pendingTotal,
		phaseGauge,
		phaseStalledSeconds,
		statusWriteTotal,
		eventTotal,
	)
}

// ---- 打点入口 ----
//
// 都做成 Reconciler 的方法而不是裸函数，是为了让调用点读起来统一（r.metricsXxx），
// 也便于将来把 metrics 换成接口做测试。这里刻意不做成接口：指标是旁路，
// 单测直接看 prometheus 的 testutil 就够了，没必要为它引入一层抽象。

// observePhase 在阶段迁移时调用：给新阶段 +1、给旧阶段 -1。
//
// 用 GaugeVec 的 Inc/Dec 而不是每次全量重算：全量重算要列全部 CR，
// 而 reconciler 是单 worker，多一次全量列表不值得。
func (r *Reconciler) observePhase(from, to v1alpha1.Phase) {
	if from == to {
		return
	}
	if from != "" {
		phaseGauge.WithLabelValues(string(from)).Dec()
	}
	phaseGauge.WithLabelValues(string(to)).Inc()
}

// observePhaseStalled 在离开一个阶段时记录它停留了多久（9.1 的 phase_stalled_seconds）。
func (r *Reconciler) observePhaseStalled(phase v1alpha1.Phase, startedAt *metav1.Time, now time.Time) {
	if phase == "" || startedAt == nil {
		return
	}
	d := now.Sub(startedAt.Time)
	if d < 0 {
		return
	}
	phaseStalledSeconds.WithLabelValues(string(phase)).Observe(d.Seconds())
}

// observeRolloutFinished 记录一次发布的终局与耗时。
func (r *Reconciler) observeRolloutFinished(result string, startedAt *metav1.Time, now time.Time) {
	rolloutTotal.WithLabelValues(result).Inc()
	if startedAt == nil {
		return
	}
	if d := now.Sub(startedAt.Time); d >= 0 {
		rolloutDurationSeconds.WithLabelValues(result).Observe(d.Seconds())
	}
}

// observeRollbackFinished 记录一次回滚（source 取 Auto / Manual）。
func (r *Reconciler) observeRollbackFinished(source string, startedAt *metav1.Time, now time.Time) {
	rollbackTotal.WithLabelValues(source).Inc()
	if startedAt == nil {
		return
	}
	if d := now.Sub(startedAt.Time); d >= 0 {
		rollbackDurationSeconds.Observe(d.Seconds())
	}
}

// observeCapacityRejected 记录一次容量拒绝。reason 只能用 12.4 的两个取值。
func (r *Reconciler) observeCapacityRejected(reason string) {
	capacityRejectedTotal.WithLabelValues(reason).Inc()
}

// observePending 记录一次 Pod 长时间 Pending。
func (r *Reconciler) observePending(reason string) {
	pendingTotal.WithLabelValues(reason).Inc()
}

// observeStatusWrite 记录一次 status 写的结果。
func (r *Reconciler) observeStatusWrite(action string, err error) {
	outcome := "ok"
	if err != nil {
		outcome = "error"
	}
	statusWriteTotal.WithLabelValues(action, outcome).Inc()
}

// observeEvent 记录一次 Event 发送尝试（被去重压掉的记 suppressed）。
func (r *Reconciler) observeEvent(reason string, suppressed bool) {
	outcome := "emitted"
	if suppressed {
		outcome = "suppressed"
	}
	eventTotal.WithLabelValues(reason, outcome).Inc()
}
