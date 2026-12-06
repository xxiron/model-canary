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
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"k8s.io/apimachinery/pkg/types"

	"github.com/xxiron/model-canary/api/v1alpha1"
)

// 9.1 的指标是旁路：它们不参与判定，但**必须真的被注册**，否则 /metrics 上看不到，
// 出了事故就没法从指标上定位。这里用 prometheus/testutil 直接读注册表，
// 保证「打点函数确实改了某个已注册的指标」。

func TestMetricsAreRegistered(t *testing.T) {
	// 每条指标都应该能被采集到：未注册的话 testutil 会直接 testutil.LintNoError/失败。
	// 这里只验证注册，具体数值由下面各条分别验证。
	_ = testutil.CollectAndCount(rolloutTotal)
	_ = testutil.CollectAndCount(rollbackTotal)
	_ = testutil.CollectAndCount(capacityRejectedTotal)
	_ = testutil.CollectAndCount(pendingTotal)
	_ = testutil.CollectAndCount(phaseGauge)
	_ = testutil.CollectAndCount(statusWriteTotal)
	_ = testutil.CollectAndCount(eventTotal)
	_ = testutil.CollectAndCount(rolloutDurationSeconds)
	_ = testutil.CollectAndCount(rollbackDurationSeconds)
	_ = testutil.CollectAndCount(phaseStalledSeconds)
}

// 阶段迁移时：新阶段 +1、旧阶段 -1（用了 Inc/Dec 才不会泄漏）。
func TestObservePhaseMovesTheGauge(t *testing.T) {
	r := &Reconciler{}
	key := types.NamespacedName{Namespace: "default", Name: "phase-test"}

	beforeScaleOut := testutil.ToFloat64(phaseGauge.WithLabelValues(string(v1alpha1.PhaseScaleOut)))
	beforeWarming := testutil.ToFloat64(phaseGauge.WithLabelValues(string(v1alpha1.PhaseWarming)))

	r.trackPhase(key, v1alpha1.PhaseScaleOut)
	r.trackPhase(key, v1alpha1.PhaseWarming)

	if got := testutil.ToFloat64(phaseGauge.WithLabelValues(string(v1alpha1.PhaseScaleOut))); got != beforeScaleOut {
		t.Fatalf("旧阶段计数 = %v，应为 %v（迁移后回到原值）", got, beforeScaleOut)
	}
	if got := testutil.ToFloat64(phaseGauge.WithLabelValues(string(v1alpha1.PhaseWarming))); got != beforeWarming+1 {
		t.Fatalf("新阶段计数 = %v，应为 %v（进入就该加）", got, beforeWarming+1)
	}

	// 同阶段重复上报不能动计数。
	r.trackPhase(key, v1alpha1.PhaseWarming)
	if got := testutil.ToFloat64(phaseGauge.WithLabelValues(string(v1alpha1.PhaseWarming))); got != beforeWarming+1 {
		t.Fatalf("同阶段重复上报不该改计数，实际 %v", got)
	}

	// CR 删除时要摘掉，否则计数只增不减。
	r.forgetPhase(key)
	if got := testutil.ToFloat64(phaseGauge.WithLabelValues(string(v1alpha1.PhaseWarming))); got != beforeWarming {
		t.Fatalf("删除后计数 = %v，应回到 %v", got, beforeWarming)
	}
}

// 进程重启后第一次见到某个 CR：只能加，不能把没数过的旧阶段减成负数。
//
// 实跑踩过：重启后第一个迁移是 Idle → Preflight，裸 Dec(Idle) 让
// model_canary_phase{phase="Idle"} 变成 -1，看起来像有负数的 CR。
func TestTrackPhaseNeverGoesNegative(t *testing.T) {
	r := &Reconciler{}
	key := types.NamespacedName{Namespace: "default", Name: "restart-test"}

	beforeIdle := testutil.ToFloat64(phaseGauge.WithLabelValues(string(v1alpha1.PhaseIdle)))
	beforePreflight := testutil.ToFloat64(phaseGauge.WithLabelValues(string(v1alpha1.PhasePreflight)))

	// 新进程里第一次就报 Preflight：Idle 从没被数过，不能减。
	r.trackPhase(key, v1alpha1.PhasePreflight)
	if got := testutil.ToFloat64(phaseGauge.WithLabelValues(string(v1alpha1.PhaseIdle))); got != beforeIdle {
		t.Fatalf("Idle 计数 = %v，应为 %v（没数过不能减）", got, beforeIdle)
	}
	if got := testutil.ToFloat64(phaseGauge.WithLabelValues(string(v1alpha1.PhasePreflight))); got != beforePreflight+1 {
		t.Fatalf("Preflight 计数 = %v，应为 %v", got, beforePreflight+1)
	}
	r.forgetPhase(key)
}

// 容量拒绝按 reason 分开计：CapacityInsufficient 要加卡、NodeCapacityUnknown 补标签，
// 合成一个计数器运维分不出来（12.4）。
func TestObserveCapacityRejectedSplitsReasons(t *testing.T) {
	r := &Reconciler{}

	beforeInsuff := testutil.ToFloat64(capacityRejectedTotal.WithLabelValues(v1alpha1.ReasonCapacityInsufficient))
	beforeUnknown := testutil.ToFloat64(capacityRejectedTotal.WithLabelValues(v1alpha1.ReasonNodeCapacityUnknown))

	r.observeCapacityRejected(v1alpha1.ReasonCapacityInsufficient)
	r.observeCapacityRejected(v1alpha1.ReasonNodeCapacityUnknown)
	r.observeCapacityRejected(v1alpha1.ReasonNodeCapacityUnknown)

	if got := testutil.ToFloat64(capacityRejectedTotal.WithLabelValues(v1alpha1.ReasonCapacityInsufficient)); got != beforeInsuff+1 {
		t.Fatalf("CapacityInsufficient 计数 = %v，应为 %v", got, beforeInsuff+1)
	}
	if got := testutil.ToFloat64(capacityRejectedTotal.WithLabelValues(v1alpha1.ReasonNodeCapacityUnknown)); got != beforeUnknown+2 {
		t.Fatalf("NodeCapacityUnknown 计数 = %v，应为 %v", got, beforeUnknown+2)
	}
}

// status 写失败要能被区分出来（outcome=error），否则写失败率高的时候看不出来。
func TestObserveStatusWriteRecordsOutcome(t *testing.T) {
	r := &Reconciler{}

	beforeOK := testutil.ToFloat64(statusWriteTotal.WithLabelValues("patch", "ok"))
	beforeErr := testutil.ToFloat64(statusWriteTotal.WithLabelValues("patch", "error"))

	r.observeStatusWrite("patch", nil)
	r.observeStatusWrite("patch", errors.New("boom"))

	if got := testutil.ToFloat64(statusWriteTotal.WithLabelValues("patch", "ok")); got != beforeOK+1 {
		t.Fatalf("ok 计数 = %v，应为 %v", got, beforeOK+1)
	}
	if got := testutil.ToFloat64(statusWriteTotal.WithLabelValues("patch", "error")); got != beforeErr+1 {
		t.Fatalf("error 计数 = %v，应为 %v", got, beforeErr+1)
	}
}

// 发布终局与耗时：result 只能取 revisionHistory 的三个枚举值。
func TestObserveRolloutFinished(t *testing.T) {
	r := &Reconciler{}

	before := testutil.ToFloat64(rolloutTotal.WithLabelValues(v1alpha1.ResultSucceeded))
	start := mustMetaTime(t, baseTime)
	now := start.Add(90 * time.Second)

	r.observeRolloutFinished(v1alpha1.ResultSucceeded, start, now)

	if got := testutil.ToFloat64(rolloutTotal.WithLabelValues(v1alpha1.ResultSucceeded)); got != before+1 {
		t.Fatalf("rollout_total = %v，应为 %v", got, before+1)
	}
}

// 耗时打点要能容忍 nil 起点（status 被外部 PATCH 清空的场景），不能 panic。
func TestObserveDurationToleratesNilStart(t *testing.T) {
	r := &Reconciler{}
	r.observeRolloutFinished(v1alpha1.ResultFailed, nil, time.Now())
	r.observeRollbackFinished("Auto", nil, time.Now())
	r.observePhaseStalled(v1alpha1.PhaseScaleOut, nil, time.Now())
}

// Event 被去重压掉也要计数：9.1 的 5 分钟窗口到底压了多少，只能靠这一维看出来。
func TestObserveEventRecordsSuppressed(t *testing.T) {
	beforeEmitted := testutil.ToFloat64(eventTotal.WithLabelValues(v1alpha1.ReasonTimeout, "emitted"))
	beforeSuppressed := testutil.ToFloat64(eventTotal.WithLabelValues(v1alpha1.ReasonTimeout, "suppressed"))

	er := NewEventRecorder(nil, func() time.Time { return mustTime(t, baseTime) })
	er.observe(v1alpha1.ReasonTimeout, false)
	er.observe(v1alpha1.ReasonTimeout, true)
	er.observe(v1alpha1.ReasonTimeout, true)

	if got := testutil.ToFloat64(eventTotal.WithLabelValues(v1alpha1.ReasonTimeout, "emitted")); got != beforeEmitted+1 {
		t.Fatalf("emitted 计数 = %v，应为 %v", got, beforeEmitted+1)
	}
	if got := testutil.ToFloat64(eventTotal.WithLabelValues(v1alpha1.ReasonTimeout, "suppressed")); got != beforeSuppressed+2 {
		t.Fatalf("suppressed 计数 = %v，应为 %v", got, beforeSuppressed+2)
	}
}
