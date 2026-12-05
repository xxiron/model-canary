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

// 本文件验证 9.1 的指标**接线**：打点函数本身由 metrics_test.go 覆盖，
// 这里只问一个问题——生产路径到底有没有调到它们。
//
// 只断言计数器：直方图的样本数在全局注册表里跨用例累加，按用例断言会互相干扰；
// 而「直方图被 Observe 过」与「计数 +1」来自同一个调用点，计数 +1 就足以证明整条接线。
// 耗时数值的正确性由 metrics_test.go 的 TestObserveRolloutFinished 覆盖。

import (
	"slices"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)

// StatusStore 是 status 的唯一写入口，Patch 与 AppendHistory 都要能报出来，
// 而且 action 要分得清（写历史与写字段的失败率不一样）。
func TestStatusStoreReportsEveryWrite(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	f := newStageFixture(t, cr)

	var got []string
	f.r.Status.OnWrite = func(action string, err error) {
		outcome := "ok"
		if err != nil {
			outcome = "error"
		}
		got = append(got, action+"/"+outcome)
	}

	if err := f.r.Status.Patch(f.ctx(), f.key(), func(st *v1alpha1.ModelRolloutStatus) {
		st.ObservedGeneration = 7
	}); err != nil {
		t.Fatalf("Patch 失败: %v", err)
	}

	record := v1alpha1.RevisionRecord{
		Revision: "sha256:aaa",
		Phase:    v1alpha1.PhasePromoted,
		Result:   v1alpha1.ResultSucceeded,
	}
	if err := f.r.Status.AppendHistory(f.ctx(), f.key(), record, f.clk.Now()); err != nil {
		t.Fatalf("AppendHistory 失败: %v", err)
	}

	want := []string{"patch/ok", "history/ok"}
	if !slices.Equal(got, want) {
		t.Fatalf("OnWrite 收到 %v，应为 %v", got, want)
	}

	// 没装回调时不能 panic：单测和 server 之外的工具会这么用。
	f.r.Status.OnWrite = nil
	if err := f.r.Status.Patch(f.ctx(), f.key(), func(st *v1alpha1.ModelRolloutStatus) {
		st.ObservedGeneration = 8
	}); err != nil {
		t.Fatalf("OnWrite 为 nil 时 Patch 失败: %v", err)
	}
}

// 容量拒绝只在「结论从可用变成不可用、或原因变了」时计一次。
//
// 稳态巡检每 30 秒复核一次容量，无条件计数会让计数器变成时间的函数，
// 而不是「被拒了几次」——那就没法拿它做告警阈值了。
func TestCapacityRejectedCountsOnlyOnTransition(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	f := newStageFixture(t, cr)

	insufficient := v1alpha1.ReasonCapacityInsufficient
	unknown := v1alpha1.ReasonNodeCapacityUnknown

	beforeInsuff := testutil.ToFloat64(capacityRejectedTotal.WithLabelValues(insufficient))
	beforeUnknown := testutil.ToFloat64(capacityRejectedTotal.WithLabelValues(unknown))

	// 1) 从无结论到不足：计一次。
	if err := f.r.setCapacityCondition(f.ctx(), f.get(), false, insufficient, "没有卡"); err != nil {
		t.Fatalf("第一次拒绝失败: %v", err)
	}
	// 2) 结论没变（稳态复核）：不再计。
	if err := f.r.setCapacityCondition(f.ctx(), f.get(), false, insufficient, "没有卡"); err != nil {
		t.Fatalf("复核失败: %v", err)
	}
	// 3) 原因变了（加卡 vs 补标签，处置不同）：再计一次。
	if err := f.r.setCapacityCondition(f.ctx(), f.get(), false, unknown, "节点没标签"); err != nil {
		t.Fatalf("换原因失败: %v", err)
	}
	// 4) 恢复可用之后又被拒：计一次。
	if err := f.r.setCapacityCondition(f.ctx(), f.get(), true, "", ""); err != nil {
		t.Fatalf("恢复可用失败: %v", err)
	}
	if err := f.r.setCapacityCondition(f.ctx(), f.get(), false, insufficient, "还是没有卡"); err != nil {
		t.Fatalf("再次拒绝失败: %v", err)
	}

	if got := testutil.ToFloat64(capacityRejectedTotal.WithLabelValues(insufficient)); got != beforeInsuff+2 {
		t.Fatalf("CapacityInsufficient 计数 = %v，应为 %v（首次 + 恢复后再次）", got, beforeInsuff+2)
	}
	if got := testutil.ToFloat64(capacityRejectedTotal.WithLabelValues(unknown)); got != beforeUnknown+1 {
		t.Fatalf("NodeCapacityUnknown 计数 = %v，应为 %v", got, beforeUnknown+1)
	}
}

// 发布成功只在 runPromoted 真正收尾时计一次；写历史成功但后续 patch 失败的重入不能重复计。
func TestPromotedRecordsRolloutFinishedOnce(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	// promote 意味着 stable 已经是 active，所以清空 activeRevision 之后
	// 重入算出来的 revision 与第一次相同，历史去重才成立（也是生产里的真实形态）。
	cr.Status.Phase = v1alpha1.PhasePromoted
	cr.Status.ActiveRevision = "sha256:abc"
	cr.Status.StableRevision = "sha256:abc"
	cr.Status.RolloutStartedAt = mustMetaTime(t, "2026-11-07T11:58:00Z")
	f := newStageFixture(t, cr)

	before := testutil.ToFloat64(rolloutTotal.WithLabelValues(v1alpha1.ResultSucceeded))

	if _, err := f.r.runPromoted(f.ctx(), f.get()); err != nil {
		t.Fatalf("第一次 runPromoted 失败: %v", err)
	}
	// 模拟「写历史 + 清 active* 成功、转 Idle 的 patch 失败」后的重入。
	if _, err := f.r.runPromoted(f.ctx(), f.get()); err != nil {
		t.Fatalf("重入 runPromoted 失败: %v", err)
	}

	if got := testutil.ToFloat64(rolloutTotal.WithLabelValues(v1alpha1.ResultSucceeded)); got != before+1 {
		t.Fatalf("rollout_total{Succeeded} = %v，应为 %v（重入不能重复计）", got, before+1)
	}
}

// 回滚终局：自动回滚记 Failed + source=Auto，人工回滚记 Aborted + source=Manual。
// 两者在 revisionHistory 和 9.1 的两个计数器上都要分开。
func TestRolledBackRecordsResultAndSource(t *testing.T) {
	t.Run("自动回滚", func(t *testing.T) {
		cr := newTestCR(fixtureName, fixtureNamespace)
		cr.Status.Phase = v1alpha1.PhaseRolledBack
		cr.Status.ActiveRevision = "sha256:bad"
		cr.Status.StableRevision = "sha256:stable"
		cr.Status.RolloutStartedAt = mustMetaTime(t, "2026-11-07T11:50:00Z")
		cr.Status.RollbackStartedAt = mustMetaTime(t, "2026-11-07T11:59:00Z")
		f := newStageFixture(t, cr)

		beforeRollout := testutil.ToFloat64(rolloutTotal.WithLabelValues(v1alpha1.ResultFailed))
		beforeRollback := testutil.ToFloat64(rollbackTotal.WithLabelValues("Auto"))

		if _, err := f.r.runRolledBack(f.ctx(), f.get()); err != nil {
			t.Fatalf("runRolledBack 失败: %v", err)
		}

		if got := testutil.ToFloat64(rolloutTotal.WithLabelValues(v1alpha1.ResultFailed)); got != beforeRollout+1 {
			t.Fatalf("rollout_total{Failed} = %v，应为 %v", got, beforeRollout+1)
		}
		if got := testutil.ToFloat64(rollbackTotal.WithLabelValues("Auto")); got != beforeRollback+1 {
			t.Fatalf("rollback_total{Auto} = %v，应为 %v", got, beforeRollback+1)
		}
	})

	t.Run("人工回滚", func(t *testing.T) {
		cr := newTestCR(fixtureName, fixtureNamespace)
		cr.Status.Phase = v1alpha1.PhaseRolledBack
		// 人工回滚从 Idle 进来，activeRevision 为空（上一轮收尾已清）。
		cr.Status.StableRevision = "sha256:stable"
		cr.Status.RolloutStartedAt = mustMetaTime(t, "2026-11-07T11:50:00Z")
		f := newStageFixture(t, cr)

		beforeRollout := testutil.ToFloat64(rolloutTotal.WithLabelValues(v1alpha1.ResultAborted))
		beforeRollback := testutil.ToFloat64(rollbackTotal.WithLabelValues("Manual"))

		if _, err := f.r.runRolledBack(f.ctx(), f.get()); err != nil {
			t.Fatalf("runRolledBack 失败: %v", err)
		}

		if got := testutil.ToFloat64(rolloutTotal.WithLabelValues(v1alpha1.ResultAborted)); got != beforeRollout+1 {
			t.Fatalf("rollout_total{Aborted} = %v，应为 %v", got, beforeRollout+1)
		}
		if got := testutil.ToFloat64(rollbackTotal.WithLabelValues("Manual")); got != beforeRollback+1 {
			t.Fatalf("rollback_total{Manual} = %v，应为 %v", got, beforeRollback+1)
		}
	})
}

// Event 走 Emit 时必须喂 event_total：emitted 与 suppressed 各计一边。
//
// 这条是实跑发现的：observe 一直只被单测直接调用，Emit / EmitWarning 两条真实路径
// 都没有调它，于是 /metrics 上连 event_total 这个 family 都不存在。
func TestEventRecorderFeedsEventTotal(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	f := newStageFixture(t, cr)

	reason := v1alpha1.ReasonProbeUnreachable
	beforeEmitted := testutil.ToFloat64(eventTotal.WithLabelValues(reason, "emitted"))
	beforeSuppressed := testutil.ToFloat64(eventTotal.WithLabelValues(reason, "suppressed"))

	rec := NewEventRecorder(f.rec, f.clk.Now)
	// 第一次发出去，紧接着两次被 5 分钟窗口压掉。
	_ = rec.EmitWarning(cr, reason, "第一次")
	_ = rec.EmitWarning(cr, reason, "第二次")
	_ = rec.EmitWarning(cr, reason, "第三次")

	if got := testutil.ToFloat64(eventTotal.WithLabelValues(reason, "emitted")); got != beforeEmitted+1 {
		t.Fatalf("emitted 计数 = %v，应为 %v", got, beforeEmitted+1)
	}
	if got := testutil.ToFloat64(eventTotal.WithLabelValues(reason, "suppressed")); got != beforeSuppressed+2 {
		t.Fatalf("suppressed 计数 = %v，应为 %v", got, beforeSuppressed+2)
	}
}

// 走一遍完整首部署，确认 9.1 的发布类指标真的被喂上了。
//
// 断言方式说明：直方图没法用 testutil.ToFloat64 取值，用 CollectAndCount 又只能数
// 「有几个 label 子项」，其它用例已经把这些子项建出来了，按子项数断言会随用例顺序飘。
// 所以这里只断言**计数器的增量**：`rollout_duration_seconds` 与 `rollout_total` 出自
// observeRolloutFinished 的同一个函数、相邻两行，计数器涨了就说明整个函数被调到了。
//
// 覆盖面：`capacity_rejected_total` 由 TestCapacityRejectedCountsOnlyOnTransition 覆盖；
// `pending_total` 由 stages_rollout 的 Pending 用例覆盖。
func TestFirstDeployFeedsRolloutMetrics(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	cr.Spec.WarmupCount = int32Ptr(1)
	cr.Spec.WarmupPrompts = []string{"hi"}
	cr.Status.Phase = v1alpha1.PhaseIdle

	f := newStageFixture(t, cr, testNode("n1", 80<<30, 2, 1))

	beforeTotal := testutil.ToFloat64(rolloutTotal.WithLabelValues(v1alpha1.ResultSucceeded))
	beforeWrites := testutil.ToFloat64(statusWriteTotal.WithLabelValues("patch", "ok"))

	// 与 TestFirstDeployFullFlow 同一串轮次：finalizer → Preflight → ScaleOut →
	// Warming → Promoted → Idle。
	f.reconcile()
	f.reconcile()
	release := f.get().Status.ActiveRelease
	f.reconcile()
	f.reconcile()
	f.givePodsIPAndGate(release)
	f.reconcile()
	f.reconcile()

	if got := f.get(); got.Status.Phase != v1alpha1.PhaseIdle {
		t.Fatalf("phase = %q，应为 Idle（首部署应当已经收尾）", got.Status.Phase)
	}

	if got := testutil.ToFloat64(rolloutTotal.WithLabelValues(v1alpha1.ResultSucceeded)); got != beforeTotal+1 {
		t.Fatalf("rollout_total{Succeeded} = %v，应为 %v（runPromoted 没有调到 observeRolloutFinished）", got, beforeTotal+1)
	}
	if got := testutil.ToFloat64(statusWriteTotal.WithLabelValues("patch", "ok")); got <= beforeWrites {
		t.Fatalf("status_write_total{patch,ok} = %v，应大于 %v（StatusStore 的 OnWrite 没接上）", got, beforeWrites)
	}
}

// 回滚耗时的起点由 transition 在进 RollingBack 时写，不能让阶段自己维护：
// 自动回滚会走 RollingBack → Rebuilding → RolledBack，进 Rebuilding 时 phaseStartedAt 被覆盖。
func TestTransitionRecordsRollbackStartedAt(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Status.Phase = v1alpha1.PhaseAnalysis
	f := newStageFixture(t, cr)

	if _, err := f.r.transition(f.ctx(), f.get(), v1alpha1.PhaseRollingBack, ""); err != nil {
		t.Fatalf("进 RollingBack 失败: %v", err)
	}
	got := f.get()
	if got.Status.RollbackStartedAt == nil {
		t.Fatal("进 RollingBack 后 rollbackStartedAt 仍为空，回滚耗时会没有起点")
	}
	started := got.Status.RollbackStartedAt.Time

	// 阶段内重入（RollingBack → RollingBack）不改起点，否则耗时会被一直归零。
	f.clk.Advance(30 * time.Second)
	if _, err := f.r.transition(f.ctx(), f.get(), v1alpha1.PhaseRollingBack, v1alpha1.ReasonCrashLoopBackOff); err != nil {
		t.Fatalf("RollingBack 内重入失败: %v", err)
	}
	reentered := f.get()
	if reentered.Status.RollbackStartedAt == nil || !reentered.Status.RollbackStartedAt.Time.Equal(started) {
		t.Fatalf("阶段内重入改了 rollbackStartedAt：%v → %v", started, reentered.Status.RollbackStartedAt)
	}

	// 经过 Rebuilding 也要保留（耗时覆盖整段回滚）。
	if _, err := f.r.transition(f.ctx(), f.get(), v1alpha1.PhaseRebuilding, ""); err != nil {
		t.Fatalf("进 Rebuilding 失败: %v", err)
	}
	if got := f.get(); got.Status.RollbackStartedAt == nil || !got.Status.RollbackStartedAt.Time.Equal(started) {
		t.Fatalf("进 Rebuilding 后 rollbackStartedAt 丢了：%v", got.Status.RollbackStartedAt)
	}

	// 回 Idle 清掉，下一次发布不该继承这段耗时。
	if _, err := f.r.transition(f.ctx(), f.get(), v1alpha1.PhaseIdle, ""); err != nil {
		t.Fatalf("回 Idle 失败: %v", err)
	}
	if got := f.get(); got.Status.RollbackStartedAt != nil {
		t.Fatalf("回 Idle 后 rollbackStartedAt 应清空，实际 %v", got.Status.RollbackStartedAt)
	}
}
