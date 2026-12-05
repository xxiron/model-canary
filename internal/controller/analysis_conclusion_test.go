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

// 观察期的三种收尾：
//   - 证据够且达标：通过；
//   - 证据够但连续超标：回滚（AnalysisFailed）；
//   - 证据不足（有效点少于 3）：**放行 + 告警**，不判失败。
//
// 第三条是这次演进改的口径。原来的行为是「按不通过处理」，也就是把「没测到」
// 当成「测到不合格」，一次指标端点配错就会变成一次误回滚，而回滚重建权重要几十分钟。

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/xxiron/model-rollout/api/v1alpha1"
	"github.com/xxiron/model-rollout/internal/analyze"
	"github.com/xxiron/model-rollout/internal/traffic"
)

// 观察期到期但一个有效点都没有：放行、写 inconclusive、发警告事件。
func TestAnalysisInsufficientSamplesPromotesWithWarning(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	cr.Spec.TrafficShiftDelaySeconds = 0
	stable := makeStable(t, cr, cr.Spec.Revision)
	canary := makePublication(t, cr, "sha256:1122334455667788112233445566778811223344556677881122334455667788")
	cr.Status.Phase = v1alpha1.PhaseAnalysis
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, canary)
	// 有效点 1 个，不到下限 3。
	cr.Status.AnalysisState = &v1alpha1.AnalysisState{ValidSamples: 1, LastVerdict: "pass"}
	cr.Status.PhaseStartedAt = timePtr(fixtureClock().Add(-400 * time.Second))

	f := newStageFixture(t, cr, testNode("n1", 120<<30, 4, 1),
		testPod(cr, stable, 0, true, fixtureClock()),
		testPod(cr, canary, 0, true, fixtureClock()))

	if _, err := f.r.runAnalysis(f.ctx(), f.get()); err != nil {
		t.Fatalf("runAnalysis: %v", err)
	}

	after := f.get()
	if after.Status.Phase != v1alpha1.PhasePromoted {
		t.Fatalf("证据不足时应放行，phase = %q，应为 Promoted", after.Status.Phase)
	}
	if after.Status.AnalysisState == nil || after.Status.AnalysisState.LastVerdict != lastVerdictInconclusive {
		t.Fatalf("analysisState.lastVerdict = %+v，应记为 %q", after.Status.AnalysisState, lastVerdictInconclusive)
	}
	if !f.hasEvent(v1alpha1.ReasonAnalysisInconclusive) {
		t.Fatalf("缺 %s 事件，事件列表：%v", v1alpha1.ReasonAnalysisInconclusive, f.events())
	}
	// 不能变成失败：stable 必须已经切到 canary。
	if after.Status.StableRelease != canary {
		t.Fatalf("stableRelease = %q，应为 %q", after.Status.StableRelease, canary)
	}
}

// 证据不足的判定必须发生在**到期之后**：观察期没结束前不能提前放行。
func TestAnalysisInsufficientWaitsForDeadline(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	stable := makeStable(t, cr, cr.Spec.Revision)
	canary := makePublication(t, cr, "sha256:1122334455667788112233445566778811223344556677881122334455667788")
	cr.Status.Phase = v1alpha1.PhaseAnalysis
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, canary)
	cr.Status.PhaseStartedAt = timePtr(fixtureClock().Add(-10 * time.Second))

	f := newStageFixture(t, cr, testNode("n1", 120<<30, 4, 1),
		testPod(cr, stable, 0, true, fixtureClock()),
		testPod(cr, canary, 0, true, fixtureClock()))
	// 没有 gate 为 True 的 Pod，走「本点无效」那条路。
	f.r.Prober = stubProber{ready: false}

	if _, err := f.r.runAnalysis(f.ctx(), f.get()); err != nil {
		t.Fatalf("runAnalysis: %v", err)
	}
	if got := f.get(); got.Status.Phase != v1alpha1.PhaseAnalysis {
		t.Fatalf("观察期没到期时不该离开 Analysis，实际 %q", got.Status.Phase)
	}
}

// analysis.enabled=false 时整段跳过：不采样、不判定，直接通过。
//
// 与「metrics 置空」的区别：置空仍然会去抓 /metrics，只是没有判据；
// 这里是连抓都不抓，面向服务根本没暴露 /metrics 的场景。
func TestAnalysisDisabledSkipsSampling(t *testing.T) {
	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	cr.Spec.TrafficShiftDelaySeconds = 0
	cr.Spec.Analysis.Enabled = new(false)
	stable := makeStable(t, cr, cr.Spec.Revision)
	canary := makePublication(t, cr, "sha256:1122334455667788112233445566778811223344556677881122334455667788")
	cr.Status.Phase = v1alpha1.PhaseAnalysis
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, canary)
	// 观察期离到期还早：关闭分析时不看这个时间。
	cr.Status.PhaseStartedAt = timePtr(fixtureClock())

	f := newStageFixture(t, cr, testNode("n1", 120<<30, 4, 1),
		testPod(cr, stable, 0, true, fixtureClock()),
		testPod(cr, canary, 0, true, fixtureClock()))
	// 采样器一旦被调用就判失败：关闭分析时不该走到它。
	f.r.Analyzer = &countingAnalyzer{}

	if _, err := f.r.runAnalysis(f.ctx(), f.get()); err != nil {
		t.Fatalf("runAnalysis: %v", err)
	}

	after := f.get()
	if after.Status.Phase != v1alpha1.PhasePromoted {
		t.Fatalf("关闭分析后应直接通过，phase = %q", after.Status.Phase)
	}
	if n := f.r.Analyzer.(*countingAnalyzer).calls; n != 0 {
		t.Fatalf("analysis.enabled=false 时不该调用采样器，实际调用 %d 次", n)
	}
}

// countingAnalyzer 数采样次数，并总是返回「未采到」。
type countingAnalyzer struct {
	calls int
}

func (c *countingAnalyzer) SampleWithTarget(_ context.Context, _ []*corev1.Pod, _ analyze.Target, _ []v1alpha1.MetricRule) analyze.Sample {
	c.calls++
	return analyze.Sample{Collected: false}
}

func (c *countingAnalyzer) Judge(_ analyze.Sample, _ []v1alpha1.MetricRule) analyze.Verdict {
	return analyze.Verdict{Pass: false, Reason: "未采到数据"}
}
