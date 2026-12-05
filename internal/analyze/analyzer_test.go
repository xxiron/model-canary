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

package analyze

import (
	"context"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/xxiron/model-rollout/api/v1alpha1"
	"github.com/xxiron/model-rollout/internal/clock"
	"github.com/xxiron/model-rollout/internal/protocol"
)

const (
	ttftMetric   = "vllm:time_to_first_token_seconds"
	waitingGauge = "vllm:num_requests_waiting"
)

// ttftBuckets 是 vLLM 默认的 TTFT 桶上界，单位是秒（详细设计 5.3：
// vLLM histogram 的上界是秒，比较前统一换算成毫秒）。
var ttftBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, math.Inf(1)}

// TestGaugeReadDirectly：quantilePercent 为 0 时直接读 gauge，不需要差分，
// 因此第一个点就能判定（详细设计 2.2、5.3）。
func TestGaugeReadDirectly(t *testing.T) {
	now := time.Date(2026, 11, 7, 10, 0, 0, 0, time.UTC)
	fm := newFakeMetrics()
	fm.set("10.0.0.1", gaugeExposition(waitingGauge, 3))
	a := newTestAnalyzer(fm, now)

	sample := a.Sample(
		context.Background(),
		[]*corev1.Pod{testPod("p0", "10.0.0.1")},
		[]v1alpha1.MetricRule{{Name: waitingGauge, Unit: "", Threshold: 10}},
	)

	if !sample.Collected {
		t.Fatalf("gauge 直读不需要前值，首个点就应采到；sample=%+v", sample)
	}
	if len(sample.Values) != 1 {
		t.Fatalf("期望 1 个指标值，得到 %d 个：%+v", len(sample.Values), sample.Values)
	}
	if sample.Values[0].Name != waitingGauge || sample.Values[0].Value != 3 {
		t.Fatalf("gauge 应直读为 3，得到 %+v", sample.Values[0])
	}
	if !sample.TakenAt.Equal(now) {
		t.Fatalf("TakenAt 应取注入时钟的 %v，得到 %v", now, sample.TakenAt)
	}

	urls := fm.calls()
	if len(urls) != 1 || urls[0] != "http://10.0.0.1:8000/metrics" {
		t.Fatalf("应只拉一次 http://10.0.0.1:8000/metrics，得到 %v", urls)
	}
}

// TestJudgeFailureReasonNamesMetricThresholdObserved：判定失败时 Reason 必须写清
// 指标名、阈值、实测值三个数（详细设计 5.3，第 1053 行）。
func TestJudgeFailureReasonNamesMetricThresholdObserved(t *testing.T) {
	a := &Analyzer1{}

	t.Run("gauge", func(t *testing.T) {
		rules := []v1alpha1.MetricRule{{Name: waitingGauge, Unit: "", Threshold: 2}}
		sample := sampleWithValues(map[string]int64{waitingGauge: 7})

		v := a.Judge(sample, rules)
		if v.Pass {
			t.Fatal("实测 7 超过阈值 2，必须判不通过")
		}
		for _, want := range []string{waitingGauge, "7", "2"} {
			if !strings.Contains(v.Reason, want) {
				t.Fatalf("Reason 缺少 %q：%s", want, v.Reason)
			}
		}
		if v.Metric != waitingGauge || v.Observed != 7 || v.Threshold != 2 {
			t.Fatalf("Verdict 字段不对：%+v", v)
		}
	})

	t.Run("histogram", func(t *testing.T) {
		rules := []v1alpha1.MetricRule{{Name: ttftMetric, Unit: "ms", Threshold: 2000, QuantilePercent: 95}}
		sample := sampleWithValues(map[string]int64{ttftMetric: 2531})

		v := a.Judge(sample, rules)
		if v.Pass {
			t.Fatal("P95 实测 2531ms 超过阈值 2000ms，必须判不通过")
		}
		for _, want := range []string{ttftMetric, "P95", "2531", "2000"} {
			if !strings.Contains(v.Reason, want) {
				t.Fatalf("Reason 缺少 %q：%s", want, v.Reason)
			}
		}
	})

	t.Run("未采到数据的点", func(t *testing.T) {
		v := a.Judge(Sample{Collected: false}, []v1alpha1.MetricRule{{Name: waitingGauge, Threshold: 2}})
		if v.Pass {
			t.Fatal("没采到数据的点必须判不通过（详细设计 5.3）")
		}
		if v.Reason == "" {
			t.Fatal("未采到数据时 Reason 不能为空")
		}
	})
}

// TestJudgeAllRulesMustPass：每条规则都不超阈值才算这个点通过。
func TestJudgeAllRulesMustPass(t *testing.T) {
	a := &Analyzer1{}
	rules := []v1alpha1.MetricRule{
		{Name: "metric.a", Threshold: 5},
		{Name: "metric.b", Threshold: 5},
	}

	pass := a.Judge(sampleWithValues(map[string]int64{"metric.a": 5, "metric.b": 4}), rules)
	if !pass.Pass {
		t.Fatalf("两条都不超阈值应通过（等于阈值算不超）：%+v", pass)
	}

	fail := a.Judge(sampleWithValues(map[string]int64{"metric.a": 3, "metric.b": 6}), rules)
	if fail.Pass {
		t.Fatal("只要有一条超阈值就不能通过")
	}
	if fail.Metric != "metric.b" {
		t.Fatalf("失败结论应指向 metric.b，得到 %+v", fail)
	}
	if strings.Contains(fail.Reason, "metric.a") {
		t.Fatalf("passing 的 metric.a 不该出现在失败原因里：%s", fail.Reason)
	}
}

// TestHistogramFirstPointDiscardedThenQuantile：histogram bucket 是进程启动以来的
// 累计值，首个点没有前值可差，直接丢弃；第二个点用相邻两次采样的差值插值。
//
// 差值分布（毫秒上界，括号内是该桶区间内的观测数）：
//
//	(0,5]:5 (5,10]:5 (10,25]:10 (25,50]:10 (50,100]:10 (100,250]:20
//	(250,500]:10 (500,1000]:10 (1000,2500]:20，共 100 个
//
// P95 落在 (1000,2500] 内：1000 + (95-80)/(100-80) * 1500 = 2125ms。
// 基线里有 1000 个快请求：不差分的话算出来约 138ms，测试会立刻发现。
func TestHistogramFirstPointDiscardedThenQuantile(t *testing.T) {
	fm := newFakeMetrics()
	p0 := testPod("p0", "10.0.0.1")

	baseline := zeros()
	delta := []float64{0, 5, 5, 10, 10, 10, 20, 10, 10, 20, 0, 0, 0}
	fm.set("10.0.0.1", ttftExposition(baseline))

	a := newTestAnalyzer(fm, time.Unix(1000, 0))
	rules := []v1alpha1.MetricRule{{Name: ttftMetric, Unit: "ms", Threshold: 2500, QuantilePercent: 95}}

	first := a.Sample(context.Background(), []*corev1.Pod{p0}, rules)
	if first.Collected {
		t.Fatalf("首个点没有前值可差，必须丢弃（Collected=false），得到 %+v", first)
	}

	fm.set("10.0.0.1", ttftExposition(addBuckets(baseline, delta)))
	second := a.Sample(context.Background(), []*corev1.Pod{p0}, rules)
	if !second.Collected {
		t.Fatalf("第二个点应采到数据：%+v", second)
	}
	if len(second.Values) != 1 {
		t.Fatalf("期望 1 个指标值，得到 %+v", second.Values)
	}
	if got := second.Values[0].Value; got != 2125 {
		t.Fatalf("合并分布插值应为 2125ms（差分后），得到 %dms", got)
	}
}

// TestHistogramSecondsUnit：unit 为 s 时按秒比较，不做秒→毫秒换算。
func TestHistogramSecondsUnit(t *testing.T) {
	fm := newFakeMetrics()
	p0 := testPod("p0", "10.0.0.1")

	fm.set("10.0.0.1", ttftExposition(zeros()))
	delta := []float64{0, 5, 5, 10, 10, 10, 20, 10, 10, 20, 0, 0, 0}

	a := newTestAnalyzer(fm, time.Unix(1000, 0))
	rules := []v1alpha1.MetricRule{{Name: ttftMetric, Unit: "s", Threshold: 2, QuantilePercent: 95}}

	if first := a.Sample(context.Background(), []*corev1.Pod{p0}, rules); first.Collected {
		t.Fatal("首个点必须丢弃")
	}
	fm.set("10.0.0.1", ttftExposition(delta))
	second := a.Sample(context.Background(), []*corev1.Pod{p0}, rules)
	if !second.Collected {
		t.Fatalf("第二个点应采到数据：%+v", second)
	}
	if got := second.Values[0].Value; got != 2 {
		t.Fatalf("2125ms 按秒取整应为 2s，得到 %ds", got)
	}
}

// TestMultiPodBucketsMergedNotPerPodQuantile：两个 Pod 的 bucket 计数先按 le 相加
// 成合并分布，再插值；不能先算单 Pod 的 P95 再平均或取最大值（详细设计 5.3）。
//
//	Pod A：100 个请求都在 (0,5]ms，单 Pod P95 ≈ 4.8ms
//	Pod B：100 个请求都在 (2500,5000]ms，单 Pod P95 = 4875ms
//	合并后 200 个请求，P95 名次 190，落在 (2500,5000] 内：
//	2500 + (190-100)/(200-100) * 2500 = 4750ms
//
// 单 Pod P95 平均 ≈ 2440ms，取最大 4875ms，都与 4750ms 不同。
func TestMultiPodBucketsMergedNotPerPodQuantile(t *testing.T) {
	fm := newFakeMetrics()
	pa := testPod("pa", "10.0.0.1")
	pb := testPod("pb", "10.0.0.2")
	fm.set("10.0.0.1", ttftExposition(zeros()))
	fm.set("10.0.0.2", ttftExposition(zeros()))

	a := newTestAnalyzer(fm, time.Unix(1000, 0))
	rules := []v1alpha1.MetricRule{{Name: ttftMetric, Unit: "ms", Threshold: 2500, QuantilePercent: 95}}

	if first := a.Sample(context.Background(), []*corev1.Pod{pa, pb}, rules); first.Collected {
		t.Fatal("首个点必须丢弃")
	}

	fm.set("10.0.0.1", ttftExposition(fast(100)))
	fm.set("10.0.0.2", ttftExposition(slow(100)))
	second := a.Sample(context.Background(), []*corev1.Pod{pa, pb}, rules)
	if !second.Collected {
		t.Fatalf("第二个点应采到数据：%+v", second)
	}
	got := second.Values[0].Value
	if got == 4875 {
		t.Fatalf("拿到的是单 Pod P95 的最大值 4875ms，说明没有按 le 合并后再插值")
	}
	if got == 2440 {
		t.Fatalf("拿到的是单 Pod P95 的平均值 2440ms，说明没有按 le 合并后再插值")
	}
	if got != 4750 {
		t.Fatalf("合并分布插值应为 4750ms，得到 %dms", got)
	}
}

// TestPodFetchFailureFailsWholePointAndKeepsBaseline：
// 某个 gate 为 True 的 Pod 拉不到数据时整个点记不达标，不能只拿剩下的副本算；
// 而且失败点不更新基线，下一个成功点要覆盖整个空档（详细设计 5.3）。
func TestPodFetchFailureFailsWholePointAndKeepsBaseline(t *testing.T) {
	fm := newFakeMetrics()
	pa := testPod("pa", "10.0.0.1")
	pb := testPod("pb", "10.0.0.2")
	fm.set("10.0.0.1", ttftExposition(zeros()))
	fm.set("10.0.0.2", ttftExposition(zeros()))

	a := newTestAnalyzer(fm, time.Unix(1000, 0))
	rules := []v1alpha1.MetricRule{{Name: ttftMetric, Unit: "ms", Threshold: 2500, QuantilePercent: 95}}

	if first := a.Sample(context.Background(), []*corev1.Pod{pa, pb}, rules); first.Collected {
		t.Fatal("首个点必须丢弃")
	}

	// 第二点：pa 有数据，pb 连不上 -> 整个点不达标，Values 为空。
	fm.set("10.0.0.1", ttftExposition(fast(100)))
	fm.fail("10.0.0.2")
	failed := a.Sample(context.Background(), []*corev1.Pod{pa, pb}, rules)
	if failed.Collected {
		t.Fatalf("pb 拉不到数据时整个点必须记不达标，不能只拿 pa 算；得到 %+v", failed)
	}
	if len(failed.Values) != 0 {
		t.Fatalf("不达标的点不应带指标值：%+v", failed.Values)
	}

	// 第三点：pb 恢复。基线还停在第一点，所以 pa 的差分要覆盖两个间隔（200 个快请求），
	// pb 的差分是 100 个慢请求。P95 名次 285，落在 (2500,5000]：
	// 2500 + (285-200)/(300-200) * 2500 = 4625ms。
	// 若失败点错误地更新了 pa 的基线，会得到 4750ms。
	fm.set("10.0.0.1", ttftExposition(fast(200)))
	fm.set("10.0.0.2", ttftExposition(slow(100)))
	recovered := a.Sample(context.Background(), []*corev1.Pod{pa, pb}, rules)
	if !recovered.Collected {
		t.Fatalf("两个 Pod 都恢复后应采到数据：%+v", recovered)
	}
	if got := recovered.Values[0].Value; got != 4625 {
		t.Fatalf("失败点不能更新基线，恢复点应覆盖整个空档得到 4625ms，得到 %dms", got)
	}
}

// TestNewPodWithoutBaselineDiscardsPoint：观察期补出来的 Pod 没有前值可差，
// 含它的点整个丢弃并把所有 Pod 重新基线化，下一个点起才对（详细设计 5.3）。
func TestNewPodWithoutBaselineDiscardsPoint(t *testing.T) {
	fm := newFakeMetrics()
	pa := testPod("pa", "10.0.0.1")
	pc := testPod("pc", "10.0.0.3")
	fm.set("10.0.0.1", ttftExposition(zeros()))

	a := newTestAnalyzer(fm, time.Unix(1000, 0))
	rules := []v1alpha1.MetricRule{{Name: ttftMetric, Unit: "ms", Threshold: 2500, QuantilePercent: 95}}

	if first := a.Sample(context.Background(), []*corev1.Pod{pa}, rules); first.Collected {
		t.Fatal("首个点必须丢弃")
	}

	// 新增 pc，它没有基线 -> 整个点丢弃，同时把 pa 的基线也刷到当前值。
	fm.set("10.0.0.1", ttftExposition(fast(100)))
	fm.set("10.0.0.3", ttftExposition(zeros()))
	if joined := a.Sample(context.Background(), []*corev1.Pod{pa, pc}, rules); joined.Collected {
		t.Fatalf("新增 Pod 没有基线时可差的点必须丢弃；得到 %+v", joined)
	}

	// 下一个点：pa 差分 100 个快请求，pc 差分 100 个慢请求，P95 = 4750ms。
	fm.set("10.0.0.1", ttftExposition(fast(200)))
	fm.set("10.0.0.3", ttftExposition(slow(100)))
	next := a.Sample(context.Background(), []*corev1.Pod{pa, pc}, rules)
	if !next.Collected {
		t.Fatalf("重新基线化后应采到数据：%+v", next)
	}
	if got := next.Values[0].Value; got != 4750 {
		t.Fatalf("重新基线化后应为 4750ms，得到 %dms", got)
	}
}

// TestInterleavedRolloutsKeepIndependentBaselines：Analyzer1 是 Reconciler 里的单例，
// 两个 ModelRollout 的采样点会交替出现；采样 A 不能把 B 的差分基线冲掉。
func TestInterleavedRolloutsKeepIndependentBaselines(t *testing.T) {
	fm := newFakeMetrics()
	pa := testPod("a", "10.0.0.1")
	pb := testPod("b", "10.0.0.2")
	fm.set("10.0.0.1", ttftExposition(zeros()))
	fm.set("10.0.0.2", ttftExposition(zeros()))

	a := newTestAnalyzer(fm, time.Unix(1000, 0))
	rules := []v1alpha1.MetricRule{{Name: ttftMetric, Unit: "ms", Threshold: 2500, QuantilePercent: 95}}

	// 两个发布各自建立基线。
	if s := a.Sample(context.Background(), []*corev1.Pod{pa}, rules); s.Collected {
		t.Fatal("A 的首个点必须丢弃")
	}
	if s := a.Sample(context.Background(), []*corev1.Pod{pb}, rules); s.Collected {
		t.Fatal("B 的首个点必须丢弃")
	}

	// A 的第二个点不能清掉 B 的基线。
	fm.set("10.0.0.1", ttftExposition(fast(100)))
	sA := a.Sample(context.Background(), []*corev1.Pod{pa}, rules)
	if !sA.Collected || sA.Values[0].Value != 5 {
		t.Fatalf("A 的第二个点应采到约 5ms，得到 %+v", sA)
	}

	fm.set("10.0.0.2", ttftExposition(slow(100)))
	sB := a.Sample(context.Background(), []*corev1.Pod{pb}, rules)
	if !sB.Collected || sB.Values[0].Value != 4875 {
		t.Fatalf("B 的基线不能因 A 采样而丢失，B 应采到 4875ms，得到 %+v", sB)
	}
}

// TestCounterResetDiscardsPoint：累计值回退说明进程重启过，这个点没有有效差值，
// 记不达标并重新基线化，下一个点恢复正常。
func TestCounterResetDiscardsPoint(t *testing.T) {
	fm := newFakeMetrics()
	p0 := testPod("p0", "10.0.0.1")
	fm.set("10.0.0.1", ttftExposition(zeros()))

	a := newTestAnalyzer(fm, time.Unix(1000, 0))
	rules := []v1alpha1.MetricRule{{Name: ttftMetric, Unit: "ms", Threshold: 2500, QuantilePercent: 95}}

	if first := a.Sample(context.Background(), []*corev1.Pod{p0}, rules); first.Collected {
		t.Fatal("首个点必须丢弃")
	}
	fm.set("10.0.0.1", ttftExposition(fast(100)))
	if second := a.Sample(context.Background(), []*corev1.Pod{p0}, rules); !second.Collected || second.Values[0].Value != 5 {
		t.Fatalf("正常点应得到约 5ms，得到 %+v", second)
	}

	fm.set("10.0.0.1", ttftExposition(fast(50)))
	if reset := a.Sample(context.Background(), []*corev1.Pod{p0}, rules); reset.Collected {
		t.Fatalf("累计值回退时必须丢弃这个点；得到 %+v", reset)
	}
	fm.set("10.0.0.1", ttftExposition(fast(150)))
	after := a.Sample(context.Background(), []*corev1.Pod{p0}, rules)
	if !after.Collected || after.Values[0].Value != 5 {
		t.Fatalf("重置基线后应恢复采样，得到 %+v", after)
	}
}

// TestMissingMetricFailsPoint：gate 为 True 的 Pod 里没有规则要求的指标，
// 等于这条指标采不到数据，整个点不达标。
func TestMissingMetricFailsPoint(t *testing.T) {
	fm := newFakeMetrics()
	p0 := testPod("p0", "10.0.0.1")
	fm.set("10.0.0.1", gaugeExposition("some:other_metric", 1))

	a := newTestAnalyzer(fm, time.Unix(1000, 0))
	sample := a.Sample(
		context.Background(),
		[]*corev1.Pod{p0},
		[]v1alpha1.MetricRule{{Name: waitingGauge, Threshold: 10}},
	)
	if sample.Collected {
		t.Fatalf("指标缺失时必须记不达标；得到 %+v", sample)
	}
}

// TestGaugeAcrossPodsUsesMaxAndRequiresAllPods：gauge 没有明确的多 Pod 聚合方式，
// 这里取最差副本（最大值），且每个 Pod 都必须有值。
func TestGaugeAcrossPodsUsesMaxAndRequiresAllPods(t *testing.T) {
	fm := newFakeMetrics()
	pa := testPod("pa", "10.0.0.1")
	pb := testPod("pb", "10.0.0.2")
	fm.set("10.0.0.1", gaugeExposition(waitingGauge, 3))
	fm.set("10.0.0.2", gaugeExposition(waitingGauge, 9))

	a := newTestAnalyzer(fm, time.Unix(1000, 0))
	rules := []v1alpha1.MetricRule{{Name: waitingGauge, Threshold: 10}}

	sample := a.Sample(context.Background(), []*corev1.Pod{pa, pb}, rules)
	if !sample.Collected || sample.Values[0].Value != 9 {
		t.Fatalf("多 Pod 的 gauge 应取最差副本 9，得到 %+v", sample)
	}

	fm.set("10.0.0.2", gaugeExposition("some:other_metric", 1))
	missing := a.Sample(context.Background(), []*corev1.Pod{pa, pb}, rules)
	if missing.Collected {
		t.Fatalf("有一个 Pod 缺这条指标时必须整个点不达标；得到 %+v", missing)
	}
}

// TestMultipleLabelSeriesAreSummed：同一个指标有多组标签时，按 le 相加当成一个分布，
// 不能只取其中一条序列（vLLM 的 model_name 等标签不改变分布语义）。
func TestMultipleLabelSeriesAreSummed(t *testing.T) {
	fm := newFakeMetrics()
	p0 := testPod("p0", "10.0.0.1")
	fm.set("10.0.0.1", ttftExposition(zeros()))

	a := newTestAnalyzer(fm, time.Unix(1000, 0))
	rules := []v1alpha1.MetricRule{{Name: ttftMetric, Unit: "ms", Threshold: 2500, QuantilePercent: 95}}

	if first := a.Sample(context.Background(), []*corev1.Pod{p0}, rules); first.Collected {
		t.Fatal("首个点必须丢弃")
	}

	fm.set("10.0.0.1",
		ttftExpositionWithLabel("model-a", fast(100))+
			ttftExpositionWithLabel("model-b", slow(100)))
	sample := a.Sample(context.Background(), []*corev1.Pod{p0}, rules)
	if !sample.Collected {
		t.Fatalf("应采到数据：%+v", sample)
	}
	if got := sample.Values[0].Value; got != 4750 {
		t.Fatalf("两组标签序列应按 le 合并为 200 个观测，P95 应为 4750ms，得到 %dms", got)
	}
}

// TestConcurrentSampleIsRaceFree：Reconciler 可能并发调用 Sample，差分状态必须
// 在锁内读改写。这个用例配合 -race 跑，验证并发采样不产生数据竞争。
//
// CR 第 2 轮 #21 指出原用例「起 8 个 goroutine、wg.Wait() 就结束」，没有任何断言：
// -race 只能发现数据竞争，发现不了「并发把基线写坏」这类逻辑错误。这里补三条真断言：
//  1. 并发采样之后基线里每个 Pod 恰好一份（条目数 == Pod 数，键是 Pod UID）；
//  2. 每份基线等于**抓到的累计值本身**，不是被累加/翻倍的结果；
//  3. 并发结束后累计值从 100 涨到 200，这个差分点必须采到：
//     基线若被并发写坏（翻倍、丢失、串到别的 Pod 上），差分会变成 0 或负值，这个点就采不到。
func TestConcurrentSampleIsRaceFree(t *testing.T) {
	fm := newFakeMetrics()
	pods := []*corev1.Pod{testPod("p0", "10.0.0.1"), testPod("p1", "10.0.0.2")}
	for _, p := range pods {
		fm.set(p.Status.PodIP, ttftExposition(zeros()))
	}
	a := newTestAnalyzer(fm, time.Unix(1000, 0))
	rules := []v1alpha1.MetricRule{{Name: ttftMetric, Unit: "ms", Threshold: 2500, QuantilePercent: 95}}

	// 先立基线：首个点没有前值可差，必须丢弃（5.3）。
	if first := a.Sample(context.Background(), pods, rules); first.Collected {
		t.Fatal("首个点必须丢弃")
	}

	// 累计值前进 100 个观测，然后 8 个 goroutine 同时采样。
	for _, p := range pods {
		fm.set(p.Status.PodIP, ttftExposition(fast(100)))
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			_ = a.Sample(context.Background(), pods, rules)
		})
	}
	wg.Wait()

	// 断言 1、2：基线每个 Pod 恰好一份，且内容等于刚刚抓到的累计值。
	// 抓取放在锁外做（Sample 本身也是这个分工），比较时只在锁内复制一份 map，
	// 断言在锁外做 —— 锁内调 t.Fatalf 之外的东西容易把「读基线」写成死锁。
	scraped := make(map[string]*podSample, len(pods))
	for _, p := range pods {
		s, err := a.scrapePod(context.Background(), p, Target{})
		if err != nil {
			t.Fatalf("抓 %s 的 /metrics: %v", p.Name, err)
		}
		scraped[podKey(p)] = s
	}

	a.mu.Lock()
	baseline := make(map[string]*podSample, len(a.prev))
	maps.Copy(baseline, a.prev)
	a.mu.Unlock()

	if got := len(baseline); got != len(pods) {
		t.Fatalf("并发采样后基线里有 %d 个条目，应为 %d（每个 Pod 恰好一份）: %v",
			got, len(pods), keysOf(baseline))
	}
	base := protocol.HistogramBase(ttftMetric)
	for _, p := range pods {
		key := podKey(p)
		entry, ok := baseline[key]
		if !ok {
			t.Fatalf("基线里没有 Pod %s（键 %s）: %v", p.Name, key, keysOf(baseline))
		}
		want := scraped[key].histograms[base]
		got := entry.histograms[base]
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("Pod %s 的基线被并发写坏：得到 %v，应为抓到的累计值 %v", p.Name, got, want)
		}
	}

	// 断言 3：落后一轮再多 100 个观测，这一个点必须采到。
	for _, p := range pods {
		fm.set(p.Status.PodIP, ttftExposition(fast(200)))
	}
	next := a.Sample(context.Background(), pods, rules)
	if !next.Collected {
		t.Fatalf("并发采样之后基线不可再用：累计值 100→200 的差分点采不到数据（%+v）", next)
	}
	if len(next.Values) != 1 || next.Values[0].Name != ttftMetric {
		t.Fatalf("采样值不对: %+v", next.Values)
	}
	// 100 个观测全部落在 (1ms, 5ms] 这个桶里，P95 只能落在这段区间内。
	if v := next.Values[0].Value; v <= 0 || v > 5 {
		t.Fatalf("P95 = %dms，100 个观测都在 (1ms, 5ms] 桶里，结果必须落在这段区间", v)
	}
}

// keysOf 把基线的键排一下序，失败信息里用。
func keysOf(prev map[string]*podSample) []string {
	out := make([]string, 0, len(prev))
	for k := range prev {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// TestMetricsUsesTargetFromCaller：拉 /metrics 的端口与路径必须由调用方按 CR 传入。
// 旧实现写死 8000，servicePort=8080 这种合法配置永远采不到数据（CR 第 2 轮 #9）；
// 中间一版把端口存在 Analyzer1 的实例字段上，并发调用会跨 CR 串值。
func TestMetricsUsesTargetFromCaller(t *testing.T) {
	fm := newFakeMetrics()
	fm.set("10.0.0.1", gaugeExposition(waitingGauge, 3))
	a := newTestAnalyzer(fm, time.Unix(1000, 0))

	sample := a.SampleWithTarget(
		context.Background(),
		[]*corev1.Pod{testPod("p0", "10.0.0.1")},
		Target{Port: 8080, Path: "/custom-metrics"},
		[]v1alpha1.MetricRule{{Name: waitingGauge, Unit: "", Threshold: 10}},
	)
	if !sample.Collected {
		t.Fatalf("应采到数据：%+v", sample)
	}

	urls := fm.calls()
	const want = "http://10.0.0.1:8080/custom-metrics"
	if len(urls) != 1 || urls[0] != want {
		t.Fatalf("必须按调用方给的端口与路径拉 %s，得到 %v", want, urls)
	}
}

// 两个 CR 并发采样时各自的端点不能串：端口与路径都在调用参数里。
func TestConcurrentSamplesUseOwnTarget(t *testing.T) {
	fm := newFakeMetrics()
	fm.set("10.0.0.1", gaugeExposition(waitingGauge, 3))
	fm.set("10.0.0.2", gaugeExposition(waitingGauge, 5))
	a := newTestAnalyzer(fm, time.Unix(1000, 0))

	rules := []v1alpha1.MetricRule{{Name: waitingGauge, Unit: "", Threshold: 10}}
	var wg sync.WaitGroup
	for _, c := range []struct {
		ip   string
		port int32
	}{{"10.0.0.1", 8000}, {"10.0.0.2", 8081}} {
		wg.Add(1)
		go func(ip string, port int32) {
			defer wg.Done()
			_ = a.SampleWithTarget(context.Background(),
				[]*corev1.Pod{testPod("p-"+ip, ip)}, Target{Port: port}, rules)
		}(c.ip, c.port)
	}
	wg.Wait()

	for _, u := range fm.calls() {
		if strings.Contains(u, "10.0.0.1") && !strings.Contains(u, ":8000") {
			t.Fatalf("10.0.0.1 打到了错误端口: %s", u)
		}
		if strings.Contains(u, "10.0.0.2") && !strings.Contains(u, ":8081") {
			t.Fatalf("10.0.0.2 打到了错误端口: %s", u)
		}
	}
}

// TestAnalyzerDoesNotHoldLockDuringScrape：抓取期间不持锁（CR 第 2 轮 #22）。
//
// 用一个会在抓取时阻塞的 Transport：第一个 Sample 卡在 HTTP 上，
// 第二个 Sample 必须仍能发出自己的请求并完成。如果锁覆盖了 scrapeAll，
// 第二个会卡在 a.mu.Lock()，这里就会超时。
func TestAnalyzerDoesNotHoldLockDuringScrape(t *testing.T) {
	const (
		slowIP = "10.0.0.1"
		fastIP = "10.0.0.2"
	)
	gate := &blockingMetrics{
		entered: make(chan string, 8),
		release: make(chan struct{}),
	}
	a := &Analyzer1{
		Timeout: 5 * time.Second,
		Clock:   clock.NewFake(time.Unix(1000, 0)),
		Client:  &http.Client{Transport: gate},
	}
	rules := []v1alpha1.MetricRule{{Name: waitingGauge, Unit: "", Threshold: 10}}

	slowDone := make(chan struct{})
	go func() {
		defer close(slowDone)
		_ = a.Sample(context.Background(), []*corev1.Pod{testPod("slow", slowIP)}, rules)
	}()

	// 先确认第一个 Sample 已经进入 HTTP 抓取：能走到 Transport 说明它不在锁内。
	select {
	case host := <-gate.entered:
		if host != slowIP {
			t.Fatalf("第一个请求打到了 %s，期望 %s", host, slowIP)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("第一个 Sample 没有发起抓取")
	}

	fastDone := make(chan struct{})
	go func() {
		defer close(fastDone)
		_ = a.Sample(context.Background(), []*corev1.Pod{testPod("fast", fastIP)}, rules)
	}()

	// 第一个 Sample 的 HTTP 还挂在 release 上，第二个必须已经能发请求。
	select {
	case host := <-gate.entered:
		if host != fastIP {
			t.Fatalf("第二个请求打到了 %s，期望 %s", host, fastIP)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("第二个 Sample 在第一个抓取期间被阻塞：Sample 仍然持锁做 HTTP（CR 第 2 轮 #22）")
	}

	close(gate.release)
	<-slowDone
	<-fastDone
}

// TestNoRulesPasses：显式置空 analysis.metrics 表示不做指标判定，只按 duration 到期通过。
func TestNoRulesPasses(t *testing.T) {
	a := newTestAnalyzer(newFakeMetrics(), time.Unix(1000, 0))
	pod := testPod("p0", "10.0.0.1")

	sample := a.Sample(context.Background(), []*corev1.Pod{pod}, nil)
	if !sample.Collected {
		t.Fatalf("没有判据时应直接通过采样：%+v", sample)
	}
	if v := a.Judge(sample, nil); !v.Pass {
		t.Fatalf("没有判据时应直接判通过：%+v", v)
	}
}

// --- 测试辅助 ---

// fakeMetrics 用自定义 Transport 按 PodIP 返回 /metrics 文本，
// 避免依赖真实网络和固定的 8000 端口。
type fakeMetrics struct {
	mu     sync.Mutex
	bodies map[string]string
	fails  map[string]bool
	urls   []string
}

func newFakeMetrics() *fakeMetrics {
	return &fakeMetrics{
		bodies: map[string]string{},
		fails:  map[string]bool{},
	}
}

func (f *fakeMetrics) set(ip, body string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.bodies[ip] = body
	delete(f.fails, ip)
}

func (f *fakeMetrics) fail(ip string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fails[ip] = true
}

func (f *fakeMetrics) calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.urls...)
}

func (f *fakeMetrics) RoundTrip(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	f.urls = append(f.urls, req.URL.String())
	host := req.URL.Hostname()
	body, ok := f.bodies[host]
	failed := f.fails[host]
	f.mu.Unlock()

	if failed {
		return nil, fmt.Errorf("dial %s: connection refused", host)
	}
	if !ok {
		return nil, fmt.Errorf("no fake metrics for %s", host)
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Status:     "200 OK",
		Header:     http.Header{"Content-Type": []string{"text/plain; version=0.0.4"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}, nil
}

// blockingMetrics 是一个按 PodIP 阻塞的 Transport，用来验证 Analyzer1 不在持锁
// 期间做 HTTP（CR 第 2 轮 #22）。
//
// 每次请求都把 host 发到 entered（供测试观察「请求已经真的发出」），
// 打 slowIP 的请求会一直等到 release 被关闭；其余请求立即返回。
type blockingMetrics struct {
	entered chan string
	release chan struct{}

	mu   sync.Mutex
	hits []string
}

func (b *blockingMetrics) RoundTrip(req *http.Request) (*http.Response, error) {
	host := req.URL.Hostname()
	b.mu.Lock()
	b.hits = append(b.hits, host)
	b.mu.Unlock()

	b.entered <- host
	if host == "10.0.0.1" {
		<-b.release
	}

	return &http.Response{
		StatusCode: http.StatusOK,
		Status:     "200 OK",
		Header:     http.Header{"Content-Type": []string{"text/plain; version=0.0.4"}},
		Body:       io.NopCloser(strings.NewReader(gaugeExposition(waitingGauge, 1))),
	}, nil
}

func newTestAnalyzer(fm *fakeMetrics, now time.Time) *Analyzer1 {
	return &Analyzer1{
		Timeout: time.Second,
		Clock:   clock.NewFake(now),
		Client:  &http.Client{Transport: fm},
	}
}

func testPod(name, ip string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name)},
		Status:     corev1.PodStatus{PodIP: ip},
	}
}

func sampleWithValues(values map[string]int64) Sample {
	// 按名字排序后生成 Values，让多规则的断言稳定。
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	slices.Sort(names)
	out := make([]v1alpha1.MetricValue, 0, len(names))
	for _, name := range names {
		out = append(out, v1alpha1.MetricValue{Name: name, Value: values[name]})
	}
	return Sample{Collected: true, Values: out}
}

// zeros 返回每个桶区间 0 个观测的计数，用于建立基线。
func zeros() []float64 {
	return make([]float64, len(ttftBuckets))
}

// fast 返回 n 个观测全部落在 (0,5]ms 桶的计数。
func fast(n float64) []float64 {
	counts := zeros()
	counts[1] = n
	return counts
}

// slow 返回 n 个观测全部落在 (2500,5000]ms 桶的计数。
func slow(n float64) []float64 {
	counts := zeros()
	counts[10] = n
	return counts
}

func addBuckets(a, b []float64) []float64 {
	if len(a) != len(b) {
		panic("bucket 数量不一致")
	}
	out := make([]float64, len(a))
	for i := range a {
		out[i] = a[i] + b[i]
	}
	return out
}

// gaugeExposition 生成一条 gauge 的 /metrics 文本。
func gaugeExposition(name string, value float64) string {
	return fmt.Sprintf("# HELP %s test gauge\n# TYPE %s gauge\n%s %s\n", name, name, name, formatFloat(value))
}

// ttftExposition 生成 vLLM 风格的 TTFT histogram 文本。
// counts 是按桶区间（不是累计）的观测数，长度必须与 ttftBuckets 一致。
func ttftExposition(counts []float64) string {
	return ttftExpositionWithLabel("", counts)
}

func ttftExpositionWithLabel(model string, counts []float64) string {
	if len(counts) != len(ttftBuckets) {
		panic(fmt.Sprintf("counts 长度 %d 与桶数量 %d 不一致", len(counts), len(ttftBuckets)))
	}
	var b strings.Builder
	fmt.Fprintf(&b, "# HELP %s Time to first token in seconds.\n", ttftMetric)
	fmt.Fprintf(&b, "# TYPE %s histogram\n", ttftMetric)

	label := ""
	if model != "" {
		label = fmt.Sprintf(`model_name=%q,`, model)
	}

	var cum float64
	for i, bound := range ttftBuckets {
		cum += counts[i]
		le := formatFloat(bound)
		if math.IsInf(bound, 1) {
			le = "+Inf"
		}
		fmt.Fprintf(&b, "%s_bucket{%sle=%q} %s\n", ttftMetric, label, le, formatFloat(cum))
	}
	fmt.Fprintf(&b, "%s_count%s %s\n", ttftMetric, labelBlock(model), formatFloat(cum))
	return b.String()
}

// labelBlock 生成 _count 行需要的标签块（没有标签时为空）。
func labelBlock(model string) string {
	if model == "" {
		return ""
	}
	return fmt.Sprintf("{model_name=%q}", model)
}

func formatFloat(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}
