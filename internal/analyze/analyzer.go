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
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/xxiron/model-rollout/api/v1alpha1"
	"github.com/xxiron/model-rollout/internal/clock"
	"github.com/xxiron/model-rollout/internal/protocol"
)

// defaultMetricsTimeout 是单次拉 /metrics 的默认超时。
// 采样间隔是 10 秒（详细设计 5.3），单轮要在间隔内结束，所以取 4 秒。
const defaultMetricsTimeout = 4 * time.Second

// stateTTL 是差分状态的最长保留时间。
// Analyzer1 在 Reconciler 里是单例，会被多个 ModelRollout 共用：每次采样只能更新
// 本次出现的 Pod，不能整体替换状态，否则两个发布交替采样会互相清掉基线。
// 已经不再出现的 Pod（发布结束、Pod 删除）过这么久清掉，避免 Map 随发布次数变大。
const stateTTL = 30 * time.Minute

// 采样失败的原因分类，决定要不要更新差分基线。
var (
	// errNoMetric：这次抓取里没有规则要求的指标，等于这条指标采不到数据。
	errNoMetric = errors.New("指标不存在")
	// errNoBaseline：没有上一轮快照，没法定差分。
	errNoBaseline = errors.New("指标没有上一轮快照")
	// errNoObservations：采样区间内一个观测都没有，分位数无定义。
	errNoObservations = errors.New("采样区间内没有观测")
)

// Analyzer 是观察期分析器的接口形态，Reconciler 只依赖它（详细设计 6.1、第 10 节）。
type Analyzer interface {
	// SampleWithTarget 对 selector 指向的 release 中 gate 为 True 的 Pod 各拉一次 /metrics。
	//
	// target 是本次采样要打的端口与路径，**必须由调用方按 CR 传进来**：
	// Analyzer1 是跨 CR 共用的单例，把端口存在实例字段上就意味着并发调用会串值
	// （A 的 servicePort 打到 B 的 Pod 上）。这个参数就是为了消掉那个字段。
	SampleWithTarget(ctx context.Context, pods []*corev1.Pod, target Target, rules []v1alpha1.MetricRule) Sample
	// Judge 按阈值判定一个采样点，返回结论。
	Judge(sample Sample, rules []v1alpha1.MetricRule) Verdict
}

// Target 是一次采样要打的指标端点。
type Target struct {
	// Port 是指标端口。0 表示用 v1alpha1.DefaultServicePort。
	Port int32
	// Path 是指标路径。空表示 /metrics。
	Path string
}

// Sample 是一次采样。
type Sample struct {
	// Collected 为 false 表示这个点没采到（有 gate 为 True 的 Pod 但拉不到数据）。
	//
	// 首个点（没有上一轮快照可差）也返回 false：详细设计 5.3 要求直接把第一个点丢弃。
	// 调用方应按 5.3 区分「丢弃这个点」和「这个点不达标」两种处理。
	Collected bool
	TakenAt   time.Time
	Values    []v1alpha1.MetricValue
}

// Verdict 是一个采样点的判定。
type Verdict struct {
	Pass      bool
	Reason    string
	Metric    string
	Observed  int64
	Threshold int64
}

// Analyzer1 是生产实现。
type Analyzer1 struct {
	// Timeout 是单次拉 /metrics 的超时。
	Timeout time.Duration
	// Clock 是时间来源，nil 时用 clock.Real{}（详细设计第 10 节：不许直接用 time.Now）。
	Clock clock.Clock
	// Client 是拉 /metrics 用的 HTTP 客户端，nil 时用内置的受控客户端。
	Client *http.Client

	// mu 保护 prev 和 gen。Reconciler 可能并发调用 Sample，同一份差分状态不能被
	// 两个采样点同时读改写，否则两次采样会从同一个基线出发重复计数。
	//
	// 锁只覆盖状态读写，不覆盖抓取：HTTP 最长 4 秒 × 分片，持锁做 IO 会让并发
	// Sample 串行排队（CR 第 2 轮 #22）。
	mu sync.Mutex
	// gen 是 prev 的版本号，每次写基线加一。Sample 抓取前记下它，写回前比较：
	// 抓取期间基线被别的 goroutine 改过时不能拿旧快照做差。
	gen uint64
	// prev 是每个 Pod 上一轮抓取的累计快照，histogram 差分要用（详细设计 5.3）。
	// 键是 Pod UID。Analyzer1 被所有 ModelRollout 共用，所以只能增改本次出现的 Pod，
	// 不能整体替换，否则两个发布交替采样会互相清掉基线。
	prev map[string]*podSample
}

// podSample 是单个 Pod 一次抓取的累计快照。
type podSample struct {
	// histograms 的键是去掉 _bucket 后缀的指标名，值是该 histogram 的
	// le 上界（秒）到累计计数的映射。
	histograms map[string]map[float64]float64
	// counts 是指标名到 _count 累计值的映射，在缺 +Inf 桶时当总数用。
	counts map[string]float64
	// gauges 是指标名到 gauge 值的映射。
	gauges map[string]float64
	// seenAt 是最后一次被采到的时间，用于清理已经消失的 Pod。
	seenAt time.Time
}

// Sample 实现 Analyzer。
//
// 流程（详细设计 5.3）：
//  1. 并发对每个 gate 为 True 的 Pod 拉一次 /metrics；任何一个失败，整个点不达标；
//  2. histogram 规则先用上一轮快照做差，再按 le 跨 Pod 求和，最后对合并分布插值；
//  3. gauge 规则直接读当前值；
//  4. 秒统一换算成毫秒；
//  5. 首个点没有前值可差，直接丢弃（Collected=false）。
//
// 只有整个点全部成功才更新差分基线；采集失败的点不更新，下一个点覆盖整个空档。
// 更新时只动本次出现的 Pod，不整体替换状态：Analyzer1 是单例，多发布共用。
//
// 锁的范围（CR 第 2 轮 #22）：只保护 prev 的读改写，不覆盖 HTTP。
// 抓取最长 4 秒、还要等分片，持锁做 IO 会让并发调用排队；串行时间还会叠乘。
// 代价是两次并发采样可能从同一个基线出发，这是可以接受的：调用方本来就按
// 11~13 秒一个点串行采样，并发只发生在同一轮的重复调用上。
func (a *Analyzer1) SampleWithTarget(ctx context.Context, pods []*corev1.Pod, target Target, rules []v1alpha1.MetricRule) Sample {
	now := a.now()

	// 没有 gate 为 True 的 Pod：本点记无效，validSamples 不加、超标计数不动（详细设计 5.3）。
	if len(pods) == 0 {
		return Sample{TakenAt: now}
	}
	// 显式置空 metrics 表示不做指标判定，只按 duration 到期通过（详细设计 2.2）。
	if len(rules) == 0 {
		return Sample{Collected: true, TakenAt: now}
	}

	// 1. 锁内只读出基线副本和它的版本号，立刻解锁。
	baseline, generation := a.baselineSnapshot()

	// 2. 抓取在锁外做。
	scraped, err := a.scrapeAll(ctx, pods, target)
	if err != nil {
		// 拉不到数据：这个点不达标。基线不动，让下一个成功点覆盖整个空档，
		// 否则失败期间的请求会从分布里凭空消失。
		a.mu.Lock()
		a.pruneLocked(now)
		a.mu.Unlock()
		return Sample{TakenAt: now}
	}

	// 3. 锁内比对并写新基线：这一段只有纯计算和 Map 读改写，没有 IO。
	a.mu.Lock()
	defer a.mu.Unlock()

	// 抓取期间基线被别的 goroutine 改过：抓取前的快照已经过时，不能拿它做差
	// （同一个区间会被重复计数，或者算出负差值）。以当前值为准重算一次。
	if a.gen != generation {
		baseline = clonePrev(a.prev)
	}

	// 有 histogram 规则但还没有上一轮快照：首个点，或观察期内新补出来的 Pod。
	// 没有前值可差，整个点丢弃，同时把所有 Pod 重新基线化，从下一个点起算（详细设计 5.3）。
	if needsHistogramBaseline(rules) && !baselinesReady(scraped, rules, baseline) {
		a.updateLocked(scraped, now)
		return Sample{TakenAt: now}
	}

	values := make([]v1alpha1.MetricValue, 0, len(rules))
	for _, rule := range rules {
		value, err := a.evaluateRule(rule, scraped, baseline)
		if err != nil {
			// 累计值回退、桶边界变化、区间内没有观测：这些情况下旧基线已经不能再用，
			// 直接重新基线化；其余错误（缺指标等）保留旧基线，让下一个点覆盖空档。
			if rebaseline(err) {
				a.updateLocked(scraped, now)
			}
			return Sample{TakenAt: now}
		}
		values = append(values, v1alpha1.MetricValue{Name: rule.Name, Value: value})
	}

	a.updateLocked(scraped, now)
	return Sample{Collected: true, TakenAt: now, Values: values}
}

// baselineSnapshot 在锁内复制一份当前基线并取出版本号，调用方拿到后立刻解锁做 IO。
//
// 只复制 Map 本身，不深拷贝每个 podSample：写基线只替换指针，不会原地改
// podSample 里的 histogram/count/gauge（updateLocked 只改 seenAt 这个字段，
// 而且改的是本次新抓的对象）。所以解锁之后读这份副本不会和写者竞争。
func (a *Analyzer1) baselineSnapshot() (map[string]*podSample, uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return clonePrev(a.prev), a.gen
}

// clonePrev 复制基线的 Map 结构。
func clonePrev(prev map[string]*podSample) map[string]*podSample {
	if len(prev) == 0 {
		return nil
	}
	out := make(map[string]*podSample, len(prev))
	maps.Copy(out, prev)
	return out
}

// metricsPort 返回拉 /metrics 的端口（详细设计 2.2）。
// 端口与路径都由调用方按 CR 传进来，实例上不存任何「最近一次的 CR 配置」。
// 走 api 包的同一个 helper，保证和 probe / warmup 的口径完全一致（CR 第 2 轮 #9）。
// target.Port 为 0 时退回 v1alpha1.DefaultServicePort；采样只看 Pod，
// 没有模板可参考，所以传 nil。
func metricsPort(target Target) int32 {
	return v1alpha1.ServicePortOf(nil, target.Port)
}

// targetPath 返回指标路径，空表示 /metrics。
func targetPath(target Target) string {
	if target.Path == "" {
		return v1alpha1.DefaultMetricsPath
	}
	return target.Path
}

// Sample 是 SampleWithTarget 的便捷形式，端口与路径都用默认值。
//
// 保留它是为了让单测不必每次都构造 Target；生产路径一律走 SampleWithTarget，
// 因为端口必须按 CR 传进来。
func (a *Analyzer1) Sample(ctx context.Context, pods []*corev1.Pod, rules []v1alpha1.MetricRule) Sample {
	return a.SampleWithTarget(ctx, pods, Target{}, rules)
}

// Judge 实现 Analyzer。
//
// 每条规则都不超阈值才算这个点通过；判定失败时 reason 里写清哪条指标、阈值、
// 实测值三个数（详细设计 5.3，第 1053 行）。
func (a *Analyzer1) Judge(sample Sample, rules []v1alpha1.MetricRule) Verdict {
	// 没配判据就只按观察期到期通过（详细设计 2.2）。
	if len(rules) == 0 {
		return Verdict{Pass: true, Reason: "未配置指标判据"}
	}
	// 没采到数据（含 gate 为 True 的 Pod 拉不到数据）和指标超标共用一个计数，
	// 对使用者来说两者是同一件事：这个点没通过（详细设计 5.3）。
	if !sample.Collected {
		return Verdict{Pass: false, Reason: "采样点未采到数据，按不达标处理"}
	}

	values := make(map[string]int64, len(sample.Values))
	for _, value := range sample.Values {
		values[value.Name] = value.Value
	}

	observed := make([]string, 0, len(rules))
	for _, rule := range rules {
		value, ok := values[rule.Name]
		if !ok {
			return Verdict{
				Pass:      false,
				Metric:    rule.Name,
				Threshold: rule.Threshold,
				Reason: fmt.Sprintf("指标 %s 没有采样值（阈值 %d%s），无法判定",
					rule.Name, rule.Threshold, ruleUnit(rule)),
			}
		}
		if value > rule.Threshold {
			reason := fmt.Sprintf("指标 %s 实测 %d%s，超过阈值 %d%s",
				rule.Name, value, ruleUnit(rule), rule.Threshold, ruleUnit(rule))
			if rule.QuantilePercent != 0 {
				reason = fmt.Sprintf("指标 %s 的 P%d 为 %d%s，超过阈值 %d%s",
					rule.Name, rule.QuantilePercent, value, ruleUnit(rule),
					rule.Threshold, ruleUnit(rule))
			}
			return Verdict{
				Pass:      false,
				Metric:    rule.Name,
				Observed:  value,
				Threshold: rule.Threshold,
				Reason:    reason,
			}
		}
		if rule.QuantilePercent != 0 {
			observed = append(observed, fmt.Sprintf("%s P%d=%d%s",
				rule.Name, rule.QuantilePercent, value, ruleUnit(rule)))
			continue
		}
		observed = append(observed, fmt.Sprintf("%s=%d%s", rule.Name, value, ruleUnit(rule)))
	}

	return Verdict{Pass: true, Reason: "指标均在阈值内：" + strings.Join(observed, "；")}
}

// scrapeAll 并发抓取所有 Pod 的 /metrics。
//
// 任何一个 Pod 失败就返回错误：不能只拿剩下的副本算，少采一个副本会让分位数
// 系统性偏乐观（详细设计 5.3）。
func (a *Analyzer1) scrapeAll(ctx context.Context, pods []*corev1.Pod, target Target) (map[string]*podSample, error) {
	type result struct {
		key    string
		sample *podSample
		err    error
	}

	results := make(chan result, len(pods))
	for _, pod := range pods {
		go func(pod *corev1.Pod) {
			sample, err := a.scrapePod(ctx, pod, target)
			results <- result{key: podKey(pod), sample: sample, err: err}
		}(pod)
	}

	out := make(map[string]*podSample, len(pods))
	var firstErr error
	for range pods {
		res := <-results
		if res.err != nil {
			if firstErr == nil {
				firstErr = res.err
			}
			continue
		}
		out[res.key] = res.sample
	}
	if firstErr != nil {
		return nil, firstErr
	}
	return out, nil
}

// scrapePod 拉一个 Pod 的 /metrics 并解析。
//
// HTTP 与文本解析都在 protocol.Fetch 里，这里只管「这个 Pod 的地址怎么拼」。
// 采样语义（少一个副本整个点作废、丢第一个点）留在本包，不下沉到协议层。
func (a *Analyzer1) scrapePod(ctx context.Context, pod *corev1.Pod, target Target) (*podSample, error) {
	ip := strings.TrimSpace(pod.Status.PodIP)
	if ip == "" {
		return nil, fmt.Errorf("pod %s 没有 PodIP", pod.Name)
	}

	timeout := a.Timeout
	if timeout <= 0 {
		timeout = defaultMetricsTimeout
	}
	url := "http://" + net.JoinHostPort(ip, strconv.Itoa(int(metricsPort(target)))) + targetPath(target)

	scraped, err := protocol.Fetch(ctx, a.client(), url, timeout)
	if err != nil {
		return nil, fmt.Errorf("pod %s: %w", pod.Name, err)
	}
	return &podSample{
		histograms: scraped.Histograms,
		counts:     scraped.Counts,
		gauges:     scraped.Gauges,
	}, nil
}

// evaluateRule 按一条规则算这个点的实测值，单位与规则的 Unit 一致。
// prev 是抓取前（或抓取期间被改过后重新取的）基线副本，见 Sample 的锁划分。
func (a *Analyzer1) evaluateRule(rule v1alpha1.MetricRule, cur, prev map[string]*podSample) (int64, error) {
	if rule.QuantilePercent == 0 {
		// quantilePercent 为 0：直接读 gauge（详细设计 2.2）。
		return gaugeValue(rule, cur)
	}
	// 1 到 100：按 histogram 的 bucket 插值。
	return a.histogramValue(rule, cur, prev)
}

// gaugeValue 直接读 gauge。
//
// 设计文档没有规定多 Pod 的 gauge 怎么聚合，这里取最大值（最差副本）：
// 和分位数一样，不能因为某个副本正常就掩盖另一个副本的问题。
func gaugeValue(rule v1alpha1.MetricRule, cur map[string]*podSample) (int64, error) {
	worst := math.Inf(-1)
	for _, sample := range cur {
		value, ok := sample.gauges[rule.Name]
		if !ok || math.IsNaN(value) || math.IsInf(value, 0) {
			return 0, fmt.Errorf("%w: %s", errNoMetric, rule.Name)
		}
		if value > worst {
			worst = value
		}
	}
	if math.IsInf(worst, -1) {
		// cur 为空，理论上到不了：Sample 已经挡掉没有 Pod 的点。
		return 0, fmt.Errorf("%w: %s", errNoMetric, rule.Name)
	}
	return int64(math.Round(worst)), nil
}

// histogramValue 先差分、再按 le 合并各 Pod、最后插值（详细设计 5.3）。
func (a *Analyzer1) histogramValue(rule v1alpha1.MetricRule, cur, prev map[string]*podSample) (int64, error) {
	base := protocol.HistogramBase(rule.Name)

	var (
		diffs  []map[float64]float64
		totals []float64
	)
	for key, sample := range cur {
		curBuckets, ok := sample.histograms[base]
		if !ok {
			return 0, fmt.Errorf("%w: %s", errNoMetric, base)
		}
		before, ok := prev[key]
		if !ok {
			return 0, fmt.Errorf("%w: %s", errNoBaseline, base)
		}
		prevBuckets, ok := before.histograms[base]
		if !ok {
			return 0, fmt.Errorf("%w: %s", errNoBaseline, base)
		}

		diff, err := protocol.DiffHistogram(prevBuckets, curBuckets)
		if err != nil {
			return 0, fmt.Errorf("%s: %w", base, err)
		}

		countDiff := sample.counts[base] - before.counts[base]
		if countDiff < -1e-9 {
			return 0, fmt.Errorf("%s: %w", base, protocol.ErrCounterReset)
		}
		if countDiff < 0 {
			countDiff = 0
		}

		diffs = append(diffs, diff)
		totals = append(totals, countDiff)
	}
	if len(diffs) == 0 {
		return 0, fmt.Errorf("%w: %s", errNoMetric, base)
	}

	merged := protocol.MergeHistogram(diffs, totals)
	seconds, ok := merged.Quantile(float64(rule.QuantilePercent))
	if !ok {
		return 0, fmt.Errorf("%w: %s", errNoObservations, base)
	}

	// vLLM histogram 的上界是秒，unit 为 ms 时把结果换算成毫秒再比较（详细设计 2.2、5.3）。
	if ruleUnit(rule) == "ms" {
		seconds *= 1000
	}
	return int64(math.Round(seconds)), nil
}

// needsHistogramBaseline 判断这组规则里有没有需要差分的 histogram 规则。
func needsHistogramBaseline(rules []v1alpha1.MetricRule) bool {
	for _, rule := range rules {
		if rule.QuantilePercent != 0 {
			return true
		}
	}
	return false
}

// baselinesReady 检查每条 histogram 规则在每个 Pod 上都有上一轮快照。
// 当前抓取缺这条指标时交给 evaluateRule 按「采不到数据」处理，不在这里当成没基线。
func baselinesReady(cur map[string]*podSample, rules []v1alpha1.MetricRule, prev map[string]*podSample) bool {
	for _, rule := range rules {
		if rule.QuantilePercent == 0 {
			continue
		}
		base := protocol.HistogramBase(rule.Name)
		for key, sample := range cur {
			if sample.histograms[base] == nil {
				continue
			}
			before, ok := prev[key]
			if !ok || before.histograms[base] == nil {
				return false
			}
		}
	}
	return true
}

// rebaseline 判断这个错误是不是应该把当前抓取直接当成新基线。
func rebaseline(err error) bool {
	return errors.Is(err, protocol.ErrCounterReset) ||
		errors.Is(err, protocol.ErrBucketSetChanged) ||
		errors.Is(err, errNoObservations)
}

// updateLocked 把本次抓取的快照合并进差分状态。调用方必须持有 a.mu。
//
// 只更新本次出现的 Pod，不清掉其它 ModelRollout 的状态：Analyzer1 是 Reconciler
// 里的单例，两个发布交替采样时不能互相冲掉基线。
func (a *Analyzer1) updateLocked(cur map[string]*podSample, now time.Time) {
	if a.prev == nil {
		a.prev = make(map[string]*podSample, len(cur))
	}
	for key, sample := range cur {
		sample.seenAt = now
		a.prev[key] = sample
	}
	a.gen++
	a.pruneLocked(now)
}

// pruneLocked 清掉超过 stateTTL 没有再被采到的 Pod，避免 Map 随发布次数一直变大。
func (a *Analyzer1) pruneLocked(now time.Time) {
	for key, sample := range a.prev {
		if now.Sub(sample.seenAt) > stateTTL {
			delete(a.prev, key)
		}
	}
}

// podKey 是差分状态的键。优先用 UID：Pod 重建后名字会变，但同名同 IP 的新 Pod
// 不能继承旧 Pod 的累计值。
func podKey(pod *corev1.Pod) string {
	if pod.UID != "" {
		return string(pod.UID)
	}
	if pod.Name != "" {
		return pod.Name
	}
	return pod.Status.PodIP
}

// now 统一从注入的 Clock 取时间（详细设计第 10 节）。
func (a *Analyzer1) now() time.Time {
	if a.Clock != nil {
		return a.Clock.Now()
	}
	return clock.Real{}.Now()
}

// client 返回拉 /metrics 用的 HTTP 客户端。
//
// 默认客户端禁用代理和重定向：PodIP 是集群内地址，走 HTTP(S)_PROXY 会打不中；
// 重定向则可能把 /metrics 请求带到集群外。
func (a *Analyzer1) client() *http.Client {
	if a.Client != nil {
		return a.Client
	}
	return defaultMetricsClient
}

var defaultMetricsClient = &http.Client{
	Transport: &http.Transport{
		Proxy: nil,
	},
	CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

// ruleUnit 返回比较用的单位，空值按 CRD 默认的 ms 处理。
func ruleUnit(rule v1alpha1.MetricRule) string {
	if rule.Unit == "" {
		return "ms"
	}
	return rule.Unit
}

var _ Analyzer = (*Analyzer1)(nil)
