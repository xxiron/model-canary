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

package protocol

// 本文件是 /metrics 文本的最小解析器和 histogram 分位计算，对应详细设计 5.3。
//
// 只解析 v1 需要的两种序列：gauge 的值，和 histogram 的 _bucket/_count。
// 不引入 prometheus 客户端库：这里只处理文本行，自己解析省一次依赖。
//
// histogram 的算法顺序是硬要求（详细设计 5.3）：
//  1. 单个 Pod 先取相邻两次采样的差值（bucket 是自进程启动以来的累计值）；
//  2. 再把各 Pod 差值后的 bucket 计数按 le 相加成合并分布；
//  3. 最后对合并分布插值算分位数。
//
// 不能先算单 Pod 的分位再平均或取最大值：样本量小时单副本 P95 抖动很大。

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

// maxScrapeBytes 是一次 /metrics 响应体的上限，防止异常响应把控制器内存吃满。
const maxScrapeBytes = 4 << 20

// ErrCounterReset：累计值回退，说明进程重启过，这个点没有有效差值。
var ErrCounterReset = errors.New("histogram 累计值回退")

// ErrBucketSetChanged：桶上界集合变了，两次采样没法逐桶做差。
var ErrBucketSetChanged = errors.New("histogram bucket 上界集合变化")

// Scrape 是一次 /metrics 抓取解析后的结果。
// histogram 的键是去掉 _bucket 后缀的指标名，值是 le 上界（秒）到累计计数的映射。
type Scrape struct {
	Histograms map[string]map[float64]float64
	// Counts 是指标名到 _count 累计值的映射，在缺 +Inf 桶时当总数用。
	Counts map[string]float64
	// Gauges 是指标名到 gauge 值的映射。
	Gauges map[string]float64
}

// Fetch 抓一次 /metrics 并解析。
//
// 只做「取回来 + 解析」，不在这一层判「这个点算不算数」：少了副本该不该整点作废
// 是采样语义（详细设计 5.3），归 analyze 管。协议层一旦开始判定，
// 换一个指标后端就得改控制流。
func Fetch(
	ctx context.Context,
	c *http.Client,
	url string,
	timeout time.Duration,
) (*Scrape, error) {
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.Do(req)
	if err != nil {
		return nil, fmt.Errorf("拉取 %s: %w", url, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s 返回 %s", url, resp.Status)
	}
	scraped, err := ParseScrape(io.LimitReader(resp.Body, maxScrapeBytes))
	if err != nil {
		return nil, fmt.Errorf("%s 解析失败: %w", url, err)
	}
	return scraped, nil
}

func newScrape() *Scrape {
	return &Scrape{
		Histograms: map[string]map[float64]float64{},
		Counts:     map[string]float64{},
		Gauges:     map[string]float64{},
	}
}

// parseScrape 解析 Prometheus 文本格式（0.0.4 / OpenMetrics 的公共子集）。
//
// 同一个指标名有多组标签时按值相加：vLLM 的 model_name 一类标签不改变分布语义，
// 分位数要在把标签维度合并后的分布上算。空行、注释行（# 开头）和行尾的
// exemplar/时间戳都会被忽略。
func ParseScrape(r io.Reader) (*Scrape, error) {
	out := newScrape()
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), maxScrapeBytes)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		name, labels, value, err := parseSampleLine(line)
		if err != nil {
			return nil, fmt.Errorf("解析 %q: %w", line, err)
		}
		out.Gauges[name] += value

		le, hasLE := labels["le"]
		if !hasLE || !strings.HasSuffix(name, "_bucket") {
			if before, ok := strings.CutSuffix(name, "_count"); ok {
				out.Counts[before] += value
			}
			continue
		}

		bound, err := strconv.ParseFloat(le, 64)
		if err != nil || math.IsNaN(bound) {
			return nil, fmt.Errorf("解析 %q: le=%q 不是合法的上界", line, le)
		}
		base := strings.TrimSuffix(name, "_bucket")
		if out.Histograms[base] == nil {
			out.Histograms[base] = map[float64]float64{}
		}
		out.Histograms[base][bound] += value
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// parseSampleLine 解析一行样本：metric_name{label="value",...} value [timestamp]。
func parseSampleLine(line string) (string, map[string]string, float64, error) {
	i := 0
	for i < len(line) && isMetricNameChar(line[i], i == 0) {
		i++
	}
	if i == 0 {
		return "", nil, 0, fmt.Errorf("缺少指标名")
	}
	name := line[:i]

	labels := map[string]string{}
	if i < len(line) && line[i] == '{' {
		end, err := labelBlockEnd(line, i+1)
		if err != nil {
			return "", nil, 0, err
		}
		labels, err = parseLabelPairs(line[i+1 : end])
		if err != nil {
			return "", nil, 0, err
		}
		i = end + 1
	}

	fields := strings.Fields(line[i:])
	if len(fields) == 0 {
		return "", nil, 0, fmt.Errorf("缺少样本值")
	}
	value, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return "", nil, 0, fmt.Errorf("样本值 %q 不是数字", fields[0])
	}
	return name, labels, value, nil
}

// labelBlockEnd 返回标签块结束的 '}' 下标，跳过引号内的字符。
func labelBlockEnd(line string, start int) (int, error) {
	inQuote := false
	for i := start; i < len(line); i++ {
		switch line[i] {
		case '\\':
			if inQuote {
				i++
			}
		case '"':
			inQuote = !inQuote
		case '}':
			if !inQuote {
				return i, nil
			}
		}
	}
	return 0, fmt.Errorf("标签块没有闭合")
}

// parseLabelPairs 解析 key="value" 形式的标签串，支持 \\、\"、\n、\t 转义。
func parseLabelPairs(s string) (map[string]string, error) {
	out := map[string]string{}
	i := 0
	for {
		for i < len(s) && (s[i] == ' ' || s[i] == '\t' || s[i] == ',') {
			i++
		}
		if i >= len(s) {
			break
		}

		keyStart := i
		for i < len(s) && s[i] != '=' {
			i++
		}
		if i >= len(s) {
			return nil, fmt.Errorf("标签 %q 缺少 =", s[keyStart:])
		}
		key := strings.TrimSpace(s[keyStart:i])
		i++

		if i >= len(s) || s[i] != '"' {
			return nil, fmt.Errorf("标签 %q 的值没有引号", key)
		}
		i++

		var value strings.Builder
		closed := false
		for i < len(s) {
			c := s[i]
			if c == '\\' && i+1 < len(s) {
				switch s[i+1] {
				case 'n':
					value.WriteByte('\n')
				case 't':
					value.WriteByte('\t')
				case '"':
					value.WriteByte('"')
				case '\\':
					value.WriteByte('\\')
				default:
					value.WriteByte(s[i+1])
				}
				i += 2
				continue
			}
			if c == '"' {
				i++
				closed = true
				break
			}
			value.WriteByte(c)
			i++
		}
		if !closed {
			return nil, fmt.Errorf("标签 %q 的值没有闭合", key)
		}
		out[key] = value.String()
	}
	return out, nil
}

func isMetricNameChar(c byte, first bool) bool {
	if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_' || c == ':' {
		return true
	}
	return !first && c >= '0' && c <= '9'
}

// histogramBase 把规则里的指标名规整成 histogram 的族名。
// 规则通常写 vllm:time_to_first_token_seconds，也容忍已经带 _bucket 的写法。
func HistogramBase(name string) string {
	return strings.TrimSuffix(name, "_bucket")
}

// diffHistogram 对同一个 Pod 的两次累计 bucket 计数做差。
// 返回的仍是累计值：在某上界上的差 = 该区间内不超过这个上界的观测数。
func DiffHistogram(prev, cur map[float64]float64) (map[float64]float64, error) {
	if len(prev) != len(cur) {
		return nil, ErrBucketSetChanged
	}
	diff := make(map[float64]float64, len(cur))
	for bound, curCum := range cur {
		prevCum, ok := prev[bound]
		if !ok {
			return nil, ErrBucketSetChanged
		}
		d := curCum - prevCum
		if d < -1e-9 {
			return nil, ErrCounterReset
		}
		if d < 0 {
			d = 0
		}
		diff[bound] = d
	}
	return diff, nil
}

// Merged 是各 Pod 差分后按 le 相加得到的合并分布。
// bounds 升序，若存在 +Inf 桶则排在最后；cum 与 bounds 一一对应。
type Merged struct {
	bounds []float64
	cum    []float64
	total  float64
}

// mergeHistogram 按 le 上界合并各 Pod 的差分分布（详细设计 5.3）。
//
// 各 Pod 的桶边界可能不完全一致（换版本时），这里取并集：某个 Pod 没有这个上界时，
// 用它能提供的不超过该上界的最接近桶的累计值，等价于把该 Pod 的分布嵌进更细的边界。
func MergeHistogram(diffs []map[float64]float64, totals []float64) *Merged {
	seen := make(map[float64]struct{}, 16)
	for _, diff := range diffs {
		for bound := range diff {
			seen[bound] = struct{}{}
		}
	}
	bounds := make([]float64, 0, len(seen))
	for bound := range seen {
		bounds = append(bounds, bound)
	}
	slices.Sort(bounds)

	merged := &Merged{bounds: bounds, cum: make([]float64, len(bounds))}
	for i, bound := range bounds {
		var sum float64
		for _, diff := range diffs {
			sum += cumulativeAt(diff, bound)
		}
		merged.cum[i] = sum
	}

	if n := len(bounds); n > 0 && math.IsInf(bounds[n-1], 1) {
		// +Inf 桶的累计值就是区间内的总观测数。
		merged.total = merged.cum[n-1]
		return merged
	}
	for _, total := range totals {
		merged.total += total
	}
	if merged.total <= 0 && len(bounds) > 0 {
		merged.total = merged.cum[len(bounds)-1]
	}
	return merged
}

// cumulativeAt 返回在不超过 bound 的上界里最接近的那个累计值；没有则 0。
func cumulativeAt(cum map[float64]float64, bound float64) float64 {
	best := 0.0
	found := false
	for upper := range cum {
		if upper <= bound && (!found || upper > best) {
			best = upper
			found = true
		}
	}
	if !found {
		return 0
	}
	return cum[best]
}

// quantile 在合并分布上插值算分位数，返回值单位与桶上界一致（vLLM 是秒）。
//
// 桶边界只有上界，Prometheus 的约定是第一个桶的下界按 0 处理；名次落在第 i 个桶内时
// 在「前一个桶的上界」和「本桶上界」之间线性插值。名次落在 +Inf 桶时无法插值，
// 退到最大的有限上界（详细设计 5.3 提到的「取最接近的上界桶」）。
func (m *Merged) Quantile(percent float64) (float64, bool) {
	if m.total <= 0 {
		return 0, false
	}
	rank := percent / 100 * m.total

	prevBound := 0.0
	prevCum := 0.0
	for i, bound := range m.bounds {
		if math.IsInf(bound, 1) {
			break
		}
		cum := m.cum[i]
		if cum < rank {
			prevBound, prevCum = bound, cum
			continue
		}
		if cum <= prevCum {
			// 这个桶里没有观测，插值退化到上界。
			return bound, true
		}
		fraction := (rank - prevCum) / (cum - prevCum)
		return prevBound + fraction*(bound-prevBound), true
	}

	if n := len(m.bounds); n >= 2 && math.IsInf(m.bounds[n-1], 1) {
		return m.bounds[n-2], true
	}
	return 0, false
}
