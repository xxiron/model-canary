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
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/sjx/model-rollout/api/v1alpha1"
)

// ErrNotImplemented 是骨架阶段的占位错误。
var ErrNotImplemented = errors.New("not implemented")

// Analyzer 是观察期分析器的接口形态，Reconciler 只依赖它（详细设计 6.1、第 10 节）。
type Analyzer interface {
	// Sample 对 selector 指向的 release 中 gate 为 True 的 Pod 各拉一次 /metrics。
	Sample(ctx context.Context, pods []*corev1.Pod, rules []v1alpha1.MetricRule) Sample
	// Judge 按阈值判定一个采样点，返回结论。
	Judge(sample Sample, rules []v1alpha1.MetricRule) Verdict
}

// Sample 是一次采样。
type Sample struct {
	// Collected 为 false 表示这个点没采到（有 gate 为 True 的 Pod 但拉不到数据）。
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
}

// Sample 实现 Analyzer。
//
// TODO(coding): 实现详细设计 5.3 的采样：拉 /metrics、解析 histogram bucket、
// 与上一轮采样做差、按 le 合并多 Pod、按 quantilePercent 插值，秒统一换算成毫秒。
func (a *Analyzer1) Sample(_ context.Context, _ []*corev1.Pod, _ []v1alpha1.MetricRule) Sample {
	return Sample{}
}

// Judge 实现 Analyzer。
//
// TODO(coding): 实现详细设计 5.3 的判定：每条规则都不超阈值才算这个点通过；
// 判定失败时 reason 里写清哪条指标、阈值、实测值三个数。
func (a *Analyzer1) Judge(_ Sample, _ []v1alpha1.MetricRule) Verdict {
	return Verdict{}
}

var _ Analyzer = (*Analyzer1)(nil)
