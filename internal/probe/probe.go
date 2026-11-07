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

package probe

import (
	"context"
	"errors"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/sjx/model-rollout/api/v1alpha1"
)

// ErrNotImplemented 是骨架阶段的占位错误。
var ErrNotImplemented = errors.New("not implemented")

// Prober 是 ReadinessProbe 的接口形态。Reconciler 只依赖这个接口，
// envtest 里换成 stub（详细设计第 10 节）。
type Prober interface {
	// ProbeAll 并发探测一批 Pod，返回每个 Pod 这一轮的结论，以及更新后的计数器。
	// 第二个返回值的键是 Slot 字符串；Pod UID 变化时全部字段一起重置（详细设计 6.1、12.2）。
	ProbeAll(ctx context.Context, pods []*corev1.Pod, spec v1alpha1.ModelRolloutSpec, state map[string]v1alpha1.ProbeState) (ProbeAllResult, error)
}

// ProbeResult 只描述单个 Pod 这一轮的探测结果，不带计数器（详细设计 6.1）。
type ProbeResult struct {
	Slot      v1alpha1.Slot
	PodName   string
	PodUID    string
	Ready     bool
	Degraded  bool
	TTFTMilli int64
	// Reason 是未就绪或降级的原因，写 Event message 用。
	Reason string
}

// ProbeAllResult 是 ProbeAll 的返回。
type ProbeAllResult struct {
	Results []ProbeResult
	States  map[string]v1alpha1.ProbeState
}

// Prober1 是生产实现。
type Prober1 struct {
	// Timeout 默认 max(4s, 2×readinessTTFTMillis)，由构造时算好。
	Timeout time.Duration
	// Now 用于测 TTFT。
	Now func() time.Time
	// Client 用 HTTP 直连 PodIP，不走 Service。
	// TODO(coding): 换成受控的 http.Client（禁用 proxy、禁重定向）。
}

// ProbeAll 实现 Prober。
//
// TODO(coding): 实现详细设计 5.2 的判定流程：
//  1. 加载窗口判定（Running、restartCount 未涨、无 terminated、启动未超 loadTimeoutSeconds）-> 跳过，两计数不动；
//  2. PodIP 为空且该位置未降级 -> 等下一轮；
//  3. 探测一：短 prompt max_tokens=1；探测二：512 token 输入 max_tokens=1，TTFT 比阈值；
//  4. 失败计数 +1，传输层失败降级计数也 +1；降级满 10 且 everSucceeded 走容器就绪判定；
//  5. 请求体用 OpenAI 兼容格式，model 取 GET /v1/models 第一个 id 并缓存进 probeState.ModelID。
func (p *Prober1) ProbeAll(_ context.Context, _ []*corev1.Pod, _ v1alpha1.ModelRolloutSpec, _ map[string]v1alpha1.ProbeState) (ProbeAllResult, error) {
	return ProbeAllResult{}, ErrNotImplemented
}

var _ Prober = (*Prober1)(nil)
