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

package pod

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/xxiron/model-canary/api/v1alpha1"
	"github.com/xxiron/model-canary/internal/protocol"
)

// defaultWarmupModel 是请求体的 model 兜底值。正式路径应由调用方用
// GET /v1/models 的第一个 id 填 Manager.WarmupModel（详细设计 5.2）。
const defaultWarmupModel = "model"

// warmResult 是单个位置一轮预热的结论，key 是 Slot 字符串（详细设计 12.2）。
type warmResult struct {
	key   string
	state v1alpha1.WarmupState
}

// warmPod 给一个位置发一波请求，返回最新的 WarmupState。
//
// 一轮最多发 MaxProbeConcurrency 条（5.2：Pod 内部并发 4），剩余由下一轮续跑。
// 计数规则：
//   - Pod UID 变了：sent 和 failStreak 一起清零，重记（12.2）；
//   - sent 记「已发出的条数」，失败也算发出，否则失败位置会一直重复发同一批；
//   - failStreak 是连续失败数，中间成功一条就清零；
//   - 到 3 条连续失败已经判这个位置失败，不再发请求，等 Reconciler 处置。
func (m *Manager) warmPod(ctx context.Context, p *corev1.Pod, prompts []string, count int32, state map[string]v1alpha1.WarmupState, token string) warmResult {
	slot, ok := SlotOf(p)
	if !ok {
		return warmResult{}
	}
	key := slot.String()

	st := state[key]
	if st.PodUID != string(p.UID) {
		// 12.2：位置不变但 Pod 换了，不能继承上一条 Pod 的计数。
		st = v1alpha1.WarmupState{}
	}
	st.PodUID = string(p.UID)

	if p.DeletionTimestamp != nil {
		// 5.2：deletionTimestamp 非空的 Pod 不参与探测和预热。
		return warmResult{key: key, state: st}
	}
	if st.FailStreak >= maxWarmupFailStreak {
		return warmResult{key: key, state: st}
	}
	remaining := count - st.Sent
	if remaining <= 0 {
		return warmResult{key: key, state: st}
	}

	port := m.warmupPort(p)
	if p.Status.PodIP == "" || port <= 0 {
		// 还没拿到 IP，下一轮再说；这一轮两个计数都不动。
		return warmResult{key: key, state: st}
	}

	wave := min(remaining, int32(v1alpha1.MaxProbeConcurrency))
	// 首波带冷启动，给 10 秒；之后每波 3 秒（4.2、5.2）。
	timeout := warmupWaveTimeout
	if st.Sent == 0 {
		timeout = warmupFirstWaveTimeout
	}

	outcomes := make([]bool, wave)
	var wg sync.WaitGroup
	// i 要参与 int32 运算（st.Sent+i），所以不能改成 range 的 int。
	for i := int32(0); i < wave; i++ { //nolint:modernize // 见上
		prompt := prompts[(st.Sent+i)%int32(len(prompts))]
		wg.Add(1)
		go func(i int32, prompt string) {
			defer wg.Done()
			outcomes[i] = m.sendWarmup(ctx, p, port, prompt, timeout, token)
		}(i, prompt)
	}
	wg.Wait()

	// 按派发顺序结算，避免并发完成顺序让「连续失败」变得不确定。
	for _, ok := range outcomes {
		st.Sent++
		if ok {
			st.FailStreak = 0
		} else {
			st.FailStreak++
		}
	}
	return warmResult{key: key, state: st}
}

// sendWarmup 发一条预热请求，返回是否成功。
//
// 直连 PodIP 不走 Service：预热时 Service 可能还没指向这个 release。
// 判据只看 HTTP 2xx：预热等的是推理真的返回，不是 TCP 能连上（5.2）。
func (m *Manager) sendWarmup(ctx context.Context, p *corev1.Pod, port int32, prompt string, timeout time.Duration, token string) bool {
	body, err := m.warmupBody(prompt)
	if err != nil {
		return false
	}
	target := fmt.Sprintf("http://%s%s",
		net.JoinHostPort(p.Status.PodIP, strconv.Itoa(int(port))), m.warmupPath())

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	// 预热和探测共用同一套鉴权：服务开了 --api-key 时，两种请求都得带 token。
	protocol.SetAuth(req, token)

	resp, err := m.httpClient().Do(req)
	if err != nil {
		return false
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))

	return resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices
}

// warmupBody 按 OpenAI 兼容协议构造请求体，实现见 protocol.BuildBody。
//
// 之前这里用 map[string]any 自己拼，探测那边用结构体拼，两处口径要靠人盯着一致
// （max_tokens、temperature、chat/completions 两条路径的字段名）。现在只有一份。
func (m *Manager) warmupBody(prompt string) ([]byte, error) {
	return protocol.BuildBody(protocol.Request{
		Path:      m.warmupPath(),
		Model:     m.warmupModel(),
		Prompt:    prompt,
		MaxTokens: 1,
	})
}

// warmupPath 取预热路径，空时用 2.2 的 readinessPath 默认值。
func (m *Manager) warmupPath() string {
	if m.WarmupPath != "" {
		return m.WarmupPath
	}
	return v1alpha1.ReadinessPathChatCompletions
}

// warmupModel 取请求体的 model 字段。
func (m *Manager) warmupModel() string {
	if m.WarmupModel != "" {
		return m.WarmupModel
	}
	return defaultWarmupModel
}

// httpClient 取预热客户端，nil 时用默认客户端。
func (m *Manager) httpClient() *http.Client {
	if m.HTTPClient != nil {
		return m.HTTPClient
	}
	return http.DefaultClient
}

// warmupPort 返回预热要连的端口：CR 的 spec.servicePort，不是「容器第一个端口」。
//
// Pod 上只有 PodSpec，没有 CR 的 spec，所以 servicePort 由 Reconciler 填进
// Manager.ServicePort。统一走 api.ServicePortOf，和探测、采样共用同一个口径
// （CR 第 2 轮 #9：之前取容器第一个 ContainerPort，servicePort=8080 时预热打到 8000）。
func (m *Manager) warmupPort(p *corev1.Pod) int32 {
	return v1alpha1.ServicePortOf(&corev1.PodTemplateSpec{Spec: p.Spec}, m.ServicePort)
}
