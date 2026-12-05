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

// 本文件只剩「把协议层的动作接到探测编排上」这一层薄适配。
// 请求体构造、响应校验、错误分类、模型发现都搬到了 internal/protocol，
// 这里不再出现 /v1/chat/completions 这类字面量和 JSON 结构。

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/xxiron/model-rollout/api/v1alpha1"
	"github.com/xxiron/model-rollout/internal/protocol"
)

// probeError 直接复用协议层的错误类型，不另立一套：
// 两套类型意味着 protocol.Classify 的结论要再翻译一次，翻译漏一个分支
// 就会把「传输层失败」错判成「普通失败」，降级计数跟着失真。
type probeError = protocol.Error

const (
	// probeErrTransport：连接建立失败、连接被拒、DNS/TLS 错误，或连接中途断掉。
	// 只有这一类失败进降级计数（详细设计 5.2）。
	probeErrTransport = protocol.ErrTransport
	// probeErrResponse：200 但没有 token、解析失败、TTFT 不达标，只加失败计数。
	probeErrResponse = protocol.ErrResponse
	// probeErrCanceled：父上下文取消，不是 Pod 的错，任何计数都不动。
	probeErrCanceled = protocol.ErrCanceled
)

// withPrefix 给失败原因加个阶段前缀（探测一、探测二、取模型 id），
// 免得 Event 里只看到 "响应超时" 不知道是哪一步。
func withPrefix(e *probeError, prefix string) *probeError {
	return protocol.WithPrefix(e, prefix)
}

// newProbeClient 造一个受控的 HTTP client，实现见 protocol.NewClient。
func newProbeClient(timeout time.Duration) *http.Client {
	return protocol.NewClient(timeout, v1alpha1.MaxProbeConcurrency)
}

// readinessPath 只认 /v1/completions，其余一律按 /v1/chat/completions 处理。
// CRD 和 webhook 已经把取值限死在两个里（详细设计 8.3），这里只是兜底。
func readinessPath(spec v1alpha1.ModelRolloutSpec) string {
	if spec.ReadinessPath == v1alpha1.ReadinessPathCompletions {
		return v1alpha1.ReadinessPathCompletions
	}
	return v1alpha1.ReadinessPathChatCompletions
}

// fetchModelID 取模型 id（详细设计 5.2）。
//
// 顺序（方案 3.2）：
//  1. spec.runtime.model 写了就直接用，连 /v1/models 都不发——多模型服务上这是唯一可靠的写法；
//  2. 没写才去发现，且**只接受恰好一个** id：返回多个时取第一个等于随机挑一个，
//     请求会静默打到错的模型上，比报错难查得多。
func (p *Prober1) fetchModelID(
	ctx context.Context,
	client *http.Client,
	timeout time.Duration,
	base string,
	spec v1alpha1.ModelRolloutSpec,
) (string, *probeError) {
	if model := strings.TrimSpace(spec.Runtime.Model); model != "" {
		return model, nil
	}

	ids, perr := protocol.ModelIDs(ctx, client, base, timeout, authTokenOf(spec))
	if perr != nil {
		return "", perr
	}
	if len(ids) > 1 {
		return "", &probeError{
			Kind: probeErrResponse,
			Msg: fmt.Sprintf("服务返回了 %d 个模型 id（%s），无法确定该用哪一个；"+
				"请在 spec.runtime.model 里显式指定", len(ids), strings.Join(ids, "、")),
		}
	}
	return ids[0], nil
}

// authTokenOf 取本次探测要带的凭据。
//
// 现在还没有 spec 字段承载它（P3 的 runtime.authSecretRef），先返回空串：
// 探测目标在集群内、默认不校验鉴权。留这个函数是为了让接入点唯一，
// 加字段时只改这一处，不用翻遍探测路径。
func authTokenOf(_ v1alpha1.ModelRolloutSpec) string {
	return ""
}

// postProbe 发一次推理探测，返回响应体和首 token 延迟（毫秒）。
//
// 首字节时刻的取法见 protocol.Completion：stream=false 下它就是首 token 到达的近似，
// 探测二判定用的就是这个数（详细设计 5.2）。
func (p *Prober1) postProbe(
	ctx context.Context,
	client *http.Client,
	timeout time.Duration,
	base string,
	spec v1alpha1.ModelRolloutSpec,
	modelID string,
	text string,
) ([]byte, int64, *probeError) {
	body, ttft, perr := protocol.Completion(ctx, client, base, protocol.Request{
		Path:      readinessPath(spec),
		Model:     modelID,
		Prompt:    text,
		MaxTokens: 1,
		AuthToken: authTokenOf(spec),
	}, timeout, p.now)
	if perr != nil {
		return nil, 0, perr
	}
	return body, int64(ttft / time.Millisecond), nil
}

// responseHasToken 判「200 且有 token」，实现见 protocol.HasToken。
func responseHasToken(path string, body []byte) bool {
	return protocol.HasToken(path, body)
}
