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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)

// maxProbeResponseBytes 是探测响应的读取上限。探测只关心有没有 token 和首字节时刻，
// 不需要把整段生成结果攒下来；加上上限是为了别被异常大的响应拖住。
const maxProbeResponseBytes = 1 << 20

// probeErrKind 区分失败的来源。只有传输层失败才进降级计数（详细设计 5.2）。
type probeErrKind int

const (
	// probeErrTransport：连接建立失败、连接被拒、DNS/TLS 错误，或连接中途断掉。
	probeErrTransport probeErrKind = iota
	// probeErrTimeout：响应超时，只加失败计数。
	probeErrTimeout
	// probeErrStatus：非 200 响应（含 5xx），只加失败计数。
	probeErrStatus
	// probeErrResponse：200 但没有 token、解析失败、TTFT 不达标，只加失败计数。
	probeErrResponse
	// probeErrCanceled：父上下文取消，不是 Pod 的错，任何计数都不动。
	probeErrCanceled
)

// probeError 是一次探测失败的分类结果。kind 决定要不要加降级计数，msg 写 Event 用。
type probeError struct {
	kind probeErrKind
	msg  string
	err  error
}

func (e *probeError) Error() string {
	switch {
	case e.msg == "" && e.err == nil:
		return "探测失败"
	case e.err == nil:
		return e.msg
	case e.msg == "":
		return e.err.Error()
	default:
		return fmt.Sprintf("%s：%v", e.msg, e.err)
	}
}

func (e *probeError) Unwrap() error { return e.err }

// withPrefix 给失败原因加个阶段前缀（探测一、探测二、取模型 id），
// 免得 Event 里只看到 "响应超时" 不知道是哪一步。
func withPrefix(e *probeError, prefix string) *probeError {
	wrapped := *e
	wrapped.msg = prefix + e.msg
	return &wrapped
}

// newProbeClient 造一个受控的 HTTP client（详细设计 5.2、7）：
//   - 直连 PodIP，禁用 proxy；
//   - 禁重定向，3xx 按非 200 判失败，不跟到别的地址；
//   - 有超时：client.Timeout 兜底，每次请求的 context 再按单次超时收紧。
//
// Prober1 是跨 CR 复用的，每个 CR 的 readinessTTFTMillis 可能不同，
// 所以 client 每轮新建，超时随 spec 走，不在 client 上缓存全局值。
func newProbeClient(timeout time.Duration) *http.Client {
	dialer := &net.Dialer{
		Timeout:   timeout,
		KeepAlive: 30 * time.Second,
	}
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			// nil 表示不走 proxy；不能用 http.DefaultTransport，它会读环境变量。
			Proxy:               nil,
			DialContext:         dialer.DialContext,
			ForceAttemptHTTP2:   false,
			MaxIdleConnsPerHost: v1alpha1.MaxProbeConcurrency,
			IdleConnTimeout:     30 * time.Second,
		},
		// 详细设计 5.2：禁重定向。
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// chatMessage 是 chat 路径的一条 message（详细设计 5.2）。
type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// chatCompletionRequest 是 readinessPath 为 /v1/chat/completions 时的请求体。
type chatCompletionRequest struct {
	Model       string        `json:"model"`
	Messages    []chatMessage `json:"messages"`
	MaxTokens   int           `json:"max_tokens"`
	Temperature float64       `json:"temperature"`
	Stream      bool          `json:"stream"`
}

// completionRequest 是 readinessPath 为 /v1/completions 时的请求体。
type completionRequest struct {
	Model       string  `json:"model"`
	Prompt      string  `json:"prompt"`
	MaxTokens   int     `json:"max_tokens"`
	Temperature float64 `json:"temperature"`
	Stream      bool    `json:"stream"`
}

// readinessPath 只认 /v1/completions，其余一律按 /v1/chat/completions 处理。
// CRD 和 webhook 已经把取值限死在两个里（详细设计 8.3），这里只是兜底。
func readinessPath(spec v1alpha1.ModelRolloutSpec) string {
	if spec.ReadinessPath == v1alpha1.ReadinessPathCompletions {
		return v1alpha1.ReadinessPathCompletions
	}
	return v1alpha1.ReadinessPathChatCompletions
}

// buildProbeBody 按 OpenAI 兼容协议构造请求体（详细设计 5.2）：
// chat 路径用 messages，completions 路径用 prompt；两次探测都是 max_tokens=1、temperature=0、stream=false。
func buildProbeBody(path, modelID, text string) ([]byte, error) {
	if path == v1alpha1.ReadinessPathCompletions {
		return json.Marshal(completionRequest{
			Model:       modelID,
			Prompt:      text,
			MaxTokens:   1,
			Temperature: 0,
			Stream:      false,
		})
	}
	return json.Marshal(chatCompletionRequest{
		Model:       modelID,
		Messages:    []chatMessage{{Role: "user", Content: text}},
		MaxTokens:   1,
		Temperature: 0,
		Stream:      false,
	})
}

// fetchModelID 从 GET /v1/models 取第一个 id（详细设计 5.2）。
// 取不到就本轮判未就绪，所以任何失败都原样返回。
func (p *Prober1) fetchModelID(ctx context.Context, client *http.Client, timeout time.Duration, base string) (string, *probeError) {
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, base+"/v1/models", nil)
	if err != nil {
		return "", &probeError{kind: probeErrResponse, msg: "构造 /v1/models 请求失败", err: err}
	}

	resp, err := client.Do(req)
	if err != nil {
		return "", classifyProbeError(ctx, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return "", &probeError{kind: probeErrStatus, msg: fmt.Sprintf("/v1/models 返回 HTTP %d", resp.StatusCode)}
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxProbeResponseBytes))
	if err != nil {
		return "", classifyProbeError(ctx, err)
	}

	var out struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return "", &probeError{kind: probeErrResponse, msg: "解析 /v1/models 响应失败", err: err}
	}
	if len(out.Data) == 0 || strings.TrimSpace(out.Data[0].ID) == "" {
		return "", &probeError{kind: probeErrResponse, msg: "取不到 /v1/models 的模型 id"}
	}
	return out.Data[0].ID, nil
}

// postProbe 发一次推理探测，返回响应体和首 token 延迟（毫秒）。
//
// 请求体是 stream=false，vLLM 在生成完成前不会回响应头，所以「首字节到达」
// 就是首 token 到达的近似时刻；max_tokens=1 时这个近似只差一个 token 的解码时间。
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
	path := readinessPath(spec)
	payload, err := buildProbeBody(path, modelID, text)
	if err != nil {
		return nil, 0, &probeError{kind: probeErrResponse, msg: "构造探测请求体失败", err: err}
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, base+path, bytes.NewReader(payload))
	if err != nil {
		return nil, 0, &probeError{kind: probeErrResponse, msg: "构造探测请求失败", err: err}
	}
	req.Header.Set("Content-Type", "application/json")

	start := p.now()
	resp, err := client.Do(req)
	if err != nil {
		return nil, 0, classifyProbeError(ctx, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, 0, &probeError{kind: probeErrStatus, msg: fmt.Sprintf("返回 HTTP %d", resp.StatusCode)}
	}

	return p.readBody(ctx, resp.Body, start)
}

// readBody 读响应体，并在读到第一个字节时记下 TTFT。
func (p *Prober1) readBody(ctx context.Context, body io.Reader, start time.Time) ([]byte, int64, *probeError) {
	limited := io.LimitReader(body, maxProbeResponseBytes)
	buf := make([]byte, 0, 4096)
	chunk := make([]byte, 4096)
	first := true
	var ttft int64
	for {
		n, err := limited.Read(chunk)
		if n > 0 {
			if first {
				ttft = p.now().Sub(start).Milliseconds()
				first = false
			}
			buf = append(buf, chunk[:n]...)
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, 0, classifyProbeError(ctx, err)
		}
	}
	return buf, ttft, nil
}

// classifyProbeError 把 HTTP 层的错误分到降级计数认得的三类里（详细设计 5.2）：
//   - 连接建立失败 / 被拒 / DNS / TLS，以及连接中途断掉 -> 传输层失败，进降级计数；
//   - 响应超时 -> 只加失败计数；
//   - 父上下文取消 -> 什么都不算。
func classifyProbeError(ctx context.Context, err error) *probeError {
	if ctx.Err() != nil {
		return &probeError{kind: probeErrCanceled, msg: "上下文已取消", err: err}
	}

	// dial 阶段的错误都算连接建立失败，包括 dial timeout：那不是「响应慢」，
	// 是根本没连上。详细设计 5.2 把连接建立失败归到传输层。
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return &probeError{kind: probeErrTransport, msg: "连接建立失败", err: err}
	}

	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return &probeError{kind: probeErrTimeout, msg: "响应超时", err: err}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &probeError{kind: probeErrTimeout, msg: "响应超时", err: err}
	}

	// 其余能走到这里的错误都发生在连接层（对端断开、TLS 握手失败等）。
	return &probeError{kind: probeErrTransport, msg: "连接中断", err: err}
}

// probeResponse 是 OpenAI 兼容响应里探测关心的字段。
type probeResponse struct {
	Choices []struct {
		Text    string `json:"text"`
		Message struct {
			Content          string `json:"content"`
			ReasoningContent string `json:"reasoning_content"`
		} `json:"message"`
	} `json:"choices"`
	Usage struct {
		CompletionTokens int64 `json:"completion_tokens"`
	} `json:"usage"`
}

// responseHasToken 判「200 且有 token」（详细设计 5.2）。
// chat 看 message.content，completions 看 text；两者都空时再看 usage.completion_tokens，
// 免得只把 token 数记在 usage 里的实现被误判成空响应。
func responseHasToken(path string, body []byte) bool {
	var resp probeResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return false
	}
	if len(resp.Choices) == 0 {
		return false
	}
	choice := resp.Choices[0]
	if path == v1alpha1.ReadinessPathCompletions {
		if strings.TrimSpace(choice.Text) != "" {
			return true
		}
	} else if strings.TrimSpace(choice.Message.Content) != "" || strings.TrimSpace(choice.Message.ReasoningContent) != "" {
		return true
	}
	return resp.Usage.CompletionTokens > 0
}
