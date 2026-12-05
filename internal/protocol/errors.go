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

import (
	"context"
	"errors"
	"fmt"
	"net"
)

// ErrorKind 区分失败的来源。只有传输层失败才进降级计数（详细设计 5.2）。
type ErrorKind int

const (
	// ErrTransport：连接建立失败、连接被拒、DNS/TLS 错误，或连接中途断掉。
	ErrTransport ErrorKind = iota
	// ErrTimeout：响应超时，只加失败计数。
	ErrTimeout
	// ErrStatus：非 200 响应（含 5xx），只加失败计数。
	ErrStatus
	// ErrResponse：200 但没有 token、解析失败、TTFT 不达标，只加失败计数。
	ErrResponse
	// ErrCanceled：父上下文取消，不是被测目标的错，任何计数都不动。
	ErrCanceled
)

// Error 是一次协议交互失败的分类结果。Kind 决定要不要动降级计数，Msg 写 Event 用。
type Error struct {
	Kind ErrorKind
	Msg  string
	Err  error
}

func (e *Error) Error() string {
	switch {
	case e.Msg == "" && e.Err == nil:
		return "交互失败"
	case e.Err == nil:
		return e.Msg
	case e.Msg == "":
		return e.Err.Error()
	default:
		return fmt.Sprintf("%s：%v", e.Msg, e.Err)
	}
}

func (e *Error) Unwrap() error { return e.Err }

// WithPrefix 给失败原因加个阶段前缀（探测一、探测二、取模型 id），
// 免得 Event 里只看到「响应超时」不知道是哪一步。
func WithPrefix(e *Error, prefix string) *Error {
	wrapped := *e
	wrapped.Msg = prefix + e.Msg
	return &wrapped
}

// Classify 把 HTTP 层的错误分到降级计数认得的三类里（详细设计 5.2）：
//   - 连接建立失败 / 被拒 / DNS / TLS，以及连接中途断掉 -> 传输层失败，进降级计数；
//   - 响应超时 -> 只加失败计数；
//   - 父上下文取消 -> 什么都不算。
func Classify(ctx context.Context, err error) *Error {
	if ctx.Err() != nil {
		return &Error{Kind: ErrCanceled, Msg: "上下文已取消", Err: err}
	}

	// dial 阶段的错误都算连接建立失败，包括 dial timeout：那不是「响应慢」，
	// 是根本没连上。详细设计 5.2 把连接建立失败归到传输层。
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return &Error{Kind: ErrTransport, Msg: "连接建立失败", Err: err}
	}

	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return &Error{Kind: ErrTimeout, Msg: "响应超时", Err: err}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &Error{Kind: ErrTimeout, Msg: "响应超时", Err: err}
	}

	// 其余能走到这里的错误都发生在连接层（对端断开、TLS 握手失败等）。
	return &Error{Kind: ErrTransport, Msg: "连接中断", Err: err}
}
