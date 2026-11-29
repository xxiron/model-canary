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

import (
	"context"

	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)

// 本文件是控制器的日志入口。
//
// 详细设计 12.5 要求每条日志带 rollout / phase / revision / pod 四个 kv，
// 按 rollout 能串起一次发布的全部日志。pod 只有跟具体 Pod 相关的日志才带，
// 所以这里统一注入前三个，第四个由调用方作为额外 kv 传入。
//
// 为什么要专门做这一层：之前整条发布链路一条日志都没有（`_ = log` 把 logger 丢了），
// 5000 行阶段代码排查只能靠猜 + 事后读 status，而 Event 又被 5 分钟去重压掉。
//
// 级别约定：
//   - logError：副作用失败、需要人看的情况
//   - logInfo：阶段迁移、容量结论、建删 Pod 这类低频事件
//   - logDebug：每轮都会发生的细节，默认不输出

// logError 记录一个失败。err 为 nil 时退化成 logInfo。
func (r *Reconciler) logError(
	ctx context.Context,
	cr *v1alpha1.ModelRollout,
	err error,
	msg string,
	kv ...any,
) {
	if err == nil {
		r.logInfo(ctx, cr, msg, kv...)
		return
	}
	logf.FromContext(ctx).WithValues(r.logKVs(cr)...).Error(err, msg, kv...)
}

// logInfo 记录一个低频但不常发生的事件（阶段迁移、容量结论、建删 Pod）。
func (r *Reconciler) logInfo(
	ctx context.Context,
	cr *v1alpha1.ModelRollout,
	msg string,
	kv ...any,
) {
	logf.FromContext(ctx).WithValues(r.logKVs(cr)...).Info(msg, kv...)
}

// logDebug 记录每轮都会发生的细节。默认不输出，排查时调高 verbosity。
func (r *Reconciler) logDebug(
	ctx context.Context,
	cr *v1alpha1.ModelRollout,
	msg string,
	kv ...any,
) {
	logf.FromContext(ctx).WithValues(r.logKVs(cr)...).V(1).Info(msg, kv...)
}

// logKVs 返回 12.5 规定的固定 kv。
func (r *Reconciler) logKVs(cr *v1alpha1.ModelRollout) []any {
	return []any{
		"rollout", cr.Name,
		"phase", string(cr.Status.Phase),
		"revision", shortDigest(cr.Status.ActiveRevision),
	}
}
