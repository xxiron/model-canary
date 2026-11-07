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

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/sjx/model-rollout/api/v1alpha1"
)

// StatusStore 是 status 的唯一写入口（详细设计 6.1、6.3）。
//
// 三条硬规则：
//  1. 所有字段通过 Patch 按字段级更新，**不做整对象覆盖**。整对象覆盖会把同一轮并行算出的
//     采样进度和计数器清掉。
//  2. 写之前先读当前对象拿 resourceVersion，冲突一律以 409 重读重算，不靠比较时间戳仲裁。
//  3. AppendHistory 超过 5 条丢最早（详细设计 12.7）。
//
// 另外读的时候要兜住空值（详细设计 3.3 末段）：phaseStartedAt 为空取 lastReconcileAt，
// observedSpecHash 为空视为首次处理、跳过冲突判定，analysisState 为空按 0 算，
// stableTemplate 为空时禁止走重建分支，stableRelease 为空时按 stableRevision 重算。
// 这类兜底逻辑集中放在 Reconciler 的入口，不散在各阶段。
type StatusStore struct {
	Client client.Client
}

// Get 读当前对象。
func (s *StatusStore) Get(ctx context.Context, key types.NamespacedName) (*v1alpha1.ModelRollout, error) {
	return nil, ErrNotImplemented
}

// Patch 按字段级 patch 写 status。patch 由调用方构造（json merge 或 server-side apply），
// 这里只负责带 resourceVersion 和 409 处理。
//
// TODO(coding): 实现 Get + Patch 的乐观重试。
func (s *StatusStore) Patch(_ context.Context, _ types.NamespacedName, _ map[string]any) error {
	return ErrNotImplemented
}

// AppendHistory 往 revisionHistory 追加一条，超过 5 条丢最早。
// 注意 Promoted 记的是**本次发布那个版本**的指纹，不是当时 spec 的指纹（详细设计 4.1 末段）。
//
// TODO(coding): 实现追加与裁剪。
func (s *StatusStore) AppendHistory(_ context.Context, _ types.NamespacedName, _ v1alpha1.RevisionRecord) error {
	return ErrNotImplemented
}
