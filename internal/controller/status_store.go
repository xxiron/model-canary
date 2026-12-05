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
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/xxiron/model-rollout/api/v1alpha1"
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

	// Reader 用于 409 冲突后的重读，必须是**直读 apiserver** 的 client
	// （NewReconciler 注入 mgr.GetAPIReader()），不能是带 informer 缓存的 Client。
	//
	// 原因：Client 的 Get 走 informer cache，409 之后立刻重读很可能拿到同一份
	// 陈旧对象（同一 resourceVersion），5 次尝试全部以相同冲突失败，
	// 本轮所有 status 更新丢失。而 StatusStore 是唯一写入口，它失败等于整轮白跑。
	//
	// 为 nil 时退化用 Client（单测里 fake client 没有缓存，行为等价）。
	Reader client.Reader

	// OnWrite 是 status 写的旁路观察点（9.1 的 status_write_total）。
	//
	// 做成可空回调而不是让 StatusStore 直接依赖 Reconciler：它是唯一写入口，
	// 反过来知道 Reconciler 的指标实现会变成循环依赖，单测里也要凭空造一个 Reconciler。
	// 回调必须不返回错误、不修改任何状态——指标是旁路，写失败不该影响 status 本身。
	OnWrite func(action string, err error)
}

// reader 返回重读用的 client。
func (s *StatusStore) reader() client.Reader {
	if s.Reader != nil {
		return s.Reader
	}
	return s.Client
}

// Get 读当前对象。NotFound 原样返回，调用方用 client.IgnoreNotFound 处理。
func (s *StatusStore) Get(ctx context.Context, key types.NamespacedName) (*v1alpha1.ModelRollout, error) {
	cr := &v1alpha1.ModelRollout{}
	if err := s.Client.Get(ctx, key, cr); err != nil {
		return nil, err
	}
	return cr, nil
}

// notifyWrite 调一次 OnWrite；没装回调时什么也不做。
func (s *StatusStore) notifyWrite(action string, err error) {
	if s.OnWrite != nil {
		s.OnWrite(action, err)
	}
}

// Patch 按字段级 patch 写 status。
//
// 用 client.MergeFrom 生成 patch 而不是整对象 Update：merge patch 只带被改的字段，
// 同一轮里另外算出来的采样进度和计数器不会被覆盖掉（详细设计 6.3）。
//
// mutate 是对 status 的修改函数，在本函数内部对刚读到的对象生效，
// 这样每次 409 重试都能基于最新的 resourceVersion 和最新的 status 重算，
// 而不是把一个基于旧 status 算出的 patch 硬推上去。
func (s *StatusStore) Patch(ctx context.Context, key types.NamespacedName, mutate func(*v1alpha1.ModelRolloutStatus)) error {
	return s.patch(ctx, key, "patch", mutate)
}

// patch 是 Patch 与 AppendHistory 共用的实现，action 只用于指标区分（patch / history）。
//
// 用命名返回值 + defer 统一打点：函数里有多条 return 路径（409 重试、读失败、写失败），
// 逐条加打点会漏掉新增的分支，defer 只写一次。
func (s *StatusStore) patch(
	ctx context.Context,
	key types.NamespacedName,
	action string,
	mutate func(*v1alpha1.ModelRolloutStatus),
) (err error) {
	defer func() { s.notifyWrite(action, err) }()

	const maxAttempts = 5

	var lastErr error
	for attempt := range maxAttempts {
		if attempt > 0 {
			// 冲突后要退避再重读：立刻重读几乎必然撞上同一份状态，
			// 连续 5 次空转既浪费 apiserver 又把本轮状态更新丢光。
			select {
			case <-ctx.Done():
				return fmt.Errorf("StatusStore.Patch: %w", ctx.Err())
			case <-time.After(conflictBackoff(attempt)):
			}
		}

		cr := &v1alpha1.ModelRollout{}
		if err := s.reader().Get(ctx, key, cr); err != nil {
			return fmt.Errorf("StatusStore.Patch: get: %w", err)
		}

		base := cr.DeepCopy()
		mutate(&cr.Status)

		if err := s.Client.Status().Patch(ctx, cr, client.MergeFrom(base)); err != nil {
			if errors.IsConflict(err) {
				// 409：以最新对象重读重算，不靠比较时间戳仲裁（详细设计 6.3）。
				lastErr = err
				continue
			}
			return fmt.Errorf("StatusStore.Patch: patch status: %w", err)
		}
		return nil
	}
	return fmt.Errorf("StatusStore.Patch: conflict after %d attempts: %w", maxAttempts, lastErr)
}

// conflictBackoff 是 409 重试之间的退避：10ms 起，每次翻倍，封顶 100ms。
func conflictBackoff(attempt int) time.Duration {
	d := 10 * time.Millisecond << uint(attempt-1)
	if d > 100*time.Millisecond || d <= 0 {
		d = 100 * time.Millisecond
	}
	return d
}

// AppendHistory 往 revisionHistory 追加一条，超过 5 条丢最早（详细设计 12.7）。
//
// 注意 Promoted 记的是**本次发布那个版本**的指纹，不是当时 spec 的指纹（详细设计 4.1 末段）：
// 发布后期用户可以再提交一次 spec，被 reject 挡在门外；记当前 spec 会让新意图被静默吞掉。
// 这一点由调用方保证，这里只负责追加和裁剪。
//
// **幂等**：同一个 (rolloutID, phase, revision) 已经写过就跳过。
// 调用方的顺序是「先 append history，再 patch active*/phase」，其中任何一步失败后重入
// 都会再 append 一条；历史上限只有 5 条，一次发布重复 2~3 次就能把真正的历史挤掉，
// 「这个版本到底发了几次」完全不可信。
//
// now 由调用方从注入的 Clock 传入，不用 metav1.Now()：envtest 快进假时钟时，
// FinishedAt 必须和 StartedAt 落在同一条时间轴上。
func (s *StatusStore) AppendHistory(
	ctx context.Context,
	key types.NamespacedName,
	record v1alpha1.RevisionRecord,
	now time.Time,
) error {
	return s.patch(ctx, key, "history", func(st *v1alpha1.ModelRolloutStatus) {
		if historyHasRecord(st.RevisionHistory, record) {
			return
		}
		if record.FinishedAt == nil {
			mt := metav1.NewTime(now)
			record.FinishedAt = &mt
		}
		st.RevisionHistory = append(st.RevisionHistory, record)
		if over := len(st.RevisionHistory) - v1alpha1.MaxRevisionHistory; over > 0 {
			st.RevisionHistory = st.RevisionHistory[over:]
		}
	})
}

// historyHasRecord 判断同一个版本、同一个阶段、同一种结果是否已有记录。
//
// 只比这三项，不比 StartedAt/FinishedAt：重入时的时间戳必然不同，比时间就没法去重了。
// 三项组合在一次发布里唯一（同一版本不可能在同一阶段产生两条不同结果的记录），
// 所以这个键足够区分「重复写入」和「真的又发了一次」——后者会带新的 revision 或新阶段。
func historyHasRecord(history []v1alpha1.RevisionRecord, r v1alpha1.RevisionRecord) bool {
	for i := range history {
		h := history[i]
		if h.Revision == r.Revision && h.Phase == r.Phase && h.Result == r.Result {
			return true
		}
	}
	return false
}
