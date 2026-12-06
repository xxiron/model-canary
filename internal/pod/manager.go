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
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/xxiron/model-canary/api/v1alpha1"
	"github.com/xxiron/model-canary/internal/auth"
	"github.com/xxiron/model-canary/internal/capacity"
)

// 本包的几个前置条件错误。都是配置/入参问题，重试不会变好，调用方按 ApiError 或 Failed 处理。
var (
	// ErrRolloutNameMissing 表示算不出 Pod 名前缀：Manager.Name 为空，模板和 Pod 上也没有 name 标签。
	ErrRolloutNameMissing = errors.New("pod: 无法确定 CR 名，Pod 名前缀缺失（详细设计 2.4）")
	// ErrNilPod 表示传入的 Pod 为 nil。
	ErrNilPod = errors.New("pod: 传入的 Pod 为 nil")
	// ErrNoWarmupPrompts 表示 warmupPrompts 为空但 warmupCount 大于 0（详细设计 8.3 要求拒绝这种组合）。
	ErrNoWarmupPrompts = errors.New("pod: warmupPrompts 为空但 warmupCount 大于 0（详细设计 8.3）")
)

const (
	// maxWarmupFailStreak 是同一位置连续多少条预热失败就判这个位置失败（详细设计 12.2）。
	maxWarmupFailStreak = 3
	// warmupFirstWaveTimeout 是首波预热的单条超时；首波带冷启动，比之后每波长（详细设计 4.2、5.2）。
	warmupFirstWaveTimeout = 10 * time.Second
	// warmupWaveTimeout 是首波之后每波预热的单条超时（详细设计 5.2）。
	warmupWaveTimeout = 3 * time.Second
	// maxPodPatchAttempts 是 resourceVersion 乐观锁冲突时的总尝试次数。
	maxPodPatchAttempts = 5
	// podGonePollInterval 是 Rebuild 等旧 Pod 消失的轮询间隔。
	podGonePollInterval = 100 * time.Millisecond
	// podGoneTimeout 是 Rebuild 等旧 Pod 消失的上限。超时返回错误，下一轮再试。
	podGoneTimeout = 30 * time.Second
)

// Manager 是 PodManager，详细设计 6.1 的类图。
type Manager struct {
	// Client 是写入入口；controller-runtime 的 client。
	Client client.Client
	// Namespace 是 CR 所在的 namespace，Pod 和 Service 都建在这里。
	// 生产路径由 Reconciler 从 CR 的 metadata.namespace 填进来。
	Namespace string
	// Name 是 CR 名，也是 Pod 名的前缀（详细设计 2.4：{CR 名}-{release}-{序号}）。
	// EnsureReplicas / Rebuild 要用它拼名字，PatchPodLabels 要用它修 name 标签。
	Name string
	// MemoryBytes 是单副本显存声明值，建 Pod 时写进 model-canary/memory-bytes 注解（2.3）。
	// ModelRevision 里没有这个字段，所以按 Manager 的配置传。
	MemoryBytes int64
	// Now 是可替换的时钟，测试用；nil 时取 time.Now。
	Now func() time.Time
	// HTTPClient 是预热用的客户端；nil 时用 http.DefaultClient。
	HTTPClient *http.Client
	// WarmupPath 是预热请求路径；空时取 2.2 的默认值 /v1/chat/completions。
	WarmupPath string
	// WarmupModel 是请求体的 model 字段；空时用 "model"。
	// 正式路径应由调用方用 GET /v1/models 的返回填进来（5.2 的 <id>）。
	WarmupModel string
	// ServicePort 是 CR 的 spec.servicePort：预热直连 PodIP 的这个端口（详细设计 2.2、8.3）。
	// Pod 上没有这个信息，只能由 Reconciler 每轮从 CR 填进来；0 表示还没填，
	// 此时退回「模板里唯一声明的端口」，再没有就用 DefaultServicePort（见 api.ServicePortOf）。
	//
	// 不能取「容器第一个声明的端口」：Pod 里可能还有 metrics/管理端口的 sidecar，
	// 那样预热会打到错误的端口上（CR 第 2 轮 #9）。
	ServicePort int32
	// AuthSecretRef 是 CR 的 spec.runtime.authSecretRef，空表示目标服务不校验鉴权。
	AuthSecretRef string
	// Tokens 解析 AuthSecretRef 指向的 Bearer token；nil 表示不做鉴权。
	Tokens auth.TokenSource
	// Owner 是这些 Pod 的属主（CR）。建 Pod 时写成 ownerReference，删 CR 才能级联回收。
	// 为空时不写 owner（单测里不关心级联）。
	Owner *v1alpha1.ModelCanary
}

// now 返回当前时刻，测试可以替换 Manager.Now。
func (m *Manager) now() time.Time {
	if m.Now != nil {
		return m.Now()
	}
	return time.Now()
}

// EnsureReplicas 把目标 release 的副本数补到 n 个，按 placements 写 nodeAffinity。
// 已经存在的位置跳过（建前先 Get）；template 由调用方给，回滚和扩容必须传 stableTemplate。
//
// 实现要点（详细设计 4.2 / 4.3 / 4.8 / 4.9）：
//   - 先按 release 列出已有副本，删除中的不算占用数；
//   - placements 是容量计算给出的逐副本分配（5.1）；序号与已有副本重叠时（5.1 的
//     assignments 从 0 编号）只把分配挪到空序号，不重建已有位置；
//   - 建之前一律按名字 Get：apiserver 里对象还在、只是状态 Unknown 时不能再建一个；
//   - n 是目标 release 的总副本数，不是本次要建的数量；
//   - placements 不足以补满 n 时停手，剩下的由调用方下一轮按新的容量结论补，不能绕过预检硬建。
func (m *Manager) EnsureReplicas(ctx context.Context, rev v1alpha1.ModelRevision, template corev1.PodTemplateSpec, n int32, placements []Placement) error {
	if n <= 0 {
		return nil
	}
	crName, err := m.rolloutName(&template)
	if err != nil {
		return err
	}

	var existing corev1.PodList
	if err := m.Client.List(ctx, &existing,
		client.InNamespace(m.Namespace),
		client.MatchingLabels{
			v1alpha1.LabelName:    crName,
			v1alpha1.LabelRelease: rev.Release,
		}); err != nil {
		return fmt.Errorf("pod: 列 release %s 的已有副本: %w", rev.Release, err)
	}
	occupied := make(map[int32]struct{}, len(existing.Items))
	// 按 release 列出来的都算已有副本，即使名字被改坏、SlotOf 解不出序号：
	// 少算一个会多建一个，多占一份显存。解不出的位置交给 4.1 的标签修复。
	existingCount := 0
	for i := range existing.Items {
		p := &existing.Items[i]
		if p.DeletionTimestamp != nil {
			continue
		}
		existingCount++
		slot, ok := SlotOf(p)
		if !ok {
			continue
		}
		occupied[slot.Index] = struct{}{}
	}

	need := int(n) - existingCount
	if need <= 0 {
		return nil
	}

	satisfied := 0
	// 序号已被占用的 placement 先攒着：它代表的待创建副本还没建，只是序号与已有副本重叠
	// （5.1 的 assignments 从 0 编号）。位置本身不重建，但要换个空序号把副本补上。
	deferred := make([]Placement, 0, len(placements))
	for _, placement := range placements {
		if satisfied >= need {
			break
		}
		slot := placement.Slot
		if slot.Release == "" {
			slot.Release = rev.Release
		}
		if slot.Release != rev.Release {
			// placement 不是给目标 release 的，跳过：混着建会把 Pod 建进别人的 selector。
			continue
		}
		if _, ok := occupied[slot.Index]; ok {
			deferred = append(deferred, placement)
			continue
		}
		if err := m.createPodIfAbsent(ctx, crName, rev, template, slot, placement.Node); err != nil {
			return err
		}
		// 名字被占住（含 Get 命中的同位置对象）也算这个位置已经有了。
		occupied[slot.Index] = struct{}{}
		satisfied++
	}
	// 第二遍：把攒下的节点分配挪到空序号上，继续补到 n。
	for _, placement := range deferred {
		if satisfied >= need {
			break
		}
		idx, ok := nextFreeIndex(occupied)
		if !ok {
			break
		}
		slot := v1alpha1.Slot{Release: rev.Release, Index: idx}
		if err := m.createPodIfAbsent(ctx, crName, rev, template, slot, placement.Node); err != nil {
			return err
		}
		occupied[slot.Index] = struct{}{}
		satisfied++
	}
	return nil
}

// DeleteByOrder 按详细设计 6.2 的三桶排序删 Pod，删到够数就停，返回删掉的位置。
// targets 是调用方给的候选集，先按它过滤，不先过滤会误删 selector 刚指过去的新版本。
//
// 三桶（6.2）：
//  1. release 既不等于 stableRelease 也不等于 selectorRelease 的；
//  2. 其余里 readinessGate 的 ProbePassed 不为 True 的（按 5.2 的探测结论）；
//  3. 剩下的健康副本。
//
// 桶内按创建时间倒序，时间相同按序号倒序。删除顺序是桶序，删到 n 个就停，不跨桶多删。
func (m *Manager) DeleteByOrder(ctx context.Context, targets []corev1.Pod, stableRelease string, selectorRelease string, n int32) ([]v1alpha1.Slot, error) {
	if n <= 0 {
		return nil, nil
	}

	candidates := make([]deleteCandidate, 0, len(targets))
	terminating := 0
	for i := range targets {
		p := &targets[i]
		slot, ok := SlotOf(p)
		if !ok {
			// 标签或命名被改坏的 Pod 不在这里删：SlotOf 解不出位置就回报不了删了哪个位置，
			// 交给 4.1 的标签一致性修复处理。
			continue
		}
		if p.DeletionTimestamp != nil {
			// 已经在删除中的算一个名额，不能再多删一个健康副本（4.8：删除要等 Pod 真正终止）。
			terminating++
			continue
		}
		candidates = append(candidates, deleteCandidate{
			pod:    p,
			slot:   slot,
			bucket: deleteBucketOf(p, stableRelease, selectorRelease),
		})
	}

	remaining := int(n) - terminating
	if remaining <= 0 {
		return nil, nil
	}
	sortDeleteCandidates(candidates)

	deleted := make([]v1alpha1.Slot, 0, remaining)
	for _, candidate := range candidates {
		if len(deleted) >= remaining {
			break
		}
		if err := m.Client.Delete(ctx, candidate.pod); err != nil {
			if apierrors.IsNotFound(err) {
				// 已经被别人删掉了，位置同样腾出来了，算够数。
				deleted = append(deleted, candidate.slot)
				continue
			}
			return deleted, fmt.Errorf("pod: 删除 %s: %w", candidate.pod.Name, err)
		}
		deleted = append(deleted, candidate.slot)
	}
	return deleted, nil
}

// Rebuild 删掉一个位置上的 Pod 再用 template 重建，计数不在这里加（Reconciler 管 rebuildAttempts）。
//
// 重建用于卡在未就绪的位置（详细设计 4.5、4.7）：先零宽限期删除并等对象真正消失，
// 再按 template 建一个同名字的新 Pod。template 必须是 status.stableTemplate，不是 spec.template。
func (m *Manager) Rebuild(ctx context.Context, template corev1.PodTemplateSpec, rev v1alpha1.ModelRevision, slot v1alpha1.Slot) error {
	crName, err := m.rolloutName(&template)
	if err != nil {
		return err
	}
	release := slot.Release
	if release == "" {
		release = rev.Release
	}
	slot = v1alpha1.Slot{Release: release, Index: slot.Index}
	key := client.ObjectKey{Namespace: m.Namespace, Name: PodName(crName, release, slot.Index)}

	var existing corev1.Pod
	switch err := m.Client.Get(ctx, key, &existing); {
	case err == nil:
		// 零宽限期：卡住的位置要尽快换掉，宽限期 120 秒会把重建拖成两分钟。
		if delErr := m.Client.Delete(ctx, &existing, client.GracePeriodSeconds(0)); delErr != nil && !apierrors.IsNotFound(delErr) {
			return fmt.Errorf("pod: 重建前删除 %s: %w", key.Name, delErr)
		}
		if err := m.waitPodGone(ctx, key); err != nil {
			return err
		}
	case !apierrors.IsNotFound(err):
		return fmt.Errorf("pod: 重建前 Get %s: %w", key.Name, err)
	}

	newPod := m.buildPod(crName, rev, template, slot, "")
	if err := m.Client.Create(ctx, newPod); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return nil
		}
		return fmt.Errorf("pod: 重建 %s: %w", key.Name, err)
	}
	return nil
}

// waitPodGone 轮询等一个 Pod 从 apiserver 消失。不等就直接建，terminating 的旧 Pod 还占着显存。
func (m *Manager) waitPodGone(ctx context.Context, key client.ObjectKey) error {
	err := wait.PollUntilContextTimeout(ctx, podGonePollInterval, podGoneTimeout, true, func(ctx context.Context) (bool, error) {
		var p corev1.Pod
		switch err := m.Client.Get(ctx, key, &p); {
		case apierrors.IsNotFound(err):
			return true, nil
		case err != nil:
			return false, err
		default:
			return false, nil
		}
	})
	if err != nil {
		return fmt.Errorf("pod: 等 %s 消失: %w", key.Name, err)
	}
	return nil
}

// PatchPodLabels 把 name / revision / release 三个标签修回期望值，不动别的标签。
//
// 只改这三个：用户标签、注解和容器规格都原样保留（详细设计 2.3、6.1）。
// 带 resourceVersion 做乐观重试：冲突就重读重算，不靠比较时间戳仲裁（6.3）。
func (m *Manager) PatchPodLabels(ctx context.Context, pod *corev1.Pod, want v1alpha1.ModelRevision) error {
	if pod == nil {
		return ErrNilPod
	}
	crName, err := m.rolloutNameForPod(pod)
	if err != nil {
		return err
	}
	wantLabels := map[string]string{
		v1alpha1.LabelName:     crName,
		v1alpha1.LabelRevision: want.ShortHash,
		v1alpha1.LabelRelease:  want.Release,
	}
	if labelsEqual(pod.Labels, wantLabels) {
		return nil
	}

	key := client.ObjectKey{Namespace: namespaceOf(pod, m.Namespace), Name: pod.Name}
	cur := pod
	for range maxPodPatchAttempts {
		target := cur.DeepCopy()
		if target.Labels == nil {
			target.Labels = make(map[string]string, len(wantLabels))
		}
		maps.Copy(target.Labels, wantLabels)
		if err := m.Client.Patch(ctx, target, mergePatchFor(cur)); err != nil {
			if !apierrors.IsConflict(err) {
				return fmt.Errorf("pod: patch 标签 %s: %w", key.Name, err)
			}
			latest := &corev1.Pod{}
			if getErr := m.Client.Get(ctx, key, latest); getErr != nil {
				return fmt.Errorf("pod: 冲突后重读 %s: %w", key.Name, getErr)
			}
			if labelsEqual(latest.Labels, wantLabels) {
				*pod = *latest
				return nil
			}
			cur = latest
			continue
		}
		*pod = *target
		return nil
	}
	return fmt.Errorf("pod: patch 标签 %s: resourceVersion 冲突重试 %d 次仍失败", key.Name, maxPodPatchAttempts)
}

// PatchPodCondition 只写 readinessGate 的 model-canary/ProbePassed 这一条 condition，
// 不改 kubelet 或别人维护的 condition。写之前先读一次现状。
//
// 结论（status + reason）没变时不写，尤其不刷新 LastTransitionTime：那会让它的含义从
// 「上次状态迁移」变成「上次探测」（详细设计 5.2、12.4）。
func (m *Manager) PatchPodCondition(ctx context.Context, pod *corev1.Pod, status corev1.ConditionStatus, reason string) error {
	if pod == nil {
		return ErrNilPod
	}
	key := client.ObjectKey{Namespace: namespaceOf(pod, m.Namespace), Name: pod.Name}
	condType := corev1.PodConditionType(v1alpha1.ProbePassedCondition)

	for range maxPodPatchAttempts {
		// 5.2：写 gate 前先读现状，基于最新对象做 merge，只动自己这一条。
		latest := &corev1.Pod{}
		if err := m.Client.Get(ctx, key, latest); err != nil {
			return fmt.Errorf("pod: 写 gate 前读 %s: %w", key.Name, err)
		}
		if pod.UID != "" && latest.UID != pod.UID {
			// 位置上的 Pod 已经被换掉了（重建/驱逐）：这一轮结论属于旧 Pod，
			// 写到新对象上会把一个还没探测过的新 Pod 误判成可服务（5.2、12.2）。
			return nil
		}

		idx := -1
		for i := range latest.Status.Conditions {
			if latest.Status.Conditions[i].Type == condType {
				idx = i
				break
			}
		}
		if idx >= 0 {
			cur := latest.Status.Conditions[idx]
			if cur.Status == status && cur.Reason == reason {
				// 结论没变：不写。kubelet 补的 False 与上一轮写过的 True 都不该被无意义地重写。
				*pod = *latest
				return nil
			}
		}

		base := latest.DeepCopy()
		now := metav1.NewTime(m.now())
		if idx >= 0 {
			// 只有状态迁移才更新 LastTransitionTime；仅 reason 变化保留原时间。
			if latest.Status.Conditions[idx].Status != status {
				latest.Status.Conditions[idx].LastTransitionTime = now
			}
			latest.Status.Conditions[idx].Status = status
			latest.Status.Conditions[idx].Reason = reason
			latest.Status.Conditions[idx].LastProbeTime = now
		} else {
			latest.Status.Conditions = append(latest.Status.Conditions, corev1.PodCondition{
				Type:               condType,
				Status:             status,
				Reason:             reason,
				LastProbeTime:      now,
				LastTransitionTime: now,
			})
		}

		if err := m.Client.Status().Patch(ctx, latest, mergePatchFor(base)); err != nil {
			if apierrors.IsConflict(err) {
				continue
			}
			return fmt.Errorf("pod: patch gate %s: %w", key.Name, err)
		}
		*pod = *latest
		return nil
	}
	return fmt.Errorf("pod: patch gate %s: resourceVersion 冲突重试 %d 次仍失败", key.Name, maxPodPatchAttempts)
}

// Warm 给一批 Pod 发一波预热请求，按位置返回最新的 WarmupState（已发条数、连续失败数）。
// 一轮只发一波，剩余部分由 Reconciler 用 RequeueAfter 续跑（详细设计 5.2）。
//
// 并发：Pod 之间 4 个、Pod 内部 4 条（5.2）。判据：同一位置连续 3 条失败才算这个位置失败；
// Pod UID 变化时 sent 和 failStreak 一起清零（12.2）。请求失败不是函数错误，只是计数。
func (m *Manager) Warm(ctx context.Context, pods []*corev1.Pod, prompts []string, count int32, state map[string]v1alpha1.WarmupState) (map[string]v1alpha1.WarmupState, error) {
	if count > 0 && len(prompts) == 0 {
		return nil, ErrNoWarmupPrompts
	}

	// 返回新 map：Reconciler 要拿旧值做合并，这里不改写入参（12.2）。
	out := make(map[string]v1alpha1.WarmupState, len(state))
	maps.Copy(out, state)
	if count <= 0 || len(pods) == 0 {
		return out, nil
	}

	// 鉴权 token 一轮取一次：同一批 Pod 属于同一个 CR，共用同一个 token。
	// 取失败直接返回错误：预热带着空 token 去打只会全程 401，
	// 最后表现成「预热失败」而不是「Secret 读不到」。
	token, err := m.tokenFor(ctx, pods)
	if err != nil {
		return nil, err
	}

	results := make([]warmResult, len(pods))
	sem := make(chan struct{}, v1alpha1.MaxProbeConcurrency)
	var wg sync.WaitGroup
	for i, p := range pods {
		if p == nil {
			continue
		}
		wg.Add(1)
		go func(i int, p *corev1.Pod) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			defer func() { <-sem }()
			results[i] = m.warmPod(ctx, p, prompts, count, state, token)
		}(i, p)
	}
	wg.Wait()

	for _, r := range results {
		if r.key == "" {
			continue
		}
		out[r.key] = r.state
	}
	return out, nil
}

// tokenFor 取本轮预热要用的 Bearer token；没配鉴权时返回空串。
func (m *Manager) tokenFor(ctx context.Context, pods []*corev1.Pod) (string, error) {
	name := strings.TrimSpace(m.AuthSecretRef)
	if name == "" || m.Tokens == nil {
		return "", nil
	}
	namespace := m.Namespace
	if namespace == "" {
		for _, p := range pods {
			if p != nil && p.Namespace != "" {
				namespace = p.Namespace
				break
			}
		}
	}
	return m.Tokens.Token(ctx, namespace, name)
}

// Placement 是 capacity.Placement 在本包的别名，避免调用方在两个包之间来回转换。
// 逐副本的节点分配由容量计算给出（详细设计 5.1、6.1）。
type Placement = capacity.Placement
