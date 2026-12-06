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
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/xxiron/model-canary/api/v1alpha1"
	"github.com/xxiron/model-canary/internal/auth"
)

// 判定阈值都是设计文档写死的数，不做成配置（详细设计 5.2、8.2）：
//   - 连续 3 次探测失败判未就绪；
//   - 连续 10 次传输层失败且 everSucceeded 才降级；
//   - 降级后连续 3 次成功才恢复。
const (
	failStreakThreshold    int32 = 3
	degradeStreakThreshold int32 = 10
	recoverStreakThreshold int32 = 3
)

// minProbeTimeout 是单次探测超时的下限（详细设计 5.2：max(4 秒, 2×TTFT 阈值)）。
const minProbeTimeout = 4 * time.Second

// Prober 是 ReadinessProbe 的接口形态。Reconciler 只依赖这个接口，
// envtest 里换成 stub（详细设计第 10 节）。
type Prober interface {
	// ProbeAll 并发探测一批 Pod，返回每个 Pod 这一轮的结论，以及更新后的计数器。
	// 第二个返回值的键是 Slot 字符串；Pod UID 变化时全部字段一起重置（详细设计 6.1、12.2）。
	ProbeAll(ctx context.Context, pods []*corev1.Pod, spec v1alpha1.ModelCanarySpec, state map[string]v1alpha1.ProbeState) (ProbeAllResult, error)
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
	// Timeout 是单次探测的显式超时覆盖；为 0 时按 spec 算 max(4s, 2×readinessTTFTMillis)。
	// Prober 是跨 CR 复用的，所以默认值不能只算一次（详细设计 5.2）。
	Timeout time.Duration
	// Now 用于测 TTFT 和加载窗口；为 nil 时用 time.Now。
	Now func() time.Time
	// Tokens 解析 spec.runtime.authSecretRef 指向的 Bearer token。
	// nil（或没配 authSecretRef）表示目标服务不校验鉴权。
	Tokens auth.TokenSource
}

// probeOutcome 是单个 Pod 一轮的产物。并发 worker 只写自己的下标，
// 不碰共享 map，避免多个 Pod 同时改 status.probeState。
type probeOutcome struct {
	key    string
	state  v1alpha1.ProbeState
	result ProbeResult
}

// ProbeAll 实现 Prober，按详细设计 5.2 的就绪判定流程图逐 Pod 判定：
//
//  1. deletionTimestamp 非空的 Pod 不参与探测；
//  2. Pod UID 变化时 probeState 全部字段一起重置；
//  3. 初始抑制窗口内（容器 Running、restartCount 未涨、无 terminated 记录、本次启动未超
//     probeInitialDelaySeconds）跳过探测，两个计数都不动；
//  4. PodIP 为空：已降级的位置按容器就绪判定，未降级等下一轮；
//  5. 有 IP 时先取模型 id，再串行做两次探测；
//  6. 两个计数器独立判定：失败计数满 3 判未就绪，降级计数满 10 且 everSucceeded 才降级，
//     降级后连续成功满 3 才恢复；
//  7. Pod 之间并发上限 MaxProbeConcurrency，Pod 内部两次探测串行。
//
// 单 Pod 的探测失败不是 error，只体现在 ProbeResult 和计数器里；
// 只有上下文已经取消时才回 error。
func (p *Prober1) ProbeAll(ctx context.Context, pods []*corev1.Pod, spec v1alpha1.ModelCanarySpec, state map[string]v1alpha1.ProbeState) (ProbeAllResult, error) {
	// 返回的是输入状态的副本：本轮只更新传进来的这些 Pod，
	// 不动其它位置。清理「当前不存在的位置」由调用方每轮末尾统一做（详细设计 5.2、12.2），
	// 因为一次 ProbeAll 可能只传入要探测的子集（比如只探 canary）。
	result := ProbeAllResult{States: make(map[string]v1alpha1.ProbeState, len(state)+len(pods))}
	for key, st := range state {
		result.States[key] = cloneProbeState(st)
	}

	timeout := p.timeoutFor(spec)
	client := newProbeClient(timeout)
	defer client.CloseIdleConnections()

	// 鉴权 token 一轮取一次：同一个 CR 的所有 Pod 共用一个 token，
	// 每个 Pod 各读一次 Secret 只会把 Secret 变成热点。
	token, err := p.tokenFor(ctx, pods, spec)
	if err != nil {
		// 读不到 token 不是某个 Pod 的错，不能记进失败计数：
		// 否则 Secret 配错会让所有 Pod 被判未就绪并触发重建。交给 reconcile 的错误路径。
		return result, err
	}

	// 先串行整理出要探测的工作项，再并发跑。状态在并发前各自拷一份，
	// 这样不需要在工作协程里读写共享 map。
	type probeWork struct {
		pod   *corev1.Pod
		slot  v1alpha1.Slot
		key   string
		state v1alpha1.ProbeState
	}

	works := make([]probeWork, 0, len(pods))
	for _, pod := range pods {
		if pod == nil || pod.DeletionTimestamp != nil {
			// 删除中的 Pod 不参与探测，也不算可用副本（详细设计 5.2）。
			continue
		}
		slot, ok := slotOf(pod)
		if !ok {
			// 标签或命名被改坏时解不出位置，交由调用方按「删 Pod 按 stable 版本重建」处理。
			continue
		}
		key := slot.String()
		st := cloneProbeState(result.States[key])
		if st.PodUID != string(pod.UID) {
			// Pod UID 变化：probeFailStreak、probeDegradeStreak、probeRecoverStreak、
			// restartSnapshot、everSucceeded、degraded、modelID 全部一起重置（详细设计 5.2、12.2）。
			st = v1alpha1.ProbeState{PodUID: string(pod.UID)}
		}
		works = append(works, probeWork{pod: pod, slot: slot, key: key, state: st})
	}

	outcomes := make([]probeOutcome, len(works))
	limit := max(v1alpha1.MaxProbeConcurrency, 1)
	sem := make(chan struct{}, limit)
	var wg sync.WaitGroup
	for i := range works {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			w := works[i]
			outcomes[i] = p.probePod(ctx, client, timeout, w.pod, w.slot, w.key, w.state, spec, token)
		}(i)
	}
	wg.Wait()

	for _, outcome := range outcomes {
		result.States[outcome.key] = outcome.state
		result.Results = append(result.Results, outcome.result)
	}

	if err := ctx.Err(); err != nil {
		return result, err
	}
	return result, nil
}

// probePod 是单个 Pod 一轮的完整判定（详细设计 5.2）。
//
// 顺序不能换：加载窗口在 PodIP 之前判，PodIP 为空也要看降级，
// 计数器只有在真正探测过之后才动。st 是调用方给的副本，直接在上面改。
func (p *Prober1) probePod(
	ctx context.Context,
	client *http.Client,
	timeout time.Duration,
	pod *corev1.Pod,
	slot v1alpha1.Slot,
	key string,
	st v1alpha1.ProbeState,
	spec v1alpha1.ModelCanarySpec,
	token string,
) probeOutcome {
	now := p.now()
	container := mainContainerStatus(pod, spec)
	var restartCount int32
	var containerReady bool
	if container != nil {
		restartCount = container.RestartCount
		containerReady = container.Ready
	}

	// restartSnapshot 每轮更新（详细设计 5.4），但「涨没涨」要拿更新前的快照比。
	restarted := st.RestartSnapshot != nil && restartCount > st.RestartSnapshot.Count
	st.RestartSnapshot = &v1alpha1.RestartSnapshot{
		Count:  restartCount,
		SeenAt: &metav1.Time{Time: now},
	}

	res := ProbeResult{
		Slot:     slot,
		PodName:  pod.Name,
		PodUID:   string(pod.UID),
		Degraded: st.Degraded,
	}

	// ---- 1. 初始抑制窗口：跳过探测，两个计数都不动 ----
	if inProbeSuppressWindow(pod, container, restarted, probeInitialDelay(spec), now) {
		// 已经成功过的位置保留可用结论：控制器重启后 probeState 还在，
		// 窗口没走完也不该因为这一轮没结论就把 gate 翻掉。
		res.Ready = st.EverSucceeded
		res.Reason = "初始抑制窗口内跳过探测（详细设计 5.2）"
		return probeOutcome{key: key, state: st, result: res}
	}

	// ---- 2. PodIP 为空 ----
	if pod.Status.PodIP == "" {
		if st.Degraded && st.EverSucceeded {
			// 降级中按容器就绪判定，且该位置此前至少探测成功过一次（详细设计 5.2）。
			res.Ready = containerReady && !restarted
			res.Degraded = true
			if res.Ready {
				res.Reason = "PodIP 为空，按容器就绪判定（详细设计 5.2）"
			} else {
				res.Reason = "PodIP 为空，容器未就绪"
			}
			return probeOutcome{key: key, state: st, result: res}
		}
		// 未降级：拿不到 IP 就等下一轮，不动计数。
		res.Reason = "PodIP 为空，等下一轮（详细设计 5.2）"
		return probeOutcome{key: key, state: st, result: res}
	}

	// ---- 3. 取模型 id（按 Pod 缓存进 modelID） ----
	base := probeBaseURL(pod, spec)
	if st.ModelID == "" {
		modelID, perr := p.fetchModelID(ctx, client, timeout, base, spec, token)
		if perr != nil {
			// 取不到就本轮判未就绪（详细设计 5.2）。
			return p.failed(key, &st, res, withPrefix(perr, "取模型 id："), containerReady, restarted)
		}
		st.ModelID = modelID
	}

	path := readinessPath(spec)

	// ---- 4. 探测一：短 prompt，max_tokens=1，200 且有 token ----
	body, _, perr := p.postProbe(ctx, client, timeout, base, spec, st.ModelID, probeOnePrompt, token)
	if perr != nil {
		return p.failed(key, &st, res, withPrefix(perr, "探测一："), containerReady, restarted)
	}
	if !responseHasToken(path, body) {
		return p.failed(key, &st, res, &probeError{Kind: probeErrResponse, Msg: "探测一响应 200 但没有 token"}, containerReady, restarted)
	}

	// ---- 5. 探测二：首 token 延迟验收（可用 performanceProbeEnabled 关掉） ----
	//
	// 关掉之后就绪判据只剩「探测一返回 200 且有 token」。
	// TTFT 记 0 而不是沿用上一轮的值：这一轮根本没测，status 里留一个旧数字
	// 会让人以为它是本次结果。
	if !spec.PerformanceProbeEnabledOrDefault() {
		return p.succeeded(key, &st, res, 0)
	}

	// 探测二：512 token 输入，max_tokens=1，判首 token 延迟
	body, ttft, perr := p.postProbe(ctx, client, timeout, base, spec, st.ModelID, probeTwoText(), token)
	if perr != nil {
		return p.failed(key, &st, res, withPrefix(perr, "探测二："), containerReady, restarted)
	}
	if !responseHasToken(path, body) {
		return p.failed(key, &st, res, &probeError{Kind: probeErrResponse, Msg: "探测二响应 200 但没有 token"}, containerReady, restarted)
	}
	res.TTFTMilli = ttft
	if threshold := ttftThreshold(spec); ttft >= threshold {
		// TTFT 不达标只加失败计数，不进降级计数（详细设计 5.2）。
		return p.failed(key, &st, res, &probeError{
			Kind: probeErrResponse,
			Msg:  fmt.Sprintf("TTFT %dms 不低于阈值 %dms", ttft, threshold),
		}, containerReady, restarted)
	}

	// ---- 6. 就绪 ----
	return p.succeeded(key, &st, res, ttft)
}

// failed 处理一次探测失败（详细设计 5.2 的 H / M / L 分支）。
//
// 只有传输层失败才加降级计数；响应超时、5xx、TTFT 不达标都只加失败计数。
// 降级判定只看降级计数，满 10 且 everSucceeded 才降级；未就绪只看失败计数，满 3 才标。
func (p *Prober1) failed(
	key string,
	st *v1alpha1.ProbeState,
	res ProbeResult,
	f *probeError,
	containerReady bool,
	restarted bool,
) probeOutcome {
	if f.Kind == probeErrCanceled {
		// 父上下文取消不是 Pod 的错，不动任何计数（详细设计 5.2 只数探测本身的失败）。
		res.Ready = false
		res.Reason = "探测被取消：" + f.Error()
		return probeOutcome{key: key, state: *st, result: res}
	}

	st.ProbeFailStreak++
	if f.Kind == probeErrTransport {
		st.ProbeDegradeStreak++
	}
	if st.Degraded {
		// 降级期间数的是连续成功，失败一次就打断（详细设计 5.2）。
		st.ProbeRecoverStreak = 0
	}

	// 降级判定：不能串在失败计数之后，两个计数器独立（详细设计 5.2）。
	if !st.Degraded && st.ProbeDegradeStreak >= degradeStreakThreshold && st.EverSucceeded {
		st.Degraded = true
	}

	if st.Degraded {
		// 降级后改用容器就绪判定（containerStatuses.ready 且 restartCount 未涨，
		// 且该位置此前成功过），详细设计 5.2。
		res.Degraded = true
		res.Ready = st.EverSucceeded && containerReady && !restarted
		res.Reason = fmt.Sprintf("连续 %d 次传输层失败，降级为容器就绪判定：%s", st.ProbeDegradeStreak, f.Error())
		return probeOutcome{key: key, state: *st, result: res}
	}

	// 未就绪只看失败计数。everSucceeded 为 false 的位置任何一次失败都不能判可服务，
	// 否则容器 Running 就能把没 listen 的 Pod 写成可服务（详细设计 5.2）。
	res.Ready = st.EverSucceeded && st.ProbeFailStreak < failStreakThreshold
	if st.ProbeFailStreak >= failStreakThreshold {
		res.Reason = fmt.Sprintf("连续 %d 次探测失败，判未就绪：%s", st.ProbeFailStreak, f.Error())
	} else {
		res.Reason = fmt.Sprintf("探测失败（连续 %d 次）：%s", st.ProbeFailStreak, f.Error())
	}
	return probeOutcome{key: key, state: *st, result: res}
}

// succeeded 处理一次完整成功（详细设计 5.2 的 K 分支）。
func (p *Prober1) succeeded(key string, st *v1alpha1.ProbeState, res ProbeResult, ttft int64) probeOutcome {
	st.ProbeFailStreak = 0
	st.EverSucceeded = true
	if st.Degraded {
		// 降级中数恢复计数，满 3 才清 degraded；不能一次成功就清，
		// 否则网络抖一下就在真实探测和 readiness 之间反复切（详细设计 5.2）。
		st.ProbeRecoverStreak++
		if st.ProbeRecoverStreak >= recoverStreakThreshold {
			st.Degraded = false
			st.ProbeDegradeStreak = 0
			st.ProbeRecoverStreak = 0
		}
	} else {
		st.ProbeDegradeStreak = 0
		st.ProbeRecoverStreak = 0
	}

	res.Ready = true
	res.Degraded = st.Degraded
	res.TTFTMilli = ttft
	if st.Degraded {
		res.Reason = fmt.Sprintf("降级中，连续成功 %d/%d 次", st.ProbeRecoverStreak, recoverStreakThreshold)
	} else {
		res.Reason = ""
	}
	return probeOutcome{key: key, state: *st, result: res}
}

// ---- 判定用的纯函数 ----

// inProbeSuppressWindow 判断本轮是否落在初始抑制窗口内（详细设计 5.2 的 L0）。
//
// 四个条件全部成立才算：容器 Running、restartCount 未涨、无 terminated 记录、
// 本次启动未超过 probeInitialDelaySeconds。引擎还没起来时端口行为随启动路径不同，
// 可能连接被拒或连上不响应，照常探只会攒失败，跳过最干净。
//
// 窗口结束后是**正常探测、失败照常计数**：那时 Pod 判未就绪是正确的，它确实还不能服务。
// 「别杀它」的保护由 loadTimeoutSeconds 提供，那是 controller 侧的判定，不在这里。
func inProbeSuppressWindow(pod *corev1.Pod, cs *corev1.ContainerStatus, restarted bool, delay time.Duration, now time.Time) bool {
	if cs == nil || cs.State.Running == nil {
		return false
	}
	if restarted {
		return false
	}
	// 有 terminated 记录说明容器挂过，本次启动未必在正常加载，要照常探测。
	if cs.State.Terminated != nil || cs.LastTerminationState.Terminated != nil {
		return false
	}
	started := cs.State.Running.StartedAt.Time
	if started.IsZero() && pod.Status.StartTime != nil {
		started = pod.Status.StartTime.Time
	}
	if started.IsZero() {
		// 启动时间不可知时宁可探一次：一直跳过会让 Pod 永远拿不到 gate。
		return false
	}
	return now.Sub(started) < delay
}

// mainContainerStatus 找出真正提供推理服务的主容器状态。
//
// 优先按 servicePort 找（5.2 探测的就是这个端口），其次按申请了 nvidia.com/gpu 的容器，
// 最后退回第一个容器。sidecar 的重启和就绪不代表模型可服务，不能拿它们判。
func mainContainerStatus(pod *corev1.Pod, spec v1alpha1.ModelCanarySpec) *corev1.ContainerStatus {
	port := servicePort(spec)
	var byPort, byGPU *corev1.ContainerStatus
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		container := findContainer(pod.Spec.Containers, cs.Name)
		if container == nil {
			continue
		}
		if byPort == nil && containerHasPort(container, port) {
			byPort = cs
		}
		if byGPU == nil && hasGPURequest(container) {
			byGPU = cs
		}
	}
	switch {
	case byPort != nil:
		return byPort
	case byGPU != nil:
		return byGPU
	case len(pod.Status.ContainerStatuses) > 0:
		return &pod.Status.ContainerStatuses[0]
	default:
		return nil
	}
}

func findContainer(containers []corev1.Container, name string) *corev1.Container {
	for i := range containers {
		if containers[i].Name == name {
			return &containers[i]
		}
	}
	return nil
}

func containerHasPort(container *corev1.Container, port int32) bool {
	for _, p := range container.Ports {
		if p.ContainerPort == port {
			return true
		}
	}
	return false
}

func hasGPURequest(container *corev1.Container) bool {
	// 口径与准入校验、容量计算共用一个 helper：limits / requests 只写一边也能认出来
	// （CR 第 2 轮 #29）。
	return v1alpha1.GPURequestOf(container) > 0
}

// slotOf 从 Pod 的 release 标签和名字后缀还原逻辑位置（详细设计 2.3、2.4）。
// 口径与 internal/pod.SlotOf 一致；这里自己解一遍是为了不让 probe 依赖 PodManager。
func slotOf(pod *corev1.Pod) (v1alpha1.Slot, bool) {
	release := pod.Labels[v1alpha1.LabelRelease]
	if release == "" {
		return v1alpha1.Slot{}, false
	}
	i := strings.LastIndex(pod.Name, "-")
	if i < 0 || i == len(pod.Name)-1 {
		return v1alpha1.Slot{}, false
	}
	index, err := strconv.ParseInt(pod.Name[i+1:], 10, 32)
	if err != nil || index < 0 {
		return v1alpha1.Slot{}, false
	}
	return v1alpha1.Slot{Release: release, Index: int32(index)}, true
}

// probeBaseURL 直连 PodIP 和 servicePort，不走 Service（详细设计 5.2）。
func probeBaseURL(pod *corev1.Pod, spec v1alpha1.ModelCanarySpec) string {
	return "http://" + net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(int(servicePort(spec))))
}

func servicePort(spec v1alpha1.ModelCanarySpec) int32 {
	// 和 analyze / warmup 共用同一个口径（CR 第 2 轮 #9）：探测端口只有一个来源，
	// 即 CR 的 spec.servicePort，缺省 DefaultServicePort。这里没有模板，传 nil。
	return v1alpha1.ServicePortOf(nil, spec.ServicePort)
}

// probeInitialDelay 返回容器启动后多久才开始探测（详细设计 5.2 的 L0）。
//
// 它只回答「什么时候开始看」，所以宁小勿大；「最多容忍多久不服务」是
// loadTimeoutSeconds 的事（controller 侧的僵死/超时判定用），两者职责不同，别混用。
// 早探只是浪费几次请求，探晚了一整轮发布都在瞎等。
//
// 0 是合法值，表示容器一起来就探（详细设计 2.2）；CRD 用 +kubebuilder:default=30
// 给新对象填默认值，所以这里不能再把 0 当成「没设置」去替换成 30，否则
// 「0 表示立即探测」的语义永远走不到。负数只可能是代码里构造出来的非法对象，
// 按默认值兜底。
func probeInitialDelay(spec v1alpha1.ModelCanarySpec) time.Duration {
	seconds := spec.ProbeInitialDelaySeconds
	if seconds < 0 {
		seconds = v1alpha1.DefaultProbeInitialDelaySeconds
	}
	return time.Duration(seconds) * time.Second
}

func ttftThreshold(spec v1alpha1.ModelCanarySpec) int64 {
	millis := spec.ReadinessTTFTMillis
	if millis <= 0 {
		millis = v1alpha1.DefaultReadinessTTFTMillis
	}
	return int64(millis)
}

// probeTimeout 是单次探测超时 = max(4 秒, 2×readinessTTFTMillis)（详细设计 5.2）。
func probeTimeout(spec v1alpha1.ModelCanarySpec) time.Duration {
	timeout := max(2*time.Duration(ttftThreshold(spec))*time.Millisecond, minProbeTimeout)
	return timeout
}

func (p *Prober1) timeoutFor(spec v1alpha1.ModelCanarySpec) time.Duration {
	if p.Timeout > 0 {
		return p.Timeout
	}
	return probeTimeout(spec)
}

func (p *Prober1) now() time.Time {
	if p.Now != nil {
		return p.Now()
	}
	return time.Now()
}

// cloneProbeState 复制一份状态，避免把 status 里正在用的 *RestartSnapshot 改掉。
func cloneProbeState(st v1alpha1.ProbeState) v1alpha1.ProbeState {
	if st.RestartSnapshot != nil {
		snapshot := *st.RestartSnapshot
		if snapshot.SeenAt != nil {
			seenAt := *snapshot.SeenAt
			snapshot.SeenAt = &seenAt
		}
		st.RestartSnapshot = &snapshot
	}
	return st
}

var _ Prober = (*Prober1)(nil)
