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
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)

// 这些用例对应详细设计 5.2 的就绪判定流程图和 8.2 的退避策略。
// 每条用例都盯死一个判据，尤其是两个计数器独立、初始抑制窗口跳过、
// 以及「哪些失败才算传输层失败」这三处最容易写串的地方。

// ---- 假 vLLM ----

// fakeVLLM 用 httptest 起一个假的 vLLM，按 OpenAI 兼容协议回应（详细设计 5.2）。
type fakeVLLM struct {
	srv *httptest.Server

	mu          sync.Mutex
	modelHits   int
	probeHits   int
	probeBodies [][]byte
	inFlight    int
	maxInFlight int

	// 行为开关，测试里改完再发探测。
	delay       time.Duration
	statusCode  int
	emptyToken  bool
	emptyModels bool
	// modelIDs 是 /v1/models 要返回的 id 列表；nil 表示默认的一个 test-model。
	modelIDs []string
}

func newFakeVLLM(t *testing.T) *fakeVLLM {
	t.Helper()
	f := &fakeVLLM{}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/models", f.handleModels)
	mux.HandleFunc(v1alpha1.ReadinessPathChatCompletions, f.handleProbe)
	mux.HandleFunc(v1alpha1.ReadinessPathCompletions, f.handleProbe)
	f.srv = httptest.NewServer(mux)
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeVLLM) addr() (string, int32) {
	addr := f.srv.Listener.Addr().(*net.TCPAddr)
	return addr.IP.String(), int32(addr.Port)
}

func (f *fakeVLLM) setDelay(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.delay = d
}

func (f *fakeVLLM) setStatus(code int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statusCode = code
}

func (f *fakeVLLM) setEmptyToken(empty bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.emptyToken = empty
}

func (f *fakeVLLM) setEmptyModels(empty bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.emptyModels = empty
}

// setModelIDs 让 /v1/models 返回指定的多个 id，用来测「多模型必须显式指定」。
func (f *fakeVLLM) setModelIDs(ids ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.modelIDs = ids
}

func (f *fakeVLLM) modelHitsCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.modelHits
}

func (f *fakeVLLM) probeHitsCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.probeHits
}

func (f *fakeVLLM) maxConcurrent() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.maxInFlight
}

func (f *fakeVLLM) bodies() [][]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([][]byte, len(f.probeBodies))
	copy(out, f.probeBodies)
	return out
}

func (f *fakeVLLM) handleModels(w http.ResponseWriter, _ *http.Request) {
	f.mu.Lock()
	f.modelHits++
	empty := f.emptyModels
	ids := slices.Clone(f.modelIDs)
	f.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	if len(ids) == 0 {
		if empty {
			_, _ = w.Write([]byte(`{"object":"list","data":[]}`))
			return
		}
		_, _ = w.Write([]byte(`{"object":"list","data":[{"id":"test-model","object":"model"}]}`))
		return
	}

	body := struct {
		Object string `json:"object"`
		Data   []struct {
			ID     string `json:"id"`
			Object string `json:"object"`
		} `json:"data"`
	}{Object: "list"}
	for _, id := range ids {
		body.Data = append(body.Data, struct {
			ID     string `json:"id"`
			Object string `json:"object"`
		}{ID: id, Object: "model"})
	}
	_ = json.NewEncoder(w).Encode(body)
}

func (f *fakeVLLM) handleProbe(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)

	f.mu.Lock()
	f.probeHits++
	f.probeBodies = append(f.probeBodies, body)
	f.inFlight++
	if f.inFlight > f.maxInFlight {
		f.maxInFlight = f.inFlight
	}
	delay, status, empty := f.delay, f.statusCode, f.emptyToken
	f.mu.Unlock()

	defer func() {
		f.mu.Lock()
		f.inFlight--
		f.mu.Unlock()
	}()

	if delay > 0 {
		time.Sleep(delay)
	}
	if status != 0 {
		http.Error(w, `{"error":"boom"}`, status)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	completions := r.URL.Path == v1alpha1.ReadinessPathCompletions
	switch {
	case completions && empty:
		_, _ = w.Write([]byte(`{"choices":[{"text":""}]}`))
	case completions:
		_, _ = w.Write([]byte(`{"choices":[{"text":"ok"}]}`))
	case empty:
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":""}}]}`))
	default:
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"ok"}}]}`))
	}
}

// ---- 造 Pod 与 spec ----

// newPod 造一个「已经过了初始抑制窗口、容器就绪」的 Pod。
// StartedAt 往前推 2 小时，保证不在 probeInitialDelaySeconds 的抑制窗口内（详细设计 5.2）。
func newPod(uid, release string, index int32, ip string, port int32) *corev1.Pod {
	started := time.Now().Add(-2 * time.Hour)
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:   fmt.Sprintf("cr-%s-%d", release, index),
			UID:    types.UID(uid),
			Labels: map[string]string{v1alpha1.LabelRelease: release},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "vllm",
				Ports: []corev1.ContainerPort{{ContainerPort: port}},
			}},
		},
		Status: corev1.PodStatus{
			Phase:     corev1.PodRunning,
			PodIP:     ip,
			StartTime: &metav1.Time{Time: started},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:         "vllm",
				Ready:        true,
				RestartCount: 0,
				State: corev1.ContainerState{
					Running: &corev1.ContainerStateRunning{StartedAt: metav1.Time{Time: started}},
				},
			}},
		},
	}
}

// testSpec 是探测用的 spec：TTFT 阈值 500 毫秒。
//
// 两个参数故意差得很远（详细设计 5.2 的 D0）：初始抑制窗口 60 秒，「最多容忍多久不服务」
// 1200 秒。任何一处把 loadTimeoutSeconds 当成探测抑制窗口用，都会让
// 「抑制窗口到期后开始探测」的用例失败，而不是悄悄跑偏。
func testSpec(port int32) v1alpha1.ModelRolloutSpec {
	return v1alpha1.ModelRolloutSpec{
		Replicas:                 1,
		ServicePort:              port,
		ReadinessPath:            v1alpha1.ReadinessPathChatCompletions,
		ReadinessTTFTMillis:      500,
		LoadTimeoutSeconds:       1200,
		ProbeInitialDelaySeconds: 60,
	}
}

// readyState 是一个「上一轮探测成功过」的位置状态。
func readyState(uid string) v1alpha1.ProbeState {
	return v1alpha1.ProbeState{
		PodUID:          uid,
		ModelID:         "test-model",
		EverSucceeded:   true,
		RestartSnapshot: &v1alpha1.RestartSnapshot{Count: 0, SeenAt: &metav1.Time{Time: time.Now()}},
	}
}

// closedTCPAddr 返回一个已经关掉的本地地址，用它模拟传输层失败（连接被拒）。
func closedTCPAddr(t *testing.T) *net.TCPAddr {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := l.Addr().(*net.TCPAddr)
	if err := l.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	return addr
}

func mustProbe(t *testing.T, p *Prober1, pods []*corev1.Pod, spec v1alpha1.ModelRolloutSpec, state map[string]v1alpha1.ProbeState) ProbeAllResult {
	t.Helper()
	got, err := p.ProbeAll(context.Background(), pods, spec, state)
	if err != nil {
		t.Fatalf("ProbeAll returned error: %v", err)
	}
	return got
}

func onlyResult(t *testing.T, got ProbeAllResult) ProbeResult {
	t.Helper()
	if len(got.Results) != 1 {
		t.Fatalf("want exactly 1 probe result, got %d", len(got.Results))
	}
	return got.Results[0]
}

// ---- 冷启动 ----

// 冷启动成功的 Pod：本轮探测通过，everSucceeded 置 true，modelID 缓存进状态。
func TestColdStartSucceeds(t *testing.T) {
	f := newFakeVLLM(t)
	ip, port := f.addr()
	spec := testSpec(port)
	pod := newPod("uid-1", "rel-1", 0, ip, port)

	got := mustProbe(t, &Prober1{}, []*corev1.Pod{pod}, spec, nil)
	res := onlyResult(t, got)

	if !res.Ready {
		t.Fatalf("cold-start pod must be ready, reason=%q", res.Reason)
	}
	if res.Degraded {
		t.Fatal("a fresh pod must not be reported as degraded")
	}
	if res.Slot != (v1alpha1.Slot{Release: "rel-1", Index: 0}) {
		t.Fatalf("slot = %v, want rel-1/0", res.Slot)
	}
	if res.PodUID != "uid-1" || res.PodName != pod.Name {
		t.Fatalf("result 必须回填 Pod 名和 UID，got name=%q uid=%q", res.PodName, res.PodUID)
	}

	st := got.States["rel-1/0"]
	if !st.EverSucceeded {
		t.Fatal("success must set everSucceeded (详细设计 5.2)")
	}
	if st.ProbeFailStreak != 0 || st.ProbeDegradeStreak != 0 || st.ProbeRecoverStreak != 0 {
		t.Fatalf("unexpected counters after success: %+v", st)
	}
	if st.Degraded {
		t.Fatal("success must not leave degraded set")
	}
	if st.ModelID != "test-model" {
		t.Fatalf("modelID = %q, want test-model", st.ModelID)
	}
	if st.PodUID != "uid-1" {
		t.Fatalf("podUID = %q, want uid-1", st.PodUID)
	}
	if st.RestartSnapshot == nil || st.RestartSnapshot.SeenAt == nil {
		t.Fatal("restartSnapshot 要记下 restartCount 和看到它的时间（详细设计 5.4）")
	}
}

// 模型 id 按 Pod 缓存：第二轮不再打 GET /v1/models。
func TestModelIDIsCached(t *testing.T) {
	f := newFakeVLLM(t)
	ip, port := f.addr()
	spec := testSpec(port)
	pod := newPod("uid-1", "rel-1", 0, ip, port)
	p := &Prober1{}

	first := mustProbe(t, p, []*corev1.Pod{pod}, spec, nil)
	second := mustProbe(t, p, []*corev1.Pod{pod}, spec, first.States)

	if got, want := f.modelHitsCount(), 1; got != want {
		t.Fatalf("model id 必须按 Pod 缓存，GET /v1/models 次数 = %d, want %d", got, want)
	}
	if !onlyResult(t, second).Ready {
		t.Fatal("second round must stay ready")
	}
}

// 冷启动第一个 Pod 就没探测通过时，不能因为容器 Running 就写成可服务。
func TestColdStartFailureIsNotReady(t *testing.T) {
	f := newFakeVLLM(t)
	f.setStatus(http.StatusInternalServerError)
	ip, port := f.addr()
	spec := testSpec(port)
	pod := newPod("uid-1", "rel-1", 0, ip, port)

	got := mustProbe(t, &Prober1{}, []*corev1.Pod{pod}, spec, nil)
	res := onlyResult(t, got)

	if res.Ready {
		t.Fatal("a pod that never probed successfully must not be ready")
	}
	st := got.States["rel-1/0"]
	if st.ProbeFailStreak != 1 {
		t.Fatalf("probeFailStreak = %d, want 1", st.ProbeFailStreak)
	}
	if st.ProbeDegradeStreak != 0 {
		t.Fatalf("5xx 只加失败计数，不加降级计数，got %d", st.ProbeDegradeStreak)
	}
	if st.EverSucceeded {
		t.Fatal("5xx 不是成功，everSucceeded 不能置 true")
	}
}

// 连续三次失败才判未就绪（详细设计 8.2、5.2）。
// 前两次失败保留上一轮的可用结论，第三次翻成未就绪：这就是 probeFailStreak 存在的意义，
// 一次网络抖动不应该让 gate 立刻翻掉。
func TestThreeConsecutiveFailuresMarkNotReady(t *testing.T) {
	f := newFakeVLLM(t)
	f.setStatus(http.StatusInternalServerError)
	ip, port := f.addr()
	spec := testSpec(port)
	pod := newPod("uid-1", "rel-1", 0, ip, port)
	state := map[string]v1alpha1.ProbeState{"rel-1/0": readyState("uid-1")}
	p := &Prober1{}

	for round := 1; round <= 3; round++ {
		got := mustProbe(t, p, []*corev1.Pod{pod}, spec, state)
		state = got.States
		res := onlyResult(t, got)

		if round < 3 && !res.Ready {
			t.Fatalf("第 %d 次失败还不该判未就绪（连续 3 次才标），reason=%q", round, res.Reason)
		}
		if round == 3 && res.Ready {
			t.Fatal("连续 3 次失败必须判未就绪")
		}
	}

	st := state["rel-1/0"]
	if st.ProbeFailStreak != 3 {
		t.Fatalf("probeFailStreak = %d, want 3", st.ProbeFailStreak)
	}
	if st.ProbeDegradeStreak != 0 {
		t.Fatalf("5xx 不该加降级计数，got %d", st.ProbeDegradeStreak)
	}
}

// ---- 降级 ----

// 传输层失败（连接被拒）满 10 次才降级，降级后改用容器就绪判定（详细设计 5.2）。
func TestTransportFailureDegradesAfterTen(t *testing.T) {
	addr := closedTCPAddr(t)
	spec := testSpec(int32(addr.Port))
	pod := newPod("uid-1", "rel-1", 0, addr.IP.String(), int32(addr.Port))
	state := map[string]v1alpha1.ProbeState{"rel-1/0": readyState("uid-1")}
	// 模型 id 已缓存，每轮直接打探测请求，走连接被拒。
	p := &Prober1{}

	for round := 1; round <= 9; round++ {
		got := mustProbe(t, p, []*corev1.Pod{pod}, spec, state)
		state = got.States
		if got.States["rel-1/0"].Degraded {
			t.Fatalf("第 %d 次传输层失败就降级了，必须满 10 次", round)
		}
		// 连续失败满 3 次才判未就绪；前两次保留上一轮的可用结论。
		if round >= 3 && onlyResult(t, got).Ready {
			t.Fatalf("第 %d 次失败时已经满 3 次，必须判未就绪", round)
		}
	}

	got := mustProbe(t, p, []*corev1.Pod{pod}, spec, state)
	st := got.States["rel-1/0"]
	res := onlyResult(t, got)

	if !st.Degraded {
		t.Fatalf("连续 10 次传输层失败必须降级，state=%+v", st)
	}
	if st.ProbeDegradeStreak < 10 {
		t.Fatalf("probeDegradeStreak = %d, want >= 10", st.ProbeDegradeStreak)
	}
	if !res.Degraded {
		t.Fatal("降级那一轮 ProbeResult.Degraded 必须置 true")
	}
	if !strings.Contains(res.Reason, "降级") {
		t.Fatalf("降级原因要写清楚，got %q", res.Reason)
	}
	// 降级后改按容器就绪判定，容器是 Ready 的，所以这轮判可用。
	if !res.Ready {
		t.Fatalf("降级后容器 Ready 应判可服务，reason=%q", res.Reason)
	}
}

// 从没成功过的位置不降级：冷启动、配置错继续按未就绪判（详细设计 5.2）。
func TestTransportFailureWithoutEverSucceededNeverDegrades(t *testing.T) {
	addr := closedTCPAddr(t)
	spec := testSpec(int32(addr.Port))
	pod := newPod("uid-1", "rel-1", 0, addr.IP.String(), int32(addr.Port))
	p := &Prober1{}
	var state map[string]v1alpha1.ProbeState

	for round := 1; round <= 12; round++ {
		got := mustProbe(t, p, []*corev1.Pod{pod}, spec, state)
		state = got.States
		if got.States["rel-1/0"].Degraded {
			t.Fatalf("everSucceeded 为 false 的位置不该降级，第 %d 轮就降级了", round)
		}
		if onlyResult(t, got).Ready {
			t.Fatalf("第 %d 轮不该判可服务", round)
		}
	}

	if st := state["rel-1/0"]; st.ProbeDegradeStreak < 12 {
		t.Fatalf("降级计数仍要照常累加，got %d", st.ProbeDegradeStreak)
	}
}

// 降级后连续成功 3 次才恢复；不能一次成功就清掉 degraded（详细设计 5.2）。
func TestDegradedRecoversAfterThreeSuccesses(t *testing.T) {
	f := newFakeVLLM(t)
	ip, port := f.addr()
	spec := testSpec(port)
	pod := newPod("uid-1", "rel-1", 0, ip, port)

	st := readyState("uid-1")
	st.Degraded = true
	st.ProbeDegradeStreak = 10
	st.ProbeFailStreak = 3
	state := map[string]v1alpha1.ProbeState{"rel-1/0": st}
	p := &Prober1{}

	for round := 1; round <= 3; round++ {
		got := mustProbe(t, p, []*corev1.Pod{pod}, spec, state)
		state = got.States
		cur := state["rel-1/0"]
		res := onlyResult(t, got)

		if !res.Ready {
			t.Fatalf("第 %d 次成功必须判可服务", round)
		}
		if round < 3 {
			if !cur.Degraded {
				t.Fatalf("第 %d 次成功就退出降级了，必须连续 3 次", round)
			}
			if int(cur.ProbeRecoverStreak) != round {
				t.Fatalf("probeRecoverStreak = %d, want %d", cur.ProbeRecoverStreak, round)
			}
		}
	}

	cur := state["rel-1/0"]
	if cur.Degraded {
		t.Fatal("连续 3 次成功必须清 degraded")
	}
	if cur.ProbeRecoverStreak != 0 || cur.ProbeDegradeStreak != 0 {
		t.Fatalf("恢复后 recover/degrade 计数都要清零，got %+v", cur)
	}
	if onlyResult(t, mustProbe(t, p, []*corev1.Pod{pod}, spec, state)).Degraded {
		t.Fatal("恢复后不能还报 degraded")
	}
}

// 未降级时探测成功要把降级计数清零（两个计数器独立，详细设计 5.2）。
func TestSuccessClearsStreaks(t *testing.T) {
	f := newFakeVLLM(t)
	ip, port := f.addr()
	spec := testSpec(port)
	pod := newPod("uid-1", "rel-1", 0, ip, port)

	st := readyState("uid-1")
	st.ProbeFailStreak = 2
	st.ProbeDegradeStreak = 5
	state := map[string]v1alpha1.ProbeState{"rel-1/0": st}

	got := mustProbe(t, &Prober1{}, []*corev1.Pod{pod}, spec, state)
	if st := got.States["rel-1/0"]; st.ProbeFailStreak != 0 || st.ProbeDegradeStreak != 0 {
		t.Fatalf("成功后两个计数都要清零，got %+v", st)
	}
}

// ---- 初始抑制窗口（详细设计 5.2 的 L0 / D0） ----

// 抑制窗口内跳过探测，两个计数都不动（详细设计 5.2）。
// 引擎还没起来时端口行为随启动路径不同，照常探会攒失败。
func TestProbeSuppressWindowSkipsProbe(t *testing.T) {
	f := newFakeVLLM(t)
	ip, port := f.addr()
	spec := testSpec(port)
	spec.ProbeInitialDelaySeconds = 60
	pod := newPod("uid-1", "rel-1", 0, ip, port)
	pod.Status.StartTime = &metav1.Time{Time: time.Now().Add(-5 * time.Second)}
	pod.Status.ContainerStatuses[0].State.Running.StartedAt = metav1.Time{Time: time.Now().Add(-5 * time.Second)}

	st := readyState("uid-1")
	st.ProbeFailStreak = 2
	st.ProbeDegradeStreak = 3
	state := map[string]v1alpha1.ProbeState{"rel-1/0": st}

	got := mustProbe(t, &Prober1{}, []*corev1.Pod{pod}, spec, state)
	res := onlyResult(t, got)
	cur := got.States["rel-1/0"]

	if cur.ProbeFailStreak != 2 || cur.ProbeDegradeStreak != 3 {
		t.Fatalf("抑制窗口内两个计数都不能动，got fail=%d degrade=%d",
			cur.ProbeFailStreak, cur.ProbeDegradeStreak)
	}
	if f.modelHitsCount() != 0 || f.probeHitsCount() != 0 {
		t.Fatalf("抑制窗口内不该发任何请求，models=%d probes=%d", f.modelHitsCount(), f.probeHitsCount())
	}
	if !strings.Contains(res.Reason, "初始抑制窗口") {
		t.Fatalf("reason = %q, want mention 初始抑制窗口", res.Reason)
	}
	if !res.Ready {
		t.Fatal("已经探测成功过的位置在抑制窗口内应保留可用结论（避免控制器重启把 gate 翻掉）")
	}
	if cur.RestartSnapshot == nil || cur.RestartSnapshot.SeenAt == nil {
		t.Fatal("抑制窗口内仍要更新 restartSnapshot（详细设计 5.4）")
	}
}

// 冷启动 Pod 还在抑制窗口内时既不该探测，也不该判可服务。
func TestProbeSuppressWindowColdPodNotReady(t *testing.T) {
	f := newFakeVLLM(t)
	ip, port := f.addr()
	spec := testSpec(port)
	spec.ProbeInitialDelaySeconds = 60
	pod := newPod("uid-1", "rel-1", 0, ip, port)
	pod.Status.StartTime = &metav1.Time{Time: time.Now()}
	pod.Status.ContainerStatuses[0].State.Running.StartedAt = metav1.Time{Time: time.Now()}

	got := mustProbe(t, &Prober1{}, []*corev1.Pod{pod}, spec, nil)
	res := onlyResult(t, got)

	if res.Ready {
		t.Fatal("从没成功过、还在抑制窗口内的位置不能判可服务")
	}
	cur := got.States["rel-1/0"]
	if cur.ProbeFailStreak != 0 || cur.ProbeDegradeStreak != 0 {
		t.Fatalf("抑制窗口内两个计数都不能动，got %+v", cur)
	}
	if f.probeHitsCount() != 0 {
		t.Fatal("抑制窗口内不该发探测请求")
	}
}

// restartCount 涨了说明容器重启过，本次启动不再是初始抑制窗口，要照常探测。
func TestRestartCountIncreaseLeavesSuppressWindow(t *testing.T) {
	f := newFakeVLLM(t)
	ip, port := f.addr()
	spec := testSpec(port)
	spec.ProbeInitialDelaySeconds = 60
	pod := newPod("uid-1", "rel-1", 0, ip, port)
	pod.Status.ContainerStatuses[0].RestartCount = 1
	pod.Status.ContainerStatuses[0].State.Running.StartedAt = metav1.Time{Time: time.Now().Add(-5 * time.Second)}

	st := readyState("uid-1")
	state := map[string]v1alpha1.ProbeState{"rel-1/0": st}

	got := mustProbe(t, &Prober1{}, []*corev1.Pod{pod}, spec, state)

	if f.probeHitsCount() == 0 {
		t.Fatal("restartCount 涨了就不在抑制窗口内，必须照常探测")
	}
	if !onlyResult(t, got).Ready {
		t.Fatal("探测通过就应判可服务")
	}
}

// 抑制窗口的长度必须由 probeInitialDelaySeconds 决定，而不是 loadTimeoutSeconds。
//
// 场景：Pod 启动后第 20 秒（probeInitialDelaySeconds=30，loadTimeoutSeconds=1200）
// 一个请求都不该发；第 40 秒必须开始探测。如果实现误用了 loadTimeoutSeconds，
// 第 40 秒仍会被当成「加载中」跳过，这条用例就会挂——两个值差 40 倍，正好能分辨。
func TestProbeSuppressedOnlyDuringInitialDelay(t *testing.T) {
	f := newFakeVLLM(t)
	ip, port := f.addr()
	spec := testSpec(port)
	spec.ProbeInitialDelaySeconds = 30
	spec.LoadTimeoutSeconds = 1200

	started := time.Date(2026, 11, 8, 10, 0, 0, 0, time.UTC)
	pod := newPod("uid-1", "rel-1", 0, ip, port)
	pod.Status.StartTime = &metav1.Time{Time: started}
	pod.Status.ContainerStatuses[0].State.Running.StartedAt = metav1.Time{Time: started}

	// 第 20 秒：仍在 30 秒的初始抑制窗口内。
	early := &Prober1{Now: func() time.Time { return started.Add(20 * time.Second) }}
	got := mustProbe(t, early, []*corev1.Pod{pod}, spec, nil)
	if f.modelHitsCount() != 0 || f.probeHitsCount() != 0 {
		t.Fatalf("初始抑制窗口内不该发请求，models=%d probes=%d", f.modelHitsCount(), f.probeHitsCount())
	}
	if onlyResult(t, got).Ready {
		t.Fatal("从没成功过的冷启动 Pod 在抑制窗口内不能判可服务")
	}

	// 第 40 秒：抑制窗口已过，必须开始探测（远没到 loadTimeoutSeconds=1200）。
	late := &Prober1{Now: func() time.Time { return started.Add(40 * time.Second) }}
	got = mustProbe(t, late, []*corev1.Pod{pod}, spec, nil)
	if f.probeHitsCount() == 0 {
		t.Fatal("抑制窗口到期后必须开始探测；这里没有请求说明用错了参数（还在按 loadTimeoutSeconds 抑制）")
	}
	if !onlyResult(t, got).Ready {
		t.Fatal("探测通过就应判可服务")
	}
}

// probeInitialDelaySeconds=0 表示容器一起来就探（详细设计 2.2）。
// loadTimeoutSeconds 仍设成 1200：用错参数的话 Pod 会被当成「加载中」而不发请求。
func TestProbeInitialDelayZeroProbesImmediately(t *testing.T) {
	cases := []struct {
		name   string
		delay  int32
		offset time.Duration
	}{
		{name: "0 表示立即探测", delay: 0, offset: 0},
		{name: "1 秒窗口在第 2 秒已过", delay: 1, offset: 2 * time.Second},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeVLLM(t)
			ip, port := f.addr()
			spec := testSpec(port)
			spec.ProbeInitialDelaySeconds = tc.delay
			spec.LoadTimeoutSeconds = 1200

			started := time.Date(2026, 11, 8, 10, 0, 0, 0, time.UTC)
			pod := newPod("uid-1", "rel-1", 0, ip, port)
			pod.Status.StartTime = &metav1.Time{Time: started}
			pod.Status.ContainerStatuses[0].State.Running.StartedAt = metav1.Time{Time: started}

			p := &Prober1{Now: func() time.Time { return started.Add(tc.offset) }}
			got := mustProbe(t, p, []*corev1.Pod{pod}, spec, nil)

			if f.probeHitsCount() == 0 {
				t.Fatalf("probeInitialDelaySeconds=%d、启动后 %v，必须已经发出探测；"+
					"没有请求说明把 loadTimeoutSeconds 当成了抑制窗口", tc.delay, tc.offset)
			}
			if !onlyResult(t, got).Ready {
				t.Fatal("探测通过就应判可服务")
			}
		})
	}
}

// ---- GPU 口径（详细设计 8.3 / CR 第 2 轮 #29） ----

// GPURequestOf 的契约：limits 和 requests 都看，取较大值。
//
// extended resource 在 k8s 里 limits 必须等于 requests（API 强制），但用户可能只写一边；
// 三处旧口径里准入校验只看 limits、容量占用只看 requests，只写 requests 的模板
// 能通过准入却被当成「没申请卡」。这里把两种写法、以及理论上不该出现的不一致都钉死。
func TestGPURequestOfPrefersLimitsAndFallsBackToRequests(t *testing.T) {
	gpu := corev1.ResourceName(v1alpha1.ResourceNvidiaGPU)
	quantity := func(s string) resource.Quantity {
		if s == "" {
			return resource.Quantity{}
		}
		return resource.MustParse(s)
	}

	cases := []struct {
		name     string
		limits   string
		requests string
		want     int64
	}{
		{name: "两边都没写", limits: "", requests: "", want: 0},
		{name: "只写 limits", limits: "1", requests: "", want: 1},
		{name: "只写 requests", limits: "", requests: "1", want: 1},
		{name: "两边相等（正常形态）", limits: "1", requests: "1", want: 1},
		{name: "limits 更大时取 limits", limits: "2", requests: "1", want: 2},
		{name: "requests 更大时取 requests", limits: "1", requests: "2", want: 2},
		{name: "显式写 0", limits: "0", requests: "0", want: 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := &corev1.Container{Name: "vllm"}
			if tc.limits != "" {
				c.Resources.Limits = corev1.ResourceList{gpu: quantity(tc.limits)}
			}
			if tc.requests != "" {
				c.Resources.Requests = corev1.ResourceList{gpu: quantity(tc.requests)}
			}
			if got := v1alpha1.GPURequestOf(c); got != tc.want {
				t.Fatalf("GPURequestOf(limits=%q, requests=%q) = %d，期望 %d",
					tc.limits, tc.requests, got, tc.want)
			}
		})
	}

	if got := v1alpha1.GPURequestOf(nil); got != 0 {
		t.Fatalf("nil 容器必须按 0 计，得到 %d", got)
	}

	// Pod 级汇总也必须走同一个 helper：一个容器只写 limits、另一个只写 requests，
	// 合计应是 2。旧实现只看 limits 会得到 1，容量判断会少算一张卡。
	tmpl := &corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{
		{Name: "a", Resources: corev1.ResourceRequirements{
			Limits: corev1.ResourceList{gpu: quantity("1")},
		}},
		{Name: "b", Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{gpu: quantity("1")},
		}},
	}}}
	if got := v1alpha1.GPURequest(tmpl); got != 2 {
		t.Fatalf("GPURequest 应把两个容器各 1 张都算进去（合计 2），得到 %d", got)
	}
}

// mainContainerStatus 找主容器时也要用统一口径：只写 requests 的容器同样算申请了卡。
func TestMainContainerDetectedByRequestsOnlyGPU(t *testing.T) {
	spec := testSpec(v1alpha1.DefaultServicePort)
	pod := newPod("uid-1", "rel-1", 0, "10.0.0.1", v1alpha1.DefaultServicePort)
	pod.Spec.Containers = []corev1.Container{
		{Name: "sidecar", Image: "busybox:1.36"},
		{
			Name:  "vllm",
			Image: "vllm:test",
			// 故意不声明端口、只写 requests：旧实现按 limits 找不到主容器。
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceName(v1alpha1.ResourceNvidiaGPU): resource.MustParse("1"),
				},
			},
		},
	}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{
		{Name: "sidecar", Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
		{Name: "vllm", Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
	}

	cs := mainContainerStatus(pod, spec)
	if cs == nil || cs.Name != "vllm" {
		t.Fatalf("mainContainerStatus 应按 requests 里的 nvidia.com/gpu 选中 vllm 容器，得到 %+v", cs)
	}
}

// ---- UID 变化 ----

// Pod UID 变化时 probeState 全部字段一起重置（详细设计 5.2、6.1、12.2）。
func TestUIDChangeResetsProbeState(t *testing.T) {
	f := newFakeVLLM(t)
	f.setStatus(http.StatusInternalServerError)
	ip, port := f.addr()
	spec := testSpec(port)
	pod := newPod("uid-new", "rel-1", 0, ip, port)

	st := v1alpha1.ProbeState{
		PodUID:             "uid-old",
		ModelID:            "stale-model",
		ProbeFailStreak:    2,
		ProbeDegradeStreak: 9,
		ProbeRecoverStreak: 2,
		Degraded:           true,
		EverSucceeded:      true,
		RestartSnapshot:    &v1alpha1.RestartSnapshot{Count: 7, SeenAt: &metav1.Time{Time: time.Now()}},
	}
	state := map[string]v1alpha1.ProbeState{"rel-1/0": st}

	got := mustProbe(t, &Prober1{}, []*corev1.Pod{pod}, spec, state)
	cur := got.States["rel-1/0"]

	if cur.PodUID != "uid-new" {
		t.Fatalf("podUID = %q, want uid-new", cur.PodUID)
	}
	if cur.EverSucceeded || cur.Degraded || cur.ProbeRecoverStreak != 0 {
		t.Fatalf("UID 变化要清掉 everSucceeded/degraded/recover，got %+v", cur)
	}
	if cur.ProbeFailStreak != 1 {
		t.Fatalf("重置后本轮 5xx 应从 0 加到 1，got %d", cur.ProbeFailStreak)
	}
	if cur.ProbeDegradeStreak != 0 {
		t.Fatalf("重置后降级计数应归零（5xx 不加），got %d", cur.ProbeDegradeStreak)
	}
	if cur.RestartSnapshot == nil || cur.RestartSnapshot.Count != 0 {
		t.Fatalf("restartSnapshot 要跟着重置再按新 Pod 记录，got %+v", cur.RestartSnapshot)
	}
	if cur.ModelID != "test-model" {
		t.Fatalf("modelID 要按新 Pod 重新取，got %q", cur.ModelID)
	}
	if f.modelHitsCount() != 1 {
		t.Fatalf("UID 变化后必须重新 GET /v1/models，hits=%d", f.modelHitsCount())
	}
}

// ---- TTFT 与各类失败 ----

// TTFT 超阈值只加失败计数，不加降级计数（详细设计 5.2）。
func TestSlowTTFTOnlyCountsFailure(t *testing.T) {
	f := newFakeVLLM(t)
	f.setDelay(150 * time.Millisecond)
	ip, port := f.addr()
	spec := testSpec(port)
	spec.ReadinessTTFTMillis = 50
	pod := newPod("uid-1", "rel-1", 0, ip, port)
	p := &Prober1{}
	var state map[string]v1alpha1.ProbeState

	for round := 1; round <= 2; round++ {
		got := mustProbe(t, p, []*corev1.Pod{pod}, spec, state)
		state = got.States
		res := onlyResult(t, got)
		cur := state["rel-1/0"]

		if res.Ready {
			t.Fatalf("第 %d 轮 TTFT 超阈值不该判可服务", round)
		}
		if cur.ProbeFailStreak != int32(round) {
			t.Fatalf("probeFailStreak = %d, want %d", cur.ProbeFailStreak, round)
		}
		if cur.ProbeDegradeStreak != 0 {
			t.Fatalf("TTFT 不达标只加失败计数，降级计数不能动，got %d", cur.ProbeDegradeStreak)
		}
		if res.TTFTMilli < 50 {
			t.Fatalf("要报出实测 TTFT，got %dms", res.TTFTMilli)
		}
		if !strings.Contains(res.Reason, "TTFT") {
			t.Fatalf("reason = %q, want mention TTFT", res.Reason)
		}
	}
}

// 响应超时只加失败计数，不算传输层失败（详细设计 5.2、7）。
func TestResponseTimeoutOnlyCountsFailure(t *testing.T) {
	f := newFakeVLLM(t)
	f.setDelay(300 * time.Millisecond)
	ip, port := f.addr()
	spec := testSpec(port)
	pod := newPod("uid-1", "rel-1", 0, ip, port)
	// 用固定的小超时把用例压到亚秒级；生产值按 max(4s, 2×TTFT)。
	p := &Prober1{Timeout: 80 * time.Millisecond}

	got := mustProbe(t, p, []*corev1.Pod{pod}, spec, nil)
	cur := got.States["rel-1/0"]

	if cur.ProbeFailStreak != 1 {
		t.Fatalf("超时要加失败计数，got %d", cur.ProbeFailStreak)
	}
	if cur.ProbeDegradeStreak != 0 {
		t.Fatalf("响应超时不能加降级计数，got %d", cur.ProbeDegradeStreak)
	}
	if onlyResult(t, got).Ready {
		t.Fatal("超时不能判可服务")
	}
	if !strings.Contains(onlyResult(t, got).Reason, "超时") {
		t.Fatalf("reason = %q, want mention 超时", onlyResult(t, got).Reason)
	}
}

// 5xx 只加失败计数，不加降级计数（连接是通的，服务自己出错）。
func TestHTTP5xxOnlyCountsFailure(t *testing.T) {
	f := newFakeVLLM(t)
	f.setStatus(http.StatusServiceUnavailable)
	ip, port := f.addr()
	spec := testSpec(port)
	pod := newPod("uid-1", "rel-1", 0, ip, port)

	st := readyState("uid-1")
	st.ProbeDegradeStreak = 4
	state := map[string]v1alpha1.ProbeState{"rel-1/0": st}

	got := mustProbe(t, &Prober1{}, []*corev1.Pod{pod}, spec, state)
	cur := got.States["rel-1/0"]

	if cur.ProbeFailStreak != 1 {
		t.Fatalf("5xx 要加失败计数，got %d", cur.ProbeFailStreak)
	}
	if cur.ProbeDegradeStreak != 4 {
		t.Fatalf("5xx 不能加降级计数，got %d", cur.ProbeDegradeStreak)
	}
}

// 探测一要求 200 且有 token；空 choices 不算成功。
func TestProbeOneWithoutTokenFails(t *testing.T) {
	f := newFakeVLLM(t)
	f.setEmptyToken(true)
	ip, port := f.addr()
	spec := testSpec(port)
	pod := newPod("uid-1", "rel-1", 0, ip, port)

	got := mustProbe(t, &Prober1{}, []*corev1.Pod{pod}, spec, nil)
	res := onlyResult(t, got)

	if res.Ready {
		t.Fatal("200 但没有 token 不能判可服务")
	}
	cur := got.States["rel-1/0"]
	if cur.ProbeFailStreak != 1 || cur.ProbeDegradeStreak != 0 {
		t.Fatalf("缺 token 只加失败计数，got %+v", cur)
	}
	if !strings.Contains(res.Reason, "token") {
		t.Fatalf("reason = %q, want mention token", res.Reason)
	}
}

// GET /v1/models 取不到 id 时本轮判未就绪（详细设计 5.2）。
func TestMissingModelIDFailsRound(t *testing.T) {
	f := newFakeVLLM(t)
	f.setEmptyModels(true)
	ip, port := f.addr()
	spec := testSpec(port)
	pod := newPod("uid-1", "rel-1", 0, ip, port)

	got := mustProbe(t, &Prober1{}, []*corev1.Pod{pod}, spec, nil)
	res := onlyResult(t, got)

	if res.Ready {
		t.Fatal("取不到模型 id 必须判未就绪")
	}
	cur := got.States["rel-1/0"]
	if cur.ProbeFailStreak != 1 || cur.ProbeDegradeStreak != 0 {
		t.Fatalf("取不到模型 id 只加失败计数，got %+v", cur)
	}
	if cur.ModelID != "" {
		t.Fatalf("没取到就不能写 modelID，got %q", cur.ModelID)
	}
	if f.probeHitsCount() != 0 {
		t.Fatal("拿不到模型 id 时不该发探测请求")
	}
	if !strings.Contains(res.Reason, "模型 id") {
		t.Fatalf("reason = %q, want mention 模型 id", res.Reason)
	}
}

// ---- PodIP 为空 ----

// 未降级且 PodIP 为空：等下一轮，不动计数（详细设计 5.2）。
func TestPodIPEmptyNotDegradedWaits(t *testing.T) {
	f := newFakeVLLM(t)
	_, port := f.addr()
	spec := testSpec(port)
	pod := newPod("uid-1", "rel-1", 0, "", port)

	st := readyState("uid-1")
	st.ProbeFailStreak = 1
	state := map[string]v1alpha1.ProbeState{"rel-1/0": st}

	got := mustProbe(t, &Prober1{}, []*corev1.Pod{pod}, spec, state)
	res := onlyResult(t, got)
	cur := got.States["rel-1/0"]

	if res.Ready {
		t.Fatal("PodIP 为空的 Pod 不能判可服务")
	}
	if cur.ProbeFailStreak != 1 || cur.ProbeDegradeStreak != 0 {
		t.Fatalf("等下一轮时计数不能动，got %+v", cur)
	}
	if f.probeHitsCount() != 0 || f.modelHitsCount() != 0 {
		t.Fatal("PodIP 为空时不该发请求")
	}
	if !strings.Contains(res.Reason, "PodIP") {
		t.Fatalf("reason = %q, want mention PodIP", res.Reason)
	}
}

// 已降级的位置在 PodIP 为空时按容器就绪判定，且 everSucceeded 必须为 true（详细设计 5.2）。
func TestPodIPEmptyDegradedUsesContainerReady(t *testing.T) {
	f := newFakeVLLM(t)
	_, port := f.addr()
	spec := testSpec(port)
	pod := newPod("uid-1", "rel-1", 0, "", port)

	st := readyState("uid-1")
	st.Degraded = true
	st.ProbeDegradeStreak = 10
	st.ProbeFailStreak = 4
	state := map[string]v1alpha1.ProbeState{"rel-1/0": st}

	got := mustProbe(t, &Prober1{}, []*corev1.Pod{pod}, spec, state)
	res := onlyResult(t, got)

	if !res.Ready {
		t.Fatalf("降级中且容器 Ready，应判可服务，reason=%q", res.Reason)
	}
	if !res.Degraded {
		t.Fatal("仍在降级中，ProbeResult.Degraded 要为 true")
	}
	cur := got.States["rel-1/0"]
	if cur.ProbeFailStreak != 4 || cur.ProbeDegradeStreak != 10 {
		t.Fatalf("容器就绪判定不改两个计数，got %+v", cur)
	}
}

// 降级中容器没就绪：判未就绪。
func TestPodIPEmptyDegradedContainerNotReady(t *testing.T) {
	f := newFakeVLLM(t)
	_, port := f.addr()
	spec := testSpec(port)
	pod := newPod("uid-1", "rel-1", 0, "", port)
	pod.Status.ContainerStatuses[0].Ready = false

	st := readyState("uid-1")
	st.Degraded = true
	state := map[string]v1alpha1.ProbeState{"rel-1/0": st}

	got := mustProbe(t, &Prober1{}, []*corev1.Pod{pod}, spec, state)
	if onlyResult(t, got).Ready {
		t.Fatal("降级中容器没就绪不能判可服务")
	}
}

// 降级判定必须带 everSucceeded：状态里 degraded 为 true 但没成功过也不能走容器就绪。
func TestPodIPEmptyDegradedWithoutEverSucceededWaits(t *testing.T) {
	f := newFakeVLLM(t)
	_, port := f.addr()
	spec := testSpec(port)
	pod := newPod("uid-1", "rel-1", 0, "", port)

	state := map[string]v1alpha1.ProbeState{"rel-1/0": {
		PodUID:  "uid-1",
		ModelID: "test-model",
		// Degraded 为 true 但 EverSucceeded 为 false：不满足详细设计 5.2 的降级前提。
		Degraded: true,
	}}

	got := mustProbe(t, &Prober1{}, []*corev1.Pod{pod}, spec, state)
	if onlyResult(t, got).Ready {
		t.Fatal("everSucceeded 为 false 时不能按容器就绪判可服务")
	}
}

// ---- 参与范围 ----

// deletionTimestamp 非空的 Pod 不参与探测，也不算可用副本（详细设计 5.2）。
func TestDeletionTimestampPodIsSkipped(t *testing.T) {
	f := newFakeVLLM(t)
	ip, port := f.addr()
	spec := testSpec(port)
	pod := newPod("uid-1", "rel-1", 0, ip, port)
	now := metav1.Now()
	pod.DeletionTimestamp = &now

	st := readyState("uid-1")
	state := map[string]v1alpha1.ProbeState{"rel-1/0": st}

	got := mustProbe(t, &Prober1{}, []*corev1.Pod{pod}, spec, state)

	if len(got.Results) != 0 {
		t.Fatalf("删除中的 Pod 不该有探测结论，got %+v", got.Results)
	}
	if got.States["rel-1/0"].ProbeFailStreak != 0 {
		t.Fatal("删除中的 Pod 不该被改状态")
	}
	if f.probeHitsCount() != 0 {
		t.Fatal("删除中的 Pod 不该发探测请求")
	}
}

// 标签/命名解不出位置的 Pod 跳过：调用方按「删 Pod 按 stable 版本重建」处理。
func TestUnmappablePodIsSkipped(t *testing.T) {
	f := newFakeVLLM(t)
	ip, port := f.addr()
	spec := testSpec(port)
	pod := newPod("uid-1", "rel-1", 0, ip, port)
	pod.Labels = nil

	got := mustProbe(t, &Prober1{}, []*corev1.Pod{pod}, spec, nil)

	if len(got.Results) != 0 {
		t.Fatalf("解不出位置的 Pod 应跳过，got %+v", got.Results)
	}
	if f.probeHitsCount() != 0 {
		t.Fatal("解不出位置的 Pod 不该发探测请求")
	}
}

// ---- 请求体与并发 ----

// chat 路径的请求体按 OpenAI 兼容格式构造（详细设计 5.2）。
func TestChatRequestShape(t *testing.T) {
	f := newFakeVLLM(t)
	ip, port := f.addr()
	spec := testSpec(port)
	pod := newPod("uid-1", "rel-1", 0, ip, port)

	mustProbe(t, &Prober1{}, []*corev1.Pod{pod}, spec, nil)

	small := smallestBody(t, f.bodies())
	var req map[string]any
	if err := json.Unmarshal(small, &req); err != nil {
		t.Fatalf("request body is not JSON: %v", err)
	}
	if req["model"] != "test-model" {
		t.Fatalf("model = %v, want test-model", req["model"])
	}
	if req["max_tokens"] != float64(1) {
		t.Fatalf("max_tokens = %v, want 1", req["max_tokens"])
	}
	if req["temperature"] != float64(0) {
		t.Fatalf("temperature = %v, want 0", req["temperature"])
	}
	if req["stream"] != false {
		t.Fatalf("stream = %v, want false", req["stream"])
	}
	msgs, ok := req["messages"].([]any)
	if !ok || len(msgs) == 0 {
		t.Fatalf("chat 路径必须用 messages 格式，got %v", req["messages"])
	}
	msg := msgs[0].(map[string]any)
	if msg["role"] != "user" {
		t.Fatalf("role = %v, want user", msg["role"])
	}
	if s, _ := msg["content"].(string); s == "" {
		t.Fatal("content 不能为空")
	}
	if _, hasPrompt := req["prompt"]; hasPrompt {
		t.Fatal("chat 路径不该带 prompt 字段")
	}
}

// completions 路径用 prompt 格式（详细设计 5.2）。
func TestCompletionsRequestShape(t *testing.T) {
	f := newFakeVLLM(t)
	ip, port := f.addr()
	spec := testSpec(port)
	spec.ReadinessPath = v1alpha1.ReadinessPathCompletions
	pod := newPod("uid-1", "rel-1", 0, ip, port)

	got := mustProbe(t, &Prober1{}, []*corev1.Pod{pod}, spec, nil)
	if !onlyResult(t, got).Ready {
		t.Fatalf("completions 路径也应能判可服务，reason=%q", onlyResult(t, got).Reason)
	}

	small := smallestBody(t, f.bodies())
	var req map[string]any
	if err := json.Unmarshal(small, &req); err != nil {
		t.Fatalf("request body is not JSON: %v", err)
	}
	if s, _ := req["prompt"].(string); s == "" {
		t.Fatalf("completions 路径必须用 prompt 格式，got %v", req)
	}
	if _, hasMessages := req["messages"]; hasMessages {
		t.Fatal("completions 路径不该带 messages 字段")
	}
}

// 探测二的文本每轮不同：最前面是 16 字节随机 nonce（详细设计 5.2）。
func TestProbeTextChangesEveryRound(t *testing.T) {
	f := newFakeVLLM(t)
	ip, port := f.addr()
	spec := testSpec(port)
	pod := newPod("uid-1", "rel-1", 0, ip, port)
	p := &Prober1{}

	first := mustProbe(t, p, []*corev1.Pod{pod}, spec, nil)
	mustProbe(t, p, []*corev1.Pod{pod}, spec, first.States)

	var long [][]byte
	for _, b := range f.bodies() {
		if len(b) > 1024 {
			long = append(long, b)
		}
	}
	if len(long) != 2 {
		t.Fatalf("want 2 long probe bodies (探测二), got %d", len(long))
	}
	if string(long[0]) == string(long[1]) {
		t.Fatal("探测二每轮要取不同片段并带随机 nonce，两轮请求体不能一模一样")
	}
	var req struct {
		Messages []struct {
			Content string `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(long[0], &req); err != nil || len(req.Messages) == 0 {
		t.Fatalf("探测二请求体解析失败: %v", err)
	}
	firstWord := strings.Fields(req.Messages[0].Content)[0]
	if len(firstWord) != 32 {
		t.Fatalf("16 字节 nonce 的十六进制应是 32 个字符，got %q", firstWord)
	}
}

// Pod 之间并发上限 4（详细设计 5.2、12.1）。
func TestPodConcurrencyLimited(t *testing.T) {
	f := newFakeVLLM(t)
	f.setDelay(20 * time.Millisecond)
	ip, port := f.addr()
	spec := testSpec(port)

	const n = 8
	pods := make([]*corev1.Pod, 0, n)
	for i := range int32(n) {
		pods = append(pods, newPod(fmt.Sprintf("uid-%d", i), "rel-1", i, ip, port))
	}

	got := mustProbe(t, &Prober1{}, pods, spec, nil)

	if len(got.Results) != n {
		t.Fatalf("want %d results, got %d", n, len(got.Results))
	}
	if max := f.maxConcurrent(); max > v1alpha1.MaxProbeConcurrency {
		t.Fatalf("Pod 间并发 = %d, 超过上限 %d", max, v1alpha1.MaxProbeConcurrency)
	}
}

// 单次超时 = max(4s, 2×readinessTTFTMillis)（详细设计 5.2）。
func TestProbeTimeoutFormula(t *testing.T) {
	cases := []struct {
		name string
		ms   int32
		want time.Duration
	}{
		{"阈值缺省按 2000 毫秒算", 0, 4 * time.Second},
		{"2 倍阈值小于 4 秒时取 4 秒", 1000, 4 * time.Second},
		{"2 倍阈值正好 4 秒", 2000, 4 * time.Second},
		{"2 倍阈值大于 4 秒时取 2 倍", 3000, 6 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := probeTimeout(v1alpha1.ModelRolloutSpec{ReadinessTTFTMillis: tc.ms})
			if got != tc.want {
				t.Fatalf("probeTimeout(%dms) = %v, want %v", tc.ms, got, tc.want)
			}
		})
	}

	// 显式覆盖（测试和小超时场景用）。
	p := &Prober1{Timeout: 123 * time.Millisecond}
	if got := p.timeoutFor(v1alpha1.ModelRolloutSpec{ReadinessTTFTMillis: 9000}); got != 123*time.Millisecond {
		t.Fatalf("explicit Timeout override ignored, got %v", got)
	}
}

func smallestBody(t *testing.T, bodies [][]byte) []byte {
	t.Helper()
	if len(bodies) == 0 {
		t.Fatal("no request body recorded")
	}
	small := bodies[0]
	for _, b := range bodies[1:] {
		if len(b) < len(small) {
			small = b
		}
	}
	return small
}

// performanceProbeEnabled=false 时只要求「200 且有 token」，不判首 token 延迟。
//
// 构造方式：探测二的 prompt 有 512 token，请求体明显更大，按 body 长度区分两次探测。
// 大的那次拖到阈值以上，小的立刻返回。
func TestPerformanceProbeDisabledOnlyRequiresToken(t *testing.T) {
	newServer := func(t *testing.T, slowSecondProbe bool) *httptest.Server {
		t.Helper()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/models" {
				_, _ = w.Write([]byte(`{"object":"list","data":[{"id":"m1"}]}`))
				return
			}
			body, _ := io.ReadAll(r.Body)
			if slowSecondProbe && len(body) > 1024 {
				time.Sleep(700 * time.Millisecond)
			}
			_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"ok"}}]}`))
		}))
		t.Cleanup(srv.Close)
		return srv
	}

	run := func(t *testing.T, srv *httptest.Server, performanceEnabled bool) ProbeResult {
		t.Helper()
		addr := srv.Listener.Addr().(*net.TCPAddr)
		ip, port := addr.IP.String(), int32(addr.Port)
		spec := testSpec(port)
		spec.ProbeInitialDelaySeconds = 0
		spec.ReadinessTTFTMillis = 500
		spec.PerformanceProbeEnabled = &performanceEnabled
		return onlyResult(t, mustProbe(t, &Prober1{}, []*corev1.Pod{newPod("uid-1", "rel-a", 0, ip, port)}, spec, nil))
	}

	// 门栏开着：探测二慢，判未就绪。
	srv := newServer(t, true)
	if res := run(t, srv, true); res.Ready {
		t.Fatalf("TTFT 超过阈值且门栏开着时不该就绪：%s", res.Reason)
	}

	// 门栏关掉：只要探测一拿到 token 就算就绪，探测二不再发。
	if res := run(t, srv, false); !res.Ready {
		t.Fatalf("关掉性能门栏后应当就绪，实际未就绪：%s", res.Reason)
	} else if res.TTFTMilli != 0 {
		t.Fatalf("关掉门栏时 TTFT 应记 0（本轮没测），实际 %d", res.TTFTMilli)
	}
}

// spec.runtime.model 写了就直接用，连 /v1/models 都不发。
//
// 多模型服务上这是唯一可靠的写法：/v1/models 的顺序由服务自己决定，
// 取第一个等于随机挑一个，请求会静默打到错的模型上。
func TestRuntimeModelSkipsDiscovery(t *testing.T) {
	f := newFakeVLLM(t)
	// 服务里其实有两个模型，但用户显式指定了，就不该再去问。
	f.setModelIDs("qwen-0.5b", "qwen-7b")
	ip, port := f.addr()

	spec := testSpec(port)
	spec.ProbeInitialDelaySeconds = 0
	spec.Runtime.Model = "qwen-7b"

	res := onlyResult(t, mustProbe(t, &Prober1{}, []*corev1.Pod{newPod("uid-1", "rel-a", 0, ip, port)}, spec, nil))
	if !res.Ready {
		t.Fatalf("应当就绪，实际未就绪：%s", res.Reason)
	}
	if got := f.modelHitsCount(); got != 0 {
		t.Fatalf("/v1/models 被访问了 %d 次，显式指定 model 时不该再发现", got)
	}

	// 请求体里的 model 必须是用户指定的那个。
	body := string(smallestBody(t, f.bodies()))
	if !strings.Contains(body, `"model":"qwen-7b"`) {
		t.Fatalf("请求体的 model 不是显式指定的值: %s", body)
	}
}

// 服务返回多个模型 id 且用户没指定时，必须报错并把改法写清楚，不能猜一个。
func TestMultipleModelIDsRequireExplicitModel(t *testing.T) {
	f := newFakeVLLM(t)
	f.setModelIDs("qwen-0.5b", "qwen-7b")
	ip, port := f.addr()

	spec := testSpec(port)
	spec.ProbeInitialDelaySeconds = 0

	res := onlyResult(t, mustProbe(t, &Prober1{}, []*corev1.Pod{newPod("uid-1", "rel-a", 0, ip, port)}, spec, nil))
	if res.Ready {
		t.Fatal("多模型且未指定 runtime.model 时不该判定就绪")
	}
	for _, want := range []string{"2 个模型", "qwen-0.5b", "qwen-7b", "spec.runtime.model"} {
		if !strings.Contains(res.Reason, want) {
			t.Fatalf("失败原因里缺 %q：%s", want, res.Reason)
		}
	}

	// 补上 model 之后同一轮就能过。
	spec.Runtime.Model = "qwen-0.5b"
	res = onlyResult(t, mustProbe(t, &Prober1{}, []*corev1.Pod{newPod("uid-1", "rel-a", 0, ip, port)}, spec, nil))
	if !res.Ready {
		t.Fatalf("指定 model 后应当就绪，实际未就绪：%s", res.Reason)
	}
}
