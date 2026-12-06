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

// fakemodel 是一个 OpenAI 兼容 + Prometheus /metrics 的假模型服务，只用于 e2e 实跑。
//
// 它存在的理由：真 vLLM 要几十 GB 镜像和一块能用的卡，跑一次不容易复现。
// 但 operator 关心的接口只有四个：
//
//	GET  /v1/models            探测第一步取模型 id
//	POST /v1/chat/completions  探测一、探测二、预热
//	POST /v1/completions       同上（readinessPath 的另一条分支）
//	GET  /metrics              vllm:time_to_first_token_seconds 直方图，观察期采样
//
// 所以这里把这三件事做成可控的：
//   - LOAD_SECONDS：启动后前 N 秒返回 503，模拟「权重加载中」。探测会攒失败、
//     但 loadTimeoutSeconds 没到就不该杀 Pod —— 正好验证这段保护。
//   - SYNTH_TTFT_MS：因为没有真实请求压力，后台按 SYNTH_INTERVAL_MS 造观测点，
//     让 /metrics 的直方图在两次采样之间有差值。没有它观察期每个点都是
//     「区间内没有观测」，永远下不了结论。
//   - /admin/set 在运行中改这两项：把 TTFT 调高就能造出观察期不达标，
//     用来验证 autoRollback 是不是真的会回滚。
package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// histBounds 是直方图的上界，单位秒。刻意用 vLLM 的边界形状。
var histBounds = []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

func main() {
	// preStop 子命令：webhook 默认给容器注入 /bin/sh -c "sleep 5" 做优雅终止前的排空，
	// 但 scratch 镜像里没有 sh。这个镜像的模板显式把 preStop 写成 "/fakemodel prestop"，
	// 由进程自己睡两秒再退出。
	if len(os.Args) > 1 && os.Args[1] == "prestop" {
		time.Sleep(2 * time.Second)
		return
	}

	port := envInt("PORT", 8000)
	loadSeconds := envInt("LOAD_SECONDS", 0)
	tokenDelay := time.Duration(envInt("TOKEN_DELAY_MS", 150)) * time.Millisecond
	synthTTFT := time.Duration(envInt("SYNTH_TTFT_MS", 400)) * time.Millisecond
	synthInterval := time.Duration(envInt("SYNTH_INTERVAL_MS", 200)) * time.Millisecond

	s := &server{
		modelID:    envString("MODEL_ID", "fake-qwen2-7b"),
		tokenDelay: tokenDelay,
		ttftHist:   newHistogram(),
	}
	s.synthTTFT.Store(int64(synthTTFT))
	if loadSeconds > 0 {
		s.readyAt.Store(time.Now().Add(time.Duration(loadSeconds) * time.Second).UnixNano())
		log.Printf("模拟权重加载：前 %d 秒返回 503", loadSeconds)
	}

	// 后台造观测点：观察期按 10 秒差分直方图，没有请求就没有差值。
	go s.generateTraffic(synthInterval)

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/models", s.handleModels)
	mux.HandleFunc("/v1/chat/completions", s.handleChat)
	mux.HandleFunc("/v1/completions", s.handleCompletions)
	mux.HandleFunc("/metrics", s.handleMetrics)
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/admin/set", s.handleAdminSet)
	mux.HandleFunc("/admin/state", s.handleAdminState)

	// API_KEY 非空时按 OpenAI 的规矩校验 Authorization: Bearer <key>。
	// 用来实跑「服务开了 --api-key，operator 能不能带着 Secret 里的 token 过鉴权」。
	// /health 与 /admin/* 不校验：一个给探活，一个是调试口。
	var handler http.Handler = mux
	if apiKey := envString("API_KEY", ""); apiKey != "" {
		handler = requireBearer(apiKey, mux)
		log.Printf("已开启鉴权：/v1/* 需要 Authorization: Bearer <API_KEY>")
	}

	addr := fmt.Sprintf(":%d", port)
	log.Printf("fakemodel 监听 %s，模型 id=%s，单次生成延迟=%s", addr, s.modelID, tokenDelay)
	srv := &http.Server{Addr: addr, Handler: logRequests(handler), ReadHeaderTimeout: 10 * time.Second}
	if err := srv.ListenAndServe(); err != nil {
		log.Fatalf("监听失败: %v", err)
	}
}

// requireBearer 只对 /v1/* 校验 Bearer token。
func requireBearer(key string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/v1/") {
			if r.Header.Get("Authorization") != "Bearer "+key {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":{"message":"invalid api key","type":"invalid_request_error"}}`))
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// server 是全部可变状态。探测是并发的（MaxProbeConcurrency=4），所以要加锁。
type server struct {
	modelID    string
	tokenDelay time.Duration

	readyAt   atomic.Int64 // UnixNano；0 表示已就绪
	failing   atomic.Bool  // true 时推理接口返回 500，模拟服务端故障
	synthTTFT atomic.Int64 // 后台造观测点用的 TTFT（纳秒）

	mu       sync.Mutex
	ttftHist *histogram

	probes  atomic.Int64 // 收到的推理请求数
	warmups atomic.Int64 // 其中被判定为预热的（我们无法区分，用总请求数即可）
}

func (s *server) ready() bool {
	at := s.readyAt.Load()
	return at == 0 || time.Now().UnixNano() >= at
}

func (s *server) handleModels(w http.ResponseWriter, r *http.Request) {
	if !s.ready() {
		http.Error(w, `{"error":"model is loading"}`, http.StatusServiceUnavailable)
		return
	}
	writeJSON(w, map[string]any{
		"object": "list",
		"data": []map[string]any{{
			"id":       s.modelID,
			"object":   "model",
			"owned_by": "fake",
		}},
	})
}

func (s *server) handleChat(w http.ResponseWriter, r *http.Request) {
	s.infer(w, r, true)
}

func (s *server) handleCompletions(w http.ResponseWriter, r *http.Request) {
	s.infer(w, r, false)
}

// infer 模拟一次 max_tokens=1 的推理：先等 tokenDelay（就是 TTFT），再回响应。
func (s *server) infer(w http.ResponseWriter, r *http.Request, chat bool) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !s.ready() {
		http.Error(w, `{"error":"model is loading"}`, http.StatusServiceUnavailable)
		return
	}
	if s.failing.Load() {
		http.Error(w, `{"error":"injected failure"}`, http.StatusInternalServerError)
		return
	}

	s.probes.Add(1)
	time.Sleep(s.tokenDelay)
	// 真实推理也计入直方图；探测一/二本身不应该主导分布，所以记一个正常值。
	s.record(float64(s.tokenDelay.Seconds()))

	if chat {
		writeJSON(w, map[string]any{
			"id":      "chatcmpl-fake",
			"object":  "chat.completion",
			"created": time.Now().Unix(),
			"model":   s.modelID,
			"choices": []map[string]any{{
				"index":         0,
				"message":       map[string]any{"role": "assistant", "content": "Hello!"},
				"finish_reason": "stop",
			}},
			"usage": map[string]any{"prompt_tokens": 8, "completion_tokens": 1, "total_tokens": 9},
		})
		return
	}
	writeJSON(w, map[string]any{
		"id":      "cmpl-fake",
		"object":  "text_completion",
		"created": time.Now().Unix(),
		"model":   s.modelID,
		"choices": []map[string]any{{"index": 0, "text": "Hello!", "finish_reason": "stop"}},
		"usage":   map[string]any{"prompt_tokens": 8, "completion_tokens": 1, "total_tokens": 9},
	})
}

// generateTraffic 按固定间隔造一个观测点。interval 为 0 时关闭。
func (s *server) generateTraffic(interval time.Duration) {
	if interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for range ticker.C {
		if !s.ready() || s.failing.Load() {
			continue
		}
		s.record(float64(time.Duration(s.synthTTFT.Load()).Seconds()))
	}
}

func (s *server) record(seconds float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ttftHist.observe(seconds)
}

// handleMetrics 输出 Prometheus 文本格式。指标名与 vLLM 一致，
// 这样 CR 里 analysis.metrics 可以直接写 vllm:time_to_first_token_seconds。
func (s *server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	if !s.ready() {
		// 加载中的进程还没注册指标：观察期采到空响应就该判这个点无效。
		http.Error(w, "metrics not ready", http.StatusServiceUnavailable)
		return
	}

	s.mu.Lock()
	hist := s.ttftHist.snapshot()
	s.mu.Unlock()

	var b strings.Builder
	b.WriteString("# HELP vllm:time_to_first_token_seconds Histogram of time to first token in seconds.\n")
	b.WriteString("# TYPE vllm:time_to_first_token_seconds histogram\n")
	for i, bound := range hist.bounds {
		fmt.Fprintf(&b, "vllm:time_to_first_token_seconds_bucket{model_name=%q,le=%q} %d\n",
			s.modelID, trimFloat(bound), hist.cum[i])
	}
	fmt.Fprintf(&b, "vllm:time_to_first_token_seconds_bucket{model_name=%q,le=\"+Inf\"} %d\n", s.modelID, hist.count)
	fmt.Fprintf(&b, "vllm:time_to_first_token_seconds_sum{model_name=%q} %g\n", s.modelID, hist.sum)
	fmt.Fprintf(&b, "vllm:time_to_first_token_seconds_count{model_name=%q} %d\n", s.modelID, hist.count)
	b.WriteString("# HELP vllm:num_requests_running Number of requests currently running.\n")
	b.WriteString("# TYPE vllm:num_requests_running gauge\n")
	fmt.Fprintf(&b, "vllm:num_requests_running{model_name=%q} 0\n", s.modelID)
	b.WriteString("# HELP fakemodel_probe_requests_total Total inference requests served.\n")
	b.WriteString("# TYPE fakemodel_probe_requests_total counter\n")
	fmt.Fprintf(&b, "fakemodel_probe_requests_total %d\n", s.probes.Load())

	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = w.Write([]byte(b.String()))
}

// handleAdminSet 在运行中改模拟参数，用来造「观察期不达标」这类场景。
//
//	GET /admin/set?ttft_ms=5000     后台观测点改成 5 秒
//	GET /admin/set?fail=1           推理接口返回 500
//	GET /admin/set?ready_in=30      再过 30 秒才就绪
func (s *server) handleAdminSet(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	if v := q.Get("ttft_ms"); v != "" {
		ms, err := strconv.Atoi(v)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.synthTTFT.Store(int64(time.Duration(ms) * time.Millisecond))
		log.Printf("admin: 合成 TTFT 改为 %dms", ms)
	}
	if v := q.Get("fail"); v != "" {
		on := v == "1" || v == "true"
		s.failing.Store(on)
		log.Printf("admin: 注入故障=%v", on)
	}
	if v := q.Get("ready_in"); v != "" {
		sec, err := strconv.Atoi(v)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if sec <= 0 {
			s.readyAt.Store(0)
		} else {
			s.readyAt.Store(time.Now().Add(time.Duration(sec) * time.Second).UnixNano())
		}
		log.Printf("admin: 就绪时间改为 %d 秒后", sec)
	}
	writeJSON(w, map[string]any{"ok": true})
}

func (s *server) handleAdminState(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, map[string]any{
		"ready":          s.ready(),
		"failing":        s.failing.Load(),
		"ttft_ms":        time.Duration(s.synthTTFT.Load()).Milliseconds(),
		"probe_requests": s.probes.Load(),
		"token_delay_ms": s.tokenDelay.Milliseconds(),
	})
}

// histogram 是最小可用的累计直方图。
type histogram struct {
	bounds []float64
	cum    []int64
	count  int64
	sum    float64
}

func newHistogram() *histogram {
	return &histogram{bounds: histBounds, cum: make([]int64, len(histBounds))}
}

func (h *histogram) observe(seconds float64) {
	h.count++
	h.sum += seconds
	for i, bound := range h.bounds {
		if seconds <= bound {
			h.cum[i]++
		}
	}
}

type histSnapshot struct {
	bounds []float64
	cum    []int64
	count  int64
	sum    float64
}

func (h *histogram) snapshot() histSnapshot {
	return histSnapshot{
		bounds: append([]float64(nil), h.bounds...),
		cum:    append([]int64(nil), h.cum...),
		count:  h.count,
		sum:    h.sum,
	}
}

func trimFloat(v float64) string {
	s := strconv.FormatFloat(v, 'f', -1, 64)
	return s
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("写响应失败: %v", err)
	}
}

// logRequests 打印每条请求，Pod 日志里能直接看到探测、预热、采样各打了什么。
func logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/metrics" && r.URL.Path != "/admin/state" {
			log.Printf("%s %s from %s", r.Method, r.URL.Path, r.RemoteAddr)
		}
		next.ServeHTTP(w, r)
	})
}

func envString(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}
