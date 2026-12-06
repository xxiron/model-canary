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

// 探测要带 Bearer token：服务开 --api-key 时，没有 token 的探测永远是 401，
// Pod 永远拿不到 gate，发布必然回滚。这里钉住三件事：
//   1. 配了 authSecretRef 就带 token；
//   2. 没配就不带（不能发空的 Authorization）；
//   3. 读不到 token 是**配置错误**，不是某个 Pod 的探测失败——不能记进失败计数。

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/xxiron/model-canary/api/v1alpha1"
)

type stubTokens struct {
	token string
	err   error
	mu    sync.Mutex
	calls int
}

func (s *stubTokens) Token(context.Context, string, string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	return s.token, s.err
}

// authVLLM 是要求 Bearer token 的假服务。
func authVLLM(t *testing.T, require string) (*httptest.Server, *int) {
	t.Helper()
	requests := 0
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests++
		mu.Unlock()

		if require != "" && r.Header.Get("Authorization") != "Bearer "+require {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"invalid api key"}`))
			return
		}
		if r.URL.Path == "/v1/models" {
			_, _ = w.Write([]byte(`{"object":"list","data":[{"id":"auth-model"}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"ok"}}]}`))
	}))
	t.Cleanup(srv.Close)
	return srv, &requests
}

func authSpec(t *testing.T, srv *httptest.Server) (v1alpha1.ModelCanarySpec, string, int32) {
	t.Helper()
	addr := srv.Listener.Addr().(*net.TCPAddr)
	ip, port := addr.IP.String(), int32(addr.Port)
	spec := testSpec(port)
	spec.ProbeInitialDelaySeconds = 0
	return spec, ip, port
}

// 配了 authSecretRef：探测请求带 token，能过鉴权，判就绪。
func TestProbeSendsBearerToken(t *testing.T) {
	srv, _ := authVLLM(t, "s3cret")
	spec, ip, port := authSpec(t, srv)
	spec.Runtime.AuthSecretRef = "qwen-token"

	tokens := &stubTokens{token: "s3cret"}
	p := &Prober1{Tokens: tokens}
	res := onlyResult(t, mustProbe(t, p, []*corev1.Pod{newPod("uid-1", "rel-a", 0, ip, port)}, spec, nil))
	if !res.Ready {
		t.Fatalf("带 token 时应判就绪，实际未就绪：%s", res.Reason)
	}
	if tokens.calls != 1 {
		t.Fatalf("一轮应只取一次 token，实际 %d 次", tokens.calls)
	}
}

// 没配 authSecretRef：不发 Authorization，服务按 401 回应，判未就绪。
func TestProbeWithoutTokenGets401(t *testing.T) {
	srv, _ := authVLLM(t, "s3cret")
	spec, ip, port := authSpec(t, srv)

	res := onlyResult(t, mustProbe(t, &Prober1{}, []*corev1.Pod{newPod("uid-1", "rel-a", 0, ip, port)}, spec, nil))
	if res.Ready {
		t.Fatal("没有 token 时不该判就绪")
	}
	if !strings.Contains(res.Reason, "401") {
		t.Fatalf("失败原因里应出现 401，实际：%s", res.Reason)
	}
}

// 读不到 token：ProbeAll 返回错误，且不把失败记到 Pod 头上。
//
// 记进去的话，Secret 配错会让所有 Pod 攒满失败计数 → 触发重建，
// 现象会变成「Pod 一直被删」，和「Secret 读不到」完全对不上。
func TestProbeTokenErrorSurfacesAsError(t *testing.T) {
	srv, _ := authVLLM(t, "s3cret")
	spec, ip, port := authSpec(t, srv)
	spec.Runtime.AuthSecretRef = "missing"

	p := &Prober1{Tokens: &stubTokens{err: errors.New("Secret 不存在")}}
	pods := []*corev1.Pod{newPod("uid-1", "rel-a", 0, ip, port)}

	state := map[string]v1alpha1.ProbeState{}
	result, err := p.ProbeAll(context.Background(), pods, spec, state)
	if err == nil {
		t.Fatal("读不到 token 时 ProbeAll 应当返回错误")
	}
	if !strings.Contains(err.Error(), "Secret 不存在") {
		t.Fatalf("错误应带上原始原因，实际：%v", err)
	}
	for key, st := range result.States {
		if st.ProbeFailStreak != 0 || st.ProbeDegradeStreak != 0 {
			t.Fatalf("配置错误不该记进探测计数：%s -> %+v", key, st)
		}
	}
}
