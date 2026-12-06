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

// 预热也要带 Bearer token：服务开了 --api-key 时，探测和预热是两类请求、
// 都得过鉴权。少了这一个头，表现是「预热连续失败三条」→ WarmupFailed → 回滚，
// 而日志里只有 401，看不出是凭据没传。

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/xxiron/model-canary/api/v1alpha1"
)

// stubTokens 返回固定 token 或错误。
type stubTokens struct {
	token string
	err   error
	// calls 记录被调用次数：一轮只该取一次，不是每个请求一次。
	calls int
}

func (s *stubTokens) Token(context.Context, string, string) (string, error) {
	s.calls++
	return s.token, s.err
}

// authRecorder 记录每个请求的 Authorization 头。
type authRecorder struct {
	mu     sync.Mutex
	auths  []string
	status int
}

func (r *authRecorder) record(h string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.auths = append(r.auths, h)
}

func (r *authRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.auths...)
}

func newAuthServer(t *testing.T) (*httptest.Server, *authRecorder) {
	t.Helper()
	rec := &authRecorder{status: http.StatusOK}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.record(r.Header.Get("Authorization"))
		w.WriteHeader(rec.status)
	}))
	t.Cleanup(srv.Close)
	return srv, rec
}

// 配了 authSecretRef 时，预热请求必须带 Authorization: Bearer <token>，
// 且一整轮只取一次 token。
func TestWarmSendsBearerToken(t *testing.T) {
	srv, rec := newAuthServer(t)
	pod := warmupPod("rel", 0, "uid-1", serverPort(t, srv))

	m, _ := newManagerForTest(t)
	tokens := &stubTokens{token: "s3cret"}
	m.AuthSecretRef = "qwen-token"
	m.Tokens = tokens

	if _, err := m.Warm(context.Background(), []*corev1.Pod{pod}, []string{"p0"}, 1, map[string]v1alpha1.WarmupState{}); err != nil {
		t.Fatalf("Warm: %v", err)
	}

	auths := rec.snapshot()
	if len(auths) == 0 {
		t.Fatal("没有收到任何预热请求")
	}
	for _, got := range auths {
		if got != "Bearer s3cret" {
			t.Fatalf("Authorization = %q，应为 Bearer s3cret", got)
		}
	}
	if tokens.calls != 1 {
		t.Fatalf("一轮应只取一次 token，实际 %d 次", tokens.calls)
	}
}

// 没配 authSecretRef 时不发 Authorization 头（有些网关见到空头会直接 401）。
func TestWarmOmitsAuthHeaderWithoutSecretRef(t *testing.T) {
	srv, rec := newAuthServer(t)
	pod := warmupPod("rel", 0, "uid-1", serverPort(t, srv))

	m, _ := newManagerForTest(t)
	m.Tokens = &stubTokens{token: "should-not-be-used"}

	if _, err := m.Warm(context.Background(), []*corev1.Pod{pod}, []string{"p0"}, 1, map[string]v1alpha1.WarmupState{}); err != nil {
		t.Fatalf("Warm: %v", err)
	}
	for _, got := range rec.snapshot() {
		if got != "" {
			t.Fatalf("没配 authSecretRef 时不该发 Authorization，实际 %q", got)
		}
	}
}

// 读不到 token 时 Warm 直接报错，不拿空 token 去撞 401：
// 否则故障现象会变成「预热失败」，掩盖掉真实原因（Secret 配错）。
func TestWarmFailsWhenTokenUnreadable(t *testing.T) {
	srv, rec := newAuthServer(t)
	pod := warmupPod("rel", 0, "uid-1", serverPort(t, srv))

	m, _ := newManagerForTest(t)
	m.AuthSecretRef = "missing"
	m.Tokens = &stubTokens{err: errors.New("Secret 不存在")}

	if _, err := m.Warm(context.Background(), []*corev1.Pod{pod}, []string{"p0"}, 1, map[string]v1alpha1.WarmupState{}); err == nil {
		t.Fatal("读不到 token 时应当报错")
	}
	if got := len(rec.snapshot()); got != 0 {
		t.Fatalf("读不到 token 时不该发请求，实际发了 %d 个", got)
	}
}
