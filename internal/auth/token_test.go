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

package auth

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/xxiron/model-cutover/api/v1alpha1"
)

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatalf("scheme: %v", err)
	}
	return s
}

func secret(name, token string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "llm"},
		Data:       map[string][]byte{v1alpha1.AuthTokenKey: []byte(token)},
	}
}

// countingReader 数 Get 次数，用来验证缓存真的命中。
type countingReader struct {
	client.Reader
	calls atomic.Int32
}

func (c *countingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	c.calls.Add(1)
	return c.Reader.Get(ctx, key, obj, opts...)
}

// 没配 authSecretRef 时返回空串、不读集群。
func TestTokenSkipsWhenNoSecretRef(t *testing.T) {
	src := &FromSecret{Reader: fake.NewClientBuilder().WithScheme(testScheme(t)).Build()}
	token, err := src.Token(context.Background(), "llm", "")
	if err != nil {
		t.Fatalf("没配 Secret 时不该报错: %v", err)
	}
	if token != "" {
		t.Fatalf("没配 Secret 时应返回空串，实际 %q", token)
	}
}

// 正常读到 token，且 TTL 内走缓存。
func TestTokenReadsSecretAndCaches(t *testing.T) {
	base := time.Unix(1000, 0)
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(secret("qwen-token", "s3cret")).Build()
	reader := &countingReader{Reader: c}
	now := base
	src := &FromSecret{Reader: reader, TTL: time.Minute, Now: func() time.Time { return now }}

	for range 3 {
		token, err := src.Token(context.Background(), "llm", "qwen-token")
		if err != nil {
			t.Fatalf("读 token 失败: %v", err)
		}
		if token != "s3cret" {
			t.Fatalf("token = %q，应为 s3cret", token)
		}
	}
	if got := reader.calls.Load(); got != 1 {
		t.Fatalf("TTL 内应该只读一次 Secret，实际读了 %d 次", got)
	}

	// 过期后重新读。
	now = base.Add(2 * time.Minute)
	if _, err := src.Token(context.Background(), "llm", "qwen-token"); err != nil {
		t.Fatalf("过期后读取失败: %v", err)
	}
	if got := reader.calls.Load(); got != 2 {
		t.Fatalf("TTL 过期后应重新读，实际 %d 次", got)
	}
}

// Secret 不存在 / 键缺失 / 值为空，都要报错——静默返回空串会让问题变成「一直 401」。
func TestTokenReportsUnusableSecret(t *testing.T) {
	t.Run("Secret 不存在", func(t *testing.T) {
		c := fake.NewClientBuilder().WithScheme(testScheme(t)).Build()
		src := &FromSecret{Reader: c}
		_, err := src.Token(context.Background(), "llm", "missing")
		if err == nil {
			t.Fatal("Secret 不存在时应当报错")
		}
		if !strings.Contains(err.Error(), "missing") {
			t.Fatalf("错误里应提到 Secret 名: %v", err)
		}
	})

	t.Run("没有 token 键", func(t *testing.T) {
		bad := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "bad", Namespace: "llm"},
			Data:       map[string][]byte{"other": []byte("x")},
		}
		c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(bad).Build()
		src := &FromSecret{Reader: c}
		_, err := src.Token(context.Background(), "llm", "bad")
		if err == nil {
			t.Fatal("缺 token 键时应当报错")
		}
		if !strings.Contains(err.Error(), v1alpha1.AuthTokenKey) {
			t.Fatalf("错误里应提到键名 %q: %v", v1alpha1.AuthTokenKey, err)
		}
	})

	t.Run("没注入 Reader", func(t *testing.T) {
		src := &FromSecret{}
		_, err := src.Token(context.Background(), "llm", "x")
		if err == nil || !strings.Contains(err.Error(), "Secret") {
			t.Fatalf("没注入 Reader 时应当报错，实际 %v", err)
		}
	})
}

// 空 token 不缓存：Secret 刚建出来还没写数据时，不能把它钉住一分钟。
func TestTokenDoesNotCacheEmptyValue(t *testing.T) {
	base := time.Unix(1000, 0)
	now := base
	empty := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "later", Namespace: "llm"},
		Data:       map[string][]byte{},
	}
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(empty).Build()
	src := &FromSecret{Reader: c, TTL: time.Minute, Now: func() time.Time { return now }}

	if _, err := src.Token(context.Background(), "llm", "later"); err == nil {
		t.Fatal("空值应当报错")
	}

	// 补上内容后立刻生效，不用等 TTL。
	var got corev1.Secret
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "llm", Name: "later"}, &got); err != nil {
		t.Fatalf("读 Secret: %v", err)
	}
	if got.Data == nil {
		got.Data = map[string][]byte{}
	}
	got.Data[v1alpha1.AuthTokenKey] = []byte("now-ready")
	if err := c.Update(context.Background(), &got); err != nil {
		t.Fatalf("更新 Secret: %v", err)
	}

	token, err := src.Token(context.Background(), "llm", "later")
	if err != nil {
		t.Fatalf("补上内容后应当成功: %v", err)
	}
	if token != "now-ready" {
		t.Fatalf("token = %q，应为 now-ready", token)
	}
}

// 编译期断言：FromSecret 满足 TokenSource。
var _ TokenSource = (*FromSecret)(nil)

// 保证 errors 包被用到（错误链断言留在这里，将来包 error 时用得上）。
var _ = errors.Is
