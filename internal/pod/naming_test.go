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
	"testing"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)

// 这三个是详细设计 2.3 / 2.4 / 12.3 的命名与哈希规则，纯函数，不需要集群。

func TestPodName(t *testing.T) {
	got := PodName("qwen", "abc123def456", 3)
	want := "qwen-abc123def456-3"
	if got != want {
		t.Fatalf("PodName = %q, want %q", got, want)
	}
}

func TestRevisionShortHashIs12CharsAndStable(t *testing.T) {
	digest := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	a := RevisionShortHash(digest)
	b := RevisionShortHash(digest)
	if len(a) != 12 {
		t.Fatalf("short hash length = %d, want 12", len(a))
	}
	if a != b {
		t.Fatalf("short hash not stable: %q vs %q", a, b)
	}
	if a == RevisionShortHash(digest+"x") {
		t.Fatal("different digests must produce different short hashes")
	}
}

func TestReleaseDependsOnBothDigestAndTemplateHash(t *testing.T) {
	rel := Release("sha256:aaa", "tmpl-1")
	if len(rel) != 12 {
		t.Fatalf("release length = %d, want 12", len(rel))
	}
	// 只换模板也要能发布：权重不变时 release 必须变（详细设计 2.3 末段）。
	if rel == Release("sha256:aaa", "tmpl-2") {
		t.Fatal("release must change when template-hash changes")
	}
	// 权重变了也要变。
	if rel == Release("sha256:bbb", "tmpl-1") {
		t.Fatal("release must change when digest changes")
	}
	// 同样输入必须稳定，D75 自愈重算要能算回同一个值。
	if rel != Release("sha256:aaa", "tmpl-1") {
		t.Fatal("release must be stable for the same inputs")
	}
}

func TestSlotOf(t *testing.T) {
	pod := podForTest("qwen-abc123def456-2", map[string]string{
		v1alpha1.LabelRelease: "abc123def456",
	})
	slot, ok := SlotOf(pod)
	if !ok {
		t.Fatal("SlotOf failed on a well-formed pod")
	}
	if slot.Release != "abc123def456" || slot.Index != 2 {
		t.Fatalf("slot = %+v, want {abc123def456 2}", slot)
	}

	// 缺 release 标签要判失败，调用方按「标签被改坏」处理。
	if _, ok := SlotOf(podForTest("qwen-abc123def456-2", nil)); ok {
		t.Fatal("SlotOf must fail when the release label is missing")
	}
	// 名字后缀不是数字也要判失败。
	if _, ok := SlotOf(podForTest("qwen-abc123def456-x", map[string]string{
		v1alpha1.LabelRelease: "abc123def456",
	})); ok {
		t.Fatal("SlotOf must fail when the pod name suffix is not an index")
	}
}
