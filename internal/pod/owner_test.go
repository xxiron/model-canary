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

// 删 CR 要级联回收 Pod（详细设计 D58）。
//
// 之前 Pod 上没有 ownerReference，删 CR 之后 Pod 一直跑着占显卡，只能人工删。
// 实跑里连踩两次（改名前删旧 CR、删鉴权用例 CR），才补上这条。

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/xxiron/model-canary/api/v1alpha1"
)

func ownerTestRevision(release string) v1alpha1.ModelRevision {
	return v1alpha1.ModelRevision{
		Digest:       "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		ShortHash:    "0123456789ab",
		Release:      release,
		TemplateHash: "hash-" + release,
	}
}

func TestEnsureReplicasSetsOwnerReference(t *testing.T) {
	m, c := newManagerForTest(t)
	m.Owner = &v1alpha1.ModelCanary{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "demo",
			Namespace: "default",
			UID:       types.UID("cr-uid-1"),
		},
	}

	rev := ownerTestRevision("rel-owner")
	placements := []Placement{{Slot: v1alpha1.Slot{Release: rev.Release, Index: 0}, Node: "node-a"}}
	if err := m.EnsureReplicas(context.Background(), rev, testTemplate("img"), 1, placements); err != nil {
		t.Fatalf("EnsureReplicas: %v", err)
	}

	pods := listPods(t, c)
	if len(pods) != 1 {
		t.Fatalf("建了 %d 个 Pod，应为 1", len(pods))
	}
	refs := pods[0].OwnerReferences
	if len(refs) != 1 {
		t.Fatalf("ownerReferences = %v，应正好一条", refs)
	}
	ref := refs[0]
	if ref.Kind != "ModelCanary" || ref.Name != "demo" || ref.UID != types.UID("cr-uid-1") {
		t.Fatalf("ownerReference 不对: %+v", ref)
	}
	if ref.Controller == nil || !*ref.Controller {
		t.Fatalf("ownerReference 必须是 controller 型: %+v", ref)
	}
	if ref.APIVersion != v1alpha1.GroupVersion.String() {
		t.Fatalf("apiVersion = %q，应为 %q", ref.APIVersion, v1alpha1.GroupVersion.String())
	}
}

// 没设 Owner 时不写 ownerReference（单测/工具里不关心级联）。
func TestEnsureReplicasWithoutOwnerWritesNoReference(t *testing.T) {
	m, c := newManagerForTest(t)

	rev := ownerTestRevision("rel-noowner")
	placements := []Placement{{Slot: v1alpha1.Slot{Release: rev.Release, Index: 0}, Node: "node-a"}}
	if err := m.EnsureReplicas(context.Background(), rev, testTemplate("img"), 1, placements); err != nil {
		t.Fatalf("EnsureReplicas: %v", err)
	}
	pods := listPods(t, c)
	if len(pods) != 1 {
		t.Fatalf("建了 %d 个 Pod，应为 1", len(pods))
	}
	if len(pods[0].OwnerReferences) != 0 {
		t.Fatalf("没设 Owner 时不该写 ownerReference: %+v", pods[0].OwnerReferences)
	}
}
