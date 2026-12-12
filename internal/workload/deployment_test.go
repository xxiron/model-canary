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

package workload

import (
	"context"
	"errors"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/xxiron/model-cutover/api/v1alpha1"
)

// testRequest 返回一份创建请求。
func testRequest() Request {
	return Request{
		CRName:         "demo",
		Namespace:      "default",
		OwnerUID:       types.UID("uid-demo"),
		OperationID:    "op-1",
		Release:        "release-a",
		RevisionDigest: "sha256:abc",
		TemplateHash:   "hash-a",
		Replicas:       2,
		PodTemplate: &corev1.PodTemplateSpec{
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:  "engine",
					Image: "example/engine:1",
					Ports: []corev1.ContainerPort{{
						Name:          v1alpha1.ServingPortName,
						ContainerPort: 8000,
					}},
				}},
			},
		},
	}
}

// testScheme 返回带内置类型与本项目 API 的 scheme。
func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("注册内置类型失败: %v", err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("注册项目 API 失败: %v", err)
	}
	return scheme
}

// TestBuildShapesDeployment 验证 Deployment 的名称、归属、标签与规模。
func TestBuildShapesDeployment(t *testing.T) {
	request := testRequest()
	deployment := Build(request)

	if deployment.Name != "demo-release-a" {
		t.Fatalf("名称应为 demo-release-a，实际 %q", deployment.Name)
	}
	if deployment.Namespace != "default" {
		t.Fatalf("namespace 应为 default，实际 %q", deployment.Namespace)
	}
	if deployment.Spec.Replicas == nil || *deployment.Spec.Replicas != 2 {
		t.Fatalf("副本应为 2，实际 %v", deployment.Spec.Replicas)
	}
	if deployment.Spec.Selector.MatchLabels[v1alpha1.LabelRelease] != "release-a" {
		t.Fatal("selector 必须固定匹配 release")
	}
	if deployment.Annotations[v1alpha1.AnnotationTemplateHash] != "hash-a" {
		t.Fatal("必须记录 template-hash 注解")
	}
	if deployment.Spec.Template.Labels[v1alpha1.LabelRelease] != "release-a" {
		t.Fatal("Pod 模板必须带 release 标签")
	}
	if deployment.Spec.Template.Annotations[v1alpha1.AnnotationOperationID] != "op-1" {
		t.Fatal("Pod 模板必须带 operation ID 注解")
	}

	var controller *metav1.OwnerReference
	for i := range deployment.OwnerReferences {
		if deployment.OwnerReferences[i].UID == request.OwnerUID {
			controller = &deployment.OwnerReferences[i]
		}
	}
	if controller == nil || controller.Kind != "ModelCutover" {
		t.Fatal("Deployment 必须由 CR 作为 controller owner")
	}
}

// TestEnsureRejectsForeignDeployment 验证不接管他人的同名 Deployment。
func TestEnsureRejectsForeignDeployment(t *testing.T) {
	foreign := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "demo-release-a", Namespace: "default"},
	}
	manager := &Manager{
		Client: fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(foreign).Build(),
	}

	_, err := manager.Ensure(context.Background(), testRequest())
	if !errors.Is(err, ErrOwnershipConflict) {
		t.Fatalf("期望归属冲突，实际 %v", err)
	}
}

// TestEnsureDetectsContentDrift 验证内容漂移被识别而不是被静默覆盖。
func TestEnsureDetectsContentDrift(t *testing.T) {
	request := testRequest()
	existing := Build(request)
	existing.Annotations[v1alpha1.AnnotationTemplateHash] = "other-hash"

	manager := &Manager{
		Client: fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(existing).Build(),
	}

	_, err := manager.Ensure(context.Background(), request)
	if !errors.Is(err, ErrContentDrift) {
		t.Fatalf("期望内容漂移，实际 %v", err)
	}
}

// TestScaleSkipsWhenUnchanged 验证副本一致时不写 apiserver。
func TestScaleSkipsWhenUnchanged(t *testing.T) {
	request := testRequest()
	deployment := Build(request)

	// 没有任何对象也能成功：说明没有发起 Update。
	manager := &Manager{Client: fake.NewClientBuilder().WithScheme(testScheme(t)).Build()}
	if err := manager.Scale(context.Background(), deployment, 2); err != nil {
		t.Fatalf("副本一致时不应失败: %v", err)
	}
}

// TestDeploymentName 验证命名规则。
func TestDeploymentName(t *testing.T) {
	if got := DeploymentName("demo", "abc123"); got != "demo-abc123" {
		t.Fatalf("命名不符：%q", got)
	}
}
