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

package controller

import (
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/xxiron/model-cutover/api/v1alpha1"
	"github.com/xxiron/model-cutover/internal/clock"
)

// uniqueName 生成每个用例独立的 CR 名。
//
// envtest 里没有 GC 控制器：即使删掉 CR，带 ownerReference 的 Service 也会残留一会儿，
// 同名重跑会被归属校验挡住，所以用例之间必须用不同的名字。
func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
}

var _ = Describe("ModelCutover 首个发布", func() {
	var (
		modelCutover *v1alpha1.ModelCutover
		reconciler   *Reconciler
		request      ctrl.Request
	)

	BeforeEach(func() {
		modelCutover = testCR()
		modelCutover.Name = uniqueName("envtest-demo")
		modelCutover.ResourceVersion = ""
		Expect(k8sClient.Create(testContext, modelCutover)).To(Succeed())

		reconciler = newTestReconciler(k8sClient, clock.NewFake(testNow()), stubVerifier{})
		request = ctrl.Request{NamespacedName: types.NamespacedName{
			Namespace: modelCutover.Namespace,
			Name:      modelCutover.Name,
		}}
	})

	AfterEach(func() {
		_ = k8sClient.Delete(testContext, modelCutover)
	})

	// reconcileOnce 跑一轮调谐并忽略 RequeueAfter：envtest 里没有 manager 循环。
	reconcileOnce := func() {
		_, err := reconciler.Reconcile(testContext, request)
		Expect(err).NotTo(HaveOccurred())
	}

	loadStatus := func() *v1alpha1.ModelCutover {
		current := &v1alpha1.ModelCutover{}
		Expect(k8sClient.Get(testContext, request.NamespacedName, current)).To(Succeed())
		return current
	}

	It("先持久化操作，再创建 Service 与候选 Deployment", func() {
		By("第一轮：受理操作，不产生资源")
		reconcileOnce()

		accepted := loadStatus()
		Expect(accepted.Status.Operation).NotTo(BeNil(), "受理后必须持久化 operation")
		Expect(accepted.Status.Operation.Result).To(BeEmpty(), "受理阶段还没有结果")
		Expect(accepted.Status.LastAttempt).NotTo(BeNil())
		Expect(accepted.Status.Phase).To(Equal(v1alpha1.PhaseUpdating))

		deploymentKey := types.NamespacedName{
			Namespace: modelCutover.Namespace,
			Name:      modelCutover.Name + "-" + accepted.Status.Operation.Target.Release,
		}
		missing := &appsv1.Deployment{}
		Expect(apierrors.IsNotFound(
			k8sClient.Get(testContext, deploymentKey, missing),
		)).To(BeTrue(), "受理那一轮不能创建 Deployment")

		By("第二轮：创建稳定 Service 与候选 Deployment")
		reconcileOnce()

		service := &corev1.Service{}
		Expect(k8sClient.Get(testContext, types.NamespacedName{
			Namespace: modelCutover.Namespace,
			Name:      modelCutover.Name,
		}, service)).To(Succeed())
		Expect(service.Spec.Selector[v1alpha1.LabelRelease]).To(Equal("reserved-no-release"),
			"候选验收前入口不能接流")

		deployment := &appsv1.Deployment{}
		Expect(k8sClient.Get(testContext, deploymentKey, deployment)).To(Succeed())
		Expect(deployment.Labels[v1alpha1.LabelRelease]).To(Equal(accepted.Status.Operation.Target.Release))
		Expect(deployment.Annotations[v1alpha1.AnnotationTemplateHash]).
			To(Equal(accepted.Status.Operation.Target.TemplateHash))
		Expect(deployment.Spec.Selector.MatchLabels[v1alpha1.LabelRelease]).
			To(Equal(accepted.Status.Operation.Target.Release))
	})

	It("候选未就绪时保持等待，不改入口", func() {
		reconcileOnce() // 受理
		reconcileOnce() // 创建资源

		current := loadStatus()
		Expect(current.Status.Operation).NotTo(BeNil())
		Expect(current.Status.Operation.SwitchedAt).To(BeNil(), "候选没就绪时不能切流")

		service := &corev1.Service{}
		Expect(k8sClient.Get(testContext, types.NamespacedName{
			Namespace: modelCutover.Namespace,
			Name:      modelCutover.Name,
		}, service)).To(Succeed())
		Expect(service.Spec.Selector[v1alpha1.LabelRelease]).To(Equal("reserved-no-release"))
	})
})

var _ = Describe("ModelCutover 归属校验", func() {
	It("不接管不归本 CR 管理的 Service", func() {
		modelCutover := testCR()
		modelCutover.Name = uniqueName("envtest-foreign")
		modelCutover.ResourceVersion = ""
		Expect(k8sClient.Create(testContext, modelCutover)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(testContext, modelCutover) })

		reconciler := newTestReconciler(k8sClient, clock.NewFake(testNow()), stubVerifier{})
		request := ctrl.Request{NamespacedName: types.NamespacedName{
			Namespace: modelCutover.Namespace,
			Name:      modelCutover.Name,
		}}
		_, err := reconciler.Reconcile(testContext, request)
		Expect(err).NotTo(HaveOccurred())
		_, err = reconciler.Reconcile(testContext, request)
		Expect(err).NotTo(HaveOccurred())

		current := &v1alpha1.ModelCutover{}
		Expect(k8sClient.Get(testContext, request.NamespacedName, current)).To(Succeed())
		Expect(current.Status.Operation).NotTo(BeNil())

		// 把受管 Service 的 owner 改成别人的 UID，下一轮应阻断而不是继续推进。
		service := &corev1.Service{}
		Expect(k8sClient.Get(testContext, types.NamespacedName{
			Namespace: modelCutover.Namespace,
			Name:      modelCutover.Name,
		}, service)).To(Succeed())
		service.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: v1alpha1.GroupVersion.String(),
			Kind:       "ModelCutover",
			Name:       "another",
			UID:        types.UID("another-uid"),
		}}
		Expect(k8sClient.Update(testContext, service)).To(Succeed())

		_, err = reconciler.Reconcile(testContext, request)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(testContext, request.NamespacedName, current)).To(Succeed())
		Expect(current.Status.Phase).To(Equal(v1alpha1.PhaseBlocked))
		Expect(current.Status.Reason).To(Equal(v1alpha1.ReasonOwnershipDrift))
	})
})
