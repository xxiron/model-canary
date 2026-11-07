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
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	modelrolloutv1alpha1 "github.com/sjx/model-rollout/api/v1alpha1"
	"github.com/sjx/model-rollout/internal/clock"
)

var _ = Describe("ModelRollout Controller", func() {
	Context("When reconciling a resource", func() {
		const (
			resourceName      = "test-resource"
			resourceNamespace = "default"
		)

		ctx := context.Background()

		typeNamespacedName := types.NamespacedName{
			Name:      resourceName,
			Namespace: resourceNamespace,
		}
		modelrollout := &modelrolloutv1alpha1.ModelRollout{}

		BeforeEach(func() {
			By("creating the custom resource for the Kind ModelRollout")
			err := k8sClient.Get(ctx, typeNamespacedName, modelrollout)
			if err != nil && errors.IsNotFound(err) {
				resource := NewSampleModelRollout(resourceName, resourceNamespace)
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}
		})

		AfterEach(func() {
			resource := &modelrolloutv1alpha1.ModelRollout{}
			err := k8sClient.Get(ctx, typeNamespacedName, resource)
			Expect(err).NotTo(HaveOccurred())

			By("Cleanup the specific resource instance ModelRollout")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())
		})

		It("should successfully reconcile the resource", func() {
			By("Reconciling the created resource")
			controllerReconciler := NewTestReconciler(k8sClient.Scheme(), k8sClient, clock.NewFake(NovFixedClock()))

			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
			// 骨架阶段只验证 watch/缓存链路能起来。阶段推进的用例在实现 4.1 之后再加。
		})
	})
})

// NewSampleModelRollout 造一个能通过 webhook 校验的最小 CR（详细设计 8.3 的校验链）。
func NewSampleModelRollout(name, namespace string) *modelrolloutv1alpha1.ModelRollout {
	tmpl, err := modelrolloutv1alpha1.RawPodTemplateSpec(&corev1.PodTemplateSpec{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "vllm",
				Image: "vllm/vllm-openai:latest",
				Ports: []corev1.ContainerPort{{
					Name:          "http",
					ContainerPort: modelrolloutv1alpha1.DefaultServicePort,
				}},
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						corev1.ResourceName(modelrolloutv1alpha1.ResourceNvidiaGPU): *resource.NewQuantity(1, resource.DecimalSI),
					},
				},
			}},
		},
	})
	if err != nil {
		panic(err)
	}

	return &modelrolloutv1alpha1.ModelRollout{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: modelrolloutv1alpha1.ModelRolloutSpec{
			Replicas:         1,
			Revision:         "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
			ModelMemoryBytes: 20 << 30,
			CapacityPolicy:   modelrolloutv1alpha1.CapacityPolicyFail,
			ConflictPolicy:   modelrolloutv1alpha1.ConflictPolicyAbort,
			RollbackReplicas: 1,
			ServicePort:      modelrolloutv1alpha1.DefaultServicePort,
			ReadinessPath:    modelrolloutv1alpha1.ReadinessPathChatCompletions,
			AutoRollback:     true,
			WarmupCount:      modelrolloutv1alpha1.DefaultWarmupCount,
			Template: *tmpl,

			Analysis: modelrolloutv1alpha1.AnalysisSpec{
				Duration:         modelrolloutv1alpha1.DefaultAnalysisDurationSeconds,
				FailureThreshold: modelrolloutv1alpha1.DefaultAnalysisFailureThreshold,
				Metrics: []modelrolloutv1alpha1.MetricRule{{
					Name:            modelrolloutv1alpha1.DefaultAnalysisMetricName,
					Unit:            modelrolloutv1alpha1.DefaultAnalysisMetricUnit,
					Threshold:       modelrolloutv1alpha1.DefaultAnalysisMetricThreshold,
					QuantilePercent: modelrolloutv1alpha1.DefaultAnalysisMetricQuantile,
				}},
			},
		},
	}
}
