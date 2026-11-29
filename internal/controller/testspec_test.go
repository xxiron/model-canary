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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)

// defaultSpec 返回一份字段齐全、能通过 webhook 校验的 spec。
// 测试里用它当基线，再按需改个别字段——不写全的话，超时判定会退到默认值，
// 让「我在测什么」变得不清楚。
func defaultSpec() v1alpha1.ModelRolloutSpec {
	tmpl := corev1.PodTemplateSpec{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "vllm",
				Image: "vllm/vllm-openai:v0.11.0",
				Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8000}},
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						corev1.ResourceName(v1alpha1.ResourceNvidiaGPU): resource.MustParse("1"),
					},
				},
			}},
		},
	}
	raw, err := jsonMarshal(&tmpl)
	if err != nil {
		panic(err)
	}

	return v1alpha1.ModelRolloutSpec{
		Replicas:                 1,
		Revision:                 "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		ModelMemoryBytes:         20 << 30,
		CapacityPolicy:           v1alpha1.CapacityPolicyFail,
		ConflictPolicy:           v1alpha1.ConflictPolicyAbort,
		RollbackReplicas:         1,
		ServicePort:              8000,
		ProgressDeadlineSeconds:  v1alpha1.DefaultProgressDeadlineSeconds,
		RolloutTimeoutSeconds:    v1alpha1.DefaultRolloutTimeoutSeconds,
		DeployDeadlineSeconds:    v1alpha1.DefaultDeployDeadlineSeconds,
		PendingTimeoutSeconds:    v1alpha1.DefaultPendingTimeoutSeconds,
		NotReadyTimeoutSeconds:   v1alpha1.DefaultNotReadyTimeoutSeconds,
		LoadTimeoutSeconds:       v1alpha1.DefaultLoadTimeoutSeconds,
		MaxRebuildAttempts:       v1alpha1.DefaultMaxRebuildAttempts,
		ReadinessPath:            v1alpha1.ReadinessPathChatCompletions,
		ReadinessTTFTMillis:      v1alpha1.DefaultReadinessTTFTMillis,
		TrafficShiftDelaySeconds: v1alpha1.DefaultTrafficShiftDelaySeconds,
		AutoRollback:             true,
		WarmupCount:              int32Ptr(v1alpha1.DefaultWarmupCount),
		FailedTTLSeconds:         v1alpha1.DefaultFailedTTLSeconds,
		Template:                 runtime.RawExtension{Raw: raw},
		Analysis: v1alpha1.AnalysisSpec{
			Duration:         v1alpha1.DefaultAnalysisDurationSeconds,
			FailureThreshold: v1alpha1.DefaultAnalysisFailureThreshold,
			Metrics: []v1alpha1.MetricRule{{
				Name:            v1alpha1.DefaultAnalysisMetricName,
				Unit:            v1alpha1.DefaultAnalysisMetricUnit,
				Threshold:       v1alpha1.DefaultAnalysisMetricThreshold,
				QuantilePercent: v1alpha1.DefaultAnalysisMetricQuantile,
			}},
		},
	}
}

// newTestCR 造一个带默认 spec 的 CR。
func newTestCR(name, namespace string) *v1alpha1.ModelRollout {
	return &v1alpha1.ModelRollout{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec:       defaultSpec(),
	}
}
