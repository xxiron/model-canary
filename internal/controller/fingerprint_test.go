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
	"encoding/json"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)

// spec 指纹是详细设计 12.3 的第一套哈希，只覆盖 revision 和 template 两个字段。
//
// 它的用途是判「要不要发布」。判错的两种后果都很贵：
//   - 覆盖多了（比如把 replicas 算进来）：扩容会被当成发布，先按新副本数把旧版本扩容，
//     把 surge 需要的那份显存吃掉，进 Preflight 必然判不够；
//   - 覆盖少了（比如漏了 template 里的资源限制）：换了镜像却不发布。

func TestSpecFingerprintCoversRevision(t *testing.T) {
	fa, fb := mustFingerprint(t, specOf("sha256:aaa", "vllm:v1"), specOf("sha256:bbb", "vllm:v1"))
	if fa == fb {
		t.Fatal("changing revision must change the fingerprint")
	}
}

func TestSpecFingerprintCoversTemplate(t *testing.T) {
	fa, fb := mustFingerprint(t, specOf("sha256:aaa", "vllm:v1"), specOf("sha256:aaa", "vllm:v2"))
	if fa == fb {
		t.Fatal("changing the template image must change the fingerprint")
	}
}

// 这是最关键的一条：replicas 不进指纹（详细设计 12.3）。
// replicas 单独用 status.observedReplicas 比对，两个维度分开判。
func TestSpecFingerprintIgnoresReplicas(t *testing.T) {
	a := specOf("sha256:aaa", "vllm:v1")
	a.Replicas = 2
	b := specOf("sha256:aaa", "vllm:v1")
	b.Replicas = 7

	fa, fb := mustFingerprint(t, a, b)
	if fa != fb {
		t.Fatalf("replicas must NOT be part of the fingerprint: %q vs %q", fa, fb)
	}
}

// 只影响 Service 的字段同样不进指纹（详细设计 12.3 点名 servicePort）。
func TestSpecFingerprintIgnoresServiceOnlyFields(t *testing.T) {
	a := specOf("sha256:aaa", "vllm:v1")
	b := specOf("sha256:aaa", "vllm:v1")
	b.ServicePort = 9000
	b.ReadinessPath = v1alpha1.ReadinessPathCompletions

	fa, fb := mustFingerprint(t, a, b)
	if fa != fb {
		t.Fatalf("service-only fields must NOT be part of the fingerprint: %q vs %q", fa, fb)
	}
}

// 超时 / 判据这类字段也不该触发发布。
func TestSpecFingerprintIgnoresTuningFields(t *testing.T) {
	a := specOf("sha256:aaa", "vllm:v1")
	b := specOf("sha256:aaa", "vllm:v1")
	b.ProgressDeadlineSeconds = 1
	b.Analysis.Duration = 90
	b.WarmupCount = int32Ptr(0)
	b.AutoRollback = false

	fa, fb := mustFingerprint(t, a, b)
	if fa != fb {
		t.Fatalf("tuning fields must NOT be part of the fingerprint: %q vs %q", fa, fb)
	}
}

func TestSpecFingerprintIs64HexChars(t *testing.T) {
	f, err := SpecFingerprint(specOf("sha256:aaa", "vllm:v1"))
	if err != nil {
		t.Fatal(err)
	}
	if len(f) != 64 {
		t.Fatalf("fingerprint length = %d, want 64", len(f))
	}
	for _, c := range f {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			t.Fatalf("fingerprint %q must be lowercase hex", f)
		}
	}
}

// 同样的输入必须算出同样的值，且与 template 里 map 的书写顺序无关：
// lastFailedFingerprint 存的是上一轮的值，这轮要能算回同一个才能比出结果。
func TestSpecFingerprintIsStable(t *testing.T) {
	a := specWithLabels(map[string]string{"b": "2", "a": "1"})
	b := specWithLabels(map[string]string{"a": "1", "b": "2"})

	fa, fb := mustFingerprint(t, a, b)
	if fa != fb {
		t.Fatalf("map order must not affect the fingerprint: %q vs %q", fa, fb)
	}
}

// template 里的资源限制变了（比如 CPU 限制调整）必须触发发布。
func TestSpecFingerprintCoversResourceLimits(t *testing.T) {
	a := specOf("sha256:aaa", "vllm:v1")

	tmpl := baseSpecTemplate("vllm:v1")
	tmpl.Spec.Containers[0].Resources.Limits[corev1.ResourceCPU] = resource.MustParse("16")
	b := specOf("sha256:aaa", "vllm:v1")
	b.Template = rawTemplate(t, tmpl)

	fa, fb := mustFingerprint(t, a, b)
	if fa == fb {
		t.Fatal("resource limits must be part of the fingerprint")
	}
}

// SameSpec 是比较入口，语义要与指纹一致。
func TestSameSpec(t *testing.T) {
	same, err := SameSpec(specOf("sha256:aaa", "vllm:v1"), specOf("sha256:aaa", "vllm:v1"))
	if err != nil {
		t.Fatal(err)
	}
	if !same {
		t.Fatal("identical specs must compare equal")
	}

	same, err = SameSpec(specOf("sha256:aaa", "vllm:v1"), specOf("sha256:ccc", "vllm:v1"))
	if err != nil {
		t.Fatal(err)
	}
	if same {
		t.Fatal("different revisions must compare unequal")
	}
}

// EngineFingerprint 是 Pod 上能独立重算的那一套，原像和截断都跟 spec 指纹不同。
// 详细设计 12.3 明确：不要把 release 说成 spec 指纹的截断。
func TestEngineFingerprintDiffersFromSpecFingerprint(t *testing.T) {
	digest := "sha256:aaa"
	spec := specOf(digest, "vllm:v1")

	sf, err := SpecFingerprint(spec)
	if err != nil {
		t.Fatal(err)
	}
	ef := EngineFingerprint(digest, "template-hash-value")
	if sf == ef {
		t.Fatal("engine fingerprint and spec fingerprint are different hashes, must not collide")
	}
	if len(ef) != 64 {
		t.Fatalf("engine fingerprint length = %d, want 64", len(ef))
	}
}

// ---- helpers ----

func mustFingerprint(t *testing.T, a, b v1alpha1.ModelRolloutSpec) (string, string) {
	t.Helper()
	fa, err := SpecFingerprint(a)
	if err != nil {
		t.Fatalf("SpecFingerprint(a) error = %v", err)
	}
	fb, err := SpecFingerprint(b)
	if err != nil {
		t.Fatalf("SpecFingerprint(b) error = %v", err)
	}
	return fa, fb
}

// specOf 造一份最小 spec，模板只带一个容器和一个镜像。
func specOf(revision, image string) v1alpha1.ModelRolloutSpec {
	s := v1alpha1.ModelRolloutSpec{
		Replicas:         1,
		Revision:         revision,
		ModelMemoryBytes: 20 << 30,
		ServicePort:      8000,
		ReadinessPath:    v1alpha1.ReadinessPathChatCompletions,
	}
	s.Template = mustRaw(metav1.ObjectMeta{}, baseSpecTemplate(image))
	return s
}

func specWithLabels(labels map[string]string) v1alpha1.ModelRolloutSpec {
	s := v1alpha1.ModelRolloutSpec{
		Replicas:         1,
		Revision:         "sha256:aaa",
		ModelMemoryBytes: 20 << 30,
		ServicePort:      8000,
	}
	s.Template = mustRaw(metav1.ObjectMeta{Labels: labels}, baseSpecTemplate("vllm:v1"))
	return s
}

// baseSpecTemplate 是详细设计 8.3 校验链能接受的最小模板。
func baseSpecTemplate(image string) *corev1.PodTemplateSpec {
	return &corev1.PodTemplateSpec{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "vllm",
				Image: image,
				Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8000}},
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						corev1.ResourceName(v1alpha1.ResourceNvidiaGPU): resource.MustParse("1"),
					},
				},
			}},
		},
	}
}

func mustRaw(meta metav1.ObjectMeta, tmpl *corev1.PodTemplateSpec) runtime.RawExtension {
	tmpl.ObjectMeta = meta
	b, err := json.Marshal(tmpl)
	if err != nil {
		panic(err)
	}
	return runtime.RawExtension{Raw: b}
}

func rawTemplate(t *testing.T, tmpl *corev1.PodTemplateSpec) runtime.RawExtension {
	t.Helper()
	b, err := json.Marshal(tmpl)
	if err != nil {
		t.Fatal(err)
	}
	return runtime.RawExtension{Raw: b}
}
