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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// TemplateHash 是详细设计 12.3 的第二套哈希：sha256(template 规范化 JSON)，全 64 位。
// 它写进 Pod 的 model-rollout/template-hash 注解，是 release 的原像之一，
// 也是 D75 自愈「从 Pod 注解重算 release」的唯一依据。
//
// 因此它必须满足两条硬性质：
//  1. 同一个逻辑模板必须算出同一个值（map 顺序、切片 nil/empty 不能影响结果）；
//  2. 任何实质改动必须改变结果（改镜像、改资源、改标签都要变）。

func TestTemplateHashIs64HexChars(t *testing.T) {
	h, err := TemplateHash(baseTemplate())
	if err != nil {
		t.Fatalf("TemplateHash() error = %v", err)
	}
	if len(h) != 64 {
		t.Fatalf("hash length = %d, want 64 (full sha256)", len(h))
	}
	for _, c := range h {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			t.Fatalf("hash %q must be lowercase hex", h)
		}
	}
}

func TestTemplateHashIsStable(t *testing.T) {
	a, err := TemplateHash(baseTemplate())
	if err != nil {
		t.Fatal(err)
	}
	b, err := TemplateHash(baseTemplate())
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Fatalf("same template must hash identically: %q vs %q", a, b)
	}
}

// map 的遍历顺序在 Go 里是随机的，同一个 map 反复取哈希必须一致。
func TestTemplateHashIgnoresMapIterationOrder(t *testing.T) {
	tmpl := baseTemplate()
	tmpl.Labels = map[string]string{}
	tmpl.Annotations = map[string]string{}
	for i := 0; i < 40; i++ {
		key := string(rune('a' + i%26))
		tmpl.Labels["label-"+key] = "v"
		tmpl.Annotations["ann-"+key] = "v"
	}

	first, err := TemplateHash(tmpl)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		got, err := TemplateHash(tmpl)
		if err != nil {
			t.Fatal(err)
		}
		if got != first {
			t.Fatalf("hash changed across runs (map order leaked into the hash): %q vs %q", first, got)
		}
	}
}

// 两个 map 内容相同、插入顺序不同的模板必须等价。
func TestTemplateHashSameMapsDifferentInsertOrder(t *testing.T) {
	a := baseTemplate()
	a.Labels = map[string]string{"x": "1", "y": "2", "z": "3"}

	b := baseTemplate()
	b.Labels = map[string]string{"z": "3", "x": "1", "y": "2"}

	ha, err := TemplateHash(a)
	if err != nil {
		t.Fatal(err)
	}
	hb, err := TemplateHash(b)
	if err != nil {
		t.Fatal(err)
	}
	if ha != hb {
		t.Fatalf("equal maps must hash equally: %q vs %q", ha, hb)
	}
}

// nil 切片和空切片在语义上等价，不能因为 JSON 一个输出 null 一个输出 [] 就判成不同。
func TestTemplateHashNilAndEmptySliceAreEqual(t *testing.T) {
	a := baseTemplate()
	a.Spec.Containers[0].Command = nil

	b := baseTemplate()
	b.Spec.Containers[0].Command = []string{}

	ha, err := TemplateHash(a)
	if err != nil {
		t.Fatal(err)
	}
	hb, err := TemplateHash(b)
	if err != nil {
		t.Fatal(err)
	}
	if ha != hb {
		t.Fatalf("nil and empty slice must hash equally: %q vs %q", ha, hb)
	}
}

// 实质改动必须改变哈希。每一对都是一个真实会发生的「换模板」场景。
func TestTemplateHashChangesOnRealEdits(t *testing.T) {
	cases := map[string]func(*corev1.PodTemplateSpec){
		"image": func(t *corev1.PodTemplateSpec) {
			t.Spec.Containers[0].Image = "vllm/vllm-openai:v0.12.0"
		},
		"args": func(t *corev1.PodTemplateSpec) {
			t.Spec.Containers[0].Args = append(t.Spec.Containers[0].Args, "--enforce-eager")
		},
		"env": func(t *corev1.PodTemplateSpec) {
			t.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "A", Value: "1"}}
		},
		"cpu limit": func(t *corev1.PodTemplateSpec) {
			t.Spec.Containers[0].Resources.Limits[corev1.ResourceCPU] = resource.MustParse("8")
		},
		"label": func(t *corev1.PodTemplateSpec) {
			if t.Labels == nil {
				t.Labels = map[string]string{}
			}
			t.Labels["team"] = "infer"
		},
		"volume": func(t *corev1.PodTemplateSpec) {
			t.Spec.Volumes = append(t.Spec.Volumes, corev1.Volume{
				Name: "extra",
				VolumeSource: corev1.VolumeSource{
					EmptyDir: &corev1.EmptyDirVolumeSource{},
				},
			})
		},
	}

	base, err := TemplateHash(baseTemplate())
	if err != nil {
		t.Fatal(err)
	}

	for name, edit := range cases {
		tmpl := baseTemplate()
		edit(tmpl)
		got, err := TemplateHash(tmpl)
		if err != nil {
			t.Fatalf("%s: TemplateHash error = %v", name, err)
		}
		if got == base {
			t.Fatalf("%s: hash must change, but stayed %q", name, got)
		}
	}
}

// 容器顺序变了，语义可能变了（比如 sidecar 位置影响启动顺序），哈希要跟着变。
func TestTemplateHashSensitiveToContainerOrder(t *testing.T) {
	a := baseTemplate()
	a.Spec.Containers = append(a.Spec.Containers, corev1.Container{Name: "sidecar", Image: "busybox"})

	b := baseTemplate()
	b.Spec.Containers = append([]corev1.Container{{Name: "sidecar", Image: "busybox"}}, b.Spec.Containers...)

	ha, err := TemplateHash(a)
	if err != nil {
		t.Fatal(err)
	}
	hb, err := TemplateHash(b)
	if err != nil {
		t.Fatal(err)
	}
	if ha == hb {
		t.Fatal("container order change must change the hash")
	}
}

func TestTemplateHashRejectsNil(t *testing.T) {
	if _, err := TemplateHash(nil); err == nil {
		t.Fatal("TemplateHash(nil) must return an error")
	}
}

// baseTemplate 是详细设计 8.3 校验链能接受的最小模板（单容器、单卡、声明了服务端口）。
func baseTemplate() *corev1.PodTemplateSpec {
	return &corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{"app": "vllm"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:    "vllm",
				Image:   "vllm/vllm-openai:v0.11.0",
				Command: []string{"python", "-m", "vllm.entrypoints.openai.api_server"},
				Args:    []string{"--model=/models/qwen", "--port=8000"},
				Ports:   []corev1.ContainerPort{{Name: "http", ContainerPort: 8000}},
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
					},
				},
			}},
		},
	}
}
