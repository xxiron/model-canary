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

package v1alpha1

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"

	modelrolloutv1alpha1 "github.com/xxiron/model-rollout/api/v1alpha1"
	"github.com/xxiron/model-rollout/internal/pod"
)

// 本文件是详细设计 8.3「准入校验」的表驱动单测。
//
// 全部是纯函数测试，不起 envtest：Default / ValidateCreate / ValidateUpdate 都只依赖入参对象，
// 构造一个 ModelRollout 直接调即可。envtest 套件留在 webhook_suite_test.go，两者互不影响。
//
// 覆盖要求：拒绝链的每一条规则至少一个正例和一个反例；清洗的每一步都要验到落盘后的形态。

const (
	// testDigest 是合法的权重 digest：sha256: 加 64 位小写十六进制（详细设计 2.2）。
	testDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	// testImage 是模板里的容器镜像，改它就能造出一份内容不同的模板。
	testImage = "vllm/vllm-openai:v1"
)

// ---------------------------------------------------------------------------
// 造对象的 helper
// ---------------------------------------------------------------------------

// testContainer 是合法模板里的主容器：声明 servicePort 的端口，且申请 1 张卡。
func testContainer() corev1.Container {
	return corev1.Container{
		Name:  "server",
		Image: testImage,
		Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: modelrolloutv1alpha1.DefaultServicePort}},
		Resources: corev1.ResourceRequirements{
			Limits: corev1.ResourceList{
				corev1.ResourceName(modelrolloutv1alpha1.ResourceNvidiaGPU): resource.MustParse("1"),
			},
		},
	}
}

func testPodSpec() corev1.PodSpec {
	return corev1.PodSpec{Containers: []corev1.Container{testContainer()}}
}

func testTemplate() *corev1.PodTemplateSpec {
	return &corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"team": "llm"}},
		Spec:       testPodSpec(),
	}
}

// mustRawTemplate 把模板序列化成 RawExtension。
func mustRawTemplate(t *testing.T, tmpl *corev1.PodTemplateSpec) runtime.RawExtension {
	t.Helper()
	raw, err := modelrolloutv1alpha1.RawPodTemplateSpec(tmpl)
	if err != nil {
		t.Fatalf("序列化模板失败: %v", err)
	}
	return *raw
}

// validRollout 造一个全字段合法的 ModelRollout，用法是「先造合法对象，再按用例改坏一个字」。
func validRollout(t *testing.T) *modelrolloutv1alpha1.ModelRollout {
	t.Helper()
	return &modelrolloutv1alpha1.ModelRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen", Namespace: "default"},
		Spec: modelrolloutv1alpha1.ModelRolloutSpec{
			Replicas:                 2,
			Revision:                 testDigest,
			Template:                 mustRawTemplate(t, testTemplate()),
			ModelMemoryBytes:         20 << 30,
			CapacityPolicy:           modelrolloutv1alpha1.CapacityPolicyFail,
			ConflictPolicy:           modelrolloutv1alpha1.ConflictPolicyAbort,
			RollbackReplicas:         1,
			ServicePort:              modelrolloutv1alpha1.DefaultServicePort,
			ProgressDeadlineSeconds:  600,
			RolloutTimeoutSeconds:    3600,
			DeployDeadlineSeconds:    1800,
			PendingTimeoutSeconds:    60,
			NotReadyTimeoutSeconds:   300,
			LoadTimeoutSeconds:       1200,
			MaxRebuildAttempts:       5,
			ReadinessPath:            modelrolloutv1alpha1.ReadinessPathChatCompletions,
			ReadinessTTFTMillis:      2000,
			TrafficShiftDelaySeconds: 10,
			AutoRollback:             true,
			WarmupCount:              int32Ptr(20),
			WarmupPrompts:            []string{"Say hello."},
			FailedTTLSeconds:         3600,
			Analysis:                 modelrolloutv1alpha1.AnalysisSpec{Duration: 300, FailureThreshold: 3},
		},
	}
}

// templateOf 取出对象当前的模板，解析不出来直接让测试失败（测试里不该出现）。
func templateOf(t *testing.T, obj *modelrolloutv1alpha1.ModelRollout) *corev1.PodTemplateSpec {
	t.Helper()
	tmpl, err := obj.Spec.PodTemplate()
	if err != nil {
		t.Fatalf("解析 spec.template 失败: %v", err)
	}
	if tmpl == nil {
		t.Fatalf("spec.template 为空")
	}
	return tmpl
}

// editTemplate 读模板、交给 edit 改、再写回。
func editTemplate(t *testing.T, obj *modelrolloutv1alpha1.ModelRollout, edit func(tmpl *corev1.PodTemplateSpec)) {
	t.Helper()
	tmpl := templateOf(t, obj)
	edit(tmpl)
	obj.Spec.Template = mustRawTemplate(t, tmpl)
}

// reorderedTemplateRaw 造一份「内容相同、顶层 key 顺序不同」的模板 JSON。
//
// 用来模拟 apiserver 落盘后重新序列化过的对象：字段顺序变了但语义没变，
// 判断「spec 有没有实质变化」不能按字节比。
func reorderedTemplateRaw(t *testing.T, tmpl *corev1.PodTemplateSpec) runtime.RawExtension {
	t.Helper()
	raw, err := json.Marshal(tmpl)
	if err != nil {
		t.Fatalf("序列化模板失败: %v", err)
	}
	var parts map[string]json.RawMessage
	if err := json.Unmarshal(raw, &parts); err != nil {
		t.Fatalf("反序列化模板失败: %v", err)
	}
	spec, okSpec := parts["spec"]
	meta, okMeta := parts["metadata"]
	if !okSpec || !okMeta {
		t.Fatalf("模板里缺 spec 或 metadata: %s", raw)
	}
	// 反着写：spec 在前、metadata 在后，和 Go 结构体字段顺序相反。
	out := append([]byte(`{"spec":`), spec...)
	out = append(out, []byte(`,"metadata":`)...)
	out = append(out, meta...)
	out = append(out, '}')
	return runtime.RawExtension{Raw: out}
}

// ---------------------------------------------------------------------------
// 断言 helper
// ---------------------------------------------------------------------------

// checkGenerate 对照 want/wantNot 断言 ValidateCreate 的返回。
//
//	want 为空：必须放行；
//	want 非空：必须拒绝，且错误信息里要出现全部片段（字段名、原因、改法各一段）；
//	wantNot 非空：错误信息里不许出现这些片段，用来验证拒绝链的先后顺序。
func checkGenerate(t *testing.T, err error, want, wantNot []string) {
	t.Helper()
	if len(want) == 0 {
		if err != nil {
			t.Fatalf("期望放行，实际被拒: %v", err)
		}
		return
	}
	if err == nil {
		t.Fatalf("期望拒绝（错误信息应含 %v），实际放行", want)
	}
	msg := err.Error()
	if !strings.Contains(msg, "拒绝") {
		t.Fatalf("拒绝信息没有说明这是拒绝: %s", msg)
	}
	for _, frag := range want {
		if !strings.Contains(msg, frag) {
			t.Fatalf("拒绝信息缺少 %q（要说明字段、原因、改法）: %s", frag, msg)
		}
	}
	for _, frag := range wantNot {
		if strings.Contains(msg, frag) {
			t.Fatalf("拒绝信息里出现了 %q，说明拒绝链顺序不对（这条规则不该先报）: %s", frag, msg)
		}
	}
}

// ---------------------------------------------------------------------------
// 清洗（mutating）
// ---------------------------------------------------------------------------

// TestDefaultForcesManagedLabels 验证三个受管标签被强制覆盖，用户的其它 labels/annotations 保留。
//
// 详细设计 8.3 末段：控制器只强制覆盖 name/revision/release 三个标签和自己的注解，
// 用户自己的 labels/annotations 保留。
func TestDefaultForcesManagedLabels(t *testing.T) {
	obj := validRollout(t)
	// CR 顶层的 labels/annotations 不属于 Pod 模板，webhook 不该动。
	obj.Labels = map[string]string{"user-label": "keep"}
	obj.Annotations = map[string]string{"user-annotation": "keep"}

	editTemplate(t, obj, func(tmpl *corev1.PodTemplateSpec) {
		tmpl.Labels[modelrolloutv1alpha1.LabelName] = "别人写的名字"
		tmpl.Labels[modelrolloutv1alpha1.LabelRevision] = "deadbeef"
		tmpl.Labels[modelrolloutv1alpha1.LabelRelease] = "ffffffffffff"
		tmpl.Annotations = map[string]string{"user-note": "keep"}
	})

	if err := (&ModelRolloutDefaulter{}).Default(context.Background(), obj); err != nil {
		t.Fatalf("Default() 返回错误: %v", err)
	}

	tmpl := templateOf(t, obj)
	if got, want := tmpl.Labels[modelrolloutv1alpha1.LabelName], "qwen"; got != want {
		t.Errorf("name 标签 = %q，期望 %q", got, want)
	}
	wantRevision := pod.RevisionShortHash(testDigest)
	if got := tmpl.Labels[modelrolloutv1alpha1.LabelRevision]; got != wantRevision {
		t.Errorf("revision 标签 = %q，期望 %q（RevisionShortHash）", got, wantRevision)
	}
	if len(wantRevision) != 12 {
		t.Fatalf("revision 短哈希长度 = %d，期望 12", len(wantRevision))
	}
	// release 由 revision 完整 digest 加模板内容哈希算出（详细设计 2.3）。
	if got, want := tmpl.Labels[modelrolloutv1alpha1.LabelRelease], pod.Release(testDigest, contentHashOf(t, tmpl)); got != want {
		t.Errorf("release 标签 = %q，期望 %q（pod.Release(revision, template 内容哈希)）", got, want)
	}
	if got := tmpl.Labels["team"]; got != "llm" {
		t.Errorf("用户标签 team 被弄丢了: %q", got)
	}
	if got := tmpl.Annotations["user-note"]; got != "keep" {
		t.Errorf("模板上的用户注解被弄丢了: %q", got)
	}
	if got := obj.Labels["user-label"]; got != "keep" {
		t.Errorf("CR 顶层用户标签被改了: %q", got)
	}
	if got := obj.Annotations["user-annotation"]; got != "keep" {
		t.Errorf("CR 顶层用户注解被改了: %q", got)
	}
}

// contentHashOf 是测试侧按约定独立算的模板内容哈希：先摘掉三个受管标签，再取 pod.TemplateHash。
//
// 必须摘标签的原因见 templateContentHash 的注释：release 由哈希算出，哈希不能再依赖 release，
// 否则每跑一遍 mutating 都会得到新的 release，落盘后 spec 指纹跟着变。
func contentHashOf(t *testing.T, tmpl *corev1.PodTemplateSpec) string {
	t.Helper()
	stripped := tmpl.DeepCopy()
	for _, key := range []string{
		modelrolloutv1alpha1.LabelName,
		modelrolloutv1alpha1.LabelRevision,
		modelrolloutv1alpha1.LabelRelease,
	} {
		delete(stripped.Labels, key)
	}
	// 摘完为空要归零成 nil：pod.TemplateHash 里 nil 和空 map 不是同一串字节。
	if len(stripped.Labels) == 0 {
		stripped.Labels = nil
	}
	h, err := pod.TemplateHash(stripped)
	if err != nil {
		t.Fatalf("TemplateHash() 返回错误: %v", err)
	}
	return h
}

// TestDefaultReleaseDependsOnTemplateContent 验证 release 跟着模板内容变（详细设计 2.3：
// 权重不变只换镜像，revision 不变而 release 变）。
func TestDefaultReleaseDependsOnTemplateContent(t *testing.T) {
	defaulter := &ModelRolloutDefaulter{}
	ctx := context.Background()

	releaseOf := func(image string) string {
		obj := validRollout(t)
		editTemplate(t, obj, func(tmpl *corev1.PodTemplateSpec) {
			tmpl.Spec.Containers[0].Image = image
		})
		if err := defaulter.Default(ctx, obj); err != nil {
			t.Fatalf("Default() 返回错误: %v", err)
		}
		return templateOf(t, obj).Labels[modelrolloutv1alpha1.LabelRelease]
	}

	same1 := releaseOf(testImage)
	same2 := releaseOf(testImage)
	other := releaseOf("vllm/vllm-openai:v2")

	if same1 != same2 {
		t.Errorf("同一份模板两次清洗算出不同的 release: %q vs %q", same1, same2)
	}
	if same1 == other {
		t.Errorf("模板内容变了 release 却不变（%q），发布判定会漏掉这次变更", same1)
	}
}

// TestDefaultInjectsReadinessGate 验证注入 model-rollout/ProbePassed（详细设计 2.2、8.3）。
func TestDefaultInjectsReadinessGate(t *testing.T) {
	cases := []struct {
		name      string
		existing  []corev1.PodReadinessGate
		wantGates []corev1.PodConditionType
	}{
		{
			name:      "没有 gate 时注入一条",
			wantGates: []corev1.PodConditionType{modelrolloutv1alpha1.ProbePassedCondition},
		},
		{
			name:      "已有别的 gate 时保留并追加",
			existing:  []corev1.PodReadinessGate{{ConditionType: "example.com/Other"}},
			wantGates: []corev1.PodConditionType{"example.com/Other", modelrolloutv1alpha1.ProbePassedCondition},
		},
		{
			name:      "已经有本 gate 时不重复追加",
			existing:  []corev1.PodReadinessGate{{ConditionType: modelrolloutv1alpha1.ProbePassedCondition}},
			wantGates: []corev1.PodConditionType{modelrolloutv1alpha1.ProbePassedCondition},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			obj := validRollout(t)
			if c.existing != nil {
				editTemplate(t, obj, func(tmpl *corev1.PodTemplateSpec) {
					tmpl.Spec.ReadinessGates = append([]corev1.PodReadinessGate(nil), c.existing...)
				})
			}
			if err := (&ModelRolloutDefaulter{}).Default(context.Background(), obj); err != nil {
				t.Fatalf("Default() 返回错误: %v", err)
			}
			got := templateOf(t, obj).Spec.ReadinessGates
			if len(got) != len(c.wantGates) {
				t.Fatalf("readinessGates 有 %d 条，期望 %d 条: %+v", len(got), len(c.wantGates), got)
			}
			for i, want := range c.wantGates {
				if got[i].ConditionType != want {
					t.Errorf("readinessGates[%d] = %q，期望 %q", i, got[i].ConditionType, want)
				}
			}
		})
	}
}

// TestDefaultCleansPodTemplate 验证 nodeName 清空、restartPolicy 改 Always、
// terminationGracePeriodSeconds 填 120、注入 preStop，且探针不被增删（详细设计 8.3 末段）。
func TestDefaultCleansPodTemplate(t *testing.T) {
	obj := validRollout(t)

	userPreStop := &corev1.Lifecycle{
		PreStop: &corev1.LifecycleHandler{Exec: &corev1.ExecAction{Command: []string{"/bin/true"}}},
	}
	userProbe := &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			HTTPGet: &corev1.HTTPGetAction{Path: "/healthz", Port: intstr.FromInt32(8081)},
		},
	}

	editTemplate(t, obj, func(tmpl *corev1.PodTemplateSpec) {
		tmpl.Spec.NodeName = "node-a"
		tmpl.Spec.RestartPolicy = corev1.RestartPolicyNever
		thirty := int64(30)
		tmpl.Spec.TerminationGracePeriodSeconds = &thirty
		tmpl.Spec.Containers = []corev1.Container{
			// 主容器：自己写了 preStop 和 readinessProbe，都应保留。
			{
				Name:           "server",
				Image:          testImage,
				Ports:          []corev1.ContainerPort{{Name: "http", ContainerPort: modelrolloutv1alpha1.DefaultServicePort}},
				Resources:      testContainer().Resources,
				Lifecycle:      userPreStop,
				ReadinessProbe: userProbe,
			},
			// 边车：没写 preStop，应被注入；没写探针，不该凭空加。
			{Name: "sidecar", Image: "busybox:1.36"},
		}
	})

	if err := (&ModelRolloutDefaulter{}).Default(context.Background(), obj); err != nil {
		t.Fatalf("Default() 返回错误: %v", err)
	}

	tmpl := templateOf(t, obj)
	spec := tmpl.Spec

	if spec.NodeName != "" {
		t.Errorf("nodeName = %q，期望被清空（Pod 由调度器决定节点）", spec.NodeName)
	}
	if spec.RestartPolicy != corev1.RestartPolicyAlways {
		t.Errorf("restartPolicy = %q，期望 %q", spec.RestartPolicy, corev1.RestartPolicyAlways)
	}
	if spec.TerminationGracePeriodSeconds == nil || *spec.TerminationGracePeriodSeconds != 120 {
		t.Errorf("terminationGracePeriodSeconds = %v，期望 120", spec.TerminationGracePeriodSeconds)
	}

	if len(spec.Containers) != 2 {
		t.Fatalf("容器数 = %d，期望 2", len(spec.Containers))
	}

	// 用户自己写的 preStop 保留，不被覆盖。
	got := spec.Containers[0].Lifecycle
	if got == nil || got.PreStop == nil || got.PreStop.Exec == nil ||
		!reflect.DeepEqual(got.PreStop.Exec.Command, []string{"/bin/true"}) {
		t.Errorf("用户写的 preStop 被覆盖了: %+v", got)
	}
	// 没有 preStop 的容器注入一个。
	sidecar := spec.Containers[1].Lifecycle
	if sidecar == nil || sidecar.PreStop == nil || sidecar.PreStop.Exec == nil || len(sidecar.PreStop.Exec.Command) == 0 {
		t.Errorf("边车没有注入 preStop: %+v", sidecar)
	}

	// 探针：已有的保留，没有的不加（模板里有没有 probe 都不影响注入的 gate）。
	if spec.Containers[0].ReadinessProbe == nil {
		t.Errorf("用户的 readinessProbe 被删了")
	}
	if spec.Containers[1].ReadinessProbe != nil {
		t.Errorf("没有 probe 的容器不该被加探针: %+v", spec.Containers[1].ReadinessProbe)
	}
}

// TestDefaultIsIdempotent 验证清洗幂等。
//
// 落盘后的 spec 指纹不能因为再跑一遍 mutating 就变，否则任意一次 update（哪怕只摘 finalizer）
// 都会被当成新发布，控制器会重建一批 Pod。
func TestDefaultIsIdempotent(t *testing.T) {
	cases := []struct {
		name string
		edit func(t *testing.T, obj *modelrolloutv1alpha1.ModelRollout)
	}{
		{
			name: "模板带用户标签",
			edit: func(t *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				editTemplate(t, obj, func(tmpl *corev1.PodTemplateSpec) {
					tmpl.Spec.NodeName = "node-a"
					tmpl.Labels["team"] = "llm"
				})
			},
		},
		{
			// 一个用户标签都没有时，摘掉受管标签会得到空 map；
			// 若空 map 不归零成 nil，第二遍算出的模板哈希会和第一遍不同，release 跟着变。
			name: "模板没有任何标签",
			edit: func(t *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				editTemplate(t, obj, func(tmpl *corev1.PodTemplateSpec) {
					tmpl.Labels = nil
				})
			},
		},
		{
			name: "模板已有 readinessGate 和 preStop",
			edit: func(t *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				editTemplate(t, obj, func(tmpl *corev1.PodTemplateSpec) {
					tmpl.Spec.ReadinessGates = []corev1.PodReadinessGate{
						{ConditionType: modelrolloutv1alpha1.ProbePassedCondition},
					}
					tmpl.Spec.Containers[0].Lifecycle = &corev1.Lifecycle{
						PreStop: &corev1.LifecycleHandler{Exec: &corev1.ExecAction{Command: []string{"/bin/true"}}},
					}
				})
			},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			obj := validRollout(t)
			c.edit(t, obj)

			defaulter := &ModelRolloutDefaulter{}
			if err := defaulter.Default(context.Background(), obj); err != nil {
				t.Fatalf("第一次 Default() 返回错误: %v", err)
			}
			first := obj.DeepCopy()

			if err := defaulter.Default(context.Background(), obj); err != nil {
				t.Fatalf("第二次 Default() 返回错误: %v", err)
			}

			if !reflect.DeepEqual(first.Spec, obj.Spec) {
				t.Fatalf("清洗不幂等：第二次跑完 spec 变了\n第一次: %+v\n第二次: %+v",
					first.Spec, obj.Spec)
			}
		})
	}
}

// TestDefaultIsIdempotentAcrossReserialization 验证模板 JSON 被重排过之后清洗结果不变。
//
// 真实链路里，第二遍 mutating 看到的不是第一遍刚写出的字节，而是 apiserver 落盘后重新序列化的对象。
// 字段顺序变了、语义没变，release 和落盘结果就必须完全一样，否则每轮 update 都会触发新发布。
func TestDefaultIsIdempotentAcrossReserialization(t *testing.T) {
	obj := validRollout(t)
	editTemplate(t, obj, func(tmpl *corev1.PodTemplateSpec) {
		tmpl.Spec.NodeName = "node-a"
	})

	defaulter := &ModelRolloutDefaulter{}
	if err := defaulter.Default(context.Background(), obj); err != nil {
		t.Fatalf("第一次 Default() 返回错误: %v", err)
	}
	first := obj.DeepCopy()

	// 模拟 apiserver 往返：模板 JSON 的字段顺序和第一遍写出的不同，内容一致。
	obj.Spec.Template = reorderedTemplateRaw(t, templateOf(t, first))

	if err := defaulter.Default(context.Background(), obj); err != nil {
		t.Fatalf("第二次 Default() 返回错误: %v", err)
	}
	if !reflect.DeepEqual(first.Spec, obj.Spec) {
		t.Fatalf("模板 JSON 字段顺序变化后清洗结果变了（release 会漂）\n第一次: %+v\n第二次: %+v",
			first.Spec, obj.Spec)
	}
}

// TestDefaultSkipsBadTemplate 验证模板为空或不是合法 PodTemplateSpec 时 mutating 不改也不报错。
//
// 拒绝是 validating 的职责（详细设计 8.3 开头：两个 webhook 职责不能混），
// 这里只管不清洗；紧接着 validating 会用带字段路径的文案拒掉。
func TestDefaultSkipsBadTemplate(t *testing.T) {
	cases := []struct {
		name     string
		template runtime.RawExtension
	}{
		{name: "模板为空", template: runtime.RawExtension{}},
		{name: "模板不是合法 JSON", template: runtime.RawExtension{Raw: []byte(`{not json`)}},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			obj := validRollout(t)
			obj.Spec.Template = c.template
			before := obj.Spec.Template.Raw

			if err := (&ModelRolloutDefaulter{}).Default(context.Background(), obj); err != nil {
				t.Fatalf("Default() 不该报错（拒绝留给 validating）: %v", err)
			}
			if !reflect.DeepEqual(before, obj.Spec.Template.Raw) {
				t.Fatalf("模板没被解析成功时不该改它")
			}
		})
	}
}

// ---------------------------------------------------------------------------
// 拒绝链（validating）
// ---------------------------------------------------------------------------

// TestValidateCreate 按详细设计 8.3 的流程图逐条验证拒绝链。
//
// 每个用例只改坏一处，配一个正例；wantNot 用来固定拒绝链的先后顺序。
func TestValidateCreate(t *testing.T) {
	cases := []struct {
		name    string
		edit    func(t *testing.T, obj *modelrolloutv1alpha1.ModelRollout)
		want    []string
		wantNot []string
	}{
		// ---- 基线 ----
		{
			name: "全字段合法时放行",
		},

		// ---- 节点 B：replicas > 0 ----
		{
			name: "replicas 为 0 时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.Replicas = 0 },
			want: []string{"spec.replicas", "大于 0", ">= 1"},
		},
		{
			name: "replicas 为负数时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.Replicas = -1 },
			want: []string{"spec.replicas", "大于 0"},
		},
		{
			name: "replicas 为 1 时放行",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.Replicas = 1 },
		},

		// ---- 节点 C：revision 是 digest 格式 ----
		{
			name: "revision 是 tag 时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.Revision = "v1.0.0" },
			want: []string{"spec.revision", "digest", "tag"},
		},
		{
			name: "revision 缺 sha256: 前缀时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Revision = strings.Repeat("a", 64)
			},
			want: []string{"spec.revision", "digest"},
		},
		{
			name: "revision 只有 63 位时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Revision = "sha256:" + strings.Repeat("a", 63)
			},
			want: []string{"spec.revision", "64"},
		},
		{
			name: "revision 有 65 位时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Revision = "sha256:" + strings.Repeat("a", 65)
			},
			want: []string{"spec.revision"},
		},
		{
			name: "revision 含非十六进制字符时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Revision = "sha256:" + strings.Repeat("a", 63) + "z"
			},
			want: []string{"spec.revision"},
		},
		{
			name: "revision 算法不是 sha256 时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Revision = "sha512:" + strings.Repeat("a", 64)
			},
			want: []string{"spec.revision"},
		},
		{
			name: "revision 用大写十六进制时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Revision = "sha256:" + strings.Repeat("A", 64)
			},
			want: []string{"spec.revision"},
		},
		{
			name: "revision 是合法 digest 时放行",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Revision = "sha256:" + strings.Repeat("0", 64)
			},
		},

		// ---- 节点 D：modelMemoryBytes > 0 ----
		{
			name: "modelMemoryBytes 为 0 时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.ModelMemoryBytes = 0 },
			want: []string{"spec.modelMemoryBytes", "大于 0"},
		},
		{
			name: "modelMemoryBytes 为负数时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.ModelMemoryBytes = -1 },
			want: []string{"spec.modelMemoryBytes", "大于 0"},
		},
		{
			name: "modelMemoryBytes 为正数时放行",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.ModelMemoryBytes = 1 },
		},

		// ---- 节点 E：rollbackReplicas <= replicas ----
		{
			name: "rollbackReplicas 大于 replicas 时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Replicas = 2
				obj.Spec.RollbackReplicas = 3
			},
			want: []string{"spec.rollbackReplicas", "spec.replicas"},
		},
		{
			name: "rollbackReplicas 等于 replicas 时放行",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Replicas = 2
				obj.Spec.RollbackReplicas = 2
			},
		},
		{
			name: "rollbackReplicas 为 0 时放行",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.RollbackReplicas = 0 },
		},

		// ---- 节点 G：capacityPolicy 枚举 ----
		{
			name: "capacityPolicy 非法时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.CapacityPolicy = "drop" },
			want: []string{"spec.capacityPolicy", "fail", "scale-in-first"},
		},
		{
			name: "capacityPolicy 为空时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.CapacityPolicy = "" },
			want: []string{"spec.capacityPolicy"},
		},
		{
			name: "capacityPolicy 为 scale-in-first 时放行",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.CapacityPolicy = modelrolloutv1alpha1.CapacityPolicyScaleInFirst
			},
		},

		// ---- 节点 H：template 可解析且没有 ownerReference ----
		{
			name: "模板为空时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Template = runtime.RawExtension{}
			},
			want: []string{"spec.template", "PodTemplateSpec"},
		},
		{
			name: "模板不是合法 JSON 时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Template = runtime.RawExtension{Raw: []byte(`{"spec":`)}
			},
			want: []string{"spec.template", "PodTemplateSpec"},
		},
		{
			name: "模板带 ownerReference 时拒绝",
			edit: func(t *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				editTemplate(t, obj, func(tmpl *corev1.PodTemplateSpec) {
					tmpl.OwnerReferences = []metav1.OwnerReference{{
						APIVersion: "apps/v1",
						Kind:       "Deployment",
						Name:       "someone-else",
						UID:        "deadbeef-dead-beef-dead-beefdeadbeef",
					}}
				})
			},
			want: []string{"spec.template", "ownerReference", "删"},
		},

		// ---- 节点 H1：端口与 GPU ----
		{
			name: "没有容器声明 servicePort 时拒绝",
			edit: func(t *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				editTemplate(t, obj, func(tmpl *corev1.PodTemplateSpec) {
					tmpl.Spec.Containers[0].Ports = []corev1.ContainerPort{{Name: "http", ContainerPort: 9090}}
				})
			},
			want: []string{"spec.servicePort", "containerPort", "8000"},
		},
		{
			name: "servicePort 改了但模板没跟着改时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.ServicePort = 8001 },
			want: []string{"spec.servicePort", "8001"},
		},
		{
			name: "GPU 合计为 2 时拒绝",
			edit: func(t *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				editTemplate(t, obj, func(tmpl *corev1.PodTemplateSpec) {
					tmpl.Spec.Containers[0].Resources.Limits[corev1.ResourceName(modelrolloutv1alpha1.ResourceNvidiaGPU)] = resource.MustParse("2")
				})
			},
			want: []string{"nvidia.com/gpu", "等于 1", "2"},
		},
		{
			name: "未声明 GPU 时拒绝",
			edit: func(t *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				editTemplate(t, obj, func(tmpl *corev1.PodTemplateSpec) {
					delete(tmpl.Spec.Containers[0].Resources.Limits, corev1.ResourceName(modelrolloutv1alpha1.ResourceNvidiaGPU))
				})
			},
			want: []string{"nvidia.com/gpu", "等于 1", "0"},
		},
		{
			name: "两个容器各申请 1 张卡时拒绝",
			edit: func(t *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				editTemplate(t, obj, func(tmpl *corev1.PodTemplateSpec) {
					second := testContainer()
					second.Name = "server-2"
					tmpl.Spec.Containers = append(tmpl.Spec.Containers, second)
				})
			},
			want: []string{"nvidia.com/gpu", "2"},
		},
		{
			name: "端口和唯一的卡分别在不同容器时放行",
			edit: func(t *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				editTemplate(t, obj, func(tmpl *corev1.PodTemplateSpec) {
					sidecar := corev1.Container{Name: "sidecar", Image: "busybox:1.36"}
					tmpl.Spec.Containers = []corev1.Container{sidecar, testContainer()}
				})
			},
		},

		// ---- 节点 J：conflictPolicy 枚举（流程图里排在容器检查之后） ----
		{
			name: "conflictPolicy 非法时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.ConflictPolicy = "ignore" },
			want: []string{"spec.conflictPolicy", "abort", "reject"},
		},
		{
			name: "conflictPolicy 为空时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.ConflictPolicy = "" },
			want: []string{"spec.conflictPolicy"},
		},
		{
			name: "conflictPolicy 为 reject 时放行",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.ConflictPolicy = modelrolloutv1alpha1.ConflictPolicyReject
			},
		},

		// ---- 节点 J3：analysis.duration >= 90 ----
		{
			name: "analysis.duration 小于 90 时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.Analysis.Duration = 89 },
			want: []string{"spec.analysis.duration", "90", "3 个点"},
		},
		{
			name: "analysis.duration 为 0 时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.Analysis.Duration = 0 },
			want: []string{"spec.analysis.duration", "90"},
		},
		{
			name: "analysis.duration 等于 90 时放行",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.Analysis.Duration = 90 },
		},

		// ---- 节点 J4：warmupPrompts 与 warmupCount 必须一起看 ----
		//
		// 注意三者的区别（详细设计 8.3）：
		//   nil（没写）      -> 用内置的三条通用 prompt，合法
		//   []string{}（空） -> 用户明确要「没有 prompt」，配 count>0 无意义，拒
		{
			name: "warmupPrompts 显式空列表且 warmupCount 大于 0 时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				// 必须用非 nil 的空列表：nil 表示「没写」，会用内置 prompt，是合法的默认场景。
				obj.Spec.WarmupPrompts = []string{}
				obj.Spec.WarmupCount = int32Ptr(20)
			},
			want: []string{"spec.warmupPrompts", "warmupCount", "0"},
		},
		{
			name: "warmupPrompts 没写（nil）时用内置 prompt，必须放行",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.WarmupPrompts = nil
				obj.Spec.WarmupCount = int32Ptr(20)
			},
		},
		{
			name: "warmupPrompts 为空但 warmupCount 为 0 时放行",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.WarmupPrompts = []string{}
				obj.Spec.WarmupCount = int32Ptr(0)
			},
		},
		{
			name: "warmupPrompts 非空且 warmupCount 为 0 时放行",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.WarmupCount = int32Ptr(0)
			},
		},

		// ---- 节点 J5：readinessPath 枚举 ----
		{
			name: "readinessPath 非法时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.ReadinessPath = "/healthz" },
			want: []string{"spec.readinessPath", "/v1/chat/completions", "/v1/completions"},
		},
		{
			name: "readinessPath 带尾斜杠时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.ReadinessPath = modelrolloutv1alpha1.ReadinessPathCompletions + "/"
			},
			want: []string{"spec.readinessPath"},
		},
		{
			name: "readinessPath 为空时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.ReadinessPath = "" },
			want: []string{"spec.readinessPath"},
		},
		{
			name: "readinessPath 为 /v1/completions 时放行",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.ReadinessPath = modelrolloutv1alpha1.ReadinessPathCompletions
			},
		},

		// ---- 节点 J6：deployDeadlineSeconds >= loadTimeoutSeconds + 300 ----
		{
			name: "deployDeadlineSeconds 不够时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.LoadTimeoutSeconds = 1200
				obj.Spec.DeployDeadlineSeconds = 1499
			},
			want: []string{"spec.deployDeadlineSeconds", "1500", "300"},
		},
		{
			name: "loadTimeoutSeconds 变大后 deployDeadlineSeconds 不够时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.LoadTimeoutSeconds = 1800
				obj.Spec.DeployDeadlineSeconds = 1800
			},
			want: []string{"spec.deployDeadlineSeconds", "2100"},
		},
		{
			name: "deployDeadlineSeconds 正好等于下限时放行",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.LoadTimeoutSeconds = 1200
				obj.Spec.DeployDeadlineSeconds = 1500
			},
		},

		// ---- 拒绝链顺序（流程图自上而下，报第一条） ----
		{
			name: "先报 replicas 再报 revision 和 modelMemoryBytes",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Replicas = 0
				obj.Spec.Revision = "v1.0.0"
				obj.Spec.ModelMemoryBytes = 0
			},
			want:    []string{"spec.replicas"},
			wantNot: []string{"spec.revision", "spec.modelMemoryBytes"},
		},
		{
			name: "replicas 合法后先报 revision 再报 modelMemoryBytes",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Revision = "v1.0.0"
				obj.Spec.ModelMemoryBytes = 0
			},
			want:    []string{"spec.revision"},
			wantNot: []string{"spec.modelMemoryBytes"},
		},
		{
			name: "先报 modelMemoryBytes 再报 rollbackReplicas",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.ModelMemoryBytes = 0
				obj.Spec.RollbackReplicas = 9
			},
			want:    []string{"spec.modelMemoryBytes"},
			wantNot: []string{"spec.rollbackReplicas"},
		},
		{
			name: "先报 capacityPolicy 再报模板 ownerReference",
			edit: func(t *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.CapacityPolicy = "drop"
				editTemplate(t, obj, func(tmpl *corev1.PodTemplateSpec) {
					tmpl.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: "x", UID: "u"}}
				})
			},
			want:    []string{"spec.capacityPolicy"},
			wantNot: []string{"ownerReference"},
		},
		{
			// 流程图里 conflictPolicy（节点 J）排在 H1 的端口/GPU 检查之后，
			// 所以同时违反两者时要先报容器的问题。
			name: "先报容器端口再报 conflictPolicy（按流程图顺序）",
			edit: func(t *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.ConflictPolicy = "ignore"
				editTemplate(t, obj, func(tmpl *corev1.PodTemplateSpec) {
					tmpl.Spec.Containers[0].Ports = nil
				})
			},
			want:    []string{"containerPort"},
			wantNot: []string{"spec.conflictPolicy"},
		},
		{
			name: "先报 warmupPrompts 再报 readinessPath",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				// 显式空列表才会在 J4 被拒（nil 是合法的默认场景，会用内置 prompt）。
				obj.Spec.WarmupPrompts = []string{}
				obj.Spec.ReadinessPath = "/healthz"
			},
			want:    []string{"spec.warmupPrompts"},
			wantNot: []string{"spec.readinessPath"},
		},

		// ---- 节点 K1：runtime.protocol 只能是 openai ----
		{
			name: "runtime.protocol 留空时放行（按 openai 处理）",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.Runtime.Protocol = "" },
		},
		{
			name: "runtime.protocol 为 openai 时放行",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Runtime.Protocol = modelrolloutv1alpha1.ProtocolOpenAI
			},
		},
		{
			name: "runtime.protocol 写成引擎名时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.Runtime.Protocol = "vllm" },
			want: []string{"spec.runtime.protocol", "openai", "按接口行为"},
		},

		// ---- 节点 K2：runtime.authSecretRef 必须是合法 Secret 名 ----
		{
			name: "authSecretRef 是合法名字时放行",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Runtime.AuthSecretRef = "qwen-token"
			},
		},
		{
			name: "authSecretRef 带斜杠时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Runtime.AuthSecretRef = "other-ns/qwen-token"
			},
			want: []string{"spec.runtime.authSecretRef", "不是合法的 Secret 名"},
		},
		{
			name: "authSecretRef 带大写字母时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Runtime.AuthSecretRef = "QwenToken"
			},
			want: []string{"spec.runtime.authSecretRef"},
		},

		// ---- 节点 K3：analysis.endpoint 的三种合法写法 ----
		{
			name: "endpoint 留空时放行",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.Analysis.Endpoint = "" },
		},
		{
			name: "endpoint 只写路径时放行",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Analysis.Endpoint = "/custom-metrics"
			},
		},
		{
			name: "endpoint 只写端口时放行",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) { obj.Spec.Analysis.Endpoint = "8081" },
		},
		{
			name: "endpoint 写端口加路径时放行",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Analysis.Endpoint = "8081/metrics"
			},
		},
		{
			name: "endpoint 端口越界时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Analysis.Endpoint = "70000"
			},
			want: []string{"analysis.endpoint", "65535"},
		},
		{
			name: "endpoint 不以端口或斜杠开头时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Analysis.Endpoint = "metrics"
			},
			want: []string{"analysis.endpoint"},
		},
		{
			name: "endpoint 只有斜杠时拒绝",
			edit: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Analysis.Endpoint = "/"
			},
			want: []string{"analysis.endpoint"},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			obj := validRollout(t)
			if c.edit != nil {
				c.edit(t, obj)
			}
			_, err := (&ModelRolloutValidator{}).ValidateCreate(context.Background(), obj)
			checkGenerate(t, err, c.want, c.wantNot)
		})
	}
}

// TestValidateUpdate 验证更新路径：
//   - spec 没有实质变化时直接放行（详细设计 8.3：否则删除中的 CR 改 finalizer 会被拒，卡在 Terminating）；
//   - DeletionTimestamp 非空时直接放行；
//   - spec 变了才走拒绝链，其中 modelMemoryBytes 不可变（D37）。
func TestValidateUpdate(t *testing.T) {
	cases := []struct {
		name    string
		editOld func(t *testing.T, obj *modelrolloutv1alpha1.ModelRollout)
		editNew func(t *testing.T, obj *modelrolloutv1alpha1.ModelRollout)
		want    []string
		wantNot []string
	}{
		{
			name: "spec 没变、只加 finalizer 时放行",
			editNew: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Finalizers = append(obj.Finalizers, modelrolloutv1alpha1.Finalizer)
				obj.Labels = map[string]string{"touched": "yes"}
			},
		},
		{
			// 这一条是 8.3 里点名的坑：删除中的 CR 摘 finalizer 时 spec 还是老样子，
			// 哪怕这份 spec 按现在的规则已经非法，也必须放行，否则对象永远出不了 Terminating。
			name: "spec 没变但已经非法时仍然放行（不卡 Terminating）",
			editOld: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Replicas = 0
				obj.Spec.Revision = "v1.0.0"
			},
			editNew: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Replicas = 0
				obj.Spec.Revision = "v1.0.0"
				obj.Finalizers = nil
			},
		},
		{
			name: "spec 没变、只是模板 JSON 的字段顺序不同时放行",
			editOld: func(t *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Replicas = 0
				obj.Spec.Template = reorderedTemplateRaw(t, templateOf(t, obj))
			},
			editNew: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Replicas = 0
			},
		},
		{
			name: "DeletionTimestamp 非空时放行，即使 spec 变了",
			editNew: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				now := metav1.Now()
				obj.DeletionTimestamp = &now
				obj.Spec.Replicas = 0
			},
		},
		{
			name: "spec 变了且合法时放行",
			editNew: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Replicas = 3
			},
		},
		{
			name: "只改 template 时放行（新模板合法）",
			editNew: func(t *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				editTemplate(t, obj, func(tmpl *corev1.PodTemplateSpec) {
					tmpl.Spec.Containers[0].Image = "vllm/vllm-openai:v2"
				})
			},
		},
		{
			name: "modelMemoryBytes 改了时拒绝（D37 不可变）",
			editNew: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.ModelMemoryBytes = 40 << 30
			},
			want: []string{"spec.modelMemoryBytes", "不可变", "删除"},
		},
		{
			name: "modelMemoryBytes 改了且新值非法时先报大于 0",
			editNew: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.ModelMemoryBytes = 0
			},
			want: []string{"spec.modelMemoryBytes", "大于 0"},
		},
		{
			name: "spec 变了且违反拒绝链时拒绝",
			editNew: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.Revision = "v1.0.0"
			},
			want: []string{"spec.revision", "digest"},
		},
		{
			name: "只改 replicas 且超范围时拒绝",
			editNew: func(_ *testing.T, obj *modelrolloutv1alpha1.ModelRollout) {
				obj.Spec.RollbackReplicas = 5
			},
			want: []string{"spec.rollbackReplicas"},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			oldObj := validRollout(t)
			newObj := validRollout(t)
			if c.editOld != nil {
				c.editOld(t, oldObj)
			}
			if c.editNew != nil {
				c.editNew(t, newObj)
			}
			_, err := (&ModelRolloutValidator{}).ValidateUpdate(context.Background(), oldObj, newObj)
			checkGenerate(t, err, c.want, c.wantNot)
		})
	}
}

// TestValidateDelete 占位：删除不做校验（rules 里也没有 delete 动词）。
func TestValidateDelete(t *testing.T) {
	obj := validRollout(t)
	obj.Spec.Replicas = 0 // 故意弄成非法，删除也不该拦
	if _, err := (&ModelRolloutValidator{}).ValidateDelete(context.Background(), obj); err != nil {
		t.Fatalf("删除不该被拒绝: %v", err)
	}
}

// int32Ptr 返回 int32 的指针，给 *int32 字段赋值用。
//
//go:fix inline
func int32Ptr(v int32) *int32 { return new(v) }
