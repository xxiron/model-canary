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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	modelrolloutv1alpha1 "github.com/xxiron/model-rollout/api/v1alpha1"
	"github.com/xxiron/model-rollout/internal/pod"
)

// nolint:unused
// log is for logging in this package.
var modelrolloutlog = logf.Log.WithName("modelrollout-resource")

// SetupModelRolloutWebhookWithManager registers the webhook for ModelRollout in the manager.
func SetupModelRolloutWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &modelrolloutv1alpha1.ModelRollout{}).
		WithValidator(&ModelRolloutValidator{}).
		WithDefaulter(&ModelRolloutDefaulter{}).
		Complete()
}

// 清洗与校验用到的固定值，取值见详细设计 8.3、2.2。这些不是 CR 字段，不做成可配置：
// 一旦可配，mutating 和 controller 会算出两套模板，指纹和 release 全部对不上。
const (
	// terminationGracePeriodSeconds 固定 120 秒：权重卸载、连接排空都要时间，
	// 短了会被 kubelet SIGKILL，正在服务的请求全失败（详细设计 8.3）。
	terminationGracePeriodSeconds int64 = 120
	// preStopDrainSeconds 是注入的 preStop 里 sleep 的秒数，给 EndpointSlice 收敛留时间。
	// 详细设计 8.3 只要求「注入 preStop」，不规定实现，这里取 5 秒。
	preStopDrainSeconds = 5
)

// digestPattern 是权重 digest 的合法格式：sha256: 加 64 位小写十六进制。
// 只认小写：OCI digest 的规范写法就是小写，大小写混着收会让同一个权重出现两种 revision 字符串，
// short hash 和「这个版本回滚过几次」的判定会分家（详细设计 2.2：不接受 tag）。
var digestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// managedLabelKeys 是控制器独占的三个标签（详细设计 2.3），用户写的值会被强制覆盖。
var managedLabelKeys = []string{
	modelrolloutv1alpha1.LabelName,
	modelrolloutv1alpha1.LabelRevision,
	modelrolloutv1alpha1.LabelRelease,
}

// mutating 的 rules 只覆盖主资源的 create/update。删掉 delete 动词是有意的：
// 删除中要能改 finalizer，status 子资源也必须排除（详细设计 8.3）。
//
// +kubebuilder:webhook:path=/mutate-modelrollout-model-rollout-io-v1alpha1-modelrollout,mutating=true,failurePolicy=fail,sideEffects=None,groups=modelrollout.model-rollout.io,resources=modelrollouts,verbs=create;update,versions=v1alpha1,name=mmodelrollout-v1alpha1.kb.io,admissionReviewVersions=v1

// ModelRolloutDefaulter 负责清洗 spec.template。
//
// 顺序固定，结果会落盘，所以 spec 指纹只对落盘后的对象算一次，stableTemplateHash 比对才对得上。
// 默认值不在这里填（详细设计 2.2 末段：默认值全部写在 CRD schema）。
type ModelRolloutDefaulter struct{}

// Default implements admission.Defaulter so a webhook will be registered for the Kind ModelRollout.
//
// 做详细设计 8.3 末段的四项清洗，全部落盘：
//  1. 强制覆盖 name / revision / release 三个标签，用户的其它 labels/annotations 保留；
//  2. 注入 readinessGates 声明 model-rollout/ProbePassed（模板里已有 probe 就保留，没有不加）；
//  3. 清掉 nodeName，restartPolicy 改 Always；
//  4. terminationGracePeriodSeconds 填 120，注入 preStop。
//
// 清洗顺序就是上面 1 到 4 的顺序：先动模板内容（3、4），再算模板内容哈希，最后写标签（1）。
// 第 2 步注不注入 gate 会改变模板内容，必须在算哈希之前做完，否则 release 会指向清洗前的模板。
func (d *ModelRolloutDefaulter) Default(_ context.Context, obj *modelrolloutv1alpha1.ModelRollout) error {
	modelrolloutlog.Info("Defaulting for ModelRollout", "name", obj.GetName())

	tmpl, err := obj.Spec.PodTemplate()
	if err != nil || tmpl == nil {
		// 解析不了就不在这里拒绝：拒绝是 validating 的职责（详细设计 8.3 开头「职责不能混」），
		// 那边会用带字段路径的文案拒掉。这里只保证不清洗，不返回错误。
		if err != nil {
			modelrolloutlog.Info("跳过清洗：spec.template 不是合法的 PodTemplateSpec",
				"name", obj.GetName(), "err", err.Error())
		} else {
			modelrolloutlog.Info("跳过清洗：spec.template 为空", "name", obj.GetName())
		}
		return nil
	}

	// 3、4：清洗 PodSpec。
	cleanPodSpec(&tmpl.Spec)

	// 1 的前半：name 与 revision 是 CR 名和权重 digest 的直接映射，先写好看得见的部分。
	if tmpl.Labels == nil {
		tmpl.Labels = make(map[string]string, len(managedLabelKeys))
	}
	tmpl.Labels[modelrolloutv1alpha1.LabelName] = obj.GetName()
	tmpl.Labels[modelrolloutv1alpha1.LabelRevision] = pod.RevisionShortHash(obj.Spec.Revision)

	// 1 的后半：release 要模板内容哈希，哈希只算一次，算的是清洗后的模板。
	// 这里按 spec.revision 算，不用 status.stableRevision：此刻的意图是「发这个版本」（详细设计 2.3、8.3）。
	tmplHash, err := templateContentHash(tmpl)
	if err != nil {
		return fmt.Errorf("清洗 ModelRollout %q 失败：算 template 内容哈希出错：%w", obj.GetName(), err)
	}
	tmpl.Labels[modelrolloutv1alpha1.LabelRelease] = pod.Release(obj.Spec.Revision, tmplHash)

	// 落盘。用户其它 labels/annotations 原样带走，这里只改了受管标签和 PodSpec。
	raw, err := modelrolloutv1alpha1.RawPodTemplateSpec(tmpl)
	if err != nil {
		return fmt.Errorf("清洗 ModelRollout %q 失败：写回 spec.template 出错：%w", obj.GetName(), err)
	}
	obj.Spec.Template = *raw

	return nil
}

// cleanPodSpec 做详细设计 8.3 末段的 PodSpec 清洗：nodeName、restartPolicy、优雅终止、preStop、readinessGates。
//
// 全部是写死的值，不接受用户配置；用户写了别的值一律覆盖，因为这些字段错了状态机就走不通
// （nodeName 写死会把 Pod 钉在一个节点上，容量计算按节点分摊就直接失效）。
func cleanPodSpec(spec *corev1.PodSpec) {
	// 3：节点由容量计算 + 调度器决定，模板里带 nodeName 会把单卡单副本的前提钉死在一个节点上。
	spec.NodeName = ""

	// 3：重启由控制器自己按位置重建（详细设计 4.3、5.4），Never/OnFailure 会绕过重建计数。
	spec.RestartPolicy = corev1.RestartPolicyAlways

	// 4：优雅终止 120 秒。
	grace := terminationGracePeriodSeconds
	spec.TerminationGracePeriodSeconds = &grace

	// 2：readinessGates 声明 model-rollout/ProbePassed。
	// 不注入的话 gate 根本不生效，Pod 会按常规探针判定 Ready，探测结论传不到 EndpointSlice（详细设计 8.3）。
	ensureProbePassedGate(spec)

	// 4：preStop。只在容器自己没写时注入：用户显式写的关停脚本（卸载权重、排空连接）不该被覆盖，
	// 覆盖了等于替用户决定怎么关服务。
	for i := range spec.Containers {
		container := &spec.Containers[i]
		if container.Lifecycle == nil {
			container.Lifecycle = &corev1.Lifecycle{}
		}
		if container.Lifecycle.PreStop == nil {
			container.Lifecycle.PreStop = preStopHandler()
		}
	}
}

// ensureProbePassedGate 保证 readinessGates 里有 model-rollout/ProbePassed，已有的其它 gate 保留。
//
// 不重复追加：mutating 每次 update 都会跑，重复追加会让模板内容每轮都变，指纹跟着漂。
func ensureProbePassedGate(spec *corev1.PodSpec) {
	for _, gate := range spec.ReadinessGates {
		if gate.ConditionType == modelrolloutv1alpha1.ProbePassedCondition {
			return
		}
	}
	spec.ReadinessGates = append(spec.ReadinessGates, corev1.PodReadinessGate{
		ConditionType: modelrolloutv1alpha1.ProbePassedCondition,
	})
}

// preStopHandler 是注入的 preStop：先等几秒让 EndpointSlice 收敛，再让容器退出。
func preStopHandler() *corev1.LifecycleHandler {
	return &corev1.LifecycleHandler{
		Exec: &corev1.ExecAction{
			Command: []string{"/bin/sh", "-c", fmt.Sprintf("sleep %d", preStopDrainSeconds)},
		},
	}
}

// templateContentHash 算模板的内容哈希：先摘掉三个受管标签，再取 pod.TemplateHash。
//
// 为什么必须摘掉标签（而不是直接 hash 落盘的那份模板）：
// release 标签的值由这个哈希算出来（详细设计 2.3：sha256(revision 完整 digest + template-hash) 前 12 位）。
// 如果哈希把 release 标签本身也算进去，就成「哈希依赖 release、release 依赖哈希」的循环，
// 同一次提交每跑一遍 mutating 都会得到一个新的 release，落盘后 spec 指纹跟着变，
// 控制器会把每次 update（哪怕只是摘 finalizer）都当成新发布，重建一批 Pod。
// 摘掉之后 mutating 幂等：同一份模板每次都算出同一个哈希，release 也就固定。
//
// 这条约定是 mutating 和 controller 共用的：建 Pod 前算 template-hash 注解时也要先摘这三个标签，
// 或者直接用这里落盘的 release 标签，两边必须一致，否则 Pod 上的 template-hash 和 release 对不上，
// 自愈重算会算出第二个 release（详细设计 2.3、D75）。
func templateContentHash(tmpl *corev1.PodTemplateSpec) (string, error) {
	// 直接委托给 pod.TemplateContentHash：这个函数是 mutating 清洗、Pod 的 template-hash 注解、
	// controller 的 spec 指纹三处共用的**唯一**实现。各自复制一份的话，哪天口径改一点
	// （比如多摘一个标签、空 map 归零的时机变了），三处就会算出不同的哈希，
	// 表现为 Pod 注解与 release 标签对不上、自愈重算得出第二个 release。
	return pod.TemplateContentHash(tmpl)
}

// validating 同样只拦 create/update，排除 status 子资源。failurePolicy 取 Fail（详细设计 8.3）。
//
// +kubebuilder:webhook:path=/validate-modelrollout-model-rollout-io-v1alpha1-modelrollout,mutating=false,failurePolicy=fail,sideEffects=None,groups=modelrollout.model-rollout.io,resources=modelrollouts,verbs=create;update,versions=v1alpha1,name=vmodelrollout-v1alpha1.kb.io,admissionReviewVersions=v1

// ModelRolloutValidator 只拒绝，不改字段（详细设计 8.3：拒绝写在 mutating 里报错会带上被改过的对象，用户看不懂）。
type ModelRolloutValidator struct{}

// ValidateCreate implements admission.Validator so a webhook will be registered for the type ModelRollout.
func (v *ModelRolloutValidator) ValidateCreate(_ context.Context, obj *modelrolloutv1alpha1.ModelRollout) (admission.Warnings, error) {
	modelrolloutlog.Info("Validation for ModelRollout upon creation", "name", obj.GetName())

	return nil, validateSpec(obj, nil)
}

// ValidateUpdate implements admission.Validator so a webhook will be registered for the type ModelRollout.
//
// 两条必须处理的：
//  1. spec 没有实质变化就直接放行。否则删除中的 CR 改 finalizer 会被拒，卡在 Terminating 出不去；
//  2. modelMemoryBytes 不可变（D37），值变了要拒——写下去只能删 CR 重建。
func (v *ModelRolloutValidator) ValidateUpdate(_ context.Context, oldObj, newObj *modelrolloutv1alpha1.ModelRollout) (admission.Warnings, error) {
	modelrolloutlog.Info("Validation for ModelRollout upon update", "name", newObj.GetName())

	// 删除中一律放行：这时 update 只可能是在摘 finalizer 或控制器在收尾，拦住它对象永远删不掉。
	if newObj.DeletionTimestamp != nil {
		return nil, nil
	}

	// rules 分不出「只拦 spec 字段」，finalizer 和纯 metadata 更新走的是同一个 update 动词，
	// 所以在这里判：spec 没有实质变化就放行（详细设计 8.3）。
	if sameSpecContent(oldObj.Spec, newObj.Spec) {
		return nil, nil
	}

	return nil, validateSpec(newObj, &oldObj.Spec)
}

// ValidateDelete implements admission.Validator so a webhook will be registered for the type ModelRollout.
//
// 删除不做校验：rules 里也没有 delete 动词（只有 create/update），这个方法是占位。
func (v *ModelRolloutValidator) ValidateDelete(_ context.Context, obj *modelrolloutv1alpha1.ModelRollout) (admission.Warnings, error) {
	modelrolloutlog.Info("Validation for ModelRollout upon deletion", "name", obj.GetName())

	return nil, nil
}

// validateSpec 按详细设计 8.3 流程图的顺序跑拒绝链，碰到第一条不满足就返回。
//
// 顺序是定死的：同一个对象可能同时违反多条，先报哪一条决定用户看到什么、先改哪一处。
// 注释里的「节点 X」对应 8.3 流程图上的判定节点。old 为 nil 表示创建。
//
// 它自己不改任何字段：清洗已经由 mutating 落盘（详细设计 8.3「职责不能混」）。
func validateSpec(obj *modelrolloutv1alpha1.ModelRollout, old *modelrolloutv1alpha1.ModelRolloutSpec) error {
	spec := &obj.Spec
	name := obj.GetName()

	// 节点 B：replicas 大于 0。
	if spec.Replicas <= 0 {
		return deny(name, "spec.replicas=%d 必须大于 0。副本数为 0 时没有任何 Pod 能服务，状态机会一直判容量不足；请把 spec.replicas 改成 >= 1。", spec.Replicas)
	}

	// 节点 C：revision 是权重 digest，不接受 tag（详细设计 2.2）。
	if !digestPattern.MatchString(spec.Revision) {
		return deny(name, "spec.revision=%q 不是合法 digest。它必须是 sha256: 加 64 位小写十六进制，不接受 tag（例：sha256:0123…cdef）；请把镜像 tag 换成权重文件的 digest。", spec.Revision)
	}

	// 节点 D：modelMemoryBytes 大于 0，且更新时不可变（D37）。
	if spec.ModelMemoryBytes <= 0 {
		return deny(name, "spec.modelMemoryBytes=%d 必须大于 0。它表示单个副本在一张卡上的显存占用，填 0 会让容量计算放行一个其实装不下的部署；请填实际占用字节数。", spec.ModelMemoryBytes)
	}
	if old != nil && old.ModelMemoryBytes != spec.ModelMemoryBytes {
		return deny(name, "spec.modelMemoryBytes 不可变（D37）：原值 %d，新值 %d。它参与容量计算，已经按旧值建好的 Pod 还占着旧显存；请改回 %d，确实要换显存占用只能删除本 CR 后重建。",
			old.ModelMemoryBytes, spec.ModelMemoryBytes, old.ModelMemoryBytes)
	}

	// 节点 E：rollbackReplicas 不大于 replicas。
	// 观察期实际占用 replicas+rollbackReplicas 份显存，surge 判断按两份 replicas 算容量，前者要能覆盖后者。
	if spec.RollbackReplicas > spec.Replicas {
		return deny(name, "spec.rollbackReplicas=%d 大于 spec.replicas=%d。观察期会同时占用 replicas+rollbackReplicas 份显存，surge 判断只按两份 replicas 算容量，前者必须能覆盖后者；请把 spec.rollbackReplicas 调到 <= %d。",
			spec.RollbackReplicas, spec.Replicas, spec.Replicas)
	}

	// 节点 G：capacityPolicy 在枚举内（详细设计 2.2）。
	if !validCapacityPolicy(spec.CapacityPolicy) {
		return deny(name, "spec.capacityPolicy=%q 不是合法取值，只能是 %q（容量不足就失败）或 %q（先缩旧版本腾地方）；请改成其中之一。",
			spec.CapacityPolicy, modelrolloutv1alpha1.CapacityPolicyFail, modelrolloutv1alpha1.CapacityPolicyScaleInFirst)
	}

	// 节点 H：template 能解析，且里面没有 ownerReference。
	tmpl, err := spec.PodTemplate()
	if err != nil {
		return deny(name, "spec.template 无法解析成 PodTemplateSpec（%v）。控制器要用它建 Pod，必须是完整的 Pod 模板 JSON；请检查字段结构。", err)
	}
	if tmpl == nil {
		return deny(name, "spec.template 不能为空。控制器要用它建 Pod；请填一个完整的 PodTemplateSpec。")
	}
	if n := len(tmpl.OwnerReferences); n > 0 {
		return deny(name, "spec.template.metadata.ownerReferences 有 %d 条，模板里不能带 ownerReference。Pod 的属主关系由控制器自己写，模板里带了会和垃圾回收抢所有权，Pod 被提前删掉；请删掉整个 spec.template.metadata.ownerReferences 字段。", n)
	}

	// 节点 H1：至少一个容器声明 containerPort 等于 servicePort，且所有容器 nvidia.com/gpu 之和等于 1。
	if !modelrolloutv1alpha1.DeclaresPort(tmpl, spec.ServicePort) {
		return deny(name, "没有任何容器声明 containerPort=%d（spec.servicePort）。Service 按这个端口把流量转给 Pod，没声明就永远连不上；请在容器的 ports 里加上 containerPort: %d，或者把 spec.servicePort 改成容器实际声明的端口。",
			spec.ServicePort, spec.ServicePort)
	}
	if gpu := modelrolloutv1alpha1.GPURequest(tmpl); gpu != 1 {
		return deny(name, "所有容器的 %s 之和是 %d，必须等于 1（未声明按 0 计）。这是单卡单副本前提（D36）：申请多了调度不上，少了会和别的副本抢显存；请让全部容器加起来恰好申请 1 张卡。",
			modelrolloutv1alpha1.ResourceNvidiaGPU, gpu)
	}

	// 节点 J：conflictPolicy 在枚举内。
	// 流程图里它排在 H1 之后，这里保持一致（顺序决定用户先看到哪条错误）。
	if !validConflictPolicy(spec.ConflictPolicy) {
		return deny(name, "spec.conflictPolicy=%q 不是合法取值，只能是 %q（发布中 spec 变了就中止本次发布）或 %q（直接拒绝新的 spec）；请改成其中之一。",
			spec.ConflictPolicy, modelrolloutv1alpha1.ConflictPolicyAbort, modelrolloutv1alpha1.ConflictPolicyReject)
	}

	// 节点 J3：analysis.duration 不小于 90。
	// 实际采样间隔 11 到 13 秒，判定至少要 3 个点，90 秒才留得出余量（详细设计 8.3）。
	if spec.Analysis.Duration < modelrolloutv1alpha1.MinAnalysisDurationSeconds {
		return deny(name, "spec.analysis.duration=%d 秒小于下限 %d。采样间隔约 11 到 13 秒，判定至少要 3 个点，90 秒才留得出余量；请改成 >= %d。",
			spec.Analysis.Duration, modelrolloutv1alpha1.MinAnalysisDurationSeconds, modelrolloutv1alpha1.MinAnalysisDurationSeconds)
	}

	// 节点 J4：warmupPrompts 与 warmupCount 必须一起看（详细设计 8.3）。
	//
	// 三种组合：
	//   - 没写 warmupPrompts（nil）+ count>0：用内置的三条通用 prompt，**合法**。
	//     这是最常见的默认场景，不能拒。
	//   - 显式写空列表 [] + count>0：用户明确要「没有 prompt 但发 20 条」，无意义，拒。
	//   - 显式空列表 [] + count=0：跳过预热，合法。
	//
	// 所以判据必须区分 nil 与「非 nil 但长度为 0」。只看 len==0 会把默认场景也拒掉。
	if spec.WarmupPrompts != nil && len(spec.WarmupPrompts) == 0 && spec.WarmupCountOrDefault() != 0 {
		return deny(name, "spec.warmupPrompts 显式写成空列表，但 spec.warmupCount=%d 不为 0。留空（不写这个字段）会用内置的三条通用 prompt；真想跳过预热就把 warmupCount 设成 0，两个字段必须一起改。",
			spec.WarmupCountOrDefault())
	}

	// 节点 J5：readinessPath 只能是这两个值（详细设计 2.2、8.3）。
	if spec.ReadinessPath != modelrolloutv1alpha1.ReadinessPathChatCompletions &&
		spec.ReadinessPath != modelrolloutv1alpha1.ReadinessPathCompletions {
		return deny(name, "spec.readinessPath=%q 不合法，只接受 %q 或 %q。探测请求体按这两条路径构造，其它值会 404，Pod 永远达不到就绪；请改成其中之一。",
			spec.ReadinessPath, modelrolloutv1alpha1.ReadinessPathChatCompletions, modelrolloutv1alpha1.ReadinessPathCompletions)
	}

	// 节点 J6：deployDeadlineSeconds 不小于 loadTimeoutSeconds + 300。
	if need := spec.LoadTimeoutSeconds + modelrolloutv1alpha1.DeployDeadlineOverheadSeconds; spec.DeployDeadlineSeconds < need {
		return deny(name, "spec.deployDeadlineSeconds=%d 小于 spec.loadTimeoutSeconds+%d=%d。首次部署的时限必须盖住一次完整的加载超时再加 %d 秒余量，否则权重还没加载到上限就被判超时；请把 spec.deployDeadlineSeconds 改成 >= %d。",
			spec.DeployDeadlineSeconds, modelrolloutv1alpha1.DeployDeadlineOverheadSeconds, need,
			modelrolloutv1alpha1.DeployDeadlineOverheadSeconds, need)
	}

	// 节点 K1：runtime.protocol 只能是本期支持的协议。
	// CRD 的 enum 已经挡了一道，这里再挡一次是因为 ENABLE_WEBHOOKS=false 时
	// schema 仍然生效、而 webhook 关掉后 controller 会直接拿到非法值。
	if p := spec.Runtime.Protocol; p != "" && p != modelrolloutv1alpha1.ProtocolOpenAI {
		return deny(name, "spec.runtime.protocol=%q 不是本期支持的协议，只接受 %q（OpenAI 兼容）。兼容性按接口行为判断，不按引擎名判断：vLLM、SGLang、TGI 只要符合该协议就用同一个值；请改成 %q 或删掉这个字段。",
			p, modelrolloutv1alpha1.ProtocolOpenAI, modelrolloutv1alpha1.ProtocolOpenAI)
	}

	// 节点 K2：runtime.authSecretRef 必须是合法的 Secret 名。
	//
	// 「同 namespace」是结构性保证：控制器只在本 CR 的 namespace 里查这个 Secret，
	// 根本不会跨 namespace 解析，所以这里只需要校验名字格式。
	if ref := spec.Runtime.AuthSecretRef; ref != "" {
		if errs := validation.IsDNS1123Subdomain(ref); len(errs) > 0 {
			return deny(name, "spec.runtime.authSecretRef=%q 不是合法的 Secret 名（%s）。它会被当作本 namespace 下的 Secret 名直接查表；请填 Secret 的 metadata.name。",
				ref, strings.Join(errs, "；"))
		}
	}

	// 节点 K3：analysis.endpoint 的写法。
	if err := modelrolloutv1alpha1.ValidateMetricsEndpoint(spec.Analysis.Endpoint); err != nil {
		return deny(name, "%v。允许三种写法：/自定义路径、端口号、端口号/路径；留空表示用 servicePort 加 /metrics。", err)
	}

	return nil
}

// deny 统一拒绝文案的格式：先说是拒绝、哪个对象，再写字段、原因和改法。
//
// 用户是从 kubectl apply 的报错里看到这段文字的，所以每一条都要能直接回答
// 「哪个字段、为什么不行、怎么改」。
func deny(name, format string, args ...any) error {
	return fmt.Errorf("拒绝 ModelRollout %q：%s", name, fmt.Sprintf(format, args...))
}

// validCapacityPolicy 判断 capacityPolicy 是否为枚举值（详细设计 2.2：fail / scale-in-first）。
func validCapacityPolicy(policy string) bool {
	return policy == modelrolloutv1alpha1.CapacityPolicyFail ||
		policy == modelrolloutv1alpha1.CapacityPolicyScaleInFirst
}

// validConflictPolicy 判断 conflictPolicy 是否为枚举值（详细设计 2.2：abort / reject）。
func validConflictPolicy(policy string) bool {
	return policy == modelrolloutv1alpha1.ConflictPolicyAbort ||
		policy == modelrolloutv1alpha1.ConflictPolicyReject
}

// sameSpecContent 判断两份 spec 有没有实质变化（详细设计 8.3）。
//
// 为什么不直接 reflect.DeepEqual：spec.template 是 RawExtension，比的是原始 JSON 字节，
// 而 apiserver 落盘后读回来的字段顺序不一定和提交时一样。按字节比会把「没改」判成「改了」，
// 于是删除中的 CR 摘 finalizer 也要走一遍拒绝链，卡在 Terminating 出不去。
// 这里先解码成 any（UseNumber 保住整数精度）再按 key 排序重新编码：字段顺序、空白都不影响结果。
func sameSpecContent(a, b modelrolloutv1alpha1.ModelRolloutSpec) bool {
	return bytes.Equal(canonicalSpec(a), canonicalSpec(b))
}

// canonicalSpec 把 spec 规范化成可比较的字节串。编解码失败时退回原始字节：
// 这条路径只用于判「变没变」，不能因为它把删除流程拦住。
func canonicalSpec(spec modelrolloutv1alpha1.ModelRolloutSpec) []byte {
	raw, err := json.Marshal(spec)
	if err != nil {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var decoded any
	if err := dec.Decode(&decoded); err != nil {
		return raw
	}
	out, err := json.Marshal(decoded)
	if err != nil {
		return raw
	}
	return out
}
