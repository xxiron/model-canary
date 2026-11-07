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

	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	modelrolloutv1alpha1 "github.com/sjx/model-rollout/api/v1alpha1"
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

// mutating 的 rules 只覆盖主资源的 create/update。删掉 delete 动词是有意的：
// 删除中要能改 finalizer，status 子资源也必须排除（详细设计 8.3）。
//
// +kubebuilder:webhook:path=/mutate-modelrollout-model-rollout-io-v1alpha1-modelrollout,mutating=true,failurePolicy=fail,sideEffects=None,groups=modelrollout.model-rollout.io,resources=modelrollouts,verbs=create;update,versions=v1alpha1,name=mmodelrollout-v1alpha1.kb.io,admissionReviewVersions=v1

// ModelRolloutDefaulter 负责清洗 spec.template。
//
// 顺序固定，结果会落盘，所以 spec 指纹只对落盘后的对象算一次，stableTemplateHash 比对才对得上。
// 默认值不在这里填。
//
// TODO(coding): 实现 8.3 末段的清洗：
//   - 强制覆盖 LabelName / LabelRevision / LabelRelease，其余 labels/annotations 保留；
//   - 注入 readinessGates: [{conditionType: model-rollout/ProbePassed}]；
//   - NodeName 清空、RestartPolicy 置 Always；
//   - TerminationGracePeriodSeconds 置 120，注入 preStop；
//   - template 带 ownerReferences 时直接拒绝（这一条在 validator 里做，这里不改）。
type ModelRolloutDefaulter struct{}

// Default implements admission.Defaulter so a webhook will be registered for the Kind ModelRollout.
func (d *ModelRolloutDefaulter) Default(_ context.Context, obj *modelrolloutv1alpha1.ModelRollout) error {
	modelrolloutlog.Info("Defaulting for ModelRollout", "name", obj.GetName())

	// TODO(coding): 按上面的清洗顺序实现。注意此时 revision 可能与 status.stableRevision 不同，
	// release 标签要按 spec.revision 算，不要用 status 里的值。

	return nil
}

// validating 同样只拦 create/update，排除 status 子资源。failurePolicy 取 Fail（详细设计 8.3）。
//
// +kubebuilder:webhook:path=/validate-modelrollout-model-rollout-io-v1alpha1-modelrollout,mutating=false,failurePolicy=fail,sideEffects=None,groups=modelrollout.model-rollout.io,resources=modelrollouts,verbs=create;update,versions=v1alpha1,name=vmodelrollout-v1alpha1.kb.io,admissionReviewVersions=v1

// ModelRolloutValidator 只拒绝，不改字段。
type ModelRolloutValidator struct{}

// ValidateCreate implements admission.Validator so a webhook will be registered for the type ModelRollout.
//
// TODO(coding): 实现 8.3 的拒绝链：replicas>0；revision 匹配 digest 格式；
// modelMemoryBytes>0 且更新时未变；rollbackReplicas<=replicas；capacityPolicy/conflictPolicy 枚举；
// template 无 ownerReference；至少一个容器声明 servicePort 且所有容器 nvidia.com/gpu 之和等于 1；
// analysis.duration>=90；warmupPrompts 非空或 warmupCount 为 0；readinessPath 枚举；
// deployDeadlineSeconds>=loadTimeoutSeconds+300。
func (v *ModelRolloutValidator) ValidateCreate(_ context.Context, obj *modelrolloutv1alpha1.ModelRollout) (admission.Warnings, error) {
	modelrolloutlog.Info("Validation for ModelRollout upon creation", "name", obj.GetName())

	return nil, nil
}

// ValidateUpdate implements admission.Validator so a webhook will be registered for the type ModelRollout.
//
// 两条必须处理的：
//  1. spec 没有实质变化就直接放行。否则删除中的 CR 改 finalizer 会被拒，卡在 Terminating 出不去；
//  2. modelMemoryBytes 不可变（D37），值变了要拒——写下只能删 CR 重建。
func (v *ModelRolloutValidator) ValidateUpdate(_ context.Context, oldObj, newObj *modelrolloutv1alpha1.ModelRollout) (admission.Warnings, error) {
	modelrolloutlog.Info("Validation for ModelRollout upon update", "name", newObj.GetName())

	if newObj.DeletionTimestamp != nil {
		return nil, nil
	}

	return nil, nil
}

// ValidateDelete implements admission.Validator so a webhook will be registered for the type ModelRollout.
//
// 删除不做校验：rules 里也没有 delete 动词（只有 create/update），这个方法是占位。
func (v *ModelRolloutValidator) ValidateDelete(_ context.Context, obj *modelrolloutv1alpha1.ModelRollout) (admission.Warnings, error) {
	modelrolloutlog.Info("Validation for ModelRollout upon deletion", "name", obj.GetName())

	return nil, nil
}
