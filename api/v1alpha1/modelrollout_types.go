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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// ModelRolloutSpec 对应需求文档 / 详细设计 2.1、2.2。默认值全部写在 CRD schema 里，
// 不用 webhook 填（详细设计 2.2 最后一段）。
//
// 字段分两类：
//   - 影响 Pod 的（revision、template、modelMemoryBytes）：变化即进入发布路径；
//   - 只影响流量 / 超时 / 判据的：不进 spec 指纹，不进发布判定（详细设计 12.3）。
type ModelRolloutSpec struct {
	// Replicas 是服务级期望副本数，必填，无默认。
	Replicas int32 `json:"replicas"`

	// Revision 是权重 digest，必填，不接受 tag（详细设计 2.2）。
	Revision string `json:"revision"`

	// Template 是 Pod 模板，必填。控制器会接管 name/revision/release 三个标签，
	// 用户的其它 labels/annotations 保留（详细设计 2.3、8.3）。
	//
	// 用 RawExtension 而不是 corev1.PodTemplateSpec：后者会让 controller-gen 把整个内置
	// PodSpec schema 展开进 CRD（1.88MB）。这里只做透传，清洗由 mutating webhook 负责，
	// CRD 不需要逐字段校验。取值用 PodTemplateSpecOf 反序列化。
	// +required
	Template runtime.RawExtension `json:"template"`

	// ModelMemoryBytes 是单个副本在一张卡上的显存占用，必填，且更新时不可改（详细设计 8.3）。
	//
	// Minimum=1 是容量计算的兜底：这个值是容量算法里所有除法的分母，
	// 为 0 会让 capacity.Plan 除零 panic，而 manager 是单进程，会让所有 CR 一起停摆。
	// webhook 会拒 0，但 webhook 可以被关掉（ENABLE_WEBHOOKS=false），所以 schema 也要挡。
	// +kubebuilder:validation:Minimum=1
	ModelMemoryBytes int64 `json:"modelMemoryBytes"`

	// CapacityPolicy 是容量不足时的处理方式。
	// +kubebuilder:validation:Enum=fail;scale-in-first
	// +kubebuilder:default="fail"
	// +optional
	CapacityPolicy string `json:"capacityPolicy,omitempty"`

	// ConflictPolicy 是发布中 spec 再变化时的处理方式。
	// +kubebuilder:validation:Enum=abort;reject
	// +kubebuilder:default="abort"
	// +optional
	ConflictPolicy string `json:"conflictPolicy,omitempty"`

	// RollbackReplicas 是观察期保留的旧副本数，必须不大于 replicas（详细设计 8.3）。
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	// +optional
	RollbackReplicas int32 `json:"rollbackReplicas,omitempty"`

	// ServicePort 是 Service 的端口，必填声明在 template 的容器端口里（详细设计 8.3）。
	// +kubebuilder:default=8000
	// +kubebuilder:validation:Minimum=1
	// +optional
	ServicePort int32 `json:"servicePort,omitempty"`

	// ProgressDeadlineSeconds 是单阶段无进展的超时（详细设计 2.2、3.3）。
	// +kubebuilder:default=600
	// +kubebuilder:validation:Minimum=1
	// +optional
	ProgressDeadlineSeconds int32 `json:"progressDeadlineSeconds,omitempty"`

	// RolloutTimeoutSeconds 是整个发布的总超时。
	// +kubebuilder:default=3600
	// +kubebuilder:validation:Minimum=1
	// +optional
	RolloutTimeoutSeconds int32 `json:"rolloutTimeoutSeconds,omitempty"`

	// DeployDeadlineSeconds 是首次部署从 Preflight 到预热完成的时限，
	// 必须不小于 loadTimeoutSeconds + 300（详细设计 2.2、8.3）。
	// +kubebuilder:default=1800
	// +kubebuilder:validation:Minimum=1
	// +optional
	DeployDeadlineSeconds int32 `json:"deployDeadlineSeconds,omitempty"`

	// PendingTimeoutSeconds 是 Pod Pending 多久后重算容量。
	// +kubebuilder:default=60
	// +kubebuilder:validation:Minimum=1
	// +optional
	PendingTimeoutSeconds int32 `json:"pendingTimeoutSeconds,omitempty"`

	// NotReadyTimeoutSeconds 是 Pod NotReady 多久后重建（加载期按 loadTimeoutSeconds 排除）。
	// +kubebuilder:default=300
	// +kubebuilder:validation:Minimum=1
	// +optional
	NotReadyTimeoutSeconds int32 `json:"notReadyTimeoutSeconds,omitempty"`

	// LoadTimeoutSeconds 是「最多允许容器多久不提供服务」的上限。
	//
	// 它只服务两个运行时目标（详细设计 2.2、3.3、5.1）：
	//   - 僵死重建的豁免：超过这个时长才允许按未就绪重建，避免反复杀掉正在读权重的 Pod；
	//   - 超时判定的「有进展」：在这之内算正常加载，不判阶段超时。
	//
	// 它**不**决定什么时候开始探测——那是 probeInitialDelaySeconds 的事。
	// 两个参数方向相反：这个宁大勿小（错杀一次要重读几十分钟权重），
	// 那个宁小勿大（只是决定什么时候开始看）。
	// +kubebuilder:default=1200
	// +kubebuilder:validation:Minimum=1
	// +optional
	LoadTimeoutSeconds int32 `json:"loadTimeoutSeconds,omitempty"`

	// ProbeInitialDelaySeconds 是容器启动后等多久才开始发就绪探测。
	//
	// 它只回答一个问题：什么时候开始看。
	// 之前这个职责被 loadTimeoutSeconds 兼着（默认 1200 秒），结果是 vLLM 60 秒就绪
	// 也要等满 20 分钟才会被发现，每次发布至少 20 分钟。
	//
	// 语义对标 k8s 的 initialDelaySeconds：宁小勿大。
	// 探早了只是浪费几次请求（Pod 本来就没就绪，判未就绪是对的），
	// 探晚了一整天都在瞎等。0 表示容器一起来就探。
	// +kubebuilder:default=30
	// +kubebuilder:validation:Minimum=0
	// +optional
	ProbeInitialDelaySeconds int32 `json:"probeInitialDelaySeconds,omitempty"`

	// MaxRebuildAttempts 是同一位置连续重建次数上限。
	// +kubebuilder:default=5
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxRebuildAttempts int32 `json:"maxRebuildAttempts,omitempty"`

	// ReadinessPath 只允许 /v1/chat/completions 和 /v1/completions。
	// +kubebuilder:validation:Enum=/v1/chat/completions;/v1/completions
	// +kubebuilder:default="/v1/chat/completions"
	// +optional
	ReadinessPath string `json:"readinessPath,omitempty"`

	// ReadinessTTFTMillis 是探测二的首 token 延迟阈值，单位毫秒。
	// +kubebuilder:default=2000
	// +kubebuilder:validation:Minimum=1
	// +optional
	ReadinessTTFTMillis int32 `json:"readinessTTFTMillis,omitempty"`

	// PerformanceProbeEnabled 控制探测二要不要做首 token 延迟验收。
	//
	// 用指针三态：nil 表示「没写」，按 true 处理，保持既有行为——TTFT 门栏一直是
	// 默认生效的，悄悄改成默认关闭会静默削弱现网的就绪判据。
	// 显式 false 才降级为「请求能返回 token 就算就绪」，此时 TTFT 与 TPS 都不参与判定。
	//
	// 字段与 readinessPath / readinessTTFTMillis 平级而不是收进 readiness 子对象：
	// 同一个概念不能两种写法，既有两个 readiness* 字段已经在顶层了。
	// +optional
	PerformanceProbeEnabled *bool `json:"performanceProbeEnabled,omitempty"`

	// Runtime 是推理服务的协议层配置。
	// +optional
	Runtime RuntimeSpec `json:"runtime,omitzero"`

	// TrafficShiftDelaySeconds 是切流后等传播的时间。
	// +kubebuilder:default=10
	// +kubebuilder:validation:Minimum=0
	// +optional
	TrafficShiftDelaySeconds int32 `json:"trafficShiftDelaySeconds,omitempty"`

	// AutoRollback 决定观察期分析失败是否自动回滚。
	// +kubebuilder:default=true
	// +optional
	AutoRollback bool `json:"autoRollback,omitempty"`

	// WarmupCount 是每个 Pod 预热发几条。设为 0 表示跳过预热（详细设计 8.3）。
	//
	// 用指针而不是 int32：设计明确允许「显式写 0 跳过预热」，而 int32 + omitempty
	// 会把 0 当零值丢掉，apiserver 于是套用 CRD 默认值 20 —— 用户写 0 表达不出来。
	// 指针的 nil 才是「没写」，此时 CRD 的 default=20 生效。
	// 读的地方一律用 WarmupCountOrDefault()，不要直接解引用。
	// +kubebuilder:default=20
	// +kubebuilder:validation:Minimum=0
	// +optional
	WarmupCount *int32 `json:"warmupCount,omitempty"`

	// WarmupPrompts 是预热用的固定请求体，留空时用内置的三条通用 prompt。
	// +optional
	WarmupPrompts []string `json:"warmupPrompts,omitempty"`

	// FailedTTLSeconds 是失败现场保留多久，0 表示不自动清理（详细设计 4.7）。
	// +kubebuilder:default=3600
	// +kubebuilder:validation:Minimum=0
	// +optional
	FailedTTLSeconds int32 `json:"failedTTLSeconds,omitempty"`

	// Analysis 是观察期的判据（详细设计 2.2、5.3）。
	// +optional
	Analysis AnalysisSpec `json:"analysis,omitzero"`
}

// AnalysisSpec 是观察期分析配置。
type AnalysisSpec struct {
	// Enabled 控制整个业务指标分析阶段。
	//
	// 指针三态：nil 表示没写，按 true 处理（保持既有行为）；显式 false 时跳过指标判定，
	// Analysis 阶段只等 duration 到期就通过，且不再要求服务暴露 /metrics。
	// 与「metrics 置空」的区别：置空仍然会去抓 /metrics（只是没有判据），
	// enabled=false 是连抓都不抓。
	// +optional
	Enabled *bool `json:"enabled,omitempty"`

	// Endpoint 是可选的独立指标端点，用来覆盖「servicePort + /metrics」的默认拼法。
	//
	// 允许三种写法："/自定义路径"、"端口"、"端口/路径"。留空即默认。
	// 一些服务把 /metrics 开在管理端口（比如 8081）而不是推理端口上，没有这个字段
	// 就只能改 servicePort，而那会连带改 Service 和探测目标。
	// +optional
	Endpoint string `json:"endpoint,omitempty"`

	// Duration 是观察期长度，秒，下限 90（详细设计 8.3）。
	// +kubebuilder:default=300
	// +kubebuilder:validation:Minimum=90
	// +optional
	Duration int32 `json:"duration,omitempty"`

	// FailureThreshold 是连续几个点不达标就回滚。
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=1
	// +optional
	FailureThreshold int32 `json:"failureThreshold,omitempty"`

	// Metrics 是判据列表，每条描述一条序列（v1 只采 Pod 的 /metrics）。
	// 显式置空表示不做指标判定，只按 duration 到期通过。
	// +kubebuilder:default={{"name":"vllm:time_to_first_token_seconds","unit":"ms","threshold":2000,"quantilePercent":95}}
	// +optional
	Metrics []MetricRule `json:"metrics,omitempty"`
}

// MetricRule 是一条指标判据（详细设计 2.2、5.3）。
// 一个规则只能描述一条序列，装不下分子和分母两路指标，配不成比率的不要当判据用。
type MetricRule struct {
	// Name 是指标名，默认 vllm:time_to_first_token_seconds。
	Name string `json:"name"`

	// Unit 是指标的比较单位，vLLM histogram 的上界是秒，比较前统一换算成毫秒（详细设计 2.2）。
	// +kubebuilder:validation:Enum=ms;s
	// +kubebuilder:default="ms"
	// +optional
	Unit string `json:"unit,omitempty"`

	// Threshold 是阈值，单位同 Unit。CRD 里不出现 float。
	Threshold int64 `json:"threshold"`

	// QuantilePercent 为 0 表示直接读 gauge，1 到 100 表示按 histogram bucket 算对应分位。
	// +kubebuilder:default=95
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	// +optional
	QuantilePercent int32 `json:"quantilePercent,omitempty"`
}

// ModelRolloutStatus 对应详细设计 2.1 的 Status 类图与 12.7 的写入/清理时机表。
// 所有字段都由 StatusStore 按字段级 Patch 写入，不做整对象覆盖（详细设计 6.3）。
type ModelRolloutStatus struct {
	// Phase 是当前阶段，即使 Idle 也要写（详细设计 12.7）。
	// +kubebuilder:default="Idle"
	// +optional
	Phase Phase `json:"phase,omitempty"`

	// PhaseReason 随 phase 变化写，进阶段写阶段名，阶段内异常改写成 Event reason（详细设计 12.8）。
	// +optional
	PhaseReason string `json:"phaseReason,omitempty"`

	// ActiveRevision 是本次发布的权重 digest，进 Preflight 写，回 Idle 前清。
	// +optional
	ActiveRevision string `json:"activeRevision,omitempty"`

	// ActiveRelease 是本次发布的部署单元短哈希，与 ActiveRevision 同轮写。
	// +optional
	ActiveRelease string `json:"activeRelease,omitempty"`

	// ActiveTemplate 是本次发布的模板，失败时留给自愈拉起用（详细设计 4.7、12.7）。
	// +optional
	ActiveTemplate *runtime.RawExtension `json:"activeTemplate,omitempty"`

	// ActiveRuntime 是本次发布用到的运行配置快照，与 ActiveTemplate 同时写、同时清。
	//
	// 快照的意义是回滚可重现：回滚时用的是 stableRuntime，不是当时的 spec。
	// 用户在被拒绝的发布期间改了 spec（比如换了 model），回滚不该跟着用新值。
	// +optional
	ActiveRuntime *RuntimeSnapshot `json:"activeRuntime,omitempty"`

	// StableRuntime 是稳定版本的运行配置快照。回滚与重建都读它。
	// +optional
	StableRuntime *RuntimeSnapshot `json:"stableRuntime,omitempty"`

	// RolloutID 是一次发布的短随机串，进 Preflight 生成，进下一个发布类阶段重生成（详细设计 12.5）。
	// +optional
	RolloutID string `json:"rolloutID,omitempty"`

	// StableRevision 是当前稳定版本的权重 digest。
	// +optional
	StableRevision string `json:"stableRevision,omitempty"`

	// StableRelease 是当前稳定版本的部署单元短哈希。判断「是不是同一个部署单元」一律比它（详细设计 2.3）。
	// +optional
	StableRelease string `json:"stableRelease,omitempty"`

	// StableTemplateHash 只对 stableTemplate 单独算，回滚重建前要比一次（详细设计 12.3）。
	// +optional
	StableTemplateHash string `json:"stableTemplateHash,omitempty"`

	// StableTemplate 是 stableRelease 对应的模板，扩容和回滚重建都用它，不用 spec.template。
	// +optional
	StableTemplate *runtime.RawExtension `json:"stableTemplate,omitempty"`

	// ObservedGeneration 只给 kubectl 看，不参与判定（详细设计 4.1）。
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// ObservedSpecHash 是 spec 指纹（只覆盖 revision 和 template），用于判「要不要发布」（详细设计 12.3）。
	// +optional
	ObservedSpecHash string `json:"observedSpecHash,omitempty"`

	// ObservedReplicas 是发布期副本数快照，进 Preflight 那一轮写。
	// +optional
	ObservedReplicas int32 `json:"observedReplicas,omitempty"`

	// ObservedRetry 是 CR 上 retry 注解的值快照，参与变化判定（详细设计 4.1）。
	// +optional
	ObservedRetry string `json:"observedRetry,omitempty"`

	// LastFailedFingerprint 是回滚后记下的失败版本指纹，用来拦重复发布（详细设计 4.1）。
	// +optional
	LastFailedFingerprint string `json:"lastFailedFingerprint,omitempty"`

	// LastFailedRevision 是失败版本的完整 digest，D74 自愈拉起时用。
	// +optional
	LastFailedRevision string `json:"lastFailedRevision,omitempty"`

	// ServiceSelector 是控制器当前写进 Service 的 selector，自愈后要同步写（详细设计 4.1、12.7）。
	// +optional
	ServiceSelector map[string]string `json:"serviceSelector,omitempty"`

	// SelectorSwitchedAt 是切流那一轮写下的时刻，传播延迟从它起算。
	// +optional
	SelectorSwitchedAt *metav1.Time `json:"selectorSwitchedAt,omitempty"`

	// PhaseStartedAt 是进入当前阶段的时刻；为空时取 LastReconcileAt（详细设计 3.3）。
	// +optional
	PhaseStartedAt *metav1.Time `json:"phaseStartedAt,omitempty"`

	// LastProgressAt 是最后一次有进展的时刻。
	// +optional
	LastProgressAt *metav1.Time `json:"lastProgressAt,omitempty"`

	// LastReconcileAt 是上一次被处理的时刻，用来识别排队造成的假超时。
	// +optional
	LastReconcileAt *metav1.Time `json:"lastReconcileAt,omitempty"`

	// RolloutStartedAt 是整次发布的起点；为空且 stableRevision 为空时按首次处理。
	// +optional
	RolloutStartedAt *metav1.Time `json:"rolloutStartedAt,omitempty"`

	// RollbackStartedAt 是进入 RollingBack 的时刻，回滚耗时从它起算（9.1 的 rollback_duration_seconds）。
	//
	// 自动回滚可能走 RollingBack → Rebuilding → RolledBack，进 Rebuilding 时 phaseStartedAt
	// 会被覆盖，所以回滚起点必须单独存一份，不能借用 phaseStartedAt。
	// 进 Preflight 和回 Idle 时清空。
	// +optional
	RollbackStartedAt *metav1.Time `json:"rollbackStartedAt,omitempty"`

	// FailedSince 是进入 Failed 的时刻，TTL 从它起算。
	// +optional
	FailedSince *metav1.Time `json:"failedSince,omitempty"`

	// InterruptStartedAt 是中断窗口的起点（可用副本归零那一刻）。
	// +optional
	InterruptStartedAt *metav1.Time `json:"interruptStartedAt,omitempty"`

	// InterruptWindowSeconds 是累计中断时长，跨发布保留（详细设计 4.4、4.5、12.7）。
	// +optional
	InterruptWindowSeconds int64 `json:"interruptWindowSeconds,omitempty"`

	// RetryCount 是连续可重试错误次数，满 5 写 Degraded=RetryExhausted（详细设计 8.1、12.7）。
	// +optional
	RetryCount int32 `json:"retryCount,omitempty"`

	// ReconcileSkips 是排队豁免次数，满 3 不再豁免（详细设计 3.3）。
	// +optional
	ReconcileSkips int32 `json:"reconcileSkips,omitempty"`

	// NodeSnapshot 是进 Failed 那一轮记下的「节点名 → 显存标签」映射与节点数。
	// +optional
	NodeSnapshot map[string]string `json:"nodeSnapshot,omitempty"`

	// Conditions 只有 CapacityAvailable、ServiceReady、Degraded 三条（详细设计 12.4）。
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []Condition `json:"conditions,omitempty"`

	// RevisionHistory 记录历史发布，超过 5 条丢最早（详细设计 12.7）。
	// +optional
	RevisionHistory []RevisionRecord `json:"revisionHistory,omitempty"`

	// AnalysisState 是观察期状态，进 Preflight 时重置成空。
	// +optional
	AnalysisState *AnalysisState `json:"analysisState,omitempty"`

	// RebuildAttempts 的键是 Slot 字符串，值是重建次数（详细设计 12.2）。
	// +optional
	RebuildAttempts map[string]int32 `json:"rebuildAttempts,omitempty"`

	// ProbeState 的键是 Slot 字符串（详细设计 12.2、5.2）。
	// +optional
	ProbeState map[string]ProbeState `json:"probeState,omitempty"`

	// WarmupSent 的键是 Slot 字符串（详细设计 12.2）。
	// +optional
	WarmupSent map[string]WarmupState `json:"warmupSent,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=mr,scope=Namespaced
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Stable",type=string,JSONPath=`.status.stableRevision`
// +kubebuilder:printcolumn:name="Active",type=string,JSONPath=`.status.activeRevision`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// ModelRollout 是 ModelRollout 的 Schema。
//
// 注意：status 子资源必须开（+kubebuilder:subresource:status），控制器只写 status。
type ModelRollout struct {
	metav1.TypeMeta `json:",inline"`

	// metadata 是标准对象元数据。
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec 是用户声明的期望状态。
	// +required
	Spec ModelRolloutSpec `json:"spec"`

	// status 是控制器上报的观测状态，唯一写入口是 StatusStore。
	// +optional
	Status ModelRolloutStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ModelRolloutList 包含一组 ModelRollout。
type ModelRolloutList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ModelRollout `json:"items"`
}
