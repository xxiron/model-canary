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

// 本文件的取值集合是**闭集**，所有值都必须与设计文档一致，不许自造：
//   Phase 取值     -> 详细设计 3.1 / 12.8
//   Reason* 取值  -> 详细设计 9.2
//   Condition*  -> 详细设计 12.4
//   Label/Annotation -> 详细设计 2.3
//   Default*        -> 详细设计 2.2（CRD schema 默认值的唯一来源）

// Phase 是 ModelRollout 的阶段，共 12 个，取值集合见详细设计 3.1、3.2。
type Phase string

const (
	PhaseIdle         Phase = "Idle"
	PhasePreflight    Phase = "Preflight"
	PhaseScaleIn      Phase = "ScaleIn"
	PhaseScaleOut     Phase = "ScaleOut"
	PhaseWarming      Phase = "Warming"
	PhaseTrafficShift Phase = "TrafficShift"
	PhaseAnalysis     Phase = "Analysis"
	PhaseRollingBack  Phase = "RollingBack"
	PhaseRebuilding   Phase = "Rebuilding"
	PhasePromoted     Phase = "Promoted"
	PhaseRolledBack   Phase = "RolledBack"
	PhaseFailed       Phase = "Failed"
)

// IsTerminal 返回该阶段是否属于终态（详细设计 3.3：Idle、Promoted、RolledBack、Failed 豁免超时判定）。
func (p Phase) IsTerminal() bool {
	switch p {
	case PhaseIdle, PhasePromoted, PhaseRolledBack, PhaseFailed:
		return true
	default:
		return false
	}
}

// IsRollback 返回该阶段是否属于回滚中的两阶段（详细设计 3.2：回滚两阶段拒绝 spec 变更、不刷新基准）。
func (p Phase) IsRollback() bool {
	return p == PhaseRollingBack || p == PhaseRebuilding
}

// 异常 reason 枚举，见详细设计 9.2。阶段名（Promoted、RolledBack 等）不进这张表，但它们是
// phaseReason 的合法取值，成功迁移时直接取阶段名。
const (
	ReasonCapacityInsufficient = "CapacityInsufficient"
	ReasonNodeCapacityUnknown  = "NodeCapacityUnknown"
	ReasonImagePullFailed      = "ImagePullFailed"
	ReasonWeightLoadFailed     = "WeightLoadFailed"
	ReasonReadinessTimeout     = "ReadinessTimeout"
	ReasonWarmupFailed         = "WarmupFailed"
	ReasonAnalysisFailed       = "AnalysisFailed"
	// ReasonAnalysisInconclusive：观察期到期但有效采样点不够，无法下结论。
	// 它不是失败：证据不足不判失败（方案 2 节），处置是放行 + 告警 + 允许人工回滚。
	ReasonAnalysisInconclusive = "AnalysisInconclusive"
	ReasonPropagationTimeout   = "PropagationTimeout"
	ReasonProbeUnreachable     = "ProbeUnreachable"
	ReasonRevisionCollision    = "RevisionCollision"
	ReasonPendingTooLong       = "PendingTooLong"
	ReasonTimeout              = "Timeout"
	ReasonSpecConflict         = "SpecConflict"
	ReasonServiceConflict      = "ServiceConflict"
	ReasonRebuildExhausted     = "RebuildExhausted"
	ReasonSelectorSelfHealed   = "SelectorSelfHealed"
	ReasonCrashLoopBackOff     = "CrashLoopBackOff"
	ReasonContainerOOM         = "ContainerOOM"
	ReasonNoAvailableReplica   = "NoAvailableReplica"
	ReasonRollbackBlocked      = "RollbackBlocked"
	ReasonAborted              = "Aborted"
	// ReasonAuthSecretChanged：回滚要用的凭据已经和发布时不一样了。
	// 继续回滚会拿一套不同的凭据发布，而且没有任何迹象，所以明确失败让人先恢复凭据。
	ReasonAuthSecretChanged = "AuthSecretChanged"
)

// Condition 类型只有三个，见详细设计 12.4。不自造。
const (
	ConditionCapacityAvailable = "CapacityAvailable"
	ConditionServiceReady      = "ServiceReady"
	ConditionDegraded          = "Degraded"
)

// Degraded 的 reason 闭集，见详细设计 12.4。前五项与 9.2 的 Event reason 同名。
const (
	ReasonReplicaShortfall = "ReplicaShortfall"
	ReasonRetryExhausted   = "RetryExhausted"
	ReasonApiError         = "ApiError"
)

// Condition 的 status 取值。
const (
	ConditionTrue    = "True"
	ConditionFalse   = "False"
	ConditionUnknown = "Unknown"
)

// 标签与注解，见详细设计 2.3。Pod 上写 name/revision/release 三个标签，
// revision-full/template-hash/memory-bytes 写注解；CR 上只用 retry 注解。
const (
	LabelName     = "model-rollout/name"
	LabelRevision = "model-rollout/revision"
	LabelRelease  = "model-rollout/release"

	AnnotationRevisionFull = "model-rollout/revision-full"
	AnnotationTemplateHash = "model-rollout/template-hash"
	AnnotationMemoryBytes  = "model-rollout/memory-bytes"
	AnnotationRetry        = "model-rollout/retry"

	// LabelNodeGPUMemoryBytes 是节点上的显存标签，容量计算的唯一显存来源（详细设计 5.1）。
	LabelNodeGPUMemoryBytes = "model-rollout/gpu-memory-bytes"
)

// ProbePassedCondition 是注入 Pod readinessGates 的条件名，写死成常量（详细设计 2.2）。
const ProbePassedCondition = "model-rollout/ProbePassed"

// Finalizer 由控制器自己加和摘（详细设计 4.1）。
const Finalizer = "model-rollout.io/finalizer"

// 容器端口与 GPU 资源名，webhook 校验与 PodManager 都要用。
const ResourceNvidiaGPU = "nvidia.com/gpu"

// readinessPath 的合法取值（详细设计 2.2、8.3），只允许这两个。
const (
	ReadinessPathChatCompletions = "/v1/chat/completions"
	ReadinessPathCompletions     = "/v1/completions"
)

// 枚举取值（详细设计 2.2）。
const (
	CapacityPolicyFail         = "fail"
	CapacityPolicyScaleInFirst = "scale-in-first"

	ConflictPolicyAbort  = "abort"
	ConflictPolicyReject = "reject"

	UnitMillisecond = "ms"
	UnitSecond      = "s"
)

// 默认值，见详细设计 2.2。CRD schema 的 default 标记指向这些常量，
// 不要在 webhook 里再做一遍 defaulting。
const (
	DefaultReplicas                int32 = 1
	DefaultRollbackReplicas        int32 = 1
	DefaultServicePort             int32 = 8000
	DefaultProgressDeadlineSeconds int32 = 600
	DefaultRolloutTimeoutSeconds   int32 = 3600
	DefaultDeployDeadlineSeconds   int32 = 1800
	DefaultPendingTimeoutSeconds   int32 = 60
	DefaultNotReadyTimeoutSeconds  int32 = 300
	DefaultLoadTimeoutSeconds      int32 = 1200
	// DefaultProbeInitialDelaySeconds 是「容器启动后多久开始探测」的默认值。
	//
	// 取 30 秒，语义对标 k8s 的 initialDelaySeconds。它只决定什么时候开始看，
	// 所以宁小勿大：探早了只是浪费几次请求，探晚了一天都在瞎等。
	// 和 loadTimeoutSeconds（1200）方向相反，两个参数分工见 modelrollout_types.go。
	DefaultProbeInitialDelaySeconds int32 = 30
	DefaultMaxRebuildAttempts       int32 = 5
	DefaultReadinessTTFTMillis      int32 = 2000
	DefaultTrafficShiftDelaySeconds int32 = 10
	DefaultWarmupCount              int32 = 20
	DefaultFailedTTLSeconds         int32 = 3600
	DefaultAnalysisDurationSeconds  int32 = 300
	DefaultAnalysisFailureThreshold int32 = 3
	DefaultAnalysisMetricName             = "vllm:time_to_first_token_seconds"
	DefaultAnalysisMetricUnit             = UnitMillisecond
	DefaultAnalysisMetricThreshold  int64 = 2000
	DefaultAnalysisMetricQuantile   int32 = 95

	// MinAnalysisDurationSeconds 是 analysis.duration 的下限（详细设计 8.3：小于 90 秒要拒）。
	MinAnalysisDurationSeconds int32 = 90
	// DeployDeadlineOverheadSeconds 是 deployDeadlineSeconds 相对 loadTimeoutSeconds 的余量（详细设计 8.3）。
	DeployDeadlineOverheadSeconds int32 = 300
	// MaxProbeConcurrency 是 Pod 之间探测/预热的并发上限（详细设计 5.2）。
	MaxProbeConcurrency = 4
	// MaxRevisionHistory 是 status.revisionHistory 保留条数（详细设计 12.7：超过 5 条丢最早）。
	MaxRevisionHistory = 5
	// DefaultSteadyStateIntervalSeconds 是稳态巡检间隔（详细设计 12.6）。
	DefaultSteadyStateIntervalSeconds = 30
	// DefaultProbeRetryIntervalSeconds 是探测失败后的重试间隔（详细设计 8.2）。
	DefaultProbeRetryIntervalSeconds = 5
	// DefaultAnalysisSampleIntervalSeconds 是观察期采样间隔（详细设计 5.3:每 10 秒采一次）。
	DefaultAnalysisSampleIntervalSeconds = 10
	// DefaultWarmupWaveIntervalSeconds 是预热波次间隔（详细设计 5.2：发完 RequeueAfter 3 秒）。
	DefaultWarmupWaveIntervalSeconds = 3
)

// DefaultWarmupPrompts 是内置的三条通用 prompt（详细设计 2.2）。
// 在 chat 路径上包成 user message，在 completions 路径上直接作 prompt。
var DefaultWarmupPrompts = []string{
	"Say hello in one short sentence.",
	"List three colors.",
	"Summarize the concept of a GPU in one sentence.",
}
