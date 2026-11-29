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
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// 放 status 里 Map 的值类型和跨包共享的小结构（详细设计 12.2、6.1）。
// 这些类型必须在这里而不是 internal/*：一是 status 的 Map 值必须是 API 类型，
// 二是 PodManager / ReadinessProbe / CapacityPlanner 的接口都用它们做入参。

// Slot 是一个逻辑位置，键格式固定为 {release}/{index}（详细设计 6.1）。
// 很多接口用它定位位置而不是 Pod 名，因为 Pod 名每次重建都变。
type Slot struct {
	// Release 是 release 短哈希（sha256(revision-full + template-hash) 前 12 位），不是 revision 短哈希。
	Release string `json:"release"`
	// Index 是同一 release 内的副本序号，从 0 开始。
	Index int32 `json:"index"`
}

// String 返回 {release}/{index} 形式的键。
func (s Slot) String() string {
	return fmt.Sprintf("%s/%d", s.Release, s.Index)
}

// ModelRevision 一次部署用的版本标识（详细设计 2.3、12.3）。
// 这里有两个哈希系统，不能混：
//   - Revision 是权重 digest，回答「跑的是哪个模型」；
//   - Release 是部署单元，回答「哪个模型配哪套模板」，公式为
//     sha256(revision 完整 digest + template-hash) 的前 12 位。
type ModelRevision struct {
	// Digest 是完整的权重 digest（不接 tag），写进 model-rollout/revision-full 注解。
	Digest string `json:"digest"`
	// ShortHash 是 Digest 的前 12 位，只写在 model-rollout/revision 标签上，仅用于展示。
	ShortHash string `json:"shortHash"`
	// Release 是部署单元短哈希，写进 model-rollout/release 标签。
	Release string `json:"release"`
	// TemplateHash 是 template 规范化 JSON 的 sha256 全值，写进 model-rollout/template-hash 注解。
	TemplateHash string `json:"templateHash"`
}

// RestartSnapshot 记一个位置上次看到的 restartCount 和看到它的时间（详细设计 5.4）。
// 没有快照就算不出 CrashLoop 的重启速率。
type RestartSnapshot struct {
	Count  int32        `json:"count"`
	SeenAt *metav1.Time `json:"seenAt,omitempty"`
}

// ProbeState 是 status.probeState 的值，键是 Slot（详细设计 12.2）。
// Pod UID 变化时全部字段一起重置。
type ProbeState struct {
	// PodUID 记这个位置当前对应的 Pod，用来发现位置换 Pod。
	PodUID string `json:"podUID,omitempty"`
	// ModelID 是 GET /v1/models 拿到的第一个 id，探测请求体要用。
	ModelID string `json:"modelID,omitempty"`
	// ProbeFailStreak 连续探测失败次数，满 3 判未就绪。
	ProbeFailStreak int32 `json:"probeFailStreak,omitempty"`
	// ProbeDegradeStreak 连续传输层失败次数，满 10 且 everSucceeded 才降级。
	ProbeDegradeStreak int32 `json:"probeDegradeStreak,omitempty"`
	// ProbeRecoverStreak 降级期间连续成功次数，满 3 才清 degraded。
	ProbeRecoverStreak int32 `json:"probeRecoverStreak,omitempty"`
	// Degraded 表示这个位置当前走容器就绪判定。
	Degraded bool `json:"degraded,omitempty"`
	// EverSucceeded 表示这个位置曾经探测成功过，降级只对它生效。
	EverSucceeded bool `json:"everSucceeded,omitempty"`
	// RestartSnapshot 用于算重启速率。
	RestartSnapshot *RestartSnapshot `json:"restartSnapshot,omitempty"`
}

// WarmupState 是 status.warmupSent 的值，键是 Slot（详细设计 12.2）。
type WarmupState struct {
	// PodUID 与 status 里记录的不一致时，sent 和 failStreak 一起清零。
	PodUID string `json:"podUID,omitempty"`
	// Sent 是已发出的预热条数。
	Sent int32 `json:"sent,omitempty"`
	// FailStreak 是这个位置连续失败的预热请求数，满 3 判这个位置预热失败。
	FailStreak int32 `json:"failStreak,omitempty"`
}

// AnalysisState 是观察期分析的状态（详细设计 5.3、12.7）。
// 进 Preflight 时重置成空。
type AnalysisState struct {
	// OverLimitStreak 连续不达标点数，满 analysis.failureThreshold 判失败。
	OverLimitStreak int32 `json:"overLimitStreak,omitempty"`
	// ValidSamples 有效采样点数，不足 3 个无法下结论。
	ValidSamples int32 `json:"validSamples,omitempty"`
	// LastVerdict 是上一个点的判定。
	LastVerdict string `json:"lastVerdict,omitempty"`
	// LastMetric 是上一轮超标或采集失败的指标名。
	LastMetric string `json:"lastMetric,omitempty"`
	// LastObserved 是上一轮该指标的实测值。
	LastObserved int64 `json:"lastObserved,omitempty"`
}

// MetricValue 是一条指标的实测值，单位已在采集时统一（详细设计 5.3：秒换算成毫秒）。
type MetricValue struct {
	Name  string `json:"name"`
	Value int64  `json:"value"`
}

// Condition 是 status 里的一条条件（详细设计 12.4）。只有三条：见 Condition* 常量。
type Condition struct {
	Type               string       `json:"type"`
	Status             string       `json:"status"`
	Reason             string       `json:"reason,omitempty"`
	Message            string       `json:"message,omitempty"`
	ObservedGeneration int64        `json:"observedGeneration,omitempty"`
	LastTransitionTime *metav1.Time `json:"lastTransitionTime,omitempty"`
}

// RevisionRecord 是 status.revisionHistory 的一条（详细设计 2.1、4.7）。
type RevisionRecord struct {
	Revision   string       `json:"revision"`
	Phase      Phase        `json:"phase,omitempty"`
	StartedAt  *metav1.Time `json:"startedAt,omitempty"`
	FinishedAt *metav1.Time `json:"finishedAt,omitempty"`
	// Result 取 Succeeded / Failed / Aborted。
	Result string `json:"result,omitempty"`
	Reason string `json:"reason,omitempty"`
}

// revisionHistory 的 result 取值（详细设计 4.6、4.7）。
const (
	ResultSucceeded = "Succeeded"
	ResultFailed    = "Failed"
	ResultAborted   = "Aborted"
)
