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
	"strconv"
	"strings"
)

// RuntimeSpec 是推理服务的协议层配置。
//
// 这里刻意没有 engine（vllm / sglang / tgi）字段：引擎名不能代表实际协议行为，
// 同一张 CR 写 vllm 而实际跑 SGLang 时，按引擎名分支会挑到错的行为。
// 兼容性按接口行为判断（详细设计 2.2 的口径）。
type RuntimeSpec struct {
	// Protocol 是服务协议，本期只支持 openai（OpenAI 兼容）。
	//
	// 保留这个字段但不让它产生行为分支：代码里只有 protocol.For 一处按它取实现。
	// 不写时按 openai 处理。
	// +kubebuilder:validation:Enum=openai
	// +kubebuilder:default="openai"
	// +optional
	Protocol string `json:"protocol,omitempty"`

	// Model 是请求体的 model 字段。
	//
	// 留空时由控制器从 GET /v1/models 发现；服务返回多于一个模型 id 时**报错**，
	// 要求显式指定——多模型时取第一个等于随机挑一个，请求会静默打到错的模型上。
	// +optional
	Model string `json:"model,omitempty"`

	// AuthSecretRef 是同一 namespace 下承载 Bearer token 的 Secret 名。
	//
	// Secret 的 key 取 token，内容原样作为 Authorization 头的 Bearer 值。
	// status 只记引用与内容哈希，不记明文（详细设计 4.2）。
	// +optional
	AuthSecretRef string `json:"authSecretRef,omitempty"`
}

// 协议枚举与方法名的常量。
const (
	// ProtocolOpenAI 是 OpenAI 兼容协议。
	ProtocolOpenAI = "openai"
	// DefaultMetricsPath 是没有指定指标端点时用的路径。
	DefaultMetricsPath = "/metrics"
	// AuthTokenKey 是 authSecretRef 指向的 Secret 里承载 token 的键。
	AuthTokenKey = "token"
)

// ProtocolOrDefault 把空值折成默认协议。
//
// 读协议一律走这里，不要在别处 switch 字符串。
func (s ModelRolloutSpec) ProtocolOrDefault() string {
	if s.Runtime.Protocol == "" {
		return ProtocolOpenAI
	}
	return s.Runtime.Protocol
}

// PerformanceProbeEnabledOrDefault 返回是否做首 token 延迟验收。
//
// nil 按 true 处理：TTFT 门栏一直是默认生效的，改成默认关闭会静默削弱现网判据。
func (s ModelRolloutSpec) PerformanceProbeEnabledOrDefault() bool {
	if s.PerformanceProbeEnabled == nil {
		return true
	}
	return *s.PerformanceProbeEnabled
}

// EnabledOrDefault 返回是否做业务指标分析。
//
// nil 按 true 处理，理由同 PerformanceProbeEnabledOrDefault：
// 默认关掉分析会让「观察期没有判据」变成静默行为。
func (a AnalysisSpec) EnabledOrDefault() bool {
	if a.Enabled == nil {
		return true
	}
	return *a.Enabled
}

// MetricsTarget 解析分析用的指标端点，返回端口与路径。
//
// 允许的写法（webhook 会先校验，这里只做解析，遇到非法值退回默认）：
//
//	""           -> servicePort + /metrics
//	"/custom"    -> servicePort + /custom
//	"8081"       -> 8081 + /metrics
//	"8081/x"     -> 8081 + /x
//
// 把端口与路径写成一个字段是因为它们总是一起改：只换端口不换路径的写法
// 拆成两个字段会让「只写端口」变成又要填端口又要留空路径。
func (a AnalysisSpec) MetricsTarget(servicePort int32) (port int32, path string) {
	if servicePort <= 0 {
		servicePort = DefaultServicePort
	}
	raw := strings.TrimSpace(a.Endpoint)
	if raw == "" {
		return servicePort, DefaultMetricsPath
	}

	if strings.HasPrefix(raw, "/") {
		return servicePort, raw
	}

	portPart, pathPart, hasPath := strings.Cut(raw, "/")
	parsed, err := strconv.ParseInt(strings.TrimSpace(portPart), 10, 32)
	if err != nil || parsed <= 0 || parsed > 65535 {
		return servicePort, DefaultMetricsPath
	}
	if !hasPath || strings.TrimSpace(pathPart) == "" {
		return int32(parsed), DefaultMetricsPath
	}
	return int32(parsed), "/" + pathPart
}

// RuntimeSnapshot 是一次发布用到的运行配置快照（详细设计 4.2）。
//
// 只收**影响部署行为**的字段：协议、模型 id、鉴权引用、性能门栏开关。
// 观测类配置（analysis.duration / metrics / endpoint）不进快照，也不进 spec 指纹——
// 调监控配置不该触发一次发布，更不该让回滚回到「上一套监控参数」。
type RuntimeSnapshot struct {
	// Protocol 是发布时使用的协议。
	// +optional
	Protocol string `json:"protocol,omitempty"`

	// Model 是发布时使用的模型 id。留空表示由探测发现，回滚时重新发现。
	// +optional
	Model string `json:"model,omitempty"`

	// AuthSecretRef 是 Secret 名（只存引用，不存明文）。
	// +optional
	AuthSecretRef string `json:"authSecretRef,omitempty"`

	// AuthSecretHash 是 Secret 里 token 的 sha256 十六进制值。
	//
	// 存哈希而不是明文，是为了能回答「回滚要用的凭据还是当初那个吗」。
	// 只存引用的话，Secret 在发布期间被改过就检测不出来，回滚会静默用新凭据，
	// 而「可重现」正是快照存在的理由。
	// +optional
	AuthSecretHash string `json:"authSecretHash,omitempty"`

	// PerformanceProbeEnabled 是发布时的性能门栏开关。
	// +optional
	PerformanceProbeEnabled *bool `json:"performanceProbeEnabled,omitempty"`
}

// SnapshotOf 从 spec 生成运行配置快照（不含 Secret 哈希，那一步需要读集群）。
func (s ModelRolloutSpec) SnapshotOf() *RuntimeSnapshot {
	return &RuntimeSnapshot{
		Protocol:                s.ProtocolOrDefault(),
		Model:                   strings.TrimSpace(s.Runtime.Model),
		AuthSecretRef:           strings.TrimSpace(s.Runtime.AuthSecretRef),
		PerformanceProbeEnabled: s.PerformanceProbeEnabled,
	}
}

// ValidateMetricsEndpoint 校验 analysis.endpoint 的写法，供 webhook 用。
//
// 校验放在这里而不是 webhook 里，是为了「解析」和「校验」共用同一套规则：
// 两边各写一份，迟早出现「webhook 放行、解析退回默认」的静默错配。
func ValidateMetricsEndpoint(raw string) error {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}

	if strings.HasPrefix(raw, "/") {
		if len(raw) == 1 {
			return fmt.Errorf("analysis.endpoint=%q 只有斜杠，不是有效路径", raw)
		}
		return nil
	}

	portPart, pathPart, hasPath := strings.Cut(raw, "/")
	parsed, err := strconv.ParseInt(strings.TrimSpace(portPart), 10, 32)
	if err != nil {
		return fmt.Errorf("analysis.endpoint=%q 应以端口号或 / 开头的路径开头", raw)
	}
	if parsed <= 0 || parsed > 65535 {
		return fmt.Errorf("analysis.endpoint=%q 的端口 %d 不在 1-65535 之间", raw, parsed)
	}
	if hasPath && strings.TrimSpace(pathPart) == "" {
		return fmt.Errorf("analysis.endpoint=%q 的路径为空", raw)
	}
	return nil
}
