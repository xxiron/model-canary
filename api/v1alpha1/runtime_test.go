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

import "testing"

// 三态默认值：nil 一律按「开着」处理。
//
// 这条不是风格问题：TTFT 门栏和指标分析一直是默认生效的，
// 把 nil 当成关闭等于一次不声明的行为变更，现网的就绪判据会静默变松。
func TestOptionalFlagsDefaultToEnabled(t *testing.T) {
	spec := ModelRolloutSpec{}
	if !spec.PerformanceProbeEnabledOrDefault() {
		t.Fatal("performanceProbeEnabled 未设置时应视为 true")
	}
	if !spec.Analysis.EnabledOrDefault() {
		t.Fatal("analysis.enabled 未设置时应视为 true")
	}

	spec.PerformanceProbeEnabled = new(false)
	if spec.PerformanceProbeEnabledOrDefault() {
		t.Fatal("显式 false 时应为 false")
	}
	spec.Analysis.Enabled = new(false)
	if spec.Analysis.EnabledOrDefault() {
		t.Fatal("显式 false 时应为 false")
	}

	spec.PerformanceProbeEnabled = new(true)
	if !spec.PerformanceProbeEnabledOrDefault() {
		t.Fatal("显式 true 时应为 true")
	}
}

// 协议默认值：空串折成 openai。
func TestProtocolDefaultsToOpenAI(t *testing.T) {
	if got := (ModelRolloutSpec{}).ProtocolOrDefault(); got != ProtocolOpenAI {
		t.Fatalf("空 protocol 应折成 %q，实际 %q", ProtocolOpenAI, got)
	}
	spec := ModelRolloutSpec{}
	spec.Runtime.Protocol = ProtocolOpenAI
	if got := spec.ProtocolOrDefault(); got != ProtocolOpenAI {
		t.Fatalf("protocol = %q", got)
	}
}

// endpoint 的三种写法都要解析对，非法值要退回默认而不是把端口解析成 0。
func TestMetricsTarget(t *testing.T) {
	cases := []struct {
		name        string
		endpoint    string
		servicePort int32
		wantPort    int32
		wantPath    string
	}{
		{name: "留空用 servicePort 加默认路径", servicePort: 8000, wantPort: 8000, wantPath: DefaultMetricsPath},
		{name: "只写路径", endpoint: "/custom", servicePort: 8000, wantPort: 8000, wantPath: "/custom"},
		{name: "只写端口", endpoint: "8081", servicePort: 8000, wantPort: 8081, wantPath: DefaultMetricsPath},
		{name: "端口加路径", endpoint: "8081/metrics", servicePort: 8000, wantPort: 8081, wantPath: "/metrics"},
		{name: "端口带尾斜杠按默认路径", endpoint: "8081/", servicePort: 8000, wantPort: 8081, wantPath: DefaultMetricsPath},
		{name: "非法端口退回默认", endpoint: "0", servicePort: 8000, wantPort: 8000, wantPath: DefaultMetricsPath},
		{name: "超界端口退回默认", endpoint: "70000", servicePort: 8000, wantPort: 8000, wantPath: DefaultMetricsPath},
		{name: "非数字退回默认", endpoint: "abc", servicePort: 8000, wantPort: 8000, wantPath: DefaultMetricsPath},
		{name: "servicePort 非法时用兜底值", servicePort: 0, wantPort: DefaultServicePort, wantPath: DefaultMetricsPath},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			spec := AnalysisSpec{Endpoint: c.endpoint}
			port, path := spec.MetricsTarget(c.servicePort)
			if port != c.wantPort || path != c.wantPath {
				t.Fatalf("MetricsTarget = (%d, %q)，应为 (%d, %q)", port, path, c.wantPort, c.wantPath)
			}
		})
	}
}

// 校验与解析必须同口径：校验放行的写法，解析不能退回默认。
func TestValidateMetricsEndpointAgreesWithParsing(t *testing.T) {
	valid := []string{"", "/metrics", "/a/b", "8081", "8081/metrics", "65535"}
	for _, raw := range valid {
		if err := ValidateMetricsEndpoint(raw); err != nil {
			t.Fatalf("%q 应当合法: %v", raw, err)
		}
		port, path := AnalysisSpec{Endpoint: raw}.MetricsTarget(8000)
		if raw != "" && port == 0 {
			t.Fatalf("%q 校验通过但解析出端口 0", raw)
		}
		if path == "" {
			t.Fatalf("%q 解析出空路径", raw)
		}
	}

	invalid := []string{"/", "metrics", "0", "70000", "abc", "8081/"}
	for _, raw := range invalid {
		if err := ValidateMetricsEndpoint(raw); err == nil {
			t.Fatalf("%q 应当被拒", raw)
		}
	}
}
