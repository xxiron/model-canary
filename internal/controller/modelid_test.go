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

// 预热请求体的 model 字段与探测阶段共用同一个取值。
// 这里盯的是「从哪儿取」：取错不会报错，只会把预热打到别的模型名上，
// 表现成 warmup 全部失败、发布回滚，而日志里看不出是模型名错了。

import (
	"testing"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)

func TestProbeModelIDPrefersExplicitSpecValue(t *testing.T) {
	cr := newTestCR("demo", "default")
	cr.Spec.Runtime.Model = "explicit-model"
	// 探测状态里是别的值，显式指定必须优先。
	cr.Status.ActiveRelease = "rel-a"
	cr.Status.ProbeState = map[string]v1alpha1.ProbeState{
		"rel-a/0": {PodUID: "u1", ModelID: "discovered-a"},
	}

	if got := probeModelID(cr); got != "explicit-model" {
		t.Fatalf("probeModelID = %q，应优先用 spec.runtime.model", got)
	}
}

// 本次发布 release 有记录时，必须取它——不能从其它 release 的 Pod 里随机拿。
func TestProbeModelIDIsScopedToActiveRelease(t *testing.T) {
	cr := newTestCR("demo", "default")
	cr.Status.ActiveRelease = "rel-new"
	cr.Status.ProbeState = map[string]v1alpha1.ProbeState{
		"rel-old/0": {PodUID: "u-old", ModelID: "old-model"},
		"rel-old/1": {PodUID: "u-old2", ModelID: "old-model"},
		"rel-new/0": {PodUID: "u-new", ModelID: "new-model"},
		"rel-new/1": {PodUID: "u-new2", ModelID: "new-model"},
	}

	// 多跑几次：map 迭代顺序随机，原来的实现会在这里飘。
	for range 20 {
		if got := probeModelID(cr); got != "new-model" {
			t.Fatalf("probeModelID = %q，应取本次发布 release 的 model", got)
		}
	}
}

// 本次 release 还没有探测记录（首部署第一轮）时退到任意一条，不能返回空。
func TestProbeModelIDFallsBackWhenReleaseHasNoRecord(t *testing.T) {
	cr := newTestCR("demo", "default")
	cr.Status.ActiveRelease = "rel-new"
	cr.Status.ProbeState = map[string]v1alpha1.ProbeState{
		"rel-old/0": {PodUID: "u-old", ModelID: "old-model"},
	}

	if got := probeModelID(cr); got != "old-model" {
		t.Fatalf("probeModelID = %q，应在没有本 release 记录时退到已有值", got)
	}

	cr.Status.ProbeState = map[string]v1alpha1.ProbeState{
		"rel-new/0": {PodUID: "u-new", ModelID: "  "},
	}
	if got := probeModelID(cr); got != "" {
		t.Fatalf("probeModelID = %q，全是空值时应为空串", got)
	}
}

// podsFor 把模型 id 注入 pod.Manager，预热请求体的 model 就取它。
func TestPodsForInjectsModelID(t *testing.T) {
	cr := newTestCR("demo", "default")
	cr.Status.ActiveRelease = "rel-a"
	cr.Status.ProbeState = map[string]v1alpha1.ProbeState{
		"rel-a/0": {PodUID: "u1", ModelID: "served-model"},
	}

	f := newStageFixture(t, cr)
	pm := f.r.podsFor(f.get())
	if pm.WarmupModel != "served-model" {
		t.Fatalf("WarmupModel = %q，应为探测阶段观测到的 %q", pm.WarmupModel, "served-model")
	}
}
