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

import (
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
)

// EventRecorder 发阶段迁移和异常 Event（详细设计 1.2、9.2）。
//
// 两条规则：
//  1. reason 用 v1alpha1 里 9.2 的枚举，不自造；成功迁移的 reason 直接取阶段名。
//  2. 同一对象同一 reason 在 5 分钟内只发一次（详细设计 9.1）。稳态巡检 30 秒一轮，
//     不去重的话一次容量拒绝会每 30 秒刷一条 CapacityInsufficient，Event 列表很快被
//     同一句话占满，真正的新情况反而被埋掉。
//
// 不参与状态判定：判定看 status 和 Phase，不看 Event。
type EventRecorder struct {
	Recorder record.EventRecorder
	// Dedup 是去重窗口，默认 5 分钟。
	Dedup time.Duration

	mu   sync.Mutex
	last map[string]time.Time
	now  func() time.Time
}

// NewEventRecorder 构造带去重的 Event 记录器。
func NewEventRecorder(rec record.EventRecorder, now func() time.Time) *EventRecorder {
	if now == nil {
		now = time.Now
	}
	return &EventRecorder{Recorder: rec, Dedup: 5 * time.Minute, last: map[string]time.Time{}, now: now}
}

// Emit 发一条 Event。同一个 (kind, name, reason) 在窗口内重复触发会被丢掉。
//
// TODO(coding): 接入 record.EventRecorder，并把 message 按 9.2 的要求带上定位信息
// （例如权重加载失败要带 exitCode、restartCount、容器名、modelMemoryBytes 和节点显存标签）。
func (e *EventRecorder) Emit(_ runtime.Object, _, _ string) error {
	return ErrNotImplemented
}

// shouldEmit 判断这次要不要真的发。now 必须从 clock 注入，测试才能快进。
func (e *EventRecorder) shouldEmit(key string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.now()
	if t, ok := e.last[key]; ok && now.Sub(t) < e.Dedup {
		return false
	}
	e.last[key] = now
	return true
}
