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
	"fmt"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
)

// eventDedupWindow 是同一个 (对象, reason) 的去重窗口（详细设计 9.1 规定 5 分钟）。
//
// 稳态巡检 30 秒一轮，不去重的话一次容量拒绝会每 30 秒刷一条 CapacityInsufficient，
// Event 列表很快被同一句话占满，真正的新情况反而被埋掉。
const eventDedupWindow = 5 * time.Minute

// EventRecorder 发阶段迁移和异常 Event（详细设计 1.2、9.2）。
//
// 两条规则：
//  1. reason 用 v1alpha1 里 9.2 的枚举，不自造；成功迁移的 reason 直接取阶段名。
//  2. 同一对象同一 reason 在 5 分钟内只发一次。
//
// 不参与状态判定：判定看 status 和 Phase，不看 Event。
type EventRecorder struct {
	Recorder record.EventRecorder
	// Dedup 是去重窗口，默认 5 分钟。
	Dedup time.Duration
	// Now 可注入，测试里替换。
	Now func() time.Time

	mu   sync.Mutex
	last map[string]time.Time
}

// NewEventRecorder 构造带去重的 Event 记录器。now 为 nil 时用 time.Now。
func NewEventRecorder(rec record.EventRecorder, now func() time.Time) *EventRecorder {
	if now == nil {
		now = time.Now
	}
	return &EventRecorder{
		Recorder: rec,
		Dedup:    eventDedupWindow,
		Now:      now,
		last:     map[string]time.Time{},
	}
}

// Emit 发一条 Event。同一个 (kind, name, reason) 在窗口内重复触发会被丢掉。
//
// message 要带上定位信息（详细设计 5.4）：权重加载失败要带 exitCode、restartCount、
// 容器名、modelMemoryBytes 和命中节点的 gpu-memory-bytes，用户才能判断是不是声明值写错了。
func (e *EventRecorder) Emit(obj runtime.Object, reason, message string) error {
	kind, ns, name, err := objectIdentity(obj)
	if err != nil {
		return err
	}

	key := kind + "/" + ns + "/" + name + "/" + reason
	if !e.shouldEmit(key) {
		// 9.1 的 suppressed 维度：被 5 分钟去重压掉的也要计一次，
		// 否则「去重到底压了多少」永远看不出来。实跑时发现这里从未打点，
		// event_total 一直是空的。
		e.observe(reason, true)
		return nil
	}

	e.observe(reason, false)
	e.Recorder.Event(obj, corev1.EventTypeNormal, reason, message)
	return nil
}

// EmitWarning 发一条 Warning 类型的 Event，去重规则同 Emit。
func (e *EventRecorder) EmitWarning(obj runtime.Object, reason, message string) error {
	kind, ns, name, err := objectIdentity(obj)
	if err != nil {
		return err
	}

	key := kind + "/" + ns + "/" + name + "/w/" + reason
	if !e.shouldEmit(key) {
		e.observe(reason, true)
		return nil
	}

	e.observe(reason, false)
	e.Recorder.Event(obj, corev1.EventTypeWarning, reason, message)
	return nil
}

// observe 打 9.1 的 event_total。suppressed=true 表示被 5 分钟去重压掉了。
//
// 用 nil 检查而不是注入接口：指标是旁路，EventRecorder 在测试里可能不关心计数器。
func (e *EventRecorder) observe(reason string, suppressed bool) {
	outcome := "emitted"
	if suppressed {
		outcome = "suppressed"
	}
	eventTotal.WithLabelValues(reason, outcome).Inc()
}

// shouldEmit 判断这次要不要真的发。Now 必须可注入，测试才能快进。
//
// 顺手做一次 TTL 清理：last 只增不删的话，长期运行会随「对象数 × reason 数」
// 单调增长，CR 反复删建就是持续的泄漏。清理成本是 O(条目数)，
// 而条目数等于 5 分钟内活跃的事件数，很小。
func (e *EventRecorder) shouldEmit(key string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()

	now := e.Now()
	if t, ok := e.last[key]; ok && now.Sub(t) < e.Dedup {
		return false
	}

	// 只清过期的：留着还没到期的条目才能继续去重。
	for k, t := range e.last {
		if now.Sub(t) >= e.Dedup {
			delete(e.last, k)
		}
	}

	e.last[key] = now
	return true
}

// objectIdentity 取出 (kind, namespace, name) 做去重键。
//
// 必须带 namespace：两个 namespace 里有同名 CR 时，只按 name 去重会让第二个对象
// 的事件被静默吞掉 —— 而那正是最需要 Event 的时候。
func objectIdentity(obj runtime.Object) (kind, ns, name string, err error) {
	accessor, err := meta.Accessor(obj)
	if err != nil {
		return "", "", "", fmt.Errorf("EventRecorder: read object meta: %w", err)
	}
	return fmt.Sprintf("%T", obj), accessor.GetNamespace(), accessor.GetName(), nil
}
