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
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
)

// EventRecorder 是 Event 的唯一出口。
//
// 使用 events.k8s.io/v1 的 recorder；所有 reason 都取自 api/v1alpha1 的闭集，
// 消息只说明发生了什么，不写内部细节。
type EventRecorder struct {
	Recorder events.EventRecorder
}

// Event 是一条待发出的 Event 描述。Decision 产出它，Apply 统一发送，
// 这样决策函数本身不产生副作用。
type Event struct {
	// Reason 是 api/v1alpha1 里的 reason 闭集取值。
	Reason string
	// Message 是给人看的一句话。
	Message string
	// Warning 为 true 时按 Warning 类型发送。
	Warning bool
}

// eventAction 是 events.k8s.io 里「做了什么」的固定取值。
const eventAction = "Reconcile"

// Emit 发送一条 Event。没有注入 recorder 时什么也不做。
func (e *EventRecorder) Emit(obj runtime.Object, event Event) {
	if e == nil || e.Recorder == nil {
		return
	}
	eventType := "Normal"
	if event.Warning {
		eventType = "Warning"
	}
	e.Recorder.Eventf(obj, nil, eventType, event.Reason, eventAction, "%s", event.Message)
}
