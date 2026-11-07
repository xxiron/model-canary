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

// Package clock 是时间注入点。
//
// 详细设计第 10 节要求：Reconciler 不直接调 time.Now，用一个 clock 接口，
// envtest 里换成可以手动快进的假时钟。不做这件事的话，一条「阶段超时」的用例
// 要真等 600 秒，表驱动覆盖全部分支根本跑不完。
//
// 所有用到时间的地方（checkTimeout、phaseStartedAt、lastProgressAt、
// selectorSwitchedAt、failedSince 的 TTL 计算）都必须从这里取。
package clock

import "time"

// Clock 是 Reconciler 及其子组件唯一允许的时间来源。
type Clock interface {
	// Now 返回当前时刻。
	Now() time.Time
}

// Real 是生产环境的实现，直接包装 time.Now。
type Real struct{}

// Now 实现 Clock。
func (Real) Now() time.Time { return time.Now() }
