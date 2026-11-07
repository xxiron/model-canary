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

// Package controller 是 Reconciler、状态机、路由与分派（详细设计 4.1、3.2、6.1、12.1）。
//
// 职责边界：
//   - Reconciler 读 CR，做路由、基准刷新和超时判定，再分派到各阶段；不实现阶段内具体动作；
//   - StateMachine 只有迁移表，不做副作用；
//   - checkTimeout 含副作用（排队豁免要推进 lastProgressAt 并把 reconcileSkips 加一），
//     所以不放 StateMachine，它只回 TimedOut/Exempted/Reason，不回目标 phase；
//     需要迁移时调用方用 sm.Next(phase, TimeoutEvent{Reason})，让迁移表仍是 phase 的唯一出口；
//   - StatusStore 是 status 的唯一写入口，按字段级 Patch 写，不做整对象覆盖。
//
// 单 worker 是刻意的：容量计算依赖全局剩余显存，并发 reconcile 会让两个对象读到同一个剩余值，
// 各自判断都够，实际不够（详细设计 7）。
//
// 稳态巡检 30 秒一轮，用 RequeueAfter 驱动；同一轮算出多个下次时间时取最小的那个（详细设计 12.6）。
package controller
