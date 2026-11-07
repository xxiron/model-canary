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

// Package rollback 是 Rollbacker：执行三步回滚（详细设计 4.5、4.6、6.1）。
//
// 判据是旧 release 的 Pod 处于什么状态，不是 spec 是什么。三种状态对应三条路，顺序不能交换：
//
//	一、旧 Pod 在跑且至少一个 ready -> 零中断：改 selector 回 stable，等传播，再缩 canary 扩 old；
//	二、旧 Pod 在跑但没有 ready 实例 -> 不缩 canary（它是唯一服务方），等它就绪；
//	    超过 notReadyTimeoutSeconds 仍不 ready 的位置按 stableTemplate 原地重建，重建用尽转 Failed；
//	三、旧 Pod 已被删 -> 先按 release 模式预检（targetRelease=stableRelease、releaseToFree=activeRelease），
//	    装不下直接 Failed 且 canary 继续服务；装得下才缩 canary，等它从列表消失，再用 stableTemplate 重建。
//
// 只有后两种会把可用副本降到 0，中断窗口的记账规则见详细设计 4.4 / 4.5。
//
// Rollbacker 不决定要不要回滚，只执行；也不自己写 status（写入口是 StatusStore）。
package rollback
