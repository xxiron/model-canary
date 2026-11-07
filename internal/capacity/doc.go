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

// Package capacity 是容量计算的纯函数实现（详细设计 5.1）。
//
// 硬约束：CapacityPlanner 不读 CR、不读集群。PlanRequest 必须自带全部输入：
// 声明的 memoryBytes、占用清单 occupants、候选节点 nodes、以及由 Reconciler
// 算好的 pendingCount。这样它能单测，也不必在 reconcile 里去 list 一遍集群。
//
// 三种 mode（preflight / recalc / release）的区别只在 pendingCount 怎么算、
// 哪些占用按 0 计，算法本身只有一套。mode 由调用方给，这里不推断。
//
// 算法要点（详细设计 5.1）：
//  1. 节点缺 model-rollout/gpu-memory-bytes 标签或标签非法 -> 跳过并记 NodeCapacityUnknown，
//     reason 不能用 CapacityInsufficient（前者补标签，后者加卡，处置不同）。
//  2. 卡位还原：物理卡数 = nvidia.com/gpu 可分配量 / nvidia.com/gpu.replicas；
//     每卡副本上限 = min(floor(单卡显存/声明值), 共享倍数)；倍数为 1 时上限恒为 1。
//  3. 剩余量降序排序（等值按节点名字典序），排序只做一次；逐个副本分配，
//     某节点放不下就跳过看下一个，分一个扣一次槽位，全部副本分出去才算够。
//  4. 统计所有带 model-rollout/name 标签的 Pod（包括 terminating 的），
//     release 模式下排除 releaseToFree 的 Pod。
package capacity
