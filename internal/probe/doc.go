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

// Package probe 是 ReadinessProbe：发真实推理请求，判定单个 Pod 是否可服务（详细设计 5.2、6.1）。
//
// 硬要求（详细设计第 10 节）：ReadinessProbe 必须在 Reconciler 里以**接口**形式注入，
// 不要把具体类型写死。envtest 里 Pod 拿不到 IP（没有 kubelet 和 CNI），
// 5.2 的第一条判据会把所有 Pod 判成未就绪，发布流程一步都推不动。
// 测试里换成 stub：直接返回「就绪」或「连续失败三次」。
//
// 两个计数独立判定，不能串起来（详细设计 5.2）：
//   - probeFailStreak：连续 3 次判这个 Pod 未就绪；
//   - probeDegradeStreak：连续 10 次传输层失败且 everSucceeded 才降级。
//
// 加载窗口内跳过探测，两个计数都不动：加载期端口行为随启动路径不同，
// 可能连接被拒或连上不响应，照常探会攒失败。
//
// 单次超时取 max(4s, 2×readinessTTFTMillis)，Pod 之间并发 4，Pod 内部两次探测串行，
// 一批最多 8 秒；一次 reconcile 只做一轮，失败就交给下一轮（详细设计 5.2、7）。
package probe
