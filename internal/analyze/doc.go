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

// Package analyze 是 Analyzer：观察期采样与判定（详细设计 5.3、6.1）。
//
// 硬要求（详细设计第 10 节）：Analyzer 也必须在 Reconciler 里以接口形式注入，
// envtest 里换成 stub 直接返回「连续失败三次」。
//
// 判定规则（详细设计 5.3）：
//   - 每 10 秒采一次，观察期结束按时间算，不按点数凑满；
//   - 没有 gate 为 True 的 Pod 的点记无效：validSamples 不加，overLimitStreak 不动；
//   - 有 gate 为 True 的 Pod 但拉不到数据，记有效且不达标（和指标超标共用一个计数）；
//   - 连续 failureThreshold 个点不达标即失败；中间一个点达标就清零；
//   - 到期时有效点少于 3 个，按不通过处理。
//
// histogram 的处理是这里的难点：bucket 是自进程启动以来的累计值，
// 必须**先取相邻两次采样的差值，再把各 Pod 的 bucket 计数按 le 相加**，最后对合并分布插值。
// 不能先算单副本 P95 再平均或取最大值（详细设计 5.3）。
package analyze
