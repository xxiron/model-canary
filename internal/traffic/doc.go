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

// Package traffic 是 TrafficManager：Service 的创建/修复、selector 切换、传播等待、EndpointSlice 断言
// （详细设计 1.2、4.3、6.1）。
//
// 两个失败要分开：WaitPropagation 失败是时间问题，AssertEndpoints 失败是配置问题
// （selector 写错、Pod 标签不匹配、命名端口解析错）。两个都转 RollingBack 发 PropagationTimeout，
// 靠 Event message 区分。
//
// 断言用 EndpointSlice 里 IPv4 且 ready 的 endpoint 数，等于 canary 的 ready 副本数。
// 数字型 targetPort 与实际监听端口不一致时 EndpointSlice 仍会生成条目，这条断言抓不到，
// 靠 internal/probe 的探测兜（详细设计 4.3）。
//
// WaitPropagation 的返回值契约：没等够时返回 *PropagationPendingError，
// 它不是失败。调用方用 errors.As 取出来，把 pending.RequeueAfter() 填进 RequeueAfter
// 后正常返回；status.selectorSwitchedAt 还没写进去时 SwitchedAt 为零值、Remaining 是整段 delay，
// 这一轮按「重新计一轮」处理。等够了返回 nil。
//
// Service 与 CR 同名，ports 用数字型 targetPort 指向 servicePort（详细设计 4.2、4.3）。
// 本包只写 Service，不写 status：serviceSelector 和 selectorSwitchedAt 由调用方
// 拿本包的返回值经 StatusStore 落盘（详细设计 6.3、12.7）。
package traffic
