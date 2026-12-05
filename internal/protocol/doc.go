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

// Package protocol 是服务协议适配层：把「怎么和一个推理服务说话」这一件事收在一处。
//
// 它负责两件事，都只返回事实：
//
//   - 推理协议（openai.go）：模型发现、请求体构造、响应校验、首字节延迟、错误分类。
//   - 指标协议（scrape.go）：Prometheus 文本的抓取与解析。
//
// 它**不**负责：
//
//   - 不写 status、不改 spec、不建 Pod、不决定阶段推进——那些是 controller 的事。
//   - 不做判定。返回的是一组观测，判「这次算不算就绪」「要不要回滚」由 probe / analyze
//     和状态机决定。协议层一旦开始判定，换个引擎就得改动控制流，适配就白做了。
//   - 不读 CR 结构。入参是已经解析好的 Request / 地址，不是 ModelRolloutSpec。
//     这条是刻意的：协议层不应该知道 spec 长什么样，否则 v1alpha2 改字段时会连带改这里。
//
// 支持的引擎按**接口行为**判断，不按引擎名判断（vLLM、SGLang、TGI 只要符合
// OpenAI 兼容协议就共用同一个实现）。这也是为什么没有 engine 字段：
// 同一张 CR 上写 vllm 但实际跑的是 SGLang 时，按引擎名分支会挑到错的行为。
package protocol
