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

// Package protocol 是 OpenAI 兼容协议的适配层：把「怎么和一个推理服务说话」收在一处。
//
// 它负责且只负责：
//
//   - 模型发现（GET /v1/models）；
//   - 请求体构造（chat 用 messages、completions 用 prompt，一律非流式）；
//   - 响应校验（有没有实际生成内容）；
//   - 错误分类（传输层、超时、非 200、响应不合法、上下文取消）。
//
// 它**不**负责：
//
//   - 不写 status、不改 spec、不决定发布推进——那些是 controller 的事；
//   - 不做判定。是否算通过由 internal/accept 决定，协议层只返回事实；
//   - 不读 CR 结构。入参是已经解析好的 Request 与地址，协议层不应该知道 spec 长什么样。
//
// 引擎按**接口行为**判断，不按引擎名判断：vLLM、SGLang、TGI 只要符合 OpenAI 兼容协议
// 就共用同一个实现。这也是 runtime 里没有 engine 字段的原因。
package protocol
