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

// Package auth 解析 spec.runtime.authSecretRef 指向的 Bearer token。
//
// 单独成包而不是塞进 probe 或 pod：探测、预热、将来的压测都要同一个 token，
// 而 Secret 是 k8s 概念、不该进 internal/protocol——协议层不认 client-go。
//
// 这里只做「取 token」一件事，不碰请求头：拼 Authorization 头属于协议层
// （protocol.SetAuth），换协议时鉴权形式可以跟着变。
package auth
