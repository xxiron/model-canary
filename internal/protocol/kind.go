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

package protocol

// Kind 是协议种类。
//
// 现在只有 openai 一个取值。字段与 Webhook 都会限制取值，代码里**只允许一处**
// 按它分支（controller 里的 protocol.For），不允许散落的 switch：散开之后加第二种协议
// 就得满仓库找分支点，而这不是适配层该有的形状。
type Kind string

const (
	// KindOpenAI 是 OpenAI 兼容协议（/v1/models、/v1/chat/completions、/v1/completions）。
	KindOpenAI Kind = "openai"
)

// Supported 判断 Kind 是不是本期认得的取值。
func (k Kind) Supported() bool {
	return k == "" || k == KindOpenAI
}

// Normalize 把空值折成默认协议。
func (k Kind) Normalize() Kind {
	if k == "" {
		return KindOpenAI
	}
	return k
}
