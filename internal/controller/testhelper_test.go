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

package controller

import "encoding/json"

// jsonMarshal 是测试里构造 RawExtension 用的小工具。
func jsonMarshal(v any) ([]byte, error) {
	return json.Marshal(v)
}

// int32Ptr 返回 int32 的指针，给 *int32 字段赋值用（WarmupCount 等）。
//
//go:fix inline
func int32Ptr(v int32) *int32 { return new(v) }
