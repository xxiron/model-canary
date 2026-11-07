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

// Package pod 是 PodManager：Pod 的创建、删除、扩缩、标签修复、condition 写入、预热（详细设计 6.1、2.4、6.2）。
//
// 关键约定：
//   - 方法都收 v1alpha1.ModelRevision，不收裸字符串，避免 revision 短哈希和 release 短哈希混用；
//   - EnsureReplicas 显式收 template：回滚和扩容用 status.stableTemplate，不是 spec.template；
//   - 控制器只强制覆盖 name / revision / release 三个标签和自己的注解，不改容器镜像、资源等规格字段；
//   - 所有位置用 Slot{release, index} 定位，不用 Pod 名，因为 Pod 名每次重建都变；
//   - 建 Pod 前一律先按名字 Get，同名对象存在就跳过（详细设计 4.9）。
package pod
