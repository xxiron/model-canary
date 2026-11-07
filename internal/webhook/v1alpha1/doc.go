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

// Package v1alpha1 是准入 webhook：mutating 负责清洗 spec.template，validating 负责拒绝会让状态机走不通的组合
// （详细设计 8.3）。
//
// 两个 webhook 的职责不能混：
//   - 清洗写在 validating 里，改完没有落盘位置，webhook 和 controller 会算出两个不同的指纹；
//   - 拒绝写在 mutating 里，报错信息会带上被改过的对象，用户看不懂。
//
// mutating 做四件事，都落盘：
//  1. 强制覆盖控制器管理的三个标签（name / revision / release），用户的其它 labels/annotations 保留；
//  2. 注入 readinessGates，声明 model-rollout/ProbePassed；模板里已有 probe 就保留，没有就不加；
//  3. 清掉 nodeName，restartPolicy 改 Always；
//  4. terminationGracePeriodSeconds 填 120，注入 preStop。
//
// validating 的拒绝链见详细设计 8.3 的流程图，注意两条：
//   - rules 只拦主资源的 create/update，**排除 status 子资源**。failurePolicy 是 Fail 时这一点是硬要求，
//     拦住 status 的话控制器自己写状态就被拒，发布全部冻结；
//   - 同一个 update 动词既能改 spec 也能改 finalizer/metadata，所以要在 handler 里判：
//     spec 没有实质变化就直接放行，否则删除中的 CR 会卡在 Terminating 出不去。
//
// 默认值不在 webhook 里填，全部写在 CRD schema（详细设计 2.2 末段）。
package v1alpha1
