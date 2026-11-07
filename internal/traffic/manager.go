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

package traffic

import (
	"context"
	"errors"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/sjx/model-rollout/api/v1alpha1"
)

// ErrNotImplemented 是骨架阶段的占位错误。
var ErrNotImplemented = errors.New("not implemented")

// ErrServiceConflict 表示同名 Service 已存在且 ownerReference 不是本 CR，不能接管（详细设计 4.2）。
var ErrServiceConflict = errors.New("service already exists and is not owned by this ModelRollout")

// Manager 是 TrafficManager。
type Manager struct {
	Client client.Client
	// Namespace 是 CR 所在 namespace。
	Namespace string
}

// EnsureService 确认 Service 存在：不存在就建；存在则把 selector 校准到 release，
// 并把实际写进去的 selector 返回给调用方写 status.serviceSelector。
// 同名对象 ownerReference 不是本 CR 时返回 ErrServiceConflict，不接管。
//
// TODO(coding): 实现 4.2 的 Service 确认逻辑。
func (m *Manager) EnsureService(_ context.Context, _ *v1alpha1.ModelRollout, _ string) (map[string]string, error) {
	return nil, ErrNotImplemented
}

// SwitchTo 把 Service selector 的 release 值改成目标 release，返回切换时刻（写 status.selectorSwitchedAt）。
// 切流那一轮写入，不靠内存计时：控制器中途重启会重读这个值继续等（详细设计 4.3）。
//
// TODO(coding): 实现 selector 切换 + 写 status.serviceSelector 与 status.selectorSwitchedAt。
func (m *Manager) SwitchTo(_ context.Context, _ *v1alpha1.ModelRollout, _ string) (time.Time, error) {
	return time.Time{}, ErrNotImplemented
}

// WaitPropagation 等 kube-proxy 传播 delay 这么久。起点是 status.selectorSwitchedAt，不是内存。
// 写不到 selectorSwitchedAt 就重新计一轮，不要提前断言。
//
// TODO(coding): 实现传播等待。
func (m *Manager) WaitPropagation(_ context.Context, _ *v1alpha1.ModelRollout, _ time.Duration) error {
	return ErrNotImplemented
}

// AssertEndpoints 读属于本 Service 的 EndpointSlice，断言 IPv4 且 ready 的 endpoint 数等于 want。
// 断言不通过返回错误，由调用方转 RollingBack 并发 PropagationTimeout（详细设计 4.3）。
//
// TODO(coding): 实现 EndpointSlice 断言，注意条件：IPv4、ready。
func (m *Manager) AssertEndpoints(_ context.Context, _ *v1alpha1.ModelRollout, _ string, _ int32) error {
	return ErrNotImplemented
}

// SelectorFor 返回切换后要写进 Service 的 selector。
// 同时匹配 name 和 release 两个标签：只匹配 release 时同 namespace 两个 CR 用同一份权重会互相选中（详细设计 2.3）。
func SelectorFor(crName string, release string) map[string]string {
	return map[string]string{
		v1alpha1.LabelName:    crName,
		v1alpha1.LabelRelease: release,
	}
}

// 便于写测试时构造对象。
var _ = corev1.Service{}
