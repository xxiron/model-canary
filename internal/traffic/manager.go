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
	"fmt"
	"maps"
	"net"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/sjx/model-rollout/api/v1alpha1"
)

// ErrNotImplemented 是骨架阶段的占位错误。
var ErrNotImplemented = errors.New("not implemented")

// ErrServiceConflict 表示同名 Service 已存在且 ownerReference 不是本 CR，不能接管（详细设计 4.2）。
var ErrServiceConflict = errors.New("service already exists and is not owned by this ModelRollout")

// kindModelRollout 是 ownerReference 里的 Kind。
const kindModelRollout = "ModelRollout"

// Manager 是 TrafficManager。
type Manager struct {
	Client client.Client

	// Namespace 是 CR 所在 namespace。CR 自带 namespace 时以 CR 为准，
	// 这里只是 CR 上没写 namespace 时的兜底。
	Namespace string

	// Now 是时间注入点，nil 时用 time.Now。测试里替换成固定时钟，
	// 这样传播延迟的用例不用真的等 10 秒（详细设计 4.3、第 10 节）。
	Now func() time.Time
}

// EnsureService 确认 Service 存在：不存在就建；存在则把 selector 校准到 release，
// 并把实际写进去的 selector 返回给调用方写 status.serviceSelector。
// 同名对象 ownerReference 不是本 CR 时返回 ErrServiceConflict，不接管。
//
// Service 的 name 与 CR 同名（详细设计 4.2「同名 Pod 或 Service 已存在且不归本 CR 管」），
// ports 用数字型 targetPort 指向 servicePort：命名端口解析不上时 EndpointSlice 会整个空掉，
// 而数字型 targetPort 与监听端口不一致时仍会生成条目，那部分靠探测兜（详细设计 4.3）。
func (m *Manager) EnsureService(ctx context.Context, cr *v1alpha1.ModelRollout, release string) (map[string]string, error) {
	if cr == nil {
		return nil, errors.New("traffic: EnsureService 收到 nil ModelRollout")
	}

	selector := SelectorFor(cr.Name, release)
	key := types.NamespacedName{Namespace: m.namespaceOf(cr), Name: cr.Name}

	svc := &corev1.Service{}
	err := m.Client.Get(ctx, key, svc)
	if apierrors.IsNotFound(err) {
		created := newService(cr, key.Namespace, selector)
		if err := m.Client.Create(ctx, created); err != nil {
			return nil, fmt.Errorf("traffic: 创建 Service %s 失败: %w", key, err)
		}
		return copySelector(selector), nil
	}
	if err != nil {
		return nil, fmt.Errorf("traffic: 读 Service %s 失败: %w", key, err)
	}

	// 不接管别人的 Service：这里返回 ErrServiceConflict，由调用方置 Failed 并发 ServiceConflict（详细设计 3.2）。
	if !ownedBy(svc, cr) {
		return nil, ErrServiceConflict
	}

	if maps.Equal(svc.Spec.Selector, selector) {
		return copySelector(svc.Spec.Selector), nil
	}

	// selector 校准只动 selector，端口等其它字段保持原样。
	updated := svc.DeepCopy()
	updated.Spec.Selector = copySelector(selector)
	if err := m.Client.Update(ctx, updated); err != nil {
		return nil, fmt.Errorf("traffic: 校准 Service %s 的 selector 失败: %w", key, err)
	}
	return copySelector(updated.Spec.Selector), nil
}

// SwitchTo 把 Service selector 的 release 值改成目标 release，返回切换时刻（调用方写 status.selectorSwitchedAt）。
// 切流那一轮写入，不靠内存计时：控制器中途重启会重读这个值继续等（详细设计 4.3）。
//
// selector 每次都按 SelectorFor 重写成 name + release 两个标签，不保留旧 release 标签，
// 否则切流后两个版本的 Pod 会同时被选中（详细设计 2.3）。
//
// selector 已经是目标值（切流那一轮之后重启）时不再写 apiserver，把已持久化的
// status.selectorSwitchedAt 原样返回，避免每一轮都把传播延迟的起点往后推。
func (m *Manager) SwitchTo(ctx context.Context, cr *v1alpha1.ModelRollout, release string) (time.Time, error) {
	if cr == nil {
		return time.Time{}, errors.New("traffic: SwitchTo 收到 nil ModelRollout")
	}

	selector := SelectorFor(cr.Name, release)
	key := types.NamespacedName{Namespace: m.namespaceOf(cr), Name: cr.Name}

	svc := &corev1.Service{}
	if err := m.Client.Get(ctx, key, svc); err != nil {
		return time.Time{}, fmt.Errorf("traffic: 读 Service %s 失败: %w", key, err)
	}
	if !ownedBy(svc, cr) {
		return time.Time{}, ErrServiceConflict
	}

	if maps.Equal(svc.Spec.Selector, selector) {
		if cr.Status.SelectorSwitchedAt != nil {
			return cr.Status.SelectorSwitchedAt.Time, nil
		}
		// selector 已经对了但切换时刻没写进去：返回当前时刻，让调用方补写 status。
		return m.now(), nil
	}

	switchedAt := m.now()
	updated := svc.DeepCopy()
	updated.Spec.Selector = copySelector(selector)
	if err := m.Client.Update(ctx, updated); err != nil {
		return time.Time{}, fmt.Errorf("traffic: 切换 Service %s 的 selector 失败: %w", key, err)
	}
	return switchedAt, nil
}

// WaitPropagation 等 kube-proxy 传播 delay 这么久。起点是 status.selectorSwitchedAt，不是内存。
// 写不到 selectorSwitchedAt 就重新计一轮，不要提前断言。
//
// 没等够时返回 *PropagationPendingError：它不是「等超时」，而是「还需要等多久」，
// 调用方按 errors.As 取出来，用 pending.RequeueAfter() 填 RequeueAfter 后正常返回。
// 等够了返回 nil。这条时间语义和 AssertEndpoints 的配置错误是两回事（详细设计 4.3）。
func (m *Manager) WaitPropagation(ctx context.Context, cr *v1alpha1.ModelRollout, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	if cr == nil {
		return errors.New("traffic: WaitPropagation 收到 nil ModelRollout")
	}

	switched := cr.Status.SelectorSwitchedAt
	if switched == nil {
		// status 里没有切换时刻：无法判断已经等了多久，按「重新计一整轮」处理，
		// 绝不提前断言（详细设计 4.3 末段）。
		return &PropagationPendingError{Remaining: delay}
	}

	elapsed := m.now().Sub(switched.Time)
	if elapsed >= delay {
		return nil
	}
	return &PropagationPendingError{
		SwitchedAt: switched.Time,
		Remaining:  delay - elapsed,
	}
}

// AssertEndpoints 读属于本 Service 的 EndpointSlice，断言 IPv4 且 ready 的 endpoint 数等于 want。
// 断言不通过返回错误，由调用方转 RollingBack 并发 PropagationTimeout（详细设计 4.3）。
//
// 数量对不上说明 selector 写错、Pod 标签不匹配或命名端口解析错，属于配置问题，
// 和 WaitPropagation 的时间问题分开报（详细设计 6.1 末段）。
// release 只进错误信息：selector 已经锁定 release，断言数的是 Service 实际选中的 endpoint。
func (m *Manager) AssertEndpoints(ctx context.Context, cr *v1alpha1.ModelRollout, release string, want int32) error {
	if cr == nil {
		return errors.New("traffic: AssertEndpoints 收到 nil ModelRollout")
	}

	list := &discoveryv1.EndpointSliceList{}
	selector := client.MatchingLabels{discoveryv1.LabelServiceName: cr.Name}
	if err := m.Client.List(ctx, list, client.InNamespace(m.namespaceOf(cr)), selector); err != nil {
		return fmt.Errorf("traffic: 列出 Service %q 的 EndpointSlice 失败: %w", cr.Name, err)
	}

	var got int32
	for i := range list.Items {
		for _, ep := range list.Items[i].Endpoints {
			if !endpointReady(ep) || !endpointHasIPv4(ep) {
				continue
			}
			got++
		}
	}

	if got != want {
		return &EndpointAssertionError{
			Service: cr.Name,
			Release: release,
			Want:    want,
			Got:     got,
			Slices:  len(list.Items),
		}
	}
	return nil
}

// PropagationPendingError 表示传播延迟还没等够（详细设计 4.3）。
//
// 它不是失败：调用方拿 RequeueAfter() 重排，等下一轮再判。SwitchedAt 为零值表示
// status.selectorSwitchedAt 还没写进去，这一轮按整段 delay 重新计时。
type PropagationPendingError struct {
	// SwitchedAt 是 status.selectorSwitchedAt 记下的切换时刻，零值表示尚未持久化。
	SwitchedAt time.Time
	// Remaining 是还需要等多久。
	Remaining time.Duration
}

// Error 实现 error。
func (e *PropagationPendingError) Error() string {
	if e.SwitchedAt.IsZero() {
		return fmt.Sprintf("traffic: 传播延迟未起算：status.selectorSwitchedAt 未写入，按 %s 重新计一轮", e.Remaining)
	}
	return fmt.Sprintf("traffic: 传播延迟未等够：还需 %s（起点 status.selectorSwitchedAt=%s）",
		e.Remaining, e.SwitchedAt.Format(time.RFC3339Nano))
}

// RequeueAfter 返回调用方该用的 RequeueAfter：向上取整到秒，至少 1 秒。
// 直接返回 Remaining 会有小数秒，取整不足会让下一轮立刻重入、白白热循环。
func (e *PropagationPendingError) RequeueAfter() time.Duration {
	d := e.Remaining.Truncate(time.Second)
	if d < e.Remaining {
		d += time.Second
	}
	if d < time.Second {
		d = time.Second
	}
	return d
}

// EndpointAssertionError 表示切流后的 EndpointSlice 断言不成立（详细设计 4.3）。
// Want 是调用方给的 canary ready 副本数，Got 是实际数到的 IPv4 且 ready 的 endpoint 数。
type EndpointAssertionError struct {
	Service string
	Release string
	Want    int32
	Got     int32
	Slices  int
}

// Error 实现 error。
func (e *EndpointAssertionError) Error() string {
	return fmt.Sprintf(
		"traffic: EndpointSlice 断言不通过：Service %q 中 IPv4 且 ready 的 endpoint 有 %d 个，期望 %d 个（release=%q，属于该 Service 的 slice 共 %d 个）",
		e.Service, e.Got, e.Want, e.Release, e.Slices,
	)
}

// SelectorFor 返回切换后要写进 Service 的 selector。
// 同时匹配 name 和 release 两个标签：只匹配 release 时同 namespace 两个 CR 用同一份权重会互相选中（详细设计 2.3）。
func SelectorFor(crName string, release string) map[string]string {
	return map[string]string{
		v1alpha1.LabelName:    crName,
		v1alpha1.LabelRelease: release,
	}
}

// newService 按详细设计 4.2 造一个归本 CR 管的 Service。
func newService(cr *v1alpha1.ModelRollout, namespace string, selector map[string]string) *corev1.Service {
	port := cr.Spec.ServicePort
	if port == 0 {
		port = v1alpha1.DefaultServicePort
	}

	controller := true
	blockOwnerDeletion := true

	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cr.Name,
			Namespace: namespace,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         v1alpha1.GroupVersion.String(),
				Kind:               kindModelRollout,
				Name:               cr.Name,
				UID:                cr.UID,
				Controller:         &controller,
				BlockOwnerDeletion: &blockOwnerDeletion,
			}},
		},
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeClusterIP,
			Selector: copySelector(selector),
			Ports: []corev1.ServicePort{{
				Name:       "http",
				Protocol:   corev1.ProtocolTCP,
				Port:       port,
				TargetPort: intstr.FromInt32(port),
			}},
		},
	}
}

// ownedBy 判断 Service 是否归本 CR 管。
//
// 优先比 UID：CR 删了重建时 UID 会变，只比 name 会把上一代的对象误认成自己的。
// CR 没带 UID（例如单测里手搓的对象）时退回比 APIVersion + Kind + Name。
func ownedBy(svc *corev1.Service, cr *v1alpha1.ModelRollout) bool {
	for _, ref := range svc.OwnerReferences {
		if cr.UID != "" && ref.UID == cr.UID {
			return true
		}
		if cr.UID == "" && ref.APIVersion == v1alpha1.GroupVersion.String() &&
			ref.Kind == kindModelRollout && ref.Name == cr.Name {
			return true
		}
	}
	return false
}

// endpointReady 按 EndpointConditions.Ready 判就绪。
// Ready 为 nil 按就绪处理，这是 Kubernetes API 的约定，kube-proxy 也是这么看的。
func endpointReady(ep discoveryv1.Endpoint) bool {
	return ep.Conditions.Ready == nil || *ep.Conditions.Ready
}

// endpointHasIPv4 判断 endpoint 是否带 IPv4 地址。
//
// 按地址本身判断而不是按 slice 的 addressType：正常现场两者一致，但断言要能把
// IPv6 条目挡在计数之外，按地址判更直接。域名（FQDN）地址解析不出 IP，不计入。
func endpointHasIPv4(ep discoveryv1.Endpoint) bool {
	for _, address := range ep.Addresses {
		if ip := net.ParseIP(address); ip != nil && ip.To4() != nil {
			return true
		}
	}
	return false
}

// namespaceOf 取 CR 的 namespace，CR 上没写时退回 Manager.Namespace。
func (m *Manager) namespaceOf(cr *v1alpha1.ModelRollout) string {
	if cr.Namespace != "" {
		return cr.Namespace
	}
	return m.Namespace
}

// now 返回注入的时钟，未注入时用 time.Now。
func (m *Manager) now() time.Time {
	if m.Now != nil {
		return m.Now()
	}
	return time.Now()
}

// copySelector 复制 selector，避免调用方改到 Service 对象里的 map。
func copySelector(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
