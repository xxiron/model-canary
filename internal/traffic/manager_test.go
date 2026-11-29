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
	"maps"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/xxiron/model-rollout/api/v1alpha1"
)

const (
	testNamespace = "default"
	testCRName    = "demo"
	testCRUID     = types.UID("uid-demo")
)

// testNow 是测试用的固定时钟，故意取一个和真实 time.Now 相差很远的时刻：
// 实现里如果偷用 time.Now()，WaitPropagation 的「还没等够」用例会被判成等够了，测试直接红。
func testNow() time.Time {
	return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
}

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()

	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		corev1.AddToScheme,
		discoveryv1.AddToScheme,
		v1alpha1.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			t.Fatalf("注册 scheme 失败: %v", err)
		}
	}
	return scheme
}

// newTestManager 造一个只依赖 fake client 的 Manager。
// Namespace 故意留空：生产路径也是空，namespace 一律从 CR 上取（详细设计 4.2）。
func newTestManager(t *testing.T, objs ...client.Object) (*Manager, client.Client) {
	t.Helper()

	c := fake.NewClientBuilder().
		WithScheme(newTestScheme(t)).
		WithObjects(objs...).
		Build()
	return &Manager{Client: c, Now: testNow}, c
}

func newTestCR() *v1alpha1.ModelRollout {
	return &v1alpha1.ModelRollout{
		TypeMeta: metav1.TypeMeta{
			APIVersion: v1alpha1.GroupVersion.String(),
			Kind:       "ModelRollout",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      testCRName,
			Namespace: testNamespace,
			UID:       testCRUID,
		},
		Spec: v1alpha1.ModelRolloutSpec{
			Replicas:    2,
			Revision:    "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			ServicePort: 8000,
		},
	}
}

// ownedService 造一个归本 CR 管的 Service，selector 由调用方指定。
func ownedService(selector map[string]string) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      testCRName,
			Namespace: testNamespace,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: v1alpha1.GroupVersion.String(),
				Kind:       "ModelRollout",
				Name:       testCRName,
				UID:        testCRUID,
			}},
		},
		Spec: corev1.ServiceSpec{
			Selector: selector,
			Ports: []corev1.ServicePort{{
				Name:       "http",
				Protocol:   corev1.ProtocolTCP,
				Port:       8000,
				TargetPort: intstr.FromInt32(8000),
			}},
		},
	}
}

func getTestService(t *testing.T, c client.Client) *corev1.Service {
	t.Helper()

	svc := &corev1.Service{}
	key := types.NamespacedName{Namespace: testNamespace, Name: testCRName}
	if err := c.Get(context.Background(), key, svc); err != nil {
		t.Fatalf("读 Service %s 失败: %v", key, err)
	}
	return svc
}

// TestEnsureServiceCreatesMissingService 覆盖详细设计 4.2：
// Service 不存在就建，selector 同时带 name 和 release 两个标签，ownerReference 指向本 CR。
func TestEnsureServiceCreatesMissingService(t *testing.T) {
	m, c := newTestManager(t)
	cr := newTestCR()

	got, err := m.EnsureService(context.Background(), cr, "rel-new")
	if err != nil {
		t.Fatalf("EnsureService 应创建 Service，返回错误: %v", err)
	}

	want := SelectorFor(testCRName, "rel-new")
	if !maps.Equal(got, want) {
		t.Fatalf("返回的 selector = %v, 期望 %v", got, want)
	}

	svc := getTestService(t, c)
	if !maps.Equal(svc.Spec.Selector, want) {
		t.Fatalf("写入 Service 的 selector = %v, 期望 %v", svc.Spec.Selector, want)
	}
	// 只匹配 release 时同 namespace 两个 CR 会互相选中对方的 Pod（详细设计 2.3），
	// 所以两个标签缺一不可。
	if svc.Spec.Selector[v1alpha1.LabelName] != testCRName {
		t.Fatalf("selector 缺少 %s=%s: %v", v1alpha1.LabelName, testCRName, svc.Spec.Selector)
	}
	if svc.Spec.Selector[v1alpha1.LabelRelease] != "rel-new" {
		t.Fatalf("selector 缺少 %s=rel-new: %v", v1alpha1.LabelRelease, svc.Spec.Selector)
	}

	if len(svc.OwnerReferences) != 1 {
		t.Fatalf("Service 的 ownerReferences = %v, 期望正好一条", svc.OwnerReferences)
	}
	ref := svc.OwnerReferences[0]
	if ref.UID != testCRUID || ref.Kind != "ModelRollout" ||
		ref.APIVersion != v1alpha1.GroupVersion.String() || ref.Name != testCRName {
		t.Fatalf("ownerReference 没有指向本 CR: %+v", ref)
	}
	if ref.Controller == nil || !*ref.Controller {
		t.Fatalf("ownerReference 的 controller 应为 true: %+v", ref)
	}

	if len(svc.Spec.Ports) != 1 {
		t.Fatalf("Service 端口数 = %d, 期望 1", len(svc.Spec.Ports))
	}
	if svc.Spec.Ports[0].Port != 8000 {
		t.Fatalf("Service 端口 = %d, 期望 8000", svc.Spec.Ports[0].Port)
	}
	// targetPort 用数字：端口名对不上时 EndpointSlice 会整个空掉，而数字型 targetPort
	// 与监听端口不一致时仍会生成条目，这块由 probe 兜（详细设计 4.3）。
	if svc.Spec.Ports[0].TargetPort.Type != intstr.Int || svc.Spec.Ports[0].TargetPort.IntValue() != 8000 {
		t.Fatalf("targetPort 应为 8000 的数字型: %v", svc.Spec.Ports[0].TargetPort)
	}
}

// TestEnsureServiceUsesDefaultPortWhenUnset servicePort 缺省时按 2.2 的默认值 8000 建。
func TestEnsureServiceUsesDefaultPortWhenUnset(t *testing.T) {
	m, c := newTestManager(t)
	cr := newTestCR()
	cr.Spec.ServicePort = 0

	if _, err := m.EnsureService(context.Background(), cr, "rel-new"); err != nil {
		t.Fatalf("EnsureService 返回错误: %v", err)
	}

	svc := getTestService(t, c)
	if len(svc.Spec.Ports) != 1 || svc.Spec.Ports[0].Port != v1alpha1.DefaultServicePort {
		t.Fatalf("servicePort 未设置时应取默认值 %d, 实际 %+v", v1alpha1.DefaultServicePort, svc.Spec.Ports)
	}
}

// TestEnsureServiceCalibratesExistingSelector 覆盖详细设计 4.2：
// Service 已存在时把 selector 校准到目标 release，多余标签一并清掉。
func TestEnsureServiceCalibratesExistingSelector(t *testing.T) {
	existing := ownedService(map[string]string{
		v1alpha1.LabelRelease: "rel-old",
		"stale":               "leftover",
	})
	m, c := newTestManager(t, existing)
	cr := newTestCR()

	got, err := m.EnsureService(context.Background(), cr, "rel-new")
	if err != nil {
		t.Fatalf("EnsureService 返回错误: %v", err)
	}

	want := SelectorFor(testCRName, "rel-new")
	if !maps.Equal(got, want) {
		t.Fatalf("返回的 selector = %v, 期望 %v", got, want)
	}

	svc := getTestService(t, c)
	if !maps.Equal(svc.Spec.Selector, want) {
		t.Fatalf("校准后的 selector = %v, 期望 %v", svc.Spec.Selector, want)
	}
	if _, ok := svc.Spec.Selector["stale"]; ok {
		t.Fatalf("校准应删掉多余标签，实际 selector = %v", svc.Spec.Selector)
	}
	// 校准只动 selector，不动端口等其它字段。
	if len(svc.Spec.Ports) != 1 || svc.Spec.Ports[0].Port != 8000 {
		t.Fatalf("校准不应改动端口: %+v", svc.Spec.Ports)
	}
}

// TestEnsureServiceSkipsUpdateWhenSelectorMatches selector 已经一致时不再写 apiserver，
// 避免每轮稳态 reconcile 都 bump resourceVersion。
func TestEnsureServiceSkipsUpdateWhenSelectorMatches(t *testing.T) {
	existing := ownedService(SelectorFor(testCRName, "rel-new"))

	updates := 0
	c := fake.NewClientBuilder().
		WithScheme(newTestScheme(t)).
		WithObjects(existing).
		WithInterceptorFuncs(interceptor.Funcs{
			Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				updates++
				return cl.Update(ctx, obj, opts...)
			},
		}).
		Build()
	m := &Manager{Client: c, Now: testNow}

	got, err := m.EnsureService(context.Background(), newTestCR(), "rel-new")
	if err != nil {
		t.Fatalf("EnsureService 返回错误: %v", err)
	}
	if !maps.Equal(got, SelectorFor(testCRName, "rel-new")) {
		t.Fatalf("返回的 selector = %v", got)
	}
	if updates != 0 {
		t.Fatalf("selector 已匹配时不应写 Service，实际 Update 了 %d 次", updates)
	}
}

// TestEnsureServiceRejectsForeignService 覆盖详细设计 4.2 / 3.2：
// 同名 Service 不归本 CR 管时返回 ErrServiceConflict，不接管、不改 selector。
func TestEnsureServiceRejectsForeignService(t *testing.T) {
	tests := []struct {
		name   string
		owners []metav1.OwnerReference
	}{
		{
			name: "ownerReference 指向别的 CR",
			owners: []metav1.OwnerReference{{
				APIVersion: v1alpha1.GroupVersion.String(),
				Kind:       "ModelRollout",
				Name:       "other",
				UID:        types.UID("uid-other"),
			}},
		},
		{
			name:   "没有 ownerReference",
			owners: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			foreign := &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{
					Name:            testCRName,
					Namespace:       testNamespace,
					OwnerReferences: tc.owners,
				},
				Spec: corev1.ServiceSpec{
					Selector: map[string]string{v1alpha1.LabelRelease: "rel-foreign"},
				},
			}
			m, c := newTestManager(t, foreign)

			_, err := m.EnsureService(context.Background(), newTestCR(), "rel-new")
			if !errors.Is(err, ErrServiceConflict) {
				t.Fatalf("期望 ErrServiceConflict, 实际 %v", err)
			}

			svc := getTestService(t, c)
			if !maps.Equal(svc.Spec.Selector, map[string]string{v1alpha1.LabelRelease: "rel-foreign"}) {
				t.Fatalf("不接管的 Service 不应被改 selector, 实际 %v", svc.Spec.Selector)
			}
		})
	}
}

// TestSwitchToChangesReleaseSelector 覆盖详细设计 4.3：切流改 selector 的 release 值，
// 返回切换时刻；name 标签保留，切流后仍只命中本 CR 的 Pod。
func TestSwitchToChangesReleaseSelector(t *testing.T) {
	existing := ownedService(SelectorFor(testCRName, "rel-old"))
	m, c := newTestManager(t, existing)

	switchedAt, err := m.SwitchTo(context.Background(), newTestCR(), "rel-new")
	if err != nil {
		t.Fatalf("SwitchTo 返回错误: %v", err)
	}
	if !switchedAt.Equal(testNow()) {
		t.Fatalf("切换时刻 = %v, 期望注入的固定时钟 %v", switchedAt, testNow())
	}

	svc := getTestService(t, c)
	want := SelectorFor(testCRName, "rel-new")
	if !maps.Equal(svc.Spec.Selector, want) {
		t.Fatalf("切换后的 selector = %v, 期望 %v", svc.Spec.Selector, want)
	}
}

// TestSwitchToKeepsPersistedSwitchTime selector 已经是目标值时（控制器切流那一轮之后重启），
// 不能把已持久化的 selectorSwitchedAt 重置成 now，否则传播延迟永远等不完（详细设计 4.3）。
func TestSwitchToKeepsPersistedSwitchTime(t *testing.T) {
	existing := ownedService(SelectorFor(testCRName, "rel-new"))
	m, _ := newTestManager(t, existing)

	persisted := metav1.NewTime(testNow().Add(-7 * time.Second))
	cr := newTestCR()
	cr.Status.SelectorSwitchedAt = &persisted

	switchedAt, err := m.SwitchTo(context.Background(), cr, "rel-new")
	if err != nil {
		t.Fatalf("SwitchTo 返回错误: %v", err)
	}
	if !switchedAt.Equal(persisted.Time) {
		t.Fatalf("切换时刻 = %v, 期望保留已持久化的 %v", switchedAt, persisted.Time)
	}
}

// TestSwitchToRejectsForeignService 切流不能接管别人的 Service。
func TestSwitchToRejectsForeignService(t *testing.T) {
	m, _ := newTestManager(t, &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: testCRName, Namespace: testNamespace},
		Spec:       corev1.ServiceSpec{Selector: map[string]string{v1alpha1.LabelRelease: "rel-foreign"}},
	})

	if _, err := m.SwitchTo(context.Background(), newTestCR(), "rel-new"); !errors.Is(err, ErrServiceConflict) {
		t.Fatalf("期望 ErrServiceConflict, 实际 %v", err)
	}
}

// TestSwitchToMissingServiceEnsureService 之前 Service 被删掉时应把 NotFound 原样带出去，
// 让调用方按普通错误分类处理，而不是静默成功。
func TestSwitchToMissingService(t *testing.T) {
	m, _ := newTestManager(t)

	if _, err := m.SwitchTo(context.Background(), newTestCR(), "rel-new"); !apierrors.IsNotFound(err) {
		t.Fatalf("期望 NotFound, 实际 %v", err)
	}
}

// TestWaitPropagationUsesPersistedSwitchTime 覆盖详细设计 4.3 的传播延迟：
// 起点是 status.selectorSwitchedAt（已持久化），不是内存计时，也不是 time.Now。
func TestWaitPropagationUsesPersistedSwitchTime(t *testing.T) {
	const delay = 10 * time.Second
	past := func(d time.Duration) *metav1.Time {
		mt := metav1.NewTime(testNow().Add(d))
		return &mt
	}

	tests := []struct {
		name          string
		delay         time.Duration
		switchedAt    *metav1.Time
		wantPending   bool
		wantRemaining time.Duration
		wantRequeue   time.Duration
	}{
		{
			name:          "selectorSwitchedAt 未写入时按重新计一整轮处理",
			delay:         delay,
			switchedAt:    nil,
			wantPending:   true,
			wantRemaining: delay,
			wantRequeue:   delay,
		},
		{
			name:          "还没等够",
			delay:         delay,
			switchedAt:    past(-3 * time.Second),
			wantPending:   true,
			wantRemaining: 7 * time.Second,
			wantRequeue:   7 * time.Second,
		},
		{
			name:          "剩余时间不足一秒时 RequeueAfter 向上取整",
			delay:         delay,
			switchedAt:    past(-6500 * time.Millisecond),
			wantPending:   true,
			wantRemaining: 3500 * time.Millisecond,
			wantRequeue:   4 * time.Second,
		},
		{
			name:          "正好等够",
			delay:         delay,
			switchedAt:    past(-delay),
			wantPending:   false,
			wantRemaining: 0,
		},
		{
			name:          "等过头",
			delay:         delay,
			switchedAt:    past(-30 * time.Second),
			wantPending:   false,
			wantRemaining: 0,
		},
		{
			name:        "delay 为 0 不等",
			delay:       0,
			switchedAt:  nil,
			wantPending: false,
		},
		{
			name:          "切换时刻在将来（时钟偏差）时剩余时间会大于 delay",
			delay:         delay,
			switchedAt:    past(5 * time.Second),
			wantPending:   true,
			wantRemaining: 15 * time.Second,
			wantRequeue:   15 * time.Second,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m, _ := newTestManager(t)
			cr := newTestCR()
			cr.Status.SelectorSwitchedAt = tc.switchedAt

			err := m.WaitPropagation(context.Background(), cr, tc.delay)

			var pending *PropagationPendingError
			if !tc.wantPending {
				if err != nil {
					t.Fatalf("期望不需要等待, 实际 %v", err)
				}
				return
			}
			if !errors.As(err, &pending) {
				t.Fatalf("期望 *PropagationPendingError, 实际 %T: %v", err, err)
			}
			if pending.Remaining != tc.wantRemaining {
				t.Fatalf("剩余时间 = %v, 期望 %v", pending.Remaining, tc.wantRemaining)
			}
			if got := pending.RequeueAfter(); got != tc.wantRequeue {
				t.Fatalf("RequeueAfter() = %v, 期望 %v", got, tc.wantRequeue)
			}
		})
	}
}

// TestWaitPropagationNotPersistedMarksSwitchedAtZero 未写入 selectorSwitchedAt 时，
// 要把「还没切过流」这个信息带出去，调用方按整轮 delay 重排。
func TestWaitPropagationNotPersistedMarksSwitchedAtZero(t *testing.T) {
	m, _ := newTestManager(t)

	err := m.WaitPropagation(context.Background(), newTestCR(), 10*time.Second)

	var pending *PropagationPendingError
	if !errors.As(err, &pending) {
		t.Fatalf("期望 *PropagationPendingError, 实际 %T: %v", err, err)
	}
	if !pending.SwitchedAt.IsZero() {
		t.Fatalf("未持久化时 SwitchedAt 应为零值, 实际 %v", pending.SwitchedAt)
	}
}

func boolPtr(v bool) *bool { return &v }

func newEndpointSlice(name string, addressType discoveryv1.AddressType, serviceName string, endpoints ...discoveryv1.Endpoint) *discoveryv1.EndpointSlice {
	labels := map[string]string{}
	if serviceName != "" {
		labels[discoveryv1.LabelServiceName] = serviceName
	}
	return &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: testNamespace,
			Labels:    labels,
		},
		AddressType: addressType,
		Endpoints:   endpoints,
	}
}

func ipv4Endpoint(address string, ready *bool) discoveryv1.Endpoint {
	return discoveryv1.Endpoint{
		Addresses:  []string{address},
		Conditions: discoveryv1.EndpointConditions{Ready: ready},
	}
}

// TestAssertEndpointsCountsIPv4ReadyOnly 覆盖详细设计 4.3 的切片断言：
// 只数属于本 Service 的 slice 中 IPv4 且 ready 的 endpoint。
// 干扰项：notReady、IPv6 地址、整片 IPv6、别的 Service 的 slice。
func TestAssertEndpointsCountsIPv4ReadyOnly(t *testing.T) {
	slices := []client.Object{
		newEndpointSlice("demo-ipv4", discoveryv1.AddressTypeIPv4, testCRName,
			ipv4Endpoint("10.0.0.1", boolPtr(true)),
			ipv4Endpoint("10.0.0.2", boolPtr(false)),
			// Ready 为 nil 按就绪处理，这是 EndpointConditions.Ready 的 API 约定。
			ipv4Endpoint("10.0.0.3", nil),
			// 混进 IPv4 slice 的 IPv6 地址属于非法现场，但要靠地址本身过滤，不靠 slice 的 addressType。
			ipv4Endpoint("fd00::10", boolPtr(true)),
		),
		// 整片 IPv6：一个都不能算。
		newEndpointSlice("demo-ipv6", discoveryv1.AddressTypeIPv6, testCRName,
			ipv4Endpoint("fd00::1", boolPtr(true)),
		),
		// 别的 Service 的 slice：不能算进本 Service。
		newEndpointSlice("other-ipv4", discoveryv1.AddressTypeIPv4, "other-svc",
			ipv4Endpoint("10.0.0.9", boolPtr(true)),
		),
	}
	m, _ := newTestManager(t, slices...)
	ctx := context.Background()
	cr := newTestCR()

	// 10.0.0.1（ready）+ 10.0.0.3（Ready=nil 视作就绪）= 2。
	if err := m.AssertEndpoints(ctx, cr, "rel-new", 2); err != nil {
		t.Fatalf("endpoint 数应为 2, 断言返回错误: %v", err)
	}

	for _, want := range []int32{0, 1, 3} {
		err := m.AssertEndpoints(ctx, cr, "rel-new", want)
		var mismatch *EndpointAssertionError
		if !errors.As(err, &mismatch) {
			t.Fatalf("want=%d 时期望 *EndpointAssertionError, 实际 %T: %v", want, err, err)
		}
		if mismatch.Want != want || mismatch.Got != 2 {
			t.Fatalf("want=%d 时错误详情 Want=%d Got=%d, 期望 Want=%d Got=2", want, mismatch.Want, mismatch.Got, want)
		}
		if mismatch.Release != "rel-new" {
			t.Fatalf("错误详情里的 release = %q, 期望 rel-new", mismatch.Release)
		}
	}
}

// TestAssertEndpointsWithoutSlices 没有 slice 时，want=0 通过，want>0 失败。
func TestAssertEndpointsWithoutSlices(t *testing.T) {
	m, _ := newTestManager(t)
	ctx := context.Background()
	cr := newTestCR()

	if err := m.AssertEndpoints(ctx, cr, "rel-new", 0); err != nil {
		t.Fatalf("没有 endpoint 且 want=0 时应通过, 实际 %v", err)
	}

	err := m.AssertEndpoints(ctx, cr, "rel-new", 1)
	var mismatch *EndpointAssertionError
	if !errors.As(err, &mismatch) {
		t.Fatalf("期望 *EndpointAssertionError, 实际 %T: %v", err, err)
	}
	if mismatch.Got != 0 || mismatch.Slices != 0 {
		t.Fatalf("错误详情 Got=%d Slices=%d, 期望 0/0", mismatch.Got, mismatch.Slices)
	}
}
