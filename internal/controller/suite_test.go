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

import (
	"context"
	"maps"
	"path/filepath"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	modelrolloutv1alpha1 "github.com/xxiron/model-rollout/api/v1alpha1"
	"github.com/xxiron/model-rollout/internal/analyze"
	"github.com/xxiron/model-rollout/internal/capacity"
	"github.com/xxiron/model-rollout/internal/clock"
	"github.com/xxiron/model-rollout/internal/pod"
	"github.com/xxiron/model-rollout/internal/probe"
	"github.com/xxiron/model-rollout/internal/traffic"
)

// 这个套件跑 envtest：一个真实的 apiserver + etcd，没有 kubelet、没有 CNI。
// 详细设计第 10 节的两条前提在这里落地：
//   - Pod 的 IP、ready condition、EndpointSlice 由测试自己 patch，控制器看到的现场靠测试造；
//   - 探测和采样换成 stub，时间换成可快进的假时钟。
//
// 注意：envtest 只能跑在 Linux/macOS。Windows 上 controller-runtime v0.25.0 的
// pkg/internal/testing/process 有构建错误（signalProcess 重复声明），`go vet` / `go test`
// 在 Windows 会直接失败。所以本套件要在 WSL 或 Linux CI 里跑，见 hack/ps1/test.ps1。

var (
	ctx       context.Context
	cancel    context.CancelFunc
	testEnv   *envtest.Environment
	cfg       *rest.Config
	k8sClient client.Client
	testClock *clock.Fake
)

func TestControllers(t *testing.T) {
	RegisterFailHandler(Fail)

	RunSpecs(t, "Controller Suite")
}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))

	ctx, cancel = context.WithCancel(context.TODO())

	testClock = clock.NewFake(NovFixedClock())

	By("bootstrapping test environment")
	testEnv = &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join(repoRoot(), "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
	}

	if dir := findEnvTestBinaryDir(); dir != "" {
		testEnv.BinaryAssetsDirectory = dir
	}

	var err error
	cfg, err = testEnv.Start()
	Expect(err).NotTo(HaveOccurred())
	Expect(cfg).NotTo(BeNil())

	k8sClient, err = client.New(cfg, client.Options{Scheme: NewTestScheme()})
	Expect(err).NotTo(HaveOccurred())
	Expect(k8sClient).NotTo(BeNil())
})

var _ = AfterSuite(func() {
	By("tearing down the test environment")
	cancel()
	Expect(testEnv.Stop()).To(Succeed())
})

// NewTestScheme 注册 client-go 内置类型和本项目 API。
func NewTestScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilRuntimeMust(clientgoscheme.AddToScheme(s))
	utilRuntimeMust(modelrolloutv1alpha1.AddToScheme(s))
	return s
}

// NewTestReconciler 组装一个用 stub 探测、stub 采样、假时钟的 Reconciler。
// 写阶段用例时直接用它，不要用生产实现。
//
// 注意：Events / Pods / Traffic 也必须注入。阶段实现里每一次 phase 迁移都走
// Reconciler.transition，它要发 Event；PodManager 与 TrafficManager 的 Namespace 是
// 每个 CR 单独设的，但 Client 必须非 nil，否则一进 Preflight 就 panic。
func NewTestReconciler(scheme *runtime.Scheme, c client.Client, clk clock.Clock) *Reconciler {
	r := &Reconciler{
		Client:   c,
		Scheme:   scheme,
		Clock:    clk,
		Status:   &StatusStore{Client: c},
		Events:   NewEventRecorder(record.NewFakeRecorder(64), clk.Now),
		Capacity: capacity.CapacityPlanner{},
		Pods:     &pod.Manager{Client: c, Now: clk.Now},
		Traffic:  &traffic.Manager{Client: c, Now: clk.Now},
		Prober:   stubProber{ready: true},
		Analyzer: stubAnalyzer{pass: true},
	}
	// 与 NewReconciler 保持一致：status 写的指标从 StatusStore 回调接回来。
	r.Status.OnWrite = r.observeStatusWrite
	return r
}

// stubProber 直接返回预设结论，不发 HTTP（详细设计第 10 节）。
type stubProber struct {
	ready bool
}

// 断言 stub 满足接口。
var _ probe.Prober = stubProber{}

func (s stubProber) ProbeAll(_ context.Context, pods []*corev1.Pod, _ modelrolloutv1alpha1.ModelRolloutSpec, state map[string]modelrolloutv1alpha1.ProbeState) (probe.ProbeAllResult, error) {
	out := probe.ProbeAllResult{States: map[string]modelrolloutv1alpha1.ProbeState{}}
	for _, p := range pods {
		out.Results = append(out.Results, probe.ProbeResult{
			PodName: p.Name,
			PodUID:  string(p.UID),
			Ready:   s.ready,
		})
	}
	maps.Copy(out.States, state)
	return out, nil
}

// stubAnalyzer 直接返回预设结论。
type stubAnalyzer struct {
	pass bool
}

var _ analyze.Analyzer = stubAnalyzer{}

func (s stubAnalyzer) SampleWithTarget(_ context.Context, _ []*corev1.Pod, _ analyze.Target, _ []modelrolloutv1alpha1.MetricRule) analyze.Sample {
	return analyze.Sample{Collected: true}
}

func (s stubAnalyzer) Judge(_ analyze.Sample, _ []modelrolloutv1alpha1.MetricRule) analyze.Verdict {
	return analyze.Verdict{Pass: s.pass}
}

// NovFixedClock 是所有用例的固定起点，避免用 time.Now 造成不稳定。
func NovFixedClock() time.Time {
	return time.Date(2026, 11, 7, 12, 0, 0, 0, time.UTC)
}
