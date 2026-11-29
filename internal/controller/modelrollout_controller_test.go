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

// 本文件是 F3（评审 #19）：envtest 用例必须断言行为，不能只断言「没报错」。
//
// 两个具名用例：
//  1. 首部署真链路：真 apiserver + stub prober/analyzer + 假时钟，跑到 Idle 之后断言
//     status.phase / status.conditions / revisionHistory / Service 的 selector 与 port；
//  2. 并发写 status 触发 409：验证 StatusStore 的重读逻辑 —— 冲突后必须重新读最新对象
//     再重放 mutate，而不是把基于旧 status 算出来的 patch 硬推上去（C5 / 评审 #7）。
//
// envtest 里没有 kubelet 和 CNI，所以 Pod 拿不到 IP：探测与采样一律用 suite_test.go 的
// stubProber / stubAnalyzer（详细设计第 10 节），时间用 clock.Fake。

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	modelrolloutv1alpha1 "github.com/xxiron/model-rollout/api/v1alpha1"
	"github.com/xxiron/model-rollout/internal/clock"
)

var _ = Describe("ModelRollout Controller", func() {
	ctx := context.Background()

	// createNode 造一个能参与容量计算的节点。
	//
	// Node 的 status 是子资源：Create 时带上的 status 会被 apiserver 丢掉，必须再 Update 一次。
	// 没有这个节点，Preflight 一定判容量不足，整条发布链一步都走不动。
	createNode := func(name string) *corev1.Node {
		node := testNode(name, 120<<30, 4, 1)
		Expect(k8sClient.Create(ctx, node)).To(Succeed())
		node.Status.Allocatable = corev1.ResourceList{
			corev1.ResourceName(modelrolloutv1alpha1.ResourceNvidiaGPU): *resource.NewQuantity(4, resource.DecimalSI),
		}
		Expect(k8sClient.Status().Update(ctx, node)).To(Succeed())
		DeferCleanup(func() {
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, node))).To(Succeed())
		})
		return node
	}

	Context("首部署真链路", func() {
		It("跑完整链路后 status / conditions / Service 都要对得上", func() {
			key := types.NamespacedName{Name: "first-deploy", Namespace: "default"}

			// warmupCount 用 1：envtest 里 Pod 拿不到 IP，预热发不出去（见下面的 givePodsIP）。
			// 原本想用文档支持的 warmupCount=0 跳过预热，但调不过去 —— 字段的 JSON tag 是
			// omitempty，0 在真 apiserver 上会被 CRD 默认值 20 顶掉（F3 发现的缺陷，见报告）。
			cr := NewSampleModelRollout(key.Name, key.Namespace)
			cr.Spec.Replicas = 1
			cr.Spec.WarmupCount = int32Ptr(1)
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())
			DeferCleanup(func() {
				Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, cr))).To(Succeed())
			})

			createNode("envtest-first-deploy-node")

			clk := clock.NewFake(NovFixedClock())
			r := NewTestReconciler(k8sClient.Scheme(), k8sClient, clk)
			// 预热直连 PodIP 发 HTTP；envtest 没有真进程，换成永远 2xx 的 Transport。
			r.Pods.HTTPClient = warmingHTTPClient()

			// 扮演 kubelet/CNI：5.2 要求 PodIP 非空才探测和预热，没有这一步发布永远停在 Warming。
			givePodsIP := func() {
				var pods corev1.PodList
				Expect(k8sClient.List(ctx, &pods,
					client.InNamespace(key.Namespace),
					client.MatchingLabels{modelrolloutv1alpha1.LabelName: key.Name},
				)).To(Succeed())
				for i := range pods.Items {
					pod := pods.Items[i]
					if pod.Status.PodIP != "" {
						continue
					}
					pod.Status.PodIP = "10.0.0.7"
					Expect(k8sClient.Status().Update(ctx, &pod)).To(Succeed())
				}
			}

			// 首部署的固定链路（4.2）：finalizer → Preflight → ScaleOut → Warming →
			// Promoted → Idle。每轮 Reconcile 只推进一跳，所以循环推。
			deadline := 20
			var last *modelrolloutv1alpha1.ModelRollout
			for i := 0; i < deadline; i++ {
				givePodsIP()

				_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
				Expect(err).NotTo(HaveOccurred(), "8.1 要求出错也返回 result，不能返回 error")

				last = &modelrolloutv1alpha1.ModelRollout{}
				Expect(k8sClient.Get(ctx, key, last)).To(Succeed())
				if last.Status.Phase == modelrolloutv1alpha1.PhaseIdle && len(last.Status.RevisionHistory) > 0 {
					break
				}
				// 假时钟往前挪一点：阶段超时与传播延迟都用它算，真等会把用例拖死。
				clk.Advance(5 * time.Second)
			}

			By("phase 与发布结果")
			Expect(last.Status.Phase).To(Equal(modelrolloutv1alpha1.PhaseIdle),
				"首部署没有收敛到 Idle：phase=%q reason=%q", last.Status.Phase, last.Status.PhaseReason)
			Expect(last.Status.StableRevision).To(Equal(cr.Spec.Revision))
			Expect(last.Status.StableRelease).NotTo(BeEmpty())
			Expect(last.Status.StableTemplate).NotTo(BeNil())
			Expect(last.Status.StableTemplateHash).NotTo(BeEmpty())
			// 12.7：active* 在 Promoted 收尾时清。
			Expect(last.Status.ActiveRevision).To(BeEmpty())
			Expect(last.Status.ActiveRelease).To(BeEmpty())

			By("revisionHistory：一条 Succeeded")
			Expect(last.Status.RevisionHistory).To(HaveLen(1))
			Expect(last.Status.RevisionHistory[0].Revision).To(Equal(cr.Spec.Revision))
			Expect(last.Status.RevisionHistory[0].Result).To(Equal(modelrolloutv1alpha1.ResultSucceeded))
			Expect(last.Status.RevisionHistory[0].FinishedAt).NotTo(BeNil())

			By("conditions：容量与 Service 都必须是 True")
			cond, ok := conditionOf(last, modelrolloutv1alpha1.ConditionCapacityAvailable)
			Expect(ok).To(BeTrue(), "首部署成功后要有 CapacityAvailable condition")
			Expect(cond.Status).To(Equal(modelrolloutv1alpha1.ConditionTrue))

			cond, ok = conditionOf(last, modelrolloutv1alpha1.ConditionServiceReady)
			Expect(ok).To(BeTrue(), "首部署成功后要有 ServiceReady condition")
			Expect(cond.Status).To(Equal(modelrolloutv1alpha1.ConditionTrue))

			By("Service：selector 指向 stable release，端口是 spec.servicePort")
			var svc corev1.Service
			Expect(k8sClient.Get(ctx, key, &svc)).To(Succeed())
			Expect(svc.Spec.Selector[modelrolloutv1alpha1.LabelRelease]).To(Equal(last.Status.StableRelease))
			Expect(svc.Spec.Selector[modelrolloutv1alpha1.LabelName]).To(Equal(key.Name))
			Expect(svc.Spec.Ports).To(HaveLen(1))
			Expect(svc.Spec.Ports[0].Port).To(Equal(cr.Spec.ServicePort))
			Expect(svc.Spec.Ports[0].TargetPort.IntValue()).To(Equal(int(cr.Spec.ServicePort)))
			Expect(svc.OwnerReferences).To(HaveLen(1))
			Expect(svc.OwnerReferences[0].UID).To(Equal(cr.UID))

			By("Pod：副本数与 gate")
			var pods corev1.PodList
			Expect(k8sClient.List(ctx, &pods,
				client.InNamespace(key.Namespace),
				client.MatchingLabels{modelrolloutv1alpha1.LabelName: key.Name},
			)).To(Succeed())
			Expect(pods.Items).To(HaveLen(int(cr.Spec.Replicas)))
			Expect(pods.Items[0].Labels[modelrolloutv1alpha1.LabelRelease]).To(Equal(last.Status.StableRelease))
			Expect(gatePassed(&pods.Items[0])).To(BeTrue(), "探测通过后 gate 必须是 True")
		})
	})

	Context("已知缺陷：warmupCount=0 表达不出来", func() {
		// 详细设计 8.3 / CRD 都把 warmupCount 的 0 当成合法值（跳过预热，minimum: 0），
		// 「warmupCount: 0」= 跳过预热，是设计文档 8.3 明确支持的配置。
		//
		// 之前这个字段是 `int32` + `omitempty`：0 在序列化时被丢掉，apiserver 按
		// CRD default 填回 20，用户显式写 0 落不了盘。而单元测试用 fake client
		// （不跑 CRD default），所以当时一直是绿的、掩盖了缺陷。
		//
		// 修复：字段改成 *int32。nil = 没写（default 20 生效），显式 0 = 跳过预热。
		// 本用例是唯一能验证这条的，因为只有真 apiserver 会做 defaulting。
		It("显式写 0 必须原样落盘（跳过预热是可表达的）", func() {
			key := types.NamespacedName{Name: "warmup-zero", Namespace: "default"}

			cr := NewSampleModelRollout(key.Name, key.Namespace)
			cr.Spec.WarmupCount = int32Ptr(0)
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())
			DeferCleanup(func() {
				Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, cr))).To(Succeed())
			})

			got := &modelrolloutv1alpha1.ModelRollout{}
			Expect(k8sClient.Get(ctx, key, got)).To(Succeed())

			Expect(got.Spec.WarmupCount).NotTo(BeNil(),
				"显式写 0 必须落盘成 0，不能被 omitempty 丢掉")
			Expect(*got.Spec.WarmupCount).To(BeEquivalentTo(0),
				"显式写 0 就是「跳过预热」，不能被 CRD default 顶成 20")
			Expect(got.Spec.SkipsWarmup()).To(BeTrue())
		})

		// 不写这个字段时，CRD 的 default=20 必须生效（这时不能用 0 顶掉默认值）。
		It("不写 warmupCount 时 CRD 默认值 20 生效", func() {
			key := types.NamespacedName{Name: "warmup-absent", Namespace: "default"}

			cr := NewSampleModelRollout(key.Name, key.Namespace)
			cr.Spec.WarmupCount = nil
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())
			DeferCleanup(func() {
				Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, cr))).To(Succeed())
			})

			got := &modelrolloutv1alpha1.ModelRollout{}
			Expect(k8sClient.Get(ctx, key, got)).To(Succeed())
			Expect(got.Spec.WarmupCountOrDefault()).To(BeEquivalentTo(modelrolloutv1alpha1.DefaultWarmupCount))
			Expect(got.Spec.SkipsWarmup()).To(BeFalse())
		})
	})

	Context("并发写 status 触发 409", func() {
		It("重读最新对象再重放 mutate，不能拿旧 status 算 patch", func() {
			key := types.NamespacedName{Name: "status-conflict", Namespace: "default"}

			cr := NewSampleModelRollout(key.Name, key.Namespace)
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())
			DeferCleanup(func() {
				Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, cr))).To(Succeed())
			})

			// 模拟「同一轮里另一个写者刚改过 status」：第一次 Patch 之前先抢写一次，
			// 然后返回真正的 409。StatusStore 必须重读（Reader 直读 apiserver）再重放 mutate。
			racing := &conflictOnceClient{Client: k8sClient, racer: k8sClient, key: key}
			// envtest 的 client 没有 informer 缓存，直接用它当 Reader（生产是 mgr.GetAPIReader()）。
			store := &StatusStore{Client: racing, Reader: k8sClient}

			// mutate 是「读改写」：只有基于重读到的 42 才会得到 43。
			// 如果实现把第一次基于 0 算出的 patch 硬推上去，结果是 1。
			Expect(store.Patch(ctx, key, func(st *modelrolloutv1alpha1.ModelRolloutStatus) {
				st.RetryCount++
			})).To(Succeed())

			Expect(racing.attempts.Load()).To(BeEquivalentTo(2),
				"第一次应当以 409 失败、第二次重读后成功")

			got := &modelrolloutv1alpha1.ModelRollout{}
			Expect(k8sClient.Get(ctx, key, got)).To(Succeed())
			Expect(got.Status.RetryCount).To(BeEquivalentTo(43),
				"重试必须基于重读后的最新 status 重新算（42+1）；得到 1 说明用的是入口视图的旧对象")
		})
	})
})

// conflictOnceClient 在第一次写 status 之前先抢着改一次 status（把 retryCount 写成 42），
// 然后返回一个真正的 409；第二次及以后正常落盘。
//
// 为什么需要它：StatusStore.Patch 用的是 client.MergeFrom 的 merge patch，不带
// resourceVersion 的乐观锁，所以两个写者并发时 apiserver 未必真的回 409。
// 这里把「409 之后重读重放」这条分支确定性地打出来，而不是靠 goroutine 抢时序。
type conflictOnceClient struct {
	client.Client
	racer client.Client

	key      types.NamespacedName
	raced    atomic.Bool
	attempts atomic.Int32
}

// Status 返回包了一层 Patch 的 status 写入口。
func (c *conflictOnceClient) Status() client.SubResourceWriter {
	return &conflictOnceStatus{SubResourceWriter: c.Client.Status(), parent: c}
}

type conflictOnceStatus struct {
	client.SubResourceWriter
	parent *conflictOnceClient
}

func (s *conflictOnceStatus) Patch(
	ctx context.Context,
	obj client.Object,
	patch client.Patch,
	opts ...client.SubResourcePatchOption,
) error {
	s.parent.attempts.Add(1)
	if s.parent.raced.CompareAndSwap(false, true) {
		latest := &modelrolloutv1alpha1.ModelRollout{}
		if err := s.parent.racer.Get(ctx, s.parent.key, latest); err != nil {
			return err
		}
		latest.Status.RetryCount = 42
		if err := s.parent.racer.Status().Update(ctx, latest); err != nil {
			return err
		}
		return apierrors.NewConflict(
			schema.GroupResource{Group: modelrolloutv1alpha1.GroupVersion.Group, Resource: "modelrollouts"},
			s.parent.key.Name,
			fmt.Errorf("simulated concurrent status write"),
		)
	}
	return s.SubResourceWriter.Patch(ctx, obj, patch, opts...)
}

// NewSampleModelRollout 造一个能通过 webhook 校验的最小 CR（详细设计 8.3 的校验链）。
func NewSampleModelRollout(name, namespace string) *modelrolloutv1alpha1.ModelRollout {
	tmpl, err := modelrolloutv1alpha1.RawPodTemplateSpec(&corev1.PodTemplateSpec{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "vllm",
				Image: "vllm/vllm-openai:latest",
				Ports: []corev1.ContainerPort{{
					Name:          "http",
					ContainerPort: modelrolloutv1alpha1.DefaultServicePort,
				}},
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						corev1.ResourceName(modelrolloutv1alpha1.ResourceNvidiaGPU): *resource.NewQuantity(1, resource.DecimalSI),
					},
				},
			}},
		},
	})
	if err != nil {
		panic(err)
	}

	return &modelrolloutv1alpha1.ModelRollout{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: modelrolloutv1alpha1.ModelRolloutSpec{
			Replicas:         1,
			Revision:         "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
			ModelMemoryBytes: 20 << 30,
			CapacityPolicy:   modelrolloutv1alpha1.CapacityPolicyFail,
			ConflictPolicy:   modelrolloutv1alpha1.ConflictPolicyAbort,
			RollbackReplicas: 1,
			ServicePort:      modelrolloutv1alpha1.DefaultServicePort,
			ReadinessPath:    modelrolloutv1alpha1.ReadinessPathChatCompletions,
			AutoRollback:     true,
			WarmupCount:      int32Ptr(modelrolloutv1alpha1.DefaultWarmupCount),
			Template:         *tmpl,

			Analysis: modelrolloutv1alpha1.AnalysisSpec{
				Duration:         modelrolloutv1alpha1.DefaultAnalysisDurationSeconds,
				FailureThreshold: modelrolloutv1alpha1.DefaultAnalysisFailureThreshold,
				Metrics: []modelrolloutv1alpha1.MetricRule{{
					Name:            modelrolloutv1alpha1.DefaultAnalysisMetricName,
					Unit:            modelrolloutv1alpha1.DefaultAnalysisMetricUnit,
					Threshold:       modelrolloutv1alpha1.DefaultAnalysisMetricThreshold,
					QuantilePercent: modelrolloutv1alpha1.DefaultAnalysisMetricQuantile,
				}},
			},
		},
	}
}
