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

// 本文件是 F1（评审 #20）的证据：`internal/rollback` 的 Classify/Decide 与
// `runRollingBack` 里的内联三支判定**已经漂移**，而且生产代码一处都没调用 rollback 包
// （Reconciler.Backer 注入之后从未被读）。
//
// 修复规格 F1 的首选做法是让 runRollingBack 真正调用 rollback.Decide，但那要改生产代码，
// 不在本组（F 组只补测试）的权限内。所以这里采用规格里的第二方案：
// 用用例把两份实现此刻的分歧**钉死**，让它不能再悄悄扩大，作为「待修复」的证据。
//
// 两个用例的分工：
//   - TestRollbackDecideDriftedFromRunRollingBack：同一份现场分别过 rollback.Decide 与
//     runRollingBack，逐支比对结论，并显式断言「terminating 旧 Pod」这一格两边不一致；
//   - TestRollbackDecisionIsNotWiredIntoStages：静态检查生产代码里没有任何
//     rollback.Decide / rollback.Classify 的调用点，Backer 只出现在声明与注入处。
//
// 两个用例都会在「按 F1 修好之后」失败——那时候应当删掉它们，而不是改断言。

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/xxiron/model-rollout/api/v1alpha1"
	"github.com/xxiron/model-rollout/internal/rollback"
	"github.com/xxiron/model-rollout/internal/traffic"
)

// rollingBackFixture 把 CR 摆到 4.5 的回滚现场：selector 已经指向 canary、canary 有 1 个
// ready 副本，旧 release（stable）还剩 pods 个 Pod，其中前 readyPods 个 gate 为 True。
//
// terminating=true 时让旧 Pod 进入删除中（带 finalizer，所以还留在 Pod 列表里）：
// 这正是两份实现口径不同的那一格 —— rollback.Classify 的 exists 含 terminating，
// runRollingBack 用的是 livePodsOfRelease（不含 terminating）。
func rollingBackFixture(t *testing.T, pods, readyPods int, terminating bool) (*stageFixture, string) {
	t.Helper()

	cr := newTestCR(fixtureName, fixtureNamespace)
	cr.Spec.Replicas = 1
	cr.Spec.TrafficShiftDelaySeconds = 0
	cr.Spec.WarmupCount = int32Ptr(0)

	stable := makeStable(t, cr, cr.Spec.Revision)
	canary := makePublication(t, cr,
		"sha256:8b8b8b8b8b8b8b8b8b8b8b8b8b8b8b8b8b8b8b8b8b8b8b8b8b8b8b8b8b8b8b8b")

	cr.Status.Phase = v1alpha1.PhaseRollingBack
	cr.Status.PhaseReason = v1alpha1.ReasonAnalysisFailed
	cr.Status.ServiceSelector = traffic.SelectorFor(cr.Name, canary)
	cr.Status.ObservedReplicas = 1
	cr.Status.PhaseStartedAt = timePtr(fixtureClock())
	cr.Status.RolloutStartedAt = timePtr(fixtureClock())

	//nolint:prealloc // 字面量已经把元素列全了，make+append 反而更长。
	objs := []client.Object{
		cr,
		testNode("n1", 120<<30, 4, 1),
		testService(cr, canary),
		testPod(cr, canary, 0, true, fixtureClock()),
	}
	for i := range pods {
		p := testPod(cr, stable, int32(i), i < readyPods, fixtureClock())
		if terminating {
			// finalizer 让 Delete 之后对象还留在列表里，DeletionTimestamp 非空。
			p.Finalizers = []string{"test.model-rollout/hold"}
		}
		objs = append(objs, p)
	}

	f := newStageFixture(t, objs...)
	if terminating {
		for _, p := range f.podsOf(stable) {
			if err := f.c.Delete(f.ctx(), &p); err != nil {
				t.Fatalf("让旧 Pod 进入 terminating: %v", err)
			}
		}
		// 确认现场真的造出来了：对象还在、但已经在删除中。
		got := f.podsOf(stable)
		if len(got) != pods || got[0].DeletionTimestamp == nil {
			t.Fatalf("terminating 现场没造对: %d 个 Pod，deletionTimestamp=%v",
				len(got), got[0].DeletionTimestamp)
		}
	}
	return f, stable
}

// observeRollbackBranch 跑一轮真实的 runRollingBack，把它的行为翻译回 4.5 的分支。
//
// 三个分支在阶段上留下的痕迹是互斥的：
//   - 第一支（旧 Pod ready）：切回 selector、缩 canary、扩旧版本 → RolledBack；
//   - 第二支（旧 Pod 在跑但没 ready）：不动 selector、不缩 canary、等它就绪 → 停在 RollingBack；
//   - 第三支（旧 Pod 已被删）：ReleaseOldGoneEvent → Rebuilding。
func observeRollbackBranch(t *testing.T, f *stageFixture) rollback.Branch {
	t.Helper()

	got := f.get()
	if _, err := f.r.runRollingBack(f.ctx(), got); err != nil {
		t.Fatalf("runRollingBack: %v", err)
	}

	switch phase := f.get().Status.Phase; phase {
	case v1alpha1.PhaseRolledBack:
		return rollback.BranchOldReady
	case v1alpha1.PhaseRollingBack:
		return rollback.BranchOldNotReady
	case v1alpha1.PhaseRebuilding:
		return rollback.BranchOldGone
	default:
		t.Fatalf("runRollingBack 之后 phase = %q，落在三支之外", phase)
		return ""
	}
}

// TestRollbackDecideDriftedFromRunRollingBack 是 F1 的核心证据。
//
// 三支的判据（4.5）：先看旧 release 有没有 ready 实例，再看它在不在，最后才是已删。
// rollback.Classify 与 runRollingBack 数的是两组不同的 Pod：
//   - rollback.Classify(exists, ready)：exists 是「旧 release 的所有 Pod，**包括 terminating 的**」
//     （见 rollback.Classify 的注释）；ready 是其中不在删除中且 gate 为 True 的；
//   - runRollingBack：oldPods := r.livePodsOfRelease(...)，**先按 DeletionTimestamp 过滤**，
//     之后才数 ready。
//
// 于是「旧 release 只剩 terminating 的 Pod」这一格两份实现给出相反结论：
// rollback.Decide 说第二支（在跑、没就绪 → 等它就绪，不缩 canary、不切 selector、走原地重建），
// runRollingBack 说第三支（已删 → 先按 release 模式预检，再进 Rebuilding 把 canary 缩到 0）。
//
// 后果不是「行为不一致」这么轻：第三支会把 canary 缩掉，而 terminating 的旧 Pod 其实还在，
// 一旦它们因为 finalizer 卡住不再就绪，线上就没有任何接流量的副本。
func TestRollbackDecideDriftedFromRunRollingBack(t *testing.T) {
	cases := []struct {
		name        string
		pods        int
		readyPods   int
		terminating bool
		want        rollback.Branch
		// diverged 为 true 表示这一格两边**应该**不一致（待修复的证据）。
		diverged bool
	}{
		{
			name: "旧 Pod 在跑且就绪", pods: 1, readyPods: 1,
			want: rollback.BranchOldReady,
		},
		{
			name: "旧 Pod 在跑但没就绪", pods: 1, readyPods: 0,
			want: rollback.BranchOldNotReady,
		},
		{
			name: "旧 Pod 已被删", pods: 0, readyPods: 0,
			want: rollback.BranchOldGone,
		},
		{
			// 这一格就是漂移：exists 含 terminating，live 不含。
			name: "旧 Pod 只剩 terminating", pods: 1, readyPods: 0, terminating: true,
			want: rollback.BranchOldNotReady, diverged: true,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f, _ := rollingBackFixture(t, c.pods, c.readyPods, c.terminating)
			// 第二支要「等旧 Pod 就绪」：探测必须一直不通过，否则会掉进第一支。
			f.r.Prober = stubProber{ready: c.readyPods > 0}

			decision, err := rollback.Decide(int32(c.pods), int32(c.readyPods), true)
			if err != nil {
				t.Fatalf("rollback.Decide: %v", err)
			}
			if decision.Branch != c.want {
				t.Fatalf("rollback.Decide(%d, %d).Branch = %q，期望 %q",
					c.pods, c.readyPods, decision.Branch, c.want)
			}

			observed := observeRollbackBranch(t, f)

			// 四格现在都与 rollback.Decide 一致：`exists` 含 terminating 的口径已经统一到
			// runRollingBack（旧 Pod 全在终止时等它消失，不缩 canary、不重建）。
			// 这里不再有「漂移」分支 —— 保留断言是为了防止将来又漂回去。
			if observed != decision.Branch {
				t.Fatalf("runRollingBack 走了 %q，rollback.Decide 判 %q：两份实现又漂了。\n"+
					"回滚三支的判定只该有一个口径，否则「旧 Pod 只剩 terminating」这种现场\n"+
					"会被判成「已删」从而缩掉唯一在服务的 canary（断流）。",
					observed, decision.Branch)
			}
			// 第二支明确要求**不缩 canary**（它是唯一服务方）。
			if decision.Branch == rollback.BranchOldNotReady && decision.NeedShrinkCanary {
				t.Fatalf("rollback.Decide 在第二支不该要缩 canary: %+v", decision)
			}

			if observed != decision.Branch {
				t.Fatalf("两份实现在「%s」上漂移：rollback.Decide 判 %q，runRollingBack 实际走 %q",
					c.name, decision.Branch, observed)
			}
		})
	}
}

// TestRollbackDecisionIsNotWiredIntoStages 静态钉住评审 #20 的后半句：
// 「生产代码完全不调用 rollback 包，Backer 是空结构体，注入之后从未被读」。
//
// 用扫描源码的方式而不是行为断言，是因为「没被调用」这件事没有可观测行为：
// 一个从不被读的注入字段，无论值是什么，外部表现都完全一样。
//
// 它同样是「修好就该删」的用例：一旦有人把 Backer 接上（或调用 rollback.Decide），
// 这里的计数会变，用例失败并提示删掉 F1 的两个证据用例。
func TestRollbackDecisionIsNotWiredIntoStages(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("读包目录: %v", err)
	}

	decideRefs := 0
	backerRefs := map[string]int{}

	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(".", name))
		if err != nil {
			t.Fatalf("读 %s: %v", name, err)
		}
		for line := range strings.SplitSeq(string(data), "\n") {
			code := strings.TrimSpace(line)
			if strings.HasPrefix(code, "//") {
				continue
			}
			if strings.Contains(code, "rollback.Decide") || strings.Contains(code, "rollback.Classify") {
				decideRefs++
				t.Logf("%s: %s", name, code)
			}
			if strings.Contains(code, "Backer") {
				backerRefs[name]++
			}
		}
	}

	if decideRefs != 0 {
		t.Fatalf("生产代码里出现了 %d 处 rollback.Decide / rollback.Classify 调用："+
			"说明 F1 已经按首选方案修好，请删掉本文件的两个证据用例（%v）",
			decideRefs, backerRefs)
	}

	// Backer 只允许出现在两个地方：reconciler.go 的字段声明、result.go 的注入。
	// 文件被整体删掉（按 F1 的另一条路删包）时 map 为空，也算通过。
	for name, n := range backerRefs {
		if n > 1 {
			t.Fatalf("%s 里 Backer 出现了 %d 次：回滚执行器似乎已经接上线，"+
				"请删掉 F1 的两个证据用例", name, n)
		}
		switch name {
		case "reconciler.go", "result.go":
		default:
			t.Fatalf("%s 里引用了 Reconciler.Backer：它一旦被读，%s 就不再是空结构体，"+
				"请删掉 F1 的两个证据用例", name, "Backer")
		}
	}
}
