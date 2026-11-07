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

package rollback

import (
	"errors"
	"testing"
)

// 回滚的三分支判定是详细设计 4.5 的核心。判错一支的后果都很重：
//   - 把第二支误判成第一支：会在旧 Pod 没 ready 时就切 selector，直接断流；
//   - 把第三支误判成第一支：会在旧版本已被删时以为还能秒切，实际切到空集合；
//   - 第二支误缩 canary：canary 是唯一服务方，缩了就是主动断流。

func TestClassifyPrefersReadyOverExists(t *testing.T) {
	// 有 ready 就是第一支，哪怕只有一个 ready。
	if got := Classify(3, 1); got != BranchOldReady {
		t.Fatalf("Classify(3,1) = %s, want OldReady", got)
	}
	// 多个 ready 也是第一支。
	if got := Classify(5, 5); got != BranchOldReady {
		t.Fatalf("Classify(5,5) = %s, want OldReady", got)
	}
}

func TestClassifyOldNotReadyWhenPodsExistButNoneReady(t *testing.T) {
	if got := Classify(2, 0); got != BranchOldNotReady {
		t.Fatalf("Classify(2,0) = %s, want OldNotReady", got)
	}
}

func TestClassifyOldGoneWhenNoPods(t *testing.T) {
	if got := Classify(0, 0); got != BranchOldGone {
		t.Fatalf("Classify(0,0) = %s, want OldGone", got)
	}
}

// 第一支零中断：要切 selector、缩 canary、扩 old，但**不记中断**。
// 旧版本从来没释放过显存，可用副本一直是满的（详细设计 4.5 末段）。
func TestDecideOldReadyIsZeroInterrupt(t *testing.T) {
	d, err := Decide(2, 2, false)
	if err != nil {
		t.Fatal(err)
	}
	if d.Branch != BranchOldReady {
		t.Fatalf("branch = %s, want OldReady", d.Branch)
	}
	if !d.NeedSwitchSelector || !d.NeedShrinkCanary || !d.NeedGrowOld {
		t.Fatalf("OldReady must switch selector, shrink canary and grow old: %+v", d)
	}
	if d.TrackInterrupt {
		t.Fatal("OldReady must NOT record an interrupt window")
	}
}

// 第二支必须**不缩 canary**：旧 Pod 没 ready 时 canary 是唯一服务方。
func TestDecideOldNotReadyKeepsCanary(t *testing.T) {
	d, err := Decide(2, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if d.Branch != BranchOldNotReady {
		t.Fatalf("branch = %s, want OldNotReady", d.Branch)
	}
	if d.NeedShrinkCanary {
		t.Fatal("OldNotReady must NOT shrink the canary: it is the only serving version")
	}
	if !d.TrackInterrupt {
		t.Fatal("OldNotReady lowers available replicas, must record the interrupt window")
	}
}

// 第三支装得下：缩 canary 再重建，记中断。
func TestDecideOldGoneFitsRebuilds(t *testing.T) {
	d, err := Decide(0, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if d.Branch != BranchOldGone {
		t.Fatalf("branch = %s, want OldGone", d.Branch)
	}
	if !d.NeedShrinkCanary || !d.NeedRebuild {
		t.Fatalf("OldGone must shrink canary and rebuild: %+v", d)
	}
	if !d.TrackInterrupt {
		t.Fatal("OldGone lowers available replicas, must record the interrupt window")
	}
}

// 第三支装不下：直接失败，**不缩 canary**，让它继续服务（详细设计 4.5）。
//
// 这条是最容易写错的：缩了 canary 才发现装不下，服务就没了。
func TestDecideOldGoneWithoutCapacityFails(t *testing.T) {
	d, err := Decide(0, 0, false)
	if err == nil {
		t.Fatal("precheck failure must return an error")
	}
	if !errors.Is(err, ErrCapacityInsufficient) {
		t.Fatalf("error = %v, want ErrCapacityInsufficient", err)
	}
	if d.NeedShrinkCanary {
		t.Fatal("must NOT shrink the canary when the rebuild precheck fails")
	}
}

// 分支优先级：ready 优先于 exists，exists 优先于 gone。
func TestDecideBranchPriority(t *testing.T) {
	cases := []struct {
		exists, ready int32
		want          Branch
	}{
		{1, 1, BranchOldReady},
		{1, 0, BranchOldNotReady},
		{0, 0, BranchOldGone},
	}
	for _, tc := range cases {
		d, err := Decide(tc.exists, tc.ready, true)
		if err != nil {
			t.Fatal(err)
		}
		if d.Branch != tc.want {
			t.Fatalf("Decide(%d,%d) = %s, want %s", tc.exists, tc.ready, d.Branch, tc.want)
		}
	}
}
