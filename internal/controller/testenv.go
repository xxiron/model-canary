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
	"os"
	"path/filepath"
	"runtime"

	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// utilRuntimeMust 是 utilruntime.Must 在测试包里的别名。
func utilRuntimeMust(err error) {
	utilruntime.Must(err)
}

// repoRoot 返回仓库根目录（cmd/、api/、internal/ 所在的那一层）。
//
// 用 runtime.Caller 而不是 os.Getwd 或相对路径推导：Go 测试的工作目录虽然是包目录，
// 但不同 Go 版本和 IDE 调用下的表现不一致（本机就踩过，被解析到了别的仓库去）。
// 编译期写死文件路径最稳。
func repoRoot() string {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return ""
	}
	// 本文件在 <root>/internal/controller/testenv.go
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
}

// findEnvTestBinaryDir 返回 envtest 二进制目录（含 etcd / kube-apiserver / kubectl）。
//
// 查找顺序：
//  1. KUBEBUILDER_ASSETS 环境变量（hack/bash/test.sh 会设置它）；
//  2. <repo>/bin/k8s/<version>/ 下第一个目录（hack/bash/fetch-envtest.sh 落盘的位置）。
//
// 找不到返回空串，让 envtest 走它自己的默认逻辑（通常是报错），不要静默跳过。
func findEnvTestBinaryDir() string {
	if v := os.Getenv("KUBEBUILDER_ASSETS"); v != "" {
		return v
	}

	root := repoRoot()
	if root == "" {
		return ""
	}
	base := filepath.Join(root, "bin", "k8s")
	entries, err := os.ReadDir(base)
	if err != nil {
		logf.Log.Info("envtest binaries not found",
			"path", base,
			"hint", "run hack/bash/fetch-envtest.sh or set KUBEBUILDER_ASSETS")
		return ""
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		dir := filepath.Join(base, e.Name())
		// 只认三个二进制都在的目录，避免拿到半成品。
		if hasAll(dir, "etcd", "kube-apiserver", "kubectl") {
			return dir
		}
	}
	logf.Log.Info("envtest binary directory has no etcd/kube-apiserver/kubectl", "path", base)
	return ""
}

func hasAll(dir string, names ...string) bool {
	for _, n := range names {
		if _, err := os.Stat(filepath.Join(dir, n)); err != nil {
			return false
		}
	}
	return true
}
