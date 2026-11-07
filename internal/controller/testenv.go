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

	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// utilRuntimeMust 是 utilruntime.Must 在测试包里的别名。
func utilRuntimeMust(err error) {
	utilruntime.Must(err)
}

// findEnvTestBinaryDir 返回 base 下第一个版本目录（envtest 二进制所在）。
// setup-envtest 落盘结构是 bin/k8s/<1.xx.x>/{etcd,kube-apiserver,kubectl}。
func findEnvTestBinaryDir(base string) string {
	entries, err := os.ReadDir(base)
	if err != nil {
		logf.Log.Info("envtest binaries not found, tests will rely on KUBEBUILDER_ASSETS", "path", base, "err", err)
		return ""
	}
	for _, e := range entries {
		if e.IsDir() {
			return filepath.Join(base, e.Name())
		}
	}
	return ""
}
