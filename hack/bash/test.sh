#!/usr/bin/env bash
# test.sh — 在 Linux / WSL 里跑测试。
#
# 为什么需要它：envtest 依赖 controller-runtime 的 pkg/internal/testing/process，
# 而这个包在 Windows 构建下编译不过（signalProcess 重复声明，上游问题）。
# 所以测试统一在 WSL 或 Linux CI 里跑，Windows 上由 hack/ps1/test.ps1 转发过去。
#
# 用法：
#   ./hack/bash/test.sh                  # 全部包，含 envtest
#   ./hack/bash/test.sh --skip-envtest   # 只跑纯函数单测
#
# 环境：需要 go 在 PATH（WSL 里通常是 /usr/local/go/bin），setup-envtest 在 PATH 或 ~/go/bin。
set -euo pipefail

export PATH="/usr/local/go/bin:${HOME}/go/bin:${PATH}"
export GOTOOLCHAIN="${GOTOOLCHAIN:-local}"

SKIP_ENVTEST=0
for arg in "$@"; do
  case "$arg" in
    --skip-envtest) SKIP_ENVTEST=1 ;;
    *) echo "unknown arg: $arg" >&2; exit 2 ;;
  esac
done

cd "$(dirname "$0")/../.."

if [ "${SKIP_ENVTEST}" = "1" ]; then
  echo "=== go test (no envtest) ==="
  PKGS=$(go list ./... | grep -v '/test/e2e' | grep -v 'internal/controller' | grep -v 'internal/webhook')
  exec go test ${PKGS} -count=1
fi

SETUP_ENVTEST="${SETUP_ENVTEST:-$(command -v setup-envtest || echo "${HOME}/go/bin/setup-envtest")}"
if [ ! -x "${SETUP_ENVTEST}" ]; then
  echo "[FAIL] setup-envtest not found. install:" >&2
  echo "  go install sigs.k8s.io/controller-runtime/tools/setup-envtest@release-0.23" >&2
  exit 1
fi

ASSETS="$("${SETUP_ENVTEST}" use 1.34.x --bin-dir ./bin/k8s -p path | head -1)"
if [ -z "${ASSETS}" ]; then
  echo "[FAIL] setup-envtest returned no path" >&2
  exit 1
fi
export KUBEBUILDER_ASSETS="${ASSETS}"
echo "=== KUBEBUILDER_ASSETS=${KUBEBUILDER_ASSETS} ==="

PKGS=$(go list ./... | grep -v '/test/e2e')
# shellcheck disable=SC2086
exec go test ${PKGS} -count=1
