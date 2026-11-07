#!/usr/bin/env bash
# fetch-envtest.sh — 手动准备 envtest 二进制到 bin/k8s/<version>/
#
# 为什么不用 setup-envtest：它走 controller-tools 的 release tarball（国内常被限速，
# 实测下载 10 分钟无进展）。dl.k8s.io 在这台机器上可达，所以直接下三个二进制：
#   kube-apiserver, kubectl  <- dl.k8s.io
#   etcd                     <- github.com/etcd-io/etcd/releases
#
# 用法：
#   ./hack/bash/fetch-envtest.sh [K8S_VERSION] [ETCD_VERSION]
#   默认 1.34.0 / 3.5.17
set -euo pipefail

K8S_VER="${1:-1.34.0}"
ETCD_VER="${2:-3.5.17}"

cd "$(dirname "$0")/../.."
DEST="bin/k8s/v${K8S_VER}"
mkdir -p "${DEST}"

fetch() {
  local url="$1" out="$2"
  if [ -s "${out}" ]; then
    echo "  skip (exists): $(basename "${out}")"
    return 0
  fi
  echo "  get ${url}"
  if ! curl -fL --retry 3 --retry-delay 2 --connect-timeout 15 --max-time 600 -o "${out}.part" "${url}"; then
    echo "  [FAIL] ${url}" >&2
    rm -f "${out}.part"
    return 1
  fi
  mv "${out}.part" "${out}"
  echo "  ok  $(basename "${out}")  $(du -h "${out}" | cut -f1)"
}

echo "=== kube-apiserver / kubectl (dl.k8s.io ${K8S_VER}) ==="
fetch "https://dl.k8s.io/release/v${K8S_VER}/bin/linux/amd64/kube-apiserver" "${DEST}/kube-apiserver"
fetch "https://dl.k8s.io/release/v${K8S_VER}/bin/linux/amd64/kubectl"        "${DEST}/kubectl"

echo "=== etcd (github ${ETCD_VER}) ==="
ETCD_TAR="etcd-v${ETCD_VER}-linux-amd64.tar.gz"
if [ ! -s "${DEST}/etcd" ]; then
  fetch "https://github.com/etcd-io/etcd/releases/download/v${ETCD_VER}/${ETCD_TAR}" "/tmp/${ETCD_TAR}"
  tar -C /tmp -xzf "/tmp/${ETCD_TAR}" "etcd-v${ETCD_VER}-linux-amd64/etcd"
  mv "/tmp/etcd-v${ETCD_VER}-linux-amd64/etcd" "${DEST}/etcd"
  rm -rf "/tmp/${ETCD_TAR}" "/tmp/etcd-v${ETCD_VER}-linux-amd64"
  echo "  ok  etcd"
else
  echo "  skip (exists): etcd"
fi

chmod +x "${DEST}/kube-apiserver" "${DEST}/kubectl" "${DEST}/etcd"

echo
echo "=== 校验 ==="
ls -lh "${DEST}"
"${DEST}/kube-apiserver" --version
"${DEST}/etcd" --version 2>&1 | head -1
"${DEST}/kubectl" version --client 2>&1 | head -1
echo
echo "KUBEBUILDER_ASSETS=$(pwd)/${DEST}"
