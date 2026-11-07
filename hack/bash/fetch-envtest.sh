#!/usr/bin/env bash
# fetch-envtest.sh — 准备 envtest 二进制到 bin/k8s/<version>/
#
# 首选源（本机实测最快，约 580KB/s，走 GitHub）：
#   https://github.com/kubernetes-sigs/controller-tools/releases/download/envtest-v<K8S>/envtest-v<K8S>-linux-amd64.tar.gz
#   解压后三个二进制在 controller-tools/envtest/ 下。
#
# 备选源（国内常被限速到 20~80KB/s，80MB 的 kube-apiserver 要一小时以上）：
#   dl.k8s.io 和 github.com/etcd-io/etcd/releases
#
# 用法：
#   ./hack/bash/fetch-envtest.sh [K8S_VERSION]
#   默认 1.34.0（与 go.mod 里的 k8s.io/api v0.37.0 对应的 envtest 发布线一致）
set -euo pipefail

K8S_VER="${1:-1.34.0}"

cd "$(dirname "$0")/../.."
DEST="bin/k8s/v${K8S_VER}"
mkdir -p "${DEST}"

if [ -s "${DEST}/etcd" ] && [ -s "${DEST}/kube-apiserver" ] && [ -s "${DEST}/kubectl" ]; then
  echo "already installed: ${DEST}"
  ls -lh "${DEST}"
  exit 0
fi

TARBALL="envtest-v${K8S_VER}-linux-amd64.tar.gz"
URL_PRIMARY="https://github.com/kubernetes-sigs/controller-tools/releases/download/envtest-v${K8S_VER}/${TARBALL}"
TMP="/tmp/${TARBALL}"

echo "=== 主源: ${URL_PRIMARY}"
if ! curl -fL --retry 2 --connect-timeout 15 --max-time 1200 -o "${TMP}" "${URL_PRIMARY}"; then
  echo "=== 主源失败，退回 dl.k8s.io + etcd releases（会慢很多）" >&2
  fetch() {
    local url="$1" out="$2"
    [ -s "${out}" ] && { echo "  skip $(basename "${out}")"; return 0; }
    echo "  get ${url}"
    curl -fL --retry 3 --connect-timeout 15 --max-time 3600 -o "${out}.part" "${url}"
    mv "${out}.part" "${out}"
  }
  fetch "https://dl.k8s.io/release/v${K8S_VER}/bin/linux/amd64/kube-apiserver" "${DEST}/kube-apiserver"
  fetch "https://dl.k8s.io/release/v${K8S_VER}/bin/linux/amd64/kubectl"        "${DEST}/kubectl"
  ETCD_VER=3.5.17
  fetch "https://github.com/etcd-io/etcd/releases/download/v${ETCD_VER}/etcd-v${ETCD_VER}-linux-amd64.tar.gz" "/tmp/etcd.tgz"
  tar -C /tmp -xzf /tmp/etcd.tgz "etcd-v${ETCD_VER}-linux-amd64/etcd"
  mv "/tmp/etcd-v${ETCD_VER}-linux-amd64/etcd" "${DEST}/etcd"
else
  STAGE="$(mktemp -d)"
  echo "=== 解压"
  tar -xzf "${TMP}" -C "${STAGE}"
  SRC="${STAGE}/controller-tools/envtest"
  [ -d "${SRC}" ] || SRC="${STAGE}/envtest"
  cp "${SRC}/etcd" "${SRC}/kube-apiserver" "${SRC}/kubectl" "${DEST}/"
  rm -rf "${STAGE}" "${TMP}"
fi

chmod +x "${DEST}/etcd" "${DEST}/kube-apiserver" "${DEST}/kubectl"

echo
echo "=== 校验"
ls -lh "${DEST}"
"${DEST}/kube-apiserver" --version
"${DEST}/etcd" --version 2>&1 | head -1
echo
echo "KUBEBUILDER_ASSETS=$(pwd)/${DEST}"
