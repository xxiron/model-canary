# fakegpu 的 e2e 镜像。它只连 kubelet 的 unix socket，不需要任何设备，
# 静态二进制放 scratch 即可（DaemonSet 不经过我们的 webhook，不会被注入 preStop）。
FROM scratch
COPY bin/fakegpu /fakegpu
ENTRYPOINT ["/fakegpu"]
