# test/e2e：真集群实跑用的资产

这里的东西**不是** operator 的一部分，只用于在没有真 GPU 的开发机上把整条链路跑起来。
完整记录见 `docs/实跑记录-本地集群.md`。

| 路径 | 作用 |
| --- | --- |
| `fakemodel/` | OpenAI 兼容 + `vllm:time_to_first_token_seconds` 直方图的假模型服务，可控加载时长与 TTFT |
| `fakegpu/` | 只做注册的 kubelet Device Plugin，向节点广播 4 个 `nvidia.com/gpu` |
| `manifests/kustomization.yaml` | 部署 overlay：CRD + RBAC + manager + webhook，不依赖 cert-manager |
| `manifests/modelrollout.yaml` | 一个把时序参数压缩到几分钟的 ModelRollout |
| `manifests/fakegpu.yaml` | 假 GPU 插件的 DaemonSet |
| `Dockerfile.manager` | manager 的 `FROM scratch` 镜像（不走 gcr.io 的 distroless） |
| `bin/`、`certs/` | 构建产物与自签证书，已 gitignore |

## 为什么两个替身都必要

- **假模型**：真 vLLM 要十几 GB 镜像加一块能用的卡。operator 只依赖四个接口
  （`/v1/models`、两个推理路径、`/metrics`），做成可控的反而能把「加载中」「指标超标」
  这些场景稳定复现出来。
- **假 GPU**：容量计算把 `nvidia.com/gpu` 当卡位，节点不广播这个扩展资源副本就建不出来。
  插件按 kubelet 的 Device Plugin 协议注册，只记账不分配真实设备。

被替身掉的只有「模型服务」和「GPU 设备」；apiserver、调度器、kubelet、EndpointSlice、
Service selector 切换、admission webhook、readinessGates 全是真的。

## 注意

- 模板里显式写了 `preStop: ["/fakemodel", "prestop"]`。webhook 只在容器没写 preStop 时注入
  `/bin/sh -c "sleep 5"`，而这两个镜像基于 scratch，没有 sh。
- 假 GPU DaemonSet 需要 `privileged` 和 `/var/lib/kubelet/device-plugins` 的 hostPath。
  只在开发集群上用。
