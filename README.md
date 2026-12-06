# model-canary

一个 Kubernetes Operator，用 ModelCanary 管理大模型推理服务的部署、更新和回滚，直接创建 Pod 和同名 Service。

适合已有 Kubernetes、GPU 显存有限的个人团队。

- 发布过程写进 status，切流和回滚可追溯。
- 通过 Service 切换版本，就绪探测决定能否切流。
- 模板和运行配置都由 CR 声明，控制器只建 Pod 和 Service。

`revision` 只认权重摘要，不认镜像 tag。控制器负责编排和回收，镜像、权重和 PVC 由你准备。

API 版本是 v1alpha1，使用前请先在测试集群验证。

## 支持范围

支持 OpenAI 兼容的 `/v1/chat/completions` 和 `/v1/completions` 文本生成接口。样例使用 vLLM，其他引擎需要满足以下条件：

- 接受 `model`、`max_tokens`、`stream` 等参数，返回生成结果。
- 提供 `/v1/models` 接口，对应模型也要有描述（或通过 `runtime.model` 指定一个模型 id）。
- 提供服务指标接口，且返回字段包含指标值（不强制是 vLLM 指标名）。
- 每个副本申请一个 `nvidia.com/gpu` 整卡单位，不支持 CPU、AMD GPU、多卡副本、Embedding、重排或图像生成接口，共享 GPU 时不保证隔离。

## 安装

### 环境要求

- Kubernetes 集群，kubectl，有创建 CRD、RBAC 和 Webhook 的权限。
- 节点已有 GPU 插件，节点有 `nvidia.com/gpu` 资源。
- 模型权重已就绪，方便挂载 PVC。
- cert-manager，用于 Webhook 证书。
- 或者自己签证书，手动创建 Secret 并写 caBundle 的 admission 配置。
- 集群开放 Webhook Service 的 443 端口，能访问控制器 Pod 的 webhook 端口 9443。

### 节点打标

在 GPU 节点上填总显存字节数。下面以一台 24 GiB 卡为例，替换节点名和容量：

```bash
kubectl label node gpu-node-1 model-canary/gpu-memory-bytes=25769803776 --overwrite
```

多卡节点填写总和，控制器按整卡数计算。没填容量或标签写错的节点不参与容量计算。

### 控制器

在仓库根目录执行：

```bash
kubectl config current-context
make docker-build IMG=model-canary:dev
```

Kind 集群可导入本地镜像：

```bash
kind load docker-image model-canary:dev --name=<测试集群名>
```

其他集群请把镜像推到可见的镜像仓库，并确保下面的 IMG 一致：

```bash
make deploy IMG=model-canary:dev
kubectl -n model-canary-system get deploy model-canary-controller-manager \
  -o jsonpath='{.spec.template.spec.containers[0].image}'
```

`make deploy` 安装控制器、CRD、RBAC 和 Webhook，并替换 `config/manager/manager.yaml` 的镜像配置。等控制器就绪和证书签发后再部署模型。

### 部署模型

单副本示例。先不做性能验收、不开启观察期，只检查生成结果：

```yaml
apiVersion: modelcanary.model-canary.io/v1alpha1
kind: ModelCanary
metadata:
  name: qwen-2-7b
  namespace: default
spec:
  replicas: 1
  revision: "sha256:<替换权重文件的 64 位小写十六进制摘要>"
  modelMemoryBytes: 25769803776
  rollbackReplicas: 0
  servicePort: 8000
  readinessPath: /v1/chat/completions
  performanceProbeEnabled: false
  autoRollback: true
  analysis:
    enabled: false
  template:
    metadata:
      labels:
        app: qwen-2-7b
    spec:
      containers:
        - name: vllm
          image: vllm/vllm-openai:v0.11.0
          args:
            - --model
            - /models/qwen-2.5-7b
            - --served-model-name
            - qwen-2.5-7b
            - --port
            - "8000"
            - --max-model-len
            - "32768"
          ports:
            - name: http
              containerPort: 8000
          resources:
            limits:
              nvidia.com/gpu: 1
            requests:
              nvidia.com/gpu: 1
          volumeMounts:
            - name: model
              mountPath: /models
      volumes:
        - name: model
          persistentVolumeClaim:
            claimName: qwen-2.5-7b-weights
```

注意：

- `modelMemoryBytes` 是每个副本在一张卡上的显存占用，示例是 24 GiB。填得比实际小，Pod 会 OOM；填得比实际大，容量判断会偏保守。创建后不能修改。
- 不要写 `nodeName`、`restartPolicy`、`terminationGracePeriodSeconds`，mutating webhook 会用固定值覆盖。
- 容器自己写了 `preStop` 就保留；没写才注入 `/bin/sh -c "sleep 5"`，scratch 镜像没有 sh 时要自己配。
- 模板里必须有容器声明 `containerPort` 等于 `servicePort`，所有容器的 `nvidia.com/gpu` 之和必须等于 1。

```bash
kubectl apply -f modelcanary.yaml
kubectl get mc
```

完成后看 `status.stableRevision`，阶段应回到 `Idle`，`ServiceReady` 为 `True`。再发一次请求：

```bash
kubectl describe mc qwen-2-7b -n default
kubectl port-forward svc/qwen-2-7b -n default 8000:8000
```

在另一个终端执行：

```bash
curl http://127.0.0.1:8000/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"qwen-2.5-7b","messages":[{"role":"user","content":"hi"}],"max_tokens":32,"stream":false}'
```

## 更新和重建

改 `revision`，或者改模板里的镜像和权重挂载，再 `kubectl apply`。控制器会走一次新发布，旧版本按 `rollbackReplicas` 保留。

扩容只改 `replicas`：不新建 release，按 `stableTemplate` 补建或缩掉 Pod。

**PVC 里的权重不会自动备份**，回滚只回滚编排。

发布失败后先回滚到稳定版本（把 `spec.revision` 改回 `status.stableRevision`），再重试。确认是偶发失败要原地重试时，改 retry 注解：

```bash
kubectl annotate mc qwen-2-7b -n default model-canary/retry=2 --overwrite
```

## 配置

时间单位是秒，`readinessTTFTMillis` 是毫秒。

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `capacityPolicy` | `fail` | 容量不足时保留旧版本服务；`scale-in-first` 先缩旧副本腾地方 |
| `rollbackReplicas` | `1` | 切流后保留的旧副本数，多留一个会占显存，也会影响回滚时的可用性判断 |
| `probeInitialDelaySeconds` | `30` | 容器启动后等多久才开始探测，`0` 表示立即 |
| `loadTimeoutSeconds` | `1200` | 加载期超过这个时间还没就绪，判 Pod 无法就绪 |
| `deployDeadlineSeconds` | `1800` | 首次部署的总时限，至少 `loadTimeoutSeconds + 300` |
| `rolloutTimeoutSeconds` | `3600` | 整次发布的总超时 |
| `performanceProbeEnabled` | `true` | 是否做性能验收（首 token 延迟） |
| `readinessTTFTMillis` | `2000` | 首 token 延迟阈值，超过即判未就绪 |
| `warmupCount` | `20` | 每个 Pod 的预热条数，`0` 表示跳过 |
| `trafficShiftDelaySeconds` | `10` | 切流后的等待时间 |
| `analysis.enabled` | `true` | 是否做指标分析，`false` 时跳过观察期 |
| `analysis.duration` | `300` | 观察期长度，至少 90 秒 |
| `analysis.failureThreshold` | `3` | 连续多少个点不达标才回滚 |
| `autoRollback` | `true` | 分析失败时是否自动回滚 |

## 指标分析

控制器直接抓取 Pod 指标，无需 Prometheus Server。默认取 vLLM 直方图的 P95 分位，阈值 2000 毫秒。

```yaml
analysis:
  enabled: true
  failureThreshold: 3
  endpoint: "8081/metrics"
  metrics:
    - name: vllm:time_to_first_token_seconds
      unit: ms
      threshold: 2000
      quantilePercent: 95
```

`analysis.endpoint` 可以是 `/路径`、`端口`、`端口/路径`，默认用 `servicePort` 加 `/metrics`。

观察期结束时有效采样点不足 3 个，判 `AnalysisInconclusive`：保留现场、不自动回滚，发告警等人工确认。

## 限制

- 显存判定看节点标签，不看 Pod 实际占用，所以写小了会 OOM、写大了会白占容量。
- 只有 vLLM 形状的直方图能被解释，其他引擎要么提供同样的桶，要么把 `quantilePercent` 设 0 用 gauge。
- Service 与 Pod 一对一：节点故障时 EndpointSlice 不能保证所有节点同时到达，切换中可能有中间态。
- 不支持滚动更新的 Webhook：默认给容器注入 `/bin/sh -c "sleep 5"`，无 shell 的镜像要自己配置 preStop 命令。
- 鉴权走 `runtime.authSecretRef`：探测和预热都会带 `Authorization: Bearer`，控制器需要 `secrets get` 权限。

## 排障

```bash
kubectl describe mc qwen-2-7b -n default
kubectl logs -n model-canary-system deploy/model-canary-controller-manager
kubectl get pods -n default -o wide
kubectl get endpointslice -l kubernetes.io/service-name=qwen-2-7b
```

| 现象 | 检查项 |
| --- | --- |
| NodeCapacityUnknown | 节点是否都填了 `model-canary/gpu-memory-bytes` |
| CapacityInsufficient | 看事件里的数字，确认节点是否真的不够 |
| Pod 一直 Pending | 调度、Device Plugin、资源是否够 |
| 探测失败 | Pod 状态、端口、模型 ID 和路径 |
| ServiceConflict | 是否已有同名或类似的 Service |
| PropagationTimeout | EndpointSlice 是否更新、Pod 标签是否正确 |
| PodFailed | 容器是否启动失败 |
| AnalysisInconclusive | 指标端点、指标名和聚合配置 |

删除 CR 会连带删除它的 Pod，删之前确认。卸载控制器用 `make undeploy`，清理 CRD 和 RBAC 用 `make uninstall`。

## 开发与测试

Linux/WSL：

```bash
make manifests generate
make build
make lint
make test
```

`make test` 跑单元测试和 envtest，起的是 apiserver + etcd，没有 kubelet 和 CNI。

macOS：`make setup-envtest` 下载的是 Linux 二进制，需要先设置 `KUBEBUILDER_ASSETS`。

```bash
export KUBEBUILDER_ASSETS=$(setup-envtest use 1.34.x -p path)
go test ./...
```

Windows 用 `hack/ps1` 下的 `gen.ps1`、`test.ps1` 和 `verify.ps1`，转发到 WSL 执行。

`make test-e2e` 使用 kind，启动本地集群并安装 CRD 和 RBAC，测试会修改默认控制器，只在专用测试集群运行，跑完自动清理。
