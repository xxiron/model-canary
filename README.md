# model-canary

一个 Kubernetes Operator。用一份 `ModelCanary` CR 管理大模型推理服务的部署、换版本和回滚，
直接创建 Pod 和同名 Service，**不引入 Deployment**。

适合已有 Kubernetes、GPU 显存有限的个人或小团队：一次发布占用 `replicas + rollbackReplicas` 份显存，
换版本要几十分钟加载权重，出问题必须能退回上一版。

- **发布过程显式化**：新版本先建出来但不可用，流量从旧版本切过去，观察期结束才转正；
  任一步失败，流量切回旧版本。
- **按 readinessGate 判就绪**：不看容器 `ready`，而是控制器自己发推理请求验证
  「能返回 token」「首 token 延迟达标」，结论写进 `model-canary/ProbePassed` gate。
- **不动模型运行时**：镜像和启动参数全在你的模板里，控制器只负责编排。
- **回滚可重现**：发布时把模板与运行配置快照进 status，回滚用快照，不用当时的 spec。

API 版本是 `v1alpha1`，接口还会变。**先在测试集群验证**，再往生产放。

## 支持范围

支持 OpenAI 兼容的 `/v1/chat/completions` 与 `/v1/completions` 文本推理接口。示例用 vLLM，
其它引擎（SGLang、TGI、自研服务）只要满足下面四条就能用：

- 接受 `model`、`max_tokens`、`temperature`、`stream` 等参数，返回 OpenAI 形状的响应；
- 提供 `GET /v1/models`，返回的 `id` 和实际模型一致；多模型服务请显式写 `runtime.model`，
  否则控制器会报错而不是猜一个；
- 提供指标端点（默认 `servicePort` 上的 `/metrics`），**指标名不强制是 vLLM 的**，
  在 `analysis.metrics` 里写你自己的序列即可；
- 每个副本申请 1 张 `nvidia.com/gpu` 整卡。

不支持：CPU / AMD GPU、一个副本跨多卡、多卡并行、GPU 共享与显存超卖、Embedding / 重排 /
图像生成接口。`replicas` 可以大于 1（每个副本各占一张卡），但同一张卡上放两个副本不在支持范围内。

## 安装

### 环境要求

- Kubernetes 集群（v1.34 的 envtest、v1.36 的 Docker Desktop 集群上验证过），
  `kubectl` 能装 CRD、RBAC 和 Webhook；
- 节点上已有可用的 `nvidia.com/gpu` 设备插件（NVIDIA device plugin 或等价的假插件）；
- Webhook 证书：`config/default` 走 cert-manager；没有 cert-manager 就用自签证书建
  `webhook-server-cert` Secret，并把 CA 写进两个 `WebhookConfiguration` 的 `caBundle`
  （`test/e2e/manifests` 是一份不依赖 cert-manager 的完整示例）；
- Webhook 走 9443，集群内要能通；如果你的集群默认禁用 9443，需要放开。

### 节点打标

容量计算只读节点标签，不读 Pod 的 `resources`。给每个 GPU 节点标上**总显存字节数**：

```bash
# 示例：单卡 24GiB
kubectl label node gpu-node-1 model-canary/gpu-memory-bytes=25769803776 --overwrite
# 多卡节点要写总和，例如 4 张 24GiB 卡
kubectl label node gpu-node-2 model-canary/gpu-memory-bytes=103079215104 --overwrite
```

没打标签的节点不参与容量计算，单节点缺标签时会判 `NodeCapacityUnknown`（补标签即可自愈），
不是 `CapacityInsufficient`。

### 控制器镜像

```bash
make docker-build IMG=model-canary:dev
```

Kind 集群需要在每个节点上都有这个镜像：

```bash
kind load docker-image model-canary:dev --name=<你的集群名>
```

其它集群推到自己的 registry，注意改 `imagePullPolicy` 或确保能拉到。

### 部署控制器

```bash
make deploy IMG=model-canary:dev
```

会安装 CRD、RBAC、Webhook 和控制器（镜像来自 `config/manager/manager.yaml` 的 patch）。
装完确认：

```bash
kubectl -n model-canary-system get pods
kubectl -n model-canary-system logs deploy/model-canary-controller-manager
```

控制器默认是单副本 + leader election：显存是全局资源，两个 worker 并发 reconcile 时会各自
读到同一个剩余值、都判容量够。**不要把 `MaxConcurrentReconciles` 调大。**

## 部署模型

下面的示例只开单副本、不做性能验收、不做指标分析——先把它跑通，再加判据。
存成 `modelcanary.yaml`，把镜像、权重路径、PVC 名和 `revision` 换成你自己的：

```yaml
apiVersion: modelcanary.model-canary.io/v1alpha1
kind: ModelCanary
metadata:
  name: qwen-7b
  namespace: default
spec:
  replicas: 1
  # 权重文件的 sha256，64 位小写十六进制。不接受 tag：tag 会漂，回滚就指不准是哪个版本。
  revision: "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
  # 单个副本在一张卡上的显存占用（字节）。24GiB：
  modelMemoryBytes: 25769803776
  rollbackReplicas: 0
  servicePort: 8000
  readinessPath: /v1/chat/completions
  readinessTTFTMillis: 2000
  performanceProbeEnabled: false
  autoRollback: true
  analysis:
    enabled: false
  template:
    metadata:
      labels:
        app: qwen-7b
    spec:
      containers:
        - name: vllm
          # 换成你验证过的固定版本，示例不锁定具体 tag
          image: vllm/vllm-openai:latest
          args:
            - --model
            - /models/qwen2.5-7b
            - --served-model-name
            - qwen2.5-7b
            - --port
            - "8000"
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
            claimName: qwen2-5-7b-weights
```

```bash
kubectl apply -f modelcanary.yaml
kubectl get mc                     # 短名是 mc
kubectl get mc qwen-7b -w
```

几件必须知道的事：

- `modelMemoryBytes` 是**单个副本**的占用，用于容量判断。**创建后不可修改**（改它等于换容量基准，
  已有 Pod 上的注解不会跟着变）；真要改只能删 CR 重建。
- 模板里必须有容器声明 `containerPort == spec.servicePort`，并且所有容器的
  `nvidia.com/gpu` 之和**恰好等于 1**。申请多了调度不上，少了会和别的副本抢显存，
  所以 webhook 直接拒。
- 不要写 `spec.nodeName`、`restartPolicy`、`terminationGracePeriodSeconds`：mutating webhook
  会用固定值覆盖它们（节点由调度器决定，重启由控制器按位置重建）。
- 容器自己写了 `preStop` 就保留；**没写**才注入 `/bin/sh -c "sleep 5"`（给 EndpointSlice 收敛留时间）。
  基于 scratch 的镜像没有 `sh`，必须自己配一个 `preStop`，否则会被注入一个跑不起来的命令。
- 模板里不能带 `ownerReference`：Pod 的属主关系由控制器写。
- `readinessPath` 只接受 `/v1/chat/completions` 和 `/v1/completions` 两个值。

首次部署走 `Preflight → ScaleOut → Warming → Promoted → Idle`。看到 `Promoted` 表示这次发布成功、
`stableRevision` 已经指向新版本。之后可以验证服务：

```bash
kubectl get mc qwen-7b -o jsonpath='{.status.stableRevision}'
kubectl get endpointslices -l kubernetes.io/service-name=qwen-7b
# 在集群里打一下
kubectl run -it --rm curl --image=curlimages/curl --restart=Never -- \
  -s -X POST http://qwen-7b.default.svc:8000/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"qwen2.5-7b","messages":[{"role":"user","content":"hi"}],"max_tokens":32,"stream":false}'
```

> 用 `kubectl port-forward svc/...` 做验收要小心：port-forward 会把连接**固定到一个 Pod**。
> 观察期采样只认 gate 为 True 的 Pod，如果你只能打到其中一个，另一个永远采不到样本。

## 更新与重建

改 `revision` 和（或）`template`，重新 `kubectl apply`。控制器会：

1. 进 `Preflight` 记快照（模板、运行配置、发布起点）；
2. `ScaleOut` 建新版本副本并逐个探测，全部就绪才继续；
3. `Warming` 给每个新 Pod 发 `warmupCount` 条请求；
4. `TrafficShift` 把 Service 的 selector 切到新 release，等传播后断言 EndpointSlice 数量；
5. `Analysis` 观察期采样（`analysis.enabled=false` 时跳过）；
6. 通过就 `Promoted`——落 `stable*`、缩掉旧副本；不通过就 `RollingBack`。

**PVC 里的权重不会自动备份**，回滚只回滚编排，不回滚数据。

只改 `replicas`（其它字段不变）不触发发布，走的是扩缩容路径：控制器按 `stableTemplate`
补建或缩掉 Pod，不新建 release。

## 配置

时间单位一律是秒，`readinessTTFTMillis` 是毫秒。

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `replicas` | 无默认，必填 | 期望副本数，必须 ≥ 1；每个副本占一张整卡 |
| `revision` | 无默认，必填 | 权重 digest，`sha256:` + 64 位小写十六进制 |
| `modelMemoryBytes` | 无默认，必填 | 单副本显存占用，创建后不可改 |
| `capacityPolicy` | `fail` | 容量不足：`fail` 直接失败；`scale-in-first` 先缩旧版本腾地方（这段时间服务会中断） |
| `conflictPolicy` | `abort` | 发布中 spec 又变了：`abort` 中止本次发布；`reject` 拒绝新 spec |
| `rollbackReplicas` | `1` | 观察期保留的旧副本数，必须 ≤ `replicas` |
| `servicePort` | `8000` | Service 端口，模板里要有同名 `containerPort` |
| `progressDeadlineSeconds` | `600` | 单阶段无进展多久判超时 |
| `rolloutTimeoutSeconds` | `3600` | 整次发布的总超时 |
| `deployDeadlineSeconds` | `1800` | 首次部署时限，必须 ≥ `loadTimeoutSeconds + 300` |
| `pendingTimeoutSeconds` | `60` | Pod Pending 多久后重算容量 |
| `notReadyTimeoutSeconds` | `300` | 未就绪多久后按僵死重建（加载窗口内豁免） |
| `loadTimeoutSeconds` | `1200` | 单次加载最多允许多久不提供服务 |
| `probeInitialDelaySeconds` | `30` | 容器启动后多久开始探测（0 = 立即） |
| `maxRebuildAttempts` | `5` | 同一位置连续重建上限 |
| `readinessPath` | `/v1/chat/completions` | 探测用的推理路由 |
| `readinessTTFTMillis` | `2000` | 首 token 延迟阈值 |
| `performanceProbeEnabled` | 未写视为 `true` | `false` 时只要返回 token 就算就绪，不判 TTFT |
| `trafficShiftDelaySeconds` | `10` | 切流后等 EndpointSlice 传播 |
| `autoRollback` | `true` | 分析失败是否自动回滚 |
| `warmupCount` | `20` | 每个 Pod 预热条数，`0` 表示跳过 |
| `warmupPrompts` | 内置三条通用 prompt | 预热用请求体；想跳过预热请把 `warmupCount` 设 0 |
| `failedTTLSeconds` | `3600` | `Failed` 现场保留多久，`0` 表示不自动清理 |
| `runtime.protocol` | `openai` | 本期只支持 `openai` |
| `runtime.model` | 空 | 留空时从 `/v1/models` 发现；返回多个模型会报错，要求显式指定 |
| `runtime.authSecretRef` | 空 | 同 namespace 的 Secret 名，key 是 `token`；探测与预热会带 `Authorization: Bearer` |
| `analysis.enabled` | 未写视为 `true` | `false` 时整段跳过，连 `/metrics` 都不抓 |
| `analysis.duration` | `300` | 观察期长度，下限 90 |
| `analysis.failureThreshold` | `3` | 连续几个采样点不达标就回滚 |
| `analysis.metrics` | vLLM TTFT P95 2000ms | 判据列表，见下 |
| `analysis.endpoint` | 空 | 指标端点覆盖，见下 |

## 指标分析

控制器**直接抓 Pod 的 `/metrics`**，不需要 Prometheus Server。默认判据是
`vllm:time_to_first_token_seconds` 的 P95，阈值 2000ms：

```yaml
analysis:
  enabled: true
  duration: 300
  failureThreshold: 3
  metrics:
    - name: vllm:time_to_first_token_seconds
      unit: ms
      threshold: 2000
      quantilePercent: 95
```

`analysis.endpoint` 在服务把指标开在别的端口/路径时用，三种写法：

```yaml
analysis:
  endpoint: "/custom-metrics"   # 沿用 servicePort，换路径
  # endpoint: "8081"            # 换端口，路径仍是 /metrics
  # endpoint: "8081/metrics"    # 端口和路径都换
```

几个容易踩的点：

- `quantilePercent: 0` 表示当 gauge 直接读；1–100 按 histogram bucket 算分位。histogram 的桶边界
  单位是**秒**（vLLM 的约定），`unit: ms` 会在比较前换算。
- 观察期按**时间**到期，不按点数凑满。到期时有效采样点不足 3 个，判 `AnalysisInconclusive`：
  **放行 + 告警**，不因为「没测到」就回滚。留 `status.analysisState.lastVerdict=inconclusive`
  和一条 `AnalysisInconclusive` 事件，人工确认有问题请手动回滚。
- 采集失败的点不计入有效点；连续 `failureThreshold` 个点判不达标才回滚，单点抖动不会触发。

## 限制

- **显存判定看节点标签，不看实际占用**。Pod 实际用了多少显存控制器不知道，
  所以 `modelMemoryBytes` 写小了会 OOM，写大了会白占容量。GPU 卡数由调度器分配，
  控制器只按声明校验——卡不够时 Pod 会 Pending，控制器会判「容量够但调度不上」并给出
  `PendingTooLong`，不会自动缩别人的副本。
- **只有 vLLM 形状的 histogram 会被解释**。其它引擎要么提供同样形状的桶，要么把
  `quantilePercent` 设 0 用 gauge。
- **节点故障时 EndpointSlice 不保证同时到达所有节点**，切换过程中可能有短窗口打到旧版本
  或不存在的 Pod。
- **Webhook 挂掉会挡住新建和更新**（`failurePolicy: Fail`），删 CR 也会卡在 `Terminating`。
  部署时配 PDB、监控 webhook 可用性。

## 服务要求鉴权

推理服务开了 API key（比如 vLLM 的 `--api-key`）时，探测和预热都要带同一个 token，
否则 Pod 永远过不了 `ProbePassed`、发布必然回滚。配一个 Secret 和 `runtime.authSecretRef` 即可：

```bash
kubectl -n default create secret generic qwen-token --from-literal=token='你的 API key'
```

```yaml
spec:
  runtime:
    protocol: openai
    authSecretRef: qwen-token   # 同 namespace 的 Secret 名，key 必须是 token
```

几条要点：

- **Token 从 Secret 的 `token` 键读**，值原样放进 `Authorization: Bearer <值>`。
- **提示：控制器需要 `secrets get` 权限**（`config/rbac` 里已包含）。
  它只读 `authSecretRef` 指到的那个名字，且走直读 apiserver，
  **不会**为 Secret 建 informer——给 `get` 就够，不需要 `list/watch`，也就不会把全集群
  Secret 拉进内存。
- Token 有 60 秒缓存：改完 Secret 最多等一分钟生效，不用重启控制器。
- **回滚会校验凭据**：发布时把 token 的 sha256 记进 `status.stableRuntime.authSecretHash`，
  回滚前比对。Secret 在发布期间被改过或删了，回滚会明确失败并置 `Failed`，
  而不是拿一套新凭据静默回滚。
- 读不到 Secret 时是**配置错误**，不会记进某个 Pod 的探测失败计数（否则会触发一波无意义的重建）。
  事件里会写清是哪个 Secret 读不到。

## 排障

```bash
kubectl describe mc <name>
kubectl get pods -o wide
kubectl get endpointslices -l kubernetes.io/service-name=<name>
kubectl logs -n model-canary-system deploy/model-canary-controller-manager
```

| 现象 | 先查 |
| --- | --- |
| `NodeCapacityUnknown` | 节点是否打了 `model-canary/gpu-memory-bytes`，值是否是合法字节数 |
| `CapacityInsufficient` | 事件里写了差多少字节；确认 `modelMemoryBytes` 是否写大、是否还有旧副本占着 |
| Pod 一直 `Pending` | `kubectl describe pod` 的调度事件；`nvidia.com/gpu` 是否还有余量；device plugin 是否在跑 |
| 探针一直失败 | Pod 是否 Running、`servicePort` 和 `containerPort` 是否一致、`/v1/models` 返回的 id 是否和实际一致、网络策略 |
| 探测报 `返回 HTTP 401` | 服务开了 API key 但没配 `runtime.authSecretRef`，或 Secret 里的 `token` 不是服务认的那个 |
| `ServiceConflict` | 同 namespace 是否已有一个同名但控制器不拥有的 Service |
| `PropagationTimeout` | EndpointSlice 的 endpoint 数、Pod 上的 `model-canary/release` 标签 |
| `AnalysisInconclusive` | 指标端点、`analysis.metrics` 里的指标名、`analysis.endpoint` 是否指错端口 |
| 改完 spec 不生效 | 是否命中 `lastFailedFingerprint`（`kubectl annotate mc <name> model-canary/retry=<任意新值>` 强制重试） |

删 CR 会连同它的 Pod 一起删（ownerReference 级联）。先确认再删：

```bash
kubectl delete mc <name>
make undeploy   # 卸载控制器
make uninstall  # 清理 CRD 与 RBAC
```

## 开发与测试

Linux / WSL：

```bash
make manifests generate   # 重新生成 CRD、RBAC、webhook 配置和 deepcopy
make build
make lint
make test                 # 单测 + envtest，会自动准备 envtest 二进制
```

`make test` 会起一套真实的 apiserver + etcd（无 kubelet、无 CNI），所以 `Prober` 和 `Analyzer`
在测试里换成 stub。**它测不了**：Pod 拿不到 IP、readinessGate 没有 kubelet 去写。

`make test-e2e` 需要 Kind，会自己建一个临时集群装 CRD/RBAC，跑完删掉；只在专用环境里跑。

Windows 上没有 make（kubebuilder 的 Makefile 依赖 bash `SHELL` 和 `ln -sf`），用 `hack/ps1`：

```powershell
pwsh -File .\hack\ps1\gen.ps1      # manifests + generate
pwsh -File .\hack\ps1\test.ps1     # 测试（自动转发到 WSL）
pwsh -File .\hack\ps1\verify.ps1   # 提交前跑这一条：gen -> build -> vet -> CRD 体积 -> test
```

三个改代码时别改回去的坑：

1. **`spec.template` 必须是 `runtime.RawExtension`**。换成 `corev1.PodTemplateSpec` 会让
   controller-gen 把整个 PodSpec schema 展开进 CRD，从 24KB 变成 1.88MB。字段清洗在
   mutating webhook 里做，CRD 只做透传。
2. **`AddToScheme` 里要注册具体类型**（`ModelCanary` / `ModelCanaryList`），否则运行时报
   `no kind is registered`。
3. **测试里找仓库根要用 `runtime.Caller`**，不能用相对路径：Go 测试的工作目录是包目录，
   相对路径在不同调用方式下会指到别处。

设计文档在仓库外的 `docs/`（`model-canary-详细设计.md`、`model-canary-项目设计.md` 的 D01–D75）；
实跑记录见 `docs/实跑记录-本地集群.md`。
