# model-rollout

Kubernetes operator：用一份 `ModelRollout` CR 管理 vLLM 实例的发布、切流、观察期分析和回滚。

- 设计依据：`docs/model-rollout-详细设计.md`（`D:\ai-infra\model-rollout\docs\`）
- 决策依据：`model-rollout-项目设计.md` 的 D01 到 D75

## 当前状态

**骨架阶段**。目录、包结构、CRD、webhook、RBAC、生成链、测试入口都已到位；
业务逻辑留了签名和 `TODO(coding)` 标记，方法体返回 `ErrNotImplemented`。

```
grep -r "ErrNotImplemented" internal/    # 写代码时要一个个替换掉，最后应为空
```

## 目录

| 目录 | 内容 | 对应详细设计 |
| --- | --- | --- |
| `api/v1alpha1` | CRD 类型、常量、DeepCopy | 2.1、2.2、12.2、12.4 |
| `internal/controller` | Reconciler、StateMachine、超时、指纹、StatusStore、EventRecorder | 4.1、3.2、3.3、12.3 |
| `internal/capacity` | CapacityPlanner（纯函数） | 5.1 |
| `internal/pod` | PodManager、命名与哈希、缩容排序 | 2.4、6.2 |
| `internal/traffic` | Service 与 selector、EndpointSlice 断言 | 4.3 |
| `internal/probe` | ReadinessProbe（接口，测试里换 stub）、就绪判定编排 | 5.2 |
| `internal/analyze` | Analyzer（接口，histogram 聚合） | 5.3 |
| `internal/protocol` | 服务协议适配层：OpenAI 兼容协议与 /metrics 抓取 | 3.1、3.2 |
| `internal/clock` | 时间注入（Real / Fake） | 第 10 节 |
| `internal/webhook/v1alpha1` | mutating 清洗、validating 校验 | 8.3 |

## 开发命令

Windows 上没有 make（kubebuilder 的 Makefile 依赖 bash `SHELL` 和 `ln -sf`），用 `hack/ps1`：

```powershell
pwsh -File .\hack\ps1\gen.ps1            # manifests + generate（CRD、RBAC、webhook、deepcopy）
pwsh -File .\hack\ps1\test.ps1           # 测试（自动转发到 WSL）
pwsh -File .\hack\ps1\test.ps1 -SkipEnvtest  # 只跑纯函数单测
pwsh -File .\hack\ps1\verify.ps1         # 提交前跑这一条：gen -> build -> vet -> CRD 体积 -> test
```

Linux / WSL 里可以直接用 make：

```bash
make manifests generate
make test        # 会先跑 hack/bash/fetch-envtest.sh 准备 envtest 二进制
```

## 三个环境坑（都已绕开，改代码时别改回去）

### 1. envtest 只能在 Linux 上跑

controller-runtime v0.25.0 的 `pkg/internal/testing/process/signal_windows.go` 和 `signal_unix.go`
里的包级变量 `signalProcess` 在 Windows 构建下重复声明，`go vet ./...` 在 Windows 直接失败：

```
signalProcess redeclared in this block
```

这是上游问题，不是本工程的。所以：
- Windows 上只 `go build` 和不含 envtest 的 `go vet`；
- 测试通过 `hack/ps1/test.ps1` 转发到 WSL 里的 `hack/bash/test.sh`。

### 2. kubebuilder CLI 在 Windows 不能 `init`

`kubebuilder init` 报 `host not supported: windows`（v4.16.0 实测）。
脚手架是这么搭的（WSL 里跑，不需要 kubebuilder 二进制）：

```bash
export PATH=/usr/local/go/bin:$PATH
export GOPROXY=https://goproxy.cn,direct
go run sigs.k8s.io/kubebuilder/v4@v4.16.0 init \
  --domain model-rollout.io --repo github.com/xxiron/model-rollout \
  --project-name model-rollout --license apache2
go run sigs.k8s.io/kubebuilder/v4@v4.16.0 create api --group modelrollout --version v1alpha1 --kind ModelRollout --resource
go run sigs.k8s.io/kubebuilder/v4@v4.16.0 create webhook --group modelrollout --version v1alpha1 --kind ModelRollout --defaulting --programmatic-validation
```

### 3. controller-gen 的两个 Windows 坑

- `paths=./...` 在 Windows 上会报 "no Go files"（把 `../..` 当成单个目录），必须用 `go list` 展开成具体包，`hack/ps1/gen.ps1` 已经处理；
- `spec.template` 和 status 的两个模板快照用 `runtime.RawExtension` 而不是 `corev1.PodTemplateSpec`。
  后者会让 controller-gen 把整个 PodSpec schema 展开进 CRD，生成 **1.88MB**；
  换成 RawExtension 后是 **24KB**。CRD 只做透传，字段清洗在 mutating webhook 里。

## envtest 二进制

**已经装好了**，在 `bin/k8s/v1.34.0/`（`etcd`、`kube-apiserver`、`kubectl`，共 165MB，已在 `.gitignore` 里）。

来源：`https://github.com/kubernetes-sigs/controller-tools/releases/download/envtest-v1.34.0/envtest-v1.34.0-linux-amd64.tar.gz`
（49.5MB，本机实测 580KB/s 可达，比 `setup-envtest` 走的源快两个数量级）。
重新获取时跑 `bash hack/bash/fetch-envtest.sh`，或手动下载解压，把 `controller-tools/envtest/` 下的三个文件
放到 `bin/k8s/v1.34.0/`，然后 `chmod +x`。

`hack/bash/test.sh` 会按 `KUBEBUILDER_ASSETS` → `bin/k8s/*/` → `setup-envtest` 的顺序自动找。

### envtest 跑起来之后才能测的东西

`internal/controller` 和 `internal/webhook/v1alpha1` 的套件会起一套真实的 apiserver + etcd（约 6 秒）：

- CRD schema 校验和默认值：默认值写错，CR 创建就会失败；
- `Reconcile` 的真实 API 副作用：建 Pod 的名字/标签、patch status 子资源；
- webhook 拒绝链：非法 CR 创建被拒；
- finalizer 删除流程。

**它测不了**：Pod 拿不到 IP（没有 kubelet/CNI）、readinessGate 没有 kubelet 去写。
所以 `probe.Prober`、`analyze.Analyzer` 必须是接口，测试里换 stub——这是详细设计第 10 节的硬要求。

### 两个踩过的坑（已修，别再改回去）

1. **`AddToScheme` 必须注册具体类型**。`api/v1alpha1/groupversion_info.go` 的 `SchemeBuilder` 里除了
   `metav1.AddToGroupVersion` 还要有 `scheme.AddKnownTypes(SchemeGroupVersion, &ModelRollout{}, &ModelRolloutList{})`，
   否则运行时报 `no kind is registered for the type v1alpha1.ModelRollout in scheme`。
   不要试图用 `init()` + `SchemeBuilder.Register(&ModelRollout{}, ...)`——v4.16 的 `SchemeBuilder.Register`
   期望的是 `func(*runtime.Scheme) error`，传对象会编译失败。
2. **测试里找路径要用 `runtime.Caller` 推仓库根**，不要用相对路径 `../../bin/k8s`：
   Go 测试的工作目录是包目录，相对路径曾被解析到另一个仓库（`C:\Users\admin\Documents\ai-infra\bin\...`），
   表现为 `fork/exec .../etcd: no such file or directory`。见 `internal/controller/testenv.go` 的 `repoRoot()`。
