# trainjob — 开发与 Agent 指南

`trainjob` 是基于 Kubeflow Trainer v2 与 Kueue 的分布式 GPU 训练任务算子（API Group：`trainjob.scclabs.dev/v1alpha1`，提供 `TrainTask`、`TrainTaskGroup` 与 `BenchmarkSuite`），支持成组调度、异常自动重启与节点隔离、抢占重排、按段计量及只读运维看板。

## 项目结构

```
cmd/main.go                    Manager 入口（注册控制器、只读 UI 看板与准入 Webhook）
api/v1alpha1/*_types.go        TrainTask、TrainTaskGroup、BenchmarkSuite CRD Schema（+kubebuilder 标记）
api/v1alpha1/zz_generated.*    自动生成文件（严禁手动编辑）
internal/controller/*          控制器调谐逻辑（训练轮次管理、Kueue 队列状态同步、Benchmark 压测与超参扫描）
internal/webhook/*             准入校验（不可变字段等）Webhook
config/crd/bases/*             生成的 CRD 清单（严禁手动编辑）
config/rbac/role.yaml          生成的 RBAC 清单（严禁手动编辑）
charts/trainjob/               Helm Chart（含 crd、deployment、ingress、webhook 与 cert-manager 集成）
```

## 核心开发规则

- **严禁直接修改自动生成文件**：`config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`**/zz_generated.*.go`。修改 `*_types.go` 或标记后执行 `make manifests generate`（自动同步更新 `charts/trainjob/templates/crd.yaml`）。
- **Webhook 启用方式**：`config/default/kustomization.yaml` 中 webhook 相关段落默认被注释，`make deploy` 部署的管理器不接线 admission webhook；webhook 实际由 Helm Chart 渲染（`charts/trainjob/templates/webhook.yaml`，需 cert-manager 签发证书），可用 `webhook.enabled=false` 关闭；集群装不上 cert-manager（`webhook.certManager.enabled=false`）时证书无法签发，同样应关闭 webhook。
- **Kueue `suspend` 语义**：当集群存在 Kueue 准入 Webhook 将初始 `TrainJob.spec.suspend` 置为 `true` 时，`TrainTask` 必须保持并转换至 `PhaseQueued`，严禁误判为 `ReasonPreempted`。
- **遵循 Kubernetes 日志规范**：日志首字母大写、结尾不加句号、明确指明对象类型、键值对成对平衡。
- **`instanceTypeRef` 只读集群级 flavor**：`TrainTask` 通过 `spec.instanceTypeRef` 读取 `workspace.scclabs.dev/v1alpha1` 的 cluster-scoped `InstanceType`（字段与上游 CRD 对齐：`cpu`/`memory`/`gpu`/`gpuModel`/`ephemeralStorage`/`rdma`/`nodeSelector`/`tolerations`，其中 `gpu=0` 纯 CPU 规格显式覆盖默认 1 卡），仅在内存副本中展开并把生效规格写入 `status.instanceType`/`status.resources`/`status.gpuType`，绝不改写用户 spec；RDMA 需显式通过 `workspace.scclabs.dev/rdma=true`（或 `spec.rdma=true`）开启；引用失效或解析失败时以 `InstanceTypeReady=False/InstanceTypeUnavailable` 挂起且不创建 `TrainingRuntime`。已删除仅打标的 `spec.instanceType`。它与其它 worker 规格字段一样必须列入 webhook 的 `runID` 冻结清单，新增调度字段时同步 `internal/render/instancetype.go` 并用 `make sync-workspace-crd` 保持契约测试 CRD 最新。
- **队列优先级（标签优先）**：`render.QueueName` 优先读取 `metadata.labels["kueue.x-k8s.io/queue-name"]`（与 devbox 及 workspace 准入策略一致），其次回退到已废弃的 `spec.queueName`，最后回退 `--default-queue-name`；`spec.queueName: "none"` 仍显式跳过队列。
- **`modelMounts` 解析为只读共享挂载**：`spec.modelMounts[]` 读取 `modelhub.scclabs.dev/v1alpha1` 的 `ModelCache`，取 `status.mountSpec.claimName`/`subPath`（缺失时回退 `spec.sharedFilesystem.pvcName`）追加为内存中的只读 `sharedStorage`，`status.modelMounts` 回写坐标；缓存未就绪时以 `ModelMountsReady=False` 挂起、不启动轮次，挂载路径冲突必须显式拒绝。同样列入 `runID` 冻结清单，实现见 `internal/controller/modelmounts.go`。

## 常用校验命令

```bash
make manifests generate fmt vet  # 重新生成 CRD/RBAC 与 DeepCopy 并检查代码
make lint                        # 运行 golangci-lint
make test                        # 基于 fake client 运行单元测试（无需 envtest 二进制）
make helm-lint                   # 校验并渲染 charts/trainjob
make test-contract               # envtest 契约测试（真实 apiserver，首次会下载 envtest 二进制）
```

`make test-contract` 仅校验「CRD schema/默认值」与「渲染出的 Trainer `TrainingRuntime`/`TrainJob` 能通过真实 Trainer CRD」这两类 fake client 覆盖不到的契约；不启动控制器，因此不验证调谐行为，也不含 Kueue。测试位于 `test/contract`，用 `contract` 构建标签隔离，不影响 `make test`。

本机 Go 版本高于 `go.mod` 声明的版本（1.27.0）时，`make lint` 可能因 export data 版本不匹配而报 typecheck 错误（`export data version N is greater than maximum supported version M`），这不是代码问题。此时用 `go.mod` 声明的工具链运行即可（`bin/golangci-lint` 由 `make lint` 或 `make golangci-lint` 首次执行时构建）：

```bash
GOTOOLCHAIN=go1.27.0 bin/golangci-lint run
```

## 发布工作流

推送 `v<major>.<minor>.<patch>` 标签将触发 `.github/workflows/release.yml` 构建并推送多架构容器镜像 `ghcr.io/scclabs/trainjob:<version>` 与 OCI Helm Chart `oci://ghcr.io/scclabs/charts/trainjob:<version>`。

发版后需同步更新 `charts/trainjob/Chart.yaml` 的 `version` 与 `appVersion` 至该标签版本，避免仓库内 chart（`helm template`/`helm install ./charts/trainjob`）仍指向旧镜像 tag 与旧版本号。
