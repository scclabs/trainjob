# TrainJob

基于 **Kubeflow Trainer v2** 与 **Kueue** 的分布式 GPU 训练任务算子（API Group：`trainjob.scclabs.dev/v1alpha1`），并与独立节点健康隔离与主动诊断组件 [`scclabs/nodehealth`](https://github.com/scclabs/nodehealth)（API Group：`nodehealth.scclabs.dev/v1alpha1`）协同联动。

## 核心能力与 CRD

| CRD | API Group | 作用域 | 说明 |
| --- | --- | --- | --- |
| `TrainTask` | `trainjob.scclabs.dev/v1alpha1` | Namespace | 分布式训练任务：排队、成组调度、自动重启、抢占重排、节点故障隔离与按段计量 |
| `TrainTaskGroup` | `trainjob.scclabs.dev/v1alpha1` | Namespace | 批量实验编排：支持显式 `members` 或 `Grid`/`Random` 超参扫描（上限 256）及并发限流 |
| `BenchmarkSuite` | `trainjob.scclabs.dev/v1alpha1` | Namespace | 多节点扩展基准测试：复用 `spec.template` 按 `workerCounts` 顺序执行并计算扩展效率 |

关键特性：
- **成组排队与三层诊断容错**：支持 Kueue 整任务准入、`maxRestarts` / `maxPreemptions` / `maxNodeFailures` 三类独立预算、默认注入 `TORCH_NCCL_ASYNC_ERROR_HANDLING=1`、最先失败容器灰故障自动提交 `NodeReport` 与故障节点自动排除（`status.excludedNodes`）。
- **计量与生命周期控制**：按段记录 `status.segments[]` 与实时 `LiveMeteredTotals`；支持 `suspend` 及 `stop`/`continue`/`rerun`/`report-worker`/`report-node` 注解（单一状态水位 `status.appliedAction`）。
- **平台目录集成**：支持 `instanceTypeRef`（内存展开 `workspace.scclabs.dev/v1alpha1` `InstanceType`）与 `modelMounts`（只读挂载同命名空间或跨命名空间 `ModelCache`）。
- **可观测性**：内置只读看板（`:8082`，默认 `ingress.enabled=false` 安全不外露）与受 TokenReview/SubjectAccessReview 鉴权保护的 Prometheus 指标端点（`:8443`）。

## 快速开始

使用 Helm 安装 `trainjob`（当前 Chart 版本 `0.3.5`）：

```bash
helm upgrade --install trainjob oci://ghcr.io/scclabs/charts/trainjob \
  --version 0.3.5 \
  --namespace trainjob-system --create-namespace \
  --set ingress.host=trainjob.example.com
```

集群未安装 `cert-manager` 时：

```bash
helm upgrade --install trainjob oci://ghcr.io/scclabs/charts/trainjob \
  --version 0.3.5 \
  --namespace trainjob-system --create-namespace \
  --set webhook.enabled=false --set ingress.enabled=false
```

提交示例任务并观察状态：

```bash
kubectl create namespace trainjob-demo
kubectl apply -f examples/verification/01-basic.yaml
kubectl -n trainjob-demo get traintasks -w
```

## 文档索引

| 文档 | 内容 |
| --- | --- |
| [`docs/architecture.md`](docs/architecture.md) | 架构原理、核心能力实现机制、状态机、原因码、Conditions 与监控指标 |
| [`docs/crd.md`](docs/crd.md) | 3 个核心 CRD 字段参考、数据与模型挂载、环境变量、`instanceTypeRef`、批量实验与示例索引 |
| [`docs/deployment.md`](docs/deployment.md) | 前置条件、Helm 安装与参数、安全边界（含 Metrics Auth RBAC）与 `nodehealth` 组件部署 |
| [`docs/operations.md`](docs/operations.md) | 常用检查命令、生命周期控制（`--overwrite` 注解）与常见故障速查 |
| [`docs/development.md`](docs/development.md) | 代码结构、测试与契约测试、Lint 及发布流程 |
| [`docs/optimization-plan.md`](docs/optimization-plan.md) | 架构演进、精简方案与对标 MLP 的三层诊断容错分阶段落地路线 |

## 许可

Apache-2.0，详见 [LICENSE](LICENSE)。
