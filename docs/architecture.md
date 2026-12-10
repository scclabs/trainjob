# 架构与状态机

## 整体架构

```text
TrainTask (trainjob.scclabs.dev/v1alpha1)
   │  预算 / 计量 / 生命周期 / 节点隔离；TrainJob 打队列标签并以 suspend 创建
   ▼
TrainingRuntime + TrainJob  (trainer.kubeflow.org/v1alpha1)
   │  Kueue：配额足够时整任务准入并 unsuspend；不装则直接调度
   │  Kubeflow Trainer 控制器
   ▼
JobSet → Job → Pod(node × N)
```

Operator 为每一轮运行渲染独立的 `TrainingRuntime`（不复用外部预设 runtime），使 `hostNetwork`、`rdma/hca`、`/dev/shm`、存储挂载、环境变量、亲和性与容忍完全可控。JobSet 的 `failurePolicy.maxRestarts` 固定为 `0`——重启与重排账本由 Operator 统一管理。

## 核心能力与实现机制

| 能力 | 实现机制 |
| --- | --- |
| 排队与整任务成组调度 | `TrainJob` 打 `kueue.x-k8s.io/queue-name` 标签并以 `spec.suspend: true` 创建，由 Kueue 在 LocalQueue 配额充足时整任务放行 |
| 队列选择 | 读取 `metadata.labels["kueue.x-k8s.io/queue-name"]`，未设时回退 `--default-queue-name`；`none` 显式跳过 Kueue |
| 排队超时（默认 24h） | `spec.faultTolerance.queueTimeoutSeconds` → `Interrupted/QueueTimeout`，清理仍挂起的 `TrainJob` |
| 自动重启（默认 10 次，0–100） | `restartCount` / `maxRestarts`，每轮新建 `TrainingRuntime` + `TrainJob`，`RUN_ID` 不变 |
| 抢占重排（默认 40 次） | `preemptionCount` / `maxPreemptions`：Kueue 重新挂起、Pod 被驱逐或当前轮被删除计为抢占，不消耗重启预算 |
| 节点故障隔离与灰故障上报 | `status.excludedNodes`（≤8 台 FIFO）→ 下一轮 `nodeAffinity` 排除；`nodeFailureCount` / `maxNodeFailures`（默认 20 次）独立计数；事件驱动监听 `Node` 失健边沿；最先失败容器命中 NCCL 超时/ECC/Xid/RDMA 特征时自动排除节点并提交 `Suspected` `NodeReport` |
| 失败输出摘要与看门狗 | 默认注入可覆盖的 `TORCH_NCCL_ASYNC_ERROR_HANDLING=1`；worker 开启 `FallbackToLogsOnError`，最先失败容器退出输出（≤2KB）写入 `status.lastFailureSummary` |
| 启动失败判定 | 镜像拉取/配置错误 + 准入后 15 分钟启动超时（排队时长不计入），计入重启预算 |
| 按段落计量与最长运行时长 | `status.segments[]` 记录每段时长与 GPU 数，实时计算开放段并在关段时汇总 `meteredSeconds` / `meteredGPUSeconds`；精准在 `maxRuntimeSeconds`（默认 168h）到期触发终止为 `Failed/MaxRuntimeExceeded` |
| 停止 / 继续 / 重跑 / 人工摘除 | `spec.suspend` 或注解 `trainjob.scclabs.dev/action=stop\|continue\|rerun=<id>`；人工摘除 `report-worker=<idx>:<id>` / `report-node=<node>:<id>` 需 `0.4.1`+（单一水位 `status.appliedAction`） |
| `/dev/shm` 与自动 RoCE RDMA | `/dev/shm` 默认按内存上限 50% 挂载；`workers > 1` 且每 worker ≥8 卡时自动启用 `hostNetwork` + `rdma/hca`（可由 `spec.rdma` 覆盖） |
| 机型目录复用（`instanceTypeRef`） | 引用 `workspace.scclabs.dev/v1alpha1` 的集群级 `InstanceType`，在内存中展开规格与调度约束，`status.instanceType` 回写生效机型 |
| 模型缓存直挂（`modelMounts`） | 引用 `modelhub.scclabs.dev/v1alpha1` 的 `ModelCache`，解析 `status.mountSpec`（回退 `spec.sharedFilesystem.pvcName`）为只读 worker 挂载；默认仅限同命名空间，可通过 `--allowed-model-namespaces` 放行指定跨命名空间挂载 |
| 批量实验（`TrainTaskGroup`） | 支持显式 `members` 或 `Grid` / `Random` 超参 `sweep`（上限 256 组）、`maxParallelism` 并发限流与 `suspend` |
| 扩展基准测试（`BenchmarkSuite`） | 复用 `spec.template`（`TrainTaskSpec`）按 `workerCounts` 顺序创建 `TrainTask`，解析 `nccl-tests` / JSON 指标并计算扩展效率 |
| 只读看板与指标 | 内嵌看板 `/`、`/api/tasks`、`/healthz`，以及 Prometheus 指标（`trainjob_tasks`、`trainjob_active_gpus` 等） |

## 状态机与阶段流转

```text
Queued → Starting → Running → Succeeded
   ↑         │          │  ├→ Recovering → (下一轮) Starting
   └─────────┴──────────┴──→ Failed / Stopped / Interrupted
```

- `Starting` 子步骤（`status.startingStep`）：`AllocatingResources` → `MountingStorage` → `PullingImage` → `StartingContainers`。
- `Recovering`：退避最长 60s，`status.round` 自增，`status.reason` 保留上一轮结束原因。

## 原因码（`status.reason` / `segments[].endReason`）

| 原因码 | 触发条件 | 消耗预算 | 走向 |
| --- | --- | --- | --- |
| `Succeeded` | `TrainJob` `Complete=True` | 无 | `Succeeded` |
| `ExitCode` | 容器非 0 退出（且节点健康） | `maxRestarts` | `Recovering` / `Failed(RestartsExhausted)` |
| `StartupCheckFailed` | 镜像拉取/配置错误，或准入后 15m 未全部 Running | `maxRestarts` | `Recovering` / `Failed(RestartsExhausted)` |
| `NodeFailure` | 节点不存在、NotReady、`Unknown` >1m、命中 `--unhealthy-node-conditions`/`--unhealthy-node-taints` 或 `NodeAffinity`/`Shutdown` | `maxNodeFailures` | `Recovering`（排除节点）/ `Interrupted(NodeFailuresExhausted)` |
| `Preempted` | Pod `Evicted`、Kueue 重新挂起、本轮 `TrainJob` 或健康节点 Pod 被删除 | `maxPreemptions` | `Recovering` / `Interrupted(PreemptionsExhausted)` |
| `MaxRuntimeExceeded` | `meteredSeconds` 达上限（或外部 `activeDeadlineSeconds` 到期） | 无 | `Failed` |
| `QueueTimeout` | 单次排队超 `queueTimeoutSeconds` | 无 | `Interrupted` |
| `StallDetected` | 开启 `stallDetection` 且所有 worker 日志静默超阈值 | `maxRestarts`（`action=Fail` 时直接终止） | `Recovering` / `Failed` |
| `UserStopped` | `suspend=true` 或 `stop` 注解 | 无 | `Stopped` |

## Conditions 与 Prometheus 指标

- `TrainTask` Conditions：`Queued`（`Admitted` / `NotAdmitted` / `QueueTimeout`）、`WorkersReady`（`AllRunning` / `Stopped`）、`Stopped`、`InstanceTypeReady`、`ModelMountsReady`。
- `TrainTaskGroup` / `BenchmarkSuite` Condition：`Ready`。
- Prometheus 指标（端口 `8443`，默认 HTTPS+鉴权，Helm 支持可选 `ServiceMonitor`/`PrometheusRule`）：`trainjob_round_terminations_total{reason}`、`trainjob_task_terminal_total{phase,reason}`、`trainjob_queue_wait_seconds{queue}`、`trainjob_startup_seconds{instance_type}`、`trainjob_tasks{phase}`、`trainjob_active_gpus`、`trainjob_active_gpus_by_namespace{namespace,gpu_type}`、`trainjob_excluded_nodes`、`trainjob_task_metered_seconds{namespace,name,run_id}`（终态保留 1h）、`trainjob_task_metered_gpu_seconds{namespace,name,run_id}`（终态保留 1h）、`trainjob_namespace_metered_gpu_seconds{namespace}`。
- 只读看板（端口 `8082`）：`/`、`/api/tasks`（支持 `namespace`/`phase`/`queue`/`limit`/`offset`）、`/api/tasks/{ns}/{name}`、`/api/groups`、`/api/benchmarks`、`/healthz`。
