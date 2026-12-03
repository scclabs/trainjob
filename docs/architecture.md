# 架构说明

本文描述 trainjob 的内部结构与调谐规则，面向需要修改控制器或排查异常行为的开发者。字段定义见 [CRD 参考](crd-reference.md)，状态与原因码见 [Reason 与状态参考](reasons.md)，现场问题见 [排障手册](troubleshooting.md)。

所有结论以代码为准。引用的文件路径均相对仓库根目录。

## 1. 组件与执行链

```text
TrainTask (trainjob.scclabs.dev/v1alpha1)
   │  trainjob 控制器：预算、计量、生命周期、节点隔离
   ▼
TrainingRuntime + TrainJob (trainer.kubeflow.org/v1alpha1)   ← 每一轮一对，由 operator 渲染
   │  Kueue：配额足够时整任务 unsuspend（可选）
   ▼
JobSet → Job → Pod（每个 worker 一个）
```

- **Kubeflow Trainer v2** 负责把 `TrainJob` 展开为 JobSet。
- **Kueue** 负责成组准入。`TrainJob` 带 `kueue.x-k8s.io/queue-name` 标签时以 `spec.suspend: true` 创建，由 Kueue 放行。
- **trainjob** 自己渲染每一轮的 `TrainingRuntime`（`internal/render/render.go`），因此 Pod 规格（hostNetwork、RDMA、`/dev/shm`、挂载、环境变量、亲和性、容忍）完全由本仓库决定，不复用用户或平台预置的 runtime。
- JobSet 的 `failurePolicy.maxRestarts` 固定为 0。重启由 trainjob 决定，底层从不自行重启。

## 2. 三个 CRD

| CRD | 控制器 | 职责 |
| --- | --- | --- |
| `TrainTask` | `internal/controller/traintask_controller.go` | 唯一拥有训练生命周期的控制器：排队、启动、重启、抢占、计量、停止、继续、重跑 |
| `TrainTaskGroup` | `internal/controller/traintaskgroup_controller.go` | 创建并汇总子 `TrainTask`（显式 `members` 或 `sweep` 展开）。不直接操作 Trainer 对象 |
| `BenchmarkSuite` | `internal/controller/benchmarksuite_controller.go` | 按 `workerCounts` 从小到大依次创建子 `TrainTask`，解析指标并计算扩展效率。不直接操作 Trainer 对象 |

`TrainTaskGroup` 与 `BenchmarkSuite` 只是 `TrainTask` 的生产者与汇总者，因此所有排队、重启、计量语义只需在 `TrainTask` 控制器中维护一份。

## 3. 轮次模型

一次**运行**（run）由 `spec.runID` 标识，其中可以有多**轮**（round）。`status.round` 是运行内第几次尝试，从 1 开始。

| 事件 | `runID` | `round` | 说明 |
| --- | --- | --- | --- |
| 首次创建 | 1 | 1 | |
| 自动重启 | 不变 | +1 | 失败类或抢占类结束后新建下一轮 |
| `continue` | 不变 | +1 | 重置两个预算，清空节点排除 |
| `rerun` | +1 | 1 | `beginRun` 删除上一运行的对象，清零计数、排除、计量段 |

每一轮对应一对对象，名字由 `render.Names(task, round)` 决定：`<taskName>-r<runID>-<round>`。名字超过 63 字符时截断并附加哈希（`internal/render/render.go`）。不同轮的名字不复用，因此上一轮残留对象不会被新一轮误认。

对象通过标签与 ownerReference 归属任务：

| 标签 | 含义 |
| --- | --- |
| `trainjob.scclabs.dev/task` | 所属 TrainTask 名 |
| `trainjob.scclabs.dev/run-id` | 所属运行 |
| `trainjob.scclabs.dev/round` | 所属轮 |
| `trainjob.scclabs.dev/managed-by` | 由 trainjob 管理 |
| `kueue.x-k8s.io/queue-name` | 排队所用 LocalQueue（仅 TrainJob） |

控制器只把 ownerReference 指向本任务的对象视为自己的。同名但归属其他任务的 TrainJob 是前任残留，会被删除或等待其终止，而不会被当作本轮观察（`roundNameAvailable`、`reconcile` 中的 `IsControlledBy` 分支）。

## 4. 调谐骨架

`Reconcile`（`traintask_controller.go`）的顺序如下：

1. 读取任务。已删除或处于 `DeletionTimestamp` 时直接返回。
2. **`applyAction`**：处理注解 `trainjob.scclabs.dev/action`。动作改变的是 spec（`desiredState`、`suspend`、`runID`），因此必须 `Update` 持久化后返回重新调谐。纯 status 写入会丢掉这些变化。
3. **`applyStatusAction`**：`continue` 只影响 status，在这里处理。
4. 若 `spec.runID` 与 `status.runID` 不一致，调用 **`beginRun`**，删除上一运行的对象并清零计数。
5. **`reconcile`**：阶段机，只修改内存中的 `task.Status`，并把指标增量记到 `roundMetricDelta`。
6. 若 status 有变化，`Status().Update`。成功后才 `delta.apply()` 推进 Prometheus 计数。冲突时直接返回，下次调谐重新决定并计一次。

这一规则的目的是避免冲突重试导致重复计数。新增指标时必须遵守：只能在 status 持久化成功之后才 apply。

`reconcile` 的主要分支：

1. `desiredState=Stopped` 或 `suspend=true`：关闭计量段，删除本轮对象，进入 `Stopped`。
2. 已 `Stopped` 且重新期望运行：等同 `continue`，`resumeStopped` 重置预算。
3. 终态（`Succeeded`、`Failed`、`Stopped`、`Interrupted`）：不再推进，只检查 TTL。
4. 解析 `spec.instanceTypeRef`（失败则挂起在 `InstanceTypeReady=False`，不渲染）。
5. 解析 `spec.modelMounts`（缓存未就绪则挂起在 `ModelMountsReady=False`）。
6. 计量：`accrueMetering` 更新当前段，若 `meteredSeconds >= maxRuntimeSeconds` 则 `endRun`，进入 `Failed/MaxRuntimeExceeded`。
7. `Recovering` 且 `nextRoundAfter` 未到：按退避时间等待。
8. 查找本轮 TrainJob：
   - 不存在且 `status.startedRound` 等于本轮：说明本轮 TrainJob 被平台删除，按**抢占**结束本轮。
   - 不存在且名字可用：`startOrQueue` 创建 TrainingRuntime 与 TrainJob。
   - 存在但不属于本任务：删除或等待其终止（前任残留）。
   - 属于本任务：进入 `observeRound`。

`observeRound` 的规则：

- 若 TrainJob 处于 `suspend=true`，且任务为 `Queued`：继续排队，检查排队超时。
- 若 `Queued` 之后 TrainJob 已不再挂起：进入 `Starting`，记录 `startingSince`（启动超时从准入开始计）。
- 若 TrainJob 在已启动后又被挂起（Kueue 抢占）：按**抢占**结束本轮。
- `Starting` 中全部 worker Running：进入 `Running`，开启计量段。
- `Starting` 中出现镜像拉取、配置错误或启动超时：按 `StartupCheckFailed` 结束本轮。
- `Running` 中 TrainJob 条件达到 Complete 或 Failed：据此结束本轮。
- `Running` 中出现 Pod 失败、节点异常或 Pod 被驱逐：据此结束本轮。

## 5. 阶段机

```text
              ┌──────────── Kueue 挂起 / 排队超时 ─────────────┐
              ▼                                                │
Queued ──准入──▶ Starting ──全部 Running──▶ Running             │
  ▲               │                          │                 │
  │               │ 启动失败 / 节点失败 /     │ 失败 / 抢占      │
  │               │ 进程失败 / 抢占           ▼                 │
  │               └──────────────▶ Recovering（预算未耗尽）     │
  │                                  │  退避后创建下一轮 ───────┘
  │                                  │
  │                                  ├─ 抢占预算耗尽 ──▶ Interrupted (PreemptionsExhausted)
  │                                  └─ 重启预算耗尽 ──▶ Failed (RestartsExhausted)
  │
  ├─ 全部成功 ──▶ Succeeded
  ├─ 最长运行时长 ─▶ Failed (MaxRuntimeExceeded)
  ├─ 用户停止 ───▶ Stopped (UserStopped)
  └─ 排队超时 ───▶ Interrupted (QueueTimeout)
```

终态（`Succeeded`、`Failed`、`Stopped`、`Interrupted`）之后有三种离开方式：`continue`（同一 runID，重置预算）、`rerun`（runID+1），或把 `desiredState` 改回 `Running` / 清除 `suspend`（对 `Stopped` 等同于 `continue`，见 `resumeStopped`）。

## 6. 预算与计量

### 6.1 预算分账

| 预算 | 字段 | 默认 | 消耗方式 |
| --- | --- | --- | --- |
| 重启预算 | `faultTolerance.maxRestarts` / `status.restartCount` | 10（CRD 允许 0–100） | 应用与启动失败：`ExitCode`、`StartupCheckFailed` |
| 节点故障预算 | `faultTolerance.maxNodeFailures` / `status.nodeFailureCount` | 20（CRD 允许 0–1000） | `NodeFailure` |
| 抢占预算 | `faultTolerance.maxPreemptions` / `status.preemptionCount` | 40（CRD 允许 0–1000） | `Preempted` |

计数规则在 `finishRound`：先 `+1`，再与上限比较。`restartCount > maxRestarts` 时进入 `Failed/RestartsExhausted`；`preemptionCount > maxPreemptions` 时进入 `Interrupted/PreemptionsExhausted`；`nodeFailureCount > maxNodeFailures` 时进入 `Interrupted/NodeFailuresExhausted`。因此预算为 N 时，允许 N 次重试，第 N+1 次失败即终止。验收场景 `03-budget.yaml`（`maxRestarts=2`）得到 3 轮、`restartCount=3`，与此一致。

`autoRestart=false` 时三个预算的有效值都是 0，第一次失败即终止（`EffectiveMaxRestarts` / `EffectiveMaxPreemptions` / `EffectiveMaxNodeFailures`）。

### 6.2 重启退避

进入 `Recovering` 时的等待时间为 `min(10 × restartCount + 5, 60)` 秒。抢占也会走同样的计算，但它不增加 `restartCount`，所以退避只随失败次数增长。

### 6.3 计量段

- 段从“所有 worker 进入 Running”开始，到本轮结束为止。
- 段记录 `workers`、`gpusPerWorker`、`meteredSeconds` 与 `endReason`。
- `status.meteredSeconds` 为各段之和，`status.meteredGPUSeconds` 为 `段秒数 × workers × gpusPerWorker` 之和。
- 段历史最多保留 64 条（`maxSegments`），超出部分的累计值写入 `archivedMetered*`，因此总量不会因裁剪而变小。
- 排队时间、停止时间不计入。`maxRuntimeSeconds` 比较的是计量时长，而不是墙钟时间。

`beginRun`（即 `rerun`）清零所有计量字段，`continue` 则保留。

## 7. 故障分类与节点隔离

失败原因在 `detectStartupFailure` 与 `detectWorkerFailure` 中判定，具体映射见 [Reason 与状态参考](reasons.md)。

节点隔离：

- 原因为节点失败（节点不存在、NotReady，或 `Unknown` 超过 1 分钟）时，把节点加入 `status.excludedNodes`。
- 上限 8 台，超出时淘汰最早加入的一台（FIFO）。
- 排除只在当前运行内有效，`continue` 与 `rerun` 都会清空。
- 下一轮渲染时，排除的节点作为 `hostname NotIn` 加入 `nodeAffinity`。

Kueue 挂起与抢占的区分：

- 一个**尚未准入**的 TrainJob 带有 `suspend=true` 是正常排队，对应 `Queued`，不是抢占。
- 一个**已经准入**（已 Starting 或 Running）的 TrainJob 被重新挂起，才是抢占。

## 8. 排队与队列解析

`render.QueueName(task, opts)` 的规则：

1. `spec.queueName` 非空则使用它。其中 `none` 表示跳过 Kueue。
2. 否则使用全局默认 `--default-queue-name`（Helm `controller.defaultQueueName`）。
3. 两者都为空：TrainJob 直接以非挂起状态创建，由调度器直接调度。

排队超时由 `queueTimeoutSeconds` 控制（默认 24h），每次调谐都检查。超时后删除本轮对象并进入 `Interrupted/QueueTimeout`。

## 9. 外部 CRD 的读取方式

| 外部对象 | 读取方式 | 缺失时的行为 |
| --- | --- | --- |
| `workspace.scclabs.dev/InstanceType`（cluster-scoped） | unstructured，在内存中展开 | 任务挂起，`InstanceTypeReady=False/InstanceTypeUnavailable`，不渲染 |
| `modelhub.scclabs.dev/ModelCache`（同命名空间） | unstructured，解析 `status.mountSpec` 为只读挂载 | 任务挂起，`ModelMountsReady=False`，原因见 reasons 文档 |

两者都只在 CRD 已安装（REST mapper 能解析）时才注册 watch（`SetupWithManager`），因此没有安装它们时 operator 仍可运行。展开结果只存在于内存与 `status`，不写回用户 spec。

`instanceTypeRef` 与 `modelMounts` 属于 worker 规格，写入后的修改只能通过 `rerun` 生效（见 webhook 的 runID 冻结清单）。

## 10. 准入 Webhook

`internal/webhook/v1alpha1/traintask_webhook.go` 做两类检查：

- **创建与更新的通用校验**：资源格式（CPU、内存）、env 保留名（`TASK_ID`、`RUN_ID`、`RESTART_COUNT`、`NNODES`、`NODE_RANK`、`MASTER_ADDR`、`MASTER_PORT` 与 `PET_*` 前缀）、挂载路径格式、`sharedStorage` 与 `publicData` 之间的路径重叠、不得挂载到 `/dev/shm`、`envFrom` 的引用合法性。
- **`runID` 规则**：不允许减小。`runID` 不变时，`validateRunIDFrozenFields` 禁止修改 image、command、workers、resources、gpuType、instanceType、instanceTypeRef、modelMounts、workingDir、imagePullSecrets、nodeSelector、tolerations、env、envFrom、sharedStorage、publicData、rdma、masterPort、queueName 等字段。这些字段只能通过 `rerun` 修改。

Webhook 默认 `failurePolicy: Ignore`。如果 webhook 不可达，创建会直接通过，校验被跳过；只有调谐阶段才会暴露错误。

## 11. 看板与指标

- 看板（`internal/ui/ui.go`）只读。页面 `/`，JSON `/api/tasks`，健康检查 `/healthz`。所有动作都通过修改 TrainTask 的 Kubernetes 对象完成，看板本身不保存状态。
- 指标（`internal/metrics/metrics.go`）见 [Reason 与状态参考](reasons.md#5-prometheus-指标)。

## 12. 测试分层

| 层 | 命令 | 覆盖 |
| --- | --- | --- |
| 单元测试 | `make test` | `internal/render`（规格）与 `internal/controller`（状态机，fake client） |
| 契约测试 | `make test-contract` | CRD 校验与默认值，渲染产物能否通过真实 Trainer CRD（envtest） |
| 验收场景 | `KUBECONFIG=... make test-e2e` | `examples/verification/*.yaml` 的端到端场景，需要真实集群 |

契约测试不启动控制器，不验证调谐或 Kueue。验收场景依赖真实集群与 GPU，部分场景需要 Kueue 队列，见 [examples/verification/README.md](../examples/verification/README.md)。
