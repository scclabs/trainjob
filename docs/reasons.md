# Reason 与状态参考

本文汇总 TrainTask 的阶段、原因码、Condition、Event 与 Prometheus 指标。每一项都注明来源，便于回到代码核对。

- 原因码常量：`api/v1alpha1/traintask_types.go`
- 状态机：[架构说明 §5](architecture.md#5-阶段机)
- 排查步骤：[排障手册](troubleshooting.md)

## 1. 阶段

`status.phase` 取值（`PhaseQueued` 等常量，`traintask_types.go`）：

| 阶段 | 含义 | 是否终态 |
| --- | --- | --- |
| `Queued` | 等待 Kueue 准入（TrainJob 处于 suspend），或等待排队超时检查 | 否 |
| `Starting` | 已准入，worker 正在调度、拉镜像、挂载、启动容器 | 否 |
| `Running` | 所有 worker 处于 Running，计量段开启 | 否 |
| `Recovering` | 本轮已结束且预算未耗尽，等待退避后创建下一轮 | 否 |
| `Succeeded` | 所有 worker 正常退出（退出码 0） | 是 |
| `Failed` | 不再重启：重启预算耗尽或超过最长运行时长 | 是 |
| `Stopped` | 用户停止，worker 已释放 | 是 |
| `Interrupted` | 抢占预算耗尽或排队超时，不再自动重试 | 是 |

### 1.1 Starting 的子步骤（`status.startingStep`）

按进展顺序：`AllocatingResources` → `MountingStorage` → `PullingImage` → `StartingContainers`。

子步骤由 Pod 的 `Waiting.Reason` 推断（`updateStartingStep`）：

| Pod 状态 | 子步骤 |
| --- | --- |
| 调度失败（`Unschedulable`） | `AllocatingResources` |
| `ContainerCreating`、`CreateContainerConfigError` | `MountingStorage` |
| `ErrImagePull`、`ImagePullBackOff` 等 | `PullingImage` |
| 其他等待原因，或 Pod 已 Running | `StartingContainers` |

同一轮中多个 Pod 时取最靠后的步骤。

## 2. 原因码（`status.reason`、计量段 `endReason`、事件）

原因码既出现在 `status.reason`，也记在每个计量段的 `endReason` 上，并随 `RoundFailed` 等事件发出。

下表的“预算”列说明它消耗哪个预算。“结果”列说明本轮结束后的走向。

| 原因码 | 触发条件（代码位置） | 预算 | 结果 |
| --- | --- | --- | --- |
| `Succeeded` | TrainJob 的 `Complete` 条件为 True | 无 | `Succeeded` |
| `ExitCode` | 某 Pod 失败且不属于下列特殊情况；或容器退出码非 0；或 TrainJob 的 `Failed` 条件（非 deadline） | 重启 | `Recovering`，预算耗尽则 `Failed/RestartsExhausted` |
| `StartupCheckFailed` | `ImagePullBackOff`、`ErrImagePull`、`InvalidImageName`、`CreateContainerConfigError`；或从准入起超过 15 分钟仍未全部 Running | 重启 | 同上 |
| `NodeFailure` | Pod 失败原因为 `NodeAffinity`、`Shutdown`、`NodeShutdown`；节点已删除；节点 NotReady；节点 `Unknown` 超过 1 分钟；或节点命中 `--unhealthy-node-conditions` / `--unhealthy-node-taints`。即使容器先以非 0 退出也会检查节点健康并归类为此原因。会把节点加入 `excludedNodes` | 节点故障 | `Recovering`，预算耗尽则 `Interrupted/NodeFailuresExhausted` |
| `Preempted` | Pod 的原因为 `Evicted`；本轮 TrainJob 被平台删除（控制器记得它存在过）；Kueue 把已准入的 TrainJob 重新挂起；Pod 在健康节点上被删除且无容器失败 | 抢占 | `Recovering`，预算耗尽则 `Interrupted/PreemptionsExhausted` |
| `RestartsExhausted` | 重启计数超过 `maxRestarts` | 无 | `Failed`（终态） |
| `PreemptionsExhausted` | 抢占计数超过 `maxPreemptions` | 无 | `Interrupted`（终态） |
| `NodeFailuresExhausted` | 节点故障计数超过 `maxNodeFailures` | 无 | `Interrupted`（终态） |
| `MaxRuntimeExceeded` | 计量时长达到 `maxRuntimeSeconds`（直接终止，不经过重启） | 无 | `Failed`（终态） |
| `QueueTimeout` | 单次排队超过 `queueTimeoutSeconds`（删除本轮对象） | 无 | `Interrupted`（终态） |
| `UserStopped` | `desiredState=Stopped`、`suspend=true` 或注解 `stop` | 无 | `Stopped`（终态） |

注意两点：

- **`MaxRuntimeExceeded` 还有一条经由 TrainJob 的路径。** 外部为 TrainJob 设置的 `activeDeadlineSeconds` 到期后，TrainJob 的 `Failed` 条件原因为 `DeadlineExceeded`，`trainJobOutcome` 返回 `MaxRuntimeExceeded`，同样经由 `endRun` 直接终止，不经过重启预算。本仓库渲染的 TrainJob 不设置 `activeDeadlineSeconds`，所以这条路径只在外部设置了 deadline 时出现。
- `Recovering` 阶段的 `status.reason` 保存的是**上一轮**的结束原因，它不是终态。

## 3. Condition

### 3.1 TrainTask

| 类型 | 状态 | Reason | 含义 |
| --- | --- | --- | --- |
| `Queued` | True | `Admitted` | 已准入（无队列或 Kueue 已放行） |
| `Queued` | False | `NotAdmitted` | 等待 Kueue 准入 |
| `Queued` | False | `QueueTimeout` | 排队超时 |
| `WorkersReady` | True | `AllRunning` | 本轮所有 worker 已 Running |
| `WorkersReady` | False | `Stopped` | 用户停止 |
| `Stopped` | True | `UserStopped` | 用户停止 |
| `Stopped` | False | `RunStarted` / `Resumed` / `Continued` | 新运行开始、通过 spec 恢复、通过 `continue` 恢复 |
| `InstanceTypeReady` | True | `InstanceTypeResolved` | `instanceTypeRef` 已展开 |
| `InstanceTypeReady` | False | `InstanceTypeUnavailable` | 机型不存在或 workspace API 未安装，任务挂起 |
| `ModelMountsReady` | True | `ModelCachesBound` | 所有 `modelMounts` 已解析 |
| `ModelMountsReady` | False | `ModelCacheUnavailable` | ModelCache 不存在或 ModelHub API 未安装 |
| `ModelMountsReady` | False | `ModelCacheNotReady` | ModelCache 既没有 `status.mountSpec.claimName`，也没有 `spec.sharedFilesystem.pvcName`（错误信息中附带其 `status.phase`） |
| `ModelMountsReady` | False | `InvalidMountPath` | `mountPath` 不合法，或与 `/dev/shm` 重叠 |
| `ModelMountsReady` | False | `MountPathConflict` | `modelMounts` 条目与 `sharedStorage`、`publicData` 或其它 `modelMounts` 的路径相等或互相嵌套，与 claim 是否相同无关 |

`InstanceTypeReady` 与 `ModelMountsReady` 为 False 时，任务不推进阶段，也不创建 TrainingRuntime。条件恢复为 True 后自动继续。

### 3.2 TrainTaskGroup 与 BenchmarkSuite

两者都使用 `Ready` 条件类型。

| 资源 | Reason | 含义 |
| --- | --- | --- |
| TrainTaskGroup | `InvalidSpec` | `members` 与 `sweep` 都没有设置，或展开失败 |
| TrainTaskGroup | 与 `status.phase` 相同（`Pending`、`Running`、`Suspended`、`Succeeded`、`Failed`） | 汇总状态 |
| BenchmarkSuite | `InvalidSpec` | spec 不合法 |
| BenchmarkSuite | `Suspended` | `suspend=true` |
| BenchmarkSuite | `RunningStep` | 正在运行某一档 |
| BenchmarkSuite | `StepFailed` | 某一档失败，将重试 |
| BenchmarkSuite | `Completed` | 所有档位完成 |

## 4. Event

事件由控制器通过 `Recorder` 发出，`kubectl describe traintask <name>` 或 `kubectl get events` 可以看到。类型为 `Normal` 或 `Warning`。

| 事件 reason | 类型 | 触发 |
| --- | --- | --- |
| `Queued` | Normal | 创建了挂起的 TrainJob，等待 Kueue |
| `Admitted` | Normal | Kueue 准入（或无队列直接启动） |
| `Running` | Normal | 所有 worker 进入 Running |
| `Succeeded` | Normal | 任务成功 |
| `Stopped` | Normal | 用户停止 |
| `RunStarted` | Normal | `rerun` 开始新运行 |
| `RoundFailed` | Warning | 某轮结束且未成功，附原因 |
| `Preempted` | Warning | 轮次因抢占结束 |
| `QueueTimeout` | Warning | 排队超时 |
| `NodeExcluded` | Warning | 节点被加入排除列表 |
| `RoundNameBusy` | Normal | 本轮名字仍被前任残留对象占用，等待其清理 |
| `ForeignTrainJobTerminating` | Normal | 同名 TrainJob 属于其他任务，正在终止 |
| `ForeignTrainJobDeleted` | Normal | 已删除属于其他任务的同名 TrainJob |
| `TTLCleanup` | Normal | TTL 到期，已清理本轮底层对象 |
| 终态原因码（如 `RestartsExhausted`、`MaxRuntimeExceeded`） | Warning | 任务进入终态 |

## 5. Prometheus 指标

指标定义在 `internal/metrics/metrics.go`。

| 指标 | 类型 | 标签 | 含义 |
| --- | --- | --- | --- |
| `trainjob_round_terminations_total` | Counter | `reason` | 结束的轮次总数，按原因码 |
| `trainjob_task_terminal_total` | Counter | `phase`、`reason` | 进入终态的任务总数 |
| `trainjob_tasks` | Gauge | `phase` | 当前各阶段的任务数 |
| `trainjob_active_gpus` | Gauge | | `Running` 任务占用的 GPU 总数 |
| `trainjob_excluded_nodes` | Gauge | | 非终态任务当前排除的节点数 |
| `trainjob_task_metered_seconds` | Gauge | `namespace`、`name`、`run_id` | 某次运行的累计计量秒数 |
| `trainjob_task_metered_gpu_seconds` | Gauge | `namespace`、`name`、`run_id` | 某次运行的累计 GPU 秒数 |

计数器只在 status 持久化成功后才增加，冲突重试不会重复计数（见 [架构说明 §4](architecture.md#4-调谐骨架)）。

## 6. BenchmarkSuite 与 TrainTaskGroup 的阶段

| 资源 | 阶段 |
| --- | --- |
| TrainTaskGroup | `Pending`、`Running`、`Suspended`、`Succeeded`、`Failed` |
| BenchmarkSuite | `Pending`、`Running`、`Suspended`、`Succeeded`、`Failed` |

BenchmarkSuite 的每档结果保存为 `results[].phase`，取值与 TrainTask 的阶段相同。
