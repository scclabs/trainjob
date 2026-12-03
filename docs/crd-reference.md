# CRD 参考

本文列出三个 CRD 的字段、默认值与约束。权威定义是 `api/v1alpha1/*_types.go` 中的 kubebuilder marker；生成的 schema 位于 `config/crd/bases/`，Helm 使用的副本位于 `charts/trainjob/templates/crd.yaml`。本文与之不一致时以代码为准。

API Group：`trainjob.scclabs.dev/v1alpha1`。三个 CRD 都是 Namespaced。

- `TrainTask`：一次训练任务。
- `TrainTaskGroup`：一组 `TrainTask`（显式成员或超参扫描）。
- `BenchmarkSuite`：按 worker 数递增的 `nccl-tests` 扩展性测试。

语义说明（重启、抢占、计量、排队）见 [架构说明](architecture.md)。状态与原因码见 [Reason 与状态参考](reasons.md)。

## 1. TrainTask

### 1.1 spec 顶层字段

| 字段 | 类型 | 必填 | 默认 | 约束 | 说明 |
| --- | --- | --- | --- | --- | --- |
| `description` | string | 否 | | ≤ 200 字符 | 备注 |
| `image` | string | 是 | | 非空 | 训练镜像 |
| `command` | []string | 是 | | 至少 1 项 | 启动命令。各行拼接后由镜像的 POSIX shell（`/bin/sh -c`）执行；镜像有 bash 时再以 `bash -lc` 重新执行。无 shell 的镜像（distroless）不支持。退出码 0 为成功，其他为失败 |
| `workers` | int32 | 否 | 1 | 1–256 | worker 数，整组同时调度 |
| `resources` | WorkerResources | 否 | | | 每个 worker 的资源，见 1.2 |
| `gpuType` | string | 否 | | | 固定到暴露该 GPU 型号标签的节点，取值与 `--gpu-node-label` 对应的标签值一致，例如 `a100`、`h100` |
| `instanceType` | string | 否 | | ≤ 63 字符 | 记录或请求 Workspace InstanceType 标签（`workspace.scclabs.dev/instance-type`），写入 worker Pod |
| `instanceTypeRef` | string | 否 | | ≤ 63 字符 | 引用集群级 `workspace.scclabs.dev/v1alpha1` InstanceType，见 1.4 |
| `workingDir` | string | 否 | | | 容器工作目录 |
| `imagePullSecrets` | []LocalObjectReference | 否 | | 同命名空间 | 拉取私有镜像的 Secret |
| `nodeSelector` | map[string]string | 否 | | | 与其他调度约束合并 |
| `tolerations` | []Toleration | 否 | | | 应用到每个 worker Pod |
| `env` | []EnvVar | 否 | | 不得使用保留名，见 1.5 | 注入每个 worker。凭据不应放在这里，因为 spec 对所有能读该对象的人可见 |
| `envFrom` | []EnvFromSource | 否 | | | 从 ConfigMap 或 Secret 注入环境变量 |
| `sharedStorage` | []StorageMount | 否 | | | 读写挂载到每个 worker |
| `modelMounts` | []ModelMountSpec | 否 | | | 只读挂载 ModelHub 缓存，见 1.4 |
| `publicData` | StorageMount | 否 | | | 只读平台数据集挂载 |
| `rdma` | bool | 否 | 自动 | | 是否申请 hostNetwork 与 RDMA 设备。未设置时，`workers > 1` 且 `gpusPerWorker ≥ 8` 自动开启 |
| `masterPort` | int32 | 否 | 29500 | 1024–65535 | `MASTER_PORT`。未设置时使用全局默认 `--default-master-port` |
| `terminationGracePeriodSeconds` | int64 | 否 | 30 | 0–3600 | Pod 优雅退出窗口，用于抢占或停止时保存检查点 |
| `ttlSecondsAfterFinished` | int32 | 否 | 全局默认（-1，即禁用） | ≥ 0 | 结束后多少秒清理本轮底层对象（TrainJob、TrainingRuntime、JobSet、Pod），保留 TrainTask 的 status |
| `faultTolerance` | FaultTolerance | 否 | | 见 1.3 | 重启、抢占与时长限制 |
| `desiredState` | `Running` \| `Stopped` | 否 | `Running` | 枚举 | 停止或继续。停止会释放 worker，保留 RUN_ID |
| `runID` | int32 | 否 | 1 | ≥ 1 | 用户可见的运行编号。自动重启与 `continue` 不改变它，`rerun` 会加 1。不得减小 |
| `suspend` | bool | 否 | false | | 与 `desiredState: Stopped` 效果相同，供习惯 Job 风格的用户使用 |
| `queueName` | string | 否 | | DNS 标签或 `none` | 本命名空间的 Kueue LocalQueue。覆盖全局默认。`none` 表示本任务不走 Kueue |

### 1.2 `resources`（WorkerResources）

| 字段 | 类型 | 默认 | 说明 |
| --- | --- | --- | --- |
| `gpusPerWorker` | int32 | 1 | 每个 worker 的 GPU 数，≥ 0 |
| `cpu` | string | "8" | CPU 请求与限制，例如 `"16"` |
| `memory` | string | "32Gi" | 内存请求与限制，例如 `"64Gi"` |

`/dev/shm` 按内存限制的 `--shared-memory-ratio`（默认 0.5）挂载为内存卷。

### 1.3 `faultTolerance`

| 字段 | 类型 | 默认 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `autoRestart` | bool | true | | `false` 时三个预算都视为 0，第一次失败即终止 |
| `maxRestarts` | int32 | 10 | 0–100 | 失败类重启预算（`ExitCode`、`StartupCheckFailed`） |
| `maxNodeFailures` | int32 | 20 | 0–1000 | 节点故障重排预算（`NodeFailure`），不消耗 `maxRestarts` |
| `maxPreemptions` | int32 | 40 | 0–1000 | 抢占类重排预算（`Preempted`）。不在创建表单中暴露 |
| `queueTimeoutSeconds` | int64 | 86400（24h） | ≥ 60 | 单次排队的最长等待时间 |
| `maxRuntimeSeconds` | int64 | 604800（168h） | 60–2592000（720h） | 单次运行的最长**计量**时间。排队与停止时间不计入 |

### 1.4 机型与模型缓存

**`instanceTypeRef`**：引用集群级 `InstanceType`。控制器在内存中展开：

- `resources`（cpu、memory、gpusPerWorker）与 `gpuType` 以机型为准。
- `nodeSelector` 与机型约束取并集，同名键以显式声明为准。
- `tolerations` 合并机型的容忍。
- `rdma` 只在未显式设置时才由机型决定。

展开结果写入 `status.instanceType`。用户的 spec 保持原样。机型不存在或未安装 workspace API 时，任务挂起在 `InstanceTypeReady=False`，不创建 TrainingRuntime。

**`modelMounts[]`**：

```yaml
modelMounts:
  - modelCache: qwen2-bf16-cache   # 同命名空间的 ModelCache
    mountPath: /models/qwen2       # 可省略，默认 /models/<modelCache>
    namespace: ""                  # 可省略，默认与任务同命名空间
```

- `modelCache` 必填，非空。
- `mountPath` 必须是绝对路径。
- 挂载为只读。其 PVC 与子路径取自 `ModelCache.status.mountSpec`，缺失时回退到 `spec.sharedFilesystem.pvcName`。
- 解析结果写入 `status.modelMounts`。

### 1.5 保留环境变量

以下名字由 operator 注入。`env` 中使用这些名字会被 webhook 拒绝（`PET_` 前缀同样拒绝）。`envFrom` 不做此校验，但平台写入容器的 `env` 优先于 `envFrom`，因此这些名字的实际值仍由平台决定。渲染时也会忽略同名的用户 `env`：

`TASK_ID`、`RUN_ID`、`RESTART_COUNT`、`NNODES`、`NODE_RANK`、`MASTER_ADDR`、`MASTER_PORT`，以及所有 `PET_` 前缀的变量。

注入值：

| 变量 | 值 |
| --- | --- |
| `TASK_ID` | TrainTask 名 |
| `RUN_ID` | `spec.runID` |
| `RESTART_COUNT` | 当前 `status.restartCount` |
| `NNODES` | `spec.workers` |
| `NODE_RANK` | Job 的 `batch.kubernetes.io/job-completion-index` |
| `MASTER_ADDR` | `<jobset>-node-0-0.<jobset>` |
| `MASTER_PORT` | `spec.masterPort`，否则全局默认 |

另有 Trainer 注入的 `PET_*` 变量。

### 1.6 status 关键字段

完整定义见 `api/v1alpha1/traintask_types.go`。下表列出用户最常查看的字段。

| 字段 | 说明 |
| --- | --- |
| `phase` | 生命周期阶段，见 [Reason 与状态参考](reasons.md#1-阶段) |
| `startingStep` | `Starting` 阶段的子步骤 |
| `message` | 当前阶段的人类可读说明（中文） |
| `reason` | 最近一次结束或终止的原因码 |
| `runID`、`round` | 当前运行与轮次 |
| `startedRound` | 本任务当前拥有 TrainJob 的轮次（0 表示没有） |
| `restartCount`、`maxRestarts` | 已用与上限（失败类） |
| `preemptionCount`、`maxPreemptions` | 已用与上限（抢占类） |
| `nodeFailureCount`、`maxNodeFailures` | 已用与上限（节点故障类） |
| `lastFailureSummary` | 本次运行中最近一轮失败里最先失败的容器的退出输出（`FallbackToLogsOnError`，≤2KB）；`continue`/`rerun` 清空 |
| `excludedNodes` | 当前运行内被排除的节点（最多 8 台） |
| `queuedSince`、`startingSince` | 排队开始、启动开始（启动超时从此计时） |
| `segments[]` | 计量段，每段含 `startedAt`、`endedAt`、`meteredSeconds`、`endReason`、`workers`、`gpusPerWorker` |
| `meteredSeconds`、`meteredGPUSeconds` | 当前运行的累计计量时间与 GPU 秒数 |
| `workers[]` | 当前 worker 的节点、阶段与就绪情况 |
| `instanceType`、`modelMounts[]` | 解析后的机型与模型挂载坐标 |
| `conditions[]` | 标准 Condition，见 [Reason 与状态参考](reasons.md#3-condition) |

### 1.7 注解

| 注解 | 值 | 说明 |
| --- | --- | --- |
| `trainjob.scclabs.dev/action` | `stop=<id>`、`continue=<id>`、`rerun=<id>` | 幂等动作请求。`<id>` 必须每次不同（推荐用时间戳）。与上次已应用的值相同则忽略 |
| `trainjob.scclabs.dev/applied-action` | 由控制器写入 | 最近一次已应用的动作值 |

未知动作名会被忽略，不报错。

## 2. TrainTaskGroup

一个 Group 由 `members`（显式列表）或 `sweep`（超参扫描）生成子 `TrainTask`，两者必须至少设置一个。同时设置时只使用 `members`，`sweep` 被忽略（`pkg/sweep/sweep.go` 的 `ExpandGroup`）。两者都没有时 Group 报 `InvalidSpec`。

### 2.1 spec

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `template` | TrainTaskSpec | 模板。`members` 与 `sweep` 生成的子任务都以它为底，成员或超参覆盖其中的字段 |
| `members` | []{name, spec} | 显式成员。`name` 1–48 字符，同组内唯一；`spec` 与 `template` 合并后成为子任务规格 |
| `sweep` | TrainSweepSpec | 超参扫描，见 2.2 |
| `maxParallelism` | int32 | 同时活跃的子任务数上限，≥ 1。未设置或为 0 时不限制 |
| `suspend` | bool | 为 `true` 时所有子任务都不运行（`desiredRunning=false`），设回 `false` 恢复 |

成员总数上限为 256（`pkg/sweep/sweep.go` 的 `MaxTrials`）。

### 2.2 sweep（TrainSweepSpec）

| 字段 | 类型 | 默认 | 说明 |
| --- | --- | --- | --- |
| `strategy` | `Grid` \| `Random` | `Grid` | `Grid` 为笛卡尔积；`Random` 对笛卡尔积做确定性洗牌后截取 |
| `envKeys` | []string | 必填，至少 1 项 | 作为超参的环境变量名 |
| `values` | map[string][]string | 必填 | 每个 env 键的候选值。键必须在 `envKeys` 中 |
| `maxTrials` | int32 | 256 | 1–256，截断子任务数 |
| `seed` | int64 | 0 | `Random` 策略的随机种子。相同种子产生相同顺序 |

超参以环境变量的形式覆盖 `template.env`。笛卡尔积的组合数上限为 `256 × 4`，超过时截断，然后再按 `maxTrials` 截断。

子任务名由 `TrialName(groupName, idx)` 生成。

### 2.3 status

`phase`：`Pending`、`Running`、`Suspended`、`Succeeded`、`Failed`。

计数字段：`totalTasks`、`queuedTasks`、`runningTasks`、`succeededTasks`、`failedTasks`。

`conditions` 的 reason 包括 `InvalidSpec` 等，见 [Reason 与状态参考](reasons.md#32-traintaskgroup-与-benchmarksuite)。

## 3. BenchmarkSuite

按 `workerCounts` 从小到大依次运行 `nccl-tests` 或结构化 JSON 基准。前一档完成后才创建下一档的子 `TrainTask`。

### 3.1 spec

| 字段 | 类型 | 必填 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `image` | string | 是 | 非空 | 基准镜像 |
| `command` | []string | 否 | | 启动命令 |
| `workerCounts` | []int32 | 是 | 1–32 项，每项 1–256 | 要测的 worker 数。排序去重后顺序执行 |
| `resources` | WorkerResources | 否 | | 与 TrainTask 相同 |
| `gpuType`、`instanceType`、`instanceTypeRef` | string | 否 | | 与 TrainTask 相同 |
| `rdma` | bool | 否 | | 与 TrainTask 相同 |
| `queueName` | string | 否 | | 与 TrainTask 相同 |
| `sharedStorage` | []StorageMount | 否 | | 与 TrainTask 相同 |
| `env` | []EnvVar | 否 | | 与 TrainTask 相同 |
| `suspend` | bool | 否 | | 挂起整个套件 |

### 3.2 指标与效率

指标从容器输出中解析（`pkg/benchmark/measure.go`）：

- `nccl-tests` 的 `Avg bus bandwidth` 行；
- 结构化 JSON（一个 `metric` 对象，含 `name`、`value`、可选 `unit`）。

容器输出取最后一个可解析的测量值。

扩展效率以**结果列表中的第一条可用指标**为基线，按每 worker 的吞吐比计算：

```text
efficiency = (当前值 / 当前 workers) / (基线值 / 基线 workers) × 100
```

基线自身记为 `100.00`。`bestMetric` 为所有可用结果中数值最大的一条。

### 3.3 status

| 字段 | 说明 |
| --- | --- |
| `phase` | `Pending`、`Running`、`Suspended`、`Succeeded`、`Failed` |
| `currentWorkers` | 当前正在运行的 worker 数 |
| `results[]` | 每档的 `workers`、`taskName`、`phase`、`metric`（name/value/unit）、`scalingEfficiencyPercent` |
| `bestMetric` | 最佳结果 |
| `conditions[]` | 见 [Reason 与状态参考](reasons.md#32-traintaskgroup-与-benchmarksuite) |

失败的一档会被重试：控制器删除已结束的失败子任务并重新创建。

## 4. 与 README 的差异

以下两处 README 文字与 CRD marker 不一致，本文以 marker 为准：

| 项 | README | CRD marker |
| --- | --- | --- |
| `maxRestarts` 范围 | 1–100 | 0–100 |
| `maxRuntimeSeconds` 范围 | 1–720h | 60 秒–720h |
| `modelMounts` 与 `sharedStorage`、`publicData` 的路径冲突 | README 写“冲突时以 `MountPathConflict` 拒绝启动” | 一致：路径相等或互相嵌套即视为冲突，与 claim 是否相同无关，与 webhook 对 `sharedStorage`、`publicData` 的规则相同。`modelMounts` 之间也适用 |

以上差异属于文档漂移，需要修正 README、marker 或代码之一。本文档按代码记录。
