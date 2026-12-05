# CRD 参考与使用指南

## 使用指南

### 最小任务

```yaml
apiVersion: trainjob.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: hello
  namespace: trainjob-demo
spec:
  image: busybox:1.36
  command: ["echo hello from ${NODE_RANK}/${NNODES}"]
  workers: 2
  resources:
    gpusPerWorker: 0
    cpu: "2"
    memory: 4Gi
```

```bash
kubectl create namespace trainjob-demo
kubectl apply -f hello.yaml
kubectl -n trainjob-demo get traintasks -w
```

要点：
- `command` 各行拼接后由镜像的 `/bin/sh -c`（存在 bash 时 `bash -lc`）执行；镜像必须包含 shell（不支持 distroless）。退出码 `0` 为成功，非 `0` 按预算重排。
- 多机环境变量 `TASK_ID`、`RUN_ID`、`RESTART_COUNT`、`NNODES`、`NODE_RANK`、`MASTER_ADDR`（`<jobset>-node-0-0.<jobset>`）、`MASTER_PORT` 及 `PET_*` 由平台自动注入，用户 `spec.env` 不得覆盖。

### 挂载数据与模型缓存

```yaml
spec:
  sharedStorage:
    - claimName: project-data       # 同命名空间 RWX PVC
      mountPath: /data
      subPath: exp-01               # 可选
    - claimName: public-datasets
      mountPath: /datasets
      readOnly: true                # 只读数据集推荐显式设 readOnly: true
  modelMounts:
    - modelCache: qwen2-bf16-cache  # 同命名空间（或指定 namespace）ModelCache
      mountPath: /models/qwen2      # 省略则默认 /models/<modelCache>
```

- `modelMounts` 挂载为只读；缓存未就绪时任务挂起在 `ModelMountsReady=False`。
- `modelMounts`、`sharedStorage`、`publicData` 之间路径相等或互相嵌套时会以 `MountPathConflict` 挂起；与 `/dev/shm` 重叠时以 `InvalidMountPath` 挂起。

### 环境变量与密钥

- 普通配置写 `spec.env`；**凭据（API Token、对象存储密钥等）必须放进同命名空间 Secret 并通过 `spec.envFrom` 引用**，禁止明文写入 `env`。
- `envFrom` 中若包含保留变量名，最终值仍由平台注入变量覆盖。

### 机型引用（`instanceTypeRef`）

```yaml
spec:
  instanceTypeRef: h100-8x          # workspace.scclabs.dev/v1alpha1 集群级 InstanceType
  nodeSelector:                     # 与机型约束取并集，同名 key 以显式声明为准
    topology.kubernetes.io/zone: zone-a
```

- 机型覆盖 `resources` 与 `gpuType`；`rdma` 仅在未显式设置 `spec.rdma` 时由机型决定。
- 仅在内存中展开，不修改用户 `spec`；生效机型写入 `status.instanceType`。引用无效或未安装 workspace API 时任务挂起在 `InstanceTypeReady=False/InstanceTypeUnavailable`。

### 批量实验（`TrainTaskGroup`）与扩展基准（`BenchmarkSuite`）

- **`TrainTaskGroup`**：`spec.members`（显式成员列表）与 `spec.sweep`（`Grid` / `Random` 环境变量超参扫描，上限 `256`）二选一（CEL 校验互斥）；支持 `maxParallelism` 并发限流与 `suspend`。
- **`BenchmarkSuite`**：按 `workerCounts`（1–32 项，每项 1–256）升序依次创建子 `TrainTask`，解析 `nccl-tests` 的 `Avg bus bandwidth` 或结构化 JSON `metric` 对象（取最后一个可用值），按 `(当前值 / 当前 workers) / (基线值 / 基线 workers) × 100` 计算扩展效率；失败档位会自动删除重试。

### 示例清单索引

| 文件 | 用途 | 前置条件 |
| --- | --- | --- |
| [`examples/nccl-single-node.yaml`](../examples/nccl-single-node.yaml) | 单机 8 卡 `all_reduce_perf` | 8 卡节点、`nccl-tests` 镜像 |
| [`examples/nccl-multi-node.yaml`](../examples/nccl-multi-node.yaml) | 双机 16 卡跨节点 NCCL（内嵌 CUDA 源码，由 `make example-multi-node` 生成） | 两个 8 卡 RDMA 节点、`nccl-tests` 开发镜像 |
| [`examples/kueue/queues.yaml`](../examples/kueue/queues.yaml) | 通用 GPU 队列参考（`kueue.x-k8s.io/v1beta2`，配额 32） | Kueue v0.20.2+ |
| [`examples/kueue/queues-gpu-small.yaml`](../examples/kueue/queues-gpu-small.yaml) | 小配额 GPU 队列（配额 3，供验收 05 使用） | Kueue |
| [`examples/kueue/queues-cpu.yaml`](../examples/kueue/queues-cpu.yaml) | CPU 队列（cpu 2 / memory 6Gi，供验收 06 使用） | Kueue |
| [`examples/kueue/kueue-wait-for-pods-ready.yaml`](../examples/kueue/kueue-wait-for-pods-ready.yaml) | Kueue `waitForPodsReady` 配置参考 | Kueue |
| [`examples/verification/01-basic.yaml`](../examples/verification/01-basic.yaml) – [`06-queue-cpu.yaml`](../examples/verification/06-queue-cpu.yaml) | `make test-e2e` 配套验收场景（基础、重启、预算、超时、GPU/CPU 队列） | `01–04` 无额外依赖；`05–06` 需 Kueue |

## CRD 字段参考

### `TrainTask` (`trainjob.scclabs.dev/v1alpha1`, Namespaced)

**`spec` 主要字段**：

| 字段 | 类型 | 默认 | 约束 / 说明 |
| --- | --- | --- | --- |
| `image` | string | 必填 | 非空训练镜像 |
| `command` | []string | 必填 | 至少 1 项 |
| `workers` | int32 | `1` | `1–256`，整组同时调度 |
| `resources` | WorkerResources | `{gpusPerWorker:1, cpu:"8", memory:"32Gi"}` | `gpusPerWorker >= 0`；`/dev/shm` 按 `--shared-memory-ratio` 挂载 |
| `gpuType` | string | — | 匹配 `--gpu-node-label` 节点标签值 |
| `instanceTypeRef` | string | — | ≤63 字符，引用集群级 `InstanceType` |
| `workingDir` / `imagePullSecrets` | string / []LocalObjectReference | — | 容器工作目录与同命名空间拉取 Secret |
| `nodeSelector` / `tolerations` | map / []Toleration | — | 透传并合并到每个 worker Pod |
| `env` / `envFrom` | []EnvVar / []EnvFromSource | — | `env` 禁止覆盖保留名与 `PET_*` |
| `sharedStorage` | []StorageMount | — | 读写/只读 PVC 挂载（`publicData` 已废弃，请改用 `sharedStorage` + `readOnly: true`） |
| `modelMounts` | []ModelMountSpec | — | `{modelCache, mountPath, namespace}`，只读挂载 |
| `rdma` | *bool | 自动 | `workers > 1 && gpusPerWorker >= 8` 时默认开启 |
| `masterPort` | int32 | `29500` | `1024–65535`，默认取 `--default-master-port` |
| `terminationGracePeriodSeconds` | int64 | `30` | `0–3600` |
| `ttlSecondsAfterFinished` | int32 | `-1`（禁用） | `>= 0` 时结束后自动清理底层 `TrainJob`/`TrainingRuntime`/Pod |
| `faultTolerance.autoRestart` | bool | `true` | `false` 时三种重试预算均视为 `0` |
| `faultTolerance.maxRestarts` | int32 | `10` | `0–100`（`ExitCode` / `StartupCheckFailed`） |
| `faultTolerance.maxNodeFailures` | int32 | `20` | `0–1000`（`NodeFailure`，不消耗 `maxRestarts`） |
| `faultTolerance.maxPreemptions` | int32 | `40` | `0–1000`（`Preempted`，不消耗 `maxRestarts`） |
| `faultTolerance.queueTimeoutSeconds` | int64 | `86400` | `>= 60` |
| `faultTolerance.maxRuntimeSeconds` | int64 | `604800` | `60–2592000`（按累计计量时长判定） |
| `suspend` | bool | `false` | 暂停/恢复任务（`desiredState` 已废弃） |
| `runID` | int32 | `1` | `>= 1`，单调不减；递增时触发重跑 |
| `queueName` | string | — | 已废弃；优先使用 `metadata.labels["kueue.x-k8s.io/queue-name"]`，`none` 跳过 Kueue |

**`status` 关键字段**：`phase`、`startingStep`、`message`、`reason`、`runID`、`round`、`startedRound`、`restartCount`、`preemptionCount`、`nodeFailureCount`、`lastFailureSummary`、`excludedNodes`、`queuedSince`、`startingSince`、`segments[]`、`meteredSeconds`、`meteredGPUSeconds`、`workers[]`、`instanceType`、`modelMounts[]`、`conditions[]`。

### `TrainTaskGroup` (`trainjob.scclabs.dev/v1alpha1`, Namespaced)

- `spec`：`template`（`TrainTaskSpec`）、`members`（`[]{name, spec}`，`name` 1–48 字符）与 `sweep`（`strategy: Grid|Random`、`envKeys`、`values`、`maxTrials` 1–256、`seed`）互斥、`maxParallelism`（`>= 1`）、`suspend`。
- `status`：`phase`（`Pending` / `Running` / `Suspended` / `Succeeded` / `Failed`）、`totalTasks`、`queuedTasks`、`runningTasks`、`succeededTasks`、`failedTasks`、`conditions[]`。

### `BenchmarkSuite` (`trainjob.scclabs.dev/v1alpha1`, Namespaced)

- `spec`：`image`（必填）、`command`、`workerCounts`（1–32 项，每项 1–256）、`resources`、`gpuType`、`instanceTypeRef`、`rdma`、`queueName`、`sharedStorage`、`modelMounts`、`imagePullSecrets`、`nodeSelector`、`tolerations`、`env`、`envFrom`、`suspend`。
- `status`：`phase`（`Pending` / `Running` / `Suspended` / `Succeeded` / `Failed`）、`currentWorkers`、`results[]`（`workers`、`taskName`、`phase`、`metric`、`scalingEfficiencyPercent`）、`bestMetric`、`conditions[]`。

### `NodeReport` (`nodehealth.scclabs.dev/v1alpha1`, Cluster)

- `spec`：`nodeName`（必填）、`severity`（`Suspected` 默认 | `Confirmed`）、`source`、`taskRef`（聚合去重键，同一值只计一个任务）、`reason`（必填，机器可读，如 `NCCLTimeout`）、`evidence`（≤2048 字符）、`skipDiagnostic`（仅 `Confirmed` 生效：跳过诊断、直接永久隔离）。
- `status`：`phase`（`Pending` / `BlockedByBudget` / `Diagnosing` / `Cleared` / `ConfirmedUnhealthy`）、`message`、`distinctTasks`、`diagnosticJob`（`namespace/name`）、`metric`（`{name, value, unit}`）、`completedAt`、`observedGeneration`、`conditions[]`（`Ready`）。
