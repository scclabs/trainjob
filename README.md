# TrainJob

基于 **Kubeflow Trainer v2** 与 **Kueue** 的分布式 GPU 训练任务算子（API Group：`trainjob.scclabs.dev/v1alpha1`），配套独立节点健康隔离与主动诊断组件 `nodehealth`（API Group：`nodehealth.scclabs.dev/v1alpha1`）。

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

## 目录

- [核心能力](#核心能力)
- [快速开始与使用指南](#快速开始与使用指南)
- [CRD 参考](#crd-参考)
- [状态机、Reason 与观测](#状态机reason-与观测)
- [安全与权限边界](#安全与权限边界)
- [部署与配置](#部署与配置)
- [运维与排障](#运维与排障)
- [开发、测试与发布](#开发测试与发布)
- [许可](#许可)

## 核心能力

| 能力 | 实现机制 |
| --- | --- |
| 排队与整任务成组调度 | `TrainJob` 打 `kueue.x-k8s.io/queue-name` 标签并以 `spec.suspend: true` 创建，由 Kueue 在 LocalQueue 配额充足时整任务放行 |
| 队列选择 | 优先读取 `metadata.labels["kueue.x-k8s.io/queue-name"]`，其次已废弃的 `spec.queueName`，再回退 `--default-queue-name`；`none` 跳过 Kueue |
| 排队超时（默认 24h） | `spec.faultTolerance.queueTimeoutSeconds` → `Interrupted/QueueTimeout`，清理仍挂起的 `TrainJob` |
| 自动重启（默认 10 次，0–100） | `restartCount` / `maxRestarts`，每轮新建 `TrainingRuntime` + `TrainJob`，`RUN_ID` 不变 |
| 抢占重排（默认 40 次） | `preemptionCount` / `maxPreemptions`：Kueue 重新挂起、Pod 被驱逐或当前轮被删除计为抢占，不消耗重启预算 |
| 节点故障隔离（≤8 台 FIFO，默认 20 次） | `status.excludedNodes` → 下一轮 `nodeAffinity` 排除；`nodeFailureCount` / `maxNodeFailures` 独立计数；支持 `--unhealthy-node-conditions` / `--unhealthy-node-taints` 联动 `nodehealth` / NPD / DCGM |
| 失败输出摘要 | worker 开启 `FallbackToLogsOnError`，最先失败容器的退出输出（≤2KB）写入 `status.lastFailureSummary` |
| 启动失败判定 | 镜像拉取/配置错误 + 准入后 15 分钟启动超时（排队时长不计入），计入重启预算 |
| 按段落计量与最长运行时长 | `status.segments[]` 记录每段时长与 GPU 数，汇总 `meteredSeconds` / `meteredGPUSeconds`；超 `maxRuntimeSeconds`（默认 168h）终止为 `Failed/MaxRuntimeExceeded` |
| 停止 / 继续 / 重跑 | `spec.suspend`（或已废弃 `desiredState`），或注解 `trainjob.scclabs.dev/action=stop\|continue\|rerun=<id>` |
| `/dev/shm` 与自动 RoCE RDMA | `/dev/shm` 默认按内存上限 50% 挂载；`workers > 1` 且每 worker ≥8 卡时自动启用 `hostNetwork` + `rdma/hca`（可由 `spec.rdma` 覆盖） |
| 机型目录复用（`instanceTypeRef`） | 引用 `workspace.scclabs.dev/v1alpha1` 的集群级 `InstanceType`，在内存中展开规格与调度约束，`status.instanceType` 回写生效机型 |
| 模型缓存直挂（`modelMounts`） | 引用 `modelhub.scclabs.dev/v1alpha1` 的 `ModelCache`，解析 `status.mountSpec`（回退 `spec.sharedFilesystem.pvcName`）为只读 worker 挂载 |
| 批量实验（`TrainTaskGroup`） | 支持显式 `members` 或 `Grid` / `Random` 超参 `sweep`（上限 256 组）、`maxParallelism` 并发限流与 `suspend` |
| 扩展基准测试（`BenchmarkSuite`） | 按 `workerCounts` 顺序创建 `TrainTask`，解析 `nccl-tests` / JSON 指标并计算扩展效率 |
| 只读看板与指标 | 内嵌看板 `/`、`/api/tasks`、`/healthz`，以及 Prometheus 指标（`trainjob_tasks`、`trainjob_active_gpus` 等） |

## 快速开始与使用指南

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

### 停止、继续、重跑与检查点

```bash
kubectl -n trainjob-demo annotate --overwrite traintask hello trainjob.scclabs.dev/action=stop=$(date +%s)
kubectl -n trainjob-demo annotate --overwrite traintask hello trainjob.scclabs.dev/action=continue=$(date +%s)
kubectl -n trainjob-demo annotate --overwrite traintask hello trainjob.scclabs.dev/action=rerun=$(date +%s)
# 或直接通过 spec.suspend 控制启停：
kubectl -n trainjob-demo patch traintask hello --type=merge -p '{"spec":{"suspend":true}}'
```

| 动作 | 行为 |
| --- | --- |
| `stop` / `suspend: true` | 释放 worker 进入 `Stopped`，保留 `runID` 与计量 |
| `continue` | 终态恢复运行：保留 `runID` 与累计计量，重置失败/抢占/节点故障预算并清空 `excludedNodes` |
| `rerun` | `runID` 加 1，清空所有预算计数、`excludedNodes`、`lastFailureSummary` 与计量重新开跑 |

- 动作注解的 `<id>` 必须每次不同（如时间戳）；与 `trainjob.scclabs.dev/applied-action` 相同时忽略，未知动词静默忽略。
- 修改 `image`、`command`、`workers`、`resources`、`env`、挂载、调度、`instanceTypeRef`、`modelMounts` 等 worker 规格时，同一 `runID` 内会被 Webhook 拒绝，必须通过 `rerun`（或递增 `spec.runID`）生效。
- 抢占后续训：训练代码需将 Checkpoint 写到 `sharedStorage`，按 `RESTART_COUNT` 恢复，并合理设置 `terminationGracePeriodSeconds`（默认 `30`，上限 `3600`）。

### 批量实验（`TrainTaskGroup`）与扩展基准（`BenchmarkSuite`）

- **`TrainTaskGroup`**：`spec.members`（显式成员列表）与 `spec.sweep`（`Grid` / `Random` 环境变量超参扫描，上限 `256`）二选一（CEL 校验互斥）；支持 `maxParallelism` 并发限流与 `suspend`。
- **`BenchmarkSuite`**：按 `workerCounts`（1–32 项，每项 1–256）升序依次创建子 `TrainTask`，解析 `nccl-tests` 的 `Avg bus bandwidth` 或结构化 JSON `metric` 对象（取最后一个可用值），按 `(当前值 / 当前 workers) / (基线值 / 基线 workers) × 100` 计算扩展效率；失败档位会自动删除重试。

### 示例清单索引

| 文件 | 用途 | 前置条件 |
| --- | --- | --- |
| [`examples/nccl-single-node.yaml`](examples/nccl-single-node.yaml) | 单机 8 卡 `all_reduce_perf` | 8 卡节点、`nccl-tests` 镜像 |
| [`examples/nccl-multi-node.yaml`](examples/nccl-multi-node.yaml) | 双机 16 卡跨节点 NCCL（内嵌 CUDA 源码，由 `make example-multi-node` 生成） | 两个 8 卡 RDMA 节点、`nccl-tests` 开发镜像 |
| [`examples/kueue/queues.yaml`](examples/kueue/queues.yaml) | 通用 GPU 队列参考（`kueue.x-k8s.io/v1beta2`，配额 32） | Kueue v0.20.2+ |
| [`examples/kueue/queues-gpu-small.yaml`](examples/kueue/queues-gpu-small.yaml) | 小配额 GPU 队列（配额 3，供验收 05 使用） | Kueue |
| [`examples/kueue/queues-cpu.yaml`](examples/kueue/queues-cpu.yaml) | CPU 队列（cpu 2 / memory 6Gi，供验收 06 使用） | Kueue |
| [`examples/kueue/kueue-wait-for-pods-ready.yaml`](examples/kueue/kueue-wait-for-pods-ready.yaml) | Kueue `waitForPodsReady` 配置参考 | Kueue |
| [`examples/verification/01-basic.yaml`](examples/verification/01-basic.yaml) – [`06-queue-cpu.yaml`](examples/verification/06-queue-cpu.yaml) | `make test-e2e` 配套验收场景（基础、重启、预算、超时、GPU/CPU 队列） | `01–04` 无额外依赖；`05–06` 需 Kueue |

## CRD 参考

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

## 状态机、Reason 与观测

### 阶段流转

```text
Queued → Starting → Running → Succeeded
   ↑         │          │  ├→ Recovering → (下一轮) Starting
   └─────────┴──────────┴──→ Failed / Stopped / Interrupted
```

- `Starting` 子步骤（`status.startingStep`）：`AllocatingResources` → `MountingStorage` → `PullingImage` → `StartingContainers`。
- `Recovering`：退避最长 60s，`status.round` 自增，`status.reason` 保留上一轮结束原因。

### 原因码（`status.reason` / `segments[].endReason`）

| 原因码 | 触发条件 | 消耗预算 | 走向 |
| --- | --- | --- | --- |
| `Succeeded` | `TrainJob` `Complete=True` | 无 | `Succeeded` |
| `ExitCode` | 容器非 0 退出（且节点健康） | `maxRestarts` | `Recovering` / `Failed(RestartsExhausted)` |
| `StartupCheckFailed` | 镜像拉取/配置错误，或准入后 15m 未全部 Running | `maxRestarts` | `Recovering` / `Failed(RestartsExhausted)` |
| `NodeFailure` | 节点不存在、NotReady、`Unknown` >1m、命中 `--unhealthy-node-conditions`/`--unhealthy-node-taints` 或 `NodeAffinity`/`Shutdown` | `maxNodeFailures` | `Recovering`（排除节点）/ `Interrupted(NodeFailuresExhausted)` |
| `Preempted` | Pod `Evicted`、Kueue 重新挂起、本轮 `TrainJob` 或健康节点 Pod 被删除 | `maxPreemptions` | `Recovering` / `Interrupted(PreemptionsExhausted)` |
| `MaxRuntimeExceeded` | `meteredSeconds` 达上限（或外部 `activeDeadlineSeconds` 到期） | 无 | `Failed` |
| `QueueTimeout` | 单次排队超 `queueTimeoutSeconds` | 无 | `Interrupted` |
| `UserStopped` | `suspend=true`、`desiredState=Stopped` 或 `stop` 注解 | 无 | `Stopped` |

### Conditions 与 Prometheus 指标

- `TrainTask` Conditions：`Queued`（`Admitted` / `NotAdmitted` / `QueueTimeout`）、`WorkersReady`（`AllRunning` / `Stopped`）、`Stopped`、`InstanceTypeReady`、`ModelMountsReady`。
- `TrainTaskGroup` / `BenchmarkSuite` Condition：`Ready`。
- Prometheus 指标（端口 `8443`，默认 HTTPS+鉴权）：`trainjob_round_terminations_total{reason}`、`trainjob_task_terminal_total{phase,reason}`、`trainjob_tasks{phase}`、`trainjob_active_gpus`、`trainjob_excluded_nodes`、`trainjob_task_metered_seconds{namespace,name,run_id}`、`trainjob_task_metered_gpu_seconds{namespace,name,run_id}`。
- 只读看板（端口 `8082`）：`/`、`/api/tasks`、`/healthz`。

## 安全与权限边界

- **命名空间隔离与 RBAC**：能够创建 `TrainTask` 的用户等价于能在该命名空间运行任意容器并挂载同命名空间 PVC。`config/rbac/traintask_{admin,editor,viewer}_role.yaml` 提供参考用户角色；`trainjob` Operator 本身拥有集群范围权限，但 ClusterRole **不包含 `secrets`**，不会读取 Secret 内容。
- **凭据安全**：`envFrom` 引用的 Secret 由 kubelet 在启动 Pod 时注入；切勿将凭据明文写入 `spec.env`。
- **Worker 安全**：Operator 不为 worker Pod 设置 `privileged`；启用 RDMA 时需使用 `hostNetwork`，与 Pod Security `restricted` 冲突，需为训练命名空间放宽策略；建议配置 `controller.workerServiceAccount` 为最小权限账号。
- **看板与 Webhook**：只读看板**无内置鉴权**且展示全集群任务摘要，生产环境勿直接暴露公网，应在 Ingress 层加认证或使用 `port-forward`。Webhook 默认 `failurePolicy: Ignore` 以防阻塞任务创建，强校验场景可改为 `Fail`。

## 部署与配置

### 前置条件

1. Kubernetes ≥ 1.28，已安装 **Kubeflow Trainer v2** 与 **JobSet**。
2. 如需成组排队，安装 **Kueue**（已验证 v0.20.2，`kueue.x-k8s.io/v1beta2`）并在 `integrations.frameworks` 启用 `trainer.kubeflow.org/trainjob`。
3. 默认启用 Webhook 证书与看板 TLS（依赖 **cert-manager** 与名为 `selfsigned-cluster-issuer` 的 `ClusterIssuer`）。

### 安装 `trainjob`

```bash
helm upgrade --install trainjob oci://ghcr.io/scclabs/charts/trainjob \
  --namespace trainjob-system --create-namespace \
  --set ingress.host=trainjob.example.com
```

集群无 cert-manager 时：

```bash
helm upgrade --install trainjob oci://ghcr.io/scclabs/charts/trainjob \
  --namespace trainjob-system --create-namespace \
  --set webhook.enabled=false --set ingress.enabled=false
```

`charts/trainjob/values.yaml` 核心参数：

| Key | 默认值 | 说明 |
| --- | --- | --- |
| `replicaCount` / `leaderElection` | `2` / `true` | 控制器副本与选主；所有副本提供看板 |
| `controller.gpuNodeLabel` / `gpuTolerationKeys` | `nvidia.com/gpu.product` / `nvidia.com/gpu` | GPU 型号标签与容忍污点 |
| `controller.sharedMemoryRatio` | `0.5` | `/dev/shm` 占内存上限比例 |
| `controller.workerServiceAccount` | `""` | worker Pod ServiceAccount |
| `controller.defaultQueueName` | `""` | 全局默认 LocalQueue；留空不走 Kueue |
| `controller.rdmaResourceName` / `rdmaPerWorker` | `rdma/hca` / `1` | RDMA 扩展资源名与每 worker 数量 |
| `controller.defaultMasterPort` | `29500` | 默认 `MASTER_PORT` |
| `controller.defaultTTLSecondsAfterFinished` | `-1` | 完成后清理底层对象的默认 TTL（`-1` 禁用） |
| `controller.unhealthyNodeConditions` / `unhealthyNodeTaints` | `""` | 确认硬件故障的节点 Condition / 污点（如 `scclabs.dev/node-unhealthy`） |
| `ui.enabled` / `ui.port` | `true` / `8082` | 只读看板 |
| `metrics.enabled` / `metrics.secure` / `metrics.port` | `true` / `true` / `8443` | Prometheus 指标 |
| `webhook.enabled` / `webhook.failurePolicy` | `true` / `Ignore` | 准入校验 Webhook |
| `crds.install` / `crds.keep` | `true` / `true` | 安装/升级 CRD，`helm uninstall` 默认保留 CRD |
| `ingress.enabled` / `host` / `tls.enabled` | `true` / `trainjob.scclabs.dev` / `true` | 看板 Ingress |

卸载时若需连同 CRD 一起删除，需手动执行 `kubectl delete crd traintasks.trainjob.scclabs.dev traintaskgroups.trainjob.scclabs.dev benchmarksuites.trainjob.scclabs.dev`（或安装时设 `crds.keep=false`）。

### 安装独立组件 `nodehealth`

`trainjob` 对 `nodes` 仅保留只读权限。节点的自动隔离、疑似故障聚合与主动诊断压测由独立的 `nodehealth` 控制器（`charts/nodehealth/`）完成：

```bash
helm upgrade --install nodehealth ./charts/nodehealth \
  --namespace nodehealth-system --create-namespace
```

> **前提**：`nodehealth` 只消费 `NodeReport`，本仓库不会自动创建它。`Suspected` 报告需由 NPD/DCGM 适配器、运维脚本或用户提交（见下方示例）；`taskRef` 是聚合去重键，同一 `taskRef` 只计一个任务。P1 的 `unhealthyConditions` 同样要求节点上已由 NPD/DCGM 写入对应 Condition，否则不会触发。

- **确定性隔离**：监听 `controller.unhealthyConditions`（默认 `GPUXidError=True,RDMALinkDown=True,GPUHealthy=False`），在不超过 `maxUnhealthyPercent`（默认 `5%`，小集群保底 `maxUnhealthyMin: 1`）时打上 `scclabs.dev/node-unhealthy=true:NoSchedule`。
- **疑似聚合与主动诊断**：同一节点在 `aggregationWindow`（默认 `30m`）内收到至少 `minDistinctTasks`（默认 `2`）个不同任务的 `Suspected` `NodeReport` 时，打临时污点 `scclabs.dev/node-suspected=true:NoSchedule` 并绕开 Kueue 启动诊断 Job。**必须设置 `controller.diagnosticImage`**；未设置时报告停在 `Pending`，节点不会被打污点。诊断结果以 `minMetricValue` 判定（默认 `0`，只看 Job 退出码），不达标则升级为永久隔离。
- **Confirmed 快捷路径**：`severity: Confirmed` 且 `skipDiagnostic: true`（或未配置 `diagnosticImage`）时，预算内直接永久隔离，不跑诊断。
- **与 `trainjob` 联动**：在 `trainjob` values 中配置 `controller.unhealthyNodeTaints: "scclabs.dev/node-unhealthy"`（勿配 `node-suspected`）。同时建议在 Kueue 开启 `waitForPodsReady`（参见 [`examples/kueue/kueue-wait-for-pods-ready.yaml`](examples/kueue/kueue-wait-for-pods-ready.yaml)），使因节点隔离无法调度的成组任务超时退回队列。

一个 `Suspected` 报告的最小示例（`NodeReport` 是集群级资源）：

```yaml
apiVersion: nodehealth.scclabs.dev/v1alpha1
kind: NodeReport
metadata:
  name: gpu-node-1-nccl-timeout
spec:
  nodeName: gpu-node-1
  severity: Suspected
  source: user
  taskRef: team-a/llama-finetune
  reason: NCCLTimeout
  evidence: "NCCL watchdog timeout at step 1200"
```

```bash
kubectl apply -f nodereport.yaml
kubectl get nodereports   # 短名 nr
```


## 运维与排障

### 常用检查命令

```bash
kubectl -n trainjob-system rollout status deploy/trainjob
kubectl -n trainjob-system get lease trainjob.scclabs.dev
kubectl -n trainjob-system logs deploy/trainjob --tail=200
kubectl -n <ns> get traintask <name> -o yaml
kubectl -n <ns> describe traintask <name>
kubectl -n <ns> get trainingruntimes,trainjobs,pods -l trainjob.scclabs.dev/task=<name> -o wide
kubectl -n trainjob-system port-forward svc/trainjob-ui 8082:80
```

### 常见故障速查

- **一直停在 `Queued`**：确认 `kueue.x-k8s.io/queue-name`（或 `spec.queueName` / `defaultQueueName`）指向同命名空间存在的 `LocalQueue`，Kueue 已启用 `trainer.kubeflow.org/trainjob` 集成且 ClusterQueue 配额足够放下全部 worker。`Queued` 阶段无 Pod 属正常现象。
- **卡在 `Starting` / `StartupCheckFailed`**：查看 `status.startingStep`（`AllocatingResources` 查 GPU/调度约束、`MountingStorage` 查 RWX PVC 与 `envFrom`、`PullingImage` 查镜像与 `imagePullSecrets`、`StartingContainers` 查容器日志）。准入后 15 分钟未全部 Running 触发 `StartupCheckFailed`。
- **`Failed (RestartsExhausted)`**：查看 `status.lastFailureSummary` 与 `status.segments[].endReason`。失败轮次底层对象会在落库后清理，需结合日志采集系统排查；修复后通过 `rerun` 开新运行。
- **节点被排除（`excludedNodes`）**：检查节点 `Ready` 状态及 `--unhealthy-node-conditions` / `--unhealthy-node-taints` 命中情况；节点恢复后可通过 `continue` 清空排除列表（最多保留 8 台）。
- **动作注解无效**：确认 `action` 值中的 `<id>` 每次唯一且不同于 `applied-action`，动词仅支持 `stop`、`continue`、`rerun`。
- **挂起在 `InstanceTypeReady=False` / `ModelMountsReady=False`**：检查对应 `InstanceType` / `ModelCache` 是否存在且就绪，或挂载路径是否与 `sharedStorage`/`/dev/shm` 冲突；条件恢复后自动继续。
- **编辑被 Webhook 拒绝**：同一 `runID` 内 worker 规格不可变，需递增 `spec.runID` 或执行 `rerun`。

## 开发、测试与发布

```text
cmd/main.go                    trainjob 控制器入口（3 个 Reconciler + UI + Webhook）
cmd/nodehealth/main.go         nodehealth 控制器入口
api/v1alpha1/                  TrainTask、TrainTaskGroup、BenchmarkSuite Schema
api/nodehealth/v1alpha1/       NodeReport Schema
internal/controller/           TrainTask / TrainTaskGroup / BenchmarkSuite 调谐器
internal/nodehealth/           节点健康隔离与诊断调谐器
internal/render/               TrainingRuntime / TrainJob 渲染与 InstanceType 展开
internal/webhook/v1alpha1/     TrainTask 准入校验
internal/ui/ & internal/metrics/  只读看板与 Prometheus Collector
charts/trainjob/ & charts/nodehealth/  Helm Charts
```

常用命令：

```bash
make manifests generate fmt vet  # 生成 CRD/RBAC（含 sync-helm-crd/rbac）与 DeepCopy
make test                        # 单元测试（fake client）
make test-contract               # envtest 契约测试（真实 apiserver + Trainer CRD）
make lint                        # golangci-lint（若本机 Go 高于 go.mod，用 GOTOOLCHAIN=go1.27.0 bin/golangci-lint run）
make helm-lint                   # 校验并渲染 charts/trainjob 与 charts/nodehealth
make build                       # 编译 bin/manager 与 bin/nodehealth
make test-e2e                    # 针对 KUBECONFIG 集群跑 examples/verification 验收
```

发布：推送 `v<major>.<minor>.<patch>` 标签触发 `.github/workflows/release.yml` 构建多架构镜像（`ghcr.io/scclabs/trainjob`、`ghcr.io/scclabs/nodehealth`）并推送 Helm Chart。

## 许可

Apache-2.0
