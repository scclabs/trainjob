# TrainJob

训练任务 Operator。TrainJob 以 **Kubeflow Trainer v2** 为执行底座，把整任务排队与成组
调度交给 **Kueue**，在两者之上补齐训练平台需要的语义：自动重启与抢占重排、节点隔离、
按运行段落计量、最长运行时长、停止/继续/重跑，以及一个只读看板。

```text
TrainTask (trainjob.scclabs.dev/v1alpha1)
   │  本仓库的 operator：预算 / 计量 / 生命周期；TrainJob 打队列标签并以 suspend 创建
   ▼
TrainingRuntime + TrainJob  (trainer.kubeflow.org/v1alpha1)
   │  Kueue：配额足够时整任务准入并 unsuspend；不装则直接调度
   │  Kubeflow Trainer 控制器
   ▼
JobSet → Job → Pod(node × N)
```

Operator 自己渲染每一轮的 `TrainingRuntime`（而不是复用它人写的 runtime），因此 pod 规格
完全可控：`hostNetwork`、`rdma/hca`、`/dev/shm`、存储挂载、环境变量、亲和性与容忍都在
模板里一次写清；`TrainJob` 只引用这一轮的 runtime。JobSet 的 `failurePolicy.maxRestarts`
固定为 0 —— 重启账本归 operator 所有，operator 从不自作主张重启。

## 功能

| 能力 | 实现位置 |
| --- | --- |
| 排队与整任务成组调度（同批次进出） | 交给 Kueue：`TrainJob` 打 `kueue.x-k8s.io/queue-name` 标签并以 `spec.suspend: true` 创建，Kueue 在 LocalQueue 配额足够时整任务 unsuspend |
| 队列选择 | 全局默认 `--default-queue-name`（Helm `controller.defaultQueueName`），单任务用 `spec.queueName` 覆盖；`none` 表示该任务跳过 Kueue，两者都为空则整站不走 Kueue |
| 排队超时（默认 24h） | `spec.faultTolerance.queueTimeoutSeconds` → `Interrupted/QueueTimeout`；operator 删除仍挂起的 `TrainJob` |
| 自动重启（默认 10 次，0–100） | `restartCount` / `maxRestarts`，每轮新建 `TrainingRuntime`+`TrainJob`，RUN_ID 不变 |
| 抢占重排（默认 40 次） | `preemptionCount`：operator 删掉当前轮 `TrainJob` 即计一次，不消耗用户重启预算 |
| 节点故障隔离（≤8 台 FIFO，默认 20 次） | `status.excludedNodes` → 下一轮 `nodeAffinity` 的 `hostname NotIn`；`nodeFailureCount` / `maxNodeFailures` 独立计数，不消耗用户重启预算；可用 `--unhealthy-node-conditions` / `--unhealthy-node-taints` 接入 NPD/DCGM 等健康信号 |
| 失败输出摘要 | worker 使用 `FallbackToLogsOnError`，最先失败容器的退出输出（≤2KB）写入 `status.lastFailureSummary` |
| 启动失败判定 | 镜像拉取/配置错误 + 准入后 15 分钟启动超时（排队时长不计入），均计入重启预算 |
| 按段落计量 | `status.segments[]`：从所有 worker Running 到本轮结束，记录该段时长与节点/GPU 数，并汇总 `meteredSeconds` 与 `meteredGPUSeconds` |
| 最长运行时长（60 秒–720h，默认 168h） | 按**计量时长**累计判定，超时 `Failed/MaxRuntimeExceeded` |
| 停止 / 继续 / 重跑 | `spec.desiredState`，或注解 `trainjob.scclabs.dev/action=stop\|continue\|rerun=<id>` |
| `/dev/shm` 为内存的 50% | `--shared-memory-ratio`（默认 0.5），Memory emptyDir 挂到 `/dev/shm` |
| 多机 + 8 卡自动 RoCE | worker>1 且每 worker ≥8 卡时自动 `hostNetwork` + `rdma/hca`（可通过 `spec.rdma` 与 `--rdma-resource-name`/`--rdma-per-worker` 覆盖） |
| Pod 配置与清理 | 支持 `workingDir`、`imagePullSecrets`、`envFrom`、`masterPort`、`terminationGracePeriodSeconds`、`ttlSecondsAfterFinished` |
| Workspace 与规格联动 | 支持 `spec.instanceType` 注入 `workspace.scclabs.dev/instance-type` 并透传 `workspace.scclabs.dev/*` 与 `kueue.x-k8s.io/*` 元数据 |
| 机型目录复用 | `spec.instanceTypeRef` 引用 Workspace 的 cluster-scoped `InstanceType`，在内存中展开 CPU/内存/GPU 数/卡型、nodeSelector、toleration 与 RDMA（显式调度字段优先），`status.instanceType` 回写生效机型；引用失效时任务挂起在 `InstanceTypeReady=False/InstanceTypeUnavailable`，不渲染错误规格的 worker |
| 模型缓存直挂 | `spec.modelMounts[]` 直接引用 `ModelCache`，算子把 `status.mountSpec` 的 claim/subPath 解析成只读 worker 挂载（默认 `/models/<cache>`），`status.modelMounts` 回写实际挂载坐标；缓存未就绪时任务挂起在 `ModelMountsReady=False/ModelCacheNotReady` |
| 批量实验 (`TrainTaskGroup`) | 支持显式 `members` 或 `Grid` / `Random` 超参 `sweep`（上限 256 组），支持 `maxParallelism` 并发限流与 `suspend` |
| 扩展基准测试 (`BenchmarkSuite`) | 依次遍历多节点 `workerCounts` 创建 `TrainTask`、解析 `nccl-tests` / JSON 指标并计算扩展效率 |
| 观测与指标 | `status.workers[]`、`status.conditions`、K8s Events、`/api/tasks` 看板与 Prometheus 指标（`trainjob_tasks`、`trainjob_active_gpus` 等） |

多机时注入的环境变量：`NNODES`、`NODE_RANK`（取自 Job 的 `job-completion-index`）、
`MASTER_ADDR`（`<jobset>-node-0-0.<jobset>`，由 JobSet 的 headless Service 解析）、
`MASTER_PORT`、`TASK_ID`、`RUN_ID`、`RESTART_COUNT`，以及 Trainer 注入的 `PET_*`。
这些名字对用户保留，webhook 会拒绝覆盖它们的同名 env。

## 文档

- [使用指南](docs/user-guide.md)：按场景说明挂载数据、密钥、队列、批量实验与基准测试。
- [安全与权限](docs/security.md)：operator 与用户的权限边界、凭据路径、看板与指标的暴露面。
- [已知限制](docs/known-limitations.md)：文档与代码的偏差、未修复的缺陷、尚未验证的能力。
- [设计决策](docs/design-decisions.md)：关键取舍与代码体现；理由未记录的条目已标明。
- [架构说明](docs/architecture.md)：轮次模型、调谐骨架、阶段机、预算与计量规则。
- [CRD 参考](docs/crd-reference.md)：TrainTask、TrainTaskGroup、BenchmarkSuite 的字段、默认值与约束。
- [Reason 与状态参考](docs/reasons.md)：阶段、原因码、Condition、Event 与 Prometheus 指标。
- [运维手册](docs/operations.md)：版本依赖、安装与升级回滚、指标与告警建议。
- [排障手册](docs/troubleshooting.md)：按现象组织的排查步骤。
- [示例索引](examples/README.md)：示例 TrainTask、Kueue 队列参考配置与各自的前置条件、验证状态。
- [验收场景](examples/verification/README.md)：端到端验收用例与期望结果。

## 安装

```bash
helm install trainjob oci://ghcr.io/scclabs/charts/trainjob \
  --namespace trainjob-system --create-namespace \
  --set ingress.host=trainjob.scclabs.dev
```

前置条件：集群里装好 **Kubeflow Trainer v2**（提供 `TrainingRuntime` / `TrainJob` CRD）
与 **JobSet**。需要排队与成组调度时装 **Kueue**，并在 Kueue 配置的
`integrations.frameworks` 中开启 `trainer.kubeflow.org/trainjob`（Kueue 内置的 Trainer v2
集成）。已在 Kueue **v0.20.2** 上验证：该版本 Kueue 的 CRD 只 serve
`kueue.x-k8s.io/v1beta2`（`v1beta1` 已不 serve），`examples/kueue/queues.yaml` 也使用
v1beta2；更早的 Kueue 版本未验证。不装 Kueue 也能用 —— 任务的 `TrainJob` 直接以
unsuspended 创建，由调度器排队，但没有配额与整任务准入。

主要 values：

| Key | 默认值 | 说明 |
| --- | --- | --- |
| `image.repository` / `image.tag` | `ghcr.io/scclabs/trainjob` / Chart appVersion | 控制器镜像 |
| `replicaCount` | `2` | 多副本 + leader election，看板由所有副本提供 |
| `controller.gpuNodeLabel` | `nvidia.com/gpu.product` | GPU 型号所在的节点标签 |
| `controller.gpuTolerationKeys` | `nvidia.com/gpu` | worker 容忍的污点 key |
| `controller.sharedMemoryRatio` | `0.5` | `/dev/shm` 占内存比例 |
| `controller.defaultQueueName` | `""` | 默认 Kueue LocalQueue；留空表示默认不走 Kueue |
| `controller.rdmaResourceName` / `rdmaPerWorker` | `rdma/hca` / `1` | RDMA 扩展资源名与每 worker 数量 |
| `controller.defaultMasterPort` | `29500` | 默认 `MASTER_PORT` |
| `controller.defaultTTLSecondsAfterFinished` | `-1` | 完成后清理底层轮次资源的默认 TTL（秒）；负数禁用 |
| `controller.unhealthyNodeConditions` | `""` | 额外判定节点故障的 NodeCondition，逗号分隔，`Type`（True 即故障）或 `Type=False` |
| `controller.unhealthyNodeTaints` | `""` | 额外判定节点故障的污点，逗号分隔，`key` 或 `key=value` |
| `webhook.enabled` | `true` | TrainTask 校验（默认 `failurePolicy: Ignore`，不会阻塞创建） |
| `webhook.certManager.enabled` | `true` | 用 cert-manager 签发 Webhook 证书并注入 CA |
| `ingress.enabled` | `true` | 创建看板 Ingress（还需 `ui.enabled` 与 ingress controller） |
| `ingress.host` / `ingress.tls.enabled` | `trainjob.scclabs.dev` / `true` | 看板入口；TLS 证书默认由 cert-manager 签发 |
| `crds.install` | `true` | 随 release 安装并升级 CRD |
| `crds.keep` | `true` | `helm uninstall` 时保留 CRD（见「卸载」） |

### 没有 cert-manager 时

chart 默认 `webhook.certManager.enabled=true`、`ingress.tls.enabled=true`。前者渲染
`cert-manager.io/v1` 的 `Certificate`，并用 `cert-manager.io/inject-ca-from` 注解给
ValidatingWebhookConfiguration 注入 CA；后者给 Ingress 打 `cert-manager.io/issuer-*` 注解
并引用 `trainjob-tls` secret。两者都要求集群已装 cert-manager，且存在 values 引用的
`selfsigned-cluster-issuer` ClusterIssuer（chart 只创建 `Certificate`，不创建 ClusterIssuer）。

集群没有 cert-manager 时，安装时关掉这两条路径：

```bash
helm install trainjob oci://ghcr.io/scclabs/charts/trainjob \
  --namespace trainjob-system --create-namespace \
  --set webhook.enabled=false --set ingress.enabled=false
```

后果：

- **没有准入 Webhook**：TrainTask 不再校验 env 名、保留变量与挂载路径，也不再阻止在同一
  `runID` 下修改 `image` / `command`，非法 spec 要到调谐阶段才暴露。Webhook 默认
  `failurePolicy: Ignore`，所以即使保留 Webhook 而证书不可用，创建也不会被阻塞，只是校验被跳过。
- **没有 Ingress**：看板改用 port-forward；也可以在集群有 ingress controller 时保留 Ingress
  并关掉 TLS（`--set ingress.tls.enabled=false`）：

  ```bash
  kubectl -n trainjob-system port-forward svc/trainjob-ui 8082:80
  ```

### 队列（Kueue）

`ResourceFlavor` / `ClusterQueue` / `LocalQueue` 由集群管理员创建，本仓库不提供它们的模板 ——
operator 只把队列名写进 `TrainJob` 的 `kueue.x-k8s.io/queue-name` 标签并以 suspend 创建，
准入与成组放行由 Kueue 完成。管理员参考 `examples/kueue/queues.yaml`：

```bash
kubectl apply -f examples/kueue/queues.yaml
```

然后在任务里引用队列（或设全局默认 `--set controller.defaultQueueName=gpu`）：

```yaml
spec:
  queueName: gpu   # 本命名空间里的 LocalQueue
```

- 全局默认与 `spec.queueName` 都为空：不走 Kueue，`TrainJob` 直接启动；
- `spec.queueName` 覆盖全局默认，值 `none` 表示该任务跳过 Kueue；
- 队列名必须是任务所在命名空间的 `LocalQueue`，写错时 Kueue 不会准入，任务停在 `Queued`
  直到 `queueTimeoutSeconds` 超时（`Interrupted/QueueTimeout`）；
- 配额放不下**整个** `TrainJob` 时不会部分放行 —— 这就是成组调度；
- 准入后排队时长清零，`Starting` 的 15 分钟启动超时从准入开始计；
- Kueue 抢占（把已准入的 `TrainJob` 重新 suspend）按**抢占**计：走抢占预算
  （`maxPreemptions`），不消耗用户的重启预算，下一轮重新排队。

## 卸载

`crds.keep` 默认为 `true`，chart 会给 3 个 CRD（`traintasks`、`traintaskgroups`、
`benchmarksuites`，组 `trainjob.scclabs.dev`）打上 `helm.sh/resource-policy: keep`，
因此 `helm uninstall` **不会删除 CRD**，它们连同 TrainTask / TrainTaskGroup / BenchmarkSuite
数据一起保留。确认不再需要这些数据时手动删除：

```bash
helm uninstall trainjob -n trainjob-system
kubectl delete crd \
  traintasks.trainjob.scclabs.dev \
  traintaskgroups.trainjob.scclabs.dev \
  benchmarksuites.trainjob.scclabs.dev
```

删除 CRD 会连带删除集群上**所有命名空间**中的这三类对象，删除前先导出要保留的 spec。
若希望卸载时连数据一起清掉，可在安装时 `--set crds.keep=false`。

## 使用

```bash
kubectl create namespace trainjob-demo
kubectl apply -n trainjob-demo -f examples/nccl-single-node.yaml
kubectl -n trainjob-demo get traintasks -w
```

一个最小任务：

```yaml
apiVersion: trainjob.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: hello
spec:
  image: busybox:1.36
  command: ["echo hello from ${NODE_RANK}/${NNODES}"]
  workers: 2
  resources: { gpusPerWorker: 0, cpu: "2", memory: 4Gi }
```

操作：

```bash
kubectl annotate traintask hello trainjob.scclabs.dev/action=stop=$(date +%s)
kubectl annotate traintask hello trainjob.scclabs.dev/action=continue=$(date +%s)
kubectl annotate traintask hello trainjob.scclabs.dev/action=rerun=$(date +%s)
kubectl -n default patch traintask hello --type=merge -p '{"spec":{"desiredState":"Stopped"}}'
```

`examples/` 下还有两个 NCCL 基准：

- `nccl-single-node.yaml`：单机 8 卡 `all_reduce_perf`；
- `nccl-multi-node.yaml`：双机 16 卡跨节点 all-reduce（内嵌 CUDA 源码，用 `MASTER_ADDR`
  做 rendezvous，不依赖 MPI/SSH）。由 `make example-multi-node` 从
  `examples/multi-node-allreduce.cu` 生成。

## 状态与阶段

```
Queued → Starting → Running → Succeeded
   ↑         │          │  ├→ Recovering → (下一轮) Starting
   └─────────┴──────────┴──→ Failed / Stopped / Interrupted
```

- `Queued` 表示等待 Kueue 准入（`TrainJob` 处于 suspend）；准入后进入 `Starting`；
- `Starting` 附带子步骤：`AllocatingResources` → `MountingStorage` → `PullingImage` → `StartingContainers`；
- `Recovering` 表示本轮已结束、等待下一轮（启动退避最长 60s），`status.round` 自增；
- 终态为 `Succeeded` / `Failed` / `Stopped` / `Interrupted`；`continue` 可从终态续跑，
  `rerun` 让 `spec.runID` +1 重新开跑。

### 机型引用（`spec.instanceTypeRef`）

```yaml
spec:
  instanceTypeRef: h100-8x        # workspace.scclabs.dev/v1alpha1 中集群级 InstanceType
  nodeSelector:                   # 与机型约束取并集，同名 key 以显式声明为准
    topology.kubernetes.io/zone: zone-a
```

- 机型胜出 `resources`（cpu/memory/gpusPerWorker）与 `gpuType`；`rdma: true` 仅在未显式声明 `spec.rdma` 时生效；
- 仅内存展开，不回写 `spec`；`status.instanceType` 记录本轮实际生效的机型，worker Pod 打 `workspace.scclabs.dev/instance-type` 标签（`spec.instanceType` 优先）；
- `instanceTypeRef` 与其它 worker 规格一样，只能通过重跑（递增 `spec.runID`）修改；
- 引用无法解析（机型不存在或未安装 workspace API）时任务不推进、不创建 `TrainingRuntime`，附 `InstanceTypeReady=False / InstanceTypeUnavailable` 条件；机型就绪后自动继续。

### 模型缓存（`spec.modelMounts`）

```yaml
spec:
  modelMounts:
    - modelCache: qwen2-bf16-cache   # 同命名空间的 ModelCache
      mountPath: /models/qwen2       # 省略则挂在 /models/<modelCache>
```

- 只读挂载 `ModelCache.status.mountSpec.claimName` + `subPath`（共享文件系统缓存未渲染 mountSpec 时回退 `spec.sharedFilesystem.pvcName`）；
- 展开只在内存中进行，存储的 spec 保持用户提交的内容，`status.modelMounts` 记录实际挂载坐标；
- 缓存尚无 claim（`WarmingUp` 等）或 ModelHub 未安装时任务挂起，附 `ModelMountsReady=False` 条件；`modelMounts` 与 `sharedStorage`、`publicData` 或另一个 `modelMounts` 的路径相等或互相嵌套（如 `/models` 与 `/models/qwen2`）时以 `MountPathConflict` 挂起，与 claim 是否相同无关；与 `/dev/shm` 重叠时以 `InvalidMountPath` 挂起；
- 与其它 worker 规格一样，`modelMounts` 只能通过重跑修改。

只读看板：`/`（任务表、阶段、规模、重启/抢占、节点、计量），`/api/tasks`（同一份数据的 JSON），
`/healthz`。

## 开发

```bash
make manifests generate   # CRD / RBAC / deepcopy
make test                 # 单元测试（fake client，不需要 etcd）
make run                  # 用当前 kubeconfig 跑在本机
make docker-buildx IMG=ghcr.io/<owner>/trainjob:dev PLATFORMS=linux/amd64,linux/arm64
helm template tp charts/trainjob --namespace trainjob-system
```

测试分三层：`make test` 的单元测试（`internal/render` 与 `internal/controller`，fake client）、`make test-contract`（envtest，校验 CRD 与渲染产物是否通过真实 Trainer CRD，不启动控制器），以及 `KUBECONFIG=... make test-e2e` 的验收场景（见 `examples/verification/README.md`，需真实集群）。

单元测试的覆盖：`internal/render` 校验渲染出的 pod/runtime 规格（RDMA、`/dev/shm`、环境变量、
亲和性、存储、命令），`internal/controller` 用 fake client 跑状态机（抢占计数、预算耗尽、
计量与最长运行时长、Kueue 排队与准入（suspend 语义）、排队超时、节点隔离（FIFO 淘汰）、停止/继续/重跑）。

## 许可

Apache-2.0
