# 排障手册

本文按现象组织。每个场景给出：先看什么、可能的原因、如何确认、怎么处理。

原因码与条件的含义见 [Reason 与状态参考](reasons.md)，预算与状态转移规则见 [架构说明](architecture.md)。

## 0. 通用诊断步骤

下面的命令中，`NS` 为任务所在命名空间，`NAME` 为 TrainTask 名。

```bash
# 1. 任务当前状态：phase、reason、message、预算、条件
kubectl -n NS get traintask NAME -o yaml

# 2. 事件（控制器发出的 Queued、RoundFailed、NodeExcluded 等）
kubectl -n NS describe traintask NAME

# 3. 本任务的所有底层对象（每轮一对 TrainingRuntime + TrainJob）
kubectl -n NS get trainingruntimes,trainjobs -l trainjob.scclabs.dev/task=NAME

# 4. worker Pod
kubectl -n NS get pods -l trainjob.scclabs.dev/task=NAME -o wide

# 5. 控制器日志（Deployment 名取决于 Helm release，默认为 trainjob）
kubectl -n trainjob-system logs deploy/trainjob --tail=200
```

看状态时先看三个字段：`status.phase`、`status.reason`、`status.message`。`message` 是中文的人类可读说明，通常直接指出了原因。

## 1. 任务一直停在 Queued

**先看**：`status.queuedSince` 距今多久；`Queued` 条件的 message；`describe` 中的事件。

| 可能原因 | 如何确认 | 处理 |
| --- | --- | --- |
| LocalQueue 名写错，或不在本命名空间 | `kubectl -n NS get localqueue`；`spec.queueName` 或全局 `defaultQueueName` 是否与之一致 | 修正 `queueName`。注意：队列名必须是本命名空间的 LocalQueue，写错时 Kueue 不会准入，任务会一直等到超时 |
| Kueue 未安装，或未开启 Trainer 集成 | Kueue 配置的 `integrations.frameworks` 中是否含 `trainer.kubeflow.org/trainjob` | 在 Kueue 配置中开启该集成 |
| 配额不足 | `kubectl -n NS get workloads` 查看等待原因；ClusterQueue 的 `nominalQuota` | 等待释放，或增加配额。配额放不下整个 TrainJob 时不会部分放行，这是成组调度的设计 |
| 任务不需要排队，却设置了默认队列 | `spec.queueName` 为空，全局默认非空 | 设 `queueName: none` 跳过 Kueue |
| 队列已超时 | `status.phase` 已是 `Interrupted`，`reason=QueueTimeout` | 见第 2 节 |

**确认 TrainJob 是否真的被挂起**：

```bash
kubectl -n NS get trainjobs -l trainjob.scclabs.dev/task=NAME \
  -o custom-columns=NAME:.metadata.name,SUSPEND:.spec.suspend,QUEUE:.metadata.labels.kueue\\.x-k8s\\.io/queue-name
```

`SUSPEND=true` 且 `QUEUE` 有值，说明任务在 Kueue 中等待，属于正常排队。

**注意**：Kueue 挂起的 TrainJob 不会产生 Pod，所以“没有 Pod”本身不是错误。

## 2. 排队超时（`Interrupted`，`QueueTimeout`）

默认 `queueTimeoutSeconds` 为 86400（24h）。超过后任务进入 `Interrupted`，本轮对象被删除，不会自动重试。

**处理**：

- 确认队列或配额是否在预期时间内能放行。
- 若需要继续等待，可以用 `continue` 重新排队。`continue` 会重置预算，并使用同一 `runID`。

```bash
kubectl -n NS annotate traintask NAME trainjob.scclabs.dev/action=continue=$(date +%s) --overwrite
```

- 若任务可以接受更长的等待，调大 `faultTolerance.queueTimeoutSeconds`，然后 `continue`。

## 3. 任务停在 Starting，或 `StartupCheckFailed`

**先看**：`status.startingStep`，以及 Pod 的状态。

| `startingStep` | 常见原因 | 确认 |
| --- | --- | --- |
| `AllocatingResources` | 节点资源或 GPU 不够，Pod 调度失败（`Unschedulable`） | `kubectl -n NS describe pod <pod>` 的 Events；检查 `gpuType`、`nodeSelector`、`tolerations`、`instanceTypeRef` 是否与节点匹配 |
| `MountingStorage` | PVC 未绑定、挂载或 SubPath 错误，或 ConfigMap、Secret 缺失（`CreateContainerConfigError`） | `kubectl -n NS get pvc`；检查 `sharedStorage`、`envFrom` 引用的对象是否存在 |
| `PullingImage` | 镜像不存在、标签错误或无权限（`ErrImagePull`、`ImagePullBackOff`） | 检查 `image`；私有镜像需要在 `imagePullSecrets` 中引用同命名空间的 Secret |
| `StartingContainers` | 容器启动后未进入 Running | `kubectl -n NS logs <pod>`；若超时仍未启动，见下 |

**启动超时**：从准入起算，超过 15 分钟仍未全部 Running，记为 `StartupCheckFailed`，计入**重启**预算。排队时间不计入。

镜像拉取类失败会立即记为 `StartupCheckFailed`，不会等 15 分钟。

## 4. 任务反复失败，最终 `Failed`（`RestartsExhausted`）

**先看**：`status.restartCount` 与 `maxRestarts`；`status.segments[]` 中每段的 `endReason`。

```bash
kubectl -n NS get traintask NAME \
  -o jsonpath='{range .status.segments[*]}{.round} {.endReason} {.meteredSeconds}{"\n"}{end}'
```

| `endReason` | 含义 | 下一步 |
| --- | --- | --- |
| `ExitCode` | 训练进程退出码非 0 | 失败轮的对象在记录结果后**立即删除**（`finishRound` → `deleteRound`），因此失败 Pod 的日志无法事后再取。排查需要依赖日志采集系统，或在训练进程内把日志写到持久化存储。修复后用 `rerun` 重新开跑 |
| `StartupCheckFailed` | 启动失败 | 见第 3 节 |
| `NodeFailure` | 节点故障，节点已被排除 | 见第 6 节 |

**处理**：

- 修复代码或配置后，使用 `rerun` 开始新运行（`runID` 加 1，计数清零）。
- 若只想再试一次而不改动规格，使用 `continue`（同一 `runID`，预算重置）。

`rerun` 之前需要知道：修改 `image`、`command`、`workers`、`resources`、`env` 等字段只能通过 `rerun` 生效，直接 `continue` 不能修改它们。

```bash
kubectl -n NS annotate traintask NAME trainjob.scclabs.dev/action=rerun=$(date +%s) --overwrite
```

## 5. 反复被抢占，最终 `Interrupted`（`PreemptionsExhausted`）

**先看**：`status.preemptionCount` 与 `maxPreemptions`（默认 40）。

抢占类结束包括：

- Kueue 把已准入的 TrainJob 重新挂起（Kueue 收回配额，原因可能是更高优先级的任务）；
- Pod 被 `Evicted`；
- 本轮 TrainJob 被平台删除。

抢占**不消耗**重启预算。每次抢占后任务回到 `Queued`，等待重新准入。

**处理**：

- 查看 Kueue 的抢占策略与该队列的优先级设置。
- 若抢占是预期内的，可以调大 `maxPreemptions`（上限 1000），然后用 `continue` 重置计数。
- 确保训练代码支持从检查点恢复。`terminationGracePeriodSeconds`（默认 30s，最多 3600s）决定 Pod 在被删除前的保存时间。

## 6. 节点被排除（`excludedNodes`）

**现象**：`status.excludedNodes` 中出现节点，`describe` 中有 `NodeExcluded` 事件。

**原因**：节点不存在、NotReady、节点 `Unknown` 超过 1 分钟，或节点命中控制器参数 `--unhealthy-node-conditions` / `--unhealthy-node-taints`（Helm `controller.unhealthyNodeConditions` / `unhealthyNodeTaints`，如 NPD/DCGM 写入的 `GPUHealthy=False`）。容器以非 0 退出时也会先检查所在节点，节点异常则归类为 `NodeFailure` 而不是 `ExitCode`。

注意：运行中的轮次只要有节点命中上述规则，就会被立即结束并重排。规则只应配置已确认的硬件故障，不要配置「疑似」类状态。

**行为**：

- 下一轮的 `nodeAffinity` 会排除这些节点。
- 排除列表上限 8 台，超出时淘汰最早加入的一台。
- 排除只在当前运行内有效。`continue` 与 `rerun` 都会清空。
- 节点故障消耗 `maxNodeFailures`（默认 20），不消耗用户的 `maxRestarts`；耗尽后进入 `Interrupted/NodeFailuresExhausted`。

**需要核实**：节点是否真的故障。若节点已恢复，`continue` 即可清除排除。

```bash
kubectl get nodes
```

## 7. 任务被 `MaxRuntimeExceeded` 终止，但墙钟时间没到

**原因**：`maxRuntimeSeconds` 比较的是**计量时长**（`status.meteredSeconds`），不是墙钟时间。排队、停止的时间不计入。

**确认**：

```bash
kubectl -n NS get traintask NAME \
  -o jsonpath='metered={.status.meteredSeconds}s gpu={.status.meteredGPUSeconds}{"\n"}'
```

**注意**：`rerun` 会清零计量。`continue` 不会清零，因此继续运行的任务会接着累计。

## 8. 停止、继续、重跑的注解没有生效

| 现象 | 原因 | 处理 |
| --- | --- | --- |
| 注解设置了但没有变化 | 动作值与 `trainjob.scclabs.dev/applied-action` 相同，被视为已应用 | 每次使用新的 id，例如 `$(date +%s)` |
| 注解设置了但没有变化 | 动词拼写错误，如 `resume`。未知动词被**静默忽略**，不报错 | 只能使用 `stop`、`continue`、`rerun` |
| `continue` 对运行中的任务无效 | `continue` 只在终态时重置预算。运行中的任务只会解除 `suspend` | 这是设计行为。需要重置预算时，等任务进入终态 |
| 注解 `stop` 之后任务仍在运行，或 `stop` 之后又被启动 | 动作未生效（见上两行），或 spec 中的 `suspend`、`desiredState` 被另一方改回运行状态 | 查看 spec 与 `applied-action`；需要保持停止时，修正 spec 的来源 |

确认当前动作状态：

```bash
kubectl -n NS get traintask NAME \
  -o jsonpath='action={.metadata.annotations.trainjob\.scclabs\.dev/action} applied={.metadata.annotations.trainjob\.scclabs\.dev/applied-action}{"\n"}'
```

## 9. 任务挂起在 `InstanceTypeReady=False` 或 `ModelMountsReady=False`

**先看**：对应条件的 `reason` 与 `message`。

| 条件与原因 | 原因 | 处理 |
| --- | --- | --- |
| `InstanceTypeUnavailable` | `spec.instanceTypeRef` 指向的机型不存在，或 workspace API 未安装 | 确认 `kubectl get instancetypes`（cluster-scoped，资源名以 workspace CRD 为准）；修正名字，或安装 workspace API |
| `ModelCacheUnavailable` | `ModelCache` 不存在，或 ModelHub API 未安装 | `kubectl -n NS get modelcaches`（资源名以 ModelHub CRD 为准） |
| `ModelCacheNotReady` | ModelCache 尚无挂载信息，通常仍在预热 | 等待缓存就绪 |
| `InvalidMountPath` | `mountPath` 不是绝对路径，或与 `/dev/shm` 重叠 | 修正 |
| `MountPathConflict` | `modelMounts` 与 `sharedStorage`、`publicData` 或另一个 `modelMounts` 的路径相等或互相嵌套 | 修改其中一个 `mountPath`。`modelMounts` 只能通过 `rerun` 修改 |

条件恢复后任务自动继续，不需要手动操作。`instanceTypeRef` 与 `modelMounts` 属于冻结字段，修改它们需要 `rerun`。

## 10. 编辑 TrainTask 被 webhook 拒绝

**报错**：`spec.<field>: Forbidden: <field> can only change with a re-run (increment spec.runID)`

**原因**：同一 `runID` 内，worker 相关字段（image、command、workers、resources、env、挂载、调度等）冻结。完整清单见 [CRD 参考 §1.5](crd-reference.md#15-保留环境变量) 与 [架构说明 §10](architecture.md#10-准入-webhook)。

**处理**：要修改这些字段，就把 `spec.runID` 加 1。这会开始新运行，计数清零。

`runID` 不能减小，会被直接拒绝。

## 11. Webhook 没有生效，非法规格被接受

Webhook 默认 `failurePolicy: Ignore`。如果 webhook 不可达（证书失败、Service 没有就绪的 endpoints），创建会直接通过，校验被跳过。非法规格会在调谐阶段才暴露，表现为 `StartupCheckFailed`、`ExitCode` 或 `Failed` 等原因码。

**确认**：

```bash
kubectl get validatingwebhookconfiguration | grep -i trainjob
kubectl -n trainjob-system get certificate,secret | grep -i webhook
kubectl -n trainjob-system get endpoints | grep -i webhook
```

**处理**：确认 cert-manager 已安装，并且 values 中引用的 ClusterIssuer 存在。若集群没有 cert-manager，安装时设置 `webhook.enabled=false`。这种情况下准入校验不生效，非法规格直到运行时才暴露。

## 12. 出现 `RoundNameBusy` 或 `ForeignTrainJob*` 事件

**原因**：某一轮的名字被前任残留的对象占用。例如，同名任务被删除后，它的 TrainJob 或 JobSet 仍在终止中。

**行为**：控制器会等待残留对象清理，或删除不属于本任务的同名 TrainJob。这两个事件是正常的恢复过程。

**需要注意**：若长时间停留在这些事件，检查残留对象：

```bash
kubectl -n NS get trainjobs,jobsets,trainingruntimes
```

## 13. 任务 `Succeeded` 后底层对象仍然存在

这是默认行为。成功的轮次和它的 Pod 保留下来，以便查看输出。Succeeded Pod 不占用计算资源。

- 若要自动清理，设置 `spec.ttlSecondsAfterFinished`，或全局 `defaultTTLSecondsAfterFinished`。
- 清理只删除底层对象，TrainTask 本身和 status 保留。

## 14. 看板或指标无数据

**看板**：默认端口 8082，路径 `/`，JSON 在 `/api/tasks`，健康检查在 `/healthz`。

```bash
kubectl -n trainjob-system port-forward svc/trainjob-ui 8082:80
curl -s localhost:8082/healthz
```

**指标**：是否暴露由 Helm 的 `metrics.enabled` 控制，默认为 `true`；`metrics.secure` 控制是否走 HTTPS 与认证鉴权（默认 `true`）。抓取前需要确认 Service 与 ServiceMonitor 的配置，本仓库的 chart 未验证 ServiceMonitor 是否会被渲染。

看板不保存状态，所有数据来自 Kubernetes 对象。若看板为空，先确认 `kubectl get traintasks -A` 有结果。

## 15. 需要提交问题时应附带的信息

- `kubectl -n NS get traintask NAME -o yaml`（去掉 `env` 与 `envFrom` 中的敏感值）
- `kubectl -n NS describe traintask NAME` 的事件部分
- 底层 TrainJob、TrainingRuntime 与 Pod 的描述
- 控制器版本（镜像 tag）与 Chart 版本
- 相关 Kueue 配置与 ClusterQueue 的配额

不要附带 Secret 的内容或完整的凭据。
