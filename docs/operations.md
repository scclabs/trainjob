# 运维与排障

## 常用检查命令

```bash
kubectl -n trainjob-system rollout status deploy/trainjob
kubectl -n trainjob-system get lease trainjob.scclabs.dev
kubectl -n trainjob-system logs deploy/trainjob --tail=200
kubectl -n <ns> get traintask <name> -o yaml
kubectl -n <ns> describe traintask <name>
kubectl -n <ns> get trainingruntimes,trainjobs,pods -l trainjob.scclabs.dev/task=<name> -o wide
kubectl -n trainjob-system port-forward svc/trainjob-ui 8082:80
```

## 停止、继续、重跑与检查点

```bash
kubectl -n trainjob-demo annotate --overwrite traintask hello trainjob.scclabs.dev/action=stop=$(date +%s)
kubectl -n trainjob-demo annotate --overwrite traintask hello trainjob.scclabs.dev/action=continue=$(date +%s)
kubectl -n trainjob-demo annotate --overwrite traintask hello trainjob.scclabs.dev/action=rerun=$(date +%s)
kubectl -n trainjob-demo annotate --overwrite traintask hello trainjob.scclabs.dev/action=report-worker=0:$(date +%s)
kubectl -n trainjob-demo annotate --overwrite traintask hello trainjob.scclabs.dev/action=report-node=gn-01:$(date +%s)
# 或直接通过 spec.suspend 控制启停：
kubectl -n trainjob-demo patch traintask hello --type=merge -p '{"spec":{"suspend":true}}'
```

`report-worker` / `report-node` 从 `0.4.1` 起实现；在 `0.3.5` 上这两个注解不生效。

| 动作 | 行为 |
| --- | --- |
| `stop` / `suspend: true` | 释放 worker 进入 `Stopped`，保留 `runID` 与计量 |
| `continue` | 终态恢复运行：保留 `runID` 与累计计量，重置失败/抢占/节点故障预算并清空 `excludedNodes` |
| `rerun` | `runID` 加 1，清空所有预算计数、`excludedNodes`、`lastFailureSummary` 与计量重新开跑 |
| `report-worker=<idx>` / `report-node=<node>` | 人工摘除慢节点或疑似坏节点（`0.4.1`+）：将其加入 `status.excludedNodes`、向 `nodehealth` 提交 `Suspected` `NodeReport(source=user)`，并按 `nodeFailureCount` 预算重排下一轮 |

- 动作注解的 `<id>` 必须每次不同（如时间戳）；与 `status.appliedAction` 相同时忽略，未知动词静默忽略。
- 修改 `image`、`command`、`workers`、`resources`、`env`、挂载、调度、`instanceTypeRef`、`modelMounts` 等 worker 规格时，同一 `runID` 内会被 CEL 与 Webhook 拒绝，必须通过 `rerun`（或递增 `spec.runID`）生效。
- 抢占后续训：训练代码需将 Checkpoint 写到 `sharedStorage`，按 `RESTART_COUNT` 恢复，并合理设置 `terminationGracePeriodSeconds`（默认 `30`，上限 `3600`）。

## 常见故障速查

- **一直停在 `Queued`**：确认 `metadata.labels["kueue.x-k8s.io/queue-name"]`（或 `defaultQueueName`）指向同命名空间存在的 `LocalQueue`，Kueue 已启用 `trainer.kubeflow.org/trainjob` 集成且 ClusterQueue 配额足够放下全部 worker。`Queued` 阶段无 Pod 属正常现象。
- **卡在 `Starting` / `StartupCheckFailed`**：查看 `status.startingStep`（`AllocatingResources` 查 GPU/调度约束、`MountingStorage` 表示容器尚未 Running，长镜像拉取也会停在这里，需结合 Pod 事件确认是否 `Pulling` / `ImagePullBackOff`、`PullingImage` 查镜像与 `imagePullSecrets`、`StartingContainers` 查容器日志）。准入后 15 分钟未全部 Running 触发 `StartupCheckFailed`。
- **`Failed (RestartsExhausted)`**：查看 `status.lastFailureSummary` 与 `status.segments[].endReason`。失败轮次底层对象会在落库后清理，需结合日志采集系统排查；修复后通过 `rerun` 开新运行。
- **节点被排除（`excludedNodes`）**：检查节点 `Ready` 状态、`NodeReport` 诊断记录及 `--unhealthy-node-conditions` / `--unhealthy-node-taints` 命中情况；节点恢复后可通过 `continue` 清空排除列表（最多保留 8 台）。
- **动作注解无效**：确认 `action` 值中的 `<id>` 每次唯一且不同于 `status.appliedAction`，动词支持 `stop`、`continue`、`rerun`（`report-worker=<idx>`、`report-node=<node>` 需 `0.4.1`+）。
- **挂起在 `InstanceTypeReady=False` / `ModelMountsReady=False`**：检查对应 `InstanceType` / `ModelCache` 是否存在且就绪，或挂载路径是否与 `sharedStorage`/`/dev/shm` 冲突；条件恢复后自动继续。
- **编辑被 Webhook 拒绝**：同一 `runID` 内 worker 规格不可变，需递增 `spec.runID` 或执行 `rerun`。
