# 运维手册

本文面向安装、升级、监控与维护 trainjob operator 的平台管理员。内容分三类：**已验证**（仓库内有测试、渲染检查或明确的代码依据）、**按代码推断**（代码支持，但没有在集群中验证）、**未验证**（需要在目标环境确认）。字段与原因码见 [CRD 参考](crd-reference.md) 与 [Reason 与状态参考](reasons.md)，出现具体故障时看 [排障手册](troubleshooting.md)，安全边界见 [安全与权限](security.md)。

所有命令假设 operator 安装在 `trainjob-system` 命名空间，Helm release 名为 `trainjob`。

## 1. 版本与依赖

| 组件 | 版本 | 依据与状态 |
| --- | --- | --- |
| trainjob chart / 镜像 | `0.3.1`（`charts/trainjob/Chart.yaml` 的 `version` 与 `appVersion`） | 已验证：仓库内的 chart 版本 |
| Kubernetes | chart 声明 `kubeVersion: >=1.28.0-0` | 未验证：没有记录测试过的集群版本。代码依赖的 `k8s.io/api` 为 v0.37.1，声明的最低版本与实际可用的服务端版本关系未知，应以实际集群测试为准 |
| Kubeflow Trainer v2 | 提供 `TrainingRuntime`、`TrainJob` CRD | 按代码推断：契约测试与渲染使用 `go.mod` 固定的 `github.com/kubeflow/trainer/v2 v2.4.0`（`make test-contract`）。集群中实际安装的版本需要自行确认 |
| JobSet | 提供 `jobsets.jobset.x-k8s.io` | 按代码推断：`go.mod` 固定 `sigs.k8s.io/jobset v0.13.0` |
| Kueue | 可选；需要排队与整任务准入时安装 | 已验证：v0.20.2。该版本只 serve `kueue.x-k8s.io/v1beta2`，更早版本未验证 |
| cert-manager | 默认需要（webhook 证书与看板 TLS） | 未记录版本。不装时见第 2.3 节 |
| ingress controller | 默认 `className: nginx` | 仅在 `ingress.enabled: true` 时需要 |
| Helm | 支持 OCI chart 的 Helm 3 | 未记录测试版本 |

Kubeflow Trainer 与 JobSet 不随本 chart 安装，需要先由平台安装。

## 2. 安装

### 2.1 安装前检查

```bash
# Trainer v2 与 JobSet 的 CRD 必须存在
kubectl get crd trainjobs.trainer.kubeflow.org trainingruntimes.trainer.kubeflow.org jobsets.jobset.x-k8s.io

# 需要排队时：Kueue 的 LocalQueue CRD，且 Kueue 的 integrations.frameworks 中开启 trainer.kubeflow.org/trainjob
kubectl get crd localqueues.kueue.x-k8s.io

# 默认 webhook 与看板 TLS 依赖 cert-manager 与名为 selfsigned-cluster-issuer 的 ClusterIssuer
kubectl get crd certificates.cert-manager.io clusterissuers.cert-manager.io
kubectl get clusterissuer selfsigned-cluster-issuer
```

如果 `ClusterIssuer` 名字不同，安装时用 `webhook.certManager.issuerRef.name` 与 `ingress.tls.issuerRef.name` 覆盖。

### 2.2 安装

推荐把参数写进 values 文件，而不是散落在 `--set` 中。主要参数见 [chart README](../charts/trainjob/README.md) 的 Values 表，这里不再重复。

```bash
helm upgrade --install trainjob oci://ghcr.io/scclabs/charts/trainjob \
  --version 0.3.1 \
  --namespace trainjob-system --create-namespace \
  -f values-prod.yaml \
  --wait
```

安装后检查：

```bash
kubectl -n trainjob-system rollout status deploy/trainjob
kubectl -n trainjob-system get lease trainjob.scclabs.dev     # leader election，应有且只有一个持有者
kubectl get crd traintasks.trainjob.scclabs.dev traintaskgroups.trainjob.scclabs.dev benchmarksuites.trainjob.scclabs.dev
```

冒烟测试使用不需要 GPU 的最小任务（与 [README](../README.md) 的示例相同）。期望 `Succeeded`：

```bash
kubectl create namespace trainjob-demo
kubectl -n trainjob-demo apply -f - <<'EOF'
apiVersion: trainjob.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: smoke
spec:
  image: busybox:1.36
  command: ["echo hello from ${NODE_RANK}/${NNODES}"]
  workers: 2
  resources: { gpusPerWorker: 0, cpu: "1", memory: 1Gi }
EOF
kubectl -n trainjob-demo get traintask smoke -w
```

冒烟测试通过后删除该任务：`kubectl -n trainjob-demo delete traintask smoke`。

### 2.3 不装 cert-manager

```bash
helm upgrade --install trainjob oci://ghcr.io/scclabs/charts/trainjob \
  --version 0.3.1 --namespace trainjob-system --create-namespace \
  --set webhook.enabled=false --set ingress.enabled=false
```

后果见 [README](../README.md) 的「没有 cert-manager 时」一节。不装 webhook 时，env 保留名、挂载前缀冲突与运行中冻结字段的检查全部失效，非法规格要到调谐阶段才暴露。这一点应在变更记录中写明。

## 3. 升级

### 3.1 升级前

1. 查看正在运行与排队的任务，避免在大量任务处于中间状态时升级：

   ```bash
   kubectl get traintasks -A -o custom-columns=NS:.metadata.namespace,NAME:.metadata.name,PHASE:.status.phase
   ```

2. 备份 TrainTask 对象。**备份文件可能包含 `env` 中的明文值**，应按 [安全与权限 §4](security.md#4-凭据如何进入训练-pod) 的要求保管或去除：

   ```bash
   kubectl get traintasks,traintaskgroups,benchmarksuites -A -o yaml > trainjob-backup.yaml
   ```

3. 查看 chart 将要改动的 CRD 与资源，确认与预期一致：

   ```bash
   helm template trainjob oci://ghcr.io/scclabs/charts/trainjob --version <新版本> -f values-prod.yaml > new.yaml
   helm get manifest trainjob -n trainjob-system > old.yaml
   diff old.yaml new.yaml
   ```

### 3.2 执行升级

```bash
helm upgrade trainjob oci://ghcr.io/scclabs/charts/trainjob \
  --version <新版本> --namespace trainjob-system -f values-prod.yaml --wait
```

- CRD 放在 chart 的 `templates/crd.yaml` 中（`crds.install: true`），因此 `helm upgrade` 会更新它们。`helm template` 输出中 CRD 排在 Deployment 之前，Helm 按此顺序应用（已验证渲染顺序；实际应用顺序依赖 Helm 版本，未在集群中核对）。
- 三个 CRD 带有 `helm.sh/resource-policy: keep`（`crds.keep: true`），卸载时不会被删除。
- **当前三个 CRD 都只 serve `v1alpha1`，且没有 conversion webhook**。升级 CRD 时若删除或改名字段，已存在对象的读取行为需要单独评估。升级前应确认 diff 中 CRD 的字段变化。

### 3.3 升级期间的行为

按代码推断，未在集群中验证：

- Trainer 与 JobSet 的对象不依赖 operator 持续运行，已经在运行的 worker 不会因为 operator 重启而停止。
- operator 停止期间，不会有新的重启、抢占判定、计量、排队超时与停止/继续动作被处理。这些动作在新 Pod 就绪后才继续。
- leader election 保证同一时刻只有一个副本调谐；滚动升级时会有一次 leader 切换。

### 3.4 回滚

```bash
helm history trainjob -n trainjob-system
helm rollback trainjob <REVISION> -n trainjob-system --wait
```

回滚会重新应用旧版本的 CRD。由于 CRD 只有 `v1alpha1` 且没有 conversion，新版本写入的字段在旧 schema 下的行为**未验证**。回滚前应按 3.1 节的备份保存对象。

## 4. 卸载

卸载与清理 CRD 的步骤见 [README 的「卸载」](../README.md#卸载)。要点：

- `helm uninstall` 不删除 CRD，也就不删除任何 TrainTask、TrainTaskGroup、BenchmarkSuite 数据。
- 删除 CRD 会删除**所有命名空间**中的这三类对象。删除前先按 3.1 节备份。
- 卸载 operator 不会删除已经创建的 `TrainJob`、`TrainingRuntime` 与 Pod。这些底层对象由 Trainer 与 JobSet 管理，之后需要人工清理；它们不再被 operator 调谐（按代码推断，未验证）。

## 5. 运行时检查

| 检查项 | 位置 | 期望 |
| --- | --- | --- |
| 控制器健康 | 容器的 `/healthz`（8081）、`/readyz`（8081） | 两者返回 200 |
| leader | `lease trainjob.scclabs.dev` | 只有一个持有者 |
| 看板 | `svc/trainjob-ui` 的 `/healthz`，列表在 `/api/tasks` | 看板不保存状态，为空时先用 `kubectl get traintasks -A` 确认 |
| 日志 | `kubectl -n trainjob-system logs deploy/trainjob` | 错误日志中应能看到对象的 namespace 与 name |
| 事件 | `kubectl -n <ns> get events --field-selector involvedObject.kind=TrainTask` | 原因与 [Reason 与状态参考 §4](reasons.md) 的 Event 表一致 |

看板与指标端口的暴露方式见 [安全与权限 §6、§7](security.md#6-看板)。

## 6. 副本与资源

- 默认 `replicaCount: 2`，`leaderElection: true`。只有 leader 执行调谐；两个副本都提供看板。
- 默认容器资源：request `50m` CPU、`128Mi`；limit `500m` CPU、`256Mi`（`values.yaml`）。
- 指标的 Collector 每次抓取都会对 TrainTask 做一次**集群范围**的 `List`（从 informer 缓存读取）。TrainTask 数量增长时，抓取成本随之增长。未做压测，具体数量阈值未知。
- 调谐的写入频率与任务数相关。运行中的任务越多，`status` 写入越多（按代码推断，未压测）。

## 7. 指标与监控

### 7.1 暴露方式

- 指标端口为 `8443`，默认 HTTPS 并启用认证与鉴权（`metrics.secure: true`）。抓取方需要 `metrics-reader` 权限，相关角色在 `config/rbac/metrics_reader_role.yaml`（见 [安全与权限 §7](security.md#7-指标端点)）。
- **chart 不创建指向指标端口的 Service，也不渲染 ServiceMonitor。** 平台需要自己创建 Service 与抓取配置。`config/prometheus/` 提供了 kustomize 形式的 ServiceMonitor，chart 中没有对应模板，渲染结果未验证（见 [已知限制 §3](known-limitations.md#3-未验证的能力)）。
- 设置 `metrics.enabled: false` 会关闭指标端口。

### 7.2 指标清单

来源：`internal/metrics/metrics.go`，与 [Reason 与状态参考 §5](reasons.md#5-prometheus-指标) 一致。

| 指标 | 类型 | 标签 | 说明 |
| --- | --- | --- | --- |
| `trainjob_round_terminations_total` | Counter | `reason` | 结束的轮次数，按原因码 |
| `trainjob_task_terminal_total` | Counter | `phase`、`reason` | 进入终态的任务数 |
| `trainjob_tasks` | Gauge | `phase` | 各阶段的任务数（无阶段的任务计为 `Queued`） |
| `trainjob_active_gpus` | Gauge | | `Running` 任务的 GPU 总数 |
| `trainjob_excluded_nodes` | Gauge | | 非终态任务排除的节点数 |
| `trainjob_task_metered_seconds` | Gauge | `namespace`、`name`、`run_id` | 每个任务当前运行的计量秒数 |
| `trainjob_task_metered_gpu_seconds` | Gauge | `namespace`、`name`、`run_id` | 每个任务当前运行的 GPU 秒数 |

使用时需要注意：

- **Counter 在 operator 重启后归零**。查询时使用 `increase()` 或 `rate()`，不要直接比较绝对值。
- **`trainjob_task_metered_*` 对集群中所有 TrainTask（包括终态的）输出一条序列**，标签包含 `name` 与 `run_id`。序列数随 TrainTask 数与运行次数增长，并且会随对象删除才消失。大规模使用时应在抓取端做过滤或限制。
- Collector 在 `List` 失败时直接返回，**不输出任何 Gauge，也不报错**。因此 Gauge 缺失时要区分"没有任务"与"列表失败"，告警应结合 `absent` 使用。

### 7.3 告警建议

下面的规则是起点，阈值是示例，**没有在任何环境中验证**。应根据集群的任务规模与训练节奏调整。

| 用途 | PromQL 示例 | 说明 |
| --- | --- | --- |
| operator 不可见或无指标 | `absent(trainjob_tasks)` 持续 10 分钟 | 覆盖抓取失败与 Collector 列表失败 |
| 失败突增 | `sum(increase(trainjob_task_terminal_total{phase="Failed"}[1h])) > 5` | `Failed` 包括 `RestartsExhausted` 与 `MaxRuntimeExceeded` |
| 抢占频繁 | `sum(increase(trainjob_round_terminations_total{reason="Preempted"}[1h])) > 20` | 抢占多通常意味着节点或 Kueue 的回收策略需要关注 |
| 启动卡住 | `trainjob_tasks{phase="Starting"} > 0` 持续 30 分钟 | 启动超时为准入后 15 分钟（见 [README](../README.md) 的功能表），超过说明状态没有推进 |
| 排队积压 | `trainjob_tasks{phase="Queued"} > 0` 持续 6 小时 | 结合 Kueue 的配额与 `queueTimeoutSeconds` 判断 |
| 节点被大量排除 | `trainjob_excluded_nodes > 0` 持续 1 小时 | 可能是节点硬件问题，见 [排障手册 §6](troubleshooting.md#6-节点被排除excludednodes) |

## 8. 故障时的第一步

1. 运行 [排障手册 §0](troubleshooting.md#0-通用诊断步骤) 的通用诊断。
2. 确认 operator 的 leader 与健康检查（第 5 节）。
3. 只读取对象与事件，不要直接删除 `TrainJob`、`TrainingRuntime` 或 Pod。这些对象由 operator 管理，手工删除会被计为抢占或触发 `ForeignTrainJob*` 事件（见 [排障手册 §12](troubleshooting.md#12-出现-roundnamebusy-或-foreigntrainjob-事件)）。
4. 需要向维护者提交问题时，按 [排障手册 §15](troubleshooting.md#15-需要提交问题时应附带的信息) 收集信息，并去除 `env` 中的值。

## 9. 当前未覆盖的运维事项

- 没有 CHANGELOG，版本间的行为差异需要读 Git 历史或 PR。
- 没有扩容与压测数据，第 6 节的资源数值是默认值，不是容量规划结果。
- 没有备份与恢复工具。第 3.1 节的备份只是对象导出，恢复时需要人工 `kubectl apply`，并处理 `status` 与 `runID` 的语义。
- 没有 NetworkPolicy，见 [安全与权限 §10](security.md#10-当前未覆盖的内容)。

## 10. 独立节点健康组件（`nodehealth`）与 Kueue `waitForPodsReady`

`trainjob` 对 `nodes` 仅保留只读权限；节点自动隔离、疑似故障聚合与主动诊断压测由独立部署的 `nodehealth` 组件（`cmd/nodehealth`、`charts/nodehealth`）承担：

1. **第一层（确定性硬件故障隔离）**：`nodehealth` 监听 NPD/DCGM 写入的 `NodeCondition`（默认 `GPUXidError=True,RDMALinkDown=True,GPUHealthy=False`），在不超过 `--max-unhealthy-percent`（默认 `5%`，小集群保底 `--max-unhealthy-min=1`）隔离上限的前提下打上 `scclabs.dev/node-unhealthy=true:NoSchedule`。
2. **第二/三层（疑似上报 `NodeReport` + 主动诊断压测）**：多任务聚合达到 `--min-distinct-tasks`（默认 `2`）且未触及隔离上限时，对节点打临时污点 `scclabs.dev/node-suspected=true:NoSchedule`，并绕开 Kueue 直接在该节点启动诊断 `batch/v1 Job`。指标达标则自动解封，否则升级为 `scclabs.dev/node-unhealthy=true:NoSchedule`。
3. **与 `trainjob` 联动**：在 `charts/trainjob/values.yaml` 中设置 `controller.unhealthyNodeTaints: "scclabs.dev/node-unhealthy"`（仅配置**已确认**故障污点，不要配置 `node-suspected`），即可让运行中任务在节点被确认故障时转入 `NodeFailure` 独立预算重排。
4. **Kueue `waitForPodsReady` 必配项**：给节点打 `NoSchedule` 不会减少 ClusterQueue 的 `nominalQuota`。建议在 Kueue 的 `kueue-manager-config` 中开启 `waitForPodsReady`（参考 [examples/kueue/kueue-wait-for-pods-ready.yaml](../examples/kueue/kueue-wait-for-pods-ready.yaml)），使因节点隔离而无法调度的成组任务超时后自动退回队列，避免长期占死配额。
