# TrainJob 快速入门

适用 Chart `0.4.1`。本文是一条最短路径：**装好 → CPU 冒烟 → GPU 多机 → 会干预和排障**。字段全表见 [crd.md](crd.md)，运维细节见 [operations.md](operations.md)。

| 角色 | 读哪节 |
| --- | --- |
| 管理员（装一次） | §1–§2 |
| 训练用户（日常） | §3–§6 |
| 出问题 | §7 |
| 完整演练 | §8 |

## 1. 安装前确认

```bash
# 必须存在：Kubeflow Trainer v2 与 JobSet
kubectl get crd -o name | grep -E 'trainer.kubeflow.org|jobset.x-k8s.io'

# 可选：Kueue（成组排队）
kubectl get crd -o name | grep 'kueue.x-k8s.io'

# 可选：cert-manager，且存在 Chart 默认引用的 ClusterIssuer
kubectl get crd certificates.cert-manager.io >/dev/null 2>&1 &&
  kubectl get clusterissuer selfsigned-cluster-issuer
```

- 没有 Trainer / JobSet：先装这两个，本算子无法工作。
- 没有 cert-manager，或没有 `selfsigned-cluster-issuer`：§2 走无证书分支。
- 没有 Kueue：只有**没有指定队列**的任务直接调度；打了 `kueue.x-k8s.io/queue-name` 标签（或命中默认队列）的任务仍会以 suspend 状态创建，没有人会放行它，会一直停在 `Queued` 直到排队超时。这种集群上跳过所有队列相关步骤。
- 有 GPU：§4 需要节点标签；多机还需要节点间 RDMA。

## 2. 安装

cert-manager 与 `selfsigned-cluster-issuer` 都存在：

```bash
helm upgrade --install trainjob oci://ghcr.io/scclabs/charts/trainjob \
  --version 0.4.1 -n trainjob-system --create-namespace
```

否则（无 cert-manager 或缺少该 ClusterIssuer）：

```bash
helm upgrade --install trainjob oci://ghcr.io/scclabs/charts/trainjob \
  --version 0.4.1 -n trainjob-system --create-namespace \
  --set webhook.enabled=false --set ingress.enabled=false
```

`--set ingress.enabled=false` 是给 `helm upgrade` 场景兜底的（`ingress.enabled` 默认已经是 `false`）。关掉 webhook 不影响同一 `runID` 内的字段冻结，那部分由 CRD 的 CEL 校验兜底，见 §7。

> 仓库内 `charts/trainjob/Chart.yaml` 的版本同为 `0.4.1`，从本地 chart 安装与从 GHCR 拉取的能力一致；`report-worker` / `report-node` 需要 `0.4.1`+。

安装后优先确认这几组会改变后续行为的值，其余见 [deployment.md](deployment.md)：

| values | 不改的后果 |
| --- | --- |
| `controller.defaultQueueName` | 用户不打 `kueue.x-k8s.io/queue-name` 标签就不排队 |
| `controller.gpuNodeLabel` / `gpuTolerationKeys` | `spec.gpuType` 匹配不到节点 |
| `controller.sharedMemoryRatio` | 多卡训练 `/dev/shm` 偏小 |
| `controller.strictWorkerSecurity` | 依赖 `chown` / `sshd` / MPI 等服务的老镜像可能因 drop ALL 与 `allowPrivilegeEscalation=false` 起不来；它不会强制非 root |
| `webhook.enabled` / `ingress.enabled` | 无 cert-manager 时安装或访问失败 |

验证安装：

```bash
kubectl -n trainjob-system rollout status deploy/trainjob
kubectl -n trainjob-system get lease trainjob.scclabs.dev
kubectl get crd traintasks.trainjob.scclabs.dev traintaskgroups.trainjob.scclabs.dev benchmarksuites.trainjob.scclabs.dev
```

你应该看到：Deployment 可用、Lease 存在、三个 CRD 都是 `Established`。**看到 CRD 不等于能跑任务，下一步必须冒烟。**

看板（默认不开 Ingress）：

```bash
kubectl -n trainjob-system port-forward svc/trainjob-ui 8082:80
# 浏览器打开 http://localhost:8082
```

## 3. 第一个任务：CPU 冒烟

以下命令都在仓库根目录执行（示例清单用相对路径引用）。

```bash
kubectl get ns trainjob-demo >/dev/null 2>&1 || kubectl create ns trainjob-demo
kubectl -n trainjob-demo apply -f examples/verification/01-basic.yaml
kubectl -n trainjob-demo get traintasks -w
```

该例子 2 个 worker、无 GPU、正常退出。预期：

```text
Starting → Running → Succeeded
```

是否先经过 `Queued` 取决于队列配置：

- 没配默认队列、任务也没打 `kueue.x-k8s.io/queue-name`：直接 `Starting`，`Queued` 条件为 `Admitted` / `queueing disabled`。
- 任务指向了队列（标签或默认队列），但 LocalQueue 不存在或配额不足：停在 `Queued`，此时没有 Pod，见 §7。

确认成功：

```bash
kubectl -n trainjob-demo get traintask verify-basic \
  -o jsonpath='{.status.phase} metered={.status.meteredSeconds}s{"\n"}'
kubectl -n trainjob-demo logs -l trainjob.scclabs.dev/task=verify-basic --tail=-1
```

日志里应看到两个 worker 分别打印 `node_rank=0` 和 `node_rank=1`，`meteredSeconds` 大于 0。

三个高频坑：镜像必须带 shell；`command` 非 0 退出会按失败重排；不要覆盖 `NNODES` / `NODE_RANK` 等保留变量。

## 4. 多机任务：GPU 验证

前置：至少 2 个各 8 卡的节点、节点间 RDMA、可用的 nccl-tests 镜像。先确认节点标签：

```bash
kubectl get nodes -L nvidia.com/gpu.product
```

把 `examples/nccl-multi-node.yaml` 里的 `gpuType` 改成上一步的实际值，然后：

```bash
kubectl -n trainjob-demo apply -f examples/nccl-multi-node.yaml
kubectl -n trainjob-demo get traintasks -w
```

预期：2 个 worker 落在两个节点，`status.workers[].node` 不同；进入 `Running` 后跑完清单里内嵌的 all-reduce（自带 CUDA 源码，不依赖 nccl-tests 的 `all_reduce_perf`），日志打印 `RESULT: OK (all N ranks agreed)`，最终 `Succeeded`，`meteredGPUSeconds` 大于 0。

`workers > 1` 且每 worker ≥ 8 卡时，默认开启 `hostNetwork` 和 `rdma/hca`；其中 `hostNetwork` 还受 `controller.allowHostNetwork` 控制，为 `false` 时只注入 RDMA 资源、不开 host 网络。Pod 一直 Pending 时先查：

```bash
kubectl -n trainjob-demo describe pod -l trainjob.scclabs.dev/task=nccl-multi | tail -20
kubectl describe nodes | grep -i 'rdma/hca'
```

节点没有 RDMA 资源时，在 spec 里显式关闭：`rdma: false`。

没有 GPU 的读者：做完 §3 直接去 §5；§4 留作有卡环境的验收。

## 5. 运行中干预

暂停 / 继续（改 spec）：

```bash
kubectl -n trainjob-demo patch traintask verify-basic --type=merge -p '{"spec":{"suspend":true}}'
kubectl -n trainjob-demo patch traintask verify-basic --type=merge -p '{"spec":{"suspend":false}}'
```

停止 / 继续 / 重跑 / 摘节点（注解，`<id>` 每次唯一）：

```bash
kubectl -n trainjob-demo annotate --overwrite traintask verify-basic trainjob.scclabs.dev/action=stop=$(date +%s)
kubectl -n trainjob-demo annotate --overwrite traintask verify-basic trainjob.scclabs.dev/action=continue=$(date +%s)
kubectl -n trainjob-demo annotate --overwrite traintask verify-basic trainjob.scclabs.dev/action=rerun=$(date +%s)
kubectl -n trainjob-demo annotate --overwrite traintask verify-basic trainjob.scclabs.dev/action=report-worker=0:$(date +%s)
kubectl -n trainjob-demo annotate --overwrite traintask verify-basic trainjob.scclabs.dev/action=report-node=gn-01:$(date +%s)
```

`report-worker` / `report-node` 从 `0.4.1` 起实现；更早的版本（如 `0.3.5`）上设置这两个注解不会生效。

| 动作 | 效果 |
| --- | --- |
| `stop` / `suspend: true` | 释放 worker，进 `Stopped`，保留 runID 与计量 |
| `continue` | 从终态继续，保留 runID 与累计计量，清空预算和 `excludedNodes` |
| `rerun` | `runID` 加 1，预算、排除列表、计量全部重来 |
| `report-worker` / `report-node` | 人工摘除；节点进 `excludedNodes` 并上报 `Suspected NodeReport` |

关键规则：**同一 `runID` 内不能改镜像、命令、workers、resources、env、挂载、调度等**。要改就 `rerun` 或递增 `spec.runID`。训练代码需把 checkpoint 写到 `sharedStorage`，并按 `RESTART_COUNT` 恢复。

## 6. 读状态：预算、轮次与计量

失败按来源分三类：用户进程 / 启动失败、平台抢占、节点失健。三类各有一本预算，互不侵占：

| 预算 | 默认 | 谁消耗 |
| --- | --- | --- |
| `faultTolerance.maxRestarts` | 10 | 非 0 退出、启动失败 |
| `faultTolerance.maxPreemptions` | 40 | Kueue 重新挂起、Pod 被驱逐 |
| `faultTolerance.maxNodeFailures` | 20 | 节点失健、被排除 |

- `autoRestart: false` 时三本预算都按 0 处理。
- `RUN_ID` 是用户的一次运行；自动重启只增加 `status.round`，`RUN_ID` 不变；`rerun` 才增加 `RUN_ID`。
- 坏节点进 `status.excludedNodes`（最多 8 台），下一轮调度排除。
- `maxRuntimeSeconds` 按累计计量时长算，排队时间不计入，默认 168h。

```bash
kubectl -n trainjob-demo get traintask verify-basic \
  -o jsonpath='phase={.status.phase} run={.status.runID} round={.status.round}{"\n"}'
kubectl -n trainjob-demo describe traintask verify-basic
```

`restartCount` 为 0 时 JSON 中不出现该字段（`omitempty`），所以不要拼进上面的单行输出；需要时用 `-o jsonpath='{.status.restartCount}'` 单独读，或看 `describe`。

## 7. 排障：按症状查

| 症状 | 先看 | 常见原因 / 处理 |
| --- | --- | --- |
| 一直 `Queued` | `status.conditions` 中的 `Queued`、队列名 | 未安装 Kueue 时，带 `kueue.x-k8s.io/queue-name` 标签（或命中默认队列）的任务照样以 suspend 创建，没有人放行：去掉标签或装 Kueue。已安装时查 LocalQueue / ClusterQueue 是否存在、配额是否足够、默认队列是否指向了不存在的队列。`Queued` 时没有 Pod 是正常的；超过 `queueTimeoutSeconds`（默认 24h）会转成 `Interrupted / QueueTimeout` |
| 卡在 `Starting` | `status.startingStep` | `AllocatingResources` 查 GPU / 调度；`MountingStorage` 只表示容器还没 Running，长镜像拉取也会停在这里，用 Pod 事件确认是否 `Pulling` / `ImagePullBackOff`；`PullingImage` 查镜像与 `imagePullSecrets`；`StartingContainers` 查日志 |
| Kueue 已准入但 Pod 一直 Pending | workload `Admitted=True`、Pod 事件 | flavor 的 `nodeLabels` 与真实节点标签不一致（例如示例写死 A100）；同时改任务的 `gpuType` 与 flavor 的 `nodeLabels` |
| `Failed (RestartsExhausted)` | `status.lastFailureSummary`、`segments[].endReason` | 先修训练脚本 / 镜像，再 `rerun` |
| 节点被排除 | `status.excludedNodes`、`NodeReport` | 任务已 `Failed` / `Interrupted` 时 `continue` 会清空排除列表并重排；仍在 `Running` / `Recovering` 时 `continue` 不会重排，需等本轮结束或 `rerun` |
| `InstanceTypeReady=False` | 条件 message | `InstanceType` 不存在，或 workspace API 未安装 |
| `ModelMountsReady=False` | 条件 message | `ModelCache` 未就绪；跨命名空间未放行；路径与 `sharedStorage` / `/dev/shm` 冲突 |
| 编辑被拒绝 | `kubectl apply` 的校验错误 | 同一 `runID` 改了 worker 规格（CRD 校验，webhook 关闭时同样生效）；`rerun` 或递增 `spec.runID` |
| 多机 Pod 一直 Pending | Pod 事件、节点标签 / 资源 | `gpuType` 不匹配；无 `rdma/hca` 却没关 `rdma`；`controller.allowHostNetwork=false` 导致缺 host 网络；污点 / 容忍缺失 |

## 8. 演练清单与清理

按顺序跑 `examples/verification/`，逐项核对：

- [ ] `01-basic.yaml` → `Succeeded`，两个 `NODE_RANK`
- [ ] `02-restart.yaml` → 第一轮失败、第二轮成功，`RUN_ID` 仍为 1，`round` 递增
- [ ] `03-budget.yaml` → `Failed / RestartsExhausted`
- [ ] `04-max-runtime.yaml` → 约 2 分钟后 `Failed / MaxRuntimeExceeded`
- [ ] 任意任务 `stop` → `Stopped`，`continue` → 恢复，`rerun` → `RUN_ID` 加 1
- [ ] （有 Kueue）`05-queue.yaml` / `06-queue-cpu.yaml` → 超出配额的任务停在 `Queued`；05 先 apply `examples/kueue/queues-gpu-small.yaml`，06 先 apply `examples/kueue/queues-cpu.yaml`

`05-queue.yaml` 与 `queues-gpu-small.yaml` 以 A100 为例。非 A100 集群要同时改任务的 `gpuType` 和 ResourceFlavor 的 `nodeLabels`，否则第一个任务会被 Kueue 准入、但 Pod 一直 Pending，还占住配额。释放配额后由 BestEffortFIFO 决定下一个，不保证按任务名顺序。

也可以让仓库代跑：

```bash
KUBECONFIG=/path/to/kubeconfig make test-e2e
KUBECONFIG=/path/to/kubeconfig E2E_ONLY=01 make test-e2e
```

清理：

```bash
kubectl -n trainjob-demo delete traintask --all
helm uninstall trainjob -n trainjob-system
```

`helm uninstall` 默认保留 CRD（`crds.keep=true`）。要连 CRD 和所有任务一起删：

```bash
kubectl delete crd traintasks.trainjob.scclabs.dev traintaskgroups.trainjob.scclabs.dev benchmarksuites.trainjob.scclabs.dev
```

## 相关文档

- 字段与 YAML 参考：[crd.md](crd.md)
- 安装参数、安全边界、nodehealth 联动：[deployment.md](deployment.md)
- 运维命令与故障速查：[operations.md](operations.md)
- 状态机与指标：[architecture.md](architecture.md)
- 示例清单：[../examples/](../examples/)
