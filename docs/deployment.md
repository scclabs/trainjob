# 部署、配置与安全边界

## 前置条件

1. Kubernetes ≥ 1.28，已安装 **Kubeflow Trainer v2** 与 **JobSet**。
2. 如需成组排队，安装 **Kueue**（已验证 v0.20.2，`kueue.x-k8s.io/v1beta2`）并在 `integrations.frameworks` 启用 `trainer.kubeflow.org/trainjob`。
3. 默认启用 Webhook 证书与看板 TLS（依赖 **cert-manager** 与名为 `selfsigned-cluster-issuer` 的 `ClusterIssuer`）。

## 安装 `trainjob`

```bash
helm upgrade --install trainjob oci://ghcr.io/scclabs/charts/trainjob \
  --version 0.4.1 \
  --namespace trainjob-system --create-namespace \
  --set ingress.host=trainjob.example.com
```

集群无 cert-manager 时：

```bash
helm upgrade --install trainjob oci://ghcr.io/scclabs/charts/trainjob \
  --version 0.4.1 \
  --namespace trainjob-system --create-namespace \
  --set webhook.enabled=false --set ingress.enabled=false
```

[`charts/trainjob/values.yaml`](../charts/trainjob/values.yaml) 核心参数：

| Key | 默认值 | 说明 |
| --- | --- | --- |
| `replicaCount` / `leaderElection` | `2` / `true` | 控制器副本与选主；所有副本提供看板 |
| `controller.gpuNodeLabel` / `gpuTolerationKeys` | `nvidia.com/gpu.product` / `nvidia.com/gpu` | GPU 型号标签与容忍污点 |
| `controller.sharedMemoryRatio` | `0.5` | `/dev/shm` 占内存上限比例 |
| `controller.workerServiceAccount` | `""` | worker Pod ServiceAccount |
| `controller.defaultQueueName` | `""` | 全局默认 LocalQueue；留空不走 Kueue |
| `controller.enforceDefaultQueue` | `false` | 设为 `true` 时禁止通过 `kueue.x-k8s.io/queue-name=none` 绕过默认队列 |
| `controller.allowHostNetwork` | `true` | 设为 `false` 时禁止 worker Pod 启用 `hostNetwork` |
| `controller.strictWorkerSecurity` | `true` | 默认在 worker 容器注入 `allowPrivilegeEscalation=false` 与 `capabilities.drop=[ALL]`（RDMA 时保留 `IPC_LOCK`）；设为 `false` 可兼容需 `chown`/`chmod`/`sshd`/MPI 提权的传统镜像 |
| `controller.allowedModelNamespaces` | `""` | 允许跨命名空间挂载 `ModelCache` 的白名单（逗号分隔）；留空仅允许同命名空间 |
| `controller.rdmaResourceName` / `rdmaPerWorker` | `rdma/hca` / `1` | RDMA 扩展资源名与每 worker 数量 |
| `controller.defaultMasterPort` | `29500` | 默认 `MASTER_PORT` |
| `controller.defaultTTLSecondsAfterFinished` | `-1` | 完成后清理底层对象的默认 TTL（`-1` 禁用） |
| `controller.unhealthyNodeConditions` / `unhealthyNodeTaints` | `""` | 确认硬件故障的节点 Condition / 污点（如 `scclabs.dev/node-unhealthy`） |
| `controller.enableNodeReporting` | `true` | 灰故障或人工摘除时自动向 `nodehealth` 提交 `Suspected` `NodeReport`（CRD 缺席时自动静默降级） |
| `controller.kubeAPIQPS` / `kubeAPIBurst` | `50` / `100` | Kubernetes API 客户端限流阈值 |
| `controller.concurrentTrainTaskReconciles` / `Group` / `Benchmark` | `16` / `4` / `2` | 各控制器最大并发调谐协程数 |
| `ui.enabled` / `ui.port` | `true` / `8082` | 只读看板 |
| `metrics.enabled` / `metrics.secure` / `metrics.port` | `true` / `true` / `8443` | Prometheus 指标（启用 `rbac.create` 时自动配置 `TokenReview` / `SubjectAccessReview` 鉴权权限） |
| `webhook.enabled` / `webhook.failurePolicy` | `true` / `Ignore` | 准入校验 Webhook |
| `crds.install` / `crds.keep` | `true` / `true` | 安装/升级 CRD，`helm uninstall` 默认保留 CRD |
| `ingress.enabled` / `host` / `tls.enabled` | `false` / `trainjob.scclabs.dev` / `true` | 看板 Ingress（默认关闭，推荐配合鉴权网关开启） |

卸载时若需连同 CRD 一起删除，需手动执行 `kubectl delete crd traintasks.trainjob.scclabs.dev traintaskgroups.trainjob.scclabs.dev benchmarksuites.trainjob.scclabs.dev`（或安装时设 `crds.keep=false`）。

## 安全与权限边界

- **命名空间隔离与 RBAC**：能够创建 `TrainTask` 的用户等价于能在该命名空间运行任意容器并挂载同命名空间 PVC。[`config/rbac/traintask_{admin,editor,viewer}_role.yaml`](../config/rbac/) 提供参考用户角色；`trainjob` Operator 本身拥有集群范围权限，但 ClusterRole **不包含 `secrets`**，不会读取 Secret 内容。
- **Metrics 端点鉴权 RBAC**：启用 `metrics.secure=true`（默认）且 `rbac.create=true` 时，Chart 通过 [`metrics-auth-rbac.yaml`](../charts/trainjob/templates/metrics-auth-rbac.yaml) 为控制器 ServiceAccount 授予 `authentication.k8s.io/tokenreviews` 与 `authorization.k8s.io/subjectaccessreviews` 的 `create` 权限，保证 Prometheus 抓取鉴权正常生效。
- **凭据安全**：`envFrom` 引用的 Secret 由 kubelet 在启动 Pod 时注入；切勿将凭据明文写入 `spec.env`。
- **Worker 安全**：Operator 默认（`controller.strictWorkerSecurity=true`）为 worker 容器注入 `privileged: false`、`allowPrivilegeEscalation: false`、`capabilities.drop: ["ALL"]`（启用 RDMA 时保留 `IPC_LOCK`），并为 Pod 注入 `seccompProfile: RuntimeDefault`；仅当未设置 `controller.workerServiceAccount`（使用命名空间 `default` SA）时才设置 `automountServiceAccountToken: false`，显式配置工作账号时保留 IRSA/Workload Identity/API 令牌挂载；需兼容传统 root/MPI 镜像时可设为 `controller.strictWorkerSecurity=false`。仅启用 `HostNetwork` 模式 RDMA（且 `controller.allowHostNetwork=true`）时使用 `hostNetwork`，与 Pod Security `restricted` 冲突时需为训练命名空间放宽策略；建议配置 `controller.workerServiceAccount` 为最小权限账号。
- **最小权限 RBAC**：控制器对 `nodes` 仅保留只读（`get/list/watch`），对 `nodereports` 仅保留 `create`，对 `traintaskgroups` / `benchmarksuites` 主资源仅保留只读及 `status`/`finalizers` 更新；跨命名空间 `ModelCache` 挂载默认禁止，需通过 `controller.allowedModelNamespaces` 显式授信；仅白名单内的 `kueue.x-k8s.io/*` 与 `workspace.scclabs.dev/*` 元数据允许透传至底层任务。
- **看板与 Webhook**：只读看板**无内置鉴权**且展示全集群任务摘要，生产环境勿直接暴露公网，应在 Ingress 层加认证或使用 `port-forward`。Webhook 默认 `failurePolicy: Ignore` 以防阻塞任务创建，强校验场景可改为 `Fail`。

## 联动独立仓库组件 `scclabs/nodehealth`

`trainjob` 对 `nodes` 仅保留只读权限。节点的自动隔离、NPD 硬件采集（可选 Subchart）、疑似故障聚合与主动诊断压测由独立仓库 [`scclabs/nodehealth`](https://github.com/scclabs/nodehealth) 完成：

```bash
helm upgrade --install nodehealth oci://ghcr.io/scclabs/charts/nodehealth \
  --namespace nodehealth-system --create-namespace
```

- **自动闭环上报**：启用 `controller.enableNodeReporting: true`（默认开启）时，`trainjob` 在最先失败容器摘要命中灰故障特征（如 `NCCL watchdog timeout`、ECC、Xid、RDMA 错误）或用户通过 `report-worker` / `report-node` 注解摘除节点（`0.4.1`+）时，会自动创建 `Suspected` `NodeReport`。
- **确定性隔离**：`nodehealth` 监听 `controller.unhealthyConditions`（默认 `GPUXidError=True,RDMALinkDown=True,GPUHealthy=False`），在不超过 `maxUnhealthyPercent` 时打上 `scclabs.dev/node-unhealthy=true:NoSchedule`。
- **疑似聚合与主动诊断**：同一节点在 `aggregationWindow`（默认 `30m`）内收到至少 `minDistinctTasks`（默认 `2`）个不同任务的 `Suspected` `NodeReport` 时，打临时污点 `scclabs.dev/node-suspected=true:NoSchedule`，并通过 `NodeAffinity` 等待在跑 GPU 释放后启动诊断 Job；不达标则升级为永久隔离。
- **与 `trainjob` 联动**：在 `trainjob` values 中配置 `controller.unhealthyNodeTaints: "scclabs.dev/node-unhealthy"`（勿配 `node-suspected`）。同时建议在 Kueue 开启 `waitForPodsReady`（参见 [`examples/kueue/kueue-wait-for-pods-ready.yaml`](../examples/kueue/kueue-wait-for-pods-ready.yaml)）。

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
