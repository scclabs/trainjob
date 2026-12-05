# 部署、配置与安全边界

## 前置条件

1. Kubernetes ≥ 1.28，已安装 **Kubeflow Trainer v2** 与 **JobSet**。
2. 如需成组排队，安装 **Kueue**（已验证 v0.20.2，`kueue.x-k8s.io/v1beta2`）并在 `integrations.frameworks` 启用 `trainer.kubeflow.org/trainjob`。
3. 默认启用 Webhook 证书与看板 TLS（依赖 **cert-manager** 与名为 `selfsigned-cluster-issuer` 的 `ClusterIssuer`）。

## 安装 `trainjob`

```bash
helm upgrade --install trainjob oci://ghcr.io/scclabs/charts/trainjob \
  --version 0.3.5 \
  --namespace trainjob-system --create-namespace \
  --set ingress.host=trainjob.example.com
```

集群无 cert-manager 时：

```bash
helm upgrade --install trainjob oci://ghcr.io/scclabs/charts/trainjob \
  --version 0.3.5 \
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
| `controller.rdmaResourceName` / `rdmaPerWorker` | `rdma/hca` / `1` | RDMA 扩展资源名与每 worker 数量 |
| `controller.defaultMasterPort` | `29500` | 默认 `MASTER_PORT` |
| `controller.defaultTTLSecondsAfterFinished` | `-1` | 完成后清理底层对象的默认 TTL（`-1` 禁用） |
| `controller.unhealthyNodeConditions` / `unhealthyNodeTaints` | `""` | 确认硬件故障的节点 Condition / 污点（如 `scclabs.dev/node-unhealthy`） |
| `ui.enabled` / `ui.port` | `true` / `8082` | 只读看板 |
| `metrics.enabled` / `metrics.secure` / `metrics.port` | `true` / `true` / `8443` | Prometheus 指标（启用 `rbac.create` 时自动配置 `TokenReview` / `SubjectAccessReview` 鉴权权限） |
| `webhook.enabled` / `webhook.failurePolicy` | `true` / `Ignore` | 准入校验 Webhook |
| `crds.install` / `crds.keep` | `true` / `true` | 安装/升级 CRD，`helm uninstall` 默认保留 CRD |
| `ingress.enabled` / `host` / `tls.enabled` | `true` / `trainjob.scclabs.dev` / `true` | 看板 Ingress |

卸载时若需连同 CRD 一起删除，需手动执行 `kubectl delete crd traintasks.trainjob.scclabs.dev traintaskgroups.trainjob.scclabs.dev benchmarksuites.trainjob.scclabs.dev`（或安装时设 `crds.keep=false`）。

## 安全与权限边界

- **命名空间隔离与 RBAC**：能够创建 `TrainTask` 的用户等价于能在该命名空间运行任意容器并挂载同命名空间 PVC。[`config/rbac/traintask_{admin,editor,viewer}_role.yaml`](../config/rbac/) 提供参考用户角色；`trainjob` Operator 本身拥有集群范围权限，但 ClusterRole **不包含 `secrets`**，不会读取 Secret 内容。
- **Metrics 端点鉴权 RBAC**：启用 `metrics.secure=true`（默认）且 `rbac.create=true` 时，Chart 通过 [`metrics-auth-rbac.yaml`](../charts/trainjob/templates/metrics-auth-rbac.yaml) 为控制器 ServiceAccount 授予 `authentication.k8s.io/tokenreviews` 与 `authorization.k8s.io/subjectaccessreviews` 的 `create` 权限，保证 Prometheus 抓取鉴权正常生效。
- **凭据安全**：`envFrom` 引用的 Secret 由 kubelet 在启动 Pod 时注入；切勿将凭据明文写入 `spec.env`。
- **Worker 安全**：Operator 不为 worker Pod 设置 `privileged`；启用 RDMA 时需使用 `hostNetwork`，与 Pod Security `restricted` 冲突，需为训练命名空间放宽策略；建议配置 `controller.workerServiceAccount` 为最小权限账号。
- **看板与 Webhook**：只读看板**无内置鉴权**且展示全集群任务摘要，生产环境勿直接暴露公网，应在 Ingress 层加认证或使用 `port-forward`。Webhook 默认 `failurePolicy: Ignore` 以防阻塞任务创建，强校验场景可改为 `Fail`。

## 安装独立组件 `nodehealth`

`trainjob` 对 `nodes` 仅保留只读权限。节点的自动隔离、疑似故障聚合与主动诊断压测由独立的 `nodehealth` 控制器（[`charts/nodehealth/`](../charts/nodehealth/)）完成：

```bash
helm upgrade --install nodehealth ./charts/nodehealth \
  --namespace nodehealth-system --create-namespace
```

> **前提**：`nodehealth` 只消费 `NodeReport`，本仓库不会自动创建它。`Suspected` 报告需由 NPD/DCGM 适配器、运维脚本或用户提交（见下方示例）；`taskRef` 是聚合去重键，同一 `taskRef` 只计一个任务。确定性隔离规则（`unhealthyConditions`）同样要求节点上已由 NPD/DCGM 写入对应 Condition，否则不会触发。

- **确定性隔离**：监听 `controller.unhealthyConditions`（默认 `GPUXidError=True,RDMALinkDown=True,GPUHealthy=False`），在不超过 `maxUnhealthyPercent`（默认 `5%`，小集群保底 `maxUnhealthyMin: 1`）时打上 `scclabs.dev/node-unhealthy=true:NoSchedule`。
- **疑似聚合与主动诊断**：同一节点在 `aggregationWindow`（默认 `30m`）内收到至少 `minDistinctTasks`（默认 `2`）个不同任务的 `Suspected` `NodeReport` 时，打临时污点 `scclabs.dev/node-suspected=true:NoSchedule` 并绕开 Kueue 启动诊断 Job。**必须设置 `controller.diagnosticImage`**；未设置时报告停在 `Pending`，节点不会被打污点。诊断结果以 `minMetricValue` 判定（默认 `0`，只看 Job 退出码），不达标则升级为永久隔离。
- **Confirmed 快捷路径**：`severity: Confirmed` 且 `skipDiagnostic: true`（或未配置 `diagnosticImage`）时，预算内直接永久隔离，不跑诊断。
- **与 `trainjob` 联动**：在 `trainjob` values 中配置 `controller.unhealthyNodeTaints: "scclabs.dev/node-unhealthy"`（勿配 `node-suspected`）。同时建议在 Kueue 开启 `waitForPodsReady`（参见 [`examples/kueue/kueue-wait-for-pods-ready.yaml`](../examples/kueue/kueue-wait-for-pods-ready.yaml)），使因节点隔离无法调度的成组任务超时退回队列。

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
