# TrainJob 与 NodeHealth 架构演进、精简与诊断容错落地方案

本文档将项目代码审查结论、`nodehealth` 与 `node-problem-detector`（NPD）边界划分，以及对标火山引擎 MLP 自定义任务的诊断容错设计，收敛为一份**去过度设计、可分阶段独立交付**的执行方案。

---

## 一、核心减法原则（对初步设想的收敛与裁剪）

为避免“边治理边膨胀”，本方案确立以下 **5 条减法原则**：

1. **不自研控制面 Hang 轮询器与抓栈 Sidecar**：不让算子跨组件轮询 Prometheus/DCGM 或监听容器标准输出流。改由渲染器默认注入 `TORCH_NCCL_ASYNC_ERROR_HANDLING=1`（允许用户覆盖），利用 PyTorch/NCCL 原生 Watchdog 将集合通信死锁/卡死直接转化为带错误栈的**非 0 退出**，复用现有 `FallbackToLogsOnError` ➔ `LastFailureSummary` 链路。
2. **不开辟 K8s `Event` 第三输入通道，不写外部 NPD 适配器**：`nodehealth` 严格只保留两个输入源——单机确定性硬件故障走 **NPD/DCGM `NodeCondition`**，应用层灰故障与人工上报走 **`NodeReport` CRD**。
3. **不保留双写动作注解与废弃 Spec 字段**：移除 `applyAction` 对主对象 `annotations["applied-action"]` 的回写（省去一次主对象 `Update` 与二次 Reconcile），统一由 `status.appliedAction` 幂等去重；择机下线已废弃的 `spec.desiredState`、`spec.publicData`、`spec.queueName`。
4. **不定时写盘刷计量秒数**：既然 `status.segmentStartedAt` 已持久化，运行期取消每 30 秒一次的 `Status().Update` 刷表；Prometheus Collector 与只读看板在读取时按 `now - segmentStartedAt` 实时计算，控制器仅按剩余 `maxRuntimeSeconds` 设定单次超时唤醒。
5. **先仓内解耦定型，再平移拆仓**：先在单仓内切断 `nodehealth` 对 `pkg/benchmark` 的唯一包引用并跑通 `unstructured` 契约，最后一步无痛迁出为独立仓库 `scclabs/nodehealth`。

### 方案裁剪对照表

| 议题 | 原始复杂设想 | 优化简化后方案 | 净收益 |
| --- | --- | --- | --- |
| **分布式 Hang 检测** | 算子轮询 GPU 利用率/日志流 + 注入 `py-spy` Sidecar | 默认注入 `TORCH_NCCL_ASYNC_ERROR_HANDLING=1`，交由训练框架原生 Watchdog 超时退出 | 零新增 CRD 字段、零外部监控依赖，避免数据预处理阶段误杀 |
| **NPD 对接方式** | 开发外部 NPD Adapter 将 Event 转为 `NodeReport` | 硬故障直接由 NPD 写 `NodeCondition`；`NodeReport` 仅承接任务侧灰故障与人工上报 | 砍掉独立 Adapter 组件与高噪 K8s Event Informer |
| **人工上报慢卡节点** | 新增专用子资源或 CLI 服务接口 | 复用边沿注解 `trainjob.scclabs.dev/action=report-worker:<idx>:<id>`，单次写 `status` 生效 | 零新增 API，1 次 Reconcile 完成拉黑换机 + 后台报修 |
| **运行期秒级计量** | 每 30s 改写 `status.meteredSeconds` 落盘 etcd | 仅在段落开闭时写盘；UI/Metrics 读取端按 `segmentStartedAt` 动态计算 | 运行期 etcd 写负载下降 >95%，消除父级 Group 无效唤醒 |
| **不可变字段校验** | CRD CEL + Webhook 双写维护（当前已出现漏项漂移） | 补齐 CRD `XValidation` CEL 全字段冻结，逐步弱化直至可选裁撤 Webhook | 消除 `webhook.enabled=false` 下的规则绕过及 `cert-manager` 强依赖 |

---

## 二、总体目标架构（NPD + `nodehealth` + `trainjob` 三层闭环）

```text
┌──────────────────────────────────────────────────────────────────────────────┐
│ L3 工作负载容错层：scclabs/trainjob                                          │
│  • 容错分账：maxRestarts(代码) / maxPreemptions(抢占) / maxNodeFailures(机障)│
│  • 快速止损：status.excludedNodes（单任务立即换机，不等后台压测结束）        │
│  • 归因上报：首崩 Rank 摘要提取 + 自动/人工(report-worker)投递 NodeReport    │
└───────────────┬──────────────────────────────────────────────▲───────────────┘
                │ 契约 ②：unstructured 创建 NodeReport CRD      │ 契约 ③：Watch Node
                │ (可选探测：未装 nodehealth 时自动静默跳过)   │ • node-suspected: 仅拦新调度
                ▼                                              │ • node-unhealthy: 秒级迁出在途轮次
┌──────────────────────────────────────────────────────────────┴───────────────┐
│ L2 集群节点仲裁自愈层：scclabs/nodehealth（独立仓库 & 一体化 Helm Chart）    │
│  • 全局熔断：QuarantineBudget（池内 suspected + unhealthy 节点数 ≤ 5%）      │
│  • 确定性快路：消费 NodeCondition ──▶ 直接打 scclabs.dev/node-unhealthy      │
│  • 灰故障慢路：聚合时间窗内 ≥2 个不同 taskRef 的 Suspected NodeReport        │
│               ──▶ 打 scclabs.dev/node-suspected（拦新任务，保在途任务）      │
│               ──▶ NodeAffinity 排队等待空闲后运行独占 GPU 诊断 Job           │
│               ──▶ 达标摘除污点(Cleared) / 失败升级永久隔离(node-unhealthy)   │
└──────────────────────────────────────────────────────────────▲───────────────┘
                                                               │ 契约 ①：NodeCondition
┌──────────────────────────────────────────────────────────────┴───────────────┐
│ L1 单机探针层：node-problem-detector (NPD Subchart) + DCGM                   │
│  • 检测 GPU Xid 致命码 / 掉卡 / NVLink 断连 / RoCE & IB 网卡端口 Down        │
└──────────────────────────────────────────────────────────────────────────────┘
```

### 跨层核心契约红线
1. **双污点严格区分**：
   - `scclabs.dev/node-suspected:NoSchedule`：**仅阻止新 Pod 调度**。`trainjob` 的 `--unhealthy-node-taints` **严禁**配置该污点，确保同节点上其他健康存量任务不被误杀，待存量任务自然结束后由排队中的诊断 Job 接手压测。
   - `scclabs.dev/node-unhealthy:NoSchedule`：**确诊故障**。`trainjob` 监听到该污点或 `NodeReady=False` 后立即中断落在该节点上的当前轮次，计入 `nodeFailureCount` 免责换机重排。
2. **零代码依赖交互**：`trainjob` 不在 `go.mod` 引入 `nodehealth`，统一通过 `RESTMapper` 探测 + `unstructured` 创建确定性命名的 `NodeReport`（如 `<task>-<uid[:6]>-r<run>-<round>-<node>`，天然防重）。

---

## 三、分阶段可执行实施清单

### Phase 0：存量边界缺陷修复（零破坏、优先合入）

本阶段不改变任何外部 API 语义，仅修复代码审查定位到的 6 处确定性缺陷。

| 序号 | 目标文件 | 具体修改内容 |
| --- | --- | --- |
| 0.1 | `internal/controller/modelmounts.go` | 修复 `tasksForModelCache` 仅按 `client.InNamespace(obj.GetNamespace())` 列表的缺陷：改为全命名空间（或基于 `FieldIndexer`）匹配 `mount.Namespace`，解决跨命名空间引用公共 `ModelCache` 预热就绪后不唤醒任务的问题。 |
| 0.2 | `internal/nodehealth/report_controller.go` | `buildDiagnosticJob` 将 `PodSpec.NodeName` 直绑改为必填 `NodeAffinity`（`kubernetes.io/hostname In [nodeName]`），走 `kube-scheduler` 等待节点存量 Pod 释放 GPU，消除因 GPU 暂时繁忙触发 kubelet 拒绝（`OutOfnvidia.com/gpu` + `BackoffLimit: 0`）导致误封健康节点的隐患。 |
| 0.3 | `internal/nodehealth/report_controller.go` | `diagnosticJobName` 在名称超过 63 字符时附加 6 位 SHA-256 短哈希后缀，防止长前缀相同的报告发生 Job 名称碰撞。 |
| 0.4 | `pkg/sweep/sweep.go` | `mergeFaultTolerance` 补齐 `MaxNodeFailures` 指针拷贝，修复 `TrainTaskGroup` 成员级覆盖被静默丢弃的问题。 |
| 0.5 | `charts/nodehealth/templates/rbac.yaml` | 为 `nodehealth` ClusterRole 补齐 `nodereports/finalizers` 的 `update` 权限（在拆仓前同步为 `internal/nodehealth` 补齐 RBAC 注释标记）。 |
| 0.6 | `cmd/main.go`、`internal/ui/ui.go` | 为 `ui.Server` 注入 `DefaultQueueName` 并透传至 `render.QueueName`，修复使用全局默认队列的任务在看板上显示无队列的问题；将 `charts/trainjob/values.yaml` 中无鉴权看板的 `ingress.enabled` 默认值改为 `false`。 |

**Phase 0 验收标准**：
- 新增对应回归单测（跨 NS `ModelCache` 唤醒、GPU 繁忙节点诊断排队、`MaxNodeFailures` 合并、默认队列 UI 展示）；
- `make manifests generate fmt vet test helm-lint lint` 全部零告警通过。

---

### Phase 1：代码去重、性能优化与单一落盘重构（内部瘦身）

在不改动 CRD Schema 的前提下，消除重复样板与大规模运行时的 API Server / etcd 压力。

1. **切断 `nodehealth` 内部耦合，收敛公共工具**：
   - 将 `internal/nodehealth/report_controller.go` 中用到的 `ParseMetric`/`ParseFloat` 内聚至 `internal/nodehealth`（约 60 行，直接返回 `*nhv1alpha1.DiagnosticMetric`），使 `nodehealth` 对本仓其他包达到 **0 import**，为 Phase 3 拆仓扫清障碍。
   - 在 `trainjob` 侧合并重复的 63 字符哈希截断函数（统一收口至 `internal/render` 或 `pkg/naming`）、统一 `workspace`/`kueue` 标签与注解透传函数、统一挂载路径重叠校验函数，删除 `internal/controller/node_health.go` 与 `rules.go` 的重复解析样板。
2. **用 `DefaultUnstructuredConverter` 精简 `InstanceType` 解析**：
   - 重写 `internal/render/instancetype.go` 的 `ParseInstanceType`：定义内部强类型映射结构体，通过 `runtime.DefaultUnstructuredConverter.FromUnstructured` 一步反序列化 `corev1.ResourceList` 与 `[]corev1.Toleration`，删减约 180 行手工类型分支断言。
3. **统一 `TrainTaskReconciler` 单一 `Status().Update` 出口**：
   - 将分段计量与归档逻辑（`accrueMetering`/`closeSegment`/`recomputeMetered`）抽离至独立文件 `internal/controller/metering.go`；
   - 让 `finishRound` 复用 `delta.deferDelete(round)` 与延迟 Event 队列，移除 `finishRound` 内部提前调用的 `r.Status().Update` 及 `errStatusConflict`，确保每次 `Reconcile` 仅在函数末尾落盘一次状态。
4. **消除运行期 30s 计量写放大 + 补齐秒级 `Node` Watch 与缓存索引**：
   - **停止定时刷表**：删除 `runningRequeue = 30s` 触发的周期性 `MeteredSeconds` 写盘；运行中仅当配置了 `MaxRuntimeSeconds` 时返回精确的 `RequeueAfter: remainingRuntime`。在 `internal/metrics/metrics.go` 与 `internal/ui/ui.go` 中增加纯函数 `LiveMeteredTotals(&task.Status, now)`，读取时实时叠加当前开放段落时长。
   - **秒级节点故障感知**：在 `TrainTaskReconciler.SetupWithManager` 中注册 `Watches(&corev1.Node{}, ...)`，配合自定义 `predicate.Funcs`（仅当 `isNodeUnhealthy` 判定结果由 `false` 变为 `true` 或节点删除时放行），将关联 `TrainTask` 入队，故障重排延迟从 30s 降至秒级。
   - **索引与指标基数治理**：通过 `mgr.GetFieldIndexer().IndexField` 为 `TrainTask.spec.instanceTypeRef` 与 `NodeReport.spec.nodeName` 建立内存索引替代全表扫描；`trainjob_task_metered_*` 单任务时间序列仅对非终态（或最近完成窗口内）任务暴露，新增集群汇总 Counter 防止 Sweep 历史任务拉爆 Prometheus 基数。

**Phase 1 验收标准**：
- 单测验证 `Running` 阶段无事件时 0 次额外 `Status().Update`，且 UI `/api/tasks` 与 Prometheus Collector 返回随时间递增的精确计量值；
- 单测验证节点被打上 `--unhealthy-node-taints` 污点时立即触发 `TrainTask` 进入 `Recovering`（`ReasonNodeFailure`）；
- `internal/render/instancetype.go` 代码行数缩减 >50%，全部现有 `instancetype_test.go` 用例无感通过。

---

### Phase 2：对标火山引擎 MLP 打通诊断容错闭环

以最小改动补齐“集合通信卡死快速退出 + 自动/人工坏机上报 + 异步验机”闭环：

1. **注入通信容错默认环境变量（替代复杂 Hang 检测器）**：
   - 在 `internal/render/render.go` 的 `platformEnv`（非保留变量，允许用户在 `spec.env` 显式覆盖）默认注入 `TORCH_NCCL_ASYNC_ERROR_HANDLING=1`，确保多机训练发生对端掉线或通信死锁时由 NCCL Watchdog 主动中断并输出异常栈至容器终止日志。
2. **首崩节点灰故障自动投递 `Suspected` `NodeReport`**：
   - 在 `internal/controller/node_health.go` 新增无依赖上报器 `maybeReportSuspectedNode`（启动时通过 `RESTMapper` 检查 `nodehealth.scclabs.dev/v1alpha1` `NodeReport` 是否存在，受 `--enable-node-reporting` 开关控制，默认开启）：
     - **触发条件 A**：`StartupCheckFailed` 超时（排除镜像拉取失败与容器配置错误），针对仍未 `Ready` 的 Pod 所在节点上报 `reason: StartupTimeout`；
     - **触发条件 B**：运行期非 0 退出且节点尚未被判为 `Unhealthy`，当首崩容器 `LastFailureSummary` 命中硬件/通信异常特征（如 `NCCL`、`ECC`、`Xid`、`ibv_`、`CUDA error: hardware`）时，将该首崩节点同时加入本任务 `status.excludedNodes`（单任务立即换机止损）并创建 `Suspected` `NodeReport`（交由 `nodehealth` 跨任务聚合验机）。
3. **支持用户一键上报指定 Worker 慢卡/暗病节点（对标 `mlp ml_node report`）**：
   - 简化动作注解机制：仅读取 `trainjob.scclabs.dev/action`，通过 `status.appliedAction` 幂等记录（不再回写 `metadata.annotations`），扩展支持 `report-worker=<workerIndex>:<id>`（或 `report-node=<nodeName>:<id>`）：
     - 从 `status.workers` 解析目标节点名 ➔ 加入 `status.excludedNodes` ➔ 投递 `NodeReport(severity=Suspected, source=user, taskRef=ns/name)` ➔ 以 `ReasonNodeFailure` 优雅终止当前轮次并免责拉起新一轮。

**Phase 2 验收标准**：
- 契约测试与单测覆盖：模拟 2 个不同 `TrainTask` 在同一节点先后出现 NCCL 超时 ➔ 各自立即通过 `excludedNodes` 换机恢复 ➔ `nodehealth` 聚合达 `minDistinctTasks=2` 自动给该节点打 `node-suspected` 并拉起 `NodeAffinity` 诊断 Job；
- 未安装 `NodeReport` CRD 的集群中，`TrainTask` 正常容错运行且无报错日志。

---

### Phase 3：API 收敛与 `nodehealth` 独立拆仓（架构收官）

1. **拆分 `scclabs/nodehealth` 独立仓库并融合 NPD 交付**：
   - 将已零耦合的 `api/nodehealth`、`internal/nodehealth`、`cmd/nodehealth`、`charts/nodehealth`、`Dockerfile.nodehealth` 迁入独立仓库 `scclabs/nodehealth`；
   - 在独立仓恢复标准单算子 Kubebuilder 工程（`make manifests` 自动生成 RBAC 与 CRD、补充 `nodehealth` 专属 Prometheus 指标：当前隔离节点数、熔断拦截次数、诊断 Job 成功/失败计数）；
   - 在 `charts/nodehealth` 中将上游 `node-problem-detector` 作为可选 Subchart（`npd.enabled`）封装，内置 GPU Xid（31/48/63/64/74/79/94/95）与 RoCE/IB 链路状态检测规则集，实现一条 `helm install` 开箱即用；
   - 在 `trainjob` 仓库清理 `nodehealth` 目录与 `.github/workflows/release.yml` 中的双镜像/双 Chart 捆绑发布逻辑，仅保留 `make sync-nodehealth-crd` 同步 CRD YAML 用于契约测试。
2. **`trainjob` CRD 模型演进收敛**：
   - 补齐 `api/v1alpha1/traintask_types.go` 中 CRD CEL `XValidation` 的全量 `runID` 冻结字段（补入 `command`、`modelMounts`、`nodeSelector`、`tolerations`、`env`、`envFrom`、`sharedStorage`、`imagePullSecrets`），消除无 Webhook 部署时的校验缺口；
   - 移除已废弃的 `spec.desiredState`、`spec.publicData`、`spec.queueName`；
   - 将 `BenchmarkSuiteSpec` 收敛为内嵌 `template: TrainTaskSpec` + `workerCounts` + `suspend`，彻底消除与 `TrainTaskSpec` 的字段手工同步成本。

---

## 四、统一校验与上线门禁

每个阶段提交前均须通过以下校验命令（遵循 [`AGENTS.md`](../AGENTS.md) 规范）：

```bash
make manifests generate fmt vet
make lint          # 检查代码规范与日志成对键值
make test          # 全量单元测试（fake client）
make helm-lint     # 校验并渲染 Helm Charts
make test-contract # envtest 真实 apiserver Schema 与 CEL 规则契约测试
```
