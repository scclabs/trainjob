# TrainJob 常见功能扩展实施方案

> 本文档面向 `trainjob`（当前基线 `v0.4.1`，API Group `trainjob.scclabs.dev/v1alpha1`）的后续版本规划，结合大规模分布式 GPU 训练平台的典型生产诉求，梳理建议补齐的常见功能，并给出可直接落地的 API 设计、架构实现、安全约束、验收标准与分期路线图。

---

## 1. 现状基线与设计边界

### 1.1 已有核心能力（v0.4.1）

当前项目已形成清晰的分布式训练编排闭环：

- **排队与成组调度**：通过 `metadata.labels["kueue.x-k8s.io/queue-name"]`（回退 `--default-queue-name`）对接 Kueue 整任务准入；支持排队超时（`queueTimeoutSeconds`）。
- **三层诊断容错**：独立预算管理 `maxRestarts` / `maxPreemptions` / `maxNodeFailures`；故障节点 FIFO 排除（`status.excludedNodes`）；默认注入 `TORCH_NCCL_ASYNC_ERROR_HANDLING=1`；命中灰故障特征自动向独立仓库 `scclabs/nodehealth` 提交 `Suspected` `NodeReport`。
- **计量与生命周期**：按段记录 `status.segments[]` 与实时 `LiveMeteredTotals`；支持 `spec.suspend`、`spec.runID` 不可变冻结与 `stop` / `continue` / `rerun` / `report-worker` / `report-node` 动作注解。
- **平台目录与批量编排**：支持 `instanceTypeRef` 只读内存展开、`modelMounts` 只读挂载、`TrainTaskGroup`（显式成员与 Grid/Random 超参扫描）与 `BenchmarkSuite`（扩展效率基准测试）。
- **可观测性**：受鉴权保护的 Prometheus 指标端点（`:8443`）与内置只读看板（`:8082`）。

### 1.2 扩展设计红线

所有新增功能必须继续遵守以下架构原则：

1. **严禁手工修改自动生成文件**：CRD、RBAC、Helm 模板与 `zz_generated.*.go` 一律通过 `make manifests generate` 同步。
2. **只读展开原则**：引用外部目录资源（如 `InstanceType`、`ModelCache`）时，仅在内存中展开并回写 `status`，绝不改写用户 `spec`。
3. **`runID` 不可变冻结契约**：凡影响 worker Pod 规格、挂载或调度的新增字段，必须同步加入 `TrainTask` 的 CEL 冻结规则与 Webhook 校验，确保同一 `runID` 内规格一致。
4. **解耦与降级**：对外部组件（Kueue、`nodehealth`、`workspace`、`modelhub`、Prometheus Operator）保持弱耦合，CRD 缺席时可清晰降级或显式挂起，不阻塞核心 reconcile 链路。
5. **安全默认开启**：默认遵循 `strictWorkerSecurity`、禁止路径遍历与特权逃逸、敏感凭据严禁明文落入 CRD `spec`。

---

## 2. 建议功能总览与优先级矩阵

| 编号 | 功能模块 | 优先级 | 解决的核心痛点 | 主要涉及代码目录 | 建议版本 |
| --- | --- | --- | --- | --- | --- |
| F1 | 拓扑感知调度（TAS） | **P0** | 多机 RDMA/NVLink 训练跨交换机/跨机房调度导致通信带宽腰斩 | `api/v1alpha1/`, `internal/render/`, `internal/webhook/` | v0.5.0 |
| F2 | 训练僵死检测与主动看门狗 | **P0** | Pod 保持 Running 但 DataLoader 死锁或存储卡死导致 GPU 长期空转 | `api/v1alpha1/`, `internal/controller/`, `internal/metrics/` | v0.5.0 |
| F3 | 优雅抢占与 Checkpoint 协同 | **P0** | 抢占或人工停止时缺少统一信号/钩子落盘，导致数小时训练进度丢失 | `api/v1alpha1/`, `internal/render/`, `internal/controller/` | v0.5.0 |
| F4 | 受控容器编排扩展（文件挂载 / Scratch / InitContainer / SA） | **P0** | 无法挂载 ConfigMap/Secret 配置文件、本地 NVMe 临时盘或通过 InitContainer 拉取代码 | `api/v1alpha1/`, `internal/render/`, `internal/webhook/` | v0.5.0 |
| F5 | 生命周期事件通知（Webhook Sink） | **P1** | 长任务终态、排队超时或节点故障缺少飞书/钉钉/Slack/回调推送 | `api/v1alpha1/`, `internal/notify/`（新增）, `cmd/main.go` | v0.6.0 |
| F6 | 可观测性增强包（SLI 指标 + ServiceMonitor + 告警规则） | **P1** | 缺少排队/启动延迟分布、Goodput 指标及开箱即用的 Prometheus/Grafana 配置 | `internal/metrics/`, `charts/trainjob/templates/`, `docs/` | v0.6.0 |
| F7 | 看板增强与 `kubectl-trainjob` CLI 插件 | **P1** | 看板仅支持单表只读，命令行手写 `--overwrite` 注解易错且缺日志聚合 | `internal/ui/`, `cmd/kubectl-trainjob/`（新增） | v0.6.0 |
| F8 | `TrainTaskGroup` 高阶编排（Fail-Fast 与指标汇总） | **P1** | 批量实验配置错误时仍耗尽全部 256 个 trial，且缺少最优超参汇总 | `api/v1alpha1/`, `internal/controller/` | v0.6.0 |
| F9 | 异构加速器抽象与弹性训练演进 | **P2** | `nvidia.com/gpu` 资源名硬编码，难以适配国产/异构卡与碎片算力弹性伸缩 | `internal/render/`, `cmd/main.go`, `api/v1alpha1/` | v0.7.0 |
| F10 | 多租户网络隔离与计量账单可靠归档 | **P2** | 多租户缺少自动 NetworkPolicy 隔离，且 `TrainTask` 删除后计量段易丢失 | `internal/controller/`, `internal/render/`, `internal/metering/` | v0.7.0 |

---

## 3. 分项详细实施方案

### F1（P0）：拓扑感知调度（Topology-Aware Scheduling, TAS）

#### 3.1.1 背景与痛点
当前 `internal/render/render.go` 仅支持按 `kubernetes.io/hostname` 反亲和与 `gpuType` 节点筛选。在多机 8 卡 RDMA（RoCE/IB）或 NVLink 域训练场景下，若 worker 被分散到不同 Leaf 交换机或不同可用区，AllReduce 带宽会显著下降。Kueue v0.10+ 已原生提供 Topology-Aware Scheduling（TAS）。

#### 3.1.2 API 与契约设计
在 `TrainTaskSpec` 中新增可选的 `topology` 字段，并纳入 `runID` 冻结清单：

```go
// TopologySpec controls rack/block/switch-level co-location for multi-worker jobs.
type TopologySpec struct {
    // Required enforces strict placement within a single topology domain label,
    // e.g. "topology.kubernetes.io/zone" or "cloud.provider.com/topology-block".
    // +optional
    // +kubebuilder:validation:MaxLength=253
    Required string `json:"required,omitempty"`

    // Preferred expresses a soft preference for co-location within a topology domain.
    // +optional
    // +kubebuilder:validation:MaxLength=253
    Preferred string `json:"preferred,omitempty"`
}
```

校验规则（CEL + Webhook）：
- `required` 与 `preferred` 互斥（同一任务仅设置其一，避免语义冲突）。
- 仅允许合法的 Kubernetes label key 格式。

#### 3.1.3 渲染与控制器实现
1. **Kueue TAS 模式（启用队列时）**：
   - 在 `internal/render/render.go` 的 `allowedKueueAnnotations` 中放行 `kueue.x-k8s.io/podset-required-topology`、`kueue.x-k8s.io/podset-preferred-topology` 与 `kueue.x-k8s.io/podset-unconstrained-topology`。
   - 当 `spec.topology.required` 或 `preferred` 非空时，渲染到 `TrainingRuntime` 内 worker PodTemplate 的对应 Kueue 注解中。
2. **无 Kueue 降级模式（未启用队列或 `queue-name=none`）**：
   - 将 `topology.required` / `preferred` 翻译为标准 Pod `affinity.podAffinity`（匹配同 `app.kubernetes.io/instance` 与 `trainjob.scclabs.dev/round` 的 worker，使用指定 `topologyKey`）。
3. **`InstanceType` 联动**：
   - 在 `internal/render/instancetype.go` 中预留从 `InstanceType` 读取默认拓扑域的能力（用户显式声明优先）。

#### 3.1.4 验收标准
- 单元测试覆盖 Kueue 模式与非 Kueue 降级模式的 PodTemplate 渲染断言。
- CEL 与 Webhook 测试验证 `required`/`preferred` 互斥及同一 `runID` 内不可修改。
- envtest 契约测试验证生成的 `TrainingRuntime` 与 `TrainJob` 通过真实 apiserver 校验。

---

### F2（P0）：训练僵死检测与主动看门狗（Stall / Hang Detection）

#### 3.2.1 背景与痛点
当前启动阶段具备 15 分钟 `StartupCheckFailed` 超时，运行期依赖 `TORCH_NCCL_ASYNC_ERROR_HANDLING=1`。但实际生产中大量“假死”并非 NCCL 报错，而是：
- DataLoader 多进程死锁或远程对象存储/NFS 挂载卡死；
- 单个 worker GPU 掉卡但进程未退出，其余 rank 永久阻塞；
- 训练脚本死循环无输出，Pod 维持 `Running` 状态空耗数十小时 GPU 计量。

#### 3.2.2 API 与契约设计
在 `FaultTolerance` 结构体中新增可选配置 `stallDetection`：

```go
type StallDetectionSpec struct {
    // Enabled turns on active hang detection while the task is Running.
    Enabled bool `json:"enabled,omitempty"`

    // LogInactivitySeconds triggers recovery when rank-0 (or all workers) produce
    // no stdout/stderr output for this duration. Minimum 300s, default 1800s.
    // +optional
    // +kubebuilder:validation:Minimum=300
    // +kubebuilder:validation:Maximum=86400
    LogInactivitySeconds int64 `json:"logInactivitySeconds,omitempty"`

    // Action controls how a confirmed stall is handled: "Restart" (default) or "Fail".
    // +optional
    // +kubebuilder:validation:Enum=Restart;Fail
    Action string `json:"action,omitempty"`
}
```

新增原因码常量：
- `ReasonStallDetected = "StallDetected"`（默认消耗 `maxRestarts` 预算；若同时命中节点异常或可疑特征，则走 `ReasonNodeFailure` 并上报 `NodeReport`）。

#### 3.2.3 控制器实现要点
1. **低开销探测机制（避免对 apiserver/kubelet 造成日志拉取风暴）**：
   - 仅对处于 `PhaseRunning` 且 `stallDetection.enabled=true` 的任务按周期（例如 `min(LogInactivitySeconds/3, 5m)`）轮询 rank-0 Pod 日志的最后一行时间戳（`PodLogOptions{TailLines: 1, Timestamps: true}`）。
   - 解析 RFC3339 时间戳并记录到控制器内存缓存（避免高频写 etcd `status`）。
   - 若距最后日志时间超过 `LogInactivitySeconds`，再抽查其余 worker 的最后日志时间戳进行二次确认，排除仅 rank-0 静默的误判。
2. **触发恢复与诊断摘要**：
   - 确认僵死后，将最后一次日志时间戳与静默时长写入 `status.lastFailureSummary`，结束当前轮次，按 `Action` 决定进入 `Recovering` 或 `Failed`。
   - 同步记录 `trainjob_round_terminations_total{reason="StallDetected"}` 指标与 Warning Event。

#### 3.2.4 验收标准
- 单元测试覆盖：正常持续输出不触发、超过静默阈值触发 `StallDetected`、日志拉取临时失败不误杀任务、`Action=Fail` 直接终止。
- 压测验证：100 个 Running 任务开启僵死检测时，控制器内存与 apiserver QPS 增量可控。

---

### F3（P0）：优雅抢占与 Checkpoint 协同（Graceful Preemption & Checkpoint Hook）

#### 3.3.1 背景与痛点
当前已提供 `terminationGracePeriodSeconds`（默认 30s，最大 3600s），但缺少标准的 Checkpoint 目录约定、抢占信号通知与 `preStop` 钩子支持，算法侧往往需要自行拼装复杂的退出脚本。

#### 3.3.2 API 与契约设计
在 `TrainTaskSpec` 中新增 `checkpoint` 配置（纳入 `runID` 冻结清单）：

```go
type CheckpointSpec struct {
    // Dir is the checkpoint directory inside the container (must fall under a
    // writable sharedStorage mountPath). Injected as CHECKPOINT_DIR env var.
    // +kubebuilder:validation:Pattern=`^/[^ ]*$`
    // +kubebuilder:validation:MaxLength=512
    Dir string `json:"dir"`

    // PreStopCommand is an optional shell command executed by kubelet's preStop
    // lifecycle hook before SIGTERM (e.g. touching a flag file or signaling PID 1).
    // +optional
    // +kubebuilder:validation:MaxLength=512
    PreStopCommand string `json:"preStopCommand,omitempty"`
}
```

#### 3.3.3 渲染与校验实现
1. **路径一致性校验（Webhook + 控制器）**：
   - 校验 `checkpoint.dir` 必须位于某条 `readOnly: false` 的 `sharedStorage` 挂载路径之下，避免 checkpoint 写入容器临时层导致重启后丢失。
2. **环境变量与 Lifecycle 注入**：
   - 将 `CHECKPOINT_DIR` 加入平台保留环境变量清单并自动注入所有 worker 容器。
   - 若设置 `preStopCommand`，在 worker 容器上渲染 `Lifecycle.PreStop.Exec.Command = ["/bin/sh", "-c", preStopCommand]`。
   - 当配置了 `checkpoint` 且用户未显式设置 `terminationGracePeriodSeconds` 时，默认宽限期提升至 `120s`（可通过 `--default-checkpoint-grace-seconds` 调整）。

#### 3.3.4 验收标准
- Webhook 校验拒绝 `checkpoint.dir` 指向只读挂载或未挂载路径。
- 渲染测试验证 `CHECKPOINT_DIR` 注入与 `PreStop` 钩子正确生成。

---

### F4（P0）：受控容器编排扩展（文件挂载 / Scratch / InitContainers / ServiceAccount）

#### 3.4.1 背景与痛点
当前 `TrainTaskSpec` 仅支持 PVC（`sharedStorage`）与 `ModelCache`（`modelMounts`），在真实训练场景中高频遇到以下缺口：
1. 无法将 `ConfigMap` / `Secret` 挂载为文件（如 DeepSpeed/Megatron YAML 配置、NCCL 拓扑文件、Git SSH Key）；
2. 无法声明本地临时高速缓存盘（`emptyDir`，如 NVMe scratch 目录用于解压数据集或存放临时编译缓存）；
3. 无法在训练主容器启动前通过 `initContainers` 执行代码同步、依赖校验或环境预热；
4. 无法按任务指定 `serviceAccountName`（目前仅支持全局 `--worker-service-account`），难以满足不同业务线访问对象存储（IRSA/Workload Identity）的细粒度权限隔离。

#### 3.4.2 API 与契约设计
在 `TrainTaskSpec` 中新增以下受控字段（全部纳入 `runID` 冻结清单与挂载路径冲突检测）：

```go
// ConfigMount mounts a ConfigMap or Secret as read-only files in every worker.
type ConfigMount struct {
    // ConfigMapName or SecretName (mutually exclusive via CEL).
    ConfigMapName string `json:"configMapName,omitempty"`
    SecretName    string `json:"secretName,omitempty"`
    MountPath     string `json:"mountPath"`
    // Optional sub-item projection (KeyToPath) and defaultMode.
    Items         []corev1.KeyToPath `json:"items,omitempty"`
    DefaultMode   *int32             `json:"defaultMode,omitempty"`
}

// ScratchMount mounts a per-pod EmptyDir volume for local ephemeral data.
type ScratchMount struct {
    MountPath string `json:"mountPath"`
    // Medium: "" (node disk/NVMe) or "Memory".
    Medium    corev1.StorageMedium `json:"medium,omitempty"`
    SizeLimit *resource.Quantity   `json:"sizeLimit,omitempty"`
}

// InitContainerSpec defines a restricted pre-start container.
type InitContainerSpec struct {
    Name    string          `json:"name"`
    Image   string          `json:"image"`
    Command []string        `json:"command"`
    Env     []corev1.EnvVar `json:"env,omitempty"`
    EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`
}
```

并在 `TrainTaskSpec` 中增加：
- `ConfigMounts []ConfigMount`（上限 32）
- `ScratchMounts []ScratchMount`（上限 8）
- `InitContainers []InitContainerSpec`（上限 4，自动共享 `sharedStorage`、`configMounts`、`scratchMounts` 与 `modelMounts`）
- `ServiceAccountName string`（可选，受全局 `--allow-custom-service-account` 开关控制，默认 `false` 或通过命名空间策略放行）

#### 3.4.3 安全与红线约束
- **路径冲突统一校验**：`sharedStorage`、`modelMounts`、`configMounts`、`scratchMounts` 四类挂载之间禁止路径相等或父子嵌套，禁止覆盖 `/` 与 `/dev/shm`。
- **InitContainer 安全基线**：强制继承 `strictWorkerSecurity` 安全上下文（`allowPrivilegeEscalation: false`、`capabilities.drop: ["ALL"]`），且不允许申请 GPU/RDMA 资源，默认配置合理 CPU/Memory 上限。
- **Secret 挂载权限**：`Secret` 挂载默认 `defaultMode: 0400` 且强制 `readOnly: true`。
- **ServiceAccount 最小权限**：若未开启 `--allow-custom-service-account`，Webhook 与控制器拒绝自定义 `serviceAccountName`，防止租户借用高权限 SA。

#### 3.4.4 验收标准
- 路径冲突矩阵测试覆盖四类挂载的交叉重叠、嵌套与 `..` 遍历。
- 安全测试验证 `initContainers` 在 `strictWorkerSecurity=true` 下无法提权，且 `Secret` 挂载为只读。

---

### F5（P1）：生命周期事件通知（Lifecycle Notifications）

#### 3.5.1 背景与痛点
训练任务周期长，用户无法时刻守在看板或 `kubectl get -w` 前。当任务进入终态（`Succeeded` / `Failed` / `Interrupted`）或发生关键异常（`NodeFailure`、`Preempted`、`QueueTimeout`）时，亟需推送到飞书、钉钉、Slack 或业务平台 Webhook。

#### 3.5.2 设计方案
采用**两级配置 + 异步内存队列投递**，绝不阻塞主 Reconcile 循环：

1. **Operator 级全局 Sink（Helm values 配置）**：
   - `--notification-webhook-url`（或从 Secret 挂载）、`--notification-events=Succeeded,Failed,Interrupted,NodeFailure`。
2. **Task 级可选覆盖（`spec.notifications`）**：
   - 仅允许引用同命名空间 Secret 中的 URL key（`webhookSecretRef: {name, key}`），**禁止在 CRD `spec` 中明文填写带 token 的 Webhook URL**。
   - 支持指定订阅事件列表 `events: [Succeeded, Failed, Interrupted, NodeFailure, Preempted]`。
3. **异步 Worker（`internal/notify`）**：
   - 实现 `manager.Runnable`，使用带界队列（如容量 1024）与并发 worker 消费通知事件，支持超时控制（5s）与指数退避重试（最多 3 次）。
   - 投递 Payload 采用统一 JSON Schema（含 `cluster`、`namespace`、`task`、`runID`、`round`、`phase`、`reason`、`meteredGPUSeconds`、`lastFailureSummary`、`timestamp`），并支持常见 IM 模板适配或由下游网关转发。
   - 幂等去重键：`<namespace>/<name>/<runID>/<round>/<event>`，避免控制器重复 reconcile 引起消息轰炸。

#### 3.5.3 验收标准
- 单元测试验证异步投递不阻塞 Reconcile、重试退避与幂等去重。
- 安全测试验证 SSRF 防护（可选 `--notification-allowed-hosts` 白名单，禁止访问集群内敏感地址如 `169.254.169.254`）。

---

### F6（P1）：可观测性增强包（SLI 指标 + ServiceMonitor + 告警规则）

#### 3.6.1 背景与痛点
当前已有基础 Gauge/Counter，但缺少衡量平台服务质量（SLI）的延迟分布指标，且运维团队部署后仍需手工编写 `ServiceMonitor`、`PrometheusRule` 与 Grafana Dashboard。

#### 3.6.2 指标与图表扩展
1. **新增 Prometheus 指标（`internal/metrics/metrics.go`）**：
   - `trainjob_queue_wait_seconds`（Histogram，标签：`queue`）：任务从 `Queued` 到准入的排队耗时分布。
   - `trainjob_startup_seconds`（Histogram，标签：`instance_type`）：任务从准入到全部 worker `Running` 的启动耗时分布。
   - `trainjob_active_gpus_by_namespace`（Gauge，标签：`namespace`, `gpu_type`）：按命名空间与卡型统计活跃 GPU 数。
   - `trainjob_goodput_ratio`（或通过既有 `meteredSeconds` 与总墙钟时长在 PromQL 中计算有效训练占比）。
   - 严格控制高基数标签：不将 `task` 名称放入 Histogram。
2. **Helm Chart 观测模板（`charts/trainjob/templates/`）**：
   - `servicemonitor.yaml`（由 `metrics.serviceMonitor.enabled` 控制，默认 `false`，兼容 `:8443` HTTPS + Bearer Token 鉴权）。
   - `prometheusrule.yaml`（由 `metrics.prometheusRule.enabled` 控制，内置典型告警：控制器不可用、频繁 `NodeFailure` 飙升、大量任务排队超 6h、Webhook 错误率升高）。
   - `docs/dashboards/trainjob-overview.json`：提供集群总览与单命名空间视角 Grafana 仪表盘模板。

#### 3.6.3 验收标准
- `make helm-lint` 覆盖 `serviceMonitor.enabled=true` 与 `prometheusRule.enabled=true` 两种渲染组合。
- `internal/metrics` 单元测试验证新增指标注册与零基数泄漏。

---

### F7（P1）：交互体验升级（只读看板增强 + `kubectl-trainjob` CLI 插件）

#### 3.7.1 背景与痛点
- 当前内置看板（`internal/ui`）仅展示 `TrainTask` 列表，无法查看 `TrainTaskGroup` / `BenchmarkSuite`、无法下钻查看 `segments` 时间线与 `lastFailureSummary`。
- 运维和算法用户执行 `stop`/`continue`/`rerun`/`report-worker` 时需要拼接带时间戳的 `--overwrite` 注解，易出错且不直观。

#### 3.7.2 实施方案
1. **只读看板增强（`internal/ui`）**：
   - 新增只读 API：`/api/tasks/{ns}/{name}`（单任务详情：完整 `segments`、`workers`、`excludedNodes`、`conditions`、`lastFailureSummary`）、`/api/groups`（`TrainTaskGroup` 列表与进度）、`/api/benchmarks`（`BenchmarkSuite` 列表与扩展效率曲线）。
   - 前端支持按 `namespace`、`phase`、`queue` 过滤与分页，保持零外部 CDN 依赖（`embed.FS` 单二进制内嵌）与严格只读安全边界。
2. **`kubectl-trainjob` 插件（`cmd/kubectl-trainjob`）**：
   - 遵循 Kubernetes `kubectl` 插件规范，通过 `krew` 或二进制分发：
     - `kubectl trainjob list [-n ns] [-A]`：展示阶段、卡数、实时计量时长、重启/抢占/节点故障计数。
     - `kubectl trainjob stop|continue|rerun <name>`：自动生成唯一 `<id>` 并写入 `trainjob.scclabs.dev/action` 注解，支持 `--wait` 等待状态流转。
     - `kubectl trainjob report-worker <name> <idx>` / `report-node <name> <node>`：安全摘除慢/坏节点。
     - `kubectl trainjob logs <name> [--rank 0|all] [-f]`：按当前活跃 `round` 自动定位对应 worker Pod 并聚合输出日志。

#### 3.7.3 验收标准
- UI API 单元测试覆盖筛选、分页、404 与安全响应头校验。
- CLI 单元测试覆盖各子命令对 fake client 的注解写入与 Pod 日志定位逻辑。

---

### F8（P1）：`TrainTaskGroup` 高阶编排（Fail-Fast 与指标汇总）

#### 3.8.1 背景与痛点
当前 `TrainTaskGroup` 支持最多 256 个 `members` 或 `Grid`/`Random` 超参扫描，但缺少：
- **快速失败保护**：若公共镜像或脚本存在语法错误，所有 256 个 trial 会依次排队失败，浪费集群配额与时间；
- **实验结果聚合**：用户需逐个翻看子任务日志才能对比哪个超参组合效果最好。

#### 3.8.2 API 与控制器实现
在 `TrainTaskGroupSpec` 新增：

```go
type GroupFailurePolicy struct {
    // MaxFailedTasks stops scheduling new trials and suspends/cancels remaining
    // queued trials once failedTasks reaches this threshold.
    // +optional
    // +kubebuilder:validation:Minimum=1
    MaxFailedTasks *int32 `json:"maxFailedTasks,omitempty"`

    // FailFast is shorthand for MaxFailedTasks=1.
    // +optional
    FailFast bool `json:"failFast,omitempty"`
}

type GroupMetricSpec struct {
    // Name of the JSON metric key to extract from rank-0 termination/tail logs,
    // reusing BenchmarkSuite's JSON metric parser.
    Name string `json:"name"`
    // Direction: "Maximize" (default) or "Minimize" (e.g. validation loss).
    // +kubebuilder:validation:Enum=Maximize;Minimize
    Direction string `json:"direction,omitempty"`
}
```

- **控制器行为**：
  - 当 `failedTasks >= effectiveMaxFailedTasks` 时，不再创建新子任务，并将处于 `Queued` 的子任务设为 `suspend: true`，Group `phase` 转为 `Failed`（Condition Reason `FailureThresholdReached`）。
  - 若配置 `metric`，子任务 `Succeeded` 时复用 `BenchmarkSuite` 的 JSON 指标解析器提取指标，写入 `status.bestTrial`（名称、超参值、指标值）与 `status.topTrials`（最多保留前 10 条，控制 etcd 对象大小）。

#### 3.8.3 验收标准
- 单元测试覆盖 `failFast=true`、`maxFailedTasks=N` 与 `Minimize`/`Maximize` 排名逻辑。

---

### F9（P2）：异构加速器抽象与弹性训练演进

#### 3.9.1 背景与痛点
1. **加速器资源名硬编码**：当前 `internal/render/render.go` 中 `GPUKey = "nvidia.com/gpu"` 为常量，无法直接在 AMD（`amd.com/gpu`）、昇腾（`huawei.com/Ascend910`）等异构集群复用。
2. **固定 Worker 数**：在集群碎片资源较多时，固定 `workers: 16` 可能长期排队，而 TorchElastic 允许在 `[minWorkers, maxWorkers]` 区间内先起跑再动态扩缩。

#### 3.9.2 分步实施方案
- **第一阶段（低成本快速落地）**：
  - 增加全局参数 `--gpu-resource-name`（默认 `nvidia.com/gpu`），允许集群级覆盖扩展资源名。
  - 在 `internal/render/instancetype.go` 中支持从 `InstanceType` 的加速器定义读取对应的 resource name，实现单集群内多品牌加速卡混部。
- **第二阶段（弹性训练评估与落地）**：
  - 跟踪 Kubeflow Trainer v2 原生弹性训练（Elastic Policy）与 Kueue Partial Admission 能力成熟度；
  - 在 `TrainTaskSpec` 评估引入 `minWorkers` / `maxWorkers` 与 `elastic` 策略，并确保 `status.segments[]` 在扩缩容发生时自动切段计量，保证 GPU-seconds 账单精准无误。

---

### F10（P2）：多租户隔离与计量账单可靠归档

#### 3.10.1 背景与痛点
1. **网络隔离**：多租户集群中，训练 worker 默认可互访同集群其他命名空间 Pod，存在安全合规风险。
2. **账单防丢失**：当前计量数据保存在 `TrainTask.status.segments[]` 与 Prometheus 终态 1h 窗口内；若用户提前删除 `TrainTask` 或 Prometheus 抓取中断，历史计费段可能丢失。
3. **RuntimeClass / PriorityClass**：部分集群需要通过 `runtimeClassName` 指定安全容器/特定 NVIDIA runtime，或透传 Kubernetes `priorityClassName`。

#### 3.10.2 实施方案
1. **自动 NetworkPolicy（可选开关 `--enable-task-network-policy`）**：
   - 为每个活跃 `TrainTask` 生成受 OwnerReference 管理的 `NetworkPolicy`：仅放行同 `trainjob.scclabs.dev/task` worker 之间的全端口通信（覆盖 `MASTER_PORT` 与 NCCL/RDMA 控制面），拒绝跨任务入站。
2. **计量事件可靠归档（Metering Sink）**：
   - 在每次 `RunSegment` 关段时（`internal/controller/metering.go`），向可插拔的 `MeteringSink` 发送不可变计费记录（含 `uid`、`namespace`、`name`、`runID`、`round`、`startedAt`、`endedAt`、`workers`、`gpusPerWorker`、`meteredSeconds`、`endReason`）。
   - 默认提供结构化审计日志输出（供 FluentBit/Vector 采集）与可选 HTTP Webhook Sink；删除 `TrainTask` 时通过 Finalizer 确保最后一段计量关闭并刷出后再释放对象。
3. **RuntimeClass 透传**：
   - 在 `TrainTaskSpec` 增加可选 `runtimeClassName`（纳入 `runID` 冻结清单），或通过 `InstanceType` 下发。

---

## 4. 演进路线图与分期交付计划

| 阶段 | 目标版本 | 包含功能 | 核心交付价值 |
| --- | --- | --- | --- |
| **Phase 1：生产稳定性与编排补齐** | `v0.5.0` | F1 拓扑感知调度、F2 僵死检测、F3 Checkpoint 协同、F4 受控容器编排扩展 | 消除多机通信瓶颈与 GPU 静默空转，补齐真实训练任务的挂载与初始化刚需 |
| **Phase 2：平台体验与可观测性** | `v0.6.0` | F5 生命周期通知、F6 可观测性增强包、F7 看板增强 + CLI 插件、F8 Group 高阶编排 | 降低算法工程师日常使用与排障成本，提供开箱即用的 SLI 监控告警体系 |
| **Phase 3：异构算力与企业治理** | `v0.7.0` | F9 异构加速器抽象与弹性训练、F10 多租户网络隔离与计量归档 | 支持国产/异构卡混部与商业化多租户审计计费 |

---

## 5. 研发交付与质量门禁清单

每项功能按 PR 拆分为“API/CRD + Render + Controller/Webhook + Docs/Helm”完整闭环，合并前必须通过全部门禁：

```bash
# 1. 重新生成 CRD、RBAC、DeepCopy 与 Helm 同步文件
make manifests generate fmt vet

# 2. 静态代码检查（本机 Go 版本高于 go.mod 时指定 GOTOOLCHAIN）
make lint

# 3. 单元测试与并发/安全回归测试
make test

# 4. Helm Chart 渲染与校验（覆盖新增 values 开关）
make helm-lint

# 5. envtest 真实 apiserver 契约测试（验证 CEL 规则与外部 CRD 联动）
make test-contract
```

补充检查项：
- 所有新增 `TrainTaskSpec` 调度/挂载/执行字段均已同步至 `api/v1alpha1/traintask_types.go` 的 `runID` CEL 冻结规则与 `internal/webhook/v1alpha1/traintask_webhook.go`。
- 所有新增日志遵循项目规范：首字母大写、结尾不加句号、明确对象类型、键值对成对平衡。
- 同步更新 `docs/crd.md`、`docs/architecture.md`、`docs/operations.md` 与 `charts/trainjob/values.yaml` 注释。
