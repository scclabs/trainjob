# 已知限制

本文汇总当前版本已经确认的行为偏差、未修复的缺陷，以及尚未验证的能力。每一条都注明依据，并标明状态。

- **以代码为准**：文档与代码不一致时，本文以代码行为为准，修复方向由维护者另行决定。
- **状态**分三种：`待决定`（修复方向未定）、`已知缺陷`（确认是错误，尚未修复）、`未验证`（代码存在，但没有在目标环境中验证）。
- 本文不记录尚未实现的功能规划。规划类内容应另立文档。

## 1. 文档与代码不一致

### 1.1 `MountPathConflict` 只比较完全相等的路径

- **现象**：`modelMounts` 与 `sharedStorage` 或 `publicData` 的挂载路径不完全相同、但存在前缀关系时（例如 `/models` 与 `/models/qwen2`），任务不会被拒绝。
- **代码行为**：`resolveModelMounts`（`internal/controller/modelmounts.go`）用一张以清理后路径为键的表检查冲突。该表由 `sharedStorage` 与 `publicData` 初始化，再加入每个 `modelMount` 的路径。只有路径完全相等且 claim 不同时，才以 `MountPathConflict` 挂起。claim 相同的完全相等路径允许通过。
- **依据**：`internal/controller/modelmounts.go` 约第 58–64 行与第 107–110 行；测试 `TestModelMountsRejectPathConflict` 覆盖了 sharedStorage 的完全相等情况。
- **影响**：前缀重叠的挂载不会被拒绝，可能在运行时才暴露覆盖问题。`sharedStorage` 与 `publicData` 之间的重叠由 webhook 的 `validateMounts` 检查（该检查使用前缀重叠），但 `modelMounts` 不经过它。
- **状态**：`待决定`。需要决定是在代码中增加前缀重叠检查，还是接受现状。文档以现状为准。
- **更正**：早先版本的本文与 `docs/crd-reference.md` §4、`docs/reasons.md` 写过"代码不检查 `sharedStorage`"，这一说法是错的，已在本条目修正。

### 1.2 `DeadlineExceeded` 计入重启预算，而不是直接终止

- **现象**：文档容易让人以为，最长运行时长到达时任务会直接进入 `Failed/MaxRuntimeExceeded`。
- **代码行为**：有两条路径。
  - 计量时长达到 `maxRuntimeSeconds`：由 `endRun` 直接终止，进入 `Failed/MaxRuntimeExceeded`，不经过重启预算。
  - TrainJob 的 `Failed` 条件原因为 `DeadlineExceeded`：`trainJobOutcome` 返回 `MaxRuntimeExceeded`，随后走 `finishRound`，按**重启预算**计数并进入 `Recovering`，直到预算耗尽才 `Failed/RestartsExhausted`。
- **依据**：`internal/controller/traintask_controller.go` 中 `DeadlineExceeded` 的判定（约第 1256 行）与 `finishRound`。
- **影响**：如果外部为 TrainJob 设置了 `activeDeadlineSeconds`，超时会反复重试直到耗尽重启预算，而不是立即终止。本仓库渲染的 TrainJob 不设置该字段，因此这条路径只在外部设置时出现。
- **状态**：`待决定`。是把它改为直接终止，还是接受现状并更新文档。

## 2. 已知缺陷

### 2.1 `endRun` 在状态落库之前删除本轮对象

- **现象**：达到最长运行时长时，如果 `Status().Update` 发生冲突，下一次调谐可能把本轮记为 `Preempted`，并错误地计入抢占预算。
- **代码行为**：`endRun` 先调用 `deleteRound`，再由 Reconcile 收尾处的 `Status().Update` 持久化结束状态。若写入冲突，内存中的 `StartedRound` 丢失，而 TrainJob 已被删除。下一次调谐在 `IsNotFound` 分支中，因 `StartedRound` 已为 0，走的仍是"本轮 TrainJob 被平台删除"的分支。
- **依据**：`endRun`（`internal/controller/traintask_controller.go` 约第 732–737 行）与 `IsNotFound` 分支（约第 285 行）。
- **影响**：主要影响原因码与语义（抢占统计被误加），不影响训练本身。
- **状态**：`已知缺陷`，未修复。修复方向是把 `deleteRound` 移到状态落库成功之后。修复时需要同时检查 `IsNotFound` 分支的同类问题。

### 2.2 失败轮次的 Pod 在记录后立即删除

- **现象**：失败的训练进程日志无法通过 `kubectl logs` 事后获取。
- **代码行为**：`finishRound` 记录结果后立即调用 `deleteRound`，删除本轮的 TrainJob、TrainingRuntime 与 Pod。
- **依据**：`internal/controller/traintask_controller.go` 第 708 行附近。
- **影响**：排查失败原因需要依赖外部日志系统，或训练代码自己把日志写到持久化存储。
- **状态**：这是当前的设计行为，不是缺陷。记录在此处是因为它与用户的直觉不符。见 [排障手册 §4](troubleshooting.md#4-任务反复失败最终-failedrestartsexhausted)。

## 3. 未验证的能力

以下能力代码中存在，但没有在目标环境中完整验证。文档中的相应描述应视为"按代码推断"。

| 能力 | 未验证的部分 | 原因 |
| --- | --- | --- |
| 多机 8 卡 RoCE（`hostNetwork`、`rdma/hca`） | 跨节点带宽与 RDMA 设备实际分配 | 需要带 GPU 与 RDMA 的集群 |
| `BenchmarkSuite` 与扩展效率计算 | 在真实 nccl-tests 输出上的指标解析与效率结果 | 同上 |
| Webhook 的不可变字段校验与保留名校验 | 在真实 apiserver 上经过 admission 的行为 | 需要安装 cert-manager 的测试集群 |
| Prometheus 指标与 ServiceMonitor | chart 是否渲染 ServiceMonitor 未验证 | `config/prometheus/` 存在，但 chart 的渲染结果未核对 |

## 4. 设计上的限制

这些不是缺陷，而是当前设计的边界。使用前需要知道。

- **检查点不由 operator 管理。** 抢占或重启后是否能续训，取决于训练代码自己的检查点与恢复逻辑。见 [使用指南 §7](user-guide.md#7-抢占与检查点)。
- **看板没有鉴权，并列出所有命名空间的任务。** 见 [安全与权限 §6](security.md#6-看板)。
- **webhook 默认 `failurePolicy: Ignore`。** webhook 不可达时校验被跳过，非法规格要到调谐阶段才暴露。见 [排障手册 §11](troubleshooting.md#11-webhook-没有生效非法规格被接受)。
- **没有默认值填充 webhook。** `internal/webhook/v1alpha1/traintask_webhook.go` 只实现校验，默认值由 CRD 的 kubebuilder 标记提供。
- **队列没有按用户授权。** 能在命名空间内创建 TrainTask 的用户可以使用该命名空间内的任何 LocalQueue。见 [安全与权限 §3](security.md#3-用户侧的权限)。
- **未知的注解动词会被静默忽略。** `trainjob.scclabs.dev/action` 只接受 `stop`、`continue`、`rerun`，其它值不报错。见 [排障手册 §8](troubleshooting.md#8-停止继续重跑的注解没有生效)。
- **`maxRuntimeSeconds` 比较的是计量时长。** 排队与停止的时间不计入，因此墙钟时间可能远超该值。见 [架构说明 §6.3](architecture.md#63-计量段)。
- **Kueue 只在 v0.20.2 上验证。** 更早的版本未验证，且 CRD 只 serve `kueue.x-k8s.io/v1beta2`。见 [README](../README.md) 的安装部分。

## 5. 维护说明

- 本文中的"已知缺陷"与"待决定"条目应在对应 issue 或 PR 关闭后删除或改写，不要长期留在这里。
- 每次修复一项缺陷或偏差，应在同一个 PR 中更新本文。
