# 设计决策

本文记录 trainjob 的关键设计决策：每项决定是什么、代码如何体现、取舍是什么。机制细节见 [架构说明](architecture.md)，字段见 [CRD 参考](crd-reference.md)。

每项决定都区分两类信息：

- **代码与文档中已记录的内容**：可以直接在仓库中核对。
- **理由**：仓库中没有明确记录的，标注为"理由未记录"，并给出从实现推断的可能原因。这类推断不是设计者的原话，需要维护者确认后再当作依据。

决定被推翻时，应新增一条记录并注明取代关系，而不是直接改写旧条目。

| 编号 | 决定 | 状态 |
| --- | --- | --- |
| D1 | 成组调度交给 Kueue，而不在 operator 内实现 | 已采纳 |
| D2 | operator 自己渲染每轮的 `TrainingRuntime`，不复用外部预置的 runtime | 已采纳 |
| D3 | JobSet 的 `failurePolicy.maxRestarts` 固定为 0，重启只由 operator 决定 | 已采纳 |
| D4 | 重启预算与抢占预算分账 | 已采纳 |
| D5 | 运行（run）与轮次（round）两层模型 | 已采纳 |
| D6 | 最长运行时长按计量时长判定，而不是墙钟时间 | 已采纳 |
| D7 | 节点故障隔离只在单次运行内有效 | 已采纳 |
| D8 | 外部 CRD（InstanceType、ModelCache）以 unstructured 读取，缺失时不阻止 operator 启动 | 已采纳 |
| D9 | 动作以注解下发，spec 的变化先于 status 持久化 | 已采纳 |
| D10 | 指标在 status 持久化成功后才计数 | 已采纳 |
| D11 | `TrainTaskGroup` 与 `BenchmarkSuite` 只创建和汇总子 TrainTask，不直接操作 Trainer 对象 | 已采纳 |
| D12 | 看板只读，所有动作通过修改 Kubernetes 对象完成 | 已采纳 |

---

## D1 成组调度交给 Kueue

**决定**：整任务的排队、配额判断与成组放行由 Kueue 完成。operator 只为 `TrainJob` 打上队列标签，并以 `spec.suspend: true` 创建。

**代码体现**：`internal/render/render.go` 中，队列名非空时才设置 `TrainJob` 的挂起标记（约第 567 行）。`QueueName` 的解析规则见 [架构说明 §8](architecture.md#8-排队与队列解析)。

**取舍**：
- 收益：配额与整任务准入的逻辑不需要在本仓库重新实现。配额放不下整个任务时不会部分放行，这一点由 Kueue 保证。
- 代价：不装 Kueue 时只能靠调度器直接调度，没有配额与准入。Kueue 的 `suspend` 语义还要求 operator 区分"排队挂起"与"抢占"（见 D4 与 [架构说明 §7](architecture.md#7-故障分类与节点隔离)）。

**理由**：仓库中没有明确记录。从实现推断，这样可以让 operator 专注于训练生命周期，而把准入策略交给一个专门的组件。

---

## D2 operator 自己渲染 `TrainingRuntime`

**决定**：每一轮都由 operator 渲染一份 `TrainingRuntime`，`TrainJob` 只引用它。不复用用户或平台预置的 runtime。

**代码体现**：`internal/render/render.go` 负责渲染 Pod 规格，包括 hostNetwork、RDMA 设备、`/dev/shm`、挂载、环境变量、亲和性与容忍。`README.md` 把这一点列为架构前提。

**取舍**：
- 收益：Pod 规格完全由本仓库决定。保留名 env、节点排除、RDMA 自动开启等规则可以在一处实现，不依赖外部模板的正确性。
- 代价：渲染逻辑必须与 Trainer 的 CRD 保持兼容，因此有 `make test-contract` 专门校验渲染产物能通过真实 Trainer CRD。新增调度字段时还要同步 `internal/render/instancetype.go`。

**理由**：仓库中的文档只说明了"pod 规格完全可控"，没有列出备选方案。推断的原因是需要按轮次改写 Pod 规格（例如节点排除只在运行内生效），外部预置模板无法做到。

---

## D3 JobSet 的 `maxRestarts` 固定为 0

**决定**：JobSet 的 `failurePolicy.maxRestarts` 固定为 0。底层从不自行重启，所有重启都由 operator 创建新一轮完成。

**代码体现**：`internal/render/render.go` 第 238 行附近 `FailurePolicy: &jobsetv1alpha2.FailurePolicy{MaxRestarts: 0}`。`README.md` 也写明了这一点。

**取舍**：
- 收益：重启账本只有一份，即 operator 的 `restartCount` 与 `preemptionCount`。原因码、退避时间与节点隔离都依赖这一点，否则 JobSet 自己的重启会绕过这些规则。
- 代价：单个 Pod 失败时，整个 JobSet 会被视为失败并由 operator 重建，而不是只重启失败的 Pod。

**理由**：仓库中的文档说明了"重启账本归 operator 所有"，没有解释为什么不让 JobSet 重启单个 Pod。推断的原因是分布式训练中单个 worker 失败通常意味着整个进程组需要重来。

---

## D4 重启预算与抢占预算分账

**决定**：应用类失败（`ExitCode`、`StartupCheckFailed`）消耗 `maxRestarts`。节点故障（`NodeFailure`）消耗 `maxNodeFailures`。抢占类结束（`Preempted`）消耗 `maxPreemptions`。三者互不影响。

**代码体现**：`finishRound` 先对相应计数加一，再与上限比较（见 [架构说明 §6.1](architecture.md#61-预算分账)）。默认值分别是 10、20 与 40。

**取舍**：
- 收益：用户自己的代码错误与平台抢占、硬件故障被区分开。抢占与坏节点不是用户的过错，不应该耗尽用户的重启次数。节点故障仍有独立上限，避免集群大面积故障时无限重排。
- 代价：需要判断"抢占"与"排队挂起"的区别。Kueue 的初始挂起是 `Queued`，不是抢占。这一区分在 `AGENTS.md` 中被列为必须遵守的规则。

**理由**：仓库中的文档说明了分账的规则，但没有解释默认值为什么是 10 与 40。默认值的理由未记录。

---

## D5 运行与轮次两层模型

**决定**：`spec.runID` 表示用户可见的一次运行，`status.round` 表示运行内的第几次尝试。自动重启只增加 round，`rerun` 才增加 runID。

**代码体现**：对象名为 `render.Names(task, round)`，形如 `<task>-r<runID>-<round>`。`beginRun` 在 runID 变化时清零计数、排除节点与计量段。

**取舍**：
- 收益：用户看到的"第几次运行"与底层的"第几次尝试"分开。自动重试不会让用户误以为运行了新的版本。
- 代价：对象名称与标签较多，排障时需要同时看 runID 与 round。`rerun` 会清零计量，这一点在 [排障手册 §7](troubleshooting.md#7-任务被-maxruntimeexceeded-终止但墙钟时间没到) 中单独说明。

**理由**：仓库中的 `docs/architecture.md` §3 说明了模型，没有解释为什么用两层。推断的原因是要让 `RUN_ID` 在自动重启时保持不变，而每轮的底层对象仍然不重名。

---

## D6 最长运行时长按计量时长判定

**决定**：`maxRuntimeSeconds` 比较的是 `status.meteredSeconds`，即所有计量段之和。排队与停止的时间不计入。

**代码体现**：`accrueMetering` 更新当前段，达到上限时调用 `endRun`（见 [架构说明 §4](architecture.md#4-调谐骨架)）。

**取舍**：
- 收益：长时间排队不会消耗用户的运行时长配额。
- 代价：墙钟时间可能远超设定值，用户需要理解这一点。这一点在 [已知限制 §4](known-limitations.md#4-设计上的限制) 中列出。

**理由**：仓库中有明确的语义说明，但没有记录为什么选择计量时长而非墙钟时间。推断的原因是运行时长限制通常用于控制资源消耗，而不是等待时间。

---

## D7 节点隔离只在单次运行内有效

**决定**：`status.excludedNodes` 在 `continue` 与 `rerun` 时都会清空。上限 8 台，超出时按先进先出淘汰。

**代码体现**：见 [架构说明 §7](architecture.md#7-故障分类与节点隔离)。

**取舍**：
- 收益：节点恢复后不会被永久排除。
- 代价：如果节点长期故障，每次 `continue` 都会重新尝试它，可能再次失败一次。

**理由**：仓库中未记录。推断的原因是节点故障往往是暂时的，而排除列表本身是运行态的，不应该成为长期状态。

---

## D8 外部 CRD 以 unstructured 读取

**决定**：`InstanceType` 与 `ModelCache` 以 unstructured 方式读取。对应 CRD 未安装时，operator 仍能启动，只是相关任务挂起。与 `devbox`（v0.8 起通过标签把资源注入完全交给 workspace Pod webhook）不同，`trainjob` 必须在控制器内提前解析 `InstanceType` 并把完整资源、RDMA 与调度字段渲染进 `TrainingRuntime`/`TrainJob`。

**代码体现**：只有在 REST mapping 存在时才注册对应的 watch（见 [架构说明 §9](architecture.md#9-外部-crd-的读取方式)）。`internal/render/instancetype.go` 按 `workspace.scclabs.dev/v1alpha1` 真实 CRD 严格解析 `cpu`/`memory`/`gpu`/`gpuModel`/`ephemeralStorage`/`rdma`/`nodeSelector`/`tolerations`，在独立内存副本中展开而不改写 `task.Spec`，并把生效资源回写到 `status.resources` 与 `status.gpuType`；上游 CRD 通过 `make sync-workspace-crd` 同步到 `test/contract/testdata/` 由 `make test-contract` 校验。同时已删除仅打标的 `spec.instanceType`，防止 Pod webhook 在 Kueue 准入之后二次补齐资源造成配额账目不一致。

**取舍**：
- 收益：trainjob 不强依赖 workspace 或 modelhub 的编译期 API，可单独安装；同时 Kueue 在 `TrainJob` 层面按完整模板计算整组配额，与最终 Pod 规格完全一致，且渲染器能正确计算 `/dev/shm`、RDMA 模式（HostNetwork/Multus/IB）与纯 CPU（`gpu=0`）场景。
- 代价：unstructured 读取在编译期不检查字段名，需要依靠 `test/contract` 里的上游 CRD 契约测试守卫字段一致性。

**理由**：Kueue 在 Pod 创建之前就基于 `TrainJob` 模板核算整组配额，若等 Pod 创建阶段再由 workspace webhook 注入资源会导致配额账目错配；此外渲染 `/dev/shm` 与 RDMA 网络模式也依赖预先知晓内存与 RDMA 规格。

---

## D9 动作以注解下发，spec 先于 status 持久化

**决定**：`stop`、`continue`、`rerun` 通过注解下发。`stop` 与 `rerun` 会修改 spec，因此必须先 `Update` 再重新调谐。

**代码体现**：`applyAction` 在 Reconcile 的最前面执行，且只用 `Update` 写 spec。`applyStatusAction` 处理只影响 status 的 `continue`（见 [架构说明 §4](architecture.md#4-调谐骨架)）。[架构说明 §4](architecture.md#4-调谐骨架) 也要求先 Update 后写 status。

**取舍**：
- 收益：动作不会因为纯 status 写入而丢失。
- 代价：每个动作至少需要两次写入与两次调谐。注解值每次必须不同，否则会被视为已应用。

**理由**：仓库中的规则已经明确，理由是"纯 status 写入会丢掉这些变化"（见 `docs/architecture.md` §4）。

---

## D10 指标在持久化成功后才计数

**决定**：本次调谐决定的计数增量先记入 `roundMetricDelta`，只有 `Status().Update` 成功后才调用 `apply()`。

**代码体现**：见 [架构说明 §4](architecture.md#4-调谐骨架) 与 [Reason 与状态参考 §5](reasons.md#5-prometheus-指标)。

**取舍**：
- 收益：冲突重试不会重复计数。
- 代价：指标比实际状态晚一次调谐才可见。新增指标时必须遵守这一规则。

**理由**：仓库中的规则已经明确，理由是冲突重试会导致重复计数。

---

## D11 `TrainTaskGroup` 与 `BenchmarkSuite` 不直接操作 Trainer 对象

**决定**：两者只创建并汇总子 TrainTask。所有训练生命周期逻辑集中在 `TrainTask` 控制器。

**代码体现**：`internal/controller/traintaskgroup_controller.go` 与 `benchmarksuite_controller.go` 只读写 TrainTask。见 [架构说明 §2](architecture.md#2-三个-crd)。

**取舍**：
- 收益：预算、计量与重启语义只需维护一份。
- 代价：子任务的状态需要经过一层汇总才能到达 Group 或 Suite，延迟略高。

**理由**：仓库中的文档说明了这一点，理由是"所有排队、重启、计量语义只需在 TrainTask 控制器中维护一份"。

---

## D12 看板只读

**决定**：看板不保存状态，不提供修改操作。所有动作都通过 Kubernetes API 修改 TrainTask 对象完成。

**代码体现**：`internal/ui/ui.go` 只读取 TrainTask 列表。见 [安全与权限 §6](security.md#6-看板)。

**取舍**：
- 收益：看板不会成为第二个事实来源。
- 代价：看板没有鉴权，不能作为受控的操作入口。需要操作时必须使用 `kubectl` 或平台的其它入口。

**理由**：未在仓库中单独记录。从实现推断，看板只读可以避免它成为第二个事实来源，状态始终以 Kubernetes 对象为准。

---

## 维护说明

- 本文不重复机制细节。机制变化时应同步更新 [架构说明](architecture.md)，本文只在取舍改变时修改。
- "理由未记录"的条目需要维护者补充理由，或者确认推断。在此之前不应把它们当作设计者的意图。
