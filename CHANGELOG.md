# 变更记录

本文记录每个发布版本对用户可见的变化。格式参考 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，版本号遵循语义化版本。

- 每一节列出的条目都来自合并到 `main` 的提交或 PR，括号内为 PR 号或提交短哈希。
- 版本号与标签一致，也与 `charts/trainjob/Chart.yaml` 的 `version` 对应。
- 升级前的检查与回滚方法见 [运维手册 §3](docs/operations.md#3-升级)。

## 未发布

### 修复

- 轮次对象只在结果落库之后删除，`endRun` 与 `stopRound` 不再先删后写（7e398e7，PR #59）。
- 残留的旧对象不再被误认为本任务的轮次，owner UID 不符时不再计为抢占（43ebf63，PR #52）。
- `modelMounts` 的路径与 `sharedStorage`、`publicData` 或其它 `modelMounts` 相等或互相嵌套时，无论 claim 是否相同，都以 `MountPathConflict` 挂起；落在 `/dev/shm` 下时以 `InvalidMountPath` 挂起（PR #62）。
- TrainJob 的 `activeDeadlineSeconds` 到期后，任务以 `Failed/MaxRuntimeExceeded` 结束，不再消耗重启预算（PR #63）。

### 变更

- `NodeFailure` 不再消耗用户的 `maxRestarts`，改为消耗新增的 `faultTolerance.maxNodeFailures`（默认 20，耗尽后 `Interrupted/NodeFailuresExhausted`）。
- 容器以非 0 退出时也会检查所在节点，节点异常则归类为 `NodeFailure` 并排除该节点，不再在坏节点上反复重启。

### 新增

- 控制器参数 `--unhealthy-node-conditions` / `--unhealthy-node-taints`（Helm `controller.unhealthyNodeConditions` / `unhealthyNodeTaints`），可接入 NPD/DCGM 等写入的节点 Condition 或隔离污点。
- worker 容器使用 `terminationMessagePolicy: FallbackToLogsOnError`，最先失败容器的退出输出写入 `status.lastFailureSummary` 并在看板展示。
- 控制器的契约测试（envtest）覆盖 CRD 校验、默认值，以及渲染产物能否通过真实 Trainer CRD（3eb02c4，PR #49）。
- 端到端验证脚本与 `make test-e2e`，覆盖六个验证场景（PR #50）。
- 参考文档：架构、CRD 参考、Reason 与状态参考、排障手册、用户指南、安全与权限、设计决策、已知限制、运维手册（PR #53 至 #61）。

## 0.3.1

- `BenchmarkSuite` 的步骤也携带 `spec.instanceTypeRef`（7d5f1b2，PR #47）。
- Chart 版本与镜像版本更新为 0.3.1（b66bbe4，PR #48）。

## 0.3.0

### 新增

- `spec.instanceTypeRef`：引用集群级 `InstanceType`，在内存中展开 worker 规格与调度字段，并以 `status.instanceType` 回写（4ecb7c0，PR #45）。引用失效时任务以 `InstanceTypeReady=False` 挂起，不创建 `TrainingRuntime`。
- `spec.modelMounts`：直接引用 ModelHub 的 `ModelCache`，解析为只读共享挂载，并以 `status.modelMounts` 回写坐标（4ecb7c0，PR #45）。缓存未就绪时以 `ModelMountsReady=False` 挂起。

### 修复

- 轮次与终态指标改为在状态落库成功之后计数（ba69ba5）。
- 状态比较时纳入 condition 的内容（2c8002c）。
- `BenchmarkSuite` 的失败步骤在恢复时重试（c15c3e4）。
- `BenchmarkSuite` 中不在 `workerCounts` 内的步骤会被清理（06f40ae）。
- `TrainTaskGroup` 中不再属于该组的 `TrainTask` 会被清理（c148c9f）。
- `AlreadyExists` 之后的 `TrainTask` 读取错误不再被吞掉（632f358，PR #21）。

### 其它

- CI 增加生成物漂移检查：`make manifests generate` 之后工作区必须干净（4ee9c60）。
- 修正文档中的 Kueue 版本与 webhook 描述，并补充无 cert-manager 的安装方式（d8debfe、e7425ea、975ac31）。
- 增加 CPU 与 GPU 队列的验证示例（f5daac3、a3811bf）。
- 修正 `Env` 字段的注释并重新生成 CRD（4e03177）。

## 0.2.2

### 修复

- 先持久化轮次结果，再删除轮次对象（af59e9e）。

### 其它

- CI 恢复测试与 lint，发布前必须通过测试（69fa687）。
- 为 `TrainTaskGroup` 与 `BenchmarkSuite` 的调谐器补充测试（ed653ab）。
- 修复 lint 中的 goconst 与测试写法问题（e8ddce9）。
- Chart 版本更新为 0.2.2（13689d6）。

## 0.2.1

- 修复构建时重复传递 `--platform` 的问题，Chart 版本更新为 0.2.1（e94877f，PR #10）。

## 0.2.0

首个标签版本。相对于未打标签的初始开发版本（API group 为 `trainpilot.wutz.dev`），API group 改为 `trainjob.scclabs.dev`（PR #7）。**从初始开发版本升级的对象需要按新 group 重建，不能直接原地迁移。**

### 新增

- `TrainTaskGroup`（超参扫描，支持 Grid 与 Random）、`BenchmarkSuite`（按 `workerCounts` 逐级运行 nccl-tests）、`InstanceType` 与 Workspace 传播（PR #6）。
- Pod 配置字段、RDMA 覆盖与 GPU 秒计量（da4cf3d）。

### 变更

- 排队与整体准入交给 Kueue，算子不再自行排队（PR #4）。
- 多机任务允许任意 GPU 数量（PR #2）。

### 修复

- Webhook 注入初始 `suspend` 时任务进入 `Queued`，而不是被判为抢占（PR #8）。
- Webhook 校验缺陷与 JobSet DNS hostname（PR #1）。

### 其它

- 清理公开发布不应包含的环境细节（PR #3）。
- 文档与 `AGENTS.md`、`DESIGN.md` 翻译为中文，并准备发布（PR #9）。
