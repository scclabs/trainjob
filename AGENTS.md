# trainjob — Agent 研发红线

完整架构、CRD 参考、部署配置与开发指南见 [README.md](./README.md) 与 [docs/](./docs/)。本文件仅列出必须遵守的红线与常用校验命令。

## 核心规则

- **严禁手工修改自动生成文件**：`config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`charts/trainjob/templates/crd.yaml`、`charts/trainjob/templates/rbac.yaml`、`**/zz_generated.*.go`。修改 `*_types.go` 或 RBAC 标记后执行 `make manifests generate`（自动同步 Helm CRD 与 RBAC）。
- **Webhook 启用方式**：`config/default/kustomization.yaml` 默认注释 webhook 段落；webhook 由 Helm Chart 渲染（`charts/trainjob/templates/webhook.yaml`），无 cert-manager 时需设 `webhook.enabled=false`。
- **Kueue `suspend` 语义**：Kueue 准入 Webhook 将初始 `TrainJob.spec.suspend` 置为 `true` 时，`TrainTask` 必须保持或转换至 `PhaseQueued`，严禁误判为 `ReasonPreempted`。
- **队列选择（统一标签契约）**：`render.QueueName` 读取 `metadata.labels["kueue.x-k8s.io/queue-name"]`，未设时回退 `--default-queue-name`；标签值 `"none"` 显式跳过队列（已移除废弃字段 `spec.queueName`、`spec.desiredState`、`spec.publicData`）。
- **`instanceTypeRef` 只读展开**：从 `workspace.scclabs.dev/v1alpha1` 读取集群级 `InstanceType`，仅在内存副本展开并回写 `status.instanceType`，绝不改写用户 spec；引用失效时以 `InstanceTypeReady=False/InstanceTypeUnavailable` 挂起且不创建 `TrainingRuntime`。新增调度字段时同步 `internal/render/instancetype.go` 并保持 `runID` CEL 冻结清单与 `make sync-workspace-crd` 一致。
- **`modelMounts` 只读挂载**：解析 `ModelCache` 的 `status.mountSpec`（回退 `spec.sharedFilesystem.pvcName`）为内存只读挂载（支持跨命名空间），未就绪时以 `ModelMountsReady=False` 挂起，路径冲突显式拒绝，同样列入 `runID` CEL 冻结清单。
- **`nodehealth` 解耦契约**：`nodehealth` 已拆分至独立仓库 `scclabs/nodehealth`；`trainjob` 通过 `unstructured` 按需提交 `nodehealth.scclabs.dev/v1alpha1` `NodeReport`（无 Go 模块耦合，CRD 缺席自动降级），契约测试通过 `make sync-nodehealth-crd` 同步 Schema。
- **日志规范**：首字母大写、结尾不加句号、明确指明对象类型、键值对成对平衡。

## 提交前校验

```bash
make manifests generate fmt vet
make lint          # 若本机 Go 版本高于 go.mod，使用 GOTOOLCHAIN=go1.27.0 bin/golangci-lint run
make test          # 单元测试（fake client）
make helm-lint     # 校验并渲染 charts/trainjob
make test-contract # envtest 契约测试（真实 apiserver + Trainer / Workspace / NodeReport CRD）
```
