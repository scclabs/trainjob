# 开发、测试与发布

## 目录结构

```text
cmd/main.go                           trainjob 控制器入口（3 个 Reconciler + UI + Webhook）
api/v1alpha1/                         TrainTask、TrainTaskGroup、BenchmarkSuite Schema
internal/controller/                  TrainTask / TrainTaskGroup / BenchmarkSuite 调谐器
internal/render/                      TrainingRuntime / TrainJob 渲染与 InstanceType 展开
internal/webhook/v1alpha1/            TrainTask 准入校验
internal/ui/ & internal/metrics/      只读看板与 Prometheus Collector
pkg/{naming,sweep,benchmark}/         共享命名截断、超参展开与基准指标解析库
charts/trainjob/                      Helm Chart
```

研发红线与自动生成文件规范见 [`AGENTS.md`](../AGENTS.md)。

## 常用校验命令

```bash
make manifests generate fmt vet  # 生成 CRD/RBAC（含 sync-helm-crd/rbac）与 DeepCopy
make test                        # 单元测试（fake client）
make test-contract               # envtest 契约测试（真实 apiserver + Trainer/Workspace/NodeReport CRD）
make lint                        # golangci-lint（若本机 Go 高于 go.mod，用 GOTOOLCHAIN=go1.27.0 bin/golangci-lint run）
make helm-lint                   # 校验并渲染 charts/trainjob
make build                       # 编译 bin/manager
make test-e2e                    # 针对 KUBECONFIG 集群跑 examples/verification 验收
```

## 发布

推送 `v<major>.<minor>.<patch>` 标签（或在 `main` 分支手动触发并传入 `version`）将运行 [`.github/workflows/release.yml`](../.github/workflows/release.yml)，构建并推送：

- 多架构镜像：`ghcr.io/scclabs/trainjob:<version>`（及 `:latest`）
- OCI Helm Chart：`oci://ghcr.io/scclabs/charts/trainjob:<version>`
