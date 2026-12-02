# 贡献指南

感谢你关注 trainjob。本文说明如何搭建开发环境、如何提交改动，以及提交前需要通过哪些检查。代码层面的硬性规则（自动生成文件、Webhook 与 Kueue 的约定、调谐不变量）见 [AGENTS.md](AGENTS.md)，本文不重复。

## 先读什么

- [AGENTS.md](AGENTS.md)：开发规则与不能手改的生成文件。
- [docs/architecture.md](docs/architecture.md)：调谐骨架与各模块职责。
- [docs/known-limitations.md](docs/known-limitations.md)：已经确认但尚未修复的偏差。开工前先看一眼，避免重复报告。
- `DESIGN.md` 是与本项目无关的设计风格文档，**不是**架构设计，不要据此推断实现。

## 开发环境

- Go 版本以 `go.mod` 为准。本机版本高于它时，用 `GOTOOLCHAIN=<go.mod 中的版本>` 运行 lint，见 AGENTS.md。
- 不需要集群即可运行 `make test`。`make test-contract` 需要 envtest 的 `kube-apiserver` 与 `etcd`，首次运行会下载。
- 真实集群与 GPU 场景只能手工验证，见 `examples/verification/README.md`。

## 提交改动

1. 从最新的 `main` 开分支。一个分支只解决一个问题，一个问题对应一个 PR。
2. 提交信息采用 Conventional Commits，格式与仓库历史一致，例如 `fix(controller): ...`、`feat(api): ...`、`docs: ...`、`test(...): ...`。
3. PR 描述包含三部分：问题（现象与依据）、改动、验证（运行的命令与结果）。没有验证的部分要明确写出“未验证”。
4. 行为变化要同步文档。文档以代码为准：`reasons.md`、`crd-reference.md`、`troubleshooting.md` 等描述的行为必须与合并后的代码一致。
5. 面向用户的变化在 [CHANGELOG.md](CHANGELOG.md) 的“未发布”下记一条。

## 提交前的检查

| 改动类型 | 需要通过的检查 |
| --- | --- |
| 任何 Go 代码 | `make test`（会执行 `manifests generate fmt vet`） |
| 任何 Go 代码 | `make lint`（本机 Go 高于 `go.mod` 时用 `GOTOOLCHAIN` 版本运行） |
| `*_types.go` 的校验标记，或渲染出的 Trainer 对象结构 | `make test-contract`，并在 `test/contract` 补用例 |
| `charts/trainjob` | `make helm-lint` |
| `*_types.go` 或标记 | `make manifests generate`，把生成结果一起提交 |

`make test` 之后 `git status` 必须干净。CI 的 `Verify generated manifests` 会检查这一点：标记改了但生成物没提交，CI 会失败。

**不要手改生成文件**：`config/crd/bases/*`、`config/rbac/role.yaml`、`**/zz_generated.*.go`。`charts/trainjob/templates/crd.yaml` 由 `hack/sync-helm-crd.sh` 从 `config/crd/bases` 同步，同样不要手改。

## 测试放在哪一层

- **单元测试**（`make test`）：基于 fake client，不校验 schema，也不经过 admission。调谐逻辑的测试放在这里，例如 `internal/controller`。
- **契约测试**（`make test-contract`）：真实 apiserver 上检查 CRD 的校验与默认值，以及渲染产物能否通过真实的 Trainer CRD。它不启动控制器，因此不能证明调谐行为。
- **端到端**（`make test-e2e`）：对 `$KUBECONFIG` 指向的集群运行 `test/e2e/verify.sh`，场景见 `examples/verification/`。会在集群中创建对象，只在测试集群上运行。

修 bug 时先写一个会失败的测试，再修代码，并确认测试在修复前确实失败。

## 调谐代码的几条约定

这些约定来自 [AGENTS.md](AGENTS.md) 与 `internal/controller`，改动前先读懂：

- 先 `Update` 再写 status。`stop`、`continue`、`rerun` 落在 spec 或注解上，纯 status 写入会丢掉它们。
- 计数先记入 `roundMetricDelta`，只有 `Status().Update` 成功后才 `apply()`。新增计数时必须走这条路径，否则冲突重试会重复计数。
- 删除轮次对象（`deleteRound`、`deferDelete`）必须在结果落库之后。
- 外部 CRD（`InstanceType`、`ModelCache`）以 unstructured 读取，解析结果只在内存中展开，不回写用户 spec。

## 发布

推送 `v<major>.<minor>.<patch>` 标签会触发 `.github/workflows/release.yml`，构建镜像与 Helm Chart。发布前把 `charts/trainjob/Chart.yaml` 的 `version` 与 `appVersion` 更新为该版本，并把 CHANGELOG 的“未发布”整理为该版本一节。发布流程的细节见 AGENTS.md。

## 安全与隐私

- 不要把凭据、kubeconfig 或训练数据提交到仓库。
- 提交 issue 时，去除 TrainTask 的 `env` 中的值，见 [排障手册 §15](docs/troubleshooting.md#15-需要提交问题时应附带的信息)。
- 漏洞相关的讨论请参考 [安全与权限](docs/security.md)，并在提交前确认不会在公开 issue 中暴露细节。

## 许可

本项目以 [LICENSE](LICENSE) 中的 Apache License 2.0 发布。
