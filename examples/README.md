# 示例索引

本目录的文件分三类：可直接提交的 `TrainTask` 示例、Kueue 队列的参考配置，以及验收场景。每个文件的用途、前置条件与验证状态如下。

“已验证”指仓库内的记录显示该场景在某个环境中跑通过。“未验证”指文件存在，但没有在对应环境中跑过。两者的区别见 [已知限制 §3](../docs/known-limitations.md#3-未验证的能力)。

## TrainTask 示例

| 文件 | 用途 | 前置条件 | 验证状态 |
| --- | --- | --- | --- |
| [nccl-single-node.yaml](nccl-single-node.yaml) | 单机 8 卡 NCCL all-reduce 基准，同时覆盖 Kueue（如已配置队列）、worker 渲染、计量与看板 | 8 张 A100 的节点；nccl-tests 镜像；命名空间 `trainjob-demo` | 未验证：没有在 GPU 集群上运行 |
| [nccl-multi-node.yaml](nccl-multi-node.yaml) | 双机 16 卡跨节点 NCCL，验证 `NNODES`、`NODE_RANK`、`MASTER_ADDR`、`hostNetwork` 与 `rdma/hca` 的渲染 | 两个 8 卡节点，支持 RDMA；只需 nccl-tests 开发镜像（CUDA 源码内嵌） | 未验证：多机 RDMA 没有在集群中验证 |

`nccl-multi-node.yaml` 的 CUDA 源码来自 [multi-node-allreduce.cu](multi-node-allreduce.cu)，内嵌在 YAML 的 `command` 中。修改 `.cu` 后用 `make example-multi-node` 重新生成 YAML，不要直接编辑 YAML 中的源码。

## Kueue 队列参考

这些文件给集群管理员使用，创建 `ResourceFlavor`、`ClusterQueue` 与 `LocalQueue`。`TrainTask` 只通过 `spec.queueName` 引用队列名，不会创建这些对象。已在 Kueue v0.20.2（`kueue.x-k8s.io/v1beta2`）上验证。

| 文件 | 用途 | 与其它文件的关系 |
| --- | --- | --- |
| [kueue/queues.yaml](kueue/queues.yaml) | GPU 通用参考配置，配额 32，LocalQueue 名为 `gpu`。集群管理员的起点 | 能同时放下多个整任务 |
| [kueue/queues-gpu-small.yaml](kueue/queues-gpu-small.yaml) | 小配额 GPU 队列，配额 3，LocalQueue 名为 `gpu-small`，供验收场景 05 使用 | 与 `queues.yaml` 对象名不同，可并存 |
| [kueue/queues-cpu.yaml](kueue/queues-cpu.yaml) | 无 GPU 的队列，配额 cpu 2 / memory 6Gi，LocalQueue 名为 `cpu`，供验收场景 06 使用 | 与 GPU 队列互不影响，可并存 |

## 验收场景

[verification/](verification/) 下的六个 YAML 与 `make test-e2e` 配套，按顺序在 `trainjob-demo` 命名空间执行。每个场景的期望结果、Kueue 前置步骤和停止/继续/重跑的命令见 [verification/README.md](verification/README.md)。

| 文件 | 场景 | 是否需要 Kueue 队列 |
| --- | --- | --- |
| `01-basic.yaml` | 2 worker 正常退出 | 否 |
| `02-restart.yaml` | 第一轮失败、第二轮成功 | 否 |
| `03-budget.yaml` | 重启预算耗尽 | 否 |
| `04-max-runtime.yaml` | 最长运行时长到达 | 否 |
| `05-queue.yaml` | GPU 整任务成组排队，需要 `queues-gpu-small.yaml` | 是 |
| `06-queue-cpu.yaml` | 无 GPU 的成组排队，需要 `queues-cpu.yaml` | 是 |

场景 01 至 04 与 06 只使用 `busybox` 镜像，不需要 GPU。场景 05 的每个 worker 请求 3 张 GPU。在没有 GPU 节点的集群上，05 只能验证 Kueue 的准入：第一个任务被准入，其余保持 `Queued`，被准入的 GPU 任务的 Pod 停在 `Pending`，阶段停在 `Starting`，不会进入 `Running`。这是 `test/e2e/verify.sh` 中的断言。

仓库记录显示，六个场景在本地测试集群的 `make test-e2e` 中全部通过（2026-12-01，见 PR #52 的验证记录）。该集群没有 GPU 节点，PR 中也注明未覆盖 GPU、RoCE 与 BenchmarkSuite。

## 选择示例的建议

- 第一次安装后想确认 operator 工作正常：从 `verification/01-basic.yaml` 开始，它不需要 GPU。
- 想看单机 GPU 的完整路径：`nccl-single-node.yaml`，需要 8 卡节点。
- 想验证跨节点 RDMA：`nccl-multi-node.yaml`，并先确认节点的 `rdma/hca` 资源与网络配置。
