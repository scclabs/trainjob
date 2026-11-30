# 验收场景

按顺序在 `trainjob-demo` 命名空间执行，每条后面是对应的期望结果。

```bash
NS=trainjob-demo
kubectl apply -n $NS -f examples/verification/01-basic.yaml
kubectl -n $NS get traintask verify-basic -w
```

| 文件 | 场景 | 期望 |
| --- | --- | --- |
| `01-basic.yaml` | 2 worker 正常退出 | `Succeeded`，`meteredSeconds>0`，两个 worker 的 `NODE_RANK` 分别为 0/1 |
| `02-restart.yaml` | 第一轮失败、第二轮成功 | 经历 `Recovering`，`restartCount=1`，`round=2`，最终 `Succeeded`，`runID` 不变 |
| `03-budget.yaml` | 永远失败，`maxRestarts=2` | 3 轮后 `Failed`，`reason=RestartsExhausted`，`restartCount=3` |
| `04-max-runtime.yaml` | 运行超过 120s | `Failed`，`reason=MaxRuntimeExceeded`，worker 被回收 |
| `05-queue.yaml` | 3 个整机任务抢 3 张卡的配额（Kueue 准入） | 一个 `Running`，其余 `Queued`；释放后下一个被 Kueue 准入并开始。需先 `kubectl apply -f examples/kueue/queues-gpu-small.yaml`（`kueue.x-k8s.io/v1beta2`；通用 GPU 队列见 `queues.yaml`，已在 Kueue v0.20.2 验证） |
| `06-queue-cpu.yaml` | 无 GPU：3 个任务抢 cpu 2 / memory 6Gi 的配额（Kueue 准入） | 一个 `Running`，其余 `Queued`；释放后依次准入。需先 `kubectl apply -f examples/kueue/queues-cpu.yaml`（`kueue.x-k8s.io/v1beta2`；与本表其它场景的 GPU 队列互不影响） |
| `../nccl-single-node.yaml` | 单机 8 卡 NCCL | pod 日志出现 `Avg bus bandwidth`，任务 `Succeeded` |
| `../nccl-multi-node.yaml` | 双机 16 卡跨节点 NCCL | 日志 `RESULT: OK (all 16 ranks agreed)` |

停止 / 继续 / 重跑：

```bash
kubectl annotate traintask verify-basic trainjob.scclabs.dev/action=stop=$(date +%s)
kubectl annotate traintask verify-basic trainjob.scclabs.dev/action=continue=$(date +%s)
kubectl annotate traintask verify-basic trainjob.scclabs.dev/action=rerun=$(date +%s)
```

抢占重排（operator 侧回收当前轮）：

```bash
kubectl -n $NS delete trainjob -l trainjob.scclabs.dev/task=verify-basic
# 期望：phase=Recovering，preemptionCount+1，随后进入下一轮，runID 不变
```
