# 使用指南

本文面向提交训练任务的用户，按场景说明怎么写 TrainTask、怎么挂载数据、怎么做批量实验和基准测试，以及任务运行中如何停止、继续和重跑。字段的完整定义与默认值见 [CRD 参考](crd-reference.md)，状态与原因码见 [Reason 与状态参考](reasons.md)，出现问题时看 [排障手册](troubleshooting.md)。

所有示例都假设任务位于 `trainjob-demo` 命名空间，并且集群已按 [README](../README.md) 安装好 operator。

## 1. 场景速查

| 场景 | 要用的字段 | 示例文件 |
| --- | --- | --- |
| 单机多卡训练 | `workers: 1`、`resources.gpusPerWorker` | [nccl-single-node.yaml](../examples/nccl-single-node.yaml) |
| 多机多卡训练（跨节点、RDMA） | `workers` > 1，每 worker ≥ 8 卡时自动开启 RDMA | [nccl-multi-node.yaml](../examples/nccl-multi-node.yaml) |
| 读写共享数据、读只读数据集 | `sharedStorage`、`publicData` | 见第 3 节 |
| 注入密钥或配置 | `envFrom`（推荐）、`env` | 见第 4 节 |
| 排队使用指定 GPU 配额 | `queueName` | 见第 5 节 |
| 抢占后从检查点续训 | `terminationGracePeriodSeconds` 与训练代码自身的检查点 | 见第 7 节 |
| 一次提交多组超参 | `TrainTaskGroup` 的 `sweep` 或 `members` | 见第 8 节 |
| 测多档 worker 数的扩展性 | `BenchmarkSuite` | 见第 9 节 |

## 2. 最小任务

```yaml
apiVersion: trainjob.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: hello
  namespace: trainjob-demo
spec:
  image: busybox:1.36
  command:
    - |
      echo "hello from rank ${NODE_RANK} of ${NNODES}"
  workers: 2
  resources:
    gpusPerWorker: 0
    cpu: "1"
    memory: 1Gi
```

要点：

- `command` 的每一行会被拼接后交给镜像的 `/bin/sh -c` 执行，因此可以直接使用 `${NODE_RANK}` 这类环境变量。镜像必须有 shell；distroless 镜像不支持。
- 退出码为 0 表示成功，其他值表示失败，失败会按重启预算自动重试。
- `NODE_RANK`、`NNODES`、`MASTER_ADDR`、`MASTER_PORT`、`RUN_ID`、`TASK_ID`、`RESTART_COUNT` 由 operator 注入，用户不能通过 `env` 覆盖（见 [CRD 参考 §1.5](crd-reference.md#15-保留环境变量)）。

## 3. 挂载数据

### 3.1 共享读写卷：`sharedStorage`

`sharedStorage` 是一个列表，每个元素挂载一个 PVC 到所有 worker。

```yaml
spec:
  sharedStorage:
    - claimName: project-data        # 同命名空间中已存在的 PVC
      mountPath: /data
      subPath: experiments/exp-01    # 可选，只挂载 PVC 中的子目录
```

- `claimName` 与 `mountPath` 必填，`mountPath` 必须是绝对路径。
- `readOnly` 默认为 `false`，即可读写。
- 创建任务前确认 PVC 存在且可以被多个 Pod 同时挂载（ReadWriteMany），否则多机任务会卡在 `Starting` 的 `MountingStorage` 步骤（见 [排障手册 §3](troubleshooting.md#3-任务停在-starting-或-startupcheckfailed)）。

### 3.2 只读数据集：`publicData`

`publicData` 是单个对象，用于挂载平台提供的数据集，结构与 `sharedStorage` 元素相同。`readOnly` 由用户指定，控制器不会强制只读，数据集应显式设为 `true`：

```yaml
spec:
  publicData:
    claimName: public-datasets
    mountPath: /datasets
    readOnly: true
```

`sharedStorage` 与 `publicData` 之间不能挂载到重叠的路径，webhook 会在创建或更新时拒绝。

### 3.3 模型缓存：`modelMounts`

如果集群安装了 ModelHub 的 `ModelCache`，可以直接引用缓存，不必自己管理 PVC：

```yaml
spec:
  modelMounts:
    - modelCache: qwen2-bf16-cache   # 同命名空间的 ModelCache
      mountPath: /models/qwen2       # 可省略，默认 /models/<modelCache>
```

挂载为只读。缓存尚未就绪时任务停在 `ModelMountsReady=False`，条件恢复后自动继续。细节见 [CRD 参考 §1.4](crd-reference.md#14-机型与模型缓存)。

## 4. 环境变量与密钥

有两种注入方式：

```yaml
spec:
  env:
    - name: EXPERIMENT
      value: exp-01
  envFrom:
    - secretRef:
        name: wandb-credentials      # 同命名空间的 Secret
```

**注意：凭据不要写进 `env`。** `spec` 对所有能读取该 TrainTask 的人可见，包括 `kubectl get -o yaml`。需要保密的值放进 Secret，用 `envFrom` 引用。

`envFrom` 的内容不做保留名校验，但 operator 注入的变量（如 `RUN_ID`）优先于 `envFrom`，因此同名键的最终值由平台决定。

## 5. 排队与队列

集群管理员创建 `LocalQueue` 之后，用户通过 `queueName` 选择队列：

```yaml
spec:
  queueName: gpu-small       # 本命名空间的 LocalQueue
```

- 留空时使用集群的默认队列；默认也为空时任务不走 Kueue，直接调度。
- 写 `queueName: none` 可以让单个任务跳过 Kueue，即使集群设置了默认队列。
- 队列名写错时 Kueue 不会准入，任务停在 `Queued`，直到 `queueTimeoutSeconds`（默认 24 小时）超时进入 `Interrupted/QueueTimeout`。
- 配额放不下整个任务的所有 worker 时，任务整体等待，不会只启动一部分。

排队期间不产生 Pod，所以 `kubectl get pods` 为空是正常的，见 [排障手册 §1](troubleshooting.md#1-任务一直停在-queued)。

## 6. 停止、继续与重跑

任务有三种人工操作，对应三种不同的预算影响：

| 操作 | 命令 | 行为 |
| --- | --- | --- |
| 停止 | `kubectl annotate traintask NAME trainjob.scclabs.dev/action=stop=$(date +%s)` | 释放 worker，进入 `Stopped`，保留 `runID` |
| 继续 | `... action=continue=$(date +%s)` | 同一 `runID`，重置两个预算，清空节点排除 |
| 重跑 | `... action=rerun=$(date +%s)` | `runID` 加 1，计数、排除节点、计量全部清零 |

也可以直接修改 `spec.desiredState: Stopped` 或 `Running`。

每次操作的 id 必须不同，推荐用时间戳。拼错动词（如 `resume`）会被静默忽略，应先确认 `applied-action` 是否变化，见 [排障手册 §8](troubleshooting.md#8-停止继续重跑的注解没有生效)。

修改 `image`、`command`、`workers`、`resources`、`env`、挂载等 worker 规格只能通过 `rerun` 生效。同一个 `runID` 内修改这些字段会被 webhook 拒绝。

## 7. 抢占与检查点

抢占和节点故障都会让正在运行的 worker 被回收，之后 operator 会新建一轮。要让训练从上次中断处继续，需要两件事：

1. **训练代码自己写检查点**，并且启动时检测已有检查点并恢复。检查点应写到 `sharedStorage` 挂载的路径，否则新一轮可能落在另一个节点上而读不到。
2. **给保存留出时间**：`terminationGracePeriodSeconds`（默认 30 秒，最大 3600 秒）决定 Pod 收到终止信号后能运行多久。需要保存大检查点时调大它。

环境变量 `RESTART_COUNT` 可以用来区分是否是重启后的第一次启动：

```bash
if [ "${RESTART_COUNT}" != "0" ]; then
  echo "resuming from the latest checkpoint"
fi
```

抢占不消耗用户的重启预算，但会消耗抢占预算（默认 40 次，见 [架构说明 §6](architecture.md#6-预算与计量)）。

## 8. 批量实验：`TrainTaskGroup`

`TrainTaskGroup` 用一份模板生成多个 TrainTask。两种生成方式二选一：

**超参扫描（sweep）**：

```yaml
apiVersion: trainjob.scclabs.dev/v1alpha1
kind: TrainTaskGroup
metadata:
  name: lr-sweep
  namespace: trainjob-demo
spec:
  template:
    image: mir.example.com/train/llm:1.0
    command: ["bash", "-lc", "python train.py"]
    workers: 1
    resources: { gpusPerWorker: 1, cpu: "8", memory: 32Gi }
  sweep:
    strategy: Grid                   # Grid 为笛卡尔积；Random 为确定性洗牌后截取
    envKeys: [LR, BATCH]
    values:
      LR: ["1e-4", "3e-4"]
      BATCH: ["16", "32"]
    maxTrials: 4
  maxParallelism: 2                  # 同时活跃的子任务上限，0 或留空表示不限制
```

上面会生成 4 个子任务，每个子任务的 `LR` 与 `BATCH` 作为环境变量覆盖模板中的 `env`。

**显式成员（members）**：

```yaml
spec:
  template:
    image: mir.example.com/train/llm:1.0
    command: ["bash", "-lc", "python train.py"]
    resources: { gpusPerWorker: 1, cpu: "8", memory: 32Gi }
  members:
    - name: baseline
      spec: { env: [{ name: METHOD, value: sft }] }
    - name: lora
      spec: { env: [{ name: METHOD, value: lora }] }
```

同时设置 `members` 与 `sweep` 时只使用 `members`，`sweep` 被忽略。两者都没有时 Group 报 `InvalidSpec`。

- `members` 的 `name` 在组内必须唯一，长度 1–48 字符。
- 成员的 `spec` 与 `template` 合并后成为子任务规格，同名字段以成员为准。
- `suspend: true` 会让所有子任务暂停运行，改回 `false` 恢复。
- 子任务的名字由 operator 生成（`TrialName(groupName, idx)`），在 `kubectl get traintasks -n NS` 的结果中查找即可。

## 9. 扩展性测试：`BenchmarkSuite`

`BenchmarkSuite` 按 `workerCounts` 从小到大依次创建子 TrainTask，每一档完成后才进入下一档，并计算扩展效率：

```yaml
apiVersion: trainjob.scclabs.dev/v1alpha1
kind: BenchmarkSuite
metadata:
  name: allreduce-scaling
  namespace: trainjob-demo
spec:
  image: mir.blsc.cn/library/coreweave/nccl-tests:12.9.1-devel-ubuntu22.04-nccl2.27.6-1-7c12c62
  command: ["bash", "-lc", "/opt/nccl_tests/build/all_reduce_perf -b 8 -e 8G -f 2 -g 8"]
  workerCounts: [1, 2, 4]
  resources: { gpusPerWorker: 8, cpu: "32", memory: 128Gi }
```

指标从容器输出中解析：`nccl-tests` 的 `Avg bus bandwidth` 行，或结构化 JSON 中的 `metric` 对象。容器输出取最后一个可解析的测量值。

扩展效率以**结果列表中的第一条可用指标**为基线：

```text
efficiency = (当前值 / 当前 workers) / (基线值 / 基线 workers) × 100
```

基线本身记为 `100.00`。某一档失败时控制器会删除该子任务并重试。

## 10. 常见问题

**任务提交后没有 Pod？**
先看 `status.phase`。`Queued` 时 Pod 不存在是正常的（见第 5 节）。`Starting` 时看 `status.startingStep`。

**改了 `image` 但任务没有变化？**
同一 `runID` 内 worker 规格会被 webhook 拒绝。需要 `rerun`（见第 6 节）。如果改动被接受却没生效，检查 webhook 是否可用，见 [排障手册 §11](troubleshooting.md#11-webhook-没有生效非法规格被接受)。

**为什么 `maxRuntimeSeconds` 没到就终止了？**
它比较的是计量时长，排队和停止的时间不计入。见 [排障手册 §7](troubleshooting.md#7-任务被-maxruntimeexceeded-终止但墙钟时间没到)。

**任务成功后资源还在吗？**
底层的 TrainJob 和 Pod 默认保留，直到设置 `ttlSecondsAfterFinished` 或集群默认 TTL 到期。TrainTask 本身和 status 始终保留，见 [排障手册 §13](troubleshooting.md#13-任务-succeeded-后底层对象仍然存在)。

**能在任务里看到日志吗？**
operator 不收集日志。失败轮次的 Pod 在记录结果后会被删除，日志需要由集群的日志系统或训练代码自己写到持久化存储中保留。
