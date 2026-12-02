# 安全与权限模型

本文说明 trainjob 的权限边界：谁能做什么、operator 自己拥有哪些权限、凭据经由哪条路径进入训练 Pod，以及看板和指标暴露了什么。字段定义见 [CRD 参考](crd-reference.md)，部署参数见 [README](../README.md)。所有结论以代码与 chart 为准，引用的文件路径均相对仓库根目录。

## 1. 权限边界一览

| 主体 | 拥有的权限 | 来源 |
| --- | --- | --- |
| 提交任务的用户 | 对 `TrainTask` / `TrainTaskGroup` / `BenchmarkSuite` 的读写。由此可以决定训练镜像、命令、挂载的 PVC、环境变量与 `envFrom` 引用的 Secret | 集群管理员通过 RBAC 授予 |
| operator（controller ServiceAccount） | 见第 2 节 | `charts/trainjob/templates/rbac.yaml`（Helm）或 `config/rbac/`（kustomize） |
| 训练 Pod（worker） | 由 `controller.workerServiceAccount` 指定的 ServiceAccount；未设置时使用该命名空间的默认 ServiceAccount | `cmd/main.go` 的 `--worker-service-account`，`internal/render/render.go` 中的 `ServiceAccountName` |
| 看板访问者 | 只读，能看到所有命名空间的任务摘要。**看板本身不做鉴权** | `internal/ui/ui.go`，见第 6 节 |

关键结论：**能创建 TrainTask 的人，等价于能在该命名空间中运行任意容器，并能挂载该命名空间的任何 PVC。** trainjob 没有在任务层面做额外的授权检查，授权完全依赖 Kubernetes RBAC 与命名空间隔离。

## 2. operator 的权限

Helm chart 生成的 ClusterRole（`charts/trainjob/templates/rbac.yaml`）授予 operator 以下权限：

| 资源 | 动词 | 用途 |
| --- | --- | --- |
| `events`（core、events.k8s.io） | create、patch | 发出 Event |
| `nodes`、`pods` | get、list、watch | 故障检测、节点隔离 |
| `pods/log` | get | 读取容器输出，供 BenchmarkSuite 解析指标 |
| `jobsets` | get、list、watch | 观察底层 JobSet |
| `trainjobs`、`trainingruntimes`（trainer.kubeflow.org） | 全部读写动词 | 渲染与管理每轮对象 |
| `trainjobs/status` | get、list、watch | 读取 Trainer 的状态 |
| `traintasks`、`traintaskgroups`、`benchmarksuites` 及其 `status`、`finalizers` | 读写 | 自身 CRD |
| `instancetypes`（workspace.scclabs.dev） | get、list、watch | 解析 `instanceTypeRef` |
| `modelcaches`（modelhub.scclabs.dev） | get、list、watch | 解析 `modelMounts` |

另有 leader election 所需的 Role（ConfigMap、Lease）。

几点需要注意：

- **operator 不读取 Secret**。ClusterRole 中没有 `secrets`，因此 operator 无法从 Secret 中取值。`envFrom` 与 `imagePullSecrets` 引用的 Secret 由 kubelet 在启动 Pod 时读取，不经过 operator。
- **operator 是集群范围的**：它对所有命名空间的 TrainTask 都有读写权限。谁能读写 operator 的 Deployment、ServiceAccount 或 ClusterRoleBinding，谁就能间接获得这些权限，应像管理其它集群控制器一样管理。
- `pods/log` 的读取权限由 operator 用于指标解析。它不会把日志写入 TrainTask 的 status。

## 3. 用户侧的权限

chart 只创建 operator 自己的权限，**不创建给终端用户的角色**。`config/rbac/` 中的 `traintask-admin-role`、`traintask-editor-role`、`traintask-viewer-role` 只在 kustomize 部署中提供，文件头注释写明它们"不被项目本身使用，供集群管理员按需分配"。

- **admin** 对 `traintasks` 拥有所有动词。
- **editor** 对 `traintasks` 拥有读写动词，不含 RBAC 管理。
- **viewer** 只读。

这三个角色当前只覆盖 `traintasks`，没有对 `traintaskgroups` 与 `benchmarksuites` 的角色。需要让用户管理批量实验或基准测试时，管理员要自行补充对应规则。

用户可以通过 TrainTask 控制的事项：

- 训练镜像与启动命令（`image`、`command`），即任意代码执行。
- 挂载同命名空间的任何 PVC（`sharedStorage`、`publicData`、`modelMounts` 的 PVC 由 ModelCache 决定）。注意 `modelMounts` 的 `namespace` 字段允许引用其它命名空间的 ModelCache，该引用是否允许由 operator 的 ClusterRole 决定，而不是由用户的权限决定。
- 环境变量与 `envFrom` 引用的 ConfigMap、Secret。
- `imagePullSecrets` 引用的名字（只能引用同命名空间的 Secret，由 kubelet 解析）。
- `queueName`，即选择命名空间内的任何 LocalQueue。Kueue 不会按用户区分队列权限，队列访问控制需要通过 Kueue 自己的策略或 RBAC 完成。
- `rdma`、`nodeSelector`、`tolerations`，即决定任务落在哪些节点上。

用户**不能**通过 TrainTask 指定 worker 的 ServiceAccount。这个值只能由 operator 的启动参数设置，因此普通用户无法借由任务提权到其它 ServiceAccount。

## 4. 凭据如何进入训练 Pod

训练需要的凭据（API token、对象存储密钥等）有两条路径，安全性不同：

| 方式 | 存放位置 | 谁能看到值 |
| --- | --- | --- |
| `env` 中写明文 | TrainTask 的 `spec`，并且会渲染进每一轮的 `TrainingRuntime` 与 `TrainJob` | 能读取 TrainTask、TrainingRuntime 或 TrainJob 的人 |
| `envFrom` 引用 Secret | Secret 本身，TrainTask 只保存名字 | 能读取该 Secret 的人。TrainTask 的读者看不到值 |

因此：

- **不要把凭据写进 `env`。** `env` 的值会出现在 `kubectl get traintask -o yaml`、`kubectl get trainingruntime -o yaml` 与 `kubectl get trainjob -o yaml` 中。Pod 的 `env` 也会明文出现。
- 使用 `envFrom` 引用 Secret，把读取权限限制在需要的人手中。
- 文档与 issue 中附带 TrainTask 的 YAML 时，要先去掉 `env` 中的值，并且不要附带 Secret 的内容。
- 控制器代码中没有把 `env` 的值写入日志、Event 或 status 的路径（按 `grep` 检查，未做运行时验证）。

## 5. 容器与节点安全

- operator **不设置** worker Pod 的 `securityContext`，因此不会请求 `privileged` 或额外的 Linux capability。最终的用户、文件系统权限取决于训练镜像本身，以及命名空间的 Pod Security admission 策略。
- `hostNetwork` 只在 RDMA 模式下开启：`spec.rdma` 为 true，或未设置且 `workers > 1` 且 `gpusPerWorker >= 8`。开启 RDMA 后，Pod 与节点共享网络命名空间，并请求 `rdma/hca` 设备（资源名由 `--rdma-resource-name` 配置）。
- `/dev/shm` 以内存卷挂载，大小受 `--shared-memory-ratio` 限制。用户不能把任何卷挂载到 `/dev/shm`，webhook 会拒绝。
- 节点故障隔离只改变调度约束，不涉及权限。

如果集群要求更严格的隔离，应在命名空间上启用 Pod Security admission（如 `restricted` 或 `baseline`）。注意：RDMA 模式需要 `hostNetwork`，与 `restricted` 策略冲突，需要为训练命名空间单独放宽。

## 6. 看板

看板（`internal/ui/ui.go`）满足以下事实：

- **没有鉴权。** 代码中没有登录、令牌或基于 RBAC 的过滤。能够访问看板端口的人，都能看到看板的内容。
- **列出所有命名空间。** `writeTasks` 对 `TrainTaskList` 不带命名空间调用 `List`，结果包含每个任务的 namespace、name、阶段、原因、GPU 数等摘要。
- **不包含 `env` 与挂载的值。** 返回的字段中没有用户环境变量。

因此，生产部署时应当：

- 不把看板直接暴露到集群外部。chart 默认创建 Ingress（`ingress.enabled: true`），如需对外访问，必须在 Ingress 层加认证（如 OAuth2 代理），或通过 `port-forward` 访问。
- 把看板视为对全集群的只读视图，授予访问权限时等同于授予"列出所有任务"的权限。

看板的数据来自 Kubernetes 对象，它本身不保存状态，也不提供修改操作。

## 7. 指标端点

- Prometheus 指标端点默认 HTTPS 并启用认证与鉴权（`--metrics-secure=true`，chart 中 `metrics.secure: true`）。抓取方需要具有对应的 `metrics-reader` 权限，相关角色在 `config/rbac/metrics_reader_role.yaml`。
- 设置 `--metrics-secure=false` 会改为明文 HTTP 且不做鉴权，仅用于调试。

## 8. 准入 Webhook

- webhook 只做字段校验，**不做授权**。谁能提交请求，由 Kubernetes 的 RBAC 决定。
- chart 默认 `failurePolicy` 为 `Ignore`（`charts/trainjob/values.yaml` 中 `webhook.failurePolicy`）。webhook 不可达时，创建与更新会直接通过、校验被跳过。在需要强制校验的环境，应改为 `Fail`，并确保 webhook 的可用性。
- webhook 拒绝 `env` 中的保留名。渲染时也会忽略同名的用户 `env`（见 [CRD 参考 §1.5](crd-reference.md#15-保留环境变量)），因此注入变量不会被用户覆盖，即使 webhook 失效也成立。但 `envFrom` 不做此校验，同名键的最终值由平台决定。webhook 的其它检查（挂载冲突、运行中冻结字段）只在 webhook 生效时才有作用，见 [架构说明 §10](architecture.md#10-准入-webhook)。

## 9. 建议的最小权限配置

1. 集群管理员创建命名空间，并用 RoleBinding 把 `traintask-editor-role` 授予团队成员，只读人员使用 `traintask-viewer-role`。
2. 需要批量实验或基准测试的团队，额外为 `traintaskgroups`、`benchmarksuites` 补充规则。
3. 设置 `controller.workerServiceAccount` 为一个权限最小的 ServiceAccount，不要留空使用默认 ServiceAccount（默认 ServiceAccount 可能被其它工作负载授予了额外权限）。
4. 凭据统一放进 Secret，用 `envFrom` 引用。
5. 看板只在受保护的网络或认证代理之后提供。
6. 按需限制 `queueName`：通过 Kueue 的 namespace 与 LocalQueue 配置决定各团队能用的配额。
7. 对训练命名空间评估 Pod Security admission 策略，注意 RDMA 模式需要的放宽。

## 10. 当前未覆盖的内容

以下事项当前代码与文档都没有覆盖，使用前需要在平台层解决：

- 任务层面的队列授权（见第 3 节）。
- 看板的用户认证与按命名空间过滤。
- 训练镜像的来源校验（如签名、白名单）。operator 不检查镜像内容。
- 训练 Pod 的网络策略。operator 不创建 NetworkPolicy。
- 指标端点的 `metrics-reader` 角色是否被正确分配，取决于部署方式，chart 不负责分配。
