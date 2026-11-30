# TrainJob Helm chart

部署 TrainJob（训练任务 Operator）。依赖集群中已有的 **Kubeflow Trainer v2** 与
**JobSet**；webhook 证书与入口证书默认由 **cert-manager** 签发。

```bash
helm install trainjob oci://ghcr.io/scclabs/charts/trainjob \
  --namespace trainjob-system --create-namespace \
  --set ingress.host=trainjob.example.com
```

## Values

| Key | Type | Default | 说明 |
| --- | --- | --- | --- |
| `image.repository` | string | `ghcr.io/scclabs/trainjob` | 控制器镜像 |
| `image.tag` | string | `""`（取 appVersion） | 镜像 tag |
| `replicaCount` | int | `2` | 副本数；leader election 保证只有一个协调器，所有副本都提供看板 |
| `leaderElection` | bool | `true` | 开启 leader election |
| `serviceAccount.create` | bool | `true` | 创建 ServiceAccount |
| `rbac.create` | bool | `true` | 创建 ClusterRole/Binding 与 leader election Role |
| `controller.gpuNodeLabel` | string | `nvidia.com/gpu.product` | GPU 型号标签，用于节点选择 |
| `controller.gpuTolerationKeys` | string | `nvidia.com/gpu` | worker 容忍的污点 key（逗号分隔） |
| `controller.sharedMemoryRatio` | float | `0.5` | `/dev/shm` 占内存上限比例 |
| `controller.workerServiceAccount` | string | `""` | worker pod 使用的 ServiceAccount |
| `controller.defaultQueueName` | string | `""` | 默认 Kueue LocalQueue（由管理员创建）；留空表示不走 Kueue 排队 |
| `controller.rdmaResourceName` | string | `rdma/hca` | 开启 RDMA 时 worker 请求的扩展资源名 |
| `controller.rdmaPerWorker` | int | `1` | 开启 RDMA 时每个 worker 请求的设备数量 |
| `controller.defaultMasterPort` | int | `29500` | 未设置 `spec.masterPort` 时的默认 `MASTER_PORT` |
| `controller.defaultTTLSecondsAfterFinished` | int | `-1` | 完成后清理底层轮次资源的默认 TTL（秒）；负数表示禁用 |
| `controller.extraArgs` | list | `[]` | 追加的 manager 参数 |
| `ui.enabled` | bool | `true` | 内嵌只读看板 |
| `ui.port` | int | `8082` | 看板监听端口 |
| `metrics.enabled` | bool | `true` | 暴露 controller-runtime 指标 |
| `metrics.secure` | bool | `true` | 指标走 HTTPS + 认证鉴权 |
| `webhook.enabled` | bool | `true` | TrainTask 校验 webhook |
| `webhook.failurePolicy` | string | `Ignore` | webhook 不可达时不阻塞创建 |
| `webhook.certManager.enabled` | bool | `true` | 用 cert-manager 签发并注入 CA |
| `webhook.certManager.issuerRef` | object | `selfsigned-cluster-issuer` | 签发 webhook 证书的 issuer |
| `crds.install` | bool | `true` | 随 release 安装/升级 CRD |
| `crds.keep` | bool | `true` | `helm uninstall` 时保留 CRD |
| `ingress.enabled` | bool | `true` | 创建 Ingress（还需 `ui.enabled`） |
| `ingress.className` | string | `nginx` | IngressClass |
| `ingress.host` | string | `trainjob.scclabs.dev` | 看板域名 |
| `ingress.tls.enabled` | bool | `true` | 给 Ingress 配 TLS，证书由 cert-manager 签发 |
| `ingress.tls.issuerRef` | object | `selfsigned-cluster-issuer` | Ingress 证书 issuer |

## 不使用 cert-manager

`webhook.certManager.enabled=true` 会渲染一个 `cert-manager.io/v1` `Certificate`，并用
`cert-manager.io/inject-ca-from` 给 ValidatingWebhookConfiguration 注入 CA；
`ingress.tls.enabled=true` 会给 Ingress 打 `cert-manager.io/issuer-*` 注解。二者都要求集群已装
cert-manager 且存在 values 引用的 ClusterIssuer（`selfsigned-cluster-issuer` 由集群提供，
chart 不创建）。

没有 cert-manager 时：

```bash
helm install trainjob oci://ghcr.io/scclabs/charts/trainjob \
  --namespace trainjob-system --create-namespace \
  --set webhook.enabled=false --set ingress.enabled=false
```

此时没有准入校验（env 名、保留变量、挂载路径、同 `runID` 下改 `image`/`command` 都不再被拦截；
默认 `failurePolicy: Ignore` 不会阻塞创建），看板只能 port-forward：`kubectl -n trainjob-system
port-forward svc/trainjob-ui 8082:80`。若有 ingress controller，也可只关 TLS：
`--set ingress.tls.enabled=false`。

## 卸载

```bash
helm uninstall trainjob -n trainjob-system
```

`crds.keep=true` 时 3 个 CRD（`traintasks`、`traintaskgroups`、`benchmarksuites`
`.trainjob.scclabs.dev`）都带 `helm.sh/resource-policy: keep`，`helm uninstall` 不删除它们。
确认不再需要时手动删除：

```bash
kubectl delete crd \
  traintasks.trainjob.scclabs.dev \
  traintaskgroups.trainjob.scclabs.dev \
  benchmarksuites.trainjob.scclabs.dev
```

删除 CRD 会删除集群上所有命名空间中的对应对象；想在卸载时一并清掉，安装时用
`--set crds.keep=false`。
