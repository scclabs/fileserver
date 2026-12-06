# 安装与配置

## 前置条件

- Kubernetes 集群，已安装 Gateway API CRD（`gateway.networking.k8s.io/v1`，standard 通道）及其实现；
- 一个为 `*.<domain>` 终结 TLS、并允许文件服务所在命名空间挂载路由的 `Gateway`（`allowedRoutes.namespaces.from: All` 或按标签选择）；
- 使用 `External` 鉴权且配置 `externalAuth.verifyURL` 时，需安装 agentgateway（`agentgateway.dev/v1alpha1` `AgentgatewayPolicy` CRD）。

## Helm 安装

镜像与 Chart 以 OCI 制品发布在 `ghcr.io`：

```bash
helm install fileserver oci://ghcr.io/scclabs/charts/fileserver \
  --version 0.6.2 \
  --namespace fileserver-system --create-namespace \
  --set config.gateway.name=files \
  --set config.gateway.namespace=gateway-system \
  --set config.gateway.domain=files.example.com
```

Chart 会安装 `FileServer` CRD、ClusterRole/Binding、ServiceAccount、渲染算子配置的 ConfigMap（`<fullname>-config`）以及算子 Deployment。`config.gateway.name` 或 `config.gateway.domain` 留空时算子照常运行，但不创建任何 `HTTPRoute`，所有 `FileServer` 处于 `Failed`。

验证安装：

```bash
kubectl -n fileserver-system get deploy fileserver
kubectl get ffs -A
```

## 算子配置（`config`）

`config.*` 渲染为 ConfigMap 中的 `config.yaml`。ConfigMap 变更后两个控制器立即失效缓存并重新调谐全部对象（兜底缓存 15 秒），无需重启算子。

| 参数 | 默认值 | 说明 |
|---|---|---|
| `config.gateway.name` | `""` | 父 `Gateway` 名称；留空则不发布 |
| `config.gateway.namespace` | `""` | `Gateway` 所在命名空间；留空表示各 `FileServer` 自己的命名空间 |
| `config.gateway.sectionName` | `""` | 可选，绑定到指定 listener |
| `config.gateway.domain` | `""` | 泛域名后缀，如 `files.example.com`；留空则不发布 |
| `config.gateway.port` | `443` | 对外 HTTPS 端口，`443` 在 URL 中省略 |
| `config.gateway.labels` / `annotations` | `{}` | 合并到每个 `HTTPRoute`，用于让网关侧策略选中路由（算子自身的标签优先） |
| `config.fileServer.image` | `docker.io/sigoden/dufs:v0.46.0` | dufs 镜像 |
| `config.fileServer.idleTimeout` | `30m` | 默认空闲缩容时间，可被 `spec.idleTimeout` 覆盖 |
| `config.fileServer.hostPrefix` | `files-` | 主机名前缀 |
| `config.fileServer.defaultAuthMode` | `Basic` | 自动创建的 `pvc-<claim>` 实例使用的 `authMode`（`Basic` / `External`，其他值导致配置解析失败） |
| `config.externalAuth.verifyURL` | `""` | ext-authz 服务基址，如 `http://kp-kp-apiserver.kubeport-system.svc` |
| `config.externalAuth.verifyPath` | `/v1/auth/verify` | 校验路径 |
| `config.externalAuth.audience` | `fileserver` | 期望的 STS JWT audience |
| `config.externalAuth.scope` | `files:rw` | 要求的凭据 / STS scope |

## 部署参数（`charts/fileserver/values.yaml`）

| 参数 | 默认值 | 说明 |
|---|---|---|
| `image.repository` / `image.tag` / `image.pullPolicy` | `ghcr.io/scclabs/fileserver` / Chart `appVersion` / `IfNotPresent` | 算子镜像 |
| `replicas` | `1` | 算子副本数 |
| `leaderElection` | `false` | `--leader-elect`；多副本时开启，同时在释放命名空间内创建仅限 `leases` / `events` 的 `Role` 与 `RoleBinding` |
| `extraArgs` | `[]` | 追加的算子命令行参数 |
| `resources` | requests `10m`/`64Mi`，limits `256Mi` 内存 | 算子资源 |
| `imagePullSecrets`、`nodeSelector`、`tolerations`、`affinity`、`podAnnotations`、`podLabels` | 空 | 常规调度与元数据 |
| `nameOverride` / `fullnameOverride` | `""` | 资源命名 |

## 算子命令行参数

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--config-namespace` | 环境变量 `POD_NAMESPACE` | 配置 ConfigMap 所在命名空间；为空时算子拒绝启动 |
| `--config-name` | `fileserver`（Chart 传入 `<fullname>-config`） | 配置 ConfigMap 名称 |
| `--health-probe-bind-address` | `:8081` | `/healthz`、`/readyz` |
| `--metrics-bind-address` | `0`（关闭） | 指标地址，`:8443` HTTPS 或 `:8080` HTTP |
| `--metrics-secure` | `true` | 指标走 HTTPS 并启用 authn/authz |
| `--enable-http2` | `false` | 指标服务是否启用 HTTP/2 |
| `--leader-elect` | `false` | 选主，Lease 名 `fileserver.scclabs.dev` |
| `--zap-*` | — | controller-runtime 日志参数 |

## 权限与缓存

Chart 的 ClusterRole 遵循最小权限原则：`configmaps`/`namespaces`/`persistentvolumeclaims`/`pods` 只读，`pods/log` get，`secrets`/`services`/`deployments` 仅 `get/list/watch/create/patch`（依靠 `OwnerReference` 级联删除），`httproutes`/`fileservers` 读写（无 `update`），`agentgatewaypolicies` 仅 `create/patch/delete`。开启 `leaderElection` 时仅在算子命名空间内授予 `coordination.k8s.io/leases` 与 `events`。

算子缓存仅保留带 `app.kubernetes.io/managed-by=fileserver` 的 `Pod` / `Secret` / `Service` / `Deployment` / `HTTPRoute` 及算子命名空间的 `ConfigMap`，通过 `DefaultTransform` 剥离 `ManagedFields` 与 `last-applied-configuration`，按对象裁剪未使用的 `Pod.Spec`、`PVC.Status/Resources`、`Deployment.Spec.Template.Spec`、`HTTPRoute.Status` 等大字段，并通过 `FieldIndexer` 对 `FileServer` 引用和 `ReadWriteMany`/可服务 `PVC` 建立 $O(1)$ 索引；两个控制器均以 `MaxConcurrentReconciles=16`、客户端 `QPS=50`/`Burst=100` 并发运行。
