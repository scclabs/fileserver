# 安装与配置

## 前置条件

- Kubernetes 集群，已安装 Gateway API CRD（`gateway.networking.k8s.io/v1` ≥ v1.5，含 `v1` `ReferenceGrant`；standard 通道）及其实现；
- 一个为 `*.<domain>`（或 `Path` 模式 `<domain>`）终结 TLS、并允许文件服务所在命名空间挂载路由的 `Gateway`（`allowedRoutes.namespaces.from: All` 或按标签选择）；
- 使用 `External` 鉴权且配置 `externalAuth.verifyURL` 时，需安装对应网关策略 CRD（`agentgateway.dev/v1alpha1` `AgentgatewayPolicy` 或 `gateway.envoyproxy.io/v1alpha1` `SecurityPolicy`）。`EnvoyGateway` 使用 `verifyURL` 的 Kubernetes Service 名称（`<svc>` 或 `<svc>.<ns>.svc`），并按需自动在 auth Service 命名空间创建跨命名空间 `ReferenceGrant`。

## Helm 安装

镜像与 Chart 以 OCI 制品发布在 `ghcr.io`：

```bash
helm install fileserver oci://ghcr.io/scclabs/charts/fileserver \
  --version 0.7.0 \
  --namespace fileserver-system --create-namespace \
  --set config.gateway.name=files \
  --set config.gateway.namespace=gateway-system \
  --set config.gateway.domain=files.example.com
```

Chart 内置 `values.schema.json` 校验配置合法性，并安装 `FileServer` CRD、ClusterRole/Binding、ServiceAccount、渲染算子配置的 ConfigMap（`<fullname>-config`）、算子 Deployment，以及按需启用的 `PodDisruptionBudget`、监控 `Service`/`ServiceMonitor`、Activator `Service` 与 `NetworkPolicy`。`config.gateway.name` 或 `config.gateway.domain` 留空时算子照常运行，但不创建任何 `HTTPRoute`，所有 `FileServer` 处于 `Failed`。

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
| `config.gateway.domain` | `""` | 域名后缀（如 `files.example.com`）；留空则不发布 |
| `config.gateway.port` | `443` | 对外 HTTPS 端口，`443` 在 URL 中省略 |
| `config.gateway.routingMode` | `Subdomain` | 路由模式：`Subdomain`（子域名）或 `Path`（单域名路径前缀） |
| `config.gateway.pathPrefix` | `""` | `Path` 模式下的公共路径前缀，如 `/files` |
| `config.gateway.allowCustomHostname` | `false` | 是否允许实例通过 `spec.hostname` 覆盖域名（防跨租户劫持） |
| `config.gateway.labels` / `annotations` | `{}` | 合并到每个 `HTTPRoute`，用于让网关侧策略选中路由（算子自身标签优先） |
| `config.fileServer.image` | `docker.io/sigoden/dufs:v0.46.0` | dufs 镜像 |
| `config.fileServer.idleTimeout` | `30m` | 默认空闲缩容时间，可被 `spec.idleTimeout` 覆盖 |
| `config.fileServer.hostPrefix` | `files-` | `Subdomain` 模式主机名前缀 |
| `config.fileServer.defaultAuthMode` | `Basic` | 自动创建的 `pvc-<claim>` 实例默认 `authMode`（`Basic` / `External`） |
| `config.fileServer.mountAtRoot` | `false` | 单卷直接挂载到 `/` 的全局默认开关 |
| `config.fileServer.capabilities.*` | `allowUpload/Delete/Search/Archive/enableCORS: true`, `allowSymlink: false`, `hidden: []` | dufs 默认能力与隐藏规则 |
| `config.fileServer.pod.*` | 空 | 全局默认 dufs Pod `resources`、`securityContext`、`nodeSelector`、`tolerations`、`affinity`、`priorityClassName`、`imagePullSecrets`、`terminationGracePeriodSeconds` |
| `config.externalAuth.provider` | `Agentgateway` | `Agentgateway`（`AgentgatewayPolicy`）或 `EnvoyGateway`（`SecurityPolicy`） |
| `config.externalAuth.verifyURL` | `""` | ext-authz 服务基址，如 `http://kp-kp-apiserver.kubeport-system.svc` |
| `config.externalAuth.verifyPath` | `/v1/auth/verify` | 校验路径 |
| `config.externalAuth.audience` | `fileserver` | 期望的 STS JWT audience |
| `config.externalAuth.scope` | `files:rw` | 要求的凭据 / STS scope |
| `config.networkPolicy.enabled` | `false` | 是否为每个 `FileServer` 自动创建 `NetworkPolicy` |
| `config.networkPolicy.gatewayNamespaceSelector` / `gatewayPodSelector` | `{}` | 自定义放行的网关命名空间/Pod 选择器（默认放行 `config.gateway.namespace`） |
| `config.networkPolicy.allowActivator` | `true` | 启用 Activator 时放行来自算子 Pod 的代理流量 |
| `config.networkPolicy.allowSameNamespace` | `false` | 是否放行同命名空间 Pod 直接访问 TCP 5000 |
| `config.networkPolicy.egressPolicy` | `DenyAll` | 出站策略：`DenyAll`（默认）或 `AllowAll` |
| `config.activator.enabled` | `false` | 是否启用 Scale-from-Zero 唤醒代理 |
| `config.activator.serviceName` / `serviceNamespace` | 自动默认为 `<fullname>-activator` / `.Release.Namespace` | Activator Service 名称与命名空间 |
| `config.activator.servicePort` | `8080` | Activator Service 端口 |
| `config.activator.wakeTimeout` | `60s` | 等待 0 副本拉起到 Ready 的超时 |
| `config.activator.proxyAllTraffic` | `false` | 是否始终经由 Activator 转发（保护跨时大文件传输免遭误缩容） |

## 部署参数（`charts/fileserver/values.yaml`）

| 参数 | 默认值 | 说明 |
|---|---|---|
| `image.repository` / `image.tag` / `image.pullPolicy` | `ghcr.io/scclabs/fileserver` / Chart `appVersion` / `IfNotPresent` | 算子镜像 |
| `replicas` | `1` | 算子副本数；`replicas > 1` 时强制要求 `leaderElection: true`，开启 `leaderElection` 时自动使用 `RollingUpdate` 策略 |
| `leaderElection` | `false` | `--leader-elect`；多副本时必开，同时创建仅限 `leases` / `events` 的 `Role` 与 `RoleBinding` |
| `podDisruptionBudget.*` | `enabled: false`, `minAvailable: 1` | 可选 `PodDisruptionBudget` |
| `metrics.*` | `enabled: false`, `port: 8080`, `secure: false`, `serviceMonitor.enabled: false` | 启用 Prometheus 指标 Service 与 `ServiceMonitor` |
| `operatorNetworkPolicy.*` | `enabled: false`, `metricsFrom: []` | 算子自身网络策略；当 `config.networkPolicy.enabled && config.activator.enabled` 时自动启用并仅允许网关访问 `:8082` |
| `extraArgs` | `[]` | 追加的算子命令行参数 |
| `resources` | requests `10m`/`64Mi`，limits `256Mi` 内存 | 算子资源 |
| `imagePullSecrets`、`nodeSelector`、`tolerations`、`affinity`、`podAnnotations`、`podLabels` | 空 | 算子调度与元数据 |

## 算子命令行参数

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--config-namespace` | 环境变量 `POD_NAMESPACE` | 配置 ConfigMap 所在命名空间；为空时算子拒绝启动 |
| `--config-name` | `fileserver`（Chart 传入 `<fullname>-config`） | 配置 ConfigMap 名称 |
| `--health-probe-bind-address` | `:8081` | `/healthz`、`/readyz` |
| `--metrics-bind-address` | `0`（关闭） | 指标地址，`:8443` HTTPS 或 `:8080` HTTP |
| `--metrics-secure` | `true` | 指标走 HTTPS 并启用 authn/authz |
| `--activator-bind-address` | `0`（关闭） | Scale-from-Zero Activator HTTP 监听地址（Chart 启用时传 `:8082`） |
| `--enable-http2` | `false` | 指标服务是否启用 HTTP/2 |
| `--leader-elect` | `false` | 选主，Lease 名 `fileserver.scclabs.dev` |

## 权限、指标与缓存

Chart 的 ClusterRole 遵循最小权限原则：`configmaps`/`namespaces`/`persistentvolumeclaims`/`pods` 只读，`pods/log` get，`secrets`/`services` `get/list/watch/create/patch`，`deployments` `get/list/watch/create/patch/delete`（兼容历史同名对象清理），`tokenreviews`/`subjectaccessreviews` `create`（用于 `--metrics-secure=true`），`events`（`""` 与 `events.k8s.io`）`create/patch`，`httproutes`/`referencegrants`/`networkpolicies`/`fileservers` 读写，`agentgatewaypolicies` 与 `securitypolicies` 读写（支持策略漂移检测与自愈）。

指标暴露（`/metrics`）：

- `fileserver_instances{phase}`：各状态实例数
- `fileserver_scale_operations_total{direction="up|down"}`：扩缩容操作计数
- `fileserver_startup_duration_seconds`：唤醒至 Ready 耗时直方图
- `fileserver_activity_probe_errors_total`：访问日志探活失败计数
- `fileserver_activator_wakeups_total{result}`与 `fileserver_activator_inflight_requests`：Activator 唤醒结果与在途连接数

算子缓存仅保留带 `app.kubernetes.io/managed-by=fileserver` 的 `Pod` / `Secret` / `Service` / `NetworkPolicy` / `Deployment` / `HTTPRoute` / `ReferenceGrant` 及算子命名空间的 `ConfigMap`，按对象裁剪大字段，并通过 `FieldIndexer` 对 `FileServer` 引用和 `ReadWriteMany`/可服务 `PVC` 建立 $O(1)$ 索引。
