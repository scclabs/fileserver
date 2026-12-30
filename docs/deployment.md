# 安装与配置

## 前置条件

- Kubernetes 集群，已安装 Gateway API CRD（`gateway.networking.k8s.io/v1` `HTTPRoute`）及其实现；
- 一个 `Gateway`：为 `*.<domain>`（`Subdomain` 模式）或 `<domain>`（`Path` 模式）终结 TLS，并允许 Release 命名空间的路由挂载；
- 使用 `authMode: External` 时，需要一个实现 forward-auth 约定的 HTTP 服务（见 `config.externalAuth`）；
- 使用共享数据面时，路由器 Pod 能挂载存储池根目录（如 NFS 导出）。

算子本身不创建任何 Gateway API 对象，也不依赖任何网关厂商的 CRD；唯一的 `HTTPRoute` 由 Chart 渲染。

## Helm 安装

镜像与 Chart 以 OCI 制品发布在 `ghcr.io`：

```bash
helm install fileserver oci://ghcr.io/scclabs/charts/fileserver \
  --namespace fileserver-system --create-namespace \
  --set config.gateway.domain=files.example.com \
  --set config.gateway.routingMode=Path \
  --set config.gateway.pathPrefix=/files \
  --set 'httpRoute.parentRefs[0].name=files' \
  --set 'httpRoute.parentRefs[0].namespace=gateway-system'
```

Chart 内置 `values.schema.json` 校验，安装 `FileServer` CRD、ClusterRole/Binding、命名空间级 `Role`/`RoleBinding`（读取本命名空间配置 ConfigMap，开启 `leaderElection` 时附带 `leases`/`events`）、ServiceAccount、算子配置 ConfigMap（`<fullname>-config`）、算子 Deployment、路由器 Service（`<fullname>-router`，端口 `80` → 容器 `router` 端口）、指向它的 `HTTPRoute`（同名），以及按需启用的 `PodDisruptionBudget`、指标 `Service`/`ServiceMonitor` 与算子 `NetworkPolicy`。设置了 `config.gateway.domain` 而 `httpRoute.parentRefs` 为空时渲染失败。

`HTTPRoute` 的主机名为 `*.<domain>`（`Path` 模式为 `<domain>`，路径前缀 `pathPrefix` 或 `/`）加上 `httpRoute.extraHostnames`，后端为路由器 Service，默认 `timeouts.request: 0s` 以支持大文件传输。当 `Path` 模式同时配置了 `pathPrefix`、`allowCustomHostname: true` 与 `httpRoute.extraHostnames` 时，Chart 会额外渲染一条 `<fullname>-router-custom` `HTTPRoute` 以 `PathPrefix: /` 服务自定义主机名，确保主域名 `<domain>` 保持限定在 `pathPrefix` 下。

验证安装：

```bash
kubectl -n fileserver-system get deploy,svc,httproute
kubectl get ffs -A
```

### 共享存储池示例

```yaml
router:
  extraVolumes:
    - name: pool-nfs
      nfs: {server: nfs.example.com, path: /exports}
  extraVolumeMounts:
    - name: pool-nfs
      mountPath: /pools/nfs
podSecurityContext:          # 按存储需要固定读写身份
  runAsNonRoot: true
  runAsUser: 1000
  runAsGroup: 1000
  fsGroup: 1000
  seccompProfile: {type: RuntimeDefault}
config:
  dataPlane:
    sharedPools:
      - name: nfs
        csiDriver: nfs.csi.k8s.io
        volumeAttributes: {server: nfs.example.com, share: /exports}
        pathAttribute: subdir
        mountPath: /pools/nfs
```

## 算子配置（`config`）

`config.*` 渲染为 ConfigMap 中的 `config.yaml`，按严格模式解析（未知键报错）。ConfigMap 变更会立即使缓存失效并重新编译全部路由、重新调谐全部对象（兜底缓存 15 秒），无需重启。

| 参数 | 默认值 | 说明 |
|---|---|---|
| `gateway.domain` | `""` | 域名后缀（如 `files.example.com`）；为空时不发布，显式实例 `Failed`（`GatewayUnconfigured`） |
| `gateway.port` | `443` | 对外 HTTPS 端口，`443` 在 URL 中省略 |
| `gateway.routingMode` | `Subdomain` | `Subdomain`：`<hostPrefix><name>-<namespace>-<hash>.<domain>`；`Path`：`<domain><pathPrefix>/<namespace>/<name>/` |
| `gateway.pathPrefix` | `""` | `Path` 模式的公共前缀，如 `/files`（以 `/` 开头、不以 `/` 结尾） |
| `gateway.allowCustomHostname` | `false` | 是否接受 `spec.hostname`；主机名需同时加入 `httpRoute.extraHostnames` |
| `gateway.internalHosts` | `[]`（`Path` 模式由 Chart 默认填入 `["*"]`） | `Path` 模式额外接受的内部 `Host` 头（DNS 名、IP 或 `"*"`），支持集群内直连、`port-forward` 与 API Server Proxy |
| `cors.allowedOrigins` | `[]` | 允许跨域的 Origin 列表（精确地址或单级通配子域 `https://*.example.com`）；为空且 `allowCredentials=false` 时回 `*` |
| `cors.allowCredentials` | `false` | 是否对命中白名单的 Origin 发送 `Access-Control-Allow-Credentials: true`（开启时必须配置非通配符 `allowedOrigins`） |
| `cors.maxAge` | `86400` | CORS 预检缓存秒数 |
| `fileServer.image` | `""` | 后端 Pod 镜像；为空时使用算子镜像（环境变量 `OPERATOR_IMAGE`，Chart 自动注入） |
| `fileServer.idleTimeout` | `30m` | 后端 Pod 空闲删除时间，可被 `spec.idleTimeout` 覆盖 |
| `fileServer.hostPrefix` | `files-` | `Subdomain` 模式主机标签前缀（至多 16 个小写字母数字或 `-`） |
| `fileServer.defaultAuthMode` | `Basic` | 虚拟实例 `pvc-<claim>` 的 `authMode`（`Basic` / `External` / `Kubernetes`） |
| `fileServer.mountAtRoot` | `false` | 恰好 1 个卷时直接位于 `/` 的全局默认 |
| `fileServer.capabilities.*` | `allowUpload/Delete/Search/Archive`、`enableCORS: true`，`allowSymlink: false`，`hidden: []` | 默认文件操作与隐藏规则；`allowSymlink: true` 后实例才可开启符号链接 |
| `fileServer.pod.*` | 空 | 后端 Pod 默认 `resources`、`securityContext`、`nodeSelector`、`tolerations`、`affinity`、`priorityClassName`、`imagePullSecrets`、`terminationGracePeriodSeconds` |
| `autoProvision.enabled` | `false` | 是否按 `namespaceSelector` 自动为匹配命名空间创建默认 `FileServer`（严格 Create-if-Not-Exists，绝不覆盖已有对象） |
| `autoProvision.name` | `default` | 自动预置的 `FileServer` 名称 |
| `autoProvision.namespaceSelector` | `null`（默认匹配 `fileserver.scclabs.dev/auto-provision=true`） | 标准 Kubernetes `LabelSelector`（`matchLabels` / `matchExpressions`）；设为 `{}` 匹配所有非系统、非排除命名空间；带 `fileserver.scclabs.dev/auto-provision=false` 的命名空间始终退出 |
| `autoProvision.excludeNamespaces` | `[]` | 额外排除的命名空间列表（`kube-system`、`kube-public`、`kube-node-lease` 及算子命名空间始终内置排除） |
| `autoProvision.onlyWhenPVCsExist` | `true` | 惰性创建：仅当命名空间出现至少一个可自动发现的 PVC 时才创建 `FileServer` |
| `autoProvision.template.*` | 空（继承全局默认） | 首次创建时写入的初始 `authMode`、`executionMode`、`idleTimeout`、`mountAtRoot`（仅可为 `false` 或 `null`） |
| `volumeFilter.denyLabels` | `{}` | 命中任一键值的 PVC 永不服务（另外 `fileserver.scclabs.dev/exclude=true` 始终生效） |
| `volumeFilter.autoExcludeLabels` | `{}` | 命中任一键值的 PVC 不参与自动发现与虚拟实例（另外 `fileserver.scclabs.dev/auto-expose=false` 始终生效） |
| `dataPlane.defaultExecutionMode` | `Auto` | 未设置 `spec.executionMode` 的实例及虚拟实例的执行模式：`Auto` / `Shared` / `IsolatedPod` |
| `dataPlane.sharedPools[]` | `[]` | 共享存储池：`name`（唯一）、`csiDriver`（匹配 PV `spec.csi.driver`）、`volumeAttributes`（须全部相等）、`pathAttribute`（存放卷目录的属性名，为空用 PV 名）、`stripPathPrefix`（可选，剥离如 CephFS `/volumes/csi` 的前导绝对路径前缀）、`mountPath`（路由器内的挂载点，绝对路径且非 `/`） |
| `externalAuth.verifyURL` | `""` | forward-auth 服务基址（http/https，无查询串）；为空时 `External` 实例 fail-closed |
| `externalAuth.verifyPath` | `/` | 追加到 `verifyURL` 的路径 |
| `externalAuth.timeout` | `5s` | 单次校验超时，超时返回 503 |
| `externalAuth.requestHeaders` | `X-Auth-Request-Namespace: ${namespace}`、`X-Auth-Request-Name: ${name}`、`X-Auth-Request-Access: ${accessMode}` | 发往鉴权服务的附加头，值可用 `${namespace}`、`${name}`、`${accessMode}`（`ro`/`rw`）、`${hostname}` |
| `externalAuth.forwardHeaders` | `[Authorization, Cookie, X-Api-Key]` | 从客户端请求转发给鉴权服务的头 |
| `externalAuth.passResponseHeaders` | `[]` | 校验成功时从鉴权响应传给后端的头（如用户名），客户端同名头会被删除 |
| `externalAuth.cacheTTL` | `5s` | 成功结果缓存时间（`0s` 关闭，最大 `5m`） |
| `kubernetesAuth.cacheTTL` | `15s` | `Kubernetes` 模式 `TokenReview` + `SubjectAccessReview` 成功结果缓存时间（`0s` 关闭，最大 `5m`） |
| `networkPolicy.enabled` | `false` | 为每个后端 Pod 创建只允许路由器访问的 `NetworkPolicy` |
| `networkPolicy.routerNamespace` / `routerPodLabels` | Chart 自动填入 Release 命名空间与算子 Pod 选择标签 | 允许访问后端 Pod 的路由器 Pod；启用时必填 |
| `networkPolicy.egressPolicy` | `DenyAll` | 后端 Pod 出站策略：`DenyAll` 或 `AllowAll` |

## 部署参数（`charts/fileserver/values.yaml`）

| 参数 | 默认值 | 说明 |
|---|---|---|
| `image.repository` / `image.tag` / `image.pullPolicy` | `ghcr.io/scclabs/fileserver` / Chart `appVersion` / `IfNotPresent` | 算子镜像（同时是默认后端镜像） |
| `replicas` | `1` | 副本数；每个副本都运行路由器，控制器只在 Leader 上运行。`replicas > 1` 时必须 `leaderElection: true`（或在 `extraArgs` 中传 `--controller=false` 作为纯路由副本） |
| `leaderElection` | `false` | `--leader-elect`；开启后（或 `--controller=false`）使用 `RollingUpdate`（否则 `Recreate`），并在命名空间 `Role` 中增加 `leases` / `events` 权限 |
| `podDisruptionBudget.*` | `enabled: false`, `minAvailable: 1` | 可选 `PodDisruptionBudget`（亦可设 `maxUnavailable`）；启用时 `minAvailable` 须小于 `replicas` 以免阻塞节点驱逐 |
| `metrics.*` | `enabled: false`, `port: 8443`, `secure: true`, `serviceMonitor.enabled: false` | Prometheus 指标 Service 与 `ServiceMonitor` |
| `operatorNetworkPolicy.*` | `enabled: false`, `metricsFrom: []`, `routerFrom: []`, `egress: []` | 算子 Pod 网络策略：健康端口、指标端口（`metricsFrom` 为空时默认拒绝入站，fail-closed）、路由器端口（`routerFrom` 通常为网关数据面）与可选出站规则（`egress` 为空时放行全部出站） |
| `router.port` | `8082` | 路由器容器端口（`--router-bind-address`） |
| `router.wakeTimeout` | `90s` | 请求等待后端 Pod 就绪的时间（`--wake-timeout`） |
| `router.service.*` | `type: ClusterIP`, `port: 80`, `annotations: {}` | 路由器 Service |
| `router.extraVolumes` / `extraVolumeMounts` | `[]` | 挂载到算子容器的共享存储池（多副本挂载 NFSv3 共享池时，建议通过带 `mountOptions: [lookupcache=positive]` 的 PV 挂载以避免新建目录在跨副本读时的负缓存延迟） |
| `httpRoute.enabled` | `true` | 是否渲染 `HTTPRoute`（需同时设置 `config.gateway.domain`） |
| `httpRoute.parentRefs` | `[]` | 父 `Gateway` 引用（`name`、`namespace`、`sectionName`） |
| `httpRoute.extraHostnames` | `[]` | 额外主机名，如允许的 `spec.hostname` |
| `httpRoute.timeouts` | `request: 0s` | 规则超时 |
| `httpRoute.labels` / `annotations` | `{}` | 附加到 `HTTPRoute` 的元数据（如让网关侧策略选中） |
| `podSecurityContext` | `runAsNonRoot: true`, `seccompProfile: RuntimeDefault` | 算子 Pod 安全上下文；共享存储池需特定身份时固定 `runAsUser`/`runAsGroup`/`fsGroup` |
| `extraArgs` | `[]` | 追加的算子命令行参数（如 `--shard-count`） |
| `resources` | requests `50m`/`128Mi`，limits `512Mi` 内存 | 算子资源 |
| `terminationGracePeriodSeconds` | `60` | 算子 Pod 优雅退出宽限期（用于排空路由器在途传输） |
| `lifecycle` | `{}` | 可选容器生命周期钩子（默认 distroless 镜像不含 shell） |
| `imagePullSecrets`、`priorityClassName`、`nodeSelector`、`tolerations`、`affinity`、`topologySpreadConstraints`、`podAnnotations`、`podLabels` | 空 | 算子调度与元数据 |

## 算子命令行参数

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--config-namespace` | 环境变量 `POD_NAMESPACE` | 配置 ConfigMap 所在命名空间（也是种子 Secret `fileserver-seed` 所在命名空间）；为空时拒绝启动 |
| `--config-name` | `fileserver-config`（Chart 传入 `<fullname>-config`） | 配置 ConfigMap 名称 |
| `--router-bind-address` | `:8082` | 路由器监听地址，`0` 表示本副本不运行路由器 |
| `--controller` | `true` | 本副本是否运行（选主的）控制器 |
| `--shard-count` / `--shard-index` | `1` / `0` | 控制器按命名空间哈希分片；每个分片使用独立 Lease |
| `--wake-timeout` | `90s` | 请求等待后端 Pod 就绪的时间 |
| `--leader-elect` | `false` | 控制器选主，Lease `fileserver.scclabs.dev`（分片时为 `fileserver.scclabs.dev-shard-<i>`）；路由器始终在每个副本运行 |
| `--health-probe-bind-address` | `:8081` | `/healthz`、`/readyz`（路由器完成首次路由编译后才就绪） |
| `--metrics-bind-address` | `0`（关闭） | 指标地址，`:8443` HTTPS 或 `:8080` HTTP |
| `--metrics-secure` | `true` | 指标走 HTTPS 并启用 authn/authz |
| `--enable-http2` | `false` | 指标服务是否启用 HTTP/2 |

`manager serve` 子命令运行后端 Pod 内的文件服务（由算子自动配置，无需手动调用）。

## 权限、指标与缓存

ClusterRole 遵循最小权限：

| 资源 | 权限 |
|---|---|
| `namespaces`、`persistentvolumeclaims`、`persistentvolumes` | `get/list/watch` |
| `pods` | `get/list/watch/create/delete/patch`（后端 Pod 与活跃度注解） |
| `secrets` | `get/list/watch/create`（凭据、后端令牌与种子 Secret） |
| `networkpolicies` | `create` |
| `events`（`""` 与 `events.k8s.io`） | `create/patch` |
| `fileservers` | `get/list/watch/create`（自动预置默认实例）；`fileservers/status` `get/update/patch` |
| `tokenreviews`、`subjectaccessreviews` | `create`（`--metrics-secure=true`） |

命名空间级 `Role`（Release 命名空间内）仅授予 `configmaps`（`get/list/watch`），开启 `leaderElection` 时附带 `leases` 与 `events`。不需要任何 Gateway API、Deployment、Service 或 `pods/log` 权限。

指标暴露（`/metrics`）：

| 指标 | 说明 |
|---|---|
| `fileserver_instances{phase}` | 各阶段 `FileServer` 数（控制器） |
| `fileserver_routes{mode}` | 本路由器各执行模式的路由数 |
| `fileserver_requests_total{mode,code}` | 路由器请求数（按执行模式与状态码类别，如 `2xx`） |
| `fileserver_inflight_requests` | 本路由器在途请求数 |
| `fileserver_auth_failures_total{auth,reason}` | 被拒请求（`invalid`、`throttled`、`read-only` 或鉴权服务返回的状态码） |
| `fileserver_wakeups_total{result}` | 后端 Pod 唤醒结果（`success` / `timeout` / `error`） |
| `fileserver_wake_duration_seconds` | 请求等待后端 Pod 就绪的耗时直方图 |
| `fileserver_backend_pods_deleted_total{reason}` | 控制器删除后端 Pod 的次数（`idle` / `outdated` / `orphaned` / `stopped` / `mode` / `terminated`） |

算子缓存只保留带 `app.kubernetes.io/managed-by=fileserver,app.kubernetes.io/component=backend` 的 Pod、带 `fileserver.scclabs.dev/allow-credentials=true` 的 Secret（仅保留凭据字段）、算子命名空间的 ConfigMap，并裁剪 PVC、PV、Namespace 与 Pod 的无关字段。
