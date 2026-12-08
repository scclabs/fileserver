# 架构与工作原理

`fileserver` 由一个算子二进制（`cmd/main.go`）构成，同一进程内包含**路由器**（数据面，所有副本都运行）与**控制器**（控制面，选主后运行，可按命名空间分片）。`FileServer` 与按 PVC 的虚拟实例都被编译为不可变的路由（`internal/route`），控制器与路由器共用同一份编译结果，因此状态与实际服务行为始终一致。

```text
客户端 ──HTTPS──> Gateway ──(Chart 渲染的唯一 HTTPRoute)──> <fullname>-router Service :80
                                                              │
                                              算子 Pod 路由器 :8082（每个副本）
                                    ┌─────────────────────────┴─────────────────────────┐
                           Shared：进程内 os.Root 直接读写               IsolatedPod：反向代理到
                           共享存储池（router.extraVolumes）              后端 Pod fileserver-files-<name>:5000
```

## 组件

| 组件 | 运行位置 | 职责 |
|---|---|---|
| 路由编译器（`router` 控制器） | 每个副本，不参与选主 | 监听 `FileServer`、PVC、PV、带标签的 `Namespace` 与算子 ConfigMap，按命名空间重新编译路由并写入路由表；首次全量编译完成前 `/readyz` 失败 |
| 路由器 HTTP 服务 | 每个副本，`--router-bind-address`（默认 `:8082`，`0` 关闭） | 匹配主机/路径、鉴权、CORS 预检、进程内服务或代理到后端 Pod，记录活跃度 |
| `fileserver` 控制器 | 选主 + 分片 | 维护 `FileServer` 状态、创建托管凭据 Secret、根据心跳（或 `alwaysOn`）拉起后端 Pod、处理自定义主机名冲突 |
| `backend` 控制器 | 选主 + 分片 | 删除空闲或不再需要的后端 Pod，原因记为 `idle` / `outdated` / `orphaned` / `stopped` / `mode` / `terminated` |
| `virtualwake` 控制器 | 选主 + 分片 | PVC 上的 `fileserver.scclabs.dev/last-active` 心跳变化时，为虚拟实例 `pvc-<claim>` 拉起后端 Pod |
| `manager serve` | 后端 Pod 内 | 同一镜像的 `serve` 子命令：校验路由器令牌后用同一文件服务引擎服务挂载在 `/data/<name>` 的卷 |

`--controller=false` 可让副本只运行路由器；`--shard-count` / `--shard-index` 按命名空间 FNV 哈希把控制器拆分到多组副本（每个分片使用独立 Lease `fileserver.scclabs.dev-shard-<i>`）。

## 路由与访问地址

| 模式 | 地址 | 匹配方式 |
|---|---|---|
| `Subdomain`（默认） | `https://<hostPrefix><name>-<namespace>-<hash>.<domain>/` | 主机名精确匹配；`<hash>` 为 `(namespace, name)` 的 8 位 base32 SHA-256，名称与命名空间按需截断以保证标签不超过 63 字符，`.` 替换为 `-` |
| `Path` | `https://<domain><pathPrefix>/<namespace>/<name>/` | 主机为 `<domain>` 时按前两段路径精确匹配 `(namespace, name)`，不存在即 404，不回退到其他实例；缺少尾部 `/` 时 308 重定向 |
| 自定义主机名 | `https://<spec.hostname>/` | 需 `config.gateway.allowCustomHostname: true`，且主机名须加入 Chart `httpRoute.extraHostnames`；多个实例声明同一主机名时最早创建者生效，其余进入 `Failed`（`HostnameConflict`） |

`config.gateway.port` 非 `443` 时 URL 追加 `:<port>`。`config.gateway.domain` 为空时所有显式实例进入 `Failed`（`GatewayUnconfigured`）。

## 执行模式

`spec.executionMode`（缺省取 `config.dataPlane.defaultExecutionMode`，默认 `Auto`）决定数据面，实际结果写入 `status.executionMode`：

| 模式 | 行为 |
|---|---|
| `Shared` | 每个卷都必须位于共享存储池，否则 `Failed`（`NotOnSharedPool`）。路由器以 `os.Root` 打开 `<pool.mountPath>/<目录>/<subPath>`，在进程内服务，无冷启动、无 Pod |
| `IsolatedPod` | 首个请求或心跳时创建后端 Pod，路由器等待其就绪（`--wake-timeout`，默认 90 秒）后代理；超时返回 504，其他失败返回 503，均带 `Retry-After: 5` |
| `Auto` | 所有卷都在共享存储池上时为 `Shared`，否则为 `IsolatedPod` |

共享存储池匹配规则：PVC 已绑定 PV，且 PV 的 `spec.claimRef` **回指该 PVC**（命名空间与名称一致）；PV 的 `spec.csi.driver` 等于池的 `csiDriver`，且池的每个 `volumeAttributes` 键值都相等；卷目录取 `volumeAttributes[pathAttribute]`（未配置时为 PV 名），必须是不含 `.`/`..` 的干净相对路径。路由器 Pod 需通过 Chart `router.extraVolumes` / `router.extraVolumeMounts` 把池根目录挂载到 `mountPath`。

## 后端 Pod 生命周期

后端 Pod 是裸 Pod（无 Deployment、Service），名称 `fileserver-files-<name>`（超过 63 字符或含 `.` 时转换为合规 DNS 标签并追加 8 位哈希），标签 `app.kubernetes.io/managed-by=fileserver`、`app.kubernetes.io/component=backend`、`fileserver.scclabs.dev/instance=<pod>`。

- **创建**：路由器在请求时、`fileserver` 控制器在显式实例心跳有效或 `alwaysOn` 时、`virtualwake` 控制器在 PVC 心跳有效时调用同一逻辑创建 Pod。Pod 带随机 `fileserver.scclabs.dev/nonce`，令牌为集群种子（算子命名空间 Secret `fileserver-seed`）对 `<ns>/<pod>/<nonce>` 的 HMAC 摘要，存放在 Pod 拥有的 Secret `<pod>-<nonce>` 中；`config.networkPolicy.enabled` 时同名 `NetworkPolicy` 只允许路由器 Pod 访问 TCP `5000`。Pod 的属主为 `FileServer`，虚拟实例为 PVC，删除属主即级联删除。
- **活跃度**：路由器记录每个实例的在途请求与最近请求时间，每 20 秒把 `fileserver.scclabs.dev/last-active` 写回 Pod 注解（有在途请求时持续刷新，长传输不会被误删）。
- **回收**：`backend` 控制器取 Pod 创建时间、Pod 活跃注解与实例心跳三者最大值，超过 `idleTimeout` 删除（`alwaysOn` 除外）；配置变化（`fileserver.scclabs.dev/config-hash` 不一致）、实例被删除、`suspend`/失败、改为 `Shared` 或无卷、Pod 已终止时也会删除。下次请求自动按新配置重建。

| 项 | 默认值与可配置项 |
|---|---|
| 镜像与命令 | `config.fileServer.image`，为空时使用算子镜像（Chart 注入 `OPERATOR_IMAGE`）；参数 `serve`，配置经环境变量 `FILESERVER_SPEC` 传入，令牌经 `FILESERVER_TOKEN` 引用 Secret |
| 挂载布局 | `1Mi` `emptyDir` 作为 `/data` 根，各 PVC 挂到 `/data/<name>`（`subPath` 与 `readOnly` 直接作用于卷挂载） |
| 运行身份 | `runAsUser/runAsGroup/fsGroup = 1000`、`runAsNonRoot: true`、`fsGroupChangePolicy: OnRootMismatch`、`seccompProfile: RuntimeDefault`；可经 `config.fileServer.pod.securityContext` 与 `spec.pod.securityContext` 覆盖，平台未放开时禁止 `runAsNonRoot: false`、`runAsUser: 0`、`runAsGroup: 0` 或 `fsGroup: 0` |
| 加固 | `readOnlyRootFilesystem: true`、`allowPrivilegeEscalation: false`、丢弃全部 capabilities、不挂载 SA Token、`enableServiceLinks: false` |
| 探针 | 独立健康端口 `5001` 的 `/healthz`（readiness 每 1 秒，liveness 每 15 秒） |
| 资源与调度 | 默认 requests `50m` / `64Mi`，limits `2` CPU / `512Mi`；可定制 `resources`、`nodeSelector`、`tolerations`、`affinity`、`priorityClassName`（禁止 `system-*`）、`imagePullSecrets`、`terminationGracePeriodSeconds` |

## 鉴权

路由器在服务或代理前完成鉴权，并剥离客户端伪造的内部头（`X-Fileserver-Token`、`X-Fileserver-Access`、`X-Forwarded-Prefix`）及 `Authorization`。

| 模式 | 行为 |
|---|---|
| `Basic`（默认） | 凭据 Secret 必须为 `kubernetes.io/basic-auth` 类型且带标签 `fileserver.scclabs.dev/allow-credentials=true`（算子缓存只读取此类 Secret）。`username`（缺省 `fileserver`）/`password` 为读写账号，可选 `readOnlyUsername`（缺省 `fileserver-ro`）/`readOnlyPassword` 为只读账号；密码以 SHA-256 摘要常量时间比较。同一客户端 IP（取 `X-Forwarded-For` 最后一跳）每分钟失败 10 次后返回 429 + `Retry-After: 60` |
| `External` | 向 `externalAuth.verifyURL + verifyPath` 发送 `GET`，转发 `forwardHeaders`（默认 `Authorization`、`Cookie`、`X-Api-Key`）、模板化的 `requestHeaders`（`${namespace}`、`${name}`、`${accessMode}`=`ro`/`rw`、`${hostname}`）以及 `X-Forwarded-Host/Method/Uri/Proto`。2xx 放行并把 `passResponseHeaders` 传给后端；401/403 原样返回客户端；其他响应或超时一律 503。成功结果按凭据、路由、请求方法与 URI 缓存 `cacheTTL`（默认 5 秒） |

- **fail-closed**：`External` 模式在没有 `verifyURL` 时实例进入 `Failed`（`ExternalAuthUnconfigured`），路由器对其所有请求返回 503，绝不放行。
- **只读访问**：只读账号、所有卷均只读的 `External` 请求只允许 `GET`/`HEAD`/`OPTIONS`/`PROPFIND`，写方法返回 403。
- **CORS 预检**：`capabilities.enableCORS` 为真时，带 `Origin` 的 `OPTIONS` 预检在鉴权前直接应答。
- **后端令牌**：路由器以 `X-Fileserver-Token` 携带 Pod 令牌、`X-Fileserver-Access` 携带访问级别；后端常量时间校验令牌，不匹配返回 403。

## 文件服务引擎

`Shared` 与 `IsolatedPod` 共用 `internal/fileserve`：

- 每个挂载打开一个 `os.Root`，所有文件访问都在内核层限制于该目录内，`..`、绝对路径与越界符号链接都无法逃逸；默认不跟随符号链接（`allowSymlink` 需平台先开启）。
- HTTP：`GET`/`HEAD` 支持 `Range` 与 `ETag`；目录列表（HTML 或 `?json`）、`?q=<关键字>` 搜索（`allowSearch`）、`?zip` 打包下载（`allowArchive`）。
- WebDAV：`PROPFIND`（`Depth: infinity` 返回 403，缺省按 `1` 处理）、`PROPPATCH`、`MKCOL`、`PUT`（临时文件 + 原子重命名）、`DELETE`、`COPY`、`MOVE`、`LOCK`/`UNLOCK`；写操作受 `allowUpload`/`allowDelete`、只读挂载与访问级别约束。
- `hidden` 通配模式（匹配单个文件名）在列表、`PROPFIND`、搜索与打包中隐藏，直接访问返回 404。
- 多卷时根目录为只读虚拟目录，各卷位于 `/<name>/`；单卷且 `mountAtRoot` 生效时直接位于 `/`。

## 网络隔离

`config.networkPolicy.enabled: true` 时，每个后端 Pod 获得一条 `NetworkPolicy`：入站只允许 `routerNamespace` 中匹配 `routerPodLabels` 的 Pod 访问 TCP `5000`（Chart 默认填入 Release 命名空间与算子 Pod 选择标签）；`egressPolicy: DenyAll`（默认）同时拒绝全部出站，`AllowAll` 不限制出站。算子自身可通过 Chart `operatorNetworkPolicy` 限制入站。

## 相关文档

- [CRD 与卷管理](crd.md)
- [安装与配置](deployment.md)
- [运维、排障与开发](development.md)
