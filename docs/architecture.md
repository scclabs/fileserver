# 架构与工作原理

`fileserver` 是面向 Kubernetes 命名空间的按需 HTTPS / WebDAV 文件服务算子。每个 `FileServer`（`fileserver.scclabs.dev/v1alpha1`，简称 `ffs`）在被使用时拉起一个 [dufs](https://github.com/sigoden/dufs) Pod，将命名空间内的共享存储卷挂载到 `/<name>`（或单卷直出 `/`）下，经 Gateway API `HTTPRoute` 对外发布；空闲超过 `idleTimeout` 后自动缩容到 0。

## 控制器与内置组件

算子包含两个控制器与可选的 Scale-from-Zero Activator：

| 组件 | 监听 / 职责 | 说明 |
|---|---|---|
| `fileserver` 控制器 | `FileServer`、PVC、`Pod`、算子 ConfigMap 及其拥有的子资源（含可选 `NetworkPolicy`、`AgentgatewayPolicy` / `SecurityPolicy`） | 解析卷与配置，维护 dufs `Deployment` / `Service` / `HTTPRoute` / `Secret` / `NetworkPolicy` / 鉴权策略 / `ReferenceGrant`，根据活跃度伸缩副本并上报状态与 Events |
| `volume` 控制器 | PVC、`Namespace` 标签、`FileServer`、算子 ConfigMap | 在带 `fileserver.scclabs.dev/enabled=true` 的命名空间为每个可服务 PVC 维护 `FileServer/pvc-<claim>` |
| `activator`（可选） | 监听 HTTP 代理端口（默认 `:8082`） | 在 0 副本时接管 `HTTPRoute` 流量，自动写心跳唤醒并等待就绪后流式反向代理，同时追踪在途请求防止长传输中断 |

## 唤醒、保活与缩容

当 `spec.suspend: true` 时强制缩容至 `0` 副本；否则当存在可挂载卷且满足以下任一条件时维持 `1` 副本：

1. `spec.alwaysOn: true`（常驻）；
2. `activator` 存在当前在途请求（`InFlightTracker.IsActive`，并每 15 秒自动刷新心跳；HA 多副本下建议 `idleTimeout >= 1m`）；
3. `now - 活跃时间 < idleTimeout`，活跃时间取以下三者最大值：
   - `FileServer` 心跳注解 `fileserver.scclabs.dev/last-active`（RFC3339）；
   - `status.lastActiveTime`；
   - 运行中 Pod 的 dufs 访问日志里最后一条非健康检查请求的时间（Pod 运行期间至多每分钟读取一次；失败时递增 `fileserver_activity_probe_errors_total` 指标）。

### Scale-from-Zero Activator

启用 `config.activator.enabled=true` 后：

- 当实例尚未 `Ready`、`wantUp == false`（缩容瞬间）或 `proxyAllTraffic: true` 时，`HTTPRoute` 将后端指向 `activator` Service；若跨命名空间，算子自动在 Activator 所在命名空间创建并清理按命名空间粒度的 `ReferenceGrant`。
- 收到 HTTP / WebDAV 请求后，Activator 校验网关已发布并通过缓存索引定位目标 `FileServer`，直接拒绝已 `suspend`、空卷 `Idle` 或 `Failed` 实例（503）；对于 `External` 模式实例，在唤醒或代理前先 fail-closed 调用 `externalAuth.verifyURL` 校验权限；唤醒并轮询至 `Ready` 且后端 TCP 端口可达后执行无超时流式代理（`Proxy: nil`）。若浏览器 GET 超时返回自动刷新的等待页（HTTP 503 + `Retry-After: 2`），非浏览器客户端返回 504。

## 生成的资源

每个 `FileServer` 在本命名空间生成的资源均带 `OwnerReference` 级联删除，以及标签 `app.kubernetes.io/managed-by=fileserver`：

| 资源 | 名称 | 说明 |
|---|---|---|
| `Deployment` | `fileserver-files-<name>` | 单副本 dufs，`Recreate` 策略；超过 63 字符或含 `.` 时转换为合规 DNS 标签并追加 8 位哈希 |
| `Service` | 同上 | 端口 `80` → 容器端口 `5000`（`http`） |
| `HTTPRoute` | 同上 | 仅在配置了 Gateway 时创建；`Timeouts.Request: 0s` 支持大文件流式传输 |
| `Secret` | `default` 实例为 `fileserver-credentials`，其余为 `fileserver-credentials-<name>` | 仅 Basic 模式且未指定 `spec.credentialsSecretRef` 时创建；凭据变更会自动更新 Pod 注解 `fileserver.scclabs.dev/credentials-hash` 触发滚动更新 |
| `NetworkPolicy` | `fileserver-files-<name>` | 仅 `config.networkPolicy.enabled=true` 时创建；默认仅允许网关（及 Activator）访问 TCP `5000`，默认 `DenyAll` 出站 |
| `AgentgatewayPolicy` / `SecurityPolicy` | `fileserver-files-<name>` | 仅 `External` 模式且配置了 `externalAuth.verifyURL` 时按 `externalAuth.provider` 创建，且受控制器 Watch 与调谐期漂移自愈保护 |
| `ReferenceGrant` | `fileserver-activator-<ns>` | 仅跨命名空间指向 Activator 时在 Activator 命名空间创建，最后一个实例删除后自动清理 |

### 访问地址与路由模式

- **Subdomain 模式（默认）**：`default` 为 `https://<hostPrefix><namespace>.<domain>`，其余为 `https://<hostPrefix><name>-<namespace>.<domain>`（可通过 `spec.hostname` 覆盖）。
- **Path 模式**：使用 `https://<domain><pathPrefix>/<namespace>`（`default`）或 `https://<domain><pathPrefix>/<namespace>/<name>`，并自动向 dufs 注入 `--path-prefix`；健康探针相应调整为 `<pathPrefix>/__dufs__/health`。
- `config.gateway.port` 非 `443` 时在域名后追加 `:<port>`。

## dufs Pod 规格

dufs Pod 基于安全最小权限原则构建，并支持通过平台 `config.fileServer` 与 `FileServer.spec` 精细定制：

| 项 | 默认值与可配置项 |
|---|---|
| 挂载布局 | 默认 `1Mi` `emptyDir` 挂 `/data`，各 PVC 挂 `/data/<name>`；`mountAtRoot: true` 且仅 1 卷时直接挂 `/data` |
| 能力开关 | 默认等同 `--allow-all --enable-cors`；支持独立控制 `allowUpload`/`allowDelete`/`allowSearch`/`allowArchive`/`allowSymlink`/`enableCORS` 与 `--hidden` 隐藏模式 |
| 运行身份 | 默认 `runAsUser/runAsGroup/fsGroup = 1000`、`fsGroupChangePolicy: OnRootMismatch`、`runAsNonRoot: true`；支持平台默认 → PVC 注解 → `spec.pod.securityContext` 逐级覆盖 |
| 探针与加固 | 同时配置 `readinessProbe` 与 `livenessProbe`（`/__dufs__/health`），`readOnlyRootFilesystem: true`，丢弃全部 capabilities，禁用 SA Token 自动挂载 |
| 资源与调度 | 默认 requests `100m` / `128Mi`，limits `1` CPU / `1Gi`；可定制 `resources`、`nodeSelector`、`tolerations`、`affinity`、`priorityClassName`、`imagePullSecrets`、`terminationGracePeriodSeconds` |

## 鉴权模式

| 模式 | dufs 鉴权 | 网关侧 |
|---|---|---|
| `Basic`（默认） | 主账号 `username:password`（环境变量 `DUFS_PASSWORD`），若 Secret 含 `readOnlyPassword` 额外附加只读账号规则（`DUFS_RO_PASSWORD`） | 无额外要求 |
| `External` | 不校验身份，仅执行路径读写规则 | 必须由网关做鉴权，否则 fail-closed |

`External` 模式下遵循 fail-closed 与漂移自愈原则：

- 支持 `Agentgateway`（`agentgateway.dev/v1alpha1` `AgentgatewayPolicy`，`FailClosed`，支持 `addRequestHeaders` 静态注入租户/Scope 头）与 `EnvoyGateway`（`gateway.envoyproxy.io/v1alpha1` `SecurityPolicy`，`failOpen: false`，转发 `Authorization`/`X-Api-Key` 与 `Host` 至 `extAuth.http.path` 前缀并回传 `headersToBackend`，不注入静态头；跨命名空间时自动创建 `ReferenceGrant`），切换 Provider 时先应用新策略再清理旧策略。
- 控制器在 Watch 与 `isConverged` 中持续校验外部鉴权策略是否存在与一致，一旦被误删或篡改立即自动重建；切换鉴权模式或 Provider 时始终按「`ReferenceGrant`/`NetworkPolicy`/鉴权策略 → `Deployment` → `HTTPRoute`」顺序生效，保证全程 fail-closed。
- 若未配置 `verifyURL` 也未配置 `config.gateway.labels`/`annotations`，或 `authMode` 非法，实例立即进入 `Failed`，删除路由与策略并缩容至 `0`。

## 相关文档

- [CRD 与卷管理](crd.md)
- [安装与配置](deployment.md)
- [运维、排障与开发](development.md)
