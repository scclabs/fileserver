# 架构与工作原理

`fileserver` 是面向 Kubernetes 命名空间的按需 HTTPS / WebDAV 文件服务算子。每个 `FileServer`（`fileserver.scclabs.dev/v1alpha1`，简称 `ffs`）在被使用时拉起一个 [dufs](https://github.com/sigoden/dufs) Pod，将命名空间内的共享存储卷挂载到 `/<name>` 下，经 Gateway API `HTTPRoute` 对外发布；空闲超过 `idleTimeout` 后自动缩容到 0。

## 控制器

算子包含两个控制器：

| 控制器 | 监听 | 职责 |
|---|---|---|
| `fileserver` | `FileServer`、PVC、算子 ConfigMap 及其拥有的子资源 | 解析要挂载的卷，维护 dufs `Deployment` / `Service` / `HTTPRoute` / 凭据 `Secret`（External 模式下还有 `AgentgatewayPolicy`），根据活跃度伸缩副本并上报状态 |
| `volume` | PVC、`Namespace` 标签、`FileServer`、算子 ConfigMap | 在带 `fileserver.scclabs.dev/enabled=true` 的命名空间为每个可服务 PVC 维护 `FileServer/pvc-<claim>` |

## 唤醒与缩容

活跃时间取以下三者的最大值：

1. 客户端写在 `FileServer` 上的心跳注解 `fileserver.scclabs.dev/last-active`（RFC3339）；
2. `status.lastActiveTime`；
3. 运行中 Pod 的 dufs 访问日志里最后一条非健康检查请求的时间（Pod 运行期间至多每分钟读取一次）。

当 `now - 活跃时间 < idleTimeout` 且至少有一个可挂载卷时，副本数为 `1`；否则为 `0`。客户端唤醒文件服务只需更新心跳注解。读取 dufs 访问日志失败时只记录 V(1) 日志，不影响伸缩（此时仅依赖心跳）。

## 生成的资源

每个 `FileServer` 生成的资源均带 `OwnerReference` 级联删除，以及标签 `app.kubernetes.io/managed-by=fileserver`：

| 资源 | 名称 | 说明 |
|---|---|---|
| `Deployment` | `fileserver-files-<name>` | 单副本 dufs，`Recreate` 策略；超过 63 字符时截断并追加 8 位哈希 |
| `Service` | 同上 | 端口 `80` → 容器端口 `5000`（`http`） |
| `HTTPRoute` | 同上 | 仅在配置了 Gateway 时创建；`PathPrefix /`，请求超时关闭（`0s`）以支持大文件流式传输 |
| `Secret` | `default` 实例为 `fileserver-credentials`，其余为 `fileserver-credentials-<name>` | 仅 Basic 模式；`kubernetes.io/basic-auth`，用户名 `fileserver`，48 位十六进制随机密码，被删除后自动重建（密码随之变化，运行中的 Pod 需重启才生效） |
| `AgentgatewayPolicy` | `fileserver-files-<name>` | 仅 External 模式且配置了 `externalAuth.verifyURL` 时创建，见[鉴权模式](#鉴权模式) |

### 访问地址

- `default` 实例：`https://<hostPrefix><namespace>.<domain>`
- 其余实例：`https://<hostPrefix><name>-<namespace>.<domain>`

首段 DNS 标签超过 63 字符时截断并追加 8 位哈希；当 `config.gateway.port` 非 `443` 时在域名后追加 `:<port>`。

## dufs Pod 规格

dufs Pod 规格由算子固定生成（不可配置）：

| 项 | 值 |
|---|---|
| 命令 | `dufs /data --bind 0.0.0.0 --port 5000 --allow-all --enable-cors --auth <rules>` |
| 路径权限 | 根 `/` 只读；每个非只读挂载 `/<name>` 可读写 |
| 运行身份 | `runAsUser/runAsGroup/fsGroup = 1000`，`fsGroupChangePolicy: OnRootMismatch`，只读根文件系统，丢弃全部 capabilities |
| 资源 | requests `100m` / `128Mi`，limits `1` CPU / `1Gi` |
| 就绪探针 | `GET /__dufs__/health` |
| 根目录 | 1Mi `emptyDir` 挂在 `/data`，各 PVC 挂在 `/data/<name>` |

挂载集合或鉴权模式变化时，Pod 模板注解 `fileserver.scclabs.dev/volumes` 随之变化，触发 dufs 滚动重建。

## 鉴权模式

| 模式 | dufs 鉴权 | 网关侧 |
|---|---|---|
| `Basic`（默认） | `fileserver:<password>`，密码通过环境变量 `DUFS_PASSWORD` 从 Secret 注入 | 无额外要求 |
| `External` | 不校验身份，仅执行路径读写规则 | 必须由网关做鉴权，否则 fail-closed |

`External` 模式下遵循 fail-closed 原则：

- 若配置了 `config.externalAuth.verifyURL`，算子为该实例创建 `AgentgatewayPolicy`（`agentgateway.dev/v1alpha1`，`targetRefs` 指向其 `HTTPRoute`），`extAuth` 设为 `FailClosed`，调用 `<verifyURL><verifyPath>`，仅转发 `Authorization`、`X-Api-Key`，并固定注入 `X-Kubeport-Namespace`、`X-Kubeport-Expected-Audience`、`X-Kubeport-Required-Scope`（若存在任意可写挂载，即使配置为 `files:ro` 也会强制提升为 `files:rw`）、`X-Kubeport-Require-Namespace: true`，透传响应头 `X-Kubeport-User`、`X-Kubeport-Namespace`。
- 若未配置 `verifyURL`，但配置了 `config.gateway.labels` / `annotations`，算子认为由这些标签选中的网关策略负责鉴权，正常发布。
- 两者都没有时，或 `authMode` 非法时，实例进入 `Failed`（`ExternalAuthUnconfigured` / `InvalidAuthMode`），删除 `HTTPRoute` 与 `AgentgatewayPolicy` 并缩容到 `0`，避免暴露无鉴权的 dufs；切换回 `Basic` 或取消网关发布时同样会清理遗留的 `AgentgatewayPolicy` 与 `HTTPRoute`。
- 注意：`External` 模式下 `dufs` 自身不校验用户身份，多租户集群需配合网关策略或 `NetworkPolicy` 限制直接访问 `dufs` Service 端口的跨命名空间 Pod 流量。

## 相关文档

- [CRD 与卷管理](crd.md)
- [安装与配置](deployment.md)
- [运维、排障与开发](development.md)
