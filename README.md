# fileserver

面向 Kubernetes 命名空间的按需 HTTPS / WebDAV 文件服务算子。每个 `FileServer`（`fileserver.scclabs.dev/v1alpha1`，简称 `ffs`）在被使用时拉起一个 [dufs](https://github.com/sigoden/dufs) Pod，把命名空间内的 `ReadWriteMany` PVC 挂载到 `/<name>` 下，经 Gateway API `HTTPRoute` 对外发布；空闲超过 `idleTimeout` 后自动缩容到 0。

## 目录

- [工作原理](#工作原理)
- [安装](#安装)
- [算子配置](#算子配置)
- [FileServer 资源](#fileserver-资源)
- [卷的选择与挂载](#卷的选择与挂载)
- [按 PVC 自动创建](#按-pvc-自动创建)
- [鉴权模式](#鉴权模式)
- [运维与排障](#运维与排障)
- [开发](#开发)
- [发布](#发布)

## 工作原理

算子包含两个控制器：

| 控制器 | 监听 | 职责 |
|---|---|---|
| `fileserver` | `FileServer`、PVC、算子 ConfigMap 及其拥有的子资源 | 解析要挂载的卷，维护 dufs `Deployment` / `Service` / `HTTPRoute` / 凭据 `Secret`（External 模式下还有 `AgentgatewayPolicy`），根据活跃度伸缩副本并上报状态 |
| `volume` | PVC、`Namespace` 标签、`FileServer`、算子 ConfigMap | 在带 `fileserver.scclabs.dev/enabled=true` 的命名空间为每个可服务 PVC 维护 `FileServer/pvc-<claim>` |

**唤醒与缩容**：活跃时间取以下三者的最大值——

1. 客户端写在 `FileServer` 上的心跳注解 `fileserver.scclabs.dev/last-active`（RFC3339）；
2. `status.lastActiveTime`；
3. 运行中 Pod 的 dufs 访问日志里最后一条非健康检查请求的时间（Pod 运行期间至多每分钟读取一次）。

`now - 活跃时间 < idleTimeout` 且至少有一个可挂载卷时副本数为 1，否则为 0。客户端唤醒文件服务只需更新心跳注解。

**每个 FileServer 生成的资源**（均带 OwnerReference 级联删除，标签 `app.kubernetes.io/managed-by=fileserver`）：

| 资源 | 名称 | 说明 |
|---|---|---|
| `Deployment` | `fileserver-files-<name>` | 单副本 dufs，`Recreate` 策略；超过 63 字符时截断并追加 8 位哈希 |
| `Service` | 同上 | 端口 `80` → 容器端口 `5000`（`http`） |
| `HTTPRoute` | 同上 | 仅在配置了 Gateway 时创建；`PathPrefix /`，请求超时关闭（`0s`）以支持大文件流式传输 |
| `Secret` | `default` 实例为 `fileserver-credentials`，其余为 `fileserver-credentials-<name>` | 仅 Basic 模式；`kubernetes.io/basic-auth`，用户名 `fileserver`，48 位十六进制随机密码，被删除后自动重建（密码随之变化，运行中的 Pod 需重启才生效） |
| `AgentgatewayPolicy` | `fileserver-files-<name>` | 仅 External 模式且配置了 `externalAuth.verifyURL` 时创建，见[鉴权模式](#鉴权模式) |

**访问地址**：`default` 实例为 `https://<hostPrefix><namespace>.<domain>`，其余实例为 `https://<hostPrefix><name>-<namespace>.<domain>`（首段 DNS 标签超过 63 字符时截断加哈希；端口非 443 时追加 `:<port>`）。

**dufs Pod 规格**（不可配置）：

| 项 | 值 |
|---|---|
| 命令 | `dufs /data --bind 0.0.0.0 --port 5000 --allow-all --enable-cors --auth <rules>` |
| 路径权限 | 根 `/` 只读；每个非只读挂载 `/<name>` 可读写 |
| 运行身份 | `runAsUser/runAsGroup/fsGroup = 1000`，`fsGroupChangePolicy: OnRootMismatch`，只读根文件系统，丢弃全部 capabilities |
| 资源 | requests `100m` / `128Mi`，limits `1` CPU / `1Gi` |
| 就绪探针 | `GET /__dufs__/health` |
| 根目录 | 1Mi `emptyDir` 挂在 `/data`，各 PVC 挂在 `/data/<name>` |

挂载集合或鉴权模式变化时，Pod 模板注解 `fileserver.scclabs.dev/volumes` 随之变化，触发 dufs 滚动重建。

## 安装

**前置条件**

- Kubernetes 集群，已安装 Gateway API CRD（`gateway.networking.k8s.io/v1`，standard 通道）及其实现；
- 一个为 `*.<domain>` 终结 TLS、并允许文件服务所在命名空间挂载路由的 `Gateway`（`allowedRoutes.namespaces.from: All` 或按标签选择）；
- 使用 External 鉴权且配置 `externalAuth.verifyURL` 时，需安装 agentgateway（`agentgateway.dev/v1alpha1` `AgentgatewayPolicy` CRD）。

**Helm 安装**（镜像与 Chart 以 OCI 制品发布在 ghcr.io）：

```bash
helm install fileserver oci://ghcr.io/scclabs/charts/fileserver \
  --version 0.6.0 \
  --namespace fileserver-system --create-namespace \
  --set config.gateway.name=files \
  --set config.gateway.namespace=gateway-system \
  --set config.gateway.domain=files.example.com
```

Chart 会安装 `FileServer` CRD、ClusterRole/Binding、ServiceAccount、渲染算子配置的 ConfigMap（`<fullname>-config`）以及算子 Deployment。`config.gateway.name` 或 `domain` 留空时算子照常运行，但不创建任何 `HTTPRoute`，所有 `FileServer` 处于 `Failed`。

**验证**

```bash
kubectl -n fileserver-system get deploy fileserver
kubectl get ffs -A
```

## 算子配置

### `config`（渲染为 ConfigMap 的 `config.yaml`）

ConfigMap 变更后两个控制器立即失效缓存并重新调谐全部对象（兜底缓存 15 秒），无需重启算子。

| 参数 | 默认值 | 说明 |
|---|---|---|
| `config.gateway.name` | `""` | 父 `Gateway` 名称；留空则不发布 |
| `config.gateway.namespace` | `""` | `Gateway` 所在命名空间；留空表示各 `FileServer` 自己的命名空间 |
| `config.gateway.sectionName` | `""` | 可选，绑定到指定 listener |
| `config.gateway.domain` | `""` | 泛域名后缀，如 `files.example.com`；留空则不发布 |
| `config.gateway.port` | `443` | 对外 HTTPS 端口，443 在 URL 中省略 |
| `config.gateway.labels` / `annotations` | `{}` | 合并到每个 `HTTPRoute`，用于让网关侧策略选中路由（算子自身的标签优先） |
| `config.fileServer.image` | `docker.io/sigoden/dufs:v0.46.0` | dufs 镜像 |
| `config.fileServer.idleTimeout` | `30m` | 默认空闲缩容时间，可被 `spec.idleTimeout` 覆盖 |
| `config.fileServer.hostPrefix` | `files-` | 主机名前缀 |
| `config.fileServer.defaultAuthMode` | `Basic` | 自动创建的 `pvc-<claim>` 实例使用的 `authMode`（`Basic` / `External`，其他值导致配置解析失败） |
| `config.externalAuth.verifyURL` | `""` | ext-authz 服务基址，如 `http://kp-kp-apiserver.kubeport-system.svc` |
| `config.externalAuth.verifyPath` | `/v1/auth/verify` | 校验路径 |
| `config.externalAuth.audience` | `fileserver` | 期望的 STS JWT audience |
| `config.externalAuth.scope` | `files:rw` | 要求的凭据 / STS scope |

### 部署参数

| 参数 | 默认值 | 说明 |
|---|---|---|
| `image.repository` / `image.tag` / `image.pullPolicy` | `ghcr.io/scclabs/fileserver` / Chart `appVersion` / `IfNotPresent` | 算子镜像 |
| `replicas` | `1` | 算子副本数 |
| `leaderElection` | `false` | `--leader-elect`；多副本时开启。注意 Chart 的 ClusterRole 未授予 `coordination.k8s.io/leases`，开启前需自行补充权限 |
| `extraArgs` | `[]` | 追加的算子命令行参数 |
| `resources` | requests `10m`/`64Mi`，limits `256Mi` 内存 | 算子资源 |
| `imagePullSecrets`、`nodeSelector`、`tolerations`、`affinity`、`podAnnotations`、`podLabels` | 空 | 常规调度与元数据 |
| `nameOverride` / `fullnameOverride` | `""` | 资源命名 |

### 算子命令行参数

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--config-namespace` | 环境变量 `POD_NAMESPACE` | 配置 ConfigMap 所在命名空间；为空时算子拒绝启动 |
| `--config-name` | `fileserver`（Chart 传入 `<fullname>-config`） | 配置 ConfigMap 名称 |
| `--health-probe-bind-address` | `:8081` | `/healthz`、`/readyz` |
| `--metrics-bind-address` | `0`（关闭） | 指标地址，`:8443` HTTPS 或 `:8080` HTTP |
| `--metrics-secure` | `true` | 指标走 HTTPS 并启用 authn/authz |
| `--enable-http2` | `false` | 指标服务是否启用 HTTP/2 |
| `--leader-elect` | `false` | 选主，Lease 名 `fileserver.scclabs.dev` |
| `--zap-*` | | controller-runtime 日志参数 |

## FileServer 资源

```yaml
apiVersion: fileserver.scclabs.dev/v1alpha1
kind: FileServer
metadata:
  name: default
  namespace: my-project
  annotations:
    fileserver.scclabs.dev/last-active: "2026-10-27T08:00:00Z"  # 客户端心跳
spec:
  volumes: []            # 指定 PVC 名；与 volumeMounts 均为空时自动发现
  volumeMounts: []       # - {name: inputs, claimName: shared, subPath: datasets, readOnly: true}
  volumeSelector: {}     # 仅自动发现时生效
  authMode: Basic        # Basic | External
  idleTimeout: 30m
```

### spec

| 字段 | 类型 | 说明 |
|---|---|---|
| `volumes` | `[]string` | 要挂载的 PVC 名，挂载到 `/<claim>` |
| `volumeMounts[]` | 列表（以 `name` 为键） | 精确挂载：`name`（必填，DNS 标签，即挂载路径段）、`claimName`（必填）、`subPath`、`readOnly` |
| `volumeSelector` | `LabelSelector` | 自动发现时按 PVC 标签过滤；设置了 `volumes` 或 `volumeMounts` 时忽略 |
| `authMode` | `Basic`（默认）/ `External` | 见[鉴权模式](#鉴权模式) |
| `idleTimeout` | duration | 覆盖 `config.fileServer.idleTimeout` |

### status

| 字段 | 说明 |
|---|---|
| `phase` | `Idle`（0 副本）/ `Starting` / `Ready` / `Failed` |
| `url` | 对外地址；未发布或失败时为空 |
| `secret` | Basic 凭据 Secret 名；External 模式为空 |
| `volumes` | 当前挂载的路径名列表 |
| `lastActiveTime` | 观测到的最近活跃时间 |
| `conditions[type=Ready]` | `reason` 为阶段名或失败原因，见[排障](#常见状态与处理) |

`kubectl get ffs` 显示 `Phase`、`URL`、`Last Active` 三列。

### 标签与注解约定

| 键 | 作用对象 | 含义 |
|---|---|---|
| `fileserver.scclabs.dev/last-active` | `FileServer` 注解 | 客户端心跳（RFC3339） |
| `fileserver.scclabs.dev/enabled=true` | `Namespace` 标签 | 为每个可服务 PVC 自动创建 `FileServer/pvc-<claim>` |
| `fileserver.scclabs.dev/read-only: "true"` | PVC 注解 | 只读挂载 |
| `fileserver.scclabs.dev/subpath: <相对路径>` | PVC 注解 | 默认只暴露子目录（`volumeMounts[].subPath` 优先） |
| `kubeport.scclabs.dev/expose-fileserver=false` | PVC 标签 | 退出自动发现与按 PVC 自动创建；显式列出仍可挂载 |
| `voltrash.scclabs.dev/trash=true` | PVC 标签 | [voltrash](https://github.com/scclabs/voltrash) 回收站中的卷，任何情况下都不挂载 |

## 卷的选择与挂载

解析顺序：

1. `volumeMounts` 中的每一项（同名只取第一个）；
2. `volumes` 中的每个 PVC（与前者重名的跳过）；
3. 两者都为空时自动发现：命名空间内所有未删除、`ReadWriteMany`、不在回收站、未设置 `expose-fileserver=false`、且匹配 `volumeSelector` 的 PVC。

任何情况下回收站中或正在删除的 PVC 都被跳过；显式列出但不存在的 PVC 静默忽略。显式列出时不检查访问模式，由用户自行保证 PVC 可被多 Pod 挂载。

`subPath` 必须是不含 `.`/`..` 段和反斜杠的相对路径，否则 `FileServer` 进入 `Failed`（`InvalidSubPath`）并缩容到 0。

## 按 PVC 自动创建

```bash
kubectl label namespace my-project fileserver.scclabs.dev/enabled=true
```

`volume` 控制器为该命名空间内每个可服务 PVC（未删除、RWX、不在回收站、未设置 `expose-fileserver=false`）维护 `FileServer/pvc-<claim>`：

- 以 Server-Side Apply 只管理 `ownerReferences`（控制者为 PVC）、`spec.volumes: [<claim>]` 与 `spec.authMode`（取 `config.fileServer.defaultAuthMode`），不覆盖客户端心跳或其他字段；
- 初始无心跳，保持 0 副本；对其写 `last-active` 注解即可唤醒；
- PVC 被删除、进入回收站、打上 `expose-fileserver=false`，或命名空间去掉标签时删除该实例；被手工删除时自动重建；
- 同名 `FileServer` 若不是由该 PVC 控制（如用户手建），算子不做任何改动。

## 鉴权模式

| 模式 | dufs 鉴权 | 网关侧 |
|---|---|---|
| `Basic`（默认） | `fileserver:<password>`，密码通过环境变量 `DUFS_PASSWORD` 从 Secret 注入 | 无额外要求 |
| `External` | 不校验身份，仅执行路径读写规则 | 必须由网关做鉴权，否则 fail-closed |

`External` 模式下：

- 若配置了 `config.externalAuth.verifyURL`，算子为该实例创建 `AgentgatewayPolicy`（`agentgateway.dev/v1alpha1`，`targetRefs` 指向其 `HTTPRoute`），`extAuth` 设为 `FailClosed`，调用 `<verifyURL><verifyPath>`，转发 `Authorization`、`X-Api-Key`，并固定注入 `X-Kubeport-Namespace`、`X-Kubeport-Expected-Audience`、`X-Kubeport-Required-Scope`、`X-Kubeport-Require-Namespace: true`，透传响应头 `X-Kubeport-User`、`X-Kubeport-Namespace`。
- 若未配置 `verifyURL`，但配置了 `config.gateway.labels` / `annotations`，算子认为由这些标签选中的网关策略负责鉴权，正常发布。
- 两者都没有时，实例进入 `Failed`（`ExternalAuthUnconfigured`），删除 `HTTPRoute` 并缩容到 0，避免暴露无鉴权的 dufs。

## 运维与排障

### 常用操作

```bash
# 查看全部文件服务
kubectl get ffs -A

# 唤醒（写心跳）
kubectl -n my-project annotate ffs default --overwrite \
  fileserver.scclabs.dev/last-active="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

# 读取 Basic 凭据
kubectl -n my-project get secret fileserver-credentials -o jsonpath='{.data.password}' | base64 -d

# 轮换密码：删除 Secret 后算子生成新密码；运行中的 dufs 不会自动重启，需手动重启
kubectl -n my-project delete secret fileserver-credentials
kubectl -n my-project rollout restart deploy/fileserver-files-default

# 访问
curl -u fileserver:<password> https://files-my-project.files.example.com/
```

### 常见状态与处理

| 现象 | `Ready` 条件 reason / message | 处理 |
|---|---|---|
| `Failed`，URL 为空 | `Failed` / `the operator config sets no gateway ...` | 设置 `config.gateway.name` 与 `config.gateway.domain` |
| `Failed` | `InvalidSubPath` | 修正 `volumeMounts[].subPath` 或 PVC 的 `subpath` 注解 |
| `Failed` | `InvalidVolumeSelector` | 修正 `spec.volumeSelector` |
| `Failed` | `ExternalAuthUnconfigured` | 配置 `config.externalAuth.verifyURL`，或改用 `Basic` |
| 写了心跳仍为 `Idle` | `Idle` / `no ReadWriteMany volumes to serve` | 检查 PVC 访问模式、回收站标签、`expose-fileserver`、`volumeSelector` |
| 一直 `Starting` | `Starting` | `kubectl -n <ns> describe deploy fileserver-files-<name>`，常见原因：镜像拉取失败、PVC 无法挂载 |
| 有 URL 但访问不通 | `Ready` | 检查 `HTTPRoute` 的 `status.parents`，确认 Gateway 允许该命名空间挂载且证书覆盖 `*.<domain>` |
| 算子报 `get config ...` 错误 | — | ConfigMap 不存在或 `config.yaml` 无法解析（如非法 `defaultAuthMode`） |

算子日志：`kubectl -n fileserver-system logs deploy/fileserver`。读取 dufs 访问日志失败只记录 V(1) 日志，不影响伸缩（此时仅依赖心跳）。

### 权限

Chart 的 ClusterRole 授予：`configmaps`/`namespaces`/`persistentvolumeclaims`/`pods` 只读，`pods/log` get，`secrets`/`services`/`deployments`/`httproutes`/`agentgatewaypolicies`/`fileservers` 读写。算子的缓存只保存带 `app.kubernetes.io/managed-by=fileserver` 的 Secret / Service / Deployment / HTTPRoute 和算子命名空间的 ConfigMap。

## 开发

前置依赖：Go（版本见 `go.mod`）、`make`、Helm，构建镜像需 Docker。

```text
cmd/main.go                  Manager 入口与命令行参数
api/v1alpha1/                FileServer 类型、标签/注解常量、生成的 DeepCopy
internal/config/             算子配置（ConfigMap 解析、默认值、缓存）
internal/controller/         FileServerReconciler、VolumeReconciler、访问日志活跃度
config/crd/bases/            生成的 CRD
config/crd/gateway-api/      envtest 使用的 HTTPRoute CRD（升级 gateway-api 依赖时同步）
config/rbac/role.yaml        生成的 RBAC
charts/fileserver/           Helm Chart
```

| 命令 | 作用 |
|---|---|
| `make manifests generate` | 由标记生成 CRD、RBAC 与 DeepCopy |
| `make fmt vet` | 格式化与静态检查 |
| `make lint` | golangci-lint |
| `make test` | 生成 + envtest 集成测试（首次运行需联网下载控制面二进制到 `bin/`） |
| `make build` | 构建 `bin/manager` |
| `make run` | 用当前 kubeconfig 本地运行，读取 `$(CONFIG_NAMESPACE)/$(CONFIG_NAME)`（默认 `fileserver-system/fileserver-config`） |
| `make docker-build docker-push IMG=...` | 构建并推送镜像 |
| `make helm-lint helm-template` | 校验并渲染 Chart |

修改 `api/v1alpha1/*_types.go` 或 RBAC 标记后需运行 `make manifests generate`，并把 `config/crd/bases/` 的 CRD 同步到 `charts/fileserver/templates/crd.yaml`、把 `config/rbac/role.yaml` 的规则同步到 `charts/fileserver/templates/clusterrole.yaml`。CI 会校验生成物与提交一致。

## 发布

推送 `vX.Y.Z` 标签触发 [`.github/workflows/release.yml`](.github/workflows/release.yml)：用 ko 构建 `linux/amd64,linux/arm64` 镜像 `ghcr.io/scclabs/fileserver:X.Y.Z`，并发布 Chart `oci://ghcr.io/scclabs/charts/fileserver:X.Y.Z`（`version` 与 `appVersion` 均为标签版本）。发布前同步更新 `charts/fileserver/Chart.yaml` 中的版本。

## 许可证

Apache License 2.0，详见 [LICENSE](LICENSE)。
