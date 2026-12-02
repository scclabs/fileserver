# fileserver

面向 Kubernetes 命名空间的按需 HTTPS / WebDAV 文件服务算子，底层基于 [dufs](https://github.com/sigoden/dufs) 运行。单个 `FileServer` 在使用期间拉起一台 `dufs` Pod 提供文件读写访问，并在超过空闲阈值无活动后自动缩容至 `0`，避免长期占用计算资源。

- 自动将命名空间内的全部 `ReadWriteMany` PersistentVolumeClaim（可用 `spec.volumeSelector` 按标签收窄，或用 `spec.volumes` 指定精确子集）挂载至 `/<claim-name>` 路径，提供基于 Basic Auth 认证的读写浏览、上传与 WebDAV 访问。
- 依据 `idleTimeout` 自动缩容至 `0`：活跃判定同时来自客户端心跳（`fileserver.scclabs.dev/last-active` 注解）以及 `dufs` 访问日志中的真实请求。
- 通过 Gateway API `HTTPRoute` 挂到共享 `Gateway` 上，暴露在 `https://<prefix><namespace>.<domain>`；路由关闭请求超时，支持大文件流式上传。
- 命名空间带 `fileserver.scclabs.dev/enabled=true` 标签时，为每个可服务的 RWX PVC 自动创建独立的 `FileServer/pvc-<claim>`（初始 0 副本，OwnerReference 指向 PVC），使同一命名空间的不同成员可独立唤醒、独立凭据。
- 始终跳过 [voltrash](https://github.com/scclabs/voltrash) 回收站中的 PVC（`voltrash.scclabs.dev/trash=true`），即使显式列出也不挂载；自动发现还跳过带 `kubeport.scclabs.dev/expose-fileserver=false` 标签的 PVC。

## 安装部署

算子镜像与 Helm Chart 均以 OCI 制品发布：

```bash
helm install fileserver oci://ghcr.io/scclabs/charts/fileserver \
  --version 0.5.0 \
  --namespace fileserver-system --create-namespace \
  --set config.gateway.name=files --set config.gateway.namespace=gateway-system \
  --set config.gateway.domain=files.example.com
```

集群需已安装 Gateway API CRD（`gateway.networking.k8s.io/v1`，standard 通道）及其实现。`config.gateway` 指向的 `Gateway` 需要为 `*.<domain>` 终结 TLS，并允许文件服务所在命名空间的路由挂载（`allowedRoutes.namespaces.from: All` 或按标签选择）。`name` 或 `domain` 留空时，算子仍可正常启动，但不会发布任何文件服务并将对应 `FileServer` 的 `phase` 标记为 `Failed`。

## 配置说明

Chart 会将 `config` 渲染为 ConfigMap，算子启动时读取并在配置变更后自动重载：

| 参数 | 默认值 | 说明 |
|---|---|---|
| `config.gateway.name` | `""` | 文件服务 HTTPRoute 挂载的 Gateway 名称，留空则不对外发布 |
| `config.gateway.namespace` | `""` | Gateway 所在命名空间，留空则为各 FileServer 所在命名空间 |
| `config.gateway.sectionName` | `""` | 可选，指定挂载的 Gateway Listener |
| `config.gateway.domain` | `""` | 泛域名后缀（如 `files.example.com`），留空则不对外发布 |
| `config.gateway.port` | `443` | 对外暴露的 HTTPS 端口（443 在生成的 URL 中默认省略） |
| `config.gateway.labels` / `annotations` | `{}` | 合并到生成的 HTTPRoute 上，例如用于匹配外部鉴权策略 |
| `config.fileServer.image` | `docker.io/sigoden/dufs:v0.46.0` | `dufs` 容器镜像 |
| `config.fileServer.idleTimeout` | `30m` | `FileServer` 未单独覆盖时的默认空闲缩容超时时间 |
| `config.fileServer.hostPrefix` | `files-` | 文件服务子域名前缀 |
| `config.fileServer.defaultAuthMode` | `Basic` | 自动创建的按 PVC `FileServer` 使用的 `authMode`（`Basic` / `External`） |
| `image.repository` / `image.tag` | `ghcr.io/scclabs/fileserver` / Chart `appVersion` | 控制器镜像与版本 |
| `replicas` | `1` | 控制器副本数；多副本运行请配合启用 `leaderElection: true` |
| `leaderElection` | `false` | 是否开启 Leader 选举 |

完整配置项请参阅 [`charts/fileserver/values.yaml`](charts/fileserver/values.yaml)。

## `FileServer` 资源定义

`FileServer` 属于 `fileserver.scclabs.dev/v1alpha1` API Group，简称 `ffs`。每个需要开放文件浏览的命名空间通常创建一个名为 `default` 的实例：

```yaml
apiVersion: fileserver.scclabs.dev/v1alpha1
kind: FileServer
metadata:
  name: default
  namespace: my-project
  annotations:
    # 心跳时间较新时保持文件服务在线运行
    fileserver.scclabs.dev/last-active: "2026-10-27T08:00:00Z"
spec:
  # 可选：仅挂载指定的 PVC；留空则挂载命名空间内全部可用 RWX 卷
  volumes: []
  # 可选：精确挂载，可设置挂载名、subPath 与只读
  volumeMounts: []
  #  - {name: inputs, claimName: shared, subPath: datasets, readOnly: true}
  # 可选：仅在自动发现（volumes 与 volumeMounts 均留空）时生效，
  # 按标签收窄自动挂载的 RWX 卷；留空表示匹配全部合规卷
  volumeSelector: {}
  # 可选：Basic（默认，生成随机密码）或 External（由网关负责鉴权，dufs 仅执行 ro/rw 路径规则）
  authMode: Basic
  # 可选：覆盖全局默认的 config.fileServer.idleTimeout
  idleTimeout: 30m
```

PVC 可通过注解设置默认挂载方式：`fileserver.scclabs.dev/read-only: "true"` 只读挂载，`fileserver.scclabs.dev/subpath: <相对路径>` 仅暴露子目录。

`status` 会上报当前阶段（`Idle`、`Starting`、`Ready` 或 `Failed`）、对外访问 `url`、Basic Auth 凭据 `secret` 名称、已挂载的 `volumes` 列表、`lastActiveTime` 以及解释失败原因的 `Ready` Condition。`spec.volumeSelector` 无法编译或 `subPath` 非法时阶段为 `Failed`（Condition 原因分别为 `InvalidVolumeSelector`、`InvalidSubPath`），正在运行的文件服务会被缩容至 0。

控制器会在目标命名空间创建名为 `fileserver-files-<name>` 的 `Deployment`、`Service` 与 `HTTPRoute`（超过 63 字符时截断并追加哈希），以及保存随机密码的 Basic Auth `Secret`（用户名为 `fileserver`）：`default` 实例使用 `fileserver-credentials`，其余实例各自使用 `fileserver-credentials-<name>`。全部由所属 `FileServer` 设置 OwnerReference 级联管理，Secret 被误删后自动重建。

非 `default` 实例的访问地址为 `https://<prefix><name>-<namespace>.<domain>`。

### 按 PVC 自动创建

给命名空间打上 `fileserver.scclabs.dev/enabled=true` 标签后，算子为其中每个可服务的 PVC（RWX、未删除、不在回收站、未设置 `expose-fileserver=false`）维护一个 `FileServer/pvc-<claim>`：

- 仅托管 `ownerReferences`、`spec.volumes: [<claim>]` 与 `spec.authMode`（取 `config.fileServer.defaultAuthMode`），不会覆盖客户端写入的 `last-active` 心跳等注解。
- 无心跳时保持 0 副本；客户端对该实例写 `fileserver.scclabs.dev/last-active` 注解即可唤醒。
- PVC 被删除、移入回收站、打上 `expose-fileserver=false`，或命名空间移除标签时，自动删除对应实例。
- 若同名 `FileServer` 并非由该 PVC 拥有（例如用户手动创建），算子不会改动它。

## 兼容性说明

- 自 `0.2.0` 起 API Group 变更为 `fileserver.scclabs.dev`。
- 自 `0.6.0` 起：
  - 对外暴露改用 Gateway API `HTTPRoute`，移除 `Ingress` 支持；配置项 `config.ingress.*` 改为 `config.gateway.*`，升级后需手动删除遗留的 `fileserver-files-*` Ingress。
  - 回收站忽略标签改为 voltrash 的 `voltrash.scclabs.dev/trash=true`，不再识别 `fileserver.scclabs.dev/ignore`。
  - 非 `default` 实例改用各自的 `fileserver-credentials-<name>` Secret，密码会重新生成。
- 自 `0.3.0` 起项目统一命名为 `fileserver`（包括 Chart、镜像、Go Module 与默认命名空间 `fileserver-system`），忽略卷标签统一为 `fileserver.scclabs.dev/ignore=true`（替代旧版 `fileserver.scclabs.dev/trash`）。

## 开发与校验

前置依赖：Go（版本见 `go.mod`）、Docker、Helm 与 `make`。

```bash
make test                    # 生成清单、格式化、vet 并运行 envtest 集成测试
make lint                    # 运行 golangci-lint
make manifests               # 修改 API 标记后重新生成 CRD 与 RBAC
make generate                # 重新生成 DeepCopy 方法
make run                     # 使用当前 kubeconfig 本地运行（从 CONFIG_NAMESPACE 读取配置）
make helm-lint helm-template # 校验并渲染 Helm Chart
```

首次运行 `make test` 会通过 `setup-envtest` 下载 K8s 控制面二进制，需要联网。集群内部署时通过 `--config-namespace`（或环境变量 `POD_NAMESPACE`）定位配置所在的命名空间。

## 发布

推送 `vX.Y.Z` 标签会自动触发 [`.github/workflows/release.yml`](.github/workflows/release.yml)，发布多架构镜像 `ghcr.io/scclabs/fileserver:X.Y.Z` 与 Helm Chart `oci://ghcr.io/scclabs/charts/fileserver:X.Y.Z`。

## 许可证

Apache License 2.0，详见 [LICENSE](LICENSE)。
