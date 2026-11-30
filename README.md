# fileserver

面向 Kubernetes 命名空间的按需 HTTPS / WebDAV 文件服务算子，底层基于 [dufs](https://github.com/sigoden/dufs) 运行。单个 `FileServer` 在使用期间拉起一台 `dufs` Pod 提供文件读写访问，并在超过空闲阈值无活动后自动缩容至 `0`，避免长期占用计算资源。

- 自动将命名空间内的全部 `ReadWriteMany` PersistentVolumeClaim（可用 `spec.volumeSelector` 按标签收窄，或用 `spec.volumes` 指定精确子集）挂载至 `/<claim-name>` 路径，提供基于 Basic Auth 认证的读写浏览、上传与 WebDAV 访问。
- 依据 `idleTimeout` 自动缩容至 `0`：活跃判定同时来自客户端心跳（`fileserver.scclabs.dev/last-active` 注解）以及 `dufs` 访问日志中的真实请求。
- 通过 `Ingress` 将服务暴露在 `https://<prefix><namespace>.<domain>`，支持大文件流式上传。
- 自动跳过带 `fileserver.scclabs.dev/ignore=true` 标签的 PVC（例如已移入回收站的存储卷），以及带 `kubeport.scclabs.dev/expose-fileserver=false` 标签的 PVC（保留给 kubeport 等上层平台显式关闭自动暴露）。

## 安装部署

算子镜像与 Helm Chart 均以 OCI 制品发布：

```bash
helm install fileserver oci://ghcr.io/scclabs/charts/fileserver \
  --version 0.5.0 \
  --namespace fileserver-system --create-namespace \
  --set config.ingress.domain=files.example.com
```

请将 `config.ingress.domain` 设置为指向 Ingress Controller 的泛域名后缀（例如 `*.files.example.com`）。若留空，算子仍可正常启动，但不会发布任何文件服务并将对应 `FileServer` 的 `phase` 标记为 `Failed`。

## 配置说明

Chart 会将 `config` 渲染为 ConfigMap，算子启动时读取并在配置变更后自动重载：

| 参数 | 默认值 | 说明 |
|---|---|---|
| `config.ingress.className` | `nginx` | FileServer Ingress 使用的 IngressClass，留空则使用集群默认 |
| `config.ingress.domain` | `""` | 泛域名后缀（如 `files.example.com`），留空则不对外发布 |
| `config.ingress.port` | `443` | 对外暴露的 HTTPS 端口（443 在生成的 URL 中默认省略） |
| `config.ingress.tlsSecret` | `""` | 可选 TLS Secret 名称（复制到目标命名空间），留空则使用 Ingress 默认证书 |
| `config.fileServer.image` | `docker.io/sigoden/dufs:v0.46.0` | `dufs` 容器镜像 |
| `config.fileServer.idleTimeout` | `30m` | `FileServer` 未单独覆盖时的默认空闲缩容超时时间 |
| `config.fileServer.hostPrefix` | `files-` | 文件服务子域名前缀 |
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
  # 可选：仅在自动发现（volumes 与 volumeMounts 均留空）时生效，
  # 按标签收窄自动挂载的 RWX 卷；留空表示匹配全部合规卷
  volumeSelector: {}
  # 可选：覆盖全局默认的 config.fileServer.idleTimeout
  idleTimeout: 30m
```

`status` 会上报当前阶段（`Idle`、`Starting`、`Ready` 或 `Failed`）、对外访问 `url`、Basic Auth 凭据 `secret` 名称、已挂载的 `volumes` 列表、`lastActiveTime` 以及解释失败原因的 `Ready` Condition。`spec.volumeSelector` 无法编译时阶段为 `Failed`，Condition 原因为 `InvalidVolumeSelector`。

控制器会在目标命名空间创建名为 `fileserver-files-<name>` 的 `Deployment`、`Service` 与 `Ingress`，以及保存随机密码的 `Secret/fileserver-credentials`（用户名为 `fileserver`），全部由 `FileServer` 设置 OwnerReference 级联管理。

## 兼容性说明

- 自 `0.2.0` 起 API Group 变更为 `fileserver.scclabs.dev`。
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
