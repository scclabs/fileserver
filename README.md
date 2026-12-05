# fileserver

面向 Kubernetes 命名空间的按需 HTTPS / WebDAV 文件服务算子。每个 `FileServer`（`fileserver.scclabs.dev/v1alpha1`，简称 `ffs`）在被使用时拉起一个 [dufs](https://github.com/sigoden/dufs) Pod，将命名空间内的 `ReadWriteMany` PVC 挂载到 `/<name>` 下，经 Gateway API `HTTPRoute` 对外发布；空闲超过 `idleTimeout` 后自动缩容到 `0`。

## 核心能力

- **按需唤醒与缩容**：结合心跳注解 `fileserver.scclabs.dev/last-active`、`status.lastActiveTime` 与 dufs 访问日志判断活跃度，空闲超时自动缩容至 `0` 副本。
- **自动发现与按 PVC 实例**：`volume` 控制器在带 `fileserver.scclabs.dev/enabled=true` 的命名空间为每个可服务 PVC 自动维护 `FileServer/pvc-<claim>`，并严格跳过 `voltrash.scclabs.dev/trash=true` 回收站卷。
- **双鉴权模式**：支持内置随机密码 `Basic`（Secret `fileserver-credentials*`）与网关 `External`（`AgentgatewayPolicy` fail-closed ext-authz）。
- **Gateway API 发布**：仅生成 `HTTPRoute` 并绑定至全局 `Gateway`，支持大文件无超时流式传输。

## CRD 概览

| 资源 | Group / Version | 简称 | 作用域 | 说明 |
|---|---|---|---|---|
| `FileServer` | `fileserver.scclabs.dev/v1alpha1` | `ffs` | Namespaced | 声明待挂载 PVC/子路径、鉴权模式与空闲缩容超时，上报 `phase`、`url` 与 `lastActiveTime` |

## 快速开始

前置条件：Kubernetes 集群已安装 Gateway API CRD（`gateway.networking.k8s.io/v1`）及终结 `*.<domain>` TLS 的 `Gateway`（External 模式另需 `AgentgatewayPolicy` CRD）。

```bash
helm install fileserver oci://ghcr.io/scclabs/charts/fileserver \
  --version 0.6.2 \
  --namespace fileserver-system --create-namespace \
  --set config.gateway.name=files \
  --set config.gateway.namespace=gateway-system \
  --set config.gateway.domain=files.example.com
```

验证安装：

```bash
kubectl -n fileserver-system get deploy fileserver
kubectl get ffs -A
```

## 文档索引

| 文档 | 内容 |
|---|---|
| [docs/architecture.md](docs/architecture.md) | 控制器职责、唤醒与缩容机制、生成资源、dufs Pod 规格与鉴权模式 |
| [docs/crd.md](docs/crd.md) | `FileServer` spec/status 字段、标签注解约定、卷解析规则与按 PVC 自动创建 |
| [docs/deployment.md](docs/deployment.md) | Helm 安装、算子 `config` ConfigMap 参数、部署参数、命令行参数与 RBAC |
| [docs/development.md](docs/development.md) | 运维常用命令、常见状态排障、本地开发测试与发布流程 |

## 许可证

Apache License 2.0，详见 [LICENSE](LICENSE)。
