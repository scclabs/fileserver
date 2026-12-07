# fileserver

面向 Kubernetes 命名空间的按需 HTTPS / WebDAV 文件服务算子。每个 `FileServer`（`fileserver.scclabs.dev/v1alpha1`，简称 `ffs`）在被使用时拉起一个 [dufs](https://github.com/sigoden/dufs) Pod，将命名空间内的 `ReadWriteMany` PVC 挂载到 `/<name>`（或单卷直出 `/`）下，经 Gateway API `HTTPRoute` 对外发布；空闲超过 `idleTimeout` 后自动缩容到 `0`。

## 核心能力

- **按需唤醒与防误缩容**：支持客户端心跳（`fileserver.scclabs.dev/last-active`）、dufs 访问日志活跃度检测、可选 **Scale-from-Zero Activator** 请求触发自动唤醒与在途长传输保活，以及 `spec.suspend` / `spec.alwaysOn` 生命周期控制。
- **自动发现与按 PVC 实例**：`volume` 控制器在带 `fileserver.scclabs.dev/enabled=true` 的命名空间为每个可服务 PVC 自动维护 `FileServer/pvc-<claim>`，严格跳过 `voltrash.scclabs.dev/trash=true` 回收站卷并上报 `status.skippedVolumes`。
- **可定制的 Pod 与 dufs 能力**：支持平台全局与实例级 Pod 资源配额、调度约束、`imagePullSecrets`、UID/GID/`fsGroup` 覆盖（含 PVC 注解与 CRD CEL 校验），以及细粒度 dufs 能力开关（上传/删除/搜索/打包/符号链接/CORS/隐藏规则）。
- **多模式安全鉴权与隔离**：支持内置随机密码与凭据自动轮换滚动生效、外部 `credentialsSecretRef`（含只读/读写多账号）、网关 `External` 鉴权（`AgentgatewayPolicy` / Envoy Gateway `SecurityPolicy` fail-closed 与策略漂移自愈），以及可选自动 `NetworkPolicy` 纵深隔离。
- **Gateway API 发布与可观测性**：仅生成 `HTTPRoute`（支持子域名、单域名路径前缀 `Path` 模式与自定义 `spec.hostname`）及按需跨命名空间 `ReferenceGrant`，回写 `RouteAccepted` 与 `Starting` 阻塞原因，提供 Kubernetes Events、Prometheus 指标与 `kubectl-ffs` CLI。

## CRD 概览

| 资源 | Group / Version | 简称 | 作用域 | 说明 |
|---|---|---|---|---|
| `FileServer` | `fileserver.scclabs.dev/v1alpha1` | `ffs` | Namespaced | 声明待挂载卷、Pod/dufs 能力、鉴权、路由与生命周期策略，上报 `phase`、`url`、`skippedVolumes` 与 `RouteAccepted` 等状态 |

## 快速开始

前置条件：Kubernetes 集群已安装 Gateway API CRD（`gateway.networking.k8s.io/v1`）及终结 `*.<domain>` TLS 的 `Gateway`（External 模式另需 `AgentgatewayPolicy` 或 Envoy Gateway `SecurityPolicy` CRD）。

```bash
helm install fileserver oci://ghcr.io/scclabs/charts/fileserver \
  --version 0.7.0 \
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
| [docs/architecture.md](docs/architecture.md) | 控制器职责、唤醒与缩容、Activator 代理、生成资源、dufs Pod 规格与鉴权/网络隔离 |
| [docs/crd.md](docs/crd.md) | `FileServer` spec/status 字段、CEL 校验、标签注解约定、卷解析规则与按 PVC 自动创建 |
| [docs/deployment.md](docs/deployment.md) | Helm 安装、算子 `config` ConfigMap 参数、HA/监控/Activator 部署参数、命令行参数与 RBAC |
| [docs/development.md](docs/development.md) | 运维常用命令、`kubectl-ffs` CLI、常见状态排障、本地开发测试与发布流程 |

## 许可证

Apache License 2.0，详见 [LICENSE](LICENSE)。
