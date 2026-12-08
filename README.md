# fileserver

面向 Kubernetes 命名空间的 HTTPS / WebDAV 文件服务算子。所有 `FileServer`（`fileserver.scclabs.dev/v1alpha1`，简称 `ffs`）共用算子进程内的**共享路由器**：平台只需一个 Helm Chart 渲染的 `HTTPRoute` 指向路由器 Service，路由器按主机名或路径找到目标实例、完成鉴权，然后直接在进程内服务位于共享存储池上的卷，或按需拉起一个隔离后端 Pod 并反向代理；后端 Pod 空闲超过 `idleTimeout` 后被删除。空闲实例不持有任何 Deployment、Service 或 `HTTPRoute`。

## 核心能力

- **共享路由数据面**：每个算子副本都运行路由器（默认 `:8082`），256 分片的无锁路由表支持子域名（`Subdomain`）、单域名路径前缀（`Path`）与自定义 `spec.hostname`；所有实例经同一个 `<fullname>-router` Service 与同一条 `HTTPRoute` 暴露，算子不创建任何 Gateway API 对象。
- **两种执行模式**：`spec.executionMode` 取 `Auto` / `Shared` / `IsolatedPod`。PV 位于 `config.dataPlane.sharedPools` 配置的 CSI 存储池且 `claimRef` 回指该 PVC 时，路由器通过 `os.Root` 在进程内直接服务（`Shared`）；否则首个请求或客户端心跳会拉起裸 Pod `fileserver-files-<name>`（`IsolatedPod`），使用 Pod 专属令牌访问，空闲、过期或不再需要时由控制器删除。
- **零对象的按 PVC 虚拟实例**：命名空间带 `fileserver.scclabs.dev/enabled=true` 时，每个可服务的 `ReadWriteMany` PVC 自动成为虚拟实例 `pvc-<claim>`，不创建任何 CR；同名的显式 `FileServer` 优先。
- **鉴权与隔离**：`Basic` 模式使用 `kubernetes.io/basic-auth` 凭据 Secret（读写 + 可选只读账号，常量时间比较，每个客户端 IP 每分钟失败 10 次后返回 429）；`External` 模式向平台 forward-auth 服务（`externalAuth.verifyURL`）校验每个请求，未配置时 fail-closed（503）。可选为每个后端 Pod 创建仅允许路由器访问的 `NetworkPolicy`。
- **卷过滤与可观测性**：`fileserver.scclabs.dev/exclude=true` 及 `config.volumeFilter.denyLabels` 命中的 PVC 永不服务（显式列出也不行）；上报 `phase`、`executionMode`、`url`、`skippedVolumes` 等状态，提供 Kubernetes Events、Prometheus 指标与 `kubectl-ffs` CLI（含 0.x 迁移命令）。

## CRD 概览

| 资源 | Group / Version | 简称 | 作用域 | 说明 |
|---|---|---|---|---|
| `FileServer` | `fileserver.scclabs.dev/v1alpha1` | `ffs` | Namespaced | 声明挂载的 PVC（`spec.mounts` 或自动发现）、执行模式、鉴权、文件操作能力与生命周期；上报 `phase`、`executionMode`、`url`、`skippedVolumes` 与 `Ready` 条件 |

## 快速开始

前置条件：集群已安装 Gateway API CRD（`gateway.networking.k8s.io/v1`）及一个为 `*.<domain>`（`Path` 模式为 `<domain>`）终结 TLS、允许 Release 命名空间挂载路由的 `Gateway`。

```bash
helm install fileserver oci://ghcr.io/scclabs/charts/fileserver \
  --version 1.0.0 \
  --namespace fileserver-system --create-namespace \
  --set config.gateway.domain=files.example.com \
  --set 'httpRoute.parentRefs[0].name=files' \
  --set 'httpRoute.parentRefs[0].namespace=gateway-system'
```

创建实例并获取访问方式：

```bash
kubectl -n my-project apply -f - <<'EOF'
apiVersion: fileserver.scclabs.dev/v1alpha1
kind: FileServer
metadata:
  name: data
spec:
  mounts:
    - claimName: shared
EOF
kubectl get ffs -A
kubectl ffs -n my-project creds data --format curl
```

从 0.x 升级见 [docs/development.md](docs/development.md#从-0x-升级到-10)。

## 文档索引

| 文档 | 内容 |
|---|---|
| [docs/architecture.md](docs/architecture.md) | 组件与请求流程、执行模式、后端 Pod 生命周期、鉴权、文件服务引擎与网络隔离 |
| [docs/crd.md](docs/crd.md) | `FileServer` spec/status 字段、CEL 校验、标签注解约定、卷解析规则与虚拟实例 |
| [docs/deployment.md](docs/deployment.md) | Helm 安装、算子 `config` 参数、Chart 参数、命令行参数、RBAC、指标与缓存 |
| [docs/development.md](docs/development.md) | 运维命令、`kubectl-ffs` CLI、状态排障、0.x 升级、本地开发测试与发布流程 |

## 许可证

Apache License 2.0，详见 [LICENSE](LICENSE)。
