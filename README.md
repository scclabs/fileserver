# fileserver

面向 Kubernetes 命名空间的 HTTPS + JSON 文件服务算子，同时服务 **Web 控制台 UI** 与 **AI Agent（通过 `kubectl ffs`）**。所有 `FileServer`（`fileserver.scclabs.dev/v1alpha1`，简称 `ffs`）共用算子进程内的**共享路由器**：平台只需一个 Helm Chart 渲染的 `HTTPRoute` 指向路由器 Service，路由器按主机名或路径找到目标实例、完成鉴权，然后直接在进程内服务位于共享存储池上的卷，或按需拉起一个隔离后端 Pod 并反向代理；后端 Pod 空闲超过 `idleTimeout` 或显式 `release` 后被删除。空闲实例不持有任何 Deployment、Service 或 `HTTPRoute`。

## 核心能力

- **共享路由数据面**：每个算子副本都运行路由器（默认 `:8082`），256 分片的无锁路由表支持子域名（`Subdomain`）、单域名路径前缀（`Path`，支持集群内 Service 与 API Server Proxy 直连）与自定义 `spec.hostname`；所有实例经同一个 `<fullname>-router` Service 与同一条 `HTTPRoute` 暴露，算子不创建任何 Gateway API 对象。
- **纯 Go HTTP + JSON 文件引擎**：全部文件系统访问经内核级 `os.Root` 沙箱，支持原生二进制流式上传/下载（`Range`、`ETag`、`sendfile(2)`）、分页 JSON 目录与搜索、卷容量 `stat`、自动建父目录与可执行权限、流式 `tar`/`tar.gz`/`zip` 归档解压与多选打包、以及多副本友好的无状态分片断点续传。
- **两种执行模式**：`spec.executionMode` 取 `Auto` / `Shared` / `IsolatedPod`。PV 位于 `config.dataPlane.sharedPools` 配置的 CSI 存储池（支持 NFS、CephFS `stripPathPrefix` 等）且 `claimRef` 回指该 PVC 时，路由器在进程内直接服务（`Shared`，零冷启动）；否则首个请求拉起裸 Pod `fileserver-files-<name>`（`IsolatedPod`），带 RWO 占用预检（`409 VOLUME_IN_USE`）与显式释放（`POST /?op=release`）。
- **零对象的按 PVC 虚拟实例与按命名空间自动预置**：命名空间带 `fileserver.scclabs.dev/enabled=true` 时，每个可服务的 `ReadWriteMany` PVC（或带 `fileserver.scclabs.dev/allow-rwo: "true"` 注解的 RWO PVC）自动成为虚拟实例 `pvc-<claim>`，不创建任何 CR；也可按需启用 `config.autoProvision`，通过标准 `LabelSelector`（默认 `fileserver.scclabs.dev/auto-provision=true`，可按平台标签自定义）为匹配的命名空间惰性预置共享 `FileServer/default`（严格 Create-if-Not-Exists，不覆盖管理员修改）。
- **三种鉴权与精细 CORS**：`Basic`（`kubernetes.io/basic-auth` Secret，读写 + 可选只读账号，单 IP 限流）、`External`（平台 forward-auth，fail-closed 503）、`Kubernetes`（`TokenReview` + `SubjectAccessReview` 校验 PVC `get`/`update` 权限）；支持白名单 Origin 与 `Allow-Credentials` 跨域配置。
- **Agent 与运维 CLI（`kubectl-ffs`）**：提供 `ls`、`stat`、`search`、`cat`、`put`、`cp`（目录自动流式 `tar.gz`、大文件自动分片续传）、`mkdir`、`mv`、`rm`、`release` 及实例管理命令，支持 `--json` 与稳定退出码。

## CRD 概览

| 资源 | Group / Version | 简称 | 作用域 | 说明 |
|---|---|---|---|---|
| `FileServer` | `fileserver.scclabs.dev/v1alpha1` | `ffs` | Namespaced | 声明挂载的 PVC（`spec.mounts` 或自动发现）、执行模式、鉴权、文件操作能力与生命周期；上报 `phase`、`executionMode`、`url`、`skippedVolumes` 与 `Ready` 条件 |

## 快速开始

前置条件：集群已安装 Gateway API CRD（`gateway.networking.k8s.io/v1`）及一个为 `<domain>`（`Path` 模式）或 `*.<domain>`（`Subdomain` 模式）终结 TLS、允许 Release 命名空间挂载路由的 `Gateway`。

```bash
helm install fileserver oci://ghcr.io/scclabs/charts/fileserver \
  --namespace fileserver-system --create-namespace \
  --set config.gateway.domain=files.example.com \
  --set config.gateway.routingMode=Path \
  --set config.gateway.pathPrefix=/files \
  --set 'httpRoute.parentRefs[0].name=files' \
  --set 'httpRoute.parentRefs[0].namespace=gateway-system'
```

开启命名空间按 PVC 暴露，或创建显式实例并用 `kubectl-ffs` 操作文件：

```bash
kubectl label namespace my-project fileserver.scclabs.dev/enabled=true
kubectl ffs -n my-project list
kubectl ffs -n my-project cp ./local-dir shared:/workspace
kubectl ffs -n my-project ls shared /workspace --json
```

## 文档索引

| 文档 | 内容 |
|---|---|
| [docs/design.md](docs/design.md) | 统一 HTTP + JSON File API 契约、Agent CLI 与架构演进方案 |
| [docs/architecture.md](docs/architecture.md) | 组件与请求流程、执行模式、后端 Pod 生命周期、鉴权、文件服务引擎与网络隔离 |
| [docs/crd.md](docs/crd.md) | `FileServer` spec/status 字段、CEL 校验、标签注解约定、卷解析规则与虚拟实例 |
| [docs/deployment.md](docs/deployment.md) | Helm 安装、算子 `config` 参数、Chart 参数、命令行参数、RBAC、指标与缓存 |
| [docs/development.md](docs/development.md) | 运维命令、`kubectl-ffs` CLI、状态排障、本地开发测试与发布流程 |

## 许可证

Apache License 2.0，详见 [LICENSE](LICENSE)。
