# 运维、排障与开发

## 常用运维操作

```bash
# 查看全部文件服务
kubectl get ffs -A

# 唤醒（写心跳）
kubectl -n my-project annotate ffs default --overwrite \
  fileserver.scclabs.dev/last-active="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

# 读取 Basic 凭据
kubectl -n my-project get secret fileserver-credentials -o jsonpath='{.data.password}' | base64 -d

# 轮换密码：删除 Secret 后算子生成新密码，并自动更新 Pod 模板哈希触发滚动重建
kubectl -n my-project delete secret fileserver-credentials

# 查看事件
kubectl -n my-project describe ffs default

# 访问
curl -u fileserver:<password> https://files-my-project.files.example.com/
```

## `kubectl-ffs` CLI 工具

构建方式：`make build-cli`（生成 `bin/kubectl-ffs`）：

```bash
# 列出全集群或指定命名空间 FileServer
kubectl-ffs list -A
kubectl-ffs list -n my-project

# 唤醒并等待 Ready
kubectl-ffs -n my-project wake default --wait --timeout 60s

# 读取凭据（支持 table | env | curl | rclone | url）
kubectl-ffs -n my-project creds default --format curl
kubectl-ffs -n my-project creds default --format rclone

# 暂停与恢复
kubectl-ffs -n my-project suspend default
kubectl-ffs -n my-project resume default

# 一键唤醒并打印访问命令（加 --browser 打开浏览器）
kubectl-ffs -n my-project open default
```

## 常见状态与处理

| 现象 | `Ready` / `RouteAccepted` 条件 reason / message | 处理 |
|---|---|---|
| `Failed`，URL 为空 | `Failed` / `the operator config sets no gateway ...` | 设置 `config.gateway.name` 与 `config.gateway.domain` |
| `Failed` | `InvalidSubPath` | 修正 `volumeMounts[].subPath`（会在 apply 阶段被 CEL 拦截）或 PVC `subpath` 注解 |
| `Failed` | `InvalidMountName` | 修正 `volumeMounts[].name` 或 `volumes[]` 名称（仅允许小写字母、数字、`-`、`.` 且无 `..`） |
| `Failed` | `InvalidMountAtRoot` | `mountAtRoot: true` 仅允许 1 个挂载卷 |
| `Failed` | `InvalidCredentialsSecret` | 检查 `spec.credentialsSecretRef` 引用的 Secret 是否存在且含安全字符密码 |
| `Failed` | `InvalidCapabilities` / `InvalidSecurityContext` / `InvalidSpec` | 检查 `capabilities.hidden`、PVC UID/GID 注解或是否同时设置了 `suspend` 与 `alwaysOn` |
| `Failed` | `InvalidVolumeSelector` | 修正 `spec.volumeSelector` |
| `Failed` | `InvalidAuthMode` | 将 `spec.authMode` 设为 `Basic` 或 `External`（`External` 不可配 `credentialsSecretRef`） |
| `Failed` | `ExternalAuthUnconfigured` | 配置 `config.externalAuth.verifyURL`，或改用 `Basic` |
| 写了心跳仍为 `Idle` | `Idle` / `no ReadWriteMany volumes to serve` 或 `Suspended` | 检查 `spec.suspend`、PVC 访问模式、回收站标签、`expose-fileserver`、`volumeSelector`；另查看 `status.skippedVolumes` |
| 一直 `Starting` | `Starting` / `waiting for PVC ...` 或 `pod unschedulable` / `container ... waiting` | 直接查看 `Ready` message，或 `kubectl -n <ns> describe deploy fileserver-files-<name>` |
| 有 URL 但访问不通 | `RouteAccepted=False` 或 `Unknown` | 检查 `RouteAccepted` 条件与 `HTTPRoute` `status.parents`，确认 Gateway 允许该命名空间挂载且证书覆盖域名 |
| 算子报 `get config ...` 错误 | — | ConfigMap 不存在或 `config.yaml` 无法解析 |

算子日志：`kubectl -n fileserver-system logs deploy/fileserver`。读取 dufs 访问日志失败只记录 V(1) 日志并递增 `fileserver_activity_probe_errors_total`，不影响伸缩。

## 本地开发

前置依赖：Go（版本见 [`go.mod`](../go.mod)）、`make`、Helm；构建镜像需 Docker（或 ko）。

### 目录结构

```text
cmd/main.go                  Manager 入口与命令行参数
cmd/kubectl-ffs/             kubectl-ffs CLI 工具
api/v1alpha1/                FileServer 类型、标签/注解常量、CEL 校验、生成的 DeepCopy
internal/config/             算子配置（ConfigMap 解析、默认值、缓存）与共享路由命名工具
internal/metrics/            Prometheus 指标与实例状态追踪
internal/activator/          Scale-from-Zero HTTP/WebDAV 反向代理与在途请求追踪
internal/controller/         FileServerReconciler（模块拆分为 auth/workloads/networkpolicy/referencegrant/status/activity）、VolumeReconciler
config/crd/bases/            生成的 CRD
config/crd/gateway-api/      envtest 使用的 HTTPRoute 与 ReferenceGrant CRD（升级 gateway-api 依赖时同步）
config/rbac/role.yaml        生成的 RBAC
charts/fileserver/           Helm Chart（含 values.schema.json）
```

### 常用命令

| 命令 | 作用 |
|---|---|
| `make manifests generate` | 由标记生成 CRD、RBAC 与 DeepCopy |
| `make fmt vet` | 格式化与静态检查 |
| `make lint` | golangci-lint |
| `make test` | 生成 + envtest 集成测试（首次运行需联网下载控制面二进制到 `bin/`） |
| `make build` | 构建 `bin/manager` |
| `make build-cli` | 构建 `bin/kubectl-ffs` |
| `make run` | 用当前 kubeconfig 本地运行，读取 `$(CONFIG_NAMESPACE)/$(CONFIG_NAME)`（默认 `fileserver-system/fileserver-config`） |
| `make docker-build docker-push IMG=...` | 构建并推送镜像 |
| `make helm-lint helm-template` | 校验并渲染 Chart |

修改 `api/v1alpha1/*_types.go` 或 RBAC 标记后需运行 `make manifests generate`，并把 [`config/crd/bases/`](../config/crd/bases/) 的 CRD 同步到 [`charts/fileserver/templates/crd.yaml`](../charts/fileserver/templates/crd.yaml)、把 [`config/rbac/role.yaml`](../config/rbac/role.yaml) 的规则同步到 [`charts/fileserver/templates/clusterrole.yaml`](../charts/fileserver/templates/clusterrole.yaml)。CI 会校验生成物与提交一致。

## 发布

推送 `vX.Y.Z` 标签触发 [`.github/workflows/release.yml`](../.github/workflows/release.yml)：用 ko 构建 `linux/amd64,linux/arm64` 镜像 `ghcr.io/scclabs/fileserver:X.Y.Z`，并发布 Chart `oci://ghcr.io/scclabs/charts/fileserver:X.Y.Z`（`version` 与 `appVersion` 均为标签版本）。发布前同步更新 [`charts/fileserver/Chart.yaml`](../charts/fileserver/Chart.yaml) 中的版本。
