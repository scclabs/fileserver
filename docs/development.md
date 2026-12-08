# 运维、排障与开发

## 常用运维操作

```bash
# 查看全部文件服务（含 Mode 列）
kubectl get ffs -A

# 唤醒 IsolatedPod 实例（写心跳；直接发请求同样会唤醒）
kubectl -n my-project annotate ffs data --overwrite \
  fileserver.scclabs.dev/last-active="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

# 唤醒虚拟实例 pvc-<claim>：心跳写在 PVC 上
kubectl -n my-project annotate pvc shared --overwrite \
  fileserver.scclabs.dev/last-active="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

# 读取 Basic 凭据
kubectl -n my-project get secret fileserver-credentials-data -o jsonpath='{.data.password}' | base64 -d

# 轮换密码：删除托管 Secret，控制器生成新密码，路由器即时生效（无需重启任何 Pod）
kubectl -n my-project delete secret fileserver-credentials-data

# 查看状态、事件与后端 Pod
kubectl -n my-project describe ffs data
kubectl -n my-project get pods -l app.kubernetes.io/component=backend

# 访问（URL 见 .status.url）
curl -u fileserver:<password> "$(kubectl -n my-project get ffs data -o jsonpath='{.status.url}')"
```

## `kubectl-ffs` CLI 工具

构建：`make build-cli`（生成 `bin/kubectl-ffs`，放入 `PATH` 后可用 `kubectl ffs` 调用）。全局参数：`-n/--namespace`、`-A/--all-namespaces`、`--kubeconfig`、`--context`、`--operator-namespace`（默认 `fileserver-system`）与 `--config-name`（默认 `fileserver-config`），后两者用于读取算子配置以计算虚拟实例的 URL。

```bash
# 列出 FileServer 与虚拟实例（MODE 为 Shared / IsolatedPod / virtual）
kubectl ffs list -A
kubectl ffs -n my-project list

# 唤醒并等待就绪（虚拟实例写 PVC 心跳并按需创建凭据 Secret）
kubectl ffs -n my-project wake data --wait --timeout 90s
kubectl ffs -n my-project wake pvc-shared --wait

# 读取凭据（table | env | curl | rclone | url）
kubectl ffs -n my-project creds data --format curl
kubectl ffs -n my-project creds pvc-shared --format rclone

# 暂停与恢复（仅显式 FileServer；alwaysOn 实例需加 --clear-always-on）
kubectl ffs -n my-project suspend data --clear-always-on
kubectl ffs -n my-project resume data

# 唤醒并打印访问命令（加 --browser 打开浏览器）
kubectl ffs -n my-project open data --browser

# 清理 0.x 遗留对象
kubectl ffs migrate -A --dry-run
kubectl ffs migrate -A
```

## 常见状态与处理

| 现象 | `Ready` 条件 reason | 处理 |
|---|---|---|
| `Failed`，URL 为空 | `GatewayUnconfigured` | 设置 `config.gateway.domain` |
| `Failed` | `ExternalAuthUnconfigured` | 配置 `config.externalAuth.verifyURL`，或改用 `Basic`；此前路由器对该实例一律返回 503 |
| `Failed` | `InvalidCredentialsSecret` | `credentialsSecretRef` 引用的 Secret 必须存在、类型为 `kubernetes.io/basic-auth`、带 `fileserver.scclabs.dev/allow-credentials=true` 且用户名/密码合法；或同名托管 Secret 被其他对象控制 |
| `Failed` | `InvalidMount` | 修正 `mounts[].name`/`subPath` 或 PVC `subpath` 注解 |
| `Failed` | `InvalidVolumeSelector` | 修正 `spec.volumeSelector` |
| `Failed` | `InvalidCapabilities` / `InvalidPodSpec` | 检查 `capabilities`（如未经平台允许开启 `allowSymlink`）或 `pod`（如 `system-*` 优先级、平台不允许的 root 身份） |
| `Failed` | `CustomHostnameNotAllowed` / `HostnameConflict` | 开启 `config.gateway.allowCustomHostname`；`spec.hostname` 不能位于 `gateway.domain` 之下；或更换已被更早实例占用的主机名 |
| `Failed` | `NotOnSharedPool` | `executionMode: Shared` 的卷不在任何 `config.dataPlane.sharedPools` 上（或 PV `claimRef` 未回指该 PVC）；改用 `Auto` 或补充存储池配置 |
| `Failed` | `BackendImageUnconfigured` | 设置 `config.fileServer.image` 或确保算子带 `OPERATOR_IMAGE` 环境变量 |
| `Idle` | `NoVolumes` / `Suspended` | 检查 `spec.suspend`、PVC 访问模式、`exclude`/`auto-expose` 及 `volumeFilter` 标签、`volumeSelector`，并查看 `status.skippedVolumes` |
| 一直 `Starting` | `Starting`（message 为 `unschedulable: ...` 或容器等待原因） | `kubectl -n <ns> describe pod fileserver-files-<name>` |
| 请求返回 503/504 + `Retry-After` | — | 后端 Pod 尚未在 `--wake-timeout` 内就绪，查看 `fileserver_wakeups_total{result}` 与 Pod 事件 |
| 请求返回 429 | — | 同一 IP 一分钟内 Basic 认证失败 10 次，等待一分钟 |
| 请求返回 404 `file server not found` | — | 主机名/路径与任何路由都不匹配：核对 `status.url`、`httpRoute.extraHostnames` 与 Gateway 证书 |
| 算子报 `get config ...` / `parse config` 错误 | — | ConfigMap 不存在或 `config.yaml` 含未知键/非法值 |

算子日志：`kubectl -n fileserver-system logs deploy/fileserver`。

## 从 0.x 升级到 1.0

1.0 不再为每个实例创建 Deployment / Service / `HTTPRoute` / `ReferenceGrant` / 网关鉴权策略，也移除了 Activator 与名为 `default` 的特殊实例。

1. **显式实例无需改写**：0.x 的 `spec.volumes` 与 `spec.volumeMounts` 作为弃用别名保留，与 `spec.mounts` 合并为显式挂载（不会退化为自动发现）。建议后续逐步改写为 `spec.mounts`。
2. **升级 Chart**：使用新的 values（`config.gateway.name/namespace/sectionName/labels/annotations`、`config.activator`、`config.externalAuth.provider/audience/scope`、`config.networkPolicy.gatewayNamespaceSelector/allowActivator/allowSameNamespace` 均已移除，配置按严格模式解析），用 `httpRoute.parentRefs` 指定 Gateway：

   ```bash
   helm upgrade fileserver oci://ghcr.io/scclabs/charts/fileserver --version 1.0.0 \
     -n fileserver-system --reset-values -f values-1.0.yaml
   ```

3. **清理遗留对象**：先预览再执行，删除 0.x 带 `app.kubernetes.io/managed-by=fileserver,app.kubernetes.io/component=fileserver` 的 Deployment、Service、`NetworkPolicy`、`HTTPRoute`、`AgentgatewayPolicy`、`SecurityPolicy`，带 `managed-by=fileserver` 的 `ReferenceGrant`，以及属主为 PVC 的 `FileServer/pvc-*`（由虚拟实例接替）：

   ```bash
   kubectl ffs migrate -A --dry-run
   kubectl ffs migrate -A
   ```

4. **核对变化**：
   - 0.x 生成的 `fileserver-credentials-<name>` Secret 会被自动接管（补打 `fileserver.scclabs.dev/allow-credentials=true` 标签），密码不变；名为 `default` 的实例沿用 0.x 的 Secret 名 `fileserver-credentials`，密码同样不变。自建的 `credentialsSecretRef` Secret 需手动打上该标签并确认类型为 `kubernetes.io/basic-auth`。
   - 访问地址改为 `<hostPrefix><name>-<namespace>-<hash>.<domain>` 或 `<domain><pathPrefix>/<namespace>/<name>/`，以 `status.url` / `kubectl ffs list` 为准。
   - 回收站与自动发现排除标签改由 `config.volumeFilter` 配置（Chart 默认保留 `voltrash.scclabs.dev/trash=true` 与 `kubeport.scclabs.dev/expose-fileserver=false`）；PVC 的 UID/GID 注解不再生效，改用 `spec.pod.securityContext`。
   - `External` 模式改由路由器调用 `config.externalAuth.verifyURL`，网关上不再需要鉴权策略。

## 本地开发

前置依赖：Go（版本见 [`go.mod`](../go.mod)）、`make`、Helm；构建镜像需 Docker（发布使用 ko）。

### 目录结构

```text
cmd/main.go                  Manager 入口（路由器 + 控制器）与 serve 子命令
cmd/kubectl-ffs/             kubectl-ffs CLI（含 migrate）
api/v1alpha1/                FileServer 类型、标签/注解常量、CEL 校验、生成的 DeepCopy
internal/config/             算子配置解析、默认值与缓存；主机名/URL/对象命名
internal/route/              FileServer 与虚拟实例的路由编译、卷解析、共享存储池匹配
internal/router/             路由表、路由编译控制器、HTTP 路由器、Basic/External 鉴权
internal/backend/            隔离后端 Pod、令牌 Secret、NetworkPolicy 与 serve 运行时
internal/fileserve/          基于 os.Root 的 HTTP + WebDAV 文件服务引擎
internal/controller/         FileServer 状态与凭据、后端 Pod 回收、虚拟实例唤醒、缓存裁剪
internal/metrics/            Prometheus 指标
config/crd/bases/            生成的 CRD
config/rbac/role.yaml        生成的 RBAC
charts/fileserver/           Helm Chart（含 values.schema.json）
```

### 常用命令

| 命令 | 作用 |
|---|---|
| `make manifests generate` | 由标记生成 CRD、RBAC 与 DeepCopy |
| `make sync-chart` | 把生成的 CRD 与 ClusterRole 复制到 Chart 的 `crd.yaml` / `clusterrole.yaml` |
| `make verify-generated` | 重新生成并同步后校验无差异（CI 执行） |
| `make fmt vet` | 格式化与静态检查 |
| `make lint` | golangci-lint |
| `make test` | 生成 + 单元测试 + envtest 集成测试（首次运行需联网下载控制面二进制到 `bin/`） |
| `make build` / `make build-cli` | 构建 `bin/manager` / `bin/kubectl-ffs` |
| `make run` | 用当前 kubeconfig 本地运行，读取 `$(CONFIG_NAMESPACE)/$(CONFIG_NAME)`（默认 `fileserver-system/fileserver-config`），路由器监听 `:8082` |
| `make docker-build docker-push IMG=...` | 构建并推送镜像 |
| `make helm-lint helm-template` | 校验并渲染 Chart |

修改 `api/v1alpha1/*_types.go` 或 RBAC 标记后运行 `make manifests generate sync-chart`；生成物与 Chart 副本不可手改。

### 测试

```bash
# 全部测试（单元 + envtest）
make test

# 单个包
go test ./internal/router/...

# 模糊测试（每次一个目标）
go test ./internal/route -run '^$' -fuzz FuzzCleanSubPath -fuzztime 30s
go test ./internal/router -run '^$' -fuzz FuzzRouteResolution -fuzztime 30s
go test ./internal/router -run '^$' -fuzz FuzzCredentialsExtract -fuzztime 30s
go test ./internal/config -run '^$' -fuzz FuzzConfigParse -fuzztime 30s
go test ./internal/fileserve -run '^$' -fuzz FuzzCleanRequestPath -fuzztime 30s
go test ./internal/fileserve -run '^$' -fuzz FuzzWebDAVRequest -fuzztime 30s
```

## 发布

推送 `vX.Y.Z` 标签触发 [`.github/workflows/release.yml`](../.github/workflows/release.yml)：用 ko 构建 `linux/amd64,linux/arm64` 镜像 `ghcr.io/scclabs/fileserver:X.Y.Z`，并发布 Chart `oci://ghcr.io/scclabs/charts/fileserver:X.Y.Z`（`version` 与 `appVersion` 均为标签版本）。发布前同步更新 [`charts/fileserver/Chart.yaml`](../charts/fileserver/Chart.yaml) 中的版本。
