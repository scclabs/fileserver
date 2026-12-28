# 运维、排障与开发

## 常用运维操作

```bash
# 查看全部文件服务（含 Mode 列）
kubectl get ffs -A

# 列出命名空间下所有 FileServer 与虚拟 PVC 实例（JSON 输出）
kubectl ffs -n my-project list --json

# 用 CLI 上传/下载单个文件或整个目录（自动识别显式 FileServer 或同名 PVC）
kubectl ffs -n my-project cp ./local-repo shared:/app --sha256
kubectl ffs -n my-project cp shared:/outputs ./local-outputs

# RWO PVC 传输完立即释放后端 Pod（避免等待 idleTimeout）
kubectl ffs -n my-project cp ./input rwo-vol:/in --release

# 轮换 Basic 密码：删除托管 Secret，控制器生成新密码，路由器即时生效（无需重启任何 Pod）
kubectl -n my-project delete secret fileserver-credentials-data

# 查看状态、事件与后端 Pod
kubectl -n my-project describe ffs data
kubectl -n my-project get pods -l app.kubernetes.io/component=backend

# 直接 HTTP 访问（URL 见 .status.url）
curl -u fileserver:<password> "$(kubectl -n my-project get ffs data -o jsonpath='{.status.url}')?format=json"
```

## `kubectl-ffs` CLI 工具

构建：`make build-cli`（生成 `bin/kubectl-ffs`，放入 `PATH` 后可用 `kubectl ffs` 调用）。

全局参数：`-n/--namespace`、`-A/--all-namespaces`、`--kubeconfig`、`--context`、`--operator-namespace`（默认 `fileserver-system`）、`--config-name`（默认 `fileserver-config`）、`--router-service`（默认 `fileserver-router`）、`--transport`（`auto|gateway|service|apiserver-proxy`）、`--endpoint`、`--token`、`--api-key`、`--use-kube-token`、`--json`。

目标 `<target>` 支持 `ffs/<name>`、`pvc/<claim>` 或裸名称 `<name>`（优先匹配显式 `FileServer`，否则匹配同名可服务 PVC）。

```bash
# 实例管理
kubectl ffs list -A [--json]
kubectl ffs -n my-project wake data --wait --timeout 90s
kubectl ffs -n my-project creds data --format curl    # table | env | curl | url | json
kubectl ffs -n my-project suspend data --clear-always-on
kubectl ffs -n my-project resume data
kubectl ffs -n my-project open data --browser
kubectl ffs -n my-project release data [--force]

# 文件浏览与检索
kubectl ffs -n my-project ls shared /src --limit 100 --json
kubectl ffs -n my-project stat shared /scripts/run.sh --checksum --json
kubectl ffs -n my-project search shared "*.parquet" /data --json
kubectl ffs -n my-project cat shared /logs/train.log --tail 16384

# 文件与目录传输管理
cat run.sh | kubectl ffs -n my-project put shared /scripts/run.sh --mkdirs --mode 0755
echo "step 2 done" | kubectl ffs -n my-project append shared /logs/run.log
kubectl ffs -n my-project chmod shared 0755 /scripts/run.sh
kubectl ffs -n my-project cp ./weights.bin shared:/models/weights.bin --resume --chunk-size 32Mi --sha256
kubectl ffs -n my-project cp ./local-dir shared:/repo
kubectl ffs -n my-project cp shared:/repo ./downloaded-dir
kubectl ffs -n my-project mkdir shared /datasets/v2
kubectl ffs -n my-project mv shared /tmp/a.csv /datasets/v2/a.csv --overwrite
kubectl ffs -n my-project rm shared /tmp/old -r
```

退出码约定（面向 Agent 自动化）：`0` 成功、`1` 通用错误、`2` 参数错误、`3` 鉴权失败（401/403）、`4` 不存在（404）、`5` 冲突/占用（409/412）、`6` 空间不足（507）、`7` 服务不可用/冷启动超时（503/504）。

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

## 本地开发

前置依赖：Go（版本见 [`go.mod`](../go.mod)）、`make`、Helm；构建镜像需 Docker（发布使用 ko）。

### 目录结构

```text
cmd/main.go                  Manager 入口（路由器 + 控制器）与 serve 子命令
cmd/kubectl-ffs/             kubectl-ffs CLI
api/v1alpha1/                FileServer 类型、标签/注解常量、CEL 校验、生成的 DeepCopy
internal/config/             算子配置解析、默认值与缓存；主机名/URL/对象命名
internal/route/              FileServer 与虚拟实例的路由编译、卷解析、共享存储池匹配
internal/router/             路由表、路由编译控制器、HTTP 路由器、Basic/External/Kubernetes 鉴权
internal/backend/            隔离后端 Pod、令牌 Secret、NetworkPolicy 与 serve 运行时
internal/fileserve/          基于 os.Root 的 HTTP + JSON 文件服务引擎（含流式归档与分片断点续传）
internal/ffsclient/          面向 CLI 与自动化客户端的 Go HTTP SDK
internal/controller/         FileServer 状态与凭据、后端 Pod 回收、缓存裁剪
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
go test ./internal/fileserve -run '^$' -fuzz FuzzHTTPRequest -fuzztime 30s
go test ./internal/fileserve -run '^$' -fuzz FuzzExtractArchive -fuzztime 30s
```

## 发布

推送 `vX.Y.Z` 标签触发 [`.github/workflows/release.yml`](../.github/workflows/release.yml)：用 ko 构建 `linux/amd64,linux/arm64` 镜像 `ghcr.io/scclabs/fileserver:X.Y.Z`，发布 Chart `oci://ghcr.io/scclabs/charts/fileserver:X.Y.Z`（`version` 与 `appVersion` 均为标签版本），并构建上传多平台 `kubectl-ffs` 二进制压缩包与 `checksums.txt` 到 GitHub Release。发布前同步更新 [`charts/fileserver/Chart.yaml`](../charts/fileserver/Chart.yaml) 中的版本。
