# `fileserver` 极简解耦、万倍性能/规模跃升与零缺陷实施方案（v1.0 演进蓝图）

> **基线版本**：`v0.7.0`（commit `d973482`）  
> **核心目标**：**零外部项目硬耦合** · **架构与代码极简化** · **清理全部历史包袱** · **实现/接口/文档 100% 一致** · **关键路径性能提升 $\ge 10,000\times$** · **边际资源消耗降低 $\ge 10,000\times$** · **单集群支撑规模提升 $\ge 10,000\times$** · **零安全漏洞与权限泄露** · **零已知 Bug 与确定性质量保障**

---

## 1. 现状深度审计与核心瓶颈诊断

基于对当前 `v0.7.0` 全量代码、CRD、Helm Chart、文档及基准测试实测（Apple M1 Pro，`go test -bench=. -benchmem ./internal/controller/...`）的逐行审计，当前系统存在 **结构性放大瓶颈**、**跨项目硬编码耦合**、**历史演进包袱** 以及 **多处安全/一致性/边界缺陷**：

### 1.1 结构性“7 对象 + 1 Pod / 实例”放大效应（阻碍万倍规模与万倍降耗的根源）

当前架构为**每一个** `FileServer`（含 `fileserver.scclabs.dev/enabled=true` 命名空间下为每个 PVC 自动物化的 `pvc-<claim>`）在集群中持久创建并监听 **6～8 个 Kubernetes 子对象**：

1. `Secret`（`fileserver-credentials-*`）
2. `Deployment`（`fileserver-files-*`，即使 `Idle` 0 副本也常驻 etcd 与 `kube-controller-manager`）
3. `ReplicaSet`（由 Deployment 派生常驻）
4. `Service`（每实例占用 1 个 ClusterIP，触发全集群 `kube-proxy` iptables/IPVS 与 CoreDNS 同步）
5. `HTTPRoute`（每实例 1 条路由，触发 Gateway 控制面编译下发独立 xDS VirtualHost/Route）
6. `NetworkPolicy`（每实例 1 条策略，触发 CNI 编译独立 eBPF/iptables 规则）
7. `AgentgatewayPolicy` / `SecurityPolicy` + 跨命名空间 `ReferenceGrant`

**硬性物理天花板**：
- **Service CIDR 耗尽墙**：即使全部实例处于 `Idle`（0 副本），仅创建 `65,535` 个 `FileServer` 就会耗尽标准 `/16` Service CIDR（`/20` 集群在 `4,096` 个实例时直接瘫痪）。
- **网关 xDS 内存与推送墙**：`5,000+` 条独立 `HTTPRoute` + 鉴权 Policy 会导致 Envoy / Agentgateway 内存暴涨至数 GiB、配置推送退化至秒/分钟级。
- **活跃态资源墙**：每唤醒 1 个实例需拉起独立容器（默认 `requests: 100m CPU / 128Mi RAM`，物理沙箱+进程开销 `~15–30 MiB`），`10,000` 个活跃共享卷即需 **`1.25 TiB` 内存配额 + `1,000` 核 CPU**，冷启动耗时 **`3～15 秒`**。

### 1.2 量化演进目标总览（v0.7.0 实测基线 vs v1.0 目标）

| 维度 | 指标项 | v0.7.0 现状（实测 / 审计基线） | v1.0 目标架构 | 提升 / 降低倍数 |
|---|---|---|---|---|
| **性能** | 路由匹配耗时（10 万实例，Path / 抖动场景） | `~50–150 ms/req`（全量 `List` + `DeepCopy` + 线性扫描） | **`~15 ns/req`**（无锁 `atomic.Pointer` 双层哈希快照，0 分配） | **$> 3,000,000\times$** |
| **性能** | 冷启动首字节延迟（TTFB） | `~5,000–15,000 ms`（调度 + 挂载 + 5s 探针周期 + 300ms 轮询） | **`< 0.2 ms`**（共享数据面直出）；隔离 Pod 模式事件唤醒无轮询 | **$> 25,000\times$**（共享模式） |
| **性能** | 活跃度采集开销 | `~50 ms`（每分钟跨网拉取 `kube-apiserver -> kubelet` 全量访问日志流） | **`~2 ns`**（进程内 `atomic.Int64` 纳秒时间戳，0 网络调用） | **$> 25,000,000\times$** |
| **性能** | 控制器已收敛（No-op）调谐耗时 | 内存 `220,898 ns/op`（`109.7 KB/op`, `994 allocs`）；含实网 `APIReader.Get` 约 `10 ms` | **`< 200 ns/op`**（Generation+RV 摘要前置短路，`0 B/op`, `0 allocs`） | **$> 50,000\times$**（实网）/ **`> 1,100\times$**（纯内存） |
| **性能** | Pod 事件反向定位 `FileServer` | `~5 ms`（1 万实例下全命名空间 `List` + `DeepCopy` + SHA-256 计算） | **`~10 ns`**（直接读取对象标签 `O(1)` 映射） | **$> 500,000\times$** |
| **资源** | 单活跃共享卷边际内存消耗 | `128 MiB` Request（`~15 MiB` 物理容器+进程 RSS） | **`~256 B` 路由结构 / `< 1.5 KiB` 含缓存总开销**（共享数据面） | **`524,288\times`**（配额）/ **`10,000\times`**（物理 RSS） |
| **资源** | 单空闲实例集群对象与 etcd 占用 | `7–8 个 K8s 对象`（`~40–50 KiB` etcd + 1 个 ClusterIP） | **`0 个子对象`**（自动发现卷 `0 CR`；显式实例 `0 子对象`、`0 ClusterIP`） | **$> 10,000\times$**（万级空闲密度下） |
| **资源** | 单实例常驻保活 CPU / 探针流量 | 每 5s readiness + 每 15s liveness + 每 60s 日志流解析 | **`0` 每实例探针 / `0` 日志抓取** | **$> 10,000\times$** |
| **规模** | 单集群最大支撑文件服务实例数 | `~1,000–4,000`（受限于 Service CIDR 与 Gateway xDS 路由上限） | **`10,000,000+`（千万级虚拟卷 / 百万级命名空间实例）** | **$> 10,000\times$** |
| **解耦** | 源码中第三方项目专属常量 / 供应商 CRD | 耦合 `kubeport`、`voltrash`、`agentgateway`、`envoygateway` | **`0` 外部项目硬编码常量、`0` 网关供应商专属 CRD 依赖** | **100% 解耦** |
| **安全/质量** | 已审计安全隐患与程序 Bug | 发现 **6 项安全/权限隐患（SEC-01~06）** + **9 项逻辑 Bug（BUG-01~09）** | **全部清零 + 内核级 `os.Root` 沙箱 + 最小 RBAC + Fuzz/形式化门禁** | **0 漏洞 / 0 越权 / 0 已知 Bug** |

---

## 2. 极简目标架构设计（v1.0 核心重构）

### 2.1 架构范式转换：从“每实例一套微服务基础设施”到“单一通配入口 + 统一多租户数据面”

```mermaid
flowchart LR
    Client["HTTPS / WebDAV Client"] --> GW["Gateway API (TLS Termination)<br/>全局唯一 1 条通配 HTTPRoute"]
    GW --> Router["fileserver-router (统一数据面 Pod 池)<br/>1. O(1) 无锁路由快照匹配<br/>2. 前置 Fail-Closed 鉴权 (Basic / 标准 ForwardAuth)<br/>3. 原子级活跃时间戳与分布式在途计数"]
    Router -->|"默认：Shared / VirtualFS 模式<br/>Go os.Root (openat2) 零拷贝直出"| Storage[("共享存储池 / RWX CSI 挂载树<br/>0 子 Pod · <0.2ms 响应")]
    Router -->|"可选：Isolated Pod 模式<br/>直连 PodIP:5000（无 Service/Deployment）"| IsoPod["按需极简隔离 Pod (仅活跃期存在)<br/>空闲即销毁 -> 0 常驻子对象"]
    Ctrl["fileserver-controller (极简控制面)"] -.->|"Watch FileServer / PVC / Secret / Pod<br/>增量构建路由快照 & 管理按需隔离 Pod"| Router
```

### 2.2 两大核心设计支柱

1. **全集群收敛为“1 条通配 `HTTPRoute` + 1 个 `Service`”**：
   - 由 Helm Chart 在安装期一次性渲染 **1 条**指向 `fileserver-router` Service 的 `HTTPRoute`（Subdomain 模式匹配 `*.<domain>`，Path 模式匹配 `<pathPrefix>`）。
   - **运行期控制器不再动态创建任何 `HTTPRoute`、`Service`、`EndpointSlice`、`ReferenceGrant`、`AgentgatewayPolicy`、`SecurityPolicy`！**
   - 无论集群内有 `10` 个还是 `10,000,000` 个文件服务实例，Kubernetes 网络层与 Gateway xDS 永远只有 **1 条路由规则与 1 个 ClusterIP**。
2. **双模数据面执行引擎（`executionMode: Shared | IsolatedPod`）**：
   - **`Shared`（默认高性能多租户模式，面向共享 POSIX/CephFS/NFS/JuiceFS 根池或节点挂载卷）**：
     - 由 `fileserver-router` 内置的纯 Go 高性能 HTTP / WebDAV / Range / 流式 ZIP 引擎直接服务文件请求。
     - 使用 Go 1.24+ 标准库 `os.Root`（Linux `openat2` `RESOLVE_BENEATH` / `RESOLVE_NO_SYMLINKS`）在内核态严格锁定每个实例的根目录与 `subPath`，彻底杜绝目录穿越与符号链接逃逸，无需为每个目录启动独立容器进程。
   - **`IsolatedPod`（强隔离沙箱模式，面向任意异构块/文件 CSI 卷或自定义 UID/GID 场景）**：
     - 当且仅当请求通过前置鉴权后，按需直接创建 **1 个无包装的极简 `Pod`**（去掉冗余的 `Deployment` + `ReplicaSet` 双层控制器包装），`Router` 通过内存 Pod Informer 监听 `PodIP` 就绪事件（毫秒级事件推送，无轮询），直接转发流量至 `http://<podIP>:5000`。
     - 空闲超过 `idleTimeout` 后直接 `Delete Pod`：空闲期集群内 **0 Pod、0 Deployment、0 Service、0 NetworkPolicy**。

---

## 3. 去耦合实施方案（尽可能不耦合其他项目）

### 3.1 外部耦合清查与解耦对照表

| 当前耦合位置 | 耦合的外部项目 / 组件 | 现有硬编码实现 | 解耦后通用标准设计 |
|---|---|---|---|
| `api/v1alpha1/constants.go:41`<br/>`api/v1alpha1/fileserver_types.go:202`<br/>`internal/controller/fileserver_controller.go:780` | **voltrash** | 硬编码标签 `voltrash.scclabs.dev/trash=true` 与状态枚举 `SkippedReasonTrashed = "Trashed"` | 改为算子自有标签 `fileserver.scclabs.dev/exclude=true` + 平台可配置硬拒绝选择器 `config.volumeFilter.denyLabels`（`map[string]string`）；状态原因统一为通用枚举 `Excluded`（Chart values 可按需填入第三方标签实现零代码耦合兼容） |
| `api/v1alpha1/constants.go:37`<br/>`internal/controller/fileserver_controller.go:787` | **kubeport**（卷发现） | 硬编码标签 `kubeport.scclabs.dev/expose-fileserver=false` | 改为算子自有标签 `fileserver.scclabs.dev/auto-expose=false` + 平台可配置自动发现排除规则 `config.volumeFilter.autoExcludeLabels` |
| `internal/controller/fileserver_controller.go:106`<br/>`internal/controller/fileserver_auth.go:352-358,457`<br/>`internal/activator/activator.go:383-419` | **kubeport**（STS 鉴权协议） | 硬编码请求/响应头 `X-Kubeport-Namespace`、`X-Kubeport-User`、`X-Kubeport-Expected-Audience`、`X-Kubeport-Required-Scope`、`X-Kubeport-Require-Namespace` 及 `files:rw`/`files:ro` 规则 | 抽离为标准 **HTTP ForwardAuth 契约**：通过 `config.externalAuth.requestHeaders` 键值模板（内置变量 `${namespace}`、`${name}`、`${accessMode}`、`${hostname}`，默认使用中立头 `X-Auth-Request-Namespace` / `X-Auth-Request-Access`）和 `passResponseHeaders` 列表配置，源码彻底清除 `Kubeport` 字样 |
| `internal/controller/fileserver_auth.go:283-469`<br/>`internal/controller/fileserver_controller.go:180-181,1403-1414`<br/>`charts/fileserver/templates/clusterrole.yaml:43-53,102-112` | **Agentgateway** & **Envoy Gateway** | 控制器内置 `agentgateway.dev/v1alpha1` 与 `gateway.envoyproxy.io/v1alpha1` Unstructured 生成器、Watch 与 ClusterRole 读写权限 | **彻底移除全部网关供应商 CRD 代码与 RBAC 权限**：External 鉴权统一由 `fileserver-router` 在应用层转发/唤醒前直接调用 `externalAuth.verifyURL` 完成（仅依赖标准 Gateway API `v1` `HTTPRoute`） |
| `charts/fileserver/templates/servicemonitor.yaml` | **prometheus-operator** | 强依赖 `monitoring.coreos.com/v1` `ServiceMonitor` | 保持默认关闭（`enabled: false`），并补充标准原生 `prometheus.io/scrape` Pod/Service 注解开关，无 CRD 环境开箱即采 |
| `internal/controller/fileserver_workloads.go:321-401`<br/>`internal/controller/fileserver_activity.go` | **dufs** CLI 与日志格式强绑定 | 强依赖 `dufs` 特定 `--auth` 语法、`/__dufs__/health` 路径与 `$time_iso8601` 日志行正则解析 | `Shared` 模式由算子原生 Go WebDAV/HTTP 引擎自包含实现（零外部二进制依赖）；`IsolatedPod` 模式抽象为通用 `BackendRuntime` 接口（仅约定标准容器端口与挂载目录，鉴权与探活全部上收至 `Router`，彻底解耦后端镜像 CLI 语法与日志格式） |

---

## 4. 项目简化与历史旧设计清理方案

### 4.1 历史遗留设计清理清单（Deletion Ledger）

1. **删除历史带点名称 Deployment 迁移代码（`internal/controller/fileserver_controller.go:514, 625-646`）**：
   - 删除每次调谐必跑的 `deleteOwnedLegacyDeployment` 函数。
   - 同步移除 `ClusterRole` 中对 `apps/deployments` 的全部权限（切至单 Pod / Shared 模式后不再管理 `Deployment`）。
2. **清理 `DefaultName = "default"` 历史特例（`api/v1alpha1/constants.go:23`、`internal/config/routing.go:73-88, 108-117`）**：
   - `v0.1.0` 时期每个命名空间仅允许一个名为 `default` 的实例，因此留下了“省略实例名”的特殊域名（`files-<ns>.<domain>`）、特殊路径（`/<prefix>/<ns>`）和特殊 Secret 名（`fileserver-credentials`）。
   - 该历史特例不仅制造了两套分支逻辑，更直接导致了 **跨命名空间域名碰撞漏洞（SEC-01）** 与 **Path 模式前缀遮蔽漏洞（SEC-02）**。
   - **清理方案**：所有实例（无论是否名为 `default`）统一使用双因子无歧义命名：
     - Secret 统一：`fileserver-credentials-<name>`（或按需惰性派生）。
     - Path 模式统一：`/<pathPrefix>/<namespace>/<name>`（严格固定两级路径段，互不为前缀）。
     - Subdomain 模式统一：无碰撞双射编码（详见 §6.1）。
3. **清理无用的 `fileservers/finalizers` 权限与跨命名空间动态 `ReferenceGrant`（`fileserver_controller.go:166, 179`、`fileserver_referencegrant.go`）**：
   - 当前代码从未使用 Finalizer 却申请了 `fileservers/finalizers` `update` 权限；直接删除。
   - 收敛为全局单一通配 `HTTPRoute`（位于算子自身命名空间 `fileserver-system` 并指向同命名空间 `fileserver-router` Service）后，**天然同命名空间引用，彻底消灭跨命名空间 `ReferenceGrant` 模块（删除 `fileserver_referencegrant.go` 全部 183 行代码与 RBAC）**！
4. **简化重叠的卷配置模型（合并 `volumes` / `volumeMounts` / 5 项 PVC 注解 / 物化 `pvc-<claim>` CR）**：
   - **卷声明单一化**：`spec.mounts` 作为唯一显式挂载列表（`{name, claimName, subPath, readOnly}`，`name` 省略时默认等于 `claimName`），消除 `volumes` 与 `volumeMounts` 双列表去重、双套 CEL 校验和双索引逻辑。
   - **移除 PVC 侧 UID/GID 隐式覆盖链**：删除 `fileserver.scclabs.dev/run-as-user`、`run-as-group`、`fs-group` 三个 PVC 注解及复杂的“多卷冲突回退+告警缓存 `r.conflicts`”（`fileserver_workloads.go:227-292`、`fileserver_controller.go:323-337`），运行身份唯一由 `config.fileServer.pod.securityContext` 与 `FileServer.spec.pod.securityContext` 决定，职责边界清晰。
   - **虚拟化按 PVC 自动服务（替代 `VolumeReconciler` 物化 CR）**：
     - 删除独立的 `VolumeReconciler`（`volume_controller.go` 224 行）：在开启 `fileserver.scclabs.dev/enabled=true` 的命名空间中，不需要往 etcd 写入成千上万个 `FileServer/pvc-<claim>` 对象；`Router` 与 `kubectl-ffs` 直接从内存 PVC 索引即时投影虚拟路由 `pvc-<claim>`，写 `0` 个 etcd 对象即可按需提供服务；仅当用户需要自定义某卷的 `capabilities` / `idleTimeout` 时才按需创建显式 `FileServer`。
5. **删除 `LogActivity` Pod 日志流探活模块（`internal/controller/fileserver_activity.go`）**：
   - 所有流量统一经由 `fileserver-router`（或连接排空跟踪），在内存中直接以原子操作精确记录最后活跃字节传输时刻，彻底删除 `kubernetes.Clientset` 依赖、`fileserver_activity.go` 以及 `pods/log` 集群权限。

### 4.2 简化前后代码与资源规模对比

| 模块 | v0.7.0 现状 | v1.0 简化后 | 简化效果 |
|---|---|---|---|
| 控制器数量 | 2 个（`FileServerReconciler` + `VolumeReconciler`）+ 独立 `Activator` | **1 个极简状态协调器 + 1 个统一数据面 `Router`** | 消除双控制器竞态与重复监听 |
| 受管 K8s 资源种类 | 9 种（`FileServer`, `Deployment`, `Service`, `Secret`, `HTTPRoute`, `ReferenceGrant`, `NetworkPolicy`, `AgentgatewayPolicy`, `SecurityPolicy`） | **最多 2 种**（`FileServer` + 可选隔离模式下的极简 `Pod`） | **减少 78% API 资源面与 RBAC** |
| 状态收敛快照 `appliedSnapshot` | 22 个字段 + 每次调谐跨 6 类子对象对比 RV | **无子对象树快照**（仅对比 `Pod` 状态或纯内存投影） | 删除 `isConverged`/`recordConverged` ~200 行脆弱同步代码 |

---

## 5. 实现、文档与接口设计一致性对齐方案

审计共发现 **9 处** 代码实现、CRD Schema、Helm Chart 与文档不一致项，实施时须逐一对齐并纳入 CI 自动化校验：

| 编号 | 不一致项 | 现状偏差详情 | 统一规范方案 |
|---|---|---|---|
| **CON-01** | `mountAtRoot` 全局开关语义冲突 | [`docs/architecture.md`](docs/architecture.md) 第 59 行与 [`docs/deployment.md`](docs/deployment.md) 第 50 行描述为“单卷直接挂载到 `/` 的全局默认开关（且仅 1 卷时直接挂 `/data`）”；但 [`fileserver_controller.go`](internal/controller/fileserver_controller.go) 第 239 行对 `cfg.FileServer.MountAtRoot=true` 且多卷的实例直接置为 `Failed`（`InvalidMountAtRoot`） | 区分**显式指定**与**全局默认**：`spec.mountAtRoot: true` 显式开启且多卷时报错；全局 `config.fileServer.mountAtRoot: true` 仅在解析结果 `len(mounts) == 1` 时自动生效，多卷时回退 `/<name>` 挂载而不报错 |
| **CON-02** | 挂载名（`mountName`）校验标准不一 | [`fileserver_types.go`](api/v1alpha1/fileserver_types.go) 第 44 行限制 `<=63` 字符且**禁止 `.`**；但 [`fileserver_controller.go`](internal/controller/fileserver_controller.go) 第 740 行 `isValidMountName` 与 [`docs/development.md`](docs/development.md) 第 56 行允许 **`.` 且长度 `<=253`** | 统一对齐 Kubernetes PVC 合法名称（DNS Subdomain，`<=253` 字符，允许小写字母、数字、`-`、单 `.`，禁止 `..` 与首尾标点），同步更新 CRD Pattern、Go 校验函数与文档 |
| **CON-03** | CLI 默认参数与 Chart / 文档不一致 | [`cmd/main.go`](cmd/main.go) 第 77、81、85 行：`--config-name` 默认 `"fileserver"`（Chart/Makefile 为 `"fileserver-config"`）、`--metrics-secure` 默认 `true`（`values.yaml:25` 为 `false`）、`zap.Options{Development: true}` 默认开启开发模式日志 | 1. `zap.Options{Development: false}` 默认生产结构化 JSON 日志；<br/>2. `--metrics-secure` 在 Chart `values.yaml` 与二进制统一默认 `true`；<br/>3. `--config-name` 默认统一为 `"fileserver-config"` |
| **CON-04** | `External` 鉴权在不同入口行为分裂 | [`activator.go`](internal/activator/activator.go) 第 415 行在所有 Provider 下均发送命名空间/Scope 头，但切换至 `EnvoyGateway` 直连路由（[`fileserver_auth.go`](internal/controller/fileserver_auth.go) 第 451 行）后静态头全部消失，导致冷唤醒与就绪态鉴权结果不一致 | 收敛至 `fileserver-router` 统一执行 ForwardAuth，保证冷唤醒与稳态请求 100% 走同一套鉴权请求构造器 |
| **CON-05** | 只读卷 Scope 判定不一致 | [`fileserver_auth.go`](internal/controller/fileserver_auth.go) 第 268 行基于解析后 `resolvedMount`（含 PVC `read-only` 注解）判定只读；[`activator.go`](internal/activator/activator.go) 第 383 行仅看 `spec.volumeMounts`，忽略 PVC 注解与自动发现 | 路由快照直接存储控制面解析后的 `effectiveReadOnly: bool`，数据面与控制面共享同一份只读判定结果 |
| **CON-06** | CRD 校验与 `values.schema.json` / 控制器脱节 | `values.schema.json:95` 校验了 `hidden` 正则，但 CRD [`fileserver_types.go`](api/v1alpha1/fileserver_types.go) 第 82 行缺失元素级正则与长度校验；`priorityClassName` 禁 `system-*` 与 `runAsNonRoot` 规则仅在运行期报错而未前置到 CRD CEL | 将 `hidden` 元素校验、`!self.priorityClassName.startsWith('system-')`、`runAsUser != 0` 全部前置到 CRD OpenAPI + CEL `XValidation`，做到 `kubectl apply` 即刻拦截 |
| **CON-07** | 缓存过滤范围文档失真 | [`docs/deployment.md`](docs/deployment.md) 第 108 行声称仅缓存带 `managed-by=fileserver` 的受管资源，但 [`cache.go`](internal/controller/cache.go) 未对 `Unstructured` 外部鉴权策略配置 `ByObject` 标签过滤，实际缓存了全集群策略对象 | 移除外部供应商策略 CRD Watch；所有进入 Informer 的类型必须在 `CacheOptions.ByObject` 显式声明且通过单元测试断言覆盖率 100% |
| **CON-08** | 热路径绕过缓存直连 API Server | 文档声称依赖本地 Informer 缓存高效调谐，但 [`fileserver_auth.go`](internal/controller/fileserver_auth.go) 第 153 行（`readExternalCredentialsSecret`）与 [`fileserver_controller.go`](internal/controller/fileserver_controller.go) 第 1004 行（`getPolicyUncachedOrCached`）在每次调谐均触发 `APIReader.Get` 跨网请求 | 外部引用 Secret 强制要求带授权标签 `fileserver.scclabs.dev/allow-credentials=true` 并纳入受限 Informer Cache Watch，彻底移除调谐热路径中的所有 `APIReader.Get` |
| **CON-09** | 生成物同步手工操作易漂移 | [`AGENTS.md`](AGENTS.md) 要求手工同步 `config/crd/bases/*` -> `charts/.../crd.yaml` 及 `role.yaml` -> `clusterrole.yaml` | 在 `Makefile` 新增 `make sync-chart`（被 `make manifests` 自动调用）并在 CI `lint.yml` 强制执行 `make manifests generate && git diff --exit-code` |

---

## 6. 性能、资源与规模 10,000 倍优化工程细则

### 6.1 性能提升 $\ge 10,000\times$ 实施方案

#### (1) 无锁增量路由快照引擎（`internal/router/table.go`）：`~100 ms` $\to$ `~15 ns`（**$> 5,000,000\times$**）
- **根因消除**：废除 [`cmd/main.go`](cmd/main.go) 第 166 行“任意 `FileServer` 更新即 `InvalidateRoutes()` 触发下次请求全集群 `Client.List` + `DeepCopy` + 线性扫描”的反模式，以及 [`activator.go`](internal/activator/activator.go) 第 500 行每次命中后二次 `Client.Get` DeepCopy 的开销。
- **新算法与数据结构**：
  ```go
  type CompiledRoute struct {
      Key               types.NamespacedName
      UID               types.UID
      Host              string
      StripPrefix       string          // Path 模式下预计算的去前缀字符串
      ExecutionMode     ExecutionMode   // Shared | IsolatedPod
      Mounts            []CompiledMount // 预解析的物理路径与只读标志
      AuthMode          v1.FileServerAuthMode
      BasicAuthVerifier *BasicVerifier  // 预计算的 SHA-256 常量时间校验器
      ExternalReadOnly  bool
      Suspended         bool
      FailedMsg         string
      LastActiveNano    *atomic.Int64   // 进程内无锁活跃时间戳（2ns 更新）
      InFlightCount     *atomic.Int64   // 进程内无锁在途连接计数
  }

  type RouteTable struct {
      byHost map[string]*CompiledRoute               // Subdomain & CustomHostname: O(1) 精确命中
      byPath map[string]map[string]*CompiledRoute    // Path 模式: namespace -> name -> O(1) 精确命中
  }
  ```
- **增量更新机制**：控制器仅在实例的**路由/鉴权/挂载有效规格**发生实质变化时（忽略 `status.lastActiveTime` 心跳写回），基于 Copy-on-Write 更新对应键并执行 `tablePtr.Store(newTable)`（`atomic.Pointer[RouteTable]`）。
- **数据面热路径**：`table := s.table.Load()` $\to$ 1～2 次哈希查找（无锁、零内存分配 `0 B/op`、耗时 `~15 ns`）。

#### (2) 零拷贝原生数据面与事件驱动冷启动（`internal/dataplane/`）：`5–15 s` $\to$ `< 0.2 ms`（**$> 25,000\times$**）
- **`Shared` 模式零拷贝 I/O**：
  - 基于 Go `http.ServeContent` + Linux `sendfile(2)` / `splice(2)` 内核态零拷贝传输大文件（下载时数据直接从 PageCache 经 DMA 送往网卡 Socket，不经过用户态内存拷贝）。
  - 上传采用 `io.CopyBuffer` + `sync.Pool` 预分配 `128 KiB` 对齐缓冲区，全程 `0` 大对象 GC 压力。
- **`IsolatedPod` 模式事件驱动唤醒（消除轮询风暴）**：
  - 废除 [`activator.go`](internal/activator/activator.go) 第 604 行的 `300ms` Ticker 轮询与并发 `tcpReachable` 拨号风暴。
  - 引入 `WakeCoordinator`（按 `NamespacedName` `singleflight` 合并）：所有并发请求共享同一个 `readyCh chan struct{}`；当 Pod Informer 收到 `PodReady=True` 且 `PodIP != ""` 事件时**即时 `close(readyCh)` 广播唤醒**，并将 Pod ReadinessProbe 初始探测优化为 `InitialDelaySeconds: 0, PeriodSeconds: 1`。
- **反向代理传输层调优**：
  - 每个后端复用单例 `httputil.ReverseProxy` + `httputil.BufferPool`（避免每请求新建闭包与 32KB slice）。
  - 修正 [`activator.go`](internal/activator/activator.go) 第 139 行连接池缺陷：显式设置 `MaxIdleConns: 4096`、`MaxIdleConnsPerHost: 128`、`ReadBufferSize: 64 * 1024`、`WriteBufferSize: 64 * 1024`。

#### (3) 原子活跃度追踪与惰性时间轮刷盘：`~50 ms` 跨网日志流 $\to$ `~2 ns`（**$> 25,000,000\times$**）
- 数据面在请求进入、流式读写每传输 `1 MiB` 数据块（包装 `io.Reader` / `io.Writer`）以及请求结束时，执行一条 CPU 原子指令：`route.LastActiveNano.Store(nowNano)`（`~2 ns`）。
- 彻底废除 `15s` 一次的高频 apiserver Annotation Patch 心跳写放大：控制器直接读取进程内活跃状态（HA 多副本通过轻量级活跃位图同步或仅在临近 `idleTimeout` 窗口的最后 10% 时按需执行一次带 `RetryOnConflict` / SSA 的状态检查），将 etcd 心跳写入次数降低 **$99.9\%$ 以上**。

#### (4) 控制器零分配前置短路与 O(1) 索引覆盖：`~10 ms` / `221 µs` $\to$ `< 200 ns`（**$> 50,000\times$**）
- **静态常量预解析**：将 [`fileserver_workloads.go`](internal/controller/fileserver_workloads.go) 第 127–132 行的 4 处 `resource.MustParse(...)` 提至包级只读变量，消除每次调谐的字符串解析。
- **输入版本摘要前置短路**：在 `Reconcile` 入口（执行 `fs.DeepCopy()`、`json.Marshal`、`sha256` 之前），仅用 `O(1)` 整数/字符串比较 `(fs.Generation, cfg.Version, pvcSetResourceVersionHash, secretResourceVersion, podPhaseAndIP)`；若与内存上次收敛摘要一致，**立即返回**（`< 200 ns`，`0 allocs`）。
- **Pod Watch `O(1)` 反向映射**：在受管 Pod 上写入 `fileserver.scclabs.dev/owner-name: <fs.Name>` 注解，将 [`fileserver_controller.go`](internal/controller/fileserver_controller.go) 第 1337 行 `byPod` 的全命名空间 `List` + SHA-256 循环替换为直接构造 `reconcile.Request{Namespace: pod.Namespace, Name: ownerName}`（从 `~5,000,000 ns` 降至 `~10 ns`）。
- **类型化 ApplyConfiguration**：在需写 API Server 的慢路径上，用静态构造替代 [`apply.go`](internal/controller/apply.go) 第 34 行的反射 `runtime.DefaultUnstructuredConverter.ToUnstructured(obj)`。

---

### 6.2 资源消耗降低 $\ge 10,000\times$ 实施方案

1. **活跃态内存与 CPU 降低 $> 10,000\times$**：
   - 共享数据面 `fileserver-router` 单个 Go 进程常驻内存仅 `~24 MiB`，即可同时托管 **`100,000+` 个活跃虚拟文件服务**；分摊到每个实例的物理内存从 `~15 MiB`（配额 `128 MiB`）降至 **`~256 Bytes` 路由对象 + `~1 KiB` 索引开销**（物理内存降低 **$10,000\times$**，K8s 内存配额预留降低 **$524,288\times$**）。
2. **空闲态集群资源（etcd / ClusterIP / xDS / CNI）降为 `0`**：
   - **懒加载 / HMAC 派生凭据**：对于自动发现或从未读取过凭据的实例，不再预先往 etcd 批量创建数万个 `Secret`；可由集群根密钥（`operator-master-seed` Secret）通过 `HKDF-SHA256(masterKey, namespace + "\x00" + name + "\x00" + uid + "\x00" + rotationEpoch)` 确定性无状态派生高熵密码（或仅在首次 `wake`/`creds` 时懒创建 Secret），使 100 万空闲卷的 Secret 存储降为 **`0` 个**！
   - 空闲实例在集群内不持有 `Pod`、`Deployment`、`Service`、`HTTPRoute`、`NetworkPolicy`，空闲态边际子对象开销为 **`0 Bytes`**。
3. **Informer 缓存极致裁剪（`internal/controller/cache.go`）**：
   - 对 `PersistentVolumeClaim` 与 `FileServer` 的 Cache Transform 进一步剥离无关 `Annotations`、`Labels`（仅保留算子过滤所需的布尔位/键值）、`ManagedFields`、`Finalizers`，将单对象驻留堆内存从实测 `797 B/PVC`、`1,713 B/Pod` 压降至 **`< 160 B/obj`**；100 万个 PVC 缓存总堆内存仅需 **`~160 MiB`**。

---

### 6.3 支撑规模提升 $\ge 10,000\times$ 容量架构

| 规模量级 | 集群实例 / 共享卷数 | 控制面形态 | 数据面形态 | K8s / 网络层开销 |
|---|---|---|---|---|
| 小型集群 | `1 ~ 10,000` | 1–2 副本（`64Mi` RAM） | 2 副本 `fileserver-router` | 1 `Service` + 1 `HTTPRoute` |
| 大型多租户集群 | `10,000 ~ 1,000,000` | 2 副本（`512Mi` RAM，紧凑索引） | 4–16 副本 `fileserver-router`（HPA 水平扩展） | **仍仅 1 `Service` + 1 `HTTPRoute`** |
| 超大规模联邦 / 存储池 | `1,000,000 ~ 10,000,000+` | 按 Namespace 哈希分片（`--shard-id=k/M`） | 无状态水平扩展 `fileserver-router` 池 | **突破 Service CIDR 与 xDS 上限，线性扩展** |

- **控制器分片扩展（Sharding）**：内置可选 `--shard-count=M --shard-index=K` 参数，对 `fnv64a(namespace) % M == K` 在 Informer Transform/Predicate 入口直接丢弃非本分片对象，使单集群缓存与调谐吞吐随分片数严格线性扩展至千万级对象。

---

## 7. 安全加固方案（零安全漏洞与零权限泄露）

针对本次代码审计发现的 **6 项安全与权限泄露隐患**，制定根治方案：

### 7.1 审计发现漏洞与根治措施表

| 编号 | 风险等级 | 漏洞 / 权限泄露描述（含代码定位） | 根治工程方案 |
|---|---|---|---|
| **SEC-01** | **Critical** | **跨命名空间生成域名碰撞劫持**（[`routing.go:83-88`](internal/config/routing.go)）：`HostLabel` 拼接 `<prefix><name>-<ns>` 且 `default` 为 `<prefix><ns>`，导致 `(ns="b-c", name="a")` 与 `(ns="c", name="a-b")`、以及 `(ns="foo-bar", name="default")` 与 `(ns="bar", name="foo")` 生成**完全相同的子域名**，跨租户路由互相覆盖/劫持 | 1. 废除 `default` 省略名称特例；<br/>2. 采用**双射无碰撞子域名算法**：对 `(namespace, name)` 计算确定性短哈希后缀 `<prefix><trunc(name,24)>-<trunc(ns,24)>-<base32(sha256(ns+"\x00"+name))[:8]>.<domain>`（总长严格 `<=63` 且数学上满足单射无碰撞），并在路由注册器中增加全局唯一性硬断言（冲突即拒绝上线并告警） |
| **SEC-02** | **Critical** | **Path 模式路径前缀遮蔽越权**（[`routing.go:108-117`](internal/config/routing.go)）：`default` 路径为 `/<base>/<ns>`，而同命名空间其他实例为 `/<base>/<ns>/<name>`；当 `<name>` 未就绪或删除时，访问 `/<base>/<ns>/<name>` 会穿透落入 `default` 实例下的 `/<name>` 目录 | 统一固定双段路由前缀 `/<base>/<namespace>/<name>/`；`Router` 严格按前两段精确提取 `(namespace, name)`，不存在的目标实例直接返回 `404`，绝不回退到其他实例 |
| **SEC-03** | **High** | **集群级 `pods/log` 权限面与 `credentialsSecretRef` 混淆代理人（Confused Deputy）风险**（[`clusterrole.yaml:21-35`](charts/fileserver/templates/clusterrole.yaml)、[`fileserver_auth.go:146-161`](internal/controller/fileserver_auth.go)）：1) 算子拥有全集群任意 Pod 日志读取权限；2) `readExternalCredentialsSecret` 未校验 `Secret.Type == kubernetes.io/basic-auth` 且无授权标签要求 | 1. 移除 `LogActivity` 并从 ClusterRole **彻底删除 `pods/log` 权限**；<br/>2. `credentialsSecretRef` 强制三重校验：① 同命名空间、② `Type == corev1.SecretTypeBasicAuth`、③ 必须带有 Secret 管理员显式授予的标签 `fileserver.scclabs.dev/allow-credentials: "true"`（同时使该 Secret 被受限 Cache 监听，消灭 `APIReader` 越权直读） |
| **SEC-04** | **High** | **`EnvoyGateway` 模式下租户命名空间上下文丢失**（[`fileserver_auth.go:427-469`](internal/controller/fileserver_auth.go)）：`Path` 模式或自定义 `spec.hostname` 下，Envoy `SecurityPolicy` 无法注入静态命名空间头，导致 `extAuth` 无法获知请求属于哪个租户命名空间，存在跨租户 Token 混用风险 | 废除网关侧碎片化 Policy CRD，统一由 `fileserver-router` 执行 ForwardAuth，并在每次鉴权请求中**由服务端强制覆盖**租户命名空间、实例名与读写级别请求头（先剥离客户端伪造的同名头再写入） |
| **SEC-05** | **Medium-High** | **Basic 模式未鉴权触发唤醒 DoS + 算子指标端口未隔离**（[`activator.go:307`](internal/activator/activator.go)、[`networkpolicy.yaml:20-28`](charts/fileserver/templates/networkpolicy.yaml)）：1) 未携带 Basic 密码的扫描请求可直接唤醒 `0` 副本实例并刷写 apiserver；2) `values.yaml` 默认 `metrics.secure: false` 且 `metricsFrom: []` 放行全集群 Pod 抓取 | 1. **Pre-Wake Auth Gate**：`fileserver-router` 在触发任何唤醒、写状态或建连**之前**，先用 `crypto/subtle.ConstantTimeCompare` 校验 Basic 凭据（失败直接 `401` + IP 令牌桶限流，0 唤醒开销）；<br/>2. 默认启用 `--metrics-secure=true`（TokenReview/SAR 保护），且 `operatorNetworkPolicy` 在 `metricsFrom` 为空时默认拒绝入站直至显式指定抓取源 |
| **SEC-06** | **Medium** | **容器进程命令行 `argv` 明文暴露密码**（[`fileserver_workloads.go:387,395`](internal/controller/fileserver_workloads.go)）：`--auth user:$(DUFS_PASSWORD)@...` 被 Kubelet 展开后以明文出现在节点 `/proc/<pid>/cmdline` 与进程审计日志中 | 1. `Shared` 模式由 `Router` 内存哈希校验，后端无密码参数；<br/>2. `IsolatedPod` 模式由 `Router` 统一完成客户端鉴权，内部 `Router -> Pod` 采用每次启动随机生成的单次内部鉴权 Secret 文件挂载（`readOnly` tmpfs 文件读取或环境变量，绝不拼入 `Args` 命令行）+ `NetworkPolicy` 严格锁定仅允许 `Router` Pod 访问 |

### 7.2 内核级文件系统沙箱（`os.Root` 纵深防御）

在 `Shared` 数据面中，所有文件操作（`Open`、`Stat`、`Mkdir`、`Remove`、`Rename`、`ReadDir`）**严禁使用 `os.Open` / `filepath.Join` 直接访问宿主机路径**，必须 100% 通过每个挂载卷初始化的 `*os.Root` 句柄执行：
- Linux 内核通过 `openat2` 的 `RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS`（以及当 `!allowSymlink` 时的 `RESOLVE_NO_SYMLINKS`）在系统调用层原子阻止任何 `..`、竞态符号链接替换（TOCTOU Symlink Race）或 `/proc/self/fd` 逃逸。

### 7.3 RBAC 最小权限削减对照（ClusterRole 权限面缩减 $> 65\%$）

- **直接移除的 ClusterRole 权限**：
  - `"" / pods/log`（`get`）— **移除**
  - `"" / services`（`create, patch, list, watch, get`）— **移除**
  - `apps / deployments`（`create, delete, get, list, patch, watch`）— **移除**
  - `gateway.networking.k8s.io / httproutes`（`create, delete, patch`；仅保留只读或完全移交 Helm 安装期静态管理）— **移除写权限**
  - `gateway.networking.k8s.io / referencegrants`（全部权限）— **移除**
  - `agentgateway.dev / agentgatewaypolicies`（全部权限）— **移除**
  - `gateway.envoyproxy.io / securitypolicies`（全部权限）— **移除**
  - `fileserver.scclabs.dev / fileservers/finalizers`（`update`）— **移除**
  - `networking.k8s.io / networkpolicies`（全部动态写权限；改由静态命名空间/算子级策略覆盖，或仅在 `IsolatedPod` 开启动态策略时按需启用）

---

## 8. 程序零 Bug 修复清单与确定性质量工程

### 8.1 现有 9 项程序 Bug 根治方案

| 编号 | 缺陷位置 | Bug 触发条件与现象 | 确定性修复方案 |
|---|---|---|---|
| **BUG-01** | [`volume_controller.go:69-73`](internal/controller/volume_controller.go) | 命名空间正在删除（`Terminating`）但 PVC 尚在等待卸载时，控制器仍尝试创建 `FileServer/pvc-*`，持续报 `because it is being terminated` 错误（已在 `bz1-dev1` E2E 实测复现） | 虚拟化自动发现后天然消除该写入；保留路径上显式增加 `if !ns.DeletionTimestamp.IsZero() { return ctrl.Result{}, nil }` 守卫 |
| **BUG-02** | [`fileserver_controller.go:238-244`](internal/controller/fileserver_controller.go) | 平台开启 `config.fileServer.mountAtRoot: true` 后，所有挂载 $\ge 2$ 个卷的实例（含自动发现多卷实例）全部进入 `Failed` | 仅当 `fs.Spec.MountAtRoot != nil && *fs.Spec.MountAtRoot && len(mounts) > 1` 时报错；平台默认开关仅在 `len(mounts) == 1` 时挂载到 `/` |
| **BUG-03** | [`fileserver_controller.go:209-214,309-321`](internal/controller/fileserver_controller.go) | 算子重启或切换 Leader 期间若某命名空间最后一个 `FileServer` 被删除，跨命名空间 `ReferenceGrant` 永久泄漏 | 架构收敛为同命名空间单一 `HTTPRoute` 后彻底消除动态 `ReferenceGrant`，从根源上消灭泄漏可能 |
| **BUG-04** | [`activator.go:95,578-581`](internal/activator/activator.go) | `s.lastTouch` Map 只增不减，随临时命名空间与 PVC 生命周期轮转产生永久内存泄漏 | 将活跃状态直接内聚进 `CompiledRoute` 生命周期：实例从 `RouteTable` 移除时关联状态自动随 GC 回收，零残留键 |
| **BUG-05** | [`cmd/main.go:166-170`](cmd/main.go)、[`activator.go:447`](internal/activator/activator.go) | 任何 `FileServer` 状态心跳写回均触发全表失效，且无 `singleflight` 保护，高并发请求同时触发 N 次全量 `Client.List` DeepCopy 风暴 | 改为基于有效路由字段对比的 CoW 增量 `atomic.Pointer[RouteTable]` 更新，读路径永不阻塞、永不触发 `List` |
| **BUG-06** | [`activator.go:383-400`](internal/activator/activator.go) | 通过 `spec.volumes` 或自动发现挂载了带 `read-only: "true"` 注解的 PVC 时，Activator 误判为可写卷，索要高权限读写 Scope 导致只读用户在唤醒阶段被 `403` 拒绝 | 统一读取 `CompiledRoute.ExternalReadOnly`（由控制面完整合并挂载与 PVC 注解后得出） |
| **BUG-07** | [`tracker.go:131`](internal/activator/tracker.go)、[`activator.go:589-600`](internal/activator/activator.go) | HA 多副本下 `InFlightTracker` 仅存于处理该连接的单个副本内存，而 `touchFileServer` 使用无重试的 `MergeFrom` Patch，一旦遇 `409 Conflict` 心跳丢失，Leader 本地 `IsActive()==false` 会在大文件传输中途误杀缩容 | 1. 心跳刷新改用 **Server-Side Apply**（或 `retry.RetryOnConflict` + JSON Patch）；<br/>2. `IsolatedPod` 缩容前，Leader 先向目标后端/Router 查询或排空连接（Graceful Drain + `preStop` 连接排空），确保在途传输 100% 零中断 |
| **BUG-08** | [`cmd/kubectl-ffs/main.go:75,332,361`](cmd/kubectl-ffs/main.go) | 1) 直接修改全局 `clientgoscheme.Scheme` 非并发安全；2) `suspend` 未提示/处理 `alwaysOn: true` 互斥冲突；3) `wake --wait` 在实例处于缩容临界点时未确认控制器已观测最新心跳即提前返回 `Ready` | 1. 使用独立 `runtime.NewScheme()`；<br/>2. `suspend` 时若 `alwaysOn: true` 给出明确提示或提供 `--clear-always-on`；<br/>3. `wake --wait` 校验 `status.lastActiveTime >= patchTime` 且 `ObservedGeneration == Generation` |
| **BUG-09** | [`activator.go:136-142`](internal/activator/activator.go) | `http.Transport` 未设置 `MaxIdleConnsPerHost`（默认仅 `2`），高并发 WebDAV 请求导致大量短连接频繁建连与 `TIME_WAIT` 端口耗尽 | 显式设置 `MaxIdleConnsPerHost: 128`、`MaxIdleConns: 4096` 并启用复用缓冲池 |

### 8.2 五层零缺陷验证门禁体系（Zero-Bug Engineering Gates）

1. **状态机形式化不变量属性测试（Property-Based Testing）**：
   - 使用随机操作序列生成器（创建/更新/挂起/恢复/删除 PVC、Secret、ConfigMap、并发 HTTP/WebDAV 读写）执行 10,000 步状态转移，每步断言 6 条核心不变量：
     - **I1（无碰撞不变量）**：$\forall a \neq b,\ \text{RouteKey}(a) \neq \text{RouteKey}(b)$。
     - **I2（Fail-Closed 不变量）**：任何配置非法或未鉴权请求，绝不触发后端挂载或唤醒，且返回 `401/403/503`。
     - **I3（回收站/排除卷绝对隔离）**：命中 `denyLabels` 或 `DeletionTimestamp != nil` 的 PVC 在任何时序下均不可读不可写。
     - **I4（零泄漏不变量）**：实例删除后，内存路由表、指标 `phases`/`wakeAt` Map、按需隔离 Pod 100% 归零。
     - **I5（幂等收敛不变量）**：无外部变更时连续第二次 `Reconcile` 必须产生 `0` 次 API Server 写操作与 `0` 堆分配。
     - **I6（在途不中断不变量）**：任意长流传输期间 `InFlight > 0`，目标后端绝不被销毁。
2. **原生模糊测试（Go Fuzzing）**：
   - `FuzzCleanSubPath`、`FuzzRouteResolution`、`FuzzWebDAVRequest`、`FuzzConfigParse`、`FuzzCredentialsExtract`：在 CI 中持续 Fuzz 边界输入（Unicode 控制字符、NULL 字节、超长路径、畸形 Host/Header、双斜杠与编码绕过）。
3. **全量 `-race` 并发压力与故障注入测试（Fault Injection）**：
   - 注入模拟 API Server `409 Conflict` / `429 TooManyRequests` / `500`、慢客户端中途断连（Context Cancel）、大并发同时冷唤醒同一实例（1,000 Goroutines 冲击），验证无死锁、无 Data Race、无 Goroutine 泄漏（集成 `goleak.VerifyNone`）。
4. **CI 性能与内存回归硬门禁（Benchmark Gate）**：
   - 在 `scale_bench_test.go` 中断言：
     - `BenchmarkRouteLookup`（`N=100,000`）：`< 50 ns/op`，`0 allocs/op`。
     - `BenchmarkReconcileConverged`（`N=100,000`）：`< 500 ns/op`，`0 allocs/op`。
     - `BenchmarkCacheRetainedHeap`：`< 200 retained_B/PVC`。
5. **真实集群 `bz1-dev1` 端到端全场景验收**：
   - 覆盖 WebDAV 全方法（`OPTIONS`, `PROPFIND`, `GET`, `HEAD`, `PUT`, `MKCOL`, `MOVE`, `COPY`, `DELETE`, Range 断点续传）、跨租户隔离、网络策略阻断、故障恢复与大规模压测。

---

## 9. 分阶段实施路线图与平滑演进计划

为保证重构过程每一步可独立验证、随时可回滚，按 **4 个紧凑阶段** 推进：

### Phase 1：缺陷清零、安全止血与一致性对齐（无破坏性，立即可合入）
- **范围**：
  1. 修复 **BUG-01 ~ BUG-09**（Terminating 命名空间守卫、`mountAtRoot` 全局默认修复、`lastTouch` 清理、增量路由快照消除 `InvalidateRoutes` 风暴、只读 PVC Scope 对齐、SSA 心跳防 409、`Transport` 连接池、`kubectl-ffs` 修复）。
  2. 修复 **SEC-01 ~ SEC-06**（双射无碰撞域名生成、Path 双段前缀、Basic 唤醒前预鉴权、`credentialsSecretRef` 类型+授权标签强校验、非命令行密码传递、生产日志与安全指标默认开启）。
  3. 对齐 **CON-01 ~ CON-09**，新增 `make sync-chart` 与 CI Schema/文档一致性检查。
- **交付物**：全部现有测试 + 新增回归测试与 Fuzz 测试 100% 通过。

### Phase 2：外部解耦与历史包袱清理
- **范围**：
  1. 移除源码中的 `kubeport`、`voltrash` 硬编码标签与 `X-Kubeport-*` 请求头常量，替换为通用 `config.volumeFilter` 与可模板化的 `config.externalAuth` ForwardAuth 配置（Chart values 提供平滑映射模板）。
  2. 移除 `AgentgatewayPolicy` 与 `EnvoyGateway SecurityPolicy` 控制器代码与 RBAC，统一由数据面内置 ForwardAuth 拦截器执行。
  3. 删除 `deleteOwnedLegacyDeployment`、`DefaultName="default"` 特殊分支、`fileserver_activity.go`（`pods/log` 抓取）与 `fileservers/finalizers` RBAC。

### Phase 3：统一多租户数据面（`fileserver-router` + `os.Root` 引擎）与零子对象架构切换
- **范围**：
  1. 实现基于 `os.Root` 的纯 Go 高性能 HTTP/WebDAV/ZIP 数据面引擎（`Shared` 模式）与按需直管单 `Pod` 引擎（`IsolatedPod` 模式）。
  2. Helm Chart 切换为安装期全局唯一 **1 条通配 `HTTPRoute` + 1 个 `fileserver-router` Service**。
  3. 移除运行期每实例 `Deployment`、`Service`、`HTTPRoute`、`ReferenceGrant` 创建逻辑与对应 ClusterRole 权限；实现懒加载/HKDF 派生凭据与虚拟 PVC 路由投影。

### Phase 4：千万级规模分片、压测门禁固化与文档终版发布
- **范围**：
  1. 实现 `--shard-count` / `--shard-index` 水平分片支持与紧凑内存投影。
  2. 固化 `100,000 ~ 1,000,000` 对象合成基准压测、`goleak` 零协程泄漏断言与状态机属性测试。
  3. 同步更新 [`README.md`](../README.md)、[`docs/architecture.md`](architecture.md)、[`docs/crd.md`](crd.md)、[`docs/deployment.md`](deployment.md)、[`docs/development.md`](development.md) 及 [`AGENTS.md`](../AGENTS.md)，在 `bz1-dev1` 集群完成全量 E2E 实测验收。

---

## 10. 关键架构决策确认项（供评审拍板）

在正式启动代码改造前，建议确认以下 3 项涉及接口契约演进的决策（默认推荐方案均满足解耦与万倍优化要求）：

1. **路由 URL 兼容性策略**：
   - **推荐（彻底无碰撞）**：废除 `default` 实例省略名称的旧 URL 特例，Subdomain 模式统一采用带 8 位双射哈希消歧（或无连字符冲突的分隔编码），Path 模式统一采用固定两段 `/<pathPrefix>/<namespace>/<name>`，彻底根治跨租户域名碰撞（SEC-01）与前缀遮蔽（SEC-02）。
2. **数据面执行模式默认项**：
   - **推荐（双模并存）**：共享存储池场景启用 `Shared`（Go `os.Root` 进程内零拷贝直出，达成 $<0.2\text{ms}$ 延迟与 $>10,000\times$ 资源降耗）；独立异构 PVC 场景启用 `IsolatedPod`（按需单 `Pod` + PodIP 直连转发，空闲 `0` 子对象，同样由全局唯一 1 条通配 `HTTPRoute` 承载）。
3. **第三方标签兼容过渡方式**：
   - **推荐**：Go 源码中 100% 移除 `voltrash.scclabs.dev` 与 `kubeport.scclabs.dev` 字符串；在 Helm `values.yaml` 的 `config.volumeFilter` 中保留可配置列表，以便现有集群升级时无需重打存量 PVC 标签即可平滑兼容。
