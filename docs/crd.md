# CRD 与卷管理

## FileServer 资源

`FileServer`（API Group `fileserver.scclabs.dev/v1alpha1`，简称 `ffs`，类别 `fileserver`）声明一个命名空间级文件服务实例。空闲时它不持有任何子对象，只有 `IsolatedPod` 模式在使用期间存在一个后端 Pod。

```yaml
apiVersion: fileserver.scclabs.dev/v1alpha1
kind: FileServer
metadata:
  name: data
  namespace: my-project
  annotations:
    fileserver.scclabs.dev/last-active: "2026-12-08T08:00:00Z"  # 客户端心跳（IsolatedPod 时拉起后端 Pod）
spec:
  mounts:                # 为空时自动发现命名空间内可服务的 ReadWriteMany PVC
    - claimName: shared            # 服务于 /shared/
    - name: inputs                 # 服务于 /inputs/
      claimName: datasets
      subPath: v1
      readOnly: true
  volumeSelector: {}     # 仅自动发现时生效
  authMode: Basic        # Basic | External | Kubernetes
  executionMode: Auto    # Auto | Shared | IsolatedPod；缺省取平台配置
  idleTimeout: 30m
  suspend: false         # true 时停止服务并阻止唤醒
  alwaysOn: false        # true 时后端 Pod 常驻（与 suspend 互斥）
  hostname: ""           # 自定义主机名，需平台开启 allowCustomHostname
  mountAtRoot: false     # 单卷直接位于 /
  # credentialsSecretRef:
  #   name: my-basic-auth
  capabilities:
    allowUpload: true
    allowDelete: true
    allowSearch: true
    allowArchive: true
    allowSymlink: false
    enableCORS: true
    hidden: []
  pod:                   # 仅作用于 IsolatedPod 后端 Pod
    resources: {}
    securityContext: {}
    nodeSelector: {}
    tolerations: []
    affinity: {}
    priorityClassName: ""
    imagePullSecrets: []
    terminationGracePeriodSeconds: 30
```

### spec

| 字段 | 类型 | 说明 |
|---|---|---|
| `mounts[]` | 列表（最多 64 项） | 显式挂载：`claimName`（必填）、`name`（路径段，缺省为 `claimName`，小写 DNS 子域名）、`subPath`（相对目录）、`readOnly`。为空时自动发现 |
| `volumeSelector` | `LabelSelector` | 自动发现时按 PVC 标签过滤；设置了 `mounts` 时忽略 |
| `authMode` | `Basic`（默认）/ `External` / `Kubernetes` | 鉴权模式，见[鉴权](architecture.md#鉴权) |
| `executionMode` | `Auto` / `Shared` / `IsolatedPod` | 数据面，缺省取 `config.dataPlane.defaultExecutionMode`，见[执行模式](architecture.md#执行模式) |
| `idleTimeout` | duration | 后端 Pod 空闲多久后删除，覆盖 `config.fileServer.idleTimeout`（必须为正数） |
| `suspend` | `bool` | 立即停止服务（路由器返回 503）并删除后端 Pod |
| `alwaysOn` | `bool` | 后端 Pod 常驻，忽略 `idleTimeout`（`Shared` 模式无影响） |
| `hostname` | `string` | 在该主机名上服务（需 `config.gateway.allowCustomHostname: true` 并加入 Chart `httpRoute.extraHostnames`）；不得为 `gateway.domain` 本身或其子域名（生成主机名所在域，防止劫持）；冲突时最早创建者生效 |
| `mountAtRoot` | `*bool` | 单卷直接位于 `/`；缺省取 `config.fileServer.mountAtRoot`，仅在恰好服务 1 个卷时生效 |
| `credentialsSecretRef` | `LocalObjectReference` | 仅 `Basic` 模式：引用同命名空间已有的 `kubernetes.io/basic-auth` Secret（必须带标签 `fileserver.scclabs.dev/allow-credentials=true`），替代自动生成的 `fileserver-credentials-<name>` |
| `capabilities` | 对象 | `allowUpload`、`allowDelete`、`allowSearch`、`allowArchive`、`allowSymlink`（需平台 `config.fileServer.capabilities.allowSymlink: true`）、`enableCORS`、`hidden`（与平台默认合并，最多 64 条，每条为不含 `/` 的单段通配） |
| `pod` | 对象 | 覆盖 `IsolatedPod` 后端 Pod 的 `resources`、`securityContext`（`runAsUser`/`runAsGroup`/`fsGroup`/`fsGroupChangePolicy`/`runAsNonRoot`）、`nodeSelector`、`tolerations`（最多 32）、`affinity`、`priorityClassName`（禁止 `system-*`）、`imagePullSecrets`（最多 16）、`terminationGracePeriodSeconds`（0–3600）；与平台默认合并，`tolerations` 与 `imagePullSecrets` 追加 |

CRD 内置 CEL 准入校验，在 `kubectl apply` 阶段拦截：

- `mounts[].subPath` 含前导/尾随空白、以 `/` 开头、含反斜杠或 `.`/`..` 段；
- `mounts` 中有效名称（`name` 或 `claimName`）重复；
- `idleTimeout <= 0s`；
- `suspend` 与 `alwaysOn` 同时为真；
- `mountAtRoot: true` 但 `mounts` 不是恰好 1 项；
- `External` 或 `Kubernetes` 模式设置 `credentialsSecretRef`；
- `capabilities.hidden` 条目含 `/`；
- `pod.securityContext.runAsUser: 0` 而未显式设置 `runAsNonRoot: false`，以及 `system-*` 优先级类。

### status

| 字段 | 说明 |
|---|---|
| `observedGeneration` | 状态对应的 spec 代数 |
| `phase` | `Idle`（可路由但无运行中的后端）/ `Starting`（后端 Pod 启动中）/ `Ready`（正在服务）/ `Failed`（平台配置或 spec 无效，等待无用） |
| `executionMode` | 实际数据面：`Shared` 或 `IsolatedPod` |
| `url` | 对外地址（带尾部 `/`）；失败时为空 |
| `secret` | `Basic` 凭据 Secret 名；`External` / `Kubernetes` 模式为空 |
| `volumes` | 当前服务的路径名列表 |
| `skippedVolumes` | 显式声明但被跳过的 PVC 及原因：`NotFound` / `Excluded` / `Terminating` |
| `lastActiveTime` | 最近活跃时间（客户端心跳精确记录；后端 Pod 活跃度至多每分钟更新一次） |
| `conditions[type=Ready]` | `reason` 为 `Serving`、`Idle`、`Starting`（message 含调度失败或容器等待原因）、`Suspended`、`NoVolumes` 或[失败原因](development.md#常见状态与处理) |

`kubectl get ffs` 显示 `Phase`、`Mode`、`URL`、`Last Active` 四列。`Shared` 实例只要有卷即为 `Ready`；`IsolatedPod` 实例无 Pod 时为 `Idle`（`Ready` 条件为 `True`，首个请求即拉起）。

## 标签与注解约定

源码只使用以下 `fileserver.scclabs.dev/*` 键，第三方平台的标签通过算子配置 `volumeFilter` 指定。

| 键 | 作用对象 | 含义 |
|---|---|---|
| `fileserver.scclabs.dev/last-active` | `FileServer` / 后端 Pod 注解 | RFC3339 活跃时间。在 `FileServer` 上唤醒显式实例；后端 Pod 上由路由器记录流量 |
| `fileserver.scclabs.dev/enabled=true` | `Namespace` 标签 | 为每个可服务 PVC 提供虚拟实例 `pvc-<claim>` |
| `fileserver.scclabs.dev/auto-provision` | `Namespace` 标签 | 启用 `config.autoProvision` 且未自定义 `namespaceSelector` 时，`true` 表示自动预置默认 `FileServer`；`false` 始终强制退出自动预置 |
| `fileserver.scclabs.dev/managed-by=auto-provision` | `FileServer` 标签 | 标记由 `config.autoProvision` 自动创建的 `FileServer`（纯来源标记，后续修改不被覆盖） |
| `fileserver.scclabs.dev/read-only: "true"` | PVC 注解 | 只读服务该 PVC |
| `fileserver.scclabs.dev/subpath: <相对路径>` | PVC 注解 | 默认只服务子目录（`mounts[].subPath` 优先） |
| `fileserver.scclabs.dev/allow-rwo: "true"` | PVC 注解 | 显式允许该 `ReadWriteOnce`/`ReadWriteOncePod` PVC 参与自动发现与虚拟实例（唤醒前检查占用，传完建议 `release`） |
| `fileserver.scclabs.dev/exclude=true` | PVC 标签 | 永不服务，即使被显式列出（等同 `config.volumeFilter.denyLabels`） |
| `fileserver.scclabs.dev/auto-expose=false` | PVC 标签 | 退出自动发现与虚拟实例；显式列出仍可服务（等同 `config.volumeFilter.autoExcludeLabels`） |
| `fileserver.scclabs.dev/allow-credentials=true` | Secret 标签 | 允许算子读取该 Secret 作为 Basic 凭据；算子只缓存带此标签的 Secret |

`config.volumeFilter.denyLabels` 与 `autoExcludeLabels` 默认均为空 `{}`，平台可按需填入任意自定义 PVC 标签键值。

## 卷的选择与挂载

1. `mounts` 非空时按列表逐项解析（按 `name` 排序）：
   - PVC 不存在 → `skippedVolumes`（`NotFound`）；
   - 命中 `exclude=true` 或 `denyLabels` → `Excluded`；
   - 正在删除 → `Terminating`；
   - 显式列出时不检查访问模式与 `autoExcludeLabels`，由用户保证 PVC 可被多处挂载。
2. `mounts` 为空时自动发现：命名空间内所有未删除、`ReadWriteMany`（或带 `fileserver.scclabs.dev/allow-rwo: "true"` 的 RWO）、未命中 `denyLabels`/`exclude=true`、未命中 `autoExcludeLabels`/`auto-expose=false`，且匹配 `volumeSelector` 的 PVC，挂载名为 PVC 名。
3. `subPath` 取 `mounts[].subPath`，否则取 PVC 注解 `subpath`；必须是不含控制字符、`.`/`..` 段和反斜杠的相对路径，否则实例 `Failed`（`InvalidMount`）。
4. `readOnly` 为 `mounts[].readOnly` 或 PVC 注解 `read-only: "true"`。

无可服务卷时实例为 `Idle`（`NoVolumes`），路由器返回 404。

## 按 PVC 的虚拟实例

```bash
kubectl label namespace my-project fileserver.scclabs.dev/enabled=true
```

该命名空间内每个满足自动发现条件（未删除、`ReadWriteMany` 或带 `allow-rwo: "true"` 注解、未被 deny 或 auto-exclude）的 PVC 都可通过虚拟实例 `pvc-<claim>` 访问：

- **不创建任何对象**：路由器直接由 PVC 编译路由，没有 `FileServer` CR；`authMode` 取 `config.fileServer.defaultAuthMode`，执行模式取 `config.dataPlane.defaultExecutionMode`，其余取平台默认。
- **凭据惰性创建**：`Basic` 模式的 `fileserver-credentials-pvc-<claim>` Secret 在首次执行 `kubectl ffs wake|creds|open` 或文件操作命令时创建，属主为该 PVC（随 PVC 删除）；`External` 与 `Kubernetes` 模式不创建 Secret。
- **唤醒与释放**：直接发 HTTP 请求（或 `kubectl ffs` 命令）即可按需拉起后端 Pod，属主为 PVC；RWO 卷传输完毕后可调用 `POST /?op=release` 或 `kubectl ffs release` 立即删除后端 Pod 释放卷锁。
- **显式实例优先**：同命名空间若存在同名 `FileServer/pvc-<claim>`，虚拟实例让位，由该 `FileServer` 生效。
- PVC 被删除、命中 deny/auto-exclude 标签，或命名空间去掉标签后，虚拟实例立即消失，其后端 Pod 被删除（`orphaned`）。
- 虚拟实例没有 `status`，可用 `kubectl ffs list` 查看（`MODE` 列显示 `virtual`）；需要 `suspend`、自定义能力等设置时，创建同名 `FileServer` 覆盖。
