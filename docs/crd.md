# CRD 与卷管理

## FileServer 资源

`FileServer`（API Group `fileserver.scclabs.dev/v1alpha1`，简称 `ffs`）用于声明一个命名空间级按需文件服务实例：

```yaml
apiVersion: fileserver.scclabs.dev/v1alpha1
kind: FileServer
metadata:
  name: default
  namespace: my-project
  annotations:
    fileserver.scclabs.dev/last-active: "2026-10-27T08:00:00Z"  # 客户端心跳
spec:
  volumes: []            # 指定 PVC 名；与 volumeMounts 均为空时自动发现
  volumeMounts: []       # - {name: inputs, claimName: shared, subPath: datasets, readOnly: true}
  volumeSelector: {}     # 仅自动发现时生效
  authMode: Basic        # Basic | External
  idleTimeout: 30m
  suspend: false         # true 时强制缩容至 0 并阻止唤醒
  alwaysOn: false        # true 时保持 1 副本常驻（与 suspend 互斥）
  hostname: ""           # 可选覆盖对外访问域名
  mountAtRoot: false     # 单卷直接挂载至 /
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
  pod:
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
| `volumes` | `[]string` | 要挂载的 PVC 名，挂载到 `/<claim>` |
| `volumeMounts[]` | 列表（以 `name` 为键） | 精确挂载：`name`（必填，DNS 标签）、`claimName`（必填）、`subPath`、`readOnly` |
| `volumeSelector` | `LabelSelector` | 自动发现时按 PVC 标签过滤；设置了 `volumes` 或 `volumeMounts` 时忽略 |
| `authMode` | `Basic`（默认）/ `External` | 鉴权模式，见[架构与鉴权模式](architecture.md#鉴权模式) |
| `idleTimeout` | duration | 覆盖 `config.fileServer.idleTimeout`（必须为正数，如 `30m`；HA + Activator 场景建议不低于 `1m`） |
| `suspend` | `bool` | 立即强制缩容至 0 并阻止唤醒（与 `alwaysOn` 互斥） |
| `alwaysOn` | `bool` | 有可挂载卷时保持 1 副本常驻，忽略 `idleTimeout` |
| `hostname` | `string` | 覆盖 `HTTPRoute` 与 `status.url` 的主机名（需开启 `config.gateway.allowCustomHostname: true`，禁止抢占其他实例前缀，全局唯一） |
| `mountAtRoot` | `*bool` | 单卷直接挂载到根目录 `/`（需仅 1 个挂载卷） |
| `credentialsSecretRef` | `LocalObjectReference` | 仅 `Basic` 模式可用，引用同命名空间既有 BasicAuth Secret（支持 `username`/`password` 及可选 `readOnlyUsername`/`readOnlyPassword`；带 `app.kubernetes.io/managed-by=fileserver` 标签即时 Watch，否则运行期每 1 分钟轮询轮换） |
| `capabilities` | 对象 | 控制 `allowUpload`、`allowDelete`、`allowSearch`、`allowArchive`、`allowSymlink`（需平台先开启）、`enableCORS` 与 `hidden`（与平台默认合并，最多 64 条） |
| `pod` | 对象 | 覆盖 dufs Pod 的 `resources`（按键合并）、`securityContext`（默认强制非 root）、`nodeSelector`、`tolerations`、`affinity`、`priorityClassName`（禁止提权至 `system-*`）、`imagePullSecrets`、`terminationGracePeriodSeconds` |

CRD 内置 CEL（`XValidation`）准入校验：在 `kubectl apply` 阶段直接拦截非法 `volumeMounts[].subPath`（含前导/尾随空白）、非正 `idleTimeout`（`<= 0s`）、`suspend && alwaysOn`、多显式卷启用 `mountAtRoot`、`hidden` 超过 64 条以及 `External` 模式设置 `credentialsSecretRef`。

### status

| 字段 | 说明 |
|---|---|
| `phase` | `Idle`（0 副本）/ `Starting` / `Ready` / `Failed` |
| `url` | 对外地址；未发布或失败时为空 |
| `secret` | Basic 凭据 Secret 名；External 模式为空 |
| `volumes` | 当前挂载的路径名列表 |
| `skippedVolumes` | 显式声明但被跳过的 PVC 列表及原因（`NotFound` / `Trashed` / `Terminating`） |
| `lastActiveTime` | 观测到的最近活跃时间 |
| `conditions[type=Ready]` | `reason` 为阶段名、`Suspended` 或具体失败原因；`Starting` 阶段会包含未绑定 PVC 或 Pod 调度/镜像等待详情 |
| `conditions[type=RouteAccepted]` | 反映网关对 `HTTPRoute` 的 `Accepted` 与 `ResolvedRefs` 接纳状态 |

`kubectl get ffs` 显示 `Phase`、`URL`、`Last Active` 三列。

## 标签与注解约定

| 键 | 作用对象 | 含义 |
|---|---|---|
| `fileserver.scclabs.dev/last-active` | `FileServer` 注解 | 客户端心跳（RFC3339） |
| `fileserver.scclabs.dev/enabled=true` | `Namespace` 标签 | 为每个可服务 PVC 自动创建 `FileServer/pvc-<claim>` |
| `fileserver.scclabs.dev/read-only: "true"` | PVC 注解 | 只读挂载 |
| `fileserver.scclabs.dev/subpath: <相对路径>` | PVC 注解 | 默认只暴露子目录（`volumeMounts[].subPath` 优先） |
| `fileserver.scclabs.dev/run-as-user` / `run-as-group` / `fs-group` | PVC 注解 | 覆盖 dufs 运行 UID/GID/`fsGroup`（`spec.pod.securityContext` 优先；多卷冲突时回退默认并产生 Warning Event） |
| `kubeport.scclabs.dev/expose-fileserver=false` | PVC 标签 | 退出自动发现与按 PVC 自动创建；显式列出仍可挂载 |
| `voltrash.scclabs.dev/trash=true` | PVC 标签 | [voltrash](https://github.com/scclabs/voltrash) 回收站中的卷，任何情况下都不挂载 |

## 卷的选择与挂载

解析顺序：

1. `volumeMounts` 中的每一项（同名只取第一个）；
2. `volumes` 中的每个 PVC（与前者重名的跳过）；
3. 两者都为空时自动发现：命名空间内所有未删除、`ReadWriteMany`、不在回收站、未设置 `expose-fileserver=false`、且匹配 `volumeSelector` 的 PVC。

安全与边界约束：

- 任何情况下带有 `voltrash.scclabs.dev/trash=true`（回收站中）或正在删除的 PVC 都必须跳过；显式列出但不存在/回收站/删除中的 PVC 会记录在 `status.skippedVolumes` 并触发 `VolumeSkipped` Event。
- 显式列出时不检查访问模式，由用户自行保证 PVC 可被多 Pod 挂载。
- `subPath` 必须是不含 `.`/`..` 段和反斜杠的相对路径，否则 `FileServer` 在准入阶段或调谐阶段（PVC 注解）进入 `Failed`（`InvalidSubPath`）并缩容到 `0`。

## 按 PVC 自动创建

```bash
kubectl label namespace my-project fileserver.scclabs.dev/enabled=true
```

`volume` 控制器为该命名空间内每个可服务 PVC（未删除、`ReadWriteMany`、不在回收站、未设置 `expose-fileserver=false`）维护 `FileServer/pvc-<claim>`：

- 以 Server-Side Apply 只管理 `ownerReferences`（控制者为 PVC）、`spec.volumes: [<claim>]` 与 `spec.authMode`（取 `config.fileServer.defaultAuthMode`），不覆盖客户端心跳或其他字段；
- 初始无心跳，保持 0 副本；写 `last-active` 心跳或启用 Activator 发请求即可唤醒；
- PVC 被删除、进入回收站、打上 `expose-fileserver=false`，或命名空间去掉标签时删除该实例；被手工删除时自动重建；
- 同名 `FileServer` 若不是由该 PVC 控制（如用户手建），算子不做任何改动。
