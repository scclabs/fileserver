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
```

### spec

| 字段 | 类型 | 说明 |
|---|---|---|
| `volumes` | `[]string` | 要挂载的 PVC 名，挂载到 `/<claim>` |
| `volumeMounts[]` | 列表（以 `name` 为键） | 精确挂载：`name`（必填，DNS 标签，即挂载路径段）、`claimName`（必填）、`subPath`、`readOnly` |
| `volumeSelector` | `LabelSelector` | 自动发现时按 PVC 标签过滤；设置了 `volumes` 或 `volumeMounts` 时忽略 |
| `authMode` | `Basic`（默认）/ `External` | 鉴权模式，见[架构与鉴权模式](architecture.md#鉴权模式) |
| `idleTimeout` | duration | 覆盖 `config.fileServer.idleTimeout` |

### status

| 字段 | 说明 |
|---|---|
| `phase` | `Idle`（0 副本）/ `Starting` / `Ready` / `Failed` |
| `url` | 对外地址；未发布或失败时为空 |
| `secret` | Basic 凭据 Secret 名；External 模式为空 |
| `volumes` | 当前挂载的路径名列表 |
| `lastActiveTime` | 观测到的最近活跃时间 |
| `conditions[type=Ready]` | `reason` 为阶段名或失败原因，见[排障](development.md#常见状态与处理) |

`kubectl get ffs` 显示 `Phase`、`URL`、`Last Active` 三列。

## 标签与注解约定

| 键 | 作用对象 | 含义 |
|---|---|---|
| `fileserver.scclabs.dev/last-active` | `FileServer` 注解 | 客户端心跳（RFC3339） |
| `fileserver.scclabs.dev/enabled=true` | `Namespace` 标签 | 为每个可服务 PVC 自动创建 `FileServer/pvc-<claim>` |
| `fileserver.scclabs.dev/read-only: "true"` | PVC 注解 | 只读挂载 |
| `fileserver.scclabs.dev/subpath: <相对路径>` | PVC 注解 | 默认只暴露子目录（`volumeMounts[].subPath` 优先） |
| `kubeport.scclabs.dev/expose-fileserver=false` | PVC 标签 | 退出自动发现与按 PVC 自动创建；显式列出仍可挂载 |
| `voltrash.scclabs.dev/trash=true` | PVC 标签 | [voltrash](https://github.com/scclabs/voltrash) 回收站中的卷，任何情况下都不挂载 |

## 卷的选择与挂载

解析顺序：

1. `volumeMounts` 中的每一项（同名只取第一个）；
2. `volumes` 中的每个 PVC（与前者重名的跳过）；
3. 两者都为空时自动发现：命名空间内所有未删除、`ReadWriteMany`、不在回收站、未设置 `expose-fileserver=false`、且匹配 `volumeSelector` 的 PVC。

安全与边界约束：

- 任何情况下带有 `voltrash.scclabs.dev/trash=true`（回收站中）或正在删除的 PVC 都必须跳过；显式列出但不存在的 PVC 静默忽略。
- 显式列出时不检查访问模式，由用户自行保证 PVC 可被多 Pod 挂载。
- `subPath` 必须是不含 `.`/`..` 段和反斜杠的相对路径，否则 `FileServer` 进入 `Failed`（`InvalidSubPath`）并缩容到 `0`。

## 按 PVC 自动创建

```bash
kubectl label namespace my-project fileserver.scclabs.dev/enabled=true
```

`volume` 控制器为该命名空间内每个可服务 PVC（未删除、`ReadWriteMany`、不在回收站、未设置 `expose-fileserver=false`）维护 `FileServer/pvc-<claim>`：

- 以 Server-Side Apply 只管理 `ownerReferences`（控制者为 PVC）、`spec.volumes: [<claim>]` 与 `spec.authMode`（取 `config.fileServer.defaultAuthMode`），不覆盖客户端心跳或其他字段；
- 初始无心跳，保持 0 副本；对其写 `last-active` 注解即可唤醒；
- PVC 被删除、进入回收站、打上 `expose-fileserver=false`，或命名空间去掉标签时删除该实例；被手工删除时自动重建；
- 同名 `FileServer` 若不是由该 PVC 控制（如用户手建），算子不做任何改动。
