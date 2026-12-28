# 设计方案：统一 HTTP + JSON 文件 API 与 Agent CLI

> 本文记录 `fileserver` 面向 **Web 控制台 UI** 与 **AI Agent（通过 `kubectl ffs`）** 双场景的架构演进方案（保持通用开源项目定位，不耦合第三方平台标签与逻辑）。

## 1. 设计目标与原则

1. **同一数据面服务两类消费者**：
   - **人（Web 控制台）**：通过标准 HTTPS + JSON API 实现 PVC 浏览、容量查看、预览/区间下载、单文件与目录上传、大文件断点续传、多选打包下载、目录管理；`fileserver` 自身保留极简只读 HTML 索引作为开源直链兜底。
   - **Agent（`kubectl ffs` CLI）**：无需创建临时 Pod 或 `kubectl cp`，直接用 `kubectl ffs ls/stat/search/cat/put/cp/mkdir/mv/rm/release` 管理 PVC 文件，支持 `--json` 与稳定机器退出码。
2. **移除 WebDAV，收敛为原生 HTTP 二进制流 + JSON 控制面**：
   - 文件字节流始终走原生 HTTP Body（读支持 `Range` 与 `sendfile(2)`，写支持原子临时文件 `Rename` 与无状态分片续传）；目录列表、元数据、操作结果与错误体统一为 JSON。
   - 彻底移除 `golang.org/x/net/webdav` 与单副本内存锁，消除多副本锁冲突（`412`）与 XML 协议负担。
3. **URL 路径即资源路径**：
   - 所有操作均作用在目标资源路径 `/<mount>/<relpath>`（或单卷 `mountAtRoot` 下的 `/<relpath>`），通过 `?op=...` 区分控制操作，使 `External` forward-auth 仅凭 `X-Forwarded-Uri` 即可实施子路径级鉴权。
4. **守住安全与极简边界**：
   - 单 `HTTPRoute`、排除卷永不服务、`External` 鉴权 fail-closed、虚拟实例零对象、后端 Pod 非 root + 只读根文件系统 + `NetworkPolicy`、`os.Root` 沙箱与共享池 PV `claimRef` 双向 UID 校验全部不变。
   - 移除冗余的 PVC 注解心跳唤醒控制器（`VirtualWakeReconciler`），统一由路由器首个 HTTP 请求透明唤醒。

## 2. HTTP + JSON File API 契约

### 2.1 只读操作（`accessMode=ro`）

| 操作 | 方法与路径 | 说明 |
|---|---|---|
| 列目录（JSON） | `GET /<dir>/?format=json`（兼容 `?json`） | 支持 `limit`（默认 200，上限 1000）、`cursor`、`sort=name\|size\|mtime`、`order=asc\|desc`；返回 `{path, entries[], truncated, nextCursor}` |
| 下载 / 预览文件 | `GET /<file>`、`HEAD /<file>` | 支持 `Range`、`If-None-Match`、`If-Modified-Since`、`?download=1`；强制 `nosniff` 与 `Content-Security-Policy: default-src 'none'; sandbox` |
| 元数据与卷容量 | `GET /<path>?op=stat[&checksum=sha256]` | 返回文件/目录属性、`etag`、可选 `sha256`（受 1 GiB 上限保护）及通过 `Fstatfs` 获取的卷容量 `fs.{totalBytes,freeBytes,availBytes}` |
| 递归搜索 | `GET /<dir>/?q=<keyword\|glob>&format=json` | 支持子串与通配符（`*`、`?`、`[]`），支持 `limit`/`cursor` 分页与 `truncated` 标记 |
| 目录打包下载 | `GET /<dir>/?op=archive&archive=zip\|tar.gz`（兼容 `?zip`） | 流式打包下载 |
| 多选打包下载 | `POST /<dir>/?op=archive&archive=zip\|tar.gz` | Body `{"paths":[...]}`（相对 `<dir>`，最多 1000 项），路由器识别为只读请求 `ro` |

### 2.2 写与管理操作（`accessMode=rw`）

| 操作 | 方法与路径 | 说明 |
|---|---|---|
| 单文件上传 | `PUT /<file>[?mkdirs=1]` | 支持 `X-File-Mode`（仅 `0000`–`0777`）、`X-Checksum-SHA256`（不符返 `422`）、`If-Match`/`If-None-Match`（不符返 `412`）；临时文件 + 原子 `Rename` |
| 创建目录 | `POST /<dir>?op=mkdir[&parents=1]` | 默认幂等递归建父目录 |
| 移动 / 复制 | `POST /<src>?op=move\|copy[&overwrite=1&mkdirs=1]` | Header `X-Destination`（或 JSON `destination`），同挂载内执行；`copy` 覆盖已有目标需 `allowDelete` |
| 修改权限 | `PATCH /<file>?op=chmod` | JSON `{"mode":"0755"}`，仅允许常规文件普通权限位（剥离 setuid/setgid/sticky） |
| 追加写入 | `PATCH /<file>?op=append[&mkdirs=1]` | 支持 `If-Match` 与 `X-Expected-Offset`（不符返 `409 OFFSET_MISMATCH` 含 `currentOffset`） |
| 删除 | `DELETE /<path>[?recursive=1]` | 删除非空目录必须显式传 `recursive=1`，否则返 `409 DIR_NOT_EMPTY` |
| 流式归档解压 | `POST /<dir>/?op=extract&archive=tar\|tar.gz\|zip` | 支持 `strip`、`overwrite`、`preserveMode`；全程经 `os.Root`，严格拦截路径穿越、隐藏文件、特殊文件、越界符号链接及文件数/字节/深度超限（`413`） |
| 分片断点续传 | `POST ?op=upload-init` → `PUT ?op=upload-part&id=&offset=` → `GET ?op=upload-status&id=` → `POST ?op=upload-complete&id=` / `DELETE ?op=upload-abort&id=` | 会话落盘在同卷隐藏目录 `.fileserve-uploads/<id>/`，多副本路由器天然无状态共享，支持每片 SHA-256 校验与错误回滚截断、完成时原子 `Rename`、过期会话惰性清理 |
| 显式释放后端 | `POST /?op=release[&force=1]` | 仅作用于 `IsolatedPod`，无在途请求时立即删除后端 Pod 释放卷锁（有在途请求返 `409 BUSY`） |

### 2.3 统一错误体与状态码

所有 API 错误返回 `{"error":{"code":"...","message":"..."}}`（不泄露宿主机路径）：`400 INVALID_ARGUMENT`、`401 UNAUTHORIZED`、`403 FORBIDDEN`、`404 NOT_FOUND`、`409 ALREADY_EXISTS|DIR_NOT_EMPTY|OFFSET_MISMATCH|VOLUME_IN_USE|BUSY`、`412 PRECONDITION_FAILED`、`413 LIMIT_EXCEEDED|FILE_TOO_LARGE`、`422 CHECKSUM_MISMATCH`、`429 RATE_LIMITED`、`503`/`504`（含 `Retry-After`）、`507 INSUFFICIENT_STORAGE`（`ENOSPC`/`EDQUOT`）。

## 3. 平台与数据面增强

- **精细化 CORS（`config.cors`）**：支持 `allowedOrigins`（精确来源或单级通配符子域 `https://*.example.com`）、`allowCredentials: true`（校验不得与 `*` 或空列表并用）以及完整允许头（含 `X-Api-Key`、`X-Destination`、`X-File-Mode`、`X-Checksum-SHA256`、`X-Expected-Offset`）。
- **共享池路径前缀剥离（`config.dataPlane.sharedPools[].stripPathPrefix`）**：兼容 CephFS CSI 等在 `volumeAttributes` 中写入绝对路径（如 `/volumes/csi/csi-vol-xxx/...`）的驱动；未配置时仍严格拒绝绝对路径。
- **`Path` 模式集群内路由（`config.gateway.internalHosts`）与代理鉴权头**：Chart 在 `Path` 模式下默认注入 `internalHosts: ["*"]`，使集群内 Service 直连、`kubectl port-forward` 与 Kubernetes API Server Service Proxy 开箱可用；经 `apiserver-proxy` 转发时 `kubectl-ffs` 通过 `X-Fileserver-Authorization` 传递文件服务凭据，避免与 kubeconfig 鉴权冲突或被 API Server 剥离。
- **RWO PVC 安全协作**：虚拟实例仅在 PVC 显式标注 `fileserver.scclabs.dev/allow-rwo: "true"` 时纳入 RWO 卷；拉起 `IsolatedPod` 前通过非缓存 `APIReader` 预检同命名空间活跃 Pod，若已被占用立即返回 `409 VOLUME_IN_USE`；配合 `POST /?op=release` 实现传完即放锁。
- **原生 `Kubernetes` 鉴权模式（`authMode: Kubernetes`）**：验证 `Authorization: Bearer <token>` 的 `TokenReview` + 对各挂载 PVC 的 `SubjectAccessReview`（读查 `get`、写查 `update`），短 TTL 缓存并 fail-closed。

## 4. `kubectl-ffs` CLI（面向 Agent 与开发者）

- **目标解析**：支持 `ffs/<name>`、`pvc/<claim>` 及裸名称 `<name>`（优先匹配显式 `FileServer`，否则自动匹配同名可服务 PVC 的虚拟实例）。
- **三级连接通道（`--transport auto|gateway|service|apiserver-proxy`）**：集群内优先直连路由器 `Service`；集群外优先走 `Gateway` HTTPS；无网关时可经 `kube-apiserver` Service Proxy 穿透（需 `Path` 模式）。
- **完整命令集**：`ls`、`stat`、`search`、`cat`（支持 `--offset`/`--length`/`--tail`）、`put`（支持 stdin、`--mode`、`--sha256`、`--if-match`）、`append`（支持 `--expected-offset`）、`chmod`、`cp`（单文件自动分片续传且支持跨进程断点恢复，目录自动流式 `tar.gz` 传输，支持 `--release`）、`mkdir`、`mv`、`rm`、`release` 及既有管理命令 `list`/`wake`/`suspend`/`resume`/`creds`/`open`。
- **机器退出码**：`0` 成功、`1` 通用错误、`2` 参数错误、`3` 鉴权失败、`4` 不存在、`5` 冲突/占用、`6` 空间不足、`7` 启动超时/暂不可用。
