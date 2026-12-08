# AGENTS.md — fileserver 开发红线

架构、配置、CRD 与运维说明以 [README.md](./README.md) 及 [docs/](./docs/) 为唯一来源。本文件只列硬性规则。

1. **生成物不可手改**：`config/crd/bases/*`、`config/rbac/role.yaml`、`api/v1alpha1/zz_generated.*` 及 Chart 副本 `charts/fileserver/templates/crd.yaml`、`clusterrole.yaml`。改 `*_types.go` 或 RBAC 标记后运行 `make manifests generate sync-chart`，由 `make verify-generated` 校验。
2. **排除卷永不服务**：命中 `config.volumeFilter.denyLabels`（Chart 默认 `voltrash.scclabs.dev/trash=true`）或 `fileserver.scclabs.dev/exclude=true` 的 PVC 即使被显式列出也必须跳过；自动发现与虚拟实例还必须跳过 `config.volumeFilter.autoExcludeLabels`（Chart 默认 `kubeport.scclabs.dev/expose-fileserver=false`）与 `fileserver.scclabs.dev/auto-expose=false`，并遵守 `spec.volumeSelector`。源码不得硬编码第三方项目的标签。
3. **External 鉴权 fail-closed**：`authMode: External` 在没有 `externalAuth.verifyURL` 时必须进入 `Failed` 并由路由器返回 503，绝不放行；鉴权服务出错或超时同样 503。
4. **算子不创建 Gateway API 对象**：只经 Helm Chart 渲染的唯一 `HTTPRoute` 指向路由器 Service 暴露，不引入 Ingress，不依赖网关厂商 CRD。
5. **虚拟实例零对象**：`pvc-<claim>` 在被使用前不创建任何对象；凭据 Secret 惰性创建且属主为 PVC；同名显式 `FileServer` 优先。
6. **后端 Pod 隔离**：隔离后端 Pod 必须保持非 root 与只读根文件系统、校验路由器令牌，`networkPolicy.enabled` 时只允许路由器 Pod 访问。
7. **共享存储池只服务回绑卷**：仅当 PV 的 `claimRef` 回指该 PVC 时才可从共享池服务，且所有文件访问必须经过 `os.Root`。

提交前：

```bash
make manifests generate sync-chart fmt vet lint test helm-lint helm-template
```
