# AGENTS.md — fileserver 开发红线

架构、配置、CRD 与运维说明以 [README.md](./README.md) 及 [docs/](./docs/) 为唯一来源。本文件只列硬性规则。

1. **生成物不可手改**：`config/crd/bases/*`、`config/rbac/role.yaml`、`api/v1alpha1/zz_generated.*`。改 `*_types.go` 或 RBAC 标记后运行 `make manifests generate`，并同步 `charts/fileserver/templates/crd.yaml` 与 `clusterrole.yaml`。
2. **回收站卷永不挂载**：带 `voltrash.scclabs.dev/trash=true` 的 PVC 即使被显式列出也必须跳过；自动发现还必须跳过 `kubeport.scclabs.dev/expose-fileserver=false` 并遵守 `spec.volumeSelector`。
3. **External 鉴权 fail-closed**：`authMode: External` 在没有 `externalAuth.verifyURL` 或网关策略标签/注解时不得发布 `HTTPRoute`。
4. **只经 Gateway API 暴露**：只生成 `HTTPRoute`，不引入 Ingress；升级 `sigs.k8s.io/gateway-api` 时同步 `config/crd/gateway-api/`。
5. **按 PVC 实例只管理自有字段**：`pvc-<claim>` 只 SSA `ownerReferences`、`spec.volumes`、`spec.authMode`，不得覆盖客户端心跳，不得接管非 PVC 控制的同名对象。

提交前：

```bash
make manifests generate fmt vet lint test helm-lint helm-template
```
