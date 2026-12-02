# fileserver — 开发与 Agent 指南

`fileserver` 是按需将命名空间内 `ReadWriteMany` PVC 通过 [dufs](https://github.com/sigoden/dufs) 暴露为 HTTPS / WebDAV 文件服务的 Kubernetes 算子（API Group：`fileserver.scclabs.dev/v1alpha1`，`FileServer` / `ffs`），经 Gateway API `HTTPRoute` 对外发布，可按 PVC 自动创建独立实例，并支持闲置自动缩容至 0。

## 项目结构

```
cmd/                           Manager 入口
api/v1alpha1/                  FileServer CRD Schema、常量与 zz_generated.deepcopy.go
internal/controller/           FileServerReconciler（Deployment/Service/HTTPRoute/Secret 调谐与访问日志活跃度探测）、VolumeReconciler（按 PVC 自动创建 FileServer）
config/                        Kustomize CRD、RBAC 与示例清单
charts/fileserver/             Helm Chart（将 values.config 渲染为 ConfigMap）
```

## 核心开发规则

- **严禁手动修改自动生成文件**：`config/crd/bases/*`、`config/rbac/role.yaml`、`api/v1alpha1/zz_generated.*`。修改 `*_types.go` 或 RBAC 标记后运行 `make manifests generate` 并同步更新 Chart CRD/RBAC。
- **回收站卷约束**：所有带 voltrash 标签 `voltrash.scclabs.dev/trash=true` 的 PVC 必须跳过挂载；自动发现还必须跳过带 `kubeport.scclabs.dev/expose-fileserver=false` 标签的卷，并遵守 `spec.volumeSelector` 的标签过滤（显式 `volumes`/`volumeMounts` 不受影响）。
- **闲置缩容与外部鉴权**：支持 `fileserver.scclabs.dev/last-active` 心跳注解与 `dufs` 访问日志判定闲置缩容至 `0` 副本，并通过 ConfigMap（`POD_NAMESPACE` / `--config-namespace`）热加载 Gateway 路由配置。
- **对外暴露**：只生成 Gateway API `HTTPRoute`（不再支持 Ingress）；envtest 所需的 HTTPRoute CRD 位于 `config/crd/gateway-api/`，升级 `sigs.k8s.io/gateway-api` 时同步复制。
- **按 PVC 实例**：命名空间带 `fileserver.scclabs.dev/enabled=true` 时为每个可服务 RWX PVC 维护 `FileServer/pvc-<claim>`；非 `default` 实例使用独立 Secret `fileserver-credentials-<name>`。

## 常用校验命令

```bash
make manifests generate fmt vet  # 生成清单与格式化检查
make lint                        # 运行 golangci-lint
make test                        # 运行 envtest 集成测试
make helm-lint helm-template     # 校验并渲染 Helm Chart
```
