# Aqua Agents Runtime

Aqua 生态通用执行底座，提供独立的 `sandbox-agent` 服务端、`runtime-client` Rust SDK 以及标准 `aqua-runtime` 容器镜像。

## 目录结构

- `sandbox-agent/`：`sandbox-agent` 服务端 Rust 工作区（端口 `2468`）
- `runtime-client/`：面向下游应用的独立 Rust 客户端 crate（零业务耦合）
- `runtime/`：通用容器镜像（`runtime/Dockerfile`）与 `/etc/aqua-runtime/entrypoint.d/*.sh` 启动扩展点

## 本地构建与校验

```bash
./scripts/ci.sh
```

## 构建通用 Runtime 镜像

```bash
docker build -f runtime/Dockerfile -t aqua-runtime:local .
```

派生镜像只需 `FROM ghcr.io/waterbabythe6th/aqua-runtime:<tag>`，并将初始化脚本放入 `/etc/aqua-runtime/entrypoint.d/`（按文件名顺序在 `sandbox-agent server` 启动前自动执行），无需覆写 `ENTRYPOINT`。

## 发布通道

- 推送到 `dev`：发布 `ghcr.io/waterbabythe6th/aqua-runtime:preview`
- 推送到 `main`：发布 `ghcr.io/waterbabythe6th/aqua-runtime:stable` 与 `:latest`
- 推送 `vX.Y.Z` / `vX.Y.Z-preview.N` tag：同步发布对应语义化版本镜像
