# AGENTS.md

- 除非用户明确要求不新建 worktree，否则每次开始工作前都应基于 `origin/dev` 新建一个 worktree，并在新的 worktree 中开展工作。

## 定位与边界

- 本仓库是 Aqua 生态的**通用执行运行时底座**，只包含三类通用资产：
  - `sandbox-agent/`：独立运行的 Agent 执行服务端（监听端口 `2468`）。
  - `runtime-client/`：零业务依赖的 Rust HTTP/SSE 客户端 crate，供 `aquabot`、`aquawork` 等下游应用直接复用。
  - `runtime/`：通用 `aqua-runtime` 容器镜像定义与 `/etc/aqua-runtime/entrypoint.d/*.sh` 通用启动扩展点。
- **严禁**在本公开仓库中写入任何内部私有工具、公司内网域名、业务平台耦合逻辑。

## 分支与发布约定

- **`dev`（Preview 通道）**：日常开发与集成分支；推送到 `dev` 自动发布 `ghcr.io/waterbabythe6th/aqua-runtime:preview` 镜像。
- **`main`（Stable 通道）**：稳定发布分支；推送到 `main` 自动发布 `:stable` 与 `:latest` 镜像；未经用户明确要求，禁止直接向 `main` 合入或推送。
- **同步规则**：发稳定版时将 `dev` 合入 `main`（并按需打 `vX.Y.Z` tag）；若在 `main` 上做紧急 hotfix，完成后立即回合到 `dev`。

## 唯一校验入口

- 提交或交付前统一运行 `./scripts/ci.sh`。
