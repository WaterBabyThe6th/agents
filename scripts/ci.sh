#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

if ! command -v cargo >/dev/null 2>&1 && [ -d "$HOME/.cargo/bin" ]; then
  export PATH="$HOME/.cargo/bin:$PATH"
fi

echo "==> [1/5] 运行发布通道脚本测试"
node --test scripts/resolve-release-channel.test.mjs

echo "==> [2/5] 检查 runtime-client 格式"
(cd runtime-client && cargo fmt --all -- --check)

echo "==> [3/5] 执行 runtime-client Clippy 严格检查"
(cd runtime-client && cargo clippy --all-targets -- -D warnings)

echo "==> [4/5] 运行 runtime-client 单元测试"
(cd runtime-client && cargo test)

echo "==> [5/5] 校验 sandbox-agent 编译与核心单测"
(cd sandbox-agent && SANDBOX_AGENT_SKIP_INSPECTOR=1 cargo build -p sandbox-agent --bin sandbox-agent)
(cd sandbox-agent && SANDBOX_AGENT_SKIP_INSPECTOR=1 cargo test -p sandbox-agent-agent-credentials -p sandbox-agent-agent-management -p sandbox-agent-error)

echo "==> 全部 CI 检查已通过"
