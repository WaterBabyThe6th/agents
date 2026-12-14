#!/usr/bin/env sh
set -eu

mkdir -p /root/.local/share/sandbox-agent/bin/agent_processes

link_preinstalled_dir() {
  base_dir="$1"
  [ -d "$base_dir" ] || return 0
  for f in "$base_dir"/*; do
    [ -e "$f" ] || continue
    b="$(basename "$f")"
    [ "$b" = "agent_processes" ] && continue
    [ -e "/root/.local/share/sandbox-agent/bin/$b" ] || ln -s "$f" "/root/.local/share/sandbox-agent/bin/$b"
  done
  if [ -d "$base_dir/agent_processes" ]; then
    for f in "$base_dir/agent_processes"/*; do
      [ -e "$f" ] || continue
      b="$(basename "$f")"
      [ -e "/root/.local/share/sandbox-agent/bin/agent_processes/$b" ] || ln -s "$f" "/root/.local/share/sandbox-agent/bin/agent_processes/$b"
    done
  fi
}

link_preinstalled_dir /opt/aqua-agents/sandbox-agent/bin
link_preinstalled_dir /opt/aquabot-agents/sandbox-agent/bin

if [ -d /etc/aqua-runtime/entrypoint.d ]; then
  for script in /etc/aqua-runtime/entrypoint.d/*.sh; do
    [ -f "$script" ] || continue
    if [ -x "$script" ]; then
      "$script"
    else
      sh "$script"
    fi
  done
fi

if [ "$#" -gt 0 ]; then
  exec "$@"
fi

if [ -n "${SANDBOX_AGENT_TOKEN:-}" ]; then
  exec sandbox-agent server --token "$SANDBOX_AGENT_TOKEN" --host 0.0.0.0 --port 2468
else
  exec sandbox-agent server --no-token --host 0.0.0.0 --port 2468
fi
