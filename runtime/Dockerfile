FROM rust:1.88-bookworm AS sandbox-agent-builder

ARG SANDBOX_AGENT_VERSION=0.5.9-aqua.1
ARG DEBIAN_MIRROR=
ARG CARGO_MIRROR=

RUN if [ -n "${DEBIAN_MIRROR}" ]; then \
      sed -i "s|http://deb.debian.org/debian|${DEBIAN_MIRROR}|g" /etc/apt/sources.list.d/debian.sources; \
    fi && \
    apt-get update && \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      ca-certificates \
      git \
      libssl-dev \
      pkg-config && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY sandbox-agent ./sandbox-agent

RUN if [ -n "${CARGO_MIRROR}" ]; then \
      mkdir -p "${CARGO_HOME:-/usr/local/cargo}" && \
      printf '[source.crates-io]\nreplace-with = "mirror"\n[source.mirror]\nregistry = "%s"\n' "${CARGO_MIRROR}" > "${CARGO_HOME:-/usr/local/cargo}/config.toml"; \
    fi && \
    cd sandbox-agent && \
    SANDBOX_AGENT_SKIP_INSPECTOR=1 \
    SANDBOX_AGENT_VERSION="${SANDBOX_AGENT_VERSION}" \
    cargo build --release -p sandbox-agent --bin sandbox-agent && \
    cp target/release/sandbox-agent /usr/local/bin/sandbox-agent

FROM node:22-bookworm-slim

ARG INSTALL_AGY=0
ARG PREINSTALL_AGENTS=""
ARG DEBIAN_MIRROR=

RUN if [ -n "${DEBIAN_MIRROR}" ]; then \
      sed -i "s|http://deb.debian.org/debian|${DEBIAN_MIRROR}|g" /etc/apt/sources.list.d/debian.sources; \
    fi && \
    apt-get update && \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      bash \
      ca-certificates \
      curl \
      git \
      libssl3 \
      libstdc++6 \
      unzip && \
    rm -rf /var/lib/apt/lists/* && \
    if [ "${INSTALL_AGY}" = "1" ]; then \
      curl -fsSL https://antigravity.google/cli/install.sh | bash -s -- --dir /usr/local/bin; \
    fi

COPY --from=sandbox-agent-builder /usr/local/bin/sandbox-agent /usr/local/bin/sandbox-agent
COPY runtime/entrypoint.sh /usr/local/bin/aqua-runtime-entrypoint.sh

RUN chmod +x /usr/local/bin/aqua-runtime-entrypoint.sh && \
    mkdir -p /etc/aqua-runtime/entrypoint.d && \
    if [ -n "${PREINSTALL_AGENTS}" ]; then \
      mkdir -p /opt/aqua-agents/sandbox-agent/bin && \
      for agent in ${PREINSTALL_AGENTS}; do \
        XDG_DATA_HOME=/opt/aqua-agents sandbox-agent install-agent "${agent}"; \
      done && \
      rm -rf /root/.npm /root/.cache /tmp/*; \
    fi

ENV PATH="/root/.local/share/sandbox-agent/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

WORKDIR /workspace

EXPOSE 2468

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
  CMD sh -c 'if [ -n "${SANDBOX_AGENT_TOKEN:-}" ]; then curl -fsS -H "Authorization: Bearer ${SANDBOX_AGENT_TOKEN}" http://127.0.0.1:2468/v1/health; else curl -fsS http://127.0.0.1:2468/v1/health; fi' || exit 1

ENTRYPOINT ["/usr/local/bin/aqua-runtime-entrypoint.sh"]
