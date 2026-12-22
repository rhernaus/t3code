FROM node:24.20.0-bookworm-slim@sha256:ba849c60be29959425b8734d57b8b4b7d56f98edd9504c9af091d5281095a71e
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates curl git git-lfs jq libnss-wrapper openssh-client procps python3 ripgrep tini \
    && rm -rf /var/lib/apt/lists/*
RUN npm install -g --no-audit --no-fund @anthropic-ai/claude-code@2.1.353 @openai/codex@0.179.0 \
    && npm cache clean --force
# Not in /state: a save must run on another machine.
RUN curl -fsSLo /usr/local/bin/cloudflared https://github.com/cloudflare/cloudflared/releases/download/2026.10.4/cloudflared-linux-amd64 \
    && echo "ae5e8add7884b0531d66bbca4570d1de491ff6da51e4ebe7eb160cdf241d9e42  /usr/local/bin/cloudflared" | sha256sum -c - \
    && chmod 755 /usr/local/bin/cloudflared
ADD t3.tar.gz /opt
RUN ln -s /opt/t3-*/t3 /usr/local/bin/t3 && install -d -m 1777 /state
ENV HOME=/tmp/home SHELL=/bin/bash T3CODE_HOME=/state/t3 T3CODE_CLOUDFLARED_PATH=/usr/local/bin/cloudflared \
    CLAUDE_CONFIG_DIR=/state/claude CODEX_HOME=/state/codex CODEX_SQLITE_HOME=/state/codex/sqlite \
    DISABLE_AUTOUPDATER=1
COPY --chmod=755 start.sh /usr/local/bin/start-workspace
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/start-workspace"]
