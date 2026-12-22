#!/bin/bash
# Runs as whichever user owns the workspace's files, which has no account in this image.
set -euo pipefail
umask 077
cp /etc/passwd /tmp/passwd
printf 't3:x:%s:%s:T3 Code:%s:/bin/bash\n' "$(id -u)" "$(id -g)" "$HOME" >> /tmp/passwd
export LD_PRELOAD=libnss_wrapper.so NSS_WRAPPER_PASSWD=/tmp/passwd NSS_WRAPPER_GROUP=/etc/group
mkdir -p "$HOME" "$T3CODE_HOME" "$CLAUDE_CONFIG_DIR" "$CODEX_SQLITE_HOME" /state/workspaces
cd /state/workspaces
exec t3 serve --host 127.0.0.1 --port 3773
