#!/usr/bin/env bash
# Install code-telemetry as a per-user systemd service.
set -euo pipefail

BIN_DIR="${HOME}/.local/bin"
CFG_DIR="${HOME}/.config/code-telemetry"
UNIT_DIR="${HOME}/.config/systemd/user"
BIN_PATH="${BIN_DIR}/code-telemetry"
CFG_PATH="${CFG_DIR}/config.json"
UNIT_PATH="${UNIT_DIR}/code-telemetry.service"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

log() { printf '%s\n' "$*"; }

mkdir -p "$BIN_DIR" "$CFG_DIR" "$UNIT_DIR"

log "==> building binary"
( cd "$REPO_ROOT" && go build -o bin/code-telemetry ./cmd/code-telemetry )
install -m 0755 "$REPO_ROOT/bin/code-telemetry" "$BIN_PATH"

if [[ ! -f "$CFG_PATH" ]]; then
  log "==> writing fresh config to $CFG_PATH"
  read -r -p "Neura base URL [https://neura.abhirupghosh.com]: " neura_url
  neura_url="${neura_url:-https://neura.abhirupghosh.com}"
  read -r -p "Neura API key: " api_key
  cat > "$CFG_PATH" <<EOF
{
  "neura_base_url": "${neura_url}",
  "api_key": "${api_key}",
  "upload_interval_seconds": 5,
  "max_batch_bytes": 4194304,
  "http_timeout_seconds": 30
}
EOF
  chmod 600 "$CFG_PATH"
fi

log "==> installing systemd user unit"
install -m 0644 "$REPO_ROOT/deploy/systemd/code-telemetry.service" "$UNIT_PATH"
systemctl --user daemon-reload
systemctl --user enable --now code-telemetry.service

log "done."
