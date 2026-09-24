#!/usr/bin/env bash
# Install or upgrade code-telemetry as a per-user systemd service.
#
# Idempotent. Safe to re-run for upgrades. Supports two modes:
#
#   ./scripts/install.sh                  # interactive: prompts for config
#   ./scripts/install.sh --non-interactive  # bootstrap mode: defaults, no prompts
#
# In --non-interactive mode the script will NOT prompt for an API key and will
# leave upload disabled by default; the developer enables it later by editing
# ~/.config/code-telemetry/env and ~/.config/code-telemetry/config.json.
set -euo pipefail

NON_INTERACTIVE=0
for arg in "$@"; do
  case "$arg" in
    --non-interactive) NON_INTERACTIVE=1 ;;
    -h|--help)
      sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'
      exit 0 ;;
    *) echo "unknown flag: $arg" >&2; exit 2 ;;
  esac
done

BIN_DIR="${HOME}/.local/bin"
CFG_DIR="${HOME}/.config/code-telemetry"
UNIT_DIR="${HOME}/.config/systemd/user"
BIN_PATH="${BIN_DIR}/code-telemetry"
CFG_PATH="${CFG_DIR}/config.json"
ENV_PATH="${CFG_DIR}/env"
UNIT_PATH="${UNIT_DIR}/code-telemetry.service"
STATE_DIR="${XDG_STATE_HOME:-${HOME}/.local/state}/code-telemetry"
CACHE_DIR="${HOME}/.cache/code-telemetry"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

log()  { printf '%s\n' "$*"; }
warn() { printf 'warning: %s\n' "$*" >&2; }
die()  { printf 'error: %s\n' "$*" >&2; exit 1; }

prompt() {
  # $1 = prompt text  $2 = default value
  local p="$1" def="${2:-}" answer
  if [[ $NON_INTERACTIVE -eq 1 ]]; then
    printf '%s\n' "$def"
    return 0
  fi
  if [[ -n "$def" ]]; then
    read -r -p "$p [$def]: " answer </dev/tty || answer=""
  else
    read -r -p "$p: " answer </dev/tty || answer=""
  fi
  printf '%s\n' "${answer:-$def}"
}

prompt_yes_no() {
  # $1 = prompt  $2 = default (y|n)
  local p="$1" def="${2:-n}" answer
  if [[ $NON_INTERACTIVE -eq 1 ]]; then
    [[ "$def" == "y" ]] && return 0 || return 1
  fi
  local hint
  [[ "$def" == "y" ]] && hint="[Y/n]" || hint="[y/N]"
  read -r -p "$p $hint: " answer </dev/tty || answer=""
  answer="${answer:-$def}"
  [[ "${answer,,}" == "y" || "${answer,,}" == "yes" ]]
}

prompt_secret() {
  # Read a secret silently. Empty result means "skip".
  local p="$1" answer
  if [[ $NON_INTERACTIVE -eq 1 ]]; then
    printf ''
    return 0
  fi
  read -r -s -p "$p: " answer </dev/tty || answer=""
  printf '\n' >&2
  printf '%s\n' "$answer"
}

# ---------------------------------------------------------------------------
# 1. Detect existing install
# ---------------------------------------------------------------------------
existing=""
if [[ -x "$BIN_PATH" ]]; then
  existing_version="$("$BIN_PATH" --version 2>/dev/null || true)"
  existing="${existing_version:-unknown}"
  log "==> existing install detected"
  log "    binary:  $BIN_PATH ($existing)"
  [[ -f "$CFG_PATH"  ]] && log "    config:  $CFG_PATH"
  [[ -f "$UNIT_PATH" ]] && log "    unit:    $UNIT_PATH"
  if [[ $NON_INTERACTIVE -eq 0 ]]; then
    if ! prompt_yes_no "Upgrade in place?" "y"; then
      log "aborted by user."
      exit 0
    fi
  else
    log "    (non-interactive: upgrading in place)"
  fi
fi

# ---------------------------------------------------------------------------
# 2. Build (skip if a prebuilt binary already exists at bin/code-telemetry)
# ---------------------------------------------------------------------------
mkdir -p "$BIN_DIR" "$CFG_DIR" "$UNIT_DIR" "$STATE_DIR" "$CACHE_DIR"

if [[ -x "$REPO_ROOT/bin/code-telemetry" ]]; then
  log "==> using prebuilt binary at $REPO_ROOT/bin/code-telemetry"
else
  log "==> building binary"
  if ! command -v make >/dev/null; then
    die "make not installed — install build-essential or run 'go build' manually"
  fi
  ( cd "$REPO_ROOT" && make build )
fi
install -m 0755 "$REPO_ROOT/bin/code-telemetry" "$BIN_PATH"
log "    installed $BIN_PATH"

# Snapshot detection for later sqlite warning.
if ! command -v sqlite3 >/dev/null; then
  warn "sqlite3 not on PATH — Codex SQLite snapshots will fall back to a raw copy."
  log  "    install with: sudo apt install sqlite3   (Ubuntu/Debian)"
  log  "                  brew install sqlite        (macOS)"
fi

# ---------------------------------------------------------------------------
# 3. Config — only write a fresh config if none exists
# ---------------------------------------------------------------------------
if [[ -f "$CFG_PATH" ]]; then
  log "==> keeping existing config at $CFG_PATH"
else
  log "==> writing fresh config to $CFG_PATH"
  neura_url="$(prompt 'Neura base URL' 'https://api.neura.abhirupghosh.com')"
  api_key="$(prompt_secret 'Neura API key (leave empty to configure later)')"
  cwd_enabled_default="true"
  if prompt_yes_no "Enable cwd-resolver?" "y"; then cwd_enabled="true"; else cwd_enabled="false"; fi
  # cwd_resolver.upload_enabled gates POST /api/telemetry/git-context only.
  # Default ON: an older backend answers 404 and the daemon pauses upload
  # with back-off (backlog kept), so there is no harm in enabling it early.
  if prompt_yes_no "Upload repo (git) context to Neura?" "y"; then
    upload_enabled="true"
  else
    upload_enabled="false"
  fi

  umask 077
  cat > "$CFG_PATH" <<EOF
{
  "neura_base_url": "${neura_url}",
  "upload_interval_seconds": 5,
  "max_batch_bytes": 4194304,
  "max_buffered_bytes": 67108864,
  "max_buffered_events": 100000,
  "http_timeout_seconds": 30,
  "snapshot_interval_seconds": 86400,
  "cwd_resolver": {
    "enabled": ${cwd_enabled},
    "ttl_hours": 6,
    "backfill_minutes": 15,
    "git_timeout_seconds": 5,
    "upload_enabled": ${upload_enabled}
  }
}
EOF
  chmod 600 "$CFG_PATH"
  log "    wrote $CFG_PATH (mode 0600)"
  if [[ -n "$api_key" ]]; then
    cat > "$ENV_PATH" <<EOF
CODE_TELEMETRY_API_KEY=${api_key}
EOF
    chmod 600 "$ENV_PATH"
    log "    wrote $ENV_PATH (mode 0600)"
  else
    log "    no API key entered — set CODE_TELEMETRY_API_KEY in $ENV_PATH before enabling uploads."
    # Still seed an empty env file so the systemd EnvironmentFile= line has something to read.
    if [[ ! -f "$ENV_PATH" ]]; then
      cat > "$ENV_PATH" <<EOF
# Add Neura credentials here, then restart the service:
#   systemctl --user restart code-telemetry.service
# CODE_TELEMETRY_API_KEY=...
EOF
      chmod 600 "$ENV_PATH"
    fi
  fi
  cwd_enabled_default="${cwd_enabled}"  # silence shellcheck about unused var
  : "$cwd_enabled_default"
fi

# ---------------------------------------------------------------------------
# 4. systemd unit
# ---------------------------------------------------------------------------
log "==> installing systemd user unit"
install -m 0644 "$REPO_ROOT/deploy/systemd/code-telemetry.service" "$UNIT_PATH"

if command -v systemctl >/dev/null && systemctl --user >/dev/null 2>&1; then
  # `enable --now` is a no-op for a service that is ALREADY running, which
  # means an upgrade would keep the old unit's settings (e.g. the old
  # MemoryHigh=) until the next manual restart. Enable, then restart
  # explicitly — `restart` also starts an inactive unit, so this covers the
  # fresh-install case too.
  if systemctl --user daemon-reload &&
    systemctl --user enable code-telemetry.service 2>/dev/null &&
    systemctl --user restart code-telemetry.service 2>/dev/null; then
    log ""
    log "==> service status"
    systemctl --user --no-pager status code-telemetry.service || true
    log ""
    log "tail logs with:"
    log "    journalctl --user -u code-telemetry.service -f"
  else
    warn "systemctl could not enable the unit (likely a sandboxed or non-default HOME)."
    log "    enable later with: systemctl --user daemon-reload && systemctl --user enable --now code-telemetry.service"
  fi
else
  warn "systemctl --user not available in this environment — unit file installed but not enabled."
  log "    enable later with: systemctl --user daemon-reload && systemctl --user enable --now code-telemetry.service"
fi

log ""
log "done."
