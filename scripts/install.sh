#!/usr/bin/env bash
# Install or upgrade code-telemetry as a per-user systemd or launchd service.
#
# Idempotent. Safe to re-run for upgrades. Supports two modes:
#
#   ./scripts/install.sh                  # interactive: prompts for config
#   ./scripts/install.sh --non-interactive  # bootstrap mode: defaults, no prompts
#
# Requires NEURA_CLI_BUNDLE and NEURA_CLI_LOCK_SHA256 for a Neura CLI
# release. Native-session shipping is mandatory, not an upload opt-in.
# Preserve existing personal enrollment; this script never saves new secrets.
set -euo pipefail
umask 077

OS="$(uname -s)"
case "$OS" in Linux|Darwin) ;; *) echo 'macOS/Linux only' >&2; exit 1 ;; esac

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
if [[ "$OS" == Darwin ]]; then UNIT_DIR="${HOME}/Library/LaunchAgents"; fi
BIN_PATH="${BIN_DIR}/code-telemetry"
CFG_PATH="${CFG_DIR}/config.json"
ENV_PATH="${CFG_DIR}/env"
UNIT_PATH="${UNIT_DIR}/code-telemetry.service"
if [[ "$OS" == Darwin ]]; then UNIT_PATH="${UNIT_DIR}/ai.neura.code-telemetry.plist"; fi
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
  case "$answer" in y|Y|yes|YES|Yes) return 0 ;; *) return 1 ;; esac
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

# Fail closed before replacing the daemon or enabling a service without its CLI.
bash "$REPO_ROOT/scripts/install-neura-cli.sh"

# ---------------------------------------------------------------------------
# 2. Build (skip if a prebuilt binary already exists at bin/code-telemetry)
# ---------------------------------------------------------------------------
mkdir -p "$BIN_DIR" "$CFG_DIR" "$UNIT_DIR" "$STATE_DIR" "$CACHE_DIR"

# The Neura CLI stages up to one 512 MiB native snapshot at a time in
# $STATE_DIR/native-spool. The daemon will not start it below 1 GiB free
# (sessions-health.json code disk_space_low); say so now rather than later.
spool_free_kib="$(df -Pk "$STATE_DIR" 2>/dev/null | awk 'NR == 2 { print $4 }')"
if [[ "$spool_free_kib" =~ ^[0-9]+$ ]] && (( spool_free_kib < 1048576 )); then
  warn "less than 1 GiB free under $STATE_DIR; native-session shipping pauses (disk_space_low) until space is freed."
fi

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
  neura_url="${CODE_TELEMETRY_NEURA_URL:-$neura_url}"
  [[ "$neura_url" =~ ^https?://[a-zA-Z0-9.:/_-]+$ ]] || die 'Neura base URL contains unsupported characters'
  if prompt_yes_no "Enable cwd-resolver?" "y"; then cwd_enabled="true"; else cwd_enabled="false"; fi
  # cwd_resolver.upload_enabled gates POST /api/telemetry/git-context only.
  # It never gates mandatory native-session shipping.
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
fi

if ! grep -Eq '^[[:space:]]*(export[[:space:]]+)?CODE_TELEMETRY_API_KEY=[^#[:space:]]+' "$ENV_PATH" 2>/dev/null \
  && ! grep -Eq '"api_key"[[:space:]]*:[[:space:]]*"[^"[:space:]]+' "$CFG_PATH"; then
  die 'No persisted enrollment found. Set CODE_TELEMETRY_API_KEY in ~/.config/code-telemetry/env or api_key in config.json; no credentials were saved and service was not enabled.'
fi

# ---------------------------------------------------------------------------
# 4. systemd unit
# ---------------------------------------------------------------------------
if [[ "$OS" == Darwin ]]; then
  log "==> installing launchd user agent"
  install -m 0755 "$REPO_ROOT/scripts/run-managed.sh" "$BIN_DIR/code-telemetry-run"
  "$HOME/.local/share/code-telemetry/neura-cli/bin/python" - "$REPO_ROOT/deploy/launchd/ai.neura.code-telemetry.plist" "$UNIT_PATH" "$HOME" <<'PY'
import plistlib
import sys
from pathlib import Path
source, destination, home = sys.argv[1:]
data = plistlib.loads(Path(source).read_bytes())
def expand(value):
    if isinstance(value, str):
        return value.replace("__HOME__", home)
    if isinstance(value, list):
        return [expand(item) for item in value]
    if isinstance(value, dict):
        return {key: expand(item) for key, item in value.items()}
    return value
Path(destination).write_bytes(plistlib.dumps(expand(data)))
PY
  chmod 600 "$UNIT_PATH"
  launchctl bootout "gui/$(id -u)/ai.neura.code-telemetry" 2>/dev/null || true
  launchctl bootstrap "gui/$(id -u)" "$UNIT_PATH"
  log 'tail logs in ~/.local/state/code-telemetry/daemon.log'
  exit 0
fi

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
