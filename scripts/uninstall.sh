#!/usr/bin/env bash
# Uninstall code-telemetry. Removes the binary and platform user service; preserves
# config and state by default (delete manually if you want them gone).
#
#   ./scripts/uninstall.sh                # interactive
#   ./scripts/uninstall.sh --non-interactive  # never prompts; keeps config/state
#   ./scripts/uninstall.sh --purge        # also remove config + state (no prompts)
set -euo pipefail

NON_INTERACTIVE=0
PURGE=0
for arg in "$@"; do
  case "$arg" in
    --non-interactive) NON_INTERACTIVE=1 ;;
    --purge) PURGE=1; NON_INTERACTIVE=1 ;;
    -h|--help)
      sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'
      exit 0 ;;
    *) echo "unknown flag: $arg" >&2; exit 2 ;;
  esac
done

BIN_PATH="${HOME}/.local/bin/code-telemetry"
CFG_DIR="${HOME}/.config/code-telemetry"
UNIT_PATH="${HOME}/.config/systemd/user/code-telemetry.service"
if [[ "$(uname -s)" == Darwin ]]; then
  UNIT_PATH="${HOME}/Library/LaunchAgents/ai.neura.code-telemetry.plist"
fi
STATE_DIR="${XDG_STATE_HOME:-${HOME}/.local/state}/code-telemetry"

log() { printf '%s\n' "$*"; }

prompt_yes_no() {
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

log "==> stopping service"
if [[ "$(uname -s)" == Darwin ]]; then
  launchctl bootout "gui/$(id -u)/ai.neura.code-telemetry" 2>/dev/null || true
elif command -v systemctl >/dev/null && systemctl --user >/dev/null 2>&1; then
  systemctl --user disable --now code-telemetry.service 2>/dev/null || true
else
  log "    systemctl --user unavailable, skipping"
fi

if [[ -f "$UNIT_PATH" ]]; then
  log "==> removing $UNIT_PATH"
  rm -f "$UNIT_PATH"
fi
if [[ -x "$BIN_PATH" ]]; then
  log "==> removing $BIN_PATH"
  rm -f "$BIN_PATH"
fi
if [[ -f "$HOME/.local/bin/code-telemetry-run" ]]; then
  rm -f "$HOME/.local/bin/code-telemetry-run"
fi

if command -v systemctl >/dev/null && systemctl --user >/dev/null 2>&1; then
  systemctl --user daemon-reload
fi

if [[ $PURGE -eq 1 ]] || prompt_yes_no "Remove config dir $CFG_DIR?" "n"; then
  rm -rf "$CFG_DIR"
  log "    removed $CFG_DIR"
else
  log "    kept $CFG_DIR"
fi

# Native bytes the CLI was staging when the service stopped are transient
# copies, never state worth keeping: remove them even when state is kept.
rm -rf "$STATE_DIR/native-spool"

if [[ $PURGE -eq 1 ]] || prompt_yes_no "Remove state dir $STATE_DIR?" "n"; then
  rm -rf "$STATE_DIR"
  log "    removed $STATE_DIR"
else
  log "    kept $STATE_DIR"
fi

log "done."
