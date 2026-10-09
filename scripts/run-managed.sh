#!/usr/bin/env bash
# launchd has no EnvironmentFile; preserve the existing enrolled personal identity.
set -euo pipefail
export CODE_TELEMETRY_CONFIG="${CODE_TELEMETRY_CONFIG:-$HOME/.config/code-telemetry/config.json}"
if [[ -f "$HOME/.config/code-telemetry/env" ]]; then
  set -a
  # This is the trusted enrollment file, never native/session content.
  # shellcheck source=/dev/null
  source "$HOME/.config/code-telemetry/env"
  set +a
fi
exec "$HOME/.local/bin/code-telemetry"
