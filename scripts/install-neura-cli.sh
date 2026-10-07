#!/usr/bin/env bash
# Install the parent-owned CLI from an approved offline wheelhouse. No secrets.
set -euo pipefail
umask 077

die() { printf 'error: %s\n' "$*" >&2; exit 1; }
root="${HOME}/.local/share/code-telemetry/neura-cli"
bundle="${NEURA_CLI_BUNDLE:-}"
lock_sha="${NEURA_CLI_LOCK_SHA256:-}"
[[ -d "$bundle/wheels" && -f "$bundle/requirements.lock" ]] || die 'NEURA_CLI_BUNDLE must contain requirements.lock and wheels/ from the approved Neura release'
[[ "$lock_sha" =~ ^[0-9a-f]{64}$ ]] || die 'NEURA_CLI_LOCK_SHA256 must be the independently approved requirements.lock SHA256'
if command -v sha256sum >/dev/null; then
  actual="$(sha256sum "$bundle/requirements.lock")"
else
  actual="$(shasum -a 256 "$bundle/requirements.lock")"
fi
[[ "${actual%% *}" == "$lock_sha" ]] || die 'Neura CLI lock integrity check failed'
command -v uv >/dev/null || die 'install the approved uv 0.12.23 executable first; no system Python is required'
read -r uv_name uv_version _ <<< "$(uv --version)"
[[ "$uv_name" == uv && "$uv_version" == 0.12.23 ]] || die 'uv 0.12.23 is required for this managed CLI release'

release="$root/releases/$lock_sha"
mkdir -p "$release"
export UV_PYTHON_INSTALL_DIR="$release/python"
# uv pins and verifies the managed interpreter download; it stays in the service mount.
uv --no-config python install --no-bin 3.12.12
python_path="$(uv --no-config python find --no-project --managed-python --no-python-downloads 3.12.12)"
if [[ ! -f "$release/ready" ]]; then
  uv --no-config venv --no-project --allow-existing --python "$python_path" "$release/venv"
  uv --no-config pip install --python "$release/venv/bin/python" \
    --offline --no-index --find-links "$bundle/wheels" --require-hashes \
    --only-binary :all: --link-mode copy --exact --strict -r "$bundle/requirements.lock"
  [[ -x "$release/venv/bin/neura" ]] || die 'approved bundle does not provide the neura executable'
  # Help parsing is local only: never capture native state or contact a provider here.
  "$release/venv/bin/neura" sessions sync --help >/dev/null
  printf '%s\n' "$lock_sha" > "$release/ready"
fi
[[ -x "$release/venv/bin/neura" ]] || die 'managed CLI installation is incomplete'
[[ ! -e "$root/bin" || -L "$root/bin" ]] || die 'refusing to replace unmanaged CLI directory'
temporary="$root/.bin-$$"
trap 'rm -f "$temporary"' EXIT
ln -s "$release/venv/bin" "$temporary"
"$release/venv/bin/python" - "$temporary" "$root/bin" <<'PY'
import os
import sys
os.replace(sys.argv[1], sys.argv[2])
PY
printf '%s\n' '==> hash-pinned Neura CLI installed (Python managed by uv)'
