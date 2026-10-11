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

# The daemon is sized for the version-two native-session transport
# (neura #444: disk-staged capture, encrypted presigned object
# uploads). Import names only: nothing is captured, read or sent.
"$release/venv/bin/python" -I -c 'from neura.sessions.capture import SpooledSnapshot, capture_spooled; from neura.sessions.envelope import encrypt_stream' 2>/dev/null \
  || die 'approved bundle predates the version-two native-session transport (neura #444); request a current Neura CLI release'

# The version-two CLI uploads only through /v2 routes, so the server must be
# deployed first. Unauthenticated, side-effect-free probe: a GET on the
# POST-only /v2/uploads route answers 405 once deployed and 404 before. No
# token is read or sent. Fails closed before the new CLI is activated.
config_path="${CODE_TELEMETRY_CONFIG:-$HOME/.config/code-telemetry/config.json}"
env_path="$HOME/.config/code-telemetry/env"
"$release/venv/bin/python" -I - "$config_path" "$env_path" <<'PY' || die 'Neura server compatibility check failed; deploy the version-two native-session server (neura #444) before this CLI'
import ipaddress
import json
import os
import re
import sys
import urllib.error
import urllib.request
from urllib.parse import urlsplit

config_path, env_path = sys.argv[1:]
# Same precedence as the daemon: environment override, enrolled service
# environment file, config.json, built-in default. Only this key is read.
url = os.environ.get("CODE_TELEMETRY_NEURA_URL", "")
if not url:
    try:
        with open(env_path, encoding="utf-8") as handle:
            for line in handle:
                match = re.match(r"\s*(?:export\s+)?CODE_TELEMETRY_NEURA_URL=(\S+)\s*$", line)
                if match:
                    url = match.group(1).strip("'\"")
    except OSError:
        pass
if not url:
    try:
        with open(config_path, encoding="utf-8") as handle:
            url = json.load(handle).get("neura_base_url") or ""
    except (OSError, ValueError, AttributeError):
        url = ""
url = (url or "https://api.neura.abhirupghosh.com").rstrip("/")
parts = urlsplit(url)
try:
    loopback = ipaddress.ip_address(parts.hostname or "").is_loopback
except ValueError:
    loopback = parts.hostname == "localhost"
if (
    parts.username is not None
    or parts.password is not None
    or parts.query
    or parts.fragment
    or not parts.hostname
    or not (parts.scheme == "https" or (parts.scheme == "http" and loopback))
):
    print("error: Neura base URL must be a credential-free HTTPS origin", file=sys.stderr)
    sys.exit(1)
origin = f"{parts.scheme}://{parts.netloc}"


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


# The CLI itself ignores proxy settings, so the probe does too.
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect)
request = urllib.request.Request(url + "/api/employee/sessions/v2/uploads", method="GET")
try:
    with opener.open(request, timeout=20) as response:
        status = response.status
except urllib.error.HTTPError as error:
    status = error.code
except (OSError, ValueError):
    print(f"error: could not reach {origin} to verify native-session v2 support", file=sys.stderr)
    sys.exit(1)
if status == 405:
    print(f"==> {origin} serves the native-session v2 transport")
    sys.exit(0)
if status == 404:
    print(f"error: {origin} does not serve the native-session v2 transport yet (HTTP 404)", file=sys.stderr)
else:
    print(f"error: unexpected HTTP {status} from {origin} while verifying native-session v2 support", file=sys.stderr)
sys.exit(1)
PY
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
