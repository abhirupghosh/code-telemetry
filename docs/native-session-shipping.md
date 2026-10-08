# Mandatory native-session shipping

The Go daemon always supervises `neura sessions sync --watch`. Existing
telemetry events continue on their original upload path. Native artifacts
are captured/validated/uploaded by the **parent-owned Neura CLI**, not by
this daemon. Enrichment flags do not gate native shipping.

## Deployment prerequisites

- macOS or Linux; personal Neura token belonging to a verified active
  employee. Shared/service tokens are not permitted by the session service.
- A Neura server with native-session routes and encryption configured by
  the release owner. The daemon neither provisions nor verifies that server.
- An approved platform-compatible CLI bundle: `requirements.lock` with
  exact versions and SHA256 hashes for **every** wheel dependency, and
  `wheels/` containing those wheels, including the package with the `neura`
  entry point. The package must implement `sessions sync --watch` and the
  counter protocol below. Neura owns the package and the release artifact.
- Independently approved `NEURA_CLI_LOCK_SHA256` for that lock file. Do not
  trust a digest merely supplied by the same untrusted download.
- Approved uv 0.12.23 executable. The installer installs/verifies a uv-managed
  Python 3.12.12 interpreter in its own managed directory; no system Python
  is assumed. Interpreter download needs network access. Package installation
  is offline, wheel-only and hash-required; no source builds or PyPI fallback.
- Existing secure personal service enrollment. This installer never stores
  a new token. Infisical remains the secret source; retain the enrolled service
  integration. Legacy config/env files remain readable for compatibility.

Install the CLI alone (does not start a daemon):

```sh
NEURA_CLI_BUNDLE=/absolute/path/to/approved/bundle \
NEURA_CLI_LOCK_SHA256=<approved-lock-sha256> bash scripts/install-neura-cli.sh
```

The managed executable is
`~/.local/share/code-telemetry/neura-cli/bin/neura`. Versions live under a
lock-hash release directory; its interpreter is inside that same tree so
systemd can expose it read-only. `CODE_TELEMETRY_NEURA_CLI` can identify
another **absolute** executable path for a managed deployment or disposable
fixture. It is not a disable switch; a bad path stays unhealthy and retries.
For systemd an alternate path/runtime must also be exposed read-only.

The child receives `NEURA_API_TOKEN` from daemon `APIKey` and `NEURA_API_URL`
from `NeuraBaseURL`. Neither goes in argv. Only HOME, PATH, TMPDIR, locale,
TLS certificate paths and the non-secret `CLAUDE_CONFIG_DIR`, `CODEX_HOME`
and `GROK_HOME` path selectors are inherited, plus `PYTHONUNBUFFERED=1`.
Unset or empty selectors retain the default `~/.claude`, `~/.codex` and
`~/.grok` roots. The Neura CLI still requires native roots to be absolute,
within HOME and free of symlinks; forwarding a selector does not bypass
those checks. Provider credential/configuration environment variables,
hooks and unrelated secrets are not forwarded. Child stderr and
unrecognized stdout are discarded, never logged or persisted. Generic
error codes intentionally omit child error bytes.

## Health and retry

Inspect `sessions-health.json` beside the configured daemon `state.json`,
and native-session entries in the existing daemon journal/log. `health.json`
still describes the existing event queue; do not confuse it with native sync.

| Code | Meaning |
|---|---|
| `starting`, `awaiting_report` | Process startup is not proof of shipping. |
| `cli_missing`, `start_failed`, `configuration_invalid` | Launch cannot succeed; retrying. |
| `sync_ok` | The last recognized poll had zero failures/omissions. |
| `omissions` | CLI reported skipped state; coverage is incomplete. |
| `shipping_failed` | CLI reported upload/capture failures. |
| `report_stale` | No recognized poll in two minutes; health cannot be asserted. |
| `watch_failed`, `watch_exited` | Watcher exited unexpectedly, even if exit code was zero. |
| `stopped` | Daemon stopped its transport; not shipping. |

Health includes `process`, `healthy`, `attempts`, `retry_seconds`,
`updated_at`, `last_report_at`, and last-poll `uploaded`/`skipped`/`failed`
counters. Files are bounded, mode 0600 and replaced atomically. Failed
health writes emit only `health_write_failed` to the daemon log.

Retries continue while the daemon runs, with exponential delays from five
seconds to five minutes. No permanent retry-exhaustion/false-success state
is used: missing CLI or shipping errors remain visible. A watcher surviving
one minute resets the launch delay. SIGTERM/SIGINT cancels supervision,
sends TERM to the child's process group, and escalates to KILL after two
seconds. Child exit/pipes are reaped before daemon return.

### CLI counter protocol

Each watch poll must print and flush one JSON line like:

```json
{"uploaded":2,"skipped":1,"failed":0}
```

All three fields must be nonnegative integers. Lines larger than 4096 bytes,
malformed objects and other output are ignored. Only these numeric counters
are retained; additional fields/native data/error details are never retained.
Polls should be more frequent than the two-minute health freshness limit.
The CLI worker agreed to this protocol; integrated verification remains the
parent's responsibility.

## Coverage and safety limits

Default CLI discovery covers its supported native Claude/Codex/Grok roots
and validated schemas. No promise of universal provider/version coverage is
made. Missing history, unsupported schemas, credential detection, dirty or
incomplete native state and inaccessible Git repositories must surface as
omissions/failures through the CLI. A successful zero-upload poll alone does
not prove any particular session exists or can be continued. The CLI owns
stable snapshot capture, exact Git binding, payload/file limits, rejection
of secrets/unsafe config, identity checks and upload auditing.

The Linux service keeps the upstream whole-HOME read-only bind for physical
Git-context resolution, plus explicit default native and managed CLI inputs.
All upstream `InaccessiblePaths=` credential exclusions remain in force;
only daemon state/cache are writable under HOME. Git metadata outside HOME
requires an approved read-only `BindReadOnlyPaths=` drop-in. Never unhide
credential stores or disable the sandbox to make a Git binding succeed. Native
snapshot shipping never uploads repository/worktree content; repositories
remain in Git. Custom telemetry source roots are **not** automatically
forwarded as arbitrary native CLI roots.

### Relocated native stores in systemd

Eligible relocated stores under HOME are already covered by its read-only
bind, unless hidden by the credential exclusions. Use an approved deployment
drop-in to set selectors and, when needed, add an explicit **read-only** mount.
For example,
`~/.config/systemd/user/code-telemetry.service.d/native-roots.conf` can contain:

```ini
[Service]
Environment=CLAUDE_CONFIG_DIR=%h/native/claude
Environment=CODEX_HOME=%h/native/codex
Environment=GROK_HOME=%h/native/grok
BindReadOnlyPaths=%h/native/claude %h/native/codex %h/native/grok
```

Use the actual existing, nonsymlink store paths under the employee's HOME,
and include only the providers being relocated. If selectors already come
from approved service enrollment, the drop-in only needs the corresponding
`BindReadOnlyPaths=` entries. These entries add to the unit's existing
read-only binds; do not reset them, remove credential exclusions, add writable
native store mounts or disable the sandbox. Git workspace/linked-worktree
metadata outside HOME still needs its own explicit read-only entries.
Apply and reload/restart the service only through the approved deployment
process. The shipped unit's sandbox remains unchanged.

Devin hosted continuation is not discovered by this local watcher. Its
explicit SAME-HOSTED-SESSION continuation needs the recipient-authorized
hosted path in Neura. This daemon never invokes provider resume commands,
modifies provider homes, or overwrites recipient checkouts.

Installing/upgrading an actual employee agent restarts its service. Do that
only through the approved deployment process; this implementation work did
not run installation, restart employee services or read production sessions.
