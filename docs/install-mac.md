# macOS managed installation

The daemon starts mandatory native-session shipping alongside its existing
Claude/Codex/Grok telemetry and optional Conductor enrichment. Follow
[native-session shipping](native-session-shipping.md) for release, token,
coverage and health requirements. Do not assume any arbitrary installed
Neura CLI supports the required watch protocol.

## Telemetry and native capture

Alongside native capture, the daemon ships transcript events, prompt history,
Codex SQLite logs, and memory/instruction metadata. Claude project/global
memory and Codex/Grok memory trees are watched without walking whole provider
homes; Grok `prompt_context.json` is also ingested. Git context resolves both
session cwd and touched paths by physical path while repositories exist.
The post-commit hook log ships to `/api/telemetry/commits` with acknowledged
offsets. See [git context](git-context-endpoint.md),
[commit-log shipping](commit-log.md), and [Conductor](conductor-reader.md).

Git-context upload defaults ON for new installs; its switch does not gate
mandatory native shipping. Telemetry queue backpressure and stall health
are separate from native health. An older backend may pause unsupported
enrichment uploads with backoff while preserving their backlog.

## Prerequisites

- Go 1.25+ / make for a source build, or an approved prebuilt Go binary.
- git, approved uv 0.12.23, approved Neura wheelhouse/lock digest.
- Existing enrolled personal Neura identity for the user service. Secrets
  remain in Infisical; installation creates no new credentials. Existing
  trusted local enrollment can still be consumed for compatibility.
- A logged-in macOS GUI user session for `launchctl bootstrap gui/$(id -u)`.

Do not modify, restart, vacuum or move Conductor.app or its database. The
existing enrichment reader remains read-only. No provider launch occurs
as part of installation; the installed service captures existing validated
native history automatically.

## Install / upgrade

After deployment approval, from the companion repository:

```sh
NEURA_CLI_BUNDLE=/absolute/path/to/approved/bundle \
NEURA_CLI_LOCK_SHA256=<approved-lock-sha256> bash scripts/install.sh
# Same release/enrollment requirements apply with --non-interactive.
```

The installer manages Python under
`~/.local/share/code-telemetry/neura-cli`, verifies the CLI bundle, installs
the Go binary and `code-telemetry-run` wrapper, and renders the launchd
template with this user's HOME using plistlib (no secrets in plist).
It preserves existing configuration and refuses to enable an unenrolled
service. The wrapper uses existing trusted `~/.config/code-telemetry/env`
when present and then execs the Go daemon. For an Infisical-only service
integration, deployment owners must supply the established credential
wrapper rather than write new tokens to plist/config files.

The agent is `~/Library/LaunchAgents/ai.neura.code-telemetry.plist`.
Upgrades unload/reload **only** that user agent. launchd starts it at login,
restarts failures with a ten-second throttle, and gives controlled stop
twenty seconds. The Go daemon supervises native transport continuously.

## Operate

```sh
launchctl print "gui/$(id -u)/ai.neura.code-telemetry"
tail -f ~/.local/state/code-telemetry/daemon.log
cat ~/.local/state/code-telemetry/health.json
cat ~/.local/state/code-telemetry/sessions-health.json
```

Always check native health separately from launchd process status. Unknown,
stale or skipped/failed polls are not successful session shipping. Default
roots are in the employee's own HOME; custom telemetry roots do not change
the native CLI allowlist. No hosted Devin discovery is done locally.

## Uninstall

```sh
bash scripts/uninstall.sh
```

Uninstallation stops/removes only the user agent, Go binary and wrapper.
Provider histories and Conductor are untouched. Configuration/state are
preserved unless explicitly purged. The managed CLI/runtime remains under
`~/.local/share/code-telemetry/neura-cli`; remove it separately only after
confirming it is not needed. No other provider runtime is uninstalled.
