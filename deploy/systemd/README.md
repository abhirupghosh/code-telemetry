# systemd (user) unit

The `code-telemetry.service` unit runs the daemon as a per-user systemd
service. No root required.

Native-session shipping is mandatory and supervised by the Go daemon.
Process status alone is not native shipping health; inspect
`~/.local/state/code-telemetry/sessions-health.json` separately from the
existing queue health. See [shipping prerequisites](../../docs/native-session-shipping.md).

## Install + enable

```sh
# From the repo root:
NEURA_CLI_BUNDLE=/absolute/path/to/approved/bundle \
NEURA_CLI_LOCK_SHA256=<approved-lock-sha256> ./scripts/install.sh

# Or by hand:
# First install the approved CLI bundle and complete personal service enrollment.
mkdir -p ~/.config/systemd/user
cp deploy/systemd/code-telemetry.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now code-telemetry.service
```

## Tail logs

```sh
journalctl --user -u code-telemetry.service -f
# or, only since last boot:
journalctl --user -u code-telemetry.service --since today
```

## Upgrade

```sh
systemctl --user stop code-telemetry.service
# rebuild + drop the new binary into ~/.local/bin/code-telemetry
make build && cp bin/code-telemetry ~/.local/bin/
# or simply re-run the installer — it stops, replaces, and restarts:
./scripts/install.sh --non-interactive
systemctl --user start code-telemetry.service
systemctl --user status --no-pager code-telemetry.service
```

## Uninstall

```sh
./scripts/uninstall.sh
# or manually:
systemctl --user disable --now code-telemetry.service
rm ~/.config/systemd/user/code-telemetry.service
rm ~/.local/bin/code-telemetry
systemctl --user daemon-reload
# config + state preserved at ~/.config/code-telemetry and
# ~/.local/state/code-telemetry — delete by hand if you want them gone.
```

## Requirements

**Minimum systemd version: 247** (released December 2020).

Supported distros: Ubuntu 22.04+, Debian 12+, Fedora 35+, RHEL 9+, Arch
(rolling). Older distros are unsupported — the sandboxing relies on
`ProtectHome=tmpfs` combined with `BindReadOnlyPaths=` / `BindPaths=`, and on
systemd < 247 those bind mounts don't reliably re-expose paths under a
read-only or tmpfs'd `/home`. See "Sandboxing model" below.

## What's hardened

The unit applies a deliberately conservative set of restrictions:

| Knob | Why |
|---|---|
| `Restart=on-failure` + `RestartSec=10s` | Recovers from transient failures without thrashing. |
| `StartLimitBurst=5` + `StartLimitIntervalSec=120` | Stops a crash loop from spinning forever; systemd backs off after 5 failures in 2 min. |
| `MemoryHigh=200M` / `MemoryMax=400M` | The daemon should sit well under 50 MB; these are upper-bound guardrails. |
| `LimitNOFILE=8192` | Plenty for tailing dozens of transcript files concurrently. |
| `ProtectSystem=strict` + `ProtectHome=tmpfs` + `Bind(ReadOnly)?Paths=...` | See "Sandboxing model" below. |
| `NoNewPrivileges=true` | Cannot gain privileges via setuid binaries. |
| `PrivateTmp=true` | Private `/tmp` namespace. |
| `EnvironmentFile=-...` (leading `-`) | Legacy enrolled env file is optional; daemon still requires a personal API key from its enrolled configuration/service environment. |
| `KillMode=mixed`, `TimeoutStopSec=25s` | Main process stops the sync child gracefully; systemd kills leftover cgroup processes on timeout. |

## Sandboxing model

We used to use `ProtectHome=read-only` and rely on `ReadWritePaths=` to punch
holes for the state and cache dirs. That combination is flaky on systemd < 247
— first-boot fails with `EROFS` on some laptops because `ReadWritePaths=`
doesn't always re-mount sub-paths rw under a read-only `$HOME`.

The current approach: mount a tmpfs over `/home` (so nothing under `$HOME` is
visible to the daemon by default) and explicitly bind-mount the few paths it
needs. The relevant block from the unit:

```ini
ProtectHome=tmpfs

# Read-only inputs: transcript sources + config.
BindReadOnlyPaths=-%h/.claude -%h/.codex -%h/.grok %h/.config/code-telemetry
BindReadOnlyPaths=%h/.local/bin %h/.local/share/code-telemetry
BindReadOnlyPaths=-%h/code -%h/repos

# Read-write outputs: durable state DB + cache.
BindPaths=%h/.local/state/code-telemetry %h/.cache/code-telemetry

ReadWritePaths=%t
```

- `%h/.claude` — Claude Code transcript JSONL files (read).
- `%h/.codex` — Codex CLI session DB + JSONL (read).
- `%h/.grok` — Grok native histories (read).
- `%h/.local/bin` — Go binary (read/execute).
- `%h/.local/share/code-telemetry` — CLI and managed Python runtime (read/execute).
- `%h/code`, `%h/repos` — default repository/worktree Git metadata roots (read).
  The `-` prefix makes absent provider/workspace paths optional. Other roots
  and linked worktree Git metadata need an explicit **read-only** drop-in;
  inaccessible Git bindings are omissions, never fabricated commits.
- `%h/.config/code-telemetry` — `config.json` + optional `env` file (read).
- `%h/.local/state/code-telemetry` — the daemon's SQLite state DB (write).
- `%h/.cache/code-telemetry` — Codex SQLite snapshots + scratch (write).
- `%t` (`$XDG_RUNTIME_DIR`) — writable in case the daemon ever needs a socket.

The read-write bind paths **must exist before the unit starts**, or the bind
mount fails and the unit refuses to start. `scripts/install.sh` creates both
directories with `mkdir -p` before installing the unit file, so a fresh install
is fine. If you write the unit by hand, run:

```sh
mkdir -p ~/.local/state/code-telemetry ~/.cache/code-telemetry
```

## Debugging a failed unit

```sh
# Current state + last few log lines.
systemctl --user status code-telemetry.service

# Deeper log dive (last 100 lines, no pager).
journalctl --user -u code-telemetry.service -n 100 --no-pager

# If you suspect a sandbox issue specifically, this surfaces mount errors:
journalctl --user -u code-telemetry.service -n 200 --no-pager | grep -iE 'mount|EROFS|namespace|sandbox'
```

Common failures and fixes:

- `Failed to set up mount namespacing: ... No such file or directory` —
  one of the `BindPaths=` directories doesn't exist. Run the `mkdir -p`
  command above.
- `Failed to set up mount namespacing: ... Read-only file system` — check
  the supported systemd version and required mounts; upgrade the distro
  rather than disabling the sandbox.
- `code-telemetry: No such file or directory` — the binary isn't at
  `~/.local/bin/code-telemetry`. Re-run `./scripts/install.sh`.

## Testing the sandbox in dev

Spin up a transient unit with the same bind options and try to write where
you shouldn't be able to:

```sh
# Same Bind* options as the real unit, but a shell instead of the daemon.
systemd-run --user --pty --unit=code-telemetry-test \
  -p ProtectSystem=strict \
  -p ProtectHome=tmpfs \
  -p BindReadOnlyPaths="-$HOME/.claude -$HOME/.codex -$HOME/.grok $HOME/.config/code-telemetry $HOME/.local/bin $HOME/.local/share/code-telemetry -$HOME/code -$HOME/repos" \
  -p BindPaths="$HOME/.local/state/code-telemetry $HOME/.cache/code-telemetry" \
  bash

# Inside the shell:
ls ~/.claude                                      # should work (read-only)
touch ~/.claude/should-fail                       # should fail: EROFS
touch ~/.local/state/code-telemetry/should-work   # should succeed
ls ~/Documents                                    # should fail or be empty (tmpfs)
exit
```

If `touch ~/.local/state/code-telemetry/should-work` fails with `EROFS` or
`ENOENT`, the bind mount didn't take — check your systemd version
(`systemctl --version`) and that the target dir exists on the host.

## Config

The daemon reads `~/.config/code-telemetry/config.json` (path overridable via
`$CODE_TELEMETRY_CONFIG`, which the unit sets explicitly). Secrets like
`CODE_TELEMETRY_API_KEY` live in `~/.config/code-telemetry/env` so the JSON
config can stay shareable. This remains a legacy enrollment compatibility
path, not a new secret-provisioning mechanism. New credentials belong in
Infisical through the existing approved personal service integration; the
installer never prompts for or saves a new API token.

See the top-level README for the full config schema.
