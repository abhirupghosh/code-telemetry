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
| `StartLimitBurst=5` + `StartLimitIntervalSec=120` (in **`[Unit]`**) | Stops a crash loop from spinning forever; systemd backs off after 5 failures in 2 min. These are unit-scoped directives — under `[Service]`, systemd 255 logs `Unknown key name 'StartLimitIntervalSec' in section 'Service', ignoring` and the limit never applies. |
| `MemoryHigh=1152M` / `MemoryMax=1536M` | The cgroup holds the daemon **and** its Neura CLI child. 512 MiB is the daemon's share (above its backlog ceiling, `max_buffered_bytes`, 64 MiB by default, about 250 MiB projected peak RSS); 640 MiB is the CLI's (version-two capture of a 64 MiB artifact peaks at 300-530 MiB). See "Memory ceilings" below. |
| `OOMPolicy=continue` | An OOM kill of the CLI child (made the preferred victim via `oom_score_adj`) leaves the daemon running; `sessions-health.json` shows `watch_killed` and the child is relaunched. The default (`stop`) would stop the whole unit. |
| `LimitNOFILE=8192` | Plenty for tailing dozens of transcript files concurrently. |
| `ProtectSystem=strict` + `ProtectHome=tmpfs` + `Bind(ReadOnly)?Paths=...` | See "Sandboxing model" below. |
| `NoNewPrivileges=true` | Cannot gain privileges via setuid binaries. |
| `PrivateTmp=true` | Private `/tmp` namespace. The Neura CLI does **not** stage there (it is often tmpfs, charged to the memory cgroup); it stages in `~/.local/state/code-telemetry/native-spool`. |
| `EnvironmentFile=-...` (leading `-`) | Legacy enrolled env file is optional; daemon still requires a personal API key from its enrolled configuration/service environment. |
| `KillMode=mixed`, `TimeoutStopSec=25s` | Main process stops the sync child gracefully; systemd kills leftover cgroup processes on timeout. |

## Memory ceilings

Two ceilings govern the daemon's memory, and they have to be read together:

| Ceiling | Where | Effect |
|---|---|---|
| `max_buffered_bytes` / `max_buffered_events` | `~/.config/code-telemetry/config.json` | The daemon's own backpressure threshold. When the flush buffer would exceed it, the incoming push is shed and the watcher re-parses that byte range on its next tick. No data loss — just delayed delivery. |
| `MemoryHigh=` / `MemoryMax=` | this unit | The cgroup ceiling, shared by the daemon and the Neura CLI child. Past `MemoryHigh` the kernel throttles every process in the unit; past `MemoryMax` one is OOM-killed (the CLI child first). |

**The app-level cap must sit comfortably below `MemoryHigh`.** If it doesn't,
the kernel starts throttling before the daemon ever sheds: the drain goroutine
stalls, the buffer never empties, and the process parks in `futex_wait` with
`flush_failures: 0` and `status: "ok"` in `health.json`. That is the
2026-09-24 devbox-1 failure — silent for 19 days.

The daemon's share of the shipped ceiling is `GOMEMLIMIT=400MiB` plus
112 MiB of non-heap RSS (the former 512M ceiling), roughly 2x headroom over
its projected peak RSS. The arithmetic is documented on
`config.DefaultMaxBufferedBytes`, and
`internal/config.TestBufferCapFitsUnderUnitMemoryHigh` parses this unit file
and fails the build if the two ever drift apart again.

The Neura CLI child adds its own budget. With the version-two transport
(neura #444: 64 MiB per artifact, 512 MiB per snapshot) its bytes
are staged on disk, but capture still JSON-parses one whole artifact: on
synthetic 62 MiB sessions it peaked at 300-530 MiB RSS. The unit budgets
640 MiB for it, so `MemoryHigh=1152M`;
`internal/config.TestNativeCLIFitsUnderUnitMemoryHigh` enforces
`GOMEMLIMIT + 112 MiB + 640 MiB <= MemoryHigh`. Re-measure if the CLI's
per-artifact cap changes.

If you raise `max_buffered_bytes`, raise `MemoryHigh=` / `MemoryMax=` in the
same change (a drop-in at
`~/.config/systemd/user/code-telemetry.service.d/memory.conf` works too):

```ini
[Service]
MemoryHigh=2048M
MemoryMax=2560M
```

## Is it stalled?

```sh
cat ~/.local/state/code-telemetry/health.json
```

`updated_at` is a heartbeat — the drain loop rewrites it every flush interval
even when there is nothing to ship. Read it like this:

- `updated_at` is stale (older than a few flush intervals) → the drain
  goroutine is gone. Restart the unit and check the journal.
- `status: "stalled"` → the loop is alive but nothing has shipped for
  `12 x upload_interval_seconds` while events are buffered. `last_error` says
  why. Usually a dead network, an expired token, or memory pressure.
- `status: "degraded"` → the last upload failed but retries are still running.
- `status: "ok"` → shipping normally (or idle with an empty buffer).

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
BindReadOnlyPaths=%h

# Read-write outputs: durable state DB + cache.
BindPaths=%h/.local/state/code-telemetry %h/.cache/code-telemetry

ReadWritePaths=%t
```

- `%h/.claude` — Claude Code transcript JSONL files (read).
- `%h/.codex` — Codex CLI session DB + JSONL (read).
- `%h/.grok` — Grok native histories (read).
- `%h/.local/bin` — Go binary (read/execute).
- `%h/.local/share/code-telemetry` — CLI and managed Python runtime (read/execute).
- `%h` — whole-HOME read-only view for physical Git-context and native bindings.
  All unit `InaccessiblePaths=` credential exclusions still apply. The `-`
  prefix makes absent provider paths optional. Git metadata outside HOME
  needs an approved **read-only** drop-in. Without one, a repository the
  sandbox hides looks like a missing directory to the CLI, so the session
  uploads labeled `NO REPOSITORY STATE` (no Git binding, never a fabricated
  commit) rather than with its exact commit. Never remove credential exclusions.
- `%h/.config/code-telemetry` — `config.json` + optional `env` file (read).
- `%h/.local/state/code-telemetry`: the daemon's SQLite state DB and health
  files, plus `native-spool/`, the Neura CLI's private (0700) staging area for
  at most one native snapshot (up to 512 MiB) in flight (write). The daemon
  empties it before each launch and after each exit and keeps 1 GiB free on
  that filesystem.
- `%h/.cache/code-telemetry` — Codex SQLite snapshots + scratch (write).
- `%t` (`$XDG_RUNTIME_DIR`) — writable in case the daemon ever needs a socket.

The version-two native transport needed **no** sandbox relaxation: the spool
is inside the existing state bind, and the unit has no address-family or IP
restrictions, so the CLI already reaches the Neura API and the presigned
object-storage host (Cloudflare R2) over HTTPS. The CLI ignores proxy
environment for both. If a site drop-in adds `IPAddressDeny=` or
`RestrictAddressFamilies=`, it must still allow outbound 443 to both hosts.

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
  -p BindReadOnlyPaths="$HOME -$HOME/.claude -$HOME/.codex -$HOME/.grok $HOME/.config/code-telemetry $HOME/.local/bin $HOME/.local/share/code-telemetry" \
  -p InaccessiblePaths="-$HOME/.ssh -$HOME/.aws -$HOME/.gnupg -$HOME/.azure -$HOME/.kube -$HOME/.docker -$HOME/.config/gh -$HOME/.config/gcloud -$HOME/.password-store -$HOME/.netrc -$HOME/.git-credentials -$HOME/.pgpass" \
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
