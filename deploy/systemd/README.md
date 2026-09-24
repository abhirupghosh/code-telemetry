# systemd (user) unit

The `code-telemetry.service` unit runs the daemon as a per-user systemd
service. No root required.

## Install + enable

```sh
# From the repo root:
./scripts/install.sh

# Or by hand:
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
| `MemoryHigh=512M` / `MemoryMax=768M` | Must sit **above** the daemon's own backlog ceiling (`max_buffered_bytes`, 64 MiB by default ≈ 250 MiB projected peak RSS). If the app-level cap were higher, the kernel would throttle the process before the daemon could shed — see "Memory ceilings" below. |
| `LimitNOFILE=8192` | Plenty for tailing dozens of transcript files concurrently. |
| `ProtectSystem=strict` + `ProtectHome=tmpfs` + `Bind(ReadOnly)?Paths=...` | See "Sandboxing model" below. |
| `NoNewPrivileges=true` | Cannot gain privileges via setuid binaries. |
| `PrivateTmp=true` | Private `/tmp` namespace. |
| `EnvironmentFile=-...` (leading `-`) | Env file is optional — daemon starts even if it's missing. |

## Memory ceilings

Two ceilings govern the daemon's memory, and they have to be read together:

| Ceiling | Where | Effect |
|---|---|---|
| `max_buffered_bytes` / `max_buffered_events` | `~/.config/code-telemetry/config.json` | The daemon's own backpressure threshold. When the flush buffer would exceed it, the incoming push is shed and the watcher re-parses that byte range on its next tick. No data loss — just delayed delivery. |
| `MemoryHigh=` / `MemoryMax=` | this unit | The cgroup ceiling. Past `MemoryHigh` the kernel throttles the process; past `MemoryMax` it is OOM-killed. |

**The app-level cap must sit comfortably below `MemoryHigh`.** If it doesn't,
the kernel starts throttling before the daemon ever sheds: the drain goroutine
stalls, the buffer never empties, and the process parks in `futex_wait` with
`flush_failures: 0` and `status: "ok"` in `health.json`. That is the
2026-09-24 devbox-1 failure — silent for 19 days.

The shipped defaults (64 MiB cap, 512M/768M unit) leave roughly 2x headroom
over the projected peak RSS. The arithmetic is documented on
`config.DefaultMaxBufferedBytes`, and
`internal/config.TestBufferCapFitsUnderUnitMemoryHigh` parses this unit file
and fails the build if the two ever drift apart again.

If you raise `max_buffered_bytes`, raise `MemoryHigh=` / `MemoryMax=` in the
same change (a drop-in at
`~/.config/systemd/user/code-telemetry.service.d/memory.conf` works too):

```ini
[Service]
MemoryHigh=1536M
MemoryMax=2048M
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
BindReadOnlyPaths=%h/.claude %h/.codex %h/.config/code-telemetry

# Read-write outputs: durable state DB + cache.
BindPaths=%h/.local/state/code-telemetry %h/.cache/code-telemetry

ReadWritePaths=%t
```

- `%h/.claude` — Claude Code transcript JSONL files (read).
- `%h/.codex` — Codex CLI session DB + JSONL (read).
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
- `Failed to set up mount namespacing: ... Read-only file system` — you're
  on systemd < 247. Upgrade your distro or, as a stopgap, remove
  `ProtectHome=tmpfs` and revert to `ProtectHome=read-only` (accepting the
  reliability regression).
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
  -p BindReadOnlyPaths="$HOME/.claude $HOME/.codex $HOME/.config/code-telemetry" \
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
config can stay shareable.

See the top-level README for the full config schema.
