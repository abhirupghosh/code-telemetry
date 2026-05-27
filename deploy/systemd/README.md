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

## What's hardened

The unit applies a deliberately conservative set of restrictions:

| Knob | Value | Why |
|---|---|---|
| `Restart=on-failure` + `RestartSec=10s` | Recovers from transient failures without thrashing. |
| `StartLimitBurst=5` + `StartLimitIntervalSec=120` | Stops a crash loop from spinning forever; systemd backs off after 5 failures in 2 min. |
| `MemoryHigh=200M` / `MemoryMax=400M` | The daemon should sit well under 50 MB; these are upper-bound guardrails. |
| `LimitNOFILE=8192` | Plenty for tailing dozens of transcript files concurrently. |
| `ProtectSystem=strict` + `ProtectHome=read-only` + `ReadWritePaths=...` | The daemon reads `~/.claude` and `~/.codex` (no writes) and writes only to its state + cache dirs. |
| `NoNewPrivileges=true` | Cannot gain privileges via setuid binaries. |
| `PrivateTmp=true` | Private `/tmp` namespace. |
| `EnvironmentFile=-...` (leading `-`) | Env file is optional — daemon starts even if it's missing. |

## Config

The daemon reads `~/.config/code-telemetry/config.json` (path overridable via
`$CODE_TELEMETRY_CONFIG`, which the unit sets explicitly). Secrets like
`CODE_TELEMETRY_API_KEY` live in `~/.config/code-telemetry/env` so the JSON
config can stay shareable.

See the top-level README for the full config schema.
