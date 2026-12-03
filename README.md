# code-telemetry

`code-telemetry` is a per-user Go daemon for Linux and macOS that watches local AI coding-agent transcripts (Claude Code, Codex, and Grok), resolves local git repository context while working directories still exist on disk, and uploads parsed events to a Neura server with byte-offset idempotency.

Coding-agent transcripts are written locally and often reference ephemeral worktrees or directories that disappear after a session ends. Running `code-telemetry` in the background keeps session history, git metadata, and commit attribution synced incrementally without replaying already-acknowledged bytes across restarts or walking heavy provider cache directories.

## What it does

- **Transcript and memory shipping (`POST /api/telemetry/events`)**: tails Claude Code, Codex, and Grok JSONL transcripts, top-level prompt history files, JSON sidecar snapshots (including Grok `prompt_context.json`), generated memory markdown files, and Codex Desktop subagent spawn edges. Offsets are persisted per `(source, path, inode)` so restarts do not re-ship and file rotations or truncations reset cleanly.
- **Git context resolution (`POST /api/telemetry/git-context`)**: extracts each session's `cwd` and tool-touched file paths, resolves the local git toplevel, remote URL, branch, commit SHA, and worktree status while the directory exists on disk, and uploads deduplicated batches. See [docs/git-context-endpoint.md](docs/git-context-endpoint.md).
- **Git commit log shipping (`POST /api/telemetry/commits`)**: tails `~/.neura/commit-log.jsonl` (when written by a post-commit hook) and ships validated commit attribution records. See [docs/commit-log.md](docs/commit-log.md).
- **Mandatory native-session shipping**: supervises `neura sessions sync --watch` using the same personal Neura identity, tracking its health independently from the telemetry event queue. See [docs/native-session-shipping.md](docs/native-session-shipping.md).
- **Device heartbeat (`POST /api/telemetry/devices/register`)**: registers `(hostname, os, daemon_version)` on startup and refreshes every 5 minutes.
- **Optional local readers**:
  - **Conductor metadata (macOS only)**: read-only poller for Conductor.app's local SQLite database (auto-disabled on Linux or when absent; upload defaults to `false`). See [docs/conductor-reader.md](docs/conductor-reader.md).
  - **Agent Mesh (`mesh.enabled`, off by default)**: reports live local Claude Code and T3 Code sessions (filtered by `mesh.repo_owner_allowlist`) to `/api/agent-mesh/hosts/report` and polls the host inbox.

```text
~/.claude/projects/**   \
~/.codex/sessions/**     +--> fsnotify watcher --> parser --> flush queue --> POST /api/telemetry/events
~/.grok/sessions/**     /         |
~/.neura/commit-log.jsonl         +--> cwdresolver (git probe) -------------> POST /api/telemetry/git-context
  |                               +--> commitlog tailer --------------------> POST /api/telemetry/commits
  v
~/.local/state/code-telemetry/    (state.json, cwd-context.json, health.json, sessions-health.json)
neura sessions sync --watch  ---> native-spool/ (0700) --------------------> Neura native-session v2 API
```

## Privacy and data handling

`code-telemetry` reads local coding-agent files from your machine. Specifically:

### What it collects and sends

| Data | Local source | Sent to |
| --- | --- | --- |
| Transcripts and history | `~/.claude/projects/**/*.jsonl`, `~/.claude/history.jsonl`, `~/.codex/sessions/**/*.jsonl`, `~/.codex/history.jsonl`, `~/.codex/session_index.jsonl`, `~/.grok/sessions/**` (plus `prompt_context.json`, `summary.json`, `state.json`, `meta.json`) | `POST /api/telemetry/events` (each JSONL line preserved as `payload` with a SHA-256 `idempotency_key`) |
| Generated memory files | `~/.claude/projects/<project>/memory/*.md`, `~/.claude/memory/`, `~/.codex/memories/*.md`, `~/.grok/memory/**/*.md`; `~/.codex/memories_1.sqlite` (stat only, never opened, WAL ignored) | `POST /api/telemetry/events` (markdown bodies up to 64 KiB; larger files send size and SHA-256 only; SQLite store sends size/mtime only) |
| Codex subagent links | `~/.codex/state_5.sqlite` (`thread_spawn_edges`, read-only) | `POST /api/telemetry/events` (`subagent_spawn`) |
| Git context | Session `cwd` and tool-call file paths probed with read-only `git` commands | `POST /api/telemetry/git-context` (`root_path`, `observed_path`, `remote_url`, `branch`, `commit`, `is_worktree`, `main_repo_path`) |
| Commit attribution | `~/.neura/commit-log.jsonl` (if present) | `POST /api/telemetry/commits` (`sha`, `remote_url`, `branch`, `cwd`, `committed_at`, `tool`, `session_id`) |
| Device metadata | `hostname`, OS, daemon version | `POST /api/telemetry/devices/register` |
| Native snapshots | Provider native state captured by `neura sessions sync --watch` | Configured Neura server and presigned object-storage URLs returned by it |

### What it excludes and how it isolates access

- **Skipped provider data**: heavy and non-transcript directories (`tool-results`, `terminal`, `compaction*`, `file-history`, `backups`, `cache`, `downloads`, `plugins`, `bundled`, `node_modules`, `.git`, `memtrace`, `worktrees`, `relocations`) and files (`rewind_points.jsonl`, `prompt_history.jsonl`, `updates.jsonl`, `system_prompt.txt`, `plan.md`, `plan.json`, dotfiles, `*.lock`) are never walked or uploaded.
- **No repository file uploads**: repository and worktree source files are never uploaded (only transcripts, memory markdown up to 64 KiB, and git metadata).
- **Credential scrubbing and safe probing**: userinfo is stripped from git remote URLs before writing state or sending; commit-log lines whose remote URL still contains credentials are dropped; git probing refuses `/tmp`, `/var/tmp`, `/dev/shm` (and `/private/*`), world-writable directories not owned by you, and `.git` directories not owned by you. Both `git` and the supervised `neura` CLI run with allowlisted, scrubbed environments.
- **Linux systemd sandbox**: [deploy/systemd/code-telemetry.service](deploy/systemd/code-telemetry.service) runs with `ProtectSystem=strict`, `ProtectHome=tmpfs`, a read-only home bind, explicit read-write binds for state and cache only, and `InaccessiblePaths=` hiding `~/.ssh`, `~/.aws`, `~/.gnupg`, `~/.azure`, `~/.kube`, `~/.docker`, `~/.config/gh`, `~/.config/gcloud`, `~/.password-store`, `~/.netrc`, `~/.git-credentials`, and `~/.pgpass`.
- **Single destination and safe logging**: outbound requests go only to your configured `neura_base_url` (and presigned upload URLs from Neura during native sync), with no third-party analytics. Transcript bodies and API tokens are never written to daemon logs. Note that transcript text itself is sent verbatim (not secret-scanned), so only connect the daemon to a Neura server you trust.

## Getting started

### Prerequisites

- Go 1.25 or newer (`go.mod` targets `go 1.25.0`), `git`, and `make`.
- Linux (systemd >= 247 for the user unit) or macOS (launchd).
- A personal Neura user API token (minted at `/api/me/api-tokens` on your Neura server; do not use a shared token).
- For the managed service installer (`scripts/install.sh`): `uv 0.12.23`, an offline Neura CLI wheelhouse (`NEURA_CLI_BUNDLE`), its SHA-256 lock digest (`NEURA_CLI_LOCK_SHA256`), and at least 1 GiB free under `~/.local/state/code-telemetry`.

### Build and run directly

```sh
git clone https://github.com/abhirupghosh/code-telemetry.git
cd code-telemetry
make build
./bin/code-telemetry --version
```

Run in the foreground with your Neura server URL and personal API token:

```sh
CODE_TELEMETRY_NEURA_URL=https://your-neura-server.example \
CODE_TELEMETRY_API_KEY=<your-personal-token> \
  ./bin/code-telemetry
```

### Install as a managed user service (Linux and macOS)

`scripts/install.sh` verifies the Neura CLI bundle, checks that your Neura server serves the `/v2` native-session routes, builds and installs `~/.local/bin/code-telemetry`, writes `~/.config/code-telemetry/config.json` (mode `0600`, without storing any token) if absent, and installs/restarts the systemd user unit (Linux) or LaunchAgent (macOS). Existing personal credentials must already be configured in `~/.config/code-telemetry/env` (mode `0600`) or your service environment.

```sh
NEURA_CLI_BUNDLE=/path/to/neura-cli-bundle \
NEURA_CLI_LOCK_SHA256=<requirements.lock-sha256> \
  ./scripts/install.sh
```

Add `--non-interactive` for unattended installs or upgrades. To upgrade, pull the latest commits and re-run `./scripts/install.sh` with the matching CLI bundle; config and offset state are preserved. To remove the binary and user service:

```sh
./scripts/uninstall.sh          # keeps config and state unless confirmed
./scripts/uninstall.sh --purge  # also removes config and state without prompting
```

Platform-specific setup and sandboxing details live in [deploy/systemd/README.md](deploy/systemd/README.md) (Linux) and [docs/install-mac.md](docs/install-mac.md) (macOS).

## Configuration

The daemon reads `~/.config/code-telemetry/config.json` (or `CODE_TELEMETRY_CONFIG`; respects `XDG_CONFIG_HOME`). Environment variables take precedence over JSON values.

| Field | Default | Env override / notes |
| --- | --- | --- |
| `neura_base_url` | `https://api.neura.abhirupghosh.com` | `CODE_TELEMETRY_NEURA_URL` |
| `api_key` | _(required)_ | `CODE_TELEMETRY_API_KEY` (personal Neura token) |
| `claude_root` | `~/.claude/projects` | Recursive Claude Code watch root |
| `codex_root` | `~/.codex/sessions` | Recursive Codex watch root |
| `grok_root` | `~/.grok/sessions` | Recursive Grok watch root |
| `codex_state_db_path` | `~/.codex/state_5.sqlite` | Read-only source for Codex `thread_spawn_edges` |
| `state_path` | `~/.local/state/code-telemetry/state.json` | Atomic-write offset store (respects `XDG_STATE_HOME`) |
| `hostname` | `os.Hostname()` | Reported during device registration and git-context uploads |
| `flush_interval_seconds` | `2` | `CODE_TELEMETRY_FLUSH_INTERVAL` |
| `upload_interval_seconds` | `5` | Git-context flush cadence and stall-window base |
| `max_batch_bytes` | `4194304` (4 MiB) | Upper bound per event batch POST |
| `max_buffered_bytes` | `67108864` (64 MiB) | `CODE_TELEMETRY_MAX_BUFFERED_BYTES` (keep below systemd `MemoryHigh=`) |
| `max_buffered_events` | `100000` | `CODE_TELEMETRY_MAX_BUFFERED_EVENTS` |
| `http_timeout_seconds` | `30` | Per-request HTTP timeout |
| `snapshot_interval_seconds` | `86400` | Periodic SQLite reader cadence |
| `cwd_resolver.enabled` | `true` | `CWD_RESOLVER_ENABLED` (`ttl_hours`: `6`, `backfill_minutes`: `15`, `git_timeout_seconds`: `5`) |
| `cwd_resolver.upload_enabled` | `true` | `CWD_RESOLVER_UPLOAD_ENABLED` (`false` keeps local state only) |
| `commit_log.enabled` | `true` | `COMMIT_LOG_ENABLED` (`path`: `~/.neura/commit-log.jsonl` via `COMMIT_LOG_PATH` / `NEURA_COMMIT_LOG`, `poll_seconds`: `10`) |
| `conductor.enabled` | `true` | `CONDUCTOR_ENABLED` (auto-off on non-macOS; `upload_enabled` defaults to `false`) |
| `extra_sources.*` | `~/.claude/history.jsonl`, `~/.codex/history.jsonl`, `~/.codex/session_index.jsonl` | Set any path to `""` to skip it, or `extra_sources.disabled: true` to skip all three |
| `mesh.enabled` | `false` | Optional live-session reporter (`report_seconds`: `10`, `repo_owner_allowlist`, `state_dir`: `~/.neura/mesh`) |

Set `CODE_TELEMETRY_NEURA_CLI` to an absolute executable path to override the default managed CLI location (`~/.local/share/code-telemetry/neura-cli/bin/neura`).

## Operating and troubleshooting

**Linux (systemd):**

```sh
systemctl --user status code-telemetry.service
systemctl --user restart code-telemetry.service
journalctl --user -u code-telemetry.service -f
```

**macOS (launchd):**

```sh
launchctl print "gui/$(id -u)/ai.neura.code-telemetry"
tail -f ~/.local/state/code-telemetry/daemon.log
```

**State and health files** live under `~/.local/state/code-telemetry/`:

- `state.json`: per-file `(inode, synced_offset, size, mtime_unix, last_synced_at)`.
- `cwd-context.json`: TTL-cached map of observed paths to resolved git context.
- `health.json`: telemetry flush queue health (`status`: `ok`, `degraded`, or `stalled`).
- `sessions-health.json`: native CLI process state, poll counters, staged bytes, and spool free space (mode `0600`). Tracked independently from `health.json`.
- `native-spool/`: private `0700` staging directory for native snapshots (up to 512 MiB; requires 1 GiB free).

**Common issues:**

- **Startup fails with `api_key required`**: set `CODE_TELEMETRY_API_KEY` in `~/.config/code-telemetry/env` (or your service environment) and confirm `~/.config/code-telemetry/config.json` is readable.
- **`404` on `/api/telemetry/git-context` or `/api/telemetry/commits`**: expected against older Neura servers. The daemon pauses uploads for 1 hour (doubling up to 24 hours) while preserving local state/offsets, and resumes automatically once the endpoint exists.
- **Native sync reports `disk_space_low`**: free space on the filesystem holding `~/.local/state/code-telemetry/native-spool` is under 1 GiB. Free disk space and the supervisor will restart the CLI automatically.
- **Corrupted `state.json`**: delete `~/.local/state/code-telemetry/state.json` and restart. The daemon re-walks configured roots and the server deduplicates replayed events by `idempotency_key`.

## Development and testing

Run the same checks CI executes on Linux and macOS ([.github/workflows/ci.yml](.github/workflows/ci.yml)):

```sh
make fmt-check   # fails if gofmt -l . reports any file
make vet         # go vet ./...
make test        # go test ./... -race -count=1
make build       # version-stamped binary at bin/code-telemetry
```

Pushing a `v*` tag triggers [.github/workflows/release.yml](.github/workflows/release.yml), which runs `make release` to cross-compile tarballs for `linux/{amd64,arm64}` and `darwin/{amd64,arm64}` along with `SHA256SUMS`.

## Getting help and contributing

- **Questions, bugs, and feature requests**: open an issue on [GitHub Issues](https://github.com/abhirupghosh/code-telemetry/issues).
- **Security vulnerabilities**: do **not** open a public issue. Follow [SECURITY.md](SECURITY.md) to report privately.
- **Contributing**: pull requests are welcome. Read [CONTRIBUTING.md](CONTRIBUTING.md) for setup, Conventional Commits, and DCO sign-off requirements, and [AGENTS.md](AGENTS.md) if you are using AI coding agents. All participation is governed by [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).

## Maintainer and license

Maintained by Abhirup Ghosh ([@abhirupghosh](https://github.com/abhirupghosh), [abhirupghosh.com](https://abhirupghosh.com)).

Licensed under the [GNU Affero General Public License v3.0](LICENSE).
