# code-telemetry

Lightweight per-laptop daemon that tails Claude Code and Codex transcript
files and ships new bytes to Neura, which forwards them to S3.

> **Internal distribution only.** No public release. Don't share artifacts
> outside the org.

## What it does

Watches `~/.claude/projects/**/*.jsonl`, `~/.codex/sessions/**/*.jsonl`,
`~/.grok/sessions/**`, the top-level prompt-history files, and
`~/.codex/logs_2.sqlite`, then ships new bytes / rows / snapshots to
Neura with byte-offset idempotency. Heavy provider dirs (`tool-results`,
`terminal`, `compaction*`, `file-history`, caches) are never walked.
Also extracts each agent's `cwd` and every file path its tool calls
read or edit, resolves them to git context (toplevel, remote, branch,
commit, worktree flag) **while the directory still exists on disk**,
and uploads the resolved entries in batches to the git-context
endpoint. See `docs/git-context-endpoint.md` for the wire contract.

New on-disk files from a provider go on that source's `ExtraBasenames`
(example: Grok `prompt_context.json`). The daemon maps the JSON to a
Neura event type and ships the object verbatim; meaning (inject vs
read, file graph) is derived server-side.

Generated **memory trees** are watched as ExtraRoots / MemoryDirNames,
not by pointing Root at the whole `~/.codex` or `~/.grok` home:

| Harness | Where | What we ship |
| --- | --- | --- |
| Claude | `~/.claude/projects/<proj>/memory/*.md`, `~/.claude/memory/` | body ≤64KiB + project_key |
| Codex | `~/.codex/memories/*.md`; `memories_1.sqlite` size only | no WAL |
| Grok | `~/.grok/memory/**/*.md` | body ≤64KiB + workspace key |

Chat sessions join Claude memory by encoding cwd (`/` → `-`) to the
project folder name. Index `MEMORY.md` is **loaded** on the agent path;
topic files are **available** unless the session Read them. Synthetic
session ids are `memory:<project_key>` so they stay out of the transcript
list.

## Architecture in one diagram

```
+--------------------------+        +------------------------+
| ~/.claude/projects/**    | -----> | watcher (fsnotify)     |
| ~/.codex/sessions/**     |        |  -> daemon.shipRange   |
| ~/.claude/history.jsonl  |        |     -> uploader.Upload |
| ~/.codex/history.jsonl   |        |        (POST /claude-codex)
| ~/.codex/logs_2.sqlite   | -----> | sqltailer.Sync         |
+--------------------------+        |                        |
                                    |  inline observer:      |
                                    |   cwdresolver.Observe  |
                                    |   -> git probe         |
                                    |   -> uploader          |
                                    |      .UploadGitContext |
                                    |      (POST /git-context)
                                    +------------------------+
                                              |
                                              v
                                       ~/.local/state/
                                         code-telemetry/
                                            state.json
                                            cwd-context.json
```

Byte offsets are persisted per `(source, path, inode)` so restarts never
re-ship and inode reuse never confuses the tailer. The cwd resolver
maintains a TTL'd map of cwd → resolved-git-context and re-probes only
when the entry expires.

## Conductor enrichment (macOS only)

On Macs where [Conductor.app](https://conductor.build) is installed,
the daemon also polls Conductor's local SQLite database for
per-session and per-workspace metadata that the raw JSONL transcripts
don't have — PR title, branch, manual / derived status, attachment
counts, the authoritative repo remote URL, the session's claude
model + permission mode + effort. One record per session whose
`last_user_message_at` has advanced since the last poll (default 15
minutes), shipped to `/api/telemetry/conductor-session-meta` keyed by
`claude_session_id` (the JSONL filename, so it stitches cleanly to the
bytes the file tailer already ships).

The reader auto-disables on non-macOS hosts and when the DB isn't
present, so the same binary ships everywhere. Chat content is never
read from the DB — that already lives in JSONL.

See [`docs/conductor-reader.md`](docs/conductor-reader.md) for the
wire format, config knobs, idempotency model, and the
codex-coverage diagnostic.

## Install

The supported install path is the bundled script + systemd `--user` unit:

```sh
git clone git@github.com:abhirupghosh/code-telemetry.git
cd code-telemetry
./scripts/install.sh
```

The script will:

1. Build `bin/code-telemetry` (or reuse a prebuilt binary if present).
2. Install the binary to `~/.local/bin/code-telemetry`.
3. Prompt for `neura_base_url`, API key, cwd-resolver opt-in, and
   upload opt-in, then write `~/.config/code-telemetry/config.json` +
   `~/.config/code-telemetry/env` (mode 0600 on both).
4. Install the systemd unit at
   `~/.config/systemd/user/code-telemetry.service` and `enable --now`
   it under `systemctl --user`.

For unattended bootstrap (e.g. CI image bake), use:

```sh
./scripts/install.sh --non-interactive
```

This installs everything but leaves the API key empty and upload
disabled. Fill in `~/.config/code-telemetry/env` and restart the unit
to start shipping.

## Operate

```sh
# Tail logs
journalctl --user -u code-telemetry.service -f

# Status + restart
systemctl --user status code-telemetry.service
systemctl --user restart code-telemetry.service

# Print version + commit
~/.local/bin/code-telemetry --version
```

State files live under `~/.local/state/code-telemetry/`:

- `state.json` — per-file `(inode, synced_offset, size, last_synced_at)`.
- `cwd-context.json` — TTL'd cache of resolved cwd → git context.

Both files are written atomically (rename-over-temp) and are safe to
delete; the daemon will rebuild them on the next start (re-shipping
catches up via byte offsets stored server-side in the idempotency
headers).

## Upgrade

```sh
cd code-telemetry && git pull && ./scripts/install.sh
```

The install script detects an existing install, calls the running
binary with `--version` to log the prior version, and replaces both
the binary and the systemd unit in place. Config and state files are
preserved. The new unit is `daemon-reload`-ed and the service
restarted.

In `--non-interactive` mode the upgrade proceeds without prompting.

## Uninstall

```sh
./scripts/uninstall.sh
```

Stops + disables the systemd unit, removes the binary, unit file, and
(with confirmation) the config / state / cache directories.

## Identity

The bearer **is** the owner. `CODE_TELEMETRY_API_KEY` must be the same
personal Neura token you use to query `/api/telemetry` (minted at
`/api/me/api-tokens`). Neura hashes that token, looks it up in
`user_api_tokens`, and stamps every session with that `users.id`.

The shared org `API_AUTH_TOKEN` is not an identity. Do not put it in
the daemon env.

## Configuration

`~/.config/code-telemetry/config.json`:

| Field                                | Default                                      | Notes                                                       |
| ------------------------------------ | -------------------------------------------- | ----------------------------------------------------------- |
| `neura_base_url`                     | _required_                                   | Or `CODE_TELEMETRY_NEURA_URL`.                              |
| `api_key`                            | _required_                                   | Your personal Neura token (`CODE_TELEMETRY_API_KEY`).       |
| `claude_root`                        | `~/.claude/projects`                         | Recursive watch root.                                       |
| `codex_root`                         | `~/.codex/sessions`                          | Recursive watch root.                                       |
| `codex_sqlite_path`                  | `~/.codex/logs_2.sqlite`                     | Tailed by row id.                                           |
| `state_path`                         | `~/.local/state/code-telemetry/state.json`   | Atomic-write offset store.                                  |
| `upload_interval_seconds`            | `5`                                          | Flush ticker cadence.                                       |
| `max_batch_bytes`                    | `4194304` (4 MiB)                            | Hard upper bound per POST.                                  |
| `max_buffered_bytes`                 | `67108864` (64 MiB)                          | In-memory backlog ceiling. Must stay well under the unit's `MemoryHigh=`. |
| `max_buffered_events`                | `100000`                                     | Backlog ceiling by event count (secondary guard).           |
| `http_timeout_seconds`               | `30`                                         | Per-request timeout.                                        |
| `snapshot_interval_seconds`          | `86400`                                      | SQL tailer cadence.                                         |
| `cwd_resolver.enabled`               | `true`                                       | Or `CWD_RESOLVER_ENABLED`.                                  |
| `cwd_resolver.ttl_hours`             | `6`                                          | How long a resolved entry stays fresh.                      |
| `cwd_resolver.backfill_minutes`      | `15`                                         | Background re-probe cadence.                                |
| `cwd_resolver.git_timeout_seconds`   | `5`                                          | Per `git` invocation.                                       |
| `cwd_resolver.upload_enabled`        | `true`                                       | `false` keeps local state but skips the POST.               |
| `conductor.enabled`                  | `true`                                       | Or `CONDUCTOR_ENABLED`. Auto-off on non-macOS.              |
| `conductor.poll_minutes`             | `15`                                         | Cadence of the SQLite read.                                 |
| `conductor.upload_enabled`           | `true`                                       | `false` keeps state local.                                  |
| `conductor.include_attachments`      | `true`                                       | Adds an `attachment_count` per row (cheap subquery).        |
| `conductor.include_diff_comments`    | `false`                                      | Heavier; off by default.                                    |
| `extra_sources.claude_history_path`  | `~/.claude/history.jsonl`                    | Set to `""` to skip; `disabled=true` skips all three.       |
| `extra_sources.codex_history_path`   | `~/.codex/history.jsonl`                     |                                                             |
| `extra_sources.codex_session_index_path` | `~/.codex/session_index.jsonl`           |                                                             |

Environment variable overrides take precedence over the JSON file.

## Troubleshooting

**Service won't start, journal shows `neura_base_url required`.**
The config file wasn't found or `CODE_TELEMETRY_NEURA_URL` isn't set in
the env file. Check `systemctl --user show code-telemetry.service` for
`Environment=` lines and that `~/.config/code-telemetry/env` exists.

**`X-Telemetry-Path-Hash` mismatches across restarts.**
This is expected — the path hash is `sha256(path)`, not a session-stable
id. The server should dedupe by `(session_id, offset_start, offset_end)`,
not by path hash.

**git-context uploads are 404'ing.**
The backend predates the endpoint (or the route is not deployed yet). On a
404 from `/api/telemetry/git-context` the resolver pauses upload for an
hour, doubling per consecutive 404 up to 24h, and keeps its backlog. No
restart is needed once the backend lands. Contexts the server has not
acknowledged are also re-queued from local state on every start.

**State got corrupted (won't parse on startup).**
Delete `~/.local/state/code-telemetry/state.json` and restart. The
daemon will re-walk both source roots, but re-shipped bytes will be
deduped on the server by their idempotency headers.

**Daemon is eating CPU on a project with millions of transcripts.**
The recursive walker is bounded by fsnotify events on steady state, but
the cold-start catchup scan is O(files). If it's hot for more than a
few minutes after startup, file a bug with `du -sh ~/.claude/projects
~/.codex/sessions`.

## Development

```sh
make build         # version-stamped build to bin/
make test          # go test ./... -race
make vet           # go vet ./...
make fmt           # gofmt -w .
```

CI runs vet + tests + a release build on every push to `main` and every
PR (`.github/workflows/ci.yml`). Tagged pushes trigger
`.github/workflows/release.yml` which uploads a stamped binary as a
release artifact.
