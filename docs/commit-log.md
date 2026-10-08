# Git commit log -> `/api/telemetry/commits`

Source: `~/.neura/commit-log.jsonl`, written by the agent-skills global
`post-commit` hook (`hooks/git/agent-attribution.sh`, provision.md §6). One v1
line per commit:

```json
{"event":"git_commit","v":1,"sha":"<40|64 hex>","repo_remote_url":"...","branch":"...",
 "cwd":"...","committed_at":"<RFC 3339>","tool":"claude|codex|grok|cursor|human","session_id":"..."|null}
```

`internal/commitlog` tails it every `commit_log.poll_seconds` (default 10) and
POSTs to Neura (abhirupghosh/neura#404):

```json
POST /api/telemetry/commits
{"commits":[{"sha":"...","remote_url":"...","branch":"main"|null,"cwd":"..."|null,
             "committed_at":"...","tool":"claude","session_id":"..."|null}]}
```

- `repo_remote_url` is sent as `remote_url` (the name Neura reads). `event`,
  `v` and any other key are never sent. Empty `branch`/`cwd` become `null`.
- A line is dropped (counted, never sent) unless it is valid v1: exact `event`
  and `v`, lowercase 40/64-hex `sha`, all fields present, known `tool`, RFC 3339
  `committed_at`, non-empty remote with no URL userinfo, and every field within
  Neura's limits (remote 2048, branch 1024, cwd 4096, session 255) so one bad
  line can never 422 a batch.
- Offset (with inode) lives in the daemon state file under source
  `git-commits` and advances only after a 2xx or permanent 4xx. Rotation and
  truncation restart at 0; a missing file is skipped. Neura upserts on
  `(repo, sha, user)`, so a re-send after a crash is harmless.
- Memory: streamed through a 32 KiB reader; batches of at most 500 commits /
  512 KiB; lines over 16 KiB are discarded without being buffered.
- `404` pauses upload 1h, doubling to 24h. `401/403`, `429`, `5xx` (including
  Neura's `503` when its commit repo is absent) keep the offset for the next poll.

Config: `commit_log.enabled` (default `true`, env `COMMIT_LOG_ENABLED`),
`commit_log.path` (env `COMMIT_LOG_PATH`, else the hook's `NEURA_COMMIT_LOG`).
The systemd unit's read-only `%h` bind already exposes `~/.neura`.
