# Conductor metadata reader

The conductor reader is a low-frequency, read-only poller against
[Conductor.app](https://conductor.build)'s local SQLite database. It
captures per-session and per-workspace metadata that does not exist in
the raw Claude Code / Codex JSONL transcripts the rest of the daemon
already ships.

## Why it exists

Conductor invokes the bundled `claude` binary with `--resume <session-id>`
against worktree cwds. The Claude transcripts land in the standard
`~/.claude/projects/<encoded-cwd>/<session-uuid>.jsonl` location, so the
existing file tailer already captures the byte stream. What's missing is:

- The workspace's PR title / PR description / branch / status.
- The repo's authoritative remote URL and default branch (today's
  `cwd → git remote` resolver only approximates this).
- The session's model, permission mode, effort level, title, and
  attachment / diff-comment counts.

All of that lives in `~/Library/Application Support/com.conductor.app/conductor.db`,
keyed by `sessions.claude_session_id` — which equals the JSONL filename
without the `.jsonl` suffix. The backend uses that as the join key to
stitch metadata to byte streams.

## Mac-only (for now)

Conductor ships only as a Mac Electron app at the time of writing. The
reader auto-disables on Linux and Windows even when `conductor.enabled`
is `true`, by:

1. Refusing to start if `runtime.GOOS != "darwin"`.
2. Refusing to start if the configured DB path does not exist as a
   non-empty regular file.

So the same daemon binary is safe to ship everywhere.

## Configuration

```jsonc
{
  "conductor": {
    "enabled": true,                          // default true; the OS gate still applies
    "db_path": "",                            // default: ~/Library/.../conductor.db
    "poll_minutes": 15,                       // metadata changes slowly
    "state_path": "",                         // default: <state>/code-telemetry/conductor.json
    "upload_enabled": false,                  // default false; see "Upload status" below
    "include_attachments": true,              // cheap COUNT subquery per row
    "include_diff_comments": false            // heavier; default off
  }
}
```

Env overrides (highest precedence):

| Var | Effect |
|---|---|
| `CONDUCTOR_ENABLED` | bool |
| `CONDUCTOR_UPLOAD_ENABLED` | bool |
| `CONDUCTOR_DB_PATH` | path |
| `CONDUCTOR_STATE_PATH` | path |
| `CONDUCTOR_POLL_MINUTES` | int |
| `CONDUCTOR_INCLUDE_ATTACHMENTS` | bool |
| `CONDUCTOR_INCLUDE_DIFF_COMMENTS` | bool |

## Upload status

Upload is currently local-only. `upload_enabled` defaults to `false`, and
even when it is set to `true` the uploader's
`UploadConductorSessionMeta` is a stub that returns a not-found error
without making a network request, so the reader immediately degrades to
local-only mode (see "Graceful degrade on 404" below). The reader still
polls and keeps its local state current. The wire format below is the
intended contract for a future server endpoint; no data is sent today.

## Wire format

`POST {neura_base_url}/api/telemetry/conductor-session-meta` (not yet
implemented; see "Upload status")

### Headers

| Header | Notes |
|---|---|
| `Authorization: Bearer <api-key>` | Same key as the other endpoints. |
| `Content-Type: application/json` | |
| `X-Telemetry-Idempotency-Key` | `sha256(claude_session_id + ":" + last_user_message_at_RFC3339Nano)`. Use as the upsert key. |
| `X-Telemetry-Reader-Version` | Integer. Currently `1`. Bump indicates a more authoritative entry. |
| `X-Telemetry-Captured-At` | RFC3339 UTC of resolution time on the agent's machine. |

### Body

```json
{
  "hostname": "dev-laptop",
  "claude_session_id": "9d4f37a2-1b8c-4a5e-9b21-3f6c0e7d2c4a",
  "session_db_id": "01J7M2K8...",
  "agent_type": "claude",
  "model": "claude-opus-4.7",
  "permission_mode": "acceptEdits",
  "effort_level": "high",
  "fast_mode": false,
  "title": "ship the conductor reader",
  "session_status": "idle",
  "context_used_pct": 0.42,
  "last_user_message_at": "2026-05-27T10:00:00Z",
  "workspace": {
    "id": "...", "name": "feature-x", "directory_name": "feature-x",
    "path": "/Users/dev/cdr/feature-x", "branch": "feature-x",
    "state": "active", "manual_status": "in_review", "derived_status": "ready",
    "notes": "small note (truncated to 4096 chars)",
    "pr_title": "Add feature X", "pr_description": "Closes #42 (truncated to 4096)",
    "intended_target_branch": "main",
    "linked_workspace_ids": ["w2", "w3"],
    "archive_commit": "", "sandbox_provider": "apple-container",
    "creator_user_id": "user-1"
  },
  "repo": {
    "name": "example-repo",
    "remote_url": "git@github.com:example/example-repo.git",
    "root_path": "/Users/dev/code/example-repo",
    "default_branch": "main"
  },
  "attachment_count": 3,
  "workspace_diff_comment_count": 0,
  "captured_at": "2026-05-27T12:00:00Z",
  "reader_version": 1
}
```

### Field semantics

- `claude_session_id` is the canonical join key. It is the JSONL
  filename (sans `.jsonl`) of the transcript already shipped by the
  file tailer.
- Long free-text fields (`notes`, `pr_title`, `pr_description`,
  `title`) are truncated to 4096 characters in the wire payload. Full
  text is captured in the transcript bytes if the user pasted it into
  chat.
- `linked_workspace_ids` is decoded from Conductor's stored form
  (comma-separated or JSON array) into a plain string list. Empty →
  field omitted.
- `attachment_count` and `workspace_diff_comment_count` are aggregate
  COUNT subqueries. Either can be set to `0` by config (see below).
  Note that `workspace_diff_comment_count` is per-workspace, not
  per-session — Conductor's `diff_comments` table is FK'd to
  `workspace_id` only, so multiple sessions in the same workspace will
  observe the same count.
- `last_user_message_at` is **always** present in the payload (no
  `omitempty`). The SQL filter rejects both `NULL` and empty-string
  values upstream, so every emitted row carries a real RFC3339Nano UTC
  timestamp. (`omitempty` doesn't work on `time.Time` anyway — it's a
  non-nilable struct whose zero value serializes to
  `"0001-01-01T00:00:00Z"`.)
- `session_messages` is **never** read by this reader. Chat content
  lives in the JSONL stream the file tailer already ships; reading it
  here would duplicate ~190k rows on a heavily used developer
  laptop.

## Idempotency and dedup

The daemon never re-emits the same `(claude_session_id,
last_user_message_at)` pair twice — local state persists which
timestamp it last shipped for each session. A crashed daemon picks up
exactly where it left off because:

1. The SQL query filters on `last_user_message_at > emitted_watermark`,
   skipping all old rows.
2. Each candidate row is double-checked against the per-session
   watermark map before upload.
3. The `X-Telemetry-Idempotency-Key` header lets the backend reject /
   merge a duplicate cheaply if the daemon's state ever gets lost.

Recommended server-side: upsert keyed by `X-Telemetry-Idempotency-Key`,
last-write-wins on `captured_at`.

## Graceful degrade on 404

Mirrors the git-context endpoint policy (`docs/git-context-endpoint.md`):

| Code | Behavior on client |
|---|---|
| `2xx` | Success. |
| `404` | Reader flips to local-only mode for the rest of the daemon lifetime. State still advances so a redeploy with the endpoint live drains incrementally. |
| `4xx` (non-404) | Logged once, state still advances (entry dropped). Use for validation failures. |
| `5xx` / network | State does NOT advance; retried on the next poll (default 15 min). |

## Codex coverage diagnostic

Conductor ships its own bundled `codex` binary at
`agent-binaries/codex/<version>/codex`. It is unclear from a Linux dev
machine whether that bundled codex writes to the standard
`~/.codex/sessions/YYYY/MM/DD/*.jsonl` path (in which case the existing
file tailer captures it) or to its own DB only (in which case those
sessions are a blind spot).

On the first poll after startup, the reader compares:

- `SELECT COUNT(1) FROM sessions WHERE agent_type='codex' AND
  last_user_message_at > now-7d`
- count of `~/.codex/sessions/**/*.jsonl` files modified in the last
  7 days

If the DB count exceeds the disk count by at least 3 **and** the ratio
is greater than 1.25, it emits a single WARN log line with both
numbers. The "once-per-state-file" guard prevents log spam across
daemon restarts.

**Open question** (TODO — requires a Conductor-equipped Mac to verify):
does Conductor's bundled codex write to the standard JSONL path? If
not, the file tailer needs to learn about Conductor's transcript
location, OR this package needs to start reading `session_messages` for
codex rows only.

## Operations

State lives at `~/.local/state/code-telemetry/conductor.json` (or under
`$XDG_STATE_HOME` when set). Delete the file to force a full re-emit on
next start; backend idempotency keys keep it cheap.

To disable the reader, set `"conductor": {"enabled": false}` in
`~/.config/code-telemetry/config.json` (or add `CONDUCTOR_ENABLED=false`
to `~/.config/code-telemetry/env`, which the launchd wrapper sources), then
restart the launchd agent:

```sh
launchctl kickstart -k "gui/$(id -u)/ai.neura.code-telemetry"
```
