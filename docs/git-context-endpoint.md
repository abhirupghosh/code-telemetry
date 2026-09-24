# `/api/telemetry/git-context` — contract v1

The code-telemetry daemon and the Neura backend both implement exactly this.
Neither side changes it without changing both.

## What the daemon sends

The cwd resolver (`internal/cwdresolver`) resolves two kinds of directory to
their git context while they still exist on disk:

- `kind="cwd"` — a session's launch directory (every `"cwd":"..."` in a
  transcript). Sent only when the cwd is inside a work tree; `root_path` is
  the repo toplevel, not the cwd.
- `kind="touched_path"` — the git toplevel of an absolute file path a tool
  call read or edited: Claude `Read`/`Edit`/`Write`/`MultiEdit` (`file_path`),
  `NotebookEdit` (`notebook_path`), `toolUseResult.filePath`; Codex
  `apply_patch` headers (`*** Add/Update/Delete File:`, `*** Move to:`;
  relative paths are joined onto the last cwd seen earlier in the same
  transcript, across reads); Grok
  `file_path` / `absolute_path` / `locations[].path` and hunk sidecars.
  Patch headers are only read from tool-call lines (`custom_tool_call`,
  `function_call`, `local_shell_call` mentioning `apply_patch`), never from
  tool output. Paths under `/net` or `/Network` (autofs host maps) are never
  resolved.

A leading `file://` is stripped before resolution. `origin` userinfo
(`https://user:token@host/...`, `git@host:...`) is stripped before the remote
is written to local state or sent.

Cost: the dir -> repo-root lookup is stat-only and cached; each repo root is
probed with git at most once per `cwd_resolver.ttl_hours`.

## Endpoint

`POST /api/telemetry/git-context`

- Auth: identical to `POST /api/telemetry/events` (per-user bearer).
- Body: JSON, max 1 MiB, gzip allowed exactly like `/events` (the daemon
  gzips bodies >= 1 KiB when it helps).

```json
{
  "device_id": "<uuid from /api/telemetry/devices/register, may be empty>",
  "hostname": "devbox-1",
  "entries": [
    {
      "root_path": "/home/dev/code/neura-frontend",
      "observed_path": "/home/dev/code/neura-frontend/app/page.tsx",
      "kind": "touched_path",
      "remote_url": "https://github.com/abhirupghosh/neura-frontend.git",
      "branch": "main",
      "commit": "0123abcd...",
      "is_worktree": false,
      "main_repo_path": "",
      "captured_at": "2026-09-24T12:00:00Z",
      "resolver_version": 2
    }
  ]
}
```

- `entries`: 1..500 items. More -> `413 {"error":"too_many_entries"}`. The
  daemon never sends more than 500.
- `root_path`: absolute path of the git toplevel. When the observed path sits
  under a symlink (`~/code -> /data/code`), the daemon reports the toplevel in
  the observed (logical) namespace so it prefixes the session cwd. The repo
  itself is discovered from the physical path (what git uses), so a symlink
  into the middle of another repo reports that repo's physical toplevel.
  The daemon only sends a toplevel that is the directory holding the `.git`
  it found; a repo whose config redirects the work tree (`core.worktree`)
  elsewhere is not sent.
- `observed_path`: the cwd or file that triggered resolution. Informational.
- `is_worktree` / `main_repo_path`: from `git rev-parse --git-common-dir`;
  `main_repo_path` is the main checkout's toplevel when `is_worktree`.
- `captured_at`: RFC 3339, UTC, whole seconds.
- `resolver_version`: `2` for this release. State written by an older
  version is re-resolved (and re-sent) once after upgrade.

All fields are always present (empty string / `false` when unknown).

## Response

`200 {"accepted": <int>, "unchanged": <int>, "rejected": <int>}`

Idempotent upsert keyed on `(user_id, hostname, root_path)`.

## Client behaviour by status

| Status | Daemon behaviour |
|---|---|
| `2xx` | Batch removed from the in-memory backlog; its entries are marked acknowledged in local state. |
| `404` | Old backend or route not deployed yet: upload paused for 1h, doubling per consecutive 404 up to 24h, then re-probed. Backlog kept (still capped). Local state keeps resolving. |
| `401` / `403` | Same as `/events`: batch kept, retried next upload interval. |
| other `4xx` | Batch dropped (logged). |
| `429` / `5xx` | Retried with the uploader's exponential backoff; if still failing, kept for the next interval. |

Batches are flushed every `upload_interval_seconds`, or immediately once 500
entries are pending. A batch is at most 500 entries **and** at most 768 KiB
of encoded entries, so it stays under the 1 MiB body limit even with long
paths. A `413` for a multi-entry batch halves the batch and retries rather
than dropping it; only a single entry that still gets a `413` is dropped. The backlog is one slot per `(kind, root_path)`, newest
wins, capped at 5000.

Delivery survives restarts: every resolved context carries an `uploaded`
flag in local state, set on `2xx` (or on a permanent `4xx` rejection). On
start the daemon re-queues every context from the current resolver version
that is not flagged, with no git probe. So a context captured just before a
404, crash or restart is still delivered, even after its directory is gone.

## Config

`cwd_resolver.upload_enabled` (default `true`; env
`CWD_RESOLVER_UPLOAD_ENABLED`) gates the POST. `false` keeps resolving into
`~/.local/state/code-telemetry/cwd-context.json` without sending.

## systemd

The shipped unit binds `%h` read-only so git can see clones anywhere under
`$HOME`; without it every path resolves to "does not exist". See the comment
in `deploy/systemd/code-telemetry.service`.
