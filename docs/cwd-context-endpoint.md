# `/api/telemetry/cwd-context` — backend spec

This is the endpoint the code-telemetry daemon's cwd resolver posts to.
Hand this to whoever wires up the Neura side.

## Why it exists

Offline analytics could only resolve git context for ~59% of Claude Code
transcripts because cwds get cleaned up (worktrees deleted, scratch dirs
removed) before the nightly job runs. The daemon resolves them inline
while the dirs are still on disk and ships the result here.

## Request

`POST {neura_base_url}/api/telemetry/cwd-context`

### Headers

| Header | Required | Notes |
|---|---|---|
| `Authorization: Bearer <api-key>` | yes | Same key as `/api/telemetry/claude-codex`. |
| `Content-Type: application/json` | yes | |
| `X-Telemetry-Cwd-Hash` | yes | `sha256(hostname + "\x00" + cwd)`, hex. Use this as the dedup / upsert key. |
| `X-Telemetry-Captured-At` | yes | RFC3339, UTC. The daemon's local clock at resolution time. |
| `X-Telemetry-Resolver-Version` | yes | Integer. Currently `1`. Bump means the daemon's resolution logic changed and the entry is more authoritative than older ones. |

### Body

JSON object, single entry per request:

```json
{
  "hostname": "abhirup-laptop",
  "cwd": "/home/abhirup/code/pepper",
  "cwd_hash": "7ea09c9c247a03ec5588265bc5df8148fcd882b573e8192cd57ec55063007e22",
  "exists": true,
  "is_git_repo": true,
  "remote_url": "git@github.com:abhirupghosh/pepper.git",
  "repo_slug": "abhirupghosh/pepper",
  "branch": "main",
  "commit": "0123456789abcdef0123456789abcdef01234567",
  "is_worktree": false,
  "main_repo_path": "",
  "captured_at": "2026-05-26T23:41:17Z",
  "resolver_version": 1
}
```

#### Field semantics

| Field | Notes |
|---|---|
| `hostname` | Reported by `os.Hostname()` on the agent's machine. Not authoritative — laptops get renamed. |
| `cwd` | Absolute path as the agent saw it. Treat as opaque. |
| `cwd_hash` | Same hash that's in the header. Idempotency key. |
| `exists` | `false` if the dir was already gone at resolution time. All git fields will be empty in that case. |
| `is_git_repo` | `false` if `git rev-parse --is-inside-work-tree` returned non-true. Git fields empty. |
| `remote_url` | Raw `remote.origin.url`. Empty if no remote. |
| `repo_slug` | Normalized `owner/repo` (case preserved, `.git` stripped). Empty if the remote URL doesn't parse to two path segments. |
| `branch` | `git rev-parse --abbrev-ref HEAD`. Can be `HEAD` for detached state. |
| `commit` | 40-char SHA. |
| `is_worktree` | `true` if `--git-dir` ≠ `--git-common-dir`. |
| `main_repo_path` | For worktrees: path to the main repo's working tree. Best-effort. |
| `resolver_version` | Always `1` at launch. |

## Response

| Code | Behavior on client |
|---|---|
| `2xx` | Success. Body ignored. |
| `404` | The daemon flips to local-only mode for the rest of the process lifetime. Use this deliberately if you want to disable the endpoint — newer daemons will stop calling it cheaply. |
| `4xx` (non-404) | Logged once and the entry is dropped (no retry). Use for validation failures. |
| `5xx` / network | Retried on the next backfill tick (15min default). |

## Server-side requirements

1. **Dedupe on `cwd_hash`.** Same cwd hash can arrive many times over the
   life of a project (branch / commit drift). Last-write-wins keyed by
   `captured_at` is fine.
2. **Accept many writes per cwd over time.** A single repo will produce
   one entry per (laptop, cwd) every TTL window (default 6h) plus once
   per branch change. That's still tiny — order of 10/day per active
   developer.
3. **Index for the common lookup.** Analytics joins on
   `(hostname, cwd) → repo_slug` when post-processing transcripts.

## Sample curl

```sh
curl -X POST "$NEURA/api/telemetry/cwd-context" \
  -H "Authorization: Bearer $API_KEY" \
  -H "Content-Type: application/json" \
  -H "X-Telemetry-Cwd-Hash: 7ea09c9c247a03ec5588265bc5df8148fcd882b573e8192cd57ec55063007e22" \
  -H "X-Telemetry-Captured-At: 2026-05-26T23:41:17Z" \
  -H "X-Telemetry-Resolver-Version: 1" \
  -d '{
    "hostname": "abhirup-laptop",
    "cwd": "/home/abhirup/code/pepper",
    "cwd_hash": "7ea09c9c247a03ec5588265bc5df8148fcd882b573e8192cd57ec55063007e22",
    "exists": true,
    "is_git_repo": true,
    "remote_url": "git@github.com:abhirupghosh/pepper.git",
    "repo_slug": "abhirupghosh/pepper",
    "branch": "main",
    "commit": "0123456789abcdef0123456789abcdef01234567",
    "is_worktree": false,
    "main_repo_path": "",
    "captured_at": "2026-05-26T23:41:17Z",
    "resolver_version": 1
  }'
```

Expected response: `204 No Content` (or `200 OK` with empty body).
