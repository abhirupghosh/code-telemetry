# Mandatory native-session shipping

The Go daemon always supervises `neura sessions sync --watch`. Existing
telemetry events continue on their original upload path. Native artifacts
are captured/validated/uploaded by the **parent-owned Neura CLI**, not by
this daemon. Enrichment flags do not gate native shipping.

## Deployment prerequisites

- macOS or Linux; personal Neura token belonging to a verified active
  employee. Shared/service tokens are not permitted by the session service.
- A Neura server with the **version-two** native-session routes
  (`/api/employee/sessions/v2/...`, neura #444), object storage and
  encryption configured by the release owner. **Deploy the server before the
  CLI.** The version-two CLI uploads only through `/v2`, so against an older
  server every upload fails. `scripts/install-neura-cli.sh` checks this before
  activating a CLI: an unauthenticated `GET` on the POST-only
  `/api/employee/sessions/v2/uploads` route must answer `405` (a server
  without the route answers `404`). Before rollout the release owner also
  confirms the API **and** worker `/health` bodies report
  `components.native_sessions.status: "ok"`; `degraded` (for example
  `session_state_key_missing` or `object_storage_unconfigured`) means
  native uploads cannot complete, and the watcher reports
  `shipping_failed` until the server configuration is fixed. `/health`
  itself stays `200`/`"ok"` either way, so check the component, not the
  status code. No token is read or sent, nothing is
  created, redirects and proxies are not followed, and any other answer
  refuses the install. The URL comes from `CODE_TELEMETRY_NEURA_URL`, then
  the enrolled env file, then `config.json`, then the production default,
  the same precedence the daemon uses. On a fresh install against a
  non-production server, export `CODE_TELEMETRY_NEURA_URL` so the check
  probes the server you will enroll with (the CLI is installed before the
  interactive URL prompt).
- An approved platform-compatible CLI bundle: `requirements.lock` with
  exact versions and SHA256 hashes for **every** wheel dependency, and
  `wheels/` containing those wheels, including the package with the `neura`
  entry point. The package must implement `sessions sync --watch`, the
  counter protocol below and the version-two transport (the installer
  refuses a bundle without `neura.sessions.capture.SpooledSnapshot` and
  `neura.sessions.envelope`; it only imports them, nothing is captured).
  The #444 lock includes `zstandard` (a compiled extension, used to read
  Codex's compressed rollouts), so the wheelhouse needs the
  platform-specific `zstandard` wheel for every target OS/architecture;
  the installer never builds from source, and a bundle without it fails
  the import check above.
  Neura owns the package and the release artifact.
- Independently approved `NEURA_CLI_LOCK_SHA256` for that lock file. Do not
  trust a digest merely supplied by the same untrusted download.
- Approved uv 0.12.23 executable. The installer installs/verifies a uv-managed
  Python 3.12.12 interpreter in its own managed directory; no system Python
  is assumed. Interpreter download needs network access. Package installation
  is offline, wheel-only and hash-required; no source builds or PyPI fallback.
- At least 1 GiB free on the filesystem holding the daemon state directory
  (see "Disk" below). The installer warns when there is less.
- Direct outbound HTTPS from the CLI to the Neura API origin **and** to the
  presigned object-storage host (Cloudflare R2). The CLI ignores proxy
  environment for both, so a network that only allows traffic through a
  proxy cannot ship native sessions.
- Existing secure personal service enrollment. This installer never stores
  a new token. Infisical remains the secret source; retain the enrolled service
  integration. Legacy config/env files remain readable for compatibility.

Install the CLI alone (does not start a daemon):

```sh
NEURA_CLI_BUNDLE=/absolute/path/to/approved/bundle \
NEURA_CLI_LOCK_SHA256=<approved-lock-sha256> bash scripts/install-neura-cli.sh
```

The managed executable is
`~/.local/share/code-telemetry/neura-cli/bin/neura`. Versions live under a
lock-hash release directory; its interpreter is inside that same tree so
systemd can expose it read-only. `CODE_TELEMETRY_NEURA_CLI` can identify
another **absolute** executable path for a managed deployment or disposable
fixture. It is not a disable switch; a bad path stays unhealthy and retries.
For systemd an alternate path/runtime must also be exposed read-only.

The child receives `NEURA_API_TOKEN` from daemon `APIKey` and `NEURA_API_URL`
from `NeuraBaseURL`. Neither goes in argv. Only HOME, PATH, locale, TLS
certificate paths and the non-secret `CLAUDE_CONFIG_DIR`, `CODEX_HOME` and
`GROK_HOME` path selectors are inherited, plus `PYTHONUNBUFFERED=1`. `TMPDIR`
is **not** inherited: it is set to the daemon-owned private spool (see
"Disk" below).
Unset or empty selectors retain the default `~/.claude`, `~/.codex` and
`~/.grok` roots. The Neura CLI still requires native roots to be absolute,
within HOME and free of symlinks; forwarding a selector does not bypass
those checks. Provider credential/configuration environment variables,
hooks and unrelated secrets are not forwarded. Child stderr and
unrecognized stdout are discarded, never logged or persisted. Generic
error codes intentionally omit child error bytes.

## Transport and limits

The version-two transport (neura #444) replaced inline base64 JSON
uploads. Per snapshot the CLI:

1. captures the stable native file set into a private (0700) staging
   directory under `TMPDIR`, keeping only the manifest (paths, sizes,
   SHA-256) in memory;
2. sends the manifest to `POST /api/employee/sessions/v2/uploads` on the
   Neura API with the personal token;
3. for each artifact, gets a presigned PUT URL (exact signed
   Content-Length, five minute lifetime), encrypts the file client-side
   (AES-256-GCM, 1 MiB chunks, per-snapshot data key) and streams the
   ciphertext **directly to object storage**, without the Neura token; the
   server re-reads the object and verifies length and hash;
4. finalizes; the server re-verifies everything before recording the
   immutable snapshot;
5. deletes the staging directory before capturing the next snapshot.

| Limit | Version one | Version two |
|---|---|---|
| Artifacts per snapshot | 32 | 2048 |
| Bytes per artifact | 1 MiB | 64 MiB |
| Bytes per snapshot | 4 MiB | 512 MiB |

Sessions over these limits are omissions, not partial uploads. Large
sessions take correspondingly longer: a 512 MiB snapshot needs about an
hour at 1.2 Mbit/s of upload bandwidth. Repository/worktree content is
still never uploaded.

### Disk

The child's `TMPDIR` is `native-spool` beside `sessions-health.json`
(default `~/.local/state/code-telemetry/native-spool`). The daemon creates
it 0700, refuses a symlink or a directory owned by another user
(`spool_unavailable`), and empties it before every launch and after every
child exit, because a killed CLI cannot delete its own staging directory.
It is deliberately not `/tmp`: the systemd unit's private `/tmp` is often
tmpfs, which would count staged bytes against the unit's memory limit.

The CLI stages at most one snapshot (512 MiB) at a time. The daemon keeps a
**1 GiB free-space floor** on that filesystem: it checks before every
launch and every 30 seconds while the child runs, counting the child's own
staged bytes as reclaimable so a large staging never trips the floor by
itself. Below the floor the child is not started, or is stopped and its
staging removed, and health reports `disk_space_low` with the usual retry
backoff. If free space cannot be measured, shipping proceeds and the daemon
logs `disk_check_failed`.

### Memory

Capture still reads and JSON-parses one whole artifact. Measured with the
#444 CLI on synthetic 62 MiB Claude/Codex sessions, the child peaked at
300-530 MiB RSS. Under systemd the child shares the unit's memory cgroup,
so the unit budgets 512 MiB for the daemon plus 640 MiB for the child
(`MemoryHigh=1152M`, `MemoryMax=1536M`). The daemon raises the child's
`oom_score_adj` so a kernel OOM kill picks the child, and the unit sets
`OOMPolicy=continue` so that kill does not stop the daemon: health reports
`watch_killed` and the child is relaunched with backoff. launchd agents
have no memory limit.

## Health and retry

Inspect `sessions-health.json` beside the configured daemon `state.json`,
and native-session entries in the existing daemon journal/log. `health.json`
still describes the existing event queue; do not confuse it with native sync.

| Code | Meaning |
|---|---|
| `starting`, `awaiting_report` | Process startup is not proof of shipping. |
| `cli_missing`, `start_failed`, `configuration_invalid` | Launch cannot succeed; retrying. |
| `spool_unavailable` | The private staging directory is not a 0700 directory owned by this user; retrying. |
| `disk_space_low` | Less than 1 GiB free for staging; the child is not running; retrying. |
| `sync_ok` | The last recognized poll had zero failures/omissions. |
| `omissions` | CLI reported skipped state; coverage is incomplete. |
| `shipping_failed` | CLI reported upload/capture failures. |
| `report_stale` | No recognized poll and no staging activity within the freshness window (below); health cannot be asserted. |
| `watch_failed`, `watch_exited` | Watcher exited unexpectedly, even if exit code was zero. |
| `watch_killed` | Watcher was SIGKILLed by something other than the daemon, almost always the kernel OOM killer. |
| `stopped` | Daemon stopped its transport; not shipping. |

Freshness: one poll can now take far longer than two minutes, because it may
capture and upload several large snapshots. Changes in the spool (a new
staging directory, bytes being written, a staging directory deleted) count
as progress. Health turns `report_stale` after two minutes without a poll
or any spool change while nothing is staged, or after one hour without
either while a snapshot is staged (a single upload that slow, or a wedged
child). Staleness never kills the child.

Health includes `process`, `healthy`, `attempts`, `retry_seconds`,
`updated_at`, `last_report_at`, last-poll `uploaded`/`skipped`/`failed`
counters, `staged_bytes` (bytes the child currently holds in the spool;
nonzero means a capture or upload is in flight) and `spool_free_bytes` (last
measured free space for staging). Files are bounded, mode 0600 and replaced
atomically. Failed health writes emit only `health_write_failed` to the
daemon log.

### Interpreting omissions and failures

In watch mode the CLI prints only the counters, never per-session codes, so
the daemon cannot tell omission causes apart; `omissions` means "some
sessions were skipped" and nothing more. With #444:

- `secret_detected` no longer occurs. Native content is **not**
  secret-scanned (see "Coverage and safety limits"), so sessions that used
  to be skipped for token-shaped text now upload.
- Remaining omission causes are the CLI's: unsupported provider schema or
  version, a session over the limits above, missing native dependencies,
  unstable or dirty capture, unsafe paths and Git failures other than "no
  repository" (for example a repository without an `origin` remote).
- Per the founder decisions recorded in neura #444, three former
  omission causes now upload instead. A session whose recorded working
  directory no longer exists, is not inside a Git work tree, or is a
  repository with no commit uploads with `workspace: none` and is labeled
  `NO REPOSITORY STATE` everywhere a recipient sees it; it continues in an
  empty scratch directory, never a worktree. Claude permission modes are
  carried as recorded and shown before launch, as are the skill/command
  tool grants their history records (labeled `TOOL GRANTS`). Codex policy
  records travel in the rollout, and every imported Codex session launches
  only through a generated recipient-policy launcher at
  `<CODEX_HOME>/bin/codex` inside the recipient's isolated import, which
  always applies the recipient sandbox/approval flags, so the source's policy
  is not inherited. That launcher exists only on the machine that runs
  `sessions pull`/`continue`; the watcher never imports or launches
  anything. None of this changes the daemon: it still only counts.
- Codex compresses a rollout it has not touched for seven days to
  `rollout-*.jsonl.zst` and deletes the plain file. The #444 CLI captures
  those as well, streaming the decompressed JSONL under the canonical
  `.jsonl` path (same snapshot identity as the uncompressed rollout), with
  hard output caps: a corrupt, truncated or zip-bomb-shaped file is an
  omission (`unsupported_schema` or `payload_too_large`), never a partial
  upload. The first backfill after upgrading therefore ships older Codex
  sessions that earlier CLIs silently ignored. The daemon needs nothing for
  this: it has no native path allowlist (the CLI owns discovery), the
  existing read-only `~/.codex` bind already covers the compressed siblings,
  and decompression is streamed and bounded inside the child, so the memory
  budget above is unchanged.
- `transport_upgrade_required` is a server answer to a **version-one** CLI
  pulling a snapshot stored with the version-two transport. The daemon's
  watcher never pulls, so it never sees it; it means an employee should
  upgrade the CLI they use for `sessions pull`/`continue`.
- An older server without the `/v2` routes makes every upload fail
  (`shipping_failed`). The installer's server check exists to prevent that.
  The CLI negotiates the native-session wire (`Neura-Session-Wire: 2` on
  every request); a server whose `/v2` routes are missing (an unstamped
  `404`) is reported as `server_upgrade_required` instead of "not found". In watch mode that counts one failure and
  ends the poll early (nothing else could upload), so health shows
  `shipping_failed` and the next poll retries; the daemon needs no change.
  Older CLIs that do not send the header keep working against an upgraded
  server: they simply do not see records they cannot parse.

To see per-session codes, run `neura sessions sync` once without `--watch`
under the same personal identity; it prints one safe code per omission to
stderr (it also uploads what it can, like the watcher).

Retries continue while the daemon runs, with exponential delays from five
seconds to five minutes. No permanent retry-exhaustion/false-success state
is used: missing CLI or shipping errors remain visible. A watcher surviving
one minute resets the launch delay. SIGTERM/SIGINT cancels supervision,
sends TERM to the child's process group, and escalates to KILL after two
seconds. Child exit/pipes are reaped before daemon return.

### CLI counter protocol

Each watch poll must print and flush one JSON line like:

```json
{"uploaded":2,"skipped":1,"failed":0}
```

All three fields must be nonnegative integers. Lines larger than 4096 bytes,
malformed objects and other output are ignored. Only these numeric counters
are retained; additional fields/native data/error details are never retained.
The CLI reports once per poll. Polls that upload large snapshots can take
much longer than two minutes; see the freshness rules above.
The CLI worker agreed to this protocol; integrated verification remains the
parent's responsibility.

## Coverage and safety limits

Default CLI discovery covers its supported native Claude/Codex/Grok roots
and validated schemas. Which provider versions and layouts are accepted is
the CLI release's decision, not the daemon's: a follow-up Neura change adds
Claude multi-file sessions (`subagents/`, `tool-results/`, all under the
already readable `~/.claude/projects`) and moves exact provider version pins
to minimum floors, and needs no daemon change. No promise of
universal provider/version coverage is made. Missing history, unsupported
schemas, dirty or incomplete native state and unusable Git bindings (other
than "no repository", which uploads labeled) must surface as omissions or
failures through the CLI. A successful zero-upload
poll alone does not prove any particular session exists or can be
continued. The CLI owns stable snapshot capture, exact Git binding,
payload/file limits, rejection of unsafe config (hooks, MCP servers,
execution policy, environment), identity checks and upload auditing.

**No content secret scanning.** Per the founder decision recorded in
neura #444, native session content is no longer scanned for
secrets: nothing is dropped or redacted for looking like a credential.
Protection is client-side encryption before upload, encryption at rest,
verified-employee authorization and audited pulls. Credential and auth
**files** are still excluded **by path**: the CLI only reads its provider
path allowlist (auth/credential stores are never on it), and the systemd
unit's `InaccessiblePaths=` hides `~/.ssh`, `~/.aws`, `~/.gnupg`, `~/.azure`,
`~/.kube`, `~/.docker`, `~/.config/gh`, `~/.config/gcloud`,
`~/.password-store`, `~/.netrc`, `~/.git-credentials` and `~/.pgpass` from
both the daemon and the CLI. Symlink, hard-link and unsafe-path checks are
unchanged.

The Linux service keeps the upstream whole-HOME read-only bind for physical
Git-context resolution, plus explicit default native and managed CLI inputs.
All upstream `InaccessiblePaths=` credential exclusions remain in force;
only daemon state/cache are writable under HOME. The CLI's staging spool is
inside the existing state bind, so the version-two transport added no
writable path, no network permission and no credential exposure. Git metadata outside HOME
requires an approved read-only `BindReadOnlyPaths=` drop-in; without it such a
session uploads labeled `NO REPOSITORY STATE` instead of with its exact
commit. Never unhide credential stores or disable the sandbox to make a Git
binding succeed. Native
snapshot shipping never uploads repository/worktree content; repositories
remain in Git. Custom telemetry source roots are **not** automatically
forwarded as arbitrary native CLI roots.

### Relocated native stores in systemd

Eligible relocated stores under HOME are already covered by its read-only
bind, unless hidden by the credential exclusions. Use an approved deployment
drop-in to set selectors and, when needed, add an explicit **read-only** mount.
For example,
`~/.config/systemd/user/code-telemetry.service.d/native-roots.conf` can contain:

```ini
[Service]
Environment=CLAUDE_CONFIG_DIR=%h/native/claude
Environment=CODEX_HOME=%h/native/codex
Environment=GROK_HOME=%h/native/grok
BindReadOnlyPaths=%h/native/claude %h/native/codex %h/native/grok
```

Use the actual existing, nonsymlink store paths under the employee's HOME,
and include only the providers being relocated. If selectors already come
from approved service enrollment, the drop-in only needs the corresponding
`BindReadOnlyPaths=` entries. These entries add to the unit's existing
read-only binds; do not reset them, remove credential exclusions, add writable
native store mounts or disable the sandbox. Git workspace/linked-worktree
metadata outside HOME still needs its own explicit read-only entries.
Apply and reload/restart the service only through the approved deployment
process. The shipped unit's sandbox remains unchanged.

Devin hosted continuation is not discovered by this local watcher. Its
explicit SAME-HOSTED-SESSION continuation needs the recipient-authorized
hosted path in Neura. This daemon never invokes provider resume commands,
modifies provider homes, or overwrites recipient checkouts.

Installing/upgrading an actual employee agent restarts its service. Do that
only through the approved deployment process; this implementation work did
not run installation, restart employee services or read production sessions.
