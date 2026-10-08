# Adversarial review: `feat/git-context-upload` (2026-09-24)

## Scope

This review covers the branch `feat/git-context-upload` in `abhirupghosh/code-telemetry` against
`origin/main`. The four commits under review are `986a180`, `ec48121`, `50d8e1c` and `56466ae`.

The branch does the following:

- Resolves the git toplevel of each session cwd and of each absolute file path a tool call touched,
  using `git -C <dir> rev-parse`.
- Caches the result by root.
- Strips `file://` and remote userinfo.
- Batches `kind=cwd` and `kind=touched_path` entries (at most 500 per request) to
  `POST /api/telemetry/git-context`, and disables upload on a 404.
- Bumps `ResolverVersion` to 2 and turns upload on by default.
- Adds `BindReadOnlyPaths=%h` to the systemd user unit.

The wire contract is `docs/git-context-endpoint.md` (v1).

Two choices were already decided and were not reopened: `git_context` (rank 3) may replace `mcp`
(rank 2), and touched-path matches are written at the `file_paths` rank (1). This review did not
find a problem in how either is implemented on the daemon side, because the daemon does not write
ranks.

This record also covers one required change that did not come from the reviewers: `GOMEMLIMIT`
added to the unit after today's production memory incident.

## Reviewers

| Reviewer | Ran | Notes |
|---|---|---|
| Codex (`codex exec --sandbox read-only`) | Yes, exit 0 | Codex's shell sandbox did not start (bubblewrap/user-namespace error), so it reviewed only the inlined 2,588-line diff. It did not run tests, look at surrounding code or check the backend. Its line numbers were not verified. |
| Opus, fresh-context adversarial | Yes | Ran `go vet` and `go test -race` plus scratch experiments in `/tmp` copies. It briefly created two empty files and a scratch directory in `$HOME` through a transient `systemd-run` whose sandbox was not applied, and deleted them straight away. |
| Resolver (this record) | — | Reproduced or reasoned through each finding against the code, fixed the real ones with regression tests, and ran the gates. |

## Consensus

| # | Finding | Codex | Opus | Verdict | Resolution |
|---|---|---|---|---|---|
| 1 | Resolver state is marked fresh before the upload succeeds, and the backlog is kept only in memory. After a 404, crash or restart, fresh entries are not sent until the TTL expires, and a deleted worktree's context is lost. | major | (part of O4) | **Real** | Fixed in `e997fbd` |
| 2 | Batches are capped by entry count only. 500 entries with long paths go over the 1 MiB body limit, and the resulting 413 drops the whole batch. | major | — | **Real** (needs an average entry above ~2 KiB, so rare but reachable) | Fixed in `fee6dc2` |
| 3 | Touched-path discovery walks lexical ancestors. A symlink into another repo is credited to the outer repo, or dropped. | major | — | **Real**, reproduced with real git | Fixed in `7bb3986` |
| 4 | `Observe` resets `lastCwd` on every call, so a relative `apply_patch` path in a later read is dropped. | major | — | **Real** for the streaming case. The claim that the cwd is "resolver-global" is **not** real: it was local to each call, so sessions could not see each other's cwd. | Fixed in `802c028` |
| O1 | The patch-header regex matches inside tool output. The daemon then stats attacker-supplied paths such as `/net/<host>/...` (automount triggers a network contact and blocks the worker). | — | major | **Real**, reproduced | Fixed in `7e02d73` |
| O2 | `core.worktree` in repo-local config redirects `--show-toplevel`. An extracted archive can make the daemon upload `root_path=/home` with an attacker's remote. | — | minor | **Real**, reproduced with real git and the daemon's `gitEnv` | Fixed in `7bb3986` |
| O3 | `hotCache.order` grows without bound when expired keys are re-marked. | — | minor | **Real** | Fixed in `7dd41c7` |
| O4 | A 404 disables upload for the life of the process and discards the backlog, with no re-probe. | — | minor | **Real**. Rolling out the daemon before the backend route leaves hosts silent until restart. | Fixed in `e997fbd` (pause and backoff, backlog kept) |
| O5 | `Enqueue`/`EnqueueTouched` mark a key hot before a non-blocking send. A dropped key stays suppressed for an hour. | — | minor | **Real** | Fixed in `7dd41c7` |
| X | Production: RSS reached 612 MB against `MemoryHigh=512M`. The GC never sees the cgroup. | — | — | Required change | Fixed in `d524e71` (`GOMEMLIMIT=400MiB` plus a guard test) |

No finding was rejected.

## Fixes

### `7dd41c7` fix(cwdresolver): bound hot-cache order and un-mark dropped enqueues (O3, O5)

- `hotCache.order` is compacted to one entry per live key, at the key's newest position, whenever it
  grows past `2*len(stamps)+64`. It is also compacted before capacity eviction.
- When a queue send is dropped, `Enqueue` and `EnqueueTouched` now call `forget()`.
- Tests: `TestHotCache_OrderStaysBounded` simulates a week of 15-minute backfills over 2,000 keys and
  checks that `order` stays bounded. Also `TestHotCache_CompactKeepsNewestPosition` and
  `TestEnqueue_FullQueueDoesNotSuppressRetry`.

### `7e02d73` fix(cwdresolver): read patch headers only from tool calls, skip automounts (O1)

- Patch headers are now extracted only from lines whose transcript-level `"type"` is
  `custom_tool_call`, `function_call` or `local_shell_call` and that mention `apply_patch`. The match
  requires a bare quote, so `*_output` lines and escaped look-alikes inside output strings do not
  qualify.
- As a second layer, `touchedDir` refuses paths under `/net` and `/Network` before any `stat`.
- Tests:
  - New cases in `TestExtractTouchedPaths_PerProvider`: a shell heredoc `function_call`, which is
    still extracted; and a `function_call_output`, a `custom_tool_call_output`, a Claude
    `tool_result` and an escaped fake `"type":"function_call"`, all of which are ignored.
  - `TestResolveTouched_SkipsAutomountPrefixes`.

### `7bb3986` fix(cwdresolver): discover repos physically and pin toplevel to the .git (3, O2)

- `dirRootCache.lookup` resolves symlinks (`EvalSymlinks`) and walks the physical path, keeping the
  cache keyed by physical directory.
- It then maps the root back to the deepest logical ancestor that resolves to it, so
  `~/code -> /data/code` still reports `~/code/app`. When no such ancestor exists, it reports the
  physical root.
- `probeGit` finds the `.git` the way git does: starting from the physical cwd. The ancestor
  ownership guard now checks that `.git`.
- `probeGit` accepts `--show-toplevel` only when it is physically the directory that holds that
  `.git`. Linked worktrees and submodules keep their `.git` file at their own toplevel, so they are
  unaffected.
- Tests use real git: `TestResolveTouched_SymlinkIntoAnotherRepoSubdir`,
  `TestResolveTouched_SymlinkWithNoLexicalRepo`,
  `TestResolveTouched_SymlinkedCodeDirKeepsLogicalRoot` and `TestProbeGit_RejectsRedirectedWorktree`.
  One hermetic test, `TestProbeGit_ToplevelMustHoldTheGitEntry`, uses a fake git.
- Four of these tests were confirmed to fail on the pre-fix code.
- Existing fake-git tests now create a `.git` directory through the `mkGitDir` helper.

### `802c028` fix(cwdresolver): remember the last cwd per transcript across reads (4)

- The new `ObserveFile(source, data)` keeps the last cwd per transcript in a map, which resets
  wholesale past 8,192 sources. The daemon now calls `ObserveFile(path, buf)`.
- `Observe(data)` keeps its per-call scope.
- Backfill passes the cwd from the head sample to the tail sample locally, so it never overwrites the
  live tailer's value.
- Tests: `TestObserveFile_CwdCarriesAcrossChunks` (cwd in one read, patch in a later one),
  `TestObserveFile_SessionsDoNotShareCwd` (interleaved transcripts) and
  `TestObserveFile_SourceMapBounded`.

### `e997fbd` fix(cwdresolver): persist upload acks and pause, not disable, on 404 (1, O4)

- State entries gain `uploaded` (`omitempty`). It is set when their pending slot is acknowledged
  with a 2xx or permanently rejected.
- Each pending slot records the state keys it carries, capped at 256.
- `markUploaded` skips entries that were re-resolved after the send.
- `New()` re-queues every current-version git context that is not flagged as uploaded. It does this
  directly from state, with no git probe.
- A 404 pauses upload for 1h, doubling up to a 24h cap, and the pause resets on success. The backlog
  is kept, up to the existing 5,000 cap.
- `Flush` now uploads **before** it writes state. Before this change, the acknowledgements from a
  shutdown flush never reached disk. The regression test caught this.
- Tests:
  - `TestFlushUploads_404PausesWithBackoffAndKeepsBacklog`, which covers the 1h pause, the re-probe,
    the 2h second pause and eventual delivery.
  - `TestUploadPause_CappedAtMax`.
  - `TestUpload_UnackedContextSurvivesRestart`, Codex's requested case: a 404, then a restart inside
    the TTL with the directory already deleted, then successful delivery with zero git execs, then a
    second restart that sends nothing.
  - `TestUpload_PermanentRejectNotResentOnRestart` and `TestMarkUploaded_SkipsNewerCapture`.
- README, the config comment, `install.sh` and the contract doc's client-behaviour table were updated
  to match. The change is daemon-side only; the wire format is unchanged.

### `fee6dc2` fix(cwdresolver): bound git-context batches by bytes and split on 413 (2)

- `nextBatch` stops at 500 entries **or** 768 KiB of encoded entries, whichever comes first. It
  always takes at least one entry.
- If the server answers 413 for a multi-entry batch, the batch is halved and retried. Only a single
  entry that still gets a 413 is dropped.
- Tests: `TestFlushUploads_ByteBoundedBatches` uses a fake server that enforces the real 1 MiB body
  limit and 500-entry limit, with about 2.9 KiB per entry; all 500 entries arrive and no batch gets a
  413. `TestFlushUploads_413SplitsInsteadOfDropping` covers the split.

### `d524e71` fix(systemd): cap the Go heap below MemoryHigh with GOMEMLIMIT=400MiB (X)

- The unit now sets `Environment=GOMEMLIMIT=400MiB`, with a comment that explains today's incident.
- Why 400 MiB:
  - It is above the projected steady-state peak of about 256 MiB (the 64 MiB buffer × 3 plus 64 MiB
    base), so a full, healthy backlog never pushes the GC into constant collection.
  - It leaves 112 MiB under `MemoryHigh=512M` for memory that `GOMEMLIMIT` does not count: the
    binary's text, page cache charged to the cgroup from reading transcripts, and heap pages not yet
    returned to the OS.
  - If the live heap ever really exceeds the limit, Go's GC CPU limiter caps GC at about 50% CPU.
- Test: `TestGoMemLimitSitsBetweenPeakAndMemoryHigh` parses the unit. It was mutation-checked: it
  fails at 480 MiB (only 32 MiB of headroom), at 200 MiB (below the peak), at 600 MiB (above
  `MemoryHigh`) and when the directive is missing.

## Rejected findings

None. One part of finding 4 did not hold: the claim that `lastCwd` was shared across the whole
resolver and that concurrent sessions could pick up each other's cwd. `lastCwd` was a local variable
in each `Observe` call, and each call covered one file's chunk, so that cross-session case could not
happen. The rest of finding 4, the streaming case, was real and was fixed.

## Followups

1. **Watchdog / pprof.** Deliberately left out of this branch. Add a liveness watchdog that can
   report `stalled` from outside the throttled process, for example `WatchdogSec=` plus
   `sd_notify`, and an opt-in localhost pprof endpoint so the next memory incident can be profiled
   in place.
2. **Allocation in the backfill `filepath.WalkDir`.** This is the source of today's 612 MB RSS.
   `GOMEMLIMIT` limits the damage but does not fix the cause. Prune the walk by directory mtime,
   skip subagent and archive trees, and avoid a `d.Info()` call on every file.
3. **`BindReadOnlyPaths=%h` exposes `~/.ssh`, `~/.aws`, `~/.gnupg` and similar to a process that
   parses attacker-influenced transcript text.** This was a deliberate trade-off. Tighten it with
   `InaccessiblePaths=` for the credential directories, or bind only the configured code roots.
4. **The sandbox can silently do nothing.** On Ubuntu 24.04 with systemd 255 and
   `apparmor_restrict_unprivileged_userns=1`, Opus observed the user-unit mount namespacing being
   skipped entirely. This happens before and after this branch. Detect it at startup and report it in
   `health.json`.
5. **Network filesystems beyond `/net` and `/Network`.** An sshfs or NFS mount under `$HOME` still
   passes the `.git` ownership guard with a server-chosen uid. Consider a `statfs` filesystem-type
   check before probing. The paths now come only from tool-call arguments, which the agent itself
   already accessed.
6. **Server-side check.** The upsert is keyed on `(user, hostname, root_path)` for both kinds.
   Confirm it ignores an entry whose `captured_at` is older than the stored row. A restart re-queue,
   or a `cwd` and a `touched_path` for the same root, must not let an older context overwrite a newer
   one.
7. **macOS.** `GOMEMLIMIT` is only in the systemd unit. Set a default in the binary with
   `debug.SetMemoryLimit` when the environment variable is unset, or add it to the launchd plist that
   `docs/install-mac.md` produces.
8. `GOOS=windows go build ./...` fails in `internal/daemon/daemon.go` (`syscall.Stat_t`). The failure
   is already on `main`, and Windows is not in the Makefile's `PLATFORMS` list.

## Residual risks

- **Git exec surface.** It is safe only because the subcommands used (`rev-parse`, `config --get`)
  have no config-driven way to execute a command while `GIT_CONFIG_GLOBAL` and `GIT_CONFIG_SYSTEM`
  point at `/dev/null`. Adding any command that reads the index (`status`, `diff`) would make a
  planted `core.fsmonitor` an RCE.
- **Repos that legitimately set `core.worktree` to another directory are no longer attributed.**
  This was accepted because the redirect is exactly the attack.
- **Codex sessions after a daemon restart.** If the daemon restarts in the middle of a Codex session,
  relative patch paths are dropped until the next `turn_context` line re-establishes the cwd. The
  per-transcript cwd map lives in memory only.
- **One-time resend after upgrade.** Hosts that ran the pre-fix build have v2 state with no
  `uploaded` flag, so they re-send those contexts once on the first start. The server upsert is
  idempotent.
- **Extra cost of symlink-aware discovery.** It adds one `EvalSymlinks` per unique touched path per
  hour, plus a few more when a symlink is involved. This is negligible next to the git execs it
  gates.

## Gates

Run at `d524e71`, the last fix commit, in `/home/abhirup/code/code-telemetry-wt/git-context`.

| Gate | Result |
|---|---|
| `gofmt -l .` | empty |
| `go vet ./...` | clean |
| `go test ./... -race -count=1` | all 12 packages with tests `ok` (`cmd/code-telemetry` has no test files) |
| `systemd-analyze --user verify deploy/systemd/code-telemetry.service` | no output, exit 0 |
| `GOOS=darwin GOARCH=arm64 go build ./...` | ok |

## Deploy notes

- **Order.** Deploy the Neura `/api/telemetry/git-context` route first if you can, but it is no
  longer required. A daemon that sees a 404 pauses with backoff (1h, doubling to 24h), keeps its
  backlog, and starts delivering once the route exists, with no restart. It holds back at most 24h
  after the route lands.
- **Unit file changed** (`GOMEMLIMIT=400MiB`, and `BindReadOnlyPaths=%h` from the branch). Existing
  hosts must re-install the unit (`scripts/install.sh`, or copy
  `deploy/systemd/code-telemetry.service`), then run
  `systemctl --user daemon-reload && systemctl --user restart code-telemetry`. Replacing the binary
  alone does not apply the memory limit.
- **Local state file.** `~/.local/state/code-telemetry/cwd-context.json` gains an `uploaded` field.
  Older binaries ignore it. The `ResolverVersion` 2 bump re-resolves every known cwd once after the
  upgrade, so expect a short burst of git execs and one large upload spread over 768 KiB / 500-entry
  batches.
- **Wire contract.** v1 is unchanged: same fields, and `resolver_version` is still 2. Only the
  daemon's client behaviour in `docs/git-context-endpoint.md` changed (the 404 pause, byte-bounded
  batches, split on 413, restart re-queue). The server should keep answering 413 for bodies that are
  too large; the daemon now splits instead of dropping.
- **Verify after deploy:**
  - `systemctl --user show code-telemetry -p Environment` includes `GOMEMLIMIT=400MiB`.
  - `journalctl --user -u code-telemetry` shows no repeating "pausing upload" warnings once the
    route is live.
  - `health.json` stays `ok`, and RSS stays under 512M on the host with 12.6k transcripts.
