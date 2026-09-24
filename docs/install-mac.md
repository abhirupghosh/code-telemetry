# Mac install handoff — code-telemetry

> Hand this whole document to a Claude Code agent on your Mac and let it run
> the steps autonomously. Every command is concrete; nothing requires
> judgement calls beyond the explicit ones below.

## What this daemon does

`code-telemetry` is a Neura-internal Go daemon that tails three sources on
your Mac and ships parsed events to Neura's
`POST /api/telemetry/events` endpoint:

| Source | Path | What it captures |
|---|---|---|
| Claude Code | `~/.claude/projects/**/*.jsonl` + `~/.claude/history.jsonl` | per-session transcripts + global prompt history |
| Codex CLI | `~/.codex/sessions/**/*.jsonl` | rollout transcripts |
| Conductor (Mac-only) | `~/Library/Application Support/com.conductor.app/conductor.db` | session metadata, linked Linear/GitHub IDs |

On Neura the foundation (NEURA-644) is **live**: per-user bearer tokens
from `/api/me/api-tokens` (`user_api_tokens.token_hash` → `users.id`),
12-type event enum, idempotent batches keyed by
`sha256(external_session_id : type : occurred_at_rfc3339 : intrinsic_id)`.

## Hard safety rules

Before doing anything, the agent must accept the following constraints:

1. **READ ONLY for everything under `~/Library/Application Support/com.conductor.app/`.** Do not write, vacuum, snapshot, or move the Conductor sqlite file. The daemon already opens it `mode=ro&immutable=0`.
2. **Do not restart, kill, or modify Conductor.app.** It must keep running normally.
3. **No `git push --force`. No `--amend` after the first commit. No `--no-verify` to skip hooks. No `--no-gpg-sign`. No modification to `git config`.**
4. If anything below fails, **stop and report** rather than improvise.

## Prerequisites

```bash
# 1. Confirm Go 1.25+ is installed
go version        # want go1.25.x

# 2. Confirm git + curl available
git --version
curl --version

# 3. Confirm the Conductor DB exists (Mac-only, expected)
ls -la "$HOME/Library/Application Support/com.conductor.app/conductor.db"
```

If Go is missing: `brew install go` (then close + reopen terminal so `PATH`
picks it up).

## Step 1 — Clone the daemon repo

```bash
mkdir -p ~/code
cd ~/code
git clone https://github.com/abhirupghosh/code-telemetry.git
cd code-telemetry
git checkout feat/neura-645-neura-event-uploader   # the branch with event-batch shipping
git log --oneline -5
```

If the branch has been merged to `main` by the time you run this, use `main` instead.

## Step 2 — Build the binary

```bash
make build
./bin/code-telemetry --version
```

Expect output like `0.x.y-dirty (<commit-sha> <build-time>)`.

## Step 3 — Get your Neura API token

The token is **per-user** and **is** the identity. Neura hashes it and
maps `user_api_tokens.token_hash` → `users.id`. Mint one yourself:

Log in to the Neura web app, go to Settings → API Tokens, click
"Generate token". Copy it once — it won't be shown again. Use that
same token for the daemon **and** for any `/api/telemetry` queries.

Store it in a temp env var for the next two steps:

```bash
export NEURA_API_TOKEN="<paste-token-here>"
```

Sanity check the token works (any non-401 response is fine — 200 means
"you've already registered before"; 422 means the body shape is wrong;
401 means bad token):

```bash
curl -sS -X POST -H "Authorization: Bearer $NEURA_API_TOKEN" \
  -H "Content-Type: application/json" \
  -d "{\"hostname\":\"$(hostname)\",\"os\":\"darwin\",\"daemon_version\":\"smoke-test\"}" \
  https://api.neura.abhirupghosh.com/api/telemetry/devices/register
```

Expect a JSON body containing `"device_id":"<uuid>"`.

## Step 4 — Persist the token

```bash
# 1. Save to ~/.zshrc so future shells see it
grep -q NEURA_API_TOKEN ~/.zshrc || \
  echo "export NEURA_API_TOKEN=\"$NEURA_API_TOKEN\"" >> ~/.zshrc

# 2. Save to the daemon's env file (per-user, mode 0600)
mkdir -p ~/.config/code-telemetry
umask 077
cat > ~/.config/code-telemetry/env <<EOF
CODE_TELEMETRY_API_KEY=$NEURA_API_TOKEN
EOF
chmod 600 ~/.config/code-telemetry/env
```

## Step 5 — Write the daemon config

```bash
cat > ~/.config/code-telemetry/config.json <<'EOF'
{
  "neura_base_url": "https://api.neura.abhirupghosh.com",
  "upload_interval_seconds": 5,
  "max_batch_bytes": 4194304,
  "max_buffered_bytes": 67108864,
  "max_buffered_events": 100000,
  "http_timeout_seconds": 30,
  "snapshot_interval_seconds": 86400,
  "cwd_resolver": {
    "enabled": true,
    "ttl_hours": 6,
    "backfill_minutes": 15,
    "git_timeout_seconds": 5,
    "upload_enabled": false
  },
  "conductor": {
    "enabled": true,
    "poll_minutes": 15,
    "upload_enabled": false,
    "include_attachments": true,
    "include_diff_comments": false
  }
}
EOF
chmod 600 ~/.config/code-telemetry/config.json
```

**Notes on the toggles:**

- `cwd_resolver.upload_enabled: false` — the resolver still tracks cwds
  locally (so future server-side enrichment can use them), but does NOT
  ship to Neura. `POST /api/telemetry/cwd-context` is a NEURA-646 follow-up.
- `conductor.upload_enabled: false` — same story for
  `POST /api/telemetry/conductor-session-meta` (NEURA-647).
- Once those endpoints ship server-side, flip both flags to `true` and
  restart the daemon. No code change needed.

## Step 6 — Smoke-test in the foreground

Before installing as a background service, run it foreground for 30
seconds to confirm registration + at least one batch ships:

```bash
cd ~/code/code-telemetry
./bin/code-telemetry 2>&1 | tee /tmp/code-telemetry-smoke.log &
SMOKE_PID=$!
sleep 30
kill $SMOKE_PID
echo "--- summary ---"
grep -c "event batch shipped" /tmp/code-telemetry-smoke.log
grep -c "level=WARN" /tmp/code-telemetry-smoke.log
grep -c "level=ERROR" /tmp/code-telemetry-smoke.log
grep "device registered" /tmp/code-telemetry-smoke.log
```

You should see:

- At least one `device registered` line.
- A growing `event batch shipped` count (catchup walks every existing
  `~/.claude/projects/**` and `~/.codex/sessions/**` file).
- Zero `ERROR` lines.
- A handful of `WARN ship failed ... 429 Rate limit exceeded` lines is
  acceptable during catchup; the daemon already paces 150ms between
  batches. Sustained 429s after the first minute would be a bug — file
  one.

If you see `level=WARN msg="transcript parse error"` lines, those are
also OK in moderation: any malformed JSONL line is logged but doesn't
abort the batch.

## Step 7 — Install as a launchd LaunchAgent (Mac autostart)

> The systemd unit in `deploy/systemd/code-telemetry.service` is
> Linux-only. Mac uses launchd. We write the plist below directly
> instead of porting the systemd unit — fewer moving parts.

```bash
mkdir -p ~/Library/LaunchAgents
# Install binary into a stable per-user path so the plist can reference it
mkdir -p ~/.local/bin
install -m 0755 ~/code/code-telemetry/bin/code-telemetry ~/.local/bin/code-telemetry

cat > ~/Library/LaunchAgents/com.neura.code-telemetry.plist <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN"
  "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>com.neura.code-telemetry</string>
  <key>ProgramArguments</key>
  <array>
    <string>$HOME/.local/bin/code-telemetry</string>
  </array>
  <key>EnvironmentVariables</key>
  <dict>
    <key>CODE_TELEMETRY_CONFIG</key>
    <string>$HOME/.config/code-telemetry/config.json</string>
    <key>CODE_TELEMETRY_API_KEY</key>
    <string>$NEURA_API_TOKEN</string>
  </dict>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key>
  <dict>
    <key>SuccessfulExit</key><false/>
    <key>Crashed</key><true/>
  </dict>
  <key>ProcessType</key><string>Background</string>
  <key>Nice</key><integer>10</integer>
  <key>StandardOutPath</key>
  <string>$HOME/Library/Logs/code-telemetry.log</string>
  <key>StandardErrorPath</key>
  <string>$HOME/Library/Logs/code-telemetry.log</string>
  <key>SoftResourceLimits</key>
  <dict>
    <key>NumberOfFiles</key><integer>8192</integer>
  </dict>
</dict>
</plist>
EOF

# Load it (and keep it loaded across reboots)
launchctl unload ~/Library/LaunchAgents/com.neura.code-telemetry.plist 2>/dev/null
launchctl load -w ~/Library/LaunchAgents/com.neura.code-telemetry.plist
launchctl list | grep code-telemetry
```

Expected `launchctl list` output: `<PID>  0  com.neura.code-telemetry`.

If you see a non-zero exit code (e.g. `0  78  com.neura.code-telemetry`),
check the log:

```bash
tail -100 ~/Library/Logs/code-telemetry.log
```

## Step 8 — Verify from Neura's side

```bash
# List your sessions (should grow as the daemon ingests)
curl -sS -H "Authorization: Bearer $NEURA_API_TOKEN" \
  "https://api.neura.abhirupghosh.com/api/telemetry/sessions?limit=5" \
  | python3 -m json.tool

# Tail events from one session
SESSION_ID="<paste an internal id from the above>"
curl -sS -H "Authorization: Bearer $NEURA_API_TOKEN" \
  "https://api.neura.abhirupghosh.com/api/telemetry/sessions/$SESSION_ID/events?limit=3" \
  | python3 -m json.tool
```

You should see `tool`, `external_session_id`, `last_event_at`, then per-event
`type`, `seq`, `occurred_at`, `payload`.

## Step 9 — Sanity checks

- **The daemon never opens Conductor.db for write.** Confirm via `lsof`:
  ```bash
  lsof -p "$(launchctl list | awk '/com.neura.code-telemetry/{print $1}')" \
    | grep conductor.db
  ```
  Expect a single read-only handle.

- **Conductor.app keeps running.** Open the app, confirm sessions show up.

- **Disk + memory are quiet.** Activity Monitor → search "code-telemetry"
  → CPU should be near-zero in steady state, memory under 100 MB.

## Operational notes

- **Uninstall**: `scripts/uninstall.sh` (Linux) doesn't exist for Mac;
  `launchctl unload -w ~/Library/LaunchAgents/com.neura.code-telemetry.plist`
  then `rm` the plist + `~/.config/code-telemetry/`.
- **Upgrade**: `cd ~/code/code-telemetry && git pull && make build &&
  install -m 0755 bin/code-telemetry ~/.local/bin/code-telemetry && \
  launchctl unload ~/Library/LaunchAgents/com.neura.code-telemetry.plist && \
  launchctl load -w ~/Library/LaunchAgents/com.neura.code-telemetry.plist`.
- **Logs**: `~/Library/Logs/code-telemetry.log`. Rotate manually if it
  grows — there's no built-in rotation today.
- **State**: `~/.local/state/code-telemetry/state.json` (per-file
  sync-offset DB). Safe to delete; the daemon will replay every file
  from byte 0 and rely on idempotency_key dedup to keep Neura clean.

## What's NOT in this round

The following intentionally stay deferred — don't try to install them:

- Frontend `/transcripts` page in Neura (no UI for the data yet).
- Server-side cwd-context + Conductor-session-meta endpoints.
- Codex SQLite (`~/.codex/logs_2.sqlite`) row→event mapping. The tailer
  is wired but currently no-ops pending NEURA-648.
- Per-event semantic derivation (tool_name extraction, semantic
  category, MCP parsing). Those live in
  `agent-skills/analysis/pipeline/` as a Python post-processor today;
  moving to a server-side worker against `telemetry_events.payload` is
  a future ticket.
