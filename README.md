# code-telemetry

Lightweight per-laptop daemon that tails Claude Code and Codex transcript
files and ships new bytes to Neura.

> Internal distribution only.

## What it does

Watches `~/.claude/projects/**/*.jsonl` and `~/.codex/sessions/**/*.jsonl`,
plus the top-level prompt-history files and `~/.codex/logs_2.sqlite`, and
ships new bytes / rows to Neura with byte-offset idempotency.

## Quick start

```sh
go build -o bin/code-telemetry ./cmd/code-telemetry
CODE_TELEMETRY_NEURA_URL=https://neura.abhirupghosh.com \
CODE_TELEMETRY_API_KEY=... \
./bin/code-telemetry
```

## Configuration

Config lives at `~/.config/code-telemetry/config.json`. Environment
variables override individual fields:

- `CODE_TELEMETRY_NEURA_URL` — Neura base URL
- `CODE_TELEMETRY_API_KEY` — Neura API key
- `CODE_TELEMETRY_CONFIG` — override config file path
