# AGENTS.md

Rules for AI coding agents (Claude Code, Codex, Cursor, Copilot, Aider, and
similar tools) working in this repository. These rules are tool-agnostic and
are the canonical source; tool-specific files such as `CLAUDE.md` only point
here. Human contributors should also read [CONTRIBUTING.md](CONTRIBUTING.md).

## Project in one paragraph

code-telemetry is a per-user Go daemon (module
`github.com/abhirupghosh/code-telemetry`, entry point `cmd/code-telemetry`)
that tails local AI coding agent transcripts (Claude Code, Codex, Grok),
resolves the git context of the files they touch, and uploads new data to a
Neura server with byte-offset idempotency. It runs under launchd on macOS
(`deploy/launchd/`) and a sandboxed systemd user unit on Linux
(`deploy/systemd/`). Packages live under `internal/`; design notes live in
`docs/`.

## Before proposing any change

Run every gate CI runs, from the repository root, and make sure all pass:

```sh
gofmt -l .                      # must print nothing; fix with gofmt -w <file>
go vet ./...
go test ./... -race -count=1
go build ./...
```

Do not hand a change back to the human, push, or open a pull request while any
gate fails. Do not use CI as your test runner. If a gate cannot run in your
environment, say so explicitly instead of claiming success.

## Scope and change discipline

- **One logical change per pull request.** Do not bundle unrelated fixes,
  refactors, or formatting churn.
- Prefer the smallest change that solves the problem. Do not add
  dependencies, new transcript sources, new upload endpoints, or new
  configuration knobs unless the task asks for them.
- Keep behavior identical on macOS and Linux unless the task is
  platform-specific. If the daemon reads or writes a new path, update the
  systemd unit's sandbox (`deploy/systemd/code-telemetry.service`) and the
  launchd plist as needed, and say so in the PR.
- Add or update tests for every behavior change. A bug fix needs a test that
  fails without it.
- Follow existing patterns in the package you are editing. Do not rename
  public symbols or move packages as a side effect.
- Commit messages use Conventional Commits (`fix(parser): ...`,
  `feat(mesh): ...`) and carry a DCO `Signed-off-by:` line from the human
  submitter (`git commit -s`).

## Privacy and data handling

This daemon processes users' private transcripts, prompts, file paths, and
repository metadata. Treat that as sensitive data.

- **Never commit secrets.** No API keys, bearer tokens, OAuth files,
  `auth.json`, `.env` files, cookies, or private keys, in code, tests,
  fixtures, docs, or commit messages.
- **Fixtures must be synthetic.** Never copy real transcripts, prompts, tool
  outputs, session IDs, usernames, home-directory paths, hostnames, or private
  repository URLs into `testdata/` or test code. Hand-write minimal made-up
  inputs (for example `/home/user/project`, `https://example.com/repo.git`).
- **Keep the privacy and safety behavior intact.** In particular, do not
  weaken or remove, without an explicit maintainer-approved reason:
  - the directory and file skip lists in `internal/sources/` that keep
    heavy or non-transcript provider data (tool results, terminals,
    compaction, file history, caches) from being read or uploaded;
  - the rejection of remote URLs that still carry credentials in
    `internal/commitlog/`;
  - the allowlisted, scrubbed environment used for `git` execs in
    `internal/cwdresolver/` and for the supervised CLI in
    `internal/sessionsync/`, which keep credentials and hostile git config
    from leaking into child processes;
  - the systemd sandboxing directives in `deploy/systemd/`.
- Any change that widens what is read from disk or sent over the network must
  say so plainly in the PR description, with the reason.
- Do not log transcript contents, tokens, or full request bodies. Log
  identifiers and sizes instead.
- Do not add telemetry, analytics, or network calls to third parties.

## Human responsibility

- The human who submits an AI-assisted change must review it, understand it,
  and be able to explain and defend it in review. "The agent wrote it" is not
  an answer to a review question.
- Disclose AI assistance in the pull request template.
- Agents must not merge pull requests, change repository settings, or push to
  `main`.

## Attribution

Attribution trailers for AI tools are allowed, for example:

```
Co-Authored-By: <Agent Name> <noreply@example.com>
```

They are optional and do not replace the human submitter's
`Signed-off-by:` line.
