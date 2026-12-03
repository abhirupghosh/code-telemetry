# Contributing to code-telemetry

Thanks for your interest in improving code-telemetry. This document covers how
to set up a development environment, the checks every change must pass, and
what we expect from a pull request.

By participating you agree to follow the [Code of Conduct](CODE_OF_CONDUCT.md).
To report a security vulnerability, do **not** open a public issue; follow
[SECURITY.md](SECURITY.md) instead.

## Ground rules

- **Privacy comes first.** This daemon reads users' local AI coding transcripts.
  Changes must never widen what is read or uploaded without an explicit,
  documented reason, and must keep existing filtering and credential-stripping
  behavior intact. See [AGENTS.md](AGENTS.md#privacy-and-data-handling) for the
  specific rules; they apply to human contributors too.
- **One logical change per pull request.** Split unrelated fixes, refactors and
  features into separate PRs.
- **Open an issue first for larger changes** (new transcript sources, wire
  format changes, new upload endpoints) so the design can be agreed before you
  invest time in code.

## Development setup

Requirements:

- Go at the version declared in [`go.mod`](go.mod) (currently `go 1.25`). CI uses
  `actions/setup-go` with `go-version: "1.25"`.
- `git` and `make`.
- Linux or macOS. The daemon targets `linux/amd64`, `linux/arm64`,
  `darwin/amd64` and `darwin/arm64`.

```sh
git clone https://github.com/abhirupghosh/code-telemetry.git
cd code-telemetry
make build          # produces bin/code-telemetry with version metadata
./bin/code-telemetry --version
```

Useful Make targets (see the [`Makefile`](Makefile)):

| Target           | What it does                                           |
|------------------|--------------------------------------------------------|
| `make build`     | Build `bin/code-telemetry` with version ldflags        |
| `make test`      | `go test ./... -race -count=1`                         |
| `make vet`       | `go vet ./...`                                         |
| `make fmt-check` | Fail if `gofmt -l .` reports any file                  |
| `make tidy`      | `go mod tidy`                                          |
| `make release`   | Cross-compile release tarballs into `dist/`            |

## Checks CI runs

The [`ci` workflow](.github/workflows/ci.yml) runs on every pull request, on
both `ubuntu-latest` and `macos-latest`. Run the same gates locally before you
open or update a PR:

```sh
gofmt -l .                      # must print nothing
go vet ./...
go test ./... -race -count=1
go build ./...
```

Or, equivalently: `make fmt-check vet test && go build ./...`.

If you changed `go.mod` or imports, also run `make tidy` and commit the
resulting `go.mod` / `go.sum` changes.

## Cross-platform notes

The daemon runs as a per-user service on both supported operating systems, and
the two service managers behave differently. If your change touches file
paths, the filesystem watcher, process supervision, or the install scripts,
test (or at least reason carefully about) both:

- **macOS (launchd):** the LaunchAgent lives in
  [`deploy/launchd/`](deploy/launchd/). Installation steps are in
  [`docs/install-mac.md`](docs/install-mac.md).
- **Linux (systemd user unit):** the unit lives in
  [`deploy/systemd/`](deploy/systemd/) and is heavily sandboxed
  (`ProtectSystem=strict`, `ProtectHome=tmpfs`, explicit bind mounts). A new
  path the daemon reads or writes usually needs a matching change in the
  unit, otherwise it works in `go test` but fails under systemd. See
  [`deploy/systemd/README.md`](deploy/systemd/README.md).
- [`scripts/install.sh`](scripts/install.sh) and
  [`scripts/uninstall.sh`](scripts/uninstall.sh) handle both platforms. Keep
  them POSIX-friendly and idempotent.
- Prefer `filepath` over string path manipulation, and do not assume a
  case-sensitive filesystem (macOS defaults to case-insensitive).

CI runs the test suite on both Linux and macOS, so platform-specific tests
should use build tags or `runtime.GOOS` checks rather than being skipped
silently.

## Tests and fixtures

- Add or update tests for every behavior change. Bug fixes should come with a
  test that fails without the fix.
- Test fixtures (for example `internal/parser/testdata/`) **must be
  synthetic**. Never commit real transcripts, real session IDs, real repository
  URLs from private projects, file paths from your machine, API keys, tokens,
  or anything copied from your own `~/.claude`, `~/.codex` or `~/.grok`
  directories. Write the smallest made-up input that exercises the code path.

## Commit style

We use [Conventional Commits](https://www.conventionalcommits.org/):

```
<type>(<optional scope>): <imperative summary>
```

Common types in this repo: `feat`, `fix`, `docs`, `test`, `refactor`, `style`,
`chore`. Scopes usually name the package, for example `fix(cwdresolver): ...`,
`feat(mesh): ...`, `fix(systemd): ...`. Keep the subject under about 72
characters and explain the "why" in the body.

### Developer Certificate of Origin (DCO)

Every commit must be signed off to certify that you wrote it or otherwise have
the right to submit it under the project's license, as described by the
[Developer Certificate of Origin](https://developercertificate.org/). Add the
sign-off with:

```sh
git commit -s
```

which appends a line like:

```
Signed-off-by: Your Name <you@example.com>
```

Use your real name (or the name you consistently contribute under) and an email
you control. A GitHub `noreply` address is fine. To fix a commit that is
missing the sign-off: `git commit --amend -s` (or
`git rebase --signoff <base>` for several commits).

## Pull requests

- Branch from `main` and open the PR against `main`.
- Fill in the [pull request template](.github/pull_request_template.md),
  including which gates you ran and whether AI tools assisted.
- Describe the problem first, then the change. Link the issue it resolves.
- Keep the diff focused. Drive-by reformatting or unrelated cleanups make
  review harder; send them separately.
- Update documentation in `docs/` or `deploy/` when behavior, configuration,
  or the upload wire format changes.
- CI must be green on both Linux and macOS before a PR is merged.
- Maintainers may ask for changes, split the PR, or decline changes that do
  not fit the project's scope. That is not a judgment on you.

## Contributing with AI coding agents

AI-assisted contributions are welcome. The rules for agents (and for the humans
driving them) live in [AGENTS.md](AGENTS.md). In short:

- You, the human submitter, are responsible for every line. Review and
  understand AI-generated changes before you open the PR, and be ready to
  explain them in review.
- Run the same gates listed above; do not rely on CI to find failures.
- Disclose AI assistance in the PR template. Attribution trailers such as
  `Co-Authored-By:` are allowed, but they do not replace your own DCO
  `Signed-off-by:` line.

## License

By contributing, you agree that your contributions are licensed under the
[GNU Affero General Public License v3.0](LICENSE), the same license as the
project.
