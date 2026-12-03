# Security Policy

code-telemetry runs on developer machines and handles private AI coding
transcripts and repository metadata, so we take security reports seriously.

## Reporting a vulnerability

**Please do not report security vulnerabilities through public GitHub issues,
discussions, or pull requests.**

Report them privately through GitHub's private vulnerability reporting:

1. Go to the repository's **Security** tab.
2. Click **Report a vulnerability**
   (direct link: <https://github.com/abhirupghosh/code-telemetry/security/advisories/new>).
3. Describe the issue, the affected version (`code-telemetry --version`), your
   OS, and steps to reproduce. A minimal proof of concept helps.

Do not include real transcripts, tokens, or other personal data in the report.
Use synthetic examples.

## What to expect

- We aim to acknowledge reports within 7 days.
- We will investigate, keep you informed of progress, and coordinate a fix and
  disclosure timeline with you.
- Once a fix is released we will publish a GitHub Security Advisory and credit
  you, unless you prefer to remain anonymous.

## Scope

In scope, for example:

- Reading or uploading data the daemon is not supposed to read or upload
  (for example, files outside the documented transcript locations, or data
  from excluded directories).
- Leaking credentials or tokens, in logs, uploads, or child process
  environments.
- Command execution through crafted transcripts, repository config, or file
  paths.
- Weaknesses in the install scripts, the launchd agent, or the systemd unit
  sandbox that let the daemon do more than intended.

Out of scope: vulnerabilities in the server the daemon uploads to, in the
upstream AI tools whose transcripts it reads, or in third-party dependencies
that are not reachable through code-telemetry (please report those upstream).

## Supported versions

Security fixes are made on `main` and shipped in the next tagged release. We
do not backport fixes to older releases. Please upgrade to the latest release
before reporting.
