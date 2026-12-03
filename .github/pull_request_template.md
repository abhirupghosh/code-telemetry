## Summary

<!-- What problem does this solve, and how? Link the issue: "Fixes #123". -->

## Testing

<!-- How did you verify this? Mention manual testing on macOS and/or Linux if relevant. -->

## Checklist

- [ ] `gofmt -l .` prints nothing
- [ ] `go vet ./...` passes
- [ ] `go test ./... -race -count=1` passes
- [ ] `go build ./...` passes
- [ ] Tests added or updated for behavior changes
- [ ] Docs (`docs/`, `deploy/`) updated if behavior, configuration, or the wire format changed
- [ ] This PR is one logical change
- [ ] Every commit is signed off (`git commit -s`, see CONTRIBUTING.md)

### Privacy

- [ ] No secrets, tokens, or real transcript data in code, fixtures, or docs (fixtures are synthetic)
- [ ] This PR does not widen what the daemon reads or uploads, **or** the description explains exactly what changes and why
- [ ] Platform-specific changes considered for both launchd (macOS) and systemd (Linux)

### AI assistance

- [ ] No AI tools were used
- [ ] AI tools assisted with this PR (name them below). I have reviewed and understand every change and can explain it in review.

<!-- Tools used, and what they helped with: -->
