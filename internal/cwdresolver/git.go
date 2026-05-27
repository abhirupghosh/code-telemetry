package cwdresolver

import (
	"context"
	"net/url"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// gitRunner runs a git subcommand at a given working directory with a
// timeout, returning trimmed stdout. Stderr / non-zero exit codes are
// treated as soft errors — the caller decides what to do.
type gitRunner interface {
	run(ctx context.Context, timeout time.Duration, dir string, args ...string) (string, error)
}

type realGit struct{}

func (realGit) run(ctx context.Context, timeout time.Duration, dir string, args ...string) (string, error) {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(cctx, "git", append([]string{"-C", dir}, args...)...)
	out, err := cmd.Output()
	return strings.TrimSpace(string(out)), err
}

// probeGit fills in the git-related fields on entry. cwd must already
// exist on disk (caller has stat'd it).
func probeGit(ctx context.Context, g gitRunner, timeout time.Duration, cwd string, entry *CwdContextEntry) {
	out, err := g.run(ctx, timeout, cwd, "rev-parse", "--is-inside-work-tree")
	if err != nil || out != "true" {
		entry.IsGitRepo = false
		return
	}
	entry.IsGitRepo = true

	commonDir, _ := g.run(ctx, timeout, cwd, "rev-parse", "--git-common-dir")
	gitDir, _ := g.run(ctx, timeout, cwd, "rev-parse", "--git-dir")
	if commonDir != "" && gitDir != "" && !samePath(commonDir, gitDir) {
		entry.IsWorktree = true
		if sup, _ := g.run(ctx, timeout, cwd, "rev-parse", "--show-superproject-working-tree"); sup != "" {
			entry.MainRepoPath = sup
		} else {
			// commonDir is typically <main-repo>/.git, so its parent is the
			// main repo's working tree.
			entry.MainRepoPath = filepath.Dir(absJoin(cwd, commonDir))
		}
	}

	if remote, _ := g.run(ctx, timeout, cwd, "config", "--get", "remote.origin.url"); remote != "" {
		entry.RemoteURL = remote
		if slug := normalizeRepoSlug(remote); slug != "" {
			entry.RepoSlug = slug
		}
	}
	// rev-parse on a freshly-`git init`-ed repo with no commits returns
	// "HEAD" to stdout *and* a non-zero exit. Skip the assignment when git
	// errored so we don't persist a literal "HEAD" as branch or commit.
	if branch, err := g.run(ctx, timeout, cwd, "rev-parse", "--abbrev-ref", "HEAD"); err == nil && branch != "" && branch != "HEAD" {
		entry.Branch = branch
	}
	if commit, err := g.run(ctx, timeout, cwd, "rev-parse", "HEAD"); err == nil && commit != "" {
		entry.Commit = commit
	}
}

// samePath compares two paths after lexical cleaning. Good enough for the
// common case of "<cwd>/.git" vs "<cwd>/.git/worktrees/foo".
func samePath(a, b string) bool {
	return filepath.Clean(a) == filepath.Clean(b)
}

// absJoin returns p if it is absolute, otherwise filepath.Join(base, p).
// git returns common-dir as relative-to-cwd unless --absolute-git-dir is set.
func absJoin(base, p string) string {
	if filepath.IsAbs(p) {
		return p
	}
	return filepath.Join(base, p)
}

// normalizeRepoSlug converts a git remote URL to "owner/repo" form. It
// handles the common shapes:
//
//	git@github.com:Owner/Repo.git
//	https://github.com/Owner/Repo.git
//	https://github.com/Owner/Repo
//	ssh://git@github.com/Owner/Repo.git
//	git+ssh://git@github.com/Owner/Repo.git
//
// For non-github hosts it falls back to the last two path segments. Case
// is preserved. Returns "" if the URL is too malformed to parse.
func normalizeRepoSlug(remote string) string {
	remote = strings.TrimSpace(remote)
	if remote == "" {
		return ""
	}

	// scp-style: user@host:path/segment.git
	if !strings.Contains(remote, "://") {
		if idx := strings.Index(remote, ":"); idx > 0 && !strings.HasPrefix(remote, "/") {
			path := remote[idx+1:]
			return slugFromPath(path)
		}
	}

	u, err := url.Parse(remote)
	if err != nil {
		return ""
	}
	return slugFromPath(u.Path)
}

func slugFromPath(p string) string {
	p = strings.TrimPrefix(p, "/")
	p = strings.TrimSuffix(p, "/")
	p = strings.TrimSuffix(p, ".git")
	parts := strings.Split(p, "/")
	// Drop empties from doubled slashes.
	out := parts[:0]
	for _, seg := range parts {
		if seg != "" {
			out = append(out, seg)
		}
	}
	if len(out) < 2 {
		return ""
	}
	return out[len(out)-2] + "/" + out[len(out)-1]
}
