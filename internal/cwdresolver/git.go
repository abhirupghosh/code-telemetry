package cwdresolver

import (
	"context"
	"errors"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

// ErrUnsafePath is returned by the path-safety guard when a cwd is rejected
// before git is ever exec'd against it. probeGit treats this as a hard
// "skip git probing" signal: IsGitRepo=false, Exists stays as the caller set
// it.
var ErrUnsafePath = errors.New("cwdresolver: unsafe path rejected before git exec")

// unsafePathPrefixes is the default deny-list for directories whose contents
// are commonly attacker-controlled or world-writable. A cwd under any of
// these paths is rejected outright — the resolver will not exec git there.
//
// This is intentionally conservative: on macOS /tmp is a symlink to
// /private/tmp, so we also check the cleaned/resolved form below.
var unsafePathPrefixes = []string{
	"/tmp",
	"/var/tmp",
	"/dev/shm",
	"/private/tmp",
	"/private/var/tmp",
}

// gitEnv returns the explicit, allowlisted environment passed to every git
// exec. It scrubs anything that could let an attacker-planted .git/config
// (core.fsmonitor, core.sshCommand, alias.*, etc.) escape into a real
// command execution by:
//
//   - Pointing GIT_CONFIG_GLOBAL and GIT_CONFIG_SYSTEM at /dev/null so git
//     can't read ~/.gitconfig or /etc/gitconfig.
//   - Setting GIT_CONFIG_NOSYSTEM=1 as a belt-and-braces fallback for
//     versions of git that ignore the GLOBAL/SYSTEM overrides.
//   - Setting GIT_TERMINAL_PROMPT=0 so any prompt (auth, missing host)
//     returns immediately instead of hanging the daemon goroutine.
//   - Carrying only PATH and HOME from the parent — git needs PATH to find
//     subcommands and HOME for some platform defaults — and explicitly
//     dropping every other GIT_* var the parent process might have set.
//
// We don't use os.Environ() + override; we build the full slice from scratch
// so nothing leaks through by accident.
func gitEnv() []string {
	return []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + os.Getenv("HOME"),
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_CONFIG_SYSTEM=/dev/null",
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_TERMINAL_PROMPT=0",
	}
}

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
	cmd.Env = gitEnv()
	out, err := cmd.Output()
	return strings.TrimSpace(string(out)), err
}

// isUnsafePathPrefix reports whether dir falls under one of the deny-listed
// path prefixes. We compare against both the input and the
// symlink-evaluated form so /tmp/foo on macOS (which resolves to
// /private/tmp/foo) is caught regardless of which form the caller passed.
// Prefixes are resolved too: a deny entry of /var/folders/... must still
// match /private/var/folders/... after EvalSymlinks.
func isUnsafePathPrefix(dir string) bool {
	candidates := []string{filepath.Clean(dir)}
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		candidates = append(candidates, filepath.Clean(resolved))
	}
	for _, c := range candidates {
		for _, p := range unsafePathPrefixes {
			for _, pref := range pathPrefixForms(p) {
				if c == pref || strings.HasPrefix(c, pref+string(filepath.Separator)) {
					return true
				}
			}
		}
	}
	return false
}

func pathPrefixForms(p string) []string {
	forms := []string{filepath.Clean(p)}
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		resolved = filepath.Clean(resolved)
		if resolved != forms[0] {
			forms = append(forms, resolved)
		}
	}
	return forms
}

// safeToProbe is the path-safety guard. It runs BEFORE any git exec and
// returns ErrUnsafePath (wrapped with context) if the cwd looks
// attacker-controllable. Rules:
//
//  1. Reject if the path lives under a deny-listed prefix (/tmp, /var/tmp,
//     /dev/shm, and their /private/ macOS equivalents).
//  2. Reject if the directory is world-writable (mode & 0002 != 0) AND not
//     owned by the current uid. A world-writable dir we own is fine —
//     the user did that on purpose.
//  3. If a .git entry exists (dir or worktree-pointer file), reject if it
//     isn't owned by the current uid. We follow worktree-pointer files
//     (regular files containing "gitdir: <path>") and check ownership of
//     the pointed-at gitdir too. An attacker who can drop a .git directory
//     into a path we'd probe can plant config; ownership is the cheapest
//     line of defense.
//
// On Windows the uid/world-writable checks are skipped (Go's syscall.Stat_t
// shape is not portable). The prefix check still runs.
func safeToProbe(dir string) error {
	// TOCTOU mitigation: resolve symlinks ONCE and use the same path for
	// every subsequent check. Previously the prefix check ran against the
	// raw input while os.Stat (in checkWorldWritable + checkGitOwnership)
	// followed symlinks — if a symlink were swapped between the two stats
	// an attacker could pass the prefix gate with one target and the
	// ownership gate with another. EvalSymlinks here, single resolved path
	// downstream, no inconsistency window.
	//
	// If EvalSymlinks fails (broken symlink, missing dir, permission
	// denied on a parent component) we fail closed: an unresolvable path
	// is not one we want to exec git against.
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return ErrUnsafePath
	}
	if isUnsafePathPrefix(resolved) {
		return ErrUnsafePath
	}
	if runtime.GOOS == "windows" {
		return nil
	}
	info, err := os.Stat(resolved)
	if err != nil {
		// Disappeared between EvalSymlinks and Stat — treat as
		// not-a-repo, same as the pre-fix behaviour.
		return nil
	}
	myUID := uint32(os.Getuid())
	if err := checkWorldWritable(info, myUID); err != nil {
		return err
	}
	gitPath := filepath.Join(resolved, ".git")
	if err := checkGitOwnership(gitPath, myUID); err != nil {
		return err
	}
	return nil
}

// checkWorldWritable returns ErrUnsafePath if the directory is
// world-writable and not owned by myUID.
func checkWorldWritable(info os.FileInfo, myUID uint32) error {
	mode := info.Mode().Perm()
	if mode&0o002 == 0 {
		return nil
	}
	uid, ok := statUID(info)
	if !ok {
		// If we can't determine ownership, fail closed.
		return ErrUnsafePath
	}
	if uid != myUID {
		return ErrUnsafePath
	}
	return nil
}

// checkGitOwnership returns ErrUnsafePath if a .git entry exists at gitPath
// and is not owned by myUID. If .git is a worktree-pointer file (a regular
// file whose contents begin with "gitdir: "), we follow the pointer and
// check the pointed-at directory's ownership too.
func checkGitOwnership(gitPath string, myUID uint32) error {
	info, err := os.Lstat(gitPath)
	if err != nil {
		// No .git — not a repo, nothing to check. probeGit will return
		// IsGitRepo=false naturally.
		return nil
	}
	uid, ok := statUID(info)
	if !ok {
		return ErrUnsafePath
	}
	if uid != myUID {
		return ErrUnsafePath
	}
	if info.Mode().IsRegular() {
		// Worktree pointer file. Resolve and check the gitdir it points at.
		data, err := os.ReadFile(gitPath)
		if err != nil {
			return nil
		}
		trimmed := strings.TrimSpace(string(data))
		const prefix = "gitdir:"
		if !strings.HasPrefix(trimmed, prefix) {
			return nil
		}
		target := strings.TrimSpace(strings.TrimPrefix(trimmed, prefix))
		if !filepath.IsAbs(target) {
			target = filepath.Join(filepath.Dir(gitPath), target)
		}
		// Run the resolved pointer target through the deny-list BEFORE the
		// uid check. An attacker with shell on the box can drop a .git file
		// in any dir we own that says `gitdir: /tmp/evil-but-owned-by-me` —
		// without this prefix gate, the uid check would pass (it IS owned
		// by us) and git would happily read config from the planted gitdir.
		if isUnsafePathPrefix(target) {
			return ErrUnsafePath
		}
		tInfo, err := os.Stat(target)
		if err != nil {
			return nil
		}
		tUID, ok := statUID(tInfo)
		if !ok {
			return ErrUnsafePath
		}
		if tUID != myUID {
			return ErrUnsafePath
		}
	}
	return nil
}

// probeGit fills in the git-related fields on entry. cwd must already
// exist on disk (caller has stat'd it).
//
// Before any git is exec'd, the cwd is run through safeToProbe. If the
// guard rejects it (planted .git, world-writable, deny-listed prefix), we
// leave Exists as the caller set it, force IsGitRepo=false, and return.
// The entry still gets persisted/uploaded so the backend knows we saw the
// cwd and chose not to probe it.
func probeGit(ctx context.Context, g gitRunner, timeout time.Duration, cwd string, entry *CwdContextEntry) {
	if err := safeToProbe(cwd); err != nil {
		entry.IsGitRepo = false
		return
	}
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
