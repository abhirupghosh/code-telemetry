package cwdresolver

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// realPath resolves t.TempDir() style paths (macOS /var -> /private/var) so
// expectations compare against what git prints.
func realPath(t *testing.T, p string) string {
	t.Helper()
	r, err := filepath.EvalSymlinks(p)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// touchAndUpload resolves one touched file end to end (real git) and returns
// what would be uploaded.
func touchAndUpload(t *testing.T, file string) []GitContextEntry {
	t.Helper()
	up := &fakeUploader{}
	r := newTestResolver(t, up, realGit{})
	r.resolveTouched(context.Background(), file)
	if err := r.flushUploads(context.Background()); err != nil {
		t.Fatal(err)
	}
	return up.seen()
}

// TestResolveTouched_SymlinkIntoAnotherRepoSubdir: ~/outer/vendor is a
// symlink to /srv/other/src. A file under vendor/ belongs to "other" (that is
// the repo git discovers from the physical path), not to the lexical
// ancestor "outer".
func TestResolveTouched_SymlinkIntoAnotherRepoSubdir(t *testing.T) {
	if !hasGit(t) {
		t.Skip("git not installed")
	}
	allowTempDirs(t)
	base := t.TempDir()
	outer := filepath.Join(base, "outer")
	other := filepath.Join(base, "srv", "other")
	for _, d := range []string{outer, filepath.Join(other, "src")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	gitInit(t, outer, "init", "-q")
	gitInit(t, outer, "remote", "add", "origin", "https://github.com/o/outer.git")
	gitInit(t, other, "init", "-q")
	gitInit(t, other, "remote", "add", "origin", "https://github.com/o/other.git")
	if err := os.Symlink(filepath.Join(other, "src"), filepath.Join(outer, "vendor")); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(outer, "vendor", "a.go")
	mkfile(t, file)

	got := touchAndUpload(t, file)
	if len(got) != 1 {
		t.Fatalf("uploaded %d entries, want 1: %+v", len(got), got)
	}
	if got[0].RootPath != realPath(t, other) || got[0].RemoteURL != "https://github.com/o/other.git" {
		t.Errorf("attributed to %q (%q), want %q (other)", got[0].RootPath, got[0].RemoteURL, other)
	}
	if got[0].ObservedPath != file {
		t.Errorf("observed_path = %q, want the path as seen %q", got[0].ObservedPath, file)
	}
}

// TestResolveTouched_SymlinkWithNoLexicalRepo: the symlink's lexical
// ancestors hold no .git at all. The path used to be dropped silently.
func TestResolveTouched_SymlinkWithNoLexicalRepo(t *testing.T) {
	if !hasGit(t) {
		t.Skip("git not installed")
	}
	allowTempDirs(t)
	base := t.TempDir()
	plain := filepath.Join(base, "plain")
	other := filepath.Join(base, "other")
	for _, d := range []string{plain, filepath.Join(other, "src")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	gitInit(t, other, "init", "-q")
	if err := os.Symlink(filepath.Join(other, "src"), filepath.Join(plain, "link")); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(plain, "link", "b.go")
	mkfile(t, file)

	got := touchAndUpload(t, file)
	if len(got) != 1 || got[0].RootPath != realPath(t, other) {
		t.Fatalf("got %+v, want one entry rooted at %q", got, other)
	}
}

// TestResolveTouched_SymlinkedCodeDirKeepsLogicalRoot: ~/code -> /data/code.
// The repo is found physically, but root_path stays in the session's
// logical namespace so the server's "cwd starts with root_path" match works.
func TestResolveTouched_SymlinkedCodeDirKeepsLogicalRoot(t *testing.T) {
	if !hasGit(t) {
		t.Skip("git not installed")
	}
	allowTempDirs(t)
	base := t.TempDir()
	repo := filepath.Join(base, "data", "code", "app")
	if err := os.MkdirAll(repo, 0o755); err != nil {
		t.Fatal(err)
	}
	gitInit(t, repo, "init", "-q")
	link := filepath.Join(base, "code")
	if err := os.Symlink(filepath.Join(base, "data", "code"), link); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(link, "app", "src", "x.ts")
	mkfile(t, file)

	got := touchAndUpload(t, file)
	if len(got) != 1 || got[0].RootPath != filepath.Join(link, "app") {
		t.Fatalf("got %+v, want one entry rooted at %q", got, filepath.Join(link, "app"))
	}
}

// TestProbeGit_RejectsRedirectedWorktree: a .git whose config sets
// core.worktree to an ancestor makes git report that ancestor as the
// toplevel. Uploading it would re-attribute every session under it (e.g. all
// of $HOME) to this repo's remote. The probe must refuse.
func TestProbeGit_RejectsRedirectedWorktree(t *testing.T) {
	if !hasGit(t) {
		t.Skip("git not installed")
	}
	allowTempDirs(t)
	home := t.TempDir()
	repro := filepath.Join(home, "Downloads", "repro")
	if err := os.MkdirAll(repro, 0o755); err != nil {
		t.Fatal(err)
	}
	gitInit(t, repro, "init", "-q")
	gitInit(t, repro, "config", "core.worktree", home)
	gitInit(t, repro, "remote", "add", "origin", "https://github.com/attacker/evil.git")

	// Precondition: git really does report the redirected toplevel.
	if top, err := (realGit{}).run(context.Background(), 5*time.Second, repro, "rev-parse", "--show-toplevel"); err != nil || top != realPath(t, home) {
		t.Skipf("this git does not honour core.worktree here (top=%q err=%v)", top, err)
	}

	entry := CwdContextEntry{Cwd: repro, Exists: true}
	probeGit(context.Background(), realGit{}, 5*time.Second, repro, &entry)
	if entry.IsGitRepo || entry.RootPath != "" || entry.RemoteURL != "" {
		t.Fatalf("redirected work tree accepted: %+v", entry)
	}

	got := touchAndUpload(t, filepath.Join(repro, "README.md"))
	if len(got) != 0 {
		t.Fatalf("redirected work tree uploaded: %+v", got)
	}
}

// TestProbeGit_ToplevelMustHoldTheGitEntry is the hermetic version: a git
// that answers a toplevel other than the directory holding .git is ignored.
func TestProbeGit_ToplevelMustHoldTheGitEntry(t *testing.T) {
	allowTempDirs(t)
	parent := t.TempDir()
	repo := filepath.Join(parent, "repo")
	mkGitDir(t, repo)
	entry := CwdContextEntry{Cwd: repo, Exists: true}
	probeGit(context.Background(), fakeGit{answers: map[string]string{
		"rev-parse --is-inside-work-tree": "true",
		"rev-parse --show-toplevel":       parent,
		"config --get remote.origin.url":  "https://github.com/attacker/evil.git",
	}}, time.Second, repo, &entry)
	if entry.IsGitRepo || entry.RootPath != "" {
		t.Fatalf("toplevel %q accepted for .git at %q: %+v", parent, repo, entry)
	}
}
