package cwdresolver

import (
	"context"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestNormalizeRepoSlug(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"git@github.com:abhirupghosh/pepper.git", "abhirupghosh/pepper"},
		{"https://github.com/abhirupghosh/pepper.git", "abhirupghosh/pepper"},
		{"https://github.com/abhirupghosh/pepper", "abhirupghosh/pepper"},
		{"ssh://git@github.com/abhirupghosh/pepper.git", "abhirupghosh/pepper"},
		{"git+ssh://git@github.com/abhirupghosh/pepper.git", "abhirupghosh/pepper"},
		{"https://gitlab.example.com/group/sub/repo.git", "sub/repo"},
		{"", ""},
		{"not-a-url", ""},
		{"git@github.com:OnlyOneSegment", ""},
	}
	for _, c := range cases {
		got := normalizeRepoSlug(c.in)
		if got != c.want {
			t.Errorf("normalizeRepoSlug(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

// hasGit returns true iff git is on PATH. The git-touching tests skip otherwise.
func hasGit(t *testing.T) bool {
	t.Helper()
	_, err := exec.LookPath("git")
	return err == nil
}

func gitInit(t *testing.T, dir string, args ...string) {
	t.Helper()
	full := append([]string{"-C", dir}, args...)
	cmd := exec.Command("git", full...)
	cmd.Env = append(cmd.Environ(),
		"GIT_AUTHOR_NAME=test", "GIT_AUTHOR_EMAIL=t@t",
		"GIT_COMMITTER_NAME=test", "GIT_COMMITTER_EMAIL=t@t",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
}

func TestProbeGit_RegularRepo(t *testing.T) {
	if !hasGit(t) {
		t.Skip("git not installed")
	}
	dir := t.TempDir()
	gitInit(t, dir, "init", "-b", "main")
	gitInit(t, dir, "remote", "add", "origin", "git@github.com:abhirupghosh/pepper.git")
	gitInit(t, dir, "commit", "--allow-empty", "-m", "init")

	entry := CwdContextEntry{Cwd: dir}
	probeGit(context.Background(), realGit{}, 5*time.Second, dir, &entry)

	if !entry.IsGitRepo {
		t.Fatalf("expected IsGitRepo=true")
	}
	if entry.IsWorktree {
		t.Errorf("expected IsWorktree=false in plain repo, got true")
	}
	if entry.RemoteURL != "git@github.com:abhirupghosh/pepper.git" {
		t.Errorf("RemoteURL = %q", entry.RemoteURL)
	}
	if entry.RepoSlug != "abhirupghosh/pepper" {
		t.Errorf("RepoSlug = %q", entry.RepoSlug)
	}
	if entry.Branch != "main" {
		t.Errorf("Branch = %q, want main", entry.Branch)
	}
	if len(entry.Commit) != 40 {
		t.Errorf("Commit len = %d, want 40", len(entry.Commit))
	}
}

func TestProbeGit_NonGitDir(t *testing.T) {
	if !hasGit(t) {
		t.Skip("git not installed")
	}
	dir := t.TempDir()
	entry := CwdContextEntry{Cwd: dir}
	probeGit(context.Background(), realGit{}, 5*time.Second, dir, &entry)
	if entry.IsGitRepo {
		t.Fatalf("expected IsGitRepo=false in empty dir")
	}
}

func TestProbeGit_NoRemote(t *testing.T) {
	if !hasGit(t) {
		t.Skip("git not installed")
	}
	dir := t.TempDir()
	gitInit(t, dir, "init", "-b", "main")
	gitInit(t, dir, "commit", "--allow-empty", "-m", "init")
	entry := CwdContextEntry{Cwd: dir}
	probeGit(context.Background(), realGit{}, 5*time.Second, dir, &entry)
	if !entry.IsGitRepo {
		t.Fatal("expected IsGitRepo=true")
	}
	if entry.RemoteURL != "" || entry.RepoSlug != "" {
		t.Errorf("expected empty remote, got URL=%q slug=%q", entry.RemoteURL, entry.RepoSlug)
	}
}

func TestProbeGit_Worktree(t *testing.T) {
	if !hasGit(t) {
		t.Skip("git not installed")
	}
	main := t.TempDir()
	gitInit(t, main, "init", "-b", "main")
	gitInit(t, main, "remote", "add", "origin", "https://github.com/Owner/Repo.git")
	gitInit(t, main, "commit", "--allow-empty", "-m", "init")

	wtParent := t.TempDir()
	wt := filepath.Join(wtParent, "feature")
	gitInit(t, main, "worktree", "add", "-b", "feature", wt)

	entry := CwdContextEntry{Cwd: wt}
	probeGit(context.Background(), realGit{}, 5*time.Second, wt, &entry)

	if !entry.IsGitRepo {
		t.Fatal("expected IsGitRepo=true in worktree")
	}
	if !entry.IsWorktree {
		t.Errorf("expected IsWorktree=true, got false")
	}
	if entry.MainRepoPath == "" {
		t.Errorf("expected MainRepoPath set")
	}
	if entry.Branch != "feature" {
		t.Errorf("Branch = %q, want feature", entry.Branch)
	}
	// MainRepoPath should resolve to a path containing the main worktree dir.
	if !strings.Contains(filepath.Clean(entry.MainRepoPath), filepath.Base(main)) &&
		filepath.Clean(entry.MainRepoPath) != filepath.Clean(main) {
		// not a hard failure — different git versions return different
		// flavors of "main repo". Just log.
		t.Logf("MainRepoPath = %q (main = %q)", entry.MainRepoPath, main)
	}
}

func TestProbeGit_MultipleRemoteForms(t *testing.T) {
	if !hasGit(t) {
		t.Skip("git not installed")
	}
	forms := []struct {
		remote   string
		wantSlug string
	}{
		{"git@github.com:Owner/Repo.git", "Owner/Repo"},
		{"https://github.com/Owner/Repo.git", "Owner/Repo"},
		{"https://github.com/Owner/Repo", "Owner/Repo"},
		{"ssh://git@github.com/Owner/Repo.git", "Owner/Repo"},
	}
	for _, f := range forms {
		dir := t.TempDir()
		gitInit(t, dir, "init", "-b", "main")
		gitInit(t, dir, "remote", "add", "origin", f.remote)
		gitInit(t, dir, "commit", "--allow-empty", "-m", "init")
		entry := CwdContextEntry{Cwd: dir}
		probeGit(context.Background(), realGit{}, 5*time.Second, dir, &entry)
		if entry.RepoSlug != f.wantSlug {
			t.Errorf("remote %q → slug %q, want %q", f.remote, entry.RepoSlug, f.wantSlug)
		}
	}
}
