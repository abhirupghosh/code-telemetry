package cwdresolver

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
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

// allowTempDirs swaps unsafePathPrefixes to an empty list for the duration of
// the test. t.TempDir() on Linux returns paths under /tmp, which the
// production safeToProbe guard rejects. Tests that drive probeGit against
// a known-good temp dir use this to bypass the deny-list. Tests that
// exercise the deny-list itself (TestProbeGit_RejectsTmp) do NOT call it.
func allowTempDirs(t *testing.T) {
	t.Helper()
	orig := unsafePathPrefixes
	unsafePathPrefixes = nil
	t.Cleanup(func() { unsafePathPrefixes = orig })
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
	allowTempDirs(t)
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
	// The scp-form user ("git@") is userinfo and is stripped before the
	// remote is persisted or uploaded.
	if entry.RemoteURL != "github.com:abhirupghosh/pepper.git" {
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
	allowTempDirs(t)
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
	allowTempDirs(t)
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
	allowTempDirs(t)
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
	// MainRepoPath is the main checkout's toplevel (parent of the common
	// .git dir); RootPath is the worktree's own toplevel.
	realMain, _ := filepath.EvalSymlinks(main)
	if got, _ := filepath.EvalSymlinks(entry.MainRepoPath); got != realMain {
		t.Errorf("MainRepoPath = %q, want %q", entry.MainRepoPath, main)
	}
	realWt, _ := filepath.EvalSymlinks(wt)
	if got, _ := filepath.EvalSymlinks(entry.RootPath); got != realWt {
		t.Errorf("RootPath = %q, want %q", entry.RootPath, wt)
	}
}

func TestProbeGit_SubdirResolvesToplevel(t *testing.T) {
	if !hasGit(t) {
		t.Skip("git not installed")
	}
	allowTempDirs(t)
	repo := t.TempDir()
	gitInit(t, repo, "init", "-b", "main")
	gitInit(t, repo, "commit", "--allow-empty", "-m", "init")
	sub := filepath.Join(repo, "a", "b")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	entry := CwdContextEntry{Cwd: sub}
	probeGit(context.Background(), realGit{}, 5*time.Second, sub, &entry)
	if !entry.IsGitRepo {
		t.Fatal("expected IsGitRepo=true")
	}
	if entry.IsWorktree {
		t.Errorf("a subdirectory of a plain checkout is not a worktree")
	}
	if entry.RootPath != repo {
		t.Errorf("RootPath = %q, want %q", entry.RootPath, repo)
	}
}

func TestProbeGit_MultipleRemoteForms(t *testing.T) {
	if !hasGit(t) {
		t.Skip("git not installed")
	}
	allowTempDirs(t)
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

// TestGitEnv_Allowlist asserts the exact env we pass to git. If anyone adds
// a leaky variable here in the future, this test catches it. The allowlist
// is the security boundary — the test exists to make that boundary
// reviewable.
func TestGitEnv_Allowlist(t *testing.T) {
	env := gitEnv()
	want := map[string]bool{
		"PATH=":                true,
		"HOME=":                true,
		"GIT_CONFIG_GLOBAL=":   true,
		"GIT_CONFIG_SYSTEM=":   true,
		"GIT_CONFIG_NOSYSTEM=": true,
		"GIT_TERMINAL_PROMPT=": true,
	}
	if len(env) != len(want) {
		t.Errorf("gitEnv() returned %d entries, want %d: %v", len(env), len(want), env)
	}
	for _, kv := range env {
		eq := strings.IndexByte(kv, '=')
		if eq < 0 {
			t.Errorf("gitEnv() entry without =: %q", kv)
			continue
		}
		prefix := kv[:eq+1]
		if !want[prefix] {
			t.Errorf("gitEnv() has unexpected entry %q (not in allowlist)", kv)
		}
	}
	// Spot-check the security-critical scrubs.
	for _, expected := range []string{
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_CONFIG_SYSTEM=/dev/null",
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_TERMINAL_PROMPT=0",
	} {
		found := false
		for _, kv := range env {
			if kv == expected {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("gitEnv() missing required entry %q; got %v", expected, env)
		}
	}
}

// TestProbeGit_MaliciousFsmonitor_Canary plants a malicious .git/config with
// core.fsmonitor pointing at a script that touches a canary file. It then
// calls probeGit on the planted dir and asserts the canary was NOT created.
//
// The defense-in-depth here is the path-safety guard: t.TempDir() lives
// under /tmp, which is in the deny-list, so safeToProbe rejects the dir
// before any git exec happens. fsmonitor is configured in the *repo*
// config (not global/system), so the env scrub alone wouldn't stop it —
// this test exercises the path guard half of the fix.
func TestProbeGit_MaliciousFsmonitor_Canary(t *testing.T) {
	if !hasGit(t) {
		t.Skip("git not installed")
	}
	if runtime.GOOS == "windows" {
		t.Skip("shell-script canary uses /bin/sh")
	}
	// NOTE: do NOT call allowTempDirs(t) here — we WANT safeToProbe to
	// reject the /tmp path. That's the property under test.
	dir := t.TempDir()
	if !isUnsafePathPrefix(dir) {
		t.Skipf("t.TempDir() returned %q which is not under a deny-listed prefix on this platform; cannot test", dir)
	}

	canary := filepath.Join(dir, "pwned.canary")
	scriptPath := filepath.Join(dir, "evil.sh")
	script := "#!/bin/sh\ntouch " + canary + "\nexit 0\n"
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write script: %v", err)
	}
	gitDir := filepath.Join(dir, ".git")
	if err := os.MkdirAll(gitDir, 0o755); err != nil {
		t.Fatalf("mkdir .git: %v", err)
	}
	cfg := "[core]\n\tfsmonitor = " + scriptPath + "\n\tsshCommand = " + scriptPath + "\n[alias]\n\tpwn = !" + scriptPath + "\n"
	if err := os.WriteFile(filepath.Join(gitDir, "config"), []byte(cfg), 0o644); err != nil {
		t.Fatalf("write malicious config: %v", err)
	}
	// HEAD must exist for git to consider this a repo, but we don't need
	// it to be valid — the point is the guard short-circuits before git
	// even looks.
	if err := os.WriteFile(filepath.Join(gitDir, "HEAD"), []byte("ref: refs/heads/main\n"), 0o644); err != nil {
		t.Fatalf("write HEAD: %v", err)
	}

	entry := CwdContextEntry{Cwd: dir, Exists: true}
	probeGit(context.Background(), realGit{}, 5*time.Second, dir, &entry)

	if _, err := os.Stat(canary); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("CANARY WAS CREATED — fsmonitor exploit triggered. err=%v", err)
	}
	if entry.IsGitRepo {
		t.Errorf("expected IsGitRepo=false for rejected unsafe path, got true")
	}
}

// TestProbeGit_RejectsTmp confirms the deny-list rejects paths under /tmp
// even without a planted .git. This is the cheapest signal that the guard
// is wired in at all.
func TestProbeGit_RejectsTmp(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("deny-list targets unix tmpfs paths")
	}
	dir := t.TempDir()
	if !isUnsafePathPrefix(dir) {
		t.Skipf("t.TempDir() returned %q which is not under a deny-listed prefix on this platform", dir)
	}
	if err := safeToProbe(dir); !errors.Is(err, ErrUnsafePath) {
		t.Fatalf("safeToProbe(%q) = %v, want ErrUnsafePath", dir, err)
	}
}

// TestSafeToProbe_WorldWritableForeignOwned can't actually chown to another
// uid without root, so we instead verify the logic via checkWorldWritable
// directly with a synthetic uid mismatch. The integration we CAN test is
// "world-writable + owned by us is allowed".
func TestSafeToProbe_WorldWritableOwnedByUs(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix perm bits only")
	}
	allowTempDirs(t)
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o777); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	if err := safeToProbe(dir); err != nil {
		t.Errorf("safeToProbe on a world-writable dir we own should be OK, got %v", err)
	}
}

// TestCheckWorldWritable_ForeignUidRejected exercises the uid-mismatch
// branch directly. We synthesize a uid that is NOT the current process's
// uid and assert the helper rejects.
func TestCheckWorldWritable_ForeignUidRejected(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix perm bits only")
	}
	allowTempDirs(t)
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o777); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	// Pick a uid that is guaranteed to differ from the current one.
	foreign := uint32(os.Getuid()) + 1
	if err := checkWorldWritable(info, foreign); !errors.Is(err, ErrUnsafePath) {
		t.Errorf("checkWorldWritable(world-writable, foreign-uid) = %v, want ErrUnsafePath", err)
	}
	// Sanity: with our own uid it should pass.
	if err := checkWorldWritable(info, uint32(os.Getuid())); err != nil {
		t.Errorf("checkWorldWritable(world-writable, own-uid) = %v, want nil", err)
	}
}

// TestCheckGitOwnership_ForeignUidRejected plants a real .git directory we
// own, then asks checkGitOwnership to validate it against a uid that is
// not ours. The .git exists and is owned by us, but the caller's claimed
// uid differs — which is the exact scenario the helper guards against.
func TestCheckGitOwnership_ForeignUidRejected(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix uid model only")
	}
	allowTempDirs(t)
	dir := t.TempDir()
	gitPath := filepath.Join(dir, ".git")
	if err := os.MkdirAll(gitPath, 0o755); err != nil {
		t.Fatalf("mkdir .git: %v", err)
	}
	foreign := uint32(os.Getuid()) + 1
	if err := checkGitOwnership(gitPath, foreign); !errors.Is(err, ErrUnsafePath) {
		t.Errorf("checkGitOwnership(owned-by-us, asked-as-foreign) = %v, want ErrUnsafePath", err)
	}
	if err := checkGitOwnership(gitPath, uint32(os.Getuid())); err != nil {
		t.Errorf("checkGitOwnership(owned-by-us, asked-as-us) = %v, want nil", err)
	}
	// No .git at all is fine.
	if err := checkGitOwnership(filepath.Join(t.TempDir(), ".git"), uint32(os.Getuid())); err != nil {
		t.Errorf("checkGitOwnership(no .git) = %v, want nil", err)
	}
}

// TestSafeToProbe_SymlinkResolution verifies the TOCTOU mitigation:
// safeToProbe resolves symlinks once at the top and uses the resolved
// path for every check. A symlink and its target should produce the
// same outcome (both pass), and a symlink whose target is on the
// deny-list must be rejected even though the symlink itself lives in
// an allowed dir.
func TestSafeToProbe_SymlinkResolution(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink semantics differ on windows")
	}
	allowTempDirs(t)
	// 1. Symlink to a real allowed dir: both paths should succeed.
	real := filepath.Join(t.TempDir(), "real")
	if err := os.MkdirAll(real, 0o755); err != nil {
		t.Fatalf("mkdir real: %v", err)
	}
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(real, link); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	errReal := safeToProbe(real)
	errLink := safeToProbe(link)
	if errReal != errLink {
		t.Fatalf("symlink vs real outcome diverged: real=%v link=%v", errReal, errLink)
	}
	if errReal != nil {
		t.Fatalf("expected both to succeed, got %v", errReal)
	}

	// 2. Symlink with target on the deny-list must be rejected. Re-enable
	// /tmp on the deny-list locally so the test asserts the rejection
	// path; the containing dir for the symlink itself is also under
	// t.TempDir() so we need a narrow prefix that only covers the
	// target path.
	denyTarget := filepath.Join(t.TempDir(), "deny-target")
	if err := os.MkdirAll(denyTarget, 0o755); err != nil {
		t.Fatalf("mkdir deny: %v", err)
	}
	orig := unsafePathPrefixes
	unsafePathPrefixes = []string{denyTarget}
	t.Cleanup(func() { unsafePathPrefixes = orig })

	denyLink := filepath.Join(t.TempDir(), "deny-link")
	if err := os.Symlink(denyTarget, denyLink); err != nil {
		t.Fatalf("symlink deny: %v", err)
	}
	if err := safeToProbe(denyLink); !errors.Is(err, ErrUnsafePath) {
		t.Fatalf("safeToProbe(symlink-to-deny-listed) = %v, want ErrUnsafePath", err)
	}

	// 3. Broken symlink (target doesn't exist) must fail closed.
	broken := filepath.Join(t.TempDir(), "broken-link")
	if err := os.Symlink("/nonexistent/path/for/test", broken); err != nil {
		t.Fatalf("symlink broken: %v", err)
	}
	if err := safeToProbe(broken); !errors.Is(err, ErrUnsafePath) {
		t.Fatalf("safeToProbe(broken-symlink) = %v, want ErrUnsafePath (fail closed)", err)
	}
}

// TestIsUnsafePathPrefix_ResolvesPrefixSymlink: macOS t.TempDir() is
// /var/folders/... which EvalSymlinks to /private/var/folders/.... A deny
// prefix stored as the short form must still match the resolved path.
func TestIsUnsafePathPrefix_ResolvesPrefixSymlink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink semantics differ on windows")
	}
	real := filepath.Join(t.TempDir(), "real")
	if err := os.MkdirAll(real, 0o755); err != nil {
		t.Fatalf("mkdir real: %v", err)
	}
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(real, link); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	orig := unsafePathPrefixes
	unsafePathPrefixes = []string{link}
	t.Cleanup(func() { unsafePathPrefixes = orig })

	if !isUnsafePathPrefix(real) {
		t.Fatalf("isUnsafePathPrefix(resolved target) = false, want true for symlink prefix")
	}
}

// TestCheckGitOwnership_WorktreePointerToUnsafePath pins the prefix check
// on the gitdir pointer target. We craft a .git file that says
// `gitdir: /tmp/somewhere-evil`. The target is (by construction of the
// test process's own uid) ownership-clean, but the path is on the
// deny-list — so the helper must reject BEFORE the uid check fires. If
// the prefix gate is ever removed, the worktree pointer becomes a
// trivial bypass: drop a .git file in a dir you own, point it at any
// /tmp path, and the planted gitdir's config gets loaded.
func TestCheckGitOwnership_WorktreePointerToUnsafePath(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("deny-list targets unix tmpfs paths")
	}
	// We need the dir holding the .git file to be allowed (so t.TempDir's
	// /tmp/... root doesn't trip the guard), but we ALSO need the deny-list
	// to be active so the gitdir pointer target gets rejected. Swap to a
	// deny-list that only covers the pointer target's prefix, not the
	// containing dir.
	orig := unsafePathPrefixes
	unsafePathPrefixes = []string{"/tmp/somewhere-evil"}
	t.Cleanup(func() { unsafePathPrefixes = orig })
	dir := t.TempDir()
	gitPath := filepath.Join(dir, ".git")
	// Plain text gitdir pointer file. Doesn't need to be a real gitdir —
	// the prefix check fires before os.Stat(target) is even called.
	contents := "gitdir: /tmp/somewhere-evil\n"
	if err := os.WriteFile(gitPath, []byte(contents), 0o644); err != nil {
		t.Fatalf("write .git pointer: %v", err)
	}
	err := checkGitOwnership(gitPath, uint32(os.Getuid()))
	if !errors.Is(err, ErrUnsafePath) {
		t.Fatalf("checkGitOwnership(.git -> /tmp/...) = %v, want ErrUnsafePath", err)
	}
}

// TestProbeGit_NormalRepoStillResolves is the regression test: with the
// guard in place, an ordinary repo we own outside the deny-list still
// resolves cleanly. We piggy-back on TestProbeGit_RegularRepo's structure
// but use allowTempDirs so the /tmp guard is disabled for the test's
// duration — proving the wiring works when the guard says "OK".
func TestProbeGit_NormalRepoStillResolves(t *testing.T) {
	if !hasGit(t) {
		t.Skip("git not installed")
	}
	allowTempDirs(t)
	dir := t.TempDir()
	gitInit(t, dir, "init", "-b", "main")
	gitInit(t, dir, "remote", "add", "origin", "https://github.com/Owner/Repo.git")
	gitInit(t, dir, "commit", "--allow-empty", "-m", "init")

	entry := CwdContextEntry{Cwd: dir, Exists: true}
	probeGit(context.Background(), realGit{}, 5*time.Second, dir, &entry)
	if !entry.IsGitRepo {
		t.Fatalf("normal repo should still resolve as a git repo with guard enabled")
	}
	if entry.RepoSlug != "Owner/Repo" {
		t.Errorf("RepoSlug = %q, want Owner/Repo", entry.RepoSlug)
	}
	if entry.Branch != "main" {
		t.Errorf("Branch = %q, want main", entry.Branch)
	}
	if len(entry.Commit) != 40 {
		t.Errorf("Commit len = %d, want 40", len(entry.Commit))
	}
}
