package cwdresolver

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeUploader records every entry it receives. err, if non-nil, is
// returned from every call.
type fakeUploader struct {
	mu      sync.Mutex
	entries []CwdContextEntry
	err     error
}

func (f *fakeUploader) UploadCwdContext(_ context.Context, entry CwdContextEntry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries = append(f.entries, entry)
	return f.err
}

func (f *fakeUploader) seen() []CwdContextEntry {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]CwdContextEntry, len(f.entries))
	copy(out, f.entries)
	return out
}

// fakeGit returns canned answers keyed by the joined argv. Missing keys
// return ("", error).
type fakeGit struct {
	answers map[string]string
}

func (f fakeGit) run(_ context.Context, _ time.Duration, _ string, args ...string) (string, error) {
	k := strings.Join(args, " ")
	v, ok := f.answers[k]
	if !ok {
		return "", errors.New("not configured: " + k)
	}
	return v, nil
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newTestResolver(t *testing.T, up ContextUploader, git gitRunner) *Resolver {
	t.Helper()
	dir := t.TempDir()
	r, err := New(Config{
		StatePath:     filepath.Join(dir, "cwd-context.json"),
		TTL:           time.Hour,
		BackfillEvery: time.Hour,
		GitTimeout:    time.Second,
		Hostname:      "laptop",
		UploadEnabled: up != nil,
		Uploader:      up,
		Logger:        quietLogger(),
		gitRunner:     git,
		nowFn:         func() time.Time { return time.Unix(1_700_000_000, 0).UTC() },
	})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestObserveExtractsCwds_ClaudeAndCodexShapes(t *testing.T) {
	up := &fakeUploader{}
	r := newTestResolver(t, up, fakeGit{answers: map[string]string{
		"rev-parse --is-inside-work-tree": "false",
	}})

	dir := t.TempDir()
	// Claude-style: top-level "cwd"
	claudeLine := `{"type":"user","cwd":"` + dir + `","ts":"now"}` + "\n"
	// Codex-style: nested in session_meta payload
	codexLine := `{"session_meta":{"payload":{"cwd":"` + dir + `","other":1}}}` + "\n"

	r.Observe([]byte(claudeLine + codexLine))

	// Drain the queue manually (we didn't start the worker).
	got := drainQueue(r, 4)
	if len(got) != 1 {
		// Both lines reference the same cwd; hot cache should dedupe.
		t.Fatalf("expected 1 unique cwd, got %v", got)
	}
	if got[0] != dir {
		t.Errorf("got cwd %q, want %q", got[0], dir)
	}
}

func TestObserve_DifferentCwdsBothEnqueued(t *testing.T) {
	r := newTestResolver(t, nil, fakeGit{answers: map[string]string{
		"rev-parse --is-inside-work-tree": "false",
	}})
	a := t.TempDir()
	b := t.TempDir()
	data := []byte(`{"cwd":"` + a + `"}` + "\n" + `{"cwd":"` + b + `"}` + "\n")
	r.Observe(data)
	got := drainQueue(r, 4)
	if len(got) != 2 {
		t.Fatalf("expected 2 enqueued, got %v", got)
	}
}

func TestEnqueue_TTLDedup(t *testing.T) {
	up := &fakeUploader{}
	now := time.Unix(1_700_000_000, 0).UTC()
	r := newTestResolver(t, up, fakeGit{answers: map[string]string{
		"rev-parse --is-inside-work-tree": "false",
	}})
	r.nowFn = func() time.Time { return now }

	dir := t.TempDir()
	// Preload state with a fresh entry — TTL skip should apply.
	r.state.put(r.cwdHash(dir), CwdContextEntry{
		Cwd:        dir,
		CwdHash:    r.cwdHash(dir),
		Exists:     true,
		IsGitRepo:  true,
		CapturedAt: now.Add(-5 * time.Minute),
	})

	r.Enqueue(dir)
	if got := drainQueue(r, 2); len(got) != 0 {
		t.Fatalf("expected TTL skip, got %v", got)
	}

	// Advance time past TTL → should re-enqueue (must also clear hot cache).
	r.nowFn = func() time.Time { return now.Add(2 * time.Hour) }
	r.hot.now = r.nowFn
	r.hot = newHotCache(100, hotCacheTTL, r.nowFn)
	r.Enqueue(dir)
	if got := drainQueue(r, 2); len(got) != 1 {
		t.Fatalf("expected re-enqueue post-TTL, got %v", got)
	}
}

func TestResolveCwd_MissingDir(t *testing.T) {
	up := &fakeUploader{}
	r := newTestResolver(t, up, fakeGit{})
	entry := r.resolveCwd(context.Background(), "/this/does/not/exist/9f3b")
	if entry.Exists {
		t.Errorf("expected Exists=false")
	}
	if entry.IsGitRepo {
		t.Errorf("expected IsGitRepo=false")
	}
	if entry.CwdHash == "" {
		t.Errorf("expected CwdHash populated even for missing dir")
	}
}

func TestResolveAndShip_UploadsAndPersists(t *testing.T) {
	up := &fakeUploader{}
	r := newTestResolver(t, up, fakeGit{answers: map[string]string{
		"rev-parse --is-inside-work-tree":            "true",
		"rev-parse --git-common-dir":                 "/x/.git",
		"rev-parse --git-dir":                        "/x/.git",
		"config --get remote.origin.url":             "git@github.com:Owner/Repo.git",
		"rev-parse --abbrev-ref HEAD":                "main",
		"rev-parse HEAD":                             "0123456789abcdef0123456789abcdef01234567",
		"rev-parse --show-superproject-working-tree": "",
	}})
	// The path-safety guard added in git.go rejects /tmp by default; this
	// test uses a t.TempDir() under /tmp and would otherwise be skipped
	// by safeToProbe before probeGit ever calls the fake git runner.
	allowTempDirs(t)
	dir := t.TempDir()
	r.resolveAndShip(context.Background(), dir)

	got := up.seen()
	if len(got) != 1 {
		t.Fatalf("expected 1 upload, got %d", len(got))
	}
	if got[0].RepoSlug != "Owner/Repo" {
		t.Errorf("slug = %q", got[0].RepoSlug)
	}
	if !got[0].Exists || !got[0].IsGitRepo {
		t.Errorf("entry flags wrong: %+v", got[0])
	}
	// State should also be persisted.
	stored, ok := r.state.get(r.cwdHash(dir))
	if !ok || stored.Cwd != dir {
		t.Errorf("entry not persisted")
	}
}

func TestResolveAndShip_404DegradesToLocal(t *testing.T) {
	up := &fakeUploader{err: EndpointNotFoundError{URL: "x"}}
	r := newTestResolver(t, up, fakeGit{answers: map[string]string{
		"rev-parse --is-inside-work-tree": "false",
	}})
	dir := t.TempDir()
	r.resolveAndShip(context.Background(), dir)
	if r.uploadEnabled() {
		t.Errorf("expected upload disabled after 404")
	}

	// Subsequent resolves should not call the uploader anymore.
	up.mu.Lock()
	up.entries = nil
	up.mu.Unlock()
	r.resolveAndShip(context.Background(), dir)
	if seen := up.seen(); len(seen) != 0 {
		t.Errorf("expected no more uploads, got %d", len(seen))
	}
}

func TestResolveAndShip_PermanentErrorDoesNotDisable(t *testing.T) {
	up := &fakeUploader{err: PermanentUploadError{Status: 422, Body: "nope"}}
	r := newTestResolver(t, up, fakeGit{answers: map[string]string{
		"rev-parse --is-inside-work-tree": "false",
	}})
	dir := t.TempDir()
	r.resolveAndShip(context.Background(), dir)
	if !r.uploadEnabled() {
		t.Errorf("4xx (not 404) should not disable uploads")
	}
}

func TestUnescapeJSONString(t *testing.T) {
	cases := map[string]string{
		`/tmp/x`:                  `/tmp/x`,
		`/tmp\/x`:                 `/tmp/x`,
		`/home/abhirup/code\/foo`: `/home/abhirup/code/foo`,
		`he said \"hi\"`:          `he said "hi"`,
		`with\\backslash`:         `with\backslash`,
	}
	for in, want := range cases {
		if got := unescapeJSONString(in); got != want {
			t.Errorf("unescape(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestCwdHashStableAndIncludesHostname(t *testing.T) {
	r := newTestResolver(t, nil, fakeGit{})
	a := r.cwdHash("/x")
	b := r.cwdHash("/x")
	if a != b {
		t.Fatal("hash not stable")
	}
	r.cfg.Hostname = "other"
	c := r.cwdHash("/x")
	if a == c {
		t.Fatal("hash should vary with hostname")
	}
}

// drainQueue pulls at most max entries off the queue with a short timeout.
func drainQueue(r *Resolver, max int) []string {
	var out []string
	deadline := time.After(50 * time.Millisecond)
	for len(out) < max {
		select {
		case s := <-r.queueCh:
			out = append(out, s)
		case <-deadline:
			return out
		}
	}
	return out
}
