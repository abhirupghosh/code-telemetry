package cwdresolver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeUploader records every batch it receives. err, if non-nil, is
// returned from every call.
type fakeUploader struct {
	mu        sync.Mutex
	batches   [][]GitContextEntry
	deviceIDs []string
	hostnames []string
	entries   []GitContextEntry
	err       error
}

func (f *fakeUploader) UploadGitContext(_ context.Context, deviceID, hostname string, entries []GitContextEntry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := append([]GitContextEntry(nil), entries...)
	f.batches = append(f.batches, cp)
	f.deviceIDs = append(f.deviceIDs, deviceID)
	f.hostnames = append(f.hostnames, hostname)
	f.entries = append(f.entries, cp...)
	return f.err
}

func (f *fakeUploader) seen() []GitContextEntry {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]GitContextEntry, len(f.entries))
	copy(out, f.entries)
	return out
}

func (f *fakeUploader) batchSizes() []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]int, len(f.batches))
	for i, b := range f.batches {
		out[i] = len(b)
	}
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
		Cwd:             dir,
		CwdHash:         r.cwdHash(dir),
		Exists:          true,
		IsGitRepo:       true,
		CapturedAt:      now.Add(-5 * time.Minute),
		ResolverVersion: ResolverVersion,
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
	// The path-safety guard added in git.go rejects /tmp by default; this
	// test uses a t.TempDir() under /tmp and would otherwise be skipped
	// by safeToProbe before probeGit ever calls the fake git runner.
	allowTempDirs(t)
	dir := t.TempDir()
	mkGitDir(t, dir)
	r := newTestResolver(t, up, fakeGit{answers: map[string]string{
		"rev-parse --is-inside-work-tree": "true",
		"rev-parse --show-toplevel":       dir,
		"rev-parse --git-common-dir":      ".git",
		"rev-parse --git-dir":             ".git",
		"config --get remote.origin.url":  "https://x-access-token:ghp_secret@github.com/Owner/Repo.git",
		"rev-parse --abbrev-ref HEAD":     "main",
		"rev-parse HEAD":                  "0123456789abcdef0123456789abcdef01234567",
	}})
	r.cfg.DeviceID = func() string { return "dev-9" }
	r.resolveAndShip(context.Background(), dir)
	if err := r.flushUploads(context.Background()); err != nil {
		t.Fatal(err)
	}

	got := up.seen()
	if len(got) != 1 {
		t.Fatalf("expected 1 upload, got %d", len(got))
	}
	want := GitContextEntry{
		RootPath:        dir,
		ObservedPath:    dir,
		Kind:            KindCwd,
		RemoteURL:       "https://github.com/Owner/Repo.git",
		Branch:          "main",
		Commit:          "0123456789abcdef0123456789abcdef01234567",
		CapturedAt:      time.Unix(1_700_000_000, 0).UTC(),
		ResolverVersion: 2,
	}
	if got[0] != want {
		t.Errorf("entry\n got %+v\nwant %+v", got[0], want)
	}
	if up.deviceIDs[0] != "dev-9" || up.hostnames[0] != "laptop" {
		t.Errorf("device/host = %q/%q", up.deviceIDs[0], up.hostnames[0])
	}
	// State should also be persisted — with the credential stripped.
	stored, ok := r.state.get(r.cwdHash(dir))
	if !ok || stored.Cwd != dir {
		t.Fatalf("entry not persisted")
	}
	if strings.Contains(stored.RemoteURL, "ghp_secret") {
		t.Errorf("token persisted to state: %q", stored.RemoteURL)
	}
	if r.pendingCount() != 0 {
		t.Errorf("pending not drained after success")
	}
}

func TestResolveAndShip_CwdOutsideRepoNotSent(t *testing.T) {
	up := &fakeUploader{}
	r := newTestResolver(t, up, fakeGit{answers: map[string]string{
		"rev-parse --is-inside-work-tree": "false",
	}})
	r.resolveAndShip(context.Background(), t.TempDir())
	r.resolveAndShip(context.Background(), "/this/does/not/exist/9f3b")
	if err := r.flushUploads(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := len(up.seen()); n != 0 {
		t.Errorf("non-repo cwd must not be sent, got %d entries", n)
	}
}

func TestResolveAndShip_CwdInSubdirSendsToplevel(t *testing.T) {
	up := &fakeUploader{}
	allowTempDirs(t)
	root := t.TempDir()
	mkGitDir(t, root)
	sub := filepath.Join(root, "pkg", "api")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	r := newTestResolver(t, up, fakeGit{answers: map[string]string{
		"rev-parse --is-inside-work-tree": "true",
		"rev-parse --show-toplevel":       root,
	}})
	r.resolveAndShip(context.Background(), sub)
	if err := r.flushUploads(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := up.seen()
	if len(got) != 1 || got[0].RootPath != root || got[0].ObservedPath != sub || got[0].Kind != KindCwd {
		t.Fatalf("got %+v", got)
	}
}

// mkGitDir makes dir look like a repo toplevel to the stat-only discovery
// probeGit runs before trusting a (fake) git's answers.
func mkGitDir(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
}

// gitRepoAnswers is a fakeGit config for a resolvable repo at root.
func gitRepoAnswers(root string) fakeGit {
	return fakeGit{answers: map[string]string{
		"rev-parse --is-inside-work-tree": "true",
		"rev-parse --show-toplevel":       root,
	}}
}

func TestFlushUploads_404PausesWithBackoffAndKeepsBacklog(t *testing.T) {
	allowTempDirs(t)
	up := &fakeUploader{err: EndpointNotFoundError{URL: "x"}}
	dir := t.TempDir()
	mkGitDir(t, dir)
	r := newTestResolver(t, up, gitRepoAnswers(dir))
	now := time.Unix(1_700_000_000, 0).UTC()
	r.nowFn = func() time.Time { return now }

	r.resolveAndShip(context.Background(), dir)
	if err := r.flushUploads(context.Background()); err != nil {
		t.Fatalf("404 should be absorbed, got %v", err)
	}
	if r.uploadEnabled() {
		t.Errorf("expected upload paused after 404")
	}
	if r.pendingCount() != 1 {
		t.Errorf("backlog must be kept across a 404, pending=%d", r.pendingCount())
	}
	calls := func() int { return len(up.batchSizes()) }

	// Inside the pause: no POST at all, and new contexts still queue.
	now = now.Add(59 * time.Minute)
	if err := r.flushUploads(context.Background()); err != nil || calls() != 1 {
		t.Fatalf("POSTed during pause: calls=%d err=%v", calls(), err)
	}

	// After an hour it re-probes; a second 404 doubles the pause.
	now = now.Add(2 * time.Minute)
	if err := r.flushUploads(context.Background()); err != nil || calls() != 2 {
		t.Fatalf("expected re-probe after 1h: calls=%d err=%v", calls(), err)
	}
	now = now.Add(61 * time.Minute)
	if err := r.flushUploads(context.Background()); err != nil || calls() != 2 {
		t.Fatalf("second pause should be 2h: calls=%d", calls())
	}

	// Backend deployed: the kept backlog goes out and is acknowledged.
	up.mu.Lock()
	up.err = nil
	up.mu.Unlock()
	now = now.Add(60 * time.Minute)
	if err := r.flushUploads(context.Background()); err != nil {
		t.Fatal(err)
	}
	if calls() != 3 || r.pendingCount() != 0 || !r.uploadEnabled() {
		t.Fatalf("calls=%d pending=%d enabled=%v, want 3/0/true", calls(), r.pendingCount(), r.uploadEnabled())
	}
	if e, _ := r.state.get(r.cwdHash(dir)); !e.Uploaded {
		t.Errorf("acknowledged context not marked Uploaded in state")
	}
}

func TestUploadPause_CappedAtMax(t *testing.T) {
	r := newTestResolver(t, &fakeUploader{}, fakeGit{})
	var d time.Duration
	for i := 0; i < 20; i++ {
		d = r.pauseUpload()
	}
	if d != uploadPauseMax {
		t.Fatalf("pause = %v, want cap %v", d, uploadPauseMax)
	}
}

// TestUpload_UnackedContextSurvivesRestart: the upload failed (404 here; a
// crash or plain restart is the same), the daemon restarts inside the TTL,
// and the directory has been deleted meanwhile. The context resolved while
// it existed must still be delivered — from state, with no git probe — and
// exactly once.
func TestUpload_UnackedContextSurvivesRestart(t *testing.T) {
	allowTempDirs(t)
	stateDir := t.TempDir()
	statePath := filepath.Join(stateDir, "cwd-context.json")
	now := time.Unix(1_700_000_000, 0).UTC()
	newAt := func(up ContextUploader, g gitRunner) *Resolver {
		r, err := New(Config{
			StatePath: statePath, TTL: 6 * time.Hour, Hostname: "laptop",
			UploadEnabled: true, Uploader: up, Logger: quietLogger(),
			gitRunner: g, nowFn: func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	repo := filepath.Join(t.TempDir(), "worktree-tmp")
	mkGitDir(t, repo)
	file := filepath.Join(repo, "src", "a.go")
	mkfile(t, file)

	up1 := &fakeUploader{err: EndpointNotFoundError{URL: "x"}}
	r1 := newAt(up1, gitRepoAnswers(repo))
	r1.resolveAndShip(context.Background(), repo)
	r1.resolveTouched(context.Background(), file)
	if err := r1.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(repo); err != nil {
		t.Fatal(err)
	}

	now = now.Add(10 * time.Minute) // still fresh: backfill would not re-resolve
	up2 := &fakeUploader{}
	g2 := &countingGit{}
	r2 := newAt(up2, g2)
	if err := r2.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := up2.seen()
	if len(got) != 2 {
		t.Fatalf("after restart uploaded %d entries, want 2 (cwd + touched_path): %+v", len(got), got)
	}
	for _, e := range got {
		if e.RootPath != repo {
			t.Errorf("root = %q, want %q", e.RootPath, repo)
		}
	}
	if len(g2.probes()) != 0 {
		t.Errorf("re-queue must not run git, ran %v", g2.probes())
	}

	up3 := &fakeUploader{}
	r3 := newAt(up3, &countingGit{})
	if err := r3.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := len(up3.seen()); n != 0 {
		t.Errorf("acknowledged contexts re-sent after second restart: %d", n)
	}
}

// TestUpload_PermanentRejectNotResentOnRestart: a batch the server rejected
// as invalid is not retried forever across restarts.
func TestUpload_PermanentRejectNotResentOnRestart(t *testing.T) {
	allowTempDirs(t)
	up := &fakeUploader{err: PermanentUploadError{Status: 422, Body: "nope"}}
	dir := t.TempDir()
	mkGitDir(t, dir)
	r := newTestResolver(t, up, gitRepoAnswers(dir))
	r.resolveAndShip(context.Background(), dir)
	if err := r.flushUploads(context.Background()); err != nil {
		t.Fatal(err)
	}
	if e, _ := r.state.get(r.cwdHash(dir)); !e.Uploaded {
		t.Errorf("permanently rejected context should be marked done")
	}
}

// TestMarkUploaded_SkipsNewerCapture: an entry re-resolved after the send
// keeps Uploaded=false — its newer context has not gone out yet.
func TestMarkUploaded_SkipsNewerCapture(t *testing.T) {
	st, err := loadStateFile(filepath.Join(t.TempDir(), "s.json"))
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Unix(1_700_000_000, 0).UTC()
	st.put("old", CwdContextEntry{CapturedAt: t0})
	st.put("new", CwdContextEntry{CapturedAt: t0.Add(time.Minute)})
	st.markUploaded([]string{"old", "new", "missing"}, t0)
	if e, _ := st.get("old"); !e.Uploaded {
		t.Errorf("old entry not marked")
	}
	if e, _ := st.get("new"); e.Uploaded {
		t.Errorf("newer entry marked uploaded")
	}
}

func TestFlushUploads_PermanentErrorDropsBatchButStaysEnabled(t *testing.T) {
	allowTempDirs(t)
	up := &fakeUploader{err: PermanentUploadError{Status: 422, Body: "nope"}}
	dir := t.TempDir()
	mkGitDir(t, dir)
	r := newTestResolver(t, up, gitRepoAnswers(dir))
	r.resolveAndShip(context.Background(), dir)
	if err := r.flushUploads(context.Background()); err != nil {
		t.Fatalf("permanent error should be absorbed, got %v", err)
	}
	if !r.uploadEnabled() {
		t.Errorf("4xx (not 404) should not disable uploads")
	}
	if r.pendingCount() != 0 {
		t.Errorf("rejected batch should be dropped")
	}
}

func TestFlushUploads_TransientErrorKeepsBacklog(t *testing.T) {
	allowTempDirs(t)
	up := &fakeUploader{err: errors.New("status 503")}
	dir := t.TempDir()
	mkGitDir(t, dir)
	r := newTestResolver(t, up, gitRepoAnswers(dir))
	r.resolveAndShip(context.Background(), dir)
	if err := r.flushUploads(context.Background()); err == nil {
		t.Fatal("expected transient error to surface")
	}
	if !r.uploadEnabled() || r.pendingCount() != 1 {
		t.Fatalf("enabled=%v pending=%d, want true/1", r.uploadEnabled(), r.pendingCount())
	}
	up.mu.Lock()
	up.err = nil
	up.mu.Unlock()
	if err := r.flushUploads(context.Background()); err != nil {
		t.Fatal(err)
	}
	if r.pendingCount() != 0 {
		t.Errorf("backlog not drained on recovery")
	}
}

func TestFlushUploads_BatchSizeCap(t *testing.T) {
	up := &fakeUploader{}
	r := newTestResolver(t, up, fakeGit{})
	const n = 2*MaxGitContextBatch + 200
	for i := 0; i < n; i++ {
		r.queueUpload(GitContextEntry{
			RootPath: fmt.Sprintf("/home/u/code/repo-%04d", i),
			Kind:     KindTouchedPath,
		}, "")
	}
	// A full batch wakes the upload loop without waiting for the ticker.
	select {
	case <-r.flushNow:
	default:
		t.Errorf("expected flushNow signal once %d entries were pending", MaxGitContextBatch)
	}
	if err := r.flushUploads(context.Background()); err != nil {
		t.Fatal(err)
	}
	sizes := up.batchSizes()
	if len(sizes) != 3 || sizes[0] != MaxGitContextBatch || sizes[1] != MaxGitContextBatch || sizes[2] != 200 {
		t.Fatalf("batch sizes = %v, want [500 500 200]", sizes)
	}
	for _, sz := range sizes {
		if sz > MaxGitContextBatch {
			t.Errorf("batch of %d exceeds contract max", sz)
		}
	}
	if len(up.seen()) != n {
		t.Errorf("sent %d entries, want %d", len(up.seen()), n)
	}
}

func TestQueueUpload_DedupesByKindAndRoot(t *testing.T) {
	up := &fakeUploader{}
	r := newTestResolver(t, up, fakeGit{})
	r.queueUpload(GitContextEntry{RootPath: "/r", Kind: KindCwd, Commit: "a"}, "")
	r.queueUpload(GitContextEntry{RootPath: "/r", Kind: KindCwd, Commit: "b"}, "")
	r.queueUpload(GitContextEntry{RootPath: "/r", Kind: KindTouchedPath, Commit: "b"}, "")
	if err := r.flushUploads(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := up.seen()
	if len(got) != 2 {
		t.Fatalf("got %d entries, want 2 (one per kind)", len(got))
	}
	for _, e := range got {
		if e.Commit != "b" {
			t.Errorf("stale entry shipped: %+v", e)
		}
	}
}

func TestQueueUpload_NoopWhenUploadDisabled(t *testing.T) {
	r := newTestResolver(t, nil, fakeGit{})
	r.queueUpload(GitContextEntry{RootPath: "/r", Kind: KindCwd}, "")
	if r.pendingCount() != 0 {
		t.Errorf("local-only resolver must not buffer uploads")
	}
}

func TestEnqueue_OldResolverVersionIsStale(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	r := newTestResolver(t, &fakeUploader{}, fakeGit{})
	dir := t.TempDir()
	r.state.put(r.cwdHash(dir), CwdContextEntry{
		Cwd:             dir,
		CwdHash:         r.cwdHash(dir),
		Exists:          true,
		IsGitRepo:       true,
		CapturedAt:      now.Add(-time.Minute),
		ResolverVersion: 1,
	})
	r.Enqueue(dir)
	if got := drainQueue(r, 2); len(got) != 1 {
		t.Fatalf("v1 state entry must re-resolve after upgrade, got %v", got)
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

// TestResolver_CoalescedFlush verifies that a burst of resolutions does
// not trigger one state-file write per entry. With the coalescing flusher
// driven by FlushInterval, a tight burst should produce at most one
// (and very often zero, if the burst completes between ticks) write
// during the burst, and the final flush on shutdown captures everything.
func TestResolver_CoalescedFlush(t *testing.T) {
	up := &fakeUploader{}
	dir := t.TempDir()
	statePath := filepath.Join(dir, "cwd-context.json")

	now := time.Unix(1_700_000_000, 0).UTC()
	r, err := New(Config{
		StatePath:     statePath,
		TTL:           time.Hour,
		BackfillEvery: time.Hour,
		GitTimeout:    time.Second,
		FlushInterval: 100 * time.Millisecond,
		Hostname:      "laptop",
		UploadEnabled: false,
		Uploader:      up,
		Logger:        quietLogger(),
		gitRunner: fakeGit{answers: map[string]string{
			"rev-parse --is-inside-work-tree": "false",
		}},
		nowFn: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	startDone := make(chan struct{})
	go func() {
		defer close(startDone)
		_ = r.Start(ctx)
	}()

	// Fire a burst of distinct cwds. With per-entry flush the old code did
	// 200 writes here. With coalescing we expect <= 1 mid-burst (one
	// FlushInterval might elapse) plus the final shutdown flush.
	const burst = 200
	cwds := make([]string, burst)
	for i := 0; i < burst; i++ {
		d := t.TempDir()
		cwds[i] = d
		r.Enqueue(d)
	}

	// Wait for the worker to drain the queue.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(r.snapshot()) == burst {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := len(r.snapshot()); got != burst {
		t.Fatalf("worker did not drain queue: got %d resolved, want %d", got, burst)
	}

	// Capture how many times the state file was rewritten while Start was
	// still running (i.e. before the final-flush on shutdown).
	midBurstWrites := countFileMtimes(t, statePath, 250*time.Millisecond)

	// Shut down and let the final flush land.
	cancel()
	<-startDone

	// The file should now exist with all burst entries persisted.
	st, err := loadStateFile(statePath)
	if err != nil {
		t.Fatalf("reload state: %v", err)
	}
	if got := len(st.snapshot()); got != burst {
		t.Errorf("post-shutdown state has %d entries, want %d", got, burst)
	}

	// The coalescing budget: with FlushInterval=100ms and a fast worker,
	// the burst usually completes within one interval → 0 or 1 mid-burst
	// writes. We assert a generous ceiling well below the per-entry
	// behaviour (burst=200) to keep the test robust under load.
	if midBurstWrites > 5 {
		t.Errorf("coalescing failed: observed %d mid-burst writes, want <= 5", midBurstWrites)
	}
}

// countFileMtimes polls path every 10ms for window and returns the number of
// distinct mtimes observed. Returns 0 if the file never appears.
func countFileMtimes(t *testing.T, path string, window time.Duration) int {
	t.Helper()
	seen := map[time.Time]struct{}{}
	deadline := time.Now().Add(window)
	for time.Now().Before(deadline) {
		if info, err := os.Stat(path); err == nil {
			seen[info.ModTime()] = struct{}{}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return len(seen)
}

// TestResolver_BackfillNotConcurrent verifies that triggerBackfill drops a
// tick when a previous backfill is still in flight, rather than spawning a
// concurrent walk.
func TestResolver_BackfillNotConcurrent(t *testing.T) {
	r := newTestResolver(t, nil, fakeGit{answers: map[string]string{
		"rev-parse --is-inside-work-tree": "false",
	}})

	var (
		startedMu sync.Mutex
		started   int
	)
	release := make(chan struct{})
	r.backfillHook = func() {
		startedMu.Lock()
		started++
		startedMu.Unlock()
		<-release
	}

	ctx := context.Background()

	// First trigger: acquires the semaphore, runs the hook, blocks on
	// release. We need to wait for the hook to actually enter so the
	// semaphore is held before the second trigger fires.
	r.triggerBackfill(ctx)
	waitDeadline := time.Now().Add(time.Second)
	for time.Now().Before(waitDeadline) {
		startedMu.Lock()
		s := started
		startedMu.Unlock()
		if s == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	startedMu.Lock()
	if started != 1 {
		startedMu.Unlock()
		t.Fatalf("first backfill did not start: started=%d", started)
	}
	startedMu.Unlock()

	// Second trigger should be dropped because the semaphore is held.
	r.triggerBackfill(ctx)

	// Give the dropped goroutine a chance to (incorrectly) start.
	time.Sleep(50 * time.Millisecond)

	startedMu.Lock()
	if started != 1 {
		startedMu.Unlock()
		t.Fatalf("second backfill ran concurrently: started=%d, want 1", started)
	}
	startedMu.Unlock()

	// Release the first backfill so the semaphore is freed.
	close(release)

	// Wait for the in-flight goroutine to drain the semaphore.
	drained := false
	drainDeadline := time.Now().Add(time.Second)
	for time.Now().Before(drainDeadline) {
		select {
		case r.backfillSem <- struct{}{}:
			<-r.backfillSem
			drained = true
		default:
		}
		if drained {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !drained {
		t.Fatal("backfillSem was never released after first backfill returned")
	}

	// Now that the slot is free, a fresh trigger with no blocking hook
	// should run cleanly and increment the counter to 2.
	r.backfillHook = func() {
		startedMu.Lock()
		started++
		startedMu.Unlock()
	}
	r.triggerBackfill(ctx)

	finalDeadline := time.Now().Add(time.Second)
	for time.Now().Before(finalDeadline) {
		startedMu.Lock()
		s := started
		startedMu.Unlock()
		if s == 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	startedMu.Lock()
	defer startedMu.Unlock()
	if started != 2 {
		t.Fatalf("post-release backfill did not run: started=%d, want 2", started)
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

// TestHotCache_OrderStaysBounded is the regression guard for the unbounded
// order slice: a key that expires and is re-marked used to be appended again
// without its stale position ever being removed, so a daemon re-observing
// the same few thousand paths every backfill grew order forever.
func TestHotCache_OrderStaysBounded(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	h := newHotCache(10_000, time.Hour, func() time.Time { return now })
	const keys = 2000
	for cycle := 0; cycle < 7*24*4; cycle++ { // a week of 15-minute backfills
		now = now.Add(15 * time.Minute)
		for i := 0; i < keys; i++ {
			k := fmt.Sprintf("/home/u/code/repo/file-%04d.go", i)
			if !h.seen(k) {
				h.mark(k)
			}
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.stamps) != keys {
		t.Fatalf("stamps = %d, want %d", len(h.stamps), keys)
	}
	if len(h.order) > 2*len(h.stamps)+64 {
		t.Fatalf("order grew to %d for %d live keys", len(h.order), len(h.stamps))
	}
}

// TestHotCache_CompactKeepsNewestPosition: after compaction a re-marked key
// sits at its latest position, so eviction still drops the oldest first.
func TestHotCache_CompactKeepsNewestPosition(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	h := newHotCache(100, time.Hour, func() time.Time { return now })
	h.mark("a")
	h.mark("b")
	h.forget("a")
	h.mark("a")
	h.mu.Lock()
	h.compact()
	got := append([]string(nil), h.order...)
	h.mu.Unlock()
	if strings.Join(got, ",") != "b,a" {
		t.Fatalf("order after compact = %v, want [b a]", got)
	}
}

// TestEnqueue_FullQueueDoesNotSuppressRetry: a cwd or touched path dropped
// because the queue was full must not stay hot-marked, or it is suppressed
// for an hour without ever having been resolved.
func TestEnqueue_FullQueueDoesNotSuppressRetry(t *testing.T) {
	r := newTestResolver(t, &fakeUploader{}, fakeGit{})
	r.queueCh = make(chan string) // unbuffered, no reader: always full
	r.touchCh = make(chan string)
	dir := t.TempDir()
	r.Enqueue(dir)
	if r.hot.seen(dir) {
		t.Errorf("dropped cwd must not be hot-marked")
	}
	p := filepath.Join(dir, "x.go")
	r.EnqueueTouched(p)
	if r.touchHot.seen(p) {
		t.Errorf("dropped touched path must not be hot-marked")
	}
}

// bodyLimitUploader enforces the contract's real limits the way the server
// does: 413 above 500 entries or above 1 MiB of (decompressed) JSON body.
type bodyLimitUploader struct {
	fakeUploader
	maxBody    int
	maxEntries int
	rejected   int
	largest    int
}

func (b *bodyLimitUploader) UploadGitContext(ctx context.Context, deviceID, hostname string, entries []GitContextEntry) error {
	body, err := json.Marshal(struct {
		DeviceID string            `json:"device_id"`
		Hostname string            `json:"hostname"`
		Entries  []GitContextEntry `json:"entries"`
	}{deviceID, hostname, entries})
	if err != nil {
		return err
	}
	b.mu.Lock()
	if len(body) > b.maxBody || len(entries) > b.maxEntries {
		b.rejected++
		b.mu.Unlock()
		return PermanentUploadError{Status: 413, Body: "too large"}
	}
	if len(body) > b.largest {
		b.largest = len(body)
	}
	b.mu.Unlock()
	return b.fakeUploader.UploadGitContext(ctx, deviceID, hostname, entries)
}

// TestFlushUploads_ByteBoundedBatches: 500 entries with long paths exceed
// the 1 MiB body limit. They must be split by encoded size, never sent as
// one oversized batch that the server 413s and the daemon drops.
func TestFlushUploads_ByteBoundedBatches(t *testing.T) {
	up := &bodyLimitUploader{maxBody: 1 << 20, maxEntries: MaxGitContextBatch}
	r := newTestResolver(t, up, fakeGit{})
	long := "/home/u/" + strings.Repeat("deeply/nested/", 90) // ~1.3 KiB
	for i := 0; i < MaxGitContextBatch; i++ {
		root := fmt.Sprintf("%srepo-%04d", long, i)
		r.queueUpload(GitContextEntry{
			RootPath: root, ObservedPath: root + "/" + strings.Repeat("f", 200) + ".go",
			Kind: KindTouchedPath, RemoteURL: "https://github.com/o/r.git",
		}, "")
	}
	if err := r.flushUploads(context.Background()); err != nil {
		t.Fatal(err)
	}
	if up.rejected != 0 {
		t.Errorf("%d batches hit 413", up.rejected)
	}
	if got := len(up.seen()); got != MaxGitContextBatch {
		t.Fatalf("delivered %d of %d entries", got, MaxGitContextBatch)
	}
	if sizes := up.batchSizes(); len(sizes) < 2 {
		t.Errorf("expected the batch to be split by size, got %v", sizes)
	}
	if up.largest > 1<<20 {
		t.Errorf("largest body %d B exceeds 1 MiB", up.largest)
	}
	if r.pendingCount() != 0 {
		t.Errorf("pending = %d after delivery", r.pendingCount())
	}
}

// TestFlushUploads_413SplitsInsteadOfDropping: a server with a tighter limit
// than the client assumes answers 413; the batch is halved until it fits
// and nothing is lost. A single entry that still does not fit is dropped.
func TestFlushUploads_413SplitsInsteadOfDropping(t *testing.T) {
	up := &bodyLimitUploader{maxBody: 1 << 20, maxEntries: 60}
	r := newTestResolver(t, up, fakeGit{})
	for i := 0; i < 300; i++ {
		r.queueUpload(GitContextEntry{RootPath: fmt.Sprintf("/r/%04d", i), Kind: KindCwd}, "")
	}
	if err := r.flushUploads(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := len(up.seen()); got != 300 {
		t.Fatalf("delivered %d of 300 entries after 413 splits", got)
	}

	tiny := &bodyLimitUploader{maxBody: 10, maxEntries: MaxGitContextBatch}
	r2 := newTestResolver(t, tiny, fakeGit{})
	r2.queueUpload(GitContextEntry{RootPath: "/r/x", Kind: KindCwd}, "")
	r2.queueUpload(GitContextEntry{RootPath: "/r/y", Kind: KindCwd}, "")
	if err := r2.flushUploads(context.Background()); err != nil {
		t.Fatal(err)
	}
	if r2.pendingCount() != 0 {
		t.Errorf("unsendable single entries must be dropped, pending=%d", r2.pendingCount())
	}
}
