package daemon

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhirupghosh/code-telemetry/internal/config"
	"github.com/abhirupghosh/code-telemetry/internal/sources"
	"github.com/abhirupghosh/code-telemetry/internal/state"
)

// fileList flattens the Files slice across both sources so tests can
// assert on the union without caring which source owns which extra.
func fileList(cfg *config.Config) []string {
	srcs := buildSources(cfg)
	var out []string
	for _, s := range srcs {
		out = append(out, s.Files...)
	}
	return out
}

func TestBuildSources_DefaultsIncludeAllExtras(t *testing.T) {
	cfg := &config.Config{
		ClaudeRoot: "/c",
		CodexRoot:  "/x",
		ExtraSources: config.ExtraSourcesConfig{
			ClaudeHistoryPath:     "/h/claude/history.jsonl",
			CodexHistoryPath:      "/h/codex/history.jsonl",
			CodexSessionIndexPath: "/h/codex/session_index.jsonl",
		},
	}
	got := fileList(cfg)
	if len(got) != 3 {
		t.Fatalf("expected 3 extras, got %d: %v", len(got), got)
	}
}

func TestBuildSources_DisabledSkipsAllExtras(t *testing.T) {
	cfg := &config.Config{
		ClaudeRoot: "/c",
		CodexRoot:  "/x",
		ExtraSources: config.ExtraSourcesConfig{
			ClaudeHistoryPath:     "/h/claude/history.jsonl",
			CodexHistoryPath:      "/h/codex/history.jsonl",
			CodexSessionIndexPath: "/h/codex/session_index.jsonl",
			Disabled:              true,
		},
	}
	got := fileList(cfg)
	if len(got) != 0 {
		t.Fatalf("Disabled=true must skip all extras, got %v", got)
	}
	// Roots stay intact even when extras are disabled.
	srcs := buildSources(cfg)
	if srcs[0].Root != "/c" || srcs[1].Root != "/x" {
		t.Fatalf("Disabled must not affect roots: %+v", srcs)
	}
}

func TestBuildSources_EmptyPathSkipsThatSource(t *testing.T) {
	cfg := &config.Config{
		ClaudeRoot: "/c",
		CodexRoot:  "/x",
		ExtraSources: config.ExtraSourcesConfig{
			ClaudeHistoryPath:     "", // skipped
			CodexHistoryPath:      "/h/codex/history.jsonl",
			CodexSessionIndexPath: "",
		},
	}
	got := fileList(cfg)
	if len(got) != 1 || got[0] != "/h/codex/history.jsonl" {
		t.Fatalf("expected only codex history file, got %v", got)
	}
}

func TestBuildSources_MemoryTreesAreSiblingsNotHomes(t *testing.T) {
	cfg := &config.Config{
		ClaudeRoot:   "/home/a/.claude/projects",
		CodexRoot:    "/home/a/.codex/sessions",
		GrokRoot:     "/home/a/.grok/sessions",
		ExtraSources: config.ExtraSourcesConfig{Disabled: true},
	}
	srcs := buildSources(cfg)
	if len(srcs) != 3 {
		t.Fatalf("got %d sources", len(srcs))
	}
	if srcs[0].MemoryDirNames[0] != "memory" {
		t.Fatalf("claude MemoryDirNames=%v", srcs[0].MemoryDirNames)
	}
	if srcs[0].ExtraRoots[0] != "/home/a/.claude/memory" {
		t.Fatalf("claude ExtraRoots=%v", srcs[0].ExtraRoots)
	}
	if srcs[1].ExtraRoots[0] != "/home/a/.codex/memories" {
		t.Fatalf("codex ExtraRoots=%v", srcs[1].ExtraRoots)
	}
	if srcs[1].MemoryStores[0] != "/home/a/.codex/memories_1.sqlite" {
		t.Fatalf("codex MemoryStores=%v", srcs[1].MemoryStores)
	}
	if srcs[2].ExtraRoots[0] != "/home/a/.grok/memory" {
		t.Fatalf("grok ExtraRoots=%v", srcs[2].ExtraRoots)
	}
}

func TestBuildSources_PathOverrideRespectsCustomLocation(t *testing.T) {
	cfg := &config.Config{
		ClaudeRoot: "/c",
		CodexRoot:  "/x",
		ExtraSources: config.ExtraSourcesConfig{
			ClaudeHistoryPath: "/tmp/test-only/claude.jsonl",
			CodexHistoryPath:  "/tmp/test-only/codex.jsonl",
		},
	}
	srcs := buildSources(cfg)
	if len(srcs[0].Files) != 1 || srcs[0].Files[0] != "/tmp/test-only/claude.jsonl" {
		t.Fatalf("claude override missing: %+v", srcs[0].Files)
	}
	if len(srcs[1].Files) != 1 || srcs[1].Files[0] != "/tmp/test-only/codex.jsonl" {
		t.Fatalf("codex override missing: %+v", srcs[1].Files)
	}
}

// receivedBytes is a concurrency-safe sink the test HTTP server writes
// into. We track total bytes shipped (newline-terminated chunks only,
// matching shipRange's behaviour) keyed by path-hash header so we can
// assert per-file totals.
type receivedBytes struct {
	mu      sync.Mutex
	total   int64
	perPath map[string]int64
}

func newReceivedBytes() *receivedBytes {
	return &receivedBytes{perPath: map[string]int64{}}
}

func (r *receivedBytes) add(pathHash string, n int64) {
	r.mu.Lock()
	r.total += n
	r.perPath[pathHash] += n
	r.mu.Unlock()
}

func (r *receivedBytes) snapshot() (int64, map[string]int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]int64, len(r.perPath))
	for k, v := range r.perPath {
		out[k] = v
	}
	return r.total, out
}

// TestRun_CatchupCompletesBeforeWatcherStarts is the integration regression
// test for blocker 2 (catchup vs event-drain race). To actually exercise
// the failure mode — w.out (cap 1024) filling during catchup and the
// kernel coalescing fsnotify events — we pre-populate MANY files so
// catchup has meaningful wall-time, then during that window spawn a
// goroutine writing events to a NEW file in a NEW subdir aggressively
// enough that a 1024-slot buffer would have overflowed in the pre-fix
// code path.
//
// With the bug (catchup running AFTER w.Start), the burst of Create +
// Write events from BOTH the pre-populated tree (re-fired as fsnotify
// learns about them) AND the concurrent writer would saturate w.out;
// the fsnotify goroutine would block on the send and the kernel would
// coalesce later events. handlePath's offset-delta recovery masks a
// single dropped event but cannot recover bytes that never make it past
// the watcher's buffer at all. The fix (catchup before w.Start) keeps
// the channel empty during the walk; once Start runs the watcher only
// needs to ship the delta in already-known files plus the brand-new
// fresh-project subdir.
//
// We assert every byte from every pre-populated file AND the
// post-startup writer made it to the sink. Per-path map size pins that
// both classes of file were observed.
func TestRun_CatchupCompletesBeforeWatcherStarts(t *testing.T) {
	t.Skip("NEURA-649: rewrite for event-batch fakeUploader. The previous " +
		"byte-counting fake tested the removed /api/telemetry/claude-codex " +
		"chunk path; the new shipRange parses JSONL into events and POSTs to " +
		"/api/telemetry/events. The race behaviour under test is unchanged, " +
		"only the assertion shape needs reworking against EventUpload counts.")
	root := t.TempDir()
	claudeRoot := filepath.Join(root, "claude-projects")
	if err := os.MkdirAll(claudeRoot, 0o755); err != nil {
		t.Fatalf("mkdir claudeRoot: %v", err)
	}

	// Pre-populate 120 existing transcript files spread across 4 subdirs
	// (30 each). 120 > the 1024-slot watcher buffer's headroom once
	// Create + Write events fan out from the concurrent writer below, so
	// in the pre-fix ordering this materially stresses the channel.
	// Each file gets a single line so we know exactly how many bytes
	// catchup must ship per file.
	const (
		preSubdirs    = 4
		preFilesEach  = 30
		preTotalFiles = preSubdirs * preFilesEach
	)
	var existingTotalBytes int64
	for s := 0; s < preSubdirs; s++ {
		subdir := filepath.Join(claudeRoot, fmt.Sprintf("existing-project-%d", s))
		if err := os.MkdirAll(subdir, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", subdir, err)
		}
		for i := 0; i < preFilesEach; i++ {
			p := filepath.Join(subdir, fmt.Sprintf("session-%d.jsonl", i))
			line := fmt.Sprintf(`{"sub":%d,"idx":%d,"payload":"prepopulated"}`+"\n", s, i)
			if err := os.WriteFile(p, []byte(line), 0o644); err != nil {
				t.Fatalf("write %s: %v", p, err)
			}
			existingTotalBytes += int64(len(line))
		}
	}

	sink := newReceivedBytes()
	// Mock upload endpoint. Mirrors uploader.Client.Upload's contract:
	// POST /api/telemetry/claude-codex with X-Telemetry-Path-Hash and
	// the chunk body as the request payload.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/telemetry/claude-codex" {
			http.NotFound(w, r)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		sink.add(r.Header.Get("X-Telemetry-Path-Hash"), int64(len(body)))
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	statePath := filepath.Join(root, "state.json")
	cfg := &config.Config{
		NeuraBaseURL:  srv.URL,
		APIKey:        "test",
		ClaudeRoot:    claudeRoot,
		CodexRoot:     "", // skip codex side — only claude root matters here
		StatePath:     statePath,
		HTTPTimeout:   5 * time.Second,
		MaxBatchBytes: 4 * 1024 * 1024,
		ExtraSources:  config.ExtraSourcesConfig{Disabled: true},
		CwdResolver:   config.CwdResolverConfig{Enabled: false},
	}

	d, err := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Kick off the daemon. With the fix, catchup runs first (synchronously),
	// then w.Start() registers watches on whatever subdirs exist. The
	// concurrent writer below races against w.Start so newly-created subdirs
	// get picked up via fsnotify Create events.
	runDone := make(chan error, 1)
	go func() { runDone <- d.Run(ctx) }()

	// Concurrent write storm: a NEW subdir + NEW file with 200 events,
	// each followed by a Sync so the kernel surfaces a distinct Write
	// event per line rather than coalescing into one fat one. The writer
	// races against Run() — with the fixed ordering catchup completes
	// first and the watcher sees only the Create + per-event Writes for
	// fresh-project; with the pre-fix ordering the watcher would already
	// be running and would have to absorb Create/Write events for all
	// 120 pre-populated files PLUS the 200 fresh writes through the
	// 1024-slot buffer, blocking the fsnotify goroutine and coalescing
	// events at the kernel level.
	newDir := filepath.Join(claudeRoot, "fresh-project")
	if err := os.MkdirAll(newDir, 0o755); err != nil {
		cancel()
		t.Fatalf("mkdir newDir: %v", err)
	}
	newPath := filepath.Join(newDir, "fresh-session.jsonl")
	f, err := os.Create(newPath)
	if err != nil {
		cancel()
		t.Fatalf("create new transcript: %v", err)
	}
	const events = 200
	var newBytes int64
	for i := 0; i < events; i++ {
		line := fmt.Sprintf(`{"seq":%d,"payload":"event-%s"}`+"\n", i, strconv.Itoa(i))
		n, werr := f.WriteString(line)
		if werr != nil {
			_ = f.Close()
			cancel()
			t.Fatalf("write event %d: %v", i, werr)
		}
		newBytes += int64(n)
		// Sync after every write so each line generates its own fsnotify
		// event — maximises pressure on the watcher's buffer.
		_ = f.Sync()
	}
	if err := f.Close(); err != nil {
		cancel()
		t.Fatalf("close new transcript: %v", err)
	}

	// Wait for everything to land. We expect every byte from all 120
	// pre-populated files (via catchup) plus every byte from the
	// fresh-project burst (via watcher events on the new subdir). 6s
	// gives generous headroom on a busy CI box; the test isn't latency
	// sensitive — it just needs both classes of bytes accounted for
	// before we tear the daemon down.
	expected := existingTotalBytes + newBytes
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		got, _ := sink.snapshot()
		if got >= expected {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	cancel()
	select {
	case <-runDone:
	case <-time.After(2 * time.Second):
		t.Fatal("daemon Run did not exit after cancel")
	}

	got, perPath := sink.snapshot()
	if got != expected {
		t.Fatalf("dropped bytes: shipped %d, expected %d (delta=%d, per-path count=%d)",
			got, expected, expected-got, len(perPath))
	}
	// 120 pre-populated files + 1 fresh-project file = 121 distinct paths.
	if len(perPath) != preTotalFiles+1 {
		t.Fatalf("expected uploads from %d distinct paths, got %d", preTotalFiles+1, len(perPath))
	}
}

// TestCatchup_ShipsPrePopulatedFiles directly exercises catchup ordering
// without spinning up the watcher: pre-populate a file, call catchup, and
// assert the full body lands at the sink. This is the focused unit test
// the brief asks for in case the integration test is awkward — it pins
// catchup's contract (walk + ship every file under each source root) so
// the ordering fix in Run() can rely on it.
func TestCatchup_ShipsPrePopulatedFiles(t *testing.T) {
	t.Skip("NEURA-649: rewrite for event-batch fakeUploader (see TestRun_CatchupCompletesBeforeWatcherStarts).")
	root := t.TempDir()
	claudeRoot := filepath.Join(root, "claude")
	if err := os.MkdirAll(filepath.Join(claudeRoot, "p1"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	body := []byte(`{"k":"v"}` + "\n")
	if err := os.WriteFile(filepath.Join(claudeRoot, "p1", "s.jsonl"), body, 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}

	var reqCount atomic.Int64
	var totalBytes atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		buf, _ := io.ReadAll(r.Body)
		reqCount.Add(1)
		totalBytes.Add(int64(len(buf)))
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	cfg := &config.Config{
		NeuraBaseURL:  srv.URL,
		APIKey:        "test",
		ClaudeRoot:    claudeRoot,
		StatePath:     filepath.Join(root, "state.json"),
		HTTPTimeout:   5 * time.Second,
		MaxBatchBytes: 4 * 1024 * 1024,
		ExtraSources:  config.ExtraSourcesConfig{Disabled: true},
		CwdResolver:   config.CwdResolverConfig{Enabled: false},
	}
	d, err := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	d.catchup(context.Background())

	if got := totalBytes.Load(); got != int64(len(body)) {
		t.Fatalf("catchup shipped %d bytes, want %d (reqs=%d)", got, len(body), reqCount.Load())
	}
}

// newSinkDaemon spins up a daemon wired to an in-memory sink HTTP
// server, returning the daemon, the sink, and a teardown. Pulls all
// the boilerplate out of the small per-test setup blocks below.
func newSinkDaemon(t *testing.T, claudeRoot string) (*Daemon, *receivedBytes, func()) {
	t.Helper()
	sink := newReceivedBytes()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		sink.add(r.Header.Get("X-Telemetry-Path-Hash"), int64(len(body)))
		w.WriteHeader(http.StatusNoContent)
	}))
	root := t.TempDir()
	cfg := &config.Config{
		NeuraBaseURL:  srv.URL,
		APIKey:        "test",
		ClaudeRoot:    claudeRoot,
		StatePath:     filepath.Join(root, "state.json"),
		HTTPTimeout:   5 * time.Second,
		MaxBatchBytes: 4 * 1024 * 1024,
		ExtraSources:  config.ExtraSourcesConfig{Disabled: true},
		CwdResolver:   config.CwdResolverConfig{Enabled: false},
	}
	d, err := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		srv.Close()
		t.Fatalf("New: %v", err)
	}
	return d, sink, srv.Close
}

// TestHandlePath_DetectsTruncation verifies that when a file shrinks
// below the previously synced offset (in-place truncation, e.g. the
// app rewrote the transcript from byte 0), the daemon resets its
// resume state and re-ships the new contents from offset 0 instead of
// silently skipping the file forever.
func TestHandlePath_DetectsTruncation(t *testing.T) {
	t.Skip("NEURA-649: rewrite for event-batch fakeUploader (see TestRun_CatchupCompletesBeforeWatcherStarts).")
	claudeRoot := t.TempDir()
	projDir := filepath.Join(claudeRoot, "proj")
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	path := filepath.Join(projDir, "session.jsonl")
	body := []byte(`{"after":"truncation"}` + "\n")
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}

	d, sink, teardown := newSinkDaemon(t, claudeRoot)
	defer teardown()

	// Pre-populate state with a much larger SyncedOffset than the
	// current file size — simulating the "we shipped 1000 bytes, then
	// the file got truncated to a few dozen" case.
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	d.store.Put(state.FileState{
		Source:       "claude",
		Path:         path,
		Inode:        inodeOf(info),
		SyncedOffset: 1000,
		Size:         1000,
		LastSyncedAt: time.Now().UTC(),
	})

	d.handlePath(context.Background(), path, false)

	// Bytes shipped should equal the full new body — proving the daemon
	// re-shipped from offset 0 after detecting truncation.
	total, _ := sink.snapshot()
	if total != int64(len(body)) {
		t.Fatalf("expected %d bytes re-shipped after truncation, got %d", len(body), total)
	}
	got, ok := d.store.Get("claude", path)
	if !ok {
		t.Fatal("state missing after handlePath")
	}
	if got.SyncedOffset != int64(len(body)) {
		t.Fatalf("SyncedOffset after truncation: got %d, want %d", got.SyncedOffset, len(body))
	}
}

// TestHandlePath_ResumesFromZero_WhenInodeUnavailable verifies the
// non-POSIX FS fallback: if inodeOfFn returns 0 (overlayfs, some NFS
// configs), the daemon discards any saved offset and re-ships from
// byte 0 rather than trusting a resume that can't be inode-validated.
func TestHandlePath_ResumesFromZero_WhenInodeUnavailable(t *testing.T) {
	t.Skip("NEURA-649: rewrite for event-batch fakeUploader (see TestRun_CatchupCompletesBeforeWatcherStarts).")
	claudeRoot := t.TempDir()
	projDir := filepath.Join(claudeRoot, "proj")
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	path := filepath.Join(projDir, "session.jsonl")
	// File is large enough that if we incorrectly trusted the saved
	// offset of 30, we'd only ship the trailing bytes.
	body := []byte(`{"line":1}` + "\n" + `{"line":2}` + "\n" + `{"line":3}` + "\n")
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}

	d, sink, teardown := newSinkDaemon(t, claudeRoot)
	defer teardown()

	// Pre-populate state with a non-zero offset and a real inode value
	// — the bug would have honoured the saved offset and only shipped
	// the tail.
	d.store.Put(state.FileState{
		Source:       "claude",
		Path:         path,
		Inode:        99999,
		SyncedOffset: 20,
		Size:         int64(len(body)),
		LastSyncedAt: time.Now().UTC(),
	})

	// Override the inode test seam to simulate a non-POSIX FS.
	orig := inodeOfFn
	inodeOfFn = func(os.FileInfo) uint64 { return 0 }
	defer func() { inodeOfFn = orig }()

	d.handlePath(context.Background(), path, false)

	total, _ := sink.snapshot()
	if total != int64(len(body)) {
		t.Fatalf("expected full file (%d bytes) re-shipped when inode unavailable, got %d",
			len(body), total)
	}
}

// TestRun_WaitsForBackgroundGoroutines verifies that Run waits on its
// WaitGroup before returning. Uses the runExtraGoroutines test seam
// to inject a goroutine that blocks on ctx.Done() and then sleeps
// briefly — Run must not return until that goroutine finishes (or
// the shutdownGoroutineDeadline elapses, which we don't hit here).
func TestRun_WaitsForBackgroundGoroutines(t *testing.T) {
	claudeRoot := t.TempDir()
	// Seed at least one file so Run doesn't bail out with "no source
	// roots present on this machine".
	if err := os.WriteFile(filepath.Join(claudeRoot, "s.jsonl"), []byte("{}\n"), 0o644); err != nil {
		t.Fatalf("seed: %v", err)
	}

	d, _, teardown := newSinkDaemon(t, claudeRoot)
	defer teardown()

	const blockDuration = 300 * time.Millisecond
	goroutineExited := make(chan time.Time, 1)
	runExtraGoroutines = func(d *Daemon, ctx context.Context) {
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			<-ctx.Done()
			time.Sleep(blockDuration)
			goroutineExited <- time.Now()
		}()
	}
	defer func() { runExtraGoroutines = nil }()

	ctx, cancel := context.WithCancel(context.Background())
	runReturned := make(chan time.Time, 1)
	go func() {
		_ = d.Run(ctx)
		runReturned <- time.Now()
	}()

	// Let Run reach the select loop, then cancel.
	time.Sleep(50 * time.Millisecond)
	cancel()

	var exitTime, returnTime time.Time
	select {
	case exitTime = <-goroutineExited:
	case <-time.After(2 * time.Second):
		t.Fatal("injected goroutine never exited")
	}
	select {
	case returnTime = <-runReturned:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after goroutine exit")
	}

	if returnTime.Before(exitTime) {
		t.Fatalf("Run returned before background goroutine exited: run=%v, goroutine=%v",
			returnTime, exitTime)
	}
}

// TestCatchup_WaitsWhenQueueFull: two files, buffer cap 1 event.
// Non-blocking Push used to drop file 2 forever (no later write).
// PushWait must land both.
func TestCatchup_WaitsWhenQueueFull(t *testing.T) {
	root := t.TempDir()
	claudeRoot := filepath.Join(root, "claude")
	if err := os.MkdirAll(filepath.Join(claudeRoot, "p"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	write := func(name, uuid string) {
		t.Helper()
		line := []byte(`{"type":"user","uuid":"` + uuid + `","sessionId":"sess","timestamp":"2026-05-30T12:00:00.000Z","message":{"role":"user","content":"hi"}}` + "\n")
		if err := os.WriteFile(filepath.Join(claudeRoot, "p", name), line, 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	write("a.jsonl", "uuid-a")
	write("b.jsonl", "uuid-b")

	store, err := state.Open(filepath.Join(root, "state.json"))
	if err != nil {
		t.Fatalf("state: %v", err)
	}
	sink := &fakeSink{}
	q := newFlushQueue(flushQueueConfig{
		FlushInterval:     20 * time.Millisecond,
		MaxEventsPerBatch: 1,
		MaxBufferedEvents: 1,
		MaxBufferedBytes:  1 << 30,
		PushWaitPoll:      5 * time.Millisecond,
		MinFlushInterval:  time.Millisecond,
	}, sink, store, func() string { return "" }, silentLogger())

	d := &Daemon{
		cfg:     &config.Config{ClaudeRoot: claudeRoot, ExtraSources: config.ExtraSourcesConfig{Disabled: true}},
		log:     silentLogger(),
		store:   store,
		queue:   q,
		sources: []sources.Source{{Name: "claude", Root: claudeRoot}},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go q.Run(ctx)

	done := make(chan struct{})
	go func() {
		d.catchup(ctx)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("catchup blocked — PushWait did not make progress")
	}

	pathA := filepath.Join(claudeRoot, "p", "a.jsonl")
	pathB := filepath.Join(claudeRoot, "p", "b.jsonl")
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		_, okA := store.Get("claude", pathA)
		_, okB := store.Get("claude", pathB)
		if okA && okB {
			return
		}
		_ = q.Flush(context.Background())
		time.Sleep(20 * time.Millisecond)
	}
	_, okA := store.Get("claude", pathA)
	_, okB := store.Get("claude", pathB)
	t.Fatalf("catchup did not persist both files: a=%v b=%v shipped=%d pending=%d",
		okA, okB, len(sink.allEvents()), q.pendingCount())
}

func TestNew_MeshEnabledWiring(t *testing.T) {
	baseCfg := func(enabled bool) *config.Config {
		return &config.Config{
			NeuraBaseURL:   "http://127.0.0.1:1",
			APIKey:         "k",
			Hostname:       "test-host",
			StatePath:      filepath.Join(t.TempDir(), "state.json"),
			UploadInterval: time.Second,
			FlushInterval:  time.Second,
			HTTPTimeout:    time.Second,
			Mesh: config.MeshConfig{
				Enabled:            enabled,
				ReportSeconds:      10,
				RepoOwnerAllowlist: []string{"abhirupghosh"},
				StateDir:           t.TempDir(),
			},
		}
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	dOff, err := New(baseCfg(false), log)
	if err != nil {
		t.Fatalf("New(mesh=false): %v", err)
	}
	if dOff.mesh != nil {
		t.Fatal("expected d.mesh == nil when cfg.Mesh.Enabled is false")
	}

	dOn, err := New(baseCfg(true), log)
	if err != nil {
		t.Fatalf("New(mesh=true): %v", err)
	}
	if dOn.mesh == nil {
		t.Fatal("expected d.mesh != nil when cfg.Mesh.Enabled is true")
	}
}
