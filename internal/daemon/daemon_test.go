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
// test for blocker 2 (catchup vs event-drain race). It pre-populates ONE
// existing transcript file, starts Run(), then concurrently writes 50
// additional JSONL events into a NEW file in a NEW subdir created after
// startup. After cancelling Run, the test asserts the upload sink received
// every byte from both files — i.e. no events were dropped despite the
// concurrent write storm during the catchup window.
//
// With the bug (catchup running AFTER w.Start) a burst of fsnotify events
// during catchup would fill the 1024-slot w.out channel, block the watcher
// goroutine, and let the kernel coalesce events. The watcher's offset-delta
// recovery hides single-event drops, so this test triggers the failure by
// writing many small files / events in tight loops to maximise the chance
// of fsnotify-side coalescing AND by killing the daemon shortly after the
// write burst — leaving no time for a late catch-up tick. The fix (catchup
// before w.Start) keeps the watcher channel empty during the walk, so every
// post-start write fires exactly the events handlePath needs.
func TestRun_CatchupCompletesBeforeWatcherStarts(t *testing.T) {
	root := t.TempDir()
	claudeRoot := filepath.Join(root, "claude-projects")
	if err := os.MkdirAll(claudeRoot, 0o755); err != nil {
		t.Fatalf("mkdir claudeRoot: %v", err)
	}

	// Pre-populate ONE existing transcript file. catchup must ship its
	// full body; the file path lives in a subdir that already exists
	// at daemon-start time so it's covered by addRecursive.
	existingDir := filepath.Join(claudeRoot, "existing-project")
	if err := os.MkdirAll(existingDir, 0o755); err != nil {
		t.Fatalf("mkdir existingDir: %v", err)
	}
	existingPath := filepath.Join(existingDir, "existing-session.jsonl")
	existingBody := []byte(`{"role":"user","content":"hello-from-catchup"}` + "\n")
	if err := os.WriteFile(existingPath, existingBody, 0o644); err != nil {
		t.Fatalf("write existing transcript: %v", err)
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

	// Concurrent write storm: a NEW subdir + NEW file with 50 events.
	// We start immediately after Run launches so writes overlap with both
	// catchup and watcher startup. Each event is a newline-terminated
	// JSON object; shipRange only ships up to the last newline so we count
	// the full byte length as deliverable.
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
	const events = 50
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
		// Sync periodically so the kernel surfaces multiple distinct
		// fsnotify Write events rather than one big coalesced burst.
		if i%5 == 0 {
			_ = f.Sync()
		}
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		cancel()
		t.Fatalf("final sync: %v", err)
	}
	if err := f.Close(); err != nil {
		cancel()
		t.Fatalf("close new transcript: %v", err)
	}

	// Wait long enough for the watcher's 250ms debounce + ship round-trip.
	// 3s is generous and stable on a loaded CI box; the test isn't latency
	// sensitive — it just needs catchup + at least one debounced write event
	// to land before we tear the daemon down.
	expected := int64(len(existingBody)) + newBytes
	deadline := time.Now().Add(3 * time.Second)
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
		t.Fatalf("dropped bytes: shipped %d, expected %d (per-path=%v)", got, expected, perPath)
	}
	if len(perPath) != 2 {
		t.Fatalf("expected uploads from 2 distinct paths, got %d: %v", len(perPath), perPath)
	}
}

// TestCatchup_ShipsPrePopulatedFiles directly exercises catchup ordering
// without spinning up the watcher: pre-populate a file, call catchup, and
// assert the full body lands at the sink. This is the focused unit test
// the brief asks for in case the integration test is awkward — it pins
// catchup's contract (walk + ship every file under each source root) so
// the ordering fix in Run() can rely on it.
func TestCatchup_ShipsPrePopulatedFiles(t *testing.T) {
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
