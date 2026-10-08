package watcher

import (
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"
)

// TestStartNoRaceOnDirCreatedDuringWalk reproduces the original blocker:
// a directory created in the window between Start() registering watches
// and loop() reading from the event channel must not lose its events.
//
// With the fix (loop spawned before addRecursive), creating a new
// subdirectory + .jsonl file immediately after Start() returns must
// result in a debounced event landing on Events() within a few seconds.
func TestStartNoRaceOnDirCreatedDuringWalk(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	w, err := New(log, []string{root}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	if err := w.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Tight window: create a subdir + .jsonl immediately after Start.
	// The original blocker was that addRecursive ran synchronously before
	// loop() spawned, so any dir created during that walk lost its events.
	// With the fix, loop() is already draining the fsnotify channel by the
	// time Start() returns, so the Create on `sub` (under the already-watched
	// root) is captured and handle() registers `sub` with fsnotify.
	subdir := filepath.Join(root, "sub")
	if err := os.Mkdir(subdir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	jsonl := filepath.Join(subdir, "session.jsonl")
	f, err := os.Create(jsonl)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })

	// Spaced-out writes from a goroutine. The initial Create on `session.jsonl`
	// races with handle()'s registration of `subdir` (handle has to fsStat
	// the dir before calling fsw.Add) and may be lost — that's the inherent
	// fsnotify property the daemon's catchup compensates for. By spacing
	// writes >300ms apart (longer than the 250ms debounce window) we
	// guarantee that once subdir IS registered, the very next write fires
	// a fresh debounce that runs to completion. This proves Start()'s
	// loop-first ordering reliably captures events for dirs created after
	// Start returns.
	writerDone := make(chan struct{})
	defer close(writerDone)
	go func() {
		ticker := time.NewTicker(300 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-writerDone:
				return
			case <-ticker.C:
				_, _ = f.WriteString("{\"k\":1}\n")
				_ = f.Sync()
			}
		}
	}()

	select {
	case got := <-w.Events():
		if got != jsonl {
			t.Fatalf("got event for %q, want %q", got, jsonl)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for event on %q", jsonl)
	}
}

// TestStartCapturesDirCreatedDuringWalk specifically targets the original
// blocker race: while addRecursive walks a large pre-existing tree, the
// fsnotify event channel fills up with Create events for each Add() call
// on Linux (inotify is chatty during registration). If loop() hasn't
// started yet, that buffer can saturate and drop events for dirs created
// concurrently during the walk — and those dirs never get watched, so
// their files never bubble up.
//
// With the fix (loop spawned first), events are drained as they arrive,
// so even concurrent dir creates during the walk are captured and
// handle() registers them.
func TestStartCapturesDirCreatedDuringWalk(t *testing.T) {
	t.Parallel()

	root := t.TempDir()

	// Pre-populate root with many subdirs to stretch addRecursive's
	// runtime well past anything that finishes in a single scheduler
	// quantum, ensuring the concurrent creator's events overlap.
	const preDirs = 2000
	for i := 0; i < preDirs; i++ {
		if err := os.Mkdir(filepath.Join(root, "pre-"+strconv.Itoa(i)), 0o755); err != nil {
			t.Fatalf("pre-mkdir: %v", err)
		}
	}

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	w, err := New(log, []string{root}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	// Concurrent creator: spawned BEFORE Start, then synchronizes on
	// startGate to fire its mkdir+create as Start begins its walk.
	startGate := make(chan struct{})
	subdir := filepath.Join(root, "raceTarget")
	jsonl := filepath.Join(subdir, "session.jsonl")
	writerDone := make(chan struct{})

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-startGate
		if err := os.Mkdir(subdir, 0o755); err != nil {
			t.Errorf("mkdir: %v", err)
			return
		}
		f, err := os.Create(jsonl)
		if err != nil {
			t.Errorf("create: %v", err)
			return
		}
		defer f.Close()
		// Keep writing on a >debounce-interval cadence so any successful
		// dir-watch registration leads to a debounced event.
		ticker := time.NewTicker(300 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-writerDone:
				return
			case <-ticker.C:
				_, _ = f.WriteString("{\"k\":1}\n")
				_ = f.Sync()
			}
		}
	}()
	t.Cleanup(func() {
		close(writerDone)
		wg.Wait()
	})

	close(startGate)
	if err := w.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	select {
	case got := <-w.Events():
		if got != jsonl {
			t.Fatalf("got event for %q, want %q", got, jsonl)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for event on %q", jsonl)
	}
}

// TestStartEmitsForFileInExistingDir is a sanity check that the
// happy-path (dir already registered before any writes) still works.
func TestStartEmitsForFileInExistingDir(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	subdir := filepath.Join(root, "pre-existing")
	if err := os.Mkdir(subdir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	w, err := New(log, []string{root}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	if err := w.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	jsonl := filepath.Join(subdir, "session.jsonl")
	f, err := os.Create(jsonl)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := f.WriteString("{\"k\":1}\n"); err != nil {
		_ = f.Close()
		t.Fatalf("write: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	select {
	case got := <-w.Events():
		if got != jsonl {
			t.Fatalf("got event for %q, want %q", got, jsonl)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for event on %q", jsonl)
	}
}

// TestCloseDoesNotRacePendingDebounce: Close() used to close w.out while
// AfterFunc still sent to it (macOS -race: close vs send).
func TestCloseDoesNotRacePendingDebounce(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	w, err := New(log, []string{root}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if err := w.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	jsonl := filepath.Join(root, "session.jsonl")
	if err := os.WriteFile(jsonl, []byte("{\"k\":1}\n"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}

	// Close while the 250ms debounce is still pending.
	time.Sleep(50 * time.Millisecond)
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	time.Sleep(300 * time.Millisecond)
}

func TestMatchFile_JSONLAndExtraBasenames(t *testing.T) {
	t.Parallel()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	w, err := New(log, []string{"/tmp"}, nil, "prompt_context.json")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	if !w.matchFile("/sess/chat.jsonl") {
		t.Fatal("jsonl must match")
	}
	if !w.matchFile("/sess/prompt_context.json") {
		t.Fatal("grok extra basename must match")
	}
	if w.matchFile("/sess/summary.json") {
		t.Fatal("global snapshots are catchup/sweep, not extra-watched")
	}
	if w.matchFile("/sess/tool-results/abc.txt") {
		t.Fatal("skipped blobs must not match")
	}
	if !w.matchFile("/home/a/.grok/memory/MEMORY.md") {
		t.Fatal("grok memory markdown must match")
	}
	if !w.matchFile("/home/a/.claude/projects/repo/memory/debugging.md") {
		t.Fatal("claude project memory markdown must match")
	}
	if w.matchFile("/home/a/.codex/memories_1.sqlite-wal") {
		t.Fatal("sqlite WAL must not match")
	}
	w2, err := New(log, []string{"/tmp"}, []string{"/home/a/.codex/memories_1.sqlite"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = w2.Close() })
	if !w2.matchFile("/home/a/.codex/memories_1.sqlite") {
		t.Fatal("explicit memory store in Files must match")
	}
}
