package state

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestOpen_NonExistentFile(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")

	s, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if got := len(s.data); got != 0 {
		t.Fatalf("expected empty store, got %d entries", got)
	}
	// Open must not create the file before Flush is called.
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("expected no file pre-flush, stat err=%v", err)
	}
}

func TestOpen_CorruptJSON(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	if err := os.WriteFile(path, []byte("{not valid json"), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := Open(path)
	if err != nil {
		t.Fatalf("expected to recover from corrupt JSON, got %v", err)
	}
	if got := len(s.data); got != 0 {
		t.Fatalf("expected empty store after corrupt load, got %d", got)
	}
}

func TestStore_PutGetRoundTrip(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")

	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	fs := FileState{
		Source:       "claude",
		Path:         "/tmp/transcript.jsonl",
		Inode:        12345,
		SyncedOffset: 4096,
		Size:         8192,
		LastSyncedAt: now,
	}
	s.Put(fs)

	got, ok := s.Get("claude", "/tmp/transcript.jsonl")
	if !ok {
		t.Fatal("Get returned ok=false immediately after Put")
	}
	if got != fs {
		t.Errorf("in-memory mismatch: got %+v want %+v", got, fs)
	}

	if err := s.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// Reload and verify persistence.
	s2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	got2, ok := s2.Get("claude", "/tmp/transcript.jsonl")
	if !ok {
		t.Fatal("reload Get returned ok=false")
	}
	if !got2.LastSyncedAt.Equal(fs.LastSyncedAt) {
		t.Errorf("LastSyncedAt mismatch: got %v want %v", got2.LastSyncedAt, fs.LastSyncedAt)
	}
	if got2.Source != fs.Source || got2.Path != fs.Path || got2.SyncedOffset != fs.SyncedOffset {
		t.Errorf("round-trip mismatch: got %+v want %+v", got2, fs)
	}
}

func TestStore_FlushSkippedWhenClean(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("expected no file (clean flush), stat err=%v", err)
	}
}

func TestStore_AtomicWrite_CleansLeftoverTmpAndUses0600(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")

	// Simulate a crash: a stale .tmp from a prior process. Flush uses
	// os.WriteFile(tmp, ...) which truncates, then os.Rename. After Flush
	// the .tmp must be gone (consumed by the rename) and the final file
	// must exist with mode 0600.
	if err := os.WriteFile(path+".tmp", []byte("stale crash data"), 0o600); err != nil {
		t.Fatal(err)
	}

	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	s.Put(FileState{Source: "claude", Path: "/x", SyncedOffset: 1})
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// Stale .tmp must be cleaned up by the rename path.
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Errorf("expected .tmp gone after Flush, stat err=%v", err)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("final state file missing: %v", err)
	}
	if runtime.GOOS != "windows" {
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Errorf("state file mode = %o, want 0600", perm)
		}
	}

	// And the JSON must be parseable.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var parsed map[string]FileState
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("invalid JSON on disk: %v\n%s", err, raw)
	}
	if _, ok := parsed["claude|/x"]; !ok {
		t.Fatalf("expected composite key claude|/x in serialised map, got keys: %v", keys(parsed))
	}
}

// TestStore_ConcurrentPutAndFlush stresses the mutex from N goroutines plus a
// parallel Flush. Must be clean under -race; correctness criterion is "no
// panics, all writes observable in final snapshot".
func TestStore_ConcurrentPutAndFlush(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}

	const writers = 32
	const perWriter = 50

	var wg sync.WaitGroup
	wg.Add(writers + 1)

	for w := 0; w < writers; w++ {
		w := w
		go func() {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				s.Put(FileState{
					Source:       "claude",
					Path:         filepath.Join("/tmp", fmtKey(w, i)),
					SyncedOffset: int64(i),
				})
			}
		}()
	}
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			if err := s.Flush(); err != nil {
				t.Errorf("Flush during concurrent puts: %v", err)
				return
			}
		}
	}()

	wg.Wait()

	if err := s.Flush(); err != nil {
		t.Fatalf("final Flush: %v", err)
	}

	// Every key from every writer must be present in the in-memory map.
	for w := 0; w < writers; w++ {
		for i := 0; i < perWriter; i++ {
			if _, ok := s.Get("claude", filepath.Join("/tmp", fmtKey(w, i))); !ok {
				t.Fatalf("missing key for writer=%d i=%d", w, i)
			}
		}
	}
}

// TestStore_InodeFieldRoundTripsIndependently verifies that the public API
// stores whatever Inode the caller provides — there's no implicit reset on
// Put when only Inode changes — and that an external mutation of the inode
// field on a freshly-constructed entry doesn't retroactively change what was
// previously persisted. This is a data-structure test, no FS interaction
// beyond the round-trip itself.
func TestStore_InodeFieldRoundTripsIndependently(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}

	first := FileState{
		Source:       "claude",
		Path:         "/log/a.jsonl",
		Inode:        100,
		SyncedOffset: 50,
	}
	s.Put(first)

	// Caller mutates their local struct *after* Put. The store keeps the
	// snapshot it was given (FileState is a value type, so this is by
	// definition true — assert it anyway as a regression guard against a
	// future refactor to pointer storage).
	first.Inode = 999
	first.SyncedOffset = 9999

	got, ok := s.Get("claude", "/log/a.jsonl")
	if !ok {
		t.Fatal("missing key")
	}
	if got.Inode != 100 {
		t.Errorf("Inode = %d, want 100 (caller-side mutation leaked)", got.Inode)
	}
	if got.SyncedOffset != 50 {
		t.Errorf("SyncedOffset = %d, want 50 (caller-side mutation leaked)", got.SyncedOffset)
	}

	// New Put with a different inode but same (source,path) overwrites.
	s.Put(FileState{Source: "claude", Path: "/log/a.jsonl", Inode: 200, SyncedOffset: 75})
	got2, _ := s.Get("claude", "/log/a.jsonl")
	if got2.Inode != 200 || got2.SyncedOffset != 75 {
		t.Errorf("overwrite mismatch: got %+v", got2)
	}
}

// TestState_ConcurrentPutAndFlush_NoBlock asserts the cardinal property of
// the snapshot-then-write Flush: Put callers are not stalled by Flush's
// disk I/O. We pre-create the on-disk file with realistic content, then
// fire a Flush while 32 writers issue rapid Puts. With the old "hold the
// mutex across WriteFile+Rename" pattern, every Put serialises behind the
// flush; with the snapshot pattern the lock is held only for the brief
// shallow-copy. We assert all Puts complete well under a generous bound
// even when Flush is in flight.
func TestState_ConcurrentPutAndFlush_NoBlock(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}

	// Seed enough state that marshal+write is non-trivial.
	for i := 0; i < 500; i++ {
		s.Put(FileState{
			Source:       "claude",
			Path:         filepath.Join("/seed", fmtKey(0, i)),
			SyncedOffset: int64(i),
		})
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}

	const writers = 32
	const perWriter = 100

	start := make(chan struct{})
	done := make(chan time.Duration, writers)

	var wg sync.WaitGroup
	wg.Add(writers + 1)

	for w := 0; w < writers; w++ {
		w := w
		go func() {
			defer wg.Done()
			<-start
			t0 := time.Now()
			for i := 0; i < perWriter; i++ {
				s.Put(FileState{
					Source:       "claude",
					Path:         filepath.Join("/hot", fmtKey(w, i)),
					SyncedOffset: int64(i),
				})
			}
			done <- time.Since(t0)
		}()
	}

	// Flush loop racing the writers — exercises the snapshot path
	// repeatedly while Puts are in flight.
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 30; i++ {
			if err := s.Flush(); err != nil {
				t.Errorf("Flush during concurrent puts: %v", err)
				return
			}
		}
	}()

	close(start)
	wg.Wait()
	close(done)

	// Generous upper bound — on any reasonable disk a 100-Put burst
	// completes in <100ms. The point of the test is that Flush's I/O
	// doesn't serialise Puts: with the old lock-held-across-write
	// pattern, contended Puts can stall for entire flush durations.
	const budget = 2 * time.Second
	var slowest time.Duration
	for d := range done {
		if d > slowest {
			slowest = d
		}
	}
	if slowest > budget {
		t.Fatalf("slowest writer took %v, exceeds budget %v (Flush is blocking Puts)", slowest, budget)
	}

	// Final Flush + correctness check: every key landed.
	if err := s.Flush(); err != nil {
		t.Fatalf("final Flush: %v", err)
	}
	for w := 0; w < writers; w++ {
		for i := 0; i < perWriter; i++ {
			if _, ok := s.Get("claude", filepath.Join("/hot", fmtKey(w, i))); !ok {
				t.Fatalf("missing key writer=%d i=%d", w, i)
			}
		}
	}
}

// --- helpers

func fmtKey(w, i int) string {
	return "w" + itoa(w) + "-i" + itoa(i) + ".jsonl"
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	idx := len(buf)
	for n > 0 {
		idx--
		buf[idx] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		idx--
		buf[idx] = '-'
	}
	return string(buf[idx:])
}

func keys(m map[string]FileState) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
