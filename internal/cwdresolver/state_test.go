package cwdresolver

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestStateFile_RoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cwd-context.json")

	s, err := loadStateFile(path)
	if err != nil {
		t.Fatal(err)
	}
	entry := CwdContextEntry{
		Hostname:        "laptop",
		Cwd:             "/tmp/x",
		CwdHash:         "abc",
		Exists:          true,
		IsGitRepo:       true,
		RemoteURL:       "git@github.com:o/r.git",
		RepoSlug:        "o/r",
		Branch:          "main",
		Commit:          "0000000000000000000000000000000000000000",
		CapturedAt:      time.Now().UTC().Truncate(time.Second),
		ResolverVersion: 1,
	}
	s.put(entry.CwdHash, entry)
	if err := s.flush(); err != nil {
		t.Fatal(err)
	}

	s2, err := loadStateFile(path)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := s2.get("abc")
	if !ok {
		t.Fatal("entry not reloaded")
	}
	if got.RepoSlug != entry.RepoSlug || got.Branch != entry.Branch {
		t.Errorf("round-trip mismatch: %+v vs %+v", got, entry)
	}
}

func TestStateFile_FlushSkippedWhenClean(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cwd-context.json")
	s, err := loadStateFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.flush(); err != nil {
		t.Fatal(err)
	}
	// File must not exist — no writes happened.
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("expected no file, got err=%v", err)
	}
}

func TestStateFile_CorruptStartsFresh(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cwd-context.json")
	if err := os.WriteFile(path, []byte("not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := loadStateFile(path)
	if err != nil {
		t.Fatalf("expected to recover from corrupt state, got %v", err)
	}
	if len(s.snapshot()) != 0 {
		t.Fatal("expected empty state")
	}
}

func TestStateFile_AtomicWrite(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cwd-context.json")
	s, err := loadStateFile(path)
	if err != nil {
		t.Fatal(err)
	}
	s.put("h", CwdContextEntry{CwdHash: "h", Cwd: "/x"})
	if err := s.flush(); err != nil {
		t.Fatal(err)
	}
	// The temp file should be cleaned up.
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Errorf("expected .tmp gone, err=%v", err)
	}
	// JSON should be valid.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var parsed map[string]CwdContextEntry
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("invalid json: %v", err)
	}
	if _, ok := parsed["h"]; !ok {
		t.Fatal("key missing")
	}
}

// TestStateFile_ConcurrentPutAndFlush_NoBlock asserts that flush()'s
// disk I/O does not stall concurrent put() callers. With the old
// "hold mutex across WriteFile+Rename" pattern, every put serialised
// behind a flush; with the snapshot pattern the lock is held only for
// a brief shallow copy.
func TestStateFile_ConcurrentPutAndFlush_NoBlock(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cwd-context.json")
	s, err := loadStateFile(path)
	if err != nil {
		t.Fatal(err)
	}

	// Seed enough data that marshal+write isn't trivial.
	for i := 0; i < 500; i++ {
		h := "seed-" + strconv.Itoa(i)
		s.put(h, CwdContextEntry{CwdHash: h, Cwd: "/seed/" + h, Hostname: "host"})
	}
	if err := s.flush(); err != nil {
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
				h := "hot-" + strconv.Itoa(w) + "-" + strconv.Itoa(i)
				s.put(h, CwdContextEntry{CwdHash: h, Cwd: "/hot/" + h, Hostname: "host"})
			}
			done <- time.Since(t0)
		}()
	}
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 30; i++ {
			if err := s.flush(); err != nil {
				t.Errorf("flush during concurrent puts: %v", err)
				return
			}
		}
	}()

	close(start)
	wg.Wait()
	close(done)

	const budget = 2 * time.Second
	var slowest time.Duration
	for d := range done {
		if d > slowest {
			slowest = d
		}
	}
	if slowest > budget {
		t.Fatalf("slowest writer took %v, exceeds budget %v (flush is blocking puts)", slowest, budget)
	}

	if err := s.flush(); err != nil {
		t.Fatalf("final flush: %v", err)
	}
	for w := 0; w < writers; w++ {
		for i := 0; i < perWriter; i++ {
			h := "hot-" + strconv.Itoa(w) + "-" + strconv.Itoa(i)
			if _, ok := s.get(h); !ok {
				t.Fatalf("missing key %s", h)
			}
		}
	}
}
