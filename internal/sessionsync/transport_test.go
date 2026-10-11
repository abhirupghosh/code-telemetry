//go:build darwin || linux

package sessionsync

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func readHealth(t *testing.T, s *Supervisor) Health {
	t.Helper()
	data, err := os.ReadFile(s.cfg.HealthPath)
	if err != nil {
		t.Fatal(err)
	}
	var h Health
	if err := json.Unmarshal(data, &h); err != nil {
		t.Fatal(err)
	}
	return h
}

func TestSpoolDefaultsBesideHealthWithFloor(t *testing.T) {
	s := testSupervisor(t)
	if want := filepath.Join(filepath.Dir(s.cfg.HealthPath), "native-spool"); s.cfg.SpoolDir != want {
		t.Fatalf("spool = %q; want %q", s.cfg.SpoolDir, want)
	}
	if s.cfg.MinFreeBytes != DefaultMinFreeBytes || DefaultMinFreeBytes < MaxSnapshotBytes {
		t.Fatalf("free-space floor %d must cover one %d B snapshot", s.cfg.MinFreeBytes, MaxSnapshotBytes)
	}
}

func TestSpoolResetIsPrivateAndRemovesResidueWithoutFollowingLinks(t *testing.T) {
	s := testSupervisor(t)
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(outside, []byte("must survive"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(s.cfg.SpoolDir, "neura-native-stale", "projects"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(s.cfg.SpoolDir, "neura-native-stale", "projects", "a.jsonl"), []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(s.cfg.SpoolDir, "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(s.cfg.SpoolDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if code := s.preflight(); code != "" {
		t.Fatalf("preflight = %q", code)
	}
	entries, err := os.ReadDir(s.cfg.SpoolDir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("stale spool residue kept: %v %v", entries, err)
	}
	info, err := os.Stat(s.cfg.SpoolDir)
	if err != nil || info.Mode().Perm() != 0o700 {
		t.Fatalf("spool not private: %v %v", info.Mode(), err)
	}
	if data, err := os.ReadFile(outside); err != nil || string(data) != "must survive" {
		t.Fatal("spool cleanup followed a symlink out of the spool")
	}
}

func TestSymlinkedSpoolIsRefused(t *testing.T) {
	s := testSupervisor(t)
	target := t.TempDir()
	if err := os.WriteFile(filepath.Join(target, "keep"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, s.cfg.SpoolDir); err != nil {
		t.Fatal(err)
	}
	if code := s.preflight(); code != "spool_unavailable" {
		t.Fatalf("preflight = %q; want spool_unavailable", code)
	}
	if _, err := os.Stat(filepath.Join(target, "keep")); err != nil {
		t.Fatal("symlinked spool target was cleaned")
	}
	s.cfg.SpoolDir = "relative-spool"
	if code := s.preflight(); code != "spool_unavailable" {
		t.Fatalf("relative spool preflight = %q", code)
	}
}

func TestDiskFloorBlocksLaunchVisibly(t *testing.T) {
	s := testSupervisor(t)
	s.freeBytes = func(string) (int64, error) { return s.cfg.MinFreeBytes - 1, nil }
	s.start = func() (child, error) { t.Fatal("child started below the free-space floor"); return nil, nil }
	attempts := 0
	s.wait = func(context.Context, time.Duration) bool {
		attempts++
		h := readHealth(t, s)
		if h.Code != "disk_space_low" || h.Healthy || h.SpoolFreeBytes != s.cfg.MinFreeBytes-1 {
			t.Fatalf("low disk hidden: %+v", h)
		}
		return attempts < 2
	}
	s.Run(context.Background())
	if attempts != 2 {
		t.Fatalf("low disk not retried: %d", attempts)
	}
}

func TestDiskCheckFailureDoesNotBlockShipping(t *testing.T) {
	s := testSupervisor(t)
	s.freeBytes = func(string) (int64, error) { return 0, errors.New("statfs unsupported") }
	if code := s.preflight(); code != "" {
		t.Fatalf("measurement failure blocked shipping: %q", code)
	}
}

func TestDiskFloorCountsOwnStagingThenStopsChild(t *testing.T) {
	s := testSupervisor(t)
	s.tick = 5 * time.Millisecond
	staged := int64(4096)
	var mu sync.Mutex
	free := s.cfg.MinFreeBytes
	s.freeBytes = func(string) (int64, error) { mu.Lock(); defer mu.Unlock(); return free, nil }
	f := &fakeChild{done: make(chan error, 1), stopped: make(chan struct{})}
	s.start = func() (child, error) {
		dir := filepath.Join(s.cfg.SpoolDir, "neura-native-fixture")
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Error(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "a.jsonl"), make([]byte, staged), 0o600); err != nil {
			t.Error(err)
		}
		// Staging consumed its own bytes: still at the floor once counted back.
		mu.Lock()
		free = s.cfg.MinFreeBytes - staged
		mu.Unlock()
		return f, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	codes := make(chan string, 1)
	s.wait = func(context.Context, time.Duration) bool { codes <- readHealth(t, s).Code; return false }
	go s.Run(ctx)
	deadline := time.After(5 * time.Second)
	for {
		if data, err := os.ReadFile(s.cfg.HealthPath); err == nil {
			var h Health
			if json.Unmarshal(data, &h) == nil && h.StagedBytes == staged {
				break
			}
		}
		select {
		case <-deadline:
			t.Fatal("staged bytes never reported")
		case <-time.After(5 * time.Millisecond):
		}
	}
	select {
	case <-f.stopped:
		t.Fatal("child stopped for its own staged bytes")
	default:
	}
	mu.Lock()
	free = s.cfg.MinFreeBytes - staged - 1
	mu.Unlock()
	select {
	case code := <-codes:
		if code != "disk_space_low" {
			t.Fatalf("retry code = %q", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("child not stopped below the floor")
	}
	if entries, _ := os.ReadDir(s.cfg.SpoolDir); len(entries) != 0 {
		t.Fatal("spool not cleared after stopping the child")
	}
}

func TestFreshnessAllowsLongTransfersButNotWedges(t *testing.T) {
	s := testSupervisor(t)
	if err := s.resetSpool(); err != nil {
		t.Fatal(err)
	}
	clock := time.Date(2026, 10, 10, 0, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return clock }
	s.report([]byte(`{"uploaded":1,"skipped":0,"failed":0}`))
	progress := s.newProgress(clock)

	// A big snapshot is staged and uploading: no counters for 50 minutes.
	dir := filepath.Join(s.cfg.SpoolDir, "neura-native-big")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "rollout.jsonl"), make([]byte, 1<<20), 0o600); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(time.Minute)
	if code := s.checkTick(progress); code != "" {
		t.Fatal(code)
	}
	clock = clock.Add(50 * time.Minute)
	if code := s.checkTick(progress); code != "" {
		t.Fatal(code)
	}
	if h := readHealth(t, s); h.Code != "sync_ok" || !h.Healthy || h.StagedBytes != 1<<20 {
		t.Fatalf("in-flight transfer reported stale: %+v", h)
	}
	// The same staged snapshot with no progress for over an hour is a wedge.
	clock = clock.Add(11 * time.Minute)
	s.checkTick(progress)
	if h := readHealth(t, s); h.Code != "report_stale" || h.Healthy {
		t.Fatalf("wedged transfer not stale: %+v", h)
	}

	// Nothing staged: the original two-minute freshness applies.
	if err := s.clearSpool(); err != nil {
		t.Fatal(err)
	}
	s.report([]byte(`{"uploaded":0,"skipped":0,"failed":0}`))
	progress = s.newProgress(clock)
	clock = clock.Add(90 * time.Second)
	s.checkTick(progress)
	if h := readHealth(t, s); h.Code != "sync_ok" {
		t.Fatalf("fresh poll reported stale: %+v", h)
	}
	clock = clock.Add(time.Minute)
	s.checkTick(progress)
	if h := readHealth(t, s); h.Code != "report_stale" || h.Healthy || h.StagedBytes != 0 {
		t.Fatalf("idle stale poll hidden: %+v", h)
	}
}

// runFixture runs one real fixture child under Run and returns the retry code.
func runFixture(t *testing.T, script string) (*Supervisor, string) {
	t.Helper()
	s := testSupervisor(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	s.cfg.CLIPath = filepath.Join(home, "neura-fixture")
	if err := os.WriteFile(s.cfg.CLIPath, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	code := ""
	s.wait = func(context.Context, time.Duration) bool { code = readHealth(t, s).Code; return false }
	done := make(chan struct{})
	go func() { s.Run(context.Background()); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("fixture did not exit")
	}
	return s, code
}

func TestChildGetsPrivateSpoolAndResidueIsRemoved(t *testing.T) {
	s, code := runFixture(t, "#!/bin/sh\nmkdir \"$TMPDIR/neura-native-x\" && printf x > \"$TMPDIR/neura-native-x/a\" && printf '%s' \"$TMPDIR\" > \"$HOME/tmpdir\"\nexit 0\n")
	if code != "watch_exited" {
		t.Fatalf("code = %q", code)
	}
	data, err := os.ReadFile(filepath.Join(os.Getenv("HOME"), "tmpdir"))
	if err != nil || string(data) != s.cfg.SpoolDir {
		t.Fatalf("child TMPDIR = %q; want %q (%v)", data, s.cfg.SpoolDir, err)
	}
	if entries, _ := os.ReadDir(s.cfg.SpoolDir); len(entries) != 0 {
		t.Fatal("killed or exited child left staged native bytes behind")
	}
}

func TestUnexpectedKillIsDistinctFromFailure(t *testing.T) {
	if _, code := runFixture(t, "#!/bin/sh\nkill -9 $$\n"); code != "watch_killed" {
		t.Fatalf("SIGKILL code = %q; want watch_killed", code)
	}
	if _, code := runFixture(t, "#!/bin/sh\nexit 3\n"); code != "watch_failed" {
		t.Fatalf("exit 3 code = %q; want watch_failed", code)
	}
}

func TestHealthCarriesNoSpoolPaths(t *testing.T) {
	s := testSupervisor(t)
	if code := s.preflight(); code != "" {
		t.Fatal(code)
	}
	s.report([]byte(`{"uploaded":1,"skipped":0,"failed":0}`))
	data, err := os.ReadFile(s.cfg.HealthPath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), s.cfg.SpoolDir) {
		t.Fatal("health leaked a local path")
	}
}
