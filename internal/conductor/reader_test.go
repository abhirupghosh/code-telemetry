package conductor

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// mockUploader is a MetaUploader that records every call and returns
// whatever its `err` factory says. Used to drive reader-level dedup and
// error-policy tests.
type mockUploader struct {
	mu      sync.Mutex
	calls   []ConductorSessionMeta
	keys    []string
	errFunc func(idx int) error
}

func (m *mockUploader) UploadConductorSessionMeta(_ context.Context, entry ConductorSessionMeta, key string) error {
	m.mu.Lock()
	idx := len(m.calls)
	m.calls = append(m.calls, entry)
	m.keys = append(m.keys, key)
	m.mu.Unlock()
	if m.errFunc != nil {
		return m.errFunc(idx)
	}
	return nil
}

func (m *mockUploader) snapshot() ([]ConductorSessionMeta, []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]ConductorSessionMeta, len(m.calls))
	copy(out, m.calls)
	keys := make([]string, len(m.keys))
	copy(keys, m.keys)
	return out, keys
}

func newTestReader(t *testing.T, dbPath string, up MetaUploader) *Reader {
	t.Helper()
	statePath := filepath.Join(t.TempDir(), "conductor.json")
	// Discard logger to keep test output clean.
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	r, err := New(Config{
		Enabled:       true,
		DBPath:        dbPath,
		StatePath:     statePath,
		Hostname:      "testhost",
		Uploader:      up,
		Logger:        logger,
		UploadEnabled: true,
		nowFn:         func() time.Time { return time.Date(2026, 5, 27, 12, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r
}

func TestReader_PollEmitsAllSessionsThenDedups(t *testing.T) {
	dbPath := makeTestDB(t)
	seedRow(t, dbPath, "s1", "uuid-1", "claude", "2026-05-27T10:00:00Z")
	seedRow(t, dbPath, "s2", "uuid-2", "claude", "2026-05-27T10:05:00Z")

	up := &mockUploader{}
	r := newTestReader(t, dbPath, up)

	r.poll(context.Background())
	calls, keys := up.snapshot()
	if len(calls) != 2 {
		t.Fatalf("first poll uploads = %d, want 2", len(calls))
	}
	for _, k := range keys {
		if len(k) != 64 {
			t.Errorf("idempotency key wrong length: %q", k)
		}
	}
	if calls[0].Hostname != "testhost" {
		t.Errorf("hostname stamping missing: %+v", calls[0])
	}
	if calls[0].CapturedAt.IsZero() {
		t.Error("CapturedAt not stamped")
	}

	// Second poll with no DB change → zero new uploads.
	r.poll(context.Background())
	calls2, _ := up.snapshot()
	if len(calls2) != 2 {
		t.Errorf("second poll uploads = %d, want still 2 (dedup)", len(calls2))
	}
}

func TestReader_PollPicksUpAdvancedTimestamp(t *testing.T) {
	dbPath := makeTestDB(t)
	seedRow(t, dbPath, "s1", "uuid-1", "claude", "2026-05-27T10:00:00Z")

	up := &mockUploader{}
	r := newTestReader(t, dbPath, up)
	r.poll(context.Background())
	if calls, _ := up.snapshot(); len(calls) != 1 {
		t.Fatalf("first poll = %d, want 1", len(calls))
	}

	// Simulate user activity advancing the session's last_user_message_at.
	advanceLastMsg(t, dbPath, "s1", "2026-05-27T11:00:00Z")

	r.poll(context.Background())
	calls, keys := up.snapshot()
	if len(calls) != 2 {
		t.Fatalf("second poll uploads = %d, want 2", len(calls))
	}
	if keys[0] == keys[1] {
		t.Error("advanced row produced the same idempotency key")
	}
}

func TestReader_404DegradesUploadButPersistsState(t *testing.T) {
	dbPath := makeTestDB(t)
	seedRow(t, dbPath, "s1", "uuid-1", "claude", "2026-05-27T10:00:00Z")
	seedRow(t, dbPath, "s2", "uuid-2", "claude", "2026-05-27T10:05:00Z")

	calls := 0
	up := &mockUploader{
		errFunc: func(idx int) error {
			calls = idx + 1
			if idx == 0 {
				return EndpointNotFoundError{URL: "http://test/api/telemetry/conductor-session-meta"}
			}
			return nil
		},
	}
	r := newTestReader(t, dbPath, up)
	r.poll(context.Background())

	if r.uploadEnabled() {
		t.Error("expected uploadEnabled=false after 404")
	}
	if calls != 1 {
		t.Errorf("expected exactly 1 upload attempt after 404 (got %d)", calls)
	}
	// State must still be advanced so we don't re-attempt the same rows.
	r.poll(context.Background())
	c, _ := up.snapshot()
	if len(c) != 1 {
		t.Errorf("expected no further uploads after 404 + repoll, got %d", len(c))
	}
}

func TestReader_RetryableFailureLeavesStateBehind(t *testing.T) {
	dbPath := makeTestDB(t)
	seedRow(t, dbPath, "s1", "uuid-1", "claude", "2026-05-27T10:00:00Z")

	up := &mockUploader{
		errFunc: func(_ int) error { return errors.New("server overloaded") },
	}
	r := newTestReader(t, dbPath, up)
	r.poll(context.Background())

	// First attempt failed → state must not be advanced → next poll
	// retries the same row.
	up.errFunc = nil
	r.poll(context.Background())
	calls, _ := up.snapshot()
	if len(calls) != 2 {
		t.Fatalf("expected 1 fail + 1 retry = 2 attempts, got %d", len(calls))
	}
	if calls[1].ClaudeSessionID != "uuid-1" {
		t.Errorf("retry payload mismatch: %+v", calls[1])
	}
}

func TestReader_PermanentErrorIsLoggedAndAdvances(t *testing.T) {
	dbPath := makeTestDB(t)
	seedRow(t, dbPath, "s1", "uuid-1", "claude", "2026-05-27T10:00:00Z")

	up := &mockUploader{
		errFunc: func(_ int) error {
			return PermanentUploadError{Status: 422, Body: "invalid"}
		},
	}
	r := newTestReader(t, dbPath, up)
	r.poll(context.Background())
	if !r.uploadEnabled() {
		t.Error("permanent error must NOT disable uploads")
	}
	r.poll(context.Background())
	calls, _ := up.snapshot()
	if len(calls) != 1 {
		t.Errorf("permanent error must still advance state (got %d attempts)", len(calls))
	}
}

func TestReader_StartReturnsWhenDisabled(t *testing.T) {
	r, err := New(Config{
		Enabled:   false,
		StatePath: filepath.Join(t.TempDir(), "c.json"),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := r.Start(ctx); err != nil {
		t.Errorf("Start(disabled) returned %v, want nil", err)
	}
}

// TestReader_StartReturnsImmediately_WhenDetectorSaysNo verifies the
// Conductor-present gate short-circuits Start on any OS by injecting a
// detector that always returns false. The previous version of this test
// relied on IsConductorPresent's GOOS=darwin gate and so passed trivially
// on Linux without exercising the seam.
func TestReader_StartReturnsImmediately_WhenDetectorSaysNo(t *testing.T) {
	r, err := New(Config{
		Enabled:   true,
		DBPath:    filepath.Join(t.TempDir(), "nope.db"),
		StatePath: filepath.Join(t.TempDir(), "c.json"),
		detector:  func() bool { return false },
	})
	if err != nil {
		t.Fatal(err)
	}
	// Tight bound: Start should return almost instantly, well under the
	// 1s context cancel below.
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.Start(ctx) }()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Start(detector=false) returned %v, want nil", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Start did not return when detector=false")
	}
}

// TestReader_StartProceeds_WhenDetectorSaysYes_ButDBMissing forces the
// detector to "yes" but points at a non-existent DB. The reader must
// log an open error in poll() and exit cleanly on ctx cancellation
// without crashing — proving the open-failure path is gracefully handled
// downstream of the detector gate.
func TestReader_StartProceeds_WhenDetectorSaysYes_ButDBMissing(t *testing.T) {
	r, err := New(Config{
		Enabled:      true,
		DBPath:       filepath.Join(t.TempDir(), "nope.db"),
		StatePath:    filepath.Join(t.TempDir(), "c.json"),
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		PollInterval: 1 * time.Hour, // suppress the ticker; we only care about the first immediate poll
		detector:     func() bool { return true },
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if err := r.Start(ctx); err != nil {
		t.Errorf("Start(detector=true, missing db) returned %v, want nil", err)
	}
}

func TestReader_NewRequiresStatePath(t *testing.T) {
	_, err := New(Config{Enabled: true})
	if err == nil {
		t.Fatal("expected error when StatePath unset")
	}
}

// advanceLastMsg mutates an existing seeded row's last_user_message_at.
func advanceLastMsg(t *testing.T, dbPath, sessID, stamp string) {
	t.Helper()
	db, err := openRW(t, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(
		`UPDATE sessions SET last_user_message_at = ? WHERE id = ?`,
		stamp, sessID,
	); err != nil {
		t.Fatal(err)
	}
}
