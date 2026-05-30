package sqltailer

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/abhirupghosh/code-telemetry/internal/state"
	"github.com/abhirupghosh/code-telemetry/internal/uploader"
)

// uploadCapture is an httptest-backed fake that records every Upload call the
// real uploader.Client makes. The sqltailer takes a *uploader.Client directly
// (no interface seam) so we mock at the HTTP layer.
type uploadCapture struct {
	mu       sync.Mutex
	requests []capturedUpload
}

type capturedUpload struct {
	offsetStart int64
	offsetEnd   int64
	body        []byte
	pathHeader  string
	sessionID   string
	source      string
}

func newUploadCapture(t *testing.T) (*uploadCapture, *uploader.Client) {
	t.Helper()
	cap := &uploadCapture{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		start, _ := strconv.ParseInt(r.Header.Get("X-Telemetry-Offset-Start"), 10, 64)
		end, _ := strconv.ParseInt(r.Header.Get("X-Telemetry-Offset-End"), 10, 64)
		cap.mu.Lock()
		cap.requests = append(cap.requests, capturedUpload{
			offsetStart: start,
			offsetEnd:   end,
			body:        body,
			pathHeader:  r.Header.Get("X-Telemetry-Path-Hash"),
			sessionID:   r.Header.Get("X-Telemetry-Session-Id"),
			source:      r.Header.Get("X-Telemetry-Source"),
		})
		cap.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	return cap, uploader.New(srv.URL, "test-token", 5*time.Second)
}

func (c *uploadCapture) snapshot() []capturedUpload {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]capturedUpload, len(c.requests))
	copy(out, c.requests)
	return out
}

// createCodexDB makes a tempdir SQLite DB with the same `logs` schema the
// codex tailer points at: id INTEGER PRIMARY KEY AUTOINCREMENT and a couple
// of free-form columns to exercise normalize().
func createCodexDB(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "logs.sqlite")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	_, err = db.Exec(`
		CREATE TABLE logs (
			id   INTEGER PRIMARY KEY AUTOINCREMENT,
			kind TEXT NOT NULL,
			payload TEXT NOT NULL,
			ts   INTEGER NOT NULL
		)
	`)
	if err != nil {
		t.Fatalf("create table: %v", err)
	}
	return dbPath
}

func insertRows(t *testing.T, dbPath string, n int, startKind string) {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for i := 0; i < n; i++ {
		if _, err := db.Exec(
			`INSERT INTO logs (kind, payload, ts) VALUES (?, ?, ?)`,
			startKind, `{"i":`+strconv.Itoa(i)+`}`, time.Now().UnixMilli(),
		); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
}

func openTailer(t *testing.T, dbPath string, batchSize int) *Tailer {
	t.Helper()
	tl, err := Open(Config{
		Source:    "codex-sqlite",
		DBPath:    dbPath,
		Table:     "logs",
		IDColumn:  "id",
		BatchSize: batchSize,
	}, slog.Default())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = tl.Close() })
	return tl
}

func newStateStore(t *testing.T) *state.Store {
	t.Helper()
	dir := t.TempDir()
	s, err := state.Open(filepath.Join(dir, "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestSync_EmitsAllRowsOnFirstPass(t *testing.T) {
	t.Skip("NEURA-648: sqltailer.Sync currently no-ops (Codex SQLite → event " +
		"mapping pending). Re-enable once rows are projected onto canonical " +
		"event types and shipped via UploadEventBatch.")
	dbPath := createCodexDB(t)
	insertRows(t, dbPath, 5, "first")

	cap, up := newUploadCapture(t)
	tl := openTailer(t, dbPath, 100)
	store := newStateStore(t)

	shipped, err := tl.Sync(context.Background(), store, up)
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if shipped != 5 {
		t.Errorf("shipped = %d, want 5", shipped)
	}

	snap := cap.snapshot()
	if len(snap) != 1 {
		t.Fatalf("expected 1 upload, got %d", len(snap))
	}
	if snap[0].source != "codex-sqlite" {
		t.Errorf("Source header = %q", snap[0].source)
	}
	if snap[0].sessionID != "logs" {
		t.Errorf("SessionID header = %q", snap[0].sessionID)
	}
	if snap[0].offsetStart != 0 {
		t.Errorf("OffsetStart = %d, want 0", snap[0].offsetStart)
	}
	if snap[0].offsetEnd != 5 {
		// 5 rows with ids 1..5; lastSeen = max(id) = 5.
		t.Errorf("OffsetEnd = %d, want 5", snap[0].offsetEnd)
	}

	// Body is JSONL.
	lines := countJSONLines(t, snap[0].body)
	if lines != 5 {
		t.Errorf("body lines = %d, want 5", lines)
	}

	// State persisted to last_id = 5.
	got, ok := store.Get("codex-sqlite", tl.stateKey())
	if !ok {
		t.Fatal("state not written")
	}
	if got.SyncedOffset != 5 {
		t.Errorf("SyncedOffset = %d, want 5", got.SyncedOffset)
	}
}

// TestSync_OnlyEmitsNewRowsOnSecondPass verifies that Sync across a
// row-boundary picks up exactly the rows whose id exceeds the previously
// persisted offset. The first Sync drains ids 1..3 and saves
// SyncedOffset=3 (lastSeen = max(id)). The second Sync re-queries with
// `WHERE id > 3` and ships ids 4..7 — every new row, none dropped.
func TestSync_OnlyEmitsNewRowsOnSecondPass(t *testing.T) {
	t.Skip("NEURA-648: sqltailer.Sync no-ops pending Codex SQLite row→event mapping.")
	dbPath := createCodexDB(t)
	insertRows(t, dbPath, 3, "batch1")

	cap, up := newUploadCapture(t)
	tl := openTailer(t, dbPath, 100)
	store := newStateStore(t)

	if _, err := tl.Sync(context.Background(), store, up); err != nil {
		t.Fatalf("first Sync: %v", err)
	}

	insertRows(t, dbPath, 4, "batch2") // adds ids 4,5,6,7

	shipped, err := tl.Sync(context.Background(), store, up)
	if err != nil {
		t.Fatalf("second Sync: %v", err)
	}
	// All 4 new rows (ids 4..7) must be shipped — no off-by-one drop.
	if shipped != 4 {
		t.Errorf("second-pass shipped = %d, want 4", shipped)
	}
	snap := cap.snapshot()
	if len(snap) != 2 {
		t.Fatalf("expected 2 uploads, got %d", len(snap))
	}
	second := snap[1]
	// First sync saved offset 3 (max of ids 1..3), so second sync starts at 3.
	if second.offsetStart != 3 {
		t.Errorf("second OffsetStart = %d, want 3", second.offsetStart)
	}
	// End is max(id_returned) = 7.
	if second.offsetEnd != 7 {
		t.Errorf("second OffsetEnd = %d, want 7", second.offsetEnd)
	}
}

func TestSync_EmptyTableIsNoop(t *testing.T) {
	dbPath := createCodexDB(t)

	cap, up := newUploadCapture(t)
	tl := openTailer(t, dbPath, 100)
	store := newStateStore(t)

	shipped, err := tl.Sync(context.Background(), store, up)
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if shipped != 0 {
		t.Errorf("shipped = %d, want 0", shipped)
	}
	if len(cap.snapshot()) != 0 {
		t.Errorf("expected zero uploads, got %d", len(cap.snapshot()))
	}
	if _, ok := store.Get("codex-sqlite", tl.stateKey()); ok {
		t.Errorf("expected no state entry for empty table")
	}
}

// TestSync_ResumesAfterRestartViaPersistedState verifies that state survives
// a "process restart" (close store + tailer, reload from disk) and that
// every row inserted while the daemon was "down" is shipped on resume —
// no row is dropped at the persisted-offset boundary.
func TestSync_ResumesAfterRestartViaPersistedState(t *testing.T) {
	t.Skip("NEURA-648: sqltailer.Sync no-ops pending Codex SQLite row→event mapping.")
	dbPath := createCodexDB(t)
	insertRows(t, dbPath, 6, "pre-restart") // ids 1..6

	// First "process": tail, flush state to disk.
	cap1, up1 := newUploadCapture(t)
	tl1 := openTailer(t, dbPath, 100)
	dir := t.TempDir()
	statePath := filepath.Join(dir, "state.json")
	store1, err := state.Open(statePath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tl1.Sync(context.Background(), store1, up1); err != nil {
		t.Fatalf("first Sync: %v", err)
	}
	if err := store1.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if got := len(cap1.snapshot()); got != 1 {
		t.Fatalf("first run uploads = %d, want 1", got)
	}

	// New rows arrive while we're "down".
	insertRows(t, dbPath, 3, "post-restart") // ids 7,8,9

	// Second "process": reload state, expect resume from saved offset.
	cap2, up2 := newUploadCapture(t)
	tl2 := openTailer(t, dbPath, 100)
	store2, err := state.Open(statePath)
	if err != nil {
		t.Fatal(err)
	}
	shipped, err := tl2.Sync(context.Background(), store2, up2)
	if err != nil {
		t.Fatalf("second Sync: %v", err)
	}
	// All 3 post-restart rows (ids 7,8,9) must be shipped.
	if shipped != 3 {
		t.Errorf("post-restart shipped = %d, want 3", shipped)
	}
	snap := cap2.snapshot()
	if len(snap) != 1 {
		t.Fatalf("post-restart uploads = %d, want 1", len(snap))
	}
	// First run saved offset 6 (max of ids 1..6), so second run starts at 6.
	if snap[0].offsetStart != 6 {
		t.Errorf("post-restart OffsetStart = %d, want 6 (saved offset)", snap[0].offsetStart)
	}
	// End is max(id_returned) = 9.
	if snap[0].offsetEnd != 9 {
		t.Errorf("post-restart OffsetEnd = %d, want 9", snap[0].offsetEnd)
	}
}

// TestSync_BatchSizeSplitsAcrossUploads exercises the internal batching
// loop. With 7 rows and BatchSize=3 the loop produces 3+3+1 = 7 rows
// across 3 uploads with continuous coverage and no rows dropped at the
// batch boundaries.
func TestSync_BatchSizeSplitsAcrossUploads(t *testing.T) {
	t.Skip("NEURA-648: sqltailer.Sync no-ops pending Codex SQLite row→event mapping.")
	dbPath := createCodexDB(t)
	insertRows(t, dbPath, 7, "split") // ids 1..7

	cap, up := newUploadCapture(t)
	tl := openTailer(t, dbPath, 3)
	store := newStateStore(t)

	shipped, err := tl.Sync(context.Background(), store, up)
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if shipped != 7 {
		t.Errorf("shipped = %d, want 7", shipped)
	}
	snap := cap.snapshot()
	if len(snap) != 3 {
		t.Fatalf("expected 3 uploads, got %d", len(snap))
	}

	// Range coverage chains continuously across batches:
	// iter1 ids 1..3 → [0,3), iter2 ids 4..6 → [3,6), iter3 id 7 → [6,7).
	if snap[0].offsetStart != 0 || snap[0].offsetEnd != 3 {
		t.Errorf("iter1 range = [%d,%d), want [0,3)", snap[0].offsetStart, snap[0].offsetEnd)
	}
	if snap[1].offsetStart != 3 || snap[1].offsetEnd != 6 {
		t.Errorf("iter2 range = [%d,%d), want [3,6)", snap[1].offsetStart, snap[1].offsetEnd)
	}
	if snap[2].offsetStart != 6 || snap[2].offsetEnd != 7 {
		t.Errorf("iter3 range = [%d,%d), want [6,7)", snap[2].offsetStart, snap[2].offsetEnd)
	}

	// Sum of body lines matches shipped count.
	total := 0
	for _, r := range snap {
		total += countJSONLines(t, r.body)
	}
	if total != shipped {
		t.Errorf("total body lines = %d, want %d", total, shipped)
	}
}

func TestSync_BodyIsJSONLWithExpectedShape(t *testing.T) {
	t.Skip("NEURA-648: sqltailer.Sync no-ops pending Codex SQLite row→event mapping.")
	dbPath := createCodexDB(t)
	insertRows(t, dbPath, 2, "kindA")

	cap, up := newUploadCapture(t)
	tl := openTailer(t, dbPath, 100)
	store := newStateStore(t)

	if _, err := tl.Sync(context.Background(), store, up); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	snap := cap.snapshot()
	if len(snap) != 1 {
		t.Fatalf("uploads = %d, want 1", len(snap))
	}

	for line := range splitJSONL(snap[0].body) {
		var row map[string]any
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatalf("non-JSON line: %q (%v)", line, err)
		}
		for _, col := range []string{"id", "kind", "payload", "ts"} {
			if _, ok := row[col]; !ok {
				t.Errorf("row missing column %q: %v", col, row)
			}
		}
		if row["kind"] != "kindA" {
			t.Errorf("kind = %v, want kindA", row["kind"])
		}
	}
}

func TestOpen_BadIDColumn_SurfacesErrorOnSync(t *testing.T) {
	t.Skip("NEURA-648: Sync is currently a no-op (returns (0, nil)) until " +
		"Codex SQLite rows are projected onto canonical event types. " +
		"This test asserts a SQL error path that no longer runs.")
	dbPath := createCodexDB(t)
	insertRows(t, dbPath, 1, "x")

	_, up := newUploadCapture(t)
	tl, err := Open(Config{
		Source:    "codex-sqlite",
		DBPath:    dbPath,
		Table:     "logs",
		IDColumn:  "nope_no_such_col",
		BatchSize: 10,
	}, slog.Default())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer tl.Close()

	store := newStateStore(t)
	if _, err := tl.Sync(context.Background(), store, up); err == nil {
		t.Fatal("expected error for missing id column")
	}
}

// --- helpers

func countJSONLines(t *testing.T, body []byte) int {
	t.Helper()
	n := 0
	for line := range splitJSONL(body) {
		var v any
		if err := json.Unmarshal([]byte(line), &v); err != nil {
			t.Errorf("invalid JSONL line %q: %v", line, err)
		}
		n++
	}
	return n
}

// splitJSONL yields each non-empty line. Implemented as an iter-style channel
// to keep the call site clean without dragging in bufio.
func splitJSONL(body []byte) <-chan string {
	out := make(chan string)
	go func() {
		defer close(out)
		start := 0
		for i := 0; i < len(body); i++ {
			if body[i] == '\n' {
				if i > start {
					out <- string(body[start:i])
				}
				start = i + 1
			}
		}
		if start < len(body) {
			out <- string(body[start:])
		}
	}()
	return out
}
