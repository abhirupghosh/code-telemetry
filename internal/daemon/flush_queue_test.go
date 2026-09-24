package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/abhirupghosh/code-telemetry/internal/config"
	"github.com/abhirupghosh/code-telemetry/internal/parser"
	"github.com/abhirupghosh/code-telemetry/internal/state"
	"github.com/abhirupghosh/code-telemetry/internal/uploader"
)

// fakeSink is an in-memory batchSink for tests. The default behaviour
// is "accept everything"; tests that need to simulate a network error
// flip errOnNextCall via setError.
type fakeSink struct {
	mu       sync.Mutex
	calls    []fakeCall
	errNext  error // returned by the NEXT call, then cleared.
	errEvery error // returned by EVERY call until cleared.
}

type fakeCall struct {
	DeviceID string
	Events   []uploader.EventUpload
}

func (f *fakeSink) UploadEventBatch(ctx context.Context, deviceID string, events []uploader.EventUpload) (uploader.EventBatchResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.errEvery != nil {
		return uploader.EventBatchResponse{}, f.errEvery
	}
	if f.errNext != nil {
		err := f.errNext
		f.errNext = nil
		return uploader.EventBatchResponse{}, err
	}
	// Defensive copy so test assertions see what we actually shipped
	// even if the queue reuses backing arrays later.
	cp := make([]uploader.EventUpload, len(events))
	copy(cp, events)
	f.calls = append(f.calls, fakeCall{DeviceID: deviceID, Events: cp})
	return uploader.EventBatchResponse{Accepted: len(events)}, nil
}

func (f *fakeSink) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *fakeSink) allEvents() []uploader.EventUpload {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []uploader.EventUpload
	for _, c := range f.calls {
		out = append(out, c.Events...)
	}
	return out
}

func (f *fakeSink) setErrNext(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.errNext = err
}

// silentLogger discards every record. Tests don't need to assert on
// log output; suppressing it keeps `go test -v` readable.
func silentLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError + 1}))
}

func newTestQueue(t *testing.T, cfg flushQueueConfig, sink batchSink, store stateStore) *flushQueue {
	t.Helper()
	return newFlushQueue(cfg, sink, store, func() string { return "test-device" }, silentLogger())
}

func newTempStore(t *testing.T) *state.Store {
	t.Helper()
	dir := t.TempDir()
	s, err := state.Open(filepath.Join(dir, "state.json"))
	if err != nil {
		t.Fatalf("state.Open: %v", err)
	}
	return s
}

// makeEnvelope is a brief constructor for test envelopes. The Event
// payload is just a stub JSON object — the queue doesn't introspect
// it, only counts its byte length.
func makeEnvelope(source, path string, inode uint64, fileSize, endOffset int64, sessionID, idempotency string) eventEnvelope {
	payload := []byte(`{"id":"` + idempotency + `"}`)
	return eventEnvelope{
		Event: parser.Event{
			ExternalSessionID: sessionID,
			Tool:              parser.ToolClaude,
			Type:              parser.EventAssistantMessage,
			OccurredAt:        time.Now().UTC(),
			IdempotencyKey:    idempotency,
			Payload:           json.RawMessage(payload),
		},
		Source:    source,
		Path:      path,
		Inode:     inode,
		FileSize:  fileSize,
		EndOffset: endOffset,
	}
}

// TestFlushQueue_PushDoesNotShipImmediately verifies the queue
// buffers events instead of firing one HTTP request per Push. This
// is the core NEURA-652 invariant: a subagent storm pushing five
// times in quick succession produces ONE outbound request on the
// next ticker tick, not five.
func TestFlushQueue_PushDoesNotShipImmediately(t *testing.T) {
	sink := &fakeSink{}
	store := newTempStore(t)
	q := newTestQueue(t, flushQueueConfig{FlushInterval: time.Hour}, sink, store)

	q.Push([]eventEnvelope{makeEnvelope("claude", "/a", 1, 100, 100, "s1", "k1")})
	q.Push([]eventEnvelope{makeEnvelope("claude", "/b", 2, 100, 100, "s2", "k2")})

	if got := sink.callCount(); got != 0 {
		t.Fatalf("expected no upload calls before tick, got %d", got)
	}
	if got := q.pendingCount(); got != 2 {
		t.Fatalf("expected 2 pending envelopes, got %d", got)
	}
}

// TestFlushQueue_MaxEventsTriggersImmediateFlush verifies the
// size-trigger fires when the buffer fills past MaxEventsPerBatch
// without waiting for the ticker. Without this, a busy session
// would pile up arbitrarily many events in memory between ticks.
func TestFlushQueue_MaxEventsTriggersImmediateFlush(t *testing.T) {
	sink := &fakeSink{}
	store := newTempStore(t)
	q := newTestQueue(t, flushQueueConfig{
		FlushInterval:     time.Hour, // ticker should NOT be what fires
		MaxEventsPerBatch: 3,
	}, sink, store)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go q.Run(ctx)

	// Push exactly MaxEventsPerBatch — should trigger immediate flush.
	envs := []eventEnvelope{
		makeEnvelope("claude", "/a", 1, 100, 33, "s1", "k1"),
		makeEnvelope("claude", "/a", 1, 100, 66, "s1", "k2"),
		makeEnvelope("claude", "/a", 1, 100, 100, "s1", "k3"),
	}
	q.Push(envs)

	// Wait up to 500ms for the drain. Real flush latency should be
	// well under 1ms; the generous timeout absorbs CI jitter.
	deadline := time.After(500 * time.Millisecond)
	for {
		if sink.callCount() > 0 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("size trigger did not fire within 500ms (pending=%d)", q.pendingCount())
		case <-time.After(5 * time.Millisecond):
		}
	}
	if got := sink.callCount(); got != 1 {
		t.Fatalf("expected 1 upload call, got %d", got)
	}
	if got := sink.allEvents(); len(got) != 3 {
		t.Fatalf("expected 3 events shipped, got %d", len(got))
	}
}

// TestFlushQueue_AdvancesFileOffsetsAfterShip verifies the
// promotion rule: after a successful ship, the queue writes the
// max EndOffset per (source, path) seen in the batch to the state
// store. Two files in one batch → two store.Put calls with the
// right offsets.
func TestFlushQueue_AdvancesFileOffsetsAfterShip(t *testing.T) {
	sink := &fakeSink{}
	store := newTempStore(t)
	q := newTestQueue(t, flushQueueConfig{FlushInterval: time.Hour}, sink, store)

	// Two events from /a (later offset should win), one from /b.
	q.Push([]eventEnvelope{
		makeEnvelope("claude", "/a", 11, 500, 200, "sa", "k1"),
		makeEnvelope("claude", "/a", 11, 500, 350, "sa", "k2"),
		makeEnvelope("claude", "/b", 22, 400, 400, "sb", "k3"),
	})

	if err := q.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	gotA, okA := store.Get("claude", "/a")
	if !okA {
		t.Fatalf("expected state for /a, found none")
	}
	if gotA.SyncedOffset != 350 {
		t.Fatalf("expected /a SyncedOffset 350 (max of 200, 350), got %d", gotA.SyncedOffset)
	}
	if gotA.Inode != 11 {
		t.Fatalf("expected /a Inode 11, got %d", gotA.Inode)
	}
	gotB, okB := store.Get("claude", "/b")
	if !okB {
		t.Fatalf("expected state for /b, found none")
	}
	if gotB.SyncedOffset != 400 {
		t.Fatalf("expected /b SyncedOffset 400, got %d", gotB.SyncedOffset)
	}
}

// TestFlushQueue_FailedUploadRetainsEvents verifies the failure
// path: a network error keeps the envelopes in the buffer (so the
// next tick retries) and does NOT advance any file offset.
// Critical for the "offset only advances after the server has the
// bytes" contract.
func TestFlushQueue_FailedUploadRetainsEvents(t *testing.T) {
	sink := &fakeSink{}
	sink.errEvery = errors.New("simulated 503")
	store := newTempStore(t)
	q := newTestQueue(t, flushQueueConfig{FlushInterval: time.Hour}, sink, store)

	envs := []eventEnvelope{
		makeEnvelope("claude", "/a", 1, 100, 50, "s1", "k1"),
		makeEnvelope("claude", "/a", 1, 100, 100, "s1", "k2"),
	}
	q.Push(envs)

	// First flush: network errors persistently → envelopes stay
	// buffered, on-disk state is untouched. Use a short deadline so
	// the post-NEURA-652 Flush loop (which now keeps retrying past
	// individual errors) returns promptly instead of spinning forever.
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	err := q.Flush(ctx)
	cancel()
	if err == nil {
		t.Fatalf("expected Flush to surface upload error, got nil")
	}
	if got := q.pendingCount(); got != 2 {
		t.Fatalf("expected 2 envelopes still buffered after failure, got %d", got)
	}
	if _, ok := store.Get("claude", "/a"); ok {
		t.Fatalf("expected no state.Put after failed upload, but found one")
	}

	// Second flush: clear the persistent error, retry → ships the
	// same events, advances offset.
	sink.mu.Lock()
	sink.errEvery = nil
	sink.mu.Unlock()
	if err := q.Flush(context.Background()); err != nil {
		t.Fatalf("retry Flush: %v", err)
	}
	if got := q.pendingCount(); got != 0 {
		t.Fatalf("expected buffer drained after successful retry, got %d", got)
	}
	gotA, okA := store.Get("claude", "/a")
	if !okA {
		t.Fatalf("expected state for /a after retry, found none")
	}
	if gotA.SyncedOffset != 100 {
		t.Fatalf("expected /a SyncedOffset 100 after retry, got %d", gotA.SyncedOffset)
	}
}

// TestFlushQueue_TickerFlushesPending verifies the time-based
// trigger: even when nothing else nudges the queue, the configured
// FlushInterval drains buffered events. Without this, an idle
// stream of small events would never ship.
func TestFlushQueue_TickerFlushesPending(t *testing.T) {
	sink := &fakeSink{}
	store := newTempStore(t)
	q := newTestQueue(t, flushQueueConfig{
		FlushInterval:     50 * time.Millisecond,
		MaxEventsPerBatch: 1000, // size trigger should NOT fire
	}, sink, store)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go q.Run(ctx)

	q.Push([]eventEnvelope{makeEnvelope("claude", "/a", 1, 100, 100, "s1", "k1")})

	// Wait up to ~5x the flush interval for the tick to land.
	deadline := time.After(500 * time.Millisecond)
	for {
		if sink.callCount() > 0 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("ticker did not flush pending events within 500ms")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// TestFlushQueue_FlushDrainsOnShutdown verifies the explicit
// shutdown path: Flush() called by the daemon during shutdown
// drains all pending events synchronously, so a clean stop
// doesn't silently discard the in-memory tail.
func TestFlushQueue_FlushDrainsOnShutdown(t *testing.T) {
	sink := &fakeSink{}
	store := newTempStore(t)
	q := newTestQueue(t, flushQueueConfig{FlushInterval: time.Hour}, sink, store)

	q.Push([]eventEnvelope{
		makeEnvelope("claude", "/a", 1, 100, 50, "s1", "k1"),
		makeEnvelope("claude", "/a", 1, 100, 100, "s1", "k2"),
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := q.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if got := q.pendingCount(); got != 0 {
		t.Fatalf("expected 0 pending after Flush, got %d", got)
	}
	if got := sink.callCount(); got != 1 {
		t.Fatalf("expected 1 upload call, got %d", got)
	}
}

// TestFlushQueue_FIFOOrderingAcrossPushes verifies the queue
// preserves rough parse-order: a later Push doesn't jump ahead of
// an earlier one even when both fit in the same batch. The drain
// pops from the front of the buffer so events ship in the order
// they were observed.
func TestFlushQueue_FIFOOrderingAcrossPushes(t *testing.T) {
	sink := &fakeSink{}
	store := newTempStore(t)
	q := newTestQueue(t, flushQueueConfig{FlushInterval: time.Hour}, sink, store)

	q.Push([]eventEnvelope{makeEnvelope("claude", "/a", 1, 100, 50, "s1", "early")})
	q.Push([]eventEnvelope{makeEnvelope("claude", "/b", 2, 100, 60, "s2", "middle")})
	q.Push([]eventEnvelope{makeEnvelope("claude", "/c", 3, 100, 70, "s3", "late")})

	if err := q.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	shipped := sink.allEvents()
	if len(shipped) != 3 {
		t.Fatalf("expected 3 events shipped, got %d", len(shipped))
	}
	wantOrder := []string{"early", "middle", "late"}
	for i, want := range wantOrder {
		if shipped[i].IdempotencyKey != want {
			t.Fatalf("event %d: expected key %q, got %q", i, want, shipped[i].IdempotencyKey)
		}
	}
}

// TestFlushQueue_DeviceIDIsFreshOnEachShip verifies the queue
// re-reads the device_id on every ship. The accessor is a closure
// over an atomic pointer in production; this test simulates the
// device registration completing AFTER the first Push by swapping
// the accessor's return value mid-test.
func TestFlushQueue_DeviceIDIsFreshOnEachShip(t *testing.T) {
	sink := &fakeSink{}
	store := newTempStore(t)
	var deviceMu sync.Mutex
	deviceID := ""
	q := newFlushQueue(
		flushQueueConfig{FlushInterval: time.Hour},
		sink,
		store,
		func() string {
			deviceMu.Lock()
			defer deviceMu.Unlock()
			return deviceID
		},
		silentLogger(),
	)

	q.Push([]eventEnvelope{makeEnvelope("claude", "/a", 1, 100, 100, "s1", "k1")})
	if err := q.Flush(context.Background()); err != nil {
		t.Fatalf("first Flush: %v", err)
	}

	// Now "register" the device and push again.
	deviceMu.Lock()
	deviceID = "device-abc"
	deviceMu.Unlock()

	q.Push([]eventEnvelope{makeEnvelope("claude", "/a", 1, 100, 200, "s1", "k2")})
	if err := q.Flush(context.Background()); err != nil {
		t.Fatalf("second Flush: %v", err)
	}

	sink.mu.Lock()
	defer sink.mu.Unlock()
	if len(sink.calls) != 2 {
		t.Fatalf("expected 2 calls, got %d", len(sink.calls))
	}
	if sink.calls[0].DeviceID != "" {
		t.Fatalf("expected first call DeviceID empty, got %q", sink.calls[0].DeviceID)
	}
	if sink.calls[1].DeviceID != "device-abc" {
		t.Fatalf("expected second call DeviceID 'device-abc', got %q", sink.calls[1].DeviceID)
	}
}

// TestFlushQueue_DoesNotRegressFileOffset verifies the
// monotonicity guard: if the store already holds a higher
// SyncedOffset for a file than the batch reports, the queue
// leaves it alone. Defends against a slow-flushing batch
// over-writing a fresher offset from a concurrent shipRange.
func TestFlushQueue_DoesNotRegressFileOffset(t *testing.T) {
	sink := &fakeSink{}
	store := newTempStore(t)
	store.Put(state.FileState{
		Source:       "claude",
		Path:         "/a",
		Inode:        1,
		SyncedOffset: 999,
		Size:         1000,
		LastSyncedAt: time.Now().UTC(),
	})

	q := newTestQueue(t, flushQueueConfig{FlushInterval: time.Hour}, sink, store)
	q.Push([]eventEnvelope{makeEnvelope("claude", "/a", 1, 1000, 500, "s1", "k1")})

	if err := q.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	got, _ := store.Get("claude", "/a")
	if got.SyncedOffset != 999 {
		t.Fatalf("expected SyncedOffset to remain at 999 (no regression), got %d", got.SyncedOffset)
	}
}

// -----------------------------------------------------------------------
// NEURA-652 review-feedback regression tests
// -----------------------------------------------------------------------

// TestFlushQueue_DropsWhenEventCountCapReached locks in the
// MaxBufferedEvents all-or-nothing contract (NEURA-655): a Push that
// would only partially fit under the cap is dropped ENTIRELY, not
// fractionally appended. The file's on-disk SyncedOffset is untouched
// — the watcher re-parses on next tick. A subsequent Push that fits
// entirely under the (still-available) headroom succeeds.
//
// Pre-NEURA-655 the queue dropped a SUBSET of the partial Push while
// keeping the rest. Since shipRange stamps the same EndOffset across
// every envelope in one Push, shipping the surviving subset advanced
// state.SyncedOffset past the dropped envelopes' bytes — losing them.
func TestFlushQueue_DropsWhenEventCountCapReached(t *testing.T) {
	sink := &fakeSink{}
	sink.errEvery = errors.New("server down") // keep the buffer full

	store := newTempStore(t)
	q := newTestQueue(t, flushQueueConfig{
		FlushInterval:     50 * time.Millisecond,
		MaxBufferedEvents: 5,
		MaxBufferedBytes:  1 << 30, // unbounded for this test
	}, sink, store)

	// Push 3 — under the cap. All retained.
	q.Push([]eventEnvelope{
		makeEnvelope("claude", "/f", 1, 100, 10, "s", "k1"),
		makeEnvelope("claude", "/f", 1, 100, 20, "s", "k2"),
		makeEnvelope("claude", "/f", 1, 100, 30, "s", "k3"),
	})
	if got := q.pendingCount(); got != 3 {
		t.Fatalf("after first Push: pending=%d want 3", got)
	}

	// Push 4 more — only 2 of them would fit under the cap. With the
	// all-or-nothing semantics the entire incoming Push is dropped:
	// pending stays at 3.
	q.Push([]eventEnvelope{
		makeEnvelope("claude", "/f", 1, 100, 40, "s", "k4"),
		makeEnvelope("claude", "/f", 1, 100, 50, "s", "k5"),
		makeEnvelope("claude", "/f", 1, 100, 60, "s", "k6"),
		makeEnvelope("claude", "/f", 1, 100, 70, "s", "k7"),
	})
	if got := q.pendingCount(); got != 3 {
		t.Fatalf("after partial-fit Push: pending=%d want 3 (whole batch dropped)", got)
	}

	// Push 2 more — these fit entirely under the remaining headroom
	// (3 buffered + 2 incoming = 5 cap). All-or-nothing succeeds.
	q.Push([]eventEnvelope{
		makeEnvelope("claude", "/f", 1, 100, 80, "s", "k8"),
		makeEnvelope("claude", "/f", 1, 100, 90, "s", "k9"),
	})
	if got := q.pendingCount(); got != 5 {
		t.Fatalf("after fitting Push: pending=%d want 5", got)
	}
}

// TestFlushQueue_DropsWhenByteCapReached locks in the
// MaxBufferedBytes all-or-nothing contract (NEURA-655). Pathological
// large payloads (a 10 MiB tool_result) blow past a byte budget faster
// than the event-count budget; both caps must drop the whole incoming
// Push atomically, not a subset of envelopes.
func TestFlushQueue_DropsWhenByteCapReached(t *testing.T) {
	sink := &fakeSink{}
	sink.errEvery = errors.New("server down")
	store := newTempStore(t)

	// Use envelopes with hefty payloads to exercise the byte cap.
	bigPayload := make([]byte, 1024) // ~1 KiB per event
	for i := range bigPayload {
		bigPayload[i] = 'x'
	}
	mkBig := func(key string) eventEnvelope {
		env := makeEnvelope("claude", "/f", 1, 100, 10, "s", key)
		env.Event.Payload = bigPayload
		return env
	}

	// Push uses `q.bytes + totalBytes > MaxBufferedBytes` (strict
	// greater-than), so a cap of exactly 3 × per-event-size lets a
	// 3-envelope batch through and rejects any batch that would push
	// the total over.
	const perEvent = 1024 + envelopeOverhead
	q := newTestQueue(t, flushQueueConfig{
		FlushInterval:     50 * time.Millisecond,
		MaxBufferedEvents: 1_000_000, // unbounded by count
		MaxBufferedBytes:  3 * perEvent,
	}, sink, store)

	// First Push of 4 events: 3 would fit but the 4th overshoots, so
	// under all-or-nothing the ENTIRE batch of 4 is dropped.
	q.Push([]eventEnvelope{mkBig("a"), mkBig("b"), mkBig("c"), mkBig("d")})
	if got := q.pendingCount(); got != 0 {
		t.Fatalf("after over-cap Push: pending=%d want 0 (whole batch dropped)", got)
	}

	// Second Push of 3 events fits exactly under the byte cap and is
	// retained atomically.
	q.Push([]eventEnvelope{mkBig("e"), mkBig("f"), mkBig("g")})
	if got := q.pendingCount(); got != 3 {
		t.Fatalf("after fitting Push: pending=%d want 3", got)
	}
}

// TestFlushQueue_AllOrNothingPreservesFileOffsetCorrectness is the
// core NEURA-655 safety test. It proves that when an incoming Push is
// dropped because the buffer is full, the file's on-disk SyncedOffset
// is NOT advanced past the dropped envelopes' byte range.
//
// Setup: one file with two distinct shipRange-style Pushes:
//  1. Push A: envelopes from byte range [0, 100], EndOffset=100. Fits.
//  2. Push B: envelopes from byte range [100, 200], EndOffset=200.
//     The cap is sized so this push does NOT fit and is dropped atomically.
//
// After draining we should see SyncedOffset=100 (A's bytes shipped) and
// NOT 200 (B's bytes never shipped, must be re-parseable on next tick).
//
// Pre-NEURA-655 the buggy per-envelope drop loop could partially append
// Push B, ship a subset, and write SyncedOffset=200 — silently losing
// the dropped envelopes' bytes from [100, 200].
func TestFlushQueue_AllOrNothingPreservesFileOffsetCorrectness(t *testing.T) {
	sink := &fakeSink{}
	store := newTempStore(t)

	// Cap at 3 envelopes. Push A (3 envelopes) fits exactly; Push B
	// (any envelopes added on top) would overflow.
	q := newTestQueue(t, flushQueueConfig{
		FlushInterval:     time.Hour, // we drive draining manually
		MaxEventsPerBatch: 1000,
		MaxBufferedEvents: 3,
		MaxBufferedBytes:  1 << 30,
	}, sink, store)

	// Push A: 3 envelopes covering source bytes [0, 100], all sharing
	// EndOffset=100 (shipRange stamps one offset per Push).
	pushA := []eventEnvelope{
		makeEnvelope("claude", "/f", 1, 200, 100, "s", "a1"),
		makeEnvelope("claude", "/f", 1, 200, 100, "s", "a2"),
		makeEnvelope("claude", "/f", 1, 200, 100, "s", "a3"),
	}
	q.Push(pushA)
	if got := q.pendingCount(); got != 3 {
		t.Fatalf("after Push A: pending=%d want 3", got)
	}

	// Push B: 3 envelopes covering source bytes [100, 200], sharing
	// EndOffset=200. With the buffer already at cap=3, the entire
	// Push B must be dropped atomically.
	pushB := []eventEnvelope{
		makeEnvelope("claude", "/f", 1, 200, 200, "s", "b1"),
		makeEnvelope("claude", "/f", 1, 200, 200, "s", "b2"),
		makeEnvelope("claude", "/f", 1, 200, 200, "s", "b3"),
	}
	q.Push(pushB)
	if got := q.pendingCount(); got != 3 {
		t.Fatalf("after Push B (over cap): pending=%d want 3 (B dropped wholesale)", got)
	}

	// Drain. Push A's envelopes ship; their shared EndOffset (100)
	// is what gets written to state.
	if err := q.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// Sink must have received exactly the 3 envelopes from Push A.
	if got := len(sink.allEvents()); got != 3 {
		t.Fatalf("sink received %d events, want 3 (only Push A should have shipped)", got)
	}
	for _, ev := range sink.allEvents() {
		switch ev.IdempotencyKey {
		case "a1", "a2", "a3":
			// expected
		default:
			t.Fatalf("unexpected shipped event %q — Push B should have been dropped wholesale", ev.IdempotencyKey)
		}
	}

	// The critical assertion: SyncedOffset is exactly 100, NOT 200.
	// If the old per-envelope drop loop had been in play, Push B could
	// have leaked one envelope through, ridden a successful ship, and
	// advanced the offset to 200 — losing the dropped envelopes' bytes.
	got, ok := store.Get("claude", "/f")
	if !ok {
		t.Fatalf("expected state for /f, found none")
	}
	if got.SyncedOffset != 100 {
		t.Fatalf("SyncedOffset=%d want 100 — advancing past dropped envelopes' bytes would lose them on next tick", got.SyncedOffset)
	}
}

// TestFlushQueue_FlushContinuesPastTransientErrors locks in the
// Flush-loop-until-empty-or-deadline contract. Pre-fix the shutdown
// flush aborted on the first error, losing every batch after the
// first failure. The fix: keep retrying drainOnce until the buffer is
// empty or ctx fires.
func TestFlushQueue_FlushContinuesPastTransientErrors(t *testing.T) {
	sink := &fakeSink{}
	store := newTempStore(t)
	q := newTestQueue(t, flushQueueConfig{
		FlushInterval:     1 * time.Hour, // ticker won't fire in this test
		MaxEventsPerBatch: 2,
	}, sink, store)

	// 6 events, 3 batches of 2. First call errors transiently;
	// subsequent calls succeed.
	for i := 0; i < 6; i++ {
		q.Push([]eventEnvelope{
			makeEnvelope("claude", "/f", 1, 100, int64(i+1), "s", "k"+string(rune('a'+i))),
		})
	}
	sink.setErrNext(errors.New("transient 500"))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := q.Flush(ctx)
	if err != nil {
		// Flush may return the last transient error even though it
		// drained — accept either nil or that specific error.
		if err.Error() != "transient 500" {
			t.Fatalf("Flush returned unexpected error: %v", err)
		}
	}
	if got := q.pendingCount(); got != 0 {
		t.Fatalf("expected buffer drained, %d events remaining", got)
	}
	// Expect at least 3 successful ship calls (the 3 batches) plus the
	// initial error attempt that re-buffered. fakeSink only records
	// successful calls.
	if got := sink.callCount(); got < 3 {
		t.Fatalf("expected ≥3 successful ship calls, got %d", got)
	}
}

// TestFlushQueue_FlushHonorsDeadlineUnderSustainedFailure: when every
// ship fails, Flush must eventually return rather than spin past the
// deadline. The events stay in the buffer so the watcher re-parses on
// next daemon start.
func TestFlushQueue_FlushHonorsDeadlineUnderSustainedFailure(t *testing.T) {
	sink := &fakeSink{}
	sink.errEvery = errors.New("server is dead")
	store := newTempStore(t)
	q := newTestQueue(t, flushQueueConfig{}, sink, store)
	q.Push([]eventEnvelope{
		makeEnvelope("claude", "/f", 1, 100, 10, "s", "k1"),
	})

	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := q.Flush(ctx)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected an error when every ship fails before the deadline")
	}
	if elapsed > 1*time.Second {
		t.Errorf("Flush took %v, should have stopped near the 250ms deadline", elapsed)
	}
	if got := q.pendingCount(); got != 1 {
		t.Fatalf("expected envelope retained on failure, pending=%d", got)
	}
}

// TestFlushQueue_PushWaitBlocksUntilSpace: catchup must not skip a
// file when the buffer is full. PushWait retries until drain frees
// room, then the second batch lands.
func TestFlushQueue_PushWaitBlocksUntilSpace(t *testing.T) {
	sink := &fakeSink{}
	store := newTempStore(t)
	q := newTestQueue(t, flushQueueConfig{
		FlushInterval:     time.Hour,
		MaxBufferedEvents: 2,
		MaxBufferedBytes:  1 << 30,
		PushWaitPoll:      5 * time.Millisecond,
	}, sink, store)

	first := []eventEnvelope{
		makeEnvelope("claude", "/a", 1, 100, 50, "s", "a1"),
		makeEnvelope("claude", "/a", 1, 100, 50, "s", "a2"),
	}
	if !q.tryPush(first) {
		t.Fatal("first Push should fit")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- q.PushWait(ctx, []eventEnvelope{
			makeEnvelope("claude", "/b", 2, 100, 80, "s", "b1"),
		})
	}()

	select {
	case err := <-done:
		t.Fatalf("PushWait returned before drain: %v", err)
	case <-time.After(30 * time.Millisecond):
	}

	if err := q.drainOnce(context.Background()); err != nil {
		t.Fatalf("drainOnce: %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("PushWait: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("PushWait did not return after drain freed space")
	}
	if got := q.pendingCount(); got != 1 {
		t.Fatalf("pending=%d want 1 (second file now buffered)", got)
	}
}

// ---------------------------------------------------------------------------
// Stall detection (2026-09-24 devbox-1 incident)
// ---------------------------------------------------------------------------

// healthSnapshot is the decoded shape of health.json, narrowed to the
// fields the stall tests assert on.
type healthSnapshot struct {
	Status         string `json:"status"`
	BufferedEvents int    `json:"buffered_events"`
	FlushFailures  uint64 `json:"flush_failures"`
	LastError      string `json:"last_error"`
	UpdatedAt      string `json:"updated_at"`
}

func readHealth(t *testing.T, path string) healthSnapshot {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read health.json: %v", err)
	}
	var h healthSnapshot
	if err := json.Unmarshal(data, &h); err != nil {
		t.Fatalf("decode health.json (%s): %v", data, err)
	}
	return h
}

// newHealthQueue returns a queue writing health.json into a temp dir,
// along with that path.
func newHealthQueue(t *testing.T, cfg flushQueueConfig, sink batchSink, store stateStore) (*flushQueue, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "health.json")
	cfg.HealthPath = path
	return newTestQueue(t, cfg, sink, store), path
}

// TestFlushQueue_HealthReportsStalledWhenNothingShips is the core
// regression test for the incident: the daemon wedged with a full
// buffer, never attempted another upload, and therefore left
// flush_failures at 0 and status at "ok" for 19 days. A queue holding
// events with no successful flush inside the stall window must report
// "stalled" with an explanatory last_error EVEN when no upload has ever
// failed.
func TestFlushQueue_HealthReportsStalledWhenNothingShips(t *testing.T) {
	sink := &fakeSink{}
	store := newTempStore(t)
	q, healthPath := newHealthQueue(t, flushQueueConfig{
		FlushInterval: time.Hour, // never ticks during the test
		StallAfter:    time.Minute,
	}, sink, store)

	q.Push([]eventEnvelope{makeEnvelope("claude", "/f", 1, 100, 10, "s", "k1")})

	// Nothing has shipped and nothing has failed; the only signal is
	// "events are buffered and the clock keeps running." Rewind the
	// anchor instead of sleeping so the test stays deterministic.
	q.mu.Lock()
	q.startedAt = time.Now().Add(-10 * time.Minute)
	q.mu.Unlock()

	q.writeHealth()
	h := readHealth(t, healthPath)
	if h.Status != "stalled" {
		t.Fatalf("status=%q want %q", h.Status, "stalled")
	}
	if h.FlushFailures != 0 {
		t.Fatalf("flush_failures=%d want 0 (nothing was ever attempted)", h.FlushFailures)
	}
	if h.LastError == "" {
		t.Fatal("last_error must explain the stall, got empty")
	}
	if !strings.Contains(h.LastError, "no successful flush") {
		t.Fatalf("last_error=%q should say why", h.LastError)
	}
	if h.BufferedEvents != 1 {
		t.Fatalf("buffered_events=%d want 1", h.BufferedEvents)
	}
}

// An idle daemon with an empty buffer is healthy no matter how long it
// has been since the last upload — there is nothing to ship.
func TestFlushQueue_HealthStaysOKWhenNothingBuffered(t *testing.T) {
	sink := &fakeSink{}
	store := newTempStore(t)
	q, healthPath := newHealthQueue(t, flushQueueConfig{
		FlushInterval: time.Hour,
		StallAfter:    time.Minute,
	}, sink, store)

	q.mu.Lock()
	q.startedAt = time.Now().Add(-10 * time.Minute)
	q.mu.Unlock()

	q.writeHealth()
	if h := readHealth(t, healthPath); h.Status != "ok" {
		t.Fatalf("status=%q want %q (buffer is empty)", h.Status, "ok")
	}
}

// A failing upload is "degraded" while it is still inside the stall
// window, and escalates to "stalled" once the window is exceeded — the
// escalation is what distinguishes "retrying" from "not getting through".
func TestFlushQueue_HealthEscalatesDegradedToStalled(t *testing.T) {
	sink := &fakeSink{}
	sink.errEvery = errors.New("server down")
	store := newTempStore(t)
	q, healthPath := newHealthQueue(t, flushQueueConfig{
		FlushInterval: time.Hour,
		StallAfter:    time.Minute,
	}, sink, store)

	q.Push([]eventEnvelope{makeEnvelope("claude", "/f", 1, 100, 10, "s", "k1")})
	if err := q.drainOnce(context.Background()); err == nil {
		t.Fatal("drainOnce should have surfaced the sink error")
	}

	h := readHealth(t, healthPath)
	if h.Status != "degraded" {
		t.Fatalf("status=%q want %q right after a failure", h.Status, "degraded")
	}
	if h.FlushFailures != 1 {
		t.Fatalf("flush_failures=%d want 1", h.FlushFailures)
	}

	q.mu.Lock()
	q.startedAt = time.Now().Add(-10 * time.Minute)
	q.mu.Unlock()
	q.writeHealth()

	h = readHealth(t, healthPath)
	if h.Status != "stalled" {
		t.Fatalf("status=%q want %q past the stall window", h.Status, "stalled")
	}
	if !strings.Contains(h.LastError, "server down") {
		t.Fatalf("last_error=%q should still carry the upload error", h.LastError)
	}
}

// Once a batch ships, the stall clock resets and status returns to "ok".
func TestFlushQueue_HealthRecoversAfterSuccessfulShip(t *testing.T) {
	sink := &fakeSink{}
	store := newTempStore(t)
	q, healthPath := newHealthQueue(t, flushQueueConfig{
		FlushInterval: time.Hour,
		StallAfter:    time.Minute,
	}, sink, store)

	q.Push([]eventEnvelope{makeEnvelope("claude", "/f", 1, 100, 10, "s", "k1")})
	q.mu.Lock()
	q.startedAt = time.Now().Add(-10 * time.Minute)
	q.mu.Unlock()
	q.writeHealth()
	if h := readHealth(t, healthPath); h.Status != "stalled" {
		t.Fatalf("precondition: status=%q want stalled", h.Status)
	}

	if err := q.drainOnce(context.Background()); err != nil {
		t.Fatalf("drainOnce: %v", err)
	}
	h := readHealth(t, healthPath)
	if h.Status != "ok" {
		t.Fatalf("status=%q want %q after a successful ship", h.Status, "ok")
	}
	if h.LastError != "" {
		t.Fatalf("last_error=%q want empty after recovery", h.LastError)
	}
}

// StallAfter=0 disables the check entirely (used by tests and by any
// caller that doesn't wire an upload interval).
func TestFlushQueue_HealthStallCheckDisabledWhenZero(t *testing.T) {
	sink := &fakeSink{}
	store := newTempStore(t)
	q, healthPath := newHealthQueue(t, flushQueueConfig{
		FlushInterval: time.Hour,
	}, sink, store)

	q.Push([]eventEnvelope{makeEnvelope("claude", "/f", 1, 100, 10, "s", "k1")})
	q.mu.Lock()
	q.startedAt = time.Now().Add(-10 * time.Minute)
	q.mu.Unlock()
	q.writeHealth()

	if h := readHealth(t, healthPath); h.Status != "ok" {
		t.Fatalf("status=%q want %q when StallAfter is 0", h.Status, "ok")
	}
}

// The drain loop must refresh health.json on every tick even when there
// is nothing to send. A frozen updated_at is then unambiguous: the drain
// goroutine itself is gone. Before this change health.json was only
// written from a drain that had work, so the file silently went stale.
func TestFlushQueue_HealthHeartbeatsOnEmptyTicks(t *testing.T) {
	sink := &fakeSink{}
	store := newTempStore(t)
	q, healthPath := newHealthQueue(t, flushQueueConfig{
		FlushInterval: 10 * time.Millisecond,
		StallAfter:    time.Minute,
	}, sink, store)

	ctx, cancel := context.WithCancel(context.Background())
	go q.Run(ctx)
	defer func() {
		cancel()
		<-q.drainDone
	}()

	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, err := os.Stat(healthPath); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("health.json was never written by an empty tick")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if h := readHealth(t, healthPath); h.Status != "ok" || h.UpdatedAt == "" {
		t.Fatalf("heartbeat snapshot looks wrong: %+v", h)
	}
}

// The queue's fallback caps must be the same numbers the config package
// documents and sizes against the unit's MemoryHigh=. If they drift, a
// daemon constructed without explicit caps silently gets a different
// (possibly cgroup-exceeding) ceiling than the one that was justified.
func TestFlushQueue_DefaultCapsMatchConfigDefaults(t *testing.T) {
	sink := &fakeSink{}
	store := newTempStore(t)
	q := newTestQueue(t, flushQueueConfig{}, sink, store)

	if q.cfg.MaxBufferedBytes != config.DefaultMaxBufferedBytes {
		t.Fatalf("MaxBufferedBytes=%d want %d", q.cfg.MaxBufferedBytes, config.DefaultMaxBufferedBytes)
	}
	if q.cfg.MaxBufferedEvents != config.DefaultMaxBufferedEvents {
		t.Fatalf("MaxBufferedEvents=%d want %d", q.cfg.MaxBufferedEvents, config.DefaultMaxBufferedEvents)
	}
}
