package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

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
// MaxBufferedEvents shed-newest contract: once the buffer is at the
// cap, further Pushes drop the incoming envelopes (rather than appending
// and growing unbounded). The file's on-disk SyncedOffset is untouched
// — the watcher re-parses on next tick. Pre-fix the queue had no cap
// and a Neura outage would OOM the daemon.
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

	// Push 4 more — only 2 fit under the cap; 2 must be dropped.
	q.Push([]eventEnvelope{
		makeEnvelope("claude", "/f", 1, 100, 40, "s", "k4"),
		makeEnvelope("claude", "/f", 1, 100, 50, "s", "k5"),
		makeEnvelope("claude", "/f", 1, 100, 60, "s", "k6"),
		makeEnvelope("claude", "/f", 1, 100, 70, "s", "k7"),
	})
	if got := q.pendingCount(); got != 5 {
		t.Fatalf("after second Push: pending=%d want 5 (cap)", got)
	}
}

// TestFlushQueue_DropsWhenByteCapReached locks in the
// MaxBufferedBytes shed-newest contract. Pathological large payloads
// (a 10 MiB tool_result) blow past a byte budget faster than the
// event-count budget; both caps must trigger.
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

	// Push uses `q.bytes + payloadBytes > MaxBufferedBytes` (strict
	// greater-than), so the cap that lets EXACTLY 3 events through is
	// 3 × per-event-size. The 4th attempt overshoots and gets dropped.
	const perEvent = 1024 + envelopeOverhead
	q := newTestQueue(t, flushQueueConfig{
		FlushInterval:     50 * time.Millisecond,
		MaxBufferedEvents: 1_000_000, // unbounded by count
		MaxBufferedBytes:  3 * perEvent,
	}, sink, store)

	// 3 events fit, the 4th doesn't fit by bytes.
	q.Push([]eventEnvelope{mkBig("a"), mkBig("b"), mkBig("c"), mkBig("d")})
	if got := q.pendingCount(); got != 3 {
		t.Fatalf("pending=%d want 3 (byte cap drops the 4th)", got)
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
