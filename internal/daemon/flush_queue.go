package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/abhirupghosh/code-telemetry/internal/config"
	"github.com/abhirupghosh/code-telemetry/internal/parser"
	"github.com/abhirupghosh/code-telemetry/internal/state"
	"github.com/abhirupghosh/code-telemetry/internal/uploader"
)

// batchSink is the subset of *uploader.Client the flush queue needs.
// Pulled out as an interface so tests can stub the network without
// spinning an httptest server. Production code passes the real
// *uploader.Client.
type batchSink interface {
	UploadEventBatch(ctx context.Context, deviceID string, events []uploader.EventUpload) (uploader.EventBatchResponse, error)
}

// stateStore is the subset of *state.Store the queue needs. Same
// rationale as batchSink — keeps the test surface narrow.
type stateStore interface {
	Put(state.FileState)
	Get(source, path string) (state.FileState, bool)
}

// eventEnvelope wraps a parsed Event with the source-file checkpoint
// metadata we need to advance the on-disk high-watermark AFTER a
// successful batch ship. The queue groups envelopes by (Source, Path)
// at flush time, takes the max EndOffset per group, and writes one
// state.FileState per file. If a batch fails to ship the envelopes
// stay in the buffer (and their EndOffsets do not promote), so the
// next watcher tick re-parses the same byte range — idempotent via
// the parsed events' IdempotencyKey.
type eventEnvelope struct {
	Event parser.Event

	// Source is the sources.Source.Name (e.g. "claude", "codex") —
	// the first half of the state.Store key.
	Source string

	// Path is the on-disk file this event was parsed from — the
	// second half of the state.Store key.
	Path string

	// Inode is the file inode at parse time. Stamped on the
	// state.FileState write so a file-rotation-during-flush is
	// detectable on the next handlePath call (the existing
	// prev.Inode != inode reset block keys off this).
	Inode uint64

	// FileSize is the file's size at parse time. Recorded on the
	// state.FileState write to mirror the pre-refactor contract; the
	// watcher uses size as a coarse "anything new?" signal.
	FileSize int64

	// MtimeUnix is the file mtime at parse time (nanoseconds). Snapshot
	// sidecars use this to detect in-place rewrites of the same size.
	MtimeUnix int64

	// EndOffset is the byte position in Path AFTER the source line
	// this event was parsed from. The queue picks the max EndOffset
	// per (Source, Path) seen in a successfully-shipped batch and
	// persists it as the file's new SyncedOffset.
	EndOffset int64

	// payloadBytes is the marshalled size used for byte-budget
	// accounting. Cached on Push so we don't re-measure on every
	// flush check.
	payloadBytes int
}

// flushQueueConfig holds the tunables the queue exposes. All durations
// have safe positive defaults; zero values fall through to those.
type flushQueueConfig struct {
	// FlushInterval is the ticker cadence. Defaults to 2s.
	FlushInterval time.Duration

	// MaxEventsPerBatch caps the per-request event count. Mirrors
	// Neura's MAX_BATCH_SIZE = 1000. Hitting this triggers an
	// immediate flush.
	MaxEventsPerBatch int

	// MaxBatchBytes caps the per-request payload size (approximate —
	// counted as sum of payload bytes plus a per-event envelope
	// overhead). Hitting this triggers an immediate flush.
	MaxBatchBytes int

	// StallAfter is how long the queue may go without a successful
	// upload, WHILE events are buffered, before health.json flips from
	// "ok" to "stalled". Zero disables the check. The daemon derives it
	// as queueStallFlushMultiplier x config.UploadInterval.
	StallAfter time.Duration

	// MaxBufferedEvents caps the in-memory backlog by count. Enforced
	// atomically per Push: if the incoming batch does not fit entirely
	// under the cap, the ENTIRE batch is dropped (no partial appends).
	// The on-disk SyncedOffset for those files stays where it was, so
	// the next watcher tick re-parses the same byte range and the
	// events get a fresh shot — no permanent loss, just delayed
	// delivery. See Push's docstring for why per-Push atomicity is
	// required (shipRange stamps one EndOffset across the whole batch,
	// so dropping a subset while shipping the rest would advance state
	// past the dropped bytes and lose them). Defaults to
	// config.DefaultMaxBufferedEvents; operators override it with
	// config.json's "max_buffered_events".
	MaxBufferedEvents int

	// MaxBufferedBytes caps the in-memory backlog in bytes (sum of
	// payload sizes plus envelope overhead). Same all-or-nothing
	// per-Push semantics as MaxBufferedEvents. Defaults to
	// config.DefaultMaxBufferedBytes; operators override it with
	// config.json's "max_buffered_bytes".
	//
	// This cap is the daemon's backpressure threshold and it MUST stay
	// below the unit's MemoryHigh= (see the sizing comment on
	// config.DefaultMaxBufferedBytes). If it sits above the cgroup
	// ceiling the kernel throttles the process before the shed path ever
	// runs, and the daemon wedges silently instead of degrading.
	MaxBufferedBytes int

	// MinFlushInterval spaces successful uploads so two hosts sharing
	// one user token stay under Neura's 100 req/min write limiter.
	// 800ms ≈ 75 req/min per host.
	MinFlushInterval time.Duration

	// HealthPath is where the queue writes a JSON snapshot after each
	// flush (queue depth, last error, shipped counts). Empty disables.
	HealthPath string

	// PushWaitPoll is how long PushWait sleeps between retries when
	// the buffer is full. Defaults to 100ms. Tests set this lower.
	PushWaitPoll time.Duration
}

// flushQueue is a single global batch buffer fed by every shipRange
// call and drained by one goroutine. Replaces the old per-shipRange
// upload loop so concurrent watcher events for different files share
// one outbound request stream — which is how the daemon stays under
// Neura's ~10 req/s/user limit during a multi-subagent storm.
type flushQueue struct {
	cfg flushQueueConfig

	sink     batchSink
	store    stateStore
	deviceID func() string
	log      *slog.Logger

	mu    sync.Mutex
	buf   []eventEnvelope
	bytes int

	// droppedSinceWarn / lastDropWarn implement a rate-limited "buffer
	// full, shedding" log line. Without this, a sustained Neura
	// outage would log thousands of identical warnings per second.
	droppedSinceWarn int
	lastDropWarn     time.Time

	// trigger signals the drain goroutine to flush immediately
	// (size/count threshold hit). Buffered length-1 so Push never
	// blocks even if the drain goroutine is mid-ship.
	trigger chan struct{}

	// drainDone is closed by Run when its loop exits, so Flush
	// callers can wait for the drain to wind down on shutdown.
	drainDone chan struct{}

	// lastFlushOK is the last successful UploadEventBatch time. Used to
	// pace catchup under Neura's 100 req/min write limiter and to decide
	// whether the queue has stalled. lastErr is the most recent upload
	// error (nil after a success). shipped / flushFails are cumulative
	// counters surfaced in health.json.
	//
	// All four are guarded by mu: drainOnce runs both from the Run
	// goroutine and from a caller's Flush, so unsynchronised access here
	// is a genuine data race, not just a formality.
	lastFlushOK time.Time
	lastErr     error
	shipped     uint64
	flushFails  uint64

	// startedAt anchors the stall clock before the first successful
	// flush. Without it a daemon that has never shipped anything would
	// measure "time since the zero Time" and report stalled immediately.
	startedAt time.Time

	healthPath string
}

const (
	// queueDefaultFlushInterval is the NEURA-652 default cadence. 2s
	// keeps in-memory residency low (a daemon kill -INT loses at
	// most ~2s of events from each currently-buffering shipRange)
	// while batching hard enough to defang the rate limiter.
	queueDefaultFlushInterval = 2 * time.Second

	// queueMaxEventsPerBatch mirrors Neura's per-request cap. Server
	// returns 422 above this; we chunk client-side rather than risk
	// dropping a fat batch.
	queueMaxEventsPerBatch = 1000

	// queueDefaultMaxBatchBytes is the fallback when the daemon's
	// config doesn't pin MaxBatchBytes. 4 MiB matches the existing
	// shipRange default.
	queueDefaultMaxBatchBytes = 4 * 1024 * 1024

	// queueDefaultMaxBufferedEvents / queueDefaultMaxBufferedBytes bound
	// the in-memory backlog when the daemon config doesn't pin them.
	// Defined in terms of the config package's exported defaults so the
	// two can never drift — the sizing rationale (and its relationship
	// to the unit's MemoryHigh=) lives there.
	queueDefaultMaxBufferedEvents = config.DefaultMaxBufferedEvents
	queueDefaultMaxBufferedBytes  = config.DefaultMaxBufferedBytes

	// queueStallFlushMultiplier is the N in "no successful flush for
	// N x upload_interval while events are buffered means stalled".
	// 12 x the 5s default = a one-minute grace window: long enough to
	// ride out a retry storm or a slow batch, short enough that an
	// operator polling health.json sees a wedge within a minute instead
	// of the 19 days it took on devbox-1.
	queueStallFlushMultiplier = 12

	// queueDefaultStallAfter is the fallback stall window when the
	// caller passes no StallAfter and no usable upload interval.
	queueDefaultStallAfter = 60 * time.Second

	// envelopeOverhead is the rough per-event JSON envelope tax used
	// for byte-budget accounting (key names, quoting, the
	// idempotency_key column, etc). Doesn't need to be exact — the
	// goal is "don't ship a 50 MiB body to a 4 MiB endpoint."
	envelopeOverhead = 256

	// dropWarnThrottle keeps the "buffer full, dropping" warning at a
	// pace that's visible without flooding the journal during a long
	// outage. One log line per second is plenty for operators.
	dropWarnThrottle = 1 * time.Second
)

// newFlushQueue constructs a queue with defaults filled in for any
// zero-valued config field. Does NOT start the drain goroutine —
// callers must launch Run separately.
func newFlushQueue(cfg flushQueueConfig, sink batchSink, store stateStore, deviceID func() string, log *slog.Logger) *flushQueue {
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = queueDefaultFlushInterval
	}
	if cfg.MaxEventsPerBatch <= 0 {
		cfg.MaxEventsPerBatch = queueMaxEventsPerBatch
	}
	if cfg.MaxBatchBytes <= 0 {
		cfg.MaxBatchBytes = queueDefaultMaxBatchBytes
	}
	if cfg.MaxBufferedEvents <= 0 {
		cfg.MaxBufferedEvents = queueDefaultMaxBufferedEvents
	}
	if cfg.MaxBufferedBytes <= 0 {
		cfg.MaxBufferedBytes = queueDefaultMaxBufferedBytes
	}
	if cfg.PushWaitPoll <= 0 {
		cfg.PushWaitPoll = 100 * time.Millisecond
	}
	if cfg.StallAfter < 0 {
		cfg.StallAfter = 0
	}
	if deviceID == nil {
		deviceID = func() string { return "" }
	}
	return &flushQueue{
		cfg:        cfg,
		sink:       sink,
		store:      store,
		deviceID:   deviceID,
		log:        log,
		trigger:    make(chan struct{}, 1),
		drainDone:  make(chan struct{}),
		startedAt:  time.Now(),
		healthPath: cfg.HealthPath,
	}
}

// Push appends envelopes to the buffer ATOMICALLY: either every
// envelope in envs lands in the buffer, or none of them do. If the
// incoming batch would push the buffer past MaxBufferedEvents or
// MaxBufferedBytes, the ENTIRE incoming slice is dropped — no partial
// appends. The on-disk SyncedOffset for the source file is left where
// it was, so the watcher re-parses the same byte range on its next tick
// and the events get another shot once the backlog drains. No permanent
// loss, just delayed delivery.
//
// Why all-or-nothing instead of dropping individual envelopes that
// don't fit: shipRange (in daemon.go) stamps the SAME EndOffset on
// every envelope it produces in one Push call (it doesn't track
// per-line byte offsets cheaply). If we dropped a subset of envs while
// keeping the rest, and the surviving envelopes shipped successfully,
// drainOnce would advance state.SyncedOffset to that shared EndOffset —
// which sits PAST the bytes the dropped envelopes were parsed from.
// Those dropped events would be permanently lost on the next tick
// because the watcher would skip past their byte range. Atomic drop
// keeps the "offset only advances after the server has ALL the bytes
// from that range" invariant intact.
//
// Without any cap a multi-hour Neura outage would grow the buffer
// linearly with parsed events and OOM the daemon. Shed-newest (drop
// the incoming Push rather than evicting from the front of the buffer)
// means events already in transit toward Neura get preserved — the
// older they are, the closer they are to the front of the queue and
// the next successful ship.
//
// If the buffer reaches MaxEventsPerBatch or MaxBatchBytes the drain
// goroutine is signalled to flush immediately; otherwise the next
// ticker tick will pick them up. Returns immediately — never blocks
// on the upload.
func (q *flushQueue) Push(envs []eventEnvelope) {
	_ = q.tryPush(envs)
}

// errPushExceedsBuffer means one Push is larger than the entire buffer
// cap, so waiting cannot help. The caller must split the window.
var errPushExceedsBuffer = errors.New("flush queue: batch larger than buffer cap")

// PushWait retries tryPush until the batch is accepted or ctx is done.
// Catchup uses this: a one-shot walk has no "next watcher tick" to
// re-parse files that were atomically dropped when the buffer was full.
func (q *flushQueue) PushWait(ctx context.Context, envs []eventEnvelope) error {
	if len(envs) == 0 {
		return nil
	}
	totalBytes := 0
	for i := range envs {
		if envs[i].payloadBytes == 0 {
			envs[i].payloadBytes = len(envs[i].Event.Payload) + envelopeOverhead
		}
		totalBytes += envs[i].payloadBytes
	}
	if len(envs) > q.cfg.MaxBufferedEvents || totalBytes > q.cfg.MaxBufferedBytes {
		return errPushExceedsBuffer
	}
	for {
		if q.tryPush(envs) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(q.cfg.PushWaitPoll):
		}
	}
}

// tryPush is the atomic all-or-nothing append. Returns false when the
// incoming slice does not fit and was left out of the buffer.
func (q *flushQueue) tryPush(envs []eventEnvelope) bool {
	if len(envs) == 0 {
		return true
	}

	// Compute the batch's bytes up-front so the cap decision is made
	// against the whole incoming slice, not per-envelope.
	totalBytes := 0
	for i := range envs {
		envs[i].payloadBytes = len(envs[i].Event.Payload) + envelopeOverhead
		totalBytes += envs[i].payloadBytes
	}

	q.mu.Lock()

	dropped := 0
	if len(q.buf)+len(envs) > q.cfg.MaxBufferedEvents ||
		q.bytes+totalBytes > q.cfg.MaxBufferedBytes {
		// Atomic drop: leave q.buf / q.bytes untouched. shipRange's
		// caller will see no offset advance for this byte range and
		// the watcher will re-Push the same envs on its next tick.
		dropped = len(envs)
	} else {
		// Capacity available — append the whole batch.
		for i := range envs {
			q.buf = append(q.buf, envs[i])
			q.bytes += envs[i].payloadBytes
		}
	}

	shouldFlush := len(q.buf) >= q.cfg.MaxEventsPerBatch || q.bytes >= q.cfg.MaxBatchBytes

	var dropWarn bool
	var droppedTotal int
	if dropped > 0 {
		q.droppedSinceWarn += dropped
		if time.Since(q.lastDropWarn) >= dropWarnThrottle {
			dropWarn = true
			droppedTotal = q.droppedSinceWarn
			q.droppedSinceWarn = 0
			q.lastDropWarn = time.Now()
		}
	}
	bufLen := len(q.buf)
	bufBytes := q.bytes
	q.mu.Unlock()

	if dropWarn && q.log != nil {
		q.log.Warn("flush queue full; shedding newest events (events stay re-parseable on next watcher tick)",
			"dropped_since_last_warn", droppedTotal,
			"buf_events", bufLen,
			"buf_bytes", bufBytes,
			"max_events", q.cfg.MaxBufferedEvents,
			"max_bytes", q.cfg.MaxBufferedBytes)
	}
	if shouldFlush {
		q.signalFlush()
	}
	return dropped == 0
}

// signalFlush is a non-blocking send on the trigger channel. The
// buffer is length-1 so concurrent triggers coalesce — the drain
// goroutine only needs to know "flush soon," not "how many threshold
// hits happened since the last drain."
func (q *flushQueue) signalFlush() {
	select {
	case q.trigger <- struct{}{}:
	default:
	}
}

// Run is the drain loop. Exits when ctx is cancelled, after one final
// best-effort flush attempt. Caller is responsible for tracking this
// goroutine via sync.WaitGroup.
func (q *flushQueue) Run(ctx context.Context) {
	defer close(q.drainDone)

	t := time.NewTicker(q.cfg.FlushInterval)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			// Best-effort final drain on shutdown. Bounded by a
			// short detached context so a dead network can't hang
			// daemon exit — Flush() in Run's parent does the
			// longer, deadlined drain.
			fctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = q.drainOnce(fctx)
			cancel()
			return
		case <-t.C:
			_ = q.drainOnce(ctx)
			// Heartbeat: refresh health.json even when the buffer was
			// empty (drainOnce returns early without writing in that
			// case) and even when the last attempt failed. This is what
			// makes a stall observable — a frozen updated_at means the
			// drain loop itself is gone, and a "stalled" status means
			// the loop is alive but nothing is getting through.
			q.writeHealth()
		case <-q.trigger:
			_ = q.drainOnce(ctx)
		}
	}
}

// Flush drains all currently-buffered events synchronously. Used on
// daemon shutdown after ctx cancel — the parent should pass a
// deadlined context so a wedged network can't block exit.
//
// Continues draining across batch-level failures until either (a) the
// buffer is empty or (b) ctx is done. A flapping 5xx no longer aborts
// the whole shutdown drain after one batch — subsequent batches keep
// trying until the deadline. The on-disk SyncedOffset for any
// envelopes left in the buffer at deadline has NOT advanced (drainOnce
// re-buffers them on failure), so the watcher re-parses the same
// ranges on next daemon start and the idempotency_key dedup absorbs
// the replay. No permanent loss.
//
// Returns the last upload error seen, or ctx.Err() if the deadline
// fired before the buffer drained, or nil if everything shipped.
func (q *flushQueue) Flush(ctx context.Context) error {
	var lastErr error
	for {
		if err := ctx.Err(); err != nil {
			if lastErr != nil {
				return lastErr
			}
			return err
		}
		q.mu.Lock()
		empty := len(q.buf) == 0
		q.mu.Unlock()
		if empty {
			return nil
		}
		if err := q.drainOnce(ctx); err != nil {
			lastErr = err
			// Don't tight-loop on a hard failure (e.g. server is
			// 500ing every batch). Pause briefly so ctx-cancel has
			// a chance to fire and so we don't burn the deadline on
			// retries that will fail the same way. The pause is
			// itself ctx-aware so a healthy completion is prompt.
			select {
			case <-ctx.Done():
				return lastErr
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
}

// drainOnce pops up to one batch's worth of envelopes off the front of
// the buffer (FIFO so events ship in roughly parse order), ships them,
// and on success advances the file-offset checkpoint for every
// (Source, Path) it just shipped. On failure the envelopes are pushed
// back to the front of the buffer so the next tick retries them — the
// file's SyncedOffset on disk has NOT been advanced, so even a daemon
// crash leaves the byte range re-parseable.
func (q *flushQueue) drainOnce(ctx context.Context) error {
	q.mu.Lock()
	if len(q.buf) == 0 {
		q.mu.Unlock()
		return nil
	}
	// Slice off up to one batch's worth from the front. Budget by
	// both event count and byte size — whichever fires first.
	cut := 0
	bytes := 0
	for i := range q.buf {
		if cut >= q.cfg.MaxEventsPerBatch {
			break
		}
		// Always include at least one event so a single oversized
		// payload still makes progress rather than wedging the queue.
		if cut > 0 && bytes+q.buf[i].payloadBytes > q.cfg.MaxBatchBytes {
			break
		}
		bytes += q.buf[i].payloadBytes
		cut++
	}
	batch := q.buf[:cut:cut]
	q.buf = q.buf[cut:]
	q.bytes -= bytes
	if q.bytes < 0 {
		q.bytes = 0
	}
	q.mu.Unlock()

	uploads := make([]uploader.EventUpload, len(batch))
	for i, env := range batch {
		uploads[i] = uploader.EventUpload{
			ExternalSessionID: env.Event.ExternalSessionID,
			Tool:              string(env.Event.Tool),
			Type:              string(env.Event.Type),
			OccurredAt:        env.Event.OccurredAt,
			IdempotencyKey:    env.Event.IdempotencyKey,
			Payload:           env.Event.Payload,
		}
	}

	q.mu.Lock()
	lastOK := q.lastFlushOK
	q.mu.Unlock()
	if wait := q.cfg.MinFlushInterval - time.Since(lastOK); wait > 0 && !lastOK.IsZero() {
		select {
		case <-ctx.Done():
			q.mu.Lock()
			q.buf = append(batch, q.buf...)
			q.bytes += bytes
			q.mu.Unlock()
			return ctx.Err()
		case <-time.After(wait):
		}
	}

	resp, err := q.sink.UploadEventBatch(ctx, q.deviceID(), uploads)
	if err != nil {
		// Push the batch back onto the front of the buffer so the
		// next drain attempt retries it. The on-disk SyncedOffset
		// has NOT advanced, so a daemon crash here is safe: the
		// watcher re-parses the same byte range on next startup
		// and the idempotency_key dedup absorbs any double-ship.
		q.mu.Lock()
		q.buf = append(batch, q.buf...)
		q.bytes += bytes
		q.flushFails++
		q.lastErr = err
		q.mu.Unlock()
		q.writeHealth()
		if q.log != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			q.log.Warn("flush queue ship failed; events stay buffered for retry",
				"err", err, "batch_size", len(batch))
		}
		return err
	}

	// Ship succeeded — promote each (Source, Path) to its max
	// EndOffset seen in this batch. If two events from the same
	// file rode the same batch only the later one's offset wins
	// (it's strictly greater, so it covers the earlier one).
	type checkpoint struct {
		source    string
		path      string
		inode     uint64
		fileSize  int64
		endOffset int64
		mtime     int64
	}
	maxByFile := map[string]checkpoint{}
	for _, env := range batch {
		k := env.Source + "|" + env.Path
		c, ok := maxByFile[k]
		if !ok || env.EndOffset > c.endOffset {
			maxByFile[k] = checkpoint{
				source:    env.Source,
				path:      env.Path,
				inode:     env.Inode,
				fileSize:  env.FileSize,
				endOffset: env.EndOffset,
				mtime:     env.MtimeUnix,
			}
		}
	}
	now := time.Now().UTC()
	for _, c := range maxByFile {
		// Only advance — never regress. If a more recent shipRange
		// already wrote a higher offset (possible if Push order and
		// flush order diverge under contention) leave it alone.
		prev, _ := q.store.Get(c.source, c.path)
		if prev.SyncedOffset >= c.endOffset && prev.MtimeUnix == c.mtime {
			continue
		}
		q.store.Put(state.FileState{
			Source:       c.source,
			Path:         c.path,
			Inode:        c.inode,
			SyncedOffset: c.endOffset,
			Size:         c.fileSize,
			MtimeUnix:    c.mtime,
			LastSyncedAt: now,
		})
	}

	q.mu.Lock()
	q.lastFlushOK = now
	q.lastErr = nil
	q.shipped += uint64(len(batch))
	q.mu.Unlock()
	q.writeHealth()
	if q.log != nil {
		q.log.Info("event batch shipped",
			"accepted", resp.Accepted, "deduped", resp.Deduped,
			"batch_size", len(batch), "files", len(maxByFile),
			"buffered", q.buffered())
	}
	return nil
}

func (q *flushQueue) buffered() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.buf)
}

// writeHealth snapshots the queue into health.json. It is called after
// every drain attempt AND on every drain-loop tick, so the file's
// updated_at doubles as a liveness heartbeat: if it stops advancing, the
// drain goroutine itself is wedged (the devbox-1 failure mode —
// health.json frozen for 19 days while status still read "ok").
//
// Status is one of:
//
//	ok        — nothing buffered, or a flush succeeded recently
//	degraded  — the last upload attempt returned an error
//	stalled   — events are buffered and nothing has shipped for longer
//	            than cfg.StallAfter. This outranks "degraded" because it
//	            is the state that needs an operator: a queue that keeps
//	            failing fast is visible in flush_failures, but a queue
//	            that simply stopped draining (throttled cgroup, wedged
//	            goroutine, dead network with no error surfacing) leaves
//	            flush_failures at 0 and looks healthy.
func (q *flushQueue) writeHealth() {
	if q.healthPath == "" {
		return
	}
	q.mu.Lock()
	bufEvents := len(q.buf)
	bufBytes := q.bytes
	shipped := q.shipped
	flushFails := q.flushFails
	lastFlushOK := q.lastFlushOK
	lastErr := q.lastErr
	since := q.sinceLastFlushLocked()
	q.mu.Unlock()

	status := "ok"
	errStr := ""
	if lastErr != nil {
		status = "degraded"
		errStr = lastErr.Error()
	}
	if q.cfg.StallAfter > 0 && bufEvents > 0 && since > q.cfg.StallAfter {
		status = "stalled"
		errStr = fmt.Sprintf(
			"no successful flush in %s (threshold %s) while %d events (%d bytes) are buffered",
			since.Truncate(time.Second), q.cfg.StallAfter, bufEvents, bufBytes)
		if lastErr != nil {
			errStr += "; last upload error: " + lastErr.Error()
		}
	}

	lastFlushStr := ""
	if !lastFlushOK.IsZero() {
		lastFlushStr = lastFlushOK.UTC().Format(time.RFC3339)
	}
	payload, _ := json.MarshalIndent(map[string]any{
		"status":              status,
		"buffered_events":     bufEvents,
		"buffered_bytes":      bufBytes,
		"max_buffered_events": q.cfg.MaxBufferedEvents,
		"max_buffered_bytes":  q.cfg.MaxBufferedBytes,
		"events_shipped":      shipped,
		"flush_failures":      flushFails,
		"last_flush_ok":       lastFlushStr,
		"last_error":          errStr,
		"updated_at":          time.Now().UTC().Format(time.RFC3339),
	}, "", "  ")
	_ = os.WriteFile(q.healthPath, payload, 0o600)
}

// sinceLastFlushLocked reports how long it has been since the last
// successful upload, falling back to the queue's construction time when
// nothing has shipped yet. Caller must hold q.mu.
func (q *flushQueue) sinceLastFlushLocked() time.Duration {
	anchor := q.lastFlushOK
	if anchor.IsZero() {
		anchor = q.startedAt
	}
	if anchor.IsZero() {
		return 0
	}
	return time.Since(anchor)
}

// pendingCount returns how many envelopes are currently buffered.
// Test-only — production callers don't peek at the buffer.
func (q *flushQueue) pendingCount() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.buf)
}

// Compile-time assertion that *uploader.Client satisfies batchSink.
// Cheap insurance: if uploader.Client's signature drifts (e.g. an
// added required argument) this file fails to build instead of a
// type assertion blowing up at runtime.
var _ batchSink = (*uploader.Client)(nil)
