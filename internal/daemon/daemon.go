package daemon

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/abhirupghosh/code-telemetry/internal/conductor"
	"github.com/abhirupghosh/code-telemetry/internal/config"
	"github.com/abhirupghosh/code-telemetry/internal/cwdresolver"
	"github.com/abhirupghosh/code-telemetry/internal/parser"
	"github.com/abhirupghosh/code-telemetry/internal/sources"
	"github.com/abhirupghosh/code-telemetry/internal/sqltailer"
	"github.com/abhirupghosh/code-telemetry/internal/state"
	"github.com/abhirupghosh/code-telemetry/internal/uploader"
	"github.com/abhirupghosh/code-telemetry/internal/version"
	"github.com/abhirupghosh/code-telemetry/internal/watcher"
)

type Daemon struct {
	cfg      *config.Config
	log      *slog.Logger
	store    *state.Store
	up       *uploader.Client
	sources  []sources.Source
	srcByDir map[string]sources.Source
	resolver *cwdresolver.Resolver
	conduct  *conductor.Reader

	// deviceID is the canonical Neura device_id stamped on every event
	// batch. Empty until RegisterDevice succeeds; the server still
	// accepts batches without it (sessions just don't get linked back
	// to a device row). Atomic so the register-goroutine and the
	// event-shipping goroutine can read/write concurrently.
	deviceID atomic.Pointer[string]

	flushOnce sync.Once
	// wg tracks background goroutines launched in Run (cwd resolver,
	// conductor reader, device-register loop). Run waits on this — with
	// a bounded deadline — on shutdown so the daemon doesn't return
	// while those readers are still touching their state files or
	// uploader.
	wg sync.WaitGroup
}

// deviceRegisterInterval is how often we re-register with Neura. The
// server treats the call as both registration and heartbeat, so this
// also keeps telemetry_devices.last_seen_at fresh. 5 minutes matches
// the daemon's broader 5-minute upload cadence.
const deviceRegisterInterval = 5 * time.Minute

// inodeOfFn is a thin test seam over inodeOf so tests can simulate
// platforms where Sys() doesn't return *syscall.Stat_t (overlayfs,
// some NFS configs, future non-Linux backends). Production callers
// must not reassign it outside tests.
var inodeOfFn = inodeOf

// shutdownGoroutineDeadline bounds how long Run waits for background
// goroutines (resolver, conductor) to finish after ctx cancel. A stuck
// reader must not block daemon shutdown forever.
const shutdownGoroutineDeadline = 5 * time.Second

// runExtraGoroutines is nil in production. Tests can set it to inject
// additional goroutines into d.wg (e.g. to verify Run waits on shutdown)
// without forcing concrete resolver/conductor types to become interfaces.
var runExtraGoroutines func(d *Daemon, ctx context.Context)

func New(cfg *config.Config, log *slog.Logger) (*Daemon, error) {
	store, err := state.Open(cfg.StatePath)
	if err != nil {
		return nil, err
	}
	srcs := buildSources(cfg)
	byDir := map[string]sources.Source{}
	for _, s := range srcs {
		byDir[s.Root] = s
	}
	up := uploader.New(cfg.NeuraBaseURL, cfg.APIKey, cfg.HTTPTimeout)

	d := &Daemon{
		cfg:      cfg,
		log:      log,
		store:    store,
		up:       up,
		sources:  srcs,
		srcByDir: byDir,
	}
	if cfg.CwdResolver.Enabled {
		resolver, err := buildResolver(cfg, log, up, srcs)
		if err != nil {
			return nil, err
		}
		d.resolver = resolver
	}
	// Conductor reader is allocated unconditionally when enabled; the
	// reader itself auto-detects whether the DB is actually present
	// and returns from Start cleanly on non-macOS hosts. This keeps
	// the daemon wiring identical on every platform.
	if cfg.Conductor.Enabled {
		reader, err := buildConductorReader(cfg, log, up)
		if err != nil {
			return nil, err
		}
		d.conduct = reader
	}
	return d, nil
}

// buildSources assembles the source list from config. Extra (top-level)
// history files come from cfg.ExtraSources rather than being hardcoded,
// so test deploys can scope down what gets shipped. Disabled=true or an
// empty path means skip that single file.
func buildSources(cfg *config.Config) []sources.Source {
	extras := cfg.ExtraSources
	var claudeFiles, codexFiles []string
	if !extras.Disabled {
		if extras.ClaudeHistoryPath != "" {
			claudeFiles = append(claudeFiles, extras.ClaudeHistoryPath)
		}
		if extras.CodexHistoryPath != "" {
			codexFiles = append(codexFiles, extras.CodexHistoryPath)
		}
		if extras.CodexSessionIndexPath != "" {
			codexFiles = append(codexFiles, extras.CodexSessionIndexPath)
		}
	}
	return []sources.Source{
		{Name: "claude", Root: cfg.ClaudeRoot, Files: claudeFiles},
		{Name: "codex", Root: cfg.CodexRoot, Files: codexFiles},
	}
}

func buildConductorReader(cfg *config.Config, log *slog.Logger, up *uploader.Client) (*conductor.Reader, error) {
	statePath := cfg.Conductor.StatePath
	if statePath == "" {
		statePath = filepath.Join(filepath.Dir(cfg.StatePath), "conductor.json")
	}
	poll := time.Duration(cfg.Conductor.PollMinutes) * time.Minute
	return conductor.New(conductor.Config{
		Enabled:                 true,
		DBPath:                  cfg.Conductor.DBPath,
		PollInterval:            poll,
		StatePath:               statePath,
		Uploader:                up,
		Logger:                  log,
		UploadEnabled:           cfg.Conductor.UploadEnabled,
		IncludeAttachmentCount:  cfg.Conductor.IncludeAttachments,
		IncludeDiffCommentCount: cfg.Conductor.IncludeDiffComments,
	})
}

func buildResolver(cfg *config.Config, log *slog.Logger, up *uploader.Client, srcs []sources.Source) (*cwdresolver.Resolver, error) {
	roots := make([]string, 0, len(srcs))
	for _, s := range srcs {
		if s.Root != "" {
			roots = append(roots, s.Root)
		}
	}
	statePath := cfg.CwdResolver.StatePath
	if statePath == "" {
		statePath = filepath.Join(filepath.Dir(cfg.StatePath), "cwd-context.json")
	}
	return cwdresolver.New(cwdresolver.Config{
		StatePath:       statePath,
		TTL:             time.Duration(cfg.CwdResolver.TTLHours) * time.Hour,
		BackfillEvery:   time.Duration(cfg.CwdResolver.BackfillMinutes) * time.Minute,
		GitTimeout:      time.Duration(cfg.CwdResolver.GitTimeoutS) * time.Second,
		UploadEnabled:   cfg.CwdResolver.UploadEnabled,
		Uploader:        up,
		Logger:          log,
		TranscriptRoots: roots,
	})
}

func (d *Daemon) Run(ctx context.Context) error {
	var roots []string
	var files []string
	for _, s := range d.sources {
		if s.Root != "" {
			if _, err := os.Stat(s.Root); err == nil {
				roots = append(roots, s.Root)
			} else {
				d.log.Info("source root missing, skipping", "name", s.Name, "root", s.Root)
			}
		}
		for _, f := range s.Files {
			if _, err := os.Stat(filepath.Dir(f)); err == nil {
				files = append(files, f)
			}
		}
	}
	if len(roots) == 0 && len(files) == 0 {
		return errors.New("no source roots present on this machine")
	}

	w, err := watcher.New(d.log, roots, files)
	if err != nil {
		return err
	}
	defer w.Close()

	// Register with Neura up front (best-effort), then keep heartbeating.
	// Empty deviceID is fine on failure — UploadEventBatch sends an empty
	// device_id which the server tolerates.
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		d.runDeviceRegister(ctx)
	}()

	if d.resolver != nil {
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			if err := d.resolver.Start(ctx); err != nil {
				d.log.Warn("cwd resolver exited", "err", err)
			}
		}()
	}
	if d.conduct != nil {
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			if err := d.conduct.Start(ctx); err != nil {
				d.log.Warn("conductor reader exited", "err", err)
			}
		}()
	}

	// Test seam: lets tests inject extra goroutines into d.wg so they can
	// assert Run's shutdown wait behaviour without constructing a real
	// cwdresolver/conductor (both of which are concrete types and would
	// otherwise require cross-package interface refactors to mock).
	if runExtraGoroutines != nil {
		runExtraGoroutines(d, ctx)
	}

	// Run catchup BEFORE starting the watcher. If the watcher were started
	// first, fsnotify events from in-flight writes would queue into the
	// 1024-slot w.out channel while catchup is doing synchronous handlePath
	// walks. On a busy machine that buffer can fill, the fsnotify goroutine
	// then blocks, and the kernel silently coalesces further events — losing
	// transcript bytes. Walking first means catchup observes whatever's on
	// disk at startup, then the watcher takes over with an empty queue and
	// picks up subsequent growth via the file size delta in handlePath.
	d.catchup(ctx)

	if err := w.Start(); err != nil {
		return err
	}

	flushTicker := time.NewTicker(5 * time.Second)
	defer flushTicker.Stop()

	tailers := d.openSQLTailers()
	for _, t := range tailers {
		defer t.Close()
	}

	sqlInterval := d.cfg.SnapshotInterval
	if sqlInterval <= 0 {
		sqlInterval = 60 * time.Second
	}
	sqlTicker := time.NewTicker(sqlInterval)
	defer sqlTicker.Stop()
	go d.runSQLTailers(ctx, tailers) // initial sync on startup

	for {
		select {
		case <-ctx.Done():
			d.flushOnce.Do(func() {
				if err := d.store.Flush(); err != nil {
					d.log.Warn("state flush failed", "err", err)
				}
				if d.resolver != nil {
					fctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					if err := d.resolver.Flush(fctx); err != nil {
						d.log.Warn("cwd resolver flush failed", "err", err)
					}
					cancel()
				}
				if d.conduct != nil {
					fctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					if err := d.conduct.Flush(fctx); err != nil {
						d.log.Warn("conductor reader flush failed", "err", err)
					}
					cancel()
				}
			})
			// Wait for background goroutines (resolver, conductor) to exit
			// before returning. Bounded by shutdownGoroutineDeadline so a
			// stuck reader can't hang shutdown forever — a leaked goroutine
			// is preferable to a wedged daemon process during systemd stop.
			done := make(chan struct{})
			go func() {
				d.wg.Wait()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(shutdownGoroutineDeadline):
				d.log.Warn("background goroutines did not exit before deadline",
					"deadline", shutdownGoroutineDeadline)
			}
			return nil
		case <-flushTicker.C:
			if err := d.store.Flush(); err != nil {
				d.log.Warn("state flush failed", "err", err)
			}
		case <-sqlTicker.C:
			go d.runSQLTailers(ctx, tailers)
		case path, ok := <-w.Events():
			if !ok {
				return nil
			}
			d.handlePath(ctx, path)
		}
	}
}

func (d *Daemon) sourceFor(path string) (sources.Source, bool) {
	for _, s := range d.sources {
		if s.Owns(path) {
			return s, true
		}
	}
	return sources.Source{}, false
}

func (d *Daemon) catchup(ctx context.Context) {
	for _, s := range d.sources {
		paths, err := s.Walk()
		if err != nil {
			d.log.Warn("walk failed", "source", s.Name, "err", err)
			continue
		}
		d.log.Info("catchup scan", "source", s.Name, "files", len(paths))
		for _, p := range paths {
			if ctx.Err() != nil {
				return
			}
			d.handlePath(ctx, p)
		}
	}
}

func (d *Daemon) handlePath(ctx context.Context, path string) {
	src, ok := d.sourceFor(path)
	if !ok {
		return
	}

	info, err := os.Stat(path)
	if err != nil {
		return
	}
	inode := inodeOfFn(info)
	size := info.Size()

	prev, _ := d.store.Get(src.Name, path)
	// Non-POSIX filesystems (overlayfs in some container setups, certain
	// NFSv3 configurations) leave inode == 0 because Sys() isn't a
	// *syscall.Stat_t we can read. Without an inode we cannot tell a
	// rotated/replaced file apart from the original, so the safest
	// behaviour is to discard any prior offset and re-ship from byte 0.
	// We'd rather pay duplicate-shipment cost than silently skip bytes
	// after a rotation we couldn't detect. Logged once-per-call so this
	// shows up in support tickets but doesn't flood production logs.
	if inode == 0 {
		if prev.SyncedOffset != 0 || prev.Inode != 0 {
			d.log.Warn("inode unavailable, resetting resume state",
				"path", path, "prev_offset", prev.SyncedOffset)
		}
		prev = state.FileState{}
	} else if prev.Inode != 0 && prev.Inode != inode {
		prev = state.FileState{}
	}
	// Tail truncation: the file shrank below our last synced offset
	// (in-place truncation, e.g. `: > file` or app-side log rotation
	// that reuses the same inode). The pre-fix code returned early here
	// because the `prev.SyncedOffset >= size` guard caught both "no new
	// bytes" and "file shrank" cases, missing the latter entirely. Reset
	// the offset and continue with normal handling so the new contents
	// are re-shipped from byte 0.
	if size < prev.SyncedOffset {
		d.log.Warn("file truncated, resetting offset",
			"path", path, "prev_offset", prev.SyncedOffset, "new_size", size)
		prev.SyncedOffset = 0
	}
	if prev.SyncedOffset >= size {
		return
	}

	shipped, err := d.shipRange(ctx, src, path, prev.SyncedOffset, size)
	if err != nil {
		d.log.Warn("ship failed", "path", path, "err", err)
	}
	if shipped <= prev.SyncedOffset {
		return
	}
	d.store.Put(state.FileState{
		Source:       src.Name,
		Path:         path,
		Inode:        inode,
		SyncedOffset: shipped,
		Size:         size,
		LastSyncedAt: time.Now().UTC(),
	})
}

// shipRange reads [start, end) of path, parses each JSONL line into the
// canonical Event shape, batches up to MaxBatchBytes worth, and POSTs to
// /api/telemetry/events. Returns the new synced offset — never past the
// last newline in the file, so trailing partial writes are re-read next
// time.
//
// Parse errors are logged but do not abort the batch: one bad line
// shouldn't black-hole the rest of a transcript.
func (d *Daemon) shipRange(ctx context.Context, src sources.Source, path string, start, end int64) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return start, err
	}
	defer f.Close()
	if _, err := f.Seek(start, io.SeekStart); err != nil {
		return start, err
	}

	buf := make([]byte, end-start)
	n, err := io.ReadFull(f, buf)
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {
		return start, err
	}
	buf = buf[:n]

	cut := bytes.LastIndexByte(buf, '\n')
	if cut < 0 {
		return start, nil
	}
	buf = buf[:cut+1]

	// Hand the freshly-read bytes to the cwd resolver before we ship —
	// this is the inline trigger that catches cwds while their dirs are
	// still likely to exist on disk. Even though the resolver no longer
	// uploads (server endpoint pending), the local state file still
	// powers future server-side enrichment when NEURA-646 lands.
	if d.resolver != nil {
		d.resolver.Observe(buf)
	}

	tool, ok := toolFromSourceName(src.Name)
	if !ok {
		// Non-transcript source (e.g. codex-sqlite); shipRange isn't
		// the right path. Caller shouldn't have routed here, but
		// guard rather than fan out a bogus tool to the server.
		return start + int64(len(buf)), nil
	}
	sessionID := src.SessionID(path)
	events, perr := parser.Parse(tool, sessionID, buf)
	scannerFailed := false
	for _, e := range perr {
		d.log.Warn("transcript parse error", "tool", e.Tool, "source", e.Source, "reason", e.Reason)
		if e.IsScannerError() {
			scannerFailed = true
		}
	}
	if scannerFailed {
		// A scanner error means we may have lost bytes past the failure
		// point in this window. The file offset MUST NOT advance: the
		// giant line plus the next-newline tail would be silently
		// skipped on the next read otherwise. Leave any events the
		// scanner did emit before the failure unshipped here — they'll
		// be re-parsed when we re-read the same window next tick. The
		// idempotency_key on the server dedups the replay.
		d.log.Warn("scanner error in window; refusing to advance file offset",
			"path", path, "start", start, "end", end)
		return start, nil
	}
	if len(events) == 0 {
		return start + int64(len(buf)), nil
	}

	devicePtr := d.deviceID.Load()
	var deviceID string
	if devicePtr != nil {
		deviceID = *devicePtr
	}

	// Batch events up to MaxBatchBytes-worth of payload bytes per
	// request. Approximate sizing using payload byte length plus a
	// small per-event envelope overhead — exactness doesn't matter,
	// only "don't ship a 50MB body to a 4MB endpoint."
	const envelopeOverhead = 256
	batchLimit := d.cfg.MaxBatchBytes
	if batchLimit <= 0 {
		batchLimit = 4 * 1024 * 1024
	}
	// Hard cap on events per request — matches Neura's
	// MAX_BATCH_SIZE = 1000 in api_telemetry.py. Hitting this returns
	// 422 from the server, which the daemon would treat as permanent
	// and lose the whole batch. Easier to chunk client-side.
	const maxEventsPerBatch = 1000

	// Inter-batch gap to keep a single laptop's catchup from thunder-
	// herding Neura's rate limiter. Server allows ~10 req/s/user; we
	// pace at slightly under that. Without this, the first run after
	// install can blow through 200+ batches in 20s and earn a sustained
	// 429-storm for the rest of the catchup. Steady-state traffic
	// (5-min poll on the watcher loop) is well under the limit.
	const interBatchDelay = 150 * time.Millisecond

	var (
		batch []uploader.EventUpload
		size  int
	)
	first := true
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if !first {
			// Pace successive batches so a single laptop's catchup
			// doesn't lock itself out of Neura on the very first run.
			// Respects ctx cancellation so shutdown stays prompt.
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(interBatchDelay):
			}
		}
		first = false
		resp, err := d.up.UploadEventBatch(ctx, deviceID, batch)
		if err != nil {
			return err
		}
		d.log.Info("event batch shipped",
			"tool", tool, "session", sessionID,
			"accepted", resp.Accepted, "deduped", resp.Deduped,
			"batch_size", len(batch))
		batch = batch[:0]
		size = 0
		return nil
	}

	for _, ev := range events {
		up := uploader.EventUpload{
			ExternalSessionID: ev.ExternalSessionID,
			Tool:              string(ev.Tool),
			Type:              string(ev.Type),
			OccurredAt:        ev.OccurredAt,
			IdempotencyKey:    ev.IdempotencyKey,
			Payload:           ev.Payload,
		}
		evSize := len(up.Payload) + envelopeOverhead
		if len(batch) > 0 && (size+evSize > batchLimit || len(batch) >= maxEventsPerBatch) {
			if err := flush(); err != nil {
				return start, err
			}
		}
		batch = append(batch, up)
		size += evSize
	}
	if err := flush(); err != nil {
		return start, err
	}

	return start + int64(len(buf)), nil
}

// toolFromSourceName maps the daemon's source name to the parser's Tool
// enum. Returns false for sources that aren't JSONL transcripts
// (codex-sqlite has its own path).
func toolFromSourceName(name string) (parser.Tool, bool) {
	switch name {
	case "claude":
		return parser.ToolClaude, true
	case "codex":
		return parser.ToolCodex, true
	default:
		return "", false
	}
}

func (d *Daemon) openSQLTailers() []*sqltailer.Tailer {
	var out []*sqltailer.Tailer
	if d.cfg.CodexSQLitePath == "" {
		return out
	}
	if _, err := os.Stat(d.cfg.CodexSQLitePath); err != nil {
		d.log.Info("codex sqlite missing, skipping", "path", d.cfg.CodexSQLitePath)
		return out
	}
	t, err := sqltailer.Open(sqltailer.Config{
		Source:    "codex-sqlite",
		DBPath:    d.cfg.CodexSQLitePath,
		Table:     "logs",
		IDColumn:  "id",
		BatchSize: 5000,
	}, d.log)
	if err != nil {
		d.log.Warn("open codex sqlite failed", "err", err)
		return out
	}
	return append(out, t)
}

func (d *Daemon) runSQLTailers(ctx context.Context, tailers []*sqltailer.Tailer) {
	for _, t := range tailers {
		n, err := t.Sync(ctx, d.store, d.up)
		if err != nil {
			d.log.Warn("sql tail failed", "err", err)
			continue
		}
		if n > 0 {
			d.log.Info("sql rows shipped", "rows", n)
		}
	}
}

// runDeviceRegister calls POST /api/telemetry/devices/register on
// startup, then again every deviceRegisterInterval. The endpoint
// doubles as a heartbeat (bumps telemetry_devices.last_seen_at) so we
// don't need a separate ping. The result deviceID is stored atomically
// for shipRange to pick up on the next batch.
func (d *Daemon) runDeviceRegister(ctx context.Context) {
	host := d.cfg.Hostname
	if host == "" {
		h, err := os.Hostname()
		if err != nil {
			d.log.Warn("os.Hostname failed; device registration skipped",
				"err", err)
			return
		}
		host = h
	}
	req := uploader.RegisterDeviceRequest{
		Hostname:      host,
		OS:            runtime.GOOS,
		DaemonVersion: version.Version,
	}

	register := func() {
		regCtx, cancel := context.WithTimeout(ctx, d.cfg.HTTPTimeout)
		defer cancel()
		id, err := d.up.RegisterDevice(regCtx, req)
		if err != nil {
			d.log.Warn("device registration failed",
				"err", err, "hostname", host)
			return
		}
		prev := d.deviceID.Load()
		d.deviceID.Store(&id)
		if prev == nil {
			d.log.Info("device registered", "device_id", id, "hostname", host)
		}
	}

	register()
	t := time.NewTicker(deviceRegisterInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			register()
		}
	}
}

func inodeOf(info os.FileInfo) uint64 {
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		return st.Ino
	}
	return 0
}
