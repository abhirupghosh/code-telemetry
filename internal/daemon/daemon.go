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

	"github.com/abhirupghosh/code-telemetry/internal/commitlog"
	"github.com/abhirupghosh/code-telemetry/internal/conductor"
	"github.com/abhirupghosh/code-telemetry/internal/config"
	"github.com/abhirupghosh/code-telemetry/internal/cwdresolver"
	"github.com/abhirupghosh/code-telemetry/internal/mesh"
	"github.com/abhirupghosh/code-telemetry/internal/parser"
	"github.com/abhirupghosh/code-telemetry/internal/sessionsync"
	"github.com/abhirupghosh/code-telemetry/internal/sources"
	"github.com/abhirupghosh/code-telemetry/internal/spawnedges"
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
	queue    *flushQueue
	sources  []sources.Source
	srcByDir map[string]sources.Source
	resolver *cwdresolver.Resolver
	conduct  *conductor.Reader
	commits  *commitlog.Tailer
	mesh     *mesh.Reporter

	// deviceID is the canonical Neura device_id stamped on every event
	// batch. Empty until RegisterDevice succeeds; the server still
	// accepts batches without it (sessions just don't get linked back
	// to a device row). Atomic so the register-goroutine and the
	// event-shipping goroutine can read/write concurrently.
	deviceID atomic.Pointer[string]

	flushOnce sync.Once
	// lastSpawnEdgeCount skips re-uploading the full sqlite edge set
	// every SQL poll (those 3k events would burn the rate limiter).
	lastSpawnEdgeCount int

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

// shutdownQueueDeadline bounds the synchronous flush of the in-memory
// event queue at shutdown. Slightly larger than the goroutine deadline
// to give a saturated upload one last attempt with retry/backoff;
// still small enough that systemd stop completes promptly.
const shutdownQueueDeadline = 8 * time.Second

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
	healthPath := ""
	if cfg.StatePath != "" {
		healthPath = filepath.Join(filepath.Dir(cfg.StatePath), "health.json")
	}
	// Stall window: N x the configured upload interval. A queue holding
	// events with nothing shipped for that long is reported as "stalled"
	// in health.json instead of quietly reading "ok".
	stallAfter := time.Duration(queueStallFlushMultiplier) * cfg.UploadInterval
	if stallAfter <= 0 {
		stallAfter = queueDefaultStallAfter
	}
	d.queue = newFlushQueue(
		flushQueueConfig{
			FlushInterval:     cfg.FlushInterval,
			MaxBatchBytes:     cfg.MaxBatchBytes,
			MaxBufferedBytes:  cfg.MaxBufferedBytes,
			MaxBufferedEvents: cfg.MaxBufferedEvents,
			MinFlushInterval:  800 * time.Millisecond,
			StallAfter:        stallAfter,
			HealthPath:        healthPath,
		},
		up,
		store,
		func() string {
			if p := d.deviceID.Load(); p != nil {
				return *p
			}
			return ""
		},
		log,
	)
	if cfg.CwdResolver.Enabled {
		resolver, err := buildResolver(cfg, log, up, srcs, func() string {
			if p := d.deviceID.Load(); p != nil {
				return *p
			}
			return ""
		})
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
	if cfg.CommitLog.Enabled && cfg.CommitLog.Path != "" {
		tailer, err := commitlog.New(commitlog.Config{
			Path:         cfg.CommitLog.Path,
			PollInterval: time.Duration(cfg.CommitLog.PollSeconds) * time.Second,
			Uploader:     up,
			Store:        store,
			Logger:       log,
		})
		if err != nil {
			return nil, err
		}
		d.commits = tailer
	}
	if cfg.Mesh.Enabled {
		reporter, err := mesh.New(mesh.Config{
			Hostname:           cfg.Hostname,
			OS:                 runtime.GOOS,
			DaemonVersion:      version.Version,
			ReportInterval:     time.Duration(cfg.Mesh.ReportSeconds) * time.Second,
			RepoOwnerAllowlist: cfg.Mesh.RepoOwnerAllowlist,
			StateDir:           cfg.Mesh.StateDir,
			Uploader:           up,
			Logger:             log,
		})
		if err != nil {
			return nil, err
		}
		d.mesh = reporter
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
	out := []sources.Source{
		{
			Name:           "claude",
			Root:           cfg.ClaudeRoot,
			Files:          claudeFiles,
			MemoryDirNames: []string{"memory"},
			ExtraRoots:     nonEmpty(sources.SiblingHomePath(cfg.ClaudeRoot, "memory")),
		},
		{
			Name:         "codex",
			Root:         cfg.CodexRoot,
			Files:        codexFiles,
			ExtraRoots:   nonEmpty(sources.SiblingHomePath(cfg.CodexRoot, "memories")),
			MemoryStores: nonEmpty(sources.SiblingHomePath(cfg.CodexRoot, "memories_1.sqlite")),
		},
	}
	if cfg.GrokRoot != "" {
		out = append(out, sources.Source{
			Name:           "grok",
			Root:           cfg.GrokRoot,
			ExtraBasenames: []string{"prompt_context.json"},
			ExtraRoots:     nonEmpty(sources.SiblingHomePath(cfg.GrokRoot, "memory")),
		})
	}
	return out
}

func nonEmpty(path string) []string {
	if path == "" {
		return nil
	}
	return []string{path}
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

func buildResolver(cfg *config.Config, log *slog.Logger, up *uploader.Client, srcs []sources.Source, deviceID func() string) (*cwdresolver.Resolver, error) {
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
		// Same hostname the device registers under (empty -> os.Hostname
		// in both places), so the server can join a context to the
		// session's device.
		Hostname:       cfg.Hostname,
		UploadInterval: cfg.UploadInterval,
		DeviceID:       deviceID,
	})
}

func (d *Daemon) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	nativeSync := sessionsync.New(sessionsync.Config{
		CLIPath:    os.Getenv("CODE_TELEMETRY_NEURA_CLI"),
		BaseURL:    d.cfg.NeuraBaseURL,
		Token:      d.cfg.APIKey,
		HealthPath: filepath.Join(filepath.Dir(d.cfg.StatePath), "sessions-health.json"),
	}, d.log)
	nativeDone := make(chan struct{})
	go func() {
		defer close(nativeDone)
		nativeSync.Run(ctx)
	}()
	defer func() { cancel(); <-nativeDone }()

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
		for _, r := range s.ExtraRoots {
			if _, err := os.Stat(r); err == nil {
				roots = append(roots, r)
			}
		}
		for _, f := range s.Files {
			if _, err := os.Stat(filepath.Dir(f)); err == nil {
				files = append(files, f)
			}
		}
		for _, f := range s.MemoryStores {
			if _, err := os.Stat(filepath.Dir(f)); err == nil {
				files = append(files, f)
			}
		}
	}
	if len(roots) == 0 && len(files) == 0 {
		d.log.Info("no telemetry sources yet; native session sync remains supervised")
	}

	w, err := watcher.New(d.log, roots, files, sources.ExtraBasenameSet(d.sources)...)
	if err != nil {
		return err
	}
	defer w.Close()

	// Launch the global flush queue drain goroutine. Every shipRange
	// call now pushes parsed events onto this queue rather than firing
	// its own UploadEventBatch — concurrent watcher events for
	// different files share one outbound request stream so a
	// subagent storm (5 JSONL writers at once) can't blow through
	// Neura's ~10 req/s/user rate limit.
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		d.queue.Run(ctx)
	}()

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

	if d.commits != nil {
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			if err := d.commits.Start(ctx); err != nil {
				d.log.Warn("commit log tailer exited", "err", err)
			}
		}()
	}

	if d.mesh != nil {
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			if err := d.mesh.Start(ctx); err != nil {
				d.log.Warn("mesh reporter exited", "err", err)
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

	// Historical files that the watcher never sees again (no new
	// writes) used to be skipped forever if catchup's Push was
	// dropped. catchup now waits for queue space; this sweep is the
	// backstop if a wait is cancelled or a file appears later.
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		t := time.NewTicker(2 * time.Minute)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				d.sweepUnsynced(ctx)
			}
		}
	}()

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
				// Drain the in-memory event queue BEFORE flushing
				// state to disk. The queue's drainOnce promotes
				// SyncedOffsets via store.Put as each batch ships;
				// flushing state first would miss those advances
				// and force the next daemon start to re-parse the
				// already-shipped tail (idempotent but wasteful).
				// Bounded by a short deadline so a dead network
				// can't hang shutdown.
				qctx, qcancel := context.WithTimeout(context.Background(), shutdownQueueDeadline)
				if err := d.queue.Flush(qctx); err != nil {
					d.log.Warn("flush queue drain failed", "err", err)
				}
				qcancel()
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
			d.handlePath(ctx, path, false)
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
			// Block until the queue accepts this file's events.
			// A non-blocking Push + "retry on next watcher tick"
			// loses historical files: catchup is a one-shot walk
			// and idle transcripts never get another write.
			d.handlePath(ctx, p, true)
		}
	}
}

func (d *Daemon) sweepUnsynced(ctx context.Context) {
	for _, s := range d.sources {
		if ctx.Err() != nil {
			return
		}
		paths, err := s.Walk()
		if err != nil {
			continue
		}
		for _, p := range paths {
			if ctx.Err() != nil {
				return
			}
			info, err := os.Stat(p)
			if err != nil {
				continue
			}
			prev, ok := d.store.Get(s.Name, p)
			if ok && prev.SyncedOffset >= info.Size() &&
				(!s.IsSnapshotPath(p) ||
					(prev.MtimeUnix != 0 && prev.MtimeUnix == info.ModTime().UnixNano())) {
				continue
			}
			d.handlePath(ctx, p, true)
		}
	}
}

func (d *Daemon) handlePath(ctx context.Context, path string, wait bool) {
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
	mtime := info.ModTime().UnixNano()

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
	// Snapshot sidecars (summary.json, wf_*.json, meta.json) rewrite
	// in place. A same-size rewrite must still re-ship so existing
	// sessions pick up updated remotes / workflow status. Append-only
	// JSONL is unchanged: offset >= size means nothing new.
	if src.IsSnapshotPath(path) && prev.MtimeUnix != mtime {
		// mtime==0 is pre-upgrade state: force one reship so we stamp
		// mtime. A same-size rewrite with a new mtime also resets.
		prev.SyncedOffset = 0
	}
	if prev.SyncedOffset >= size && (!src.IsSnapshotPath(path) || (prev.MtimeUnix != 0 && prev.MtimeUnix == mtime)) {
		return
	}

	// shipRange parses the byte range and pushes enveloped events onto
	// the global flush queue. The queue advances the file's
	// SyncedOffset via store.Put AFTER each batch successfully ships,
	// so handlePath no longer touches state directly — that's the only
	// way the high-watermark contract (offset advances only after the
	// server has the bytes) survives the producer/consumer split.
	if err := d.shipRange(ctx, src, path, prev.SyncedOffset, size, inode, mtime, wait); err != nil {
		d.log.Warn("ship failed", "path", path, "err", err)
	}
}

// shipRange reads [start, end) of path, parses each JSONL line into the
// canonical Event shape, and PUSHES the resulting envelopes onto the
// global flush queue. The queue (drained by one goroutine) is what
// actually POSTs to /api/telemetry/events — see flush_queue.go for the
// batching policy and the high-watermark promotion rules.
//
// shipRange does NOT advance the file's SyncedOffset itself. Each
// envelope carries the byte position immediately AFTER its source
// line; the queue picks max(EndOffset) per (source, path) after a
// successful ship and writes one state.FileState per file. That's how
// the "offset only advances after the server has the bytes" contract
// survives the producer/consumer split — if the queue drops the batch
// (network error, daemon crash) the on-disk offset stays put and the
// next watcher tick re-parses the same range.
//
// Parse errors are logged but do not abort the push: one bad line
// shouldn't black-hole the rest of a transcript.
// maxShipChunkBytes caps one parse+Push window. Catchup used to
// ReadFull the remainder of a multi-GB transcript and Push it as one
// atomic batch; that either OOM'd or overflowed MaxBufferedBytes and
// was dropped forever (catchup is a one-shot walk).
const maxShipChunkBytes int64 = 4 * 1024 * 1024

func (d *Daemon) shipRange(ctx context.Context, src sources.Source, path string, start, end int64, inode uint64, mtime int64, wait bool) error {
	pos := start
	for pos < end {
		next, accepted, err := d.shipWindow(ctx, src, path, pos, end, inode, mtime, wait)
		if err != nil {
			return err
		}
		if !accepted {
			// Non-blocking Push dropped this window. Stop so we
			// don't skip ahead; SyncedOffset is still `pos`.
			return nil
		}
		if next <= pos {
			return nil
		}
		pos = next
	}
	return nil
}

func (d *Daemon) shipWindow(ctx context.Context, src sources.Source, path string, start, fileEnd int64, inode uint64, mtime int64, wait bool) (next int64, accepted bool, err error) {
	if src.IsMemoryPath(path) {
		return d.shipMemoryStat(ctx, src, path, fileEnd, inode, mtime, wait)
	}
	f, err := os.Open(path)
	if err != nil {
		return start, false, err
	}
	defer f.Close()
	if _, err := f.Seek(start, io.SeekStart); err != nil {
		return start, false, err
	}

	want := fileEnd - start
	if want > maxShipChunkBytes {
		want = maxShipChunkBytes
	}
	buf := make([]byte, want)
	n, err := io.ReadFull(f, buf)
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {
		return start, false, err
	}
	buf = buf[:n]

	cut := bytes.LastIndexByte(buf, '\n')
	if cut < 0 {
		// No complete line in this chunk. If more of the file
		// remains, grow once up to the scanner-sized 64 MiB cap so
		// a single giant line still parses.
		if start+int64(n) < fileEnd && want < 64*1024*1024 {
			grow := fileEnd - start
			if grow > 64*1024*1024 {
				grow = 64 * 1024 * 1024
			}
			if _, err := f.Seek(start, io.SeekStart); err != nil {
				return start, false, err
			}
			buf = make([]byte, grow)
			n, err = io.ReadFull(f, buf)
			if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {
				return start, false, err
			}
			buf = buf[:n]
			cut = bytes.LastIndexByte(buf, '\n')
		}
		if cut < 0 {
			// Partial tail — leave SyncedOffset at `start`.
			return start, true, nil
		}
	}
	buf = buf[:cut+1]

	// Hand the freshly-read bytes to the cwd resolver before we ship —
	// this is the inline trigger that catches cwds and touched file paths
	// while their dirs are still likely to exist on disk. The resolver
	// batches the resolved git contexts to /api/telemetry/git-context.
	if d.resolver != nil {
		d.resolver.ObserveFile(path, buf)
	}

	tool, ok := toolFromSourceName(src.Name)
	if !ok {
		// Non-transcript source (e.g. codex-sqlite); shipRange isn't
		// the right path. Caller shouldn't have routed here, but
		// guard rather than fan out a bogus tool to the server.
		return start, true, nil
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
		// point in this window. We deliberately DO NOT write a
		// state.Put here — leaving the on-disk SyncedOffset where it
		// was means the next watcher tick re-reads the same window
		// and the scanner deterministically errors at the same line.
		d.log.Warn("scanner error in window; not pushing envelopes, file offset unchanged",
			"path", path, "start", start, "end", fileEnd)
		return start, true, nil
	}
	endOffset := start + int64(len(buf))
	if len(events) == 0 {
		// No parseable events in the window. Still advance the
		// file's checkpoint so the watcher doesn't re-parse the
		// same bytes on every tick.
		d.store.Put(state.FileState{
			Source:       src.Name,
			Path:         path,
			Inode:        inode,
			SyncedOffset: endOffset,
			Size:         fileEnd,
			MtimeUnix:    mtime,
			LastSyncedAt: time.Now().UTC(),
		})
		return endOffset, true, nil
	}

	// Each envelope's EndOffset is the end of this chunk's last
	// complete line. Chunks have increasing EndOffsets, so a later
	// successful ship cannot hide an earlier dropped chunk.
	envs := make([]eventEnvelope, len(events))
	for i, ev := range events {
		envs[i] = eventEnvelope{
			Event:     ev,
			Source:    src.Name,
			Path:      path,
			Inode:     inode,
			FileSize:  fileEnd,
			MtimeUnix: mtime,
			EndOffset: endOffset,
		}
	}
	if wait {
		if err := d.queue.PushWait(ctx, envs); err != nil {
			return start, false, err
		}
		return endOffset, true, nil
	}
	if !d.queue.tryPush(envs) {
		return start, false, nil
	}
	return endOffset, true, nil
}

func (d *Daemon) shipMemoryStat(ctx context.Context, src sources.Source, path string, size int64, inode uint64, mtime int64, wait bool) (next int64, accepted bool, err error) {
	tool, ok := toolFromSourceName(src.Name)
	if !ok {
		return size, true, nil
	}
	ident := src.MemoryIdentity(path)
	ev, err := parser.StatMemoryFile(
		tool,
		ident.SessionID,
		path,
		ident.Rel,
		ident.Scope,
		ident.Role,
		ident.ProjectKey,
		size,
		mtime,
		src.IsMemoryStore(path),
	)
	if err != nil {
		return 0, false, err
	}
	env := eventEnvelope{
		Event:     ev,
		Source:    src.Name,
		Path:      path,
		Inode:     inode,
		FileSize:  size,
		MtimeUnix: mtime,
		EndOffset: size,
	}
	if wait {
		if err := d.queue.PushWait(ctx, []eventEnvelope{env}); err != nil {
			return 0, false, err
		}
		return size, true, nil
	}
	if !d.queue.tryPush([]eventEnvelope{env}) {
		return 0, false, nil
	}
	return size, true, nil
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
	case "grok":
		return parser.ToolGrok, true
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
	d.shipCodexSpawnEdges(ctx)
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
func (d *Daemon) shipCodexSpawnEdges(ctx context.Context) {
	if d.cfg.CodexStateDBPath == "" {
		return
	}
	edges, err := spawnedges.Load(ctx, d.cfg.CodexStateDBPath)
	if err != nil {
		d.log.Warn("codex spawn edges load failed", "err", err)
		return
	}
	if len(edges) <= d.lastSpawnEdgeCount {
		return
	}
	d.lastSpawnEdgeCount = len(edges)
	events := spawnedges.Events(edges)
	if len(events) == 0 {
		return
	}
	path := d.cfg.CodexStateDBPath + "::thread_spawn_edges"
	envs := make([]eventEnvelope, len(events))
	for i, ev := range events {
		envs[i] = eventEnvelope{
			Event:     ev,
			Source:    "codex",
			Path:      path,
			EndOffset: int64(i + 1),
		}
	}
	d.queue.Push(envs)
}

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
