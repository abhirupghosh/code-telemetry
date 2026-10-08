// Package cwdresolver resolves the directories an agent session works in to
// their git context (toplevel, remote URL, branch, commit) at the moment
// they still exist on disk, and ships that context to Neura's
// POST /api/telemetry/git-context (contract v1).
//
// Two kinds of directory are resolved:
//
//   - kind="cwd": the session's launch directory, from every "cwd":"..."
//     value in a transcript. Shipped only when it is inside a repo, keyed on
//     the repo toplevel (not the cwd itself).
//   - kind="touched_path": the git toplevel of any absolute file path a tool
//     call read or edited (Claude Read/Edit/Write/MultiEdit/NotebookEdit,
//     Codex apply_patch headers, Grok file tools). A session launched in
//     $HOME that edits ~/code/app/x.ts is attributed to ~/code/app this way.
//
// The resolver is driven from two sources:
//
//  1. Inline: the watcher/tailer calls (*Resolver).Observe with new bytes
//     read from a transcript file. Regexes extract cwds and touched paths
//     and they are enqueued for resolution.
//  2. Periodic: a backfill ticker re-scans state entries past their TTL (or
//     written by an older ResolverVersion) and re-resolves them, plus walks
//     the transcript roots for recently modified files.
//
// Resolved entries are batched in memory and POSTed at most once per
// Config.UploadInterval (or immediately once a full batch of
// MaxGitContextBatch accumulates).
package cwdresolver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"sync"
	"time"
)

// ResolverVersion is the current resolver logic version. Bump when the
// resolution algorithm changes in a way that should force re-resolution:
// state entries written by an older version are treated as stale, so every
// known cwd is re-resolved (and shipped) once after an upgrade.
//
// v2: git toplevel (root_path), touched-path resolution, userinfo-stripped
// remotes, file:// cwd normalisation, git-context upload contract v1.
const ResolverVersion = 2

// Entry kinds, as sent in the git-context contract's "kind" field.
const (
	KindCwd         = "cwd"
	KindTouchedPath = "touched_path"
)

// MaxGitContextBatch is the contract's per-request entry ceiling. The server
// answers 413 {"error":"too_many_entries"} above it.
const MaxGitContextBatch = 500

// MaxGitContextBatchBytes caps the encoded size of one batch's entries. The
// contract's body limit is 1 MiB (of decompressed JSON, so gzip does not
// help); 768 KiB of entries leaves ample room for the envelope. With typical
// paths 500 entries are ~250 KiB, but 500 entries with multi-KiB paths are
// not, and a 413 used to drop the whole batch.
const MaxGitContextBatchBytes = 768 << 10

// uploadPauseMin / uploadPauseMax bound the pause after a 404 from the
// git-context endpoint (old backend, or the route not deployed yet). The
// pause doubles on each consecutive 404 and resets on success.
const (
	uploadPauseMin = time.Hour
	uploadPauseMax = 24 * time.Hour
)

// maxSourcesPerSlot caps how many state entries one pending upload slot
// remembers to mark Uploaded (many cwds can share one repo root). Keys past
// the cap are simply re-queued, and merged again, on the next start.
const maxSourcesPerSlot = 256

// maxPendingUploads bounds the in-memory upload backlog (one slot per
// kind+root, so this is "distinct repos", not "files touched"). Entries past
// the cap are dropped; the TTL re-resolution re-ships them later.
const maxPendingUploads = 5_000

// touchQueueCapacity is the touched-path queue depth. Kept separate from
// the cwd queue so a burst of file paths can never crowd out cwds.
const touchQueueCapacity = 4096

// maxTrackedSources bounds the per-transcript "last cwd" map ObserveFile
// keeps. Reset wholesale when exceeded.
const maxTrackedSources = 8192

// hotCacheCapacity bounds the in-memory "seen recently" cwd set.
const hotCacheCapacity = 10_000

// hotCacheTTL is how long a cwd stays in the hot cache before Observe will
// re-enqueue it. This is independent of (and shorter than) Config.TTL.
const hotCacheTTL = time.Hour

// CwdContextEntry is the JSON wire format for a single resolved cwd.
type CwdContextEntry struct {
	Hostname        string    `json:"hostname"`
	Cwd             string    `json:"cwd"`
	CwdHash         string    `json:"cwd_hash"`
	Exists          bool      `json:"exists"`
	IsGitRepo       bool      `json:"is_git_repo"`
	RemoteURL       string    `json:"remote_url,omitempty"`
	RepoSlug        string    `json:"repo_slug,omitempty"`
	Branch          string    `json:"branch,omitempty"`
	Commit          string    `json:"commit,omitempty"`
	IsWorktree      bool      `json:"is_worktree"`
	MainRepoPath    string    `json:"main_repo_path,omitempty"`
	CapturedAt      time.Time `json:"captured_at"`
	ResolverVersion int       `json:"resolver_version"`

	// Kind is KindCwd or KindTouchedPath. Empty on state written before
	// ResolverVersion 2, which only ever held cwds.
	Kind string `json:"kind,omitempty"`
	// RootPath is the git toplevel (in the caller's path namespace, see
	// logicalRoot). Empty when the directory is not inside a work tree.
	RootPath string `json:"root_path,omitempty"`
	// ObservedPath is the file path that triggered a touched_path
	// resolution. For cwd entries it is the cwd.
	ObservedPath string `json:"observed_path,omitempty"`
	// Uploaded is set once the server acknowledged this context (or
	// permanently rejected it). A resolved git context that is not yet
	// Uploaded is re-queued from state on the next start, so an upload lost
	// to a 404, a crash, or a restart is still delivered — even after the
	// directory itself is gone.
	Uploaded bool `json:"uploaded,omitempty"`
}

// GitContextEntry is one element of the POST /api/telemetry/git-context
// "entries" array (contract v1). Every field is always present on the wire
// (no omitempty): the contract's example includes empty strings and false.
type GitContextEntry struct {
	RootPath        string    `json:"root_path"`
	ObservedPath    string    `json:"observed_path"`
	Kind            string    `json:"kind"`
	RemoteURL       string    `json:"remote_url"`
	Branch          string    `json:"branch"`
	Commit          string    `json:"commit"`
	IsWorktree      bool      `json:"is_worktree"`
	MainRepoPath    string    `json:"main_repo_path"`
	CapturedAt      time.Time `json:"captured_at"`
	ResolverVersion int       `json:"resolver_version"`
}

// ContextUploader ships a batch of resolved git contexts (1..500 entries) to
// Neura. The concrete uploader.Client satisfies this interface implicitly.
//
// Errors are classified by type: EndpointNotFoundError (404, old backend)
// pauses upload with backoff (backlog kept); PermanentUploadError drops the
// batch; anything else keeps the batch for the next interval.
type ContextUploader interface {
	UploadGitContext(ctx context.Context, deviceID, hostname string, entries []GitContextEntry) error
}

// Config controls a Resolver.
type Config struct {
	StatePath     string
	TTL           time.Duration
	BackfillEvery time.Duration
	GitTimeout    time.Duration
	Hostname      string
	UploadEnabled bool
	Uploader      ContextUploader
	Logger        *slog.Logger

	// TranscriptRoots is an optional list of directories the backfill loop
	// walks looking for recently-modified .jsonl files to extract cwds from.
	TranscriptRoots []string

	// UploadInterval is how often pending git-context entries are POSTed.
	// A full batch (MaxGitContextBatch) is sent immediately. Default: 30s.
	UploadInterval time.Duration

	// DeviceID returns the device_id from /api/telemetry/devices/register,
	// or "" before registration succeeds. Nil means always "".
	DeviceID func() string

	// FlushInterval controls how often the background flusher writes the
	// state file when entries have been resolved since the last flush.
	// Coalescing flushes turns N per-entry writes under a startup storm
	// (hundreds of cwds) into one write per interval, keeping the worker
	// CPU-bound rather than I/O-bound. Default: 5s.
	FlushInterval time.Duration

	// gitRunner is injected for tests. Nil means real exec.
	gitRunner gitRunner
	// nowFn is injected for tests. Nil means time.Now.
	nowFn func() time.Time
}

// Resolver dedupes incoming cwds, resolves them against git, persists the
// result, and ships it to the configured uploader.
type Resolver struct {
	cfg      Config
	log      *slog.Logger
	state    *stateFile
	hot      *hotCache
	cwdRegex *regexp.Regexp
	// pauseMu guards the 404 back-off: while now < pausedUntil nothing is
	// POSTed, but entries keep queueing (bounded by maxPendingUploads).
	pauseMu      sync.Mutex
	pausedUntil  time.Time
	pauseBackoff time.Duration
	queueCh      chan string
	gitRunner    gitRunner
	nowFn        func() time.Time
	uploaderRef  ContextUploader

	// Touched-path pipeline: its own dedupe cache and queue so file paths
	// never evict or crowd out cwds, plus the stat-only dir → repo-root
	// cache that keeps it to one git probe per repo per TTL.
	touchCh  chan string
	touchHot *hotCache
	roots    *dirRootCache

	// srcCwd is the last cwd seen per transcript (ObserveFile), so a
	// relative patch path in a later chunk still resolves.
	srcCwdMu sync.Mutex
	srcCwd   map[string]string

	// Upload batch: keyed by kind + "\x00" + root_path, newest wins.
	// pendingSrc lists, per slot, the state keys whose context the slot
	// carries, so a successful POST can mark them Uploaded.
	pendingMu  sync.Mutex
	pending    map[string]GitContextEntry
	pendingSrc map[string][]string
	// uploadMu serialises flushUploads (ticker vs. Flush on shutdown).
	uploadMu sync.Mutex
	// flushNow is signalled (non-blocking) when a full batch accumulates.
	flushNow chan struct{}

	// backfillSem caps in-flight runBackfill goroutines to 1. If a tick
	// fires while a previous backfill is still walking state + transcript
	// roots, the tick is dropped (logged at INFO) rather than spawning a
	// concurrent walk that would do redundant work.
	backfillSem chan struct{}

	// backfillHook is a test seam invoked at the top of runBackfill (when
	// non-nil). Tests use it to inject a synchronisation point so they can
	// hold a backfill open and assert that a concurrent trigger is dropped
	// by the backfillSem gate.
	backfillHook func()
}

// New constructs a Resolver. It does not start any goroutines; call Start.
func New(cfg Config) (*Resolver, error) {
	if cfg.StatePath == "" {
		return nil, errors.New("cwdresolver: StatePath required")
	}
	if cfg.TTL <= 0 {
		cfg.TTL = 6 * time.Hour
	}
	if cfg.BackfillEvery <= 0 {
		cfg.BackfillEvery = 15 * time.Minute
	}
	if cfg.GitTimeout <= 0 {
		cfg.GitTimeout = 5 * time.Second
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = 5 * time.Second
	}
	if cfg.UploadInterval <= 0 {
		cfg.UploadInterval = 30 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Hostname == "" {
		if h, err := os.Hostname(); err == nil {
			cfg.Hostname = h
		}
	}
	if err := os.MkdirAll(filepath.Dir(cfg.StatePath), 0o755); err != nil {
		return nil, err
	}
	st, err := loadStateFile(cfg.StatePath)
	if err != nil {
		return nil, err
	}
	runner := cfg.gitRunner
	if runner == nil {
		runner = realGit{}
	}
	now := cfg.nowFn
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	r := &Resolver{
		cfg:         cfg,
		log:         cfg.Logger,
		state:       st,
		hot:         newHotCache(hotCacheCapacity, hotCacheTTL, now),
		cwdRegex:    regexp.MustCompile(`"cwd"\s*:\s*"([^"]+)"`),
		queueCh:     make(chan string, 1024),
		gitRunner:   runner,
		nowFn:       now,
		uploaderRef: cfg.Uploader,
		backfillSem: make(chan struct{}, 1),
		touchCh:     make(chan string, touchQueueCapacity),
		touchHot:    newHotCache(hotCacheCapacity, hotCacheTTL, now),
		roots:       newDirRootCache(dirRootCacheCapacity, hotCacheTTL, now),
		pending:     map[string]GitContextEntry{},
		pendingSrc:  map[string][]string{},
		srcCwd:      map[string]string{},
		flushNow:    make(chan struct{}, 1),
	}
	r.requeueUnsent()
	return r, nil
}

// requeueUnsent puts every resolved git context in state that the server has
// not acknowledged back into the upload backlog. No git runs: the context
// was captured while the directory existed, and it is still the best answer
// even if the directory has since been deleted.
func (r *Resolver) requeueUnsent() {
	if !r.uploadConfigured() {
		return
	}
	n := 0
	for _, e := range r.state.snapshot() {
		if e.Uploaded || !e.IsGitRepo || e.RootPath == "" || e.ResolverVersion < ResolverVersion {
			continue
		}
		kind, observed := KindCwd, e.Cwd
		if e.Kind == KindTouchedPath {
			kind, observed = KindTouchedPath, e.ObservedPath
		}
		r.queueUpload(e.toWire(kind, observed), e.CwdHash)
		n++
	}
	if n > 0 {
		r.log.Info("cwdresolver: re-queued unacknowledged git contexts from state", "entries", n)
	}
}

// Start runs the worker and backfill loops until ctx is done. It blocks.
func (r *Resolver) Start(ctx context.Context) error {
	if !r.cfg.UploadEnabled {
		r.log.Info("cwdresolver: starting in local-only mode (upload disabled)")
	}
	backfill := time.NewTicker(r.cfg.BackfillEvery)
	defer backfill.Stop()

	// Coalescing flusher: writes the state file at most once per
	// FlushInterval when there is dirty data. The flusher exits on ctx.Done
	// and the Start goroutine performs a final flush on shutdown.
	flushTicker := time.NewTicker(r.cfg.FlushInterval)
	defer flushTicker.Stop()
	flusherDone := make(chan struct{})
	go func() {
		defer close(flusherDone)
		for {
			select {
			case <-ctx.Done():
				return
			case <-flushTicker.C:
				if err := r.state.flush(); err != nil {
					r.log.Warn("cwdresolver: periodic flush failed", "err", err)
				}
			}
		}
	}()

	// Upload loop: a separate goroutine so a slow or retrying POST never
	// stalls resolution (the queues are non-blocking and would drop).
	uploaderDone := make(chan struct{})
	go func() {
		defer close(uploaderDone)
		t := time.NewTicker(r.cfg.UploadInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			case <-r.flushNow:
			}
			if err := r.flushUploads(ctx); err != nil && ctx.Err() == nil {
				r.log.Warn("cwdresolver: git-context upload failed (kept for next interval)", "err", err)
			}
		}
	}()

	// Kick off one backfill at startup so we catch anything that grew while
	// the daemon was off. Use the same single-in-flight gate so concurrent
	// startup + first tick can't both run.
	r.triggerBackfill(ctx)

	for {
		select {
		case <-ctx.Done():
			// Wait for the flusher to exit before performing the final flush,
			// otherwise the two could race the state mutex during teardown.
			<-flusherDone
			<-uploaderDone
			if err := r.state.flush(); err != nil {
				r.log.Warn("cwdresolver: final flush failed", "err", err)
			}
			return nil
		case cwd := <-r.queueCh:
			r.resolveAndShip(ctx, cwd)
		case p := <-r.touchCh:
			r.resolveTouched(ctx, p)
		case <-backfill.C:
			r.triggerBackfill(ctx)
		}
	}
}

// triggerBackfill spawns a backfill iff one is not already running. Tickets
// that fire while the previous backfill is still walking are dropped (logged
// at INFO) — the in-flight run will cover the same state anyway.
func (r *Resolver) triggerBackfill(ctx context.Context) {
	select {
	case r.backfillSem <- struct{}{}:
		go func() {
			defer func() { <-r.backfillSem }()
			r.runBackfill(ctx)
		}()
	default:
		r.log.Info("cwdresolver: backfill skipped, previous still running")
	}
}

// Enqueue submits a cwd for resolution. Non-blocking — hot duplicates are
// dropped immediately, and a full queue silently drops to avoid blocking
// the caller (the periodic backfill will catch the miss).
//
// TTL TOCTOU note: the state.get + hot.mark + channel send sequence is not
// atomic, so two concurrent Enqueue(cwd) calls can both pass the TTL check
// and both push the same cwd onto the queue. We deliberately do NOT widen
// the state mutex to cover this race because:
//
//  1. It is benign. The downstream resolveAndShip is idempotent for a given
//     cwd_hash — duplicate resolutions overwrite the same map slot with the
//     same answer. The only cost is one extra git probe + (if configured)
//     one extra upload, both of which are cheap and rare.
//  2. The hot cache makes the window vanishingly small. After the first
//     successful mark(), every subsequent Enqueue(cwd) within hotCacheTTL
//     short-circuits at hot.seen() before reaching the TTL check at all.
//     The race requires two callers to interleave in the few microseconds
//     between the first hot.seen() returning false and the first hot.mark()
//     completing — and the worst case is still just a duplicate enqueue, not
//     a state-file corruption or lost update.
//  3. Holding the state mutex across the channel send would serialise all
//     enqueues on a single lock and re-create the I/O coupling we just
//     removed in the coalescing-flush fix.
//
// If this assumption ever changes (e.g. resolveAndShip becomes non-idempotent
// or uploads carry side effects), atomically check-and-mark under the state
// mutex here.
func (r *Resolver) Enqueue(cwd string) {
	cwd, ok := normalizePath(cwd, "")
	if !ok {
		return
	}
	if r.hot.seen(cwd) {
		return
	}
	// Check TTL against state — if a fresh resolved entry exists, skip.
	if entry, ok := r.state.get(r.cwdHash(cwd)); ok {
		if r.isFresh(entry) && entry.Exists && entry.IsGitRepo {
			return
		}
	}
	r.hot.mark(cwd)
	select {
	case r.queueCh <- cwd:
	default:
		// Queue full — drop, and un-mark so the next sighting (or the next
		// backfill) retries instead of being suppressed for hotCacheTTL.
		r.hot.forget(cwd)
		r.log.Debug("cwdresolver: queue full, dropping", "cwd", cwd)
	}
}

// EnqueueTouched submits a file (or directory) path a tool call touched.
// Non-blocking, like Enqueue: hot duplicates and a full queue drop. The
// path is normalised (file:// stripped) and must be absolute.
func (r *Resolver) EnqueueTouched(path string) {
	p, ok := normalizePath(path, "")
	if !ok {
		return
	}
	if r.touchHot.seen(p) {
		return
	}
	r.touchHot.mark(p)
	select {
	case r.touchCh <- p:
	default:
		// Un-mark: a path that was never resolved must not be suppressed.
		r.touchHot.forget(p)
		r.log.Debug("cwdresolver: touch queue full, dropping", "path", p)
	}
}

// Observe scans new transcript bytes for cwd values and touched file paths
// and enqueues each. A relative apply_patch path is resolved against the
// most recent cwd seen earlier in the same call; with none it is skipped.
// Callers that feed one transcript in successive chunks should use
// ObserveFile so that cwd carries across chunk boundaries.
func (r *Resolver) Observe(data []byte) {
	r.observe(data, "")
}

// ObserveFile is Observe for bytes read from the transcript at source (its
// path). The last cwd seen in each transcript is remembered across calls:
// a Codex rollout records its cwd in session_meta / turn_context lines, and
// the apply_patch call that edits a cwd-relative path usually arrives in a
// later read than the line that set the cwd. Keyed per transcript, so
// concurrent sessions never borrow each other's cwd.
func (r *Resolver) ObserveFile(source string, data []byte) {
	if source == "" {
		r.observe(data, "")
		return
	}
	r.srcCwdMu.Lock()
	prev := r.srcCwd[source]
	r.srcCwdMu.Unlock()
	last := r.observe(data, prev)
	if last == prev {
		return
	}
	r.srcCwdMu.Lock()
	if len(r.srcCwd) >= maxTrackedSources {
		// Wholesale reset: the cost of forgetting is one chunk of relative
		// patch paths per live session until its next cwd line.
		r.srcCwd = map[string]string{}
	}
	r.srcCwd[source] = last
	r.srcCwdMu.Unlock()
}

// observe processes data line by line starting from lastCwd and returns the
// last cwd in effect at the end.
func (r *Resolver) observe(data []byte, lastCwd string) string {
	for len(data) > 0 {
		line := data
		if i := bytes.IndexByte(data, '\n'); i >= 0 {
			line, data = data[:i], data[i+1:]
		} else {
			data = nil
		}
		if len(line) == 0 {
			continue
		}
		for _, m := range r.cwdRegex.FindAllSubmatch(line, -1) {
			if len(m) < 2 {
				continue
			}
			// Unescape minimal JSON escapes for backslashes and quotes — most
			// real cwds are plain absolute paths, but be defensive.
			cwd := unescapeJSONString(string(m[1]))
			r.Enqueue(cwd)
			if n, ok := normalizePath(cwd, ""); ok {
				lastCwd = n
			}
		}
		for _, p := range extractTouchedPaths(line) {
			if n, ok := normalizePath(p, lastCwd); ok {
				r.EnqueueTouched(n)
			}
		}
	}
	return lastCwd
}

// Flush forces a state write and a best-effort upload of pending
// git-context entries (bounded by ctx). Safe to call from any goroutine —
// the state file has its own mutex — and crucially safe to call after
// Start has returned (which is the shutdown path).
//
// Upload runs first so the Uploaded acknowledgements it records reach disk
// in the same call; otherwise a clean shutdown would re-send everything it
// just delivered on the next start.
func (r *Resolver) Flush(ctx context.Context) error {
	uploadErr := r.flushUploads(ctx)
	stateErr := r.state.flush()
	return errors.Join(uploadErr, stateErr)
}

func (r *Resolver) resolveAndShip(ctx context.Context, cwd string) {
	entry := r.resolveCwd(ctx, cwd)
	r.state.put(entry.CwdHash, entry)
	// NB: flushing is intentionally deferred to the coalescing flusher
	// goroutine in Start (driven by Config.FlushInterval). Under a startup
	// storm of hundreds of cwds, per-entry flushes turned this worker
	// I/O-bound and starved the queueCh (Enqueue dropped via the default
	// case). The flusher writes at most once per interval, and Start
	// guarantees a final flush on shutdown.
	//
	// Contract: a cwd outside any repo is never sent.
	if entry.IsGitRepo && entry.RootPath != "" {
		r.queueUpload(entry.toWire(KindCwd, cwd), entry.CwdHash)
	}
}

// resolveTouched resolves the repo a touched path lives in. The expensive
// step (git exec) runs at most once per repo root per TTL: the dir → root
// walk is stat-only and cached, and a fresh state entry for the root
// short-circuits before any git runs.
func (r *Resolver) resolveTouched(ctx context.Context, path string) {
	dir, ok := touchedDir(path)
	if !ok {
		// Gone already (deleted file in a deleted dir): skip silently.
		return
	}
	root := r.roots.lookup(dir)
	if root == "" {
		return
	}
	key := r.touchedHash(root)
	if prev, ok := r.state.get(key); ok && r.isFresh(prev) {
		return
	}
	entry := CwdContextEntry{
		Hostname:        r.cfg.Hostname,
		Cwd:             root,
		CwdHash:         key,
		Exists:          true,
		CapturedAt:      r.nowFn(),
		ResolverVersion: ResolverVersion,
		Kind:            KindTouchedPath,
		ObservedPath:    path,
	}
	probeGit(ctx, r.gitRunner, r.cfg.GitTimeout, root, &entry)
	r.state.put(key, entry)
	if entry.IsGitRepo && entry.RootPath != "" {
		r.queueUpload(entry.toWire(KindTouchedPath, path), key)
	}
}

// isFresh reports whether a state entry is inside its TTL and was written
// by the current resolver logic.
func (r *Resolver) isFresh(e CwdContextEntry) bool {
	return r.nowFn().Sub(e.CapturedAt) < r.cfg.TTL && e.ResolverVersion >= ResolverVersion
}

// toWire projects a resolved state entry onto the contract's entry shape.
// captured_at is truncated to whole seconds in UTC so the wire value is a
// plain RFC 3339 timestamp every ISO parser accepts.
func (e CwdContextEntry) toWire(kind, observed string) GitContextEntry {
	return GitContextEntry{
		RootPath:        e.RootPath,
		ObservedPath:    observed,
		Kind:            kind,
		RemoteURL:       StripUserinfo(e.RemoteURL),
		Branch:          e.Branch,
		Commit:          e.Commit,
		IsWorktree:      e.IsWorktree,
		MainRepoPath:    e.MainRepoPath,
		CapturedAt:      e.CapturedAt.UTC().Truncate(time.Second),
		ResolverVersion: ResolverVersion,
	}
}

// queueUpload adds an entry to the pending batch (newest wins per
// kind+root) and wakes the upload loop once a full batch is waiting.
// stateKey (may be "") is the state entry to mark Uploaded once the slot is
// acknowledged. Entries keep queueing while upload is paused after a 404.
func (r *Resolver) queueUpload(e GitContextEntry, stateKey string) {
	if !r.uploadConfigured() {
		return
	}
	k := e.Kind + "\x00" + e.RootPath
	r.pendingMu.Lock()
	if _, exists := r.pending[k]; !exists && len(r.pending) >= maxPendingUploads {
		r.pendingMu.Unlock()
		// Still un-Uploaded in state: re-queued on the next start.
		r.log.Debug("cwdresolver: upload backlog full, dropping", "root", e.RootPath)
		return
	}
	r.pending[k] = e
	if stateKey != "" {
		src := r.pendingSrc[k]
		dup := false
		for _, have := range src {
			if have == stateKey {
				dup = true
				break
			}
		}
		if !dup && len(src) < maxSourcesPerSlot {
			r.pendingSrc[k] = append(src, stateKey)
		}
	}
	n := len(r.pending)
	r.pendingMu.Unlock()
	if n >= MaxGitContextBatch {
		select {
		case r.flushNow <- struct{}{}:
		default:
		}
	}
}

// pendingCount returns the number of entries awaiting upload.
func (r *Resolver) pendingCount() int {
	r.pendingMu.Lock()
	defer r.pendingMu.Unlock()
	return len(r.pending)
}

// flushUploads POSTs pending entries in batches of at most
// MaxGitContextBatch until the backlog is empty or a request fails.
//
//   - success: the sent entries leave the backlog (unless a newer value for
//     the same key arrived mid-request) and are marked Uploaded in state.
//   - EndpointNotFoundError (404, old backend or route not deployed yet):
//     upload pauses for uploadPauseMin, doubling per consecutive 404 up to
//     uploadPauseMax, then re-probes. The backlog is kept.
//   - PermanentUploadError: that batch is dropped (and marked Uploaded so a
//     restart does not resend it); the rest continue.
//   - anything else (5xx after the uploader's own backoff, 401/403,
//     transport): the backlog is kept for the next interval.
func (r *Resolver) flushUploads(ctx context.Context) error {
	r.uploadMu.Lock()
	defer r.uploadMu.Unlock()
	// limit shrinks when the server answers 413 for a multi-entry batch:
	// the batch is split, not dropped.
	limit := MaxGitContextBatch
	for {
		if !r.uploadConfigured() {
			r.clearPending()
			return nil
		}
		if r.uploadPaused() {
			return nil
		}
		keys, batch := r.nextBatch(limit, MaxGitContextBatchBytes)
		if len(batch) == 0 {
			return nil
		}
		deviceID := ""
		if r.cfg.DeviceID != nil {
			deviceID = r.cfg.DeviceID()
		}
		err := r.uploaderRef.UploadGitContext(ctx, deviceID, r.cfg.Hostname, batch)
		if err == nil {
			r.resetUploadPause()
			r.removeSent(keys, batch)
			continue
		}
		var notFound endpointNotFoundError
		if errors.As(err, &notFound) {
			d := r.pauseUpload()
			r.log.Warn("cwdresolver: git-context endpoint missing, pausing upload (backlog kept)",
				"url", notFound.URL, "retry_in", d.String(), "pending", r.pendingCount())
			return nil
		}
		var permanent permanentUploadError
		if errors.As(err, &permanent) && permanent.Status == http.StatusRequestEntityTooLarge && len(batch) > 1 {
			limit = len(batch) / 2
			r.log.Warn("cwdresolver: git-context batch too large, splitting", "entries", len(batch), "next", limit)
			continue
		}
		if errors.As(err, &permanent) {
			r.log.Warn("cwdresolver: git-context batch rejected (dropped)", "entries", len(batch), "err", err)
			r.removeSent(keys, batch)
			continue
		}
		return err
	}
}

// nextBatch copies pending entries in key order (so batches are
// deterministic) until maxEntries entries or maxBytes of encoded entries.
// The first entry is always taken, so an oversized single entry is still
// attempted (and dropped on a 413) instead of wedging the backlog.
func (r *Resolver) nextBatch(maxEntries, maxBytes int) ([]string, []GitContextEntry) {
	r.pendingMu.Lock()
	defer r.pendingMu.Unlock()
	if len(r.pending) == 0 {
		return nil, nil
	}
	keys := make([]string, 0, len(r.pending))
	for k := range r.pending {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if maxEntries < 1 {
		maxEntries = 1
	}
	outKeys := make([]string, 0, min(len(keys), maxEntries))
	batch := make([]GitContextEntry, 0, cap(outKeys))
	size := 0
	for _, k := range keys {
		if len(batch) >= maxEntries {
			break
		}
		e := r.pending[k]
		n := encodedSize(e) + 1 // + separating comma
		if len(batch) > 0 && size+n > maxBytes {
			break
		}
		size += n
		outKeys = append(outKeys, k)
		batch = append(batch, e)
	}
	return outKeys, batch
}

// encodedSize is the length of e's JSON encoding.
func encodedSize(e GitContextEntry) int {
	b, err := json.Marshal(e)
	if err != nil {
		return 0
	}
	return len(b)
}

// removeSent drops acknowledged slots from the backlog and marks the state
// entries they carried Uploaded. A slot whose value changed mid-request is
// kept (the newer value still has to go out).
func (r *Resolver) removeSent(keys []string, sent []GitContextEntry) {
	type ack struct {
		src []string
		at  time.Time
	}
	var acks []ack
	r.pendingMu.Lock()
	for i, k := range keys {
		if cur, ok := r.pending[k]; ok && cur == sent[i] {
			delete(r.pending, k)
			if src := r.pendingSrc[k]; len(src) > 0 {
				acks = append(acks, ack{src: src, at: sent[i].CapturedAt})
			}
			delete(r.pendingSrc, k)
		}
	}
	r.pendingMu.Unlock()
	for _, a := range acks {
		r.state.markUploaded(a.src, a.at)
	}
}

func (r *Resolver) clearPending() {
	r.pendingMu.Lock()
	r.pending = map[string]GitContextEntry{}
	r.pendingSrc = map[string][]string{}
	r.pendingMu.Unlock()
}

// resolveCwd performs the full resolution for a single cwd. Always returns
// a populated entry (even for missing dirs / non-git dirs) so the backend
// knows we tried.
func (r *Resolver) resolveCwd(ctx context.Context, cwd string) CwdContextEntry {
	entry := CwdContextEntry{
		Hostname:        r.cfg.Hostname,
		Cwd:             cwd,
		CwdHash:         r.cwdHash(cwd),
		CapturedAt:      r.nowFn(),
		ResolverVersion: ResolverVersion,
	}
	info, err := os.Stat(cwd)
	if err != nil || !info.IsDir() {
		entry.Exists = false
		return entry
	}
	entry.Exists = true
	probeGit(ctx, r.gitRunner, r.cfg.GitTimeout, cwd, &entry)
	return entry
}

func (r *Resolver) runBackfill(ctx context.Context) {
	defer func() {
		if rec := recover(); rec != nil {
			r.log.Error("cwdresolver: backfill panicked", "panic", rec)
		}
	}()

	if hook := r.backfillHook; hook != nil {
		hook()
	}

	// 1. Re-enqueue stale or interesting existing state entries.
	now := r.nowFn()
	for _, entry := range r.state.snapshot() {
		if ctx.Err() != nil {
			return
		}
		if entry.Kind == KindTouchedPath {
			if r.isFresh(entry) {
				continue
			}
			if _, err := os.Stat(entry.Cwd); err != nil {
				// The repo is gone; forget it rather than re-stat forever.
				r.state.delete(entry.CwdHash)
				continue
			}
			r.touchHot.forget(entry.Cwd)
			r.EnqueueTouched(entry.Cwd)
			continue
		}
		if !r.isFresh(entry) {
			r.Enqueue(entry.Cwd)
			continue
		}
		// If dir existed but was not yet a git repo, recheck in case the user
		// ran `git init` since.
		if entry.Exists && !entry.IsGitRepo {
			r.Enqueue(entry.Cwd)
		}
	}

	// 2. Scan recently-modified transcripts for fresh cwds.
	cutoff := now.Add(-24 * time.Hour)
	for _, root := range r.cfg.TranscriptRoots {
		r.scanTranscriptsForCwd(ctx, root, cutoff)
	}
}

// scanTranscriptsForCwd walks a transcript root for files modified since
// cutoff, samples a bounded prefix/suffix of each, and enqueues any cwd
// values found. The size cap keeps even multi-GB transcripts cheap.
func (r *Resolver) scanTranscriptsForCwd(ctx context.Context, root string, cutoff time.Time) {
	const sampleBytes = 32 * 1024
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			return nil
		}
		if d.IsDir() {
			return nil
		}
		if filepath.Ext(path) != ".jsonl" {
			return nil
		}
		info, err := d.Info()
		if err != nil || info.ModTime().Before(cutoff) {
			return nil
		}
		r.sampleFileForCwd(path, info.Size(), sampleBytes)
		return nil
	})
}

func (r *Resolver) sampleFileForCwd(path string, size int64, sampleBytes int64) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()

	// The tail inherits the head's cwd (same session). Kept local rather
	// than via ObserveFile so a sample of old bytes never overwrites the
	// live tailer's per-transcript cwd.
	lastCwd := ""
	head := make([]byte, minInt64(sampleBytes, size))
	if n, err := io.ReadFull(f, head); err == nil || errors.Is(err, io.ErrUnexpectedEOF) {
		lastCwd = r.observe(head[:n], "")
	}
	if size > sampleBytes*2 {
		tail := make([]byte, sampleBytes)
		if _, err := f.Seek(size-int64(sampleBytes), io.SeekStart); err == nil {
			if n, err := io.ReadFull(f, tail); err == nil || errors.Is(err, io.ErrUnexpectedEOF) {
				r.observe(tail[:n], lastCwd)
			}
		}
	}
}

func (r *Resolver) cwdHash(cwd string) string {
	sum := sha256.Sum256([]byte(r.cfg.Hostname + "\x00" + cwd))
	return hex.EncodeToString(sum[:])
}

// touchedHash keys a touched_path state entry by repo root. The kind prefix
// keeps it distinct from a cwd entry for the same directory.
func (r *Resolver) touchedHash(root string) string {
	sum := sha256.Sum256([]byte(r.cfg.Hostname + "\x00" + KindTouchedPath + "\x00" + root))
	return hex.EncodeToString(sum[:])
}

// uploadConfigured reports whether upload is on in config and an uploader
// is wired. It never changes over the process lifetime.
func (r *Resolver) uploadConfigured() bool {
	return r.cfg.UploadEnabled && r.uploaderRef != nil
}

// uploadEnabled reports whether a POST would be attempted right now.
func (r *Resolver) uploadEnabled() bool {
	return r.uploadConfigured() && !r.uploadPaused()
}

func (r *Resolver) uploadPaused() bool {
	r.pauseMu.Lock()
	defer r.pauseMu.Unlock()
	return r.nowFn().Before(r.pausedUntil)
}

// pauseUpload starts (or doubles) the 404 back-off and returns its length.
func (r *Resolver) pauseUpload() time.Duration {
	r.pauseMu.Lock()
	defer r.pauseMu.Unlock()
	d := r.pauseBackoff * 2
	if d < uploadPauseMin {
		d = uploadPauseMin
	}
	if d > uploadPauseMax {
		d = uploadPauseMax
	}
	r.pauseBackoff = d
	r.pausedUntil = r.nowFn().Add(d)
	return d
}

func (r *Resolver) resetUploadPause() {
	r.pauseMu.Lock()
	r.pauseBackoff = 0
	r.pausedUntil = time.Time{}
	r.pauseMu.Unlock()
}

// --- Error sentinels used by the uploader to signal the resolver's policy.

// EndpointNotFoundError is what uploaders return for a 404 on the
// git-context endpoint. The resolver pauses upload with back-off on receipt.
type EndpointNotFoundError struct{ URL string }

func (e EndpointNotFoundError) Error() string {
	return fmt.Sprintf("cwdresolver: endpoint not found: %s", e.URL)
}

type endpointNotFoundError = EndpointNotFoundError

// PermanentUploadError signals a non-retryable upload failure (4xx other
// than 404). Resolver logs and moves on.
type PermanentUploadError struct {
	Status int
	Body   string
}

func (e PermanentUploadError) Error() string {
	return fmt.Sprintf("cwdresolver: permanent upload error (%d): %s", e.Status, e.Body)
}

type permanentUploadError = PermanentUploadError

// --- helpers

func minInt64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

// unescapeJSONString reverses the minimal subset of JSON string escapes that
// can show up inside a cwd value on disk: backslash, quote, forward slash.
// We deliberately don't try to handle \uXXXX — paths with non-ASCII codepoints
// are rare in cwds, and the worst case is we enqueue an unresolvable path.
func unescapeJSONString(s string) string {
	if len(s) == 0 {
		return s
	}
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '\\' && i+1 < len(s) {
			next := s[i+1]
			switch next {
			case '\\', '"', '/':
				out = append(out, next)
				i++
				continue
			}
		}
		out = append(out, c)
	}
	return string(out)
}

// --- internal hot cache (small LRU-ish set keyed by cwd).

// hotCache is a bounded "seen within ttl" set. order records insertion order
// for eviction; it may hold stale duplicates (a key that expired and was
// re-marked appears twice), so it is compacted whenever it outgrows the live
// set — otherwise a long-lived daemon that keeps re-marking the same keys
// after each expiry grows order without bound.
type hotCache struct {
	mu     sync.Mutex
	cap    int
	ttl    time.Duration
	now    func() time.Time
	stamps map[string]time.Time
	order  []string
}

func newHotCache(cap int, ttl time.Duration, now func() time.Time) *hotCache {
	return &hotCache{cap: cap, ttl: ttl, now: now, stamps: map[string]time.Time{}}
}

func (h *hotCache) seen(cwd string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	t, ok := h.stamps[cwd]
	if !ok {
		return false
	}
	if h.now().Sub(t) >= h.ttl {
		delete(h.stamps, cwd)
		return false
	}
	return true
}

func (h *hotCache) forget(key string) {
	h.mu.Lock()
	delete(h.stamps, key)
	h.mu.Unlock()
}

func (h *hotCache) mark(cwd string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, exists := h.stamps[cwd]; !exists {
		h.order = append(h.order, cwd)
	}
	h.stamps[cwd] = h.now()
	if len(h.stamps) > h.cap {
		h.compact()
		// Evict oldest ~10% to amortize.
		drop := len(h.order) / 10
		if drop < 1 {
			drop = 1
		}
		for _, k := range h.order[:drop] {
			delete(h.stamps, k)
		}
		h.order = append([]string(nil), h.order[drop:]...)
		return
	}
	if len(h.order) > 2*len(h.stamps)+64 {
		h.compact()
	}
}

// compact rewrites order to hold each live key exactly once, at its most
// recent position. Caller holds mu.
func (h *hotCache) compact() {
	keep := make([]string, 0, len(h.stamps))
	seen := make(map[string]struct{}, len(h.stamps))
	for i := len(h.order) - 1; i >= 0; i-- {
		k := h.order[i]
		if _, live := h.stamps[k]; !live {
			continue
		}
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		keep = append(keep, k)
	}
	for i, j := 0, len(keep)-1; i < j; i, j = i+1, j-1 {
		keep[i], keep[j] = keep[j], keep[i]
	}
	h.order = keep
}

// --- snapshot helper used by tests as well

// snapshot returns entries sorted by cwd for deterministic tests.
func (r *Resolver) snapshot() []CwdContextEntry {
	entries := r.state.snapshot()
	sort.Slice(entries, func(i, j int) bool { return entries[i].Cwd < entries[j].Cwd })
	return entries
}
