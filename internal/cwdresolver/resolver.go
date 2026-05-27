// Package cwdresolver resolves a working directory to its git context
// (remote URL, repo slug, branch, commit) at the moment the directory still
// exists on disk, and ships that context to Neura.
//
// The resolver is driven from two sources:
//
//  1. Inline: the watcher/tailer calls (*Resolver).Observe with new bytes
//     read from a transcript file. A regex extracts any "cwd":"..." values
//     and they are enqueued for resolution.
//  2. Periodic: a backfill ticker re-scans state entries past their TTL and
//     re-resolves them, plus walks the transcript roots for recently
//     modified files and enqueues any cwd not yet known.
package cwdresolver

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"sync"
	"time"
)

// ResolverVersion is the current resolver logic version. Bump when the
// resolution algorithm changes in a way that should force re-resolution.
const ResolverVersion = 1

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
}

// ContextUploader ships resolved cwd entries to a remote endpoint. The
// concrete uploader.Client satisfies this interface implicitly.
type ContextUploader interface {
	UploadCwdContext(ctx context.Context, entry CwdContextEntry) error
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
	cfg         Config
	log         *slog.Logger
	state       *stateFile
	hot         *hotCache
	cwdRegex    *regexp.Regexp
	uploadOK    bool // atomically degrades to false on 404
	uploadOKMu  sync.RWMutex
	queueCh     chan string
	gitRunner   gitRunner
	nowFn       func() time.Time
	uploaderRef ContextUploader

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
		uploadOK:    cfg.UploadEnabled,
		queueCh:     make(chan string, 1024),
		gitRunner:   runner,
		nowFn:       now,
		uploaderRef: cfg.Uploader,
		backfillSem: make(chan struct{}, 1),
	}
	return r, nil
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
			if err := r.state.flush(); err != nil {
				r.log.Warn("cwdresolver: final flush failed", "err", err)
			}
			return nil
		case cwd := <-r.queueCh:
			r.resolveAndShip(ctx, cwd)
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
	if cwd == "" {
		return
	}
	if r.hot.seen(cwd) {
		return
	}
	// Check TTL against state — if a fresh resolved entry exists, skip.
	if entry, ok := r.state.get(r.cwdHash(cwd)); ok {
		age := r.nowFn().Sub(entry.CapturedAt)
		if age < r.cfg.TTL && entry.Exists && entry.IsGitRepo {
			return
		}
	}
	r.hot.mark(cwd)
	select {
	case r.queueCh <- cwd:
	default:
		// Queue full — log and drop; backfill will retry.
		r.log.Debug("cwdresolver: queue full, dropping", "cwd", cwd)
	}
}

// Observe scans new transcript bytes for cwd values and enqueues each.
func (r *Resolver) Observe(data []byte) {
	if len(data) == 0 {
		return
	}
	matches := r.cwdRegex.FindAllSubmatch(data, -1)
	for _, m := range matches {
		if len(m) < 2 {
			continue
		}
		// Unescape minimal JSON escapes for backslashes and quotes — most
		// real cwds are plain absolute paths, but be defensive.
		r.Enqueue(unescapeJSONString(string(m[1])))
	}
}

// Flush forces a state write. Safe to call from any goroutine — the state
// file has its own mutex — and crucially safe to call after Start has
// returned (which is the shutdown path).
func (r *Resolver) Flush(_ context.Context) error {
	return r.state.flush()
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
	if !r.uploadEnabled() || r.uploaderRef == nil {
		return
	}
	if err := r.uploaderRef.UploadCwdContext(ctx, entry); err != nil {
		var notFound endpointNotFoundError
		if errors.As(err, &notFound) {
			r.log.Warn("cwdresolver: upload endpoint missing, degrading to local-only", "cwd", cwd)
			r.disableUpload()
			return
		}
		var permanent permanentUploadError
		if errors.As(err, &permanent) {
			r.log.Warn("cwdresolver: upload rejected (no retry)", "cwd", cwd, "err", err)
			return
		}
		r.log.Warn("cwdresolver: upload failed (will retry next backfill)", "cwd", cwd, "err", err)
	}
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
		if now.Sub(entry.CapturedAt) >= r.cfg.TTL {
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

	head := make([]byte, minInt64(sampleBytes, size))
	if n, err := io.ReadFull(f, head); err == nil || errors.Is(err, io.ErrUnexpectedEOF) {
		r.Observe(head[:n])
	}
	if size > sampleBytes*2 {
		tail := make([]byte, sampleBytes)
		if _, err := f.Seek(size-int64(sampleBytes), io.SeekStart); err == nil {
			if n, err := io.ReadFull(f, tail); err == nil || errors.Is(err, io.ErrUnexpectedEOF) {
				r.Observe(tail[:n])
			}
		}
	}
}

func (r *Resolver) cwdHash(cwd string) string {
	sum := sha256.Sum256([]byte(r.cfg.Hostname + "\x00" + cwd))
	return hex.EncodeToString(sum[:])
}

func (r *Resolver) uploadEnabled() bool {
	r.uploadOKMu.RLock()
	defer r.uploadOKMu.RUnlock()
	return r.uploadOK
}

func (r *Resolver) disableUpload() {
	r.uploadOKMu.Lock()
	r.uploadOK = false
	r.uploadOKMu.Unlock()
}

// --- Error sentinels used by the uploader to signal the resolver's policy.

// EndpointNotFoundError is what uploaders return for a 404 on the cwd
// endpoint. Resolver degrades to local-only on receipt.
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

func (h *hotCache) mark(cwd string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, exists := h.stamps[cwd]; !exists {
		h.order = append(h.order, cwd)
	}
	h.stamps[cwd] = h.now()
	if len(h.stamps) > h.cap {
		// Evict oldest ~10% to amortize.
		drop := len(h.order) / 10
		if drop < 1 {
			drop = 1
		}
		for _, k := range h.order[:drop] {
			delete(h.stamps, k)
		}
		h.order = append([]string(nil), h.order[drop:]...)
	}
}

// --- snapshot helper used by tests as well

// snapshot returns entries sorted by cwd for deterministic tests.
func (r *Resolver) snapshot() []CwdContextEntry {
	entries := r.state.snapshot()
	sort.Slice(entries, func(i, j int) bool { return entries[i].Cwd < entries[j].Cwd })
	return entries
}

// ensure encoding/json import is used (in state.go we marshal entries).
var _ = json.Marshal
