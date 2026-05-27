package conductor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// MetaUploader ships ConductorSessionMeta documents to a remote
// endpoint. The concrete *uploader.Client satisfies this interface
// implicitly; defining the seam in this package avoids an import cycle
// (uploader already imports cwdresolver for the same reason).
type MetaUploader interface {
	UploadConductorSessionMeta(ctx context.Context, entry ConductorSessionMeta, idempotencyKey string) error
}

// EndpointNotFoundError is what uploaders return for a 404 on the
// conductor-session-meta endpoint. On receipt, the reader flips into
// local-only mode for the rest of the daemon's lifetime — same policy
// as cwdresolver. A daemon restart re-enables uploads.
type EndpointNotFoundError struct{ URL string }

func (e EndpointNotFoundError) Error() string {
	return fmt.Sprintf("conductor: endpoint not found: %s", e.URL)
}

// PermanentUploadError signals a non-retryable upload failure (non-404
// 4xx). Reader logs and moves on without disabling future uploads.
type PermanentUploadError struct {
	Status int
	Body   string
}

func (e PermanentUploadError) Error() string {
	return fmt.Sprintf("conductor: permanent upload error (%d): %s", e.Status, e.Body)
}

// Config configures a Reader.
type Config struct {
	// Enabled, when false, makes New return a no-op Reader whose Start
	// returns immediately. The daemon uses this as the kill switch.
	Enabled bool

	// DBPath defaults to DefaultDBPath() (macOS). On non-macOS hosts
	// IsConductorPresent always returns false so DBPath is irrelevant.
	DBPath string

	// PollInterval defaults to 15 minutes. Conductor metadata is
	// low-churn — sessions update on user input, workspaces on PR
	// activity — so we don't need to poll aggressively.
	PollInterval time.Duration

	// StatePath defaults to <state-dir>/code-telemetry/conductor.json.
	StatePath string

	Hostname      string
	Uploader      MetaUploader
	Logger        *slog.Logger
	UploadEnabled bool

	IncludeAttachmentCount  bool
	IncludeDiffCommentCount bool

	// nowFn is a test seam.
	nowFn func() time.Time

	// detector is a test seam for the Conductor-present gate. When nil,
	// the Reader uses defaultDetector (which wraps IsConductorPresent).
	// Tests inject this to exercise the gate's branches on any OS.
	detector func() bool
}

// defaultDetector wraps IsConductorPresent so the gate can be overridden
// in tests without touching the production detection code.
var defaultDetector = func(dbPath string) bool { return IsConductorPresent(dbPath) }

// Reader polls the Conductor SQLite DB on a schedule and ships changed
// session metadata to the configured uploader.
type Reader struct {
	cfg      Config
	log      *slog.Logger
	state    *stateFile
	uploadMu sync.RWMutex
	uploadOK bool
	nowFn    func() time.Time
	detector func() bool
}

// New constructs a Reader. It does not open the DB or start any
// goroutines — call Start. New is safe to call when Conductor is not
// installed; the returned Reader will simply be inert.
func New(cfg Config) (*Reader, error) {
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 15 * time.Minute
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Hostname == "" {
		if h, err := os.Hostname(); err == nil {
			cfg.Hostname = h
		}
	}
	if cfg.DBPath == "" {
		cfg.DBPath = DefaultDBPath()
	}
	if cfg.StatePath == "" {
		return nil, errors.New("conductor: StatePath required")
	}
	if err := os.MkdirAll(filepath.Dir(cfg.StatePath), 0o755); err != nil {
		return nil, err
	}
	st, err := loadStateFile(cfg.StatePath)
	if err != nil {
		return nil, err
	}
	now := cfg.nowFn
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	detector := cfg.detector
	if detector == nil {
		dbPath := cfg.DBPath
		detector = func() bool { return defaultDetector(dbPath) }
	}
	return &Reader{
		cfg:      cfg,
		log:      cfg.Logger,
		state:    st,
		uploadOK: cfg.UploadEnabled,
		nowFn:    now,
		detector: detector,
	}, nil
}

// Start runs the poll loop until ctx is done. It blocks. The first poll
// fires immediately (after a small jitter) so a fresh daemon catches
// existing Conductor state without waiting a full interval.
func (r *Reader) Start(ctx context.Context) error {
	if !r.cfg.Enabled {
		r.log.Info("conductor: reader disabled in config, exiting")
		return nil
	}
	if !r.detector() {
		r.log.Info("conductor: db not present, reader will not start",
			"db_path", r.cfg.DBPath)
		return nil
	}
	if !r.uploadEnabled() {
		r.log.Info("conductor: starting in local-only mode (upload disabled)")
	}

	// Immediate first poll so we don't make the user wait
	// PollInterval to see anything happen.
	r.poll(ctx)
	r.runCodexCoverageDiagnostic(ctx)

	ticker := time.NewTicker(r.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			if err := r.state.flush(); err != nil {
				r.log.Warn("conductor: final flush failed", "err", err)
			}
			return nil
		case <-ticker.C:
			r.poll(ctx)
		}
	}
}

// Flush forces a state write. Safe to call from any goroutine and after
// Start has returned (the shutdown path uses it).
func (r *Reader) Flush(_ context.Context) error {
	return r.state.flush()
}

// poll runs one DB read + upload cycle. Errors are logged but never
// returned — the loop keeps running so a transient hiccup (e.g.
// Conductor briefly locking during a checkpoint) doesn't kill the
// reader.
func (r *Reader) poll(ctx context.Context) {
	defer func() {
		if rec := recover(); rec != nil {
			r.log.Error("conductor: poll panicked", "panic", rec)
		}
	}()

	db, err := openReadOnly(r.cfg.DBPath)
	if err != nil {
		r.log.Warn("conductor: open db failed", "err", err)
		return
	}
	defer db.Close()

	watermark := r.state.emittedWatermark()
	rows, err := querySessions(ctx, db, watermark, QueryOptions{
		IncludeAttachmentCount:  r.cfg.IncludeAttachmentCount,
		IncludeDiffCommentCount: r.cfg.IncludeDiffCommentCount,
	})
	if err != nil {
		r.log.Warn("conductor: query failed", "err", err)
		return
	}

	emitted, skipped := 0, 0
	for _, row := range rows {
		if ctx.Err() != nil {
			break
		}
		if r.state.alreadyEmitted(row.ClaudeSessionID, row.LastUserMessageAt) {
			skipped++
			continue
		}
		row.Hostname = r.cfg.Hostname
		row.CapturedAt = r.nowFn()

		if r.uploadEnabled() && r.cfg.Uploader != nil {
			key := idempotencyKey(row.ClaudeSessionID, row.LastUserMessageAt)
			if err := r.cfg.Uploader.UploadConductorSessionMeta(ctx, row, key); err != nil {
				var notFound EndpointNotFoundError
				if errors.As(err, &notFound) {
					r.log.Warn("conductor: upload endpoint missing, degrading to local-only",
						"session_id", row.ClaudeSessionID)
					r.disableUpload()
					// Fall through and record state — once the
					// endpoint exists in a future deploy the daemon
					// can be restarted to drain.
				} else {
					var perm PermanentUploadError
					if errors.As(err, &perm) {
						r.log.Warn("conductor: upload rejected (no retry)",
							"session_id", row.ClaudeSessionID, "err", err)
					} else {
						// Retryable: don't record state. The same
						// row will be picked up on the next poll
						// because we won't have advanced its
						// watermark.
						r.log.Warn("conductor: upload failed (will retry)",
							"session_id", row.ClaudeSessionID, "err", err)
						continue
					}
				}
			}
		}

		r.state.recordEmitted(row.ClaudeSessionID, row.LastUserMessageAt)
		emitted++
	}

	if err := r.state.flush(); err != nil {
		r.log.Warn("conductor: state flush failed", "err", err)
	}
	if emitted > 0 || skipped > 0 {
		r.log.Info("conductor: poll complete",
			"emitted", emitted, "skipped", skipped, "rows", len(rows))
	}
}

func (r *Reader) uploadEnabled() bool {
	r.uploadMu.RLock()
	defer r.uploadMu.RUnlock()
	return r.uploadOK
}

func (r *Reader) disableUpload() {
	r.uploadMu.Lock()
	r.uploadOK = false
	r.uploadMu.Unlock()
}
