// Package commitlog tails the agent-skills post-commit log
// (~/.neura/commit-log.jsonl) and ships each commit to Neura's
// POST /api/telemetry/commits.
//
// The global git hook (agent-skills hooks/git/agent-attribution.sh) appends
// one JSON line per commit:
//
//	{"event":"git_commit","v":1,"sha":"...","repo_remote_url":"...",
//	 "branch":"...","cwd":"...","committed_at":"...",
//	 "tool":"claude|codex|grok|cursor|human","session_id":"..."|null}
//
// Delivery contract:
//
//   - The file is tailed from a byte offset persisted in the daemon's shared
//     state store (source "git-commits"). The offset only advances after the
//     server acknowledged the batch (2xx) or permanently rejected it (4xx
//     other than 401/403/404/429), so a crash or network error re-sends at
//     most the unacknowledged batch; the server upserts on (repo, sha, user),
//     so a re-send is harmless.
//   - Rotation (inode change) and truncation (size < offset) restart at 0; a
//     missing file is simply skipped until it appears.
//   - Memory is bounded: the file is streamed through a fixed-size reader, a
//     batch holds at most MaxBatch commits / MaxBatchBytes of line bytes, and
//     a line longer than MaxLineBytes is discarded without being buffered.
//   - Every line is validated against the v1 schema and malformed lines are
//     dropped (counted, never sent). Only the seven commit fields are sent;
//     the hook's "event" / "v" envelope and any unknown keys never leave the
//     machine.
package commitlog

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/abhirupghosh/code-telemetry/internal/state"
)

// SourceName is the state-store key prefix for the commit log's offset.
const SourceName = "git-commits"

// Defaults. MaxBatch stays far under Neura's MAX_BATCH_SIZE (1000); the
// byte cap keeps one request body small regardless of path lengths.
const (
	DefaultPollInterval  = 10 * time.Second
	DefaultMaxBatch      = 500
	DefaultMaxBatchBytes = 512 * 1024
	DefaultMaxLineBytes  = 16 * 1024

	readBufferBytes = 32 * 1024

	uploadPauseMin = time.Hour
	uploadPauseMax = 24 * time.Hour
)

// Field caps mirror Neura's CommitUpload model (api_telemetry.py): a value
// over any of these would earn a 422 for the whole batch, so such lines are
// dropped locally instead.
const (
	maxRemoteLen  = 2048
	maxBranchLen  = 1024
	maxCwdLen     = 4096
	maxSessionLen = 255
)

var shaRE = regexp.MustCompile(`^[0-9a-f]{40}([0-9a-f]{24})?$`)

var validTools = map[string]bool{
	"claude": true, "codex": true, "grok": true, "cursor": true, "human": true,
}

// Commit is one item of the POST /api/telemetry/commits body. Field names
// match Neura's CommitUpload exactly; note the hook's "repo_remote_url" is
// sent as "remote_url".
type Commit struct {
	SHA         string  `json:"sha"`
	RemoteURL   string  `json:"remote_url"`
	Branch      *string `json:"branch"`
	Cwd         *string `json:"cwd"`
	CommittedAt string  `json:"committed_at"`
	Tool        string  `json:"tool"`
	SessionID   *string `json:"session_id"`
}

// Uploader ships one batch. Implementations map HTTP outcomes to the error
// types below.
type Uploader interface {
	UploadCommits(ctx context.Context, commits []Commit) error
}

// Store is the subset of *state.Store the tailer needs.
type Store interface {
	Get(source, path string) (state.FileState, bool)
	Put(f state.FileState)
	Flush() error
}

// EndpointNotFoundError: 404 from a backend without the commits route.
// Upload pauses with back-off; the offset is kept.
type EndpointNotFoundError struct{ URL string }

func (e EndpointNotFoundError) Error() string {
	return "commitlog: endpoint not found: " + e.URL
}

// PermanentUploadError: a non-retryable 4xx. The batch is skipped.
type PermanentUploadError struct {
	Status int
	Body   string
}

func (e PermanentUploadError) Error() string {
	return fmt.Sprintf("commitlog: permanent upload error (%d): %s", e.Status, e.Body)
}

// Config controls a Tailer.
type Config struct {
	Path          string
	PollInterval  time.Duration
	MaxBatch      int
	MaxBatchBytes int
	MaxLineBytes  int
	Uploader      Uploader
	Store         Store
	Logger        *slog.Logger
	// Now is a test seam; nil means time.Now.
	Now func() time.Time
}

// Stats counts what the tailer has done since start.
type Stats struct {
	Sent      uint64
	Dropped   uint64
	Batches   uint64
	Failures  uint64
	PausedTil time.Time
}

// Tailer ships the commit log. Safe for one Start goroutine plus concurrent
// Stats readers.
type Tailer struct {
	cfg Config
	log *slog.Logger

	mu          sync.Mutex
	stats       Stats
	pauseUntil  time.Time
	pauseLength time.Duration
}

// New validates cfg and fills defaults.
func New(cfg Config) (*Tailer, error) {
	if cfg.Path == "" {
		return nil, errors.New("commitlog: path required")
	}
	if cfg.Uploader == nil || cfg.Store == nil {
		return nil, errors.New("commitlog: uploader and store required")
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if cfg.MaxBatch <= 0 {
		cfg.MaxBatch = DefaultMaxBatch
	}
	if cfg.MaxBatchBytes <= 0 {
		cfg.MaxBatchBytes = DefaultMaxBatchBytes
	}
	if cfg.MaxLineBytes <= 0 {
		cfg.MaxLineBytes = DefaultMaxLineBytes
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &Tailer{cfg: cfg, log: log}, nil
}

// Stats returns a snapshot.
func (t *Tailer) Stats() Stats {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.stats
	s.PausedTil = t.pauseUntil
	return s
}

// Start syncs immediately, then every PollInterval, until ctx is done.
func (t *Tailer) Start(ctx context.Context) error {
	tick := time.NewTicker(t.cfg.PollInterval)
	defer tick.Stop()
	for {
		if _, err := t.SyncOnce(ctx); err != nil && ctx.Err() == nil {
			t.log.Warn("commit log sync failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}

// SyncOnce ships every complete line currently past the persisted offset,
// one bounded batch at a time. It returns the number of commits the server
// acknowledged. An error leaves the offset at the first unacknowledged
// batch.
func (t *Tailer) SyncOnce(ctx context.Context) (int, error) {
	t.mu.Lock()
	paused := t.cfg.Now().Before(t.pauseUntil)
	t.mu.Unlock()
	if paused {
		return 0, nil
	}

	info, err := os.Stat(t.cfg.Path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	if !info.Mode().IsRegular() {
		// Never open a FIFO/device: a read could block forever.
		return 0, fmt.Errorf("commitlog: %s is not a regular file", t.cfg.Path)
	}
	f, err := os.Open(t.cfg.Path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	// Re-stat the opened descriptor so inode and size describe exactly the
	// file we read (the path may have been rotated between Stat and Open).
	info, err = f.Stat()
	if err != nil {
		return 0, err
	}
	if !info.Mode().IsRegular() {
		return 0, fmt.Errorf("commitlog: %s is not a regular file", t.cfg.Path)
	}
	inode := inodeOf(info)
	size := info.Size()

	prev, _ := t.cfg.Store.Get(SourceName, t.cfg.Path)
	offset := prev.SyncedOffset
	switch {
	case inode == 0:
		// No inode (exotic filesystem): rotation is undetectable, so only
		// truncation can reset. The server upsert absorbs any re-send.
	case prev.Inode != 0 && prev.Inode != inode:
		t.log.Info("commit log rotated, restarting at 0", "path", t.cfg.Path)
		offset = 0
	}
	if size < offset {
		t.log.Warn("commit log truncated, restarting at 0",
			"path", t.cfg.Path, "prev_offset", offset, "size", size)
		offset = 0
	}
	if offset != prev.SyncedOffset || (inode != 0 && prev.Inode != inode) {
		t.commitOffset(inode, offset, size, info.ModTime().UnixNano())
	}
	if offset >= size {
		return 0, nil
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return 0, err
	}
	// Read only up to the size observed now; bytes appended mid-sync are
	// picked up next tick.
	r := bufio.NewReaderSize(io.LimitReader(f, size-offset), readBufferBytes)

	sent := 0
	for offset < size {
		if err := ctx.Err(); err != nil {
			return sent, err
		}
		batch, next, dropped, err := t.readBatch(r, offset)
		if err != nil {
			return sent, err
		}
		if next == offset {
			// Only a partial (unterminated) line remains.
			break
		}
		if len(batch) > 0 {
			if err := t.upload(ctx, batch); err != nil {
				var nf EndpointNotFoundError
				var perm PermanentUploadError
				switch {
				case errors.As(err, &nf):
					t.pause()
					return sent, err
				case errors.As(err, &perm):
					t.log.Warn("commit batch rejected permanently; skipping",
						"status", perm.Status, "commits", len(batch))
					t.addDropped(uint64(len(batch)))
				default:
					t.mu.Lock()
					t.stats.Failures++
					t.mu.Unlock()
					return sent, err
				}
			} else {
				sent += len(batch)
				t.mu.Lock()
				t.stats.Sent += uint64(len(batch))
				t.stats.Batches++
				t.pauseLength = 0
				t.mu.Unlock()
			}
		}
		if dropped > 0 {
			t.addDropped(uint64(dropped))
			t.log.Warn("dropped malformed commit log lines", "count", dropped)
		}
		offset = next
		t.commitOffset(inode, offset, size, info.ModTime().UnixNano())
	}
	return sent, nil
}

// readBatch reads complete lines from r (positioned at offset) until the
// batch is full or no complete line remains. next is the byte offset just
// past the last complete line consumed.
func (t *Tailer) readBatch(r *bufio.Reader, offset int64) (batch []Commit, next int64, dropped int, err error) {
	next = offset
	batchBytes := 0
	seen := map[string]bool{}
	for len(batch) < t.cfg.MaxBatch && batchBytes < t.cfg.MaxBatchBytes {
		line, n, complete, oversized, rerr := t.readLine(r)
		if !complete {
			// Unterminated tail: the hook's append is still in flight (or
			// the file ends without "\n"). Leave it for the next tick.
			if rerr != nil && !errors.Is(rerr, io.EOF) {
				return batch, next, dropped, rerr
			}
			return batch, next, dropped, nil
		}
		next += int64(n)
		if oversized {
			dropped++
			continue
		}
		c, ok := ParseLine(line)
		if !ok {
			if len(strings.TrimSpace(string(line))) > 0 {
				dropped++
			}
			continue
		}
		if seen[c.SHA] {
			continue // same commit twice in one batch; the server would merge them anyway
		}
		seen[c.SHA] = true
		batch = append(batch, c)
		batchBytes += n
	}
	return batch, next, dropped, nil
}

// readLine returns one line without its newline. n is the number of bytes
// consumed including the newline. A line longer than MaxLineBytes is
// consumed (up to its newline) without being retained: oversized=true.
// complete=false means EOF arrived before a newline; nothing that belongs to
// the partial line counts as consumed, and the caller must stop.
func (t *Tailer) readLine(r *bufio.Reader) (line []byte, n int, complete, oversized bool, err error) {
	var buf []byte
	for {
		chunk, rerr := r.ReadSlice('\n')
		n += len(chunk)
		if !oversized {
			if len(buf)+len(chunk) > t.cfg.MaxLineBytes+1 {
				oversized = true
				buf = nil
			} else {
				buf = append(buf, chunk...)
			}
		}
		if rerr == nil {
			if oversized {
				return nil, n, true, true, nil
			}
			return buf[:len(buf)-1], n, true, false, nil
		}
		if errors.Is(rerr, bufio.ErrBufferFull) {
			continue
		}
		return nil, 0, false, false, rerr
	}
}

// hookLine is the v1 schema. Pointer fields distinguish "absent" from
// "empty"; json.RawMessage lets us type-check session_id and v.
type hookLine struct {
	Event         *string         `json:"event"`
	V             json.RawMessage `json:"v"`
	SHA           *string         `json:"sha"`
	RepoRemoteURL *string         `json:"repo_remote_url"`
	Branch        *string         `json:"branch"`
	Cwd           *string         `json:"cwd"`
	CommittedAt   *string         `json:"committed_at"`
	Tool          *string         `json:"tool"`
	SessionID     json.RawMessage `json:"session_id"`
}

// ParseLine validates one hook line against the v1 schema and projects it
// onto the wire shape. ok=false means the line must be dropped: it is not
// valid v1, or Neura could not key it (no remote), or a field exceeds the
// server's limits (which would 422 the whole batch).
func ParseLine(line []byte) (Commit, bool) {
	var h hookLine
	if !utf8.Valid(line) {
		return Commit{}, false
	}
	if err := json.Unmarshal(line, &h); err != nil {
		return Commit{}, false
	}
	if h.Event == nil || *h.Event != "git_commit" {
		return Commit{}, false
	}
	var v int
	if len(h.V) == 0 || json.Unmarshal(h.V, &v) != nil || v != 1 {
		return Commit{}, false
	}
	if h.SHA == nil || !shaRE.MatchString(*h.SHA) {
		return Commit{}, false
	}
	if h.RepoRemoteURL == nil || h.Branch == nil || h.Cwd == nil ||
		h.CommittedAt == nil || h.Tool == nil || len(h.SessionID) == 0 {
		return Commit{}, false
	}
	if !validTools[*h.Tool] {
		return Commit{}, false
	}
	remote := strings.TrimSpace(*h.RepoRemoteURL)
	if remote == "" || len(remote) > maxRemoteLen || hasNUL(remote) {
		// Neura keys a commit on the repo; with no remote it would only be
		// counted as rejected, so it is not worth sending.
		return Commit{}, false
	}
	if strings.Contains(remote, "://") && authorityHasUserinfo(remote) {
		// The hook strips credentials; a line that still carries userinfo
		// did not come from it. Never forward a possible secret.
		return Commit{}, false
	}
	if len(*h.Branch) > maxBranchLen || len(*h.Cwd) > maxCwdLen ||
		hasNUL(*h.Branch) || hasNUL(*h.Cwd) {
		return Commit{}, false
	}
	at, err := time.Parse(time.RFC3339, *h.CommittedAt)
	if err != nil {
		return Commit{}, false
	}
	var session *string
	if string(h.SessionID) != "null" {
		var s string
		if json.Unmarshal(h.SessionID, &s) != nil || s == "" ||
			len(s) > maxSessionLen || hasNUL(s) {
			return Commit{}, false
		}
		session = &s
	}
	return Commit{
		SHA:         *h.SHA,
		RemoteURL:   remote,
		Branch:      nonEmpty(*h.Branch),
		Cwd:         nonEmpty(*h.Cwd),
		CommittedAt: at.Format(time.RFC3339),
		Tool:        *h.Tool,
		SessionID:   session,
	}, true
}

func nonEmpty(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func hasNUL(s string) bool { return strings.IndexByte(s, 0) >= 0 }

func authorityHasUserinfo(u string) bool {
	rest := u[strings.Index(u, "://")+3:]
	end := strings.IndexAny(rest, "/?#")
	if end < 0 {
		end = len(rest)
	}
	return strings.Contains(rest[:end], "@")
}

func (t *Tailer) upload(ctx context.Context, batch []Commit) error {
	return t.cfg.Uploader.UploadCommits(ctx, batch)
}

func (t *Tailer) addDropped(n uint64) {
	t.mu.Lock()
	t.stats.Dropped += n
	t.mu.Unlock()
}

func (t *Tailer) pause() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.pauseLength == 0 {
		t.pauseLength = uploadPauseMin
	} else {
		t.pauseLength *= 2
		if t.pauseLength > uploadPauseMax {
			t.pauseLength = uploadPauseMax
		}
	}
	t.pauseUntil = t.cfg.Now().Add(t.pauseLength)
	t.log.Info("commits endpoint not found; pausing upload", "for", t.pauseLength)
}

// commitOffset persists the offset and flushes the store right away, so an
// acknowledged batch is not re-sent after a crash in the daemon's 5s flush
// window.
func (t *Tailer) commitOffset(inode uint64, offset, size, mtime int64) {
	t.cfg.Store.Put(state.FileState{
		Source:       SourceName,
		Path:         t.cfg.Path,
		Inode:        inode,
		SyncedOffset: offset,
		Size:         size,
		MtimeUnix:    mtime,
		LastSyncedAt: t.cfg.Now().UTC(),
	})
	if err := t.cfg.Store.Flush(); err != nil {
		t.log.Warn("state flush failed", "err", err)
	}
}

func inodeOf(info os.FileInfo) uint64 {
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		return uint64(st.Ino)
	}
	return 0
}
