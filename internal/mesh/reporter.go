package mesh

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/abhirupghosh/code-telemetry/internal/version"
)

const (
	defaultReportInterval  = 10 * time.Second
	defaultNotFoundBackoff = 10 * time.Minute
	maxSessionsPerReport   = 200
)

var (
	sessionIDRE = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)
	validTools  = map[string]bool{
		"claude": true, "codex": true, "grok": true,
		"gemini": true, "t3": true, "devin": true,
	}
	validSurfaces = map[string]bool{
		"terminal": true, "background": true, "t3": true,
		"app_server": true, "hosted": true,
	}
	validLiveStates = map[string]bool{
		"busy": true, "idle": true, "waiting": true, "unknown": true,
	}
)

type sessionKey struct {
	tool string
	sid  string
}

// Config configures a Reporter.
type Config struct {
	Hostname           string
	OS                 string
	DaemonVersion      string
	ReportInterval     time.Duration
	NotFoundBackoff    time.Duration
	RepoOwnerAllowlist []string
	StateDir           string
	ClaudeSessionsDir  string
	Uploader           Uploader
	InboxClient        InboxClient // optional; defaults to Uploader if it implements InboxClient
	Logger             *slog.Logger

	// Test seams; nil uses production defaults.
	Now      func() time.Time
	PidAlive func(int) bool
}

// Reporter periodically collects live local agent sessions and posts a full
// snapshot to Neura.
type Reporter struct {
	cfg         Config
	log         *slog.Logger
	allowSet    map[string]bool
	git         *gitCache
	alive       func(int) bool
	nowFn       func() time.Time
	inboxClient InboxClient

	mu           sync.RWMutex
	hostID       string
	sessionIDs   map[sessionKey]string
	liveSessions map[sessionKey]bool
	lastLive     map[sessionKey]time.Time
}

// New validates cfg, applies defaults, and constructs a Reporter.
func New(cfg Config) (*Reporter, error) {
	if cfg.Uploader == nil {
		return nil, errors.New("mesh: uploader required")
	}
	if cfg.Hostname == "" {
		if h, err := os.Hostname(); err == nil {
			cfg.Hostname = h
		}
	}
	if cfg.Hostname == "" {
		return nil, errors.New("mesh: hostname required")
	}
	if cfg.OS == "" {
		cfg.OS = runtime.GOOS
	}
	if cfg.DaemonVersion == "" {
		cfg.DaemonVersion = version.Version
	}
	if cfg.ReportInterval <= 0 {
		cfg.ReportInterval = defaultReportInterval
	}
	if cfg.NotFoundBackoff <= 0 {
		cfg.NotFoundBackoff = defaultNotFoundBackoff
	}
	home, _ := os.UserHomeDir()
	if cfg.StateDir == "" && home != "" {
		cfg.StateDir = filepath.Join(home, ".neura", "mesh")
	}
	if cfg.ClaudeSessionsDir == "" && home != "" {
		cfg.ClaudeSessionsDir = filepath.Join(home, ".claude", "sessions")
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	alive := cfg.PidAlive
	if alive == nil {
		alive = pidAlive
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	inboxClient := cfg.InboxClient
	if inboxClient == nil {
		if ic, ok := cfg.Uploader.(InboxClient); ok {
			inboxClient = ic
		}
	}
	allow := make(map[string]bool, len(cfg.RepoOwnerAllowlist))
	for _, owner := range cfg.RepoOwnerAllowlist {
		if o := strings.ToLower(strings.TrimSpace(owner)); o != "" {
			allow[o] = true
		}
	}
	return &Reporter{
		cfg:          cfg,
		log:          log,
		allowSet:     allow,
		git:          newGitCache(nowFn),
		alive:        alive,
		nowFn:        nowFn,
		inboxClient:  inboxClient,
		sessionIDs:   make(map[sessionKey]string),
		liveSessions: make(map[sessionKey]bool),
		lastLive:     make(map[sessionKey]time.Time),
	}, nil
}

// HostID returns the server-assigned host_id from the most recent successful report.
func (r *Reporter) HostID() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.hostID
}

// SessionID returns the server-assigned session UUID for (tool, sid) from the
// most recent successful report.
func (r *Reporter) SessionID(tool, sid string) (string, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	id, ok := r.sessionIDs[sessionKey{tool: tool, sid: sid}]
	return id, ok
}

// IsLiveSession reports whether (tool, sid) was present in the most recent
// reported live session snapshot.
func (r *Reporter) IsLiveSession(tool, sid string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.liveSessions[sessionKey{tool: tool, sid: sid}]
}

func (r *Reporter) lastLiveAt(tool, sid string) (time.Time, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	t, ok := r.lastLive[sessionKey{tool: tool, sid: sid}]
	return t, ok
}

// Start posts a snapshot immediately, then every ReportInterval until ctx is
// cancelled. On HTTP 404 (EndpointNotFoundError) it backs off for
// NotFoundBackoff (default 10m) without logging at error level. Once host_id is
// first known and an InboxClient is available, it also launches the inbox loop
// and waits for it to exit before returning.
func (r *Reporter) Start(ctx context.Context) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	inboxStarted := false

	for {
		wait := r.cfg.ReportInterval
		if err := r.ReportOnce(ctx); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			var nf EndpointNotFoundError
			if errors.As(err, &nf) {
				wait = r.cfg.NotFoundBackoff
				r.log.Info("mesh: host report endpoint not found, backing off",
					"url", nf.URL, "retry_in", wait.String())
			} else {
				r.log.Warn("mesh: host report failed", "err", err)
			}
		}
		if !inboxStarted && r.inboxClient != nil && r.HostID() != "" {
			inbox, err := NewInbox(InboxConfig{
				Reporter:        r,
				Client:          r.inboxClient,
				StateDir:        r.cfg.StateDir,
				NotFoundBackoff: r.cfg.NotFoundBackoff,
				Logger:          r.log,
				Now:             r.nowFn,
			})
			if err != nil {
				r.log.Warn("mesh: failed to initialize inbox", "err", err)
			} else {
				inboxStarted = true
				wg.Add(1)
				go func() {
					defer wg.Done()
					if err := inbox.Start(ctx); err != nil && ctx.Err() == nil {
						r.log.Warn("mesh: inbox exited", "err", err)
					}
				}()
			}
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}

// ReportOnce collects live sessions from all sources, merges and filters them,
// posts the snapshot to Neura, and records the returned IDs.
func (r *Reporter) ReportOnce(ctx context.Context) error {
	claudeSessions, err := collectClaudeSessions(r.cfg.ClaudeSessionsDir, r.alive)
	if err != nil {
		r.log.Warn("mesh: read claude sessions failed", "err", err)
	}
	markerSessions, err := collectMarkerSessions(r.cfg.StateDir, r.alive)
	if err != nil {
		r.log.Warn("mesh: read marker sessions failed", "err", err)
	}

	merged := mergeSessions(claudeSessions, markerSessions)
	sessions := r.filterAndEnrich(ctx, merged)

	req := HostReport{
		Contract:      1,
		Hostname:      truncateRunes(r.cfg.Hostname, 255),
		OS:            truncateRunes(r.cfg.OS, 64),
		DaemonVersion: truncateRunes(r.cfg.DaemonVersion, 64),
		Capabilities:  []string{"hook-inbox"},
		Sessions:      sessions,
	}
	resp, err := r.cfg.Uploader.ReportMeshHost(ctx, req)
	if err != nil {
		return err
	}

	nextIDs := make(map[sessionKey]string, len(resp.Sessions))
	for _, s := range resp.Sessions {
		nextIDs[sessionKey{tool: s.Tool, sid: s.ExternalSessionID}] = s.SessionID
	}
	nextLive := make(map[sessionKey]bool, len(sessions))
	for _, s := range sessions {
		nextLive[sessionKey{tool: s.Tool, sid: s.ExternalSessionID}] = true
	}

	now := r.nowFn()
	r.mu.Lock()
	if resp.HostID != "" {
		r.hostID = resp.HostID
	}
	r.sessionIDs = nextIDs
	r.liveSessions = nextLive
	for k := range nextLive {
		r.lastLive[k] = now
	}
	if len(r.lastLive) > 512 {
		cutoff := now.Add(-48 * time.Hour)
		for k, ts := range r.lastLive {
			if !nextLive[k] && ts.Before(cutoff) {
				delete(r.lastLive, k)
			}
		}
	}
	r.mu.Unlock()
	return nil
}

func mergeSessions(claude, markers []Session) []Session {
	byKey := make(map[sessionKey]Session, len(claude)+len(markers))
	hasMarker := make(map[sessionKey]bool, len(markers))

	for _, m := range markers {
		k := sessionKey{tool: m.Tool, sid: m.ExternalSessionID}
		hasMarker[k] = true
		m.Reach = "next_turn"
		byKey[k] = m
	}
	for _, c := range claude {
		k := sessionKey{tool: c.Tool, sid: c.ExternalSessionID}
		if prev, exists := byKey[k]; exists {
			// Registry state, surface, and name win; fill gaps from prior/marker.
			if c.cwd == "" {
				c.cwd = prev.cwd
			}
			if c.StartedAt == nil {
				c.StartedAt = prev.StartedAt
			}
			if c.LastActivityAt == nil {
				c.LastActivityAt = prev.LastActivityAt
			}
			if c.tmuxPane == "" {
				c.tmuxPane = prev.tmuxPane
			}
		}
		if hasMarker[k] {
			c.Reach = "next_turn"
		} else {
			c.Reach = "notify_only"
		}
		byKey[k] = c
	}

	keys := make([]sessionKey, 0, len(byKey))
	for k := range byKey {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].tool != keys[j].tool {
			return keys[i].tool < keys[j].tool
		}
		return keys[i].sid < keys[j].sid
	})

	out := make([]Session, 0, len(keys))
	for _, k := range keys {
		s := byKey[k]
		if hasMarker[k] {
			s.Reach = "next_turn"
		}
		out = append(out, s)
	}
	return out
}

func (r *Reporter) filterAndEnrich(ctx context.Context, in []Session) []Session {
	out := make([]Session, 0, min(len(in), maxSessionsPerReport))
	for _, s := range in {
		if len(out) >= maxSessionsPerReport {
			break
		}
		if !validTools[s.Tool] || !sessionIDRE.MatchString(s.ExternalSessionID) {
			continue
		}
		gi := r.git.resolve(ctx, s.cwd)
		if gi.Repo == "" || !r.ownerAllowed(gi.Repo) {
			continue
		}
		s.Repo = gi.Repo
		s.Branch = truncateRunes(gi.Branch, 255)
		s.TicketID = gi.TicketID
		s.Name = truncateRunes(s.Name, 255)
		if !validSurfaces[s.Surface] {
			s.Surface = "terminal"
		}
		if !validLiveStates[s.State] {
			s.State = "unknown"
		}
		out = append(out, s)
	}
	return out
}

func (r *Reporter) ownerAllowed(repo string) bool {
	owner, _, ok := strings.Cut(repo, "/")
	if !ok {
		return false
	}
	return r.allowSet[strings.ToLower(owner)]
}

func truncateRunes(s string, max int) string {
	if len(s) <= max {
		return s
	}
	n := 0
	for i := range s {
		if n == max {
			return s[:i]
		}
		n++
	}
	return s
}
