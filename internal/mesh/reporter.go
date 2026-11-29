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

	"github.com/abhirupghosh/code-telemetry/internal/mesh/adapters"
	"github.com/abhirupghosh/code-telemetry/internal/version"
)

const (
	defaultReportInterval   = 10 * time.Second
	defaultNotFoundBackoff  = 10 * time.Minute
	maxSessionsPerReport    = 200
	maxWorkspaceScanEntries = 64
)

var (
	sessionIDRE = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	validTools  = map[string]bool{
		"claude": true, "codex": true, "grok": true,
		"gemini": true, "t3": true, "devin": true,
		"antigravity": true,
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
	T3UserdataDir      string
	T3Binary           string
	Adapters           *adapters.Registry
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
	homeDir     string
	allowSet    map[string]bool
	git         *gitCache
	alive       func(int) bool
	nowFn       func() time.Time
	inboxClient InboxClient
	adapters    *adapters.Registry

	mu           sync.RWMutex
	hostID       string
	sessionIDs   map[sessionKey]string
	liveSessions map[sessionKey]bool
	liveTargets  map[sessionKey]adapters.Target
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
	if cfg.T3UserdataDir == "" && home != "" {
		cfg.T3UserdataDir = filepath.Join(home, ".t3", "userdata")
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
	reg := cfg.Adapters
	if reg == nil {
		t3Dir := cfg.T3UserdataDir
		reg = adapters.NewRegistry(
			adapters.NewT3Adapter(cfg.T3Binary, func() bool {
				return isT3ServerAlive(t3Dir, alive)
			}),
		)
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
		homeDir:      home,
		allowSet:     allow,
		git:          newGitCache(nowFn),
		alive:        alive,
		nowFn:        nowFn,
		inboxClient:  inboxClient,
		adapters:     reg,
		sessionIDs:   make(map[sessionKey]string),
		liveSessions: make(map[sessionKey]bool),
		liveTargets:  make(map[sessionKey]adapters.Target),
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

// LiveTarget returns the wake Target metadata for (tool, sid) from the most
// recent reported live session snapshot.
func (r *Reporter) LiveTarget(tool, sid string) (adapters.Target, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	t, ok := r.liveTargets[sessionKey{tool: tool, sid: sid}]
	return t, ok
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
				Adapters:        r.adapters,
				LiveTarget:      r.LiveTarget,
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
	t3Sessions, claimedNativeIDs, err := collectT3Sessions(ctx, r.cfg.T3UserdataDir, r.alive, r.nowFn())
	if err != nil {
		r.log.Warn("mesh: read t3 sessions failed", "err", err)
	}

	merged := mergeSessions(claudeSessions, markerSessions, t3Sessions, claimedNativeIDs)
	sessions := r.filterAndEnrich(ctx, merged)

	caps := []string{"hook-inbox"}
	caps = append(caps, r.adapters.Capabilities()...)

	req := HostReport{
		Contract:      1,
		Hostname:      truncateRunes(r.cfg.Hostname, 255),
		OS:            truncateRunes(r.cfg.OS, 64),
		DaemonVersion: truncateRunes(r.cfg.DaemonVersion, 64),
		Capabilities:  caps,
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
	nextTargets := make(map[sessionKey]adapters.Target, len(sessions))
	for _, s := range sessions {
		k := sessionKey{tool: s.Tool, sid: s.ExternalSessionID}
		nextLive[k] = true
		nextTargets[k] = targetOf(s)
	}

	now := r.nowFn()
	r.mu.Lock()
	if resp.HostID != "" {
		r.hostID = resp.HostID
	}
	r.sessionIDs = nextIDs
	r.liveSessions = nextLive
	r.liveTargets = nextTargets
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

func targetOf(s Session) adapters.Target {
	return adapters.Target{
		Tool:              s.Tool,
		ExternalSessionID: s.ExternalSessionID,
		Surface:           s.Surface,
		State:             s.State,
		Cwd:               s.cwd,
		TmuxPane:          s.tmuxPane,
		Pid:               s.pid,
	}
}

func mergeSessions(claude, markers, t3 []Session, claimedNativeIDs map[string]bool) []Session {
	byKey := make(map[sessionKey]Session, len(claude)+len(markers)+len(t3))
	hasMarker := make(map[sessionKey]bool, len(markers))

	for _, m := range markers {
		if claimedNativeIDs[m.ExternalSessionID] {
			continue
		}
		k := sessionKey{tool: m.Tool, sid: m.ExternalSessionID}
		hasMarker[k] = true
		m.Reach = "next_turn"
		byKey[k] = m
	}
	for _, c := range claude {
		if claimedNativeIDs[c.ExternalSessionID] {
			continue
		}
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
	for _, ts := range t3 {
		k := sessionKey{tool: ts.Tool, sid: ts.ExternalSessionID}
		if prev, exists := byKey[k]; exists {
			if ts.cwd == "" {
				ts.cwd = prev.cwd
			}
			if ts.StartedAt == nil {
				ts.StartedAt = prev.StartedAt
			}
			if ts.LastActivityAt == nil {
				ts.LastActivityAt = prev.LastActivityAt
			}
			if ts.tmuxPane == "" {
				ts.tmuxPane = prev.tmuxPane
			}
			if ts.pid == 0 {
				ts.pid = prev.pid
			}
		}
		if hasMarker[k] {
			ts.Reach = "next_turn"
		} else {
			ts.Reach = "notify_only"
		}
		byKey[k] = ts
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
		if gi.Repo != "" {
			if !r.ownerAllowed(gi.Repo) {
				continue
			}
			s.Repo = gi.Repo
			if gi.Branch != "" {
				s.Branch = truncateRunes(gi.Branch, 255)
				s.TicketID = gi.TicketID
			} else if s.Branch != "" {
				s.Branch = truncateRunes(s.Branch, 255)
				s.TicketID = extractTicketID(s.Repo, s.Branch)
			}
		} else if s.Surface == "t3" && s.cwd != "" &&
			filepath.Clean(s.cwd) != string(filepath.Separator) &&
			(r.homeDir == "" || filepath.Clean(s.cwd) != filepath.Clean(r.homeDir)) {
			wsGI, ok := r.resolveT3Workspace(ctx, s.cwd)
			if !ok {
				continue
			}
			if wsGI.Repo != "" {
				s.Repo = wsGI.Repo
				if wsGI.Branch != "" {
					s.Branch = truncateRunes(wsGI.Branch, 255)
					s.TicketID = wsGI.TicketID
				} else if s.Branch != "" {
					s.Branch = truncateRunes(s.Branch, 255)
					s.TicketID = extractTicketID(s.Repo, s.Branch)
				}
			} else {
				s.Repo = ""
				s.Branch = truncateRunes(s.Branch, 255)
				s.TicketID = ""
			}
		} else {
			continue
		}
		s.Name = truncateRunes(s.Name, 255)
		if !validSurfaces[s.Surface] {
			s.Surface = "terminal"
		}
		if !validLiveStates[s.State] {
			s.State = "unknown"
		}
		if r.adapters.For(targetOf(s)) != nil {
			s.Reach = "wake"
		}
		out = append(out, s)
	}
	return out
}

// resolveT3Workspace inspects immediate non-symlink subdirectories of a T3
// workspace root or multi-repo worktree (up to 64 entries).
//   - Exactly 1 allowed repo subdir -> returns (that subdir's gitInfo, true)
//   - >1 allowed repo subdirs       -> returns (empty gitInfo, true)
//   - 0 allowed repo subdirs        -> returns (empty gitInfo, false)
func (r *Reporter) resolveT3Workspace(ctx context.Context, cwd string) (gitInfo, bool) {
	entries, err := os.ReadDir(cwd)
	if err != nil {
		return gitInfo{}, false
	}
	var firstAllowed gitInfo
	allowedCount := 0
	scanned := 0
	for _, ent := range entries {
		if ctx.Err() != nil {
			return gitInfo{}, false
		}
		if ent.Type()&os.ModeSymlink != 0 || !ent.IsDir() {
			continue
		}
		scanned++
		if scanned > maxWorkspaceScanEntries {
			break
		}
		sub := filepath.Join(cwd, ent.Name())
		gi := r.git.resolve(ctx, sub)
		if gi.Repo != "" && r.ownerAllowed(gi.Repo) {
			allowedCount++
			if allowedCount == 1 {
				firstAllowed = gi
			} else {
				return gitInfo{}, true
			}
		}
	}
	if allowedCount == 1 {
		return firstAllowed, true
	}
	return gitInfo{}, false
}

func (r *Reporter) ownerAllowed(repo string) bool {
	owner, _, ok := strings.Cut(repo, "/")
	if !ok {
		return false
	}
	return r.allowSet[strings.ToLower(owner)]
}

func truncateRunes(s string, max int) string {
	if max <= 0 {
		return ""
	}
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
