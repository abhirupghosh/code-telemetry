package mesh

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/abhirupghosh/code-telemetry/internal/mesh/adapters"
)

const (
	defaultPollWaitSeconds   = 25
	defaultAckInterval       = 2 * time.Second
	defaultHousekeepInterval = 10 * time.Minute
	defaultStaleSessionTTL   = 24 * time.Hour
	defaultInitialBackoff    = 5 * time.Second
	defaultMaxBackoff        = 60 * time.Second
	defaultWakeTimeout       = 60 * time.Second
)

var errSymlink = errors.New("mesh: refusing to follow symlink")

// InboxConfig configures an Inbox.
type InboxConfig struct {
	Reporter *Reporter
	Client   InboxClient
	StateDir string
	Adapters *adapters.Registry
	Logger   *slog.Logger

	PollWaitSeconds   int
	AckInterval       time.Duration
	HousekeepInterval time.Duration
	StaleSessionTTL   time.Duration
	InitialBackoff    time.Duration
	MaxBackoff        time.Duration
	NotFoundBackoff   time.Duration
	WakeTimeout       time.Duration

	// Test seams; nil uses Reporter methods or production defaults.
	HostID        func() string
	IsLiveSession func(tool, sid string) bool
	LiveTarget    func(tool, sid string) (adapters.Target, bool)
	LastLiveAt    func(tool, sid string) (time.Time, bool)
	Now           func() time.Time
	Sleep         func(ctx context.Context, d time.Duration) error
}

// Inbox long-polls Neura for pending Agent Mesh deliveries, wakes sessions via
// registered adapters when applicable, writes per-session inbox files atomically
// under <StateDir>/inbox/<tool>/<sid>/, forwards hook acknowledgements from
// <StateDir>/acked/, and cleans up stale session dirs.
type Inbox struct {
	client          InboxClient
	stateDir        string
	adapters        *adapters.Registry
	log             *slog.Logger
	pollWaitSeconds int
	ackInterval     time.Duration
	housekeepEvery  time.Duration
	staleTTL        time.Duration
	initialBackoff  time.Duration
	maxBackoff      time.Duration
	notFoundBackoff time.Duration
	wakeTimeout     time.Duration

	hostID     func() string
	isLive     func(tool, sid string) bool
	liveTarget func(tool, sid string) (adapters.Target, bool)
	lastLiveAt func(tool, sid string) (time.Time, bool)
	nowFn      func() time.Time
	sleep      func(ctx context.Context, d time.Duration) error

	mu       sync.Mutex
	lastLive map[sessionKey]time.Time
}

// NewInbox validates cfg, applies defaults, and constructs an Inbox.
func NewInbox(cfg InboxConfig) (*Inbox, error) {
	if cfg.Client == nil {
		return nil, errors.New("mesh: inbox client required")
	}
	hostID := cfg.HostID
	if hostID == nil && cfg.Reporter != nil {
		hostID = cfg.Reporter.HostID
	}
	if hostID == nil {
		return nil, errors.New("mesh: inbox reporter or host_id source required")
	}
	isLive := cfg.IsLiveSession
	if isLive == nil && cfg.Reporter != nil {
		isLive = cfg.Reporter.IsLiveSession
	}
	liveTarget := cfg.LiveTarget
	if liveTarget == nil && cfg.Reporter != nil {
		liveTarget = cfg.Reporter.LiveTarget
	}
	if liveTarget == nil && isLive != nil {
		liveTarget = func(tool, sid string) (adapters.Target, bool) {
			if !isLive(tool, sid) {
				return adapters.Target{}, false
			}
			return adapters.Target{
				Tool:              tool,
				ExternalSessionID: sid,
			}, true
		}
	}
	if isLive == nil && liveTarget != nil {
		isLive = func(tool, sid string) bool {
			_, ok := liveTarget(tool, sid)
			return ok
		}
	}
	if isLive == nil || liveTarget == nil {
		return nil, errors.New("mesh: inbox reporter or live session check required")
	}
	reg := cfg.Adapters
	if reg == nil && cfg.Reporter != nil {
		reg = cfg.Reporter.adapters
	}
	lastLiveAt := cfg.LastLiveAt
	if lastLiveAt == nil && cfg.Reporter != nil {
		lastLiveAt = cfg.Reporter.lastLiveAt
	}
	stateDir := cfg.StateDir
	if stateDir == "" && cfg.Reporter != nil {
		stateDir = cfg.Reporter.cfg.StateDir
	}
	if stateDir == "" {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			stateDir = filepath.Join(home, ".neura", "mesh")
		}
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	pollWait := cfg.PollWaitSeconds
	if pollWait <= 0 {
		pollWait = defaultPollWaitSeconds
	}
	ackInterval := cfg.AckInterval
	if ackInterval <= 0 {
		ackInterval = defaultAckInterval
	}
	housekeepEvery := cfg.HousekeepInterval
	if housekeepEvery <= 0 {
		housekeepEvery = defaultHousekeepInterval
	}
	staleTTL := cfg.StaleSessionTTL
	if staleTTL <= 0 {
		staleTTL = defaultStaleSessionTTL
	}
	initialBackoff := cfg.InitialBackoff
	if initialBackoff <= 0 {
		initialBackoff = defaultInitialBackoff
	}
	maxBackoff := cfg.MaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = defaultMaxBackoff
	}
	if maxBackoff < initialBackoff {
		maxBackoff = initialBackoff
	}
	notFoundBackoff := cfg.NotFoundBackoff
	if notFoundBackoff <= 0 {
		notFoundBackoff = defaultNotFoundBackoff
	}
	wakeTimeout := cfg.WakeTimeout
	if wakeTimeout <= 0 {
		wakeTimeout = defaultWakeTimeout
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	sleepFn := cfg.Sleep
	if sleepFn == nil {
		sleepFn = sleepWithCtx
	}

	return &Inbox{
		client:          cfg.Client,
		stateDir:        stateDir,
		adapters:        reg,
		log:             log,
		pollWaitSeconds: pollWait,
		ackInterval:     ackInterval,
		housekeepEvery:  housekeepEvery,
		staleTTL:        staleTTL,
		initialBackoff:  initialBackoff,
		maxBackoff:      maxBackoff,
		notFoundBackoff: notFoundBackoff,
		wakeTimeout:     wakeTimeout,
		hostID:          hostID,
		isLive:          isLive,
		liveTarget:      liveTarget,
		lastLiveAt:      lastLiveAt,
		nowFn:           nowFn,
		sleep:           sleepFn,
		lastLive:        make(map[sessionKey]time.Time),
	}, nil
}

// Start runs the long-poll loop, the 2-second ack loop, and the 10-minute
// housekeeping loop until ctx is cancelled, joining all goroutines before
// returning.
func (i *Inbox) Start(ctx context.Context) error {
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		i.runAckLoop(ctx)
	}()
	go func() {
		defer wg.Done()
		i.runHousekeepLoop(ctx)
	}()
	defer wg.Wait()

	i.runPollLoop(ctx)
	return nil
}

func (i *Inbox) runPollLoop(ctx context.Context) {
	backoff := i.initialBackoff
	for {
		if ctx.Err() != nil {
			return
		}
		hostID := i.hostID()
		if hostID == "" {
			if i.sleep(ctx, i.initialBackoff) != nil {
				return
			}
			continue
		}

		resp, err := i.client.PollMeshInbox(ctx, hostID, i.pollWaitSeconds)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			var nf EndpointNotFoundError
			if errors.As(err, &nf) {
				i.log.Info("mesh: inbox endpoint not found, backing off",
					"url", nf.URL, "retry_in", i.notFoundBackoff.String())
				backoff = i.initialBackoff
				if i.sleep(ctx, i.notFoundBackoff) != nil {
					return
				}
				continue
			}
			wait := backoff
			backoff *= 2
			if backoff > i.maxBackoff {
				backoff = i.maxBackoff
			}
			i.log.Warn("mesh: inbox poll failed", "err", err, "retry_in", wait.String())
			if i.sleep(ctx, wait) != nil {
				return
			}
			continue
		}

		backoff = i.initialBackoff
		i.handleDeliveries(ctx, resp.Deliveries)
	}
}

// PollOnce runs a single long-poll call and processes any returned deliveries.
func (i *Inbox) PollOnce(ctx context.Context) error {
	hostID := i.hostID()
	if hostID == "" {
		return nil
	}
	resp, err := i.client.PollMeshInbox(ctx, hostID, i.pollWaitSeconds)
	if err != nil {
		return err
	}
	i.handleDeliveries(ctx, resp.Deliveries)
	return nil
}

func (i *Inbox) handleDeliveries(ctx context.Context, deliveries []InboxDelivery) {
	if len(deliveries) == 0 {
		return
	}
	var immediateAcks []AckItem
	for _, d := range deliveries {
		if !validTools[d.Session.Tool] ||
			!isSafePathSegment(d.Session.ExternalSessionID) ||
			!isSafePathSegment(d.DeliveryID) {
			i.log.Warn("mesh: rejecting invalid delivery",
				"delivery_id", d.DeliveryID,
				"tool", d.Session.Tool,
				"external_session_id", d.Session.ExternalSessionID)
			if d.DeliveryID != "" {
				detail := "invalid_delivery"
				immediateAcks = append(immediateAcks, AckItem{
					DeliveryID: d.DeliveryID,
					Status:     "failed",
					Via:        "hook",
					Detail:     &detail,
				})
			}
			continue
		}

		target, live := i.liveTarget(d.Session.Tool, d.Session.ExternalSessionID)
		if !live {
			detail := "session_not_found"
			immediateAcks = append(immediateAcks, AckItem{
				DeliveryID: d.DeliveryID,
				Status:     "failed",
				Via:        "hook",
				Detail:     &detail,
			})
			continue
		}

		i.markLive(sessionKey{tool: d.Session.Tool, sid: d.Session.ExternalSessionID}, i.nowFn())

		adapter := i.adapters.For(target)
		// Deliver directly via adapter when:
		//  - route is "wake" and the target is currently idle, OR
		//  - target is a T3 Code thread (t3 thread send queues onto busy threads
		//    without interrupting them, and T3 threads do not consume hook inbox files).
		shouldWake := adapter != nil && (target.Surface == "t3" || (d.Route == "wake" && target.State == "idle"))
		if shouldWake {
			via := "wake:" + adapter.Name()
			var env Envelope
			if err := json.Unmarshal(d.Envelope, &env); err != nil {
				detail := truncateRunes("invalid_envelope: "+err.Error(), 255)
				i.log.Warn("mesh: invalid envelope for wake delivery",
					"delivery_id", d.DeliveryID, "via", via, "err", err)
				immediateAcks = append(immediateAcks, AckItem{
					DeliveryID: d.DeliveryID,
					Status:     "failed",
					Via:        via,
					Detail:     &detail,
				})
				continue
			}

			wctx, cancel := context.WithTimeout(ctx, i.wakeTimeout)
			err := adapter.Wake(wctx, target, RenderMessagesForTarget([]Envelope{env}, target.Tool, target.ExternalSessionID))
			cancel()
			if err != nil {
				detail := truncateRunes(err.Error(), 255)
				i.log.Warn("mesh: wake delivery failed",
					"delivery_id", d.DeliveryID,
					"via", via,
					"tool", d.Session.Tool,
					"external_session_id", d.Session.ExternalSessionID,
					"err", err)
				immediateAcks = append(immediateAcks, AckItem{
					DeliveryID: d.DeliveryID,
					Status:     "failed",
					Via:        via,
					Detail:     &detail,
				})
			} else {
				immediateAcks = append(immediateAcks, AckItem{
					DeliveryID: d.DeliveryID,
					Status:     "delivered",
					Via:        via,
					Detail:     nil,
				})
			}
			continue
		}

		if err := i.writeDeliveryFile(d); err != nil {
			i.log.Warn("mesh: write inbox delivery failed",
				"delivery_id", d.DeliveryID,
				"tool", d.Session.Tool,
				"external_session_id", d.Session.ExternalSessionID,
				"err", err)
		}
	}

	if len(immediateAcks) > 0 {
		if err := i.client.AckMeshDeliveries(ctx, immediateAcks); err != nil && ctx.Err() == nil {
			i.log.Warn("mesh: failed to ack deliveries", "count", len(immediateAcks), "err", err)
		}
	}
}

func (i *Inbox) writeDeliveryFile(d InboxDelivery) error {
	dir, err := mkdirNoSymlink(i.stateDir, "inbox", d.Session.Tool, d.Session.ExternalSessionID)
	if err != nil {
		return err
	}

	sentMS := envelopeSentMS(d.Envelope, i.nowFn())
	finalPath := filepath.Join(dir, fmt.Sprintf("%d-%s.json", sentMS, d.DeliveryID))
	if info, err := os.Lstat(finalPath); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: %s", errSymlink, finalPath)
		}
		if info.IsDir() {
			return fmt.Errorf("mesh: target path is a directory: %s", finalPath)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	payload := []byte(d.Envelope)
	if len(payload) == 0 {
		payload = []byte("{}")
	}

	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(payload); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func (i *Inbox) runHousekeepLoop(ctx context.Context) {
	ticker := time.NewTicker(i.housekeepEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			i.HousekeepOnce()
		}
	}
}

// HousekeepOnce removes any <StateDir>/inbox/<tool>/<sid>/ directory whose
// session is not currently live and has not been live for longer than
// StaleSessionTTL (default 24h). Symlinks are never followed.
func (i *Inbox) HousekeepOnce() {
	if i.stateDir == "" {
		return
	}
	if !isDirNoSymlink(i.stateDir) {
		return
	}
	inboxDir := filepath.Join(i.stateDir, "inbox")
	if !isDirNoSymlink(inboxDir) {
		return
	}
	toolEntries, err := os.ReadDir(inboxDir)
	if err != nil {
		return
	}
	now := i.nowFn()
	for _, te := range toolEntries {
		toolDir := filepath.Join(inboxDir, te.Name())
		if !isDirNoSymlink(toolDir) {
			continue
		}
		sidEntries, err := os.ReadDir(toolDir)
		if err != nil {
			continue
		}
		for _, se := range sidEntries {
			sidDir := filepath.Join(toolDir, se.Name())
			sinfo, err := os.Lstat(sidDir)
			if err != nil || sinfo.Mode()&os.ModeSymlink != 0 || !sinfo.IsDir() {
				continue
			}
			k := sessionKey{tool: te.Name(), sid: se.Name()}
			if i.isLive(k.tool, k.sid) {
				i.markLive(k, now)
				continue
			}
			if i.lastLiveAt != nil {
				if t, ok := i.lastLiveAt(k.tool, k.sid); ok {
					i.markLive(k, t)
				}
			}
			last, ok := i.getLastLive(k)
			if !ok {
				// Seed from existing directory mtime so dirs left from before a
				// daemon restart are still cleaned up once past StaleSessionTTL.
				last = sinfo.ModTime()
				i.markLive(k, last)
			}
			if now.Sub(last) > i.staleTTL {
				if err := os.RemoveAll(sidDir); err != nil {
					i.log.Warn("mesh: failed to remove stale inbox dir", "path", sidDir, "err", err)
				} else {
					i.deleteLastLive(k)
				}
			}
		}
	}
}

func (i *Inbox) markLive(k sessionKey, t time.Time) {
	i.mu.Lock()
	if prev, ok := i.lastLive[k]; !ok || t.After(prev) {
		i.lastLive[k] = t
	}
	i.mu.Unlock()
}

func (i *Inbox) getLastLive(k sessionKey) (time.Time, bool) {
	i.mu.Lock()
	defer i.mu.Unlock()
	t, ok := i.lastLive[k]
	return t, ok
}

func (i *Inbox) deleteLastLive(k sessionKey) {
	i.mu.Lock()
	delete(i.lastLive, k)
	i.mu.Unlock()
}

func isSafePathSegment(s string) bool {
	return s != "." && s != ".." && sessionIDRE.MatchString(s)
}

func envelopeSentMS(env json.RawMessage, fallback time.Time) int64 {
	var meta struct {
		SentAt json.RawMessage `json:"sent_at"`
	}
	if len(env) > 0 && json.Unmarshal(env, &meta) == nil {
		if t := parseFlexTime(meta.SentAt); t != nil {
			return t.UnixMilli()
		}
	}
	return fallback.UnixMilli()
}

func isDirNoSymlink(path string) bool {
	info, err := os.Lstat(path)
	return err == nil && info.Mode()&os.ModeSymlink == 0 && info.IsDir()
}

// mkdirNoSymlink ensures stateDir and each child directory in parts exist with
// mode 0700 without following any symlinks under stateDir (including stateDir
// itself).
func mkdirNoSymlink(stateDir string, parts ...string) (string, error) {
	if stateDir == "" {
		return "", errors.New("mesh: state dir required")
	}
	info, err := os.Lstat(stateDir)
	if errors.Is(err, os.ErrNotExist) {
		if err := os.MkdirAll(stateDir, 0o700); err != nil {
			return "", err
		}
		info, err = os.Lstat(stateDir)
	}
	if err != nil {
		return "", err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("%w: %s", errSymlink, stateDir)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("mesh: not a directory: %s", stateDir)
	}

	cur := stateDir
	for _, p := range parts {
		cur = filepath.Join(cur, p)
		info, err := os.Lstat(cur)
		if errors.Is(err, os.ErrNotExist) {
			if err := os.Mkdir(cur, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
				return "", err
			}
			info, err = os.Lstat(cur)
		}
		if err != nil {
			return "", err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("%w: %s", errSymlink, cur)
		}
		if !info.IsDir() {
			return "", fmt.Errorf("mesh: not a directory: %s", cur)
		}
	}
	return cur, nil
}

func sleepWithCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			return nil
		}
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
