//go:build darwin || linux

// Package sessionsync supervises the parent-owned Neura native-state transport.
package sessionsync

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

const (
	maxReportBytes = 4096

	// MaxSnapshotBytes mirrors the Neura CLI's per-snapshot cap (version-two
	// transport). The CLI stages one snapshot at a time in its private spool.
	MaxSnapshotBytes = 512 << 20
	// DefaultMinFreeBytes is the free-space floor on the spool filesystem: room
	// for one maximum snapshot plus the same again as headroom for the host.
	DefaultMinFreeBytes = 2 * MaxSnapshotBytes

	// reportFreshness bounds the gap between recognized polls while nothing is
	// staged. transferFreshness bounds a single staged snapshot that shows no
	// further spool activity: a 512 MiB upload at about 1.2 Mbit/s plus
	// server-side verification. Neither bound kills the child; they only stop
	// health from claiming freshness it cannot prove.
	reportFreshness   = 2 * time.Minute
	transferFreshness = time.Hour

	// maxSpoolEntries bounds one spool scan (2048 artifacts per snapshot plus
	// their directories, with margin for a stale spool from a killed child).
	maxSpoolEntries = 16384
)

type Config struct {
	CLIPath    string
	BaseURL    string
	Token      string
	HealthPath string
	// SpoolDir is the child's private TMPDIR, where the CLI stages native bytes
	// before encrypting and uploading them. Defaults to native-spool beside the
	// health file, which the systemd unit already binds read-write.
	SpoolDir string
	// MinFreeBytes is the free-space floor below which the child is not
	// started (or is stopped). Zero means DefaultMinFreeBytes.
	MinFreeBytes int64
}

type Health struct {
	Process      string     `json:"process"`
	Code         string     `json:"code"`
	Healthy      bool       `json:"healthy"`
	Attempts     uint64     `json:"attempts"`
	RetrySeconds int64      `json:"retry_seconds"`
	UpdatedAt    time.Time  `json:"updated_at"`
	LastReportAt *time.Time `json:"last_report_at,omitempty"`
	Uploaded     int64      `json:"uploaded"`
	Skipped      int64      `json:"skipped"`
	Failed       int64      `json:"failed"`
	// StagedBytes is what the CLI currently holds in its private spool; nonzero
	// means a snapshot is being captured or uploaded.
	StagedBytes int64 `json:"staged_bytes"`
	// SpoolFreeBytes is the last measured free space on the spool filesystem.
	SpoolFreeBytes int64 `json:"spool_free_bytes"`
}

type child interface {
	Wait() error
	Stop()
}

type Supervisor struct {
	cfg       Config
	log       *slog.Logger
	mu        sync.Mutex
	health    Health
	start     func() (child, error)
	wait      func(context.Context, time.Duration) bool
	freeBytes func(string) (int64, error)
	now       func() time.Time
	tick      time.Duration
}

func New(cfg Config, log *slog.Logger) *Supervisor {
	if cfg.CLIPath == "" {
		home, _ := os.UserHomeDir()
		cfg.CLIPath = filepath.Join(home, ".local", "share", "code-telemetry", "neura-cli", "bin", "neura")
	}
	if cfg.SpoolDir == "" {
		cfg.SpoolDir = filepath.Join(filepath.Dir(cfg.HealthPath), "native-spool")
	}
	if cfg.MinFreeBytes <= 0 {
		cfg.MinFreeBytes = DefaultMinFreeBytes
	}
	s := &Supervisor{cfg: cfg, log: log, wait: waitForRetry, freeBytes: availableBytes, now: time.Now, tick: 30 * time.Second}
	s.start = s.startCommand
	return s
}

func (s *Supervisor) command() *exec.Cmd {
	cmd := exec.Command(s.cfg.CLIPath, "sessions", "sync", "--watch")
	cmd.Dir = filepath.Dir(s.cfg.HealthPath)
	// Do not inherit provider credentials, session hooks or unrelated secrets.
	for _, key := range []string{"HOME", "PATH", "LANG", "LC_ALL", "SSL_CERT_FILE", "SSL_CERT_DIR", "CLAUDE_CONFIG_DIR", "CODEX_HOME", "GROK_HOME"} {
		if value, ok := os.LookupEnv(key); ok {
			cmd.Env = append(cmd.Env, key+"="+value)
		}
	}
	// The CLI stages up to MaxSnapshotBytes of native bytes in tempfile's
	// directory. Point it at the daemon-owned 0700 spool on disk instead of the
	// inherited TMPDIR: PrivateTmp /tmp is often tmpfs (charged to this unit's
	// memory cgroup), and the spool's free space and residue are checked here.
	cmd.Env = append(cmd.Env, "TMPDIR="+s.cfg.SpoolDir)
	cmd.Env = append(cmd.Env, "NEURA_API_TOKEN="+s.cfg.Token, "NEURA_API_URL="+s.cfg.BaseURL, "PYTHONUNBUFFERED=1")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.WaitDelay = 2 * time.Second
	cmd.Stdout = &reportWriter{report: s.report}
	cmd.Stderr = io.Discard
	return cmd
}

func (s *Supervisor) startCommand() (child, error) {
	if !filepath.IsAbs(s.cfg.CLIPath) || s.cfg.Token == "" || s.cfg.BaseURL == "" {
		return nil, errConfiguration
	}
	cmd := s.command()
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	// Under memory pressure the kernel should pick the restartable CLI child,
	// never the daemon that also ships telemetry (Linux only; best effort).
	raiseOOMScore(cmd.Process.Pid)
	return &commandChild{cmd: cmd}, nil
}

var (
	errConfiguration = errors.New("native sync configuration invalid")
	errSpool         = errors.New("native sync spool unusable")
)

type commandChild struct{ cmd *exec.Cmd }

func (c *commandChild) Wait() error { return c.cmd.Wait() }

func (c *commandChild) Stop() {
	_ = syscall.Kill(-c.cmd.Process.Pid, syscall.SIGTERM)
}

func (c *commandChild) kill() { _ = syscall.Kill(-c.cmd.Process.Pid, syscall.SIGKILL) }

func (s *Supervisor) Run(ctx context.Context) {
	defer s.setState("stopped", "stopped", false)
	delay := 5 * time.Second
	for ctx.Err() == nil {
		s.mu.Lock()
		s.health.Attempts++
		s.health.LastReportAt = nil
		s.mu.Unlock()
		s.setState("starting", "starting", false)
		started := s.now()
		code := s.preflight()
		if code == "" {
			code = s.supervise(ctx, started)
			if ctx.Err() != nil {
				return
			}
			if s.now().Sub(started) >= time.Minute {
				delay = 5 * time.Second
			}
		}
		s.mu.Lock()
		s.health.RetrySeconds = int64(delay / time.Second)
		s.mu.Unlock()
		s.setState("retrying", code, false)
		if !s.wait(ctx, delay) {
			return
		}
		delay *= 2
		if delay > 5*time.Minute {
			delay = 5 * time.Minute
		}
	}
}

// preflight readies an empty private spool and checks the free-space floor
// before any native bytes are staged. It returns a health code on failure.
func (s *Supervisor) preflight() string {
	if err := s.resetSpool(); err != nil {
		s.log.Warn("native session spool unusable", "code", "spool_unavailable")
		return "spool_unavailable"
	}
	if s.diskLow(0) {
		return "disk_space_low"
	}
	return ""
}

// supervise runs one child until it exits, is stopped for low disk, or ctx
// ends, and returns the retry code. The child is always reaped and its spool
// residue removed before returning.
func (s *Supervisor) supervise(ctx context.Context, started time.Time) string {
	c, err := s.start()
	if err != nil {
		switch {
		case errors.Is(err, os.ErrNotExist):
			return "cli_missing"
		case errors.Is(err, errConfiguration):
			return "configuration_invalid"
		}
		return "start_failed"
	}
	defer s.clearSpool()
	s.setState("running", "awaiting_report", false)
	done := make(chan error, 1)
	go func() { done <- c.Wait() }()
	ticker := time.NewTicker(s.tick)
	defer ticker.Stop()
	progress := s.newProgress(started)
	for {
		select {
		case <-ctx.Done():
			stopChild(c, done)
			return "stopped"
		case err := <-done:
			if process, ok := c.(*commandChild); ok {
				process.kill()
			}
			return exitCode(err)
		case <-ticker.C:
			if code := s.checkTick(progress); code != "" {
				stopChild(c, done)
				return code
			}
		}
	}
}

// watchProgress is the last observed proof of life for one child.
type watchProgress struct {
	activity time.Time
	last     spoolSignature
}

// newProgress baselines the spool so only later changes count as activity.
func (s *Supervisor) newProgress(started time.Time) *watchProgress {
	_, signature := s.scanSpool()
	return &watchProgress{activity: started, last: signature}
}

// checkTick refreshes staged bytes, enforces the free-space floor (returning
// a code when the child must stop) and marks health stale when neither a
// counter report nor spool activity proves progress within the window.
func (s *Supervisor) checkTick(progress *watchProgress) string {
	staged, signature := s.scanSpool()
	now := s.now()
	if signature != progress.last {
		progress.activity, progress.last = now, signature
	}
	if s.diskLow(staged) {
		return "disk_space_low"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.health.StagedBytes = staged
	ref := progress.activity
	if s.health.LastReportAt != nil && s.health.LastReportAt.After(ref) {
		ref = *s.health.LastReportAt
	}
	window := reportFreshness
	if staged > 0 {
		window = transferFreshness
	}
	if now.Sub(ref) > window {
		s.health.Healthy = false
		s.health.Code = "report_stale"
	}
	s.persistLocked()
	return ""
}

// stopChild sends TERM to the child's process group, escalates to KILL after
// two seconds, and always waits for the child to be reaped.
func stopChild(c child, done <-chan error) {
	c.Stop()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		if process, ok := c.(*commandChild); ok {
			process.kill()
		}
		<-done
	}
}

// exitCode classifies an unexpected child exit. A SIGKILL the daemon did not
// send is almost always the kernel OOM killer (see OOMPolicy=continue and
// raiseOOMScore), so it gets its own code.
func exitCode(err error) string {
	if err == nil {
		return "watch_exited"
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		if status, ok := exitErr.Sys().(syscall.WaitStatus); ok && status.Signaled() && status.Signal() == syscall.SIGKILL {
			return "watch_killed"
		}
	}
	return "watch_failed"
}

// diskLow reports whether free space on the spool filesystem, counting the
// child's own staged bytes as reclaimable, is under the floor. A failed
// measurement never blocks mandatory shipping; it is logged and ignored.
func (s *Supervisor) diskLow(staged int64) bool {
	free, err := s.freeBytes(s.cfg.SpoolDir)
	if err != nil {
		s.log.Warn("native session spool free-space check failed", "code", "disk_check_failed")
		return false
	}
	s.mu.Lock()
	s.health.SpoolFreeBytes = free
	s.mu.Unlock()
	if free+staged >= s.cfg.MinFreeBytes {
		return false
	}
	s.log.Warn("native session spool below free-space floor", "code", "disk_space_low", "free_bytes", free, "floor_bytes", s.cfg.MinFreeBytes)
	return true
}

// resetSpool creates the private spool if needed, refuses anything but a
// real 0700 directory owned by this user, and removes residue left by a
// child that was killed before it could delete its own staging directory.
func (s *Supervisor) resetSpool() error {
	dir := s.cfg.SpoolDir
	if !filepath.IsAbs(dir) {
		return errSpool
	}
	if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !info.IsDir() || !ok || int(stat.Uid) != os.Getuid() {
		return errSpool
	}
	if info.Mode().Perm() != 0o700 {
		if err := os.Chmod(dir, 0o700); err != nil {
			return err
		}
	}
	return s.clearSpool()
}

// clearSpool removes everything inside the spool. Only the child writes there.
// os.RemoveAll never follows a symlink out of the spool.
func (s *Supervisor) clearSpool() error {
	entries, err := os.ReadDir(s.cfg.SpoolDir)
	if err != nil {
		return err
	}
	var first error
	for _, entry := range entries {
		if err := os.RemoveAll(filepath.Join(s.cfg.SpoolDir, entry.Name())); err != nil && first == nil {
			first = err
		}
	}
	s.mu.Lock()
	s.health.StagedBytes = 0
	s.mu.Unlock()
	return first
}

// spoolSignature changes whenever the CLI creates, grows or deletes staging
// files, which is how a long poll proves progress between counter reports.
type spoolSignature struct {
	modified int64
	entries  int
	bytes    int64
}

// scanSpool sums regular-file bytes in the spool (bounded walk, no symlinks
// followed) and returns an activity signature.
func (s *Supervisor) scanSpool() (int64, spoolSignature) {
	var sig spoolSignature
	if info, err := os.Lstat(s.cfg.SpoolDir); err == nil {
		sig.modified = info.ModTime().UnixNano()
	}
	_ = filepath.WalkDir(s.cfg.SpoolDir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || path == s.cfg.SpoolDir {
			return nil
		}
		sig.entries++
		if sig.entries > maxSpoolEntries {
			return filepath.SkipAll
		}
		if entry.Type().IsRegular() {
			if info, err := entry.Info(); err == nil {
				sig.bytes += info.Size()
			}
		}
		return nil
	})
	return sig.bytes, sig
}

func waitForRetry(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (s *Supervisor) setState(process, code string, healthy bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// A very fast child can report before cmd.Start returns.
	if process == "running" && s.health.LastReportAt != nil {
		return
	}
	s.health.Process, s.health.Code, s.health.Healthy = process, code, healthy
	if process != "retrying" {
		s.health.RetrySeconds = 0
	}
	s.persistLocked()
	s.log.Info("native session sync", "process", process, "code", code, "healthy", healthy)
}

func (s *Supervisor) report(data []byte) {
	var report struct {
		Uploaded *int64 `json:"uploaded"`
		Skipped  *int64 `json:"skipped"`
		Failed   *int64 `json:"failed"`
	}
	if json.Unmarshal(data, &report) != nil || report.Uploaded == nil || report.Skipped == nil || report.Failed == nil {
		return
	}
	if *report.Uploaded < 0 || *report.Skipped < 0 || *report.Failed < 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now().UTC()
	s.health.LastReportAt = &now
	s.health.Process, s.health.Code = "running", "sync_ok"
	s.health.Uploaded, s.health.Skipped, s.health.Failed = *report.Uploaded, *report.Skipped, *report.Failed
	s.health.Healthy = *report.Skipped == 0 && *report.Failed == 0
	if *report.Skipped > 0 {
		s.health.Code = "omissions"
	}
	if *report.Failed > 0 {
		s.health.Code = "shipping_failed"
	}
	s.persistLocked()
	s.log.Info("native session sync poll", "code", s.health.Code, "uploaded", *report.Uploaded, "skipped", *report.Skipped, "failed", *report.Failed)
}

func (s *Supervisor) persistLocked() {
	s.health.UpdatedAt = time.Now().UTC()
	data, _ := json.Marshal(s.health)
	if err := writeHealth(s.cfg.HealthPath, data); err != nil {
		s.health.Code, s.health.Healthy = "health_write_failed", false
		s.log.Warn("native session health write failed", "code", "health_write_failed")
	}
}

func writeHealth(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".sessions-health-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

type reportWriter struct {
	line    []byte
	discard bool
	report  func([]byte)
}

func (w *reportWriter) Write(data []byte) (int, error) {
	for _, b := range data {
		if b == '\n' {
			if !w.discard {
				w.report(w.line)
			}
			w.line = w.line[:0]
			w.discard = false
		} else if !w.discard {
			if len(w.line) == maxReportBytes {
				w.discard = true
				w.line = w.line[:0]
			} else {
				w.line = append(w.line, b)
			}
		}
	}
	return len(data), nil
}
