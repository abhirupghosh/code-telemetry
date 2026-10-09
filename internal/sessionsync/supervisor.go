//go:build darwin || linux

// Package sessionsync supervises the parent-owned Neura native-state transport.
package sessionsync

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

const maxReportBytes = 4096

type Config struct {
	CLIPath    string
	BaseURL    string
	Token      string
	HealthPath string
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
}

type child interface {
	Wait() error
	Stop()
}

type Supervisor struct {
	cfg    Config
	log    *slog.Logger
	mu     sync.Mutex
	health Health
	start  func() (child, error)
	wait   func(context.Context, time.Duration) bool
}

func New(cfg Config, log *slog.Logger) *Supervisor {
	if cfg.CLIPath == "" {
		home, _ := os.UserHomeDir()
		cfg.CLIPath = filepath.Join(home, ".local", "share", "code-telemetry", "neura-cli", "bin", "neura")
	}
	s := &Supervisor{cfg: cfg, log: log, wait: waitForRetry}
	s.start = s.startCommand
	return s
}

func (s *Supervisor) command() *exec.Cmd {
	cmd := exec.Command(s.cfg.CLIPath, "sessions", "sync", "--watch")
	cmd.Dir = filepath.Dir(s.cfg.HealthPath)
	// Do not inherit provider credentials, session hooks or unrelated secrets.
	for _, key := range []string{"HOME", "PATH", "TMPDIR", "LANG", "LC_ALL", "SSL_CERT_FILE", "SSL_CERT_DIR", "CLAUDE_CONFIG_DIR", "CODEX_HOME", "GROK_HOME"} {
		if value, ok := os.LookupEnv(key); ok {
			cmd.Env = append(cmd.Env, key+"="+value)
		}
	}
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
	return &commandChild{cmd: cmd}, nil
}

var errConfiguration = errors.New("native sync configuration invalid")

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
		started := time.Now()
		c, err := s.start()
		code := "start_failed"
		if errors.Is(err, os.ErrNotExist) {
			code = "cli_missing"
		}
		if errors.Is(err, errConfiguration) {
			code = "configuration_invalid"
		}
		if err == nil {
			s.setState("running", "awaiting_report", false)
			done := make(chan error, 1)
			go func() { done <- c.Wait() }()
			ticker := time.NewTicker(30 * time.Second)
		selectLoop:
			for {
				select {
				case <-ctx.Done():
					c.Stop()
					select {
					case <-done:
					case <-time.After(2 * time.Second):
						if process, ok := c.(*commandChild); ok {
							process.kill()
						}
						<-done
					}
					ticker.Stop()
					return
				case err = <-done:
					if process, ok := c.(*commandChild); ok {
						process.kill()
					}
					code = "watch_exited"
					if err != nil {
						code = "watch_failed"
					}
					break selectLoop
				case <-ticker.C:
					s.mu.Lock()
					if s.health.LastReportAt == nil || time.Since(*s.health.LastReportAt) > 2*time.Minute {
						s.health.Healthy = false
						s.health.Code = "report_stale"
					}
					s.persistLocked()
					s.mu.Unlock()
				}
			}
			ticker.Stop()
			if time.Since(started) >= time.Minute {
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
	now := time.Now().UTC()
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
