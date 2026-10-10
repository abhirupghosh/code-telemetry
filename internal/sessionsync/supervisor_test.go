//go:build darwin || linux

package sessionsync

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func testSupervisor(t *testing.T) *Supervisor {
	t.Helper()
	s := New(Config{BaseURL: "https://neura.invalid", Token: "disposable-personal-token", HealthPath: filepath.Join(t.TempDir(), "sessions-health.json")}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	// Never let the host's real free space decide a unit test.
	s.freeBytes = func(string) (int64, error) { return 1 << 40, nil }
	return s
}

func TestCommandUsesEnvironmentNotCredentialsInArgv(t *testing.T) {
	home := t.TempDir()
	safe := map[string]string{
		"HOME":          home,
		"PATH":          "/fixture/bin",
		"TMPDIR":        home,
		"LANG":          "C",
		"LC_ALL":        "C",
		"SSL_CERT_FILE": filepath.Join(home, "cert.pem"),
		"SSL_CERT_DIR":  filepath.Join(home, "certs"),
	}
	for key, value := range safe {
		t.Setenv(key, value)
	}
	for _, key := range []string{"CLAUDE_CONFIG_DIR", "CODEX_HOME", "GROK_HOME"} {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range []string{
		"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_BASE_URL",
		"OPENAI_API_KEY", "OPENAI_BASE_URL", "XAI_API_KEY", "GROK_API_KEY",
		"CLAUDE_CODE_SESSION_ACCESS_TOKEN", "CLAUDE_CODE_EXTRA_BODY",
		"CODEX_CONFIG_OVERRIDES", "GROK_CONFIG", "BASH_ENV", "PYTHONPATH",
	} {
		t.Setenv(key, "fixture-forbidden-"+key)
	}
	t.Setenv("NEURA_API_TOKEN", "wrong-token")
	t.Setenv("NEURA_API_URL", "https://wrong-neura.invalid")
	t.Setenv("PYTHONUNBUFFERED", "0")
	s := testSupervisor(t)
	cmd := s.command()
	if !reflect.DeepEqual(cmd.Args[1:], []string{"sessions", "sync", "--watch"}) {
		t.Fatalf("unexpected argv: %v", cmd.Args[1:])
	}
	for _, arg := range cmd.Args {
		if strings.Contains(arg, s.cfg.Token) || strings.Contains(arg, s.cfg.BaseURL) {
			t.Fatal("auth or URL leaked into argv")
		}
	}
	want := safe
	// The inherited TMPDIR is replaced by the daemon-owned private spool.
	want["TMPDIR"] = s.cfg.SpoolDir
	want["NEURA_API_TOKEN"] = s.cfg.Token
	want["NEURA_API_URL"] = s.cfg.BaseURL
	want["PYTHONUNBUFFERED"] = "1"
	got := make(map[string]string)
	for _, entry := range cmd.Env {
		key, value, ok := strings.Cut(entry, "=")
		if !ok {
			t.Fatal("malformed child environment")
		}
		if _, duplicate := got[key]; duplicate {
			t.Fatalf("duplicate child environment key: %s", key)
		}
		got[key] = value
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatal("safe environment or personal identity changed, or forbidden environment inherited")
	}
}

func TestManagedChildNativeRoots(t *testing.T) {
	for _, tc := range []struct {
		name     string
		selector string
		root     int
	}{
		{name: "defaults"},
		{name: "claude", selector: "CLAUDE_CONFIG_DIR", root: 0},
		{name: "codex", selector: "CODEX_HOME", root: 1},
		{name: "grok", selector: "GROK_HOME", root: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			for _, key := range []string{"CLAUDE_CONFIG_DIR", "CODEX_HOME", "GROK_HOME"} {
				t.Setenv(key, "")
				if err := os.Unsetenv(key); err != nil {
					t.Fatal(err)
				}
			}
			want := []string{filepath.Join(home, ".claude"), filepath.Join(home, ".codex"), filepath.Join(home, ".grok")}
			if tc.selector != "" {
				want[tc.root] = filepath.Join(home, "relocated-"+tc.name)
				t.Setenv(tc.selector, want[tc.root])
			}
			s := testSupervisor(t)
			s.cfg.CLIPath = filepath.Join(home, "neura-fixture")
			fixture := `#!/bin/sh
printf '%s\n' "${CLAUDE_CONFIG_DIR:-$HOME/.claude}" "${CODEX_HOME:-$HOME/.codex}" "${GROK_HOME:-$HOME/.grok}" > "$HOME/selected-roots"
`
			if err := os.WriteFile(s.cfg.CLIPath, []byte(fixture), 0700); err != nil {
				t.Fatal(err)
			}
			c, err := s.startCommand()
			if err != nil {
				t.Fatal(err)
			}
			if err := c.Wait(); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(filepath.Join(home, "selected-roots"))
			if err != nil {
				t.Fatal(err)
			}
			got := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("managed child roots = %v; want %v", got, want)
			}
		})
	}
}

type fakeChild struct {
	done    chan error
	stopped chan struct{}
}

func (f *fakeChild) Wait() error { return <-f.done }
func (f *fakeChild) Stop()       { close(f.stopped); f.done <- nil }

func TestDefaultStartupAndControlledStop(t *testing.T) {
	s := testSupervisor(t)
	f := &fakeChild{done: make(chan error, 1), stopped: make(chan struct{})}
	started := make(chan struct{})
	s.start = func() (child, error) { close(started); return f, nil }
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("default shipping did not start")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("shipping did not stop")
	}
	select {
	case <-f.stopped:
	default:
		t.Fatal("child was not stopped")
	}
	data, err := os.ReadFile(s.cfg.HealthPath)
	if err != nil {
		t.Fatal(err)
	}
	var health Health
	if err := json.Unmarshal(data, &health); err != nil {
		t.Fatal(err)
	}
	if health.Process != "stopped" || health.Healthy {
		t.Fatalf("incorrect stopped health: %+v", health)
	}
}

func TestMissingCLIIsVisibleAndRetried(t *testing.T) {
	s := testSupervisor(t)
	attempts := 0
	s.start = func() (child, error) { attempts++; return nil, os.ErrNotExist }
	ctx, cancel := context.WithCancel(context.Background())
	s.wait = func(ctx context.Context, delay time.Duration) bool {
		data, err := os.ReadFile(s.cfg.HealthPath)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(data), s.cfg.Token) {
			t.Fatal("token in health")
		}
		var health Health
		if err := json.Unmarshal(data, &health); err != nil {
			t.Fatal(err)
		}
		if health.Code != "cli_missing" || health.Healthy {
			t.Fatalf("false success: %+v", health)
		}
		if delay > 5*time.Minute {
			t.Fatal("unbounded retry")
		}
		if attempts == 3 {
			cancel()
			return false
		}
		return true
	}
	s.Run(ctx)
	if attempts != 3 {
		t.Fatalf("attempts = %d", attempts)
	}
}

func TestSafeBoundedReportsAndOmissions(t *testing.T) {
	s := testSupervisor(t)
	w := &reportWriter{report: s.report}
	s.setState("running", "awaiting_report", false)
	_, _ = w.Write([]byte("{\"uploaded\":2,\"skipped\":1,\"failed\":0,\"detail\":\"fixture-secret\"}\n"))
	data, err := os.ReadFile(s.cfg.HealthPath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "fixture-secret") {
		t.Fatal("native output persisted")
	}
	var h Health
	if err := json.Unmarshal(data, &h); err != nil {
		t.Fatal(err)
	}
	if h.Healthy || h.Skipped != 1 || h.Code != "omissions" {
		t.Fatalf("omissions hidden: %+v", h)
	}
	_, _ = w.Write([]byte(strings.Repeat("x", maxReportBytes+1) + "\n{\"uploaded\":0,\"skipped\":0,\"failed\":1}\n"))
	if len(w.line) > maxReportBytes {
		t.Fatal("report buffer unbounded")
	}
	if s.health.Healthy || s.health.Code != "shipping_failed" {
		t.Fatal("failed shipping hidden")
	}
	before := s.health
	_, _ = w.Write([]byte("{\"uploaded\":-1,\"skipped\":0,\"failed\":0}\n"))
	if !reflect.DeepEqual(before, s.health) {
		t.Fatal("accepted invalid counters")
	}
	_, _ = w.Write([]byte("{\"uploaded\":1,\"skipped\":0,\"failed\":0}\n"))
	if !s.health.Healthy {
		t.Fatal("valid poll not reflected")
	}
}

func TestStartErrorsNeverLogNativeBytes(t *testing.T) {
	s := testSupervisor(t)
	var logs strings.Builder
	s.log = slog.New(slog.NewTextHandler(&logs, nil))
	s.start = func() (child, error) { return nil, errors.New("fixture-secret") }
	s.wait = func(context.Context, time.Duration) bool { return false }
	s.Run(context.Background())
	if strings.Contains(logs.String(), "fixture-secret") {
		t.Fatal("child error bytes logged")
	}
}

func TestDisposableProcessIsReapedOnStop(t *testing.T) {
	s := testSupervisor(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	// A disposable native history is present, but the fixture executable only reports counters.
	root := filepath.Join(home, ".claude", "projects", "fixture")
	if err := os.MkdirAll(root, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "session.jsonl"), []byte("{\"type\":\"user\",\"message\":{\"content\":\"fixture\"}}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	s.cfg.CLIPath = filepath.Join(home, "neura-fixture")
	if err := os.WriteFile(s.cfg.CLIPath, []byte("#!/bin/sh\ntrap 'exit 0' TERM\nprintf '{\"uploaded\":1,\"skipped\":0,\"failed\":0}\\n'\nwhile :; do sleep 1; done\n"), 0700); err != nil {
		t.Fatal(err)
	}
	started := make(chan *commandChild, 1)
	s.start = func() (child, error) {
		c, err := s.startCommand()
		if err == nil {
			started <- c.(*commandChild)
		}
		return c, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	var c *commandChild
	select {
	case c = <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("fixture did not start")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("fixture not reaped")
	}
	if c.cmd.ProcessState == nil {
		t.Fatal("child process has not been reaped")
	}
}

func TestHealthWriteFailureDoesNotReportSuccess(t *testing.T) {
	var logs strings.Builder
	s := New(Config{HealthPath: t.TempDir()}, slog.New(slog.NewTextHandler(&logs, nil)))
	s.report([]byte(`{"uploaded":1,"skipped":0,"failed":0}`))
	if s.health.Healthy || s.health.Code != "health_write_failed" {
		t.Fatalf("health write failure hidden: %+v", s.health)
	}
	if !strings.Contains(logs.String(), "health_write_failed") {
		t.Fatal("health write failure absent from safe status log")
	}
}
