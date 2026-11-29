package mesh_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhirupghosh/code-telemetry/internal/mesh"
	"github.com/abhirupghosh/code-telemetry/internal/uploader"
)

func deadPID(t *testing.T) int {
	t.Helper()
	cmd := exec.Command("true")
	if err := cmd.Run(); err != nil {
		t.Fatalf("spawn short-lived process: %v", err)
	}
	return cmd.Process.Pid
}

// installFakeGit puts a shell script named "git" at the front of PATH.
// It maps each cwd argument to remote/branch lines via a simple table file and
// increments a call counter file on every invocation.
func installFakeGit(t *testing.T, repos map[string][2]string) string {
	t.Helper()
	binDir := t.TempDir()
	counterFile := filepath.Join(binDir, "count")

	var cases strings.Builder
	for cwd, rb := range repos {
		fmt.Fprintf(&cases, "  %q)\n    remote=%q\n    branch=%q\n    ;;\n", cwd, rb[0], rb[1])
	}

	script := fmt.Sprintf(`#!/bin/sh
echo x >> %q
cwd=""
if [ "$1" = "-C" ]; then
  cwd="$2"
  shift 2
fi
remote=""
branch=""
case "$cwd" in
%s  *)
    exit 128
    ;;
esac
if [ "$1" = "remote" ] && [ "$2" = "get-url" ]; then
  if [ -z "$remote" ]; then exit 2; fi
  printf '%%s\n' "$remote"
  exit 0
fi
if [ "$1" = "rev-parse" ] && [ "$2" = "--abbrev-ref" ]; then
  if [ -z "$branch" ]; then exit 128; fi
  printf '%%s\n' "$branch"
  exit 0
fi
exit 1
`, counterFile, cases.String())

	gitPath := filepath.Join(binDir, "git")
	if err := os.WriteFile(gitPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake git: %v", err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return counterFile
}

func countLines(t *testing.T, path string) int {
	t.Helper()
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0
	}
	if err != nil {
		t.Fatalf("read counter: %v", err)
	}
	return bytes.Count(b, []byte("\n"))
}

type fakeUploader struct {
	mu      sync.Mutex
	reports []mesh.HostReport
	resp    mesh.HostReportResponse
	err     error
}

func (f *fakeUploader) ReportMeshHost(_ context.Context, req mesh.HostReport) (mesh.HostReportResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reports = append(f.reports, req)
	if f.err != nil {
		return mesh.HostReportResponse{}, f.err
	}
	return f.resp, nil
}

func (f *fakeUploader) last() mesh.HostReport {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reports[len(f.reports)-1]
}

func writeJSON(t *testing.T, path string, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func TestReporter_ClaudeRegistryLiveDeadAndTimestamps(t *testing.T) {
	live := os.Getpid()
	dead := deadPID(t)
	claudeDir := t.TempDir()
	stateDir := t.TempDir()
	repoDir := "/work/neura"

	installFakeGit(t, map[string][2]string{
		repoDir: {"https://github.com/abhirupghosh/neura.git", "feat/418-billing-schema"},
	})

	// Live terminal session with numeric ms/s timestamps.
	writeJSON(t, filepath.Join(claudeDir, fmt.Sprintf("%d.json", live)), fmt.Sprintf(`{
		"pid": %d,
		"sessionId": "0b0c7c2e-5d0e-4f0e-9a6e-1f2d3c4b5a69",
		"cwd": %q,
		"kind": "interactive",
		"status": "busy",
		"name": "billing schema fix",
		"startedAt": 1764321123000,
		"updatedAt": 1764322811
	}`, live, repoDir))

	// Live background session with RFC3339 timestamps and unknown status fallback.
	writeJSON(t, filepath.Join(claudeDir, "bg.json"), fmt.Sprintf(`{
		"pid": %d,
		"sessionId": "bg-session-1",
		"cwd": %q,
		"kind": "background",
		"status": "gone",
		"startedAt": "2026-11-28T09:12:03Z",
		"updatedAt": "2026-11-28T09:40:11+02:00"
	}`, live, repoDir))

	// Dead PID should be skipped.
	writeJSON(t, filepath.Join(claudeDir, fmt.Sprintf("%d.json", dead)), fmt.Sprintf(`{
		"pid": %d,
		"sessionId": "dead-session",
		"cwd": %q,
		"status": "idle"
	}`, dead, repoDir))

	// Malformed JSON should be skipped.
	writeJSON(t, filepath.Join(claudeDir, "broken.json"), `{not json`)

	// Symlink should be skipped.
	target := filepath.Join(t.TempDir(), "sym-target.json")
	writeJSON(t, target, fmt.Sprintf(`{"pid":%d,"sessionId":"symlink-session","cwd":%q,"status":"idle"}`, live, repoDir))
	if err := os.Symlink(target, filepath.Join(claudeDir, "symlink.json")); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	up := &fakeUploader{
		resp: mesh.HostReportResponse{
			HostID: "host-uuid-1",
			Sessions: []mesh.ReportedSession{
				{Tool: "claude", ExternalSessionID: "0b0c7c2e-5d0e-4f0e-9a6e-1f2d3c4b5a69", SessionID: "sess-uuid-1"},
			},
			PollAfterSeconds: 10,
		},
	}
	rep, err := mesh.New(mesh.Config{
		Hostname:           "test-box",
		RepoOwnerAllowlist: []string{"abhirupghosh"},
		StateDir:           stateDir,
		ClaudeSessionsDir:  claudeDir,
		T3UserdataDir:      t.TempDir(),
		Uploader:           up,
	})
	if err != nil {
		t.Fatalf("mesh.New: %v", err)
	}
	if err := rep.ReportOnce(context.Background()); err != nil {
		t.Fatalf("ReportOnce: %v", err)
	}

	got := up.last()
	if got.Contract != 1 || got.Hostname != "test-box" {
		t.Fatalf("unexpected envelope: %+v", got)
	}
	if len(got.Capabilities) != 1 || got.Capabilities[0] != "hook-inbox" {
		t.Fatalf("capabilities = %v, want [hook-inbox]", got.Capabilities)
	}
	if len(got.Sessions) != 2 {
		t.Fatalf("expected 2 live sessions, got %d: %+v", len(got.Sessions), got.Sessions)
	}

	byID := map[string]mesh.Session{}
	for _, s := range got.Sessions {
		byID[s.ExternalSessionID] = s
	}

	s1 := byID["0b0c7c2e-5d0e-4f0e-9a6e-1f2d3c4b5a69"]
	if s1.Surface != "terminal" || s1.State != "busy" || s1.Reach != "notify_only" || s1.Name != "billing schema fix" {
		t.Errorf("s1 mismatch: %+v", s1)
	}
	if s1.Repo != "abhirupghosh/neura" || s1.Branch != "feat/418-billing-schema" || s1.TicketID != "abhirupghosh/neura#418" {
		t.Errorf("s1 git fields mismatch: %+v", s1)
	}
	if s1.StartedAt == nil || s1.StartedAt.Unix() != 1764321123 || s1.LastActivityAt == nil || s1.LastActivityAt.Unix() != 1764322811 {
		t.Errorf("s1 timestamps mismatch: started=%v last=%v", s1.StartedAt, s1.LastActivityAt)
	}

	s2 := byID["bg-session-1"]
	if s2.Surface != "background" || s2.State != "unknown" || s2.Reach != "notify_only" {
		t.Errorf("s2 mismatch (status 'gone' must map to 'unknown'): %+v", s2)
	}
	if s2.StartedAt == nil || s2.StartedAt.Format(time.RFC3339) != "2026-11-28T09:12:03Z" {
		t.Errorf("s2 started_at = %v", s2.StartedAt)
	}
	if s2.LastActivityAt == nil || s2.LastActivityAt.Format(time.RFC3339) != "2026-11-28T07:40:11Z" {
		t.Errorf("s2 last_activity_at = %v, want UTC", s2.LastActivityAt)
	}

	// Ensure unexported fields never appear in serialized JSON.
	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	for _, forbidden := range []string{"cwd", "tmux", "/work/neura", strconv.Itoa(live)} {
		if strings.Contains(string(raw), forbidden) {
			t.Errorf("wire JSON leaked forbidden substring %q: %s", forbidden, raw)
		}
	}

	// State getters populated from response.
	if rep.HostID() != "host-uuid-1" {
		t.Errorf("HostID() = %q, want host-uuid-1", rep.HostID())
	}
	if id, ok := rep.SessionID("claude", "0b0c7c2e-5d0e-4f0e-9a6e-1f2d3c4b5a69"); !ok || id != "sess-uuid-1" {
		t.Errorf("SessionID = (%q, %v), want (sess-uuid-1, true)", id, ok)
	}
	if !rep.IsLiveSession("claude", "bg-session-1") || rep.IsLiveSession("claude", "dead-session") {
		t.Errorf("IsLiveSession mismatch")
	}
}

func TestReporter_MarkersAndDeadMarkerDeletion(t *testing.T) {
	live := os.Getpid()
	dead := deadPID(t)
	stateDir := t.TempDir()
	claudeDir := t.TempDir()
	repoDir := "/work/repo"

	installFakeGit(t, map[string][2]string{
		repoDir: {"git@github.com:abhirupghosh/code-telemetry.git", "main"},
	})

	cases := []struct {
		sid       string
		lastEvent string
		wantState string
	}{
		{"codex-stop", "Stop", "idle"},
		{"codex-start", "SessionStart", "idle"},
		{"codex-prompt", "UserPromptSubmit", "busy"},
		{"codex-other", "PostToolUse", "unknown"},
	}
	for _, tc := range cases {
		writeJSON(t, filepath.Join(stateDir, "sessions", "codex", tc.sid+".json"), fmt.Sprintf(`{
			"tool": "codex",
			"external_session_id": %q,
			"pid": %d,
			"cwd": %q,
			"tmux_pane": "%%12",
			"started_at": "2026-11-28T09:12:03Z",
			"last_event": %q,
			"last_event_at": "2026-11-28T09:40:11Z"
		}`, tc.sid, live, repoDir, tc.lastEvent))
	}

	deadMarker := filepath.Join(stateDir, "sessions", "codex", "dead-codex.json")
	writeJSON(t, deadMarker, fmt.Sprintf(`{
		"tool": "codex",
		"external_session_id": "dead-codex",
		"pid": %d,
		"cwd": %q,
		"last_event": "Stop"
	}`, dead, repoDir))

	// Symlink marker must not be followed or deleted.
	symTarget := filepath.Join(t.TempDir(), "real.json")
	writeJSON(t, symTarget, fmt.Sprintf(`{"tool":"codex","external_session_id":"sym-id","pid":%d,"cwd":%q,"last_event":"Stop"}`, dead, repoDir))
	symPath := filepath.Join(stateDir, "sessions", "codex", "sym-id.json")
	if err := os.Symlink(symTarget, symPath); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	up := &fakeUploader{}
	rep, err := mesh.New(mesh.Config{
		Hostname:           "box",
		RepoOwnerAllowlist: []string{"abhirupghosh"},
		StateDir:           stateDir,
		ClaudeSessionsDir:  claudeDir,
		T3UserdataDir:      t.TempDir(),
		Uploader:           up,
	})
	if err != nil {
		t.Fatalf("mesh.New: %v", err)
	}
	if err := rep.ReportOnce(context.Background()); err != nil {
		t.Fatalf("ReportOnce: %v", err)
	}

	// Dead marker deleted; symlink untouched.
	if _, err := os.Stat(deadMarker); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("expected dead marker to be deleted, stat err = %v", err)
	}
	if _, err := os.Lstat(symPath); err != nil {
		t.Errorf("symlink marker should not have been removed: %v", err)
	}

	got := up.last()
	if len(got.Sessions) != len(cases) {
		t.Fatalf("got %d sessions, want %d: %+v", len(got.Sessions), len(cases), got.Sessions)
	}
	byID := map[string]mesh.Session{}
	for _, s := range got.Sessions {
		byID[s.ExternalSessionID] = s
	}
	for _, tc := range cases {
		s, ok := byID[tc.sid]
		if !ok {
			t.Errorf("missing session %s", tc.sid)
			continue
		}
		if s.State != tc.wantState || s.Surface != "terminal" || s.Reach != "next_turn" {
			t.Errorf("%s: got state=%q surface=%q reach=%q, want state=%q surface=terminal reach=next_turn",
				tc.sid, s.State, s.Surface, s.Reach, tc.wantState)
		}
		if s.TicketID != "" {
			t.Errorf("%s: main branch must yield empty ticket_id, got %q", tc.sid, s.TicketID)
		}
	}
}

func TestReporter_MergesClaudeRegistryAndMarker(t *testing.T) {
	live := os.Getpid()
	stateDir := t.TempDir()
	claudeDir := t.TempDir()
	repoDir := "/work/neura"

	installFakeGit(t, map[string][2]string{
		repoDir: {"ssh://git@github.com/abhirupghosh/neura.git", "feat/418-foo"},
	})

	// Same Claude session exists in both registry and marker.
	// Registry has waiting/background/name; marker has idle/terminal.
	// Registry state/surface/name must win, and marker gives reach: next_turn.
	writeJSON(t, filepath.Join(claudeDir, "1.json"), fmt.Sprintf(`{
		"pid": %d,
		"sessionId": "shared-sid",
		"cwd": %q,
		"kind": "background",
		"status": "waiting",
		"name": "registry title"
	}`, live, repoDir))

	writeJSON(t, filepath.Join(stateDir, "sessions", "claude", "shared-sid.json"), fmt.Sprintf(`{
		"tool": "claude",
		"external_session_id": "shared-sid",
		"pid": %d,
		"cwd": %q,
		"last_event": "Stop"
	}`, live, repoDir))

	// Duplicate Claude registry entries WITHOUT a marker must remain ONE row with notify_only.
	writeJSON(t, filepath.Join(claudeDir, "2a.json"), fmt.Sprintf(`{"pid":%d,"sessionId":"dup-no-marker","cwd":%q,"status":"idle"}`, live, repoDir))
	writeJSON(t, filepath.Join(claudeDir, "2b.json"), fmt.Sprintf(`{"pid":%d,"sessionId":"dup-no-marker","cwd":%q,"status":"busy"}`, live, repoDir))

	up := &fakeUploader{}
	rep, err := mesh.New(mesh.Config{
		Hostname:           "box",
		RepoOwnerAllowlist: []string{"abhirupghosh"},
		StateDir:           stateDir,
		ClaudeSessionsDir:  claudeDir,
		T3UserdataDir:      t.TempDir(),
		Uploader:           up,
	})
	if err != nil {
		t.Fatalf("mesh.New: %v", err)
	}
	if err := rep.ReportOnce(context.Background()); err != nil {
		t.Fatalf("ReportOnce: %v", err)
	}

	got := up.last()
	if len(got.Sessions) != 2 {
		t.Fatalf("expected 2 merged sessions, got %d: %+v", len(got.Sessions), got.Sessions)
	}
	byID := map[string]mesh.Session{}
	for _, s := range got.Sessions {
		byID[s.ExternalSessionID] = s
	}

	shared := byID["shared-sid"]
	if shared.State != "waiting" || shared.Surface != "background" || shared.Name != "registry title" || shared.Reach != "next_turn" {
		t.Errorf("merged session mismatch: %+v", shared)
	}
	if shared.TicketID != "abhirupghosh/neura#418" {
		t.Errorf("ticket_id = %q, want abhirupghosh/neura#418", shared.TicketID)
	}

	dup := byID["dup-no-marker"]
	if dup.Reach != "notify_only" {
		t.Errorf("dup without marker must have reach=notify_only, got %q", dup.Reach)
	}
}

func TestReporter_FilteringAllowlistValidationAndEmptySnapshot(t *testing.T) {
	live := os.Getpid()
	stateDir := t.TempDir()
	claudeDir := t.TempDir()

	installFakeGit(t, map[string][2]string{
		"/work/allowed":   {"https://x-token:ghp_secret@github.com/abhirupghosh/neura.git", "feat/42-ok"},
		"/work/forbidden": {"https://github.com/OtherOrg/private-repo.git", "feat/99-nope"},
	})

	// Allowed repo, valid ID -> kept.
	writeJSON(t, filepath.Join(claudeDir, "ok.json"), fmt.Sprintf(`{"pid":%d,"sessionId":"valid_id.1-a","cwd":"/work/allowed","status":"idle"}`, live))
	// Disallowed owner -> dropped.
	writeJSON(t, filepath.Join(claudeDir, "other.json"), fmt.Sprintf(`{"pid":%d,"sessionId":"other-org","cwd":"/work/forbidden","status":"idle"}`, live))
	// Outside git -> dropped.
	writeJSON(t, filepath.Join(claudeDir, "nogit.json"), fmt.Sprintf(`{"pid":%d,"sessionId":"no-git","cwd":"/work/not-a-repo","status":"idle"}`, live))
	// Bad session ID -> dropped.
	writeJSON(t, filepath.Join(claudeDir, "badsid.json"), fmt.Sprintf(`{"pid":%d,"sessionId":"../bad/sid","cwd":"/work/allowed","status":"idle"}`, live))
	// Unrecognized tool -> dropped.
	writeJSON(t, filepath.Join(stateDir, "sessions", "unknown-tool", "s1.json"), fmt.Sprintf(`{"tool":"unknown-tool","external_session_id":"s1","pid":%d,"cwd":"/work/allowed","last_event":"Stop"}`, live))

	up := &fakeUploader{}
	rep, err := mesh.New(mesh.Config{
		Hostname:           "box",
		RepoOwnerAllowlist: []string{"abhirupghosh"},
		StateDir:           stateDir,
		ClaudeSessionsDir:  claudeDir,
		T3UserdataDir:      t.TempDir(),
		Uploader:           up,
	})
	if err != nil {
		t.Fatalf("mesh.New: %v", err)
	}
	if err := rep.ReportOnce(context.Background()); err != nil {
		t.Fatalf("ReportOnce: %v", err)
	}

	got := up.last()
	if len(got.Sessions) != 1 || got.Sessions[0].ExternalSessionID != "valid_id.1-a" {
		t.Fatalf("expected only valid_id.1-a, got %+v", got.Sessions)
	}

	// Remove the allowed session; next snapshot must serialize "sessions":[] not null.
	_ = os.Remove(filepath.Join(claudeDir, "ok.json"))
	if err := rep.ReportOnce(context.Background()); err != nil {
		t.Fatalf("ReportOnce (empty): %v", err)
	}
	emptyReport := up.last()
	raw, err := json.Marshal(emptyReport)
	if err != nil {
		t.Fatalf("marshal empty: %v", err)
	}
	if !strings.Contains(string(raw), `"sessions":[]`) {
		t.Errorf("empty snapshot must serialize sessions as [], got: %s", raw)
	}
	if rep.IsLiveSession("claude", "valid_id.1-a") {
		t.Errorf("removed session should no longer be live")
	}
}

func TestReporter_CapsAt200Sessions(t *testing.T) {
	live := os.Getpid()
	stateDir := t.TempDir()
	claudeDir := t.TempDir()
	repoDir := "/work/neura"

	installFakeGit(t, map[string][2]string{
		repoDir: {"https://github.com/abhirupghosh/neura.git", "main"},
	})
	for i := 0; i < 210; i++ {
		writeJSON(t, filepath.Join(claudeDir, fmt.Sprintf("s%03d.json", i)),
			fmt.Sprintf(`{"pid":%d,"sessionId":"sess-%03d","cwd":%q,"status":"idle"}`, live, i, repoDir))
	}

	up := &fakeUploader{}
	rep, err := mesh.New(mesh.Config{
		Hostname:           "box",
		RepoOwnerAllowlist: []string{"abhirupghosh"},
		StateDir:           stateDir,
		ClaudeSessionsDir:  claudeDir,
		T3UserdataDir:      t.TempDir(),
		Uploader:           up,
	})
	if err != nil {
		t.Fatalf("mesh.New: %v", err)
	}
	if err := rep.ReportOnce(context.Background()); err != nil {
		t.Fatalf("ReportOnce: %v", err)
	}
	if n := len(up.last().Sessions); n != 200 {
		t.Fatalf("sessions len = %d, want 200", n)
	}
}

func TestReporter_GitCacheRespectsTTL(t *testing.T) {
	live := os.Getpid()
	stateDir := t.TempDir()
	claudeDir := t.TempDir()
	repoDir := "/work/neura"

	counterFile := installFakeGit(t, map[string][2]string{
		repoDir: {"https://github.com/abhirupghosh/neura.git", "feat/10-cache"},
	})
	writeJSON(t, filepath.Join(claudeDir, "s.json"),
		fmt.Sprintf(`{"pid":%d,"sessionId":"cache-sid","cwd":%q,"status":"idle"}`, live, repoDir))

	now := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	up := &fakeUploader{}
	rep, err := mesh.New(mesh.Config{
		Hostname:           "box",
		RepoOwnerAllowlist: []string{"abhirupghosh"},
		StateDir:           stateDir,
		ClaudeSessionsDir:  claudeDir,
		T3UserdataDir:      t.TempDir(),
		Uploader:           up,
		Now:                func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("mesh.New: %v", err)
	}

	if err := rep.ReportOnce(context.Background()); err != nil {
		t.Fatalf("first report: %v", err)
	}
	firstCount := countLines(t, counterFile)
	if firstCount != 2 {
		t.Fatalf("expected 2 git calls on cold cache, got %d", firstCount)
	}

	// Within 60s TTL: zero extra git calls.
	now = now.Add(30 * time.Second)
	if err := rep.ReportOnce(context.Background()); err != nil {
		t.Fatalf("second report: %v", err)
	}
	if c := countLines(t, counterFile); c != firstCount {
		t.Fatalf("expected cached git info within 60s, calls=%d want %d", c, firstCount)
	}

	// Past 60s TTL: refreshes via git again.
	now = now.Add(31 * time.Second)
	if err := rep.ReportOnce(context.Background()); err != nil {
		t.Fatalf("third report: %v", err)
	}
	if c := countLines(t, counterFile); c != firstCount+2 {
		t.Fatalf("expected cache refresh past 60s, calls=%d want %d", c, firstCount+2)
	}
}

type levelRecorder struct {
	mu     sync.Mutex
	levels []slog.Level
}

func (l *levelRecorder) Enabled(_ context.Context, _ slog.Level) bool { return true }
func (l *levelRecorder) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	l.levels = append(l.levels, r.Level)
	l.mu.Unlock()
	return nil
}
func (l *levelRecorder) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l *levelRecorder) WithGroup(string) slog.Handler      { return l }

func (l *levelRecorder) hasError() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, lvl := range l.levels {
		if lvl >= slog.LevelError {
			return true
		}
	}
	return false
}

func TestReporter_404BackoffViaHTTPTest(t *testing.T) {
	var hits atomic.Int32
	secondHit := make(chan struct{}, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		n := hits.Add(1)
		if n == 1 {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"detail":"not found"}`)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"host_id":"h-1","sessions":[],"poll_after_seconds":10}`)
		select {
		case secondHit <- struct{}{}:
		default:
		}
	}))
	defer srv.Close()

	client := uploader.New(srv.URL, "sk-test", 2*time.Second)
	rec := &levelRecorder{}
	rep, err := mesh.New(mesh.Config{
		Hostname:           "box",
		ReportInterval:     15 * time.Millisecond,
		NotFoundBackoff:    120 * time.Millisecond,
		RepoOwnerAllowlist: []string{"abhirupghosh"},
		StateDir:           t.TempDir(),
		ClaudeSessionsDir:  t.TempDir(),
		T3UserdataDir:      t.TempDir(),
		Uploader:           client,
		Logger:             slog.New(rec),
	})
	if err != nil {
		t.Fatalf("mesh.New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	start := time.Now()
	go func() { done <- rep.Start(ctx) }()

	select {
	case <-secondHit:
		elapsed := time.Since(start)
		if elapsed < 100*time.Millisecond {
			t.Errorf("404 retry happened too fast (%v); expected backoff >= 100ms", elapsed)
		}
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatalf("timed out waiting for post-404 retry (hits=%d)", hits.Load())
	}

	// Wait until the client finishes decoding the 200 response before cancelling ctx.
	deadline := time.Now().Add(time.Second)
	for rep.HostID() == "" && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	if rec.hasError() {
		t.Errorf("404 backoff must never log at error level")
	}
	if rep.HostID() != "h-1" {
		t.Errorf("HostID() = %q, want h-1 after recovery", rep.HostID())
	}
}

func TestGitRemoteAndTicketParsing(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell fake git test is unix-only")
	}
	live := os.Getpid()
	cases := []struct {
		name       string
		remote     string
		branch     string
		wantRepo   string
		wantTicket string
	}{
		{
			name:       "https with .git and feat branch",
			remote:     "https://github.com/abhirupghosh/neura.git",
			branch:     "feat/418-billing-schema",
			wantRepo:   "abhirupghosh/neura",
			wantTicket: "abhirupghosh/neura#418",
		},
		{
			name:       "https with embedded credentials",
			remote:     "https://user:ghp_secret@github.com/abhirupghosh/neura",
			branch:     "418-direct",
			wantRepo:   "abhirupghosh/neura",
			wantTicket: "abhirupghosh/neura#418",
		},
		{
			name:       "scp ssh form",
			remote:     "git@github.com:abhirupghosh/code-telemetry.git",
			branch:     "fix/18",
			wantRepo:   "abhirupghosh/code-telemetry",
			wantTicket: "abhirupghosh/code-telemetry#18",
		},
		{
			name:       "ssh url form with main branch",
			remote:     "ssh://git@github.com/abhirupghosh/agent-skills.git",
			branch:     "main",
			wantRepo:   "abhirupghosh/agent-skills",
			wantTicket: "",
		},
	}

	repos := map[string][2]string{}
	claudeDir := t.TempDir()
	for i, tc := range cases {
		cwd := fmt.Sprintf("/work/case-%d", i)
		repos[cwd] = [2]string{tc.remote, tc.branch}
		writeJSON(t, filepath.Join(claudeDir, fmt.Sprintf("c%d.json", i)),
			fmt.Sprintf(`{"pid":%d,"sessionId":"case-%d","cwd":%q,"status":"idle"}`, live, i, cwd))
	}
	installFakeGit(t, repos)

	up := &fakeUploader{}
	rep, err := mesh.New(mesh.Config{
		Hostname:           "box",
		RepoOwnerAllowlist: []string{"abhirupghosh"},
		StateDir:           t.TempDir(),
		ClaudeSessionsDir:  claudeDir,
		T3UserdataDir:      t.TempDir(),
		Uploader:           up,
	})
	if err != nil {
		t.Fatalf("mesh.New: %v", err)
	}
	if err := rep.ReportOnce(context.Background()); err != nil {
		t.Fatalf("ReportOnce: %v", err)
	}

	byID := map[string]mesh.Session{}
	for _, s := range up.last().Sessions {
		byID[s.ExternalSessionID] = s
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, ok := byID[fmt.Sprintf("case-%d", i)]
			if !ok {
				t.Fatalf("session case-%d missing", i)
			}
			if s.Repo != tc.wantRepo {
				t.Errorf("repo = %q, want %q", s.Repo, tc.wantRepo)
			}
			if s.TicketID != tc.wantTicket {
				t.Errorf("ticket_id = %q, want %q", s.TicketID, tc.wantTicket)
			}
		})
	}
}
