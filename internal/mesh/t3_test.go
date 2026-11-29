package mesh_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/abhirupghosh/code-telemetry/internal/mesh"
)

func createT3TestDB(t *testing.T, userdataDir string) *sql.DB {
	t.Helper()
	dbPath := filepath.Join(userdataDir, "statev2.sqlite")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite %s: %v", dbPath, err)
	}
	schema := `
CREATE TABLE projection_projects (
	project_id TEXT PRIMARY KEY,
	title TEXT NOT NULL,
	workspace_root TEXT NOT NULL,
	deleted_at TEXT,
	archived_at TEXT
);
CREATE TABLE orchestration_v2_projection_threads (
	thread_id TEXT PRIMARY KEY,
	project_id TEXT NOT NULL,
	title TEXT NOT NULL,
	default_provider TEXT NOT NULL,
	provider_instance_id TEXT,
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL,
	archived_at TEXT,
	deleted_at TEXT,
	payload_json TEXT NOT NULL
);
CREATE TABLE orchestration_v2_projection_runs (
	run_id TEXT PRIMARY KEY,
	thread_id TEXT NOT NULL,
	provider_instance_id TEXT,
	status TEXT NOT NULL,
	requested_at TEXT NOT NULL,
	completed_at TEXT
);
CREATE TABLE orchestration_v2_projection_runtime_requests (
	runtime_request_id TEXT PRIMARY KEY,
	thread_id TEXT NOT NULL,
	kind TEXT NOT NULL,
	status TEXT NOT NULL,
	resolved_at TEXT
);
CREATE TABLE orchestration_v2_projection_provider_threads (
	provider_thread_id TEXT PRIMARY KEY,
	thread_id TEXT,
	provider TEXT NOT NULL,
	status TEXT NOT NULL,
	payload_json TEXT NOT NULL
);`
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		t.Fatalf("init t3 schema: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func installFakeT3Binary(t *testing.T) string {
	t.Helper()
	binDir := t.TempDir()
	t3Path := filepath.Join(binDir, "t3")
	if err := os.WriteFile(t3Path, []byte("#!/bin/sh\necho '{\"ok\":true}'\n"), 0o755); err != nil {
		t.Fatalf("write fake t3: %v", err)
	}
	return t3Path
}

func TestReporter_T3DiscoveryProvidersStatesDedupAndFiltering(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell fake git/t3 test is unix-only")
	}

	now := time.Date(2026, 11, 29, 20, 0, 0, 0, time.UTC)
	recent := now.Add(-2 * time.Hour).Format("2006-01-02T15:04:05.000Z")
	created := now.Add(-6 * time.Hour).Format("2006-01-02T15:04:05.000Z")
	stale := now.Add(-72 * time.Hour).Format("2006-01-02T15:04:05.000Z")

	livePID := os.Getpid()
	stateDir := t.TempDir()
	claudeDir := t.TempDir()
	t3Dir := t.TempDir()
	fakeT3 := installFakeT3Binary(t)

	// Directories for git + multi-repo workspace scenarios.
	directRepo := filepath.Join(t.TempDir(), "neura")
	worktreeRepo := filepath.Join(t.TempDir(), "wt-neura")
	if err := os.MkdirAll(directRepo, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.MkdirAll(worktreeRepo, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	// Single-repo T3 worktree parent: 1 real allowed repo dir + 1 symlinked sibling repo.
	singleWorktreeParent := filepath.Join(t.TempDir(), "t3-worktree-parent")
	singleRealSub := filepath.Join(singleWorktreeParent, "code-telemetry")
	siblingTarget := filepath.Join(t.TempDir(), "sibling-neura")
	if err := os.MkdirAll(singleRealSub, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.MkdirAll(siblingTarget, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.Symlink(siblingTarget, filepath.Join(singleWorktreeParent, "neura")); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	// Multi-repo T3 workspace root (e.g. ~/data/code): 2 real allowed repo subdirs.
	multiRepoRoot := filepath.Join(t.TempDir(), "data-code")
	multiSub1 := filepath.Join(multiRepoRoot, "platform")
	multiSub2 := filepath.Join(multiRepoRoot, "neura")
	if err := os.MkdirAll(multiSub1, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.MkdirAll(multiSub2, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	// Scratch / private dir with only a disallowed repo subdir -> must be excluded.
	scratchDir := filepath.Join(t.TempDir(), "scratch")
	privateSub := filepath.Join(scratchDir, "personal-notes")
	if err := os.MkdirAll(privateSub, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	installFakeGit(t, map[string][2]string{
		directRepo:    {"https://github.com/abhirupghosh/neura.git", "feat/420-mesh"},
		worktreeRepo:  {"https://github.com/abhirupghosh/neura.git", "feat/20-t3-wake"},
		singleRealSub: {"git@github.com:abhirupghosh/code-telemetry.git", "feat/20-mesh-s12"},
		siblingTarget: {"https://github.com/abhirupghosh/neura.git", "main"},
		multiSub1:     {"https://github.com/abhirupghosh/neura.git", "main"},
		multiSub2:     {"https://github.com/abhirupghosh/neura.git", "main"},
		privateSub:    {"https://github.com/OtherOrg/private.git", "main"},
	})

	// Write live server-runtime.json.
	writeJSON(t, filepath.Join(t3Dir, "server-runtime.json"), fmt.Sprintf(`{"pid":%d,"port":3773}`, livePID))

	db := createT3TestDB(t, t3Dir)
	mustExec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(q, args...); err != nil {
			t.Fatalf("sql %q failed: %v", q, err)
		}
	}

	mustExec(`INSERT INTO projection_projects (project_id, title, workspace_root) VALUES
		('p-direct', 'neura', ?),
		('p-single-wt', 'code-wt', ?),
		('p-multi', 'code', ?),
		('p-scratch', 'scratch', ?)`,
		directRepo, singleWorktreeParent, multiRepoRoot, scratchDir)

	// 1. Claude (claudeAgent) active run + pending runtime request -> state="waiting", uses worktreePath.
	mustExec(`INSERT INTO orchestration_v2_projection_threads
		(thread_id, project_id, title, default_provider, provider_instance_id, created_at, updated_at, payload_json)
		VALUES ('tid-claude-wait', 'p-direct', 'Claude Waiting Thread', 'claudeAgent', 'claudeAgent', ?, ?, ?)`,
		created, recent, fmt.Sprintf(`{"worktreePath":%q,"branch":"t3/fallback"}`, worktreeRepo))
	mustExec(`INSERT INTO orchestration_v2_projection_runs (run_id, thread_id, provider_instance_id, status, requested_at, completed_at)
		VALUES ('run-1', 'tid-claude-wait', 'claudeAgent', 'running', ?, NULL)`, recent)
	mustExec(`INSERT INTO orchestration_v2_projection_runtime_requests (runtime_request_id, thread_id, kind, status, resolved_at)
		VALUES ('req-1', 'tid-claude-wait', 'approval', 'pending', NULL)`)

	// 2. Codex active run (queued), older than 48h -> still included because active run! state="busy".
	mustExec(`INSERT INTO orchestration_v2_projection_threads
		(thread_id, project_id, title, default_provider, provider_instance_id, created_at, updated_at, payload_json)
		VALUES ('tid-codex-busy', 'p-direct', 'Codex Busy Thread', 'codex', 'codex', ?, ?, '{}')`,
		stale, stale)
	mustExec(`INSERT INTO orchestration_v2_projection_runs (run_id, thread_id, provider_instance_id, status, requested_at, completed_at)
		VALUES ('run-2', 'tid-codex-busy', 'codex', 'queued', ?, NULL)`, recent)

	// 3. Grok idle thread with mcp:... ID in single-repo worktree parent (1 real dir + 1 symlink).
	mustExec(`INSERT INTO orchestration_v2_projection_threads
		(thread_id, project_id, title, default_provider, provider_instance_id, created_at, updated_at, payload_json)
		VALUES ('mcp:77e956e6-e706-447c-b643-097b0585c109', 'p-single-wt', 'Grok MCP Thread', 'grok', '', ?, ?, '{}')`,
		created, recent)

	// 4. Antigravity idle thread with mcp:launch:... ID in multi-repo workspace root -> Repo="" + keeps payload branch.
	mustExec(`INSERT INTO orchestration_v2_projection_threads
		(thread_id, project_id, title, default_provider, provider_instance_id, created_at, updated_at, payload_json)
		VALUES ('mcp:launch:abc123def456', 'p-multi', 'Antigravity Multi-Repo', 'antigravity', 'antigravity', ?, ?, '{"branch":"t3/multi-branch"}')`,
		created, recent)

	// 5. Gemini idle thread + unknown provider ('cursor' -> 't3') thread.
	mustExec(`INSERT INTO orchestration_v2_projection_threads
		(thread_id, project_id, title, default_provider, provider_instance_id, created_at, updated_at, payload_json)
		VALUES ('tid-gemini-idle', 'p-direct', 'Gemini Thread', 'gemini', 'gemini', ?, ?, '{}')`,
		created, recent)
	mustExec(`INSERT INTO orchestration_v2_projection_threads
		(thread_id, project_id, title, default_provider, provider_instance_id, created_at, updated_at, payload_json)
		VALUES ('tid-cursor-fallback', 'p-direct', 'Cursor Fallback', 'cursor', 'cursor', ?, ?, '{}')`,
		created, recent)

	// Excluded threads:
	// - settledAt non-null
	mustExec(`INSERT INTO orchestration_v2_projection_threads
		(thread_id, project_id, title, default_provider, provider_instance_id, created_at, updated_at, payload_json)
		VALUES ('tid-settled', 'p-direct', 'Settled', 'claudeAgent', 'claudeAgent', ?, ?, '{"settledAt":"2026-11-29T10:00:00Z"}')`,
		created, recent)
	// - import:...
	mustExec(`INSERT INTO orchestration_v2_projection_threads
		(thread_id, project_id, title, default_provider, provider_instance_id, created_at, updated_at, payload_json)
		VALUES ('import:123', 'p-direct', 'Imported', 'claudeAgent', 'claudeAgent', ?, ?, '{}')`,
		created, recent)
	// - thread:delegated-task:...
	mustExec(`INSERT INTO orchestration_v2_projection_threads
		(thread_id, project_id, title, default_provider, provider_instance_id, created_at, updated_at, payload_json)
		VALUES ('thread:delegated-task:xyz', 'p-direct', 'Delegated', 'claudeAgent', 'claudeAgent', ?, ?, '{}')`,
		created, recent)
	// - subagent with lineage.parentThreadId
	mustExec(`INSERT INTO orchestration_v2_projection_threads
		(thread_id, project_id, title, default_provider, provider_instance_id, created_at, updated_at, payload_json)
		VALUES ('thread:subagent:child1', 'p-direct', 'Subagent', 'antigravity', 'antigravity', ?, ?, '{"lineage":{"parentThreadId":"tid-claude-wait"}}')`,
		created, recent)
	// - child with top-level parentThreadId
	mustExec(`INSERT INTO orchestration_v2_projection_threads
		(thread_id, project_id, title, default_provider, provider_instance_id, created_at, updated_at, payload_json)
		VALUES ('tid-child2', 'p-direct', 'Child2', 'claudeAgent', 'claudeAgent', ?, ?, '{"parentThreadId":"tid-claude-wait"}')`,
		created, recent)
	// - stale >48h without active run
	mustExec(`INSERT INTO orchestration_v2_projection_threads
		(thread_id, project_id, title, default_provider, provider_instance_id, created_at, updated_at, payload_json)
		VALUES ('tid-old-idle', 'p-direct', 'Old Idle', 'claudeAgent', 'claudeAgent', ?, ?, '{}')`,
		stale, stale)
	// - scratch / disallowed workspace
	mustExec(`INSERT INTO orchestration_v2_projection_threads
		(thread_id, project_id, title, default_provider, provider_instance_id, created_at, updated_at, payload_json)
		VALUES ('tid-scratch', 'p-scratch', 'Scratch Thread', 'antigravity', 'antigravity', ?, ?, '{}')`,
		created, recent)

	// Claimed native IDs for deduplication:
	mustExec(`INSERT INTO orchestration_v2_projection_provider_threads (provider_thread_id, thread_id, provider, status, payload_json) VALUES
		('pt-1', 'tid-claude-wait', 'claudeAgent', 'active', '{"nativeThreadRef":{"nativeId":"native-claude-dup"}}'),
		('pt-2', 'tid-codex-busy', 'codex', 'active', '{"nativeThreadRef":{"nativeId":"native-codex-dup"}}')`)

	// Plant duplicate underlying Claude registry file & Codex marker (should be dropped!)
	// plus one standalone Claude session (should be kept!).
	writeJSON(t, filepath.Join(claudeDir, "dup.json"), fmt.Sprintf(`{"pid":%d,"sessionId":"native-claude-dup","cwd":%q,"status":"busy"}`, livePID, directRepo))
	writeJSON(t, filepath.Join(claudeDir, "standalone.json"), fmt.Sprintf(`{"pid":%d,"sessionId":"standalone-claude","cwd":%q,"status":"idle"}`, livePID, directRepo))
	writeJSON(t, filepath.Join(stateDir, "sessions", "codex", "native-codex-dup.json"), fmt.Sprintf(`{"tool":"codex","external_session_id":"native-codex-dup","pid":%d,"cwd":%q,"last_event":"UserPromptSubmit"}`, livePID, directRepo))

	up := &fakeUploader{}
	rep, err := mesh.New(mesh.Config{
		Hostname:           "t3-box",
		RepoOwnerAllowlist: []string{"abhirupghosh"},
		StateDir:           stateDir,
		ClaudeSessionsDir:  claudeDir,
		T3UserdataDir:      t3Dir,
		T3Binary:           fakeT3,
		Uploader:           up,
		Now:                func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("mesh.New: %v", err)
	}
	if err := rep.ReportOnce(context.Background()); err != nil {
		t.Fatalf("ReportOnce: %v", err)
	}

	got := up.last()
	if !slices.Equal(got.Capabilities, []string{"hook-inbox", "wake:t3"}) {
		t.Fatalf("capabilities = %v, want [hook-inbox wake:t3]", got.Capabilities)
	}

	byID := map[string]mesh.Session{}
	for _, s := range got.Sessions {
		byID[s.ExternalSessionID] = s
	}

	// Verify duplicates and excluded threads are absent.
	for _, excluded := range []string{
		"native-claude-dup", "native-codex-dup",
		"tid-settled", "import:123", "thread:delegated-task:xyz",
		"thread:subagent:child1", "tid-child2", "tid-old-idle", "tid-scratch",
	} {
		if _, found := byID[excluded]; found {
			t.Errorf("session %q should have been excluded/deduplicated, but was reported", excluded)
		}
	}

	// 6 valid T3 sessions + 1 standalone Claude session = 7 total.
	if len(got.Sessions) != 7 {
		t.Fatalf("got %d sessions, want 7: %+v", len(got.Sessions), got.Sessions)
	}

	// 1. Claude waiting via worktreePath.
	sClaude := byID["tid-claude-wait"]
	if sClaude.Tool != "claude" || sClaude.Surface != "t3" || sClaude.State != "waiting" || sClaude.Reach != "wake" {
		t.Errorf("tid-claude-wait mismatch: %+v", sClaude)
	}
	if sClaude.Repo != "abhirupghosh/neura" || sClaude.Branch != "feat/20-t3-wake" || sClaude.TicketID != "abhirupghosh/neura#20" {
		t.Errorf("tid-claude-wait git fields mismatch: %+v", sClaude)
	}

	// 2. Codex busy despite >48h updated_at.
	sCodex := byID["tid-codex-busy"]
	if sCodex.Tool != "codex" || sCodex.Surface != "t3" || sCodex.State != "busy" || sCodex.Reach != "wake" {
		t.Errorf("tid-codex-busy mismatch: %+v", sCodex)
	}

	// 3. Grok mcp:... in single-repo worktree parent (1 real dir + 1 symlink -> resolves to real dir).
	sGrok := byID["mcp:77e956e6-e706-447c-b643-097b0585c109"]
	if sGrok.Tool != "grok" || sGrok.Surface != "t3" || sGrok.State != "idle" || sGrok.Reach != "wake" {
		t.Errorf("grok mcp mismatch: %+v", sGrok)
	}
	if sGrok.Repo != "abhirupghosh/code-telemetry" || sGrok.Branch != "feat/20-mesh-s12" || sGrok.TicketID != "abhirupghosh/code-telemetry#20" {
		t.Errorf("grok single-repo worktree mismatch: %+v", sGrok)
	}

	// 4. Antigravity mcp:launch:... in multi-repo workspace root -> Repo="" and keeps T3 branch.
	sAG := byID["mcp:launch:abc123def456"]
	if sAG.Tool != "antigravity" || sAG.Surface != "t3" || sAG.State != "idle" || sAG.Reach != "wake" {
		t.Errorf("antigravity mismatch: %+v", sAG)
	}
	if sAG.Repo != "" || sAG.Branch != "t3/multi-branch" || sAG.TicketID != "" {
		t.Errorf("antigravity multi-repo fields mismatch: %+v", sAG)
	}

	// 5. Gemini and cursor->t3 fallback.
	if s := byID["tid-gemini-idle"]; s.Tool != "gemini" || s.Surface != "t3" || s.State != "idle" || s.Reach != "wake" {
		t.Errorf("gemini mismatch: %+v", s)
	}
	if s := byID["tid-cursor-fallback"]; s.Tool != "t3" || s.Surface != "t3" || s.State != "idle" || s.Reach != "wake" {
		t.Errorf("cursor fallback mismatch: %+v", s)
	}

	// 6. Standalone Claude session still present with notify_only.
	if s := byID["standalone-claude"]; s.Tool != "claude" || s.Surface != "terminal" || s.Reach != "notify_only" {
		t.Errorf("standalone-claude mismatch: %+v", s)
	}

	// LiveTarget returns full metadata for T3 thread.
	tgt, ok := rep.LiveTarget("antigravity", "mcp:launch:abc123def456")
	if !ok || tgt.Surface != "t3" || tgt.State != "idle" || tgt.Cwd != multiRepoRoot {
		t.Errorf("LiveTarget mismatch: (%+v, %v)", tgt, ok)
	}
}

func TestReporter_T3DeadPIDReturnsNoT3SessionsAndNoWakeCapability(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell fake git/t3 test is unix-only")
	}

	dead := deadPID(t)
	t3Dir := t.TempDir()
	fakeT3 := installFakeT3Binary(t)
	repoDir := filepath.Join(t.TempDir(), "repo")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	installFakeGit(t, map[string][2]string{
		repoDir: {"https://github.com/abhirupghosh/neura.git", "main"},
	})

	writeJSON(t, filepath.Join(t3Dir, "server-runtime.json"), fmt.Sprintf(`{"pid":%d,"port":3773}`, dead))
	db := createT3TestDB(t, t3Dir)
	now := time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
	if _, err := db.Exec(`INSERT INTO projection_projects (project_id, title, workspace_root) VALUES ('p1','neura',?)`, repoDir); err != nil {
		t.Fatalf("insert project: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO orchestration_v2_projection_threads
		(thread_id, project_id, title, default_provider, provider_instance_id, created_at, updated_at, payload_json)
		VALUES ('tid-1','p1','T','claudeAgent','claudeAgent',?,?,'{}')`, now, now); err != nil {
		t.Fatalf("insert thread: %v", err)
	}

	up := &fakeUploader{}
	rep, err := mesh.New(mesh.Config{
		Hostname:           "dead-t3-box",
		RepoOwnerAllowlist: []string{"abhirupghosh"},
		StateDir:           t.TempDir(),
		ClaudeSessionsDir:  t.TempDir(),
		T3UserdataDir:      t3Dir,
		T3Binary:           fakeT3,
		Uploader:           up,
	})
	if err != nil {
		t.Fatalf("mesh.New: %v", err)
	}
	if err := rep.ReportOnce(context.Background()); err != nil {
		t.Fatalf("ReportOnce: %v", err)
	}

	got := up.last()
	if !slices.Equal(got.Capabilities, []string{"hook-inbox"}) {
		t.Errorf("capabilities = %v, want [hook-inbox]", got.Capabilities)
	}
	if len(got.Sessions) != 0 {
		t.Errorf("expected 0 sessions when T3 PID is dead, got %+v", got.Sessions)
	}
}
