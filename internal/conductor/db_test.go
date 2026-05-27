package conductor

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

// makeTestDB creates a minimal Conductor-shaped SQLite DB in a temp dir
// and returns its path. The schema is a strict subset of the real
// Conductor schema — just enough columns for the joins in
// querySessions to resolve.
func makeTestDB(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "conductor.db")

	// Open read-write to seed; the reader will re-open read-only.
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("seed open: %v", err)
	}
	defer db.Close()

	schema := []string{
		`CREATE TABLE repos (
			id TEXT PRIMARY KEY,
			name TEXT,
			remote_url TEXT,
			root_path TEXT,
			default_branch TEXT
		)`,
		`CREATE TABLE workspaces (
			id TEXT PRIMARY KEY,
			repository_id TEXT,
			directory_name TEXT,
			workspace_name TEXT,
			branch TEXT,
			workspace_path TEXT,
			state TEXT,
			notes TEXT,
			pr_title TEXT,
			pr_description TEXT,
			linked_workspace_ids TEXT,
			intended_target_branch TEXT,
			manual_status TEXT,
			derived_status TEXT,
			archive_commit TEXT,
			sandbox_provider TEXT,
			creator_user_id TEXT
		)`,
		`CREATE TABLE sessions (
			id TEXT PRIMARY KEY,
			claude_session_id TEXT,
			workspace_id TEXT,
			agent_type TEXT,
			model TEXT,
			permission_mode TEXT,
			title TEXT,
			status TEXT,
			context_used_percent REAL,
			last_user_message_at TEXT,
			claude_effort_level TEXT,
			fast_mode INTEGER
		)`,
		`CREATE TABLE session_messages (
			id TEXT PRIMARY KEY,
			session_id TEXT
		)`,
		`CREATE TABLE attachments (
			id TEXT PRIMARY KEY,
			session_message_id TEXT
		)`,
		`CREATE TABLE diff_comments (
			id TEXT PRIMARY KEY,
			session_id TEXT
		)`,
	}
	for _, s := range schema {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("schema: %v", err)
		}
	}
	return path
}

func seedRow(t *testing.T, dbPath, sessID, claudeID, agent, lastMsg string) {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, err := db.Exec(`INSERT OR IGNORE INTO repos
		(id, name, remote_url, root_path, default_branch)
		VALUES ('r1', 'pepper', 'git@github.com:abhirupghosh/pepper.git',
		        '/Users/dev/code/pepper', 'main')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT OR IGNORE INTO workspaces
		(id, repository_id, directory_name, workspace_name, branch,
		 workspace_path, state, notes, pr_title, pr_description,
		 linked_workspace_ids, intended_target_branch, manual_status,
		 derived_status, archive_commit, sandbox_provider, creator_user_id)
		VALUES ('w1', 'r1', 'feature-x', 'Feature X', 'feature-x',
		        '/Users/dev/cdr/feature-x', 'active', 'small note',
		        'Add feature X', 'Closes #42', '["w2","w3"]', 'main',
		        'in_review', 'ready', '', 'apple-container', 'user-1')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO sessions
		(id, claude_session_id, workspace_id, agent_type, model,
		 permission_mode, title, status, context_used_percent,
		 last_user_message_at, claude_effort_level, fast_mode)
		VALUES (?, ?, 'w1', ?, 'claude-opus-4.7', 'acceptEdits',
		        'doing the thing', 'idle', 0.42, ?, 'high', 0)`,
		sessID, claudeID, agent, lastMsg); err != nil {
		t.Fatal(err)
	}
}

func TestQuerySessions_BasicJoin(t *testing.T) {
	dbPath := makeTestDB(t)
	seedRow(t, dbPath, "sess-1", "abc-123-uuid", "claude", "2026-05-27T10:00:00Z")

	db, err := openReadOnly(dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	rows, err := querySessions(context.Background(), db, time.Time{}, QueryOptions{})
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(rows))
	}
	got := rows[0]
	if got.ClaudeSessionID != "abc-123-uuid" {
		t.Errorf("ClaudeSessionID = %q", got.ClaudeSessionID)
	}
	if got.AgentType != "claude" {
		t.Errorf("AgentType = %q", got.AgentType)
	}
	if got.Workspace.Name != "Feature X" {
		t.Errorf("Workspace.Name = %q", got.Workspace.Name)
	}
	if got.Workspace.Branch != "feature-x" {
		t.Errorf("Workspace.Branch = %q", got.Workspace.Branch)
	}
	if got.Repo.RemoteURL != "git@github.com:abhirupghosh/pepper.git" {
		t.Errorf("Repo.RemoteURL = %q", got.Repo.RemoteURL)
	}
	if want := []string{"w2", "w3"}; !equalStrings(got.Workspace.LinkedWorkspaceIDs, want) {
		t.Errorf("LinkedWorkspaceIDs = %v, want %v", got.Workspace.LinkedWorkspaceIDs, want)
	}
	if got.ReaderVersion != ReaderVersion {
		t.Errorf("ReaderVersion = %d", got.ReaderVersion)
	}
}

func TestQuerySessions_WatermarkFilter(t *testing.T) {
	dbPath := makeTestDB(t)
	seedRow(t, dbPath, "sess-old", "uuid-old", "claude", "2026-05-26T10:00:00Z")
	seedRow(t, dbPath, "sess-new", "uuid-new", "claude", "2026-05-27T10:00:00Z")

	db, err := openReadOnly(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Watermark between the two rows: only the new one should come back.
	cutoff, _ := time.Parse(time.RFC3339, "2026-05-27T00:00:00Z")
	rows, err := querySessions(context.Background(), db, cutoff, QueryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(rows))
	}
	if rows[0].ClaudeSessionID != "uuid-new" {
		t.Errorf("got %q, want uuid-new", rows[0].ClaudeSessionID)
	}
}

func TestQuerySessions_Counts(t *testing.T) {
	dbPath := makeTestDB(t)
	seedRow(t, dbPath, "sess-1", "uuid-1", "claude", "2026-05-27T10:00:00Z")

	// Seed two messages, three attachments, two diff comments.
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`INSERT INTO session_messages (id, session_id) VALUES ('m1','sess-1'),('m2','sess-1')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO attachments (id, session_message_id) VALUES ('a1','m1'),('a2','m1'),('a3','m2')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO diff_comments (id, session_id) VALUES ('d1','sess-1'),('d2','sess-1')`); err != nil {
		t.Fatal(err)
	}

	rdb, err := openReadOnly(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rdb.Close()
	rows, err := querySessions(context.Background(), rdb, time.Time{}, QueryOptions{
		IncludeAttachmentCount:  true,
		IncludeDiffCommentCount: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("rows = %d", len(rows))
	}
	if rows[0].AttachmentCount != 3 {
		t.Errorf("AttachmentCount = %d, want 3", rows[0].AttachmentCount)
	}
	if rows[0].DiffCommentCount != 2 {
		t.Errorf("DiffCommentCount = %d, want 2", rows[0].DiffCommentCount)
	}
}

func TestQuerySessions_CountsOffByDefault(t *testing.T) {
	dbPath := makeTestDB(t)
	seedRow(t, dbPath, "sess-1", "uuid-1", "claude", "2026-05-27T10:00:00Z")

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = db.Exec(`INSERT INTO diff_comments (id, session_id) VALUES ('d1','sess-1')`)
	db.Close()

	rdb, err := openReadOnly(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rdb.Close()
	rows, err := querySessions(context.Background(), rdb, time.Time{}, QueryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if rows[0].DiffCommentCount != 0 {
		t.Errorf("expected count off; got %d", rows[0].DiffCommentCount)
	}
}

func TestOpenReadOnly_MissingFileFails(t *testing.T) {
	_, err := openReadOnly(filepath.Join(t.TempDir(), "nope.db"))
	if err == nil {
		t.Fatal("expected error for missing DB file")
	}
}

func TestCountRecentCodexSessions(t *testing.T) {
	dbPath := makeTestDB(t)
	seedRow(t, dbPath, "sess-cx", "uuid-cx", "codex", "2026-05-27T10:00:00Z")
	seedRow(t, dbPath, "sess-cl", "uuid-cl", "claude", "2026-05-27T10:00:00Z")
	seedRow(t, dbPath, "sess-cx-old", "uuid-cx-old", "codex", "2026-04-01T10:00:00Z")

	db, err := openReadOnly(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	cutoff, _ := time.Parse(time.RFC3339, "2026-05-01T00:00:00Z")
	n, err := countRecentCodexSessions(context.Background(), db, cutoff)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Errorf("recent codex sessions = %d, want 1", n)
	}
}

func TestSplitLinkedIDs(t *testing.T) {
	cases := map[string][]string{
		"":              nil,
		"[]":            nil,
		"null":          nil,
		`["a","b"]`:     {"a", "b"},
		"a,b,c":         {"a", "b", "c"},
		`[ "x" , "y" ]`: {"x", "y"},
		` , ,  `:        nil,
		`["just-one"]`:  {"just-one"},
	}
	for in, want := range cases {
		got := splitLinkedIDs(in)
		if !equalStrings(got, want) {
			t.Errorf("splitLinkedIDs(%q) = %v, want %v", in, got, want)
		}
	}
}

func TestParseTimeTolerant(t *testing.T) {
	if got := parseTimeTolerant(""); !got.IsZero() {
		t.Errorf("empty → %v, want zero", got)
	}
	if got := parseTimeTolerant("garbage"); !got.IsZero() {
		t.Errorf("garbage → %v, want zero", got)
	}
	if got := parseTimeTolerant("2026-05-27T10:00:00Z"); got.IsZero() {
		t.Error("rfc3339 parse failed")
	}
	if got := parseTimeTolerant("2026-05-27 10:00:00"); got.IsZero() {
		t.Error("sqlite-default parse failed")
	}
}

func TestTruncate(t *testing.T) {
	if got := truncate("hello", 100); got != "hello" {
		t.Errorf("short truncate changed string: %q", got)
	}
	long := make([]byte, maxStringField+10)
	for i := range long {
		long[i] = 'a'
	}
	got := truncate(string(long), maxStringField)
	if len(got) != maxStringField {
		t.Errorf("len = %d, want %d", len(got), maxStringField)
	}
}

// openRW is a test helper for mutating the seeded DB after the reader
// has opened it read-only (e.g. simulating a Conductor write between
// polls).
func openRW(t *testing.T, dbPath string) (*sql.DB, error) {
	t.Helper()
	return sql.Open("sqlite", dbPath)
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
