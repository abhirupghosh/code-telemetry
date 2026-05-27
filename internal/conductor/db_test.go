package conductor

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"
	"unicode/utf8"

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
		// attachments has a direct session_id FK in the live Conductor
		// schema; the reader counts via that column rather than
		// joining through session_messages (188k rows on a typical
		// developer laptop).
		`CREATE TABLE attachments (
			id TEXT PRIMARY KEY,
			session_id TEXT
		)`,
		// Mirrors the live Conductor schema: diff_comments has no
		// session_id column — only workspace_id. The reader's optional
		// count subquery scopes by workspace_id accordingly.
		`CREATE TABLE diff_comments (
			id TEXT PRIMARY KEY,
			workspace_id TEXT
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
	if _, err := db.Exec(`INSERT INTO attachments (id, session_id) VALUES ('a1','sess-1'),('a2','sess-1'),('a3','sess-1')`); err != nil {
		t.Fatal(err)
	}
	// Two diff_comments rows in workspace w1 — both should be counted
	// because the subquery scopes by workspace, not by session.
	if _, err := db.Exec(`INSERT INTO diff_comments (id, workspace_id) VALUES ('d1','w1'),('d2','w1')`); err != nil {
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
	if rows[0].WorkspaceDiffCommentCount != 2 {
		t.Errorf("WorkspaceDiffCommentCount = %d, want 2", rows[0].WorkspaceDiffCommentCount)
	}
}

// TestQuerySessions_DiffCommentsByWorkspace exercises the post-Mac-verification
// schema where diff_comments are FK'd to workspace_id (not session_id). It
// proves the IncludeDiffCommentCount=true path actually succeeds against
// the real schema shape, and that two sessions in the same workspace
// observe the same per-workspace count.
func TestQuerySessions_DiffCommentsByWorkspace(t *testing.T) {
	dbPath := makeTestDB(t)
	seedRow(t, dbPath, "sess-a", "uuid-a", "claude", "2026-05-27T10:00:00Z")
	seedRow(t, dbPath, "sess-b", "uuid-b", "claude", "2026-05-27T11:00:00Z")

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	// Three diff comments scoped to workspace w1 (both sessions share
	// that workspace), plus one orphan in an unknown workspace that
	// should be excluded from the count.
	if _, err := db.Exec(`INSERT INTO diff_comments (id, workspace_id)
		VALUES ('dc1','w1'),('dc2','w1'),('dc3','w1'),('dc4','w-other')`); err != nil {
		t.Fatal(err)
	}
	db.Close()

	rdb, err := openReadOnly(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rdb.Close()

	rows, err := querySessions(context.Background(), rdb, time.Time{}, QueryOptions{
		IncludeDiffCommentCount: true,
	})
	if err != nil {
		t.Fatalf("query with IncludeDiffCommentCount=true must succeed against real schema: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2", len(rows))
	}
	for _, r := range rows {
		if r.WorkspaceDiffCommentCount != 3 {
			t.Errorf("session %s WorkspaceDiffCommentCount = %d, want 3 (per-workspace count)",
				r.ClaudeSessionID, r.WorkspaceDiffCommentCount)
		}
	}
}

func TestQuerySessions_CountsOffByDefault(t *testing.T) {
	dbPath := makeTestDB(t)
	seedRow(t, dbPath, "sess-1", "uuid-1", "claude", "2026-05-27T10:00:00Z")

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = db.Exec(`INSERT INTO diff_comments (id, workspace_id) VALUES ('d1','w1')`)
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
	if rows[0].WorkspaceDiffCommentCount != 0 {
		t.Errorf("expected count off; got %d", rows[0].WorkspaceDiffCommentCount)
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

// TestSplitLinkedIDs_JSONArray exercises the canonical JSON-array form
// Conductor writes. encoding/json handles it correctly without the
// brittle bracket/quote stripping the fallback path uses.
func TestSplitLinkedIDs_JSONArray(t *testing.T) {
	got := splitLinkedIDs(`["abc","def"]`)
	want := []string{"abc", "def"}
	if !equalStrings(got, want) {
		t.Errorf("splitLinkedIDs(JSON array) = %v, want %v", got, want)
	}
}

// TestSplitLinkedIDs_JSONWithSpaces verifies that whitespace inside the
// JSON array is tolerated (encoding/json ignores it).
func TestSplitLinkedIDs_JSONWithSpaces(t *testing.T) {
	got := splitLinkedIDs(`[ "abc" , "def" ]`)
	want := []string{"abc", "def"}
	if !equalStrings(got, want) {
		t.Errorf("splitLinkedIDs(JSON w/ spaces) = %v, want %v", got, want)
	}
}

// TestSplitLinkedIDs_CommaFallback verifies that a non-JSON comma list
// still parses via the fallback path.
func TestSplitLinkedIDs_CommaFallback(t *testing.T) {
	got := splitLinkedIDs(`abc,def`)
	want := []string{"abc", "def"}
	if !equalStrings(got, want) {
		t.Errorf("splitLinkedIDs(comma) = %v, want %v", got, want)
	}
}

// TestSplitLinkedIDs_MalformedJSONFallsThrough verifies that a
// bracketed-but-broken input doesn't crash — the JSON parse fails and
// we fall through to the defensive comma split. We don't assert on the
// exact contents (the fallback is best-effort), only that we return
// without panicking and produce *some* slice.
func TestSplitLinkedIDs_MalformedJSONFallsThrough(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("splitLinkedIDs panicked on malformed JSON: %v", r)
		}
	}()
	got := splitLinkedIDs(`[a"b,c]`)
	// Whatever the fallback returns, it must be a deterministic slice
	// (or nil). The key invariant is "does not crash".
	_ = got
}

// TestSplitLinkedIDs_Empty verifies both empty-string and empty-array
// inputs return nil so the JSON field is omitted.
func TestSplitLinkedIDs_Empty(t *testing.T) {
	if got := splitLinkedIDs(""); got != nil {
		t.Errorf("splitLinkedIDs(\"\") = %v, want nil", got)
	}
	if got := splitLinkedIDs("[]"); got != nil {
		t.Errorf("splitLinkedIDs(\"[]\") = %v, want nil", got)
	}
}

// TestQuerySessions_SkipsEmptyStringTimestamps proves the SQL filter's
// empty-string guard (added alongside IS NOT NULL) excludes sessions
// whose last_user_message_at column was written as "" rather than NULL.
// An empty-string timestamp would otherwise sort BEFORE any real
// watermark and re-emit endlessly.
func TestQuerySessions_SkipsEmptyStringTimestamps(t *testing.T) {
	dbPath := makeTestDB(t)
	// Seed one valid row and one with an empty-string timestamp.
	seedRow(t, dbPath, "sess-ok", "uuid-ok", "claude", "2026-05-27T10:00:00Z")
	seedRow(t, dbPath, "sess-empty", "uuid-empty", "claude", "")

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
		t.Fatalf("rows = %d, want 1 (empty-timestamp row must be filtered)", len(rows))
	}
	if rows[0].ClaudeSessionID != "uuid-ok" {
		t.Errorf("got %q, want uuid-ok", rows[0].ClaudeSessionID)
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

// TestTruncate_Unicode covers multi-byte codepoints. The old byte-index
// implementation silently corrupted these by slicing mid-codepoint; we
// now walk runes so the result is always valid UTF-8 and the rune count
// is what the docstring promises.
func TestTruncate_Unicode(t *testing.T) {
	cases := []struct {
		name  string
		in    string
		limit int
		want  string
	}{
		{
			// "hello 😀 world" → 13 runes total (😀 is one rune, 4
			// bytes). Truncating to 8 runes lands just after the
			// space that follows the emoji: "hello "(6) + 😀(7) +
			// " "(8). The emoji must survive intact even though
			// its 4 bytes straddle the byte index the old impl
			// would have sliced at.
			name:  "emoji_keeps_codepoint",
			in:    "hello 😀 world",
			limit: 8,
			want:  "hello 😀 ",
		},
		{
			name:  "cjk_4_runes",
			in:    "测试中文字符串",
			limit: 4,
			want:  "测试中文",
		},
		{
			name:  "cyrillic_5_runes",
			in:    "Привет, мир!",
			limit: 5,
			want:  "Приве",
		},
		{
			// Boundary case: limit lands exactly on the rune count,
			// so the whole string survives (and the byte-len fast
			// path is irrelevant since byte len > rune len here).
			name:  "exact_boundary",
			in:    "测试",
			limit: 2,
			want:  "测试",
		},
		{
			// The old impl would slice at byte 9 — one byte short
			// of the 4-byte emoji at bytes 7..10 — and yield a
			// corrupted trailing fragment. Rune-aware logic backs
			// off cleanly to before the emoji.
			name:  "stops_before_partial_emoji",
			in:    "abcdef\xf0\x9f\x98\x80xyz", // "abcdef😀xyz", emoji starts at byte 6
			limit: 6,
			want:  "abcdef",
		},
		{
			name:  "limit_zero",
			in:    "测试",
			limit: 0,
			// Byte-length (6) > limit (0), so fast path is skipped;
			// walk consumes 0 runes and returns "".
			want: "",
		},
		{
			// ASCII still works the same as before.
			name:  "ascii_under_limit",
			in:    "abc",
			limit: 10,
			want:  "abc",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := truncate(tc.in, tc.limit)
			if got != tc.want {
				t.Errorf("truncate(%q, %d) = %q, want %q", tc.in, tc.limit, got, tc.want)
			}
			if !utf8.ValidString(got) {
				t.Errorf("truncate(%q, %d) returned invalid UTF-8: %q", tc.in, tc.limit, got)
			}
			if rc := utf8.RuneCountInString(got); rc > tc.limit && tc.limit > 0 {
				t.Errorf("truncate(%q, %d) rune count = %d, exceeds limit", tc.in, tc.limit, rc)
			}
		})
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
