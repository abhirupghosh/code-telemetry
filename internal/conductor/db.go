// Package conductor reads Conductor.app's local SQLite database for
// session and workspace metadata that is not present in the raw Claude /
// Codex JSONL transcripts the rest of the daemon already ships.
//
// Conductor (https://conductor.build) is a Mac-only Electron app that runs
// multiple Claude Code / Codex CLI sessions in parallel, one per isolated
// git worktree. It invokes the bundled `claude` binary with `--resume
// <session-id>` so the raw transcript still lands in the standard
// `~/.claude/projects/<encoded-cwd>/<session-uuid>.jsonl` location and is
// already captured by the existing tailer. The missing piece is the
// per-session metadata Conductor maintains in its own SQLite DB:
//
//   - workspaces.workspace_name / branch / pr_title / pr_description /
//     manual_status / derived_status / linked_workspace_ids / ...
//   - sessions.claude_session_id (= JSONL filename, sans ".jsonl"),
//     agent_type, model, permission_mode, title, status, effort, ...
//   - repos.remote_url / default_branch / root_path
//   - attachments and diff_comments aggregated as counts per session
//
// The reader is intentionally read-only, low-frequency (default 15-minute
// poll), and degrades gracefully when the DB is absent (non-macOS, or
// Conductor not installed). It joins sessions JOIN workspaces JOIN repos
// and ships one `ConductorSessionMeta` document per session whose
// `last_user_message_at` has advanced since the last poll. The chat
// content itself (session_messages, 188k rows on a sample machine) is
// never read by this package — it lives in JSONL and would double-ship if
// we touched it here.
package conductor

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	_ "modernc.org/sqlite"
)

// ReaderVersion is the wire-format / query-shape version. Bump when the
// shape of ConductorSessionMeta changes in a way that should make new
// entries override older ones for the same session.
const ReaderVersion = 1

// maxStringField caps long free-text columns (notes, pr_description) when
// they are projected onto the wire format. Anything past this is dropped;
// full text is captured in the JSONL transcript bytes if the user pasted
// it into chat.
const maxStringField = 4096

// ConductorSessionMeta is the JSON wire format shipped to
// `/api/telemetry/conductor-session-meta`. One record per Conductor
// session whose last_user_message_at has advanced since we last emitted.
//
// The canonical join key for downstream analytics is `ClaudeSessionID`:
// it is the JSONL filename (without the `.jsonl` suffix) of the
// transcript already shipped by the file tailer, so the backend can
// stitch metadata to the byte stream without any extra lookup.
type ConductorSessionMeta struct {
	Hostname        string  `json:"hostname"`
	ClaudeSessionID string  `json:"claude_session_id"`
	SessionDBID     string  `json:"session_db_id"`
	AgentType       string  `json:"agent_type"`
	Model           string  `json:"model,omitempty"`
	PermissionMode  string  `json:"permission_mode,omitempty"`
	EffortLevel     string  `json:"effort_level,omitempty"`
	FastMode        bool    `json:"fast_mode"`
	Title           string  `json:"title,omitempty"`
	SessionStatus   string  `json:"session_status,omitempty"`
	ContextUsedPct  float64 `json:"context_used_pct,omitempty"`
	// LastUserMessageAt is always present in the wire payload.
	// `omitempty` does not work on time.Time (it's a non-nilable struct,
	// so its "zero" value still serializes as "0001-01-01T00:00:00Z").
	// The SQL filter already enforces `last_user_message_at IS NOT NULL`
	// (and is empty-string guarded), so every row we emit has a real
	// timestamp anyway.
	LastUserMessageAt time.Time `json:"last_user_message_at"`

	Workspace WorkspaceMeta `json:"workspace"`
	Repo      RepoMeta      `json:"repo"`

	AttachmentCount           int `json:"attachment_count"`
	WorkspaceDiffCommentCount int `json:"workspace_diff_comment_count"`

	CapturedAt    time.Time `json:"captured_at"`
	ReaderVersion int       `json:"reader_version"`
}

// WorkspaceMeta is the workspace-level slice of the wire format.
type WorkspaceMeta struct {
	ID                   string   `json:"id"`
	Name                 string   `json:"name"`
	DirectoryName        string   `json:"directory_name"`
	Path                 string   `json:"path"`
	Branch               string   `json:"branch,omitempty"`
	State                string   `json:"state,omitempty"`
	ManualStatus         string   `json:"manual_status,omitempty"`
	DerivedStatus        string   `json:"derived_status,omitempty"`
	Notes                string   `json:"notes,omitempty"`
	PRTitle              string   `json:"pr_title,omitempty"`
	PRDescription        string   `json:"pr_description,omitempty"`
	IntendedTargetBranch string   `json:"intended_target_branch,omitempty"`
	LinkedWorkspaceIDs   []string `json:"linked_workspace_ids,omitempty"`
	ArchiveCommit        string   `json:"archive_commit,omitempty"`
	SandboxProvider      string   `json:"sandbox_provider,omitempty"`
	CreatorUserID        string   `json:"creator_user_id,omitempty"`
}

// RepoMeta is the repo-level slice of the wire format.
type RepoMeta struct {
	Name          string `json:"name"`
	RemoteURL     string `json:"remote_url,omitempty"`
	RootPath      string `json:"root_path,omitempty"`
	DefaultBranch string `json:"default_branch,omitempty"`
}

// QueryOptions tweak optional joins. Both are cheap (a count subquery per
// row at most) but off-by-default for the heavier diff_comments table.
type QueryOptions struct {
	IncludeAttachmentCount  bool
	IncludeDiffCommentCount bool
}

// openReadOnly opens the Conductor DB for read-only access. modernc.org/sqlite
// honors the standard SQLite URI parameters; we keep WAL handling implicit
// (the DB already lives in WAL mode and SQLite picks that up from the
// `-wal` / `-shm` sidecar files automatically) and just set a generous
// busy_timeout so a Conductor write checkpoint can't bounce our query.
//
// We deliberately do NOT call PRAGMA journal_mode here — the file is
// open read-only and changing the journal_mode requires a write
// transaction, which would fail. The DSN's `mode=ro` is the safety belt
// that guarantees we cannot accidentally mutate Conductor's state.
func openReadOnly(dbPath string) (*sql.DB, error) {
	if dbPath == "" {
		return nil, errors.New("conductor: db path required")
	}
	dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(5000)", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	// Single connection: avoids fanning multiple read transactions out
	// against a DB whose live writer (Conductor) may be checkpointing.
	db.SetMaxOpenConns(1)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// querySessions returns every session whose last_user_message_at is
// strictly greater than `afterUnix` (Unix epoch seconds), joined to
// its workspace + repo. Returns rows in ascending last_user_message_at
// order so the caller can advance a watermark deterministically.
//
// The query LEFT JOINs workspaces and repos so a session with a missing
// or already-deleted workspace still surfaces (with empty workspace
// fields). This matches the analytics contract: every claude_session_id
// the JSONL tailer can see should be representable in the metadata feed,
// even if Conductor's row was archived.
//
// Conductor stores last_user_message_at as an ISO-8601 string. We compare
// as text via SQLite's lexical ordering, which is correct for the
// canonical "YYYY-MM-DDTHH:MM:SS[.fff]Z" form Conductor writes.
func querySessions(ctx context.Context, db *sql.DB, after time.Time, opts QueryOptions) ([]ConductorSessionMeta, error) {
	// Build column list. Some fields are optional joins; when off, we
	// scan into a constant zero so the row-decode stays uniform.
	cols := []string{
		"s.id",                // 0
		"s.claude_session_id", // 1
		// Note: in the live Conductor DB, sessions.agent_type is declared
		// without an explicit SQLite type (just `agent_type,` in the DDL).
		// The driver still scans it into sql.NullString correctly because
		// SQLite uses dynamic typing — the column ends up with BLOB
		// affinity but stores TEXT values, and modernc.org/sqlite handles
		// the conversion transparently.
		"s.agent_type",          // 2
		"s.model",               // 3
		"s.permission_mode",     // 4
		"s.claude_effort_level", // 5
		"s.fast_mode",           // 6
		"s.title",               // 7
		"s.status",              // 8
		"s.context_used_percent",
		"s.last_user_message_at", // 10
		"w.id",                   // 11
		"w.workspace_name",
		"w.directory_name",
		"w.workspace_path",
		"w.branch", // 15
		"w.state",
		"w.manual_status",
		"w.derived_status",
		"w.notes",
		"w.pr_title", // 20
		"w.pr_description",
		"w.intended_target_branch",
		"w.linked_workspace_ids",
		"w.archive_commit",
		"w.sandbox_provider", // 25
		"w.creator_user_id",
		"r.name",
		"r.remote_url",
		"r.root_path",
		"r.default_branch", // 30
	}

	q := strings.Builder{}
	q.WriteString("SELECT ")
	q.WriteString(strings.Join(cols, ", "))
	if opts.IncludeAttachmentCount {
		// attachments has its own session_id FK, so count directly
		// instead of round-tripping through session_messages (188k rows
		// on a typical Neura developer's laptop).
		q.WriteString(", (SELECT COUNT(1) FROM attachments a WHERE a.session_id = s.id)")
	} else {
		q.WriteString(", 0")
	}
	if opts.IncludeDiffCommentCount {
		// diff_comments has no session_id column in the live Conductor
		// schema; the only FK is workspace_id. The resulting count is
		// shared across every session in the same workspace — which is
		// why the wire field is named WorkspaceDiffCommentCount.
		q.WriteString(", (SELECT COUNT(1) FROM diff_comments dc WHERE dc.workspace_id = s.workspace_id)")
	} else {
		q.WriteString(", 0")
	}
	q.WriteString(`
		FROM sessions s
		LEFT JOIN workspaces w ON s.workspace_id = w.id
		LEFT JOIN repos r ON w.repository_id = r.id
		WHERE s.last_user_message_at IS NOT NULL
		  AND s.last_user_message_at <> ''
		  AND s.last_user_message_at > ?
		ORDER BY s.last_user_message_at ASC`)

	// SQLite's text-ordering works on the canonical RFC3339-ish form
	// Conductor stores. The zero-time sentinel ("" in text-space) sorts
	// before any real timestamp, so an empty `after` returns everything.
	afterText := ""
	if !after.IsZero() {
		afterText = after.UTC().Format(time.RFC3339Nano)
	}

	rows, err := db.QueryContext(ctx, q.String(), afterText)
	if err != nil {
		return nil, fmt.Errorf("conductor: query sessions: %w", err)
	}
	defer rows.Close()

	var out []ConductorSessionMeta
	for rows.Next() {
		var (
			sID, claudeID, agentType                                    sql.NullString
			model, permMode, effort, title, status                      sql.NullString
			ctxUsed                                                     sql.NullFloat64
			fastMode                                                    sql.NullBool
			lastUserMsg                                                 sql.NullString
			wID, wName, wDir, wPath, wBranch, wState                    sql.NullString
			wManual, wDerived, wNotes, wPRTitle, wPRDesc                sql.NullString
			wIntendedTarget, wLinked, wArchiveCommit, wSandbox, wCreate sql.NullString
			rName, rRemote, rRoot, rDefaultBranch                       sql.NullString
			attachCount, diffCount                                      sql.NullInt64
		)
		if err := rows.Scan(
			&sID, &claudeID, &agentType, &model, &permMode, &effort, &fastMode, &title, &status, &ctxUsed,
			&lastUserMsg,
			&wID, &wName, &wDir, &wPath, &wBranch, &wState, &wManual, &wDerived, &wNotes, &wPRTitle,
			&wPRDesc, &wIntendedTarget, &wLinked, &wArchiveCommit, &wSandbox, &wCreate,
			&rName, &rRemote, &rRoot, &rDefaultBranch,
			&attachCount, &diffCount,
		); err != nil {
			return nil, fmt.Errorf("conductor: scan session row: %w", err)
		}

		meta := ConductorSessionMeta{
			ClaudeSessionID:   claudeID.String,
			SessionDBID:       sID.String,
			AgentType:         agentType.String,
			Model:             model.String,
			PermissionMode:    permMode.String,
			EffortLevel:       effort.String,
			FastMode:          fastMode.Bool,
			Title:             truncate(title.String, maxStringField),
			SessionStatus:     status.String,
			ContextUsedPct:    ctxUsed.Float64,
			LastUserMessageAt: parseTimeTolerant(lastUserMsg.String),
			Workspace: WorkspaceMeta{
				ID:                   wID.String,
				Name:                 wName.String,
				DirectoryName:        wDir.String,
				Path:                 wPath.String,
				Branch:               wBranch.String,
				State:                wState.String,
				ManualStatus:         wManual.String,
				DerivedStatus:        wDerived.String,
				Notes:                truncate(wNotes.String, maxStringField),
				PRTitle:              truncate(wPRTitle.String, maxStringField),
				PRDescription:        truncate(wPRDesc.String, maxStringField),
				IntendedTargetBranch: wIntendedTarget.String,
				LinkedWorkspaceIDs:   splitLinkedIDs(wLinked.String),
				ArchiveCommit:        wArchiveCommit.String,
				SandboxProvider:      wSandbox.String,
				CreatorUserID:        wCreate.String,
			},
			Repo: RepoMeta{
				Name:          rName.String,
				RemoteURL:     rRemote.String,
				RootPath:      rRoot.String,
				DefaultBranch: rDefaultBranch.String,
			},
			AttachmentCount:           int(attachCount.Int64),
			WorkspaceDiffCommentCount: int(diffCount.Int64),
			ReaderVersion:             ReaderVersion,
		}
		out = append(out, meta)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("conductor: iterate sessions: %w", err)
	}
	return out, nil
}

// countRecentCodexSessions returns the number of sessions where
// agent_type='codex' and last_user_message_at > since. Used by the
// codex-coverage diagnostic to compare DB-known codex sessions against
// the count of recent ~/.codex/sessions/*.jsonl files on disk.
func countRecentCodexSessions(ctx context.Context, db *sql.DB, since time.Time) (int, error) {
	q := `SELECT COUNT(1) FROM sessions
	      WHERE agent_type = 'codex'
	        AND last_user_message_at IS NOT NULL
	        AND last_user_message_at <> ''
	        AND last_user_message_at > ?`
	row := db.QueryRowContext(ctx, q, since.UTC().Format(time.RFC3339Nano))
	var n int
	if err := row.Scan(&n); err != nil {
		return 0, err
	}
	return n, nil
}

// truncate caps s at limit runes. Returns s unchanged if shorter.
//
// We walk the string with utf8.DecodeRuneInString rather than converting
// to []rune so we avoid allocating a rune slice on every call (these
// fields can be hundreds of KB of CJK / emoji-heavy chat metadata). The
// byte length is a cheap upper bound for the rune count, so we can early
// out when s is obviously short. Otherwise we accumulate byte offsets
// until we have consumed `limit` runes and slice there — this guarantees
// the result is always valid UTF-8 and never splits a multi-byte
// codepoint.
func truncate(s string, limit int) string {
	// Fast path: byte length is a strict upper bound on rune count, so
	// if it already fits we can skip the walk entirely.
	if len(s) <= limit {
		return s
	}
	offset := 0
	for i := 0; i < limit; i++ {
		if offset >= len(s) {
			break
		}
		_, size := utf8.DecodeRuneInString(s[offset:])
		offset += size
	}
	return s[:offset]
}

// splitLinkedIDs parses Conductor's `linked_workspace_ids` column. The
// canonical form Conductor writes today is a JSON array (e.g.
// `["w2","w3"]`), so we try `encoding/json` first — that handles quoted
// commas, embedded whitespace, and any future escaping rules correctly.
// If JSON parsing fails (truncated value, unexpected variant), we fall
// back to a tolerant comma-split that strips brackets/quotes/spaces.
// Empty input → nil so the JSON field is omitted entirely.
func splitLinkedIDs(s string) []string {
	s = strings.TrimSpace(s)
	if s == "" || s == "[]" || s == "null" {
		return nil
	}
	// Try the canonical JSON-array form first.
	if strings.HasPrefix(s, "[") {
		var arr []string
		if err := json.Unmarshal([]byte(s), &arr); err == nil {
			out := make([]string, 0, len(arr))
			for _, v := range arr {
				v = strings.TrimSpace(v)
				if v != "" {
					out = append(out, v)
				}
			}
			if len(out) == 0 {
				return nil
			}
			return out
		}
	}
	// Defensive fallback: comma-split for unknown / malformed variants.
	// Strip a leading '[' and trailing ']' if present, plus internal
	// quotes / spaces.
	s = strings.TrimPrefix(s, "[")
	s = strings.TrimSuffix(s, "]")
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		p = strings.Trim(p, `"`)
		if p != "" {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// parseTimeTolerant accepts RFC3339, RFC3339Nano, and the bare
// "2006-01-02 15:04:05" form SQLite sometimes uses for CURRENT_TIMESTAMP
// columns. Returns the zero time on any parse failure so the caller can
// treat the field as "unknown" rather than crashing on bad data.
func parseTimeTolerant(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	layouts := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
	}
	for _, layout := range layouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC()
		}
	}
	return time.Time{}
}
