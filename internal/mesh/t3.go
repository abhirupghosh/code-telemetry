package mesh

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

const (
	t3RecentThreadWindow = 48 * time.Hour
	t3QueryTimeout       = 5 * time.Second
)

type t3ServerRuntime struct {
	PID int `json:"pid"`
}

type t3ThreadPayload struct {
	WorktreePath    string `json:"worktreePath"`
	Branch          string `json:"branch"`
	SettledAt       any    `json:"settledAt"`
	SettledOverride string `json:"settledOverride"`
	ParentThreadID  string `json:"parentThreadId"`
	Lineage         *struct {
		ParentThreadID string `json:"parentThreadId"`
	} `json:"lineage"`
}

// isT3ServerAlive checks <userdataDir>/server-runtime.json without following
// symlinks and returns true only if the recorded PID is live.
func isT3ServerAlive(userdataDir string, alive func(int) bool) bool {
	if userdataDir == "" || alive == nil {
		return false
	}
	if !isDirNoSymlink(userdataDir) {
		return false
	}
	data, ok := readRegularFileNoSymlink(filepath.Join(userdataDir, "server-runtime.json"), maxSessionFileBytes)
	if !ok {
		return false
	}
	var rt t3ServerRuntime
	if err := json.Unmarshal(data, &rt); err != nil {
		return false
	}
	return rt.PID > 0 && alive(rt.PID)
}

// collectT3Sessions reads live T3 Code threads from <userdataDir>/statev2.sqlite
// when T3 Code's server process (server-runtime.json) is alive. It also returns
// the set of underlying native provider session IDs claimed by those threads so
// the reporter can deduplicate standalone Claude/Codex rows.
func collectT3Sessions(ctx context.Context, userdataDir string, alive func(int) bool, now time.Time) ([]Session, map[string]bool, error) {
	if !isT3ServerAlive(userdataDir, alive) {
		return nil, nil, nil
	}

	dbPath := filepath.Join(userdataDir, "statev2.sqlite")
	info, err := os.Lstat(dbPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, nil, nil
	}

	dsn := sqliteReadOnlyDSN(dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, nil, fmt.Errorf("mesh: open t3 sqlite: %w", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	qctx, cancel := context.WithTimeout(ctx, t3QueryTimeout)
	defer cancel()

	cutoff := now.UTC().Add(-t3RecentThreadWindow).Format("2006-01-02T15:04:05.000Z")

	const threadsQuery = `
WITH active_threads AS (
	SELECT thread_id
	FROM orchestration_v2_projection_threads
	WHERE deleted_at IS NULL
	  AND archived_at IS NULL
	  AND updated_at >= ?
	UNION
	SELECT thread_id
	FROM orchestration_v2_projection_runs
	WHERE completed_at IS NULL
	  AND status IN ('queued', 'preparing', 'starting', 'running', 'waiting')
)
SELECT
	t.thread_id,
	COALESCE(t.title, ''),
	COALESCE(t.default_provider, ''),
	COALESCE(t.provider_instance_id, ''),
	COALESCE(t.created_at, ''),
	COALESCE(t.updated_at, ''),
	COALESCE(t.payload_json, ''),
	COALESCE(p.workspace_root, ''),
	EXISTS (
		SELECT 1 FROM orchestration_v2_projection_runs r
		WHERE r.thread_id = t.thread_id AND r.completed_at IS NULL
	) AS has_active_run,
	EXISTS (
		SELECT 1 FROM orchestration_v2_projection_runtime_requests rr
		WHERE rr.thread_id = t.thread_id
		  AND (rr.status = 'pending' OR rr.resolved_at IS NULL)
	) AS has_pending_req
FROM active_threads at
JOIN orchestration_v2_projection_threads t ON t.thread_id = at.thread_id
LEFT JOIN projection_projects p ON p.project_id = t.project_id
WHERE t.deleted_at IS NULL
  AND t.archived_at IS NULL
  AND t.thread_id NOT LIKE 'import:%'
  AND t.thread_id NOT LIKE 'thread:delegated-task:%'
  AND (
	NOT json_valid(t.payload_json)
	OR (
		json_extract(t.payload_json, '$.settledAt') IS NULL
		AND json_extract(t.payload_json, '$.lineage.parentThreadId') IS NULL
		AND json_extract(t.payload_json, '$.parentThreadId') IS NULL
	)
  )
ORDER BY t.updated_at DESC
LIMIT 200`

	rows, err := db.QueryContext(qctx, threadsQuery, cutoff)
	if err != nil {
		return nil, nil, fmt.Errorf("mesh: query t3 threads: %w", err)
	}
	defer rows.Close()

	var sessions []Session
	var threadIDs []string
	for rows.Next() {
		var (
			threadID           string
			title              string
			defaultProvider    string
			providerInstanceID string
			createdAt          string
			updatedAt          string
			payloadJSON        string
			workspaceRoot      string
			hasActiveRun       bool
			hasPendingReq      bool
		)
		if err := rows.Scan(
			&threadID,
			&title,
			&defaultProvider,
			&providerInstanceID,
			&createdAt,
			&updatedAt,
			&payloadJSON,
			&workspaceRoot,
			&hasActiveRun,
			&hasPendingReq,
		); err != nil {
			return nil, nil, fmt.Errorf("mesh: scan t3 thread: %w", err)
		}

		var payload t3ThreadPayload
		if payloadJSON != "" {
			if err := json.Unmarshal([]byte(payloadJSON), &payload); err == nil {
				if payload.SettledAt != nil {
					continue
				}
				if strings.TrimSpace(payload.ParentThreadID) != "" {
					continue
				}
				if payload.Lineage != nil && strings.TrimSpace(payload.Lineage.ParentThreadID) != "" {
					continue
				}
			}
		}

		state := "idle"
		if hasActiveRun {
			if hasPendingReq {
				state = "waiting"
			} else {
				state = "busy"
			}
		}

		cwd := strings.TrimSpace(payload.WorktreePath)
		if cwd == "" {
			cwd = strings.TrimSpace(workspaceRoot)
		}

		sessions = append(sessions, Session{
			Tool:              mapT3Provider(providerInstanceID, defaultProvider),
			ExternalSessionID: threadID,
			Surface:           "t3",
			State:             state,
			Name:              title,
			Branch:            strings.TrimSpace(payload.Branch),
			StartedAt:         parseTimeString(createdAt),
			LastActivityAt:    parseTimeString(updatedAt),
			cwd:               cwd,
		})
		threadIDs = append(threadIDs, threadID)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("mesh: iterate t3 threads: %w", err)
	}

	claimed, err := queryT3ClaimedNativeIDs(qctx, db, threadIDs)
	if err != nil {
		return sessions, nil, err
	}
	return sessions, claimed, nil
}

func queryT3ClaimedNativeIDs(ctx context.Context, db *sql.DB, threadIDs []string) (map[string]bool, error) {
	if len(threadIDs) == 0 {
		return nil, nil
	}
	placeholders := make([]string, len(threadIDs))
	args := make([]any, len(threadIDs))
	for i, tid := range threadIDs {
		placeholders[i] = "?"
		args[i] = tid
	}
	query := fmt.Sprintf(`
SELECT json_extract(payload_json, '$.nativeThreadRef.nativeId')
FROM orchestration_v2_projection_provider_threads
WHERE thread_id IN (%s)
  AND json_valid(payload_json)
  AND json_extract(payload_json, '$.nativeThreadRef.nativeId') IS NOT NULL`,
		strings.Join(placeholders, ","))

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("mesh: query t3 provider threads: %w", err)
	}
	defer rows.Close()

	claimed := make(map[string]bool)
	for rows.Next() {
		var nativeID sql.NullString
		if err := rows.Scan(&nativeID); err != nil {
			return nil, fmt.Errorf("mesh: scan t3 provider thread: %w", err)
		}
		if id := strings.TrimSpace(nativeID.String); id != "" {
			claimed[id] = true
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("mesh: iterate t3 provider threads: %w", err)
	}
	return claimed, nil
}

func mapT3Provider(providerInstanceID, defaultProvider string) string {
	p := strings.TrimSpace(providerInstanceID)
	if p == "" {
		p = strings.TrimSpace(defaultProvider)
	}
	switch strings.ToLower(p) {
	case "claudeagent", "claude":
		return "claude"
	case "codex":
		return "codex"
	case "grok":
		return "grok"
	case "antigravity":
		return "antigravity"
	case "gemini":
		return "gemini"
	default:
		return "t3"
	}
}

func sqliteReadOnlyDSN(dbPath string) string {
	escaped := strings.NewReplacer("%", "%25", "?", "%3F", "#", "%23").Replace(filepath.ToSlash(dbPath))
	return fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(1000)&_pragma=query_only(ON)", escaped)
}

func parseTimeString(s string) *time.Time {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
	} {
		if t, err := time.Parse(layout, s); err == nil {
			u := t.UTC()
			return &u
		}
	}
	return nil
}
