// Package spawnedges reads Codex Desktop parent links from state_5.sqlite
// (thread_spawn_edges) and emits synthetic subagent_spawn events so Neura
// can attach children that omit parent_thread_id in JSONL.
package spawnedges

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"time"

	_ "modernc.org/sqlite"

	"github.com/abhirupghosh/code-telemetry/internal/parser"
)

type Edge struct {
	Parent string
	Child  string
	Status string
}

func Load(ctx context.Context, dbPath string) ([]Edge, error) {
	if dbPath == "" {
		return nil, nil
	}
	if _, err := os.Stat(dbPath); err != nil {
		return nil, nil
	}
	dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(5000)", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, `SELECT parent_thread_id, child_thread_id, COALESCE(status, '') FROM thread_spawn_edges`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Edge
	for rows.Next() {
		var e Edge
		if err := rows.Scan(&e.Parent, &e.Child, &e.Status); err != nil {
			return nil, err
		}
		if e.Parent == "" || e.Child == "" {
			continue
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func Events(edges []Edge) []parser.Event {
	ts := time.Unix(0, 0).UTC()
	out := make([]parser.Event, 0, len(edges))
	for _, e := range edges {
		payload, _ := json.Marshal(map[string]any{
			"type": "thread_spawn_edge",
			"payload": map[string]any{
				"id":               e.Child,
				"parent_thread_id": e.Parent,
				"thread_source":    "subagent",
				"status":           e.Status,
			},
		})
		intrinsic := e.Parent + ":" + e.Child
		out = append(out, parser.Event{
			ExternalSessionID: e.Child,
			Tool:              parser.ToolCodex,
			Type:              parser.EventSubagentSpawn,
			OccurredAt:        ts,
			IdempotencyKey:    parser.MakeIdempotencyKey(e.Child, parser.EventSubagentSpawn, ts, intrinsic),
			Payload:           payload,
		})
	}
	return out
}
