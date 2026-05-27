// Package sqltailer ships rows from an append-only SQLite table as JSONL
// chunks via the same endpoint as transcript files. Each batch reports a
// (prev_max_id, max_id] range via the upload's OffsetStart/OffsetEnd
// headers, where prev_max_id is the persisted high-watermark before the
// batch ran and max_id is the largest id observed in the batch. Re-sending
// a batch lands on the same S3 key and is naturally idempotent.
package sqltailer

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"

	"github.com/abhirupghosh/code-telemetry/internal/state"
	"github.com/abhirupghosh/code-telemetry/internal/uploader"
)

// Config describes one (DB, table) pair to tail.
type Config struct {
	Source    string // e.g. "codex-sqlite"
	DBPath    string
	Table     string
	IDColumn  string
	BatchSize int
}

type Tailer struct {
	cfg Config
	db  *sql.DB
	log *slog.Logger
}

func Open(cfg Config, log *slog.Logger) (*Tailer, error) {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 10000
	}
	// mode=ro + immutable=0: see WAL commits from the live writer.
	// _txlock=deferred avoids holding a write lock at any point.
	dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(5000)", cfg.DBPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}
	return &Tailer{cfg: cfg, db: db, log: log}, nil
}

func (t *Tailer) Close() error { return t.db.Close() }

// stateKey is the path component we put in state.Store for this tailer's
// progress. Pairs DB path + table so multiple tables in the same DB don't
// collide, and so the daemon can route fsnotify-style.
func (t *Tailer) stateKey() string {
	return filepath.Clean(t.cfg.DBPath) + "::" + t.cfg.Table
}

// Sync ships every row with id > last_synced_id, in BatchSize-sized chunks.
// Returns the number of rows shipped in this call.
func (t *Tailer) Sync(ctx context.Context, store *state.Store, up *uploader.Client) (int, error) {
	prev, _ := store.Get(t.cfg.Source, t.stateKey())
	lastID := prev.SyncedOffset
	totalShipped := 0

	for {
		rows, lastSeen, err := t.readBatch(ctx, lastID)
		if err != nil {
			return totalShipped, err
		}
		if len(rows) == 0 {
			return totalShipped, nil
		}

		body, err := encodeJSONL(rows)
		if err != nil {
			return totalShipped, err
		}

		err = up.Upload(ctx, uploader.Chunk{
			Source:      t.cfg.Source,
			SessionID:   t.cfg.Table,
			Path:        t.cfg.DBPath,
			OffsetStart: lastID,
			OffsetEnd:   lastSeen,
			Data:        body,
		})
		if err != nil {
			return totalShipped, err
		}

		totalShipped += len(rows)
		lastID = lastSeen
		store.Put(state.FileState{
			Source:       t.cfg.Source,
			Path:         t.stateKey(),
			SyncedOffset: lastID,
			Size:         lastID,
			LastSyncedAt: time.Now().UTC(),
		})

		if len(rows) < t.cfg.BatchSize {
			return totalShipped, nil
		}
	}
}

func (t *Tailer) readBatch(ctx context.Context, afterID int64) (rows []map[string]any, lastSeen int64, err error) {
	q := fmt.Sprintf(
		`SELECT * FROM %q WHERE %q > ? ORDER BY %q ASC LIMIT ?`,
		t.cfg.Table, t.cfg.IDColumn, t.cfg.IDColumn,
	)
	r, err := t.db.QueryContext(ctx, q, afterID, t.cfg.BatchSize)
	if err != nil {
		return nil, afterID, err
	}
	defer r.Close()

	cols, err := r.Columns()
	if err != nil {
		return nil, afterID, err
	}
	idIdx := -1
	for i, c := range cols {
		if c == t.cfg.IDColumn {
			idIdx = i
			break
		}
	}
	if idIdx < 0 {
		return nil, afterID, fmt.Errorf("id column %q not found in result set", t.cfg.IDColumn)
	}

	lastSeen = afterID
	for r.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := r.Scan(ptrs...); err != nil {
			return nil, lastSeen, err
		}
		row := make(map[string]any, len(cols))
		for i, c := range cols {
			row[c] = normalize(vals[i])
		}
		switch v := vals[idIdx].(type) {
		case int64:
			if v > lastSeen {
				lastSeen = v
			}
		case int:
			if int64(v) > lastSeen {
				lastSeen = int64(v)
			}
		}
		rows = append(rows, row)
	}
	return rows, lastSeen, r.Err()
}

// normalize converts driver values into types that json.Marshal handles
// natively (BLOBs become base64-able by tagging them; here we hex-encode
// the rare case to keep JSON readable). For Codex's `logs` table all
// columns are INTEGER/TEXT so this is mostly a passthrough.
func normalize(v any) any {
	switch x := v.(type) {
	case []byte:
		return fmt.Sprintf("0x%x", x)
	default:
		return x
	}
}

func encodeJSONL(rows []map[string]any) ([]byte, error) {
	var buf []byte
	for _, r := range rows {
		b, err := json.Marshal(r)
		if err != nil {
			return nil, err
		}
		buf = append(buf, b...)
		buf = append(buf, '\n')
	}
	return buf, nil
}
