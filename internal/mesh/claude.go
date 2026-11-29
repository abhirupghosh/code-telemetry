package mesh

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
)

type claudeSessionFile struct {
	PID       int             `json:"pid"`
	SessionID string          `json:"sessionId"`
	Cwd       string          `json:"cwd"`
	Kind      string          `json:"kind"`
	Status    string          `json:"status"`
	Name      string          `json:"name"`
	StartedAt json.RawMessage `json:"startedAt"`
	ProcStart json.RawMessage `json:"procStart"`
	UpdatedAt json.RawMessage `json:"updatedAt"`
}

// collectClaudeSessions reads live Claude Code session files from dir
// (~/.claude/sessions/<pid>.json). Symlinks, unparseable files, and dead PIDs
// are skipped.
func collectClaudeSessions(dir string, alive func(int) bool) ([]Session, error) {
	if dir == "" {
		return nil, nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	out := make([]Session, 0, len(entries))
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		p := filepath.Join(dir, entry.Name())
		data, ok := readRegularFileNoSymlink(p, maxSessionFileBytes)
		if !ok {
			continue
		}
		var rec claudeSessionFile
		if err := json.Unmarshal(data, &rec); err != nil {
			continue
		}
		if rec.SessionID == "" || !alive(rec.PID) {
			continue
		}
		surface := "terminal"
		if rec.Kind == "background" {
			surface = "background"
		}
		state := "unknown"
		switch rec.Status {
		case "busy", "idle", "waiting":
			state = rec.Status
		}
		startedAt := parseFlexTime(rec.StartedAt)
		if startedAt == nil {
			startedAt = parseFlexTime(rec.ProcStart)
		}
		out = append(out, Session{
			Tool:              "claude",
			ExternalSessionID: rec.SessionID,
			Surface:           surface,
			State:             state,
			Name:              rec.Name,
			StartedAt:         startedAt,
			LastActivityAt:    parseFlexTime(rec.UpdatedAt),
			cwd:               rec.Cwd,
			pid:               rec.PID,
		})
	}
	return out, nil
}

// readRegularFileNoSymlink reads a regular file up to maxBytes without
// following symlinks.
func readRegularFileNoSymlink(path string, maxBytes int64) ([]byte, bool) {
	info, err := os.Lstat(path)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, false
	}
	if info.Size() > maxBytes {
		return nil, false
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() || !os.SameFile(info, fi) {
		return nil, false
	}
	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil || int64(len(data)) > maxBytes {
		return nil, false
	}
	return data, true
}
