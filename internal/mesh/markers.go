package mesh

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
)

type markerFile struct {
	Tool              string          `json:"tool"`
	ExternalSessionID string          `json:"external_session_id"`
	PID               int             `json:"pid"`
	Cwd               string          `json:"cwd"`
	TmuxPane          string          `json:"tmux_pane"`
	StartedAt         json.RawMessage `json:"started_at"`
	LastEvent         string          `json:"last_event"`
	LastEventAt       json.RawMessage `json:"last_event_at"`
}

// collectMarkerSessions reads hook session markers from
// <stateDir>/sessions/<tool>/<sid>.json. Symlinks are never followed, and
// markers whose PID is dead (pid > 0 && !alive(pid)) are removed.
func collectMarkerSessions(stateDir string, alive func(int) bool) ([]Session, error) {
	if stateDir == "" {
		return nil, nil
	}
	sessionsDir := filepath.Join(stateDir, "sessions")
	info, err := os.Lstat(sessionsDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return nil, nil
	}

	toolEntries, err := os.ReadDir(sessionsDir)
	if err != nil {
		return nil, err
	}
	var out []Session
	for _, te := range toolEntries {
		toolDir := filepath.Join(sessionsDir, te.Name())
		tinfo, err := os.Lstat(toolDir)
		if err != nil || tinfo.Mode()&os.ModeSymlink != 0 || !tinfo.IsDir() {
			continue
		}
		files, err := os.ReadDir(toolDir)
		if err != nil {
			continue
		}
		for _, fe := range files {
			if !strings.HasSuffix(fe.Name(), ".json") {
				continue
			}
			p := filepath.Join(toolDir, fe.Name())
			data, ok := readRegularFileNoSymlink(p, maxSessionFileBytes)
			if !ok {
				continue
			}
			var m markerFile
			if err := json.Unmarshal(data, &m); err != nil {
				continue
			}
			if m.PID > 0 && !alive(m.PID) {
				_ = os.Remove(p)
				continue
			}
			if !alive(m.PID) || m.ExternalSessionID == "" {
				continue
			}
			tool := m.Tool
			if tool == "" {
				tool = te.Name()
			}
			state := "unknown"
			switch m.LastEvent {
			case "Stop", "SessionStart":
				state = "idle"
			case "UserPromptSubmit":
				state = "busy"
			}
			out = append(out, Session{
				Tool:              tool,
				ExternalSessionID: m.ExternalSessionID,
				Surface:           "terminal",
				State:             state,
				StartedAt:         parseFlexTime(m.StartedAt),
				LastActivityAt:    parseFlexTime(m.LastEventAt),
				cwd:               m.Cwd,
				pid:               m.PID,
				tmuxPane:          m.TmuxPane,
			})
		}
	}
	return out, nil
}
