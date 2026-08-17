package sources

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

type Source struct {
	Name string
	// Root is walked recursively for .jsonl files. Empty means file-list only.
	Root string
	// Files is an explicit list of paths to tail. Useful for top-level files
	// like ~/.claude/history.jsonl that don't live under Root.
	Files []string
}

// SessionID derives a stable session identifier from a transcript file path.
// For Claude: ~/.claude/projects/<project>/<uuid>.jsonl  → <uuid>
// For Codex:  ~/.codex/sessions/YYYY/MM/DD/rollout-<ts>-<uuid>.jsonl → <uuid>
func (s Source) SessionID(path string) string {
	base := filepath.Base(path)
	stem := strings.TrimSuffix(base, filepath.Ext(base))
	switch s.Name {
	case "codex":
		// rollout-2026-05-24T13-01-57-019e5a13-f513-7b93-a59c-8b45ddc74087
		parts := strings.Split(stem, "-")
		if len(parts) >= 5 {
			return strings.Join(parts[len(parts)-5:], "-")
		}
		return stem
	case "grok":
		// ~/.grok/sessions/<cwd-enc>/<session-id>/chat_history.jsonl
		dir := filepath.Base(filepath.Dir(path))
		if dir != "" && dir != "." {
			return dir
		}
		return stem
	case "claude":
		// Sidechain files are agent-*.jsonl under {session}/subagents/.
		// Use the file stem (agent id), not the parent sessionId.
		if strings.HasPrefix(stem, "agent-") {
			return strings.TrimPrefix(stem, "agent-")
		}
		return stem
	default:
		return stem
	}
}

// Walk returns every transcript path for this source: the explicit Files
// list plus every .jsonl under Root (if set).
func (s Source) Walk() ([]string, error) {
	var out []string
	for _, p := range s.Files {
		if _, err := os.Stat(p); err == nil {
			out = append(out, p)
		}
	}
	if s.Root == "" {
		return out, nil
	}
	err := filepath.WalkDir(s.Root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if path == s.Root {
				return err
			}
			return nil
		}
		if d.IsDir() {
			return nil
		}
		if strings.HasSuffix(path, ".jsonl") {
			out = append(out, path)
		}
		return nil
	})
	return out, err
}

// Owns reports whether a path belongs to this source (used to route fsnotify
// events). A path matches if it equals one of Files or sits under Root.
func (s Source) Owns(path string) bool {
	for _, p := range s.Files {
		if p == path {
			return true
		}
	}
	if s.Root != "" && strings.HasPrefix(path, s.Root+string(os.PathSeparator)) {
		return true
	}
	return false
}
