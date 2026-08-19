package sources

import (
	"path/filepath"
	"strings"
)

// MemorySessionID is the synthetic external_session_id for generated
// memory-store files. They are cross-session (one tree per tool), so
// they must not steal a chat UUID from a neighboring JSONL.
const MemorySessionID = "memory"

// IsMemoryRelPath is the watcher-side heuristic: markdown under a
// memory/ or memories/ directory. Provider ExtraRoots must use those
// names so this stays a path check, not a watcher hardcoded list.
func IsMemoryRelPath(path string) bool {
	if !isMemoryMarkdown(path) {
		return false
	}
	slash := filepath.ToSlash(path)
	return strings.Contains(slash, "/memory/") ||
		strings.Contains(slash, "/memories/") ||
		strings.HasSuffix(slash, "/memory") ||
		strings.HasSuffix(slash, "/memories")
}

func isMemoryMarkdown(path string) bool {
	base := filepath.Base(path)
	if strings.HasPrefix(base, ".") {
		return false
	}
	if _, skip := skipFileNames[base]; skip {
		return false
	}
	ext := strings.ToLower(filepath.Ext(base))
	return ext == ".md"
}

func isOpaqueStoreName(base string) bool {
	lower := strings.ToLower(base)
	if strings.HasSuffix(lower, "-wal") || strings.HasSuffix(lower, "-shm") {
		return true
	}
	if strings.HasSuffix(lower, ".lock") {
		return true
	}
	return strings.HasSuffix(lower, ".sqlite") || strings.HasSuffix(lower, ".db")
}

// IsMemoryStore reports whether path is an opaque local store we only
// stat (never open). WAL/SHM next to it are ignored.
func (s Source) IsMemoryStore(path string) bool {
	for _, p := range s.MemoryStores {
		if p == path {
			return true
		}
	}
	return false
}

// IsMemoryPath is the per-harness gate for generated memory files.
func (s Source) IsMemoryPath(path string) bool {
	if s.IsMemoryStore(path) {
		return true
	}
	if !isMemoryMarkdown(path) {
		return false
	}
	return s.inMemoryTree(path)
}

func (s Source) inMemoryTree(path string) bool {
	sep := string(filepath.Separator)
	for _, r := range s.ExtraRoots {
		if r != "" && (path == r || strings.HasPrefix(path, r+sep)) {
			return true
		}
	}
	slash := filepath.ToSlash(path)
	for _, dir := range s.MemoryDirNames {
		if dir == "" {
			continue
		}
		needle := "/" + dir + "/"
		if strings.Contains(slash, needle) {
			return true
		}
	}
	return false
}

// MemoryRel is the stable locator inside the memory tree.
func (s Source) MemoryRel(path string) string {
	sep := string(filepath.Separator)
	for _, r := range s.ExtraRoots {
		if r != "" && (path == r || strings.HasPrefix(path, r+sep)) {
			rel, err := filepath.Rel(r, path)
			if err == nil {
				return filepath.ToSlash(rel)
			}
		}
	}
	slash := filepath.ToSlash(path)
	for _, dir := range s.MemoryDirNames {
		needle := "/" + dir + "/"
		if i := strings.LastIndex(slash, needle); i >= 0 {
			return slash[i+len(needle):]
		}
	}
	return filepath.Base(path)
}

// MemoryScope classifies a memory file for analytics.
//
//	store     — sqlite (Codex memories_1.sqlite)
//	session   — per-session logs under .../sessions/
//	project   — Claude ~/.claude/projects/<proj>/memory/
//	global    — ~/.grok/memory/MEMORY.md, ~/.codex/memories/MEMORY.md
//	workspace — ~/.grok/memory/<slug-hash>/MEMORY.md
func (s Source) MemoryScope(path string) string {
	if s.IsMemoryStore(path) {
		return "store"
	}
	slash := filepath.ToSlash(path)
	if strings.Contains(slash, "/sessions/") {
		return "session"
	}
	rel := s.MemoryRel(path)
	if strings.Contains(rel, "/") {
		return "workspace"
	}
	slashRoot := filepath.ToSlash(s.Root)
	if strings.Contains(slashRoot, "/projects") && strings.Contains(slash, "/memory/") {
		return "project"
	}
	return "global"
}

// SiblingHomePath joins name next to a session root
// (~/.codex/sessions → ~/.codex/memories). Empty sessionRoot yields "".
func SiblingHomePath(sessionRoot, name string) string {
	if sessionRoot == "" || name == "" {
		return ""
	}
	parent := filepath.Dir(sessionRoot)
	if parent == "" || parent == "." || parent == string(filepath.Separator) {
		return ""
	}
	return filepath.Join(parent, name)
}
