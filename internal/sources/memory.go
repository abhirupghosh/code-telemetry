package sources

import (
	"path/filepath"
	"strings"
)

// MemorySessionPrefix namespaces generated-memory events so they
// never collide with a chat UUID and can be filtered out of the
// transcript session list.
const MemorySessionPrefix = "memory:"

// MemorySessionID is the fallback synthetic id (global / unknown).
const MemorySessionID = MemorySessionPrefix + "global"

// MemoryIdentity is the join key between a memory file and the chat
// sessions that loaded it. Claude project memory lives next to the
// JSONL tree: ~/.claude/projects/<project_key>/memory/*.md — chat
// sessions in that folder share project_key.
type MemoryIdentity struct {
	SessionID  string
	ProjectKey string
	Rel        string
	Scope      string
	Role       string // index | topic | log | store
}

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

// MemoryRel is the stable locator inside the memory tree. Claude
// project files include the project key so two MEMORY.md files in
// different repos do not collapse.
func (s Source) MemoryRel(path string) string {
	return s.memoryRelRaw(path)
}

// MemoryIdentity derives the per-file join key + synthetic session id.
func (s Source) MemoryIdentity(path string) MemoryIdentity {
	scope := s.MemoryScope(path)
	rel := s.memoryRelRaw(path)
	role := memoryRole(path, rel, scope)
	key := memoryProjectKey(path, rel, scope)
	sessionID := MemorySessionID
	if key != "" && key != "global" {
		sessionID = MemorySessionPrefix + key
	} else if scope == "store" {
		sessionID = MemorySessionPrefix + "store"
	}
	return MemoryIdentity{
		SessionID:  sessionID,
		ProjectKey: key,
		Rel:        rel,
		Scope:      scope,
		Role:       role,
	}
}

func (s Source) memoryRelRaw(path string) string {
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
			parent := slash[:i]
			proj := parent
			if j := strings.LastIndex(parent, "/"); j >= 0 {
				proj = parent[j+1:]
			}
			rest := slash[i+len(needle):]
			if proj != "" && proj != "." {
				return proj + "/" + rest
			}
			return rest
		}
	}
	return filepath.Base(path)
}

func memoryRole(path, rel, scope string) string {
	if scope == "store" {
		return "store"
	}
	if scope == "session" || strings.Contains(rel, "/sessions/") {
		return "log"
	}
	base := strings.ToLower(filepath.Base(path))
	switch base {
	case "memory.md", "memory_summary.md", "raw_memories.md":
		return "index"
	}
	return "topic"
}

func memoryProjectKey(path, rel, scope string) string {
	switch scope {
	case "global", "store":
		return "global"
	case "project":
		slash := filepath.ToSlash(path)
		if i := strings.LastIndex(slash, "/memory/"); i > 0 {
			parent := slash[:i]
			if j := strings.LastIndex(parent, "/"); j >= 0 {
				return parent[j+1:]
			}
			return parent
		}
	}
	if slash := strings.IndexByte(rel, '/'); slash > 0 {
		return rel[:slash]
	}
	return "global"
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
	slashRoot := filepath.ToSlash(s.Root)
	if strings.Contains(slashRoot, "/projects") && strings.Contains(slash, "/memory/") {
		return "project"
	}
	rel := s.memoryRelRaw(path)
	if strings.Contains(rel, "/") {
		return "workspace"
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
