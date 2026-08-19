package sources

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// Source is one provider home the daemon tails.
//
// Walk is deliberately narrow: only transcript JSONL plus a small
// sidecar allow-list. Heavy provider dirs (tool-results, terminals,
// compaction, rewind snapshots) are skipped so a sweep cannot
// overwhelm ~/.claude, ~/.codex, or ~/.grok.
type Source struct {
	Name string
	// Root is walked recursively for ingestible files. Empty means file-list only.
	Root string
	// Files is an explicit list of paths to tail. Useful for top-level files
	// like ~/.claude/history.jsonl that don't live under Root.
	Files []string
	// ExtraBasenames are harness-specific sidecars that are not JSONL
	// and are not in the global snapshot list. They rewrite in place
	// (treated as snapshots) and are live-watched. When a provider
	// starts writing a new on-disk file, add the basename here on that
	// Source — not to skip/snapshot maps or the watcher — so
	// Claude/Codex/Grok stay independently evolvable.
	ExtraBasenames []string
	// ExtraRoots are additional walk roots outside Root. Used for
	// generated memory trees that sit next to sessions
	// (~/.codex/memories, ~/.grok/memory) so we do not have to point
	// Root at the whole ~/.codex or ~/.grok home (those hold
	// logs_2.sqlite, worktrees, relocations).
	ExtraRoots []string
	// MemoryDirNames are directory names under Root that hold
	// generated memory markdown (Claude projects/<proj>/memory/).
	MemoryDirNames []string
	// MemoryStores are opaque local stores we only stat (size/mtime),
	// never open. Codex memories_1.sqlite lives here; the WAL is
	// ignored because it churns constantly.
	MemoryStores []string
}

// skipDirNames are never descended into. These hold large or non-transcript
// blobs (Claude tool-results/*.txt, Grok terminal recordings, compaction
// checkpoints). Skipping them is the main source-footprint control.
var skipDirNames = map[string]struct{}{
	"tool-results":           {},
	"terminal":               {},
	"compaction":             {},
	"compaction_checkpoints": {},
	"compaction_requests":    {},
	"recap_requests":         {},
	"file-history":           {},
	"backups":                {},
	"cache":                  {},
	"downloads":              {},
	"plugins":                {},
	"bundled":                {},
	"node_modules":           {},
	".git":                   {},
	"memtrace":               {}, // Grok debug traces, not memory
	"worktrees":              {},
	"relocations":            {},
}

// skipFileNames are JSONL/JSON that look like transcripts but are
// checkpoints or prompts, not chat/graph evidence.
var skipFileNames = map[string]struct{}{
	"rewind_points.jsonl":  {},
	"prompt_history.jsonl": {},
	"updates.jsonl":        {},
	"system_prompt.txt":    {},
	"plan.md":              {},
	"plan.json":            {},
}

// snapshotFileNames rewrite in place (not append-only). The daemon
// re-ships the whole object when mtime changes so existing sessions
// pick up updated git remotes / workflow status without a rewrite.
var snapshotFileNames = map[string]struct{}{
	"summary.json": {},
	"state.json":   {},
	"meta.json":    {},
}

// SessionID derives a stable session identifier from a transcript file path.
//
//	Claude: ~/.claude/projects/<project>/<uuid>.jsonl → <uuid>
//	        .../subagents/agent-<id>.jsonl            → <id>
//	        .../workflows/wf_<id>.json                → wf_<id>
//	Codex:  ~/.codex/sessions/YYYY/MM/DD/rollout-<ts>-<uuid>.jsonl → <uuid>
//	Grok:   ~/.grok/sessions/<cwd-enc>/<session-id>/* → <session-id>
//	        .../subagents/<child-id>/meta.json        → <child-id>
//	        .../workflows/wf_<id>/state.json          → wf_<id>
func (s Source) SessionID(path string) string {
	if s.IsMemoryPath(path) {
		return s.MemoryIdentity(path).SessionID
	}
	base := filepath.Base(path)
	stem := strings.TrimSuffix(base, filepath.Ext(base))
	stem = strings.TrimSuffix(stem, ".meta")
	parent := filepath.Base(filepath.Dir(path))

	switch s.Name {
	case "codex":
		// rollout-2026-05-24T13-01-57-019e5a13-f513-7b93-a59c-8b45ddc74087
		parts := strings.Split(stem, "-")
		if len(parts) >= 5 {
			return strings.Join(parts[len(parts)-5:], "-")
		}
		return stem
	case "grok":
		// hunk_records/ as a directory would otherwise collapse every
		// session to external_id "hunk_records".
		if parent == "hunk_records" || parent == "subagents" || parent == "workflows" {
			return filepath.Base(filepath.Dir(filepath.Dir(path)))
		}
		if parent != "" && parent != "." {
			return parent
		}
		return stem
	case "claude":
		if strings.HasPrefix(stem, "agent-") {
			return strings.TrimPrefix(stem, "agent-")
		}
		if strings.HasPrefix(stem, "wf_") {
			return stem
		}
		// journal.jsonl / state.json live under the workflow dir.
		if strings.HasPrefix(parent, "wf_") || strings.HasPrefix(parent, "agent-") {
			if strings.HasPrefix(parent, "agent-") {
				return strings.TrimPrefix(parent, "agent-")
			}
			return parent
		}
		return stem
	default:
		return stem
	}
}

// IsSnapshot reports whether path is a globally-known in-place JSON
// sidecar. Provider extras are *not* listed here — use
// Source.IsSnapshotPath so a Grok-only file does not become a Claude
// ingest rule.
func IsSnapshot(path string) bool {
	base := filepath.Base(path)
	if _, ok := snapshotFileNames[base]; ok {
		return true
	}
	if strings.HasSuffix(base, ".meta.json") {
		return true
	}
	if strings.HasPrefix(base, "wf_") && strings.HasSuffix(base, ".json") {
		return true
	}
	return false
}

// IsSnapshotPath is the per-harness snapshot gate used by the tailer.
// ExtraBasenames rewrite in place, so they reship on mtime like the
// global snapshot list.
func (s Source) IsSnapshotPath(path string) bool {
	if IsSnapshot(path) || s.IsMemoryPath(path) {
		return true
	}
	base := filepath.Base(path)
	for _, name := range s.ExtraBasenames {
		if base == name {
			return true
		}
	}
	return false
}

// ShouldSkipDir reports whether a directory should be left unopened.
func ShouldSkipDir(name string) bool {
	_, ok := skipDirNames[name]
	return ok
}

// IsIngestPath reports whether a regular file is worth opening.
func IsIngestPath(path string) bool {
	base := filepath.Base(path)
	if _, skip := skipFileNames[base]; skip {
		return false
	}
	if strings.HasSuffix(base, ".lock") || strings.HasPrefix(base, ".") {
		return false
	}
	if strings.HasSuffix(path, ".jsonl") {
		return true
	}
	return IsSnapshot(path)
}

// Walk returns every ingestible path for this source. Skip-dirs are
// not descended into. Per-entry errors are swallowed so a rotating
// file cannot fail the whole sweep.
func (s Source) Walk() ([]string, error) {
	var out []string
	for _, p := range s.Files {
		if _, err := os.Stat(p); err == nil {
			out = append(out, p)
		}
	}
	for _, p := range s.MemoryStores {
		if _, err := os.Stat(p); err == nil {
			out = append(out, p)
		}
	}
	roots := make([]string, 0, 1+len(s.ExtraRoots))
	if s.Root != "" {
		roots = append(roots, s.Root)
	}
	roots = append(roots, s.ExtraRoots...)
	var first error
	for _, root := range roots {
		if _, err := os.Stat(root); err != nil {
			continue
		}
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				if path == root {
					return err
				}
				return nil
			}
			if d.IsDir() {
				if path != root && ShouldSkipDir(d.Name()) {
					return fs.SkipDir
				}
				return nil
			}
			if s.MatchFile(path) {
				out = append(out, path)
			}
			return nil
		})
		if err != nil && first == nil {
			first = err
		}
	}
	return out, first
}

// MatchFile is the per-harness ingest gate. JSONL + global snapshots
// are shared; ExtraBasenames is the provider-specific extension point.
func (s Source) MatchFile(path string) bool {
	if s.IsMemoryPath(path) {
		return true
	}
	if IsIngestPath(path) {
		return true
	}
	base := filepath.Base(path)
	for _, name := range s.ExtraBasenames {
		if base == name {
			return true
		}
	}
	return false
}

// ExtraBasenameSet unions ExtraBasenames for the shared fsnotify watcher.
func ExtraBasenameSet(srcs []Source) []string {
	seen := map[string]struct{}{}
	var out []string
	for _, s := range srcs {
		for _, name := range s.ExtraBasenames {
			if _, ok := seen[name]; ok {
				continue
			}
			seen[name] = struct{}{}
			out = append(out, name)
		}
	}
	return out
}

func (s Source) Owns(path string) bool {
	for _, p := range s.Files {
		if p == path {
			return true
		}
	}
	for _, p := range s.MemoryStores {
		if p == path {
			return true
		}
	}
	sep := string(os.PathSeparator)
	if s.Root != "" && (path == s.Root || strings.HasPrefix(path, s.Root+sep)) {
		return true
	}
	for _, r := range s.ExtraRoots {
		if path == r || strings.HasPrefix(path, r+sep) {
			return true
		}
	}
	return false
}
