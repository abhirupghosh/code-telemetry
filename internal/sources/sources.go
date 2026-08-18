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
}

// skipFileNames are JSONL/JSON that look like transcripts but are
// checkpoints or prompts, not chat/graph evidence.
var skipFileNames = map[string]struct{}{
	"rewind_points.jsonl":  {},
	"prompt_context.json":  {},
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

// IsSnapshot reports whether path is an in-place JSON sidecar. Those
// files are re-read in full when mtime changes (existing session
// update), not tailed as JSONL.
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
			if path != s.Root && ShouldSkipDir(d.Name()) {
				return fs.SkipDir
			}
			return nil
		}
		if IsIngestPath(path) {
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
