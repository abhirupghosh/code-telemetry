package cwdresolver

import (
	"bytes"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

// dirRootCacheCapacity bounds the dir → repo-root cache. When exceeded the
// cache is reset wholesale: every entry is re-derivable with a few stats.
const dirRootCacheCapacity = 50_000

// touchedKeyRegex matches the JSON keys tool calls carry file paths under,
// at the transcript's own JSON level (an escaped \"path\" inside a string
// value does not match: the quote before the key must be a bare quote).
//
//	file_path      Claude Read/Edit/Write/MultiEdit input; Grok rawInput
//	notebook_path  Claude NotebookEdit input
//	filePath       Claude toolUseResult; Claude + Grok hunk sidecars
//	absolute_path  Grok read_file results
//	path           Grok locations[] / Read input; Claude Glob/Grep input
//
// Non-absolute values (and after normalisation, anything that is not an
// existing directory or a file in one) are dropped downstream.
var touchedKeyRegex = regexp.MustCompile(`"(?:file_path|notebook_path|filePath|absolute_path|path)"\s*:\s*"((?:[^"\\]|\\.)*)"`)

// patchHeaderRegex matches apply_patch file headers. In a transcript the
// patch text is a JSON string (sometimes a string inside a string, for
// Codex's JS exec tool), so the newline that ends a header is an escape
// sequence: the path stops at the first backslash or quote.
var patchHeaderRegex = regexp.MustCompile(`\*\*\* (?:Add File|Update File|Delete File|Move to): ([^\\"\r\n]+)`)

// extractTouchedPaths returns the raw (possibly relative, possibly
// file://) paths a transcript line's tool calls reference.
func extractTouchedPaths(line []byte) []string {
	var out []string
	if hasAny(line, `path"`, `Path"`) {
		for _, m := range touchedKeyRegex.FindAllSubmatch(line, -1) {
			if s := decodeJSONString(m[1]); s != "" {
				out = append(out, s)
			}
		}
	}
	if hasAny(line, `*** `) {
		for _, m := range patchHeaderRegex.FindAllSubmatch(line, -1) {
			if s := strings.TrimSpace(string(m[1])); s != "" {
				out = append(out, s)
			}
		}
	}
	return out
}

func hasAny(b []byte, subs ...string) bool {
	for _, s := range subs {
		if bytes.Contains(b, []byte(s)) {
			return true
		}
	}
	return false
}

// decodeJSONString decodes the body of a JSON string literal (without its
// surrounding quotes), falling back to the minimal unescape on bad input.
func decodeJSONString(raw []byte) string {
	var s string
	buf := make([]byte, 0, len(raw)+2)
	buf = append(buf, '"')
	buf = append(buf, raw...)
	buf = append(buf, '"')
	if err := json.Unmarshal(buf, &s); err == nil {
		return s
	}
	return unescapeJSONString(string(raw))
}

// normalizePath turns an observed cwd or file path into a clean absolute
// filesystem path:
//
//   - a leading "file://" is stripped (Claude/Codex sometimes record the
//     cwd in URI form, which os.Stat can never resolve), along with an
//     explicit "localhost" authority, and the remainder is percent-decoded;
//   - a relative path is joined onto base, or rejected when base is empty;
//   - empty input and paths containing NUL are rejected.
func normalizePath(p, base string) (string, bool) {
	p = strings.TrimSpace(p)
	if p == "" || strings.ContainsRune(p, 0) {
		return "", false
	}
	if rest, ok := strings.CutPrefix(p, "file://"); ok {
		rest = strings.TrimPrefix(rest, "localhost")
		if dec, err := url.PathUnescape(rest); err == nil {
			rest = dec
		}
		p = rest
		if p == "" || strings.ContainsRune(p, 0) {
			return "", false
		}
	}
	if !filepath.IsAbs(p) {
		if base == "" {
			return "", false
		}
		p = filepath.Join(base, p)
	}
	return filepath.Clean(p), true
}

// touchedDir returns the directory to resolve for a touched path: the path
// itself when it is a directory, else its parent — provided that parent
// still exists. A path whose directory has been deleted yields false.
func touchedDir(path string) (string, bool) {
	if info, err := os.Stat(path); err == nil {
		if info.IsDir() {
			return path, true
		}
		return filepath.Dir(path), true
	}
	dir := filepath.Dir(path)
	if info, err := os.Stat(dir); err == nil && info.IsDir() {
		return dir, true
	}
	return "", false
}

// dirRootCache maps a directory to the nearest ancestor holding a .git entry
// ("" = none), using only stats. Every directory visited on a walk is cached,
// so the second file in any directory of a repo costs a map lookup, and a
// sibling directory's walk stops at the first cached ancestor.
//
// Reusing a cached ancestor's answer is sound because every directory
// between the start and that ancestor was stat'd on this walk and had no
// .git — so a nested repo, submodule, or linked worktree checked out inside
// another repo (e.g. <repo>/.worktrees/feature) is still found on its own.
type dirRootCache struct {
	mu  sync.Mutex
	cap int
	ttl time.Duration
	now func() time.Time
	m   map[string]dirRoot
}

type dirRoot struct {
	root string
	at   time.Time
}

func newDirRootCache(capacity int, ttl time.Duration, now func() time.Time) *dirRootCache {
	return &dirRootCache{cap: capacity, ttl: ttl, now: now, m: map[string]dirRoot{}}
}

func (c *dirRootCache) lookup(dir string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	var visited []string
	root := ""
	d := filepath.Clean(dir)
	for {
		if e, ok := c.m[d]; ok && now.Sub(e.at) < c.ttl {
			root = e.root
			break
		}
		visited = append(visited, d)
		if _, err := os.Lstat(filepath.Join(d, ".git")); err == nil {
			root = d
			break
		}
		parent := filepath.Dir(d)
		if parent == d {
			break
		}
		d = parent
	}
	if len(c.m)+len(visited) > c.cap {
		c.m = map[string]dirRoot{}
	}
	for _, v := range visited {
		c.m[v] = dirRoot{root: root, at: now}
	}
	return root
}

// logicalRoot maps git's --show-toplevel answer back into the namespace of
// the path we observed. git reports the physical path (symlinks resolved),
// but sessions record the logical one: with ~/code -> /data/code, a session
// cwd of ~/code/app/src has toplevel /data/code/app, and the server's
// "cwd starts with root_path" match would never fire. When observed lives
// under a symlink that resolves into top, the equivalent logical prefix of
// observed is returned; otherwise top is returned unchanged.
func logicalRoot(observed, top string) string {
	observed = filepath.Clean(observed)
	top = filepath.Clean(top)
	if isUnder(observed, top) {
		return top
	}
	resolved, err := filepath.EvalSymlinks(observed)
	if err != nil {
		return top
	}
	resolved = filepath.Clean(resolved)
	if !isUnder(resolved, top) {
		return top
	}
	rel, err := filepath.Rel(top, resolved)
	if err != nil {
		return top
	}
	if rel == "." {
		return observed
	}
	// Strip rel's components off the end of observed. Only valid when the
	// symlink sits above the toplevel (the tail of observed matches rel);
	// a symlink below it would leave a mismatched tail — fall back.
	suffix := string(filepath.Separator) + rel
	if strings.HasSuffix(observed, suffix) {
		return strings.TrimSuffix(observed, suffix)
	}
	return top
}

// isUnder reports whether p equals root or lies beneath it.
func isUnder(p, root string) bool {
	if p == root {
		return true
	}
	if root == string(filepath.Separator) {
		return strings.HasPrefix(p, root)
	}
	return strings.HasPrefix(p, root+string(filepath.Separator))
}
