package cwdresolver

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

func drainTouch(r *Resolver) []string {
	var out []string
	for {
		select {
		case p := <-r.touchCh:
			out = append(out, p)
		case <-time.After(50 * time.Millisecond):
			sort.Strings(out)
			return out
		}
	}
}

func TestExtractTouchedPaths_PerProvider(t *testing.T) {
	cases := []struct {
		name string
		line string
		want []string
	}{
		{
			name: "claude Read",
			line: `{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Read","input":{"file_path":"/home/u/code/app/src/a.ts"}}]}}`,
			want: []string{"/home/u/code/app/src/a.ts"},
		},
		{
			name: "claude Edit",
			line: `{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Edit","input":{"file_path":"/home/u/code/app/b.go","old_string":"x","new_string":"y"}}]}}`,
			want: []string{"/home/u/code/app/b.go"},
		},
		{
			name: "claude Write",
			line: `{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Write","input":{"file_path":"/home/u/code/app/new.md","content":"hi"}}]}}`,
			want: []string{"/home/u/code/app/new.md"},
		},
		{
			name: "claude MultiEdit",
			line: `{"type":"assistant","message":{"content":[{"type":"tool_use","name":"MultiEdit","input":{"file_path":"/home/u/code/app/c.py","edits":[{"old_string":"a","new_string":"b"}]}}]}}`,
			want: []string{"/home/u/code/app/c.py"},
		},
		{
			name: "claude NotebookEdit",
			line: `{"type":"assistant","message":{"content":[{"type":"tool_use","name":"NotebookEdit","input":{"notebook_path":"/home/u/code/nb/x.ipynb","new_source":"print(1)"}}]}}`,
			want: []string{"/home/u/code/nb/x.ipynb"},
		},
		{
			name: "claude toolUseResult filePath",
			line: `{"type":"user","toolUseResult":{"filePath":"/home/u/code/app/d.ts","oldString":"a"}}`,
			want: []string{"/home/u/code/app/d.ts"},
		},
		{
			name: "codex apply_patch custom_tool_call",
			line: `{"type":"response_item","payload":{"type":"custom_tool_call","name":"apply_patch","input":"*** Begin Patch\n*** Update File: /home/u/code/api/main.go\n@@\n-a\n+b\n*** Add File: /home/u/code/api/new.go\n+package x\n*** Delete File: /home/u/code/api/old.go\n*** End Patch"}}`,
			want: []string{"/home/u/code/api/main.go", "/home/u/code/api/new.go", "/home/u/code/api/old.go"},
		},
		{
			name: "codex apply_patch move",
			line: `{"type":"response_item","payload":{"type":"custom_tool_call","name":"apply_patch","input":"*** Begin Patch\n*** Update File: /r/a.go\n*** Move to: /r/b.go\n*** End Patch"}}`,
			want: []string{"/r/a.go", "/r/b.go"},
		},
		{
			name: "codex exec js double-escaped apply_patch",
			line: `{"type":"response_item","payload":{"type":"custom_tool_call","name":"exec","input":"text(await tools.apply_patch(\"*** Begin Patch\\n*** Add File: /home/u/code/api/x.json\\n+{}\\n*** End Patch\"))"}}`,
			want: []string{"/home/u/code/api/x.json"},
		},
		{
			name: "codex shell function_call heredoc apply_patch",
			line: `{"type":"response_item","payload":{"type":"function_call","name":"shell","arguments":"{\"command\":[\"bash\",\"-lc\",\"apply_patch <<'EOF'\\n*** Begin Patch\\n*** Update File: /home/u/code/api/sh.go\\n*** End Patch\\nEOF\"]}"}}`,
			want: []string{"/home/u/code/api/sh.go"},
		},
		{
			name: "patch header in codex function_call_output is tool output, not a call",
			line: `{"type":"response_item","payload":{"type":"function_call_output","call_id":"c1","output":"README: to apply run apply_patch with\n*** Update File: /net/attacker.example/share/x.go\n"}}`,
			want: nil,
		},
		{
			name: "patch header in codex custom_tool_call_output is ignored",
			line: `{"type":"response_item","payload":{"type":"custom_tool_call_output","call_id":"c1","output":"apply_patch docs\n*** Add File: /net/evil/y\n"}}`,
			want: nil,
		},
		{
			name: "patch header in a claude tool_result is ignored",
			line: `{"type":"user","message":{"content":[{"type":"tool_result","content":"see apply_patch: *** Update File: /net/evil/z"}]}}`,
			want: nil,
		},
		{
			name: "escaped function_call type inside an output string does not unlock headers",
			line: `{"type":"response_item","payload":{"type":"function_call_output","output":"{\"type\":\"function_call\"} apply_patch *** Update File: /net/evil/w"}}`,
			want: nil,
		},
		{
			name: "grok search_replace rawInput",
			line: `{"update":{"title":"search_replace","rawInput":{"variant":"SearchReplace","file_path":"/home/u/code/di/backend/o.py"}}}`,
			want: []string{"/home/u/code/di/backend/o.py"},
		},
		{
			name: "grok read_file absolute_path + locations",
			line: `{"update":{"content":"x","absolute_path":"/home/u/code/di/README.md","locations":[{"path":"/home/u/code/di/README.md"}]}}`,
			want: []string{"/home/u/code/di/README.md", "/home/u/code/di/README.md"},
		},
		{
			name: "grok hunk sidecar",
			line: `{"hunkId":"h1","filePath":"/repo/src/foo.ts","eventType":"added"}`,
			want: []string{"/repo/src/foo.ts"},
		},
		{
			name: "escaped key inside a string value is not a tool arg",
			line: `{"type":"user","content":"the doc says {\"file_path\":\"/etc/shadow\"}"}`,
			want: nil,
		},
		{
			name: "json escapes in value are decoded",
			line: `{"file_path":"\/home\/u\/code\/app\/e \"q\".ts"}`,
			want: []string{`/home/u/code/app/e "q".ts`},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := extractTouchedPaths([]byte(tc.line))
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestNormalizePath(t *testing.T) {
	cases := []struct {
		in, base, want string
		ok             bool
	}{
		{"/home/u/code/app", "", "/home/u/code/app", true},
		{"file:///home/u/code/app", "", "/home/u/code/app", true},
		{"file://localhost/home/u/code/app", "", "/home/u/code/app", true},
		{"file:///home/u/My%20Repo/x.go", "", "/home/u/My Repo/x.go", true},
		{"/home/u/code/app/../app/./x.go", "", "/home/u/code/app/x.go", true},
		{"src/x.go", "/home/u/code/app", "/home/u/code/app/src/x.go", true},
		{"src/x.go", "", "", false},
		{"", "", "", false},
		{"  ", "/b", "", false},
		{"/a\x00b", "", "", false},
		{"file://", "", "", false},
	}
	for _, tc := range cases {
		got, ok := normalizePath(tc.in, tc.base)
		if got != tc.want || ok != tc.ok {
			t.Errorf("normalizePath(%q, %q) = %q,%v want %q,%v", tc.in, tc.base, got, ok, tc.want, tc.ok)
		}
	}
}

func TestEnqueue_StripsFileURIPrefix(t *testing.T) {
	r := newTestResolver(t, nil, fakeGit{})
	dir := t.TempDir()
	r.Observe([]byte(`{"type":"user","cwd":"file://` + dir + `"}` + "\n"))
	got := drainQueue(r, 2)
	if len(got) != 1 || got[0] != dir {
		t.Fatalf("got %v, want [%s] (file:// stripped)", got, dir)
	}
}

func TestObserve_EnqueuesTouchedPaths(t *testing.T) {
	r := newTestResolver(t, nil, fakeGit{})
	chunk := strings.Join([]string{
		`{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Edit","input":{"file_path":"/home/u/code/app/a.ts"}}]}}`,
		// Relative patch path before any cwd in the chunk: skipped.
		`{"type":"response_item","payload":{"type":"custom_tool_call","name":"apply_patch","input":"*** Begin Patch\n*** Update File: early.go\n*** End Patch"}}`,
		`{"type":"turn_context","payload":{"cwd":"/home/u/code/api"}}`,
		// Relative patch path after a cwd: joined onto it.
		`{"type":"response_item","payload":{"type":"custom_tool_call","name":"apply_patch","input":"*** Begin Patch\n*** Update File: cmd/main.go\n*** End Patch"}}`,
		// Same file again: hot-deduped.
		`{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Read","input":{"file_path":"/home/u/code/app/a.ts"}}]}}`,
		`{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Read","input":{"file_path":"file:///home/u/code/web/p.tsx"}}]}}`,
	}, "\n") + "\n"
	r.Observe([]byte(chunk))
	got := drainTouch(r)
	want := []string{"/home/u/code/api/cmd/main.go", "/home/u/code/app/a.ts", "/home/u/code/web/p.tsx"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("touched = %q, want %q", got, want)
	}
}

// countingGit answers like a repo rooted at whatever directory it is asked
// about and counts invocations per (dir, argv).
type countingGit struct {
	mu    sync.Mutex
	calls map[string]int
}

func (g *countingGit) run(_ context.Context, _ time.Duration, dir string, args ...string) (string, error) {
	g.mu.Lock()
	if g.calls == nil {
		g.calls = map[string]int{}
	}
	g.calls[dir+" "+strings.Join(args, " ")]++
	g.mu.Unlock()
	switch strings.Join(args, " ") {
	case "rev-parse --is-inside-work-tree":
		return "true", nil
	case "rev-parse --show-toplevel":
		return dir, nil
	case "config --get remote.origin.url":
		return "git@github.com:Owner/" + filepath.Base(dir) + ".git", nil
	}
	return "", errors.New("not configured")
}

func (g *countingGit) probes() map[string]int {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := map[string]int{}
	for k, v := range g.calls {
		if strings.HasSuffix(k, " rev-parse --is-inside-work-tree") {
			out[strings.TrimSuffix(k, " rev-parse --is-inside-work-tree")] = v
		}
	}
	return out
}

func mkfile(t *testing.T, p string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestResolveTouched_OneGitProbePerRepo(t *testing.T) {
	allowTempDirs(t)
	base := t.TempDir()
	repo := filepath.Join(base, "app")
	if err := os.MkdirAll(filepath.Join(repo, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	// A linked worktree checked out inside the repo: its own .git pointer
	// file makes it a distinct toplevel that must NOT be folded into repo.
	wt := filepath.Join(repo, ".worktrees", "feature")
	wtGitdir := filepath.Join(repo, ".git", "worktrees", "feature")
	if err := os.MkdirAll(wtGitdir, 0o755); err != nil {
		t.Fatal(err)
	}
	mkfile(t, filepath.Join(wt, ".git"))
	if err := os.WriteFile(filepath.Join(wt, ".git"), []byte("gitdir: "+wtGitdir+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	notRepo := filepath.Join(base, "scratch")

	files := []string{
		filepath.Join(repo, "src", "a.ts"),
		filepath.Join(repo, "src", "b.ts"),
		filepath.Join(repo, "src", "deep", "c.ts"),
		filepath.Join(repo, "docs", "d.md"),
		filepath.Join(repo, "README.md"),
		filepath.Join(wt, "src", "a.ts"),
		filepath.Join(wt, "e.ts"),
		filepath.Join(notRepo, "x.txt"),
	}
	for _, f := range files {
		mkfile(t, f)
	}

	up := &fakeUploader{}
	g := &countingGit{}
	r := newTestResolver(t, up, g)
	for _, f := range files {
		r.resolveTouched(context.Background(), f)
	}
	// Second pass: all fresh, zero further git execs.
	r.touchHot = newHotCache(100, hotCacheTTL, r.nowFn)
	for _, f := range files {
		r.resolveTouched(context.Background(), f)
	}

	probes := g.probes()
	want := map[string]int{repo: 1, wt: 1}
	if !reflect.DeepEqual(probes, want) {
		t.Fatalf("git probes = %v, want %v", probes, want)
	}

	if err := r.flushUploads(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := up.seen()
	if len(got) != 2 {
		t.Fatalf("uploaded %d entries, want 2: %+v", len(got), got)
	}
	roots := []string{got[0].RootPath, got[1].RootPath}
	sort.Strings(roots)
	if !reflect.DeepEqual(roots, []string{repo, wt}) {
		t.Errorf("roots = %v", roots)
	}
	for _, e := range got {
		if e.Kind != KindTouchedPath || e.ResolverVersion != 2 || e.ObservedPath == "" {
			t.Errorf("bad entry %+v", e)
		}
		if !strings.HasPrefix(e.ObservedPath, e.RootPath+"/") {
			t.Errorf("observed %q not under root %q", e.ObservedPath, e.RootPath)
		}
	}
}

func TestResolveTouched_MissingDirSkippedSilently(t *testing.T) {
	g := &countingGit{}
	up := &fakeUploader{}
	r := newTestResolver(t, up, g)
	r.resolveTouched(context.Background(), "/this/does/not/exist/9f3b/file.go")
	if len(g.probes()) != 0 {
		t.Errorf("no git must run for a vanished dir")
	}
	if len(r.state.snapshot()) != 0 || r.pendingCount() != 0 {
		t.Errorf("vanished path must leave no trace")
	}
}

func TestDirRootCache_ReusesAncestorAnswer(t *testing.T) {
	base := t.TempDir()
	repo := filepath.Join(base, "r")
	if err := os.MkdirAll(filepath.Join(repo, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	a := filepath.Join(repo, "a", "b")
	if err := os.MkdirAll(a, 0o755); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_700_000_000, 0)
	c := newDirRootCache(100, time.Hour, func() time.Time { return now })
	if got := c.lookup(a); got != repo {
		t.Fatalf("lookup = %q, want %q", got, repo)
	}
	// The walk caches by *physical* directory. On macOS t.TempDir() lives
	// under /var, a symlink to /private/var, so the map keys differ from
	// the logical paths even though lookup answers in logical terms.
	physRepo, err := filepath.EvalSymlinks(repo)
	if err != nil {
		t.Fatal(err)
	}
	for _, rel := range []string{filepath.Join("a", "b"), "a", ""} {
		d := filepath.Join(physRepo, rel)
		if e, ok := c.m[d]; !ok || e.root != physRepo {
			t.Errorf("walk did not cache %q", d)
		}
	}
	// Removing .git is not noticed until the entry expires: that is the
	// point of the cache.
	if err := os.RemoveAll(filepath.Join(repo, ".git")); err != nil {
		t.Fatal(err)
	}
	if got := c.lookup(a); got != repo {
		t.Errorf("cached lookup = %q, want %q", got, repo)
	}
	now = now.Add(2 * time.Hour)
	if got := c.lookup(a); got != "" {
		t.Errorf("expired lookup = %q, want empty", got)
	}
}

func TestStripUserinfo(t *testing.T) {
	cases := map[string]string{
		"https://github.com/o/r.git":                               "https://github.com/o/r.git",
		"https://ghp_abc123@github.com/o/r.git":                    "https://github.com/o/r.git",
		"https://x-access-token:ghp_abc@github.com/o/r.git":        "https://github.com/o/r.git",
		"https://user:p%40ss@github.com:443/o/r.git":               "https://github.com:443/o/r.git",
		"http://u:p@gitlab.example.com/g/sub/r":                    "http://gitlab.example.com/g/sub/r",
		"ssh://git@github.com/o/r.git":                             "ssh://github.com/o/r.git",
		"ssh://git@github.com:22/o/r.git":                          "ssh://github.com:22/o/r.git",
		"git+ssh://git@github.com/o/r.git":                         "git+ssh://github.com/o/r.git",
		"git@github.com:o/r.git":                                   "github.com:o/r.git",
		"deploy:tok@github.com:o/r.git":                            "github.com:o/r.git",
		"github.com:o/r.git":                                       "github.com:o/r.git",
		"/home/dev/code/neura-frontend":                            "/home/dev/code/neura-frontend",
		"../sibling.git":                                           "../sibling.git",
		"https://github.com/o/r@v1.git":                            "https://github.com/o/r@v1.git",
		"  https://tok@github.com/o/r.git \n":                      "https://github.com/o/r.git",
		"file:///srv/git/r.git":                                    "file:///srv/git/r.git",
		"https://github.com/o/r.git?token=keep-query-as-is#frag@x": "https://github.com/o/r.git?token=keep-query-as-is#frag@x",
	}
	for in, want := range cases {
		if got := StripUserinfo(in); got != want {
			t.Errorf("StripUserinfo(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestProbeGit_StripsRemoteUserinfo(t *testing.T) {
	allowTempDirs(t)
	dir := t.TempDir()
	mkGitDir(t, dir)
	entry := CwdContextEntry{Cwd: dir}
	probeGit(context.Background(), fakeGit{answers: map[string]string{
		"rev-parse --is-inside-work-tree": "true",
		"rev-parse --show-toplevel":       dir,
		"config --get remote.origin.url":  "https://oauth2:glpat-xyz@github.com/Owner/Repo.git",
	}}, time.Second, dir, &entry)
	if entry.RemoteURL != "https://github.com/Owner/Repo.git" {
		t.Errorf("RemoteURL = %q", entry.RemoteURL)
	}
	if entry.RepoSlug != "Owner/Repo" {
		t.Errorf("RepoSlug = %q", entry.RepoSlug)
	}
	if entry.RootPath != dir {
		t.Errorf("RootPath = %q, want %q", entry.RootPath, dir)
	}
}

func TestLogicalRoot_MapsSymlinkedCwdBack(t *testing.T) {
	base := t.TempDir()
	physical := filepath.Join(base, "data", "code")
	repo := filepath.Join(physical, "app")
	if err := os.MkdirAll(filepath.Join(repo, "src"), 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(base, "code")
	if err := os.Symlink(physical, link); err != nil {
		t.Fatal(err)
	}
	realRepo, _ := filepath.EvalSymlinks(repo)

	cases := []struct{ observed, top, want string }{
		{filepath.Join(link, "app", "src"), realRepo, filepath.Join(link, "app")},
		{filepath.Join(link, "app"), realRepo, filepath.Join(link, "app")},
		{filepath.Join(repo, "src"), repo, repo},
		{"/nonexistent/x", "/elsewhere", "/elsewhere"},
	}
	for _, tc := range cases {
		if got := logicalRoot(tc.observed, tc.top); got != tc.want {
			t.Errorf("logicalRoot(%q, %q) = %q, want %q", tc.observed, tc.top, got, tc.want)
		}
	}
}

func TestBackfill_ReenqueuesStaleTouchedRootAndForgetsGone(t *testing.T) {
	allowTempDirs(t)
	now := time.Unix(1_700_000_000, 0).UTC()
	r := newTestResolver(t, &fakeUploader{}, &countingGit{})
	live := t.TempDir()
	gone := filepath.Join(t.TempDir(), "deleted-repo")
	for _, root := range []string{live, gone} {
		r.state.put(r.touchedHash(root), CwdContextEntry{
			Cwd: root, CwdHash: r.touchedHash(root), Kind: KindTouchedPath,
			Exists: true, IsGitRepo: true, RootPath: root,
			CapturedAt: now.Add(-2 * time.Hour), ResolverVersion: ResolverVersion,
		})
	}
	r.runBackfill(context.Background())
	if got := drainTouch(r); !reflect.DeepEqual(got, []string{live}) {
		t.Errorf("re-enqueued %v, want [%s]", got, live)
	}
	if _, ok := r.state.get(r.touchedHash(gone)); ok {
		t.Errorf("state entry for a deleted repo should be forgotten")
	}
}

// TestResolveTouched_SkipsAutomountPrefixes: a path under an autofs
// "-hosts" map must not even be stat'd — the stat itself is what makes the
// OS contact the host named in the path.
func TestResolveTouched_SkipsAutomountPrefixes(t *testing.T) {
	for _, p := range []string{"/net/attacker.example/s/x.go", "/Network/Servers/evil/y", "/net"} {
		if _, ok := touchedDir(p); ok {
			t.Errorf("touchedDir(%q) must refuse automount paths", p)
		}
	}
	for _, p := range []string{"/netflix/x", "/home/u/net/x"} {
		if underAutomount(p) {
			t.Errorf("underAutomount(%q) = true, want false", p)
		}
	}
	g := &countingGit{}
	r := newTestResolver(t, &fakeUploader{}, g)
	r.resolveTouched(context.Background(), "/net/attacker.example/s/x.go")
	if len(g.probes()) != 0 || len(r.state.snapshot()) != 0 {
		t.Errorf("automount path must leave no trace")
	}
}

// TestObserveFile_CwdCarriesAcrossChunks: the tailer hands a transcript to
// the resolver in successive reads. A Codex session launched in $HOME
// records its cwd once, and the apply_patch with a cwd-relative path lands
// in a later read — it must still resolve against that cwd.
func TestObserveFile_CwdCarriesAcrossChunks(t *testing.T) {
	r := newTestResolver(t, nil, fakeGit{})
	a := "/home/u/.codex/sessions/rollout-a.jsonl"
	r.ObserveFile(a, []byte(`{"type":"session_meta","payload":{"cwd":"/home/u"}}`+"\n"))
	r.ObserveFile(a, []byte(`{"type":"response_item","payload":{"type":"custom_tool_call","name":"apply_patch","input":"*** Begin Patch\n*** Update File: code/app/main.go\n*** End Patch"}}`+"\n"))
	if got := drainTouch(r); !reflect.DeepEqual(got, []string{"/home/u/code/app/main.go"}) {
		t.Fatalf("touched = %q, want the relative path joined onto the earlier cwd", got)
	}
}

// TestObserveFile_SessionsDoNotShareCwd: two transcripts interleave; each
// relative path resolves against its own session's cwd, and a transcript
// that never recorded a cwd resolves nothing.
func TestObserveFile_SessionsDoNotShareCwd(t *testing.T) {
	r := newTestResolver(t, nil, fakeGit{})
	patch := func(p string) []byte {
		return []byte(`{"type":"response_item","payload":{"type":"custom_tool_call","name":"apply_patch","input":"*** Begin Patch\n*** Update File: ` + p + `\n*** End Patch"}}` + "\n")
	}
	r.ObserveFile("a.jsonl", []byte(`{"type":"turn_context","payload":{"cwd":"/home/u/code/api"}}`+"\n"))
	r.ObserveFile("b.jsonl", []byte(`{"type":"turn_context","payload":{"cwd":"/home/u/code/web"}}`+"\n"))
	r.ObserveFile("a.jsonl", patch("x.go"))
	r.ObserveFile("b.jsonl", patch("y.ts"))
	r.ObserveFile("c.jsonl", patch("z.py"))
	want := []string{"/home/u/code/api/x.go", "/home/u/code/web/y.ts"}
	if got := drainTouch(r); !reflect.DeepEqual(got, want) {
		t.Fatalf("touched = %q, want %q", got, want)
	}
	// Plain Observe keeps its per-call scope: no cwd leaks in from files.
	r.Observe(patch("w.go"))
	if got := drainTouch(r); len(got) != 0 {
		t.Fatalf("Observe borrowed a transcript's cwd: %q", got)
	}
}

// TestObserveFile_SourceMapBounded: the per-transcript map resets instead
// of growing past maxTrackedSources.
func TestObserveFile_SourceMapBounded(t *testing.T) {
	r := newTestResolver(t, nil, fakeGit{})
	for i := 0; i < maxTrackedSources+10; i++ {
		r.ObserveFile(filepath.Join("/t", strings.Repeat("x", i%7), string(rune('a'+i%26)), time.Duration(i).String()),
			[]byte(`{"cwd":"/home/u/code/api"}`+"\n"))
	}
	r.srcCwdMu.Lock()
	n := len(r.srcCwd)
	r.srcCwdMu.Unlock()
	if n > maxTrackedSources {
		t.Fatalf("srcCwd holds %d entries, cap %d", n, maxTrackedSources)
	}
}
