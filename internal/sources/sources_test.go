package sources

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSessionID(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, src, path, want string
	}{
		{"codex rollout", "codex",
			"/home/a/.codex/sessions/2026/08/10/rollout-2026-08-10T20-06-25-019fed48-986a-7ef3-90d9-bc73e3e230ce.jsonl",
			"019fed48-986a-7ef3-90d9-bc73e3e230ce"},
		{"grok chat", "grok",
			"/home/a/.grok/sessions/%2Fproj/019ff7c0-96be-71a1-bb28-25805976afc0/chat_history.jsonl",
			"019ff7c0-96be-71a1-bb28-25805976afc0"},
		{"grok child meta", "grok",
			"/home/a/.grok/sessions/%2Fproj/019ff7c0-96be-71a1-bb28-25805976afc0/subagents/019ff9d1-54c6-7010-9bf3-c0fb66a8d69b/meta.json",
			"019ff9d1-54c6-7010-9bf3-c0fb66a8d69b"},
		{"grok workflow state", "grok",
			"/home/a/.grok/sessions/%2Fproj/019ff7c0/workflows/wf_019ff9f833dd7a41b5861ec64191e4b0/state.json",
			"wf_019ff9f833dd7a41b5861ec64191e4b0"},
		{"grok hunk_records file", "grok",
			"/home/a/.grok/sessions/%2Fproj/019ff7c0-96be-71a1-bb28-25805976afc0/hunk_records.jsonl",
			"019ff7c0-96be-71a1-bb28-25805976afc0"},
		{"grok hunk_records dir", "grok",
			"/home/a/.grok/sessions/%2Fproj/019ff7c0-96be-71a1-bb28-25805976afc0/hunk_records/part.jsonl",
			"019ff7c0-96be-71a1-bb28-25805976afc0"},
		{"claude parent", "claude",
			"/home/a/.claude/projects/-home-code/fe2fcf87-6e35-48e9-afaa-7c17f0f5431c.jsonl",
			"fe2fcf87-6e35-48e9-afaa-7c17f0f5431c"},
		{"claude agent jsonl", "claude",
			"/home/a/.claude/projects/-home/x/subagents/agent-agreptile-frontend-4d7c96f477995abb.jsonl",
			"agreptile-frontend-4d7c96f477995abb"},
		{"claude agent meta", "claude",
			"/home/a/.claude/projects/-home/x/subagents/agent-agreptile-frontend-4d7c96f477995abb.meta.json",
			"agreptile-frontend-4d7c96f477995abb"},
		{"claude wf json", "claude",
			"/home/a/.claude/projects/-home/x/workflows/wf_83151ccc-357.json",
			"wf_83151ccc-357"},
		{"claude wf journal", "claude",
			"/home/a/.claude/projects/-home/x/subagents/workflows/wf_83151ccc-357/journal.jsonl",
			"wf_83151ccc-357"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := Source{Name: tc.src}.SessionID(tc.path)
			if got != tc.want {
				t.Fatalf("SessionID(%s) = %q, want %q", tc.path, got, tc.want)
			}
		})
	}
}

func TestWalkSkipsHeavyDirsAndAllowsSidecars(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	mustWrite(t, filepath.Join(root, "sess", "chat_history.jsonl"), "{}\n")
	mustWrite(t, filepath.Join(root, "sess", "summary.json"), `{"info":{"id":"s"}}`)
	mustWrite(t, filepath.Join(root, "sess", "prompt_context.json"), `{"agents_md_files":[]}`)
	mustWrite(t, filepath.Join(root, "sess", "rewind_points.jsonl"), "{}\n")
	mustWrite(t, filepath.Join(root, "sess", "tool-results", "abc.txt"), "huge")
	mustWrite(t, filepath.Join(root, "sess", "terminal", "1.jsonl"), "{}\n")
	mustWrite(t, filepath.Join(root, "sess", "subagents", "child", "meta.json"), `{}`)

	src := Source{Name: "grok", Root: root, ExtraBasenames: []string{"prompt_context.json"}}
	paths, err := src.Walk()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, p := range paths {
		got[filepath.Base(p)] = true
	}
	if !got["chat_history.jsonl"] || !got["summary.json"] || !got["meta.json"] || !got["prompt_context.json"] {
		t.Fatalf("missing expected ingest files: %v", paths)
	}
	if got["rewind_points.jsonl"] || got["abc.txt"] || got["1.jsonl"] {
		t.Fatalf("walked a skipped path: %v", paths)
	}

	plain := Source{Name: "claude", Root: root}
	plainPaths, err := plain.Walk()
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range plainPaths {
		if filepath.Base(p) == "prompt_context.json" {
			t.Fatalf("claude walk ingested grok extra %s", p)
		}
	}
}

func TestIsSnapshot(t *testing.T) {
	t.Parallel()
	if !IsSnapshot("/x/summary.json") || !IsSnapshot("/x/agent-a.meta.json") || !IsSnapshot("/x/wf_1.json") {
		t.Fatal("expected snapshots")
	}
	if IsSnapshot("/x/prompt_context.json") {
		t.Fatal("provider extras must not be global snapshots")
	}
	if IsSnapshot("/x/chat_history.jsonl") {
		t.Fatal("jsonl is not a snapshot")
	}
	grok := Source{Name: "grok", ExtraBasenames: []string{"prompt_context.json"}}
	if !grok.IsSnapshotPath("/x/prompt_context.json") || !grok.IsSnapshotPath("/x/summary.json") {
		t.Fatal("expected grok extras and global snapshots")
	}
	if grok.IsSnapshotPath("/x/chat_history.jsonl") {
		t.Fatal("jsonl is not a snapshot")
	}
	if (Source{Name: "claude"}).IsSnapshotPath("/x/prompt_context.json") {
		t.Fatal("claude must not snapshot grok extras")
	}
}

func mustWrite(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}
