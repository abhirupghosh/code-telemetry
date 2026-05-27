package daemon

import (
	"testing"

	"github.com/abhirupghosh/code-telemetry/internal/config"
)

// fileList flattens the Files slice across both sources so tests can
// assert on the union without caring which source owns which extra.
func fileList(cfg *config.Config) []string {
	srcs := buildSources(cfg)
	var out []string
	for _, s := range srcs {
		out = append(out, s.Files...)
	}
	return out
}

func TestBuildSources_DefaultsIncludeAllExtras(t *testing.T) {
	cfg := &config.Config{
		ClaudeRoot: "/c",
		CodexRoot:  "/x",
		ExtraSources: config.ExtraSourcesConfig{
			ClaudeHistoryPath:     "/h/claude/history.jsonl",
			CodexHistoryPath:      "/h/codex/history.jsonl",
			CodexSessionIndexPath: "/h/codex/session_index.jsonl",
		},
	}
	got := fileList(cfg)
	if len(got) != 3 {
		t.Fatalf("expected 3 extras, got %d: %v", len(got), got)
	}
}

func TestBuildSources_DisabledSkipsAllExtras(t *testing.T) {
	cfg := &config.Config{
		ClaudeRoot: "/c",
		CodexRoot:  "/x",
		ExtraSources: config.ExtraSourcesConfig{
			ClaudeHistoryPath:     "/h/claude/history.jsonl",
			CodexHistoryPath:      "/h/codex/history.jsonl",
			CodexSessionIndexPath: "/h/codex/session_index.jsonl",
			Disabled:              true,
		},
	}
	got := fileList(cfg)
	if len(got) != 0 {
		t.Fatalf("Disabled=true must skip all extras, got %v", got)
	}
	// Roots stay intact even when extras are disabled.
	srcs := buildSources(cfg)
	if srcs[0].Root != "/c" || srcs[1].Root != "/x" {
		t.Fatalf("Disabled must not affect roots: %+v", srcs)
	}
}

func TestBuildSources_EmptyPathSkipsThatSource(t *testing.T) {
	cfg := &config.Config{
		ClaudeRoot: "/c",
		CodexRoot:  "/x",
		ExtraSources: config.ExtraSourcesConfig{
			ClaudeHistoryPath:     "", // skipped
			CodexHistoryPath:      "/h/codex/history.jsonl",
			CodexSessionIndexPath: "",
		},
	}
	got := fileList(cfg)
	if len(got) != 1 || got[0] != "/h/codex/history.jsonl" {
		t.Fatalf("expected only codex history file, got %v", got)
	}
}

func TestBuildSources_PathOverrideRespectsCustomLocation(t *testing.T) {
	cfg := &config.Config{
		ClaudeRoot: "/c",
		CodexRoot:  "/x",
		ExtraSources: config.ExtraSourcesConfig{
			ClaudeHistoryPath: "/tmp/test-only/claude.jsonl",
			CodexHistoryPath:  "/tmp/test-only/codex.jsonl",
		},
	}
	srcs := buildSources(cfg)
	if len(srcs[0].Files) != 1 || srcs[0].Files[0] != "/tmp/test-only/claude.jsonl" {
		t.Fatalf("claude override missing: %+v", srcs[0].Files)
	}
	if len(srcs[1].Files) != 1 || srcs[1].Files[0] != "/tmp/test-only/codex.jsonl" {
		t.Fatalf("codex override missing: %+v", srcs[1].Files)
	}
}
