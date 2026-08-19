package parser

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// -----------------------------------------------------------------------
// Claude
// -----------------------------------------------------------------------

func TestParseClaude_MapsCanonicalTypes(t *testing.T) {
	t.Parallel()
	// Mirrors the real JSONL shape observed under ~/.claude/projects/.
	// Each line targets one branch of the mapping table.
	chunk := strings.Join([]string{
		`{"type":"user","uuid":"u1","sessionId":"sess-abc","timestamp":"2026-05-30T12:00:00.000Z","message":{"role":"user","content":"hi"}}`,
		`{"type":"assistant","uuid":"u2","sessionId":"sess-abc","timestamp":"2026-05-30T12:00:01.000Z","message":{"role":"assistant","content":[{"type":"text","text":"hello"}]}}`,
		`{"type":"system","uuid":"u3","sessionId":"sess-abc","timestamp":"2026-05-30T12:00:02.000Z","content":"system note","subtype":"info"}`,
		`{"type":"attachment","uuid":"u4","sessionId":"sess-abc","timestamp":"2026-05-30T12:00:03.000Z","attachment":{"type":"hook_success","stdout":"ok"}}`,
		`{"type":"attachment","uuid":"u5","sessionId":"sess-abc","timestamp":"2026-05-30T12:00:04.000Z","attachment":{"type":"task_reminder","itemCount":3}}`,
		`{"type":"attachment","uuid":"u6","sessionId":"sess-abc","timestamp":"2026-05-30T12:00:04.500Z","cwd":"/repo/apps/api","attachment":{"type":"nested_memory","path":"/repo/apps/api/CLAUDE.md"}}`,
		`{"type":"file-history-snapshot","messageId":"m1","snapshot":{}}`,
		`{"type":"bridge-session","sessionId":"sess-abc","bridgeSessionId":"x","lastSequenceNum":1}`,
		`{"type":"ai-title","sessionId":"sess-abc","aiTitle":"foo"}`,
		`{"type":"queue-operation","sessionId":"sess-abc","timestamp":"2026-05-30T12:00:05.000Z","operation":"queue","content":"x"}`,
		`{"type":"last-prompt","sessionId":"sess-abc","leafUuid":"u1"}`,
	}, "\n") + "\n"

	events, errs := Parse(ToolClaude, "sess-abc", []byte(chunk))
	if len(errs) != 0 {
		t.Fatalf("unexpected parse errors: %+v", errs)
	}
	want := []EventType{
		EventUserMessage,
		EventAssistantMessage,
		EventSystemMessage,
		EventHookEvent,
		EventPlanUpdate,
		EventAttachment,
		EventRaw,
		EventRaw,
		EventRaw,
		EventRaw,
		EventRaw,
	}
	if len(events) != len(want) {
		t.Fatalf("event count = %d, want %d (events: %+v)", len(events), len(want), events)
	}
	for i, e := range events {
		if e.Type != want[i] {
			t.Errorf("event[%d].Type = %s, want %s", i, e.Type, want[i])
		}
		if e.ExternalSessionID != "sess-abc" {
			t.Errorf("event[%d].ExternalSessionID = %s", i, e.ExternalSessionID)
		}
		if e.Tool != ToolClaude {
			t.Errorf("event[%d].Tool = %s", i, e.Tool)
		}
		if e.IdempotencyKey == "" {
			t.Errorf("event[%d] missing idempotency_key", i)
		}
		if len(e.Payload) == 0 {
			t.Errorf("event[%d] empty payload", i)
		}
		// payload must round-trip as JSON
		var any map[string]any
		if err := json.Unmarshal(e.Payload, &any); err != nil {
			t.Errorf("event[%d] payload not valid JSON: %v", i, err)
		}
	}
}

func TestParseClaude_FallsBackToSessionIDWhenMissing(t *testing.T) {
	t.Parallel()
	chunk := `{"type":"user","uuid":"u1","timestamp":"2026-05-30T12:00:00Z","message":{"role":"user","content":"hi"}}` + "\n"
	events, _ := Parse(ToolClaude, "fallback-session", []byte(chunk))
	if len(events) != 1 {
		t.Fatalf("want 1 event, got %d", len(events))
	}
	if events[0].ExternalSessionID != "fallback-session" {
		t.Errorf("ExternalSessionID = %s, want fallback-session", events[0].ExternalSessionID)
	}
}

func TestParseClaude_DropsBadJSONButContinues(t *testing.T) {
	t.Parallel()
	chunk := strings.Join([]string{
		`{"type":"user","uuid":"u1","sessionId":"s","timestamp":"2026-05-30T12:00:00Z","message":{}}`,
		`this is not json`,
		`{"type":"assistant","uuid":"u2","sessionId":"s","timestamp":"2026-05-30T12:00:01Z","message":{}}`,
	}, "\n") + "\n"
	events, errs := Parse(ToolClaude, "s", []byte(chunk))
	if len(events) != 2 {
		t.Fatalf("expected 2 good events (bad line dropped), got %d", len(events))
	}
	if len(errs) != 1 {
		t.Errorf("expected 1 parse error, got %d: %+v", len(errs), errs)
	}
}

func TestParseClaude_BadTimestampStillKept(t *testing.T) {
	t.Parallel()
	chunk := `{"type":"user","uuid":"u","sessionId":"s","timestamp":"yesterday","message":{}}` + "\n"
	events, errs := Parse(ToolClaude, "s", []byte(chunk))
	if len(errs) != 0 {
		t.Fatalf("keep-all must not error a bad timestamp: %+v", errs)
	}
	if len(events) != 1 {
		t.Fatalf("want 1 kept event, got %d", len(events))
	}
}

// History-file shape (~/.claude/history.jsonl). Each row is
// {display, pastedContents, project, sessionId, timestamp:int (unix-ms)}
// with NO top-level "type" field. The daemon tails this file alongside
// the per-session JSONL, so the parser must tolerate it gracefully —
// skip every row without surfacing parse errors.
func TestParseClaude_HistoryFileShapeIsSkippedWithoutErrors(t *testing.T) {
	t.Parallel()
	chunk := strings.Join([]string{
		`{"display":"hi","pastedContents":{},"project":"-home-user","sessionId":"s","timestamp":1778652078288}`,
		`{"display":"bye","pastedContents":{},"project":"-home-user","sessionId":"s","timestamp":1778652098334}`,
	}, "\n") + "\n"
	events, errs := Parse(ToolClaude, "history", []byte(chunk))
	if len(errs) != 0 {
		t.Errorf("history rows should not produce parse errors, got %d: %+v", len(errs), errs)
	}
	if len(events) != 2 {
		t.Fatalf("keep-all ships history rows as raw_event, got %d", len(events))
	}
	if events[0].Type != EventRaw {
		t.Errorf("history type = %s, want raw_event", events[0].Type)
	}
}

// Numeric timestamps should still be honoured for typed events — in
// practice this happens when an old transcript was written by a Claude
// build that used unix-millis. Belt-and-braces test against
// parseClaudeTimestamp's int branch.
func TestParseClaude_NumericTimestampIsAccepted(t *testing.T) {
	t.Parallel()
	chunk := `{"type":"user","uuid":"u1","sessionId":"s","timestamp":1778652078288,"message":{"role":"user","content":"hi"}}` + "\n"
	events, errs := Parse(ToolClaude, "s", []byte(chunk))
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %+v", errs)
	}
	if len(events) != 1 {
		t.Fatalf("want 1 event, got %d", len(events))
	}
	want := time.UnixMilli(1778652078288).UTC()
	if !events[0].OccurredAt.Equal(want) {
		t.Errorf("OccurredAt = %v, want %v", events[0].OccurredAt, want)
	}
}

// -----------------------------------------------------------------------
// Codex
// -----------------------------------------------------------------------

func TestParseCodex_MapsCanonicalTypes(t *testing.T) {
	t.Parallel()
	chunk := strings.Join([]string{
		`{"type":"event_msg","timestamp":"2026-05-25T15:24:33Z","payload":{"type":"user_message","text":"hi"}}`,
		`{"type":"event_msg","timestamp":"2026-05-25T15:24:34Z","payload":{"type":"agent_message","text":"hello"}}`,
		`{"type":"response_item","timestamp":"2026-05-25T15:24:35Z","payload":{"type":"function_call","name":"shell","arguments":"{}"}}`,
		`{"type":"response_item","timestamp":"2026-05-25T15:24:36Z","payload":{"type":"function_call_output","output":"ok"}}`,
		`{"type":"response_item","timestamp":"2026-05-25T15:24:37Z","payload":{"type":"message","role":"user","content":[]}}`,
		`{"type":"response_item","timestamp":"2026-05-25T15:24:38Z","payload":{"type":"message","role":"assistant","content":[]}}`,
		`{"type":"session_meta","timestamp":"2026-05-25T15:24:32Z","payload":{}}`,
		`{"type":"turn_context","timestamp":"2026-05-25T15:24:32Z","payload":{}}`,
		`{"type":"event_msg","timestamp":"2026-05-25T15:24:39Z","payload":{"type":"token_count","total":1234}}`,
		`{"type":"event_msg","timestamp":"2026-05-25T15:24:40Z","payload":{"type":"task_complete"}}`,
		`{"type":"response_item","timestamp":"2026-05-25T15:24:41Z","payload":{"type":"reasoning","text":"..."}}`,
	}, "\n") + "\n"

	events, errs := Parse(ToolCodex, "codex-sess-1", []byte(chunk))
	if len(errs) != 0 {
		t.Fatalf("unexpected parse errors: %+v", errs)
	}
	want := []EventType{
		EventUserMessage,
		EventAssistantMessage,
		EventToolCall,
		EventToolResult,
		EventUserMessage,
		EventAssistantMessage,
		EventSessionMeta,
		EventTurnContext,
		EventTokenUsage,
		EventEventMsg,
		EventReasoning,
	}
	if len(events) != len(want) {
		t.Fatalf("event count = %d, want %d (events: %+v)", len(events), len(want), events)
	}
	for i, e := range events {
		if e.Type != want[i] {
			t.Errorf("event[%d].Type = %s, want %s", i, e.Type, want[i])
		}
		if e.Tool != ToolCodex {
			t.Errorf("event[%d].Tool = %s, want codex", i, e.Tool)
		}
		if e.ExternalSessionID != "codex-sess-1" {
			t.Errorf("event[%d].ExternalSessionID = %s", i, e.ExternalSessionID)
		}
		if e.IdempotencyKey == "" {
			t.Errorf("event[%d] missing idempotency_key", i)
		}
	}
}

func TestParseClaude_UsesPathSessionNotFamily(t *testing.T) {
	t.Parallel()
	chunk := `{"type":"user","uuid":"u1","sessionId":"parent-family","isSidechain":true,"agentId":"explore-1","timestamp":"2026-05-30T12:00:00Z","message":{"role":"user","content":"hi"}}` + "\n"
	events, _ := Parse(ToolClaude, "explore-1", []byte(chunk))
	if len(events) != 1 {
		t.Fatalf("want 1 event, got %d", len(events))
	}
	if events[0].ExternalSessionID != "explore-1" {
		t.Errorf("ExternalSessionID = %s, want path-derived explore-1", events[0].ExternalSessionID)
	}
}

func TestParseGrok_MapsUserAndTools(t *testing.T) {
	t.Parallel()
	chunk := strings.Join([]string{
		`{"type":"user","content":"hello"}`,
		`{"type":"assistant","content":"hi"}`,
		`{"type":"tool_started","tool_name":"read_file"}`,
		`{"type":"phase_changed","detail":"Inventory"}`,
	}, "\n") + "\n"
	events, errs := Parse(ToolGrok, "grok-sess", []byte(chunk))
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %+v", errs)
	}
	if len(events) != 4 {
		t.Fatalf("want 4 events, got %d", len(events))
	}
	if events[0].Type != EventUserMessage || events[0].Tool != ToolGrok {
		t.Errorf("event0 = %s/%s", events[0].Tool, events[0].Type)
	}
	if events[2].Type != EventToolCall {
		t.Errorf("tool_started mapped to %s", events[2].Type)
	}
}

func TestParseGrok_SidecarsAndHunks(t *testing.T) {
	t.Parallel()
	summary := `{"info":{"id":"019ff7c0-96be-71a1-bb28-25805976afc0"},"git_remotes":["https://github.com/abhirupghosh/neura.git"],"session_kind":"subagent"}`
	hunk := `{"hunkId":"h1","filePath":"/repo/src/foo.ts","eventType":"added","sessionId":"s","agentId":"a"}`
	childMeta := `{"parent_session_id":"parent","child_session_id":"child","subagent_type":"explore"}`
	toolResult := `{"type":"tool_result","tool_call_id":"c1","content":"ok"}`
	chunk := strings.Join([]string{summary, hunk, childMeta, toolResult}, "\n") + "\n"
	events, errs := Parse(ToolGrok, "child", []byte(chunk))
	if len(errs) != 0 {
		t.Fatalf("errs: %+v", errs)
	}
	if len(events) != 4 {
		t.Fatalf("got %d events", len(events))
	}
	if events[0].Type != EventSessionMeta {
		t.Errorf("summary → %s", events[0].Type)
	}
	if events[1].Type != EventPatchApply {
		t.Errorf("hunk → %s", events[1].Type)
	}
	if events[2].Type != EventSessionMeta {
		t.Errorf("child meta → %s", events[2].Type)
	}
	if events[3].Type != EventToolResult {
		t.Errorf("tool_result → %s", events[3].Type)
	}
}

func TestParseClaude_SidecarMetaAndWorkflow(t *testing.T) {
	t.Parallel()
	meta := `{"agentType":"general-purpose","parentAgentId":"agreptile-frontend","spawnDepth":1,"description":"review"}`
	wf := `{"runId":"wf_83151ccc-357","workflowName":"p3","status":"completed","workflowProgress":[]}`
	events, errs := Parse(ToolClaude, "agreptile-frontend", []byte(meta+"\n"+wf+"\n"))
	if len(errs) != 0 {
		t.Fatalf("errs: %+v", errs)
	}
	if len(events) != 2 {
		t.Fatalf("got %d", len(events))
	}
	if events[0].Type != EventSessionMeta {
		t.Errorf("meta → %s", events[0].Type)
	}
	if events[1].Type != EventWorkflowStarted {
		t.Errorf("wf → %s", events[1].Type)
	}
}

func TestParseCodex_PatchApplyEnd(t *testing.T) {
	t.Parallel()
	chunk := `{"type":"event_msg","timestamp":"2026-07-16T08:54:28Z","payload":{"type":"patch_apply_end","changes":{"/tmp/a.ts":{"type":"add"}}}}` + "\n"
	events, _ := Parse(ToolCodex, "c", []byte(chunk))
	if len(events) != 1 || events[0].Type != EventPatchApply {
		t.Fatalf("got %+v", events)
	}
}

func TestParse_SingleJSONObjectNoNewline(t *testing.T) {
	t.Parallel()
	events, errs := Parse(ToolGrok, "s", []byte(`{"info":{"id":"s"},"git_remotes":["https://github.com/o/r.git"]}`))
	if len(errs) != 0 || len(events) != 1 || events[0].Type != EventSessionMeta {
		t.Fatalf("events=%+v errs=%+v", events, errs)
	}
}

func TestParseCodex_BadJSONIsLoggedNotFatal(t *testing.T) {
	t.Parallel()
	chunk := strings.Join([]string{
		`{"type":"event_msg","timestamp":"2026-05-25T15:24:33Z","payload":{"type":"user_message"}}`,
		`{ malformed`,
		`{"type":"event_msg","timestamp":"2026-05-25T15:24:34Z","payload":{"type":"agent_message"}}`,
	}, "\n") + "\n"
	events, errs := Parse(ToolCodex, "s", []byte(chunk))
	if len(events) != 2 {
		t.Fatalf("want 2 events, got %d", len(events))
	}
	if len(errs) != 1 {
		t.Errorf("want 1 parse error, got %d", len(errs))
	}
}

func TestStatMemoryFile_MarkdownAndSqlite(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	md := filepath.Join(dir, "MEMORY.md")
	if err := os.WriteFile(md, []byte("# prefs\nalways open PRs\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ev, err := StatMemoryFile(ToolGrok, "memory:global", md, "MEMORY.md", "global", "index", "global", 24, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	if ev.Type != EventSessionMeta || ev.ExternalSessionID != "memory:global" {
		t.Fatalf("got %+v", ev)
	}
	var payload map[string]any
	if err := json.Unmarshal(ev.Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if payload["kind"] != "memory_file" || payload["rel"] != "MEMORY.md" {
		t.Fatalf("payload=%v", payload)
	}
	if payload["store"] != "markdown" {
		t.Fatalf("store=%v", payload["store"])
	}
	if payload["role"] != "index" {
		t.Fatalf("role=%v", payload["role"])
	}
	content, _ := payload["content"].(string)
	if !strings.Contains(content, "always open PRs") {
		t.Fatalf("expected body for audit, got %q", content)
	}

	store := filepath.Join(dir, "memories_1.sqlite")
	if err := os.WriteFile(store, []byte("not-sql"), 0o600); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(store)
	if err != nil {
		t.Fatal(err)
	}
	ev2, err := StatMemoryFile(ToolCodex, "memory:store", store, "memories_1.sqlite", "store", "store", "global", st.Size(), st.ModTime().UnixNano(), true)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(ev2.Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if payload["store"] != "sqlite" {
		t.Fatalf("sqlite store=%v", payload["store"])
	}
}

func TestParseGrok_PromptContextAgentsMdIsSessionMeta(t *testing.T) {
	t.Parallel()
	chunk := `{"version":1,"working_directory":"/repo","agents_md_files":[{"file_name":"CLAUDE.md","file_path":"/repo/CLAUDE.md","content":"# Neura"}]}` + "\n"
	events, errs := Parse(ToolGrok, "grok-sess", []byte(chunk))
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %+v", errs)
	}
	if len(events) != 1 || events[0].Type != EventSessionMeta {
		t.Fatalf("got %+v", events)
	}
}

func TestParseCodex_WorldStateIsSessionMeta(t *testing.T) {
	t.Parallel()
	chunk := `{"type":"world_state","timestamp":"2026-05-25T15:24:32Z","payload":{"state":{"agents_md":{"directory":"/repo","text":"# CLAUDE.md"}}}}` + "\n"
	events, errs := Parse(ToolCodex, "c", []byte(chunk))
	if len(errs) != 0 {
		t.Fatalf("errs: %+v", errs)
	}
	if len(events) != 1 || events[0].Type != EventSessionMeta {
		t.Fatalf("got %+v", events)
	}
}

// -----------------------------------------------------------------------
// Idempotency key
// -----------------------------------------------------------------------

func TestMakeIdempotencyKey_IsStableAcrossReplays(t *testing.T) {
	t.Parallel()
	ts := time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC)
	k1 := MakeIdempotencyKey("sess", EventUserMessage, ts, "uuid-1")
	k2 := MakeIdempotencyKey("sess", EventUserMessage, ts, "uuid-1")
	if k1 != k2 {
		t.Errorf("same inputs produced different keys: %s vs %s", k1, k2)
	}
}

func TestMakeIdempotencyKey_VariesWithEachInput(t *testing.T) {
	t.Parallel()
	ts := time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC)
	base := MakeIdempotencyKey("sess", EventUserMessage, ts, "uuid-1")
	if got := MakeIdempotencyKey("other", EventUserMessage, ts, "uuid-1"); got == base {
		t.Error("session change did not change key")
	}
	if got := MakeIdempotencyKey("sess", EventAssistantMessage, ts, "uuid-1"); got == base {
		t.Error("type change did not change key")
	}
	if got := MakeIdempotencyKey("sess", EventUserMessage, ts.Add(time.Second), "uuid-1"); got == base {
		t.Error("timestamp change did not change key")
	}
	if got := MakeIdempotencyKey("sess", EventUserMessage, ts, "uuid-2"); got == base {
		t.Error("intrinsic_id change did not change key")
	}
}

func TestParse_UnknownTool(t *testing.T) {
	t.Parallel()
	events, errs := Parse(Tool("conductor"), "s", []byte("{}"))
	if len(events) != 0 {
		t.Errorf("expected no events for unknown tool, got %d", len(events))
	}
	if len(errs) != 1 {
		t.Errorf("expected 1 error for unknown tool, got %d", len(errs))
	}
}

// ParseError.IsScannerError is load-bearing: shipRange uses it to decide
// whether the JSONL window is safe to ack. A false negative here would
// silently advance the daemon's file offset past a too-long line,
// dropping it permanently. Lock the discrimination down with a table
// test so a future contributor doesn't accidentally widen the prefix.
func TestParseError_IsScannerError(t *testing.T) {
	t.Parallel()
	cases := []struct {
		reason string
		want   bool
	}{
		{"scanner: bufio.Scanner: token too long", true},
		{"scanner: any other tail", true},
		{"json: unexpected end of input", false},
		{"timestamp: empty timestamp", false},
		{"unknown tool", false},
		{"", false},
	}
	for _, tc := range cases {
		got := ParseError{Reason: tc.reason}.IsScannerError()
		if got != tc.want {
			t.Errorf("IsScannerError(%q) = %v, want %v", tc.reason, got, tc.want)
		}
	}
}
