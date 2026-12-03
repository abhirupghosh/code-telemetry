package parser

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// epoch is the sentinel every one of these tests exists to keep out of
// the event stream: 1,404,607 of 13.4M events in one real dataset were
// pinned to it (grok 1,353,965 / claude 54,302 / codex 6,487).
var epoch = time.Unix(0, 0).UTC()

// -----------------------------------------------------------------------
// Grok `ts`
// -----------------------------------------------------------------------

// Every line of ~/.grok/sessions/<cwd>/<id>/events.jsonl carries its
// timestamp under `ts`, which the key list did not include — so all of
// them landed on the epoch.
func TestParseGrok_TsKeyIsParsed(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		line string
		want time.Time
	}{
		{
			name: "rfc3339nano",
			line: `{"ts":"2026-08-15T18:48:39.761Z","type":"phase_changed","phase":"streaming_text"}`,
			want: time.Date(2026, 8, 15, 18, 48, 39, 761000000, time.UTC),
		},
		{
			name: "rfc3339 plain",
			line: `{"ts":"2026-08-15T18:48:39Z","type":"first_token"}`,
			want: time.Date(2026, 8, 15, 18, 48, 39, 0, time.UTC),
		},
		{
			name: "rfc3339 with offset",
			line: `{"ts":"2026-08-15T20:48:39+02:00","type":"tool_started","tool_name":"read_file"}`,
			want: time.Date(2026, 8, 15, 18, 48, 39, 0, time.UTC),
		},
		{
			name: "nanosecond precision",
			line: `{"ts":"2026-08-28T04:28:31.943044458Z","type":"turn_started"}`,
			want: time.Date(2026, 8, 28, 4, 28, 31, 943044458, time.UTC),
		},
		{
			name: "numeric millis",
			line: `{"ts":1778652078288,"type":"phase_changed","phase":"streaming_text"}`,
			want: time.UnixMilli(1778652078288).UTC(),
		},
		{
			name: "numeric seconds (updates.jsonl shape)",
			line: `{"timestamp":1787880078,"method":"session/update","params":{}}`,
			want: time.Unix(1787880078, 0).UTC(),
		},
		{
			name: "summary.json created_at",
			line: `{"info":{"id":"s"},"git_remotes":["https://github.com/o/r.git"],"created_at":"2026-09-16T14:51:44.379193664Z"}`,
			want: time.Date(2026, 9, 16, 14, 51, 44, 379193664, time.UTC),
		},
		{
			name: "subagent meta.json started_at",
			line: `{"parent_session_id":"p","child_session_id":"c","started_at":"2026-08-28T04:28:31.943044458Z"}`,
			want: time.Date(2026, 8, 28, 4, 28, 31, 943044458, time.UTC),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			events, errs := Parse(ToolGrok, "grok-sess", []byte(tc.line+"\n"))
			if len(errs) != 0 {
				t.Fatalf("unexpected errors: %+v", errs)
			}
			if len(events) != 1 {
				t.Fatalf("want 1 event, got %d", len(events))
			}
			if !events[0].OccurredAt.Equal(tc.want) {
				t.Errorf("OccurredAt = %v, want %v", events[0].OccurredAt, tc.want)
			}
			if events[0].OccurredAt.Equal(epoch) {
				t.Errorf("event pinned to the unix epoch")
			}
		})
	}
}

// `ts` must win over the older keys when a line somehow carries both.
func TestParseGrok_TsTakesPrecedence(t *testing.T) {
	t.Parallel()
	line := `{"ts":"2026-08-15T18:48:39Z","timestamp":"2020-01-01T00:00:00Z","type":"phase_changed"}` + "\n"
	events, _ := Parse(ToolGrok, "s", []byte(line))
	want := time.Date(2026, 8, 15, 18, 48, 39, 0, time.UTC)
	if len(events) != 1 || !events[0].OccurredAt.Equal(want) {
		t.Fatalf("OccurredAt = %v, want %v", events[0].OccurredAt, want)
	}
}

// -----------------------------------------------------------------------
// carry-forward
// -----------------------------------------------------------------------

// Claude subagent lifecycle rows carry no timestamp at all. They must
// inherit the last timestamp seen earlier in the chunk, not the epoch.
func TestParseClaude_CarriesLastTimestampForward(t *testing.T) {
	t.Parallel()
	chunk := strings.Join([]string{
		`{"type":"user","uuid":"u1","sessionId":"s","timestamp":"2026-08-15T18:48:39Z","message":{}}`,
		`{"type":"started","agentId":"explore-1","key":"v2:abc"}`,
		`{"type":"assistant","uuid":"u2","sessionId":"s","timestamp":"2026-08-15T18:48:45Z","message":{}}`,
	}, "\n") + "\n"
	events, errs := Parse(ToolClaude, "s", []byte(chunk))
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %+v", errs)
	}
	if len(events) != 3 {
		t.Fatalf("want 3 events, got %d", len(events))
	}
	want := time.Date(2026, 8, 15, 18, 48, 39, 0, time.UTC)
	if !events[1].OccurredAt.Equal(want) {
		t.Errorf("carried OccurredAt = %v, want %v (previous line)", events[1].OccurredAt, want)
	}
}

// A chunk that opens with untimestamped lines has nothing behind it, so
// the first timestamp that follows is borrowed instead.
func TestParseClaude_LeadingGapBorrowsFollowingTimestamp(t *testing.T) {
	t.Parallel()
	chunk := strings.Join([]string{
		`{"type":"started","agentId":"explore-1","key":"v2:abc"}`,
		`{"type":"permission-mode","mode":"acceptEdits"}`,
		`{"type":"user","uuid":"u1","sessionId":"s","timestamp":"2026-08-15T18:48:39Z","message":{}}`,
		`{"type":"assistant","uuid":"u2","sessionId":"s","timestamp":"2026-08-15T18:49:00Z","message":{}}`,
	}, "\n") + "\n"
	events, _ := Parse(ToolClaude, "s", []byte(chunk))
	if len(events) != 4 {
		t.Fatalf("want 4 events, got %d", len(events))
	}
	want := time.Date(2026, 8, 15, 18, 48, 39, 0, time.UTC)
	for i := 0; i < 2; i++ {
		if !events[i].OccurredAt.Equal(want) {
			t.Errorf("event[%d].OccurredAt = %v, want %v (first following timestamp)", i, events[i].OccurredAt, want)
		}
	}
}

// Codex thread_spawn_edge / untimestamped response_item rows.
func TestParseCodex_CarriesTimestampsForward(t *testing.T) {
	t.Parallel()
	chunk := strings.Join([]string{
		`{"type":"thread_spawn_edge","payload":{"id":"c1","parent_thread_id":"p1"}}`,
		`{"type":"event_msg","timestamp":"2026-08-15T18:48:33Z","payload":{"type":"user_message","text":"hi"}}`,
		`{"type":"response_item","payload":{"type":"function_call_output","output":"ok"}}`,
		`{"type":"event_msg","timestamp":"2026-08-15T18:48:38Z","payload":{"type":"agent_message"}}`,
	}, "\n") + "\n"
	events, errs := Parse(ToolCodex, "codex-sess", []byte(chunk))
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %+v", errs)
	}
	if len(events) != 4 {
		t.Fatalf("want 4 events, got %d", len(events))
	}
	first := time.Date(2026, 8, 15, 18, 48, 33, 0, time.UTC)
	if !events[0].OccurredAt.Equal(first) {
		t.Errorf("leading gap = %v, want %v (borrowed forwards)", events[0].OccurredAt, first)
	}
	if !events[2].OccurredAt.Equal(first) {
		t.Errorf("mid-chunk gap = %v, want %v (carried from previous line)", events[2].OccurredAt, first)
	}
}

// Nothing to carry: a chunk with no timestamps anywhere (Grok's
// chat_history.jsonl has none on any line) keeps the epoch sentinel
// rather than inventing a time.
func TestParse_NoTimestampInChunkKeepsEpoch(t *testing.T) {
	t.Parallel()
	chunk := strings.Join([]string{
		`{"type":"system","content":"You are Grok 4.6 released by xAI."}`,
		`{"type":"user","content":[{"type":"text","text":"hi"}]}`,
	}, "\n") + "\n"
	events, errs := Parse(ToolGrok, "grok-sess", []byte(chunk))
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %+v", errs)
	}
	if len(events) != 2 {
		t.Fatalf("want 2 events, got %d", len(events))
	}
	for i, e := range events {
		if !e.OccurredAt.Equal(epoch) {
			t.Errorf("event[%d].OccurredAt = %v, want the epoch sentinel", i, e.OccurredAt)
		}
	}
}

// A zero numeric timestamp is the epoch sentinel in disguise — treat it
// as missing so carry-forward applies.
func TestParseGrok_ZeroNumericTimestampCarriesForward(t *testing.T) {
	t.Parallel()
	chunk := strings.Join([]string{
		`{"ts":"2026-08-15T18:48:39Z","type":"phase_changed"}`,
		`{"ts":0,"type":"first_token"}`,
	}, "\n") + "\n"
	events, _ := Parse(ToolGrok, "s", []byte(chunk))
	want := time.Date(2026, 8, 15, 18, 48, 39, 0, time.UTC)
	if len(events) != 2 || !events[1].OccurredAt.Equal(want) {
		t.Fatalf("OccurredAt = %v, want %v", events[1].OccurredAt, want)
	}
}

// -----------------------------------------------------------------------
// idempotency-key contract
// -----------------------------------------------------------------------

// The key formula is frozen (migration 053). Carry-forward changes the
// occurred_at that feeds it, so this locks down that a resolved line
// hashes exactly as MakeIdempotencyKey(…, carried_ts, …) would — no
// separate "carried" marker sneaks into the hash.
func TestCarryForward_KeyUsesResolvedTimestamp(t *testing.T) {
	t.Parallel()
	gap := `{"type":"started","agentId":"explore-1","key":"v2:abc"}`
	chunk := strings.Join([]string{
		`{"type":"user","uuid":"u1","sessionId":"s","timestamp":"2026-08-15T18:48:39Z","message":{}}`,
		gap,
	}, "\n") + "\n"
	events, _ := Parse(ToolClaude, "s", []byte(chunk))
	if len(events) != 2 {
		t.Fatalf("want 2 events, got %d", len(events))
	}
	carried := time.Date(2026, 8, 15, 18, 48, 39, 0, time.UTC)
	want := MakeIdempotencyKey("s", events[1].Type, carried, hashLine([]byte(gap)))
	if events[1].IdempotencyKey != want {
		t.Errorf("IdempotencyKey = %s, want %s", events[1].IdempotencyKey, want)
	}
}

// -----------------------------------------------------------------------
// fixture regression
// -----------------------------------------------------------------------

// Whole-file guard: for every sample transcript under testdata/, if ANY
// line in the file carries a timestamp then NO event parsed from that
// file may come out on the epoch. This is the invariant the prod bug
// violated across all three harnesses.
func TestFixtures_NoEpochWhenFileCarriesAnyTimestamp(t *testing.T) {
	t.Parallel()
	fixtures := []struct {
		file string
		tool Tool
	}{
		{"grok_events.jsonl", ToolGrok},
		{"claude_session.jsonl", ToolClaude},
		{"codex_rollout.jsonl", ToolCodex},
	}
	for _, fx := range fixtures {
		t.Run(fx.file, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join("testdata", fx.file)
			chunk, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read fixture: %v", err)
			}
			events, errs := Parse(fx.tool, "fixture-session", chunk)
			if len(errs) != 0 {
				t.Fatalf("unexpected parse errors: %+v", errs)
			}
			if len(events) == 0 {
				t.Fatalf("fixture produced no events")
			}
			anyTimestamped := false
			for _, e := range events {
				if !e.OccurredAt.Equal(epoch) {
					anyTimestamped = true
					break
				}
			}
			if !anyTimestamped {
				t.Fatalf("fixture %s has no timestamped line — it cannot guard the invariant", fx.file)
			}
			for i, e := range events {
				if e.OccurredAt.Equal(epoch) || e.OccurredAt.IsZero() {
					t.Errorf("event[%d] (%s) in %s is at the epoch: payload=%s",
						i, e.Type, fx.file, truncate(e.Payload, 160))
				}
				if e.IdempotencyKey == "" {
					t.Errorf("event[%d] in %s missing idempotency_key", i, fx.file)
				}
			}
		})
	}
}
