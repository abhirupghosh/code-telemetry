// Package parser turns Claude Code + Codex CLI JSONL bytes into the
// canonical EventUpload shape Neura's POST /api/telemetry/events
// endpoint expects.
//
// Scope is deliberately narrow:
//
//   - Map each JSONL line to ONE of Neura's 12 enum event types when
//     the mapping is unambiguous; skip lines whose top-level type
//     isn't part of the ingestion contract (heartbeats, snapshots,
//     reasoning traces, …) so the server's CHECK constraint never sees
//     a bogus value.
//   - Preserve the entire JSONL line verbatim as `payload` so
//     server-side derivation (tool_name extraction, semantic
//     categorisation, MCP parsing, attachment classification, …) can
//     run against canonical bytes rather than a lossy daemon
//     projection.
//   - Compute a stable `idempotency_key` per
//     `sha256(external_session_id : type : occurred_at_rfc3339 :
//     intrinsic_id)` so a daemon restart that re-ships the same line
//     is a no-op on the server.
//
// What this file intentionally does NOT do:
//
//   - It does NOT extract semantic fields (tool_name, cwd, semantic
//     category, synthetic-user detection, attachment subtype, MCP
//     resource name, inject-vs-read). Those derivations belong
//     server-side reading telemetry_events.payload jsonb —
//     duplicating them in Go would fork the analytics pipeline.
//   - It does NOT validate timestamps or rewrite payloads. Garbage in
//     stays garbage in until server-side validation lands.
//
// Harness-format changes land in four places, not in the watcher:
//
//  1. sources.Source.ExtraBasenames — new on-disk sidecar file
//  2. sources.Source.ExtraRoots / MemoryDirNames — generated memory trees
//  3. parseClaude / parseCodex / classifyGrokLine — new JSONL type
//  4. Neura extractors (_from_claude / _from_codex / _from_grok)
package parser

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// Event types the Neura schema CHECK constraint accepts. These are the
// only `type` values the server will store. Kept as a typed string so
// it's hard to fat-finger one of them.
type EventType string

const (
	EventUserMessage          EventType = "user_message"
	EventAssistantMessage     EventType = "assistant_message"
	EventSystemMessage        EventType = "system_message"
	EventToolCall             EventType = "tool_call"
	EventToolResult           EventType = "tool_result"
	EventSubagentSpawn        EventType = "subagent_spawn"
	EventPermissionModeChange EventType = "permission_mode_change"
	EventPlanUpdate           EventType = "plan_update"
	EventInterruption         EventType = "interruption"
	EventAgentQuestion        EventType = "agent_question"
	EventHookEvent            EventType = "hook_event"
	EventToolDenial           EventType = "tool_denial"
	EventSessionMeta          EventType = "session_meta"
	EventTurnContext          EventType = "turn_context"
	EventTokenUsage           EventType = "token_usage"
	EventReasoning            EventType = "reasoning"
	EventAttachment           EventType = "attachment"
	EventResponseItem         EventType = "response_item"
	EventEventMsg             EventType = "event_msg"
	EventRaw                  EventType = "raw_event"
	EventWorkflowStarted      EventType = "workflow_started"
	EventPhaseChanged         EventType = "phase_changed"
	EventPatchApply           EventType = "patch_apply"
)

// Tool tags every Event with its source tool. Mirrors the
// telemetry_sessions.tool CHECK constraint.
type Tool string

const (
	ToolClaude Tool = "claude"
	ToolCodex  Tool = "codex"
	ToolGrok   Tool = "grok"
)

// Event is the daemon-side struct flushed straight into
// uploader.EventUpload. ExternalSessionID identifies the upstream
// session (Claude sessionId / Codex rollout UUID).
type Event struct {
	ExternalSessionID string
	Tool              Tool
	Type              EventType
	OccurredAt        time.Time
	IdempotencyKey    string
	// Payload is the original JSONL line preserved verbatim. Marshalled
	// into the EventUpload.payload jsonb column.
	Payload json.RawMessage
}

// MakeIdempotencyKey is the canonical key formula shared with the server
// (and documented in migration 053). Anything that changes here MUST
// be mirrored in the server's dedup contract or replays start lying.
func MakeIdempotencyKey(externalSessionID string, t EventType, occurredAt time.Time, intrinsicID string) string {
	h := sha256.New()
	fmt.Fprintf(h, "%s:%s:%s:%s",
		externalSessionID,
		string(t),
		occurredAt.UTC().Format(time.RFC3339),
		intrinsicID,
	)
	return hex.EncodeToString(h.Sum(nil))
}

// ParseError lets the daemon surface (path, byte-offset, line) context
// when a line fails to parse. Aggregated, never fatal — one bad line
// must not skip the rest of the batch.
type ParseError struct {
	Tool   Tool
	Source string // file path or sqlite key
	Reason string
	Line   []byte // bounded copy of the offending bytes
}

func (e ParseError) Error() string {
	if len(e.Line) == 0 {
		return fmt.Sprintf("%s parse: %s: %s", e.Tool, e.Source, e.Reason)
	}
	return fmt.Sprintf("%s parse: %s: %s (line %q)", e.Tool, e.Source, e.Reason, truncate(e.Line, 200))
}

// Parse turns a chunk of JSONL bytes into Events. tool selects the
// mapping table; sessionID is the (already-derived) external session
// identifier for the source file. Non-fatal per-line errors are
// returned alongside any successfully-parsed events so the caller can
// log them without losing the good rows.
func Parse(tool Tool, sessionID string, chunk []byte) ([]Event, []ParseError) {
	chunk = normalizeChunk(chunk)
	switch tool {
	case ToolClaude:
		return parseClaude(sessionID, chunk)
	case ToolCodex:
		return parseCodex(sessionID, chunk)
	case ToolGrok:
		return parseGrok(sessionID, chunk)
	default:
		return nil, []ParseError{{Tool: tool, Reason: "unknown tool"}}
	}
}

// normalizeChunk turns a single JSON object (sidecar snapshot, no
// trailing newline) into one JSONL line so the line scanner can
// reuse the same path as transcripts.
func normalizeChunk(chunk []byte) []byte {
	trim := bytes.TrimSpace(chunk)
	if len(trim) == 0 || bytes.Contains(trim, []byte{'\n'}) {
		return chunk
	}
	if json.Valid(trim) {
		out := make([]byte, 0, len(trim)+1)
		out = append(out, trim...)
		return append(out, '\n')
	}
	return chunk
}

// ------------------------------------------------------------------
// Claude Code mapping
// ------------------------------------------------------------------
//
// One JSONL line per event. Every event has a top-level `type` and
// `timestamp` (RFC3339). The `uuid` field is per-event and stable
// across replays, so it's the natural intrinsic_id. Mapping
// (anything not listed is skipped — those are intra-tool bookkeeping
// like file-history-snapshot / bridge-session / ai-title / queue-operation /
// last-prompt that don't fit the 12-type contract):
//
//   user         → user_message
//     (note: when message.content carries a tool_result block the
//     Python pipeline reclassifies as tool_result; we keep it as
//     user_message here and let server-side derivation reclassify.
//     The full event including the tool_result block is in payload.)
//   assistant    → assistant_message
//   system       → system_message
//   attachment   → hook_event (when attachment.type starts with "hook_")
//                  plan_update (when attachment.type == "task_reminder")
//                  otherwise skipped
//   permission-mode → permission_mode_change

type claudeEnvelope struct {
	Type      string `json:"type"`
	UUID      string `json:"uuid"`
	SessionID string `json:"sessionId"`
	// Timestamp is deliberately json.RawMessage so we tolerate both
	// shapes Claude has shipped over time:
	//   * RFC3339 string  (per-session JSONL under ~/.claude/projects/)
	//   * unix-millis int (the global ~/.claude/history.jsonl)
	// Only events whose top-level Type matches the 12-event contract
	// reach parseClaudeTimestamp; everything else is skipped before
	// we ever inspect this field, so we don't waste cycles parsing
	// timestamps for rows we wouldn't ship.
	Timestamp  json.RawMessage `json:"timestamp"`
	Message    json.RawMessage `json:"message"`
	Attachment claudeAttach    `json:"attachment"`
	// permission-mode rows lack timestamp/uuid; we don't ship them
	// unless they grow those fields server-side. Kept here for
	// completeness so future enable is a one-line switch.
}

type claudeAttach struct {
	Type string `json:"type"`
}

func parseClaude(sessionID string, chunk []byte) ([]Event, []ParseError) {
	var (
		events []Event
		errs   []ParseError
	)
	scan := newLineScanner(chunk)
	for scan.Scan() {
		line := scan.Bytes()
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var env claudeEnvelope
		if err := json.Unmarshal(line, &env); err != nil {
			errs = append(errs, ParseError{
				Tool: ToolClaude, Source: sessionID,
				Reason: "json: " + err.Error(),
				Line:   cloneTruncated(line, 256),
			})
			continue
		}

		var et EventType
		switch env.Type {
		case "user":
			et = EventUserMessage
		case "assistant":
			et = EventAssistantMessage
		case "system":
			et = EventSystemMessage
		case "attachment":
			switch env.Attachment.Type {
			case "hook_blocking_error", "hook_non_blocking_error",
				"hook_success", "hook_additional_context":
				et = EventHookEvent
			case "task_reminder":
				et = EventPlanUpdate
			default:
				et = EventAttachment
			}
		case "permission-mode":
			et = EventPermissionModeChange
		default:
			et = classifyClaudeSidecar(line)
		}

		ts, err := parseClaudeTimestamp(env.Timestamp)
		if err != nil {
			// Keep the line anyway — missing timestamps are common on
			// permission-mode / snapshots. Idempotency still holds via
			// uuid/hash + unix-zero.
			ts = time.Unix(0, 0).UTC()
		}
		// Use the per-event uuid as intrinsic_id when present; fall back
		// to a hash of the line so we still get a stable key. A missing
		// uuid is unusual but observed on legacy transcripts.
		intrinsic := env.UUID
		if intrinsic == "" {
			intrinsic = hashLine(line)
		}
		// Atomic chat id is the path-derived session (main uuid or
		// agentId). env.SessionID is the family — shared by sidechains.
		extSession := sessionID
		if extSession == "" {
			extSession = env.SessionID
		}
		events = append(events, Event{
			ExternalSessionID: extSession,
			Tool:              ToolClaude,
			Type:              et,
			OccurredAt:        ts,
			IdempotencyKey:    MakeIdempotencyKey(extSession, et, ts, intrinsic),
			Payload:           cloneBytes(line),
		})
	}
	if err := scan.Err(); err != nil {
		errs = append(errs, ParseError{Tool: ToolClaude, Source: sessionID, Reason: "scanner: " + err.Error()})
	}
	return events, errs
}

func classifyClaudeSidecar(line []byte) EventType {
	var raw map[string]json.RawMessage
	if json.Unmarshal(line, &raw) != nil {
		return EventRaw
	}
	if raw["agentType"] != nil || raw["parentAgentId"] != nil || raw["spawnDepth"] != nil {
		return EventSessionMeta
	}
	if raw["runId"] != nil || raw["workflowProgress"] != nil {
		return EventWorkflowStarted
	}
	if raw["hunkId"] != nil && raw["filePath"] != nil {
		return EventPatchApply
	}
	return EventRaw
}

// parseClaudeTimestamp accepts every Claude Code timestamp shape we've
// observed: RFC3339 with or without nanoseconds (per-session JSONL) and
// a unix-millis JSON number (the global ~/.claude/history.jsonl).
// Returns a zero error for empty/null input so callers can distinguish
// "missing" from "unparseable".
func parseClaudeTimestamp(raw json.RawMessage) (time.Time, error) {
	trim := bytes.TrimSpace(raw)
	if len(trim) == 0 || bytes.Equal(trim, []byte("null")) {
		return time.Time{}, fmt.Errorf("empty timestamp")
	}
	// JSON string shape: starts with a quote.
	if trim[0] == '"' {
		var s string
		if err := json.Unmarshal(trim, &s); err != nil {
			return time.Time{}, err
		}
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return t, nil
		}
		return time.Parse(time.RFC3339, s)
	}
	// JSON number shape: unix epoch in milliseconds. Claude's
	// history.jsonl ships 13-digit timestamps (1778652078288).
	var ms int64
	if err := json.Unmarshal(trim, &ms); err != nil {
		return time.Time{}, err
	}
	return time.UnixMilli(ms).UTC(), nil
}

// ------------------------------------------------------------------
// Codex CLI mapping
// ------------------------------------------------------------------
//
// Codex uses a two-level envelope: top-level {type, timestamp, payload},
// where payload itself often has its own `type`. We map on (top, sub):
//
//   event_msg / user_message       → user_message
//   event_msg / agent_message      → assistant_message
//   response_item / function_call  → tool_call
//   response_item / function_call_output → tool_result
//   response_item / message        → fold into user_message /
//                                    assistant_message via payload.role
//
// Anything else (session_meta, turn_context, token_count, task_started,
// task_complete, reasoning) is intra-tool bookkeeping and skipped.
//
// Codex events lack a stable per-event UUID, so we use sha256(line) as
// intrinsic_id. That's deterministic across replays of the same byte
// content, which is what the dedup contract requires.

type codexEnvelope struct {
	Type      string          `json:"type"`
	Timestamp string          `json:"timestamp"`
	Payload   json.RawMessage `json:"payload"`
}

type codexPayloadHead struct {
	Type string `json:"type"`
	Role string `json:"role"`
}

func parseCodex(sessionID string, chunk []byte) ([]Event, []ParseError) {
	var (
		events []Event
		errs   []ParseError
	)
	scan := newLineScanner(chunk)
	for scan.Scan() {
		line := scan.Bytes()
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var env codexEnvelope
		if err := json.Unmarshal(line, &env); err != nil {
			errs = append(errs, ParseError{
				Tool: ToolCodex, Source: sessionID,
				Reason: "json: " + err.Error(),
				Line:   cloneTruncated(line, 256),
			})
			continue
		}
		var head codexPayloadHead
		if len(env.Payload) > 0 {
			// Ignore the error — payload may be a non-object (rare) and
			// we only consult head if the top-level type cares.
			_ = json.Unmarshal(env.Payload, &head)
		}

		var et EventType
		switch env.Type {
		case "session_meta", "world_state":
			et = EventSessionMeta
		case "turn_context":
			et = EventTurnContext
		case "event_msg":
			switch head.Type {
			case "user_message":
				et = EventUserMessage
			case "agent_message":
				et = EventAssistantMessage
			case "token_count", "token_usage":
				et = EventTokenUsage
			case "sub_agent_activity":
				et = EventSubagentSpawn
			case "patch_apply_end":
				et = EventPatchApply
			default:
				et = EventEventMsg
			}
		case "response_item":
			switch head.Type {
			case "function_call", "custom_tool_call":
				et = EventToolCall
			case "function_call_output", "custom_tool_call_output":
				et = EventToolResult
			case "reasoning":
				et = EventReasoning
			case "message":
				switch head.Role {
				case "user":
					et = EventUserMessage
				case "assistant":
					et = EventAssistantMessage
				default:
					et = EventResponseItem
				}
			default:
				et = EventResponseItem
			}
		default:
			et = EventRaw
		}

		ts, err := parseCodexTimestamp(env.Timestamp)
		if err != nil {
			ts = time.Unix(0, 0).UTC()
		}
		intrinsic := hashLine(line)
		events = append(events, Event{
			ExternalSessionID: sessionID,
			Tool:              ToolCodex,
			Type:              et,
			OccurredAt:        ts,
			IdempotencyKey:    MakeIdempotencyKey(sessionID, et, ts, intrinsic),
			Payload:           cloneBytes(line),
		})
	}
	if err := scan.Err(); err != nil {
		errs = append(errs, ParseError{Tool: ToolCodex, Source: sessionID, Reason: "scanner: " + err.Error()})
	}
	return events, errs
}

func parseGrok(sessionID string, chunk []byte) ([]Event, []ParseError) {
	var (
		events []Event
		errs   []ParseError
	)
	scan := newLineScanner(chunk)
	for scan.Scan() {
		line := scan.Bytes()
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(line, &raw); err != nil {
			errs = append(errs, ParseError{
				Tool: ToolGrok, Source: sessionID,
				Reason: "json: " + err.Error(),
				Line:   cloneTruncated(line, 256),
			})
			continue
		}
		et := classifyGrokLine(raw)
		ts := time.Unix(0, 0).UTC()
		for _, key := range []string{"timestamp", "occurred_at", "at", "started_at"} {
			if raw[key] == nil {
				continue
			}
			var s string
			if err := json.Unmarshal(raw[key], &s); err == nil && s != "" {
				if parsed, err := time.Parse(time.RFC3339Nano, s); err == nil {
					ts = parsed
					break
				}
				if parsed, err := time.Parse(time.RFC3339, s); err == nil {
					ts = parsed
					break
				}
			}
		}
		intrinsic := hashLine(line)
		events = append(events, Event{
			ExternalSessionID: sessionID,
			Tool:              ToolGrok,
			Type:              et,
			OccurredAt:        ts,
			IdempotencyKey:    MakeIdempotencyKey(sessionID, et, ts, intrinsic),
			Payload:           cloneBytes(line),
		})
	}
	if err := scan.Err(); err != nil {
		errs = append(errs, ParseError{Tool: ToolGrok, Source: sessionID, Reason: "scanner: " + err.Error()})
	}
	return events, errs
}

func classifyGrokLine(raw map[string]json.RawMessage) EventType {
	var topType string
	_ = json.Unmarshal(raw["type"], &topType)
	if topType == "" {
		_ = json.Unmarshal(raw["event"], &topType)
	}
	switch topType {
	case "user":
		return EventUserMessage
	case "assistant":
		return EventAssistantMessage
	case "system":
		return EventSystemMessage
	case "tool_started", "tool_start", "tool_call":
		return EventToolCall
	case "tool_completed", "tool_end", "tool_result":
		return EventToolResult
	case "workflow":
		return EventWorkflowStarted
	case "phase_changed", "phase_entered":
		return EventPhaseChanged
	case "session_meta", "summary":
		return EventSessionMeta
	}
	if raw["agents_md_files"] != nil {
		return EventSessionMeta
	}

	if raw["hunkId"] != nil && raw["filePath"] != nil {
		return EventPatchApply
	}
	// Sidecar snapshots only — do not treat every JSON object with an
	// "info" bag (usage, token_count, etc.) as session_meta.
	if raw["git_remotes"] != nil || raw["parent_session_id"] != nil || raw["session_kind"] != nil {
		return EventSessionMeta
	}
	if len(raw["info"]) > 0 && raw["info"][0] == '{' &&
		(raw["git_root_dir"] != nil || raw["agent_name"] != nil || raw["session_kind"] != nil) {
		return EventSessionMeta
	}
	if raw["runId"] != nil || raw["workflowProgress"] != nil {
		return EventWorkflowStarted
	}
	if raw["state"] != nil {
		var state map[string]json.RawMessage
		if json.Unmarshal(raw["state"], &state) == nil && state["run_id"] != nil {
			return EventWorkflowStarted
		}
	}

	var method string
	_ = json.Unmarshal(raw["method"], &method)
	if method == "session/update" || strings.HasSuffix(method, "/session/update") {
		return EventRaw
	}
	return EventRaw
}

func parseCodexTimestamp(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, fmt.Errorf("empty timestamp")
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t, nil
	}
	return time.Parse(time.RFC3339, s)
}

// ------------------------------------------------------------------
// helpers
// ------------------------------------------------------------------

// scannerBufferMax bounds a single JSONL line. Claude assistant messages
// with large tool_result blocks routinely hit a few MiB; we've observed
// outliers in the 20-30 MiB range when a Read tool ingested a sizeable
// file. 64 MiB is well above any single line we'd want to ingest but
// still bounded to prevent a runaway transcript from OOM'ing the
// daemon. Anything past this cap is a scanner error AND the daemon
// MUST NOT advance the file offset (handled by shipRange) — otherwise
// the giant line plus the next-newline tail get silently skipped.
const scannerBufferMax = 64 * 1024 * 1024

// IsScannerError reports whether a ParseError was raised by
// bufio.Scanner (line too long, IO error). shipRange uses this to
// decide whether the byte window is safe to ack: a scanner error
// means we may have lost bytes past the failure point, so the file
// offset must NOT advance and the next tick must re-read.
func (e ParseError) IsScannerError() bool {
	return strings.HasPrefix(e.Reason, "scanner:")
}

// newLineScanner wraps bufio.Scanner with a buffer cap at
// scannerBufferMax.
func newLineScanner(b []byte) *bufio.Scanner {
	s := bufio.NewScanner(bytes.NewReader(b))
	buf := make([]byte, 0, 64*1024)
	s.Buffer(buf, scannerBufferMax)
	return s
}

// hashLine returns sha256-hex of the raw bytes. Used as Codex's
// intrinsic_id and Claude's fallback when uuid is missing.
func hashLine(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func cloneBytes(b []byte) []byte {
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

func cloneTruncated(b []byte, max int) []byte {
	if len(b) <= max {
		return cloneBytes(b)
	}
	return cloneBytes(b[:max])
}

func truncate(b []byte, max int) []byte {
	if len(b) <= max {
		return b
	}
	return b[:max]
}
