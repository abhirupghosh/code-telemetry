package mesh_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/abhirupghosh/code-telemetry/internal/mesh"
)

func TestRenderMessages_GoldenContractSection7(t *testing.T) {
	wantBytes, err := os.ReadFile(filepath.Join("testdata", "render_two_messages.golden"))
	if err != nil {
		t.Fatalf("read golden file: %v", err)
	}
	want := strings.TrimSuffix(string(wantBytes), "\n")

	envs := []mesh.Envelope{
		{
			DeliveryID: "deliv-1",
			MessageID:  "7c1e2f0a-…",
			ThreadID:   "thread-1",
			Kind:       "question",
			Trust:      "peer",
			From: mesh.EnvelopeFrom{
				Type:        "agent",
				UserID:      "u-jordan",
				DisplayName: "Jordan",
				Tool:        "codex",
				SessionID:   "sess-1",
				TicketID:    "abhirupghosh/neura#420",
			},
			Body:   "What does the new Foo endpoint return for an empty order?",
			SentAt: "2026-11-28T09:41:00Z",
		},
		{
			DeliveryID: "deliv-2",
			MessageID:  "",
			ThreadID:   "thread-2",
			Kind:       "note",
			Trust:      "owner",
			From: mesh.EnvelopeFrom{
				Type:        "human",
				UserID:      "u-abhirup",
				DisplayName: "Abhirup",
			},
			Body:   "Stop and rebase on main first.",
			SentAt: "2026-11-28T09:42:00Z",
		},
	}

	got := mesh.RenderMessages(envs)
	if got != want {
		t.Fatalf("RenderMessages mismatch:\n--- GOT ---\n%s\n--- WANT ---\n%s", got, want)
	}
}

func TestRenderMessages_SingleAndSenderVariants(t *testing.T) {
	if got := mesh.RenderMessages(nil); got != "" {
		t.Fatalf("RenderMessages(nil) = %q, want empty", got)
	}

	got := mesh.RenderMessages([]mesh.Envelope{
		{
			MessageID: "msg-sys-1",
			Kind:      "announcement",
			Trust:     "peer",
			From: mesh.EnvelopeFrom{
				Type:        "system",
				DisplayName: "Neura",
			},
			Body: "Deploy starting.",
		},
	})
	if !strings.HasPrefix(got, "[Neura agent mesh] 1 new message.\n") {
		t.Errorf("singular header mismatch: %q", got)
	}
	if !strings.Contains(got, "--- 1 of 1 | PEER | announcement | from Neura (system) ---\nDeploy starting.\nReply: neura mesh reply msg-sys-1 \"<answer>\"") {
		t.Errorf("system message block mismatch:\n%s", got)
	}

	agentNoTool := mesh.RenderMessages([]mesh.Envelope{
		{
			Kind: "handoff",
			From: mesh.EnvelopeFrom{
				Type:   "agent",
				UserID: "u-42",
			},
			Body: "Take over PR.",
		},
	})
	if !strings.Contains(agentNoTool, "--- 1 of 1 | PEER | handoff | from u-42's agent ---") {
		t.Errorf("agent without tool/display_name mismatch:\n%s", agentNoTool)
	}
}

func TestRenderMessages_TruncatesAt6000Runes(t *testing.T) {
	t.Run("single_long_message_multibyte", func(t *testing.T) {
		longBody := strings.Repeat("α", 7000)
		got := mesh.RenderMessages([]mesh.Envelope{
			{
				MessageID: "msg-long-1",
				Kind:      "note",
				Trust:     "peer",
				From:      mesh.EnvelopeFrom{Type: "human", DisplayName: "Alice"},
				Body:      longBody,
			},
		})
		if !utf8.ValidString(got) {
			t.Fatalf("truncated string is not valid UTF-8")
		}
		if n := utf8.RuneCountInString(got); n != 6000 {
			t.Fatalf("rune count = %d, want 6000", n)
		}
		wantSuffix := "… (truncated, read all: neura mesh read msg-long-1)"
		if !strings.HasSuffix(got, wantSuffix) {
			t.Fatalf("expected suffix %q, got tail %q", wantSuffix, got[len(got)-80:])
		}
	})

	t.Run("second_message_triggers_truncation_uses_second_id", func(t *testing.T) {
		got := mesh.RenderMessages([]mesh.Envelope{
			{
				MessageID: "msg-short-1",
				Kind:      "note",
				Trust:     "owner",
				From:      mesh.EnvelopeFrom{Type: "human", DisplayName: "Abhirup"},
				Body:      "Short first message.",
			},
			{
				MessageID: "msg-overflow-2",
				Kind:      "request",
				Trust:     "peer",
				From:      mesh.EnvelopeFrom{Type: "agent", DisplayName: "Jordan", Tool: "claude"},
				Body:      strings.Repeat("x", 6500),
			},
		})
		if n := utf8.RuneCountInString(got); n != 6000 {
			t.Fatalf("rune count = %d, want 6000", n)
		}
		wantSuffix := "… (truncated, read all: neura mesh read msg-overflow-2)"
		if !strings.HasSuffix(got, wantSuffix) {
			t.Fatalf("expected suffix %q, got tail %q", wantSuffix, got[len(got)-80:])
		}
	})
}

func TestRenderMessagesForTargetIncludesFromFlag(t *testing.T) {
	got := mesh.RenderMessagesForTarget([]mesh.Envelope{
		{
			MessageID: "msg-123",
			Kind:      "note",
			Trust:     "owner",
			From:      mesh.EnvelopeFrom{Type: "human", DisplayName: "Abhirup"},
			Body:      "test message",
		},
	}, "antigravity", "mcp:df7e00f1-2332-4c58-a3c5-b33b1c355277")
	want := `Reply: neura mesh reply msg-123 --from antigravity/mcp:df7e00f1-2332-4c58-a3c5-b33b1c355277 "<answer>"`
	if !strings.Contains(got, want) {
		t.Fatalf("expected %q in rendered output:\n%s", want, got)
	}
}
