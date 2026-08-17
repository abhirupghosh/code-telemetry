package spawnedges

import (
	"testing"

	"github.com/abhirupghosh/code-telemetry/internal/parser"
)

func TestEventsAreIdempotentAndPointAtParent(t *testing.T) {
	t.Parallel()
	edges := []Edge{{Parent: "p1", Child: "c1", Status: "closed"}}
	got := Events(edges)
	if len(got) != 1 {
		t.Fatalf("want 1 event, got %d", len(got))
	}
	if got[0].ExternalSessionID != "c1" {
		t.Errorf("child = %s", got[0].ExternalSessionID)
	}
	if got[0].Type != parser.EventSubagentSpawn {
		t.Errorf("type = %s", got[0].Type)
	}
	again := Events(edges)
	if again[0].IdempotencyKey != got[0].IdempotencyKey {
		t.Fatal("idempotency key must be stable across polls")
	}
}
