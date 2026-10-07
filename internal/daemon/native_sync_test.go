package daemon

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/abhirupghosh/code-telemetry/internal/config"
	"github.com/abhirupghosh/code-telemetry/internal/sessionsync"
)

func TestNativeSyncStartsWithoutTelemetryRoots(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("CODE_TELEMETRY_NEURA_CLI", filepath.Join(home, "missing-neura"))
	cfg := &config.Config{NeuraBaseURL: "http://127.0.0.1:1", APIKey: "fixture-personal-token", StatePath: filepath.Join(home, "state.json"), HTTPTimeout: 10 * time.Millisecond}
	d, err := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	// A cancelled context still must settle the default supervisor lifecycle.
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("daemon did not stop")
	}
	data, err := os.ReadFile(filepath.Join(home, "sessions-health.json"))
	if err != nil {
		t.Fatal("mandatory supervisor health absent:", err)
	}
	var health sessionsync.Health
	if err := json.Unmarshal(data, &health); err != nil {
		t.Fatal(err)
	}
	if health.Process != "stopped" || health.Healthy {
		t.Fatalf("false shipping success: %+v", health)
	}
}
