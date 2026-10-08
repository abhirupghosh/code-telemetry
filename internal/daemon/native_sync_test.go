package daemon

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/abhirupghosh/code-telemetry/internal/config"
	"github.com/abhirupghosh/code-telemetry/internal/sessionsync"
	"github.com/abhirupghosh/code-telemetry/internal/uploader"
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

func TestNativeSyncAndCommitLogWithoutTranscriptRoots(t *testing.T) {
	for _, uploadGitContext := range []bool{false, true} {
		name := "git-context-off"
		if uploadGitContext {
			name = "git-context-on"
		}
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			cli := filepath.Join(home, "neura-fixture")
			t.Setenv("CODE_TELEMETRY_NEURA_CLI", cli)
			if err := os.WriteFile(cli, []byte("#!/bin/sh\ntrap 'exit 0' TERM\nprintf '%s\\n' '{\"uploaded\":0,\"skipped\":0,\"failed\":0}'\nwhile :; do sleep 0.02; done\n"), 0o700); err != nil {
				t.Fatal(err)
			}
			commitPath := filepath.Join(home, "commit-log.jsonl")
			const sha = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
			line := `{"event":"git_commit","v":1,"sha":"` + sha + `","repo_remote_url":"https://github.com/example/fixture.git","branch":"main","cwd":"/fixture","committed_at":"2026-10-07T00:00:00Z","tool":"human","session_id":null}` + "\n"
			if err := os.WriteFile(commitPath, []byte(line), 0o600); err != nil {
				t.Fatal(err)
			}
			commits := make(chan uploader.CommitBatchRequest, 4)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path == "/api/telemetry/commits" {
					var batch uploader.CommitBatchRequest
					if err := json.NewDecoder(r.Body).Decode(&batch); err != nil {
						t.Error(err)
					}
					commits <- batch
				}
				_, _ = io.WriteString(w, `{"device_id":"fixture-device","accepted":1}`)
			}))
			defer server.Close()
			cfg := &config.Config{
				NeuraBaseURL: server.URL, APIKey: "fixture-personal-token",
				StatePath: filepath.Join(home, "state.json"), HTTPTimeout: time.Second,
				CwdResolver: config.CwdResolverConfig{Enabled: true, UploadEnabled: uploadGitContext},
				CommitLog:   config.CommitLogConfig{Enabled: true, Path: commitPath, PollSeconds: 1},
			}
			d, err := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- d.Run(ctx) }()
			select {
			case batch := <-commits:
				if len(batch.Commits) != 1 || batch.Commits[0].SHA != sha {
					t.Fatalf("commit shipping lost: %+v", batch)
				}
			case <-ctx.Done():
				t.Fatal("commit shipping never started")
			}
			healthPath := filepath.Join(home, "sessions-health.json")
			var health sessionsync.Health
			for {
				data, err := os.ReadFile(healthPath)
				state, acknowledged := d.store.Get("git-commits", commitPath)
				if err == nil && json.Unmarshal(data, &health) == nil && health.Healthy && acknowledged && state.SyncedOffset == int64(len(line)) {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal("native poll and commit acknowledgment did not settle")
				case <-time.After(10 * time.Millisecond):
				}
			}
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("combined shipping did not stop")
			}
			data, err := os.ReadFile(healthPath)
			if err != nil || json.Unmarshal(data, &health) != nil || health.Process != "stopped" || health.Healthy {
				t.Fatalf("native child did not settle shutdown: %+v, %v", health, err)
			}
			state, ok := d.store.Get("git-commits", commitPath)
			if !ok || state.SyncedOffset != int64(len(line)) {
				t.Fatalf("acknowledged commit offset lost: %+v", state)
			}
		})
	}
}
