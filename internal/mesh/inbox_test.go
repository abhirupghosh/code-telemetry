package mesh_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhirupghosh/code-telemetry/internal/mesh"
	"github.com/abhirupghosh/code-telemetry/internal/mesh/adapters"
	"github.com/abhirupghosh/code-telemetry/internal/uploader"
)

type fakeInboxClient struct {
	mu          sync.Mutex
	pollFn      func(ctx context.Context, hostID string, waitSeconds int) (mesh.InboxResponse, error)
	ackErr      error
	pollCalls   int
	lastHostID  string
	lastWaitSec int
	ackBatches  [][]mesh.AckItem
}

func (f *fakeInboxClient) PollMeshInbox(ctx context.Context, hostID string, waitSeconds int) (mesh.InboxResponse, error) {
	f.mu.Lock()
	f.pollCalls++
	f.lastHostID = hostID
	f.lastWaitSec = waitSeconds
	fn := f.pollFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, hostID, waitSeconds)
	}
	return mesh.InboxResponse{}, nil
}

func (f *fakeInboxClient) AckMeshDeliveries(_ context.Context, acks []mesh.AckItem) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := make([]mesh.AckItem, len(acks))
	copy(cp, acks)
	f.ackBatches = append(f.ackBatches, cp)
	return f.ackErr
}

func (f *fakeInboxClient) allAcks() []mesh.AckItem {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []mesh.AckItem
	for _, b := range f.ackBatches {
		out = append(out, b...)
	}
	return out
}

func (f *fakeInboxClient) batchCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.ackBatches)
}

func TestInbox_PollWritesAtomic0600FileAnd0700Dirs(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "mesh-state")
	sentAt := time.Date(2026, 11, 29, 12, 34, 56, 789_000_000, time.UTC)
	env := json.RawMessage(fmt.Sprintf(`{"delivery_id":"deliv-1","sent_at":%q,"body":"hello from peer"}`, sentAt.Format(time.RFC3339Nano)))

	client := &fakeInboxClient{
		pollFn: func(_ context.Context, _ string, _ int) (mesh.InboxResponse, error) {
			return mesh.InboxResponse{
				Deliveries: []mesh.InboxDelivery{
					{
						DeliveryID: "deliv-1",
						Route:      "hook",
						Session:    mesh.InboxSession{Tool: "claude", ExternalSessionID: "sess-abc"},
						Envelope:   env,
					},
				},
			}, nil
		},
	}

	inbox, err := mesh.NewInbox(mesh.InboxConfig{
		Client:        client,
		StateDir:      stateDir,
		HostID:        func() string { return "host-1" },
		IsLiveSession: func(tool, sid string) bool { return tool == "claude" && sid == "sess-abc" },
	})
	if err != nil {
		t.Fatalf("NewInbox: %v", err)
	}
	if err := inbox.PollOnce(context.Background()); err != nil {
		t.Fatalf("PollOnce: %v", err)
	}

	if client.lastHostID != "host-1" || client.lastWaitSec != 25 {
		t.Fatalf("poll args = (%q, %d), want (host-1, 25)", client.lastHostID, client.lastWaitSec)
	}

	sessionDir := filepath.Join(stateDir, "inbox", "claude", "sess-abc")
	wantName := fmt.Sprintf("%d-deliv-1.json", sentAt.UnixMilli())
	wantPath := filepath.Join(sessionDir, wantName)

	data, err := os.ReadFile(wantPath)
	if err != nil {
		t.Fatalf("read inbox file %s: %v", wantPath, err)
	}
	if string(data) != string(env) {
		t.Errorf("file contents = %s, want %s", data, env)
	}

	if runtime.GOOS != "windows" {
		fi, err := os.Stat(wantPath)
		if err != nil {
			t.Fatalf("stat file: %v", err)
		}
		if perm := fi.Mode().Perm(); perm != 0o600 {
			t.Errorf("file perm = %04o, want 0600", perm)
		}
		for _, dir := range []string{
			stateDir,
			filepath.Join(stateDir, "inbox"),
			filepath.Join(stateDir, "inbox", "claude"),
			sessionDir,
		} {
			di, err := os.Stat(dir)
			if err != nil {
				t.Fatalf("stat dir %s: %v", dir, err)
			}
			if perm := di.Mode().Perm(); perm != 0o700 {
				t.Errorf("dir %s perm = %04o, want 0700", dir, perm)
			}
		}
	}

	entries, err := os.ReadDir(sessionDir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != wantName {
		t.Errorf("unexpected entries in sessionDir (leftover .tmp-*?): %v", entries)
	}
	if len(client.allAcks()) != 0 {
		t.Errorf("expected no immediate acks for live delivery, got %+v", client.allAcks())
	}
}

func TestInbox_WakeRouteWritesInboxFileIdentically(t *testing.T) {
	stateDir := t.TempDir()
	now := time.Date(2026, 11, 29, 15, 0, 0, 0, time.UTC)
	env := json.RawMessage(`{"delivery_id":"wake-1","body":"wake up"}`)

	client := &fakeInboxClient{
		pollFn: func(_ context.Context, _ string, _ int) (mesh.InboxResponse, error) {
			return mesh.InboxResponse{
				Deliveries: []mesh.InboxDelivery{
					{
						DeliveryID: "wake-1",
						Route:      "wake",
						Session:    mesh.InboxSession{Tool: "codex", ExternalSessionID: "codex-1"},
						Envelope:   env,
					},
				},
			}, nil
		},
	}

	inbox, err := mesh.NewInbox(mesh.InboxConfig{
		Client:        client,
		StateDir:      stateDir,
		HostID:        func() string { return "host-1" },
		IsLiveSession: func(tool, sid string) bool { return tool == "codex" && sid == "codex-1" },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewInbox: %v", err)
	}
	if err := inbox.PollOnce(context.Background()); err != nil {
		t.Fatalf("PollOnce: %v", err)
	}

	// Missing sent_at falls back to now.UnixMilli().
	wantPath := filepath.Join(stateDir, "inbox", "codex", "codex-1", fmt.Sprintf("%d-wake-1.json", now.UnixMilli()))
	got, err := os.ReadFile(wantPath)
	if err != nil {
		t.Fatalf("expected wake delivery file at %s: %v", wantPath, err)
	}
	if string(got) != string(env) {
		t.Errorf("wake file content = %s, want %s", got, env)
	}
}

func TestInbox_UnknownAndInvalidDeliveriesAckFailedWithoutWriting(t *testing.T) {
	stateDir := t.TempDir()
	client := &fakeInboxClient{
		pollFn: func(_ context.Context, _ string, _ int) (mesh.InboxResponse, error) {
			return mesh.InboxResponse{
				Deliveries: []mesh.InboxDelivery{
					{
						DeliveryID: "deliv-missing",
						Route:      "hook",
						Session:    mesh.InboxSession{Tool: "claude", ExternalSessionID: "gone-sess"},
						Envelope:   json.RawMessage(`{"delivery_id":"deliv-missing"}`),
					},
					{
						DeliveryID: "deliv-traversal",
						Route:      "hook",
						Session:    mesh.InboxSession{Tool: "claude", ExternalSessionID: "../escape"},
						Envelope:   json.RawMessage(`{"delivery_id":"deliv-traversal"}`),
					},
					{
						DeliveryID: "deliv-dotdot",
						Route:      "hook",
						Session:    mesh.InboxSession{Tool: "claude", ExternalSessionID: ".."},
						Envelope:   json.RawMessage(`{"delivery_id":"deliv-dotdot"}`),
					},
					{
						DeliveryID: "deliv-badtool",
						Route:      "hook",
						Session:    mesh.InboxSession{Tool: "eviltool", ExternalSessionID: "sess-1"},
						Envelope:   json.RawMessage(`{"delivery_id":"deliv-badtool"}`),
					},
				},
			}, nil
		},
	}

	inbox, err := mesh.NewInbox(mesh.InboxConfig{
		Client:        client,
		StateDir:      stateDir,
		HostID:        func() string { return "host-1" },
		IsLiveSession: func(_, _ string) bool { return false },
	})
	if err != nil {
		t.Fatalf("NewInbox: %v", err)
	}
	if err := inbox.PollOnce(context.Background()); err != nil {
		t.Fatalf("PollOnce: %v", err)
	}

	// No inbox dir should have been created at all.
	if _, err := os.Stat(filepath.Join(stateDir, "inbox")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no inbox directory to be created, stat err = %v", err)
	}

	acks := client.allAcks()
	if len(acks) != 4 {
		t.Fatalf("expected 4 failed acks, got %d: %+v", len(acks), acks)
	}
	wantDetails := map[string]string{
		"deliv-missing":   "session_not_found",
		"deliv-traversal": "invalid_delivery",
		"deliv-dotdot":    "invalid_delivery",
		"deliv-badtool":   "invalid_delivery",
	}
	for _, a := range acks {
		want, ok := wantDetails[a.DeliveryID]
		if !ok {
			t.Errorf("unexpected ack delivery_id %q", a.DeliveryID)
			continue
		}
		if a.Status != "failed" || a.Via != "hook" || a.Detail == nil || *a.Detail != want {
			t.Errorf("ack %s = %+v (detail=%v), want failed/hook/%s", a.DeliveryID, a, a.Detail, want)
		}
	}
}

func TestInbox_AckedFilesBatchDeleteRetryAndCorruptCleanup(t *testing.T) {
	stateDir := t.TempDir()
	ackedDir := filepath.Join(stateDir, "acked")
	if err := os.MkdirAll(ackedDir, 0o700); err != nil {
		t.Fatalf("mkdir acked: %v", err)
	}

	valid1 := filepath.Join(ackedDir, "100-d1.json")
	valid2 := filepath.Join(ackedDir, "101-d2.json")
	dup1 := filepath.Join(ackedDir, "102-d1-dup.json")
	corrupt := filepath.Join(ackedDir, "103-corrupt.json")
	missingID := filepath.Join(ackedDir, "104-noid.json")
	subDir := filepath.Join(ackedDir, "nested.json")
	if err := os.MkdirAll(subDir, 0o700); err != nil {
		t.Fatalf("mkdir nested: %v", err)
	}

	writeJSON(t, valid1, `{"delivery_id":"d1","body":"ok"}`)
	writeJSON(t, valid2, `{"delivery_id":"d2","body":"ok"}`)
	writeJSON(t, dup1, `{"delivery_id":"d1","body":"duplicate"}`)
	writeJSON(t, corrupt, `{broken json`)
	writeJSON(t, missingID, `{"body":"missing id"}`)

	rec := &levelRecorder{}
	client := &fakeInboxClient{ackErr: errors.New("server 503")}
	inbox, err := mesh.NewInbox(mesh.InboxConfig{
		Client:        client,
		StateDir:      stateDir,
		HostID:        func() string { return "host-1" },
		IsLiveSession: func(_, _ string) bool { return true },
		Logger:        slog.New(rec),
	})
	if err != nil {
		t.Fatalf("NewInbox: %v", err)
	}

	// First flush fails -> corrupt files deleted, valid files remain for retry.
	if err := inbox.FlushAcksOnce(context.Background()); err == nil {
		t.Fatal("expected error when AckMeshDeliveries fails")
	}
	for _, gone := range []string{corrupt, missingID} {
		if _, err := os.Stat(gone); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("corrupt file %s should be removed immediately, stat err = %v", gone, err)
		}
	}
	for _, kept := range []string{valid1, valid2, dup1, subDir} {
		if _, err := os.Stat(kept); err != nil {
			t.Errorf("file %s should remain after failed ack: %v", kept, err)
		}
	}

	// Second flush succeeds -> ONE batched call with deduplicated d1 & d2, valid files deleted.
	client.mu.Lock()
	client.ackErr = nil
	client.ackBatches = nil
	client.mu.Unlock()

	if err := inbox.FlushAcksOnce(context.Background()); err != nil {
		t.Fatalf("FlushAcksOnce (retry): %v", err)
	}
	if client.batchCount() != 1 {
		t.Fatalf("expected 1 batched ack call, got %d", client.batchCount())
	}
	acks := client.allAcks()
	if len(acks) != 2 {
		t.Fatalf("expected 2 deduplicated acks, got %+v", acks)
	}
	for _, a := range acks {
		if a.Status != "delivered" || a.Via != "hook" || a.Detail != nil {
			t.Errorf("unexpected ack item: %+v", a)
		}
	}
	for _, gone := range []string{valid1, valid2, dup1} {
		if _, err := os.Stat(gone); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("acked file %s should be deleted after success, stat err = %v", gone, err)
		}
	}
	if _, err := os.Stat(subDir); err != nil {
		t.Errorf("subdirectory in acked/ must not be deleted: %v", err)
	}
}

func TestInbox_PollExponentialBackoffAndRecovery(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var sleeps []time.Duration
	var sleepMu sync.Mutex
	var attempt int

	client := &fakeInboxClient{}
	client.pollFn = func(_ context.Context, _ string, _ int) (mesh.InboxResponse, error) {
		attempt++
		switch {
		case attempt <= 6:
			// 6 consecutive errors: expect 5s, 10s, 20s, 40s, 60s, 60s.
			return mesh.InboxResponse{}, errors.New("network blip")
		case attempt == 7:
			// Success resets backoff back to 5s.
			return mesh.InboxResponse{}, nil
		case attempt == 8:
			// Error after recovery must sleep 5s again.
			return mesh.InboxResponse{}, errors.New("second blip")
		default:
			cancel()
			return mesh.InboxResponse{}, context.Canceled
		}
	}

	inbox, err := mesh.NewInbox(mesh.InboxConfig{
		Client:            client,
		StateDir:          t.TempDir(),
		HostID:            func() string { return "host-1" },
		IsLiveSession:     func(_, _ string) bool { return false },
		AckInterval:       time.Hour,
		HousekeepInterval: time.Hour,
		Sleep: func(ctx context.Context, d time.Duration) error {
			sleepMu.Lock()
			sleeps = append(sleeps, d)
			sleepMu.Unlock()
			return ctx.Err()
		},
	})
	if err != nil {
		t.Fatalf("NewInbox: %v", err)
	}

	if err := inbox.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	want := []time.Duration{
		5 * time.Second,
		10 * time.Second,
		20 * time.Second,
		40 * time.Second,
		60 * time.Second,
		60 * time.Second,
		5 * time.Second,
	}
	sleepMu.Lock()
	defer sleepMu.Unlock()
	if len(sleeps) != len(want) {
		t.Fatalf("sleeps = %v, want %v", sleeps, want)
	}
	for idx := range want {
		if sleeps[idx] != want[idx] {
			t.Errorf("sleep[%d] = %v, want %v (all=%v)", idx, sleeps[idx], want[idx], sleeps)
		}
	}
}

func TestInbox_Poll404BackoffQuiet(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var sleeps []time.Duration
	var calls int
	client := &fakeInboxClient{}
	client.pollFn = func(_ context.Context, _ string, _ int) (mesh.InboxResponse, error) {
		calls++
		if calls == 1 {
			return mesh.InboxResponse{}, mesh.EndpointNotFoundError{URL: "http://example/api/agent-mesh/hosts/h1/inbox"}
		}
		cancel()
		return mesh.InboxResponse{}, context.Canceled
	}

	rec := &levelRecorder{}
	inbox, err := mesh.NewInbox(mesh.InboxConfig{
		Client:            client,
		StateDir:          t.TempDir(),
		HostID:            func() string { return "h1" },
		IsLiveSession:     func(_, _ string) bool { return false },
		AckInterval:       time.Hour,
		HousekeepInterval: time.Hour,
		Logger:            slog.New(rec),
		Sleep: func(ctx context.Context, d time.Duration) error {
			sleeps = append(sleeps, d)
			return ctx.Err()
		},
	})
	if err != nil {
		t.Fatalf("NewInbox: %v", err)
	}
	if err := inbox.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if len(sleeps) != 1 || sleeps[0] != 10*time.Minute {
		t.Fatalf("404 sleeps = %v, want [10m]", sleeps)
	}
	if rec.hasError() {
		t.Errorf("404 backoff must never log at error level")
	}
}

func TestInbox_NeverFollowsSymlinks(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink test is unix-only")
	}

	outsideDir := t.TempDir()
	outsideFile := filepath.Join(outsideDir, "secret.json")
	writeJSON(t, outsideFile, `{"delivery_id":"secret-d"}`)

	// Case 1: inbox/ itself is a symlink to outsideDir.
	t.Run("symlink_inbox_dir", func(t *testing.T) {
		stateDir := t.TempDir()
		if err := os.Symlink(outsideDir, filepath.Join(stateDir, "inbox")); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		client := &fakeInboxClient{
			pollFn: func(_ context.Context, _ string, _ int) (mesh.InboxResponse, error) {
				return mesh.InboxResponse{
					Deliveries: []mesh.InboxDelivery{{
						DeliveryID: "d-sym1",
						Route:      "hook",
						Session:    mesh.InboxSession{Tool: "claude", ExternalSessionID: "s1"},
						Envelope:   json.RawMessage(`{"delivery_id":"d-sym1"}`),
					}},
				}, nil
			},
		}
		inbox, err := mesh.NewInbox(mesh.InboxConfig{
			Client:        client,
			StateDir:      stateDir,
			HostID:        func() string { return "h1" },
			IsLiveSession: func(_, _ string) bool { return true },
		})
		if err != nil {
			t.Fatalf("NewInbox: %v", err)
		}
		_ = inbox.PollOnce(context.Background())
		if _, err := os.Stat(filepath.Join(outsideDir, "claude")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("symlink inbox/ was followed and written into outsideDir")
		}
	})

	// Case 2: inbox/<tool> is a symlink.
	t.Run("symlink_tool_dir", func(t *testing.T) {
		stateDir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(stateDir, "inbox"), 0o700); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		if err := os.Symlink(outsideDir, filepath.Join(stateDir, "inbox", "claude")); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		client := &fakeInboxClient{
			pollFn: func(_ context.Context, _ string, _ int) (mesh.InboxResponse, error) {
				return mesh.InboxResponse{
					Deliveries: []mesh.InboxDelivery{{
						DeliveryID: "d-sym2",
						Route:      "hook",
						Session:    mesh.InboxSession{Tool: "claude", ExternalSessionID: "s2"},
						Envelope:   json.RawMessage(`{"delivery_id":"d-sym2"}`),
					}},
				}, nil
			},
		}
		inbox, err := mesh.NewInbox(mesh.InboxConfig{
			Client:        client,
			StateDir:      stateDir,
			HostID:        func() string { return "h1" },
			IsLiveSession: func(_, _ string) bool { return true },
		})
		if err != nil {
			t.Fatalf("NewInbox: %v", err)
		}
		_ = inbox.PollOnce(context.Background())
		if _, err := os.Stat(filepath.Join(outsideDir, "s2")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("symlink inbox/claude was followed")
		}
	})

	// Case 3: acked/ is a symlink, and a file inside real acked/ is a symlink.
	t.Run("symlink_acked_dir_and_file", func(t *testing.T) {
		stateDir1 := t.TempDir()
		if err := os.Symlink(outsideDir, filepath.Join(stateDir1, "acked")); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		c1 := &fakeInboxClient{}
		in1, err := mesh.NewInbox(mesh.InboxConfig{
			Client:        c1,
			StateDir:      stateDir1,
			HostID:        func() string { return "h1" },
			IsLiveSession: func(_, _ string) bool { return true },
		})
		if err != nil {
			t.Fatalf("NewInbox: %v", err)
		}
		if err := in1.FlushAcksOnce(context.Background()); err != nil {
			t.Fatalf("FlushAcksOnce: %v", err)
		}
		if len(c1.allAcks()) != 0 {
			t.Fatalf("symlink acked/ was followed: %+v", c1.allAcks())
		}
		if _, err := os.Stat(outsideFile); err != nil {
			t.Fatalf("outsideFile was touched: %v", err)
		}

		// File inside acked/ is a symlink.
		stateDir2 := t.TempDir()
		ackedDir := filepath.Join(stateDir2, "acked")
		if err := os.MkdirAll(ackedDir, 0o700); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		symFile := filepath.Join(ackedDir, "linked.json")
		if err := os.Symlink(outsideFile, symFile); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		c2 := &fakeInboxClient{}
		in2, err := mesh.NewInbox(mesh.InboxConfig{
			Client:        c2,
			StateDir:      stateDir2,
			HostID:        func() string { return "h1" },
			IsLiveSession: func(_, _ string) bool { return true },
		})
		if err != nil {
			t.Fatalf("NewInbox: %v", err)
		}
		if err := in2.FlushAcksOnce(context.Background()); err != nil {
			t.Fatalf("FlushAcksOnce: %v", err)
		}
		if len(c2.allAcks()) != 0 {
			t.Fatalf("symlink file in acked/ was followed: %+v", c2.allAcks())
		}
		if _, err := os.Lstat(symFile); err != nil {
			t.Fatalf("symlink in acked/ should not have been deleted: %v", err)
		}
	})
}

func TestInbox_HousekeepRemovesStaleDirsKeepsLiveAndRecent(t *testing.T) {
	stateDir := t.TempDir()
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)

	liveDir := filepath.Join(stateDir, "inbox", "claude", "live-sess")
	recentDir := filepath.Join(stateDir, "inbox", "claude", "recent-sess")
	staleRestartDir := filepath.Join(stateDir, "inbox", "codex", "pre-restart-stale")
	for _, d := range []string{liveDir, recentDir, staleRestartDir} {
		writeJSON(t, filepath.Join(d, "1-d.json"), `{"delivery_id":"d"}`)
	}
	// Backdate staleRestartDir mtime to 25h ago (simulates leftover dir from before restart).
	oldTime := now.Add(-25 * time.Hour)
	if err := os.Chtimes(staleRestartDir, oldTime, oldTime); err != nil {
		t.Fatalf("chtimes: %v", err)
	}

	// Also plant a symlink inside inbox/claude/ that must never be followed or deleted.
	outside := t.TempDir()
	writeJSON(t, filepath.Join(outside, "keep.json"), `{}`)
	symSession := filepath.Join(stateDir, "inbox", "claude", "sym-sess")
	if runtime.GOOS != "windows" {
		if err := os.Symlink(outside, symSession); err != nil {
			t.Fatalf("symlink: %v", err)
		}
	}

	liveSet := map[string]bool{
		"claude/live-sess":   true,
		"claude/recent-sess": true,
	}
	inbox, err := mesh.NewInbox(mesh.InboxConfig{
		Client:        &fakeInboxClient{},
		StateDir:      stateDir,
		HostID:        func() string { return "h1" },
		IsLiveSession: func(tool, sid string) bool { return liveSet[tool+"/"+sid] },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewInbox: %v", err)
	}

	// Pass 1 at t=0: live-sess and recent-sess recorded as live; pre-restart-stale removed.
	inbox.HousekeepOnce()
	if _, err := os.Stat(staleRestartDir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("staleRestartDir (>24h old mtime) should have been removed, stat err = %v", err)
	}
	for _, keep := range []string{liveDir, recentDir} {
		if _, err := os.Stat(keep); err != nil {
			t.Errorf("%s should be kept: %v", keep, err)
		}
	}

	// Mark recent-sess dead and advance 23h -> still kept.
	liveSet["claude/recent-sess"] = false
	now = now.Add(23 * time.Hour)
	inbox.HousekeepOnce()
	if _, err := os.Stat(recentDir); err != nil {
		t.Errorf("recentDir (dead 23h) should still be kept: %v", err)
	}

	// Advance another 2h (25h total since dead) -> recent-sess removed, live-sess kept.
	now = now.Add(2 * time.Hour)
	inbox.HousekeepOnce()
	if _, err := os.Stat(recentDir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("recentDir (dead 25h) should be removed, stat err = %v", err)
	}
	if _, err := os.Stat(liveDir); err != nil {
		t.Errorf("liveDir should still be kept: %v", err)
	}
	if runtime.GOOS != "windows" {
		if _, err := os.Stat(filepath.Join(outside, "keep.json")); err != nil {
			t.Errorf("symlink target must never be deleted: %v", err)
		}
	}
}

func TestReporter_StartsInboxOnceHostIDKnownAndStopsCleanly(t *testing.T) {
	live := os.Getpid()
	stateDir := t.TempDir()
	claudeDir := t.TempDir()
	repoDir := "/work/neura"

	installFakeGit(t, map[string][2]string{
		repoDir: {"https://github.com/abhirupghosh/neura.git", "feat/19-mesh-s07"},
	})
	writeJSON(t, filepath.Join(claudeDir, fmt.Sprintf("%d.json", live)), fmt.Sprintf(`{
		"pid": %d,
		"sessionId": "live-sess-1",
		"cwd": %q,
		"status": "idle"
	}`, live, repoDir))

	// Pre-populate an acked file so we verify the ack loop runs too? No, Reporter's
	// default ack interval is 2s, so we test poll delivery + clean shutdown here.
	var inboxPolls atomic.Int32
	delivered := make(chan struct{}, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/agent-mesh/hosts/report":
			_, _ = io.ReadAll(r.Body)
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"host_id":"host-int-1","sessions":[{"tool":"claude","external_session_id":"live-sess-1","session_id":"uuid-1"}],"poll_after_seconds":10}`)
		case r.Method == http.MethodGet && r.URL.Path == "/api/agent-mesh/hosts/host-int-1/inbox":
			n := inboxPolls.Add(1)
			if n == 1 {
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, `{"deliveries":[{"delivery_id":"d-int-1","route":"hook","session":{"tool":"claude","external_session_id":"live-sess-1"},"envelope":{"delivery_id":"d-int-1","sent_at":"2026-11-29T16:00:00Z","body":"hi"}}]}`)
				select {
				case delivered <- struct{}{}:
				default:
				}
				return
			}
			// Simulate long-poll holding until client cancels ctx.
			<-r.Context().Done()
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := uploader.New(srv.URL, "sk-test", 5*time.Second)
	rep, err := mesh.New(mesh.Config{
		Hostname:           "int-box",
		ReportInterval:     50 * time.Millisecond,
		RepoOwnerAllowlist: []string{"abhirupghosh"},
		StateDir:           stateDir,
		ClaudeSessionsDir:  claudeDir,
		T3UserdataDir:      t.TempDir(),
		Uploader:           client,
	})
	if err != nil {
		t.Fatalf("mesh.New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rep.Start(ctx) }()

	select {
	case <-delivered:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatalf("timed out waiting for inbox poll after host_id learned")
	}

	wantPath := filepath.Join(stateDir, "inbox", "claude", "live-sess-1",
		fmt.Sprintf("%d-d-int-1.json", time.Date(2026, 11, 29, 16, 0, 0, 0, time.UTC).UnixMilli()))
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(wantPath); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Stat(wantPath); err != nil {
		cancel()
		t.Fatalf("expected inbox file %s to be written: %v", wantPath, err)
	}

	// Cancelling ctx must unblock the held long-poll and exit Reporter.Start cleanly.
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Reporter.Start returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Reporter.Start did not exit promptly after ctx cancel")
	}
}

func TestInbox_NewInboxValidation(t *testing.T) {
	if _, err := mesh.NewInbox(mesh.InboxConfig{}); err == nil {
		t.Error("expected error when Client is nil")
	}
	if _, err := mesh.NewInbox(mesh.InboxConfig{Client: &fakeInboxClient{}}); err == nil {
		t.Error("expected error when Reporter and HostID are both nil")
	}
	if _, err := mesh.NewInbox(mesh.InboxConfig{
		Client: &fakeInboxClient{},
		HostID: func() string { return "h" },
	}); err == nil {
		t.Error("expected error when Reporter and IsLiveSession are both nil")
	}
}

func TestInbox_AckLoopRunsInStart(t *testing.T) {
	stateDir := t.TempDir()
	ackedDir := filepath.Join(stateDir, "acked")
	ackFile := filepath.Join(ackedDir, "1-d99.json")
	writeJSON(t, ackFile, `{"delivery_id":"d99"}`)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	client := &fakeInboxClient{
		pollFn: func(ctx context.Context, _ string, _ int) (mesh.InboxResponse, error) {
			<-ctx.Done()
			return mesh.InboxResponse{}, ctx.Err()
		},
	}
	inbox, err := mesh.NewInbox(mesh.InboxConfig{
		Client:            client,
		StateDir:          stateDir,
		HostID:            func() string { return "h1" },
		IsLiveSession:     func(_, _ string) bool { return true },
		AckInterval:       15 * time.Millisecond,
		HousekeepInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("NewInbox: %v", err)
	}

	done := make(chan error, 1)
	go func() { done <- inbox.Start(ctx) }()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(ackFile); errors.Is(err, os.ErrNotExist) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Start: %v", err)
	}
	if _, err := os.Stat(ackFile); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected ackFile to be deleted by ack loop, stat err = %v", err)
	}
	acks := client.allAcks()
	if len(acks) != 1 || acks[0].DeliveryID != "d99" || acks[0].Status != "delivered" || acks[0].Via != "hook" {
		t.Fatalf("unexpected acks: %+v", acks)
	}
}

type fakeWakeAdapter struct {
	name      string
	available bool
	canWake   func(adapters.Target) bool
	wakeFn    func(ctx context.Context, t adapters.Target, text string) error

	mu    sync.Mutex
	calls []struct {
		target adapters.Target
		text   string
	}
}

func (f *fakeWakeAdapter) Name() string    { return f.name }
func (f *fakeWakeAdapter) Available() bool { return f.available }
func (f *fakeWakeAdapter) CanWake(t adapters.Target) bool {
	if f.canWake == nil {
		return true
	}
	return f.canWake(t)
}
func (f *fakeWakeAdapter) Wake(ctx context.Context, t adapters.Target, text string) error {
	f.mu.Lock()
	f.calls = append(f.calls, struct {
		target adapters.Target
		text   string
	}{target: t, text: text})
	f.mu.Unlock()
	if f.wakeFn != nil {
		return f.wakeFn(ctx, t, text)
	}
	return nil
}

func TestInbox_WakeDeliverySuccessAndError(t *testing.T) {
	t.Run("wake_success_acks_delivered_without_inbox_file", func(t *testing.T) {
		stateDir := t.TempDir()
		env := json.RawMessage(`{
			"delivery_id":"d-wake-ok",
			"message_id":"msg-ok-1",
			"thread_id":"th-1",
			"kind":"question",
			"trust":"peer",
			"from":{"type":"agent","user_id":"u1","display_name":"Jordan","tool":"codex","ticket_id":"abhirupghosh/neura#420"},
			"body":"Did the migration run?",
			"sent_at":"2026-11-29T18:00:00Z"
		}`)

		var gotDeadline bool
		ad := &fakeWakeAdapter{
			name:      "fake",
			available: true,
			wakeFn: func(ctx context.Context, _ adapters.Target, _ string) error {
				_, gotDeadline = ctx.Deadline()
				return nil
			},
		}
		client := &fakeInboxClient{
			pollFn: func(_ context.Context, _ string, _ int) (mesh.InboxResponse, error) {
				return mesh.InboxResponse{
					Deliveries: []mesh.InboxDelivery{{
						DeliveryID: "d-wake-ok",
						Route:      "wake",
						Session:    mesh.InboxSession{Tool: "claude", ExternalSessionID: "sess-idle"},
						Envelope:   env,
					}},
				}, nil
			},
		}

		inbox, err := mesh.NewInbox(mesh.InboxConfig{
			Client:   client,
			StateDir: stateDir,
			Adapters: adapters.NewRegistry(ad),
			HostID:   func() string { return "h1" },
			LiveTarget: func(tool, sid string) (adapters.Target, bool) {
				if tool == "claude" && sid == "sess-idle" {
					return adapters.Target{Tool: tool, ExternalSessionID: sid, Surface: "terminal", State: "idle"}, true
				}
				return adapters.Target{}, false
			},
		})
		if err != nil {
			t.Fatalf("NewInbox: %v", err)
		}
		if err := inbox.PollOnce(context.Background()); err != nil {
			t.Fatalf("PollOnce: %v", err)
		}

		if len(ad.calls) != 1 {
			t.Fatalf("wake calls = %d, want 1", len(ad.calls))
		}
		if !gotDeadline {
			t.Errorf("expected wake context to carry a timeout deadline")
		}
		if !strings.Contains(ad.calls[0].text, "[Neura agent mesh] 1 new message.") ||
			!strings.Contains(ad.calls[0].text, "Did the migration run?") ||
			!strings.Contains(ad.calls[0].text, `Reply: neura mesh reply msg-ok-1 --from claude/sess-idle "<answer>"`) {
			t.Errorf("unexpected rendered wake text:\n%s", ad.calls[0].text)
		}

		if _, err := os.Stat(filepath.Join(stateDir, "inbox")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("wake success must not write inbox file, stat err = %v", err)
		}

		acks := client.allAcks()
		if len(acks) != 1 || acks[0].DeliveryID != "d-wake-ok" || acks[0].Status != "delivered" || acks[0].Via != "wake:fake" || acks[0].Detail != nil {
			t.Fatalf("unexpected acks: %+v", acks)
		}
	})

	t.Run("wake_error_acks_failed_with_detail", func(t *testing.T) {
		stateDir := t.TempDir()
		ad := &fakeWakeAdapter{
			name:      "fake",
			available: true,
			wakeFn: func(_ context.Context, _ adapters.Target, _ string) error {
				return errors.New("adapter timed out talking to process")
			},
		}
		client := &fakeInboxClient{
			pollFn: func(_ context.Context, _ string, _ int) (mesh.InboxResponse, error) {
				return mesh.InboxResponse{
					Deliveries: []mesh.InboxDelivery{{
						DeliveryID: "d-wake-err",
						Route:      "wake",
						Session:    mesh.InboxSession{Tool: "claude", ExternalSessionID: "sess-idle"},
						Envelope:   json.RawMessage(`{"delivery_id":"d-wake-err","message_id":"m-err","body":"ping"}`),
					}},
				}, nil
			},
		}

		inbox, err := mesh.NewInbox(mesh.InboxConfig{
			Client:   client,
			StateDir: stateDir,
			Adapters: adapters.NewRegistry(ad),
			HostID:   func() string { return "h1" },
			LiveTarget: func(tool, sid string) (adapters.Target, bool) {
				return adapters.Target{Tool: tool, ExternalSessionID: sid, Surface: "terminal", State: "idle"}, true
			},
		})
		if err != nil {
			t.Fatalf("NewInbox: %v", err)
		}
		if err := inbox.PollOnce(context.Background()); err != nil {
			t.Fatalf("PollOnce: %v", err)
		}

		if _, err := os.Stat(filepath.Join(stateDir, "inbox")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("wake failure must not write inbox file, stat err = %v", err)
		}

		acks := client.allAcks()
		if len(acks) != 1 || acks[0].DeliveryID != "d-wake-err" || acks[0].Status != "failed" || acks[0].Via != "wake:fake" || acks[0].Detail == nil || !strings.Contains(*acks[0].Detail, "adapter timed out") {
			t.Fatalf("unexpected acks: %+v", acks)
		}
	})
}

func TestInbox_NonT3BusyWakeFallsBackToInboxFile(t *testing.T) {
	stateDir := t.TempDir()
	now := time.Date(2026, 11, 29, 19, 0, 0, 0, time.UTC)
	env := json.RawMessage(`{"delivery_id":"d-busy-wake","message_id":"m-busy","body":"check tests"}`)

	ad := &fakeWakeAdapter{name: "fake", available: true}
	client := &fakeInboxClient{
		pollFn: func(_ context.Context, _ string, _ int) (mesh.InboxResponse, error) {
			return mesh.InboxResponse{
				Deliveries: []mesh.InboxDelivery{{
					DeliveryID: "d-busy-wake",
					Route:      "wake",
					Session:    mesh.InboxSession{Tool: "claude", ExternalSessionID: "sess-busy"},
					Envelope:   env,
				}},
			}, nil
		},
	}

	inbox, err := mesh.NewInbox(mesh.InboxConfig{
		Client:   client,
		StateDir: stateDir,
		Adapters: adapters.NewRegistry(ad),
		HostID:   func() string { return "h1" },
		LiveTarget: func(tool, sid string) (adapters.Target, bool) {
			return adapters.Target{Tool: tool, ExternalSessionID: sid, Surface: "terminal", State: "busy"}, true
		},
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewInbox: %v", err)
	}
	if err := inbox.PollOnce(context.Background()); err != nil {
		t.Fatalf("PollOnce: %v", err)
	}

	if len(ad.calls) != 0 {
		t.Fatalf("busy non-T3 session must not be woken, got %d calls", len(ad.calls))
	}
	if len(client.allAcks()) != 0 {
		t.Fatalf("fallback inbox write must not send immediate acks, got %+v", client.allAcks())
	}

	wantPath := filepath.Join(stateDir, "inbox", "claude", "sess-busy", fmt.Sprintf("%d-d-busy-wake.json", now.UnixMilli()))
	got, err := os.ReadFile(wantPath)
	if err != nil {
		t.Fatalf("expected fallback inbox file at %s: %v", wantPath, err)
	}
	if string(got) != string(env) {
		t.Errorf("fallback inbox content = %s, want %s", got, env)
	}
}

func TestInbox_T3HookDeliveryUsesT3Adapter(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell fake t3 test is unix-only")
	}

	stateDir := t.TempDir()
	binDir := t.TempDir()
	argsFile := filepath.Join(binDir, "args.txt")
	stdinFile := filepath.Join(binDir, "stdin.txt")

	t3Bin := filepath.Join(binDir, "t3")
	script := fmt.Sprintf(`#!/bin/sh
printf '%%s\n' "$@" > %q
cat > %q
echo '{"ok":true}'
`, argsFile, stdinFile)
	if err := os.WriteFile(t3Bin, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake t3: %v", err)
	}

	env := json.RawMessage(`{
		"delivery_id":"d-t3-hook",
		"message_id":"msg-t3-1",
		"kind":"note",
		"trust":"owner",
		"from":{"type":"human","display_name":"Abhirup"},
		"body":"Please also update the README."
	}`)
	client := &fakeInboxClient{
		pollFn: func(_ context.Context, _ string, _ int) (mesh.InboxResponse, error) {
			return mesh.InboxResponse{
				Deliveries: []mesh.InboxDelivery{{
					DeliveryID: "d-t3-hook",
					Route:      "hook",
					Session:    mesh.InboxSession{Tool: "antigravity", ExternalSessionID: "mcp:launch:deadbeef"},
					Envelope:   env,
				}},
			}, nil
		},
	}

	t3Adapter := adapters.NewT3Adapter(t3Bin, func() bool { return true })
	inbox, err := mesh.NewInbox(mesh.InboxConfig{
		Client:   client,
		StateDir: stateDir,
		Adapters: adapters.NewRegistry(t3Adapter),
		HostID:   func() string { return "h1" },
		LiveTarget: func(tool, sid string) (adapters.Target, bool) {
			return adapters.Target{
				Tool:              tool,
				ExternalSessionID: sid,
				Surface:           "t3",
				State:             "busy",
			}, true
		},
	})
	if err != nil {
		t.Fatalf("NewInbox: %v", err)
	}
	if err := inbox.PollOnce(context.Background()); err != nil {
		t.Fatalf("PollOnce: %v", err)
	}

	gotArgsRaw, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatalf("expected fake t3 to run: %v", err)
	}
	if got := strings.TrimSpace(string(gotArgsRaw)); got != "thread\nsend\nmcp:launch:deadbeef\n-\n--json" {
		t.Errorf("t3 args = %q", got)
	}
	gotStdin, err := os.ReadFile(stdinFile)
	if err != nil {
		t.Fatalf("read stdin: %v", err)
	}
	if !strings.Contains(string(gotStdin), "Please also update the README.") ||
		!strings.Contains(string(gotStdin), "OWNER | note | from Abhirup (human)") {
		t.Errorf("unexpected t3 stdin:\n%s", string(gotStdin))
	}
	if _, err := os.Stat(filepath.Join(stateDir, "inbox")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("T3 delivery must not write inbox file, stat err = %v", err)
	}

	acks := client.allAcks()
	if len(acks) != 1 || acks[0].DeliveryID != "d-t3-hook" || acks[0].Status != "delivered" || acks[0].Via != "wake:t3" || acks[0].Detail != nil {
		t.Fatalf("unexpected acks: %+v", acks)
	}
}
