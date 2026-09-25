package commitlog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/abhirupghosh/code-telemetry/internal/state"
)

type fakeUploader struct {
	mu      sync.Mutex
	batches [][]Commit
	err     error
}

func (f *fakeUploader) UploadCommits(_ context.Context, c []Commit) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	cp := append([]Commit(nil), c...)
	f.batches = append(f.batches, cp)
	return nil
}

func (f *fakeUploader) all() []Commit {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []Commit
	for _, b := range f.batches {
		out = append(out, b...)
	}
	return out
}

func sha(i int) string { return fmt.Sprintf("%040x", i) }

func hookLineJSON(i int, tool string, session any) string {
	m := map[string]any{
		"event":           "git_commit",
		"v":               1,
		"sha":             sha(i),
		"repo_remote_url": "https://github.com/abhirupghosh/code-telemetry.git",
		"branch":          "main",
		"cwd":             "/home/u/code/code-telemetry",
		"committed_at":    "2026-09-25T10:00:00+05:30",
		"tool":            tool,
		"session_id":      session,
	}
	b, _ := json.Marshal(m)
	return string(b)
}

type harness struct {
	t     *testing.T
	path  string
	store *state.Store
	up    *fakeUploader
	tl    *Tailer
	now   time.Time
}

func newHarness(t *testing.T, mut func(*Config)) *harness {
	t.Helper()
	dir := t.TempDir()
	st, err := state.Open(filepath.Join(dir, "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, path: filepath.Join(dir, "commit-log.jsonl"), store: st, up: &fakeUploader{}, now: time.Unix(1_800_000_000, 0)}
	cfg := Config{Path: h.path, Uploader: h.up, Store: st, Now: func() time.Time { return h.now }}
	if mut != nil {
		mut(&cfg)
	}
	h.tl, err = New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func (h *harness) appendLines(lines ...string) {
	h.t.Helper()
	f, err := os.OpenFile(h.path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		h.t.Fatal(err)
	}
	defer f.Close()
	for _, l := range lines {
		if _, err := f.WriteString(l + "\n"); err != nil {
			h.t.Fatal(err)
		}
	}
}

func (h *harness) sync() int {
	h.t.Helper()
	n, err := h.tl.SyncOnce(context.Background())
	if err != nil {
		h.t.Fatalf("SyncOnce: %v", err)
	}
	return n
}

func (h *harness) offset() int64 {
	fs, _ := h.store.Get(SourceName, h.path)
	return fs.SyncedOffset
}

func TestMissingFileIsNoop(t *testing.T) {
	h := newHarness(t, nil)
	if n := h.sync(); n != 0 || len(h.up.all()) != 0 {
		t.Fatalf("sent %d", n)
	}
}

func TestShipsWireShapeAndNeverResends(t *testing.T) {
	h := newHarness(t, nil)
	h.appendLines(hookLineJSON(1, "claude", "sess-1"), hookLineJSON(2, "human", nil))
	if n := h.sync(); n != 2 {
		t.Fatalf("sent %d, want 2", n)
	}
	if n := h.sync(); n != 0 {
		t.Fatalf("resent %d", n)
	}
	got := h.up.all()
	b, _ := json.Marshal(got[0])
	want := `{"sha":"` + sha(1) + `","remote_url":"https://github.com/abhirupghosh/code-telemetry.git","branch":"main","cwd":"/home/u/code/code-telemetry","committed_at":"2026-09-25T10:00:00+05:30","tool":"claude","session_id":"sess-1"}`
	if string(b) != want {
		t.Fatalf("wire:\n got %s\nwant %s", b, want)
	}
	if got[1].SessionID != nil || got[1].Tool != "human" {
		t.Fatalf("human commit: %+v", got[1])
	}

	// A fresh tailer on the same state (daemon restart) sends nothing old.
	st2, _ := state.Open(filepath.Join(filepath.Dir(h.path), "state.json"))
	up2 := &fakeUploader{}
	tl2, _ := New(Config{Path: h.path, Uploader: up2, Store: st2})
	h.appendLines(hookLineJSON(3, "codex", nil))
	if n, err := tl2.SyncOnce(context.Background()); err != nil || n != 1 {
		t.Fatalf("after restart sent %d err %v", n, err)
	}
	if up2.all()[0].SHA != sha(3) {
		t.Fatalf("after restart sent %+v", up2.all())
	}
}

func TestMalformedLinesDropped(t *testing.T) {
	h := newHarness(t, nil)
	bad := []string{
		`not json`,
		`{"event":"other","v":1}`,
		strings.Replace(hookLineJSON(10, "claude", nil), `"v":1`, `"v":2`, 1),
		strings.Replace(hookLineJSON(11, "claude", nil), sha(11), "abc", 1),
		strings.Replace(hookLineJSON(12, "claude", nil), sha(12), strings.ToUpper(sha(12)[:39])+"A", 1),
		hookLineJSON(13, "vim", nil),
		strings.Replace(hookLineJSON(14, "claude", nil), `"2026-09-25T10:00:00+05:30"`, `""`, 1),
		strings.Replace(hookLineJSON(15, "claude", nil), `"https://github.com/abhirupghosh/code-telemetry.git"`, `""`, 1),
		strings.Replace(hookLineJSON(16, "claude", nil), `https://github.com`, `https://tok:secret@github.com`, 1),
		strings.Replace(hookLineJSON(17, "claude", nil), `,"session_id":null`, ``, 1),
		hookLineJSON(18, "claude", 42),
		hookLineJSON(19, "claude", strings.Repeat("s", 256)),
		``,
	}
	h.appendLines(append(bad, hookLineJSON(1, "grok", nil))...)
	if n := h.sync(); n != 1 {
		t.Fatalf("sent %d, want 1 (%+v)", n, h.up.all())
	}
	if h.up.all()[0].SHA != sha(1) {
		t.Fatalf("wrong commit sent")
	}
	if st := h.tl.Stats(); st.Dropped != uint64(len(bad)-1) {
		t.Fatalf("dropped %d want %d", st.Dropped, len(bad)-1)
	}
	fi, _ := os.Stat(h.path)
	if h.offset() != fi.Size() {
		t.Fatalf("offset %d size %d", h.offset(), fi.Size())
	}
}

func TestExtraFieldsNeverSent(t *testing.T) {
	line := strings.Replace(hookLineJSON(1, "claude", nil), `{`, `{"message":"secret text","diff":"x",`, 1)
	c, ok := ParseLine([]byte(line))
	if !ok {
		t.Fatal("rejected")
	}
	b, _ := json.Marshal(c)
	for _, bad := range []string{"message", "diff", "event", `"v"`, "repo_remote_url"} {
		if strings.Contains(string(b), bad) {
			t.Fatalf("wire contains %s: %s", bad, b)
		}
	}
}

func TestPartialLineWaits(t *testing.T) {
	h := newHarness(t, nil)
	full := hookLineJSON(1, "claude", nil)
	h.appendLines(hookLineJSON(2, "claude", nil))
	f, _ := os.OpenFile(h.path, os.O_APPEND|os.O_WRONLY, 0o600)
	f.WriteString(full[:20])
	if n := h.sync(); n != 1 {
		t.Fatalf("sent %d", n)
	}
	f.WriteString(full[20:] + "\n")
	f.Close()
	if n := h.sync(); n != 1 || h.up.all()[1].SHA != sha(1) {
		t.Fatalf("partial line not shipped once complete: %d", n)
	}
}

func TestTruncationAndRotation(t *testing.T) {
	h := newHarness(t, nil)
	h.appendLines(hookLineJSON(1, "claude", nil), hookLineJSON(2, "claude", nil))
	h.sync()
	// Truncate in place and write one new line (shorter than before).
	if err := os.Truncate(h.path, 0); err != nil {
		t.Fatal(err)
	}
	h.appendLines(hookLineJSON(3, "claude", nil))
	if n := h.sync(); n != 1 || h.up.all()[2].SHA != sha(3) {
		t.Fatalf("after truncate sent %d", n)
	}
	// Rotate: rename away, new file at the path.
	if err := os.Rename(h.path, h.path+".1"); err != nil {
		t.Fatal(err)
	}
	h.appendLines(hookLineJSON(4, "claude", nil), hookLineJSON(5, "claude", nil))
	if n := h.sync(); n != 2 {
		t.Fatalf("after rotate sent %d", n)
	}
}

func TestBoundedBatches(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.MaxBatch = 3 })
	var lines []string
	for i := 0; i < 10; i++ {
		lines = append(lines, hookLineJSON(i, "claude", nil))
	}
	lines = append(lines, hookLineJSON(0, "claude", nil)) // duplicate sha in a later batch
	h.appendLines(lines...)
	if n := h.sync(); n != 11 {
		t.Fatalf("sent %d", n)
	}
	for _, b := range h.up.batches {
		if len(b) > 3 {
			t.Fatalf("batch of %d", len(b))
		}
	}
}

func TestOversizedLineSkippedWithoutBuffering(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.MaxLineBytes = 1024 })
	huge := strings.Replace(hookLineJSON(9, "claude", nil), `"main"`, `"`+strings.Repeat("b", 200_000)+`"`, 1)
	h.appendLines(huge, hookLineJSON(1, "claude", nil))
	if n := h.sync(); n != 1 || h.up.all()[0].SHA != sha(1) {
		t.Fatalf("sent %d", n)
	}
	if h.tl.Stats().Dropped != 1 {
		t.Fatalf("dropped %d", h.tl.Stats().Dropped)
	}
}

func TestTransientErrorKeepsOffset(t *testing.T) {
	h := newHarness(t, nil)
	h.appendLines(hookLineJSON(1, "claude", nil))
	h.up.err = errors.New("503")
	if _, err := h.tl.SyncOnce(context.Background()); err == nil {
		t.Fatal("want error")
	}
	if h.offset() != 0 {
		t.Fatalf("offset advanced to %d on failure", h.offset())
	}
	h.up.err = nil
	if n := h.sync(); n != 1 {
		t.Fatalf("retry sent %d", n)
	}
}

func TestPermanentErrorSkipsBatch(t *testing.T) {
	h := newHarness(t, nil)
	h.appendLines(hookLineJSON(1, "claude", nil))
	h.up.err = PermanentUploadError{Status: 422}
	h.sync()
	h.up.err = nil
	if n := h.sync(); n != 0 {
		t.Fatalf("resent %d after permanent reject", n)
	}
}

func TestNotFoundPausesWithBackoff(t *testing.T) {
	h := newHarness(t, nil)
	h.appendLines(hookLineJSON(1, "claude", nil))
	h.up.err = EndpointNotFoundError{URL: "x"}
	h.tl.SyncOnce(context.Background())
	if got := h.tl.Stats().PausedTil.Sub(h.now); got != time.Hour {
		t.Fatalf("pause %v", got)
	}
	h.up.err = nil
	if n := h.sync(); n != 0 {
		t.Fatal("sent while paused")
	}
	h.now = h.now.Add(time.Hour + time.Second)
	h.up.err = EndpointNotFoundError{URL: "x"}
	h.tl.SyncOnce(context.Background())
	if got := h.tl.Stats().PausedTil.Sub(h.now); got != 2*time.Hour {
		t.Fatalf("second pause %v", got)
	}
	h.now = h.now.Add(3 * time.Hour)
	h.up.err = nil
	if n := h.sync(); n != 1 {
		t.Fatalf("after pause sent %d", n)
	}
}
