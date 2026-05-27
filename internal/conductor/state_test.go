package conductor

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestStateFile_RoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "conductor.json")

	s, err := loadStateFile(path)
	if err != nil {
		t.Fatal(err)
	}
	stamp, _ := time.Parse(time.RFC3339, "2026-05-27T10:00:00Z")
	s.recordEmitted("sess-1", stamp)
	if err := s.flush(); err != nil {
		t.Fatal(err)
	}

	s2, err := loadStateFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !s2.alreadyEmitted("sess-1", stamp) {
		t.Error("expected sess-1 to be deduped after reload")
	}
	if s2.alreadyEmitted("sess-2", stamp) {
		t.Error("sess-2 was never recorded, should not be deduped")
	}
	if got := s2.emittedWatermark(); !got.Equal(stamp) {
		t.Errorf("emitted watermark = %v, want %v", got, stamp)
	}
}

func TestStateFile_NewerWatermarkAdvances(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "conductor.json")
	s, _ := loadStateFile(path)

	older, _ := time.Parse(time.RFC3339, "2026-05-26T10:00:00Z")
	newer, _ := time.Parse(time.RFC3339, "2026-05-27T10:00:00Z")
	s.recordEmitted("sess-1", older)
	s.recordEmitted("sess-2", newer)
	// Re-record the older one: emitted watermark must NOT regress.
	s.recordEmitted("sess-3", older)

	if got := s.emittedWatermark(); !got.Equal(newer) {
		t.Errorf("watermark regressed: got %v, want %v", got, newer)
	}
}

func TestStateFile_DedupSameTimestampNoRepeat(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "conductor.json")
	s, _ := loadStateFile(path)
	stamp, _ := time.Parse(time.RFC3339, "2026-05-27T10:00:00Z")

	if s.alreadyEmitted("sess-1", stamp) {
		t.Fatal("first observation should not be deduped")
	}
	s.recordEmitted("sess-1", stamp)
	if !s.alreadyEmitted("sess-1", stamp) {
		t.Fatal("second observation of same timestamp should be deduped")
	}
	// Advancing the timestamp triggers a fresh emission.
	advanced := stamp.Add(time.Minute)
	if s.alreadyEmitted("sess-1", advanced) {
		t.Fatal("advanced timestamp should not be deduped")
	}
}

func TestStateFile_CorruptStartsFresh(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "conductor.json")
	if err := os.WriteFile(path, []byte("garbage{{"), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := loadStateFile(path)
	if err != nil {
		t.Fatalf("expected recovery, got %v", err)
	}
	if len(s.data.SessionWatermark) != 0 {
		t.Fatal("expected empty session map after corrupt load")
	}
}

func TestStateFile_FlushSkippedWhenClean(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "conductor.json")
	s, err := loadStateFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("expected no file, got err=%v", err)
	}
}

func TestStateFile_AtomicWrite(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "conductor.json")
	s, err := loadStateFile(path)
	if err != nil {
		t.Fatal(err)
	}
	stamp := time.Now().UTC().Truncate(time.Second)
	s.recordEmitted("sess-1", stamp)
	if err := s.flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Errorf(".tmp not cleaned: err=%v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var parsed conductorState
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("invalid json: %v", err)
	}
	if _, ok := parsed.SessionWatermark["sess-1"]; !ok {
		t.Fatal("session_watermark missing key")
	}
}

func TestStateFile_CoverageGapOnce(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "conductor.json")
	s, _ := loadStateFile(path)
	if s.coverageGapEmitted() {
		t.Fatal("fresh state should not be flagged")
	}
	s.markCoverageGapEmitted()
	if !s.coverageGapEmitted() {
		t.Fatal("flag should be set after mark")
	}
	if err := s.flush(); err != nil {
		t.Fatal(err)
	}
	s2, _ := loadStateFile(path)
	if !s2.coverageGapEmitted() {
		t.Fatal("flag should survive reload")
	}
}

func TestIdempotencyKey_Stable(t *testing.T) {
	stamp, _ := time.Parse(time.RFC3339, "2026-05-27T10:00:00Z")
	k1 := idempotencyKey("sess-1", stamp)
	k2 := idempotencyKey("sess-1", stamp)
	if k1 != k2 {
		t.Errorf("non-deterministic key: %s vs %s", k1, k2)
	}
	if len(k1) != 64 {
		t.Errorf("hex key length = %d, want 64", len(k1))
	}
	// Different timestamp → different key.
	other := stamp.Add(time.Second)
	if idempotencyKey("sess-1", other) == k1 {
		t.Error("key did not change with timestamp")
	}
}

// TestStateFile_ConcurrentRecordAndFlush_NoBlock asserts flush()'s disk
// I/O does not stall concurrent recordEmitted() callers. With the old
// "hold mutex across WriteFile+Rename" pattern, every recordEmitted
// serialised behind a flush; with the snapshot pattern the lock is
// held only for the brief deep-copy of conductorState.
func TestStateFile_ConcurrentRecordAndFlush_NoBlock(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "conductor.json")
	s, err := loadStateFile(path)
	if err != nil {
		t.Fatal(err)
	}

	base, _ := time.Parse(time.RFC3339, "2026-05-27T10:00:00Z")
	// Seed enough state that marshal+write isn't trivial.
	for i := 0; i < 500; i++ {
		s.recordEmitted("seed-"+strconv.Itoa(i), base.Add(time.Duration(i)*time.Second))
	}
	if err := s.flush(); err != nil {
		t.Fatal(err)
	}

	const writers = 32
	const perWriter = 100

	start := make(chan struct{})
	done := make(chan time.Duration, writers)

	var wg sync.WaitGroup
	wg.Add(writers + 1)

	for w := 0; w < writers; w++ {
		w := w
		go func() {
			defer wg.Done()
			<-start
			t0 := time.Now()
			for i := 0; i < perWriter; i++ {
				sess := "hot-" + strconv.Itoa(w) + "-" + strconv.Itoa(i)
				s.recordEmitted(sess, base.Add(time.Duration(w*perWriter+i)*time.Millisecond))
			}
			done <- time.Since(t0)
		}()
	}
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 30; i++ {
			if err := s.flush(); err != nil {
				t.Errorf("flush during concurrent records: %v", err)
				return
			}
		}
	}()

	close(start)
	wg.Wait()
	close(done)

	const budget = 2 * time.Second
	var slowest time.Duration
	for d := range done {
		if d > slowest {
			slowest = d
		}
	}
	if slowest > budget {
		t.Fatalf("slowest writer took %v, exceeds budget %v (flush is blocking records)", slowest, budget)
	}

	if err := s.flush(); err != nil {
		t.Fatalf("final flush: %v", err)
	}
	// Spot-check that all writers' records are present.
	for w := 0; w < writers; w++ {
		for i := 0; i < perWriter; i++ {
			sess := "hot-" + strconv.Itoa(w) + "-" + strconv.Itoa(i)
			stamp := base.Add(time.Duration(w*perWriter+i) * time.Millisecond)
			if !s.alreadyEmitted(sess, stamp) {
				t.Fatalf("missing record %s @ %v", sess, stamp)
			}
		}
	}
}

func TestAlreadyEmitted_GuardsBlankInputs(t *testing.T) {
	dir := t.TempDir()
	s, _ := loadStateFile(filepath.Join(dir, "c.json"))
	stamp, _ := time.Parse(time.RFC3339, "2026-05-27T10:00:00Z")
	if !s.alreadyEmitted("", stamp) {
		t.Error("blank session id should be treated as already-emitted (skip)")
	}
	if !s.alreadyEmitted("sess-1", time.Time{}) {
		t.Error("zero timestamp should be treated as already-emitted (skip)")
	}
}
