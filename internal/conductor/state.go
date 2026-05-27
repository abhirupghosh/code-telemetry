package conductor

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"time"
)

// stateFile is the on-disk dedup index for the reader. It maps each
// claude_session_id we have already emitted to the
// `last_user_message_at` value that triggered that emission. The reader
// uses this to:
//
//  1. Compute a stable idempotency key per (session, message-timestamp)
//     so re-emitting after a crash is a no-op on the backend.
//  2. Decide whether the current poll's row represents new activity.
//     If the watermark in state equals the row's last_user_message_at,
//     nothing changed → skip the upload entirely.
//
// We also track an overall `last_emitted_watermark` (the maximum
// last_user_message_at we have ever emitted), used as the >? predicate
// in the SQL WHERE clause so each poll touches as few rows as possible.
type stateFile struct {
	path string
	mu   sync.Mutex
	// version increments on every mutating call (recordEmitted,
	// markCoverageGapEmitted). flushedVersion is the value of version at
	// the start of the last successful disk write. The store is dirty
	// iff version != flushedVersion. We track a counter (not a bool) so
	// flush() can release the lock during marshal+write+rename without
	// risking a Put-during-flush silently clearing the dirty flag.
	version        uint64
	flushedVersion uint64
	data           conductorState
}

type conductorState struct {
	// SessionWatermark maps claude_session_id → the
	// last_user_message_at (RFC3339Nano UTC) we last emitted for it.
	SessionWatermark map[string]string `json:"session_watermark"`
	// EmittedWatermark is the maximum last_user_message_at across all
	// rows we have emitted. The next SQL query filters on this.
	EmittedWatermark string `json:"emitted_watermark"`
	// CoverageGapEmitted is the once-per-daemon-lifetime guard for the
	// codex coverage diagnostic so we don't flood logs / events.
	CoverageGapEmitted bool `json:"coverage_gap_emitted,omitempty"`
}

func loadStateFile(path string) (*stateFile, error) {
	s := &stateFile{path: path, data: conductorState{SessionWatermark: map[string]string{}}}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return s, nil
		}
		return nil, err
	}
	if len(data) == 0 {
		return s, nil
	}
	if err := json.Unmarshal(data, &s.data); err != nil {
		// Corrupt state — reset rather than refusing to boot. The next
		// poll will re-emit a few rows (idempotency keys make this a
		// no-op on the backend), which is preferable to a hard fail.
		s.data = conductorState{SessionWatermark: map[string]string{}}
	}
	if s.data.SessionWatermark == nil {
		s.data.SessionWatermark = map[string]string{}
	}
	return s, nil
}

// emittedWatermark returns the >? cutoff to use in the next SQL query.
// Zero time when we have never emitted anything, which makes the query
// return every row.
func (s *stateFile) emittedWatermark() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return parseTimeTolerant(s.data.EmittedWatermark)
}

// alreadyEmitted reports whether we've already shipped an entry whose
// last_user_message_at matches this row's. Comparison is done on the
// canonical RFC3339Nano string form to side-step nanosecond-vs-second
// rounding issues.
func (s *stateFile) alreadyEmitted(claudeSessionID string, lastMsg time.Time) bool {
	if claudeSessionID == "" || lastMsg.IsZero() {
		// Defensive: rows without a session_id or timestamp can't be
		// reliably deduped — better to skip than risk re-emitting in a
		// hot loop. The poll filter already excludes NULL timestamps.
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	prev, ok := s.data.SessionWatermark[claudeSessionID]
	if !ok {
		return false
	}
	return prev == lastMsg.UTC().Format(time.RFC3339Nano)
}

// recordEmitted updates the per-session watermark and bumps the overall
// emitted watermark if this row is the newest we've ever shipped.
func (s *stateFile) recordEmitted(claudeSessionID string, lastMsg time.Time) {
	if claudeSessionID == "" || lastMsg.IsZero() {
		return
	}
	stamp := lastMsg.UTC().Format(time.RFC3339Nano)
	s.mu.Lock()
	s.data.SessionWatermark[claudeSessionID] = stamp
	// Compare lexically: same canonical RFC3339Nano UTC form gives
	// correct ordering as a string.
	if stamp > s.data.EmittedWatermark {
		s.data.EmittedWatermark = stamp
	}
	s.version++
	s.mu.Unlock()
}

// markCoverageGapEmitted flips the once-per-lifetime flag.
func (s *stateFile) markCoverageGapEmitted() {
	s.mu.Lock()
	if !s.data.CoverageGapEmitted {
		s.data.CoverageGapEmitted = true
		s.version++
	}
	s.mu.Unlock()
}

func (s *stateFile) coverageGapEmitted() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.data.CoverageGapEmitted
}

// flush serialises state to disk atomically without holding the mutex
// across marshal/write/rename. SessionWatermark is deep-copied (it's a
// map, not a value type) so the marshal pass cannot race with concurrent
// recordEmitted callers. See state.go in package state for the version-
// counter rationale.
func (s *stateFile) flush() error {
	s.mu.Lock()
	if s.version == s.flushedVersion {
		s.mu.Unlock()
		return nil
	}
	snapshotVersion := s.version
	snapshot := conductorState{
		SessionWatermark:   make(map[string]string, len(s.data.SessionWatermark)),
		EmittedWatermark:   s.data.EmittedWatermark,
		CoverageGapEmitted: s.data.CoverageGapEmitted,
	}
	for k, v := range s.data.SessionWatermark {
		snapshot.SessionWatermark[k] = v
	}
	s.mu.Unlock()

	data, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.path); err != nil {
		return err
	}

	s.mu.Lock()
	if snapshotVersion > s.flushedVersion {
		s.flushedVersion = snapshotVersion
	}
	s.mu.Unlock()
	return nil
}

// idempotencyKey returns the sha256(claude_session_id : RFC3339Nano)
// the uploader sends as `X-Telemetry-Idempotency-Key`. Two reads of the
// same Conductor row from two daemons running on the same machine will
// produce the same key, so the backend can store-once / ignore-rest.
func idempotencyKey(claudeSessionID string, lastMsg time.Time) string {
	h := sha256.New()
	h.Write([]byte(claudeSessionID))
	h.Write([]byte{':'})
	if !lastMsg.IsZero() {
		h.Write([]byte(lastMsg.UTC().Format(time.RFC3339Nano)))
	}
	return hex.EncodeToString(h.Sum(nil))
}
