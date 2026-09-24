package cwdresolver

import (
	"encoding/json"
	"errors"
	"os"
	"sync"
	"time"
)

// stateFile is the on-disk JSON map: cwd_hash → CwdContextEntry. We key
// by hash (not raw cwd) because hash already incorporates hostname and is
// a stable idempotency key shared with the server.
type stateFile struct {
	path string
	mu   sync.Mutex
	// version increments on every put. flushedVersion is the value of
	// version at the start of the last successful disk write. dirty iff
	// version != flushedVersion. Using a counter (not a bool) lets us
	// release the lock during marshal+write+rename and still detect
	// "another put landed mid-flush" so we don't clear dirty prematurely.
	version        uint64
	flushedVersion uint64
	data           map[string]CwdContextEntry
}

func loadStateFile(path string) (*stateFile, error) {
	s := &stateFile{path: path, data: map[string]CwdContextEntry{}}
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
		// Corrupt state file — log via caller and start over rather than
		// refusing to boot.
		s.data = map[string]CwdContextEntry{}
	}
	return s, nil
}

func (s *stateFile) get(hash string) (CwdContextEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[hash]
	return v, ok
}

func (s *stateFile) put(hash string, entry CwdContextEntry) {
	s.mu.Lock()
	s.data[hash] = entry
	s.version++
	s.mu.Unlock()
}

func (s *stateFile) delete(hash string) {
	s.mu.Lock()
	if _, ok := s.data[hash]; ok {
		delete(s.data, hash)
		s.version++
	}
	s.mu.Unlock()
}

// markUploaded flags the given entries as acknowledged by the server,
// provided they were captured no later than sentAt (the captured_at of the
// context that was sent, whole seconds). An entry re-resolved after that
// send stays un-acknowledged: its newer context still has to go out.
func (s *stateFile) markUploaded(hashes []string, sentAt time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, h := range hashes {
		e, ok := s.data[h]
		if !ok || e.Uploaded {
			continue
		}
		if e.CapturedAt.UTC().Truncate(time.Second).After(sentAt) {
			continue
		}
		e.Uploaded = true
		s.data[h] = e
		s.version++
	}
}

func (s *stateFile) snapshot() []CwdContextEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]CwdContextEntry, 0, len(s.data))
	for _, v := range s.data {
		out = append(out, v)
	}
	return out
}

// flush serialises state to disk atomically without holding the mutex
// across the marshal/write/rename. See state.go in package state for the
// rationale — same pattern, same correctness argument.
func (s *stateFile) flush() error {
	s.mu.Lock()
	if s.version == s.flushedVersion {
		s.mu.Unlock()
		return nil
	}
	snapshotVersion := s.version
	snapshot := make(map[string]CwdContextEntry, len(s.data))
	for k, v := range s.data {
		snapshot[k] = v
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
