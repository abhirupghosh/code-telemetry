package cwdresolver

import (
	"encoding/json"
	"errors"
	"os"
	"sync"
)

// stateFile is the on-disk JSON map: cwd_hash → CwdContextEntry. We key
// by hash (not raw cwd) because hash already incorporates hostname and is
// a stable idempotency key shared with the server.
type stateFile struct {
	path  string
	mu    sync.Mutex
	dirty bool
	data  map[string]CwdContextEntry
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
	s.dirty = true
	s.mu.Unlock()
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

func (s *stateFile) flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.dirty {
		return nil
	}
	data, err := json.MarshalIndent(s.data, "", "  ")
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
	s.dirty = false
	return nil
}
