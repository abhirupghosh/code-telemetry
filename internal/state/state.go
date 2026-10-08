package state

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type FileState struct {
	Source       string    `json:"source"`
	Path         string    `json:"path"`
	Inode        uint64    `json:"inode"`
	SyncedOffset int64     `json:"synced_offset"`
	Size         int64     `json:"size"`
	MtimeUnix    int64     `json:"mtime_unix,omitempty"`
	LastSyncedAt time.Time `json:"last_synced_at"`
}

type Store struct {
	path string
	mu   sync.Mutex
	// flushMu serialises Flush. Two concurrent flushes would share the
	// same tmp file, and the older snapshot could be renamed over the
	// newer one while flushedVersion records the newer — leaving stale
	// offsets on disk until the next Put.
	flushMu sync.Mutex
	// version increments on every Put. flushedVersion is the value of
	// version at the start of the last successful disk write. The store
	// is "dirty" iff version != flushedVersion. We use a counter rather
	// than a bool so we can safely release the lock during I/O: if a Put
	// lands mid-flush it bumps version, and the post-write reconciliation
	// notices the mismatch and leaves the store dirty for the next tick.
	version        uint64
	flushedVersion uint64
	data           map[string]FileState
}

func key(source, path string) string { return source + "|" + path }

func Open(path string) (*Store, error) {
	s := &Store{path: path, data: map[string]FileState{}}
	if data, err := os.ReadFile(path); err == nil {
		_ = json.Unmarshal(data, &s.data)
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) Get(source, path string) (FileState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[key(source, path)]
	return v, ok
}

func (s *Store) Put(f FileState) {
	s.mu.Lock()
	s.data[key(f.Source, f.Path)] = f
	s.version++
	s.mu.Unlock()
}

// Flush serialises the current state to disk atomically. The mutex is
// held only long enough to snapshot the map (shallow copy — FileState is
// a value type, so this is safe) and read the current version counter.
// Marshal + WriteFile + Rename run with the lock released so concurrent
// Put callers are never blocked by slow disk I/O. After a successful
// rename we briefly re-acquire the lock and only mark the store clean
// if no Put landed mid-flush — otherwise the next Flush will pick up
// the new writes.
func (s *Store) Flush() error {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	s.mu.Lock()
	if s.version == s.flushedVersion {
		s.mu.Unlock()
		return nil
	}
	snapshotVersion := s.version
	snapshot := make(map[string]FileState, len(s.data))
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
