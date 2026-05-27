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
	LastSyncedAt time.Time `json:"last_synced_at"`
}

type Store struct {
	path  string
	mu    sync.Mutex
	dirty bool
	data  map[string]FileState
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
	s.dirty = true
	s.mu.Unlock()
}

func (s *Store) Flush() error {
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
