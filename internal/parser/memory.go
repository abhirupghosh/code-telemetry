package parser

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

// memoryHashCap bounds how many bytes we read to hash a memory file.
// Growth tracking uses the on-disk size; the hash is a change detector,
// not a full-content ingest. Session logs can grow past this.
const memoryHashCap int64 = 64 * 1024

// MemoryFileStat is the payload shipped for a generated memory file.
// Markdown bodies up to memoryHashCap are included so a session can
// audit exactly what the harness had on disk. Larger files stay
// hash+size only.
type MemoryFileStat struct {
	Kind        string `json:"kind"`
	Path        string `json:"path"`
	Rel         string `json:"rel"`
	Bytes       int64  `json:"bytes"`
	Lines       int    `json:"lines"`
	SHA256      string `json:"sha256"`
	HashCapped  bool   `json:"hash_capped,omitempty"`
	MtimeUnix   int64  `json:"mtime_unix"`
	Scope       string `json:"scope"`
	Role        string `json:"role,omitempty"`
	ProjectKey  string `json:"project_key,omitempty"`
	Store       string `json:"store"`
	SessionKind string `json:"session_kind"`
	Content     string `json:"content,omitempty"`
}

// StatMemoryFile builds one session_meta event for a memory file or
// opaque store. Markdown is hashed (capped) and the body is included
// when it fits memoryHashCap; sqlite is size-only.
func StatMemoryFile(tool Tool, sessionID, path, rel, scope, role, projectKey string, size, mtime int64, storeOnly bool) (Event, error) {
	stat := MemoryFileStat{
		Kind:        "memory_file",
		Path:        path,
		Rel:         rel,
		Bytes:       size,
		MtimeUnix:   mtime,
		Scope:       scope,
		Role:        role,
		ProjectKey:  projectKey,
		Store:       "markdown",
		SessionKind: "memory",
	}
	if storeOnly {
		stat.Store = "sqlite"
		stat.SHA256 = sizeHash(path, size, mtime)
	} else {
		sum, lines, body, capped, err := readMemoryFile(path, size)
		if err != nil {
			return Event{}, err
		}
		stat.SHA256 = sum
		stat.Lines = lines
		stat.HashCapped = capped
		if !capped {
			stat.Content = string(body)
		}
	}
	payload, err := json.Marshal(stat)
	if err != nil {
		return Event{}, err
	}
	ts := time.Unix(0, mtime).UTC()
	if mtime == 0 {
		ts = time.Unix(0, 0).UTC()
	}
	et := EventSessionMeta
	return Event{
		ExternalSessionID: sessionID,
		Tool:              tool,
		Type:              et,
		OccurredAt:        ts,
		IdempotencyKey:    MakeIdempotencyKey(sessionID, et, ts, stat.SHA256),
		Payload:           payload,
	}, nil
}

func readMemoryFile(path string, size int64) (sum string, lines int, body []byte, capped bool, err error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, nil, false, err
	}
	defer f.Close()
	want := size
	if want > memoryHashCap {
		want = memoryHashCap
		capped = true
	}
	buf := make([]byte, want)
	n, err := io.ReadFull(f, buf)
	if err != nil && err != io.ErrUnexpectedEOF && err != io.EOF {
		return "", 0, nil, false, err
	}
	buf = buf[:n]
	lines = bytes.Count(buf, []byte{'\n'})
	if n > 0 && buf[n-1] != '\n' {
		lines++
	}
	h := sha256.Sum256(buf)
	if capped {
		sum = hex.EncodeToString(h[:]) + ":" + filepath.Base(path)
		return sizeHash(sum, size, 0), lines, nil, true, nil
	}
	return hex.EncodeToString(h[:]), lines, buf, false, nil
}

func sizeHash(seed string, size, mtime int64) string {
	h := sha256.New()
	_, _ = io.WriteString(h, seed)
	_, _ = io.WriteString(h, ":")
	_, _ = io.WriteString(h, strconv.FormatInt(size, 10))
	_, _ = io.WriteString(h, ":")
	_, _ = io.WriteString(h, strconv.FormatInt(mtime, 10))
	return hex.EncodeToString(h.Sum(nil))
}
