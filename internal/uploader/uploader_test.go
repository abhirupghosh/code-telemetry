package uploader

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/abhirupghosh/code-telemetry/internal/conductor"
	"github.com/abhirupghosh/code-telemetry/internal/cwdresolver"
	"github.com/abhirupghosh/code-telemetry/internal/version"
)

// recordedRequest snapshots an inbound HTTP request for later assertion. We
// copy the body up front because the test server's body is single-shot.
type recordedRequest struct {
	method  string
	path    string
	headers http.Header
	body    []byte
}

func newRecordingServer(t *testing.T, status int, respBody string) (*httptest.Server, *[]recordedRequest) {
	t.Helper()
	var recorded []recordedRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		recorded = append(recorded, recordedRequest{
			method:  r.Method,
			path:    r.URL.Path,
			headers: r.Header.Clone(),
			body:    b,
		})
		if status == 0 {
			status = http.StatusOK
		}
		w.WriteHeader(status)
		if respBody != "" {
			_, _ = io.WriteString(w, respBody)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &recorded
}

func TestUpload_Success_SetsHeadersAndPath(t *testing.T) {
	t.Parallel()
	srv, recorded := newRecordingServer(t, http.StatusOK, "")
	c := New(srv.URL, "sk-test-token", 5*time.Second)

	ch := Chunk{
		Source:      "claude",
		SessionID:   "sess-1",
		Path:        "/home/u/.claude/projects/foo/bar.jsonl",
		OffsetStart: 100,
		OffsetEnd:   250,
		Data:        []byte(`{"k":"v"}` + "\n"),
	}
	if err := c.Upload(context.Background(), ch); err != nil {
		t.Fatalf("Upload: %v", err)
	}
	if got := len(*recorded); got != 1 {
		t.Fatalf("expected 1 request, got %d", got)
	}
	r := (*recorded)[0]
	if r.method != http.MethodPost {
		t.Errorf("method = %s, want POST", r.method)
	}
	if r.path != "/api/telemetry/claude-codex" {
		t.Errorf("path = %s, want /api/telemetry/claude-codex", r.path)
	}
	if got := r.headers.Get("Authorization"); got != "Bearer sk-test-token" {
		t.Errorf("Authorization = %q, want Bearer sk-test-token", got)
	}
	if got := r.headers.Get("Content-Type"); got != "application/x-ndjson" {
		t.Errorf("Content-Type = %q", got)
	}
	if got := r.headers.Get("X-Telemetry-Source"); got != "claude" {
		t.Errorf("X-Telemetry-Source = %q", got)
	}
	if got := r.headers.Get("X-Telemetry-Session-Id"); got != "sess-1" {
		t.Errorf("X-Telemetry-Session-Id = %q", got)
	}
	if got := r.headers.Get("X-Telemetry-Path-Hash"); got != pathHash(ch.Path) {
		t.Errorf("X-Telemetry-Path-Hash = %q want %q", got, pathHash(ch.Path))
	}
	if got := r.headers.Get("X-Telemetry-Offset-Start"); got != "100" {
		t.Errorf("X-Telemetry-Offset-Start = %q", got)
	}
	if got := r.headers.Get("X-Telemetry-Offset-End"); got != "250" {
		t.Errorf("X-Telemetry-Offset-End = %q", got)
	}
	if got := r.headers.Get("X-Telemetry-Client-Version"); got != version.Version {
		t.Errorf("X-Telemetry-Client-Version = %q want %q", got, version.Version)
	}
	ua := r.headers.Get("User-Agent")
	if !strings.Contains(ua, "code-telemetry/") || !strings.Contains(ua, version.Version) {
		t.Errorf("User-Agent = %q, want it to embed code-telemetry/<version>", ua)
	}
	if string(r.body) != string(ch.Data) {
		t.Errorf("body mismatch: got %q want %q", r.body, ch.Data)
	}
}

func TestUpload_404_Returns_PlainError(t *testing.T) {
	// Upload (the chunk endpoint) does NOT translate 404 to a typed error;
	// it returns a plain fmt.Errorf wrapping the status. Document that
	// contract — the cwd-context endpoint is the one with the typed 404.
	t.Parallel()
	srv, _ := newRecordingServer(t, http.StatusNotFound, "nope")
	c := New(srv.URL, "k", time.Second)
	err := c.Upload(context.Background(), Chunk{Source: "s", SessionID: "x", Path: "/p", Data: []byte("d")})
	if err == nil {
		t.Fatal("expected error on 404")
	}
	if !strings.Contains(err.Error(), "404") {
		t.Errorf("error should mention status: %v", err)
	}
}

func TestUpload_4xx_Returns_Error(t *testing.T) {
	t.Parallel()
	srv, _ := newRecordingServer(t, http.StatusBadRequest, "bad request body")
	c := New(srv.URL, "k", time.Second)
	err := c.Upload(context.Background(), Chunk{Source: "s", SessionID: "x", Path: "/p", Data: []byte("d")})
	if err == nil {
		t.Fatal("expected error on 400")
	}
	if !strings.Contains(err.Error(), "400") {
		t.Errorf("error should mention 400: %v", err)
	}
}

func TestUpload_5xx_Returns_Error(t *testing.T) {
	t.Parallel()
	srv, _ := newRecordingServer(t, http.StatusServiceUnavailable, "down")
	c := New(srv.URL, "k", time.Second)
	err := c.Upload(context.Background(), Chunk{Source: "s", SessionID: "x", Path: "/p", Data: []byte("d")})
	if err == nil {
		t.Fatal("expected error on 503")
	}
	if !strings.Contains(err.Error(), "503") {
		t.Errorf("error should mention 503: %v", err)
	}
}

func TestUpload_NetworkError_ServerClosed(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	url := srv.URL
	srv.Close() // close before we ever issue the request
	c := New(url, "k", time.Second)
	err := c.Upload(context.Background(), Chunk{Source: "s", SessionID: "x", Path: "/p", Data: []byte("d")})
	if err == nil {
		t.Fatal("expected network error")
	}
}

func TestUpload_ContextCancelled(t *testing.T) {
	t.Parallel()
	srv, _ := newRecordingServer(t, http.StatusOK, "")
	c := New(srv.URL, "k", 5*time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := c.Upload(ctx, Chunk{Source: "s", SessionID: "x", Path: "/p", Data: []byte("d")})
	if err == nil {
		t.Fatal("expected error on cancelled context")
	}
}

func TestUploadCwdContext_Success(t *testing.T) {
	t.Parallel()
	srv, recorded := newRecordingServer(t, http.StatusOK, "")
	c := New(srv.URL, "tok", 5*time.Second)

	captured := time.Date(2026, 5, 27, 12, 0, 0, 0, time.UTC)
	entry := cwdresolver.CwdContextEntry{
		Hostname:        "laptop",
		Cwd:             "/home/u/code/proj",
		CwdHash:         "deadbeef",
		Exists:          true,
		IsGitRepo:       true,
		RemoteURL:       "git@github.com:o/r.git",
		RepoSlug:        "o/r",
		Branch:          "main",
		Commit:          "0000000000000000000000000000000000000000",
		CapturedAt:      captured,
		ResolverVersion: 3,
	}
	if err := c.UploadCwdContext(context.Background(), entry); err != nil {
		t.Fatalf("UploadCwdContext: %v", err)
	}

	if got := len(*recorded); got != 1 {
		t.Fatalf("expected 1 request, got %d", got)
	}
	r := (*recorded)[0]
	if r.path != "/api/telemetry/cwd-context" {
		t.Errorf("path = %s", r.path)
	}
	if got := r.headers.Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q", got)
	}
	if got := r.headers.Get("Authorization"); got != "Bearer tok" {
		t.Errorf("Authorization = %q", got)
	}
	if got := r.headers.Get("X-Telemetry-Cwd-Hash"); got != "deadbeef" {
		t.Errorf("X-Telemetry-Cwd-Hash = %q", got)
	}
	if got := r.headers.Get("X-Telemetry-Captured-At"); got != captured.Format(time.RFC3339) {
		t.Errorf("X-Telemetry-Captured-At = %q want %q", got, captured.Format(time.RFC3339))
	}
	if got := r.headers.Get("X-Telemetry-Resolver-Version"); got != strconv.Itoa(3) {
		t.Errorf("X-Telemetry-Resolver-Version = %q", got)
	}

	var decoded cwdresolver.CwdContextEntry
	if err := json.Unmarshal(r.body, &decoded); err != nil {
		t.Fatalf("body not valid CwdContextEntry JSON: %v\n%s", err, r.body)
	}
	if decoded.RepoSlug != entry.RepoSlug || decoded.Branch != entry.Branch || decoded.CwdHash != entry.CwdHash {
		t.Errorf("body round-trip mismatch: got %+v want %+v", decoded, entry)
	}
	if !decoded.CapturedAt.Equal(entry.CapturedAt) {
		t.Errorf("CapturedAt mismatch: got %v want %v", decoded.CapturedAt, entry.CapturedAt)
	}
}

func TestUploadCwdContext_404_TypedEndpointNotFoundError(t *testing.T) {
	t.Parallel()
	srv, _ := newRecordingServer(t, http.StatusNotFound, "")
	c := New(srv.URL, "k", time.Second)
	err := c.UploadCwdContext(context.Background(), cwdresolver.CwdContextEntry{CwdHash: "h"})
	if err == nil {
		t.Fatal("expected error")
	}
	var enf cwdresolver.EndpointNotFoundError
	if !errors.As(err, &enf) {
		t.Fatalf("expected EndpointNotFoundError, got %T: %v", err, err)
	}
	if !strings.Contains(enf.URL, "/api/telemetry/cwd-context") {
		t.Errorf("EndpointNotFoundError.URL = %q, want /api/telemetry/cwd-context", enf.URL)
	}
}

func TestUploadCwdContext_4xx_TypedPermanentUploadError(t *testing.T) {
	t.Parallel()
	cases := []int{http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusConflict}
	for _, status := range cases {
		status := status
		t.Run(http.StatusText(status), func(t *testing.T) {
			t.Parallel()
			srv, _ := newRecordingServer(t, status, "denied")
			c := New(srv.URL, "k", time.Second)
			err := c.UploadCwdContext(context.Background(), cwdresolver.CwdContextEntry{CwdHash: "h"})
			if err == nil {
				t.Fatal("expected error")
			}
			var pe cwdresolver.PermanentUploadError
			if !errors.As(err, &pe) {
				t.Fatalf("expected PermanentUploadError, got %T: %v", err, err)
			}
			if pe.Status != status {
				t.Errorf("PermanentUploadError.Status = %d, want %d", pe.Status, status)
			}
		})
	}
}

func TestUploadCwdContext_5xx_PlainErrorRetryable(t *testing.T) {
	t.Parallel()
	srv, _ := newRecordingServer(t, http.StatusServiceUnavailable, "down")
	c := New(srv.URL, "k", time.Second)
	err := c.UploadCwdContext(context.Background(), cwdresolver.CwdContextEntry{CwdHash: "h"})
	if err == nil {
		t.Fatal("expected error on 5xx")
	}
	// 5xx must NOT be the typed permanent error — that would defeat retry.
	var pe cwdresolver.PermanentUploadError
	if errors.As(err, &pe) {
		t.Errorf("5xx should not be PermanentUploadError, got %v", err)
	}
	var enf cwdresolver.EndpointNotFoundError
	if errors.As(err, &enf) {
		t.Errorf("5xx should not be EndpointNotFoundError, got %v", err)
	}
	if !strings.Contains(err.Error(), "503") {
		t.Errorf("error should mention 503: %v", err)
	}
}

func TestUploadCwdContext_NetworkError(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	url := srv.URL
	srv.Close()
	c := New(url, "k", time.Second)
	err := c.UploadCwdContext(context.Background(), cwdresolver.CwdContextEntry{CwdHash: "h"})
	if err == nil {
		t.Fatal("expected network error")
	}
	// Must not be one of the typed permanent errors — network failures are retryable.
	var pe cwdresolver.PermanentUploadError
	if errors.As(err, &pe) {
		t.Errorf("network error should not be PermanentUploadError, got %v", err)
	}
	var enf cwdresolver.EndpointNotFoundError
	if errors.As(err, &enf) {
		t.Errorf("network error should not be EndpointNotFoundError, got %v", err)
	}
}

func TestUploadConductorSessionMeta_Success(t *testing.T) {
	t.Parallel()
	srv, recorded := newRecordingServer(t, http.StatusOK, "")
	c := New(srv.URL, "tok", 5*time.Second)

	captured := time.Date(2026, 5, 27, 12, 0, 0, 0, time.UTC)
	entry := conductor.ConductorSessionMeta{
		Hostname:        "laptop",
		ClaudeSessionID: "uuid-abc",
		SessionDBID:     "sess-1",
		AgentType:       "claude",
		Model:           "claude-opus-4.7",
		CapturedAt:      captured,
		ReaderVersion:   1,
	}
	if err := c.UploadConductorSessionMeta(context.Background(), entry, "key-xyz"); err != nil {
		t.Fatalf("UploadConductorSessionMeta: %v", err)
	}
	if got := len(*recorded); got != 1 {
		t.Fatalf("expected 1 request, got %d", got)
	}
	r := (*recorded)[0]
	if r.path != "/api/telemetry/conductor-session-meta" {
		t.Errorf("path = %s", r.path)
	}
	if got := r.headers.Get("X-Telemetry-Idempotency-Key"); got != "key-xyz" {
		t.Errorf("X-Telemetry-Idempotency-Key = %q", got)
	}
	if got := r.headers.Get("X-Telemetry-Reader-Version"); got != "1" {
		t.Errorf("X-Telemetry-Reader-Version = %q", got)
	}
	if got := r.headers.Get("X-Telemetry-Captured-At"); got != captured.Format(time.RFC3339) {
		t.Errorf("X-Telemetry-Captured-At = %q", got)
	}
	var decoded conductor.ConductorSessionMeta
	if err := json.Unmarshal(r.body, &decoded); err != nil {
		t.Fatalf("body not valid JSON: %v\n%s", err, r.body)
	}
	if decoded.ClaudeSessionID != entry.ClaudeSessionID {
		t.Errorf("round-trip mismatch: %+v", decoded)
	}
}

func TestUploadConductorSessionMeta_404_TypedEndpointNotFoundError(t *testing.T) {
	t.Parallel()
	srv, _ := newRecordingServer(t, http.StatusNotFound, "")
	c := New(srv.URL, "k", time.Second)
	err := c.UploadConductorSessionMeta(context.Background(), conductor.ConductorSessionMeta{}, "k")
	if err == nil {
		t.Fatal("expected error")
	}
	var enf conductor.EndpointNotFoundError
	if !errors.As(err, &enf) {
		t.Fatalf("expected conductor.EndpointNotFoundError, got %T: %v", err, err)
	}
	if !strings.Contains(enf.URL, "/api/telemetry/conductor-session-meta") {
		t.Errorf("EndpointNotFoundError.URL = %q", enf.URL)
	}
}

func TestUploadConductorSessionMeta_4xx_TypedPermanent(t *testing.T) {
	t.Parallel()
	srv, _ := newRecordingServer(t, http.StatusBadRequest, "bad")
	c := New(srv.URL, "k", time.Second)
	err := c.UploadConductorSessionMeta(context.Background(), conductor.ConductorSessionMeta{}, "k")
	if err == nil {
		t.Fatal("expected error")
	}
	var pe conductor.PermanentUploadError
	if !errors.As(err, &pe) {
		t.Fatalf("expected conductor.PermanentUploadError, got %T: %v", err, err)
	}
	if pe.Status != http.StatusBadRequest {
		t.Errorf("Status = %d", pe.Status)
	}
}

func TestUploadConductorSessionMeta_5xx_PlainErrorRetryable(t *testing.T) {
	t.Parallel()
	srv, _ := newRecordingServer(t, http.StatusBadGateway, "boom")
	c := New(srv.URL, "k", time.Second)
	err := c.UploadConductorSessionMeta(context.Background(), conductor.ConductorSessionMeta{}, "k")
	if err == nil {
		t.Fatal("expected error")
	}
	var pe conductor.PermanentUploadError
	if errors.As(err, &pe) {
		t.Error("5xx must not be PermanentUploadError")
	}
	var enf conductor.EndpointNotFoundError
	if errors.As(err, &enf) {
		t.Error("5xx must not be EndpointNotFoundError")
	}
}

func TestPathHash_DeterministicAndDistinct(t *testing.T) {
	t.Parallel()
	a := pathHash("/foo/bar")
	b := pathHash("/foo/bar")
	c := pathHash("/foo/baz")
	if a != b {
		t.Errorf("pathHash not deterministic: %s vs %s", a, b)
	}
	if a == c {
		t.Errorf("pathHash collided for distinct inputs: %s", a)
	}
	if len(a) != 64 {
		t.Errorf("pathHash len = %d, want 64 (sha256 hex)", len(a))
	}
}
