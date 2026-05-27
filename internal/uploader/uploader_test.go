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
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhirupghosh/code-telemetry/internal/conductor"
	"github.com/abhirupghosh/code-telemetry/internal/cwdresolver"
	"github.com/abhirupghosh/code-telemetry/internal/version"
)

// fastRetry shrinks Client retry timings to keep tests sub-second. Each test
// that doesn't specifically measure wall-time delay uses this. Tests that
// DO measure Retry-After honoring use the package defaults so the
// server-supplied delay isn't clamped below the asserted floor.
func fastRetry(c *Client) {
	c.SetRetryConfig(RetryConfig{
		MaxAttempts: 5,
		BaseDelay:   1 * time.Millisecond,
		MaxDelay:    20 * time.Millisecond,
	})
}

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
	fastRetry(c)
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
	fastRetry(c)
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
	fastRetry(c)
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
	fastRetry(c)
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
	fastRetry(c)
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

// newCountingStatusServer returns a server whose response status is the
// caller-supplied script[attempt] (clamped to last on overflow). It records
// the attempt count atomically so tests can assert exact retry counts.
func newCountingStatusServer(t *testing.T, script []int, headers map[string]string) (*httptest.Server, *int32) {
	t.Helper()
	var n int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Drain the body so the connection can be reused for the next retry.
		_, _ = io.Copy(io.Discard, r.Body)
		idx := int(atomic.AddInt32(&n, 1)) - 1
		if idx >= len(script) {
			idx = len(script) - 1
		}
		for k, v := range headers {
			w.Header().Set(k, v)
		}
		w.WriteHeader(script[idx])
	}))
	t.Cleanup(srv.Close)
	return srv, &n
}

func TestUpload_RetriesOn503_ThenSucceeds(t *testing.T) {
	t.Parallel()
	srv, count := newCountingStatusServer(t, []int{503, 503, 200}, nil)
	c := New(srv.URL, "k", 5*time.Second)
	fastRetry(c)
	if err := c.Upload(context.Background(), Chunk{Source: "s", SessionID: "x", Path: "/p", Data: []byte("d")}); err != nil {
		t.Fatalf("Upload after 2 retries: %v", err)
	}
	if got := atomic.LoadInt32(count); got != 3 {
		t.Errorf("attempt count = %d, want 3", got)
	}
}

func TestUpload_RetriesOnNetworkError_ThenSucceeds(t *testing.T) {
	t.Parallel()
	// Stand up the eventual-success server first so we can point the client
	// at its URL. Then close it, install a fresh server on the SAME port so
	// the first dial fails and the second succeeds. Picking a free port via
	// httptest, closing, and rebinding is racy, so instead we use a custom
	// listener-style trick: bring up two servers and have the client target
	// a URL that we swap in via redirect... but stdlib has no easy hook.
	//
	// Simpler: spin one server that fails (closes the connection) on
	// attempt #1 and succeeds afterward. http.Hijacker lets us hard-close
	// the conn so the client sees a real net error rather than a status.
	var n int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		idx := atomic.AddInt32(&n, 1)
		if idx == 1 {
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Error("hijacker unsupported")
				return
			}
			conn, _, err := hj.Hijack()
			if err != nil {
				t.Errorf("hijack: %v", err)
				return
			}
			conn.Close() // EOF / connection reset on the client side
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	c := New(srv.URL, "k", 5*time.Second)
	fastRetry(c)
	if err := c.Upload(context.Background(), Chunk{Source: "s", SessionID: "x", Path: "/p", Data: []byte("d")}); err != nil {
		t.Fatalf("Upload after network blip: %v", err)
	}
	if got := atomic.LoadInt32(&n); got < 2 {
		t.Errorf("attempt count = %d, want >= 2", got)
	}
}

func TestUpload_429RespectsRetryAfter(t *testing.T) {
	t.Parallel()
	var n int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		idx := atomic.AddInt32(&n, 1)
		if idx == 1 {
			w.Header().Set("Retry-After", "1") // 1 second
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	c := New(srv.URL, "k", 5*time.Second)
	// Use default retry config so the 1s Retry-After isn't clamped down.
	start := time.Now()
	if err := c.Upload(context.Background(), Chunk{Source: "s", SessionID: "x", Path: "/p", Data: []byte("d")}); err != nil {
		t.Fatalf("Upload: %v", err)
	}
	elapsed := time.Since(start)
	if elapsed < time.Second {
		t.Errorf("elapsed = %v, want >= 1s (Retry-After honored)", elapsed)
	}
	if got := atomic.LoadInt32(&n); got != 2 {
		t.Errorf("attempt count = %d, want 2", got)
	}
}

func TestUpload_GivesUpAfterMaxAttempts(t *testing.T) {
	t.Parallel()
	var n int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		atomic.AddInt32(&n, 1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, "still down")
	}))
	t.Cleanup(srv.Close)
	c := New(srv.URL, "k", 5*time.Second)
	fastRetry(c)
	start := time.Now()
	err := c.Upload(context.Background(), Chunk{Source: "s", SessionID: "x", Path: "/p", Data: []byte("d")})
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected error after max attempts")
	}
	if !strings.Contains(err.Error(), "503") {
		t.Errorf("error should preserve last status (503): %v", err)
	}
	if got := atomic.LoadInt32(&n); got != 5 {
		t.Errorf("attempt count = %d, want 5", got)
	}
	// 4 backoffs with MaxDelay 20ms + 1.5x jitter = at most ~120ms wall.
	// Pad generously for CI jitter.
	if elapsed > 2*time.Second {
		t.Errorf("elapsed = %v, expected bounded retry budget", elapsed)
	}
}

func TestUpload_404NotRetried(t *testing.T) {
	t.Parallel()
	var n int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		atomic.AddInt32(&n, 1)
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, "missing")
	}))
	t.Cleanup(srv.Close)
	c := New(srv.URL, "k", 5*time.Second)
	fastRetry(c)
	err := c.Upload(context.Background(), Chunk{Source: "s", SessionID: "x", Path: "/p", Data: []byte("d")})
	if err == nil {
		t.Fatal("expected error on 404")
	}
	if got := atomic.LoadInt32(&n); got != 1 {
		t.Errorf("attempt count = %d, want 1 (4xx must not retry)", got)
	}
	if !strings.Contains(err.Error(), "404") {
		t.Errorf("error should mention 404: %v", err)
	}
}

func TestUpload_ContextCancellation(t *testing.T) {
	t.Parallel()
	var n int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		atomic.AddInt32(&n, 1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)
	c := New(srv.URL, "k", 5*time.Second)
	// Long delays so we're guaranteed to be mid-sleep when cancel fires.
	c.SetRetryConfig(RetryConfig{MaxAttempts: 5, BaseDelay: 5 * time.Second, MaxDelay: 30 * time.Second})

	ctx, cancel := context.WithCancel(context.Background())
	// Cancel shortly after the first failure, while we should be sleeping.
	go func() {
		time.Sleep(200 * time.Millisecond)
		cancel()
	}()
	start := time.Now()
	err := c.Upload(ctx, Chunk{Source: "s", SessionID: "x", Path: "/p", Data: []byte("d")})
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected error from cancelled context")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want errors.Is(context.Canceled)", err)
	}
	if elapsed > 2*time.Second {
		t.Errorf("elapsed = %v, want prompt cancellation (<2s)", elapsed)
	}
}

func TestUpload_TypedPermanentErrorsPreserved(t *testing.T) {
	t.Parallel()

	t.Run("CwdContext404IsEndpointNotFound", func(t *testing.T) {
		t.Parallel()
		var n int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			atomic.AddInt32(&n, 1)
			w.WriteHeader(http.StatusNotFound)
		}))
		t.Cleanup(srv.Close)
		c := New(srv.URL, "k", 5*time.Second)
		fastRetry(c)
		err := c.UploadCwdContext(context.Background(), cwdresolver.CwdContextEntry{CwdHash: "h"})
		if err == nil {
			t.Fatal("expected error")
		}
		var enf cwdresolver.EndpointNotFoundError
		if !errors.As(err, &enf) {
			t.Fatalf("expected EndpointNotFoundError through retry wrapper, got %T: %v", err, err)
		}
		if got := atomic.LoadInt32(&n); got != 1 {
			t.Errorf("attempt count = %d, want 1", got)
		}
	})

	t.Run("CwdContext400IsPermanent", func(t *testing.T) {
		t.Parallel()
		var n int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			atomic.AddInt32(&n, 1)
			w.WriteHeader(http.StatusBadRequest)
		}))
		t.Cleanup(srv.Close)
		c := New(srv.URL, "k", 5*time.Second)
		fastRetry(c)
		err := c.UploadCwdContext(context.Background(), cwdresolver.CwdContextEntry{CwdHash: "h"})
		if err == nil {
			t.Fatal("expected error")
		}
		var pe cwdresolver.PermanentUploadError
		if !errors.As(err, &pe) {
			t.Fatalf("expected PermanentUploadError through retry wrapper, got %T: %v", err, err)
		}
		if pe.Status != http.StatusBadRequest {
			t.Errorf("Status = %d", pe.Status)
		}
		if got := atomic.LoadInt32(&n); got != 1 {
			t.Errorf("attempt count = %d, want 1", got)
		}
	})

	t.Run("ConductorMeta404IsEndpointNotFound", func(t *testing.T) {
		t.Parallel()
		var n int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			atomic.AddInt32(&n, 1)
			w.WriteHeader(http.StatusNotFound)
		}))
		t.Cleanup(srv.Close)
		c := New(srv.URL, "k", 5*time.Second)
		fastRetry(c)
		err := c.UploadConductorSessionMeta(context.Background(), conductor.ConductorSessionMeta{}, "k")
		if err == nil {
			t.Fatal("expected error")
		}
		var enf conductor.EndpointNotFoundError
		if !errors.As(err, &enf) {
			t.Fatalf("expected conductor.EndpointNotFoundError, got %T: %v", err, err)
		}
		if got := atomic.LoadInt32(&n); got != 1 {
			t.Errorf("attempt count = %d, want 1", got)
		}
	})

	t.Run("ConductorMeta400IsPermanent", func(t *testing.T) {
		t.Parallel()
		var n int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			atomic.AddInt32(&n, 1)
			w.WriteHeader(http.StatusBadRequest)
		}))
		t.Cleanup(srv.Close)
		c := New(srv.URL, "k", 5*time.Second)
		fastRetry(c)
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
		if got := atomic.LoadInt32(&n); got != 1 {
			t.Errorf("attempt count = %d, want 1", got)
		}
	})
}

func TestParseRetryAfter(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 5, 27, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name    string
		in      string
		want    time.Duration
		wantOk  bool
		minusOk bool
	}{
		{"empty", "", 0, false, false},
		{"seconds", "5", 5 * time.Second, true, false},
		{"zero seconds", "0", 0, true, false},
		{"negative seconds rejected", "-3", 0, false, false},
		{"http-date future", now.Add(2 * time.Second).UTC().Format(http.TimeFormat), 2 * time.Second, true, false},
		{"http-date past clamps to zero", now.Add(-10 * time.Second).UTC().Format(http.TimeFormat), 0, true, false},
		{"garbage", "later please", 0, false, false},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, ok := parseRetryAfter(tc.in, now)
			if ok != tc.wantOk {
				t.Fatalf("ok = %v, want %v", ok, tc.wantOk)
			}
			if !ok {
				return
			}
			// http-date can be off by sub-second due to format granularity;
			// allow 1s slop only on that case.
			diff := got - tc.want
			if diff < -time.Second || diff > time.Second {
				t.Errorf("got = %v, want ~%v", got, tc.want)
			}
		})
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
