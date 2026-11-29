package uploader

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhirupghosh/code-telemetry/internal/commitlog"
	"github.com/abhirupghosh/code-telemetry/internal/conductor"
	"github.com/abhirupghosh/code-telemetry/internal/cwdresolver"
	"github.com/abhirupghosh/code-telemetry/internal/mesh"
	"github.com/abhirupghosh/code-telemetry/internal/version"
)

// fastRetry shrinks Client retry timings to keep tests sub-second. Each
// test that doesn't specifically measure wall-time delay uses this.
// Tests that DO measure Retry-After honoring use the package defaults so
// the server-supplied delay isn't clamped below the asserted floor.
func fastRetry(c *Client) {
	c.SetRetryConfig(RetryConfig{
		MaxAttempts: 5,
		BaseDelay:   1 * time.Millisecond,
		MaxDelay:    20 * time.Millisecond,
	})
}

// recordedRequest snapshots an inbound HTTP request for later assertion.
type recordedRequest struct {
	method  string
	path    string
	headers http.Header
	body    []byte
}

// requestRecorder is a thread-safe append-only request log. The httptest
// handler runs on its own goroutine, so the test reader and the handler
// writer race on the recorded slice unless we serialize them — `go test
// -race` on macOS reliably catches this on a 4-thread runner even
// though the happens-before in practice (response sent before test
// reads) usually masks it on Linux. Methods take the lock and return
// copies / values so callers don't need to.
type requestRecorder struct {
	mu   sync.Mutex
	reqs []recordedRequest
}

func (r *requestRecorder) record(req recordedRequest) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reqs = append(r.reqs, req)
}

func (r *requestRecorder) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.reqs)
}

func (r *requestRecorder) Get(i int) recordedRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reqs[i]
}

func newRecordingServer(t *testing.T, status int, respBody string) (*httptest.Server, *requestRecorder) {
	t.Helper()
	rec := &requestRecorder{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		rec.record(recordedRequest{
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
	return srv, rec
}

// -----------------------------------------------------------------------
// RegisterDevice
// -----------------------------------------------------------------------

func TestRegisterDevice_Success(t *testing.T) {
	t.Parallel()
	srv, recorded := newRecordingServer(t, http.StatusOK,
		`{"device_id":"dev-1234","hostname":"box","user_id":"u-1"}`)
	c := New(srv.URL, "sk-test", 5*time.Second)

	id, err := c.RegisterDevice(context.Background(), RegisterDeviceRequest{
		Hostname:      "box",
		OS:            "linux",
		DaemonVersion: "0.1.0",
	})
	if err != nil {
		t.Fatalf("RegisterDevice: %v", err)
	}
	if id != "dev-1234" {
		t.Fatalf("device_id = %q, want dev-1234", id)
	}
	if recorded.Len() != 1 {
		t.Fatalf("expected 1 request, got %d", recorded.Len())
	}
	got := recorded.Get(0)
	if got.method != http.MethodPost {
		t.Errorf("method = %s, want POST", got.method)
	}
	if got.path != "/api/telemetry/devices/register" {
		t.Errorf("path = %s, want /api/telemetry/devices/register", got.path)
	}
	if got.headers.Get("Authorization") != "Bearer sk-test" {
		t.Errorf("Authorization header missing/wrong: %q", got.headers.Get("Authorization"))
	}
	if got.headers.Get("Content-Type") != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", got.headers.Get("Content-Type"))
	}
	var body RegisterDeviceRequest
	if err := json.Unmarshal(got.body, &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body.Hostname != "box" || body.OS != "linux" || body.DaemonVersion != "0.1.0" {
		t.Errorf("body = %+v, want hostname=box os=linux daemon_version=0.1.0", body)
	}
}

func TestRegisterDevice_RejectsEmptyHostname(t *testing.T) {
	t.Parallel()
	c := New("http://nope", "sk", 5*time.Second)
	_, err := c.RegisterDevice(context.Background(), RegisterDeviceRequest{Hostname: ""})
	if err == nil {
		t.Fatal("expected error for empty hostname")
	}
}

func TestRegisterDevice_RejectsEmptyServerID(t *testing.T) {
	t.Parallel()
	srv, _ := newRecordingServer(t, http.StatusOK, `{"device_id":""}`)
	c := New(srv.URL, "sk", 5*time.Second)
	_, err := c.RegisterDevice(context.Background(), RegisterDeviceRequest{Hostname: "h"})
	if err == nil {
		t.Fatal("expected error when server returns empty device_id")
	}
}

func TestRegisterDevice_PropagatesNon2xx(t *testing.T) {
	t.Parallel()
	srv, _ := newRecordingServer(t, http.StatusUnauthorized, `{"detail":"bad token"}`)
	c := New(srv.URL, "sk-wrong", 5*time.Second)
	fastRetry(c)
	_, err := c.RegisterDevice(context.Background(), RegisterDeviceRequest{Hostname: "h"})
	if err == nil {
		t.Fatal("expected error on 401")
	}
	if !strings.Contains(err.Error(), "401") {
		t.Errorf("error should mention status; got %v", err)
	}
}

// -----------------------------------------------------------------------
// UploadEventBatch
// -----------------------------------------------------------------------

func TestUploadEventBatch_Success(t *testing.T) {
	t.Parallel()
	srv, recorded := newRecordingServer(t, http.StatusOK, `{"accepted":2,"deduped":0}`)
	c := New(srv.URL, "sk-test", 5*time.Second)

	events := []EventUpload{
		{
			ExternalSessionID: "sess-1",
			Tool:              "claude",
			Type:              "user_message",
			OccurredAt:        time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC),
			IdempotencyKey:    "abc123",
			Payload:           json.RawMessage(`{"role":"user"}`),
		},
		{
			ExternalSessionID: "sess-1",
			Tool:              "claude",
			Type:              "assistant_message",
			OccurredAt:        time.Date(2026, 5, 30, 12, 0, 1, 0, time.UTC),
			IdempotencyKey:    "def456",
			Payload:           json.RawMessage(`{"role":"assistant"}`),
		},
	}
	resp, err := c.UploadEventBatch(context.Background(), "dev-1234", events)
	if err != nil {
		t.Fatalf("UploadEventBatch: %v", err)
	}
	if resp.Accepted != 2 || resp.Deduped != 0 {
		t.Errorf("response = %+v, want accepted=2 deduped=0", resp)
	}
	if recorded.Len() != 1 {
		t.Fatalf("expected 1 request, got %d", recorded.Len())
	}
	got := recorded.Get(0)
	if got.path != "/api/telemetry/events" {
		t.Errorf("path = %s", got.path)
	}
	var body EventBatchRequest
	if err := json.Unmarshal(got.body, &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body.DeviceID != "dev-1234" {
		t.Errorf("device_id = %s, want dev-1234", body.DeviceID)
	}
	if len(body.Events) != 2 {
		t.Errorf("events len = %d, want 2", len(body.Events))
	}
	if body.Events[0].IdempotencyKey != "abc123" {
		t.Errorf("first event idempotency_key = %s", body.Events[0].IdempotencyKey)
	}
}

func TestUploadEventBatch_EmptyIsNoop(t *testing.T) {
	t.Parallel()
	srv, recorded := newRecordingServer(t, http.StatusOK, "")
	c := New(srv.URL, "sk", 5*time.Second)
	resp, err := c.UploadEventBatch(context.Background(), "dev-1", nil)
	if err != nil {
		t.Fatalf("expected nil error on empty batch, got %v", err)
	}
	if resp.Accepted != 0 || resp.Deduped != 0 {
		t.Errorf("response = %+v, want zero", resp)
	}
	if recorded.Len() != 0 {
		t.Errorf("expected no HTTP requests for empty batch, got %d", recorded.Len())
	}
}

func TestUploadEventBatch_OmitsEmptyDeviceID(t *testing.T) {
	t.Parallel()
	srv, recorded := newRecordingServer(t, http.StatusOK, `{"accepted":1,"deduped":0}`)
	c := New(srv.URL, "sk", 5*time.Second)

	_, err := c.UploadEventBatch(context.Background(), "", []EventUpload{{
		ExternalSessionID: "s",
		Tool:              "claude",
		Type:              "user_message",
		OccurredAt:        time.Now(),
		IdempotencyKey:    "k",
		Payload:           json.RawMessage(`{}`),
	}})
	if err != nil {
		t.Fatalf("UploadEventBatch: %v", err)
	}
	body := recorded.Get(0).body
	// json.Marshal with omitempty on DeviceID means the field is dropped
	// when empty — guard so a future struct-tag edit can't silently start
	// shipping empty device_ids.
	if strings.Contains(string(body), `"device_id"`) {
		t.Errorf("device_id should be omitted when empty; body=%s", body)
	}
}

func TestUploadEventBatch_RetriesOn5xxThenSucceeds(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n < 3 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"accepted":1,"deduped":0}`)
	}))
	t.Cleanup(srv.Close)
	c := New(srv.URL, "sk", 5*time.Second)
	fastRetry(c)
	resp, err := c.UploadEventBatch(context.Background(), "d", []EventUpload{{
		ExternalSessionID: "s", Tool: "claude", Type: "user_message",
		OccurredAt: time.Now(), IdempotencyKey: "k",
		Payload: json.RawMessage(`{}`),
	}})
	if err != nil {
		t.Fatalf("UploadEventBatch: %v", err)
	}
	if resp.Accepted != 1 {
		t.Errorf("accepted = %d, want 1", resp.Accepted)
	}
	if got := calls.Load(); got != 3 {
		t.Errorf("server saw %d calls, want 3 (2 retries + 1 success)", got)
	}
}

func TestUploadEventBatch_HonorsRetryAfter(t *testing.T) {
	t.Parallel()
	var (
		calls atomic.Int32
		mu    sync.Mutex
		times []time.Time
	)
	recordTime := func() {
		mu.Lock()
		defer mu.Unlock()
		times = append(times, time.Now())
	}
	snapshotTimes := func() []time.Time {
		mu.Lock()
		defer mu.Unlock()
		out := make([]time.Time, len(times))
		copy(out, times)
		return out
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recordTime()
		n := calls.Add(1)
		if n == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"accepted":1,"deduped":0}`)
	}))
	t.Cleanup(srv.Close)
	c := New(srv.URL, "sk", 5*time.Second)
	// Use defaults so Retry-After of 1s isn't clamped below by MaxDelay.
	if _, err := c.UploadEventBatch(context.Background(), "d", []EventUpload{{
		ExternalSessionID: "s", Tool: "claude", Type: "user_message",
		OccurredAt: time.Now(), IdempotencyKey: "k",
		Payload: json.RawMessage(`{}`),
	}}); err != nil {
		t.Fatalf("UploadEventBatch: %v", err)
	}
	snap := snapshotTimes()
	if len(snap) != 2 {
		t.Fatalf("expected 2 server calls, got %d", len(snap))
	}
	gap := snap[1].Sub(snap[0])
	if gap < 900*time.Millisecond {
		t.Errorf("gap between attempts was %v, expected ≥ 900ms (Retry-After=1)", gap)
	}
}

// -----------------------------------------------------------------------
// UploadGitContext (contract v1) + conductor graceful-degrade stub
// -----------------------------------------------------------------------

func goldenGitContextEntry() cwdresolver.GitContextEntry {
	return cwdresolver.GitContextEntry{
		RootPath:        "/home/dev/code/neura-frontend",
		ObservedPath:    "/home/dev/code/neura-frontend/app/page.tsx",
		Kind:            cwdresolver.KindTouchedPath,
		RemoteURL:       "https://github.com/abhirupghosh/neura-frontend.git",
		Branch:          "main",
		Commit:          "0123abcd",
		IsWorktree:      false,
		MainRepoPath:    "",
		CapturedAt:      time.Date(2026, 9, 24, 12, 0, 0, 0, time.UTC),
		ResolverVersion: cwdresolver.ResolverVersion,
	}
}

// TestUploadGitContext_GoldenPayload pins the request body byte-for-byte to
// the git-context contract v1 example: field names, field order, empty
// strings and false present (no omitempty), RFC 3339 captured_at, and the
// resolver_version the daemon ships.
func TestUploadGitContext_GoldenPayload(t *testing.T) {
	t.Parallel()
	srv, rec := newRecordingServer(t, http.StatusOK, `{"accepted":1,"unchanged":0,"rejected":0}`)
	c := New(srv.URL, "sk-test", 5*time.Second)

	err := c.UploadGitContext(context.Background(), "dev-1", "devbox-1",
		[]cwdresolver.GitContextEntry{goldenGitContextEntry()})
	if err != nil {
		t.Fatalf("UploadGitContext: %v", err)
	}
	if rec.Len() != 1 {
		t.Fatalf("requests = %d, want 1", rec.Len())
	}
	got := rec.Get(0)
	if got.method != http.MethodPost || got.path != "/api/telemetry/git-context" {
		t.Fatalf("got %s %s", got.method, got.path)
	}
	if auth := got.headers.Get("Authorization"); auth != "Bearer sk-test" {
		t.Errorf("Authorization = %q", auth)
	}
	body := got.body
	if got.headers.Get("Content-Encoding") == "gzip" {
		zr, err := gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		body, _ = io.ReadAll(zr)
	}
	const want = `{"device_id":"dev-1","hostname":"devbox-1","entries":[` +
		`{"root_path":"/home/dev/code/neura-frontend",` +
		`"observed_path":"/home/dev/code/neura-frontend/app/page.tsx",` +
		`"kind":"touched_path",` +
		`"remote_url":"https://github.com/abhirupghosh/neura-frontend.git",` +
		`"branch":"main","commit":"0123abcd","is_worktree":false,"main_repo_path":"",` +
		`"captured_at":"2026-09-24T12:00:00Z","resolver_version":2}]}`
	if string(body) != want {
		t.Errorf("payload mismatch\n got: %s\nwant: %s", body, want)
	}
}

func TestUploadGitContext_EmptyDeviceIDStillSent(t *testing.T) {
	t.Parallel()
	srv, rec := newRecordingServer(t, http.StatusOK, `{"accepted":1}`)
	c := New(srv.URL, "sk", 5*time.Second)
	if err := c.UploadGitContext(context.Background(), "", "box",
		[]cwdresolver.GitContextEntry{goldenGitContextEntry()}); err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(rec.Get(0).body, []byte(`{"device_id":"","hostname":"box",`)) {
		t.Errorf("body = %s", rec.Get(0).body)
	}
}

func TestUploadGitContext_404IsEndpointNotFound(t *testing.T) {
	t.Parallel()
	srv, _ := newRecordingServer(t, http.StatusNotFound, `{"detail":"Not Found"}`)
	c := New(srv.URL, "sk", 5*time.Second)
	err := c.UploadGitContext(context.Background(), "d", "h",
		[]cwdresolver.GitContextEntry{goldenGitContextEntry()})
	var enf cwdresolver.EndpointNotFoundError
	if !errors.As(err, &enf) {
		t.Fatalf("expected cwdresolver.EndpointNotFoundError, got %T: %v", err, err)
	}
	if enf.URL != srv.URL+"/api/telemetry/git-context" {
		t.Errorf("URL = %q", enf.URL)
	}
}

func TestUploadGitContext_StatusClassification(t *testing.T) {
	t.Parallel()
	cases := []struct {
		status    int
		permanent bool
	}{
		{http.StatusUnauthorized, false},
		{http.StatusForbidden, false},
		{http.StatusRequestEntityTooLarge, true},
		{http.StatusUnprocessableEntity, true},
	}
	for _, tc := range cases {
		srv, rec := newRecordingServer(t, tc.status, `{"error":"x"}`)
		c := New(srv.URL, "sk", 5*time.Second)
		err := c.UploadGitContext(context.Background(), "d", "h",
			[]cwdresolver.GitContextEntry{goldenGitContextEntry()})
		if err == nil {
			t.Fatalf("status %d: expected error", tc.status)
		}
		var perm cwdresolver.PermanentUploadError
		if got := errors.As(err, &perm); got != tc.permanent {
			t.Errorf("status %d: permanent = %v, want %v (err %v)", tc.status, got, tc.permanent, err)
		}
		var enf cwdresolver.EndpointNotFoundError
		if errors.As(err, &enf) {
			t.Errorf("status %d: must not map to EndpointNotFoundError", tc.status)
		}
		if rec.Len() != 1 {
			t.Errorf("status %d: %d requests, want 1 (4xx is not retried)", tc.status, rec.Len())
		}
	}
}

func TestUploadGitContext_5xxRetriedWithBackoff(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) < 3 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		_, _ = io.WriteString(w, `{"accepted":1,"unchanged":0,"rejected":0}`)
	}))
	t.Cleanup(srv.Close)
	c := New(srv.URL, "sk", 5*time.Second)
	c.SetRetryConfig(RetryConfig{MaxAttempts: 5, BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond})
	if err := c.UploadGitContext(context.Background(), "d", "h",
		[]cwdresolver.GitContextEntry{goldenGitContextEntry()}); err != nil {
		t.Fatalf("expected success after retries, got %v", err)
	}
	if got := calls.Load(); got != 3 {
		t.Errorf("calls = %d, want 3", got)
	}
}

func TestUploadGitContext_RefusesOversizedBatch(t *testing.T) {
	t.Parallel()
	srv, rec := newRecordingServer(t, http.StatusOK, `{}`)
	c := New(srv.URL, "sk", 5*time.Second)
	entries := make([]cwdresolver.GitContextEntry, cwdresolver.MaxGitContextBatch+1)
	err := c.UploadGitContext(context.Background(), "d", "h", entries)
	var perm cwdresolver.PermanentUploadError
	if !errors.As(err, &perm) {
		t.Fatalf("expected PermanentUploadError, got %v", err)
	}
	if rec.Len() != 0 {
		t.Errorf("oversized batch must not be sent")
	}
}

func TestUploadGitContext_EmptyIsNoop(t *testing.T) {
	t.Parallel()
	srv, rec := newRecordingServer(t, http.StatusOK, `{}`)
	c := New(srv.URL, "sk", 5*time.Second)
	if err := c.UploadGitContext(context.Background(), "d", "h", nil); err != nil {
		t.Fatal(err)
	}
	if rec.Len() != 0 {
		t.Errorf("empty batch must not be sent")
	}
}

func TestUploadConductorSessionMeta_ReturnsEndpointNotFoundError(t *testing.T) {
	t.Parallel()
	c := New("http://example.invalid", "sk", 5*time.Second)
	err := c.UploadConductorSessionMeta(context.Background(),
		conductor.ConductorSessionMeta{}, "key")
	var enf conductor.EndpointNotFoundError
	if !errors.As(err, &enf) {
		t.Fatalf("expected conductor.EndpointNotFoundError, got %T: %v", err, err)
	}
}

// -----------------------------------------------------------------------
// User-Agent + version sanity
// -----------------------------------------------------------------------

// TestUserAgent_FormatAndContent verifies the User-Agent header carries
// the version + commit, without mutating the package-level
// version.Version / version.Commit globals. The previous version of
// this test mutated those globals under t.Parallel, which raced with
// every other test's userAgent() read on macOS (and would on any
// scheduler aggressive enough — race detector caught it on linux too
// once the recorder mutex stopped masking the real issue). Instead, we
// assert the actual injected values are reflected in the outbound UA.
func TestUserAgent_FormatAndContent(t *testing.T) {
	t.Parallel()
	srv, recorded := newRecordingServer(t, http.StatusOK, `{"device_id":"d"}`)
	c := New(srv.URL, "sk", 5*time.Second)
	_, _ = c.RegisterDevice(context.Background(), RegisterDeviceRequest{Hostname: "h"})
	ua := recorded.Get(0).headers.Get("User-Agent")
	if !strings.HasPrefix(ua, "code-telemetry/") {
		t.Errorf("User-Agent = %q, want prefix code-telemetry/", ua)
	}
	if !strings.Contains(ua, version.Version) {
		t.Errorf("User-Agent = %q does not contain version.Version %q", ua, version.Version)
	}
	if version.Commit != "" && !strings.Contains(ua, version.Commit) {
		t.Errorf("User-Agent = %q does not contain version.Commit %q", ua, version.Commit)
	}
}

// -----------------------------------------------------------------------
// parseRetryAfter (kept from prior file — small but load-bearing)
// -----------------------------------------------------------------------

func TestParseRetryAfter_Seconds(t *testing.T) {
	t.Parallel()
	got, ok := parseRetryAfter("5", time.Now())
	if !ok || got != 5*time.Second {
		t.Fatalf("parseRetryAfter(5) = (%v, %v), want (5s, true)", got, ok)
	}
}

func TestParseRetryAfter_HTTPDate(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC)
	future := now.Add(10 * time.Second).UTC().Format(http.TimeFormat)
	got, ok := parseRetryAfter(future, now)
	if !ok {
		t.Fatal("expected parsable HTTP-date")
	}
	if got < 9*time.Second || got > 11*time.Second {
		t.Errorf("parseRetryAfter(future) = %v, want ~10s", got)
	}
}

func TestParseRetryAfter_NegativeAndJunk(t *testing.T) {
	t.Parallel()
	if _, ok := parseRetryAfter("-1", time.Now()); ok {
		t.Error("negative seconds should be rejected")
	}
	if _, ok := parseRetryAfter("not a date", time.Now()); ok {
		t.Error("junk should be rejected")
	}
	if _, ok := parseRetryAfter("", time.Now()); ok {
		t.Error("empty should be rejected")
	}
}

func TestRetryAfter_OnNumericString_IsExactlyThatManySeconds(t *testing.T) {
	t.Parallel()
	d, ok := parseRetryAfter(strconv.Itoa(7), time.Now())
	if !ok {
		t.Fatal("ok=false")
	}
	if d != 7*time.Second {
		t.Errorf("got %v want 7s", d)
	}
}

func goldenCommit() commitlog.Commit {
	branch, cwd, sess := "main", "/home/u/code/r", "sess-1"
	return commitlog.Commit{
		SHA:         "0123456789abcdef0123456789abcdef01234567",
		RemoteURL:   "git@github.com:abhirupghosh/r.git",
		Branch:      &branch,
		Cwd:         &cwd,
		CommittedAt: "2026-09-25T10:00:00Z",
		Tool:        "claude",
		SessionID:   &sess,
	}
}

func TestUploadCommits_GoldenPayload(t *testing.T) {
	t.Parallel()
	srv, rec := newRecordingServer(t, http.StatusOK, `{"accepted":1,"rejected":0}`)
	c := New(srv.URL, "sk-test", 5*time.Second)
	if err := c.UploadCommits(context.Background(), []commitlog.Commit{goldenCommit()}); err != nil {
		t.Fatal(err)
	}
	got := rec.Get(0)
	if got.path != "/api/telemetry/commits" || got.headers.Get("Authorization") != "Bearer sk-test" {
		t.Fatalf("got %s auth=%q", got.path, got.headers.Get("Authorization"))
	}
	body := got.body
	if got.headers.Get("Content-Encoding") == "gzip" {
		zr, err := gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		body, _ = io.ReadAll(zr)
	}
	const want = `{"commits":[{"sha":"0123456789abcdef0123456789abcdef01234567",` +
		`"remote_url":"git@github.com:abhirupghosh/r.git","branch":"main","cwd":"/home/u/code/r",` +
		`"committed_at":"2026-09-25T10:00:00Z","tool":"claude","session_id":"sess-1"}]}`
	if string(body) != want {
		t.Fatalf("body:\n got %s\nwant %s", body, want)
	}
}

func TestUploadCommits_ErrorMapping(t *testing.T) {
	t.Parallel()
	cases := []struct {
		code      int
		notFound  bool
		permanent bool
	}{
		{http.StatusNotFound, true, false},
		{http.StatusUnprocessableEntity, false, true},
		{http.StatusUnauthorized, false, false},
		{http.StatusServiceUnavailable, false, false},
	}
	for _, tc := range cases {
		srv, _ := newRecordingServer(t, tc.code, `{}`)
		c := New(srv.URL, "sk", 5*time.Second)
		c.SetRetryConfig(RetryConfig{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond})
		err := c.UploadCommits(context.Background(), []commitlog.Commit{goldenCommit()})
		if err == nil {
			t.Fatalf("%d: want error", tc.code)
		}
		var nf commitlog.EndpointNotFoundError
		var perm commitlog.PermanentUploadError
		if errors.As(err, &nf) != tc.notFound || errors.As(err, &perm) != tc.permanent {
			t.Fatalf("%d: got %T %v", tc.code, err, err)
		}
	}
}

func TestReportMeshHost_SuccessAnd404(t *testing.T) {
	t.Parallel()
	srv, rec := newRecordingServer(t, http.StatusOK,
		`{"host_id":"host-1","sessions":[{"tool":"claude","external_session_id":"s1","session_id":"uuid-1"}],"poll_after_seconds":10}`)
	c := New(srv.URL, "sk-mesh", 5*time.Second)

	resp, err := c.ReportMeshHost(context.Background(), MeshHostReport{
		Contract:      1,
		Hostname:      "box",
		OS:            "linux",
		DaemonVersion: "0.10.0",
		Capabilities:  []string{"hook-inbox"},
		Sessions:      nil,
	})
	if err != nil {
		t.Fatalf("ReportMeshHost: %v", err)
	}
	if resp.HostID != "host-1" || len(resp.Sessions) != 1 || resp.Sessions[0].SessionID != "uuid-1" {
		t.Fatalf("unexpected response: %+v", resp)
	}
	got := rec.Get(0)
	if got.path != "/api/agent-mesh/hosts/report" || got.headers.Get("Authorization") != "Bearer sk-mesh" {
		t.Fatalf("path=%s auth=%q", got.path, got.headers.Get("Authorization"))
	}
	if !strings.Contains(string(got.body), `"sessions":[]`) {
		t.Fatalf("nil Sessions must marshal as [], got: %s", got.body)
	}

	srv404, _ := newRecordingServer(t, http.StatusNotFound, `{"detail":"not found"}`)
	c404 := New(srv404.URL, "sk-mesh", 5*time.Second)
	_, err = c404.ReportMeshHost(context.Background(), MeshHostReport{
		Contract:     1,
		Hostname:     "box",
		Capabilities: []string{"hook-inbox"},
	})
	var nf mesh.EndpointNotFoundError
	if !errors.As(err, &nf) {
		t.Fatalf("404 must return mesh.EndpointNotFoundError, got %T %v", err, err)
	}
}

func TestPollMeshInbox_Success404AndNoRetryOn5xx(t *testing.T) {
	t.Parallel()

	var (
		mu       sync.Mutex
		method   string
		path     string
		rawQuery string
		headers  http.Header
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		method = r.Method
		path = r.URL.Path
		rawQuery = r.URL.RawQuery
		headers = r.Header.Clone()
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"deliveries":[{"delivery_id":"d-1","route":"hook","session":{"tool":"claude","external_session_id":"s-1"},"envelope":{"delivery_id":"d-1","sent_at":"2026-11-29T16:00:00Z"}}]}`)
	}))
	t.Cleanup(srv.Close)

	origTimeout := 5 * time.Second
	c := New(srv.URL, "sk-mesh", origTimeout)
	resp, err := c.PollMeshInbox(context.Background(), "host-1", 25)
	if err != nil {
		t.Fatalf("PollMeshInbox: %v", err)
	}
	if c.hc.Timeout != origTimeout {
		t.Errorf("c.hc.Timeout was mutated to %v, want %v", c.hc.Timeout, origTimeout)
	}
	if len(resp.Deliveries) != 1 || resp.Deliveries[0].DeliveryID != "d-1" || resp.Deliveries[0].Session.Tool != "claude" {
		t.Fatalf("unexpected deliveries: %+v", resp.Deliveries)
	}

	mu.Lock()
	if method != http.MethodGet || path != "/api/agent-mesh/hosts/host-1/inbox" || rawQuery != "wait=25" {
		t.Errorf("request = %s %s?%s", method, path, rawQuery)
	}
	if headers.Get("Authorization") != "Bearer sk-mesh" || headers.Get("Accept") != "application/json" {
		t.Errorf("headers = %+v", headers)
	}
	mu.Unlock()

	// 404 -> mesh.EndpointNotFoundError.
	srv404, _ := newRecordingServer(t, http.StatusNotFound, `{"detail":"not found"}`)
	c404 := New(srv404.URL, "sk-mesh", 5*time.Second)
	_, err = c404.PollMeshInbox(context.Background(), "host-1", 25)
	var nf mesh.EndpointNotFoundError
	if !errors.As(err, &nf) {
		t.Fatalf("404 must return mesh.EndpointNotFoundError, got %T %v", err, err)
	}

	// 500 -> single attempt (no doWithRetry loop).
	var calls atomic.Int32
	srv500 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, `{"detail":"boom"}`)
	}))
	t.Cleanup(srv500.Close)
	c500 := New(srv500.URL, "sk-mesh", 5*time.Second)
	fastRetry(c500)
	_, err = c500.PollMeshInbox(context.Background(), "host-1", 25)
	if err == nil {
		t.Fatal("expected error on 500")
	}
	if calls.Load() != 1 {
		t.Errorf("PollMeshInbox must not run doWithRetry loop; got %d attempts, want 1", calls.Load())
	}
	if !strings.HasPrefix(err.Error(), "GET ") {
		t.Errorf("GET StatusError should include GET method, got %q", err.Error())
	}
}

func TestAckMeshDeliveries_SuccessEmptyAnd404(t *testing.T) {
	t.Parallel()

	srv, rec := newRecordingServer(t, http.StatusOK, `{"accepted":2}`)
	c := New(srv.URL, "sk-mesh", 5*time.Second)

	// Empty slice is a no-op.
	if err := c.AckMeshDeliveries(context.Background(), nil); err != nil {
		t.Fatalf("empty acks returned error: %v", err)
	}
	if rec.Len() != 0 {
		t.Fatalf("expected 0 HTTP requests for empty acks, got %d", rec.Len())
	}

	detail := "session_not_found"
	err := c.AckMeshDeliveries(context.Background(), []MeshAck{
		{DeliveryID: "d-1", Status: "delivered", Via: "hook", Detail: nil},
		{DeliveryID: "d-2", Status: "failed", Via: "hook", Detail: &detail},
	})
	if err != nil {
		t.Fatalf("AckMeshDeliveries: %v", err)
	}
	if rec.Len() != 1 {
		t.Fatalf("expected 1 request, got %d", rec.Len())
	}
	got := rec.Get(0)
	if got.method != http.MethodPost || got.path != "/api/agent-mesh/deliveries/ack" {
		t.Fatalf("got %s %s", got.method, got.path)
	}
	if got.headers.Get("Authorization") != "Bearer sk-mesh" {
		t.Errorf("auth = %q", got.headers.Get("Authorization"))
	}
	const want = `{"acks":[{"delivery_id":"d-1","status":"delivered","via":"hook","detail":null},{"delivery_id":"d-2","status":"failed","via":"hook","detail":"session_not_found"}]}`
	if string(got.body) != want {
		t.Errorf("ack payload mismatch\n got: %s\nwant: %s", got.body, want)
	}

	// 404 -> mesh.EndpointNotFoundError.
	srv404, _ := newRecordingServer(t, http.StatusNotFound, `{"detail":"not found"}`)
	c404 := New(srv404.URL, "sk-mesh", 5*time.Second)
	err = c404.AckMeshDeliveries(context.Background(), []MeshAck{
		{DeliveryID: "d-1", Status: "delivered", Via: "hook"},
	})
	var nf mesh.EndpointNotFoundError
	if !errors.As(err, &nf) {
		t.Fatalf("404 must return mesh.EndpointNotFoundError, got %T %v", err, err)
	}
}
