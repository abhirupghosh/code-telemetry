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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhirupghosh/code-telemetry/internal/conductor"
	"github.com/abhirupghosh/code-telemetry/internal/cwdresolver"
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

func TestRegisterDevice_SignsSharedNeuraActor(t *testing.T) {
	t.Parallel()
	srv, recorded := newRecordingServer(t, http.StatusOK, `{"device_id":"dev-1"}`)
	c := New(srv.URL, "org-api-key", 5*time.Second)
	c.SetActor("user-abc")
	if _, err := c.RegisterDevice(context.Background(), RegisterDeviceRequest{Hostname: "box"}); err != nil {
		t.Fatalf("RegisterDevice: %v", err)
	}
	got := recorded.Get(0)
	if got.headers.Get("X-User-Id") != "user-abc" {
		t.Fatalf("X-User-Id = %q", got.headers.Get("X-User-Id"))
	}
	want := signUserID("org-api-key", "user-abc")
	if got.headers.Get("X-User-Id-Signature") != want {
		t.Fatalf("signature = %q, want %q", got.headers.Get("X-User-Id-Signature"), want)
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
// Graceful-degrade stubs (NEURA-646 / NEURA-647 endpoints not yet live)
// -----------------------------------------------------------------------

func TestUploadCwdContext_ReturnsEndpointNotFoundError(t *testing.T) {
	t.Parallel()
	c := New("http://example.invalid", "sk", 5*time.Second)
	err := c.UploadCwdContext(context.Background(), cwdresolver.CwdContextEntry{})
	var enf cwdresolver.EndpointNotFoundError
	if !errors.As(err, &enf) {
		t.Fatalf("expected cwdresolver.EndpointNotFoundError, got %T: %v", err, err)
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
