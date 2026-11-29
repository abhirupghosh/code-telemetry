// Package uploader ships parsed telemetry events to Neura's
// /api/telemetry/* endpoints.
//
// Endpoints:
//
//   - POST /api/telemetry/devices/register  — RegisterDevice
//   - POST /api/telemetry/events            — UploadEventBatch
//   - POST /api/telemetry/git-context       — UploadGitContext (contract v1;
//     a 404 from an older backend maps to cwdresolver.EndpointNotFoundError
//     and the resolver degrades to local-only)
//   - POST /api/telemetry/commits           — UploadCommits (git_commit
//     records from the agent-skills post-commit hook; see internal/commitlog)
//
// The conductor reader's endpoint is NOT yet implemented server-side:
// UploadConductorSessionMeta intentionally returns EndpointNotFoundError
// immediately, which the caller translates into "graceful-degrade to
// local-only".
//
// The previous /api/telemetry/claude-codex raw-chunk endpoint is gone:
// Neura now expects daemon-parsed events keyed by `idempotency_key`.
package uploader

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	mathrand "math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/abhirupghosh/code-telemetry/internal/commitlog"
	"github.com/abhirupghosh/code-telemetry/internal/conductor"
	"github.com/abhirupghosh/code-telemetry/internal/cwdresolver"
	"github.com/abhirupghosh/code-telemetry/internal/mesh"
	"github.com/abhirupghosh/code-telemetry/internal/version"
)

// userAgent returns the User-Agent string sent on every outbound request.
// Kept as a function (not a const) so tests that twiddle version.* fields
// still see the override.
func userAgent() string {
	return "code-telemetry/" + version.Version + " (" + version.Commit + ")"
}

// Default retry policy. Tuned for the daemon's 5s tick cadence: 5 attempts
// with exponential-backoff-plus-jitter stay comfortably under ~30s of total
// wait time in the common transient-blip case while still giving headroom
// for a sustained outage to back off rather than hammer the server.
const (
	defaultMaxAttempts = 5
	defaultBaseDelay   = 500 * time.Millisecond
	defaultMaxDelay    = 30 * time.Second
)

// RetryConfig controls the doWithRetry helper. Fields with zero values fall
// back to the package defaults so callers can partially override.
type RetryConfig struct {
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
}

// EventUpload is one row of the POST /api/telemetry/events batch payload.
// Mirrors Neura's TelemetryEventRepository.insert_batch input. Payload is
// the original JSONL line/event preserved verbatim so server-side
// derivation (tool_name, semantic_category, MCP parsing, ...) can run
// against canonical bytes rather than a lossy daemon projection.
type EventUpload struct {
	ExternalSessionID string          `json:"external_session_id"`
	Tool              string          `json:"tool"` // "claude" or "codex"
	Type              string          `json:"type"` // one of the 12 enum values
	OccurredAt        time.Time       `json:"occurred_at"`
	IdempotencyKey    string          `json:"idempotency_key"`
	Payload           json.RawMessage `json:"payload,omitempty"`
}

// RegisterDeviceRequest matches POST /api/telemetry/devices/register.
type RegisterDeviceRequest struct {
	Hostname      string `json:"hostname"`
	OS            string `json:"os,omitempty"`
	DaemonVersion string `json:"daemon_version,omitempty"`
}

// RegisterDeviceResponse mirrors the server's response body.
type RegisterDeviceResponse struct {
	DeviceID string `json:"device_id"`
}

// EventBatchRequest matches POST /api/telemetry/events.
type EventBatchRequest struct {
	DeviceID string        `json:"device_id,omitempty"`
	Events   []EventUpload `json:"events"`
}

// EventBatchResponse mirrors the server's response body. `accepted` is the
// count of newly-inserted rows; `deduped` is the count of events the
// server's idempotency_key UNIQUE constraint rejected (replay-safe).
type EventBatchResponse struct {
	Accepted int `json:"accepted"`
	Deduped  int `json:"deduped"`
}

// GitContextRequest matches POST /api/telemetry/git-context (contract v1).
// device_id is always sent, empty before registration succeeds.
type GitContextRequest struct {
	DeviceID string                        `json:"device_id"`
	Hostname string                        `json:"hostname"`
	Entries  []cwdresolver.GitContextEntry `json:"entries"`
}

// GitContextResponse mirrors the server's 200 body.
type GitContextResponse struct {
	Accepted  int `json:"accepted"`
	Unchanged int `json:"unchanged"`
	Rejected  int `json:"rejected"`
}

// StatusError is returned by postJSON/getJSON for a completed round-trip with a
// non-2xx status (after retries, for postJSON 429/5xx). Its message is unchanged
// from the untyped error it replaced for POST requests; the type lets callers
// branch on the status code.
type StatusError struct {
	Method string
	Path   string
	Status string
	Code   int
	Body   string
}

func (e *StatusError) Error() string {
	method := e.Method
	if method == "" {
		method = http.MethodPost
	}
	return fmt.Sprintf("%s %s: %s: %s", method, e.Path, e.Status, e.Body)
}

// Stats is a lock-free snapshot of upload health for the daemon health file.
type Stats struct {
	Requests      uint64
	Status429     uint64
	Failures      uint64
	BytesOut      uint64
	LastStatus    int
	LastError     string
	LastSuccessAt time.Time
}

type Client struct {
	baseURL string
	apiKey  string
	hc      *http.Client
	retry   RetryConfig

	requests   atomic.Uint64
	status429  atomic.Uint64
	failures   atomic.Uint64
	bytesOut   atomic.Uint64
	lastStatus atomic.Int64
	lastOKUnix atomic.Int64
	lastErr    atomic.Value // string
}

func New(baseURL, apiKey string, timeout time.Duration) *Client {
	c := &Client{
		baseURL: baseURL,
		apiKey:  apiKey,
		hc:      &http.Client{Timeout: timeout},
		retry: RetryConfig{
			MaxAttempts: defaultMaxAttempts,
			BaseDelay:   defaultBaseDelay,
			MaxDelay:    defaultMaxDelay,
		},
	}
	c.lastErr.Store("")
	return c
}

func (c *Client) Stats() Stats {
	lastErr, _ := c.lastErr.Load().(string)
	lastOK := c.lastOKUnix.Load()
	var lastSuccess time.Time
	if lastOK > 0 {
		lastSuccess = time.Unix(lastOK, 0).UTC()
	}
	return Stats{
		Requests:      c.requests.Load(),
		Status429:     c.status429.Load(),
		Failures:      c.failures.Load(),
		BytesOut:      c.bytesOut.Load(),
		LastStatus:    int(c.lastStatus.Load()),
		LastError:     lastErr,
		LastSuccessAt: lastSuccess,
	}
}

// SetRetryConfig overrides the default retry policy. Zero-valued fields keep
// the existing setting so callers can tweak one knob without restating the
// others. Intended for tests and operators who need to compress backoff.
func (c *Client) SetRetryConfig(rc RetryConfig) {
	if rc.MaxAttempts > 0 {
		c.retry.MaxAttempts = rc.MaxAttempts
	}
	if rc.BaseDelay > 0 {
		c.retry.BaseDelay = rc.BaseDelay
	}
	if rc.MaxDelay > 0 {
		c.retry.MaxDelay = rc.MaxDelay
	}
}

// stopRetry is a sentinel wrapper a caller returns from the doWithRetry op
// when it wants to surface a typed permanent error WITHOUT having the
// retry loop classify by status. The wrapped error is returned verbatim
// and errors.As/errors.Is keep working.
type stopRetry struct{ err error }

func (s stopRetry) Error() string { return s.err.Error() }
func (s stopRetry) Unwrap() error { return s.err }

// retryableStatus reports whether an HTTP status code should be retried.
// 429 and 5xx are transient; everything else (2xx success, 3xx misconfig,
// 4xx client error) terminates the loop.
func retryableStatus(code int) bool {
	if code == http.StatusTooManyRequests {
		return true
	}
	return code >= 500 && code <= 599
}

// parseRetryAfter parses an HTTP Retry-After header per RFC 7231 §7.1.3
// (integer-seconds OR HTTP-date). Returns (0, false) when missing or
// unparseable so the caller falls back to its computed backoff.
func parseRetryAfter(h string, now time.Time) (time.Duration, bool) {
	h = strings.TrimSpace(h)
	if h == "" {
		return 0, false
	}
	if secs, err := strconv.Atoi(h); err == nil {
		if secs < 0 {
			return 0, false
		}
		return time.Duration(secs) * time.Second, true
	}
	if t, err := http.ParseTime(h); err == nil {
		d := t.Sub(now)
		if d < 0 {
			return 0, true
		}
		return d, true
	}
	return 0, false
}

// computeBackoff returns the sleep duration for a given zero-based attempt
// number using exponential growth with full jitter in [0.5x, 1.5x], capped
// at MaxDelay.
func (c *Client) computeBackoff(attempt int) time.Duration {
	base := c.retry.BaseDelay
	if base <= 0 {
		base = defaultBaseDelay
	}
	maxD := c.retry.MaxDelay
	if maxD <= 0 {
		maxD = defaultMaxDelay
	}
	shift := attempt
	if shift > 30 {
		shift = 30
	}
	d := base * (1 << shift)
	if d <= 0 || d > maxD {
		d = maxD
	}
	jitter := 0.5 + mathrand.Float64()
	scaled := time.Duration(float64(d) * jitter)
	if scaled > maxD {
		scaled = maxD
	}
	if scaled <= 0 {
		scaled = base
	}
	return scaled
}

// sleepWithCtx sleeps for d or returns ctx.Err() if the context fires first.
func sleepWithCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			return nil
		}
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// doWithRetry runs op up to MaxAttempts times, sleeping between attempts
// with exponential-backoff-plus-jitter or a server-supplied Retry-After.
//
// op MUST return either (resp, nil) on a completed HTTP round-trip or
// (nil, err) on a transport error. The caller decides whether the response
// is a success; doWithRetry only classifies for retry purposes. If op
// returns stopRetry{err}, the wrapped err is returned immediately.
func (c *Client) doWithRetry(ctx context.Context, op func() (*http.Response, error)) (*http.Response, error) {
	maxAttempts := c.retry.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxAttempts
	}

	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		resp, err := op()
		if err != nil {
			var sr stopRetry
			if errors.As(err, &sr) {
				return nil, sr.err
			}
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			lastErr = err
			if attempt == maxAttempts-1 {
				break
			}
			if sleepErr := sleepWithCtx(ctx, c.computeBackoff(attempt)); sleepErr != nil {
				return nil, sleepErr
			}
			continue
		}

		if !retryableStatus(resp.StatusCode) {
			return resp, nil
		}

		delay := c.computeBackoff(attempt)
		if ra, ok := parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()); ok {
			if ra > c.retry.MaxDelay && c.retry.MaxDelay > 0 {
				ra = c.retry.MaxDelay
			}
			delay = ra
		}
		bodySnippet, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		lastErr = fmt.Errorf("status %d: %s", resp.StatusCode, bytes.TrimSpace(bodySnippet))

		if attempt == maxAttempts-1 {
			break
		}
		if sleepErr := sleepWithCtx(ctx, delay); sleepErr != nil {
			return nil, sleepErr
		}
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("retry exhausted after %d attempts", maxAttempts)
	}
	return nil, fmt.Errorf("upload retry exhausted after %d attempts: %w", maxAttempts, lastErr)
}

// postJSON is the common path for both telemetry endpoints: marshal body,
// send with bearer auth, retry on 429/5xx, parse the JSON response into
// dst (any pointer). On any non-2xx the body snippet is included in the
// error.
func (c *Client) postJSON(ctx context.Context, path string, body any, dst any) error {
	url := c.baseURL + path
	buf, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("marshal %s body: %w", path, err)
	}
	var payload []byte
	var gzipped bool
	if len(buf) >= 1024 {
		var zbuf bytes.Buffer
		zw := gzip.NewWriter(&zbuf)
		if _, err := zw.Write(buf); err == nil && zw.Close() == nil && zbuf.Len() < len(buf) {
			payload = zbuf.Bytes()
			gzipped = true
		}
	}
	if payload == nil {
		payload = buf
	}

	resp, err := c.doWithRetry(ctx, func() (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
		if err != nil {
			return nil, stopRetry{err: err}
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json")
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
		req.Header.Set("User-Agent", userAgent())
		req.Header.Set("X-Telemetry-Client-Version", version.Version)
		if gzipped {
			req.Header.Set("Content-Encoding", "gzip")
		}
		return c.hc.Do(req)
	})
	c.requests.Add(1)
	c.bytesOut.Add(uint64(len(payload)))
	if err != nil {
		c.failures.Add(1)
		c.lastErr.Store(err.Error())
		if strings.Contains(err.Error(), "status 429") {
			c.status429.Add(1)
		}
		return err
	}
	defer resp.Body.Close()
	c.lastStatus.Store(int64(resp.StatusCode))
	if resp.StatusCode == http.StatusTooManyRequests {
		c.status429.Add(1)
	}
	if resp.StatusCode >= 300 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		err := &StatusError{
			Path:   path,
			Status: resp.Status,
			Code:   resp.StatusCode,
			Body:   string(bytes.TrimSpace(snippet)),
		}
		c.failures.Add(1)
		c.lastErr.Store(err.Error())
		return err
	}
	c.lastOKUnix.Store(time.Now().Unix())
	c.lastErr.Store("")
	if dst == nil {
		io.Copy(io.Discard, resp.Body)
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return fmt.Errorf("read %s response: %w", path, err)
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("decode %s response: %w", path, err)
	}
	return nil
}

// getJSON performs a single authenticated GET request (no retry loop) and
// decodes the JSON response into dst.
func (c *Client) getJSON(ctx context.Context, path string, dst any) error {
	return c.getJSONWithClient(ctx, c.hc, path, dst)
}

func (c *Client) getJSONWithClient(ctx context.Context, hc *http.Client, path string, dst any) error {
	reqURL := c.baseURL + path
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	req.Header.Set("User-Agent", userAgent())
	req.Header.Set("X-Telemetry-Client-Version", version.Version)

	resp, err := hc.Do(req)
	c.requests.Add(1)
	if err != nil {
		if ctx.Err() == nil {
			c.failures.Add(1)
			c.lastErr.Store(err.Error())
		}
		return err
	}
	defer resp.Body.Close()
	c.lastStatus.Store(int64(resp.StatusCode))
	if resp.StatusCode == http.StatusTooManyRequests {
		c.status429.Add(1)
	}
	if resp.StatusCode >= 300 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		se := &StatusError{
			Method: http.MethodGet,
			Path:   path,
			Status: resp.Status,
			Code:   resp.StatusCode,
			Body:   string(bytes.TrimSpace(snippet)),
		}
		c.failures.Add(1)
		c.lastErr.Store(se.Error())
		return se
	}
	c.lastOKUnix.Store(time.Now().Unix())
	c.lastErr.Store("")
	if dst == nil {
		io.Copy(io.Discard, resp.Body)
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return fmt.Errorf("read %s response: %w", path, err)
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("decode %s response: %w", path, err)
	}
	return nil
}

// RegisterDevice upserts the (user, hostname) binding on Neura and returns
// the canonical device_id. Safe to call repeatedly — the server UPSERTs
// and bumps last_seen_at on each call, so this doubles as a heartbeat.
func (c *Client) RegisterDevice(ctx context.Context, req RegisterDeviceRequest) (string, error) {
	if req.Hostname == "" {
		return "", errors.New("hostname is required for device registration")
	}
	var out RegisterDeviceResponse
	if err := c.postJSON(ctx, "/api/telemetry/devices/register", req, &out); err != nil {
		return "", err
	}
	if out.DeviceID == "" {
		return "", errors.New("server returned empty device_id")
	}
	return out.DeviceID, nil
}

// UploadEventBatch ships one batch of parsed telemetry events. deviceID is
// optional — pass an empty string when the daemon hasn't successfully
// registered yet; the server still accepts the batch and just doesn't
// stamp telemetry_sessions.device_id. Returns the server's accepted +
// deduped counts (replay-safe via idempotency_key).
func (c *Client) UploadEventBatch(ctx context.Context, deviceID string, events []EventUpload) (EventBatchResponse, error) {
	if len(events) == 0 {
		return EventBatchResponse{}, nil
	}
	var out EventBatchResponse
	if err := c.postJSON(ctx, "/api/telemetry/events", EventBatchRequest{
		DeviceID: deviceID,
		Events:   events,
	}, &out); err != nil {
		return EventBatchResponse{}, err
	}
	return out, nil
}

// UploadGitContext ships one batch of resolved git contexts to
// POST /api/telemetry/git-context. The caller (cwdresolver) keeps batches at
// or under cwdresolver.MaxGitContextBatch; a larger slice is rejected here
// rather than earning a guaranteed 413.
//
// Error mapping (the resolver's policy keys off these types):
//
//   - 404 -> cwdresolver.EndpointNotFoundError: old backend, disable.
//   - 401/403 -> plain error: same as /events, keep the batch and retry on
//     the next interval (a rotated key recovers without a restart).
//   - other 4xx -> cwdresolver.PermanentUploadError: drop this batch.
//   - 429/5xx -> already retried with backoff by postJSON; plain error.
func (c *Client) UploadGitContext(ctx context.Context, deviceID, hostname string, entries []cwdresolver.GitContextEntry) error {
	if len(entries) == 0 {
		return nil
	}
	if len(entries) > cwdresolver.MaxGitContextBatch {
		return cwdresolver.PermanentUploadError{
			Status: http.StatusRequestEntityTooLarge,
			Body:   fmt.Sprintf("client refused batch of %d entries (max %d)", len(entries), cwdresolver.MaxGitContextBatch),
		}
	}
	const path = "/api/telemetry/git-context"
	var out GitContextResponse
	err := c.postJSON(ctx, path, GitContextRequest{
		DeviceID: deviceID,
		Hostname: hostname,
		Entries:  entries,
	}, &out)
	if err == nil {
		return nil
	}
	var se *StatusError
	if errors.As(err, &se) {
		switch {
		case se.Code == http.StatusNotFound:
			return cwdresolver.EndpointNotFoundError{URL: c.baseURL + path}
		case se.Code == http.StatusUnauthorized || se.Code == http.StatusForbidden:
			return err
		case se.Code >= 400 && se.Code < 500 && se.Code != http.StatusTooManyRequests:
			return cwdresolver.PermanentUploadError{Status: se.Code, Body: se.Body}
		}
	}
	return err
}

// CommitBatchRequest matches POST /api/telemetry/commits.
type CommitBatchRequest struct {
	Commits []commitlog.Commit `json:"commits"`
}

// CommitBatchResponse mirrors the server's 200 body.
type CommitBatchResponse struct {
	Accepted int `json:"accepted"`
	Rejected int `json:"rejected"`
}

// UploadCommits ships one batch of commits to POST /api/telemetry/commits.
// Error mapping (the commitlog tailer keys off these types):
//
//   - 404 -> commitlog.EndpointNotFoundError: route not deployed, pause.
//   - 401/403 -> plain error: keep the offset, retry next poll.
//   - other 4xx -> commitlog.PermanentUploadError: skip this batch.
//   - 429/5xx (incl. the server's 503 "commit repo not available") ->
//     already retried with backoff by postJSON; plain error, retried later.
func (c *Client) UploadCommits(ctx context.Context, commits []commitlog.Commit) error {
	if len(commits) == 0 {
		return nil
	}
	const path = "/api/telemetry/commits"
	var out CommitBatchResponse
	err := c.postJSON(ctx, path, CommitBatchRequest{Commits: commits}, &out)
	if err == nil {
		return nil
	}
	var se *StatusError
	if errors.As(err, &se) {
		switch {
		case se.Code == http.StatusNotFound:
			return commitlog.EndpointNotFoundError{URL: c.baseURL + path}
		case se.Code == http.StatusUnauthorized || se.Code == http.StatusForbidden:
			return err
		case se.Code >= 400 && se.Code < 500 && se.Code != http.StatusTooManyRequests:
			return commitlog.PermanentUploadError{Status: se.Code, Body: se.Body}
		}
	}
	return err
}

// UploadConductorSessionMeta is a graceful-degrade stub: the
// /api/telemetry/conductor-session-meta endpoint is not yet implemented
// server-side (NEURA-647 follow-up). Returning EndpointNotFoundError lets the
// conductor reader degrade to local-only without code changes.
func (c *Client) UploadConductorSessionMeta(ctx context.Context, entry conductor.ConductorSessionMeta, idempotencyKey string) error {
	return conductor.EndpointNotFoundError{URL: c.baseURL + "/api/telemetry/conductor-session-meta"}
}

// MeshHostReport matches POST /api/agent-mesh/hosts/report (Agent Mesh v1).
type MeshHostReport = mesh.HostReport

// MeshHostReportResponse mirrors the 200 OK body of POST /api/agent-mesh/hosts/report.
type MeshHostReportResponse = mesh.HostReportResponse

// MeshInboxResponse mirrors the 200 OK body of GET /api/agent-mesh/hosts/{host_id}/inbox.
type MeshInboxResponse = mesh.InboxResponse

// MeshAck is one item in POST /api/agent-mesh/deliveries/ack.
type MeshAck = mesh.AckItem

const meshInboxHTTPTimeout = 35 * time.Second

var (
	_ mesh.Uploader    = (*Client)(nil)
	_ mesh.InboxClient = (*Client)(nil)
)

// ReportMeshHost posts a full live-session snapshot to
// POST /api/agent-mesh/hosts/report. HTTP 404 (feature flag off or older
// backend) maps to mesh.EndpointNotFoundError.
func (c *Client) ReportMeshHost(ctx context.Context, req MeshHostReport) (MeshHostReportResponse, error) {
	if req.Hostname == "" {
		return MeshHostReportResponse{}, errors.New("hostname is required for mesh host report")
	}
	if req.Sessions == nil {
		req.Sessions = []mesh.Session{}
	}
	const path = "/api/agent-mesh/hosts/report"
	var out MeshHostReportResponse
	err := c.postJSON(ctx, path, req, &out)
	if err != nil {
		var se *StatusError
		if errors.As(err, &se) && se.Code == http.StatusNotFound {
			return MeshHostReportResponse{}, mesh.EndpointNotFoundError{URL: c.baseURL + path}
		}
		return MeshHostReportResponse{}, err
	}
	return out, nil
}

// PollMeshInbox long-polls GET /api/agent-mesh/hosts/{host_id}/inbox?wait=N
// with a 35-second per-call HTTP timeout and no retry loop (backoff is owned
// by the inbox loop). HTTP 404 maps to mesh.EndpointNotFoundError.
func (c *Client) PollMeshInbox(ctx context.Context, hostID string, waitSeconds int) (MeshInboxResponse, error) {
	if hostID == "" {
		return MeshInboxResponse{}, errors.New("host_id is required for mesh inbox poll")
	}
	if waitSeconds < 0 {
		waitSeconds = 0
	}
	path := fmt.Sprintf("/api/agent-mesh/hosts/%s/inbox?wait=%d", url.PathEscape(hostID), waitSeconds)
	hc := *c.hc
	hc.Timeout = meshInboxHTTPTimeout
	var out MeshInboxResponse
	if err := c.getJSONWithClient(ctx, &hc, path, &out); err != nil {
		var se *StatusError
		if errors.As(err, &se) && se.Code == http.StatusNotFound {
			return MeshInboxResponse{}, mesh.EndpointNotFoundError{URL: c.baseURL + path}
		}
		return MeshInboxResponse{}, err
	}
	return out, nil
}

// AckMeshDeliveries posts a batch of delivery acknowledgements to
// POST /api/agent-mesh/deliveries/ack. Empty ack slices are a no-op.
// HTTP 404 maps to mesh.EndpointNotFoundError.
func (c *Client) AckMeshDeliveries(ctx context.Context, acks []MeshAck) error {
	if len(acks) == 0 {
		return nil
	}
	const path = "/api/agent-mesh/deliveries/ack"
	var out mesh.AckResponse
	if err := c.postJSON(ctx, path, mesh.AckRequest{Acks: acks}, &out); err != nil {
		var se *StatusError
		if errors.As(err, &se) && se.Code == http.StatusNotFound {
			return mesh.EndpointNotFoundError{URL: c.baseURL + path}
		}
		return err
	}
	return nil
}
