package uploader

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	mathrand "math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/abhirupghosh/code-telemetry/internal/conductor"
	"github.com/abhirupghosh/code-telemetry/internal/cwdresolver"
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

type Chunk struct {
	Source      string
	SessionID   string
	Path        string
	OffsetStart int64
	OffsetEnd   int64
	Data        []byte
}

type Client struct {
	baseURL string
	apiKey  string
	hc      *http.Client
	retry   RetryConfig
}

func New(baseURL, apiKey string, timeout time.Duration) *Client {
	return &Client{
		baseURL: baseURL,
		apiKey:  apiKey,
		hc:      &http.Client{Timeout: timeout},
		retry: RetryConfig{
			MaxAttempts: defaultMaxAttempts,
			BaseDelay:   defaultBaseDelay,
			MaxDelay:    defaultMaxDelay,
		},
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

func pathHash(p string) string {
	sum := sha256.Sum256([]byte(p))
	return hex.EncodeToString(sum[:])
}

// stopRetry is a sentinel wrapper a caller returns from the doWithRetry op
// when it wants to surface a typed permanent error (EndpointNotFoundError,
// PermanentUploadError) WITHOUT having the retry loop classify by status.
// The wrapped error is returned verbatim and errors.As/errors.Is keep working.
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
// at MaxDelay. Pulled out for clarity and to make the math testable.
func (c *Client) computeBackoff(attempt int) time.Duration {
	base := c.retry.BaseDelay
	if base <= 0 {
		base = defaultBaseDelay
	}
	max := c.retry.MaxDelay
	if max <= 0 {
		max = defaultMaxDelay
	}
	// Guard against shift overflow on absurd attempt counts.
	shift := attempt
	if shift > 30 {
		shift = 30
	}
	d := base * (1 << shift)
	if d <= 0 || d > max {
		d = max
	}
	// Full jitter in [0.5, 1.5].
	jitter := 0.5 + mathrand.Float64()
	scaled := time.Duration(float64(d) * jitter)
	if scaled > max {
		scaled = max
	}
	if scaled <= 0 {
		scaled = base
	}
	return scaled
}

// sleepWithCtx sleeps for d or returns ctx.Err() if the context fires first.
// Returning ctx.Err() lets the caller propagate cancellation without
// wrapping, preserving errors.Is(err, context.Canceled) behavior.
func sleepWithCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		// Still respect context cancellation for zero-duration sleeps.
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
// is a success; doWithRetry only classifies for retry purposes.
//
// If op returns stopRetry{err}, the wrapped err is returned immediately —
// this is how UploadCwdContext / UploadConductorSessionMeta surface their
// typed PermanentUploadError / EndpointNotFoundError without the loop
// reclassifying status codes.
//
// On retryable failure the response body is drained and closed so the
// underlying connection can be reused for the next attempt.
func (c *Client) doWithRetry(ctx context.Context, op func() (*http.Response, error)) (*http.Response, error) {
	maxAttempts := c.retry.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxAttempts
	}

	var (
		lastErr  error
		lastResp *http.Response
	)
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		resp, err := op()
		if err != nil {
			// stopRetry: caller already produced a typed permanent error.
			var sr stopRetry
			if errors.As(err, &sr) {
				return nil, sr.err
			}
			// Network/transport error → retryable. Honor ctx cancellation.
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			lastErr = err
			lastResp = nil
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

		// Retryable status. Decide delay (Retry-After wins if present),
		// drain+close body so the connection can be pooled, then loop.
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
		lastResp = resp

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
	if lastResp != nil {
		return nil, fmt.Errorf("upload retry exhausted after %d attempts: %w", maxAttempts, lastErr)
	}
	return nil, fmt.Errorf("upload retry exhausted after %d attempts: %w", maxAttempts, lastErr)
}

func (c *Client) Upload(ctx context.Context, ch Chunk) error {
	url := c.baseURL + "/api/telemetry/claude-codex"

	resp, err := c.doWithRetry(ctx, func() (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(ch.Data))
		if err != nil {
			return nil, stopRetry{err: err}
		}
		req.Header.Set("Content-Type", "application/x-ndjson")
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
		req.Header.Set("User-Agent", userAgent())
		req.Header.Set("X-Telemetry-Client-Version", version.Version)
		req.Header.Set("X-Telemetry-Source", ch.Source)
		req.Header.Set("X-Telemetry-Session-Id", ch.SessionID)
		req.Header.Set("X-Telemetry-Path-Hash", pathHash(ch.Path))
		req.Header.Set("X-Telemetry-Offset-Start", strconv.FormatInt(ch.OffsetStart, 10))
		req.Header.Set("X-Telemetry-Offset-End", strconv.FormatInt(ch.OffsetEnd, 10))
		return c.hc.Do(req)
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("upload %s [%d-%d]: %s: %s",
			ch.SessionID, ch.OffsetStart, ch.OffsetEnd, resp.Status, body)
	}
	io.Copy(io.Discard, resp.Body)
	return nil
}

// UploadCwdContext ships a single resolved cwd entry to Neura. The status
// code is translated into typed errors so the resolver can apply policy:
//
//	404            → cwdresolver.EndpointNotFoundError (degrade to local-only)
//	other 4xx      → cwdresolver.PermanentUploadError  (log, don't retry)
//	5xx / network  → plain error                       (retry on next backfill)
//
// 429 and 5xx are retried in-process with exponential backoff (honoring
// Retry-After) before the plain error is returned, so the resolver's
// per-tick retry only fires for sustained outages.
func (c *Client) UploadCwdContext(ctx context.Context, entry cwdresolver.CwdContextEntry) error {
	url := c.baseURL + "/api/telemetry/cwd-context"
	body, err := json.Marshal(entry)
	if err != nil {
		return err
	}

	resp, err := c.doWithRetry(ctx, func() (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			return nil, stopRetry{err: err}
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
		req.Header.Set("User-Agent", userAgent())
		req.Header.Set("X-Telemetry-Client-Version", version.Version)
		req.Header.Set("X-Telemetry-Cwd-Hash", entry.CwdHash)
		req.Header.Set("X-Telemetry-Captured-At", entry.CapturedAt.UTC().Format(time.RFC3339))
		req.Header.Set("X-Telemetry-Resolver-Version", strconv.Itoa(entry.ResolverVersion))

		resp, doErr := c.hc.Do(req)
		if doErr != nil {
			return nil, doErr
		}
		// Translate permanent 4xx into typed errors here, BEFORE the retry
		// loop sees the status, so the typed identity survives unmolested.
		if resp.StatusCode == http.StatusNotFound {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			return nil, stopRetry{err: cwdresolver.EndpointNotFoundError{URL: url}}
		}
		if resp.StatusCode >= 400 && resp.StatusCode < 500 && resp.StatusCode != http.StatusTooManyRequests {
			buf, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			return nil, stopRetry{err: cwdresolver.PermanentUploadError{Status: resp.StatusCode, Body: string(buf)}}
		}
		return resp, nil
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		buf, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("upload cwd-context: %s: %s", resp.Status, buf)
	}
	io.Copy(io.Discard, resp.Body)
	return nil
}

// UploadConductorSessionMeta ships one Conductor session-metadata
// document to Neura. Mirrors UploadCwdContext's error policy so the
// conductor reader can apply identical graceful-degrade rules:
//
//	404            → conductor.EndpointNotFoundError (degrade to local-only)
//	other 4xx      → conductor.PermanentUploadError  (log, don't retry)
//	5xx / network  → plain error                     (retry on next poll)
//
// The idempotency key passed in is sha256(claude_session_id + ':' +
// RFC3339Nano) — see conductor.idempotencyKey. The backend should
// upsert keyed on this header so a daemon restart that replays
// already-emitted rows is a no-op. The in-process retry loop honors
// Retry-After on 429 / 503 responses; the idempotency key makes
// duplicated POSTs from a retry safe by construction.
func (c *Client) UploadConductorSessionMeta(ctx context.Context, entry conductor.ConductorSessionMeta, idempotencyKey string) error {
	url := c.baseURL + "/api/telemetry/conductor-session-meta"
	body, err := json.Marshal(entry)
	if err != nil {
		return err
	}

	resp, err := c.doWithRetry(ctx, func() (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			return nil, stopRetry{err: err}
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
		req.Header.Set("User-Agent", userAgent())
		req.Header.Set("X-Telemetry-Client-Version", version.Version)
		req.Header.Set("X-Telemetry-Idempotency-Key", idempotencyKey)
		req.Header.Set("X-Telemetry-Reader-Version", strconv.Itoa(entry.ReaderVersion))
		req.Header.Set("X-Telemetry-Captured-At", entry.CapturedAt.UTC().Format(time.RFC3339))

		resp, doErr := c.hc.Do(req)
		if doErr != nil {
			return nil, doErr
		}
		if resp.StatusCode == http.StatusNotFound {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			return nil, stopRetry{err: conductor.EndpointNotFoundError{URL: url}}
		}
		if resp.StatusCode >= 400 && resp.StatusCode < 500 && resp.StatusCode != http.StatusTooManyRequests {
			buf, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			return nil, stopRetry{err: conductor.PermanentUploadError{Status: resp.StatusCode, Body: string(buf)}}
		}
		return resp, nil
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		buf, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("upload conductor-session-meta: %s: %s", resp.Status, buf)
	}
	io.Copy(io.Discard, resp.Body)
	return nil
}
