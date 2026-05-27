package uploader

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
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
}

func New(baseURL, apiKey string, timeout time.Duration) *Client {
	return &Client{
		baseURL: baseURL,
		apiKey:  apiKey,
		hc:      &http.Client{Timeout: timeout},
	}
}

func pathHash(p string) string {
	sum := sha256.Sum256([]byte(p))
	return hex.EncodeToString(sum[:])
}

func (c *Client) Upload(ctx context.Context, ch Chunk) error {
	url := c.baseURL + "/api/telemetry/claude-codex"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(ch.Data))
	if err != nil {
		return err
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

	resp, err := c.hc.Do(req)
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
func (c *Client) UploadCwdContext(ctx context.Context, entry cwdresolver.CwdContextEntry) error {
	url := c.baseURL + "/api/telemetry/cwd-context"
	body, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	req.Header.Set("User-Agent", userAgent())
	req.Header.Set("X-Telemetry-Client-Version", version.Version)
	req.Header.Set("X-Telemetry-Cwd-Hash", entry.CwdHash)
	req.Header.Set("X-Telemetry-Captured-At", entry.CapturedAt.UTC().Format(time.RFC3339))
	req.Header.Set("X-Telemetry-Resolver-Version", strconv.Itoa(entry.ResolverVersion))

	resp, err := c.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		io.Copy(io.Discard, resp.Body)
		return cwdresolver.EndpointNotFoundError{URL: url}
	}
	if resp.StatusCode >= 400 && resp.StatusCode < 500 {
		buf, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return cwdresolver.PermanentUploadError{Status: resp.StatusCode, Body: string(buf)}
	}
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
// already-emitted rows is a no-op.
func (c *Client) UploadConductorSessionMeta(ctx context.Context, entry conductor.ConductorSessionMeta, idempotencyKey string) error {
	url := c.baseURL + "/api/telemetry/conductor-session-meta"
	body, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	req.Header.Set("User-Agent", userAgent())
	req.Header.Set("X-Telemetry-Client-Version", version.Version)
	req.Header.Set("X-Telemetry-Idempotency-Key", idempotencyKey)
	req.Header.Set("X-Telemetry-Reader-Version", strconv.Itoa(entry.ReaderVersion))
	req.Header.Set("X-Telemetry-Captured-At", entry.CapturedAt.UTC().Format(time.RFC3339))

	resp, err := c.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		io.Copy(io.Discard, resp.Body)
		return conductor.EndpointNotFoundError{URL: url}
	}
	if resp.StatusCode >= 400 && resp.StatusCode < 500 {
		buf, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return conductor.PermanentUploadError{Status: resp.StatusCode, Body: string(buf)}
	}
	if resp.StatusCode >= 300 {
		buf, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("upload conductor-session-meta: %s: %s", resp.Status, buf)
	}
	io.Copy(io.Discard, resp.Body)
	return nil
}
