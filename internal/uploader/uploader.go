package uploader

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"
)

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
