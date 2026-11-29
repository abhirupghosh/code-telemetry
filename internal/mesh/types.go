// Package mesh discovers live coding-agent sessions on the host and reports
// full snapshots to Neura's POST /api/agent-mesh/hosts/report endpoint
// (Agent Mesh wire contract v1).
package mesh

import (
	"context"
	"encoding/json"
	"math"
	"time"
)

// Session is one item in POST /api/agent-mesh/hosts/report's sessions[] array
// (Agent Mesh contract v1 §3.1). Unexported host-local fields are never
// serialized.
type Session struct {
	Tool              string     `json:"tool"`
	ExternalSessionID string     `json:"external_session_id"`
	Surface           string     `json:"surface"`
	State             string     `json:"state"`
	Reach             string     `json:"reach"`
	Name              string     `json:"name,omitempty"`
	Repo              string     `json:"repo,omitempty"`
	Branch            string     `json:"branch,omitempty"`
	TicketID          string     `json:"ticket_id,omitempty"`
	StartedAt         *time.Time `json:"started_at,omitempty"`
	LastActivityAt    *time.Time `json:"last_activity_at,omitempty"`

	cwd      string
	pid      int
	tmuxPane string
}

// HostReport is the request body for POST /api/agent-mesh/hosts/report.
type HostReport struct {
	Contract      int       `json:"contract"`
	Hostname      string    `json:"hostname"`
	OS            string    `json:"os,omitempty"`
	DaemonVersion string    `json:"daemon_version,omitempty"`
	Capabilities  []string  `json:"capabilities"`
	Sessions      []Session `json:"sessions"`
}

// ReportedSession maps one reported session to its server-assigned UUID.
type ReportedSession struct {
	Tool              string `json:"tool"`
	ExternalSessionID string `json:"external_session_id"`
	SessionID         string `json:"session_id"`
}

// HostReportResponse mirrors the 200 OK body of POST /api/agent-mesh/hosts/report.
type HostReportResponse struct {
	HostID           string            `json:"host_id"`
	Sessions         []ReportedSession `json:"sessions"`
	PollAfterSeconds int               `json:"poll_after_seconds"`
}

// Uploader posts a host report snapshot to Neura. *uploader.Client satisfies
// this interface directly.
type Uploader interface {
	ReportMeshHost(ctx context.Context, req HostReport) (HostReportResponse, error)
}

// EndpointNotFoundError signals HTTP 404 from /api/agent-mesh/hosts/report
// (feature flag off or older backend). The reporter backs off quietly.
type EndpointNotFoundError struct{ URL string }

func (e EndpointNotFoundError) Error() string {
	return "mesh: endpoint not found: " + e.URL
}

const maxSessionFileBytes = 64 * 1024

// parseFlexTime parses an RFC3339 string or a unix timestamp (seconds, ms, or ns)
// into a UTC time pointer. Returns nil for null, empty, or unparseable values.
func parseFlexTime(raw json.RawMessage) *time.Time {
	if len(raw) == 0 {
		return nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		if s == "" {
			return nil
		}
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			u := t.UTC()
			return &u
		}
		if t, err := time.Parse(time.RFC3339, s); err == nil {
			u := t.UTC()
			return &u
		}
		return nil
	}
	var n float64
	if err := json.Unmarshal(raw, &n); err == nil && n > 0 && !math.IsNaN(n) && !math.IsInf(n, 0) {
		var u time.Time
		switch {
		case n >= 1e15:
			u = time.Unix(0, int64(n)).UTC()
		case n >= 1e12:
			u = time.UnixMilli(int64(n)).UTC()
		default:
			sec := int64(n)
			nsec := int64((n - math.Floor(n)) * 1e9)
			u = time.Unix(sec, nsec).UTC()
		}
		return &u
	}
	return nil
}
