package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	NeuraBaseURL    string        `json:"neura_base_url"`
	APIKey          string        `json:"api_key"`
	ClaudeRoot      string        `json:"claude_root"`
	CodexRoot       string        `json:"codex_root"`
	GrokRoot        string        `json:"grok_root"`
	StatePath       string        `json:"state_path"`
	UploadInterval  time.Duration `json:"-"`
	UploadIntervalS int           `json:"upload_interval_seconds"`
	MaxBatchBytes   int           `json:"max_batch_bytes"`
	HTTPTimeout     time.Duration `json:"-"`
	HTTPTimeoutS    int           `json:"http_timeout_seconds"`

	// FlushInterval is the cadence at which the global flush queue
	// drains buffered events to Neura. Smaller values reduce in-memory
	// residency (and shutdown drain time) at the cost of more outbound
	// requests; larger values pack more events per request and tame the
	// rate limiter during catchup / subagent storms. 2s is the
	// NEURA-652 default — empirically the sweet spot for a single laptop's
	// catchup against Neura's ~10 req/s/user limit.
	FlushInterval  time.Duration `json:"-"`
	FlushIntervalS int           `json:"flush_interval_seconds"`

	// MaxBufferedBytes / MaxBufferedEvents bound the flush queue's
	// in-memory backlog. They are the daemon's own backpressure
	// threshold: once the buffer would exceed either cap the queue sheds
	// the incoming push and the watcher re-parses that byte range on its
	// next tick (no data loss, just delayed delivery).
	//
	// These MUST stay comfortably below the cgroup ceiling in
	// deploy/systemd/code-telemetry.service. If the app-level cap sits
	// above MemoryHigh= the kernel starts throttling the process before
	// the daemon ever sheds, the drain goroutine stalls, and the daemon
	// goes silent without ever recording a failure. See
	// DefaultMaxBufferedBytes for the arithmetic.
	//
	// Zero or negative values fall back to the defaults below.
	MaxBufferedBytes  int `json:"max_buffered_bytes"`
	MaxBufferedEvents int `json:"max_buffered_events"`

	// Codex stores event-level telemetry in ~/.codex/logs_2.sqlite. We tail
	// the `logs` table by autoincrement id and ship new rows as JSONL chunks
	// through the same endpoint as transcripts.
	CodexSQLitePath  string        `json:"codex_sqlite_path"`
	CodexStateDBPath string        `json:"codex_state_db_path"`
	SQLPollInterval  time.Duration `json:"-"`
	SQLPollIntervalS int           `json:"sql_poll_interval_seconds"`

	SnapshotInterval  time.Duration `json:"-"`
	SnapshotIntervalS int           `json:"snapshot_interval_seconds"`

	// Hostname sent in POST /api/telemetry/devices/register; left empty
	// the daemon falls back to os.Hostname() at startup.
	Hostname string `json:"hostname,omitempty"`

	CwdResolver CwdResolverConfig `json:"cwd_resolver"`

	Conductor ConductorConfig `json:"conductor"`

	// CommitLog tails the agent-skills post-commit log and ships commits to
	// POST /api/telemetry/commits (internal/commitlog).
	CommitLog CommitLogConfig `json:"commit_log"`

	// ExtraSources controls top-level append-only files tailed alongside
	// the recursive Claude/Codex roots. Defaults are filled in by Load so
	// existing configs continue to work; setting Disabled=true skips all
	// extras (useful for test deploys that shouldn't ship real history).
	ExtraSources ExtraSourcesConfig `json:"extra_sources"`

	// Mesh controls live agent-session reporting (Agent Mesh v1, internal/mesh).
	// Off by default until explicitly enabled.
	Mesh MeshConfig `json:"mesh"`
}

// MeshConfig controls the Agent Mesh live-session reporter.
type MeshConfig struct {
	Enabled            bool     `json:"enabled"`
	ReportSeconds      int      `json:"report_seconds"`
	RepoOwnerAllowlist []string `json:"repo_owner_allowlist"`
	TmuxInject         bool     `json:"tmux_inject"`
	StateDir           string   `json:"state_dir,omitempty"`
}

// ExtraSourcesConfig pins the paths of the top-level history / index
// JSONL files that the daemon tails in addition to the recursive
// session roots. Empty paths skip that single source; Disabled=true
// skips all three.
type ExtraSourcesConfig struct {
	ClaudeHistoryPath     string `json:"claude_history_path,omitempty"`
	CodexHistoryPath      string `json:"codex_history_path,omitempty"`
	CodexSessionIndexPath string `json:"codex_session_index_path,omitempty"`
	Disabled              bool   `json:"disabled,omitempty"`
}

// ConductorConfig controls the Conductor.app SQLite metadata reader.
// The reader auto-disables on non-macOS hosts even when Enabled=true
// because the DB only exists on Mac, so leaving this on by default is
// safe everywhere. See internal/conductor for details.
type ConductorConfig struct {
	Enabled             bool   `json:"enabled"`
	DBPath              string `json:"db_path,omitempty"`
	PollMinutes         int    `json:"poll_minutes"`
	StatePath           string `json:"state_path,omitempty"`
	UploadEnabled       bool   `json:"upload_enabled"`
	IncludeDiffComments bool   `json:"include_diff_comments"`
	IncludeAttachments  bool   `json:"include_attachments"`
}

// CommitLogConfig controls the git commit log tailer. Enabled by default:
// a missing log file is skipped, and an older backend's 404 pauses upload
// with back-off without losing the offset.
type CommitLogConfig struct {
	Enabled     bool   `json:"enabled"`
	Path        string `json:"path,omitempty"`
	PollSeconds int    `json:"poll_seconds"`
}

// CwdResolverConfig controls the cwd → git context resolver. Defaults are
// applied in Load so a zero value is usable.
type CwdResolverConfig struct {
	Enabled         bool   `json:"enabled"`
	TTLHours        int    `json:"ttl_hours"`
	BackfillMinutes int    `json:"backfill_minutes"`
	GitTimeoutS     int    `json:"git_timeout_seconds"`
	UploadEnabled   bool   `json:"upload_enabled"`
	StatePath       string `json:"state_path,omitempty"`
}

// Buffer-ceiling defaults. These are the single source of truth — the
// flush queue's internal fallbacks are defined in terms of these
// constants so config and daemon can never drift apart.
//
// Sizing, against the shipped unit's MemoryHigh=512M / MemoryMax=768M
// (deploy/systemd/code-telemetry.service):
//
//	 64 MiB   accounted backlog (payload bytes + 256 B/event envelope tax)
//	×1.5      real retained size — the accounting undercounts the Event
//	          struct, its interned strings and the slice headers
//	×2        Go heap headroom; at the default GOGC=100 the heap grows to
//	          roughly twice the live set before a collection runs
//	+ 4 MiB   the marshalled batch body held during an in-flight upload
//	+ ~50 MiB base RSS (runtime, watcher fd table, cwd-resolver state)
//	≈ 250 MiB peak
//
// That leaves >2x headroom under MemoryHigh, so the daemon reaches its
// own shed-and-re-parse path long before the kernel ever throttles it.
// Degrading gracefully is always preferable to a cgroup stall: a shed
// push is re-parsed on the next watcher tick, whereas a throttled
// process wedges the drain goroutine with no error recorded anywhere.
//
// The event cap is the secondary guard, for a backlog of many tiny
// events that stays under the byte cap: 100_000 events x ~600 B real
// retained ≈ 60 MiB, which lands in the same envelope as the byte cap.
const (
	DefaultMaxBufferedBytes  = 64 * 1024 * 1024
	DefaultMaxBufferedEvents = 100_000
)

func Load() (*Config, error) {
	c := defaults()

	path := os.Getenv("CODE_TELEMETRY_CONFIG")
	if path == "" {
		path = filepath.Join(userConfigDir(), "code-telemetry", "config.json")
	}
	if data, err := os.ReadFile(path); err == nil {
		if err := json.Unmarshal(data, c); err != nil {
			return nil, fmt.Errorf("parse %s: %w", path, err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	applyEnv(c)
	c.UploadInterval = time.Duration(c.UploadIntervalS) * time.Second
	c.HTTPTimeout = time.Duration(c.HTTPTimeoutS) * time.Second
	c.SnapshotInterval = time.Duration(c.SnapshotIntervalS) * time.Second
	c.FlushInterval = time.Duration(c.FlushIntervalS) * time.Second

	// A config that pins these to 0 (or something negative) gets the
	// defaults rather than an unbounded — or instantly-full — buffer.
	if c.MaxBufferedBytes <= 0 {
		c.MaxBufferedBytes = DefaultMaxBufferedBytes
	}
	if c.MaxBufferedEvents <= 0 {
		c.MaxBufferedEvents = DefaultMaxBufferedEvents
	}
	if c.Mesh.ReportSeconds <= 0 {
		c.Mesh.ReportSeconds = 10
	}
	if c.Mesh.StateDir == "" {
		home, _ := os.UserHomeDir()
		c.Mesh.StateDir = filepath.Join(home, ".neura", "mesh")
	} else {
		c.Mesh.StateDir = expandHome(c.Mesh.StateDir)
	}

	if c.NeuraBaseURL == "" {
		return nil, errors.New("neura_base_url required (CODE_TELEMETRY_NEURA_URL)")
	}
	if c.APIKey == "" {
		return nil, errors.New("api_key required (CODE_TELEMETRY_API_KEY = your Neura personal token)")
	}
	c.NeuraBaseURL = strings.TrimRight(c.NeuraBaseURL, "/")
	return c, nil
}

func defaults() *Config {
	home, _ := os.UserHomeDir()
	return &Config{
		// Default to production Neura. Override with CODE_TELEMETRY_NEURA_URL
		// for staging or a self-hosted instance.
		NeuraBaseURL:      "https://api.neura.abhirupghosh.com",
		ClaudeRoot:        filepath.Join(home, ".claude", "projects"),
		CodexRoot:         filepath.Join(home, ".codex", "sessions"),
		GrokRoot:          filepath.Join(home, ".grok", "sessions"),
		CodexSQLitePath:   filepath.Join(home, ".codex", "logs_2.sqlite"),
		CodexStateDBPath:  filepath.Join(home, ".codex", "state_5.sqlite"),
		StatePath:         filepath.Join(userStateDir(), "code-telemetry", "state.json"),
		UploadIntervalS:   5,
		HTTPTimeoutS:      30,
		MaxBatchBytes:     4 * 1024 * 1024,
		SnapshotIntervalS: 24 * 60 * 60,
		FlushIntervalS:    2,
		MaxBufferedBytes:  DefaultMaxBufferedBytes,
		MaxBufferedEvents: DefaultMaxBufferedEvents,
		CwdResolver: CwdResolverConfig{
			Enabled:         true,
			TTLHours:        6,
			BackfillMinutes: 15,
			GitTimeoutS:     5,
			// Ships resolved git contexts to POST
			// /api/telemetry/git-context. Safe to default on: an older
			// backend answers 404 and the resolver pauses upload with
			// back-off (1h doubling to 24h), keeping the backlog, and
			// resumes on its own once the route exists.
			UploadEnabled: true,
			StatePath:     filepath.Join(userStateDir(), "code-telemetry", "cwd-context.json"),
		},
		Conductor: ConductorConfig{
			Enabled:     true,
			PollMinutes: 15,
			// UploadEnabled stays false by default until the
			// /api/telemetry/conductor-session-meta endpoint lands
			// on Neura (NEURA-647 followup). Reader still runs and
			// surfaces local state; just doesn't ship.
			UploadEnabled:       false,
			IncludeAttachments:  true,
			IncludeDiffComments: false,
			StatePath:           filepath.Join(userStateDir(), "code-telemetry", "conductor.json"),
		},
		CommitLog: CommitLogConfig{
			Enabled:     true,
			Path:        filepath.Join(home, ".neura", "commit-log.jsonl"),
			PollSeconds: 10,
		},
		ExtraSources: ExtraSourcesConfig{
			ClaudeHistoryPath:     filepath.Join(home, ".claude", "history.jsonl"),
			CodexHistoryPath:      filepath.Join(home, ".codex", "history.jsonl"),
			CodexSessionIndexPath: filepath.Join(home, ".codex", "session_index.jsonl"),
		},
		Mesh: MeshConfig{
			Enabled:            false,
			ReportSeconds:      10,
			RepoOwnerAllowlist: []string{"abhirupghosh"},
			TmuxInject:         false,
			StateDir:           filepath.Join(home, ".neura", "mesh"),
		},
	}
}

func applyEnv(c *Config) {
	if v := os.Getenv("CODE_TELEMETRY_NEURA_URL"); v != "" {
		c.NeuraBaseURL = v
	}
	if v := os.Getenv("CODE_TELEMETRY_API_KEY"); v != "" {
		c.APIKey = v
	}
	if v := os.Getenv("CODE_TELEMETRY_FLUSH_INTERVAL"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			c.FlushIntervalS = n
		}
	}
	if v := os.Getenv("CODE_TELEMETRY_MAX_BUFFERED_BYTES"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			c.MaxBufferedBytes = n
		}
	}
	if v := os.Getenv("CODE_TELEMETRY_MAX_BUFFERED_EVENTS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			c.MaxBufferedEvents = n
		}
	}
	if v := os.Getenv("CWD_RESOLVER_ENABLED"); v != "" {
		c.CwdResolver.Enabled = parseBoolDefault(v, c.CwdResolver.Enabled)
	}
	if v := os.Getenv("CWD_RESOLVER_UPLOAD_ENABLED"); v != "" {
		c.CwdResolver.UploadEnabled = parseBoolDefault(v, c.CwdResolver.UploadEnabled)
	}
	if v := os.Getenv("CWD_RESOLVER_TTL_HOURS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			c.CwdResolver.TTLHours = n
		}
	}
	if v := os.Getenv("CWD_RESOLVER_BACKFILL_MINUTES"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			c.CwdResolver.BackfillMinutes = n
		}
	}
	if v := os.Getenv("CWD_RESOLVER_GIT_TIMEOUT_SECONDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			c.CwdResolver.GitTimeoutS = n
		}
	}
	if v := os.Getenv("CWD_RESOLVER_STATE_PATH"); v != "" {
		c.CwdResolver.StatePath = v
	}

	if v := os.Getenv("COMMIT_LOG_ENABLED"); v != "" {
		c.CommitLog.Enabled = parseBoolDefault(v, c.CommitLog.Enabled)
	}
	if v := os.Getenv("COMMIT_LOG_PATH"); v != "" {
		c.CommitLog.Path = v
	} else if v := os.Getenv("NEURA_COMMIT_LOG"); v != "" {
		// Same override the hook honours, so both sides agree on the file.
		c.CommitLog.Path = v
	}

	if v := os.Getenv("CONDUCTOR_ENABLED"); v != "" {
		c.Conductor.Enabled = parseBoolDefault(v, c.Conductor.Enabled)
	}
	if v := os.Getenv("CONDUCTOR_UPLOAD_ENABLED"); v != "" {
		c.Conductor.UploadEnabled = parseBoolDefault(v, c.Conductor.UploadEnabled)
	}
	if v := os.Getenv("CONDUCTOR_DB_PATH"); v != "" {
		c.Conductor.DBPath = v
	}
	if v := os.Getenv("CONDUCTOR_STATE_PATH"); v != "" {
		c.Conductor.StatePath = v
	}
	if v := os.Getenv("CONDUCTOR_POLL_MINUTES"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			c.Conductor.PollMinutes = n
		}
	}
	if v := os.Getenv("CONDUCTOR_INCLUDE_DIFF_COMMENTS"); v != "" {
		c.Conductor.IncludeDiffComments = parseBoolDefault(v, c.Conductor.IncludeDiffComments)
	}
	if v := os.Getenv("CONDUCTOR_INCLUDE_ATTACHMENTS"); v != "" {
		c.Conductor.IncludeAttachments = parseBoolDefault(v, c.Conductor.IncludeAttachments)
	}
}

func parseBoolDefault(v string, def bool) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	}
	return def
}

func userConfigDir() string {
	if v := os.Getenv("XDG_CONFIG_HOME"); v != "" {
		return v
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".config")
}

func userStateDir() string {
	if v := os.Getenv("XDG_STATE_HOME"); v != "" {
		return v
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".local", "state")
}

func expandHome(p string) string {
	if p == "~" {
		home, _ := os.UserHomeDir()
		return home
	}
	if strings.HasPrefix(p, "~/") {
		home, _ := os.UserHomeDir()
		return filepath.Join(home, p[2:])
	}
	return p
}
