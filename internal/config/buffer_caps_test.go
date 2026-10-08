package config

import (
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// writeTempConfig drops a config.json into a temp dir, points
// CODE_TELEMETRY_CONFIG at it, and clears the env overrides that would
// otherwise leak in from the developer's shell.
func writeTempConfig(t *testing.T, body string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write temp config: %v", err)
	}
	t.Setenv("CODE_TELEMETRY_CONFIG", path)
	t.Setenv("CODE_TELEMETRY_NEURA_URL", "")
	t.Setenv("CODE_TELEMETRY_API_KEY", "")
	t.Setenv("CODE_TELEMETRY_MAX_BUFFERED_BYTES", "")
	t.Setenv("CODE_TELEMETRY_MAX_BUFFERED_EVENTS", "")
}

const minimalConfig = `{"neura_base_url":"https://neura.example","api_key":"k"`

// A config that predates the buffer-cap fields must come out of Load
// with the defaults applied, not with zero-valued (and therefore
// instantly-full) caps.
func TestConfig_BufferCaps_DefaultWhenAbsent(t *testing.T) {
	writeTempConfig(t, minimalConfig+`}`)
	c, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.MaxBufferedBytes != DefaultMaxBufferedBytes {
		t.Fatalf("MaxBufferedBytes=%d want %d", c.MaxBufferedBytes, DefaultMaxBufferedBytes)
	}
	if c.MaxBufferedEvents != DefaultMaxBufferedEvents {
		t.Fatalf("MaxBufferedEvents=%d want %d", c.MaxBufferedEvents, DefaultMaxBufferedEvents)
	}
}

func TestConfig_BufferCaps_HonorsExplicitValues(t *testing.T) {
	writeTempConfig(t, minimalConfig+`,"max_buffered_bytes":1048576,"max_buffered_events":42}`)
	c, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.MaxBufferedBytes != 1048576 {
		t.Fatalf("MaxBufferedBytes=%d want 1048576", c.MaxBufferedBytes)
	}
	if c.MaxBufferedEvents != 42 {
		t.Fatalf("MaxBufferedEvents=%d want 42", c.MaxBufferedEvents)
	}
}

// Zero and negative values are operator typos, not "disable the cap".
// An unbounded buffer is exactly what the incident was about, so Load
// clamps them back to the defaults.
func TestConfig_BufferCaps_NonPositiveFallsBackToDefaults(t *testing.T) {
	writeTempConfig(t, minimalConfig+`,"max_buffered_bytes":0,"max_buffered_events":-1}`)
	c, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.MaxBufferedBytes != DefaultMaxBufferedBytes {
		t.Fatalf("MaxBufferedBytes=%d want default %d", c.MaxBufferedBytes, DefaultMaxBufferedBytes)
	}
	if c.MaxBufferedEvents != DefaultMaxBufferedEvents {
		t.Fatalf("MaxBufferedEvents=%d want default %d", c.MaxBufferedEvents, DefaultMaxBufferedEvents)
	}
}

func TestConfig_BufferCaps_EnvOverridesFile(t *testing.T) {
	writeTempConfig(t, minimalConfig+`,"max_buffered_bytes":1048576,"max_buffered_events":42}`)
	t.Setenv("CODE_TELEMETRY_MAX_BUFFERED_BYTES", "2097152")
	t.Setenv("CODE_TELEMETRY_MAX_BUFFERED_EVENTS", "99")
	c, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.MaxBufferedBytes != 2097152 || c.MaxBufferedEvents != 99 {
		t.Fatalf("env override ignored: bytes=%d events=%d", c.MaxBufferedBytes, c.MaxBufferedEvents)
	}
}

// TestBufferCapFitsUnderUnitMemoryHigh is the regression guard for the
// 2026-09-24 devbox-1 incident: the app-level backlog ceiling used
// to sit ABOVE the systemd unit's MemoryHigh=, so the kernel throttled
// the daemon before its own shed-and-re-parse path ever ran and the
// process went silent for 19 days.
//
// The default cap must leave room for the multiplier documented on
// DefaultMaxBufferedBytes (real retained size is larger than the
// accounted size, and Go's heap runs at roughly twice the live set)
// plus base RSS. If someone raises the cap or lowers MemoryHigh without
// re-checking the other, this test fails.
func TestBufferCapFitsUnderUnitMemoryHigh(t *testing.T) {
	const (
		// Accounted bytes -> peak RSS. 1.5x undercount correction,
		// 2x Go heap headroom at GOGC=100.
		peakMultiplier = 3.0
		// Base RSS: runtime, watcher fd table, resolver/conductor state.
		baseRSSBytes = 64 << 20
	)
	high := unitMemoryBytes(t, "MemoryHigh")
	projectedPeak := int64(float64(DefaultMaxBufferedBytes)*peakMultiplier) + baseRSSBytes
	if projectedPeak >= high {
		t.Fatalf("projected peak RSS %d B (cap %d B x %.1f + %d B base) must stay under MemoryHigh=%d B; "+
			"lower max_buffered_bytes or raise MemoryHigh in deploy/systemd/code-telemetry.service",
			projectedPeak, DefaultMaxBufferedBytes, peakMultiplier, baseRSSBytes, high)
	}
	// MemoryMax is the hard kill ceiling; it must be above MemoryHigh or
	// the throttle band the kernel uses to shed pressure doesn't exist.
	max := unitMemoryBytes(t, "MemoryMax")
	if max <= high {
		t.Fatalf("MemoryMax=%d B must exceed MemoryHigh=%d B", max, high)
	}
}

// TestGoMemLimitSitsBetweenPeakAndMemoryHigh guards the unit's
// Environment=GOMEMLIMIT=. It must sit:
//
//   - below MemoryHigh=, with at least minNonHeapHeadroom to spare for
//     memory the Go limit does not see (binary text, cgroup-charged page
//     cache, heap pages not yet returned to the OS). Otherwise the kernel
//     throttles the process before the GC reacts, which is the 2026-09-24
//     612 MB-vs-512M incident;
//   - above the projected steady-state peak that
//     TestBufferCapFitsUnderUnitMemoryHigh uses, so a full, healthy
//     backlog never pushes the GC into continuous collection.
func TestGoMemLimitSitsBetweenPeakAndMemoryHigh(t *testing.T) {
	const (
		peakMultiplier     = 3.0
		baseRSSBytes       = 64 << 20
		minNonHeapHeadroom = 64 << 20
	)
	limit := unitGoMemLimitBytes(t)
	high := unitMemoryBytes(t, "MemoryHigh")
	if limit+minNonHeapHeadroom > high {
		t.Fatalf("GOMEMLIMIT=%d B leaves %d B under MemoryHigh=%d B; need >= %d B for non-heap RSS",
			limit, high-limit, high, int64(minNonHeapHeadroom))
	}
	projectedPeak := int64(float64(DefaultMaxBufferedBytes)*peakMultiplier) + baseRSSBytes
	if limit <= projectedPeak {
		t.Fatalf("GOMEMLIMIT=%d B must exceed the projected steady-state peak %d B or the GC thrashes",
			limit, projectedPeak)
	}
}

var goMemLimitDirective = regexp.MustCompile(`(?m)^\s*Environment\s*=\s*"?GOMEMLIMIT=(\d+)(B|KiB|MiB|GiB)?"?\s*$`)

// unitGoMemLimitBytes parses Environment=GOMEMLIMIT=<n>[B|KiB|MiB|GiB] from
// the shipped unit (Go's own suffix set).
func unitGoMemLimitBytes(t *testing.T) int64 {
	t.Helper()
	data, err := os.ReadFile(unitPath(t))
	if err != nil {
		t.Fatalf("read unit: %v", err)
	}
	m := goMemLimitDirective.FindStringSubmatch(string(data))
	if m == nil {
		t.Fatal("Environment=GOMEMLIMIT= not found in unit; the Go heap must be capped below MemoryHigh=")
	}
	n, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil {
		t.Fatalf("parse GOMEMLIMIT=%q: %v", m[1], err)
	}
	switch m[2] {
	case "KiB":
		n <<= 10
	case "MiB":
		n <<= 20
	case "GiB":
		n <<= 30
	}
	return n
}

// TestUnitStartLimitIntervalIsInUnitSection: systemd 255 rejects
// StartLimitIntervalSec= under [Service] ("Unknown key name ... in
// section 'Service', ignoring"), silently disabling the crash-loop
// backoff. It belongs in [Unit].
func TestUnitStartLimitIntervalIsInUnitSection(t *testing.T) {
	section := sectionOfKey(t, "StartLimitIntervalSec")
	if section != "Unit" {
		t.Fatalf("StartLimitIntervalSec is in [%s]; systemd only honours it in [Unit]", section)
	}
}

func unitPath(t *testing.T) string {
	t.Helper()
	// internal/config -> repo root.
	return filepath.Join("..", "..", "deploy", "systemd", "code-telemetry.service")
}

var memoryDirective = regexp.MustCompile(`(?m)^\s*(MemoryHigh|MemoryMax)\s*=\s*(\d+)([KMG]?)\s*$`)

// unitMemoryBytes pulls a Memory* directive out of the shipped unit and
// returns it in bytes. Parsing the real file (rather than duplicating
// the number in Go) is the point: the test fails if the unit drifts.
func unitMemoryBytes(t *testing.T, key string) int64 {
	t.Helper()
	data, err := os.ReadFile(unitPath(t))
	if err != nil {
		t.Fatalf("read unit: %v", err)
	}
	for _, m := range memoryDirective.FindAllStringSubmatch(string(data), -1) {
		if m[1] != key {
			continue
		}
		n, err := strconv.ParseInt(m[2], 10, 64)
		if err != nil {
			t.Fatalf("parse %s=%q: %v", key, m[2], err)
		}
		switch m[3] {
		case "K":
			n <<= 10
		case "M":
			n <<= 20
		case "G":
			n <<= 30
		}
		return n
	}
	t.Fatalf("%s= not found in unit", key)
	return 0
}

// sectionOfKey returns the [Section] a directive is declared under.
func sectionOfKey(t *testing.T, key string) string {
	t.Helper()
	data, err := os.ReadFile(unitPath(t))
	if err != nil {
		t.Fatalf("read unit: %v", err)
	}
	section := ""
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			section = strings.Trim(line, "[]")
			continue
		}
		if strings.HasPrefix(line, key+"=") {
			return section
		}
	}
	t.Fatalf("%s= not found in unit", key)
	return ""
}
