package config

import (
	"os"
	"strings"
	"testing"
)

// nativeCLIPeakBytes is the memory budget for the supervised
// `neura sessions sync --watch` child, which shares the unit's cgroup with
// the daemon. Measured with the neura #444 (version-two transport)
// CLI capturing synthetic 62 MiB Claude/Codex sessions: 300-530 MiB peak RSS,
// because capture still reads and JSON-parses one whole artifact (up to
// 64 MiB). 640 MiB leaves margin for upload-time revalidation and httpx.
// Re-measure if the CLI's per-artifact cap (64 MiB) changes.
const nativeCLIPeakBytes = 640 << 20

// TestNativeCLIFitsUnderUnitMemoryHigh: the daemon's own share (GOMEMLIMIT
// plus non-heap RSS) and the CLI child's peak must both fit under
// MemoryHigh=, or a large native session throttles the daemon's drain loop
// (the 2026-09-24 silent wedge) even though neither process misbehaves.
func TestNativeCLIFitsUnderUnitMemoryHigh(t *testing.T) {
	const daemonNonHeapBytes = 112 << 20
	limit := unitGoMemLimitBytes(t)
	high := unitMemoryBytes(t, "MemoryHigh")
	if need := limit + daemonNonHeapBytes + nativeCLIPeakBytes; need > high {
		t.Fatalf("MemoryHigh=%d B is below daemon GOMEMLIMIT %d B + non-heap %d B + native CLI peak %d B = %d B",
			high, limit, int64(daemonNonHeapBytes), int64(nativeCLIPeakBytes), need)
	}
}

// TestUnitOOMPolicyContinue: an OOM kill of the CLI child must leave the
// daemon (and telemetry shipping) running; the supervisor reports
// watch_killed and relaunches. The systemd default (stop) would take the
// whole unit down and crash-loop it into StartLimitBurst.
func TestUnitOOMPolicyContinue(t *testing.T) {
	if got := unitDirective(t, "OOMPolicy"); len(got) != 1 || got[0] != "continue" {
		t.Fatalf("OOMPolicy=%v; want exactly continue", got)
	}
	if section := sectionOfKey(t, "OOMPolicy"); section != "Service" {
		t.Fatalf("OOMPolicy in [%s]; it is a [Service] directive", section)
	}
}

// TestUnitSandboxUnchangedByNativeTransport guards the constraint that the
// version-two transport needs no sandbox relaxation: the CLI spool lives in
// the existing state bind, credential stores stay hidden, and no new
// writable path or privilege appears.
func TestUnitSandboxUnchangedByNativeTransport(t *testing.T) {
	for key, want := range map[string]string{
		"NoNewPrivileges": "true",
		"PrivateTmp":      "true",
		"ProtectSystem":   "strict",
		"ProtectHome":     "tmpfs",
		"ReadWritePaths":  "%t",
		"BindPaths":       "%h/.local/state/code-telemetry %h/.cache/code-telemetry -%h/.neura/mesh -%h/.t3/userdata",
	} {
		if got := unitDirective(t, key); len(got) != 1 || got[0] != want {
			t.Errorf("%s=%v; want exactly %q", key, got, want)
		}
	}
	hidden := map[string]bool{}
	for _, line := range unitDirective(t, "InaccessiblePaths") {
		for _, path := range strings.Fields(line) {
			hidden[path] = true
		}
	}
	for _, path := range []string{
		"-%h/.ssh", "-%h/.aws", "-%h/.gnupg", "-%h/.azure", "-%h/.kube", "-%h/.docker",
		"-%h/.config/gh", "-%h/.config/gcloud", "-%h/.password-store",
		"-%h/.netrc", "-%h/.git-credentials", "-%h/.pgpass",
	} {
		if !hidden[path] {
			t.Errorf("credential exclusion %s removed", path)
		}
	}
}

// unitDirective returns every value of key in the shipped unit.
func unitDirective(t *testing.T, key string) []string {
	t.Helper()
	data, err := os.ReadFile(unitPath(t))
	if err != nil {
		t.Fatalf("read unit: %v", err)
	}
	var values []string
	for _, line := range strings.Split(string(data), "\n") {
		if value, ok := strings.CutPrefix(strings.TrimSpace(line), key+"="); ok {
			values = append(values, value)
		}
	}
	return values
}
