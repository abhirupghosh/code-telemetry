package adapters_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/abhirupghosh/code-telemetry/internal/mesh/adapters"
)

type stubAdapter struct {
	name      string
	available bool
	canWake   func(adapters.Target) bool
	wakeFn    func(context.Context, adapters.Target, string) error
}

func (s *stubAdapter) Name() string    { return s.name }
func (s *stubAdapter) Available() bool { return s.available }
func (s *stubAdapter) CanWake(t adapters.Target) bool {
	if s.canWake == nil {
		return false
	}
	return s.canWake(t)
}
func (s *stubAdapter) Wake(ctx context.Context, t adapters.Target, text string) error {
	if s.wakeFn == nil {
		return nil
	}
	return s.wakeFn(ctx, t, text)
}

func TestRegistry_PriorityForAndCapabilities(t *testing.T) {
	var nilReg *adapters.Registry
	if got := nilReg.For(adapters.Target{Surface: "t3"}); got != nil {
		t.Fatalf("nil registry For = %v, want nil", got)
	}
	if caps := nilReg.Capabilities(); len(caps) != 0 {
		t.Fatalf("nil registry Capabilities = %v, want empty", caps)
	}

	unavail := &stubAdapter{
		name:      "t3",
		available: false,
		canWake:   func(adapters.Target) bool { return true },
	}
	first := &stubAdapter{
		name:      "primary",
		available: true,
		canWake:   func(t adapters.Target) bool { return t.Surface == "t3" },
	}
	second := &stubAdapter{
		name:      "fallback",
		available: true,
		canWake:   func(t adapters.Target) bool { return t.Surface == "t3" || t.Tool == "claude" },
	}
	dupName := &stubAdapter{
		name:      "primary",
		available: true,
		canWake:   func(adapters.Target) bool { return false },
	}

	reg := adapters.NewRegistry(nil, unavail, first, second, dupName)

	wantCaps := []string{"wake:primary", "wake:fallback"}
	if got := reg.Capabilities(); !reflect.DeepEqual(got, wantCaps) {
		t.Fatalf("Capabilities() = %v, want %v", got, wantCaps)
	}

	// First available matching adapter wins (skips unavailable t3).
	if a := reg.For(adapters.Target{Tool: "claude", Surface: "t3"}); a == nil || a.Name() != "primary" {
		t.Fatalf("For(t3) = %v, want primary", a)
	}
	// Falls through to second when first does not match.
	if a := reg.For(adapters.Target{Tool: "claude", Surface: "terminal"}); a == nil || a.Name() != "fallback" {
		t.Fatalf("For(terminal claude) = %v, want fallback", a)
	}
	// Returns nil when nothing matches.
	if a := reg.For(adapters.Target{Tool: "codex", Surface: "terminal"}); a != nil {
		t.Fatalf("For(terminal codex) = %v, want nil", a)
	}
}

func TestT3Adapter_CanWakeAllT3Providers(t *testing.T) {
	a := adapters.NewT3Adapter("", nil)
	if a.Name() != "t3" {
		t.Fatalf("Name() = %q, want t3", a.Name())
	}

	for _, tool := range []string{"claude", "codex", "grok", "antigravity", "gemini", "t3"} {
		if !a.CanWake(adapters.Target{Tool: tool, Surface: "t3", ExternalSessionID: "tid-1"}) {
			t.Errorf("CanWake(tool=%s, surface=t3) = false, want true", tool)
		}
	}
	if !a.CanWake(adapters.Target{Tool: "t3", Surface: "terminal", ExternalSessionID: "tid-2"}) {
		t.Errorf("CanWake(tool=t3) = false, want true")
	}
	for _, tool := range []string{"claude", "codex", "grok", "antigravity", "gemini"} {
		if a.CanWake(adapters.Target{Tool: tool, Surface: "terminal", ExternalSessionID: "sid-1"}) {
			t.Errorf("CanWake(tool=%s, surface=terminal) = true, want false", tool)
		}
	}
}

func TestT3Adapter_AvailableAndWakeViaFakeT3OnPATH(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell fake t3 test is unix-only")
	}

	binDir := t.TempDir()
	argsFile := filepath.Join(binDir, "args.txt")
	stdinFile := filepath.Join(binDir, "stdin.txt")

	script := fmt.Sprintf(`#!/bin/sh
printf '%%s\n' "$@" > %q
cat > %q
if [ "$3" = "fail-thread" ]; then
  echo "thread locked or unavailable" >&2
  exit 1
fi
echo '{"ok":true}'
`, argsFile, stdinFile)

	t3Path := filepath.Join(binDir, "t3")
	if err := os.WriteFile(t3Path, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake t3: %v", err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	serverAlive := true
	a := adapters.NewT3Adapter("", func() bool { return serverAlive })
	if !a.Available() {
		t.Fatalf("Available() = false with fake t3 on PATH and server alive")
	}

	// Server check false -> unavailable.
	serverAlive = false
	if a.Available() {
		t.Fatalf("Available() = true when checkServer returns false")
	}
	serverAlive = true

	// Nil checkServer -> binary check only.
	noCheck := adapters.NewT3Adapter("", nil)
	if !noCheck.Available() {
		t.Fatalf("Available() = false with nil checkServer and fake t3 on PATH")
	}

	// Explicit missing binary -> unavailable.
	missing := adapters.NewT3Adapter(filepath.Join(binDir, "does-not-exist"), nil)
	if missing.Available() {
		t.Fatalf("Available() = true for missing explicit binary")
	}

	// Successful Wake records exact args and stdin.
	payload := "[Neura agent mesh] 1 new message.\nHello T3 thread!"
	target := adapters.Target{
		Tool:              "antigravity",
		ExternalSessionID: "mcp:launch:deadbeef01",
		Surface:           "t3",
		State:             "idle",
	}
	if err := a.Wake(context.Background(), target, payload); err != nil {
		t.Fatalf("Wake() unexpected error: %v", err)
	}

	gotArgsRaw, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatalf("read args file: %v", err)
	}
	gotArgs := strings.Split(strings.TrimSpace(string(gotArgsRaw)), "\n")
	wantArgs := []string{"thread", "send", "mcp:launch:deadbeef01", "-", "--json"}
	if !reflect.DeepEqual(gotArgs, wantArgs) {
		t.Fatalf("argv = %v, want %v", gotArgs, wantArgs)
	}

	gotStdin, err := os.ReadFile(stdinFile)
	if err != nil {
		t.Fatalf("read stdin file: %v", err)
	}
	if string(gotStdin) != payload {
		t.Fatalf("stdin = %q, want %q", string(gotStdin), payload)
	}

	// Non-zero exit returns stderr detail in error.
	err = a.Wake(context.Background(), adapters.Target{
		Tool:              "claude",
		ExternalSessionID: "fail-thread",
		Surface:           "t3",
	}, "ping")
	if err == nil {
		t.Fatalf("Wake(fail-thread) succeeded, want error")
	}
	if !strings.Contains(err.Error(), "thread locked or unavailable") {
		t.Errorf("error %q did not include stderr detail", err.Error())
	}

	// Empty or flag-like session ID rejected before exec.
	if err := a.Wake(context.Background(), adapters.Target{Surface: "t3"}, "ping"); err == nil {
		t.Fatalf("Wake(empty id) succeeded, want error")
	}
	if err := a.Wake(context.Background(), adapters.Target{Surface: "t3", ExternalSessionID: "--help"}, "ping"); err == nil {
		t.Fatalf("Wake(flag id) succeeded, want error")
	}

	// Cancelled context returns error promptly.
	cctx, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancel()
	time.Sleep(time.Millisecond)
	if err := a.Wake(cctx, target, "ping"); err == nil {
		t.Fatalf("Wake(expired ctx) succeeded, want error")
	}
}

func TestT3Adapter_DiscoversLocalBinFallback(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell fake t3 test is unix-only")
	}

	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)
	t.Setenv("PATH", t.TempDir()) // empty PATH without t3

	a := adapters.NewT3Adapter("", nil)
	if a.Available() {
		t.Fatalf("Available() = true with no t3 anywhere")
	}

	localBin := filepath.Join(fakeHome, ".local", "bin", "t3")
	if err := os.MkdirAll(filepath.Dir(localBin), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(localBin, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatalf("write t3: %v", err)
	}
	if !a.Available() {
		t.Fatalf("Available() = false with executable at ~/.local/bin/t3")
	}
}
