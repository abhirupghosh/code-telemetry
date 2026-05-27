package conductor

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestIsConductorPresent_NonMacOSAlwaysFalse(t *testing.T) {
	// Path that definitely exists shouldn't matter on non-macOS.
	dir := t.TempDir()
	path := filepath.Join(dir, "fake.db")
	if err := os.WriteFile(path, []byte("not-empty"), 0o600); err != nil {
		t.Fatal(err)
	}
	if isConductorPresentAt("linux", path) {
		t.Error("linux should never report Conductor present")
	}
	if isConductorPresentAt("windows", path) {
		t.Error("windows should never report Conductor present")
	}
}

func TestIsConductorPresent_DarwinChecksFileExists(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "conductor.db")
	if isConductorPresentAt("darwin", path) {
		t.Error("missing file should report false")
	}
	if err := os.WriteFile(path, []byte("ok"), 0o600); err != nil {
		t.Fatal(err)
	}
	if !isConductorPresentAt("darwin", path) {
		t.Error("existing non-empty file should report true")
	}
}

func TestIsConductorPresent_DarwinRejectsDir(t *testing.T) {
	dir := t.TempDir()
	if isConductorPresentAt("darwin", dir) {
		t.Error("directory should not be treated as DB")
	}
}

func TestIsConductorPresent_DarwinRejectsEmpty(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "empty.db")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if isConductorPresentAt("darwin", path) {
		t.Error("empty file should not be treated as a populated DB")
	}
}

func TestIsConductorPresent_RealOSPath(t *testing.T) {
	// On Linux dev machines (the test environment), the canonical
	// macOS path will not exist. This test just verifies the public
	// entry point doesn't panic or hang.
	if got := IsConductorPresent(""); got && runtime.GOOS != "darwin" {
		t.Error("non-darwin should never report Conductor present")
	}
}

func TestDefaultDBPath(t *testing.T) {
	got := DefaultDBPath()
	if runtime.GOOS != "darwin" {
		if got != "" {
			t.Errorf("non-darwin DefaultDBPath = %q, want empty", got)
		}
		return
	}
	if got == "" {
		t.Error("darwin DefaultDBPath returned empty")
	}
}
