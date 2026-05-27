package conductor

import (
	"os"
	"path/filepath"
	"runtime"
)

// DefaultDBPath is the canonical macOS install location of Conductor's
// SQLite DB. Override via Config.DBPath for tests or for any future
// non-default install layout.
func DefaultDBPath() string {
	if runtime.GOOS != "darwin" {
		return ""
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, "Library", "Application Support",
		"com.conductor.app", "conductor.db")
}

// IsConductorPresent reports whether we believe Conductor is installed
// and has produced data we can read. The check is:
//
//  1. We're on macOS — Conductor is Mac-only at time of writing. The
//     daemon may run on Linux and Windows; on those platforms we never
//     start the reader, regardless of whether some user has copied a
//     `conductor.db` to the default path manually.
//  2. The DB file exists at the requested path.
//
// Path-based existence is cheap (one stat) and runs once per daemon
// start, so we don't bother caching.
func IsConductorPresent(dbPath string) bool {
	if runtime.GOOS != "darwin" {
		return false
	}
	if dbPath == "" {
		dbPath = DefaultDBPath()
	}
	if dbPath == "" {
		return false
	}
	info, err := os.Stat(dbPath)
	if err != nil {
		return false
	}
	return !info.IsDir() && info.Size() > 0
}

// isConductorPresentAt is the test seam — same logic as
// IsConductorPresent but accepts an explicit GOOS to exercise the
// non-macOS branch without conditional builds.
func isConductorPresentAt(goos, dbPath string) bool {
	if goos != "darwin" {
		return false
	}
	if dbPath == "" {
		return false
	}
	info, err := os.Stat(dbPath)
	if err != nil {
		return false
	}
	return !info.IsDir() && info.Size() > 0
}
