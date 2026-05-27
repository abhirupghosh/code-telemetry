// Package version exposes build metadata stamped via -ldflags at link time.
// Defaults are placeholders so `go run` and bare `go build` still work; the
// Makefile overrides them for proper release builds.
package version

var (
	Version   = "dev"
	Commit    = "unknown"
	BuildTime = "unknown"
)

// String returns a human-readable build identifier, e.g.
//
//	v0.2.0 (a1b2c3d 2026-05-27T12:34:56Z)
//
// Commit is truncated to 7 chars when long enough; shorter values pass through.
func String() string {
	short := Commit
	if len(short) > 7 {
		short = short[:7]
	}
	return Version + " (" + short + " " + BuildTime + ")"
}
