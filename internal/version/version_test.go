package version

import "testing"

func TestString_TruncatesLongCommit(t *testing.T) {
	saveV, saveC, saveB := Version, Commit, BuildTime
	defer func() { Version, Commit, BuildTime = saveV, saveC, saveB }()

	Version = "v1.2.3"
	Commit = "abcdef0123456789"
	BuildTime = "2026-05-27T00:00:00Z"
	got := String()
	want := "v1.2.3 (abcdef0 2026-05-27T00:00:00Z)"
	if got != want {
		t.Fatalf("String() = %q, want %q", got, want)
	}
}

func TestString_ShortCommitPassesThrough(t *testing.T) {
	saveV, saveC, saveB := Version, Commit, BuildTime
	defer func() { Version, Commit, BuildTime = saveV, saveC, saveB }()

	Version = "dev"
	Commit = "abc"
	BuildTime = "unknown"
	got := String()
	want := "dev (abc unknown)"
	if got != want {
		t.Fatalf("String() = %q, want %q", got, want)
	}
}
