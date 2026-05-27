package conductor

import (
	"context"
	"os"
	"path/filepath"
	"time"
)

// Thresholds for the codex-coverage diagnostic. Exposed as package-level
// constants so they're discoverable and tunable in one place.
const (
	// codexCoverageMinDiff is the minimum absolute gap (DB - disk)
	// before we warn. A 1-2 session gap is almost always noise:
	// in-flight clock skew between Conductor and the file system, or a
	// session that just landed and hasn't been fsync'd to the JSONL
	// path yet. Requiring at least 3 missing sessions filters that
	// out without hiding real coverage drops.
	codexCoverageMinDiff = 3

	// codexCoverageRatioThreshold is the minimum DB/disk ratio before
	// we warn. The absolute-diff check alone would false-positive at
	// small sample sizes (4 DB vs 3 disk = 1 missing session but a
	// 33% gap), so we also require the ratio to be at least 1.25 —
	// i.e. Conductor sees noticeably more than the tailer can ship.
	codexCoverageRatioThreshold = 1.25
)

// runCodexCoverageDiagnostic is invoked once on startup (after the first
// poll) when Conductor is present. It compares the number of recent
// codex sessions Conductor has in its DB against the number of recent
// JSONL files in ~/.codex/sessions/. A wide gap suggests Conductor's
// bundled codex binary is NOT writing to the standard JSONL location,
// in which case those sessions are a blind spot for the file tailer.
//
// We emit a warning exactly once per daemon lifetime so logs don't
// flood — the once-flag is persisted in state.json so daemon restarts
// don't re-spam either, until the user deletes state or upgrades.
//
// TODO(manual-mac-followup): confirm on a Conductor-equipped Mac
// whether Conductor's bundled codex (agent-binaries/codex/<ver>/codex)
// writes to ~/.codex/sessions/YYYY/MM/DD/*.jsonl like the standalone
// codex CLI does. If yes, this diagnostic should rarely fire. If no,
// we need to add a Conductor-specific transcript path to the file
// tailer (or shell out to Conductor's session_messages table — which
// today we intentionally avoid because it duplicates JSONL bytes for
// the claude side).
func (r *Reader) runCodexCoverageDiagnostic(ctx context.Context) {
	if r.state.coverageGapEmitted() {
		return
	}
	gap, ok := r.checkCodexCoverage(ctx)
	if !ok || gap == nil {
		return
	}
	r.log.Warn("conductor: codex coverage gap detected — Conductor reports more recent codex sessions than ~/.codex/sessions/ holds. Conductor's bundled codex may not write to the standard JSONL path; those sessions are not being shipped by the file tailer.",
		"db_codex_sessions_7d", gap.DBCount,
		"jsonl_files_7d", gap.JSONLCount,
		"diff", gap.DBCount-gap.JSONLCount)
	r.state.markCoverageGapEmitted()
	if err := r.state.flush(); err != nil {
		r.log.Warn("conductor: state flush after coverage diag failed", "err", err)
	}
}

// coverageGap summarises the codex DB-vs-disk comparison.
type coverageGap struct {
	DBCount    int
	JSONLCount int
}

// checkCodexCoverage opens the DB read-only and counts codex sessions
// active in the last 7 days, then walks ~/.codex/sessions/ for JSONL
// files modified in the same window. Returns:
//
//   - (gap, true) when the DB count exceeds JSONL count by both the
//     absolute and ratio thresholds (the "warn" case).
//   - (nil, true) when counts are within tolerance (the "looks fine"
//     case — still record success so we don't re-check forever).
//   - (nil, false) on any unexpected error (open / query / homedir).
func (r *Reader) checkCodexCoverage(ctx context.Context) (*coverageGap, bool) {
	db, err := openReadOnly(r.cfg.DBPath)
	if err != nil {
		return nil, false
	}
	defer db.Close()

	since := r.nowFn().Add(-7 * 24 * time.Hour)
	dbCount, err := countRecentCodexSessions(ctx, db, since)
	if err != nil {
		return nil, false
	}
	if dbCount == 0 {
		return nil, true
	}

	home, err := os.UserHomeDir()
	if err != nil {
		return nil, false
	}
	jsonlCount := countRecentJSONL(filepath.Join(home, ".codex", "sessions"), since)

	// Tolerance: small differences are noise (file rotation, in-flight
	// writes, sessions started just before the cutoff). Both thresholds
	// must trip to warn. See the package-level const block for rationale.
	if dbCount-jsonlCount < codexCoverageMinDiff {
		return nil, true
	}
	if float64(dbCount) < codexCoverageRatioThreshold*float64(jsonlCount) {
		return nil, true
	}
	return &coverageGap{DBCount: dbCount, JSONLCount: jsonlCount}, true
}

// countRecentJSONL walks the given root and counts files ending in
// .jsonl whose mod-time is at or after since. Returns 0 on any walk
// error (treat-as-empty matches "directory missing" semantics, which is
// the common case on a fresh codex install).
func countRecentJSONL(root string, since time.Time) int {
	n := 0
	_ = filepath.Walk(root, func(_ string, info os.FileInfo, err error) error {
		if err != nil || info == nil {
			return nil
		}
		if info.IsDir() {
			return nil
		}
		if filepath.Ext(info.Name()) != ".jsonl" {
			return nil
		}
		if info.ModTime().Before(since) {
			return nil
		}
		n++
		return nil
	})
	return n
}
