//go:build !windows

package cwdresolver

import (
	"os"
	"syscall"
)

// statUID extracts the owning uid from a FileInfo on unix-like platforms.
// Returns (0, false) if the underlying syscall.Stat_t is unavailable
// (synthetic FileInfo, unsupported FS, etc.).
func statUID(info os.FileInfo) (uint32, bool) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st == nil {
		return 0, false
	}
	return st.Uid, true
}
