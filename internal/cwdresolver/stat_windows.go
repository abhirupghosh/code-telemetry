//go:build windows

package cwdresolver

import "os"

// statUID is a no-op on Windows: the unix uid model doesn't translate, and
// safeToProbe already short-circuits the ownership checks via runtime.GOOS.
// We return (0, false) so any accidental caller fails closed.
func statUID(_ os.FileInfo) (uint32, bool) {
	return 0, false
}
