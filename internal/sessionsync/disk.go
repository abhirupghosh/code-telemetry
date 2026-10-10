//go:build darwin || linux

package sessionsync

import "syscall"

// availableBytes is the space an unprivileged writer can still use on the
// filesystem holding path.
func availableBytes(path string) (int64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, err
	}
	free := uint64(st.Bavail) * uint64(st.Bsize)
	if free > 1<<62 {
		free = 1 << 62
	}
	return int64(free), nil
}
