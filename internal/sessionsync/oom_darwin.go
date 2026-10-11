//go:build darwin

package sessionsync

// raiseOOMScore is a no-op: launchd agents have no memory cgroup to share.
func raiseOOMScore(int) {}
