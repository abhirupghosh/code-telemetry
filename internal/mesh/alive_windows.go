//go:build windows

package mesh

func pidAlive(pid int) bool {
	return pid > 0
}
