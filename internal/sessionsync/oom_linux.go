//go:build linux

package sessionsync

import (
	"os"
	"strconv"
	"strings"
)

// childOOMScoreAdj makes the CLI child the preferred OOM victim inside the
// unit's memory cgroup. Raising a score needs no privilege.
const childOOMScoreAdj = 800

func raiseOOMScore(pid int) {
	path := "/proc/" + strconv.Itoa(pid) + "/oom_score_adj"
	current, err := os.ReadFile(path)
	if err != nil {
		return
	}
	if value, err := strconv.Atoi(strings.TrimSpace(string(current))); err == nil && value >= childOOMScoreAdj {
		return
	}
	_ = os.WriteFile(path, []byte(strconv.Itoa(childOOMScoreAdj)), 0)
}
