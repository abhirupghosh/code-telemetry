//go:build linux

package sessionsync

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestChildIsPreferredOOMVictim(t *testing.T) {
	s := testSupervisor(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	s.cfg.CLIPath = filepath.Join(home, "neura-fixture")
	if err := os.WriteFile(s.cfg.CLIPath, []byte("#!/bin/sh\ntrap 'exit 0' TERM\nwhile :; do sleep 0.05; done\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	c, err := s.startCommand()
	if err != nil {
		t.Fatal(err)
	}
	process := c.(*commandChild)
	defer func() { c.Stop(); _ = c.Wait() }()
	data, err := os.ReadFile("/proc/" + strconv.Itoa(process.cmd.Process.Pid) + "/oom_score_adj")
	if err != nil {
		t.Fatal(err)
	}
	if value, err := strconv.Atoi(strings.TrimSpace(string(data))); err != nil || value < childOOMScoreAdj {
		t.Fatalf("child oom_score_adj = %q; want >= %d", data, childOOMScoreAdj)
	}
	self, err := os.ReadFile("/proc/self/oom_score_adj")
	if err == nil && strings.TrimSpace(string(self)) == strings.TrimSpace(string(data)) && strings.TrimSpace(string(self)) != "1000" {
		t.Fatal("daemon's own OOM score was raised too")
	}
}
