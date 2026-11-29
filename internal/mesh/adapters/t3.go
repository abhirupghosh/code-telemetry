package adapters

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

const maxWakeOutputBytes = 4096

// T3Adapter wakes or queues turns onto T3 Code threads across all T3 providers
// (claudeAgent, codex, grok, antigravity, gemini) via `t3 thread send`.
type T3Adapter struct {
	binary      string
	checkServer func() bool
}

// NewT3Adapter constructs a T3Adapter. binary is an optional explicit path to
// the `t3` CLI (empty auto-discovers via PATH, ~/.local/bin/t3, ~/.t3/bin/t3).
// checkServer, when non-nil, must return true for Available() to report true.
func NewT3Adapter(binary string, checkServer func() bool) *T3Adapter {
	return &T3Adapter{
		binary:      strings.TrimSpace(binary),
		checkServer: checkServer,
	}
}

func (a *T3Adapter) Name() string {
	return "t3"
}

func (a *T3Adapter) Available() bool {
	if _, err := a.resolveBinary(); err != nil {
		return false
	}
	if a.checkServer != nil && !a.checkServer() {
		return false
	}
	return true
}

func (a *T3Adapter) CanWake(t Target) bool {
	return t.Surface == "t3" || t.Tool == "t3"
}

func (a *T3Adapter) Wake(ctx context.Context, t Target, text string) error {
	sid := strings.TrimSpace(t.ExternalSessionID)
	if sid == "" || strings.HasPrefix(sid, "-") {
		return errors.New("t3 wake: invalid thread id")
	}
	bin, err := a.resolveBinary()
	if err != nil {
		return fmt.Errorf("t3 wake: %w", err)
	}

	cmd := exec.CommandContext(ctx, bin, "thread", "send", sid, "-", "--json")
	cmd.Stdin = strings.NewReader(text)
	stdout := &limitedBuffer{limit: maxWakeOutputBytes}
	stderr := &limitedBuffer{limit: maxWakeOutputBytes}
	cmd.Stdout = stdout
	cmd.Stderr = stderr

	if err := cmd.Run(); err != nil {
		detail := strings.TrimSpace(stderr.String())
		if detail == "" {
			detail = strings.TrimSpace(stdout.String())
		}
		if detail != "" {
			return fmt.Errorf("t3 thread send %s: %w: %s", sid, err, detail)
		}
		return fmt.Errorf("t3 thread send %s: %w", sid, err)
	}
	return nil
}

func (a *T3Adapter) resolveBinary() (string, error) {
	if a.binary != "" {
		return exec.LookPath(a.binary)
	}
	if p, err := exec.LookPath("t3"); err == nil {
		return p, nil
	}
	home, err := os.UserHomeDir()
	if err == nil && home != "" {
		for _, cand := range []string{
			filepath.Join(home, ".local", "bin", "t3"),
			filepath.Join(home, ".t3", "bin", "t3"),
		} {
			if p, err := exec.LookPath(cand); err == nil {
				return p, nil
			}
		}
	}
	return "", errors.New("t3 binary not found")
}

type limitedBuffer struct {
	buf   bytes.Buffer
	limit int
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	rem := l.limit - l.buf.Len()
	if rem > 0 {
		if len(p) > rem {
			l.buf.Write(p[:rem])
		} else {
			l.buf.Write(p)
		}
	}
	return len(p), nil
}

func (l *limitedBuffer) String() string {
	return l.buf.String()
}
