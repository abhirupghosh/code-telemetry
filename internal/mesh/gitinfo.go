package mesh

import (
	"context"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/abhirupghosh/code-telemetry/internal/cwdresolver"
)

const (
	gitCmdTimeout      = 2 * time.Second
	gitCacheTTL        = 60 * time.Second
	maxGitCacheEntries = 512
)

var (
	repoRE   = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`)
	ticketRE = regexp.MustCompile(`(^|/)([0-9]+)(-|$)`)
)

type gitInfo struct {
	Repo     string
	Branch   string
	TicketID string
}

type gitCacheEntry struct {
	info      gitInfo
	expiresAt time.Time
}

type gitCache struct {
	mu      sync.Mutex
	entries map[string]gitCacheEntry
	ttl     time.Duration
	nowFn   func() time.Time
}

func newGitCache(nowFn func() time.Time) *gitCache {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &gitCache{
		entries: make(map[string]gitCacheEntry),
		ttl:     gitCacheTTL,
		nowFn:   nowFn,
	}
}

func (c *gitCache) resolve(ctx context.Context, cwd string) gitInfo {
	if cwd == "" {
		return gitInfo{}
	}
	now := c.nowFn()
	c.mu.Lock()
	if ent, ok := c.entries[cwd]; ok && now.Before(ent.expiresAt) {
		c.mu.Unlock()
		return ent.info
	}
	c.mu.Unlock()

	info, cacheable := probeGitInfo(ctx, cwd)
	if !cacheable {
		return info
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) >= maxGitCacheEntries {
		c.evictLocked(now)
	}
	c.entries[cwd] = gitCacheEntry{
		info:      info,
		expiresAt: now.Add(c.ttl),
	}
	return info
}

func (c *gitCache) evictLocked(now time.Time) {
	for k, v := range c.entries {
		if !now.Before(v.expiresAt) {
			delete(c.entries, k)
		}
	}
	if len(c.entries) < maxGitCacheEntries {
		return
	}
	var oldestKey string
	var oldestTime time.Time
	first := true
	for k, v := range c.entries {
		if first || v.expiresAt.Before(oldestTime) {
			oldestKey = k
			oldestTime = v.expiresAt
			first = false
		}
	}
	if !first {
		delete(c.entries, oldestKey)
	}
}

func probeGitInfo(ctx context.Context, cwd string) (gitInfo, bool) {
	if ctx.Err() != nil {
		return gitInfo{}, false
	}
	remote, err := runGit(ctx, cwd, "remote", "get-url", "origin")
	if err != nil {
		if ctx.Err() != nil {
			return gitInfo{}, false
		}
		return gitInfo{}, true
	}
	repo := parseRepoFromRemote(remote)
	if repo == "" {
		return gitInfo{}, true
	}
	branch, err := runGit(ctx, cwd, "rev-parse", "--abbrev-ref", "HEAD")
	if err != nil {
		if ctx.Err() != nil {
			return gitInfo{}, false
		}
		branch = ""
	}
	if branch == "HEAD" {
		branch = ""
	}
	return gitInfo{
		Repo:     repo,
		Branch:   branch,
		TicketID: extractTicketID(repo, branch),
	}, true
}

func runGit(ctx context.Context, cwd string, args ...string) (string, error) {
	cctx, cancel := context.WithTimeout(ctx, gitCmdTimeout)
	defer cancel()
	cmd := exec.CommandContext(cctx, "git", append([]string{"-C", cwd}, args...)...)
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + os.Getenv("HOME"),
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_CONFIG_SYSTEM=/dev/null",
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_TERMINAL_PROMPT=0",
	}
	out, err := cmd.Output()
	return strings.TrimSpace(string(out)), err
}

// parseRepoFromRemote strips credentials via cwdresolver.StripUserinfo and
// extracts "owner/name" from HTTPS, SCP-style SSH, and ssh:// remotes.
func parseRepoFromRemote(remote string) string {
	clean := cwdresolver.StripUserinfo(strings.TrimSpace(remote))
	if clean == "" {
		return ""
	}
	var path string
	if strings.Contains(clean, "://") {
		u, err := url.Parse(clean)
		if err != nil || u.Host == "" {
			return ""
		}
		path = u.Path
	} else {
		if strings.HasPrefix(clean, "/") {
			return ""
		}
		colon := strings.IndexByte(clean, ':')
		if colon <= 0 || strings.Contains(clean[:colon], "/") {
			return ""
		}
		path = clean[colon+1:]
	}
	path = strings.TrimPrefix(path, "/")
	path = strings.TrimSuffix(path, "/")
	path = strings.TrimSuffix(path, ".git")
	if len(path) > 255 || !repoRE.MatchString(path) {
		return ""
	}
	return path
}

// extractTicketID returns "owner/name#N" for the first match of
// (^|/)([0-9]+)(-|$) in branch, or "" when no match exists.
func extractTicketID(repo, branch string) string {
	if repo == "" || branch == "" {
		return ""
	}
	m := ticketRE.FindStringSubmatch(branch)
	if len(m) < 3 {
		return ""
	}
	ticket := repo + "#" + m[2]
	if len(ticket) > 255 {
		return ""
	}
	return ticket
}
