package comlinkbridge

import (
	"context"
	"strings"
	"sync"
	"time"
)

const (
	defaultGitRefFailureCooldown     = 5 * time.Minute
	maxGitRefFailureCooldown         = 30 * time.Minute
	gitRefAdvertiseGrace             = 30 * time.Second
	maxGitRefCooldownEntries         = 64
	defaultPeerGitRefFailureCooldown = 15 * time.Minute
	maxPeerGitRefFailureCooldown     = 30 * time.Minute
	maxPeerGitRefCooldownEntries     = 256
)

type gitRefCooldownEntry struct {
	remote   string
	url      string
	failures int
	until    time.Time
}

type peerGitRefCooldownEntry struct {
	failures int
	until    time.Time
}

var (
	gitRefCooldownMu          sync.Mutex
	gitRefCooldownEntries     = map[string]gitRefCooldownEntry{}
	peerGitRefCooldownEntries = map[string]peerGitRefCooldownEntry{}
)

func isLocalFilesystemGitURL(raw string) bool {
	u := strings.ToLower(strings.TrimSpace(raw))
	return u == "" || strings.HasPrefix(u, "/") || strings.HasPrefix(u, "file://")
}

func resolveGitRemoteCooldownKey(ctx context.Context, repoDir, remote string) (scopeKey, remoteURL string) {
	remote = strings.TrimSpace(remote)
	if remote == "" {
		return "", ""
	}
	commonDir := ""
	if repoDir != "" {
		if cd, err := resolveGitCommonDir(ctx, repoDir); err == nil {
			commonDir = strings.TrimSpace(cd)
		}
		if ValidateGitRemoteName(remote) == nil {
			if u, err := runHardenedGit(ctx, repoDir, "remote", "get-url", "--", remote); err == nil {
				remoteURL = strings.TrimSpace(u)
			}
		}
	}
	if commonDir != "" || remoteURL != "" {
		return commonDir + "\x00" + remote + "\x00" + remoteURL, remoteURL
	}
	return remote, ""
}

// recordGitRefRemoteFailure marks (scopeKey, remote, remoteURL) in exponential backoff cooldown
// (5m -> 10m -> 20m -> 30m cap) so bursts of fallback-eligible transfers skip redundant failing
// pushes/fetches and heartbeats stop advertising a broken git_ref remote.
// Returns (enteredNewWindow, cooldownDuration).
func recordGitRefRemoteFailure(scopeKey, remote, remoteURL string, now time.Time) (bool, time.Duration) {
	remote = strings.TrimSpace(remote)
	remoteURL = strings.TrimSpace(remoteURL)
	if remote == "" {
		return false, 0
	}
	if now.IsZero() {
		now = time.Now()
	}
	key := strings.TrimSpace(scopeKey)
	if key == "" {
		key = remote
		if remoteURL != "" {
			key = remote + "\x00" + remoteURL
		}
	}
	gitRefCooldownMu.Lock()
	defer gitRefCooldownMu.Unlock()
	prev, existed := gitRefCooldownEntries[key]
	if existed && now.Before(prev.until) {
		return false, prev.until.Sub(now)
	}
	failures := prev.failures + 1
	dur := defaultGitRefFailureCooldown
	for i := 1; i < failures && dur < maxGitRefFailureCooldown; i++ {
		dur *= 2
		if dur > maxGitRefFailureCooldown {
			dur = maxGitRefFailureCooldown
		}
	}
	if !existed && len(gitRefCooldownEntries) >= maxGitRefCooldownEntries {
		var oldestKey string
		var oldestUntil time.Time
		for k, v := range gitRefCooldownEntries {
			if oldestKey == "" || v.until.Before(oldestUntil) {
				oldestKey, oldestUntil = k, v.until
			}
		}
		if oldestKey != "" {
			delete(gitRefCooldownEntries, oldestKey)
		}
	}
	gitRefCooldownEntries[key] = gitRefCooldownEntry{
		remote:   remote,
		url:      remoteURL,
		failures: failures,
		until:    now.Add(dur),
	}
	return true, dur
}

func clearGitRefRemoteFailure(scopeKey, remote, remoteURL string) {
	remote = strings.TrimSpace(remote)
	remoteURL = strings.TrimSpace(remoteURL)
	if remote == "" {
		return
	}
	key := strings.TrimSpace(scopeKey)
	if key == "" {
		key = remote
		if remoteURL != "" {
			key = remote + "\x00" + remoteURL
		}
	}
	gitRefCooldownMu.Lock()
	delete(gitRefCooldownEntries, key)
	gitRefCooldownMu.Unlock()
}

func isGitRefRemoteHealthyAt(scopeKey, remote string, now time.Time) bool {
	remote = strings.TrimSpace(remote)
	if remote == "" {
		return false
	}
	if now.IsZero() {
		now = time.Now()
	}
	key := strings.TrimSpace(scopeKey)
	gitRefCooldownMu.Lock()
	defer gitRefCooldownMu.Unlock()
	if key != "" {
		if ent, ok := gitRefCooldownEntries[key]; ok && now.Before(ent.until) {
			return false
		}
		return true
	}
	// Aggregate advertisement check (used by host heartbeats): wait an extra grace window
	// past ent.until so outbound PrepareCodeSync re-probes and extends backoff before peers
	// see SupportsGitRefRemote flip back to true.
	for _, ent := range gitRefCooldownEntries {
		if ent.remote == remote && !isLocalFilesystemGitURL(ent.url) && now.Before(ent.until.Add(gitRefAdvertiseGrace)) {
			return false
		}
	}
	return true
}

// IsGitRefRemoteHealthy reports whether the named configured git_ref staging remote is currently
// outside its failure-backoff cooldown for non-local remote URLs.
func IsGitRefRemoteHealthy(remote string) bool {
	return isGitRefRemoteHealthyAt("", remote, time.Now())
}

func resetGitRefRemoteCooldownForTest() {
	gitRefCooldownMu.Lock()
	clear(gitRefCooldownEntries)
	clear(peerGitRefCooldownEntries)
	gitRefCooldownMu.Unlock()
}

// recordPeerGitRefFetchFailure places a specific remote peer into exponential backoff
// (15m -> 30m cap) when it reports a git_ref fetch failure while still advertising
// SupportsGitRefRemote (for example, asymmetric remote auth or a missing remote on an
// older peer binary). Other peers with working remote access keep using git_ref.
func recordPeerGitRefFetchFailure(peerNum string, now time.Time) (bool, time.Duration) {
	key := strings.TrimSpace(peerNum)
	if key == "" {
		return false, 0
	}
	if now.IsZero() {
		now = time.Now()
	}
	gitRefCooldownMu.Lock()
	defer gitRefCooldownMu.Unlock()
	prev, existed := peerGitRefCooldownEntries[key]
	if existed && now.Before(prev.until) {
		return false, prev.until.Sub(now)
	}
	failures := prev.failures + 1
	dur := defaultPeerGitRefFailureCooldown
	for i := 1; i < failures && dur < maxPeerGitRefFailureCooldown; i++ {
		dur *= 2
		if dur > maxPeerGitRefFailureCooldown {
			dur = maxPeerGitRefFailureCooldown
		}
	}
	if !existed && len(peerGitRefCooldownEntries) >= maxPeerGitRefCooldownEntries {
		var oldestKey string
		var oldestUntil time.Time
		for k, v := range peerGitRefCooldownEntries {
			if oldestKey == "" || v.until.Before(oldestUntil) {
				oldestKey, oldestUntil = k, v.until
			}
		}
		if oldestKey != "" {
			delete(peerGitRefCooldownEntries, oldestKey)
		}
	}
	peerGitRefCooldownEntries[key] = peerGitRefCooldownEntry{
		failures: failures,
		until:    now.Add(dur),
	}
	return true, dur
}

func isPeerGitRefHealthyAt(peerNum string, now time.Time) bool {
	key := strings.TrimSpace(peerNum)
	if key == "" {
		return false
	}
	if now.IsZero() {
		now = time.Now()
	}
	gitRefCooldownMu.Lock()
	ent, ok := peerGitRefCooldownEntries[key]
	gitRefCooldownMu.Unlock()
	return !ok || !now.Before(ent.until)
}

func clearPeerGitRefFailure(peerNum string) {
	key := strings.TrimSpace(peerNum)
	if key == "" {
		return
	}
	gitRefCooldownMu.Lock()
	delete(peerGitRefCooldownEntries, key)
	gitRefCooldownMu.Unlock()
}

// isPeerGitRefFetchFailureText matches deterministic remote git_ref fetch failures
// (auth/credential, helper abort, unreachable/missing remote, or generic exit 128)
// while excluding transient single-ref propagation misses.
func isPeerGitRefFetchFailureText(text string) bool {
	low := strings.ToLower(text)
	if !strings.Contains(low, "git fetch remote ref") {
		return false
	}
	if strings.Contains(low, "couldn't find remote ref") || strings.Contains(low, "could not find remote ref") {
		return false
	}
	for _, needle := range []string{
		"exit status 128",
		"login required",
		"remote helper",
		"authentication failed",
		"could not read from remote",
		"permission denied",
		"terminal prompts disabled",
		"unable to access",
		"does not appear to be a git repository",
		"not a git repository",
		"no such remote",
		"expired",
		"401 unauthorized",
		"403 forbidden",
	} {
		if strings.Contains(low, needle) {
			return true
		}
	}
	return false
}
