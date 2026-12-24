package comlinkbridge

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge/internal/fedw5"
)

const (
	defaultGitRefFailureCooldown     = 5 * time.Minute
	maxGitRefFailureCooldown         = 30 * time.Minute
	gitRefAdvertiseGrace             = 30 * time.Second
	maxGitRefCooldownEntries         = 64
	defaultPeerGitRefFailureCooldown = 15 * time.Minute
	maxPeerGitRefFailureCooldown     = 30 * time.Minute
	maxPeerGitRefCooldownEntries     = 256
	// peerGitRefProbeTimeout bounds how long one half-open probe may hold the
	// only git_ref route to a peer before another member may probe.
	peerGitRefProbeTimeout = 10 * time.Minute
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
	// Half-open probe after until: one (swarm, member) route may use git_ref.
	probeKey string
	probeAt  time.Time
}

var (
	gitRefCooldownMu          sync.Mutex
	gitRefCooldownEntries     = map[string]gitRefCooldownEntry{}
	peerGitRefCooldownEntries = map[string]peerGitRefCooldownEntry{}
)

func isLocalFilesystemGitURL(raw string) bool {
	u := strings.ToLower(strings.TrimSpace(raw))
	res, err := DecideGitRefCooldownLocalUrl(DecideGitRefCooldownLocalUrlInput{
		Text: fariPrefixASCII(u, 16),
	})
	return err == nil && res.LocalUrl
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
	step, err := fedw5.TryStepGitRefFailure(
		existed, existed && now.Before(prev.until), int64(prev.failures),
		int64(prev.until.Sub(now)), int64(defaultGitRefFailureCooldown), int64(maxGitRefFailureCooldown),
	)
	if err != nil {
		if existed && now.Before(prev.until) {
			return false, prev.until.Sub(now)
		}
		step = fedw5.CooldownStepOut{EnteredNew: true, Failures: int64(prev.failures + 1), DurNs: int64(defaultGitRefFailureCooldown)}
	}
	if !step.EnteredNew {
		return false, time.Duration(step.DurNs)
	}
	failures, dur := int(step.Failures), time.Duration(step.DurNs)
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
		ent, ok := gitRefCooldownEntries[key]
		healthy, err := fedw5.TryIsScopedGitRefHealthy(ok, ok && now.Before(ent.until))
		if err != nil {
			return !(ok && now.Before(ent.until))
		}
		return healthy
	}
	// Aggregate advertisement check (used by host heartbeats): wait an extra grace window
	// past ent.until so outbound PrepareCodeSync re-probes and extends backoff before peers
	// see SupportsGitRefRemote flip back to true.
	for _, ent := range gitRefCooldownEntries {
		blocked, err := fedw5.TryIsAggEntryBlocked(ent.remote == remote, isLocalFilesystemGitURL(ent.url), now.Before(ent.until.Add(gitRefAdvertiseGrace)))
		if err != nil {
			blocked = ent.remote == remote && !isLocalFilesystemGitURL(ent.url) && now.Before(ent.until.Add(gitRefAdvertiseGrace))
		}
		if blocked {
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
	step, err := fedw5.TryStepGitRefFailure(
		existed, existed && now.Before(prev.until), int64(prev.failures),
		int64(prev.until.Sub(now)), int64(defaultPeerGitRefFailureCooldown), int64(maxPeerGitRefFailureCooldown),
	)
	if err != nil {
		if existed && now.Before(prev.until) {
			return false, prev.until.Sub(now)
		}
		step = fedw5.CooldownStepOut{EnteredNew: true, Failures: int64(prev.failures + 1), DurNs: int64(defaultPeerGitRefFailureCooldown)}
	}
	if !step.EnteredNew {
		return false, time.Duration(step.DurNs)
	}
	failures, dur := int(step.Failures), time.Duration(step.DurNs)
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

// isPeerGitRefHealthyAt is the read-only check used for scoring, advertising, and cache
// reuse. A peer with any recorded failure stays unhealthy until a half-open probe
// (acquirePeerGitRefProbe) succeeds and clears the entry, so a cooldown expiry (or a
// restart that restored it) never releases a whole batch onto a still-broken git_ref.
func isPeerGitRefHealthyAt(peerNum string, now time.Time) bool {
	key := strings.TrimSpace(peerNum)
	if key == "" {
		return false
	}
	gitRefCooldownMu.Lock()
	_, ok := peerGitRefCooldownEntries[key]
	gitRefCooldownMu.Unlock()
	healthy, err := fedw5.TryEvalPeerGitRefHealthy(ok)
	if err != nil {
		return !ok
	}
	return healthy
}

// acquirePeerGitRefProbe decides whether a dispatch route for probeKey (swarm+member) may
// use git_ref to peerNum: always when the peer has no failures, never inside an active
// cooldown, and for exactly one probeKey at a time once the cooldown has expired.
func acquirePeerGitRefProbe(peerNum, probeKey string, now time.Time) bool {
	key := strings.TrimSpace(peerNum)
	if key == "" {
		return false
	}
	if now.IsZero() {
		now = time.Now()
	}
	gitRefCooldownMu.Lock()
	defer gitRefCooldownMu.Unlock()
	ent, ok := peerGitRefCooldownEntries[key]
	out, err := fedw5.TryEvalPeerGitRefProbe(
		ok, ok && now.Before(ent.until), ent.probeKey != "", ent.probeKey == probeKey,
		int64(now.Sub(ent.probeAt)), probeKey != "", int64(peerGitRefProbeTimeout),
	)
	if err != nil {
		return !ok
	}
	if out.UpdateProbe {
		ent.probeKey, ent.probeAt = probeKey, now
		peerGitRefCooldownEntries[key] = ent
	}
	return out.Allow
}

// notePeerGitRefProbeSuccess clears peerNum's cooldown when the half-open probe holder
// reports without a git_ref fetch failure. Reports from other members are ignored.
func notePeerGitRefProbeSuccess(peerNum, probeKey string) bool {
	key := strings.TrimSpace(peerNum)
	if key == "" || probeKey == "" {
		return false
	}
	gitRefCooldownMu.Lock()
	defer gitRefCooldownMu.Unlock()
	ent, ok := peerGitRefCooldownEntries[key]
	clearEntry, err := fedw5.TryEvalPeerGitRefProbeSuccess(ok, probeKey != "", ent.probeKey == probeKey)
	if err != nil || !clearEntry {
		return false
	}
	delete(peerGitRefCooldownEntries, key)
	return true
}

// peerGitRefCooldownState returns the persisted portion of peerNum's cooldown.
func peerGitRefCooldownState(peerNum string) (int, time.Time) {
	gitRefCooldownMu.Lock()
	defer gitRefCooldownMu.Unlock()
	ent := peerGitRefCooldownEntries[strings.TrimSpace(peerNum)]
	return ent.failures, ent.until
}

// restorePeerGitRefCooldown reinstalls a persisted cooldown after restart (half-open
// probe state is intentionally not restored).
func restorePeerGitRefCooldown(peerNum string, failures int, until time.Time) {
	key := strings.TrimSpace(peerNum)
	if key == "" || failures <= 0 {
		return
	}
	gitRefCooldownMu.Lock()
	defer gitRefCooldownMu.Unlock()
	cur, ok := peerGitRefCooldownEntries[key]
	restore, err := fedw5.TryShouldRestorePeerCooldown(
		ok, int64(cur.failures), ok && !cur.until.Before(until), int64(failures),
		int64(len(peerGitRefCooldownEntries)), maxPeerGitRefCooldownEntries,
	)
	if err != nil || !restore {
		return
	}
	peerGitRefCooldownEntries[key] = peerGitRefCooldownEntry{failures: failures, until: until}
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
	var priorReq, priorErr, matched bool
	fariVisitASCIIChunks(low, 64, func(chunk string) bool {
		res, err := DecideGitRefCooldownFetchFailure(DecideGitRefCooldownFetchFailureInput{
			Text:     chunk,
			PriorReq: priorReq,
			PriorErr: priorErr,
		})
		if err != nil || res.Skip {
			matched = false
			return true
		}
		priorReq, priorErr, matched = res.Req, res.Err, res.FetchFailure
		return false
	})
	return matched
}
