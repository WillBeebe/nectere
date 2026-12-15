package comlinkbridge

import (
	"context"
	"encoding/json"
	"io"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultAuthBreakerThreshold is the number of consecutive auth failures on a
	// peer before opening the per-peer auth circuit breaker.
	DefaultAuthBreakerThreshold = 3
	// DefaultAuthBreakerBaseDelay is the initial quarantine duration once a peer's
	// auth circuit breaker trips open.
	DefaultAuthBreakerBaseDelay = 60 * time.Second
	// DefaultAuthBreakerMaxDelay caps exponential quarantine backoff (5m),
	// decoupled from DefaultRedialMaxDelay.
	DefaultAuthBreakerMaxDelay = 5 * time.Minute

	// DefaultAuthExpiryMargin is the minimum remaining credential lifetime required
	// before a peer advertising AuthCheckedAt and AuthExpiresAt is excluded.
	DefaultAuthExpiryMargin = 5 * time.Minute
	// DefaultAuthProbeMaxAge is the maximum allowed age of an advertised AuthCheckedAt
	// timestamp before peer selection excludes the peer as stale.
	DefaultAuthProbeMaxAge = 30 * time.Second
	// DefaultAuthProbeTimeout bounds execution of NECTERE_COMLINK_AUTH_PROBE_CMD.
	DefaultAuthProbeTimeout = 2 * time.Second

	maxAuthProbeOutputBytes = 4096
)

type peerAuthBreakerState uint8

const (
	peerAuthClosed peerAuthBreakerState = iota
	peerAuthOpen
	peerAuthHalfOpen
)

type peerAuthEntry struct {
	state               peerAuthBreakerState
	consecutiveFailures int
	backoff             time.Duration
	openUntil           time.Time
}

// PeerAuthBreaker implements a thread-safe per-peer authentication circuit breaker.
// After threshold (default 3) consecutive auth failures, the peer enters open
// quarantine starting at baseDelay (default 60s) and doubling on subsequent failed
// probes up to maxDelay (default DefaultAuthBreakerMaxDelay = 5m). Once cooldown elapses,
// exactly one half-open probe is admitted; recording success resets the peer state.
type PeerAuthBreaker struct {
	mu          sync.Mutex
	activeCount atomic.Int64 // count of peers currently in Open or HalfOpen state
	threshold   int
	baseDelay   time.Duration
	maxDelay    time.Duration
	nowFn       func() time.Time
	peers       map[string]*peerAuthEntry
}

// NewPeerAuthBreaker creates a per-peer auth circuit breaker with default settings
// (3 consecutive failures, 60s initial quarantine, 5m max backoff) and an optional
// clock function for deterministic tests.
func NewPeerAuthBreaker(nowFn func() time.Time) *PeerAuthBreaker {
	return NewPeerAuthBreakerWithConfig(
		DefaultAuthBreakerThreshold,
		DefaultAuthBreakerBaseDelay,
		DefaultAuthBreakerMaxDelay,
		nowFn,
	)
}

// NewPeerAuthBreakerWithConfig creates a per-peer auth circuit breaker with explicit
// threshold, initial quarantine delay, max backoff delay, and optional clock.
func NewPeerAuthBreakerWithConfig(threshold int, baseDelay, maxDelay time.Duration, nowFn func() time.Time) *PeerAuthBreaker {
	if threshold <= 0 {
		threshold = DefaultAuthBreakerThreshold
	}
	if baseDelay <= 0 {
		baseDelay = DefaultAuthBreakerBaseDelay
	}
	if maxDelay <= 0 {
		maxDelay = DefaultAuthBreakerMaxDelay
	}
	if maxDelay < baseDelay {
		maxDelay = baseDelay
	}
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	return &PeerAuthBreaker{
		threshold: threshold,
		baseDelay: baseDelay,
		maxDelay:  maxDelay,
		nowFn:     nowFn,
		peers:     make(map[string]*peerAuthEntry),
	}
}

// SetClock overrides the clock used by b. Passing nil restores time.Now().UTC().
func (b *PeerAuthBreaker) SetClock(nowFn func() time.Time) {
	if b == nil {
		return
	}
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	b.mu.Lock()
	b.nowFn = nowFn
	b.mu.Unlock()
}

func (b *PeerAuthBreaker) nowLocked() time.Time {
	if b.nowFn != nil {
		return b.nowFn().UTC()
	}
	return time.Now().UTC()
}

func nextAuthBreakerBackoff(cur, base, maxDelay time.Duration) time.Duration {
	if cur <= 0 {
		return base
	}
	next := cur * 2
	if next <= 0 || next > maxDelay {
		return maxDelay
	}
	return next
}

// RecordFailure records an authentication failure for peer. Three consecutive failures
// open quarantine for baseDelay (60s); failed half-open probes double the quarantine
// duration up to maxDelay (DefaultAuthBreakerMaxDelay = 5m).
func (b *PeerAuthBreaker) RecordFailure(peer string) {
	if b == nil {
		return
	}
	peer = strings.TrimSpace(peer)
	if peer == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.nowLocked()
	ent := b.peers[peer]
	if ent == nil {
		ent = &peerAuthEntry{state: peerAuthClosed}
		b.peers[peer] = ent
	}
	ent.consecutiveFailures++

	switch ent.state {
	case peerAuthClosed:
		if ent.consecutiveFailures >= b.threshold {
			ent.state = peerAuthOpen
			ent.backoff = b.baseDelay
			ent.openUntil = now.Add(ent.backoff)
			b.activeCount.Add(1)
		}
	case peerAuthHalfOpen:
		ent.backoff = nextAuthBreakerBackoff(ent.backoff, b.baseDelay, b.maxDelay)
		ent.state = peerAuthOpen
		ent.openUntil = now.Add(ent.backoff)
	case peerAuthOpen:
		// Escalate backoff if the cooldown already elapsed (post-cooldown failure
		// recorded directly without a preceding Allow call); ignore overlapping
		// failures inside an active quarantine window so a concurrent burst does
		// not skip backoff steps.
		if !now.Before(ent.openUntil) {
			ent.backoff = nextAuthBreakerBackoff(ent.backoff, b.baseDelay, b.maxDelay)
			ent.openUntil = now.Add(ent.backoff)
		}
	}
}

// RecordSuccess clears any consecutive auth failures, quarantine, or half-open probe
// state for peer, returning the peer to closed state.
func (b *PeerAuthBreaker) RecordSuccess(peer string) {
	if b == nil {
		return
	}
	peer = strings.TrimSpace(peer)
	if peer == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	ent := b.peers[peer]
	if ent == nil {
		return
	}
	if ent.state != peerAuthClosed {
		b.activeCount.Add(-1)
	}
	delete(b.peers, peer)
}

// Allow reports whether an auth-sensitive call to peer may proceed. When a peer's
// open quarantine cooldown has elapsed, Allow admits exactly one concurrent caller
// as a half-open probe and returns false to any competing callers until RecordSuccess
// or RecordFailure settles the probe.
func (b *PeerAuthBreaker) Allow(peer string) bool {
	if b == nil {
		return true
	}
	peer = strings.TrimSpace(peer)
	if peer == "" {
		return true
	}
	if b.activeCount.Load() == 0 {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	ent := b.peers[peer]
	if ent == nil || ent.state == peerAuthClosed {
		return true
	}
	switch ent.state {
	case peerAuthOpen:
		now := b.nowLocked()
		if now.Before(ent.openUntil) {
			return false
		}
		ent.state = peerAuthHalfOpen
		return true
	case peerAuthHalfOpen:
		return false
	default:
		return true
	}
}

// IsQuarantined reports whether peer is currently quarantined (open before cooldown
// expiry, or already executing its single half-open probe).
func (b *PeerAuthBreaker) IsQuarantined(peer string) bool {
	return b.IsQuarantinedAt(peer, time.Time{})
}

// IsQuarantinedAt evaluates peer quarantine status at now (or b's clock if now is zero)
// without mutating half-open admission state.
func (b *PeerAuthBreaker) IsQuarantinedAt(peer string, now time.Time) bool {
	if b == nil {
		return false
	}
	peer = strings.TrimSpace(peer)
	if peer == "" {
		return false
	}
	if b.activeCount.Load() == 0 {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	ent := b.peers[peer]
	if ent == nil || ent.state == peerAuthClosed {
		return false
	}
	switch ent.state {
	case peerAuthOpen:
		if now.IsZero() {
			now = b.nowLocked()
		}
		return now.Before(ent.openUntil)
	case peerAuthHalfOpen:
		return true
	default:
		return false
	}
}

func (f *PeerSessions) ensureAuthBreaker() *PeerAuthBreaker {
	if f == nil {
		return nil
	}
	if b := f.authBreaker.Load(); b != nil {
		return b
	}
	created := NewPeerAuthBreaker(nil)
	if f.authBreaker.CompareAndSwap(nil, created) {
		return created
	}
	return f.authBreaker.Load()
}

// RecordPeerAuthFailure records an auth failure against peerNumber in the per-peer
// auth circuit breaker.
func (f *PeerSessions) RecordPeerAuthFailure(peerNumber string) {
	if b := f.ensureAuthBreaker(); b != nil {
		b.RecordFailure(peerNumber)
	}
}

// RecordPeerAuthSuccess resets the per-peer auth circuit breaker for peerNumber.
func (f *PeerSessions) RecordPeerAuthSuccess(peerNumber string) {
	if f == nil {
		return
	}
	if b := f.authBreaker.Load(); b != nil {
		b.RecordSuccess(peerNumber)
	}
}

// AllowPeerAuth reports whether peerNumber is permitted to accept an auth-dependent
// dispatch, admitting at most one half-open probe once open quarantine elapses.
func (f *PeerSessions) AllowPeerAuth(peerNumber string) bool {
	if f == nil {
		return true
	}
	if b := f.authBreaker.Load(); b != nil {
		return b.Allow(peerNumber)
	}
	return true
}

// PeerAuthQuarantined reports whether peerNumber is currently quarantined by the
// per-peer auth circuit breaker.
func (f *PeerSessions) PeerAuthQuarantined(peerNumber string) bool {
	if f == nil {
		return false
	}
	if b := f.authBreaker.Load(); b != nil {
		return b.IsQuarantined(peerNumber)
	}
	return false
}

// SetAuthBreakerClock overrides the clock used by f's per-peer auth circuit breaker
// for deterministic tests. Passing nil restores time.Now().UTC().
func (f *PeerSessions) SetAuthBreakerClock(nowFn func() time.Time) {
	if b := f.ensureAuthBreaker(); b != nil {
		b.SetClock(nowFn)
	}
}

func (f *PeerSessions) peerAuthQuarantinedAt(peerNumber string, at time.Time) bool {
	if f == nil {
		return false
	}
	if b := f.authBreaker.Load(); b != nil {
		return b.IsQuarantinedAt(peerNumber, at)
	}
	return false
}

// isPeerAuthHealthy evaluates advertised HostCapacity auth fields at now.
// Legacy or unconfigured peers that leave AuthCheckedAt zero are allowed for
// mixed-version backwards compatibility.
func isPeerAuthHealthy(capInfo *HostCapacity, now time.Time) (bool, string) {
	if capInfo == nil || capInfo.AuthCheckedAt.IsZero() {
		return true, ""
	}
	if !capInfo.AuthOK {
		return false, "auth_unhealthy"
	}
	if now.Sub(capInfo.AuthCheckedAt) > DefaultAuthProbeMaxAge {
		return false, "auth_probe_stale"
	}
	if !capInfo.AuthExpiresAt.IsZero() && capInfo.AuthExpiresAt.Before(now.Add(DefaultAuthExpiryMargin)) {
		return false, "auth_expiring_soon"
	}
	return true, ""
}

var genericAuthFailureSubstrings = []string{
	"auth_expired",
	"auth expired",
	"auth_failed",
	"auth failed",
	"expired credentials",
	"credentials expired",
	"credential expired",
	"expired credential",
	"token expired",
	"expired token",
	"authentication expired",
	"authentication failed",
	"authentication required",
	"unauthenticated",
	"unauthorized",
	"invalid credentials",
	"invalid_token",
	"invalid token",
}

// IsAuthFailureError reports whether errMsg indicates a generic authentication or
// credential expiration failure (HTTP 401/403, auth_expired, expired credentials, etc.).
func IsAuthFailureError(errMsg string) bool {
	if strings.TrimSpace(errMsg) == "" {
		return false
	}
	lower := strings.ToLower(errMsg)
	if containsStandaloneStatusCode(lower, "401") || containsStandaloneStatusCode(lower, "403") {
		return true
	}
	for _, needle := range genericAuthFailureSubstrings {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}

func containsStandaloneStatusCode(s, code string) bool {
	n := len(code)
	for offset := 0; offset <= len(s)-n; {
		idx := strings.Index(s[offset:], code)
		if idx < 0 {
			return false
		}
		pos := offset + idx
		leftOK := pos == 0 || !isASCIIAlphaNum(s[pos-1])
		rightOK := pos+n == len(s) || !isASCIIAlphaNum(s[pos+n])
		if leftOK && rightOK {
			return true
		}
		offset = pos + 1
	}
	return false
}

func isASCIIAlphaNum(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')
}

type boundedAuthProbeBuffer struct {
	mu  sync.Mutex
	buf []byte
}

func (w *boundedAuthProbeBuffer) Write(p []byte) (int, error) {
	w.mu.Lock()
	if rem := maxAuthProbeOutputBytes - len(w.buf); rem > 0 {
		if len(p) > rem {
			w.buf = append(w.buf, p[:rem]...)
		} else {
			w.buf = append(w.buf, p...)
		}
	}
	w.mu.Unlock()
	return len(p), nil
}

func (w *boundedAuthProbeBuffer) snapshotAndWipe() []byte {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.buf) == 0 {
		return nil
	}
	cp := append([]byte(nil), w.buf...)
	clear(w.buf)
	w.buf = w.buf[:0]
	return cp
}

// runAuthProbeCommand executes a local-only external auth probe command configured
// via NECTERE_COMLINK_AUTH_PROBE_CMD with a bounded timeout and bounded stdout read.
// Stdout/stderr bytes are never logged or relayed; only (ok, expiresAt) are returned.
func runAuthProbeCommand(parentCtx context.Context, rawCmd string, timeout time.Duration, clock func() time.Time) (bool, time.Time) {
	args := splitAuthProbeArgs(rawCmd)
	if len(args) == 0 {
		return false, time.Time{}
	}
	if timeout <= 0 {
		timeout = DefaultAuthProbeTimeout
	}
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	ctx, cancel := context.WithTimeout(parentCtx, timeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	waitDelay := timeout / 4
	if waitDelay < 50*time.Millisecond {
		waitDelay = 50 * time.Millisecond
	}
	if waitDelay > 250*time.Millisecond {
		waitDelay = 250 * time.Millisecond
	}
	cmd.WaitDelay = waitDelay
	var stdout boundedAuthProbeBuffer
	cmd.Stdout = &stdout
	cmd.Stderr = io.Discard
	cmd.Stdin = nil
	err := cmd.Run()
	out := stdout.snapshotAndWipe()
	defer clear(out)
	if err != nil {
		return false, time.Time{}
	}
	now := time.Now().UTC()
	if clock != nil {
		now = clock().UTC()
	}
	return parseAuthProbeOutput(out, now)
}

func parseAuthProbeOutput(out []byte, now time.Time) (bool, time.Time) {
	trimmed := strings.TrimSpace(string(out))
	if trimmed == "" {
		return true, time.Time{}
	}
	if strings.HasPrefix(trimmed, "{") {
		var payload struct {
			OK            *bool  `json:"ok"`
			ExpiresAt     string `json:"expires_at"`
			ExpiresAtUnix *int64 `json:"expires_at_unix"`
			ExpiresInSec  *int64 `json:"expires_in_sec"`
		}
		if err := json.Unmarshal([]byte(trimmed), &payload); err != nil {
			return false, time.Time{}
		}
		ok := true
		if payload.OK != nil {
			ok = *payload.OK
		}
		if !ok {
			return false, time.Time{}
		}
		if ts := strings.TrimSpace(payload.ExpiresAt); ts != "" {
			t, err := parseAuthTimestamp(ts)
			if err != nil {
				return false, time.Time{}
			}
			return true, t
		}
		if payload.ExpiresAtUnix != nil && *payload.ExpiresAtUnix > 0 {
			return true, time.Unix(*payload.ExpiresAtUnix, 0).UTC()
		}
		if payload.ExpiresInSec != nil {
			return true, now.Add(time.Duration(*payload.ExpiresInSec) * time.Second).UTC()
		}
		return true, time.Time{}
	}

	line, _, _ := strings.Cut(trimmed, "\n")
	line = strings.TrimSpace(line)
	switch strings.ToLower(line) {
	case "false", "0", "expired", "invalid", "unhealthy", "fail", "failed":
		return false, time.Time{}
	}
	if t, err := parseAuthTimestamp(line); err == nil {
		return true, t
	}
	if sec, err := strconv.ParseInt(line, 10, 64); err == nil && sec >= 1_000_000_000 {
		return true, time.Unix(sec, 0).UTC()
	}
	if d, err := time.ParseDuration(line); err == nil {
		return true, now.Add(d).UTC()
	}
	return true, time.Time{}
}

func parseAuthTimestamp(raw string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t.UTC(), nil
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, err
	}
	return t.UTC(), nil
}

// splitAuthProbeArgs parses a command string into argv without invoking a shell.
// Returns nil on empty input or unterminated quotes (fail-closed).
func splitAuthProbeArgs(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	var (
		args      []string
		cur       strings.Builder
		inToken   bool
		quoteChar byte
		escaped   bool
	)
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if escaped {
			cur.WriteByte(c)
			inToken = true
			escaped = false
			continue
		}
		if quoteChar != 0 {
			if c == '\\' && quoteChar == '"' {
				escaped = true
				continue
			}
			if c == quoteChar {
				quoteChar = 0
				continue
			}
			cur.WriteByte(c)
			continue
		}
		switch c {
		case '\\':
			escaped = true
			inToken = true
		case '"', '\'':
			quoteChar = c
			inToken = true
		case ' ', '\t', '\r', '\n':
			if inToken {
				args = append(args, cur.String())
				cur.Reset()
				inToken = false
			}
		default:
			cur.WriteByte(c)
			inToken = true
		}
	}
	if quoteChar != 0 || escaped {
		return nil
	}
	if inToken {
		args = append(args, cur.String())
	}
	return args
}
