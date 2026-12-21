package buildbroker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"maps"
	"strings"
	"time"
)

var (
	// ErrManagedLaunchRequired is returned fail-closed when Config.RequireManagedLaunch
	// is true without a non-nil Config.ManagedLaunch callback.
	ErrManagedLaunchRequired = errors.New("buildbroker: managed launch seam required in fail-closed mode")

	// ErrManagedAuthRequired is returned fail-closed when Config.RequireManagedAuth
	// is true without a non-nil Config.ManagedAuthorize callback.
	ErrManagedAuthRequired = errors.New("buildbroker: managed authorization seam required in fail-closed mode")

	// ErrSponsorCancelled indicates the single-flight sponsor cancelled or had its
	// sponsoring authority revoked before result publication; waiting followers
	// receive this error without stale receipt transfer and may resubmit under
	// their own authority.
	ErrSponsorCancelled = errors.New("buildbroker: single-flight sponsor cancelled or revoked")

	// ErrLegacyGatePaused is returned fail-closed when legacy semaphore admission
	// is paused during cutover to external pool admission.
	ErrLegacyGatePaused = errors.New("buildbroker: legacy semaphore gate paused")

	// ErrUnsupportedManagedEnv is returned fail-closed when caller environment
	// overrides cannot be honored by the managed execution sandbox (for example,
	// a Linux --clearenv systemd+bwrap sandbox).
	ErrUnsupportedManagedEnv = errors.New("buildbroker: caller environment overrides unsupported by managed sandbox")
)

// ManagedAuthorizeRequest carries validated, normalized caller metadata checked
// BEFORE cache lookup or single-flight coalescing when Config.ManagedAuthorize
// is set. All fields use Go standard library types only to preserve buildbroker's
// zero-internal-dependencies invariant.
type ManagedAuthorizeRequest struct {
	RunnerID     string
	WorkspaceDir string
	WorkspaceKey string
	Argv         []string
	EnvSubset    map[string]string
	CallerEnv    map[string]string
	CallerMeta   map[string]string
}

// ManagedAuthorizeFunc authenticates caller authority and permitted scope BEFORE
// ReceiptCache lookup or single-flight coalescing. Returning a non-nil error
// rejects the request fail-closed before reading cache or joining any flight.
//
// Returning a non-empty scopeKey isolates cache entries and single-flight
// coalescing strictly to callers sharing that scopeKey (for example, same
// authenticated runner + pool + permitted workspace scope + profile).
type ManagedAuthorizeFunc func(ctx context.Context, req ManagedAuthorizeRequest) (scopeKey string, err error)

// ManagedEnvSubsetFunc optionally validates caller environment overrides and
// returns the effective environment subset that actually applies inside the
// managed execution sandbox, BEFORE ComputeCacheKey and ReceiptCache lookup.
// Returning a non-nil error rejects the request fail-closed before cache lookup,
// single-flight coalescing, or pool admission. Returning a nil map keeps
// BuildBroker's normalized EnvSubset unchanged.
type ManagedEnvSubsetFunc func(ctx context.Context, req ManagedAuthorizeRequest) (map[string]string, error)

// ManagedLaunchRequest carries validated single-flight-leader execution metadata
// passed to Config.ManagedLaunch ONLY on a single-flight leader cache miss.
type ManagedLaunchRequest struct {
	RunnerID       string
	WorkspaceDir   string
	WorkspaceKey   string
	BaseCommitSHA  string
	TreeSHA256     string
	PkgClosureHash string
	CacheKey       string
	AuthScopeKey   string
	Argv           []string
	EnvSubset      map[string]string
	CallerEnv      map[string]string
	Timeout        time.Duration
	BypassCache    bool
	Spec           ExecSpec
	CallerMeta     map[string]string
}

// ManagedLaunchFunc admits and executes ONE single-flight leader cache-miss
// command through an external pool owner and launch supervisor.
//
// Contract:
//   - BuildBroker calls ManagedLaunch ONLY for the single-flight leader after
//     both the pre-flight cache check and in-flight cache re-check miss.
//   - BuildBroker skips its internal hostSemaphore whenever ManagedLaunch is
//     configured (no double gating or lock-order inversion).
//   - ManagedLaunch invokes run(execCtx, req.Spec) at most once inside its
//     admitted, supervised scope (or returns ExecOutput produced via OS-confined
//     execution using ExecOutputFromBytes).
//   - Any non-nil error fails closed: BuildBroker never falls back to b.runner
//     or hostSemaphore, never signs an ExecutionReceipt, and never writes cache.
type ManagedLaunchFunc func(ctx context.Context, req ManagedLaunchRequest, run CommandRunner) (ExecOutput, error)

// ComputeScopedCacheKey combines baseCacheKey with an optional authorization
// scopeKey. When scopeKey is empty, baseCacheKey is returned unchanged so
// legacy unmanaged callers retain identical cache keys.
func ComputeScopedCacheKey(baseCacheKey, scopeKey string) string {
	scopeKey = strings.TrimSpace(scopeKey)
	if scopeKey == "" {
		return baseCacheKey
	}
	h := sha256.New()
	writeLenField(h, "nexum/buildbroker-scoped-key/v1")
	writeLenField(h, baseCacheKey)
	writeLenField(h, scopeKey)
	return hex.EncodeToString(h.Sum(nil))
}

// ExecOutputFromBytes constructs an ExecOutput using BuildBroker's exact
// boundedTailHashWriter (SHA-256 over full stream + UTF-8-safe 64 KiB tail),
// for managed backends (such as Linux systemd+bwrap leaseworker) that return
// captured process output directly instead of writing through ExecSpec.Stdout.
func ExecOutputFromBytes(exitCode int, rawOutput []byte, durationMs int64) ExecOutput {
	w := newBoundedTailHashWriter(MaxStdoutTailBytes)
	if len(rawOutput) > 0 {
		_, _ = w.Write(rawOutput)
	}
	shaHex, tailStr, totalBytes, truncated := w.finalize()
	if durationMs < 0 {
		durationMs = 0
	}
	return ExecOutput{
		ExitCode:        exitCode,
		StdoutSHA256:    shaHex,
		StdoutTail:      tailStr,
		StdoutBytes:     totalBytes,
		StdoutTruncated: truncated,
		DurationMs:      durationMs,
	}
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	return maps.Clone(in)
}
