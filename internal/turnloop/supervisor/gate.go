package supervisor

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// LaunchGateConfig configures OneUseLaunchGate.
type LaunchGateConfig struct {
	// Owner optionally backs TryConsumeStart with PoolOwner.AuthorizeStart so
	// durable held -> starting state and single-use nonces are owned by F.
	// When nil, OneUseLaunchGate operates as a local cryptographic one-use gate.
	Owner contract.PoolOwner

	// Clock supplies UTC wall time, BootID, and suspend-inclusive BootElapsed.
	// Required; NewOneUseLaunchGate fails closed when Clock is nil.
	Clock contract.Clock

	// InitialOwnerEpoch sets the live owner epoch fenced by this gate.
	// When 0 and Owner != nil, the gate tracks the highest epoch observed and
	// still enforces exact epoch parity on registered grants.
	InitialOwnerEpoch uint64
}

type gateEntry struct {
	mu               sync.Mutex
	hasGrant         bool
	grant            contract.ComputeGrant
	registeredAtBoot time.Duration
	sealed           bool
	consumed         bool
	launched         bool
	authAmbiguous    bool
	nonce            string
	auth             contract.StartAuthorization
	cancelReason     contract.TerminationReason
	onCancel         func()
}

// OneUseLaunchGate is the production cancellable one-use launch gate owned
// exclusively by the trusted supervisor (Revision 5 §§4, 6).
//
// Concurrency & lock hierarchy (strictly ordered to prevent deadlocks):
//   1. g.mu        (entry map & scope index lookups only; never held across RPCs)
//   2. entry.mu    (per-ExecutionKey start-vs-cancel & pre-launch commit fence)
//   3. g.nonceMu   (global one-time nonce uniqueness set)
//   4. callbacks   (entry.onCancel is ALWAYS invoked after releasing entry.mu)
type OneUseLaunchGate struct {
	owner contract.PoolOwner
	clock contract.Clock

	ownerEpoch atomic.Uint64
	nonceSeq   atomic.Uint64

	mu           sync.Mutex
	entries      map[string]*gateEntry // canonical ExecutionKey -> entry
	byScope      map[string]*gateEntry // ScopeName -> entry
	sealedScopes map[string]contract.TerminationReason

	nonceMu        sync.Mutex
	issuedNonces   map[string]struct{}
	launchedNonces map[string]struct{}
}

// NewOneUseLaunchGate creates a fail-closed OneUseLaunchGate.
func NewOneUseLaunchGate(cfg LaunchGateConfig) (*OneUseLaunchGate, error) {
	if cfg.Clock == nil {
		return nil, fmt.Errorf("%w: launch gate requires non-nil contract.Clock", contract.ErrInvalidGrant)
	}
	g := &OneUseLaunchGate{
		owner:          cfg.Owner,
		clock:          cfg.Clock,
		entries:        make(map[string]*gateEntry),
		byScope:        make(map[string]*gateEntry),
		sealedScopes:   make(map[string]contract.TerminationReason),
		issuedNonces:   make(map[string]struct{}),
		launchedNonces: make(map[string]struct{}),
	}
	g.ownerEpoch.Store(cfg.InitialOwnerEpoch)
	return g, nil
}

// OwnerEpoch returns the live owner epoch fenced by this gate.
func (g *OneUseLaunchGate) OwnerEpoch() uint64 {
	return g.ownerEpoch.Load()
}

// AdvanceOwnerEpoch advances the live owner epoch and immediately seals all
// unconsumed launch entries from prior epochs (Revision 5 §6:318).
func (g *OneUseLaunchGate) AdvanceOwnerEpoch(newEpoch uint64) error {
	for {
		cur := g.ownerEpoch.Load()
		if newEpoch <= cur {
			return fmt.Errorf("%w: new epoch %d must exceed current epoch %d", contract.ErrStaleAuthority, newEpoch, cur)
		}
		if g.ownerEpoch.CompareAndSwap(cur, newEpoch) {
			break
		}
	}

	g.mu.Lock()
	snapshot := make([]*gateEntry, 0, len(g.entries))
	for _, e := range g.entries {
		snapshot = append(snapshot, e)
	}
	g.mu.Unlock()

	var callbacks []func()
	for _, e := range snapshot {
		e.mu.Lock()
		if !e.consumed && (!e.hasGrant || e.grant.OwnerEpoch < newEpoch) {
			e.sealed = true
			if e.cancelReason == "" {
				e.cancelReason = contract.TerminationRevoked
			}
			if e.onCancel != nil {
				callbacks = append(callbacks, e.onCancel)
			}
		}
		e.mu.Unlock()
	}
	for _, cb := range callbacks {
		cb()
	}
	return nil
}

// RegisterGrant binds a validated ComputeGrant to the gate before start.
// If CancelOrSeal or SealScope already arrived for the key or scope, the entry
// remains permanently sealed so a late start can never race past cancellation.
func (g *OneUseLaunchGate) RegisterGrant(grant contract.ComputeGrant) error {
	if err := grant.Validate(); err != nil {
		return err
	}
	canonKey, err := grant.Key.CanonicalKey()
	if err != nil {
		return err
	}
	liveEpoch := g.ownerEpoch.Load()
	if liveEpoch > 0 && grant.OwnerEpoch != liveEpoch {
		return fmt.Errorf("%w: grant epoch %d != current owner epoch %d", contract.ErrStaleAuthority, grant.OwnerEpoch, liveEpoch)
	}

	g.mu.Lock()
	entry, exists := g.entries[canonKey]
	if !exists {
		if scopeEntry, dupScope := g.byScope[grant.ScopeName]; dupScope {
			g.mu.Unlock()
			scopeEntry.mu.Lock()
			matches := scopeEntry.hasGrant && scopeEntry.grant.MatchesAuthorityTuple(grant)
			scopeEntry.mu.Unlock()
			if matches {
				return nil
			}
			return fmt.Errorf("%w: scope %q already bound to another grant", contract.ErrRequestConflict, grant.ScopeName)
		}
		entry = &gateEntry{}
		if why, preSealed := g.sealedScopes[grant.ScopeName]; preSealed {
			entry.sealed = true
			entry.cancelReason = why
		}
		g.entries[canonKey] = entry
		g.byScope[grant.ScopeName] = entry
	} else {
		if existingByScope, ok := g.byScope[grant.ScopeName]; ok && existingByScope != entry {
			g.mu.Unlock()
			return fmt.Errorf("%w: scope %q already bound to another key", contract.ErrRequestConflict, grant.ScopeName)
		}
		if why, preSealed := g.sealedScopes[grant.ScopeName]; preSealed {
			entry.mu.Lock()
			entry.sealed = true
			if entry.cancelReason == "" {
				entry.cancelReason = why
			}
			entry.mu.Unlock()
		}
		g.byScope[grant.ScopeName] = entry
	}
	g.mu.Unlock()

	bootElapsed := g.clock.BootElapsed()
	if bootElapsed < 0 {
		return fmt.Errorf("%w: negative boot elapsed %v", contract.ErrClockJumpDetected, bootElapsed)
	}

	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.hasGrant {
		if entry.grant.MatchesAuthorityTuple(grant) {
			return nil
		}
		return fmt.Errorf("%w: conflicting grant for execution key", contract.ErrRequestConflict)
	}
	entry.hasGrant = true
	entry.grant = grant
	entry.registeredAtBoot = bootElapsed
	return nil
}

// TryConsumeStart serializes one-time start authorization against CancelOrSeal.
// Only CallerSupervisor may invoke this operation.
func (g *OneUseLaunchGate) TryConsumeStart(ctx context.Context, req contract.StartAuthorizationRequest) (contract.StartAuthorization, error) {
	if err := contract.CheckCallerAuthority(req.Caller, contract.OpConsumeStart); err != nil {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonAuthorityExceeded}, err
	}
	canonKey, err := req.Key.CanonicalKey()
	if err != nil {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority}, err
	}
	if err := ctx.Err(); err != nil {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority}, err
	}

	g.mu.Lock()
	entry, ok := g.entries[canonKey]
	g.mu.Unlock()
	if !ok {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority},
			fmt.Errorf("%w: unknown grant key", contract.ErrStaleAuthority)
	}

	entry.mu.Lock()
	defer entry.mu.Unlock()

	if !entry.hasGrant {
		// Tombstone created by pre-register CancelOrSeal.
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonSponsorRevoked},
			fmt.Errorf("%w: cancelled before grant registration", contract.ErrLaunchGateSealed)
	}
	if entry.sealed {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonSponsorRevoked},
			fmt.Errorf("%w: launch gate sealed before start", contract.ErrLaunchGateSealed)
	}
	if entry.consumed || entry.authAmbiguous {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority},
			fmt.Errorf("%w: one-time start already consumed", contract.ErrLaunchGateSealed)
	}

	liveEpoch := g.ownerEpoch.Load()
	if (liveEpoch > 0 && (req.OwnerEpoch != liveEpoch || entry.grant.OwnerEpoch != liveEpoch)) ||
		req.OwnerEpoch != entry.grant.OwnerEpoch {
		entry.sealed = true
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority},
			fmt.Errorf("%w: stale owner epoch req=%d grant=%d live=%d", contract.ErrStaleAuthority, req.OwnerEpoch, entry.grant.OwnerEpoch, liveEpoch)
	}
	if req.ReservationID != entry.grant.ReservationID ||
		req.FenceToken != entry.grant.FenceToken ||
		req.ScopeName != entry.grant.ScopeName {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority},
			fmt.Errorf("%w: start request does not match grant tuple", contract.ErrStaleAuthority)
	}

	nowUTC := g.clock.NowUTC()
	bootID := g.clock.BootID()
	bootElapsed := g.clock.BootElapsed()
	if bootID == "" || req.BootID != bootID {
		entry.sealed = true
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority},
			fmt.Errorf("%w: request boot_id=%q live=%q", contract.ErrRebootInvalidated, req.BootID, bootID)
	}
	if bootElapsed < 0 || bootElapsed < entry.registeredAtBoot {
		entry.sealed = true
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonDeadlineUnreachable},
			fmt.Errorf("%w: boot-scoped monotonic clock regressed (registered=%v now=%v)", contract.ErrClockJumpDetected, entry.registeredAtBoot, bootElapsed)
	}
	if err := entry.grant.CheckStartWindow(nowUTC, bootID, bootElapsed); err != nil {
		entry.sealed = true
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonDeadlineUnreachable}, err
	}

	if g.owner != nil {
		auth, authErr := g.owner.AuthorizeStart(ctx, req)
		if authErr != nil {
			// Seal the local attempt regardless; if the failure is ambiguous
			// (lost reply / transport error / timeout / owner unavailable), mark
			// authAmbiguous so recovery knows the owner may have moved to starting.
			entry.sealed = true
			if !isDefinitivePreStartRejection(authErr) {
				entry.authAmbiguous = true
			}
			return auth, authErr
		}
		if !auth.Authorized || strings.TrimSpace(auth.Nonce) == "" {
			entry.sealed = true
			reason := auth.Reason
			if !reason.Valid() {
				reason = contract.ReasonStaleAuthority
			}
			return contract.StartAuthorization{Authorized: false, Reason: reason},
				fmt.Errorf("%w: owner denied start (%s)", contract.ErrLaunchGateSealed, reason)
		}
		if !auth.Grant.MatchesAuthorityTuple(entry.grant) {
			entry.sealed = true
			return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority},
				fmt.Errorf("%w: owner returned mismatched grant tuple", contract.ErrStaleAuthority)
		}
		if err := g.recordIssuedNonce(auth.Nonce); err != nil {
			entry.sealed = true
			return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority}, err
		}
		entry.consumed = true
		entry.nonce = auth.Nonce
		entry.auth = auth
		return auth, nil
	}

	nonce, err := g.mintNonce(entry.grant.OwnerEpoch)
	if err != nil {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonOwnerUnavailable}, err
	}
	if err := g.recordIssuedNonce(nonce); err != nil {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority}, err
	}
	auth := contract.StartAuthorization{
		Authorized:     true,
		Grant:          entry.grant,
		Nonce:          nonce,
		AuthorizedAt:   nowUTC,
		AuthorizedBoot: bootElapsed,
		Reason:         contract.ReasonOK,
	}
	entry.consumed = true
	entry.nonce = nonce
	entry.auth = auth
	return auth, nil
}

// CancelOrSeal atomically seals the launch gate for key and reports whether
// start authorization had already been consumed (or became ambiguous across an
// interrupted AuthorizeStart RPC) before cancellation won.
func (g *OneUseLaunchGate) CancelOrSeal(_ context.Context, key contract.ExecutionKey, reason contract.TerminationReason) (gateSealed bool, wasStarted bool, err error) {
	canonKey, err := key.CanonicalKey()
	if err != nil {
		return false, false, err
	}
	if !reason.Valid() {
		return false, false, fmt.Errorf("%w: invalid termination reason %q", contract.ErrInvalidReceipt, reason)
	}

	g.mu.Lock()
	entry, ok := g.entries[canonKey]
	if !ok {
		// Create a sealed tombstone so a delayed RegisterGrant/TryConsumeStart
		// cannot start after cancellation already won.
		entry = &gateEntry{
			sealed:       true,
			cancelReason: reason,
		}
		g.entries[canonKey] = entry
		g.mu.Unlock()
		return true, false, nil
	}
	g.mu.Unlock()

	entry.mu.Lock()
	entry.sealed = true
	if entry.cancelReason == "" {
		entry.cancelReason = reason
	}
	started := entry.consumed || entry.launched || entry.authAmbiguous
	cb := entry.onCancel
	entry.mu.Unlock()

	if cb != nil {
		cb()
	}
	return true, started, nil
}

// SealScope seals the gate by ScopeName (used by SealAndDrain and startup
// orphan reconciliation when only ScopeName is known).
func (g *OneUseLaunchGate) SealScope(scopeName string, reason contract.TerminationReason) (wasStarted bool) {
	if !reason.Valid() {
		reason = contract.TerminationCancelled
	}
	g.mu.Lock()
	if _, exists := g.sealedScopes[scopeName]; !exists {
		g.sealedScopes[scopeName] = reason
	}
	entry := g.byScope[scopeName]
	g.mu.Unlock()

	if entry == nil {
		return false
	}
	entry.mu.Lock()
	entry.sealed = true
	if entry.cancelReason == "" {
		entry.cancelReason = reason
	}
	started := entry.consumed || entry.launched || entry.authAmbiguous
	cb := entry.onCancel
	entry.mu.Unlock()

	if cb != nil {
		cb()
	}
	return started
}

// IsSealed reports whether key's launch gate has been sealed.
func (g *OneUseLaunchGate) IsSealed(key contract.ExecutionKey) bool {
	canonKey, err := key.CanonicalKey()
	if err != nil {
		return true
	}
	g.mu.Lock()
	entry, ok := g.entries[canonKey]
	g.mu.Unlock()
	if !ok {
		return false
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	return entry.sealed
}

// IsScopeSealed reports whether scopeName has been sealed.
func (g *OneUseLaunchGate) IsScopeSealed(scopeName string) bool {
	g.mu.Lock()
	_, sealedDirect := g.sealedScopes[scopeName]
	entry := g.byScope[scopeName]
	g.mu.Unlock()
	if sealedDirect {
		return true
	}
	if entry == nil {
		return false
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	return entry.sealed
}

// CancelReason returns the recorded termination reason if key was sealed.
func (g *OneUseLaunchGate) CancelReason(key contract.ExecutionKey) contract.TerminationReason {
	canonKey, err := key.CanonicalKey()
	if err != nil {
		return ""
	}
	g.mu.Lock()
	entry, ok := g.entries[canonKey]
	g.mu.Unlock()
	if !ok {
		return ""
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	return entry.cancelReason
}

// AuthAmbiguous reports whether AuthorizeStart failed ambiguously (crash/lost
// ack), requiring live scope inspection and settlement rather than retry.
func (g *OneUseLaunchGate) AuthAmbiguous(key contract.ExecutionKey) bool {
	canonKey, err := key.CanonicalKey()
	if err != nil {
		return false
	}
	g.mu.Lock()
	entry, ok := g.entries[canonKey]
	g.mu.Unlock()
	if !ok {
		return false
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	return entry.authAmbiguous
}

// commitForLaunch atomically transitions a prepared/authorized entry from
// "authorized" to "launched" under entry.mu, enforcing:
//   - gate is NOT sealed (closing the window between AuthorizeStart and OS spawn)
//   - auth nonce is non-empty, matches the gate's issued nonce when consumed via
//     this gate, and has NEVER been used for any launch before
//   - grant matches the authority tuple and start window is still open
//   - at most one physical launch per ExecutionKey
//
// onCancel is installed atomically so any subsequent CancelOrSeal / SealScope
// immediately interrupts the launched execution.
func (g *OneUseLaunchGate) commitForLaunch(scope contract.PreparedScope, auth contract.StartAuthorization, onCancel func()) error {
	if !auth.Authorized || strings.TrimSpace(auth.Nonce) == "" {
		return fmt.Errorf("%w: missing or unauthorized StartAuthorization", contract.ErrAuthorityDenied)
	}
	if err := auth.Grant.Validate(); err != nil {
		return err
	}
	if !auth.Grant.MatchesAuthorityTuple(scope.Grant) {
		return fmt.Errorf("%w: StartAuthorization grant tuple does not match PreparedScope", contract.ErrStaleAuthority)
	}
	canonKey, err := scope.Grant.Key.CanonicalKey()
	if err != nil {
		return err
	}

	g.mu.Lock()
	if _, sealedScope := g.sealedScopes[scope.ScopeName]; sealedScope {
		g.mu.Unlock()
		return fmt.Errorf("%w: scope %q already sealed", contract.ErrLaunchGateSealed, scope.ScopeName)
	}
	entry, ok := g.entries[canonKey]
	g.mu.Unlock()
	if !ok {
		return fmt.Errorf("%w: scope %q not registered in launch gate", contract.ErrInvalidGrant, scope.ScopeName)
	}

	entry.mu.Lock()
	defer entry.mu.Unlock()

	if !entry.hasGrant || !entry.grant.MatchesAuthorityTuple(scope.Grant) {
		return fmt.Errorf("%w: scope %q grant tuple mismatch in launch gate", contract.ErrStaleAuthority, scope.ScopeName)
	}
	if entry.sealed {
		return fmt.Errorf("%w: launch gate sealed before OS launch", contract.ErrLaunchGateSealed)
	}
	if entry.launched {
		return fmt.Errorf("%w: execution attempt already launched", contract.ErrLaunchGateSealed)
	}
	liveEpoch := g.ownerEpoch.Load()
	if liveEpoch > 0 && auth.Grant.OwnerEpoch != liveEpoch {
		entry.sealed = true
		return fmt.Errorf("%w: stale owner epoch %d (live %d)", contract.ErrStaleAuthority, auth.Grant.OwnerEpoch, liveEpoch)
	}
	if entry.consumed && entry.nonce != auth.Nonce {
		return fmt.Errorf("%w: StartAuthorization nonce mismatch", contract.ErrStaleAuthority)
	}

	nowUTC := g.clock.NowUTC()
	bootID := g.clock.BootID()
	bootElapsed := g.clock.BootElapsed()
	if bootElapsed < 0 || bootElapsed < entry.registeredAtBoot {
		entry.sealed = true
		return fmt.Errorf("%w: boot clock regressed before launch", contract.ErrClockJumpDetected)
	}
	if err := auth.Grant.CheckStartWindow(nowUTC, bootID, bootElapsed); err != nil {
		entry.sealed = true
		return err
	}

	if err := g.burnLaunchNonce(auth.Nonce); err != nil {
		return err
	}

	entry.consumed = true
	entry.launched = true
	entry.nonce = auth.Nonce
	entry.auth = auth
	entry.onCancel = onCancel
	return nil
}

// burnLaunchNonce permanently consumes nonce so replaying a StartAuthorization
// (even after a simulated crash right before OS spawn) always fails closed.
func (g *OneUseLaunchGate) burnLaunchNonce(nonce string) error {
	g.nonceMu.Lock()
	defer g.nonceMu.Unlock()
	if _, used := g.launchedNonces[nonce]; used {
		return fmt.Errorf("%w: StartAuthorization nonce %q already consumed", contract.ErrLaunchGateSealed, nonce)
	}
	g.launchedNonces[nonce] = struct{}{}
	return nil
}

func (g *OneUseLaunchGate) recordIssuedNonce(nonce string) error {
	g.nonceMu.Lock()
	defer g.nonceMu.Unlock()
	if _, dup := g.issuedNonces[nonce]; dup {
		return fmt.Errorf("%w: duplicate StartAuthorization nonce %q", contract.ErrLaunchGateSealed, nonce)
	}
	g.issuedNonces[nonce] = struct{}{}
	return nil
}

func (g *OneUseLaunchGate) mintNonce(epoch uint64) (string, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("%w: generate start nonce: %v", contract.ErrOwnerUnavailable, err)
	}
	seq := g.nonceSeq.Add(1)
	return "start-nonce-" + strconv.FormatUint(epoch, 10) + "-" + strconv.FormatUint(seq, 10) + "-" + hex.EncodeToString(buf[:]), nil
}

func isDefinitivePreStartRejection(err error) bool {
	return errors.Is(err, contract.ErrStaleAuthority) ||
		errors.Is(err, contract.ErrRebootInvalidated) ||
		errors.Is(err, contract.ErrAuthorityDenied) ||
		errors.Is(err, contract.ErrLaunchGateSealed) ||
		errors.Is(err, contract.ErrPoolCordoned) ||
		errors.Is(err, contract.ErrInvalidGrant) ||
		errors.Is(err, contract.ErrClockJumpDetected)
}
