package supervisor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// BuildCacheEntry stores a verified successful build/test result scoped strictly
// to one authenticated runner and permitted scope (no cross-runner sharing in v1).
type BuildCacheEntry struct {
	ReceiptRef string
	Output     string
	ExitCode   int
	StoredAt   time.Time
}

// BuildCache abstracts BuildBroker's cache lookup and write path without
// importing internal/buildbroker.
type BuildCache interface {
	Lookup(ctx context.Context, scopedKey string) (BuildCacheEntry, bool, error)
	Store(ctx context.Context, scopedKey string, entry BuildCacheEntry) error
}

// MemoryBuildCache is a concurrency-safe in-memory BuildCache useful for tests
// and embedded adapters.
type MemoryBuildCache struct {
	mu      sync.RWMutex
	entries map[string]BuildCacheEntry
}

// NewMemoryBuildCache creates an empty in-memory BuildCache.
func NewMemoryBuildCache() *MemoryBuildCache {
	return &MemoryBuildCache{entries: make(map[string]BuildCacheEntry)}
}

func (c *MemoryBuildCache) Lookup(_ context.Context, scopedKey string) (BuildCacheEntry, bool, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	e, ok := c.entries[scopedKey]
	return e, ok, nil
}

func (c *MemoryBuildCache) Store(_ context.Context, scopedKey string, entry BuildCacheEntry) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[scopedKey] = entry
	return nil
}

// GrantAwaiter resolves a ComputeGrant for a submitted ExecutionRequest when
// PoolOwner.Submit returns SubmitPending without an immediate Grant (e.g. via
// PoolOwner.Watch). Package I wires this to F's Watch / ReserveNext pump.
type GrantAwaiter func(ctx context.Context, req contract.ExecutionRequest, receipt contract.SubmitReceipt) (contract.ComputeGrant, error)

// BrokerAdapterConfig configures CoalescedBrokerAdapter.
type BrokerAdapterConfig struct {
	Owner      contract.PoolOwner
	Supervisor *Supervisor
	Clock      contract.Clock
	Cache      BuildCache
	AwaitGrant GrantAwaiter
}

// BrokerRunRequest represents one authenticated BuildBroker execution request.
// Authority MUST be AuthTaskLease or AuthBoundedLocalRun; unauthenticated calls
// fail closed before cache lookup or admission.
type BrokerRunRequest struct {
	Authority           contract.CallerAuthority
	InvocationID        string
	Attempt             uint64
	CacheKey            string
	RecipeDigest        string
	InputSnapshotDigest string
	PermittedScope      string
	Profile             contract.ResourceProfile
	PriorityBand        contract.PriorityBand
	DependencyUnlocking bool
	StartWindow         time.Duration
	Workload            WorkloadPayload
}

// BrokerRunResult summarizes a cache hit, coalesced follower result, or
// supervised sponsor run.
type BrokerRunResult struct {
	FromCache       bool
	Coalesced       bool
	Disposition     contract.ReasonCode
	ReceiptRef      string
	Output          string
	ExitCode        int
	Usage           contract.ObservedResourceUsage
	TerminalReceipt *contract.TerminalReceipt
	Grant           *contract.ComputeGrant
}

type brokerFlight struct {
	flightKey      string
	cacheKey       string
	sponsorAuth    contract.CallerAuthority
	sponsorKey     contract.ExecutionKey
	flightCtx      context.Context
	cancelFlight   context.CancelFunc
	done           chan struct{}

	mu             sync.Mutex
	sponsorRevoked bool
	published      bool
	result         BrokerRunResult
	err            error
}

func (f *brokerFlight) markSponsorRevoked() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.published {
		return false
	}
	f.sponsorRevoked = true
	return true
}

func (f *brokerFlight) isSponsorRevoked() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sponsorRevoked
}

func (f *brokerFlight) tryCommitPublish(res BrokerRunResult) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sponsorRevoked {
		return false
	}
	f.published = true
	f.result = res
	return true
}

// CoalescedBrokerAdapter preserves BuildBroker's cache-hit and single-flight
// coalescing economics while enforcing Revision 5 §4:191 authority semantics:
//  1. Authenticate & validate caller scope first (fail closed).
//  2. Cache hit returns immediately with ZERO pool reservations.
//  3. Single-flight miss charges the initiating sponsor ONCE; compatible
//     followers under the SAME runner + scope hold ZERO extra reservations.
//  4. No cross-runner coalescing or cache sharing in v1.
//  5. Follower cancellation detaches ONLY that follower without stopping the flight.
//  6. Sponsor cancellation or authority revocation STOPS the flight (cancelling
//     owner hold + sealing/draining launch gate), never publishes stale results,
//     and wakes remaining followers with ErrSponsorRevoked / ReasonSponsorRevoked
//     so they may resubmit under their own authority.
type CoalescedBrokerAdapter struct {
	owner      contract.PoolOwner
	supervisor *Supervisor
	clock      contract.Clock
	cache      BuildCache
	awaitGrant GrantAwaiter

	mu      sync.Mutex
	flights map[string]*brokerFlight

	// Telemetry counters for verification and metrics.
	cacheHits         atomic.Int64
	coalescedJoins    atomic.Int64
	sponsorAdmissions atomic.Int64
}

// NewCoalescedBrokerAdapter creates a fail-closed BuildBroker admission adapter.
func NewCoalescedBrokerAdapter(cfg BrokerAdapterConfig) (*CoalescedBrokerAdapter, error) {
	if cfg.Owner == nil {
		return nil, fmt.Errorf("%w: CoalescedBrokerAdapter requires non-nil PoolOwner", contract.ErrInvalidGrant)
	}
	if cfg.Supervisor == nil {
		return nil, fmt.Errorf("%w: CoalescedBrokerAdapter requires non-nil Supervisor", contract.ErrInvalidGrant)
	}
	if cfg.Clock == nil {
		return nil, fmt.Errorf("%w: CoalescedBrokerAdapter requires non-nil Clock", contract.ErrInvalidGrant)
	}
	return &CoalescedBrokerAdapter{
		owner:      cfg.Owner,
		supervisor: cfg.Supervisor,
		clock:      cfg.Clock,
		cache:      cfg.Cache,
		awaitGrant: cfg.AwaitGrant,
		flights:    make(map[string]*brokerFlight),
	}, nil
}

// Stats returns observed cache hits, coalesced follower joins, and sponsor admissions.
func (a *CoalescedBrokerAdapter) Stats() (cacheHits, coalescedJoins, sponsorAdmissions int64) {
	return a.cacheHits.Load(), a.coalescedJoins.Load(), a.sponsorAdmissions.Load()
}

// Run executes req through authenticated cache check -> single-flight coalescing
// -> PoolOwner admission -> Supervisor.RunManaged.
func (a *CoalescedBrokerAdapter) Run(ctx context.Context, req BrokerRunRequest) (BrokerRunResult, error) {
	// Step 1: Authenticate and validate caller scope FIRST.
	if err := a.validateAuthority(req.Authority); err != nil {
		return BrokerRunResult{Disposition: contract.ReasonAuthorityExceeded}, err
	}
	if strings.TrimSpace(req.CacheKey) == "" || strings.TrimSpace(req.PermittedScope) == "" {
		return BrokerRunResult{Disposition: contract.ReasonMissingEvidence},
			fmt.Errorf("%w: build broker request requires cache_key and permitted_scope", contract.ErrInvalidProfile)
	}
	if err := req.Profile.Validate(); err != nil {
		return BrokerRunResult{Disposition: contract.ReasonImpossibleProfile}, err
	}
	profileDigest, err := req.Profile.CanonicalDigest()
	if err != nil {
		return BrokerRunResult{Disposition: contract.ReasonImpossibleProfile}, err
	}
	scopeDigest := DigestDomainString("nectere/permitted-scope/v1", req.PermittedScope)

	// No cross-runner sharing in v1: key binds RunnerID + Pool + Scope + Profile + Recipe + Inputs + CacheKey.
	flightKey := scopedBrokerFlightKey(
		req.Authority.RunnerID,
		req.Authority.PoolID,
		req.Authority.PoolIncarnation,
		scopeDigest,
		profileDigest,
		req.RecipeDigest,
		req.InputSnapshotDigest,
		req.CacheKey,
	)

	// Step 2: Cache hit costs ZERO reservations.
	if a.cache != nil {
		if entry, hit, err := a.cache.Lookup(ctx, flightKey); err == nil && hit {
			a.cacheHits.Add(1)
			return BrokerRunResult{
				FromCache:   true,
				Disposition: contract.ReasonCacheHit,
				ReceiptRef:  entry.ReceiptRef,
				Output:      entry.Output,
				ExitCode:    entry.ExitCode,
			}, nil
		}
	}

	attempt := req.Attempt
	if attempt == 0 {
		attempt = 1
	}
	invID := strings.TrimSpace(req.InvocationID)
	if invID == "" {
		invID = "broker-" + flightKey[:16]
	}
	execKey := contract.ExecutionKey{
		Authority:    req.Authority,
		InvocationID: invID,
		Attempt:      attempt,
	}
	if err := execKey.Validate(); err != nil {
		return BrokerRunResult{Disposition: contract.ReasonAuthorityExceeded}, err
	}

	// Step 3: Single-flight join or sponsor election.
	a.mu.Lock()
	if existing, ok := a.flights[flightKey]; ok && !existing.isSponsorRevoked() {
		a.mu.Unlock()
		a.coalescedJoins.Add(1)
		return a.waitAsFollower(ctx, existing)
	}

	// Sponsor creates a dedicated cancellable flight context independent of any
	// follower context, coupled strictly to the sponsor's authority.
	flightCtx, cancelFlight := context.WithCancel(context.Background())
	fl := &brokerFlight{
		flightKey:    flightKey,
		cacheKey:     flightKey,
		sponsorAuth:  req.Authority,
		sponsorKey:   execKey,
		flightCtx:    flightCtx,
		cancelFlight: cancelFlight,
		done:         make(chan struct{}),
	}
	a.flights[flightKey] = fl
	a.mu.Unlock()

	defer func() {
		a.mu.Lock()
		if a.flights[flightKey] == fl {
			delete(a.flights, flightKey)
		}
		a.mu.Unlock()
		cancelFlight()
		close(fl.done)
	}()

	// Watch sponsor context cancellation so sponsor cancel stops the flight
	// immediately and wakes followers with ErrSponsorRevoked.
	watchStop := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			a.abortFlightForSponsorRevocation(fl, contract.TerminationCancelled)
		case <-watchStop:
		}
	}()
	defer close(watchStop)

	a.sponsorAdmissions.Add(1)
	res, runErr := a.executeAsSponsor(fl, req, execKey, flightKey)
	if fl.isSponsorRevoked() {
		revokedRes := BrokerRunResult{
			Disposition:     contract.ReasonSponsorRevoked,
			TerminalReceipt: res.TerminalReceipt,
			Grant:           res.Grant,
		}
		fl.mu.Lock()
		fl.result = revokedRes
		fl.err = ErrSponsorRevoked
		fl.mu.Unlock()
		return revokedRes, ErrSponsorRevoked
	}
	if runErr != nil {
		fl.mu.Lock()
		fl.result = res
		fl.err = runErr
		fl.mu.Unlock()
		return res, runErr
	}

	// Publish result ONLY if sponsor was not revoked concurrently.
	if !fl.tryCommitPublish(res) {
		revokedRes := BrokerRunResult{
			Disposition:     contract.ReasonSponsorRevoked,
			TerminalReceipt: res.TerminalReceipt,
			Grant:           res.Grant,
		}
		fl.mu.Lock()
		fl.result = revokedRes
		fl.err = ErrSponsorRevoked
		fl.mu.Unlock()
		return revokedRes, ErrSponsorRevoked
	}

	if a.cache != nil && res.ExitCode == 0 && (res.TerminalReceipt == nil ||
		(res.TerminalReceipt.FinalState == contract.ExecClosed && res.TerminalReceipt.TerminationReason == contract.TerminationSucceeded)) {
		_ = a.cache.Store(context.Background(), flightKey, BuildCacheEntry{
			ReceiptRef: res.ReceiptRef,
			Output:     res.Output,
			ExitCode:   res.ExitCode,
			StoredAt:   a.clock.NowUTC(),
		})
	}
	return res, nil
}

// RevokeSponsorLease immediately revokes any active in-flight BuildBroker
// execution sponsored by leaseID, stopping the supervised workload without
// transferring privileges or publishing stale results.
func (a *CoalescedBrokerAdapter) RevokeSponsorLease(leaseID string) int {
	return a.revokeMatching(func(auth contract.CallerAuthority) bool {
		return auth.AuthKind == contract.AuthTaskLease && auth.LeaseID == leaseID
	})
}

// RevokeSponsorLocalRun immediately revokes any active in-flight BuildBroker
// execution sponsored by localRunID.
func (a *CoalescedBrokerAdapter) RevokeSponsorLocalRun(localRunID string) int {
	return a.revokeMatching(func(auth contract.CallerAuthority) bool {
		return auth.AuthKind == contract.AuthBoundedLocalRun && auth.LocalRunID == localRunID
	})
}

func (a *CoalescedBrokerAdapter) revokeMatching(match func(contract.CallerAuthority) bool) int {
	a.mu.Lock()
	var victims []*brokerFlight
	for _, fl := range a.flights {
		if match(fl.sponsorAuth) {
			victims = append(victims, fl)
		}
	}
	a.mu.Unlock()

	for _, fl := range victims {
		a.abortFlightForSponsorRevocation(fl, contract.TerminationRevoked)
	}
	return len(victims)
}

func (a *CoalescedBrokerAdapter) abortFlightForSponsorRevocation(fl *brokerFlight, term contract.TerminationReason) {
	if !fl.markSponsorRevoked() {
		return
	}
	fl.cancelFlight()
	_, _, _ = a.supervisor.Gate().CancelOrSeal(context.Background(), fl.sponsorKey, term)
	_, _ = a.owner.Cancel(context.Background(), fl.sponsorAuth, fl.sponsorKey, contract.ReasonSponsorRevoked)
}

func (a *CoalescedBrokerAdapter) waitAsFollower(ctx context.Context, fl *brokerFlight) (BrokerRunResult, error) {
	select {
	case <-ctx.Done():
		// Follower cancellation ONLY detaches the follower; the flight keeps running.
		return BrokerRunResult{
			Coalesced:   true,
			Disposition: contract.ReasonNoChange,
		}, ctx.Err()
	case <-fl.done:
		fl.mu.Lock()
		revoked := fl.sponsorRevoked
		res := fl.result
		err := fl.err
		fl.mu.Unlock()

		if revoked || errors.Is(err, ErrSponsorRevoked) {
			return BrokerRunResult{
				Coalesced:   true,
				Disposition: contract.ReasonSponsorRevoked,
			}, ErrSponsorRevoked
		}
		if err != nil {
			return BrokerRunResult{
				Coalesced:   true,
				Disposition: res.Disposition,
				ExitCode:    res.ExitCode,
			}, err
		}
		return BrokerRunResult{
			Coalesced:   true,
			Disposition: contract.ReasonCoalescedFollower,
			ReceiptRef:  res.ReceiptRef,
			Output:      res.Output,
			ExitCode:    res.ExitCode,
			Usage:       res.Usage,
		}, nil
	}
}

func (a *CoalescedBrokerAdapter) executeAsSponsor(
	fl *brokerFlight,
	req BrokerRunRequest,
	execKey contract.ExecutionKey,
	flightKey string,
) (BrokerRunResult, error) {
	execReq, err := NewExecutionRequest(ExecutionRequestParams{
		Key:                 execKey,
		Profile:             req.Profile,
		RecipeDigest:        req.RecipeDigest,
		InputSnapshotDigest: req.InputSnapshotDigest,
		PermittedScope:      req.PermittedScope,
		PriorityBand:        req.PriorityBand,
		DependencyUnlocking: req.DependencyUnlocking,
		CacheEligible:       true,
		SingleFlightKey:     flightKey,
		StartWindow:         req.StartWindow,
		Clock:               a.clock,
	})
	if err != nil {
		return BrokerRunResult{Disposition: contract.ReasonImpossibleProfile}, err
	}

	submitReceipt, err := a.owner.Submit(fl.flightCtx, execReq)
	if err != nil {
		return BrokerRunResult{Disposition: contract.ReasonOwnerUnavailable}, err
	}
	if submitReceipt.Status == contract.SubmitDenied {
		return BrokerRunResult{Disposition: submitReceipt.Reason},
			fmt.Errorf("%w: pool owner denied build submission (%s)", contract.ErrAuthorityDenied, submitReceipt.Reason)
	}
	if submitReceipt.Terminal != nil {
		return brokerResultFromExistingTerminal(submitReceipt.Terminal)
	}

	var grant contract.ComputeGrant
	switch {
	case submitReceipt.Grant != nil:
		grant = *submitReceipt.Grant
	case a.awaitGrant != nil:
		grant, err = a.awaitGrant(fl.flightCtx, execReq, submitReceipt)
		if err != nil {
			return BrokerRunResult{Disposition: contract.ReasonWaitingCapacity}, err
		}
	default:
		return BrokerRunResult{Disposition: contract.ReasonWaitingCapacity},
			fmt.Errorf("%w: submit returned pending without immediate grant or AwaitGrant hook", contract.ErrOwnerUnavailable)
	}

	if fl.isSponsorRevoked() {
		// Settle the already-committed grant cleanly so revoked capacity never leaks.
		drainCtx, drainCancel := context.WithTimeout(context.Background(), a.supervisor.drainTimeout)
		defer drainCancel()
		recoveryScope := contract.PreparedScope{
			ScopeName:       grant.ScopeName,
			PoolID:          grant.Key.Authority.PoolID,
			PoolIncarnation: grant.Key.Authority.PoolIncarnation,
			BootID:          grant.BootID,
			EnforcementMode: grant.EnforcementMode,
			VerifiedLimits:  grant.GrantedVector.Clone(),
			Grant:           grant,
		}
		ev, drainErr := a.supervisor.SealAndDrain(drainCtx, recoveryScope, contract.TerminationRevoked)
		closeReq := a.supervisor.buildCloseHoldRequest(grant, contract.LaunchResult{
			Started:           false,
			TerminationReason: contract.TerminationRevoked,
		}, ev, drainErr)
		var termPtr *contract.TerminalReceipt
		if rec, err := a.supervisor.closeHoldWithRetry(drainCtx, closeReq); err == nil {
			termPtr = &rec
		}
		grantCopy := grant
		return BrokerRunResult{
			Disposition:     contract.ReasonSponsorRevoked,
			TerminalReceipt: termPtr,
			Grant:           &grantCopy,
		}, ErrSponsorRevoked
	}

	managed, runErr := a.supervisor.RunManaged(fl.flightCtx, ManagedRunRequest{
		Grant:    grant,
		Workload: req.Workload,
	})
	grantCopy := grant
	out := BrokerRunResult{
		Disposition:     contract.ReasonOK,
		ReceiptRef:      managed.Launch.ExecutionReceiptRef,
		Output:          managed.Output,
		ExitCode:        managed.Launch.ExitCode,
		Usage:           managed.Launch.Usage,
		TerminalReceipt: managed.TerminalReceipt,
		Grant:           &grantCopy,
	}
	if managed.TerminalReceipt != nil {
		out.Disposition = managed.TerminalReceipt.Disposition
	}
	return out, runErr
}

func brokerResultFromExistingTerminal(term *contract.TerminalReceipt) (BrokerRunResult, error) {
	res := BrokerRunResult{
		Disposition:     term.Disposition,
		ReceiptRef:      term.ExecutionReceiptRef,
		Usage:           term.Usage,
		TerminalReceipt: term,
	}
	if term.FinalState == contract.ExecClosed && term.TerminationReason == contract.TerminationSucceeded {
		return res, nil
	}
	res.ExitCode = 1
	switch term.TerminationReason {
	case contract.TerminationTimeout:
		return res, fmt.Errorf("%w: existing execution timed out (receipt=%s)", context.DeadlineExceeded, term.ReceiptID)
	case contract.TerminationRevoked:
		return res, fmt.Errorf("%w: existing execution revoked (receipt=%s)", ErrSponsorRevoked, term.ReceiptID)
	case contract.TerminationCancelled, contract.TerminationNoStart:
		return res, fmt.Errorf("%w: existing execution did not complete (reason=%s receipt=%s)", context.Canceled, term.TerminationReason, term.ReceiptID)
	case contract.TerminationQuarantined:
		return res, fmt.Errorf("%w: existing execution quarantined (receipt=%s)", contract.ErrScopeNotEmpty, term.ReceiptID)
	default:
		if term.FinalState == contract.ExecQuarantined {
			return res, fmt.Errorf("%w: existing execution quarantined (reason=%s receipt=%s)", contract.ErrScopeNotEmpty, term.TerminationReason, term.ReceiptID)
		}
		return res, fmt.Errorf("existing execution ended unsuccessfully: state=%s termination=%s disposition=%s (receipt=%s)",
			term.FinalState, term.TerminationReason, term.Disposition, term.ReceiptID)
	}
}

func (a *CoalescedBrokerAdapter) validateAuthority(auth contract.CallerAuthority) error {
	if err := auth.Validate(); err != nil {
		return err
	}
	if auth.AuthKind == contract.AuthBoundedLocalRun {
		if !a.clock.NowUTC().Before(auth.RunExpiresAt) {
			return fmt.Errorf("%w: bounded_local_run %q expired at %s", contract.ErrStaleAuthority, auth.LocalRunID, auth.RunExpiresAt)
		}
	}
	return nil
}

func scopedBrokerFlightKey(
	runnerID, poolID, poolIncarnation, scopeDigest, profileDigest, recipeDigest, inputDigest, cacheKey string,
) string {
	payload := struct {
		Domain          string `json:"domain"`
		RunnerID        string `json:"runner_id"`
		PoolID          string `json:"pool_id"`
		PoolIncarnation string `json:"pool_incarnation"`
		ScopeDigest     string `json:"scope_digest"`
		ProfileDigest   string `json:"profile_digest"`
		RecipeDigest    string `json:"recipe_digest"`
		InputDigest     string `json:"input_digest"`
		CacheKey        string `json:"cache_key"`
	}{
		Domain:          "nectere/buildbroker-flight/v1",
		RunnerID:        runnerID,
		PoolID:          poolID,
		PoolIncarnation: poolIncarnation,
		ScopeDigest:     scopeDigest,
		ProfileDigest:   profileDigest,
		RecipeDigest:    recipeDigest,
		InputDigest:     inputDigest,
		CacheKey:        cacheKey,
	}
	b, _ := json.Marshal(payload)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// ZeroDepBrokerRunRequest is the pure-stdlib mirror payload that Package I adds
// to internal/buildbroker (preserving buildbroker's TestZeroInternalDeps rule).
// Package I adapts buildbroker's stdlib hook directly into CoalescedBrokerAdapter
// via AdaptZeroDepBrokerRun.
type ZeroDepBrokerRunRequest struct {
	CacheKey            string
	WorkDir             string
	Command             []string
	WriteDirs           []string
	Timeout             time.Duration
	InputSnapshotDigest string
	ProfileID           string
}

// ZeroDepBrokerRunResult is the pure-stdlib mirror result returned to BuildBroker.
type ZeroDepBrokerRunResult struct {
	FromCache   bool
	Coalesced   bool
	ReceiptRef  string
	Output      string
	ExitCode    int
	Disposition string
}

// AdaptZeroDepBrokerRun produces a pure-stdlib callback compatible with
// buildbroker.Config so internal/buildbroker never imports internal/turnloop/*
// (preserving TestZeroInternalDeps) while replacing hostSemaphore with local
// Fabrica Commons supervised admission.
func (a *CoalescedBrokerAdapter) AdaptZeroDepBrokerRun(
	resolveAuth func(ctx context.Context, req ZeroDepBrokerRunRequest) (contract.CallerAuthority, contract.ResourceProfile, string, error),
) func(ctx context.Context, req ZeroDepBrokerRunRequest) (ZeroDepBrokerRunResult, error) {
	return func(ctx context.Context, req ZeroDepBrokerRunRequest) (ZeroDepBrokerRunResult, error) {
		auth, profile, permittedScope, err := resolveAuth(ctx, req)
		if err != nil {
			return ZeroDepBrokerRunResult{Disposition: string(contract.ReasonAuthorityExceeded)}, err
		}
		recipeDigest, err := DigestRecipe(struct {
			Command   []string `json:"command"`
			WriteDirs []string `json:"write_dirs"`
			ProfileID string   `json:"profile_id"`
		}{
			Command:   req.Command,
			WriteDirs: req.WriteDirs,
			ProfileID: profile.ProfileID,
		})
		if err != nil {
			return ZeroDepBrokerRunResult{Disposition: string(contract.ReasonImpossibleProfile)}, err
		}
		res, runErr := a.Run(ctx, BrokerRunRequest{
			Authority:           auth,
			CacheKey:            req.CacheKey,
			RecipeDigest:        recipeDigest,
			InputSnapshotDigest: req.InputSnapshotDigest,
			PermittedScope:      permittedScope,
			Profile:             profile,
			Workload: WorkloadPayload{
				Command: &CommandPayload{
					Workspace: req.WorkDir,
					Command:   req.Command,
					WriteDirs: req.WriteDirs,
					Timeout:   req.Timeout,
				},
			},
		})
		return ZeroDepBrokerRunResult{
			FromCache:   res.FromCache,
			Coalesced:   res.Coalesced,
			ReceiptRef:  res.ReceiptRef,
			Output:      res.Output,
			ExitCode:    res.ExitCode,
			Disposition: string(res.Disposition),
		}, runErr
	}
}
