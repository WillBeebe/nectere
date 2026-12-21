package admission

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/commons"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

// RunLeaseWorker executes one authenticated task-leased worker attempt through
// the full Revision 5 §§4, 6 lifecycle:
//   Submit -> AwaitGrant -> ValidateLeaseWorkerAgainstGrant -> Supervisor.RunManaged
//   (PrepareScope -> AuthorizeStart -> Launch -> ReportScopeState -> SealAndDrain
//    -> CloseHold) -> optional EvidenceSink recording.
func (c *Coordinator) RunLeaseWorker(ctx context.Context, req LeaseWorkerRunRequest) (LeaseWorkerRunResult, error) {
	if err := c.ensureAdmitting(); err != nil {
		return LeaseWorkerRunResult{}, err
	}
	// c.sup's owner is brokerTrackingOwner, which records TerminalReceipts to
	// c.evidence on CloseHold; pass recordReceipt=false so runLeaseWorker never
	// double-records TerminalReceipts while still recording PhaseLatencySamples.
	// Submit through the coordinator so cancellation after commit also
	// withdraws a worker ticket before the grant wait begins.
	return runLeaseWorker(ctx, c, c.sup, c.clock, c.evidence, false, c.registerInFlight, c.unregisterInFlight, req)
}

// CancelExecution atomically seals both the supervisor's OneUseLaunchGate and
// PoolOwner for an owning subscriber's execution key (Revision 5 §4:224).
func (c *Coordinator) CancelExecution(ctx context.Context, auth contract.CallerAuthority, key contract.ExecutionKey, reason contract.ReasonCode) (contract.CancelReceipt, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := auth.Validate(); err != nil {
		return contract.CancelReceipt{}, fmt.Errorf("%w: invalid cancel authority: %v", contract.ErrAuthorityDenied, err)
	}
	if err := key.Validate(); err != nil {
		return contract.CancelReceipt{}, err
	}
	// Delegate authority check to PoolOwner.Cancel BEFORE sealing the local
	// supervisor gate so an unauthorized caller cannot seal another runner's gate!
	rec, err := c.owner.Cancel(ctx, auth, key, reason)
	if err != nil {
		return rec, err
	}
	_, _, _ = c.sup.Gate().CancelOrSeal(ctx, key, contract.TerminationCancelled)
	c.cancelTrackedInFlight(key)
	if rec.State == contract.ExecClosed {
		c.untrackKey(key)
	}
	return rec, nil
}

// CancelExecutionAsOwner performs a pool-owner-authorized cancellation across
// both the launch gate and PoolOwner (verified against CallerPoolOwner).
func (c *Coordinator) CancelExecutionAsOwner(ctx context.Context, key contract.ExecutionKey, reason contract.ReasonCode) (contract.CancelReceipt, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := key.Validate(); err != nil {
		return contract.CancelReceipt{}, err
	}
	// Validate and commit owner cancellation BEFORE sealing the local supervisor
	// gate so invalid key/reason errors never mutate the launch gate.
	rec, err := c.owner.CancelAsOwner(ctx, contract.CallerPoolOwner, key, reason)
	if err != nil {
		return rec, err
	}
	_, _, _ = c.sup.Gate().CancelOrSeal(ctx, key, contract.TerminationRevoked)
	c.cancelTrackedInFlight(key)
	if rec.State == contract.ExecClosed {
		c.untrackKey(key)
	}
	return rec, nil
}

// CleanupAndClose explicitly seals, drains, and settles a post-reservation hold
// through Package G + Package F (for example, to clear a quarantined hold once
// escaped processes exit or to drain a prior-epoch grant).
func (c *Coordinator) CleanupAndClose(ctx context.Context, grant contract.ComputeGrant, termReason contract.TerminationReason) (contract.TerminalReceipt, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if !termReason.Valid() || termReason == contract.TerminationQuarantined {
		termReason = contract.TerminationResultUnknown
	}
	ps := contract.PreparedScope{
		ScopeName:       grant.ScopeName,
		PoolID:          grant.Key.Authority.PoolID,
		PoolIncarnation: grant.Key.Authority.PoolIncarnation,
		BootID:          grant.BootID,
		EnforcementMode: grant.EnforcementMode,
		VerifiedLimits:  grant.GrantedVector.Clone(),
		Grant:           grant,
	}
	_, _, _ = c.sup.Gate().CancelOrSeal(ctx, grant.Key, termReason)
	ev, drainErr := c.sup.SealAndDrain(ctx, ps, termReason)
	closeReq := contract.CloseHoldRequest{
		Caller:            contract.CallerSupervisor,
		Key:               grant.Key,
		OwnerEpoch:        grant.OwnerEpoch,
		ReservationID:     grant.ReservationID,
		FenceToken:        grant.FenceToken,
		TerminationReason: termReason,
		Disposition:       contract.ReasonOK,
		Usage:             contract.ObservedResourceUsage{Known: false},
	}
	if drainErr == nil && ev.ProvesSafeReuse() {
		evCopy := ev
		closeReq.ScopeEvidence = &evCopy
	} else {
		evCopy := ev
		evCopy.ScopeEmpty = false
		closeReq.ScopeEvidence = &evCopy
		closeReq.TerminationReason = contract.TerminationQuarantined
		closeReq.Disposition = contract.ReasonScopeNotEmpty
	}
	rcpt, closeErr := c.sup.CompletePendingClose(ctx, closeReq)
	if drainErr != nil && closeErr == nil {
		return rcpt, drainErr
	}
	return rcpt, closeErr
}

// CompletePendingClose idempotently replays an unacknowledged CloseHoldRequest
// without ever re-launching the underlying execution.
func (c *Coordinator) CompletePendingClose(ctx context.Context, req contract.CloseHoldRequest) (contract.TerminalReceipt, error) {
	return c.sup.CompletePendingClose(ctx, req)
}

// ZeroDepBrokerHooks constructs pure-stdlib BuildBroker integration closures
// backed by real Package F + real Package G CoalescedBrokerAdapter.
//
// resolveAuth maps pure-stdlib BuildBroker request attributes into an
// authenticated CallerAuthority, operator-reviewed ResourceProfile, and
// permitted scope string without leaking internal/turnloop types into
// internal/buildbroker (preserving TestZeroInternalDeps).
func (c *Coordinator) ZeroDepBrokerHooks(
	resolveAuth func(ctx context.Context, cacheKey, workDir, profileID string, argv []string) (contract.CallerAuthority, contract.ResourceProfile, string, error),
	cancelAuth func(ctx context.Context, invocationID string, attempt uint64) (contract.CallerAuthority, error),
) ZeroDepBrokerHooks {
	hooks := buildZeroDepBrokerHooks(c.owner, c.broker, c.CancelExecution, resolveAuth, cancelAuth, c.Close)
	rawRun := hooks.Run
	hooks.Run = func(
		ctx context.Context,
		cacheKey string,
		workDir string,
		argv []string,
		writeDirs []string,
		timeout time.Duration,
		inputSnapshotDigest string,
		profileID string,
	) (bool, bool, string, string, int, string, error) {
		if ctx == nil {
			ctx = context.Background()
		}
		runCtx, runCancel := context.WithCancel(ctx)
		id := c.registerBrokerCancel(runCancel)
		defer func() {
			runCancel()
			c.unregisterBrokerCancel(id)
		}()
		return rawRun(runCtx, cacheKey, workDir, argv, writeDirs, timeout, inputSnapshotDigest, profileID)
	}
	return hooks
}

func (c *Coordinator) registerBrokerCancel(cancel context.CancelFunc) uint64 {
	c.inFlightWG.Add(1)
	c.inFlightMu.Lock()
	c.nextBrokerSeq++
	id := c.nextBrokerSeq
	c.brokerCancels[id] = cancel
	c.inFlightMu.Unlock()
	return id
}

func (c *Coordinator) unregisterBrokerCancel(id uint64) {
	c.inFlightMu.Lock()
	delete(c.brokerCancels, id)
	c.inFlightMu.Unlock()
	c.inFlightWG.Done()
}

func (c *Coordinator) trackKey(key contract.ExecutionKey) {
	ck, err := key.CanonicalKey()
	if err != nil {
		return
	}
	c.inFlightMu.Lock()
	c.trackedKeys[ck] = key
	c.inFlightMu.Unlock()
}

func (c *Coordinator) untrackKey(key contract.ExecutionKey) {
	ck, err := key.CanonicalKey()
	if err != nil {
		return
	}
	c.inFlightMu.Lock()
	delete(c.trackedKeys, ck)
	c.inFlightMu.Unlock()
}

// AdaptBrokerRun exposes Package G's exact ZeroDepBrokerRunRequest/Result
// adapter closure wired directly to this Coordinator's real F+G stack, tracked
// in Coordinator's rollback cancellation and drain set.
func (c *Coordinator) AdaptBrokerRun(
	resolveAuth func(ctx context.Context, req supervisor.ZeroDepBrokerRunRequest) (contract.CallerAuthority, contract.ResourceProfile, string, error),
) func(ctx context.Context, req supervisor.ZeroDepBrokerRunRequest) (supervisor.ZeroDepBrokerRunResult, error) {
	raw := c.broker.AdaptZeroDepBrokerRun(resolveAuth)
	return func(ctx context.Context, req supervisor.ZeroDepBrokerRunRequest) (supervisor.ZeroDepBrokerRunResult, error) {
		if ctx == nil {
			ctx = context.Background()
		}
		runCtx, runCancel := context.WithCancel(ctx)
		id := c.registerBrokerCancel(runCancel)
		defer func() {
			runCancel()
			c.unregisterBrokerCancel(id)
		}()
		return raw(runCtx, req)
	}
}

func (c *Coordinator) registerInFlight(key contract.ExecutionKey, cancel context.CancelFunc) {
	ck, err := key.CanonicalKey()
	if err != nil {
		return
	}
	c.inFlightWG.Add(1)
	c.inFlightMu.Lock()
	c.inFlight[ck] = inFlightRun{key: key, cancel: cancel}
	c.inFlightMu.Unlock()
}

func (c *Coordinator) unregisterInFlight(key contract.ExecutionKey) {
	ck, err := key.CanonicalKey()
	if err != nil {
		return
	}
	c.inFlightMu.Lock()
	delete(c.inFlight, ck)
	c.inFlightMu.Unlock()
	c.inFlightWG.Done()
}

func (c *Coordinator) cancelTrackedInFlight(key contract.ExecutionKey) {
	ck, err := key.CanonicalKey()
	if err != nil {
		return
	}
	c.inFlightMu.Lock()
	r, ok := c.inFlight[ck]
	c.inFlightMu.Unlock()
	if ok && r.cancel != nil {
		r.cancel()
	}
}

// runnerTrackingOwner wraps *commons.LocalClient so RunnerClient tracks every
// UDS-submitted ExecutionKey (via RunLeaseWorker, BrokerAdapter, or Owner().Submit)
// for clean cancellation and draining during Coordinator.Rollback or CancelAll.
type runnerTrackingOwner struct {
	*commons.LocalClient
	rc *RunnerClient
}

func (o *runnerTrackingOwner) Submit(ctx context.Context, req contract.ExecutionRequest) (contract.SubmitReceipt, error) {
	if o.rc != nil {
		o.rc.trackKey(req.Key)
	}
	sub, err := o.LocalClient.Submit(ctx, req)
	if (err != nil || sub.State == contract.ExecClosed) && o.rc != nil {
		o.rc.untrackKey(req.Key)
	}
	return sub, err
}

func (o *runnerTrackingOwner) Cancel(ctx context.Context, auth contract.CallerAuthority, key contract.ExecutionKey, reason contract.ReasonCode) (contract.CancelReceipt, error) {
	rec, err := o.LocalClient.Cancel(ctx, auth, key, reason)
	if err == nil && rec.State == contract.ExecClosed && o.rc != nil {
		o.rc.untrackKey(key)
	}
	return rec, err
}

func (o *runnerTrackingOwner) CloseHold(ctx context.Context, req contract.CloseHoldRequest) (contract.TerminalReceipt, error) {
	rcpt, err := o.LocalClient.CloseHold(ctx, req)
	if err == nil && o.rc != nil {
		o.rc.untrackKey(req.Key)
	}
	return rcpt, err
}

// RunnerClient represents one independent local runner communicating with a
// shared single-owner Coordinator over its private 0600 Unix-domain socket
// (SO_PEERCRED / LOCAL_PEERCRED authenticated).
type RunnerClient struct {
	socketPath   string
	runnerID     string
	owner        *commons.LocalClient
	trackedOwner *runnerTrackingOwner
	sup          *supervisor.Supervisor
	clock        contract.Clock
	broker       *supervisor.CoalescedBrokerAdapter
	profiles     map[string]contract.ResourceProfile
	evidence     contract.EvidenceSink

	inFlightMu    sync.Mutex
	inFlight      map[string]inFlightRun
	trackedKeys   map[string]contract.ExecutionKey
	brokerCancels map[uint64]context.CancelFunc
	nextBrokerSeq uint64
	inFlightWG    sync.WaitGroup
}

// NewRunnerClient binds an independent runner identity to socketPath and the
// trusted local supervisor.
func NewRunnerClient(cfg RunnerClientConfig) (*RunnerClient, error) {
	if strings.TrimSpace(cfg.SocketPath) == "" {
		return nil, fmt.Errorf("%w: SocketPath is required", ErrInvalidConfig)
	}
	if strings.TrimSpace(cfg.RunnerID) == "" {
		return nil, fmt.Errorf("%w: RunnerID is required", ErrInvalidConfig)
	}
	if cfg.Supervisor == nil {
		return nil, fmt.Errorf("%w: Supervisor is required", ErrInvalidConfig)
	}
	if cfg.Clock == nil {
		return nil, fmt.Errorf("%w: Clock is required", ErrInvalidConfig)
	}
	ownerClient := commons.DialLocalClient(cfg.SocketPath, contract.CallerRunner, cfg.RunnerID)
	cache := cfg.Cache
	if cache == nil {
		cache = supervisor.NewMemoryBuildCache()
	}
	rc := &RunnerClient{
		socketPath:    cfg.SocketPath,
		runnerID:      cfg.RunnerID,
		owner:         ownerClient,
		sup:           cfg.Supervisor,
		clock:         cfg.Clock,
		profiles:      maps.Clone(cfg.Profiles),
		evidence:      cfg.Evidence,
		inFlight:      make(map[string]inFlightRun),
		trackedKeys:   make(map[string]contract.ExecutionKey),
		brokerCancels: make(map[uint64]context.CancelFunc),
	}
	rc.trackedOwner = &runnerTrackingOwner{LocalClient: ownerClient, rc: rc}

	brokerAdapter, err := supervisor.NewCoalescedBrokerAdapter(supervisor.BrokerAdapterConfig{
		Owner:      rc.trackedOwner,
		Supervisor: cfg.Supervisor,
		Clock:      cfg.Clock,
		Cache:      cache,
		AwaitGrant: func(waitCtx context.Context, req contract.ExecutionRequest, sub contract.SubmitReceipt) (contract.ComputeGrant, error) {
			return AwaitGrant(waitCtx, rc.trackedOwner, cfg.Supervisor, req, sub)
		},
	})
	if err != nil {
		ownerClient.CloseIdleConnections()
		return nil, err
	}
	rc.broker = brokerAdapter
	registerSocketRunner(cfg.SocketPath, rc)
	return rc, nil
}

// Owner returns the runner's UDS contract.PoolOwner client.
func (r *RunnerClient) Owner() contract.PoolOwner {
	return r.trackedOwner
}

// BrokerAdapter returns this runner's CoalescedBrokerAdapter (isolated per runner).
func (r *RunnerClient) BrokerAdapter() *supervisor.CoalescedBrokerAdapter {
	return r.broker
}

// RunLeaseWorker executes a task-leased worker from this independent runner over
// the shared pool's Unix-domain socket.
func (r *RunnerClient) RunLeaseWorker(ctx context.Context, req LeaseWorkerRunRequest) (LeaseWorkerRunResult, error) {
	return runLeaseWorker(ctx, r.trackedOwner, r.sup, r.clock, r.evidence, true, r.registerInFlight, r.unregisterInFlight, req)
}

// PublishDemand publishes this runner's swarm demand revision over the UDS socket.
func (r *RunnerClient) PublishDemand(ctx context.Context, spec contract.DemandSpec) (contract.DemandRevisionOutcome, error) {
	return r.owner.PublishDemand(ctx, spec)
}

// CancelExecution cancels an execution owned by this runner over the UDS socket.
func (r *RunnerClient) CancelExecution(ctx context.Context, auth contract.CallerAuthority, key contract.ExecutionKey, reason contract.ReasonCode) (contract.CancelReceipt, error) {
	rec, err := r.owner.Cancel(ctx, auth, key, reason)
	if err != nil {
		return rec, err
	}
	_, _, _ = r.sup.Gate().CancelOrSeal(ctx, key, contract.TerminationCancelled)
	r.cancelTrackedInFlight(key)
	if rec.State == contract.ExecClosed {
		r.untrackKey(key)
	}
	return rec, nil
}

// CancelAll cancels all active and queued executions submitted through this
// RunnerClient and seals their launch gates (used by Coordinator.Rollback and
// orderly runner shutdown). Returns the number of active in-flight runs signalled.
func (r *RunnerClient) CancelAll(ctx context.Context, reason contract.ReasonCode) int {
	if ctx == nil {
		ctx = context.Background()
	}
	if reason == "" {
		reason = contract.ReasonPoolCordoned
	}
	r.inFlightMu.Lock()
	activeRuns := make([]inFlightRun, 0, len(r.inFlight))
	for _, run := range r.inFlight {
		activeRuns = append(activeRuns, run)
	}
	trackedKeys := make([]contract.ExecutionKey, 0, len(r.trackedKeys))
	for _, k := range r.trackedKeys {
		trackedKeys = append(trackedKeys, k)
	}
	brokerCancels := make([]context.CancelFunc, 0, len(r.brokerCancels))
	for _, fn := range r.brokerCancels {
		brokerCancels = append(brokerCancels, fn)
	}
	r.inFlightMu.Unlock()

	for _, run := range activeRuns {
		_, _, _ = r.sup.Gate().CancelOrSeal(ctx, run.key, contract.TerminationRevoked)
		_, _ = r.owner.Cancel(ctx, run.key.Authority, run.key, reason)
		if run.cancel != nil {
			run.cancel()
		}
	}
	for _, k := range trackedKeys {
		_, _, _ = r.sup.Gate().CancelOrSeal(ctx, k, contract.TerminationRevoked)
		rec, err := r.owner.Cancel(ctx, k.Authority, k, reason)
		if err == nil && rec.State == contract.ExecClosed {
			r.untrackKey(k)
		}
	}
	for _, fn := range brokerCancels {
		if fn != nil {
			fn()
		}
	}
	return len(activeRuns) + len(brokerCancels)
}

// Status reads the pool status over the UDS socket (read-only).
func (r *RunnerClient) Status(ctx context.Context) (contract.PoolStatusSnapshot, error) {
	return r.owner.Status(ctx)
}

// ZeroDepBrokerHooks constructs pure-stdlib BuildBroker closures scoped to this
// independent runner.
func (r *RunnerClient) ZeroDepBrokerHooks(
	resolveAuth func(ctx context.Context, cacheKey, workDir, profileID string, argv []string) (contract.CallerAuthority, contract.ResourceProfile, string, error),
	cancelAuth func(ctx context.Context, invocationID string, attempt uint64) (contract.CallerAuthority, error),
) ZeroDepBrokerHooks {
	hooks := buildZeroDepBrokerHooks(r.trackedOwner, r.broker, r.CancelExecution, resolveAuth, cancelAuth, func(context.Context) error {
		r.Close()
		return nil
	})
	rawRun := hooks.Run
	hooks.Run = func(
		ctx context.Context,
		cacheKey string,
		workDir string,
		argv []string,
		writeDirs []string,
		timeout time.Duration,
		inputSnapshotDigest string,
		profileID string,
	) (bool, bool, string, string, int, string, error) {
		if ctx == nil {
			ctx = context.Background()
		}
		runCtx, runCancel := context.WithCancel(ctx)
		id := r.registerBrokerCancel(runCancel)
		defer func() {
			runCancel()
			r.unregisterBrokerCancel(id)
		}()
		return rawRun(runCtx, cacheKey, workDir, argv, writeDirs, timeout, inputSnapshotDigest, profileID)
	}
	return hooks
}

func (r *RunnerClient) registerInFlight(key contract.ExecutionKey, cancel context.CancelFunc) {
	ck, err := key.CanonicalKey()
	if err != nil {
		return
	}
	r.inFlightWG.Add(1)
	r.inFlightMu.Lock()
	r.inFlight[ck] = inFlightRun{key: key, cancel: cancel}
	r.trackedKeys[ck] = key
	r.inFlightMu.Unlock()
}

func (r *RunnerClient) unregisterInFlight(key contract.ExecutionKey) {
	ck, err := key.CanonicalKey()
	if err != nil {
		return
	}
	r.inFlightMu.Lock()
	delete(r.inFlight, ck)
	delete(r.trackedKeys, ck)
	r.inFlightMu.Unlock()
	r.inFlightWG.Done()
}

func (r *RunnerClient) cancelTrackedInFlight(key contract.ExecutionKey) {
	ck, err := key.CanonicalKey()
	if err != nil {
		return
	}
	r.inFlightMu.Lock()
	run, ok := r.inFlight[ck]
	r.inFlightMu.Unlock()
	if ok && run.cancel != nil {
		run.cancel()
	}
}

func (r *RunnerClient) trackKey(key contract.ExecutionKey) {
	ck, err := key.CanonicalKey()
	if err != nil {
		return
	}
	r.inFlightMu.Lock()
	r.trackedKeys[ck] = key
	r.inFlightMu.Unlock()
}

func (r *RunnerClient) untrackKey(key contract.ExecutionKey) {
	ck, err := key.CanonicalKey()
	if err != nil {
		return
	}
	r.inFlightMu.Lock()
	delete(r.trackedKeys, ck)
	r.inFlightMu.Unlock()
}

func (r *RunnerClient) registerBrokerCancel(cancel context.CancelFunc) uint64 {
	r.inFlightWG.Add(1)
	r.inFlightMu.Lock()
	r.nextBrokerSeq++
	id := r.nextBrokerSeq
	r.brokerCancels[id] = cancel
	r.inFlightMu.Unlock()
	return id
}

func (r *RunnerClient) unregisterBrokerCancel(id uint64) {
	r.inFlightMu.Lock()
	delete(r.brokerCancels, id)
	r.inFlightMu.Unlock()
	r.inFlightWG.Done()
}

// Close releases idle Unix socket connections held by this runner client and
// detaches it from local rollback notifications.
func (r *RunnerClient) Close() {
	unregisterSocketRunner(r.socketPath, r)
	if r.owner != nil {
		r.owner.CloseIdleConnections()
	}
}

func runLeaseWorker(
	ctx context.Context,
	owner contract.PoolOwner,
	sup *supervisor.Supervisor,
	clk contract.Clock,
	evidence contract.EvidenceSink,
	recordReceipt bool,
	onStart func(contract.ExecutionKey, context.CancelFunc),
	onDone func(contract.ExecutionKey),
	req LeaseWorkerRunRequest,
) (LeaseWorkerRunResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if req.Authority.AuthKind != contract.AuthTaskLease {
		return LeaseWorkerRunResult{}, fmt.Errorf("%w: lease worker requires auth_kind=%q", contract.ErrAuthorityDenied, contract.AuthTaskLease)
	}
	if err := req.Authority.Validate(); err != nil {
		return LeaseWorkerRunResult{}, err
	}
	if err := req.Spec.Validate(); err != nil {
		return LeaseWorkerRunResult{}, fmt.Errorf("%w: %v", contract.ErrInvalidProfile, err)
	}
	ws := req.Workspace
	if ws == "" {
		ws = req.Spec.Workspace
	}
	attempt := req.Attempt
	if attempt == 0 {
		attempt = 1
	}
	invID := strings.TrimSpace(req.InvocationID)
	if invID == "" {
		invID = fmt.Sprintf("lw-%s-%d", req.Authority.TaskID, attempt)
	}
	execKey := contract.ExecutionKey{
		Authority:    req.Authority,
		InvocationID: invID,
		Attempt:      attempt,
	}

	recipeDigest := req.RecipeDigest
	if recipeDigest == "" {
		var err error
		recipeDigest, err = supervisor.DigestRecipe(struct {
			Command      []string `json:"command"`
			WriteDirs    []string `json:"write_dirs"`
			CPUPercent   int      `json:"cpu_percent"`
			MemoryBytes  int64    `json:"memory_bytes"`
			TimeoutSec   int      `json:"timeout_seconds"`
			ProfileID    string   `json:"profile_id"`
		}{
			Command:     req.Spec.Command,
			WriteDirs:   req.Spec.WriteDirs,
			CPUPercent:  req.Spec.CPUPercent,
			MemoryBytes: req.Spec.MemoryBytes,
			TimeoutSec:  req.Spec.TimeoutSeconds,
			ProfileID:   req.Profile.ProfileID,
		})
		if err != nil {
			return LeaseWorkerRunResult{}, err
		}
	}
	inputDigest := req.InputSnapshotDigest
	if inputDigest == "" {
		inputDigest = supervisor.DigestDomainString("nectere/leaseworker-input/v1", req.Spec.Digest(ws))
	}
	permittedScope := strings.TrimSpace(req.PermittedScope)
	if permittedScope == "" {
		permittedScope = ws
	}

	execReq, err := supervisor.NewExecutionRequest(supervisor.ExecutionRequestParams{
		Key:                 execKey,
		Profile:             req.Profile,
		RecipeDigest:        recipeDigest,
		InputSnapshotDigest: inputDigest,
		PermittedScope:      permittedScope,
		PriorityBand:        req.PriorityBand,
		DependencyUnlocking: req.DependencyUnlocking,
		StartWindow:         req.StartWindow,
		Clock:               clk,
	})
	if err != nil {
		return LeaseWorkerRunResult{}, err
	}

	runCtx, runCancel := context.WithCancel(ctx)
	defer runCancel()
	if onStart != nil {
		onStart(execKey, runCancel)
	}
	if onDone != nil {
		defer onDone(execKey)
	}

	submitStart := time.Now()
	subReceipt, err := owner.Submit(runCtx, execReq)
	submitDur := time.Since(submitStart)
	if err != nil {
		return LeaseWorkerRunResult{SubmitLatency: submitDur}, err
	}

	queueStart := time.Now()
	grant, err := AwaitGrant(runCtx, owner, sup, execReq, subReceipt)
	queueDur := time.Since(queueStart)
	if err != nil {
		return LeaseWorkerRunResult{
			SubmitLatency:    submitDur,
			QueueWaitLatency: queueDur,
		}, err
	}

	// Enforce strict non-widening leaseworker limits against ComputeGrant even
	// when a TestDouble WorkloadOverride is used in isolated fixtures.
	if valErr := supervisor.ValidateLeaseWorkerAgainstGrant(req.Spec, ws, grant); valErr != nil {
		// Settle the already-committed grant cleanly so rejected specs never leak capacity.
		// Preserve PendingClose and closeErr on CloseHold failure matching supervisor.RunManaged.
		rcpt, scopeEv, pendingClose, closeErr := settleUnstartedGrant(sup, grant, contract.TerminationNoStart, contract.ReasonImpossibleProfile)
		res := LeaseWorkerRunResult{
			Grant:            grant,
			ScopeEvidence:    scopeEv,
			PendingClose:     pendingClose,
			SubmitLatency:    submitDur,
			QueueWaitLatency: queueDur,
		}
		if closeErr == nil {
			res.TerminalReceipt = &rcpt
			if evidence != nil && recordReceipt {
				_ = evidence.RecordTerminalReceipt(context.Background(), rcpt)
			}
			return res, valErr
		}
		return res, errors.Join(valErr, closeErr)
	}

	workload := supervisor.WorkloadPayload{
		LeaseWorker: &supervisor.LeaseWorkerPayload{
			Spec:      req.Spec,
			Workspace: ws,
		},
	}
	if req.WorkloadOverride != nil {
		workload = *req.WorkloadOverride
	}

	launchStart := time.Now()
	managed, runErr := sup.RunManaged(runCtx, supervisor.ManagedRunRequest{
		Grant:    grant,
		Workload: workload,
	})
	totalRunDur := time.Since(launchStart)

	// If PrepareScope failed before RunManaged's internal pre-start settlement
	// ran (e.g., start window elapsed or controls verification rejected), seal
	// and close the committed hold cleanly so zero capacity leaks, preserving
	// PendingClose and closeErr on settlement failure.
	if runErr != nil && managed.TerminalReceipt == nil && managed.PendingClose == nil {
		rcpt, scopeEv, pendingClose, closeErr := settleUnstartedGrant(sup, grant, contract.TerminationNoStart, contract.ReasonNoChange)
		if managed.ScopeEvidence == nil {
			managed.ScopeEvidence = scopeEv
		}
		if closeErr == nil {
			managed.TerminalReceipt = &rcpt
		} else {
			managed.PendingClose = pendingClose
			runErr = errors.Join(runErr, closeErr)
		}
	}

	res := LeaseWorkerRunResult{
		Grant:            grant,
		Scope:            managed.Scope,
		Authorization:    managed.Authorization,
		Launch:           managed.Launch,
		Output:           managed.Output,
		ScopeEvidence:    managed.ScopeEvidence,
		TerminalReceipt:  managed.TerminalReceipt,
		PendingClose:     managed.PendingClose,
		SubmitLatency:    submitDur,
		QueueWaitLatency: queueDur,
		LaunchLatency:    totalRunDur,
	}

	if evidence != nil {
		sample := contract.PhaseLatencySample{
			DecisionToStart:     submitDur + queueDur,
			StartToUsefulResult: totalRunDur,
		}
		if managed.TerminalReceipt != nil {
			if recordReceipt {
				_ = evidence.RecordTerminalReceipt(context.Background(), *managed.TerminalReceipt)
			}
		} else {
			// RecordTerminalReceipt derives AdmissionLatency and QueueDelay
			// from lifecycle timestamps when present; only populate them here
			// when no terminal receipt was emitted to avoid double-counting.
			sample.AdmissionLatency = submitDur
			sample.QueueDelay = queueDur
		}
		_ = evidence.RecordPhaseLatency(context.Background(), sample)
	}
	return res, runErr
}

func buildZeroDepBrokerHooks(
	owner contract.PoolOwner,
	broker *supervisor.CoalescedBrokerAdapter,
	cancelFn func(ctx context.Context, auth contract.CallerAuthority, key contract.ExecutionKey, reason contract.ReasonCode) (contract.CancelReceipt, error),
	resolveAuth func(ctx context.Context, cacheKey, workDir, profileID string, argv []string) (contract.CallerAuthority, contract.ResourceProfile, string, error),
	cancelAuth func(ctx context.Context, invocationID string, attempt uint64) (contract.CallerAuthority, error),
	closeFn func(ctx context.Context) error,
) ZeroDepBrokerHooks {
	adapted := broker.AdaptZeroDepBrokerRun(func(ctx context.Context, zreq supervisor.ZeroDepBrokerRunRequest) (contract.CallerAuthority, contract.ResourceProfile, string, error) {
		if resolveAuth == nil {
			return contract.CallerAuthority{}, contract.ResourceProfile{}, "", fmt.Errorf("%w: BuildBroker resolveAuth callback is nil", contract.ErrAuthorityDenied)
		}
		return resolveAuth(ctx, zreq.CacheKey, zreq.WorkDir, zreq.ProfileID, zreq.Command)
	})

	return ZeroDepBrokerHooks{
		Run: func(
			ctx context.Context,
			cacheKey string,
			workDir string,
			argv []string,
			writeDirs []string,
			timeout time.Duration,
			inputSnapshotDigest string,
			profileID string,
		) (bool, bool, string, string, int, string, error) {
			res, err := adapted(ctx, supervisor.ZeroDepBrokerRunRequest{
				CacheKey:            cacheKey,
				WorkDir:             workDir,
				Command:             argv,
				WriteDirs:           writeDirs,
				Timeout:             timeout,
				InputSnapshotDigest: inputSnapshotDigest,
				ProfileID:           profileID,
			})
			return res.FromCache, res.Coalesced, res.ReceiptRef, res.Output, res.ExitCode, res.Disposition, err
		},
		Cancel: func(ctx context.Context, invocationID string, attempt uint64, reason string) (bool, bool, error) {
			if cancelAuth == nil {
				return false, false, fmt.Errorf("%w: BuildBroker cancelAuth callback is nil", contract.ErrAuthorityDenied)
			}
			auth, err := cancelAuth(ctx, invocationID, attempt)
			if err != nil {
				return false, false, err
			}
			if attempt == 0 {
				attempt = 1
			}
			key := contract.ExecutionKey{
				Authority:    auth,
				InvocationID: invocationID,
				Attempt:      attempt,
			}
			rc := contract.ReasonCode(reason)
			if rc == "" {
				rc = contract.ReasonSponsorRevoked
			}
			rec, err := cancelFn(ctx, auth, key, rc)
			return rec.GateSealed, rec.WasStarted, err
		},
		RevokeLease:    broker.RevokeSponsorLease,
		RevokeLocalRun: broker.RevokeSponsorLocalRun,
		ReadCapacity: func(ctx context.Context) (int64, int64, bool, error) {
			st, err := owner.Status(ctx)
			if err != nil {
				return 0, 0, true, err
			}
			return st.Capacity.Free.CPUMilli, st.Capacity.Free.MemoryMiB, st.Capacity.Cordoned, nil
		},
		Close: func(ctx context.Context) error {
			if closeFn == nil {
				return nil
			}
			return closeFn(ctx)
		},
	}
}

// IsSponsorRevoked reports whether err indicates BuildBroker sponsor revocation.
func IsSponsorRevoked(err error) bool {
	return errors.Is(err, supervisor.ErrSponsorRevoked)
}

func settleUnstartedGrant(
	sup *supervisor.Supervisor,
	grant contract.ComputeGrant,
	termReason contract.TerminationReason,
	disp contract.ReasonCode,
) (contract.TerminalReceipt, *contract.ScopeEmptyEvidence, *contract.CloseHoldRequest, error) {
	drainCtx, drainCancel := context.WithTimeout(context.Background(), DefaultDrainTimeout)
	defer drainCancel()

	_, _, _ = sup.Gate().CancelOrSeal(drainCtx, grant.Key, termReason)
	ps := contract.PreparedScope{
		ScopeName:       grant.ScopeName,
		PoolID:          grant.Key.Authority.PoolID,
		PoolIncarnation: grant.Key.Authority.PoolIncarnation,
		BootID:          grant.BootID,
		EnforcementMode: grant.EnforcementMode,
		VerifiedLimits:  grant.GrantedVector.Clone(),
		Grant:           grant,
	}
	ev, drainErr := sup.SealAndDrain(drainCtx, ps, termReason)
	evCopy := ev
	closeReq := contract.CloseHoldRequest{
		Caller:            contract.CallerSupervisor,
		Key:               grant.Key,
		OwnerEpoch:        grant.OwnerEpoch,
		ReservationID:     grant.ReservationID,
		FenceToken:        grant.FenceToken,
		TerminationReason: termReason,
		Disposition:       disp,
		Usage:             contract.ObservedResourceUsage{Known: false},
	}
	if drainErr == nil && ev.ProvesSafeReuse() {
		closeReq.ScopeEvidence = &evCopy
	} else {
		evCopy.ScopeEmpty = false
		closeReq.ScopeEvidence = &evCopy
		closeReq.TerminationReason = contract.TerminationQuarantined
		closeReq.Disposition = contract.ReasonScopeNotEmpty
	}
	rcpt, closeErr := sup.CompletePendingClose(drainCtx, closeReq)
	if closeErr != nil {
		reqCopy := closeReq
		return contract.TerminalReceipt{}, &evCopy, &reqCopy, closeErr
	}
	return rcpt, &evCopy, nil, nil
}
