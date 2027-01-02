package runtime

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/elastic"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/revision"
)

// Compile-time check that *Service satisfies Package B's frozen TurnObserver.
var _ contract.TurnObserver = (*Service)(nil)

const (
	defaultMaxRebases = 2
)

type defaultClock struct {
	start  time.Time
	bootID string
}

func newDefaultClock() contract.Clock {
	return defaultClock{
		start:  time.Now(),
		bootID: "local-turnloop-runtime",
	}
}

func (c defaultClock) Now() time.Time             { return time.Now().UTC() }
func (c defaultClock) NowUTC() time.Time          { return time.Now().UTC() }
func (c defaultClock) BootID() string             { return c.bootID }
func (c defaultClock) BootElapsed() time.Duration { return time.Since(c.start) }

type swarmEvalExtras struct {
	graphState      *revision.GraphState
	candidateSplits []contract.SplitSpec
	candidateMerges []contract.MergeSpec
	withinScope     bool
}

// Service is the shared Package I (i_loop) per-turn reasoning service composing
// accepted Package C (cogito), Package D (collective + revision), Package E
// (elastic), and Package H (evidence) behind a serialized one-writer-per-swarm
// lane and a durable SQLite WAL idempotent action outbox.
type Service struct {
	receiptAdvice receiptAdvice

	outbox     *OutboxStore
	state      StateProvider
	actuator   Actuator
	lister     SwarmLister
	poolOwner  contract.PoolOwner
	clock      contract.Clock
	actorRole  contract.MemberRole
	authorizer ActionAuthorizer
	maxRebases int
	faults     *FaultHooks

	// Real composed C / D / E / H modules (zero duplicated decision logic).
	observer          *cogito.Observer
	index             *collective.FrontierIndex
	evaluator         contract.NativeLoopEvaluator
	deliberative      *collective.DeliberativeEvaluator
	cogitamus         *collective.CogitamusEvaluator
	evidence          *evidence.Store
	disableCoalescing bool
	shadow            *WholeTurnShadowRunner
	ownership         OwnershipConfig

	// One serialized writer per swarm; distinct swarms run concurrently.
	writersMu sync.Mutex
	writers   map[string]*sync.Mutex

	// Per-swarm read-only evaluation extras populated under the swarm lock.
	extrasMu       sync.RWMutex
	evalExtras     map[string]swarmEvalExtras
	streamProfiles map[string]cogito.StreamProfileContext

	closedMu sync.RWMutex
	closed   bool

	// Diagnostic counters. ExtraInferenceCalls is structurally invariant at 0.
	// deliberationPasses tracks bounded Propose/Challenge passes strictly
	// separately from staleRebases.
	turnsProcessed       atomic.Uint64
	nonTurnTriggers      atomic.Uint64
	duplicatesSuppressed atomic.Uint64
	deliberationPasses   atomic.Uint64
	staleRebases         atomic.Uint64
	partialFailures      atomic.Uint64
	outboxRecoveries     atomic.Uint64
}

// OpenService opens or resumes the shared Package I runtime service backed by
// cfg.DBPath. It composes the real C, D, E, and H packages and rehydrates
// durable turn observations and settled decisions from SQLite WAL.
func OpenService(ctx context.Context, cfg Config) (*Service, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg.StateProvider == nil {
		return nil, ErrStateProviderMissing
	}
	if cfg.Actuator == nil {
		return nil, ErrActuatorMissing
	}

	outbox, err := OpenOutboxStore(ctx, cfg.DBPath)
	if err != nil {
		return nil, err
	}

	clk := cfg.Clock
	if clk == nil {
		clk = newDefaultClock()
	}
	actorRole := cfg.ActorRole
	if actorRole == "" {
		actorRole = contract.RoleCoordinator
	} else if !actorRole.Valid() {
		_ = outbox.Close()
		return nil, fmt.Errorf("%w: invalid actor_role %q", ErrInvalidConfig, cfg.ActorRole)
	}
	policy := contract.DefaultContentionPolicy()
	if cfg.ContentionPolicy != nil {
		if err := cfg.ContentionPolicy.Validate(); err != nil {
			_ = outbox.Close()
			return nil, fmt.Errorf("%w: invalid contention policy: %v", ErrInvalidConfig, err)
		}
		policy = *cfg.ContentionPolicy
	}
	maxRebases := cfg.MaxRebases
	if maxRebases <= 0 {
		maxRebases = defaultMaxRebases
	}

	lister := cfg.SwarmLister
	if lister == nil {
		if sl, ok := cfg.StateProvider.(SwarmLister); ok {
			lister = sl
		}
	}

	evStore := cfg.Evidence
	if evStore == nil {
		evStore = evidence.NewStore(evidence.Config{Clock: clk})
	}

	svc := &Service{
		outbox:            outbox,
		state:             cfg.StateProvider,
		actuator:          cfg.Actuator,
		lister:            lister,
		poolOwner:         cfg.PoolOwner,
		clock:             clk,
		actorRole:         actorRole,
		authorizer:        cfg.Authorizer,
		maxRebases:        maxRebases,
		faults:            cfg.Faults,
		index:             collective.NewFrontierIndex(),
		evidence:          evStore,
		disableCoalescing: cfg.DisableCoalescing,
		writers:           make(map[string]*sync.Mutex),
		evalExtras:        make(map[string]swarmEvalExtras),
		streamProfiles:    make(map[string]cogito.StreamProfileContext),
	}

	// Compose real Package E (elastic.Arbitrator) unless caller injects one.
	workforceArb := cfg.WorkforceArbitrator
	if workforceArb == nil {
		workforceArb = elastic.NewArbitrator(elastic.Config{})
	}

	// Compose real Package D-graph (revision.Validator) wired to per-swarm live
	// GraphState snapshots read by StateProvider.
	graphVal := cfg.GraphValidator
	if graphVal == nil {
		graphVal = revision.NewValidator(revision.ValidatorConfig{
			GraphProvider: svc.graphStateForSwarm,
		})
	}

	// Compose real Package D-collective (collective.DeliberativeEvaluator wrapping
	// collective.CogitamusEvaluator) wired directly to real FrontierIndex,
	// EligibilityProber, Package E Arbitrator, and Package D-graph Validator.
	// Zero extra external provider calls.
	prober := cfg.EligibilityProber
	if prober == nil {
		if ep, ok := cfg.StateProvider.(contract.EligibilityProber); ok {
			prober = ep
		}
	}
	if cfg.Evaluator != nil {
		svc.evaluator = cfg.Evaluator
		if de, ok := cfg.Evaluator.(*collective.DeliberativeEvaluator); ok {
			svc.deliberative = de
			svc.cogitamus = de.Base()
		} else if ce, ok := cfg.Evaluator.(*collective.CogitamusEvaluator); ok {
			svc.cogitamus = ce
		}
	} else {
		starterBundle := cfg.StarterBundle
		if cfg.StarterEnabled && starterBundle == nil {
			if b, bErr := startermemoria.LoadEmbeddedStarterBundle(); bErr == nil {
				starterBundle = b
			}
		}
		delibPolicy := strings.TrimSpace(cfg.PolicyVersion)
		if delibPolicy == "" {
			delibPolicy = collective.DefaultDeliberativePolicyVersion
		}
		ce := collective.NewCogitamusEvaluator(collective.CogitamusConfig{
			Config: collective.Config{
				ActorRole:           actorRole,
				Clock:               clk,
				PolicyVersion:       delibPolicy,
				ContentionPolicy:    policy,
				WorkforceArbitrator: workforceArb,
				GraphValidator:      graphVal,
				Index:               svc.index,
				DisableCoalescing:   cfg.DisableCoalescing,
				CandidateSplits:     svc.candidateSplitsForSnap,
				CandidateMerges:     svc.candidateMergesForSnap,
			},
			Model:              cfg.InferenceModel,
			MinConfidence:      cfg.MinConfidence,
			InferenceTimeout:   cfg.InferenceTimeout,
			StarterBundle:      starterBundle,
			StarterEnv:         cfg.StarterEnv,
			StarterBlendConfig: cfg.StarterBlendConfig,
			StarterLocalCounts: cfg.StarterLocalCounts,
			StarterEnabled:     cfg.StarterEnabled,
		})
		de := collective.NewDeliberativeEvaluator(collective.DeliberativeConfig{
			Base:                ce,
			Index:               svc.index,
			Prober:              prober,
			Clock:               clk,
			PolicyVersion:       delibPolicy,
			ChallengeDeadline:   cfg.ChallengeDeadline,
			MaxDepth:            cfg.MaxDeliberationDepth,
			DisableDeliberation: cfg.DisableDeliberation,
			ProbeAllWakes:       cfg.ProbeAllWakes,
		})
		svc.evaluator = de
		svc.deliberative = de
		svc.cogitamus = ce
	}

	// Compose real Package C (cogito.Observer + cogito.Evaluator) wired to the
	// durable SQLite WAL CommitStore so deduplication and stream sequence
	// tracking survive process restarts seamlessly.
	cogEval := cfg.CogitoEvaluator
	if cogEval == nil {
		cogEval = cogito.NewEvaluator(cogito.EvaluatorConfig{})
	}
	svc.observer = cogito.NewObserver(cogito.ObserverConfig{
		Clock:           clk,
		Evaluator:       cogEval,
		Coverage:        cfg.Coverage,
		CommitStore:     cogito.CommitStoreFunc(outbox.CommitTurnObservation),
		OnGap:           cfg.OnGap,
		ProfileResolver: svc.profileForStream,
	})

	ownCfg, err := resolveOwnershipConfig(cfg.Ownership, svc.evaluator.PolicyVersion())
	if err != nil {
		_ = outbox.Close()
		return nil, err
	}
	svc.ownership = ownCfg
	if ownCfg.LocalReview != nil && ownCfg.LocalReview.Enabled {
		if _, err := outbox.recordLocalReviewOptInCutover(ctx, clk.NowUTC()); err != nil {
			_ = outbox.Close()
			return nil, err
		}
	}

	if err := svc.rehydrateFromOutbox(ctx); err != nil {
		_ = outbox.Close()
		return nil, err
	}

	if cfg.WholeTurnShadow != nil && cfg.WholeTurnShadow.Enabled {
		runner, err := newWholeTurnShadowRunner(*cfg.WholeTurnShadow, resolveRuntimeShadowBaseConfig(svc))
		if err != nil {
			_ = outbox.Close()
			return nil, err
		}
		svc.shadow = runner
	}

	return svc, nil
}

// Close marks the service closed, stops any opt-in shadow runner without
// blocking on stalled hooks, and closes the durable SQLite WAL store.
func (s *Service) Close() error {
	s.closedMu.Lock()
	if s.closed {
		s.closedMu.Unlock()
		return nil
	}
	s.closed = true
	s.closedMu.Unlock()
	if s.shadow != nil {
		s.shadow.Close()
	}
	return s.outbox.Close()
}

// WholeTurnShadowStats returns current counters for the opt-in N02 runtime
// shadow runner (zero value with Enabled=false when disabled).
func (s *Service) WholeTurnShadowStats() WholeTurnShadowStats {
	return s.shadow.Stats()
}

// DrainWholeTurnShadow waits until all currently queued and in-flight opt-in
// N02 shadow comparisons finish or ctx expires. Returns nil when disabled.
func (s *Service) DrainWholeTurnShadow(ctx context.Context) error {
	return s.shadow.Drain(ctx)
}

// Evidence exposes the composed Package H evidence.Store (which also satisfies
// contract.EvidenceSink for sibling Package I admission wiring).
func (s *Service) Evidence() *evidence.Store {
	return s.evidence
}

// Observer exposes the composed Package C cogito.Observer.
func (s *Service) Observer() *cogito.Observer {
	return s.observer
}

// FrontierIndex exposes the composed Package D incremental FrontierIndex.
func (s *Service) FrontierIndex() *collective.FrontierIndex {
	return s.index
}

// Deliberative exposes the composed Package D adaptive DeliberativeEvaluator,
// or nil if the caller injected a custom non-deliberative evaluator.
func (s *Service) Deliberative() *collective.DeliberativeEvaluator {
	return s.deliberative
}

// Outbox exposes the durable SQLite WAL OutboxStore for inspection.
func (s *Service) Outbox() *OutboxStore {
	return s.outbox
}

// DriverCoverage satisfies contract.TurnObserver and surfaces Package C's
// honest runtime-by-role turn-hook coverage matrix.
func (s *Service) DriverCoverage() []contract.DriverCoverageStatus {
	return s.observer.DriverCoverage()
}

// Stats returns aggregated runtime, Package C cogito, and Package D collective
// + adaptive deliberation counters. ExtraInferenceCalls is structurally
// invariant at 0, and DeliberationPasses is strictly separate from StaleRebases.
func (s *Service) Stats() ServiceStats {
	var colMetrics collective.EvaluatorMetrics
	if s.cogitamus != nil {
		colMetrics = s.cogitamus.Metrics()
	}
	var delibMetrics collective.DeliberationMetrics
	if s.deliberative != nil {
		delibMetrics = s.deliberative.Metrics()
	}
	var shadowStats *WholeTurnShadowStats
	if s.shadow != nil {
		st := s.shadow.Stats()
		shadowStats = &st
	}
	return ServiceStats{
		Observer:             s.observer.Stats(),
		ReceiptAdvice:        s.receiptAdvice.snapshot(),
		Collective:           colMetrics,
		Deliberation:         delibMetrics,
		TurnsProcessed:       s.turnsProcessed.Load(),
		NonTurnTriggers:      s.nonTurnTriggers.Load(),
		DuplicatesSuppressed: s.duplicatesSuppressed.Load(),
		DeliberationPasses:   s.deliberationPasses.Load(),
		StaleRebases:         s.staleRebases.Load(),
		PartialFailures:      s.partialFailures.Load(),
		OutboxRecoveries:     s.outboxRecoveries.Load(),
		ExtraInferenceCalls:  0,
		WholeTurnShadow:      shadowStats,
	}
}

// ObserveTurn implements contract.TurnObserver for seamless wiring with driver
// hooks, wake routers, and i_admit's pool-event bridge.
func (s *Service) ObserveTurn(ctx context.Context, ev contract.TurnEvent) error {
	_, err := s.ObserveTurnWithResult(ctx, ev)
	return err
}

// ObserveTurnWithResult executes one full serialized per-turn (or non-turn
// opportunity) reasoning cycle for ev.SwarmID.
func (s *Service) ObserveTurnWithResult(ctx context.Context, ev contract.TurnEvent) (TurnCycleResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.checkOpen(); err != nil {
		return TurnCycleResult{}, err
	}
	if err := ev.Validate(); err != nil {
		return TurnCycleResult{}, err
	}

	unlock := s.lockSwarm(ev.SwarmID)
	defer unlock()

	if err := s.checkOpen(); err != nil {
		return TurnCycleResult{}, err
	}

	// Step 0 (N03/N04): Enforce immutable execution assignment for the exact
	// trigger tuple (swarm_id, source, event_id) before acknowledging new work.
	assignment, preReadLive, err := s.resolveLocalReviewIntakeLocked(ctx, ev)
	if err != nil {
		return TurnCycleResult{}, err
	}

	// Step 1: Check durable idempotency table FIRST for (swarm, source, event_id).
	if existing, found, err := s.outbox.LookupDecisionByTrigger(ctx, ev.SwarmID, ev.Source, ev.EventID); err != nil {
		return TurnCycleResult{}, err
	} else if found {
		return s.handleExistingTriggerLocked(ctx, ev, existing, assignment)
	}

	// Step 2: Read live trusted state and refresh per-swarm eval extras (including
	// ProfileContext) BEFORE cogito.Observer.ObserveTurn runs so Turn 1 local
	// Cogito evaluation sees the live ProfileContext and never reuses stale data.
	var initialLiveState LiveSwarmState
	if preReadLive != nil {
		initialLiveState = *preReadLive
	} else {
		var rErr error
		initialLiveState, rErr = s.state.ReadSwarmState(ctx, ev.SwarmID)
		if rErr != nil {
			return TurnCycleResult{}, rErr
		}
	}
	s.storeEvalExtras(ev.SwarmID, initialLiveState)

	// Step 3: Run Package C cogito.Observer (strictly local, zero LLM calls).
	obsBefore := s.observer.Stats().DuplicatesSuppressed
	if err := s.observer.ObserveTurn(ctx, ev); err != nil {
		return TurnCycleResult{}, err
	}
	wasObsDup := s.observer.Stats().DuplicatesSuppressed > obsBefore

	committedRec, obsFound, err := s.outbox.LookupTurnObservation(ctx, ev.Source, ev.EventID)
	if err != nil {
		return TurnCycleResult{}, err
	}
	committedEv := ev
	if obsFound {
		committedEv = committedRec.Event
	}

	// Update Package H coverage + turn event counters and Package D FrontierIndex.
	s.evidence.RecordDriverCoverage(s.observer.DriverCoverage())
	if !wasObsDup {
		if _, err := s.evidence.ObserveTurnEvent(ctx, committedEv); err != nil {
			return TurnCycleResult{}, err
		}
		if _, err := s.index.ObserveTurn(committedEv); err != nil {
			return TurnCycleResult{}, err
		}
	}

	// Step 4: Evaluate all 8 dimensions, commit atomically to SQLite WAL outbox,
	// and execute ordered actions with bounded stale-decision rebase.
	res, err := s.evaluateCommitAndDispatchLocked(ctx, committedEv, 0, "", &initialLiveState, &assignment)
	if err != nil {
		return res, err
	}
	if committedEv.Phase.IsNonTurnTrigger() {
		s.nonTurnTriggers.Add(1)
	} else {
		s.turnsProcessed.Add(1)
	}
	return res, nil
}

func (s *Service) resolveTriggerAssignmentLocked(ctx context.Context, ev contract.TurnEvent, logicalParentID string) (ExecutionAssignment, error) {
	if s.ownership.OwnerPath == OwnerPathCandidate && !slices.Contains(s.ownership.AllowedCandidateScopes, ev.SwarmID) {
		return ExecutionAssignment{}, fmt.Errorf("%w: swarm %s is not in AllowedCandidateScopes", ErrOwnershipConflict, ev.SwarmID)
	}
	reqDigest, err := ComputeTriggerRequestDigest(ev)
	if err != nil {
		return ExecutionAssignment{}, err
	}
	req := ExecutionAssignment{
		SwarmID:              ev.SwarmID,
		TriggerSource:        ev.Source,
		TriggerEventID:       ev.EventID,
		RequestDigest:        reqDigest,
		GraphPin:             s.ownership.GraphPin,
		ProfilePin:           s.ownership.ProfilePin,
		OwnerPath:            s.ownership.OwnerPath,
		OwnerEpoch:           s.ownership.OwnerEpoch,
		LogicalParentEventID: logicalParentID,
		CreatedAtUTC:         s.nowUTC(ev.ObservedAt),
	}
	assigned, _, err := s.outbox.EnsureExecutionAssignment(ctx, req)
	return assigned, err
}

func (s *Service) handleExistingTriggerLocked(ctx context.Context, ev contract.TurnEvent, existing CommittedDecision, assignment ExecutionAssignment) (TurnCycleResult, error) {
	latest := existing
	// Scan all possible rebase suffixes 1..maxRebases without stopping on a gap:
	// pre-commit rebases keep the base trigger ID while advancing rebase_count,
	// so a subsequent post-commit rebase writes #rebase:<rebase_count+1>.
	for r := 1; r <= s.maxRebases; r++ {
		nextTrig := rebaseTriggerEventID(ev.EventID, r)
		nextDec, found, err := s.outbox.LookupDecisionByTrigger(ctx, ev.SwarmID, ev.Source, nextTrig)
		if err != nil {
			return TurnCycleResult{}, err
		}
		if !found {
			continue
		}
		if nextDec.RebaseCount >= latest.RebaseCount {
			latest = nextDec
		}
	}

	rows, err := s.outbox.LoadOutboxActions(ctx, latest.DecisionID)
	if err != nil {
		return TurnCycleResult{}, err
	}
	hasIncomplete := false
	for _, row := range rows {
		if !row.Status.IsTerminal() {
			hasIncomplete = true
			break
		}
	}

	// Still pass duplicate event through cogito & evidence so duplicate counters
	// remain honest and strictly bounded with zero extra LLM calls.
	_ = s.observer.ObserveTurn(ctx, ev)
	_, _ = s.evidence.ObserveTurnEvent(ctx, ev)

	// If a crash occurred right after marking a stale decision pending rebase
	// before its rebased decision could commit, finish that rebase while
	// strictly enforcing total RebaseCount < maxRebases.
	if !hasIncomplete && (latest.Status == DecisionStalePendingRebase || latest.Status == DecisionCandidateStalePendingRebase) && latest.RebaseCount < s.maxRebases {
		s.outboxRecoveries.Add(1)
		rebased, err := s.evaluateCommitAndDispatchLocked(ctx, ev, latest.RebaseCount+1, latest.DecisionID, nil, &assignment)
		if err != nil {
			return rebased, err
		}
		rebased.Recovered = true
		rebased.StaleDetected = true
		return rebased, nil
	}

	if !hasIncomplete {
		s.duplicatesSuppressed.Add(1)
		return buildCycleResultFromOutbox(latest, rows, true, false, ev.Phase.IsNonTurnTrigger(), ""), nil
	}

	// Crash occurred after durable visibility commit (or mid-dispatch): finish
	// reconciling the committed outbox idempotently without re-minting decisions.
	s.outboxRecoveries.Add(1)
	for _, r := range rows {
		b, hasB, bErr := s.outbox.LoadLocalReviewBinding(ctx, latest.DecisionID, r.ActionID)
		if bErr != nil {
			return TurnCycleResult{}, bErr
		}
		if hasB && b.State == localReviewBindingBlocked {
			return buildCycleResultFromOutbox(latest, rows, true, true, ev.Phase.IsNonTurnTrigger(), ""), fmt.Errorf("%w: %s", ErrCandidateDutyBlocked, b.BlockedReason)
		}
	}
	cycleRes, err := s.dispatchAndSettleDecisionLocked(ctx, latest, ev, latest.RebaseCount)
	if err != nil {
		return cycleRes, err
	}
	cycleRes.Recovered = true
	return cycleRes, nil
}

func (s *Service) evaluateCommitAndDispatchLocked(
	ctx context.Context,
	ev contract.TurnEvent,
	rebaseIdx int,
	rebasedFromID string,
	preReadLive *LiveSwarmState,
	parentAssign *ExecutionAssignment,
) (TurnCycleResult, error) {
	dbTriggerID := ev.EventID
	if rebaseIdx > 0 {
		dbTriggerID = rebaseTriggerEventID(ev.EventID, rebaseIdx)
	}

	var (
		snap           contract.DecisionSnapshot
		batch          contract.DecisionBatch
		orderedActions []contract.Action
		preRebases     int
	)

	// Bounded pre-commit evaluation + freshness loop.
	for attempt := 0; attempt <= s.maxRebases-rebaseIdx; attempt++ {
		if err := ctx.Err(); err != nil {
			return TurnCycleResult{}, err
		}
		var (
			liveState LiveSwarmState
			err       error
		)
		if attempt == 0 && preReadLive != nil {
			liveState = *preReadLive
		} else {
			liveState, err = s.state.ReadSwarmState(ctx, ev.SwarmID)
			if err != nil {
				return TurnCycleResult{}, err
			}
			s.storeEvalExtras(ev.SwarmID, liveState)
		}

		builtSnap, err := s.buildSnapshotLocked(ev, dbTriggerID, rebaseIdx+attempt, liveState)
		if err != nil {
			return TurnCycleResult{}, err
		}
		var shadowCap *wholeTurnShadowCapture
		if s.shadow != nil {
			shadowCap = s.captureWholeTurnShadowLocked(builtSnap)
		}
		var (
			evaluated contract.DecisionBatch
			evalTrace *collective.InferenceTrace
			detTrace  *collective.EvaluationTrace
		)
		evalStart := time.Now()
		if shadowCap != nil && shadowCap.traceRequested() {
			switch ev := s.evaluator.(type) {
			case *collective.CogitamusEvaluator:
				var tr collective.InferenceTrace
				evaluated, tr, err = ev.EvaluateWithInferenceTrace(ctx, builtSnap)
				if err == nil {
					evalTrace = &tr
					detTrace = &tr.Evaluation
				}
			case *collective.DeterministicEvaluator:
				var tr collective.EvaluationTrace
				evaluated, tr, err = ev.EvaluateWithTrace(ctx, builtSnap)
				if err == nil {
					detTrace = &tr
				}
			default:
				evaluated, err = s.evaluator.Evaluate(ctx, builtSnap)
			}
		} else {
			evaluated, err = s.evaluator.Evaluate(ctx, builtSnap)
		}
		if err != nil {
			return TurnCycleResult{}, err
		}
		evalElapsed := time.Since(evalStart)
		if evaluated.EvaluationLatency == 0 {
			evaluated.EvaluationLatency = evalElapsed
		}
		if err := evaluated.Validate(); err != nil {
			return TurnCycleResult{}, err
		}
		sorted, err := contract.SortActionsForExecution(evaluated.Actions)
		if err != nil {
			return TurnCycleResult{}, err
		}
		evaluated.Actions = sorted
		if s.shadow != nil && shadowCap != nil {
			s.shadow.Enqueue(s.buildWholeTurnShadowJob(shadowCap, evaluated, evalTrace, detTrace))
		}

		// Check live authoritative revisions BEFORE crossing the SQLite WAL
		// visibility boundary so stale snapshots rebase before committing.
		liveRevs, err := s.state.ReadLiveRevisions(ctx, ev.SwarmID)
		if err != nil {
			return TurnCycleResult{}, err
		}
		if staleIDs, staleErr := collective.CheckBatchFreshness(evaluated, liveRevs); staleErr != nil || len(staleIDs) > 0 {
			if attempt < s.maxRebases-rebaseIdx {
				preRebases++
				s.staleRebases.Add(1)
				continue
			}
			return TurnCycleResult{}, fmt.Errorf("%w: pre-commit staleness (%v)", ErrRebaseLimitExceeded, staleErr)
		}

		snap = builtSnap
		batch = evaluated
		orderedActions = sorted
		break
	}

	// Pre-visibility fault hook (zero state visible if this returns an error).
	if s.faults != nil && s.faults.BeforeDecisionCommit != nil {
		if err := s.faults.BeforeDecisionCommit(ctx, snap, batch); err != nil {
			return TurnCycleResult{}, fmt.Errorf("%w: %v", ErrInterruptedPreVisible, err)
		}
	}

	nowUTC := s.nowUTC(ev.ObservedAt)

	var candidateBinding *LocalReviewBinding
	if parentAssign != nil && parentAssign.OwnerPath == OwnerPathCandidate && s.localReviewEnabled() {
		var blockErr error
		candidateBinding, blockErr = s.validateCandidateLocalReviewBatchLocked(ctx, batch.DecisionID, ev.SwarmID, snap, orderedActions, nowUTC)
		if blockErr != nil {
			return s.commitBlockedCandidateDecisionLocked(ctx, ev, dbTriggerID, snap, batch, orderedActions, rebaseIdx+preRebases, rebasedFromID, parentAssign, nowUTC, blockErr)
		}
	}

	var commitAssign *ExecutionAssignment
	if parentAssign != nil {
		ca := *parentAssign
		ca.TriggerEventID = dbTriggerID
		if rebaseIdx > 0 {
			ca.LogicalParentEventID = baseTriggerEventID(ev.EventID)
		}
		ca.CreatedAtUTC = nowUTC
		commitAssign = &ca
	}

	var candidateBindings []LocalReviewBinding
	if candidateBinding != nil {
		candidateBindings = []LocalReviewBinding{*candidateBinding}
	}

	// ---- ATOMIC VISIBILITY COMMIT POINT (SQLite WAL) ----
	committed, created, err := s.outbox.commitDecisionAndOutboxWithBindings(
		ctx,
		ev.Source,
		dbTriggerID,
		snap,
		batch,
		orderedActions,
		rebaseIdx+preRebases,
		rebasedFromID,
		commitAssign,
		candidateBindings,
		nowUTC,
	)
	if err != nil {
		return TurnCycleResult{}, err
	}
	if created && committed.Batch.Deliberation != nil && committed.Batch.Deliberation.Depth > 0 {
		s.deliberationPasses.Add(uint64(committed.Batch.Deliberation.Depth))
	}

	// Post-visibility fault hook (decision & pending outbox rows ARE durable on
	// disk; simulates crash before evidence projection / actuation / reply).
	if created && s.faults != nil && s.faults.AfterDecisionCommit != nil {
		if err := s.faults.AfterDecisionCommit(ctx, committed); err != nil {
			return TurnCycleResult{}, fmt.Errorf("%w: %v", ErrInterruptedPostVisible, err)
		}
	}

	// Project committed decision & latency into Package H evidence.Store.
	if created {
		s.receiptAdvice.observe(committed)
	}
	_ = s.evidence.RecordDecision(ctx, committed.Snapshot, committed.Batch)
	_ = s.evidence.RecordPhaseLatency(ctx, contract.PhaseLatencySample{
		FitToDecision: committed.Batch.EvaluationLatency,
	})
	if dir := committedDirectionOf(committed.Batch.Actions); dir != "" {
		s.index.RecordCommittedDirection(committed.SwarmID, dir, committed.Snapshot)
	}

	if len(committed.Batch.Actions) == 0 {
		return TurnCycleResult{
			SwarmID:        committed.SwarmID,
			TriggerEventID: ev.EventID,
			TriggerPhase:   ev.Phase,
			NonTurnTrigger: ev.Phase.IsNonTurnTrigger(),
			RebaseCount:    rebaseIdx + preRebases,
			DecisionStatus: DecisionSettled,
			Snapshot:       committed.Snapshot,
			Batch:          committed.Batch,
			RebasedFromID:  rebasedFromID,
		}, nil
	}

	res, err := s.dispatchAndSettleDecisionLocked(ctx, committed, ev, rebaseIdx+preRebases)
	if rebasedFromID != "" && res.RebasedFromID == "" {
		res.RebasedFromID = rebasedFromID
	}
	return res, err
}

func (s *Service) buildSnapshotLocked(
	ev contract.TurnEvent,
	triggerEventID string,
	attempt int,
	live LiveSwarmState,
) (contract.DecisionSnapshot, error) {
	rootSwarm := live.RootSwarmID
	if rootSwarm == "" {
		rootSwarm = ev.RootSwarmID
	}
	if rootSwarm == "" {
		rootSwarm = ev.SwarmID
	}
	nowUTC := ev.ObservedAt
	if nowUTC.IsZero() {
		nowUTC = s.clock.NowUTC()
	}
	bootID := s.clock.BootID()
	if strings.TrimSpace(bootID) == "" {
		bootID = "local-turnloop-runtime"
	}
	bootElapsed := ev.BootElapsed
	if bootElapsed < 0 {
		bootElapsed = s.clock.BootElapsed()
	}

	snapID := fmt.Sprintf("snap:%s:%s:a%d", ev.SwarmID, triggerEventID, attempt)
	policyVer := s.evaluator.PolicyVersion()
	if strings.TrimSpace(policyVer) == "" {
		policyVer = collective.DefaultCogitamusPolicyVersion
	}

	makeSeed := func(frontier contract.FrontierSummary) contract.DecisionSnapshot {
		return contract.DecisionSnapshot{
			SchemaVersion:     contract.SchemaVersion,
			VocabularyVersion: contract.VocabularyVersion,
			VocabularyDigest:  contract.VocabularyDigest(),
			SnapshotID:        snapID,
			TriggerEventID:    triggerEventID,
			TriggerPhase:      ev.Phase,
			ObservedAt:        nowUTC,
			BootID:            bootID,
			BootElapsed:       bootElapsed,
			SwarmID:           ev.SwarmID,
			RootSwarmID:       rootSwarm,
			PlanHead:          live.PlanHead,
			TaskGenerations:   maps.Clone(live.TaskGenerations),
			WorkforceRev:      live.WorkforceRev,
			DemandRev:         live.DemandRev,
			PolicyVersion:     policyVer,
			PoolRev:           live.PoolRev,
			CapabilityRev:     live.CapabilityRev,
			QuotaRev:          live.QuotaRev,
			MemoryPin:         live.MemoryPin,
			Workforce:         live.Workforce,
			Frontier:          frontier,
			Pool:              live.Pool,
			Quota:             live.Quota,
			DriverCoverage:    s.observer.DriverCoverage(),
			TrustedSource:     true,
		}
	}

	if live.Frontier != nil {
		frontier := *live.Frontier
		frontier.ReadyTasks = slices.Clone(live.Frontier.ReadyTasks)
		frontier.EligibleReviews = slices.Clone(live.Frontier.EligibleReviews)
		frontier.BlockedTasks = slices.Clone(live.Frontier.BlockedTasks)
		frontier.ActiveLeases = slices.Clone(live.Frontier.ActiveLeases)
		frontier.SplitCandidates = mergeSplitHints(live.Frontier.SplitCandidates, ev.Cogito)

		seedSnap := makeSeed(frontier)
		if err := s.index.SeedFromSnapshot(seedSnap); err != nil {
			return contract.DecisionSnapshot{}, err
		}
		return seedSnap.Clone(), nil
	}

	if live.FrontierDelta != nil {
		delta := fillDeltaRevisions(*live.FrontierDelta, live)
		if _, err := s.index.ApplyDelta(ev.SwarmID, delta); err != nil {
			return contract.DecisionSnapshot{}, err
		}
	} else if stats, exists := s.index.Summary(ev.SwarmID); !exists || stats.LiveRevisions.PlanHead == "" {
		// ObserveTurn may have created an unseeded swarm entry before any frontier
		// snapshot was seeded; seed now so PlanHead and TaskGenerations are retained.
		seedSnap := makeSeed(contract.FrontierSummary{})
		if err := s.index.SeedFromSnapshot(seedSnap); err != nil {
			return contract.DecisionSnapshot{}, err
		}
		return seedSnap.Clone(), nil
	} else {
		revDelta := fillDeltaRevisions(collective.FrontierDelta{}, live)
		if _, err := s.index.ApplyDelta(ev.SwarmID, revDelta); err != nil {
			return contract.DecisionSnapshot{}, err
		}
	}

	built, err := s.index.BuildSnapshot(ev.SwarmID, collective.SnapshotMeta{
		SnapshotID:     snapID,
		TriggerEventID: triggerEventID,
		TriggerPhase:   ev.Phase,
		ObservedAt:     nowUTC,
		BootID:         bootID,
		BootElapsed:    bootElapsed,
		RootSwarmID:    rootSwarm,
		PolicyVersion:  policyVer,
		MemoryPin:      live.MemoryPin,
		Workforce:      live.Workforce,
		Pool:           live.Pool,
		Quota:          live.Quota,
		DriverCoverage: s.observer.DriverCoverage(),
	})
	if err != nil {
		return contract.DecisionSnapshot{}, err
	}
	if len(live.TaskGenerations) > 0 {
		if built.TaskGenerations == nil {
			built.TaskGenerations = make(map[string]uint64, len(live.TaskGenerations))
		}
		for task, gen := range live.TaskGenerations {
			if gen > 0 {
				built.TaskGenerations[task] = gen
			}
		}
		if err := built.Validate(); err != nil {
			return contract.DecisionSnapshot{}, err
		}
	}
	return built, nil
}

func fillDeltaRevisions(delta collective.FrontierDelta, live LiveSwarmState) collective.FrontierDelta {
	if delta.PlanHead == "" && live.PlanHead != "" {
		delta.PlanHead = live.PlanHead
	}
	if delta.WorkforceRev == nil && live.WorkforceRev > 0 {
		v := live.WorkforceRev
		delta.WorkforceRev = &v
	}
	if delta.DemandRev == nil && live.DemandRev > 0 {
		v := live.DemandRev
		delta.DemandRev = &v
	}
	if delta.PoolRev == nil && live.PoolRev > 0 {
		v := live.PoolRev
		delta.PoolRev = &v
	}
	if delta.CapabilityRev == nil && live.CapabilityRev > 0 {
		v := live.CapabilityRev
		delta.CapabilityRev = &v
	}
	if delta.QuotaRev == nil && live.QuotaRev > 0 {
		v := live.QuotaRev
		delta.QuotaRev = &v
	}
	return delta
}

func (s *Service) rehydrateFromOutbox(ctx context.Context) error {
	obsRecs, err := s.outbox.LoadAllTurnObservations(ctx)
	if err != nil {
		return err
	}
	if len(obsRecs) > 0 {
		if err := s.observer.Recover(obsRecs); err != nil {
			return fmt.Errorf("recover cogito observer: %w", err)
		}
		for _, rec := range obsRecs {
			_, _ = s.evidence.ObserveTurnEvent(ctx, rec.Event)
			_, _ = s.index.ObserveTurn(rec.Event)
		}
	}
	s.evidence.RecordDriverCoverage(s.observer.DriverCoverage())

	decs, err := s.outbox.LoadAllDecisions(ctx)
	if err != nil {
		return err
	}
	actionsByDecision, err := s.outbox.LoadAllOutboxActions(ctx)
	if err != nil {
		return err
	}
	for _, dec := range decs {
		_ = s.evidence.RecordDecision(ctx, dec.Snapshot, dec.Batch)
		_ = s.index.SeedFromSnapshot(dec.Snapshot)
		if dir := committedDirectionOf(dec.Batch.Actions); dir != "" {
			s.index.RecordCommittedDirection(dec.SwarmID, dir, dec.Snapshot)
		}
		for _, row := range actionsByDecision[dec.DecisionID] {
			if row.Result != nil {
				_ = s.evidence.RecordActionResult(ctx, *row.Result)
				_ = s.index.ReconcileActionResult(dec.SwarmID, *row.Result)
				s.recordWakeOutcomeInIndex(dec, row.Action, *row.Result)
			}
		}
	}
	return nil
}

func (s *Service) lockSwarm(swarmID string) func() {
	s.writersMu.Lock()
	mu, ok := s.writers[swarmID]
	if !ok {
		mu = &sync.Mutex{}
		s.writers[swarmID] = mu
	}
	s.writersMu.Unlock()

	mu.Lock()
	return mu.Unlock
}

func (s *Service) checkOpen() error {
	s.closedMu.RLock()
	defer s.closedMu.RUnlock()
	if s.closed {
		return ErrServiceClosed
	}
	return nil
}

func (s *Service) nowUTC(fallback time.Time) time.Time {
	if s.clock != nil {
		if t := s.clock.NowUTC(); !t.IsZero() {
			return t.UTC()
		}
	}
	if !fallback.IsZero() {
		return fallback.UTC()
	}
	return time.Now().UTC()
}

func (s *Service) storeEvalExtras(swarmID string, live LiveSwarmState) {
	withinScope := true
	if live.WithinScope != nil {
		withinScope = *live.WithinScope
	}
	var gsCopy *revision.GraphState
	if live.GraphState != nil {
		cp := live.GraphState.Clone()
		gsCopy = &cp
	}
	s.extrasMu.Lock()
	s.evalExtras[swarmID] = swarmEvalExtras{
		graphState:      gsCopy,
		candidateSplits: slices.Clone(live.CandidateSplits),
		candidateMerges: slices.Clone(live.CandidateMerges),
		withinScope:     withinScope,
	}
	if live.ProfileContext != nil {
		s.streamProfiles[swarmID] = cloneStreamProfileContext(*live.ProfileContext)
	} else {
		delete(s.streamProfiles, swarmID)
	}
	s.extrasMu.Unlock()
}

func (s *Service) graphStateForSwarm(swarmID string) (*revision.GraphState, bool) {
	s.extrasMu.RLock()
	defer s.extrasMu.RUnlock()
	ex, ok := s.evalExtras[swarmID]
	if !ok || ex.graphState == nil {
		return nil, false
	}
	cp := ex.graphState.Clone()
	return &cp, true
}

func (s *Service) candidateSplitsForSnap(snap contract.DecisionSnapshot) []contract.SplitSpec {
	s.extrasMu.RLock()
	defer s.extrasMu.RUnlock()
	ex, ok := s.evalExtras[snap.SwarmID]
	if !ok || len(ex.candidateSplits) == 0 {
		return nil
	}
	return slices.Clone(ex.candidateSplits)
}

func (s *Service) candidateMergesForSnap(snap contract.DecisionSnapshot) []contract.MergeSpec {
	s.extrasMu.RLock()
	defer s.extrasMu.RUnlock()
	ex, ok := s.evalExtras[snap.SwarmID]
	if !ok || len(ex.candidateMerges) == 0 {
		return nil
	}
	return slices.Clone(ex.candidateMerges)
}

func (s *Service) profileForStream(stream contract.TurnStreamKey) cogito.StreamProfileContext {
	s.extrasMu.RLock()
	defer s.extrasMu.RUnlock()
	if pc, ok := s.streamProfiles[stream.SwarmID]; ok {
		return cloneStreamProfileContext(pc)
	}
	return cogito.StreamProfileContext{}
}

func cloneStreamProfileContext(pc cogito.StreamProfileContext) cogito.StreamProfileContext {
	out := pc
	out.ActiveVector = pc.ActiveVector.Clone()
	out.AvailableProfiles = slices.Clone(pc.AvailableProfiles)
	if pc.ObservedPeakUsage != nil {
		u := *pc.ObservedPeakUsage
		out.ObservedPeakUsage = &u
	}
	return out
}
