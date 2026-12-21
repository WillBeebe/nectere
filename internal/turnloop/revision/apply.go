package revision

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nexum/v3/nex"
)

// PlanStore abstracts the signed Nexum GoalStore so Package I can bind
// Nectere's real *nex.GoalStore directly via NewNexumGoalStoreAdapter.
type PlanStore interface {
	View(goalID string) (nex.GoalPlan, error)
	Apply(rev nex.PlanRevision, signature []byte) (string, error)
}

// NexumGoalStoreAdapter adapts *nex.GoalStore directly to PlanStore.
type NexumGoalStoreAdapter struct {
	Store *nex.GoalStore
}

// NewNexumGoalStoreAdapter wraps a real *nex.GoalStore for ApplyBoundary.
func NewNexumGoalStoreAdapter(store *nex.GoalStore) *NexumGoalStoreAdapter {
	return &NexumGoalStoreAdapter{Store: store}
}

func (a *NexumGoalStoreAdapter) View(goalID string) (nex.GoalPlan, error) {
	if a == nil || a.Store == nil {
		return nex.GoalPlan{}, fmt.Errorf("%w: nil GoalStore", ErrCommitRecoveryFailed)
	}
	return a.Store.View(goalID)
}

func (a *NexumGoalStoreAdapter) Apply(rev nex.PlanRevision, signature []byte) (string, error) {
	if a == nil || a.Store == nil {
		return "", fmt.Errorf("%w: nil GoalStore", ErrCommitRecoveryFailed)
	}
	return a.Store.Apply(rev, signature)
}

// PlanSigner signs Nexum PlanRevisions using the authorized planner identity.
type PlanSigner interface {
	Public() (nex.Public, error)
	SignPlanRevision(rev nex.PlanRevision) ([]byte, error)
}

// NexumIdentitySigner signs PlanRevisions with a real nex.Identity under
// nex.PlanSignatureDomain ("coordination-plan/v1").
type NexumIdentitySigner struct {
	id  nex.Identity
	pub nex.Public
}

// NewNexumIdentitySigner builds a PlanSigner from a real nex.Identity.
func NewNexumIdentitySigner(id nex.Identity) (*NexumIdentitySigner, error) {
	pub, err := id.Public()
	if err != nil {
		return nil, fmt.Errorf("derive planner public key: %w", err)
	}
	return &NexumIdentitySigner{id: id, pub: pub}, nil
}

func (s *NexumIdentitySigner) Public() (nex.Public, error) {
	return clonePublic(s.pub), nil
}

func (s *NexumIdentitySigner) SignPlanRevision(rev nex.PlanRevision) ([]byte, error) {
	return nex.Sign(s.id, nex.PlanSignatureDomain, rev), nil
}

// ProjectionStore persists and loads Nectere's local swarm GraphState projection.
// ApplyProjection MUST be idempotent when called repeatedly for the same commit
// during crash recovery.
type ProjectionStore interface {
	LoadGraphState(ctx context.Context, swarmID string) (GraphState, error)
	ApplyProjection(ctx context.Context, commit *PreparedPlanCommit, newPlanHead string) (GraphState, error)
}

// CommitIntentStatus tracks a commit's progress across the visibility point.
type CommitIntentStatus string

const (
	IntentStaged      CommitIntentStatus = "staged"
	IntentPlanVisible CommitIntentStatus = "plan_visible"
	IntentCommitted   CommitIntentStatus = "committed"
	IntentRolledBack  CommitIntentStatus = "rolled_back"
)

// CommitIntent is the durable journal record persisted BEFORE crossing the
// visibility point (nex.GoalStore.Apply).
type CommitIntent struct {
	CommitID       string              `json:"commit_id"`
	SwarmID        string              `json:"swarm_id"`
	GoalID         string              `json:"goal_id"`
	Status         CommitIntentStatus  `json:"status"`
	Commit         *PreparedPlanCommit `json:"commit"`
	CommittedHeads []string            `json:"committed_heads,omitempty"`
	FinalHead      string              `json:"final_head,omitempty"`
	FinalDigest    string              `json:"final_digest,omitempty"`
	CreatedAt      time.Time           `json:"created_at"`
	UpdatedAt      time.Time           `json:"updated_at"`
}

// Clone returns a deep copy of CommitIntent.
func (ci CommitIntent) Clone() CommitIntent {
	out := ci
	out.Commit = ci.Commit.Clone()
	out.CommittedHeads = slices.Clone(ci.CommittedHeads)
	return out
}

// CommitJournal durably persists CommitIntents for crash recovery and
// idempotent CommitID replay.
type CommitJournal interface {
	LoadPending(ctx context.Context, swarmID string) (*CommitIntent, error)
	LoadByCommitID(ctx context.Context, swarmID, commitID string) (*CommitIntent, error)
	SaveIntent(ctx context.Context, intent CommitIntent) error
}

// CommitResult reports the verified post-commit state returned by ApplyBoundary.
type CommitResult struct {
	CommitID                   string            `json:"commit_id"`
	ProposalID                 string            `json:"proposal_id"`
	SwarmID                    string            `json:"swarm_id"`
	GoalID                     string            `json:"goal_id"`
	PreviousPlanHead           string            `json:"previous_plan_head"`
	NewPlanHead                string            `json:"new_plan_head"`
	CommittedChunkHeads        []string          `json:"committed_chunk_heads,omitempty"`
	PostCommitProjectionDigest string            `json:"post_commit_projection_digest"`
	AlreadyApplied             bool              `json:"already_applied,omitempty"`
	Actions                    []contract.Action `json:"actions,omitempty"`
}

// RecoveryOutcome describes how Recover resolved an interrupted CommitIntent.
type RecoveryOutcome string

const (
	RecoveryClean            RecoveryOutcome = "clean"
	RecoveryRolledBack       RecoveryOutcome = "rolled_back"
	RecoveryCommittedForward RecoveryOutcome = "committed_forward"
)

// RecoveryReport summarizes deterministic crash recovery on either side of the
// visibility point.
type RecoveryReport struct {
	SwarmID                   string          `json:"swarm_id"`
	CommitID                  string          `json:"commit_id,omitempty"`
	Outcome                   RecoveryOutcome `json:"outcome"`
	ChunksAlreadyVisible      int             `json:"chunks_already_visible"`
	ChunksResumed             int             `json:"chunks_resumed"`
	ResultingHead             string          `json:"resulting_head"`
	ResultingProjectionDigest string          `json:"resulting_projection_digest"`
}

// VisibilityFaultPoint identifies exact interruption boundaries relative to the
// visibility point (nex.GoalStore.Apply) for deterministic fault-injection testing.
type VisibilityFaultPoint string

const (
	FaultNone                            VisibilityFaultPoint = ""
	FaultBeforeVisibility                VisibilityFaultPoint = "before_visibility"
	FaultBetweenChunks                   VisibilityFaultPoint = "between_chunks"
	FaultAfterVisibilityBeforeProjection VisibilityFaultPoint = "after_visibility_before_projection"
	FaultAfterProjectionBeforeReply      VisibilityFaultPoint = "after_projection_before_reply"
)

// ErrSimulatedInterruption is returned by a FaultInjector to model an abrupt
// crash at a specific side of the visibility point.
var ErrSimulatedInterruption = errors.New("turnloop/revision: simulated crash interruption")

// FaultInjector optionally interrupts CommitCoordinator at a chosen boundary.
type FaultInjector func(point VisibilityFaultPoint, chunkIndex int, commitID string) error

// ApplyBoundary is the exact handoff interface consumed by Package I to commit
// compiled graph revisions into Nectere's signed GoalStore and local projection.
type ApplyBoundary interface {
	Apply(ctx context.Context, prepared *PreparedPlanCommit) (CommitResult, error)
	Recover(ctx context.Context, swarmID string) (*RecoveryReport, error)
}

// CommitCoordinatorConfig configures CommitCoordinator.
type CommitCoordinatorConfig struct {
	PlanStore       PlanStore
	Signer          PlanSigner
	ProjectionStore ProjectionStore
	Journal         CommitJournal
	Now             func() time.Time
	FaultInjector   FaultInjector
}

// CommitCoordinator enforces the visibility-point invariant across signed
// Nexum GoalStore commits and local projection updates:
//
//  1. Single-writer per-swarm serialization + optimistic CAS against live
//     GoalPlan.Head, GraphState revisions, lease generations, and budget.
//  2. Durable CommitIntent staged BEFORE nex.GoalStore.Apply.
//  3. Visibility point at nex.GoalStore.Apply (signed PlanRevision chunks).
//  4. Deterministic idempotent recovery on interruption before or after
//     visibility so recovery always converges to one consistent result.
type CommitCoordinator struct {
	plans  PlanStore
	signer PlanSigner
	proj   ProjectionStore
	jour   CommitJournal
	now    func() time.Time
	fault  FaultInjector

	mu      sync.Mutex
	swarmMu map[string]*sync.Mutex
}

var _ ApplyBoundary = (*CommitCoordinator)(nil)

// NewCommitCoordinator constructs an ApplyBoundary coordinator.
func NewCommitCoordinator(cfg CommitCoordinatorConfig) (*CommitCoordinator, error) {
	if cfg.PlanStore == nil || cfg.Signer == nil || cfg.ProjectionStore == nil || cfg.Journal == nil {
		return nil, fmt.Errorf("%w: CommitCoordinator requires PlanStore, Signer, ProjectionStore, and Journal", ErrInvalidProposal)
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	return &CommitCoordinator{
		plans:   cfg.PlanStore,
		signer:  cfg.Signer,
		proj:    cfg.ProjectionStore,
		jour:    cfg.Journal,
		now:     nowFn,
		fault:   cfg.FaultInjector,
		swarmMu: make(map[string]*sync.Mutex),
	}, nil
}

// SetFaultInjector updates the deterministic fault injector (used by tests to
// clear or switch fault points before running Recover).
func (c *CommitCoordinator) SetFaultInjector(fn FaultInjector) {
	c.mu.Lock()
	c.fault = fn
	c.mu.Unlock()
}

func (c *CommitCoordinator) lockSwarm(swarmID string) func() {
	c.mu.Lock()
	sm := c.swarmMu[swarmID]
	if sm == nil {
		sm = &sync.Mutex{}
		c.swarmMu[swarmID] = sm
	}
	c.mu.Unlock()
	sm.Lock()
	return sm.Unlock
}

func (c *CommitCoordinator) injectFault(point VisibilityFaultPoint, chunkIdx int, commitID string) error {
	c.mu.Lock()
	fn := c.fault
	c.mu.Unlock()
	if fn == nil {
		return nil
	}
	return fn(point, chunkIdx, commitID)
}

// Apply atomically commits a validated, compiled PreparedPlanCommit across the
// signed GoalStore visibility point and local projection store.
func (c *CommitCoordinator) Apply(ctx context.Context, prepared *PreparedPlanCommit) (CommitResult, error) {
	if err := prepared.Validate(); err != nil {
		return CommitResult{}, err
	}
	if !prepared.CanAutoApply() {
		return CommitResult{}, fmt.Errorf("%w: commit %s (%s) has authority_mode=%q actor_role=%q and cannot auto-apply without authorized coordinator approval",
			ErrNotAutoApplicable, prepared.CommitID[:12], prepared.ProposalID, prepared.Authority.Mode, prepared.Actor.Role)
	}

	unlock := c.lockSwarm(prepared.SwarmID)
	defer unlock()

	// 1. Idempotent replay check: if CommitID already committed, return exact
	// prior result without touching GoalStore again.
	if existing, err := c.jour.LoadByCommitID(ctx, prepared.SwarmID, prepared.CommitID); err != nil {
		return CommitResult{}, err
	} else if existing != nil {
		switch existing.Status {
		case IntentCommitted:
			return CommitResult{
				CommitID:                   existing.CommitID,
				ProposalID:                 prepared.ProposalID,
				SwarmID:                    existing.SwarmID,
				GoalID:                     existing.GoalID,
				PreviousPlanHead:           prepared.BasePlanHead,
				NewPlanHead:                existing.FinalHead,
				CommittedChunkHeads:        slices.Clone(existing.CommittedHeads),
				PostCommitProjectionDigest: existing.FinalDigest,
				AlreadyApplied:             true,
				Actions:                    slices.Clone(prepared.Actions),
			}, nil
		case IntentStaged, IntentPlanVisible:
			rep, rErr := c.recoverLocked(ctx, prepared.SwarmID)
			if rErr != nil {
				return CommitResult{}, rErr
			}
			if rep != nil && rep.CommitID == prepared.CommitID && rep.Outcome == RecoveryCommittedForward {
				updated, _ := c.jour.LoadByCommitID(ctx, prepared.SwarmID, prepared.CommitID)
				var heads []string
				if updated != nil {
					heads = slices.Clone(updated.CommittedHeads)
				}
				return CommitResult{
					CommitID:                   prepared.CommitID,
					ProposalID:                 prepared.ProposalID,
					SwarmID:                    prepared.SwarmID,
					GoalID:                     prepared.GoalID,
					PreviousPlanHead:           prepared.BasePlanHead,
					NewPlanHead:                rep.ResultingHead,
					CommittedChunkHeads:        heads,
					PostCommitProjectionDigest: rep.ResultingProjectionDigest,
					AlreadyApplied:             true,
					Actions:                    slices.Clone(prepared.Actions),
				}, nil
			}
		}
	}

	// 2. Reconcile any prior interrupted commit before evaluating preconditions.
	if _, err := c.recoverLocked(ctx, prepared.SwarmID); err != nil {
		return CommitResult{}, err
	}

	// 3. Re-validate live state + live GoalPlan head under single-writer lock.
	liveState, err := c.proj.LoadGraphState(ctx, prepared.SwarmID)
	if err != nil {
		return CommitResult{}, err
	}
	livePlan, err := c.plans.View(prepared.GoalID)
	if err != nil {
		return CommitResult{}, fmt.Errorf("load live GoalPlan %q: %w", prepared.GoalID, err)
	}
	if err := verifyLiveCommitPreconditions(liveState, livePlan, prepared); err != nil {
		return CommitResult{}, err
	}

	// 4. Persist durable staged intent BEFORE crossing the visibility point.
	now := c.now()
	intent := CommitIntent{
		CommitID:  prepared.CommitID,
		SwarmID:   prepared.SwarmID,
		GoalID:    prepared.GoalID,
		Status:    IntentStaged,
		Commit:    prepared.Clone(),
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := c.jour.SaveIntent(ctx, intent); err != nil {
		return CommitResult{}, fmt.Errorf("stage commit intent: %w", err)
	}

	// Fault injection point BEFORE crossing visibility point.
	if err := c.injectFault(FaultBeforeVisibility, 0, prepared.CommitID); err != nil {
		return CommitResult{}, err
	}

	// 5. Cross visibility point: sign and apply topological Nexum PlanRevision chunks.
	pub, err := c.signer.Public()
	if err != nil {
		return CommitResult{}, fmt.Errorf("resolve planner public key: %w", err)
	}
	plannerID := pub.ID()
	curHead := prepared.BasePlanHead
	committedHeads := make([]string, 0, len(prepared.RevisionChunks))

	for i, chunk := range prepared.RevisionChunks {
		rev := nex.PlanRevision{
			GoalID:    prepared.GoalID,
			Head:      curHead,
			Planner:   plannerID,
			RequestID: chunk.RequestID,
			Tasks:     chunk.Specs,
		}
		sig, sErr := c.signer.SignPlanRevision(rev)
		if sErr != nil {
			return CommitResult{}, fmt.Errorf("sign plan revision chunk %d (%s): %w", i, chunk.RequestID, sErr)
		}
		newHead, aErr := c.plans.Apply(rev, sig)
		if aErr != nil {
			if errors.Is(aErr, nex.ErrPlanHead) {
				// Clean rollback of staged intent if chunk 0 lost an external race.
				if i == 0 {
					intent.Status = IntentRolledBack
					intent.UpdatedAt = c.now()
					_ = c.jour.SaveIntent(ctx, intent)
				}
				return CommitResult{}, fmt.Errorf("%w: GoalStore.Apply(%s): %v", ErrConflictingWriter, chunk.RequestID, aErr)
			}
			return CommitResult{}, fmt.Errorf("GoalStore.Apply(%s): %w", chunk.RequestID, aErr)
		}
		curHead = newHead
		committedHeads = append(committedHeads, newHead)
		intent.Status = IntentPlanVisible
		intent.CommittedHeads = slices.Clone(committedHeads)
		intent.FinalHead = curHead
		intent.UpdatedAt = c.now()
		if err := c.jour.SaveIntent(ctx, intent); err != nil {
			return CommitResult{}, fmt.Errorf("record visible chunk %d: %w", i, err)
		}
		if i+1 < len(prepared.RevisionChunks) {
			if err := c.injectFault(FaultBetweenChunks, i, prepared.CommitID); err != nil {
				return CommitResult{}, err
			}
		}
	}

	// Fault injection point AFTER signed plan visibility, BEFORE local projection.
	if err := c.injectFault(FaultAfterVisibilityBeforeProjection, len(prepared.RevisionChunks), prepared.CommitID); err != nil {
		return CommitResult{}, err
	}

	// 6. Install local projection and verify convergence against compiled digest.
	postState, err := c.proj.ApplyProjection(ctx, prepared, curHead)
	if err != nil {
		return CommitResult{}, fmt.Errorf("install local projection: %w", err)
	}
	postDigest, err := postState.ProjectionDigest()
	if err != nil {
		return CommitResult{}, err
	}
	if postDigest != prepared.ExpectedPostCommitProjectionDigest {
		return CommitResult{}, fmt.Errorf("%w: post-commit projection digest %s != expected %s",
			ErrCommitRecoveryFailed, postDigest, prepared.ExpectedPostCommitProjectionDigest)
	}
	if postState.PlanHead != curHead {
		return CommitResult{}, fmt.Errorf("%w: post-commit projection head %q != committed head %q",
			ErrCommitRecoveryFailed, postState.PlanHead, curHead)
	}

	// Fault injection point AFTER projection installed, BEFORE journal finalize / caller reply.
	if err := c.injectFault(FaultAfterProjectionBeforeReply, len(prepared.RevisionChunks), prepared.CommitID); err != nil {
		return CommitResult{}, err
	}

	// 7. Seal journal record committed.
	intent.Status = IntentCommitted
	intent.FinalHead = curHead
	intent.FinalDigest = postDigest
	intent.UpdatedAt = c.now()
	if err := c.jour.SaveIntent(ctx, intent); err != nil {
		return CommitResult{}, fmt.Errorf("seal committed intent: %w", err)
	}

	return CommitResult{
		CommitID:                   prepared.CommitID,
		ProposalID:                 prepared.ProposalID,
		SwarmID:                    prepared.SwarmID,
		GoalID:                     prepared.GoalID,
		PreviousPlanHead:           prepared.BasePlanHead,
		NewPlanHead:                curHead,
		CommittedChunkHeads:        committedHeads,
		PostCommitProjectionDigest: postDigest,
		AlreadyApplied:             false,
		Actions:                    slices.Clone(prepared.Actions),
	}, nil
}

// Recover resolves any interrupted CommitIntent for swarmID by checking the
// authoritative signed GoalPlan against the journaled intent:
//   - Before visibility (0 chunks anchored): cleanly rolls back staged intent.
//   - After visibility (>=1 chunks anchored): completes any remaining chunks
//     and installs the idempotent local projection, converging to one result.
func (c *CommitCoordinator) Recover(ctx context.Context, swarmID string) (*RecoveryReport, error) {
	unlock := c.lockSwarm(swarmID)
	defer unlock()
	return c.recoverLocked(ctx, swarmID)
}

func (c *CommitCoordinator) recoverLocked(ctx context.Context, swarmID string) (*RecoveryReport, error) {
	pending, err := c.jour.LoadPending(ctx, swarmID)
	if err != nil {
		return nil, err
	}
	if pending == nil {
		liveState, lErr := c.proj.LoadGraphState(ctx, swarmID)
		if lErr != nil {
			return &RecoveryReport{SwarmID: swarmID, Outcome: RecoveryClean}, nil
		}
		dig, _ := liveState.ProjectionDigest()
		return &RecoveryReport{
			SwarmID:                   swarmID,
			Outcome:                   RecoveryClean,
			ResultingHead:             liveState.PlanHead,
			ResultingProjectionDigest: dig,
		}, nil
	}

	commit := pending.Commit
	if commit == nil {
		return nil, fmt.Errorf("%w: pending intent %q missing PreparedPlanCommit payload", ErrCommitRecoveryFailed, pending.CommitID)
	}
	livePlan, err := c.plans.View(commit.GoalID)
	if err != nil {
		return nil, fmt.Errorf("%w: inspect GoalPlan during recovery: %v", ErrCommitRecoveryFailed, err)
	}
	liveState, err := c.proj.LoadGraphState(ctx, swarmID)
	if err != nil {
		return nil, fmt.Errorf("%w: load projection during recovery: %v", ErrCommitRecoveryFailed, err)
	}
	liveDigest, err := liveState.ProjectionDigest()
	if err != nil {
		return nil, err
	}

	// Special case: 0-chunk consolidation (no PlanRevision chunks; visibility is projection).
	if len(commit.RevisionChunks) == 0 {
		if liveDigest == commit.ExpectedPostCommitProjectionDigest {
			pending.Status = IntentCommitted
			pending.FinalHead = liveState.PlanHead
			pending.FinalDigest = liveDigest
			pending.UpdatedAt = c.now()
			if err := c.jour.SaveIntent(ctx, *pending); err != nil {
				return nil, err
			}
			return &RecoveryReport{
				SwarmID:                   swarmID,
				CommitID:                  commit.CommitID,
				Outcome:                   RecoveryCommittedForward,
				ResultingHead:             liveState.PlanHead,
				ResultingProjectionDigest: liveDigest,
			}, nil
		}
		pending.Status = IntentRolledBack
		pending.UpdatedAt = c.now()
		if err := c.jour.SaveIntent(ctx, *pending); err != nil {
			return nil, err
		}
		return &RecoveryReport{
			SwarmID:                   swarmID,
			CommitID:                  commit.CommitID,
			Outcome:                   RecoveryRolledBack,
			ResultingHead:             liveState.PlanHead,
			ResultingProjectionDigest: liveDigest,
		}, nil
	}

	// Determine how many contiguous chunks are already anchored in GoalPlan.
	anchoredHeads := inspectAnchoredChunkHeads(livePlan, commit.RevisionChunks)
	visibleCount := len(anchoredHeads)

	if visibleCount == 0 {
		// Interrupted BEFORE visibility point -> clean rollback to pre-commit state.
		if liveDigest != commit.PreCommitProjectionDigest {
			return nil, fmt.Errorf("%w: pre-visibility rollback mismatch: projection digest %s != pre-commit %s",
				ErrCommitRecoveryFailed, liveDigest, commit.PreCommitProjectionDigest)
		}
		pending.Status = IntentRolledBack
		pending.UpdatedAt = c.now()
		if err := c.jour.SaveIntent(ctx, *pending); err != nil {
			return nil, err
		}
		return &RecoveryReport{
			SwarmID:                   swarmID,
			CommitID:                  commit.CommitID,
			Outcome:                   RecoveryRolledBack,
			ChunksAlreadyVisible:      0,
			ChunksResumed:             0,
			ResultingHead:             livePlan.Head,
			ResultingProjectionDigest: liveDigest,
		}, nil
	}

	// Interrupted AFTER visibility point -> finish remaining chunks and reconcile projection forward.
	pub, err := c.signer.Public()
	if err != nil {
		return nil, fmt.Errorf("%w: resolve planner public key during recovery: %v", ErrCommitRecoveryFailed, err)
	}
	plannerID := pub.ID()
	curHead := anchoredHeads[visibleCount-1]
	allHeads := slices.Clone(anchoredHeads)
	resumed := 0

	for i := visibleCount; i < len(commit.RevisionChunks); i++ {
		chunk := commit.RevisionChunks[i]
		rev := nex.PlanRevision{
			GoalID:    commit.GoalID,
			Head:      curHead,
			Planner:   plannerID,
			RequestID: chunk.RequestID,
			Tasks:     chunk.Specs,
		}
		sig, sErr := c.signer.SignPlanRevision(rev)
		if sErr != nil {
			return nil, fmt.Errorf("%w: sign resumed chunk %d: %v", ErrCommitRecoveryFailed, i, sErr)
		}
		newHead, aErr := c.plans.Apply(rev, sig)
		if aErr != nil {
			return nil, fmt.Errorf("%w: resume GoalStore.Apply(%s): %v", ErrCommitRecoveryFailed, chunk.RequestID, aErr)
		}
		curHead = newHead
		allHeads = append(allHeads, newHead)
		resumed++
	}

	// Install projection idempotently (if not already converged).
	finalState := liveState
	if liveDigest != commit.ExpectedPostCommitProjectionDigest || liveState.PlanHead != curHead {
		finalState, err = c.proj.ApplyProjection(ctx, commit, curHead)
		if err != nil {
			return nil, fmt.Errorf("%w: replay projection during recovery: %v", ErrCommitRecoveryFailed, err)
		}
	}
	finalDigest, err := finalState.ProjectionDigest()
	if err != nil {
		return nil, err
	}
	if finalDigest != commit.ExpectedPostCommitProjectionDigest || finalState.PlanHead != curHead {
		return nil, fmt.Errorf("%w: post-recovery state mismatch (digest=%s want=%s head=%s want=%s)",
			ErrCommitRecoveryFailed, finalDigest, commit.ExpectedPostCommitProjectionDigest, finalState.PlanHead, curHead)
	}

	pending.Status = IntentCommitted
	pending.CommittedHeads = allHeads
	pending.FinalHead = curHead
	pending.FinalDigest = finalDigest
	pending.UpdatedAt = c.now()
	if err := c.jour.SaveIntent(ctx, *pending); err != nil {
		return nil, err
	}

	return &RecoveryReport{
		SwarmID:                   swarmID,
		CommitID:                  commit.CommitID,
		Outcome:                   RecoveryCommittedForward,
		ChunksAlreadyVisible:      visibleCount,
		ChunksResumed:             resumed,
		ResultingHead:             curHead,
		ResultingProjectionDigest: finalDigest,
	}, nil
}

func verifyLiveCommitPreconditions(liveState GraphState, livePlan nex.GoalPlan, prepared *PreparedPlanCommit) error {
	if livePlan.Head != prepared.BasePlanHead {
		return fmt.Errorf("%w: live GoalPlan head %q != expected %q", ErrConflictingWriter, livePlan.Head, prepared.BasePlanHead)
	}
	if liveState.PlanHead != prepared.BasePlanHead {
		return fmt.Errorf("%w: live GraphState head %q != expected %q", ErrConflictingWriter, liveState.PlanHead, prepared.BasePlanHead)
	}
	if liveState.PlanHeight != prepared.BasePlanHeight {
		return fmt.Errorf("%w: live plan_height %d != expected %d", ErrConflictingWriter, liveState.PlanHeight, prepared.BasePlanHeight)
	}
	if liveState.SteeringEpoch != prepared.BaseSteeringEpoch {
		return fmt.Errorf("%w: live steering_epoch %d != expected %d", ErrConflictingWriter, liveState.SteeringEpoch, prepared.BaseSteeringEpoch)
	}
	if prepared.ExpectedWorkforceRev > 0 && liveState.WorkforceRev != prepared.ExpectedWorkforceRev {
		return fmt.Errorf("%w: live workforce_rev %d != expected %d", contract.ErrStaleWorkforceRevision, liveState.WorkforceRev, prepared.ExpectedWorkforceRev)
	}
	if prepared.ExpectedDemandRev > 0 && liveState.DemandRev != prepared.ExpectedDemandRev {
		return fmt.Errorf("%w: live demand_rev %d != expected %d", contract.ErrStaleDemandRevision, liveState.DemandRev, prepared.ExpectedDemandRev)
	}
	if prepared.ExpectedPoolRev > 0 && liveState.PoolRev != prepared.ExpectedPoolRev {
		return fmt.Errorf("%w: live pool_rev %d != expected %d", contract.ErrStalePoolRevision, liveState.PoolRev, prepared.ExpectedPoolRev)
	}
	for taskName, expGen := range prepared.ExpectedTaskGenerations {
		t, ok := liveState.Tasks[taskName]
		if !ok || t == nil {
			return fmt.Errorf("%w: task %q missing at apply time", ErrStaleGeneration, taskName)
		}
		if t.Generation != expGen {
			return fmt.Errorf("%w: task %q live generation %d != expected %d", ErrStaleGeneration, taskName, t.Generation, expGen)
		}
	}
	for _, sup := range prepared.SupersededTasks {
		t, ok := liveState.Tasks[sup.TaskName]
		if !ok || t == nil {
			return fmt.Errorf("%w: superseded task %q missing at apply time", ErrConflictingWriter, sup.TaskName)
		}
		if err := validateTaskEditable(t, "superseded task"); err != nil {
			return err
		}
	}
	for _, rw := range prepared.RewiredDownstream {
		t, ok := liveState.Tasks[rw.TaskName]
		if !ok || t == nil {
			return fmt.Errorf("%w: downstream rewired task %q missing at apply time", ErrConflictingWriter, rw.TaskName)
		}
		if err := validateTaskEditable(t, "downstream rewired task"); err != nil {
			return err
		}
	}
	if _, dup := liveState.Budget.ChargedActionIDs[prepared.ProposalID]; dup {
		return fmt.Errorf("%w: proposal %q already charged at apply time", ErrDuplicatedCharge, prepared.ProposalID)
	}
	for _, bc := range prepared.BudgetCharges {
		if _, dup := liveState.Budget.ChargedActionIDs[bc.ProposalID]; dup {
			return fmt.Errorf("%w: embedded proposal %q already charged at apply time", ErrDuplicatedCharge, bc.ProposalID)
		}
	}
	if liveState.Budget.TotalUnits > 0 && prepared.BudgetDeltaUnits > liveState.Budget.RemainingUnits() && prepared.Actor.Approval == nil {
		return fmt.Errorf("%w: remaining budget %d insufficient for delta %d at apply time",
			ErrBudgetExceeded, liveState.Budget.RemainingUnits(), prepared.BudgetDeltaUnits)
	}
	liveDigest, err := liveState.ProjectionDigest()
	if err != nil {
		return err
	}
	if liveDigest != prepared.PreCommitProjectionDigest {
		return fmt.Errorf("%w: live projection digest changed before apply (concurrent state drift)", ErrConflictingWriter)
	}
	return nil
}

func inspectAnchoredChunkHeads(plan nex.GoalPlan, chunks []NexumRevisionChunk) []string {
	byReq := make(map[string]string, len(plan.Revisions))
	for _, signed := range plan.Revisions {
		byReq[signed.Revision.RequestID] = signed.Head()
	}
	heads := make([]string, 0, len(chunks))
	for _, ch := range chunks {
		h, ok := byReq[ch.RequestID]
		if !ok {
			break
		}
		heads = append(heads, h)
	}
	return heads
}

// ApplyProjectionToGraphState is the pure, idempotent state reducer that
// transforms a pre-commit GraphState into the exact post-commit GraphState
// matching PreparedPlanCommit. Package I can invoke this directly or cross-
// check Nectere's SQLite aggregate projection against it.
func ApplyProjectionToGraphState(base GraphState, commit *PreparedPlanCommit, newPlanHead string) (GraphState, error) {
	if commit == nil {
		return GraphState{}, fmt.Errorf("%w: nil commit", ErrInvalidProposal)
	}
	// Idempotency check: if already converged to this commit, return as-is with updated head.
	baseDig, err := base.ProjectionDigest()
	if err != nil {
		return GraphState{}, err
	}
	if baseDig == commit.ExpectedPostCommitProjectionDigest {
		out := base.Clone()
		out.PlanHead = newPlanHead
		return out, nil
	}

	out := base.Clone()
	if out.Tasks == nil {
		out.Tasks = make(map[string]*TaskNode)
	}

	for _, sup := range commit.SupersededTasks {
		if t := out.Tasks[sup.TaskName]; t != nil {
			t.Status = StatusSuperseded
			t.SupersededBy = slices.Clone(sup.SupersededBy)
			t.SupersededReason = sup.Reason
		}
	}

	for _, nt := range commit.NewTasks {
		out.Tasks[nt.Name] = nt.Clone()
		if !slices.Contains(out.TaskOrder, nt.Name) {
			out.TaskOrder = append(out.TaskOrder, nt.Name)
		}
	}

	for _, rw := range commit.RewiredDownstream {
		if t := out.Tasks[rw.TaskName]; t != nil {
			t.Deps = slices.Clone(rw.NewDeps)
			if rw.PlanRegistered {
				if rw.PriorTaskID != "" && !slices.Contains(t.PriorTaskIDs, rw.PriorTaskID) {
					t.PriorTaskIDs = append(t.PriorTaskIDs, rw.PriorTaskID)
				}
				t.TaskID = rw.NewTaskID
				t.SpecRevision = rw.NewSpecRevision
			}
			t.Status = initialTaskStatus(t.Deps, t.GateDeps, out.Tasks)
		}
	}

	applyConsolidationSideEffects(&out, commit.PreservedArtifacts, commit.Handoffs, commit.SpeculativeDrains, commit.Retirements, commit.TargetSlotsAfter)

	for _, act := range commit.Actions {
		if act.Params.Speculation != nil {
			if out.ActiveSpeculations == nil {
				out.ActiveSpeculations = make(map[string]contract.SpeculationSpec)
			}
			out.ActiveSpeculations[act.Params.Speculation.GroupID] = *act.Params.Speculation
		}
	}

	out.PlanHeight = commit.ExpectedPostCommitHeight
	out.PlanHead = newPlanHead
	applyBudgetCharges(&out.Budget, commit.ProposalID, commit.BudgetDeltaUnits, commit.BudgetCharges)
	return out, nil
}

// InMemoryProjectionStore is a thread-safe ProjectionStore reference
// implementation for Package I integration and crash-recovery tests.
type InMemoryProjectionStore struct {
	mu     sync.RWMutex
	states map[string]GraphState
}

// NewInMemoryProjectionStore seeds an in-memory projection store.
func NewInMemoryProjectionStore(initial ...GraphState) *InMemoryProjectionStore {
	s := &InMemoryProjectionStore{
		states: make(map[string]GraphState, len(initial)),
	}
	for _, gs := range initial {
		s.states[gs.SwarmID] = gs.Clone()
	}
	return s
}

func (s *InMemoryProjectionStore) LoadGraphState(_ context.Context, swarmID string) (GraphState, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	gs, ok := s.states[swarmID]
	if !ok {
		return GraphState{}, fmt.Errorf("%w: unknown swarm %q", ErrInvalidProposal, swarmID)
	}
	return gs.Clone(), nil
}

func (s *InMemoryProjectionStore) ApplyProjection(_ context.Context, commit *PreparedPlanCommit, newPlanHead string) (GraphState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.states[commit.SwarmID]
	if !ok {
		return GraphState{}, fmt.Errorf("%w: unknown swarm %q", ErrInvalidProposal, commit.SwarmID)
	}
	next, err := ApplyProjectionToGraphState(cur, commit, newPlanHead)
	if err != nil {
		return GraphState{}, err
	}
	s.states[commit.SwarmID] = next.Clone()
	return next, nil
}

// InMemoryCommitJournal is a thread-safe CommitJournal reference implementation.
type InMemoryCommitJournal struct {
	mu      sync.RWMutex
	byKey   map[string]CommitIntent // swarmID + ":" + commitID
	pending map[string]string       // swarmID -> commitID
}

// NewInMemoryCommitJournal creates an empty in-memory commit journal.
func NewInMemoryCommitJournal() *InMemoryCommitJournal {
	return &InMemoryCommitJournal{
		byKey:   make(map[string]CommitIntent),
		pending: make(map[string]string),
	}
}

func (j *InMemoryCommitJournal) LoadPending(_ context.Context, swarmID string) (*CommitIntent, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	cid, ok := j.pending[swarmID]
	if !ok || cid == "" {
		return nil, nil
	}
	ci, ok := j.byKey[swarmID+":"+cid]
	if !ok {
		return nil, nil
	}
	cp := ci.Clone()
	return &cp, nil
}

func (j *InMemoryCommitJournal) LoadByCommitID(_ context.Context, swarmID, commitID string) (*CommitIntent, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	ci, ok := j.byKey[swarmID+":"+commitID]
	if !ok {
		return nil, nil
	}
	cp := ci.Clone()
	return &cp, nil
}

func (j *InMemoryCommitJournal) SaveIntent(_ context.Context, intent CommitIntent) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	key := intent.SwarmID + ":" + intent.CommitID
	j.byKey[key] = intent.Clone()
	switch intent.Status {
	case IntentStaged, IntentPlanVisible:
		j.pending[intent.SwarmID] = intent.CommitID
	case IntentCommitted, IntentRolledBack:
		if j.pending[intent.SwarmID] == intent.CommitID {
			delete(j.pending, intent.SwarmID)
		}
	}
	return nil
}
