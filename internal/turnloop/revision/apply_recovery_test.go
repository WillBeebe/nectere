package revision_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/revision"
	"github.com/WillBeebe/nexum/v3/nex"
)

// TestConflictingConcurrentWritersRace verifies that when multiple concurrent
// writers race to apply conflicting graph revisions compiled against the same
// BasePlanHead, exactly one commits to the signed Nexum GoalStore and all
// losers fail cleanly with ErrConflictingWriter (contract.ErrStalePlanHead).
func TestConflictingConcurrentWritersRace(t *testing.T) {
	h := newTestHarness(t)
	v := revision.NewValidator(revision.ValidatorConfig{})

	const writers = 8
	commits := make([]*revision.PreparedPlanCommit, writers)
	for i := 0; i < writers; i++ {
		if i%2 == 0 {
			p := buildRealMatrixSplit(t, h.state, fmt.Sprintf("race-split-%d", i))
			p.Reason = fmt.Sprintf("concurrent split attempt %d", i)
			c, err := revision.CompileSplitJoin(h.state, p, v)
			if err != nil {
				t.Fatalf("CompileSplitJoin[%d]: %v", i, err)
			}
			commits[i] = c
		} else {
			m := buildValidLintMerge(h.state, fmt.Sprintf("race-merge-%d", i))
			m.Reason = fmt.Sprintf("concurrent merge attempt %d", i)
			c, err := revision.CompileMerge(h.state, m, v)
			if err != nil {
				t.Fatalf("CompileMerge[%d]: %v", i, err)
			}
			commits[i] = c
		}
	}

	type outcome struct {
		idx int
		res revision.CommitResult
		err error
	}
	outCh := make(chan outcome, writers)
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startCh
			res, err := h.coord.Apply(context.Background(), commits[idx])
			outCh <- outcome{idx: idx, res: res, err: err}
		}(i)
	}
	close(startCh)
	wg.Wait()
	close(outCh)

	var winners []outcome
	var losers []outcome
	for o := range outCh {
		if o.err == nil {
			winners = append(winners, o)
		} else {
			losers = append(losers, o)
		}
	}
	if len(winners) != 1 {
		t.Fatalf("expected exactly 1 winning writer, got %d winners and %d losers", len(winners), len(losers))
	}
	for _, l := range losers {
		if !errors.Is(l.err, revision.ErrConflictingWriter) || !errors.Is(l.err, contract.ErrStalePlanHead) {
			t.Fatalf("loser %d expected ErrConflictingWriter wrapping ErrStalePlanHead, got %v", l.idx, l.err)
		}
	}

	// Verify signed GoalStore and local projection agree with the sole winner.
	winner := winners[0]
	livePlan, err := h.goals.View(h.goalID)
	if err != nil {
		t.Fatalf("GoalStore.View: %v", err)
	}
	if err := nex.VerifyGoalPlan(livePlan, h.goalID, winner.res.NewPlanHead); err != nil {
		t.Fatalf("VerifyGoalPlan failed after concurrent race: %v", err)
	}
	postState, err := h.proj.LoadGraphState(context.Background(), h.state.SwarmID)
	if err != nil {
		t.Fatalf("LoadGraphState: %v", err)
	}
	postDigest, _ := postState.ProjectionDigest()
	if postDigest != commits[winner.idx].ExpectedPostCommitProjectionDigest {
		t.Fatalf("projection digest mismatch with sole winner: got %s want %s", postDigest, commits[winner.idx].ExpectedPostCommitProjectionDigest)
	}
	if postState.PlanHead != winner.res.NewPlanHead {
		t.Fatalf("projection head mismatch: got %s want %s", postState.PlanHead, winner.res.NewPlanHead)
	}
}

// TestExternalGoalStoreHeadConflict verifies that even if an external writer
// advances GoalStore directly outside CommitCoordinator's lock, GoalStore's
// native nex.ErrPlanHead CAS is surfaced cleanly as ErrConflictingWriter and
// the loser's staged intent rolls back cleanly.
func TestExternalGoalStoreHeadConflict(t *testing.T) {
	h := newTestHarness(t)
	v := revision.NewValidator(revision.ValidatorConfig{})

	prop := buildRealMatrixSplit(t, h.state, "prop-external-race")
	prepared, err := revision.CompileSplitJoin(h.state, prop, v)
	if err != nil {
		t.Fatalf("CompileSplitJoin: %v", err)
	}

	// External writer advances the real GoalStore directly.
	extSpec := makeSeedTaskSpec(h.goalID, h.pub, "external_task", "External revision", "ext", []string{"output"}, nil)
	extRev := nex.PlanRevision{
		GoalID:    h.goalID,
		Head:      h.baseHead,
		Planner:   h.pub.ID(),
		RequestID: "external-writer-rev-1",
		Tasks:     []nex.TaskSpec{extSpec},
	}
	extHead, err := h.goals.Apply(extRev, nex.Sign(h.planner, nex.PlanSignatureDomain, extRev))
	if err != nil {
		t.Fatalf("external GoalStore.Apply: %v", err)
	}

	// Coordinator's Apply must detect live GoalPlan head != BasePlanHead and reject cleanly.
	_, err = h.coord.Apply(context.Background(), prepared)
	if !errors.Is(err, revision.ErrConflictingWriter) || !errors.Is(err, contract.ErrStalePlanHead) {
		t.Fatalf("expected ErrConflictingWriter, got %v", err)
	}

	// Signed GoalPlan still verifies at extHead with zero partial artifacts.
	plan, _ := h.goals.View(h.goalID)
	if err := nex.VerifyGoalPlan(plan, h.goalID, extHead); err != nil {
		t.Fatalf("VerifyGoalPlan failed: %v", err)
	}
}

// TestVisibilityPointInterruptionAndRecovery enforces the core visibility-point
// invariant:
//   - Interruption BEFORE nex.GoalStore.Apply -> rollback to exact pre-commit state.
//   - Interruption BETWEEN multi-chunk revisions -> resume remaining chunks +
//     install projection to one consistent post-commit state.
//   - Interruption AFTER nex.GoalStore.Apply, BEFORE local projection -> install
//     projection without re-applying signed chunks to one consistent post-commit state.
//   - Interruption AFTER projection, BEFORE reply -> CommitID replay returns the
//     identical CommitResult (AlreadyApplied=true) with zero duplicate revisions.
func TestVisibilityPointInterruptionAndRecovery(t *testing.T) {
	// Force 2 tasks per Nexum PlanRevision chunk so a 4-shard split + join +
	// 2 re-anchored downstream tasks (7 TaskSpecs) compiles into 4 chunks!
	chunkValidator := revision.NewValidator(revision.ValidatorConfig{
		MaxRevisionChunkTasks: 2,
	})

	t.Run("interrupted BEFORE visibility point rolls back cleanly", func(t *testing.T) {
		h := newTestHarness(t)
		prop := buildRealMatrixSplit(t, h.state, "prop-fault-before")
		prepared, err := revision.CompileSplitJoin(h.state, prop, chunkValidator)
		if err != nil {
			t.Fatalf("CompileSplitJoin: %v", err)
		}
		if len(prepared.RevisionChunks) < 3 {
			t.Fatalf("expected >=3 multi-chunk revisions, got %d", len(prepared.RevisionChunks))
		}

		h.coord.SetFaultInjector(func(pt revision.VisibilityFaultPoint, _ int, _ string) error {
			if pt == revision.FaultBeforeVisibility {
				return revision.ErrSimulatedInterruption
			}
			return nil
		})

		_, err = h.coord.Apply(context.Background(), prepared)
		if !errors.Is(err, revision.ErrSimulatedInterruption) {
			t.Fatalf("expected ErrSimulatedInterruption, got %v", err)
		}

		// Clear fault and run recovery.
		h.coord.SetFaultInjector(nil)
		rep, err := h.coord.Recover(context.Background(), h.state.SwarmID)
		if err != nil {
			t.Fatalf("Recover: %v", err)
		}
		if rep.Outcome != revision.RecoveryRolledBack || rep.ChunksAlreadyVisible != 0 || rep.ResultingHead != h.baseHead {
			t.Fatalf("expected clean pre-visibility rollback to base head, got %+v", rep)
		}
		if rep.ResultingProjectionDigest != prepared.PreCommitProjectionDigest {
			t.Fatalf("pre-visibility rollback altered projection digest")
		}

		// Verify GoalStore has zero new revisions and subsequent clean Apply succeeds.
		plan, _ := h.goals.View(h.goalID)
		if plan.Head != h.baseHead || len(plan.Revisions) != 1 {
			t.Fatalf("GoalStore modified despite pre-visibility interruption")
		}
		res, err := h.coord.Apply(context.Background(), prepared)
		if err != nil {
			t.Fatalf("retry Apply after clean rollback failed: %v", err)
		}
		finalPlan, _ := h.goals.View(h.goalID)
		if err := nex.VerifyGoalPlan(finalPlan, h.goalID, res.NewPlanHead); err != nil {
			t.Fatalf("VerifyGoalPlan failed after retry: %v", err)
		}
	})

	t.Run("interrupted BETWEEN multi-chunk revisions resumes forward to single consistent result", func(t *testing.T) {
		h := newTestHarness(t)
		prop := buildRealMatrixSplit(t, h.state, "prop-fault-between")
		prepared, err := revision.CompileSplitJoin(h.state, prop, chunkValidator)
		if err != nil {
			t.Fatalf("CompileSplitJoin: %v", err)
		}
		totalChunks := len(prepared.RevisionChunks)
		if totalChunks != 4 {
			t.Fatalf("expected 4 chunks (7 specs / 2 per chunk), got %d", totalChunks)
		}

		// Crash right after chunk 0 becomes visible in GoalStore, before chunk 1.
		h.coord.SetFaultInjector(func(pt revision.VisibilityFaultPoint, chunkIdx int, _ string) error {
			if pt == revision.FaultBetweenChunks && chunkIdx == 0 {
				return revision.ErrSimulatedInterruption
			}
			return nil
		})
		_, err = h.coord.Apply(context.Background(), prepared)
		if !errors.Is(err, revision.ErrSimulatedInterruption) {
			t.Fatalf("expected ErrSimulatedInterruption, got %v", err)
		}

		// Confirm chunk 0 IS visible in GoalStore while projection is still pre-commit.
		midPlan, _ := h.goals.View(h.goalID)
		if len(midPlan.Revisions) != 2 { // 1 seed + chunk 0
			t.Fatalf("expected 2 revisions (seed + chunk 0), got %d", len(midPlan.Revisions))
		}
		midState, _ := h.proj.LoadGraphState(context.Background(), h.state.SwarmID)
		midDig, _ := midState.ProjectionDigest()
		if midDig != prepared.PreCommitProjectionDigest {
			t.Fatalf("projection mutated prematurely before all chunks committed")
		}

		// Clear fault and recover -> must resume chunks 1..3 and converge!
		h.coord.SetFaultInjector(nil)
		rep, err := h.coord.Recover(context.Background(), h.state.SwarmID)
		if err != nil {
			t.Fatalf("Recover after mid-chunk crash: %v", err)
		}
		if rep.Outcome != revision.RecoveryCommittedForward || rep.ChunksAlreadyVisible != 1 || rep.ChunksResumed != 3 {
			t.Fatalf("unexpected mid-chunk recovery report: %+v", rep)
		}
		if rep.ResultingProjectionDigest != prepared.ExpectedPostCommitProjectionDigest {
			t.Fatalf("post-recovery projection digest mismatch: got %s want %s",
				rep.ResultingProjectionDigest, prepared.ExpectedPostCommitProjectionDigest)
		}
		finalPlan, _ := h.goals.View(h.goalID)
		if len(finalPlan.Revisions) != 1+totalChunks {
			t.Fatalf("expected exactly %d signed revisions (no duplicates), got %d", 1+totalChunks, len(finalPlan.Revisions))
		}
		if err := nex.VerifyGoalPlan(finalPlan, h.goalID, rep.ResultingHead); err != nil {
			t.Fatalf("VerifyGoalPlan failed after mid-chunk recovery: %v", err)
		}

		// Calling Recover again is a clean idempotent no-op.
		rep2, err := h.coord.Recover(context.Background(), h.state.SwarmID)
		if err != nil || rep2.Outcome != revision.RecoveryClean {
			t.Fatalf("expected second Recover to be RecoveryClean, got %+v err=%v", rep2, err)
		}

		// Replaying original Apply with same CommitID returns identical result idempotently!
		replayRes, err := h.coord.Apply(context.Background(), prepared)
		if err != nil {
			t.Fatalf("CommitID replay failed: %v", err)
		}
		if !replayRes.AlreadyApplied || replayRes.NewPlanHead != rep.ResultingHead || replayRes.PostCommitProjectionDigest != rep.ResultingProjectionDigest {
			t.Fatalf("unexpected replay result: %+v", replayRes)
		}
	})

	t.Run("interrupted AFTER visibility point BEFORE local projection installs projection idempotently", func(t *testing.T) {
		h := newTestHarness(t)
		prop := buildRealMatrixSplit(t, h.state, "prop-fault-after-vis")
		prepared, err := revision.CompileSplitJoin(h.state, prop, chunkValidator)
		if err != nil {
			t.Fatalf("CompileSplitJoin: %v", err)
		}
		totalChunks := len(prepared.RevisionChunks)

		h.coord.SetFaultInjector(func(pt revision.VisibilityFaultPoint, _ int, _ string) error {
			if pt == revision.FaultAfterVisibilityBeforeProjection {
				return revision.ErrSimulatedInterruption
			}
			return nil
		})
		_, err = h.coord.Apply(context.Background(), prepared)
		if !errors.Is(err, revision.ErrSimulatedInterruption) {
			t.Fatalf("expected ErrSimulatedInterruption, got %v", err)
		}

		// All chunks visible in GoalStore, projection still at pre-commit.
		midPlan, _ := h.goals.View(h.goalID)
		if len(midPlan.Revisions) != 1+totalChunks {
			t.Fatalf("expected all %d chunks visible, got %d total revisions", totalChunks, len(midPlan.Revisions))
		}

		h.coord.SetFaultInjector(nil)
		rep, err := h.coord.Recover(context.Background(), h.state.SwarmID)
		if err != nil {
			t.Fatalf("Recover after visibility: %v", err)
		}
		if rep.Outcome != revision.RecoveryCommittedForward || rep.ChunksAlreadyVisible != totalChunks || rep.ChunksResumed != 0 {
			t.Fatalf("expected 0 resumed chunks and forward projection install, got %+v", rep)
		}
		if rep.ResultingHead != midPlan.Head || rep.ResultingProjectionDigest != prepared.ExpectedPostCommitProjectionDigest {
			t.Fatalf("recovery state mismatch: %+v", rep)
		}
		finalPlan, _ := h.goals.View(h.goalID)
		if len(finalPlan.Revisions) != 1+totalChunks {
			t.Fatalf("recovery re-applied signed revisions unexpectedly")
		}
		if err := nex.VerifyGoalPlan(finalPlan, h.goalID, rep.ResultingHead); err != nil {
			t.Fatalf("VerifyGoalPlan failed: %v", err)
		}
	})

	t.Run("interrupted AFTER projection BEFORE reply converges via CommitID replay", func(t *testing.T) {
		h := newTestHarness(t)
		prop := buildRealMatrixSplit(t, h.state, "prop-fault-before-reply")
		prepared, err := revision.CompileSplitJoin(h.state, prop, chunkValidator)
		if err != nil {
			t.Fatalf("CompileSplitJoin: %v", err)
		}
		totalChunks := len(prepared.RevisionChunks)

		h.coord.SetFaultInjector(func(pt revision.VisibilityFaultPoint, _ int, _ string) error {
			if pt == revision.FaultAfterProjectionBeforeReply {
				return revision.ErrSimulatedInterruption
			}
			return nil
		})
		_, err = h.coord.Apply(context.Background(), prepared)
		if !errors.Is(err, revision.ErrSimulatedInterruption) {
			t.Fatalf("expected ErrSimulatedInterruption, got %v", err)
		}

		// Caller never saw reply and retries Apply(ctx, prepared) directly without calling Recover first.
		h.coord.SetFaultInjector(nil)
		replay, err := h.coord.Apply(context.Background(), prepared)
		if err != nil {
			t.Fatalf("retry Apply after lost reply failed: %v", err)
		}
		if !replay.AlreadyApplied || replay.PostCommitProjectionDigest != prepared.ExpectedPostCommitProjectionDigest {
			t.Fatalf("unexpected lost-reply replay result: %+v", replay)
		}
		finalPlan, _ := h.goals.View(h.goalID)
		if len(finalPlan.Revisions) != 1+totalChunks {
			t.Fatalf("duplicate revisions written on lost-reply retry: %d", len(finalPlan.Revisions))
		}
		if err := nex.VerifyGoalPlan(finalPlan, h.goalID, replay.NewPlanHead); err != nil {
			t.Fatalf("VerifyGoalPlan failed: %v", err)
		}
	})

	t.Run("interrupted zero-chunk consolidation rolls back pre-visibility and converges post-visibility", func(t *testing.T) {
		h := newTestHarness(t)
		v := revision.NewValidator(revision.ValidatorConfig{})
		cons := revision.ConsolidationProposal{
			ProposalID: "cons-retire-only",
			SwarmID:    h.state.SwarmID,
			Actor:      coordinatorActor(),
			Preconditions: revision.RevisionPreconditions{
				ExpectedPlanHead:      h.state.PlanHead,
				ExpectedPlanHeight:    h.state.PlanHeight,
				ExpectedSteeringEpoch: h.state.SteeringEpoch,
			},
			Reason: "retire idle worker-02 without graph changes",
			Retirements: []revision.MemberRetirement{
				{MemberName: "worker-02", Reason: "idle consolidation", ChangesTargetSlots: false},
			},
		}
		prepared, err := revision.CompileConsolidation(h.state, cons, v)
		if err != nil {
			t.Fatalf("CompileConsolidation: %v", err)
		}
		if len(prepared.RevisionChunks) != 0 {
			t.Fatalf("expected 0 PlanRevision chunks for retire-only consolidation, got %d", len(prepared.RevisionChunks))
		}

		// Crash before projection visibility -> rolls back.
		h.coord.SetFaultInjector(func(pt revision.VisibilityFaultPoint, _ int, _ string) error {
			if pt == revision.FaultBeforeVisibility {
				return revision.ErrSimulatedInterruption
			}
			return nil
		})
		if _, err := h.coord.Apply(context.Background(), prepared); !errors.Is(err, revision.ErrSimulatedInterruption) {
			t.Fatalf("expected simulated interruption, got %v", err)
		}
		h.coord.SetFaultInjector(nil)
		rep, err := h.coord.Recover(context.Background(), h.state.SwarmID)
		if err != nil || rep.Outcome != revision.RecoveryRolledBack {
			t.Fatalf("expected RecoveryRolledBack for 0-chunk pre-visibility crash, got %+v err=%v", rep, err)
		}

		// Crash after projection visibility before journal seal -> converges forward!
		h.coord.SetFaultInjector(func(pt revision.VisibilityFaultPoint, _ int, _ string) error {
			if pt == revision.FaultAfterProjectionBeforeReply {
				return revision.ErrSimulatedInterruption
			}
			return nil
		})
		if _, err := h.coord.Apply(context.Background(), prepared); !errors.Is(err, revision.ErrSimulatedInterruption) {
			t.Fatalf("expected simulated interruption, got %v", err)
		}
		h.coord.SetFaultInjector(nil)
		rep2, err := h.coord.Recover(context.Background(), h.state.SwarmID)
		if err != nil || rep2.Outcome != revision.RecoveryCommittedForward || rep2.ResultingProjectionDigest != prepared.ExpectedPostCommitProjectionDigest {
			t.Fatalf("expected RecoveryCommittedForward for 0-chunk post-projection crash, got %+v err=%v", rep2, err)
		}
	})
}

// TestReadOnlyValidationAndCompilationNeverMutateGraph proves that neither
// validation nor compilation (valid or rejected) ever mutates caller GraphState
// or implicitly changes the signed Nexum GoalStore.
func TestReadOnlyValidationAndCompilationNeverMutateGraph(t *testing.T) {
	h := newTestHarness(t)
	v := revision.NewValidator(revision.ValidatorConfig{})

	origDigest, err := h.state.CanonicalDigest()
	if err != nil {
		t.Fatalf("origDigest: %v", err)
	}
	origPlan, err := h.goals.View(h.goalID)
	if err != nil {
		t.Fatalf("GoalStore.View: %v", err)
	}

	assertUnchanged := func(label string) {
		t.Helper()
		dig, dErr := h.state.CanonicalDigest()
		if dErr != nil {
			t.Fatalf("%s: CanonicalDigest: %v", label, dErr)
		}
		if dig != origDigest {
			t.Fatalf("%s mutated caller GraphState: got %s want %s", label, dig, origDigest)
		}
		plan, pErr := h.goals.View(h.goalID)
		if pErr != nil {
			t.Fatalf("%s: GoalStore.View: %v", label, pErr)
		}
		if plan.Head != origPlan.Head || len(plan.Revisions) != len(origPlan.Revisions) {
			t.Fatalf("%s implicitly mutated signed GoalStore: head=%s revs=%d", label, plan.Head, len(plan.Revisions))
		}
	}

	// Valid split validate + compile.
	splitProp := buildRealMatrixSplit(t, h.state, "ro-split-ok")
	if _, err := v.ValidateSplitJoinProposal(h.state, splitProp); err != nil {
		t.Fatalf("ValidateSplitJoinProposal: %v", err)
	}
	assertUnchanged("ValidateSplitJoinProposal(valid)")
	if _, err := revision.CompileSplitJoin(h.state, splitProp, v); err != nil {
		t.Fatalf("CompileSplitJoin: %v", err)
	}
	assertUnchanged("CompileSplitJoin(valid)")

	// Rejected split validate + compile.
	badSplit := splitProp
	badSplit.Children[0].OwnedPaths = []string{"nectere/internal/swarm/escape"}
	_, _ = v.ValidateSplitJoinProposal(h.state, badSplit)
	_, _ = revision.CompileSplitJoin(h.state, badSplit, v)
	assertUnchanged("Split(rejected)")

	// Valid merge validate + compile.
	mergeProp := buildValidLintMerge(h.state, "ro-merge-ok")
	if _, err := v.ValidateMergeProposal(h.state, mergeProp); err != nil {
		t.Fatalf("ValidateMergeProposal: %v", err)
	}
	assertUnchanged("ValidateMergeProposal(valid)")
	if _, err := revision.CompileMerge(h.state, mergeProp, v); err != nil {
		t.Fatalf("CompileMerge: %v", err)
	}
	assertUnchanged("CompileMerge(valid)")

	// Valid consolidation validate + compile.
	consProp := revision.ConsolidationProposal{
		ProposalID: "ro-cons-ok",
		SwarmID:    h.state.SwarmID,
		Actor:      coordinatorActor(),
		Preconditions: revision.RevisionPreconditions{
			ExpectedPlanHead:      h.state.PlanHead,
			ExpectedPlanHeight:    h.state.PlanHeight,
			ExpectedSteeringEpoch: h.state.SteeringEpoch,
		},
		Reason: "read-only consolidation check",
		Merges: []revision.MergeProposal{mergeProp},
		Retirements: []revision.MemberRetirement{
			{MemberName: "worker-02", Reason: "idle", ChangesTargetSlots: false},
		},
	}
	consProp.Merges[0].MergedTask.AssignedMember = "worker-01"
	if _, err := v.ValidateConsolidationProposal(h.state, consProp); err != nil {
		t.Fatalf("ValidateConsolidationProposal: %v", err)
	}
	assertUnchanged("ValidateConsolidationProposal(valid)")
	if _, err := revision.CompileConsolidation(h.state, consProp, v); err != nil {
		t.Fatalf("CompileConsolidation: %v", err)
	}
	assertUnchanged("CompileConsolidation(valid)")
}

// TestDissent1_ChildSwarmCoordinatorWitnessByRole verifies that child-swarm
// witness independence rejects any member whose Role is RoleCoordinator even
// when their member name is not literally "coordinator".
func TestDissent1_ChildSwarmCoordinatorWitnessByRole(t *testing.T) {
	h := newTestHarness(t)
	v := revision.NewValidator(revision.ValidatorConfig{})

	st := h.state.Clone()
	st.Depth = 1
	st.Members["coord-lead"] = &revision.MemberDescriptor{
		Name:               "coord-lead",
		Role:               contract.RoleCoordinator,
		State:              "active",
		CanAssignWitnesses: true,
	}

	// Split/Join with non-"coordinator" named RoleCoordinator witness in child swarm must fail.
	splitProp := buildRealMatrixSplit(t, st, "prop-child-coord-role-split")
	splitProp.Join.Verification.RequiredWitnesses = []string{"coord-lead", "witness-1"}
	if _, err := v.ValidateSplitJoinProposal(st, splitProp); !errors.Is(err, revision.ErrWitnessIndependenceViolation) {
		t.Fatalf("expected ErrWitnessIndependenceViolation for RoleCoordinator member %q in child split, got %v", "coord-lead", err)
	}

	// Merge with non-"coordinator" named RoleCoordinator witness in child swarm must fail.
	mergeProp := buildValidLintMerge(st, "prop-child-coord-role-merge")
	mergeProp.MergedTask.Verification.RequiredWitnesses = []string{"coord-lead", "witness-1"}
	if _, err := v.ValidateMergeProposal(st, mergeProp); !errors.Is(err, revision.ErrWitnessIndependenceViolation) {
		t.Fatalf("expected ErrWitnessIndependenceViolation for RoleCoordinator member %q in child merge, got %v", "coord-lead", err)
	}

	// Consolidation handoff of a verification task to RoleCoordinator in child swarm must fail.
	st.Tasks["review_task"] = &revision.TaskNode{
		Name:       "review_task",
		Kind:       revision.TaskKindReview,
		Status:     revision.StatusUnclaimed,
		Generation: 1,
	}
	st.TaskOrder = append(st.TaskOrder, "review_task")
	consProp := revision.ConsolidationProposal{
		ProposalID: "prop-child-coord-role-handoff",
		SwarmID:    st.SwarmID,
		Actor:      coordinatorActor(),
		Preconditions: revision.RevisionPreconditions{
			ExpectedPlanHead:      st.PlanHead,
			ExpectedPlanHeight:    st.PlanHeight,
			ExpectedSteeringEpoch: st.SteeringEpoch,
		},
		Reason: "attempt handoff of review to child-swarm coordinator",
		Handoffs: []revision.SafeHandoffSpec{
			{
				HandoffID:         "ho-rev-1",
				FromTaskName:      "review_task",
				FromMember:        "witness-1",
				FromGeneration:    1,
				ToTaskName:        "review_task",
				ToMember:          "coord-lead",
				CheckpointDigest:  nex.Hash("rev-cp"),
				SafePointVerified: true,
			},
		},
	}
	if _, err := v.ValidateConsolidationProposal(st, consProp); !errors.Is(err, revision.ErrWitnessIndependenceViolation) {
		t.Fatalf("expected ErrWitnessIndependenceViolation for RoleCoordinator review handoff in child swarm, got %v", err)
	}

	// At root swarm (Depth == 0), a non-author RoleCoordinator member is permitted.
	rootSt := st.Clone()
	rootSt.Depth = 0
	rootSplit := buildRealMatrixSplit(t, rootSt, "prop-root-coord-role-ok")
	rootSplit.Join.Verification.RequiredWitnesses = []string{"coord-lead", "witness-1"}
	if _, err := v.ValidateSplitJoinProposal(rootSt, rootSplit); err != nil {
		t.Fatalf("expected RoleCoordinator witness allowed at Depth=0, got %v", err)
	}
}

// TestDissent2_MultiMergeConsolidationCascadingDepsAndBudget verifies that
// multi-merge consolidations where an earlier merge depends on a task
// superseded by a later merge compile topologically with rewritten TaskSpec
// PlannedDependencies pointing to the new merged TaskID (never the dead source)
// AND accurately enforce/deduct every embedded merge's budget charge.
func TestDissent2_MultiMergeConsolidationCascadingDepsAndBudget(t *testing.T) {
	h := newTestHarness(t)
	v := revision.NewValidator(revision.ValidatorConfig{})

	// Extend real GoalStore with cascading tasks:
	//   upstream_build -> t3, t4 -> (t3) -> t1, t2 -> final_cascade
	upID := h.state.Tasks["upstream_build"].TaskID
	specT3 := makeSeedTaskSpec(h.goalID, h.pub, "t3", "Stage 1A", "s1a", []string{"output"}, []nex.PlannedDependency{
		{Input: "in_up", TaskID: upID, Slot: "output", Outcome: nex.TaskAccepted},
	})
	specT4 := makeSeedTaskSpec(h.goalID, h.pub, "t4", "Stage 1B", "s1b", []string{"output"}, []nex.PlannedDependency{
		{Input: "in_up", TaskID: upID, Slot: "output", Outcome: nex.TaskAccepted},
	})
	specT1 := makeSeedTaskSpec(h.goalID, h.pub, "t1", "Stage 2A", "s2a", []string{"output"}, []nex.PlannedDependency{
		{Input: "in_t3", TaskID: specT3.ID(), Slot: "output", Outcome: nex.TaskAccepted},
	})
	specT2 := makeSeedTaskSpec(h.goalID, h.pub, "t2", "Stage 2B", "s2b", []string{"output"}, []nex.PlannedDependency{
		{Input: "in_t3", TaskID: specT3.ID(), Slot: "output", Outcome: nex.TaskAccepted},
	})
	specFinal := makeSeedTaskSpec(h.goalID, h.pub, "final_cascade", "Final cascade", "fc", []string{"output"}, []nex.PlannedDependency{
		{Input: "in_t1", TaskID: specT1.ID(), Slot: "output", Outcome: nex.TaskAccepted},
		{Input: "in_t2", TaskID: specT2.ID(), Slot: "output", Outcome: nex.TaskAccepted},
	})
	addRev := nex.PlanRevision{
		GoalID:    h.goalID,
		Head:      h.baseHead,
		Planner:   h.pub.ID(),
		RequestID: "seed-multi-merge-cascade",
		Tasks:     []nex.TaskSpec{specT3, specT4, specT1, specT2, specFinal},
	}
	head2, err := h.goals.Apply(addRev, nex.Sign(h.planner, nex.PlanSignatureDomain, addRev))
	if err != nil {
		t.Fatalf("seed cascade GoalStore.Apply: %v", err)
	}

	h.state.PlanHead = head2
	h.state.PlanHeight = 2
	addNode := func(spec nex.TaskSpec, name string, status revision.TaskStatus, deps []revision.TaskEdge, cost uint64) {
		h.state.Tasks[name] = &revision.TaskNode{
			Name:               name,
			TaskID:             spec.ID(),
			SpecRevision:       1,
			PlanRegistered:     true,
			Kind:               revision.TaskKindImplementation,
			Status:             status,
			Purpose:            spec.Purpose,
			Scope:              spec.Scope,
			AcceptanceCriteria: []string{name + " passes"},
			RequiredChecks:     []string{"chk_" + name},
			ReadOnly:           true,
			Outputs:            []string{"output"},
			Deps:               deps,
			Verification: revision.VerificationPolicy{
				MinWitnessCount:   1,
				RequiredWitnesses: []string{"witness-1"},
				DissentPolicy:     revision.DissentPolicyRecord,
			},
			Generation:         1,
			EstimatedCostUnits: cost,
			ProvenanceLinks:    []string{"prov:" + name},
		}
		h.state.TaskOrder = append(h.state.TaskOrder, name)
	}
	addNode(specT3, "t3", revision.StatusUnclaimed, []revision.TaskEdge{{TaskName: "upstream_build", Slot: "output", Outcome: nex.TaskAccepted, Required: true}}, 40)
	addNode(specT4, "t4", revision.StatusUnclaimed, []revision.TaskEdge{{TaskName: "upstream_build", Slot: "output", Outcome: nex.TaskAccepted, Required: true}}, 40)
	addNode(specT1, "t1", revision.StatusWaitingDeps, []revision.TaskEdge{{TaskName: "t3", Slot: "output", Outcome: nex.TaskAccepted, Required: true}}, 40)
	addNode(specT2, "t2", revision.StatusWaitingDeps, []revision.TaskEdge{{TaskName: "t3", Slot: "output", Outcome: nex.TaskAccepted, Required: true}}, 40)
	addNode(specFinal, "final_cascade", revision.StatusWaitingDeps, []revision.TaskEdge{
		{TaskName: "t1", Slot: "output", Outcome: nex.TaskAccepted, Required: true},
		{TaskName: "t2", Slot: "output", Outcome: nex.TaskAccepted, Required: true},
	}, 20)

	h.proj = revision.NewInMemoryProjectionStore(h.state)
	h.coord, err = revision.NewCommitCoordinator(revision.CommitCoordinatorConfig{
		PlanStore:       revision.NewNexumGoalStoreAdapter(h.goals),
		Signer:          h.signer,
		ProjectionStore: h.proj,
		Journal:         revision.NewInMemoryCommitJournal(),
	})
	if err != nil {
		t.Fatalf("NewCommitCoordinator: %v", err)
	}

	buildCascadeCons := func(consID string) revision.ConsolidationProposal {
		// Merges[0] merges [t1, t2] -> m12 depending on t3 (cost delta 30: merged=110 vs sources=80).
		// Merges[1] merges [t3, t4] -> m34 depending on upstream_build (cost delta 20: merged=100 vs sources=80).
		// Consolidation adds 10 units -> total delta = 60.
		return revision.ConsolidationProposal{
			ProposalID: consID,
			SwarmID:    h.state.SwarmID,
			Actor:      coordinatorActor(),
			Preconditions: revision.RevisionPreconditions{
				ExpectedPlanHead:      h.state.PlanHead,
				ExpectedPlanHeight:    h.state.PlanHeight,
				ExpectedSteeringEpoch: h.state.SteeringEpoch,
			},
			Reason:           "cascading multi-merge consolidation",
			BudgetDeltaUnits: 10,
			Merges: []revision.MergeProposal{
				{
					ProposalID: "m-merge-12",
					Preconditions: revision.RevisionPreconditions{
						ExpectedPlanHead: h.state.PlanHead,
						ExpectedTaskGenerations: map[string]uint64{
							"t1": 1,
							"t2": 1,
						},
					},
					SourceTaskNames:          []string{"t1", "t2"},
					Reason:                   "merge stage 2",
					PreservesAllChecks:       true,
					PreservesProvenanceLinks: true,
					BudgetDeltaUnits:         30,
					MergedTask: revision.ProposedMergedTask{
						Name:               "m12",
						Kind:               revision.TaskKindImplementation,
						Purpose:            "Merged stage 2",
						Scope:              "s2-merged",
						AcceptanceCriteria: []string{"t1 passes", "t2 passes"},
						RequiredChecks:     []string{"chk_t1", "chk_t2"},
						ReadOnly:           true,
						Outputs:            []string{"output"},
						Deps: []revision.TaskEdge{
							{TaskName: "t3", Slot: "output", Outcome: nex.TaskAccepted, Required: true},
						},
						Verification: revision.VerificationPolicy{
							MinWitnessCount:   1,
							RequiredWitnesses: []string{"witness-1"},
							DissentPolicy:     revision.DissentPolicyRecord,
						},
						EstimatedCostUnits: 110,
						ProvenanceLinks:    []string{"prov:t1", "prov:t2"},
					},
				},
				{
					ProposalID: "m-merge-34",
					Preconditions: revision.RevisionPreconditions{
						ExpectedPlanHead: h.state.PlanHead,
						ExpectedTaskGenerations: map[string]uint64{
							"t3": 1,
							"t4": 1,
						},
					},
					SourceTaskNames:          []string{"t3", "t4"},
					Reason:                   "merge stage 1",
					PreservesAllChecks:       true,
					PreservesProvenanceLinks: true,
					BudgetDeltaUnits:         20,
					MergedTask: revision.ProposedMergedTask{
						Name:               "m34",
						Kind:               revision.TaskKindImplementation,
						Purpose:            "Merged stage 1",
						Scope:              "s1-merged",
						AcceptanceCriteria: []string{"t3 passes", "t4 passes"},
						RequiredChecks:     []string{"chk_t3", "chk_t4"},
						ReadOnly:           true,
						Outputs:            []string{"output"},
						Deps: []revision.TaskEdge{
							{TaskName: "upstream_build", Slot: "output", Outcome: nex.TaskAccepted, Required: true},
						},
						Verification: revision.VerificationPolicy{
							MinWitnessCount:   1,
							RequiredWitnesses: []string{"witness-1"},
							DissentPolicy:     revision.DissentPolicyRecord,
						},
						EstimatedCostUnits: 100,
						ProvenanceLinks:    []string{"prov:t3", "prov:t4"},
					},
				},
			},
		}
	}

	// 1. Embedded merge budget must NOT bypass total remaining budget!
	tightSt := h.state.Clone()
	tightSt.Budget.TotalUnits = 240 // Spent=100 + Reserved=100 -> Remaining=40 < 30+20
	if _, err := v.ValidateConsolidationProposal(tightSt, buildCascadeCons("cons-over-mid")); !errors.Is(err, revision.ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded when embedded merges exceed remaining budget (40 < 50), got %v", err)
	}
	tightSt2 := h.state.Clone()
	tightSt2.Budget.TotalUnits = 250 // Remaining=50: merges fit (30+20=50), but +10 consolidation delta = 60 > 50!
	if _, err := v.ValidateConsolidationProposal(tightSt2, buildCascadeCons("cons-over-total")); !errors.Is(err, revision.ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded when total consolidation+merges (60) > remaining (50), got %v", err)
	}
	// Duplicate embedded proposal ID rejected.
	dupCons := buildCascadeCons("cons-dup-sub")
	dupCons.Merges[1].ProposalID = dupCons.Merges[0].ProposalID
	if _, err := v.ValidateConsolidationProposal(h.state, dupCons); !errors.Is(err, revision.ErrDuplicatedCharge) {
		t.Fatalf("expected ErrDuplicatedCharge on duplicate embedded merge proposal_id, got %v", err)
	}

	// 2. Valid cascading multi-merge compiles topologically (m34 before m12, m12->m34, not dead t3!).
	cons := buildCascadeCons("cons-cascade-ok")
	prepared, err := revision.CompileConsolidation(h.state, cons, v)
	if err != nil {
		t.Fatalf("CompileConsolidation cascading merges failed: %v", err)
	}
	if prepared.BudgetDeltaUnits != 60 || len(prepared.BudgetCharges) != 3 {
		t.Fatalf("expected total BudgetDeltaUnits=60 across 3 charges, got delta=%d charges=%+v",
			prepared.BudgetDeltaUnits, prepared.BudgetCharges)
	}
	if len(prepared.RevisionChunks) != 1 || len(prepared.RevisionChunks[0].TaskNames) != 3 {
		t.Fatalf("expected 1 chunk with 3 specs [m34, m12, final_cascade], got %+v", prepared.RevisionChunks)
	}
	chunk := prepared.RevisionChunks[0]
	if chunk.TaskNames[0] != "m34" || chunk.TaskNames[1] != "m12" || chunk.TaskNames[2] != "final_cascade" {
		t.Fatalf("expected topological chunk order [m34, m12, final_cascade], got %v", chunk.TaskNames)
	}
	m34ID := chunk.Specs[0].ID()
	m12Spec := chunk.Specs[1]
	if len(m12Spec.PlannedDependencies) != 1 || m12Spec.PlannedDependencies[0].TaskID != m34ID {
		t.Fatalf("m12 PlannedDependencies must point to m34 (%s), not dead t3 (%s); got %+v",
			m34ID, specT3.ID(), m12Spec.PlannedDependencies)
	}

	// 3. Apply to real GoalStore, verify offline, verify Nexum ReadyTasks progression, and verify budget deductions!
	res, err := h.coord.Apply(context.Background(), prepared)
	if err != nil {
		t.Fatalf("Apply cascading consolidation: %v", err)
	}
	livePlan, err := h.goals.View(h.goalID)
	if err != nil {
		t.Fatalf("GoalStore.View: %v", err)
	}
	if err := nex.VerifyGoalPlan(livePlan, h.goalID, res.NewPlanHead); err != nil {
		t.Fatalf("VerifyGoalPlan failed: %v", err)
	}

	post, err := h.proj.LoadGraphState(context.Background(), h.state.SwarmID)
	if err != nil {
		t.Fatalf("LoadGraphState: %v", err)
	}
	if post.Tasks["m12"].Deps[0].TaskName != "m34" {
		t.Fatalf("expected projected m12 dep rewritten to m34, got %+v", post.Tasks["m12"].Deps)
	}
	if post.Budget.ReservedUnits != h.state.Budget.ReservedUnits+60 {
		t.Fatalf("expected ReservedUnits += 60 (%d), got %d", h.state.Budget.ReservedUnits+60, post.Budget.ReservedUnits)
	}
	for _, id := range []string{"cons-cascade-ok", "m-merge-12", "m-merge-34"} {
		if _, ok := post.Budget.ChargedActionIDs[id]; !ok {
			t.Fatalf("expected %q recorded in Budget.ChargedActionIDs, got %+v", id, post.Budget.ChargedActionIDs)
		}
	}

	// Verify Nexum ReadyTasks scheduling: upstream_build -> m34 -> m12 -> final_cascade (r2).
	completed := map[string]nex.TaskOutcome{upID: nex.TaskAccepted}
	readyIDs := func(c map[string]nex.TaskOutcome) map[string]bool {
		m := make(map[string]bool)
		for _, ts := range livePlan.ReadyTasks(c) {
			m[ts.ID()] = true
		}
		return m
	}
	r1 := readyIDs(completed)
	if !r1[m34ID] || r1[m12Spec.ID()] || r1[post.Tasks["final_cascade"].TaskID] {
		t.Fatalf("expected only m34 ready after upstream_build (not m12/final_cascade)")
	}
	completed[m34ID] = nex.TaskAccepted
	r2 := readyIDs(completed)
	if !r2[m12Spec.ID()] || r2[post.Tasks["final_cascade"].TaskID] {
		t.Fatalf("expected m12 ready after m34 accepted (not final_cascade)")
	}
	completed[m12Spec.ID()] = nex.TaskAccepted
	r3 := readyIDs(completed)
	if !r3[post.Tasks["final_cascade"].TaskID] {
		t.Fatalf("expected re-anchored final_cascade r2 ready after m12 accepted")
	}
}

// TestDissent3_TransitiveDownstreamActiveLeaseAndOpTokenRejectedAtValidation
// verifies that active leases or active operation tokens on transitively
// downstream tasks (which would be re-anchored into RevisionChunks) are
// rejected immediately during validation and compilation, not deferred to Apply.
func TestDissent3_TransitiveDownstreamActiveLeaseAndOpTokenRejectedAtValidation(t *testing.T) {
	h := newTestHarness(t)

	t.Run("split rejects transitive downstream active lease at Validate and Compile", func(t *testing.T) {
		st := h.state.Clone()
		// validate_runtime_adapters -> release_evidence (direct) -> final_signoff (transitive leaf!)
		st.Tasks["final_signoff"].Status = revision.StatusLeased
		st.Tasks["final_signoff"].ActiveLease = &revision.ActiveLeaseInfo{
			LeaseID:    "lease-leaf-1",
			MemberName: "worker-01",
			MemberRole: contract.RoleWorker,
			Generation: 1,
		}
		v := revision.NewValidator(revision.ValidatorConfig{
			GraphProvider: func(swarmID string) (*revision.GraphState, bool) {
				if swarmID == st.SwarmID {
					cp := st.Clone()
					return &cp, true
				}
				return nil, false
			},
		})
		prop := buildRealMatrixSplit(t, st, "prop-transitive-lease")
		if _, err := v.ValidateSplitJoinProposal(st, prop); !errors.Is(err, revision.ErrActiveLeaseMutation) || !errors.Is(err, contract.ErrActiveLeaseRewrite) {
			t.Fatalf("ValidateSplitJoinProposal must reject transitive active lease, got %v", err)
		}
		if _, err := revision.CompileSplitJoin(st, prop, v); !errors.Is(err, revision.ErrActiveLeaseMutation) {
			t.Fatalf("CompileSplitJoin must reject transitive active lease, got %v", err)
		}
		// Also check contract.GraphMutationValidator path with GraphProvider.
		fixtures, _ := contract.LoadGoldenFixtures()
		snap := fixtures.FivePlusSixty.Cases[1].Snapshot.Clone()
		snap.SwarmID = st.SwarmID
		snap.PlanHead = st.PlanHead
		snap.TaskGenerations = map[string]uint64{"validate_runtime_adapters": st.Tasks["validate_runtime_adapters"].Generation}
		snap.Frontier.ActiveLeases = nil
		if err := v.ValidateSplit(snap, prop.ToContractSplitSpec(st.Tasks["validate_runtime_adapters"])); !errors.Is(err, revision.ErrActiveLeaseMutation) {
			t.Fatalf("contract.ValidateSplit(GraphProvider) must reject transitive active lease, got %v", err)
		}
	})

	t.Run("split rejects transitive downstream in-flight operation token at Validate and Compile", func(t *testing.T) {
		st := h.state.Clone()
		st.Tasks["final_signoff"].ActiveOperationToken = 77
		v := revision.NewValidator(revision.ValidatorConfig{})
		prop := buildRealMatrixSplit(t, st, "prop-transitive-optok")
		if _, err := v.ValidateSplitJoinProposal(st, prop); !errors.Is(err, revision.ErrOperationInFlight) || !errors.Is(err, contract.ErrRequestConflict) {
			t.Fatalf("ValidateSplitJoinProposal must reject transitive op token, got %v", err)
		}
		if _, err := revision.CompileSplitJoin(st, prop, v); !errors.Is(err, revision.ErrOperationInFlight) {
			t.Fatalf("CompileSplitJoin must reject transitive op token, got %v", err)
		}
	})

	t.Run("merge rejects transitive downstream active lease at Validate and Compile", func(t *testing.T) {
		st := h.state.Clone()
		// lint_a, lint_b -> lint_report (direct) -> lint_publish (transitive leaf!)
		st.Tasks["lint_publish"] = &revision.TaskNode{
			Name:           "lint_publish",
			PlanRegistered: true,
			Kind:           revision.TaskKindImplementation,
			Status:         revision.StatusLeased,
			Deps: []revision.TaskEdge{
				{TaskName: "lint_report", Slot: "output", Outcome: nex.TaskAccepted, Required: true},
			},
			ActiveLease: &revision.ActiveLeaseInfo{
				LeaseID:    "lease-lint-pub",
				MemberName: "worker-02",
				MemberRole: contract.RoleWorker,
				Generation: 1,
			},
			Generation: 1,
		}
		st.TaskOrder = append(st.TaskOrder, "lint_publish")

		v := revision.NewValidator(revision.ValidatorConfig{
			GraphProvider: func(swarmID string) (*revision.GraphState, bool) {
				if swarmID == st.SwarmID {
					cp := st.Clone()
					return &cp, true
				}
				return nil, false
			},
		})
		m := buildValidLintMerge(st, "merge-transitive-lease")
		if _, err := v.ValidateMergeProposal(st, m); !errors.Is(err, revision.ErrActiveLeaseMutation) {
			t.Fatalf("ValidateMergeProposal must reject transitive active lease, got %v", err)
		}
		if _, err := revision.CompileMerge(st, m, v); !errors.Is(err, revision.ErrActiveLeaseMutation) {
			t.Fatalf("CompileMerge must reject transitive active lease, got %v", err)
		}
		fixtures, _ := contract.LoadGoldenFixtures()
		snap := fixtures.FivePlusSixty.Cases[1].Snapshot.Clone()
		snap.SwarmID = st.SwarmID
		snap.PlanHead = st.PlanHead
		snap.TaskGenerations = map[string]uint64{"lint_a": 1, "lint_b": 1}
		snap.Frontier.ActiveLeases = nil
		if err := v.ValidateMerge(snap, m.ToContractMergeSpec(&st)); !errors.Is(err, revision.ErrActiveLeaseMutation) {
			t.Fatalf("contract.ValidateMerge(GraphProvider) must reject transitive active lease, got %v", err)
		}
	})
}

// TestDissent4_SplitChildAndHandoffWitnessIndependence verifies that:
//   - Split children with c.Verification != nil cannot weaken parent verification policy.
//   - Split children with c.Verification == nil still enforce witness independence
//     and non-verifier assignment on c.AssignedMember (preventing self-witnessing).
//   - Consolidation handoffs reject transferring a task to a member listed in
//     dstTask.Verification.RequiredWitnesses and reject author self-review even
//     when h.ToMember is absent from snap.Members.
func TestDissent4_SplitChildAndHandoffWitnessIndependence(t *testing.T) {
	h := newTestHarness(t)
	v := revision.NewValidator(revision.ValidatorConfig{})

	t.Run("split child with explicit Verification cannot weaken parent policy", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-child-weaken-verif")
		p.Children[0].Verification = &revision.VerificationPolicy{
			MinWitnessCount:   1,
			RequiredWitnesses: []string{"witness-1"},
			DissentPolicy:     revision.DissentPolicyRecord,
		}
		if _, err := v.ValidateSplitJoinProposal(h.state, p); !errors.Is(err, revision.ErrReviewPolicyWeakened) {
			t.Fatalf("expected ErrReviewPolicyWeakened for weakened child Verification, got %v", err)
		}
		if _, err := revision.CompileSplitJoin(h.state, p, v); !errors.Is(err, revision.ErrReviewPolicyWeakened) {
			t.Fatalf("CompileSplitJoin must reject weakened child Verification, got %v", err)
		}
	})

	t.Run("split child with nil Verification rejects self-witnessing and RoleVerifier assignment", func(t *testing.T) {
		// Case A: AssignedMember is a RoleVerifier in parent.Verification.RequiredWitnesses.
		pVerifier := buildRealMatrixSplit(t, h.state, "prop-child-nil-verif-verifier")
		pVerifier.Children[0].Verification = nil
		pVerifier.Children[0].AssignedMember = "witness-1"
		if _, err := v.ValidateSplitJoinProposal(h.state, pVerifier); !errors.Is(err, revision.ErrWitnessIndependenceViolation) {
			t.Fatalf("expected ErrWitnessIndependenceViolation assigning child to witness-1, got %v", err)
		}

		// Case B: AssignedMember is a non-RoleVerifier peer worker listed in inherited parent.Verification.RequiredWitnesses.
		stPeer := h.state.Clone()
		stPeer.Tasks["validate_runtime_adapters"].Verification.RequiredWitnesses = []string{"worker-02", "witness-1"}
		pPeer := buildRealMatrixSplit(t, stPeer, "prop-child-nil-verif-peer")
		pPeer.Children[0].Verification = nil
		pPeer.Children[0].AssignedMember = "worker-02"
		if _, err := v.ValidateSplitJoinProposal(stPeer, pPeer); !errors.Is(err, revision.ErrWitnessIndependenceViolation) {
			t.Fatalf("expected ErrWitnessIndependenceViolation assigning child to inherited peer witness worker-02, got %v", err)
		}
	})

	t.Run("consolidation handoff rejects self-witnessing peer in RequiredWitnesses", func(t *testing.T) {
		st := h.state.Clone()
		st.Tasks["lint_a"].Verification.RequiredWitnesses = []string{"worker-01"}
		cons := revision.ConsolidationProposal{
			ProposalID: "cons-handoff-self-witness",
			SwarmID:    st.SwarmID,
			Actor:      coordinatorActor(),
			Preconditions: revision.RevisionPreconditions{
				ExpectedPlanHead:      st.PlanHead,
				ExpectedPlanHeight:    st.PlanHeight,
				ExpectedSteeringEpoch: st.SteeringEpoch,
			},
			Reason: "attempt handoff to member listed in dstTask RequiredWitnesses",
			Handoffs: []revision.SafeHandoffSpec{
				{
					HandoffID:         "ho-self-w-1",
					FromTaskName:      "lint_a",
					FromMember:        "worker-02",
					FromGeneration:    1,
					ToTaskName:        "lint_a",
					ToMember:          "worker-01",
					CheckpointDigest:  nex.Hash("cp-self-w"),
					SafePointVerified: true,
				},
			},
		}
		if _, err := v.ValidateConsolidationProposal(st, cons); !errors.Is(err, revision.ErrWitnessIndependenceViolation) {
			t.Fatalf("expected ErrWitnessIndependenceViolation for handoff to RequiredWitnesses member worker-01, got %v", err)
		}
	})

	t.Run("consolidation handoff rejects author self-review even when ToMember absent from Members", func(t *testing.T) {
		st := h.state.Clone()
		st.Tasks["ext_review"] = &revision.TaskNode{
			Name:         "ext_review",
			Kind:         revision.TaskKindReview,
			Status:       revision.StatusUnclaimed,
			AuthorMember: "unlisted-author",
			Generation:   1,
		}
		st.TaskOrder = append(st.TaskOrder, "ext_review")
		cons := revision.ConsolidationProposal{
			ProposalID: "cons-handoff-unlisted-author",
			SwarmID:    st.SwarmID,
			Actor:      coordinatorActor(),
			Preconditions: revision.RevisionPreconditions{
				ExpectedPlanHead:      st.PlanHead,
				ExpectedPlanHeight:    st.PlanHeight,
				ExpectedSteeringEpoch: st.SteeringEpoch,
			},
			Reason: "attempt review handoff to unlisted author",
			Handoffs: []revision.SafeHandoffSpec{
				{
					HandoffID:         "ho-unlisted-1",
					FromTaskName:      "ext_review",
					FromMember:        "witness-1",
					FromGeneration:    1,
					ToTaskName:        "ext_review",
					ToMember:          "unlisted-author",
					CheckpointDigest:  nex.Hash("cp-unlisted"),
					SafePointVerified: true,
				},
			},
		}
		if _, err := v.ValidateConsolidationProposal(st, cons); !errors.Is(err, revision.ErrWitnessIndependenceViolation) {
			t.Fatalf("expected ErrWitnessIndependenceViolation for unlisted author review handoff, got %v", err)
		}
	})
}



