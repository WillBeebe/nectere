package swarm

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/fidestest"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestLocalStandingStore_RecordDeltaDedupeStreaksAndClamping(t *testing.T) {
	store := NewLocalStandingStore()
	const (
		workerID    = "worker-pub-1"
		principalID = "principal-pub-1"
		peerID      = "comlink-peer-1"
	)
	store.BindPrincipal(workerID, principalID)

	// Invalid / empty inputs are ignored fail-closed.
	wantTrue(t, !store.RecordDelta(StandingDelta{WorkerPubID: workerID, Outcome: nex.TaskAccepted}), "empty result_hash must be ignored")
	wantTrue(t, !store.RecordDelta(StandingDelta{ResultHash: "res-0", Outcome: nex.TaskAccepted}), "empty subject keys must be ignored")
	wantTrue(t, !store.RecordDelta(StandingDelta{ResultHash: "res-0", WorkerPubID: workerID, Outcome: nex.TaskOutcome("bogus")}), "unknown outcome must be ignored")
	_, found := store.LookupSubject(workerID)
	wantTrue(t, !found, "rejected deltas must leave store untouched")

	// Apply a rejection with dissent and verify replay deduplication (settlement replay hazard).
	rejDelta := StandingDelta{
		ResultHash:       "res-rej-1",
		WorkerPubID:      workerID,
		ComlinkPeerPubID: peerID,
		Outcome:          nex.TaskRejected,
		WithDissent:      true,
		ObservedAt:       time.Date(2026, 12, 23, 20, 0, 0, 0, time.UTC),
	}
	wantTrue(t, store.RecordDelta(rejDelta), "first RecordDelta must apply")
	wantTrue(t, !store.RecordDelta(rejDelta), "replayed result_hash must be deduplicated")

	// All three keys (workerID, bound principalID, comlinkPeerPubID) updated identically once.
	for _, key := range []string{workerID, principalID, peerID} {
		sum, ok := store.LookupSubject(key)
		wantTrue(t, ok, "expected standing for %s", key)
		wantEq(t, sum.Rejected, uint64(1), "rejected for "+key)
		wantEq(t, sum.WithDissent, uint64(1), "with_dissent for "+key)
		wantEq(t, sum.RecentRejectStreak, 1, "reject streak must not double-count on replay for "+key)
	}

	// Second rejection triggers streak=2 floor (MinWitnessCount=2, block_fast=true).
	wantTrue(t, store.RecordDelta(StandingDelta{
		ResultHash:       "res-rej-2",
		WorkerPubID:      workerID,
		ComlinkPeerPubID: peerID,
		Outcome:          nex.TaskRejected,
	}), "second reject must apply")
	floor := store.WitnessFloor(workerID)
	wantEq(t, floor.MinWitnessCount, 2, "streak=2 floor")
	wantTrue(t, floor.RequireBlockFast, "streak=2 must require block_fast")

	// Breach escalates severe scrutiny (MinWitnessCount=3 on 3rd consecutive reject).
	wantTrue(t, store.RecordDelta(StandingDelta{
		ResultHash:  "res-breach-1",
		WorkerPubID: workerID,
		Outcome:     nex.TaskRejected,
		Breach:      true,
	}), "breach must apply")
	floor3 := store.WitnessFloor(workerID)
	wantEq(t, floor3.MinWitnessCount, 3, "streak=3 floor")
	wantTrue(t, floor3.RequireBlockFast, "streak=3 must require block_fast")

	// Incomplete closeout increments Incomplete without altering RecentRejectStreak.
	wantTrue(t, store.RecordDelta(StandingDelta{
		ResultHash:  "res-inc-1",
		WorkerPubID: workerID,
		Outcome:     nex.TaskIncomplete,
	}), "incomplete must apply")
	sumInc, _ := store.LookupSubject(workerID)
	wantEq(t, sumInc.Incomplete, uint64(1), "incomplete count")
	wantEq(t, sumInc.RecentRejectStreak, 3, "incomplete preserves reject streak")

	// Clamping to [-150..+150] under extreme penalties and extreme acceptances.
	for i := 0; i < 20; i++ {
		store.RecordDelta(StandingDelta{
			ResultHash:  fmt.Sprintf("res-heavy-rej-%d", i),
			WorkerPubID: workerID,
			Outcome:     nex.TaskRejected,
			Breach:      true,
			WithDissent: true,
		})
	}
	penMap := store.PlacementPenalties([]string{workerID, peerID})
	wantEq(t, penMap[workerID], StandingPlacementDeltaMin, "extreme penalty must clamp to -150")

	const healthyPeer = "healthy-peer-1"
	for i := 0; i < 30; i++ {
		store.RecordDelta(StandingDelta{
			ResultHash:       fmt.Sprintf("res-acc-%d", i),
			ComlinkPeerPubID: healthyPeer,
			Outcome:          nex.TaskAccepted,
		})
	}
	allPen := store.PlacementPenalties(nil)
	wantEq(t, allPen[healthyPeer], StandingPlacementDeltaMax, "extreme acceptance must clamp to +150")
	for id, delta := range allPen {
		wantTrue(t, delta >= StandingPlacementDeltaMin && delta <= StandingPlacementDeltaMax,
			"delta for %s out of bounds: %d", id, delta)
	}

	// Clean acceptance resets RecentRejectStreak on a fresh worker.
	const recovering = "worker-recover-1"
	store.RecordDelta(StandingDelta{ResultHash: "rec-r1", WorkerPubID: recovering, Outcome: nex.TaskRejected})
	store.RecordDelta(StandingDelta{ResultHash: "rec-r2", WorkerPubID: recovering, Outcome: nex.TaskRejected})
	wantEq(t, store.WitnessFloor(recovering).MinWitnessCount, 2, "pre-recovery floor")
	store.RecordDelta(StandingDelta{ResultHash: "rec-a1", WorkerPubID: recovering, Outcome: nex.TaskAccepted})
	store.RecordDelta(StandingDelta{ResultHash: "rec-a2", WorkerPubID: recovering, Outcome: nex.TaskAccepted})
	recSum, _ := store.LookupSubject(recovering)
	wantEq(t, recSum.RecentRejectStreak, 0, "acceptance clears reject streak")
	wantEq(t, store.WitnessFloor(recovering).MinWitnessCount, 0, "recovered worker returns to baseline floor")
}

func TestLocalStandingStore_AutoIndexVerifiedHandoffsAndConcurrentReplay(t *testing.T) {
	f := fidestest.New(t)
	rej := f.Handoff(t, 1, nex.TaskRejected, true)
	inc := f.Handoff(t, 2, nex.TaskIncomplete, false)
	acc := f.Handoff(t, 3, nex.TaskAccepted, true)
	workerID := acc.Claim.WorkerID
	swarmID := "swm-fides-auto-index-test"

	// Forged handoff must fail closed without mutating standing store.
	bad := acc
	bad.Result.Outcome = nex.TaskRejected
	indexOutcomeHandoff(swarmID, bad, nex.Hash(acc.Result), false)
	_, ok := standingStoreForSwarm(swarmID).LookupSubject(workerID)
	wantTrue(t, !ok, "forged handoff must not pollute auto-standing store")

	// Replay every verified terminal outcome concurrently (including TaskRejected & TaskIncomplete!).
	handoffs := []nex.TaskHandoffV3{rej, inc, acc}
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, h := range handoffs {
				indexOutcomeHandoff(swarmID, h, nex.Hash(h.Result), false)
			}
		}()
	}
	wg.Wait()

	sum, ok := standingStoreForSwarm(swarmID).LookupSubject(workerID)
	wantTrue(t, ok, "expected auto-indexed standing summary for worker")
	wantEq(t, sum.Accepted, uint64(1), "auto-indexed accepted count")
	wantEq(t, sum.Rejected, uint64(1), "auto-indexed rejected count")
	wantEq(t, sum.Incomplete, uint64(1), "auto-indexed incomplete count")
	wantEq(t, sum.WithDissent, uint64(2), "auto-indexed dissent count")
}

func TestStandingWitnessFloorLocked_MonotonicEscalationAndGuidedPreservation(t *testing.T) {
	t.Run("BumpsWitnessCountAndBlockFastWithoutWeakeningExplicitPolicy", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-fides-floor-1", "Fides Witness Floor", "Escalate witness floor on poor standing",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DefaultWitnessCount = 1
				r.DefaultWitnessStrategy = "least_loaded"
			},
		)
		w := f.spawn("w1", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "gemini-3-pro")
		f.spawn("v2", RoleVerifier, "claude-opus-4-6")
		f.spawn("v3", RoleVerifier, "gpt-5.4")

		// Baseline healthy/unknown worker gets 1 witness and stays "block".
		f.task("t_base", "Baseline task")
		baseClaim, err := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:         f.id,
			CallerConvID:    w.ConversationID,
			TaskName:        "t_base",
			AllowMultiLease: true,
		})
		noErr(t, err, "baseline ClaimTask")
		wantEq(t, len(baseClaim.RequiredWitnesses), 1, "baseline witness count")
		ls := f.live()
		ls.mu.Lock()
		basePolicy := ls.aggregate.Task("t_base").DissentPolicy
		ls.mu.Unlock()
		wantEq(t, basePolicy, "block", "baseline task must stay block")

		// Record 2 consecutive rejections for w1's PublicID -> monotonic floor bumps 1 -> 2 + block_fast.
		f.mgr.StandingStore().RecordDelta(StandingDelta{ResultHash: "f-r1", WorkerPubID: w.PublicID, Outcome: nex.TaskRejected})
		f.mgr.StandingStore().RecordDelta(StandingDelta{ResultHash: "f-r2", WorkerPubID: w.PublicID, Outcome: nex.TaskRejected})

		f.task("t_escalated", "Escalated task")
		escClaim, err := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:         f.id,
			CallerConvID:    w.ConversationID,
			TaskName:        "t_escalated",
			AllowMultiLease: true,
		})
		noErr(t, err, "escalated ClaimTask")
		wantEq(t, len(escClaim.RequiredWitnesses), 2, "standing floor must bump wantCount from 1 to 2")
		ls.mu.Lock()
		escPolicy := ls.aggregate.Task("t_escalated").DissentPolicy
		ls.mu.Unlock()
		wantEq(t, escPolicy, "block_fast", "standing floor must upgrade non-explicit dissent_policy to block_fast")

		// Explicit dissent_policy="record" is respected (never silently clobbered).
		f.task("t_explicit_rec", "Explicit record task", func(r *CreateTaskRequest) {
			r.DissentPolicy = "record"
		})
		expClaim, err := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:         f.id,
			CallerConvID:    w.ConversationID,
			TaskName:        "t_explicit_rec",
			AllowMultiLease: true,
		})
		noErr(t, err, "explicit record ClaimTask")
		wantEq(t, len(expClaim.RequiredWitnesses), 2, "standing floor still bumps witness count")
		ls.mu.Lock()
		expPolicy := ls.aggregate.Task("t_explicit_rec").DissentPolicy
		ls.mu.Unlock()
		wantEq(t, expPolicy, "record", "explicit dissent_policy must be preserved")

		// Third consecutive rejection bumps floor to 3 witnesses.
		f.mgr.StandingStore().RecordDelta(StandingDelta{ResultHash: "f-r3", WorkerPubID: w.PublicID, Outcome: nex.TaskRejected, Breach: true})
		f.task("t_severe", "Severe task")
		sevClaim, err := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:         f.id,
			CallerConvID:    w.ConversationID,
			TaskName:        "t_severe",
			AllowMultiLease: true,
		})
		noErr(t, err, "severe ClaimTask")
		wantEq(t, len(sevClaim.RequiredWitnesses), 3, "streak=3/breach floor must bump wantCount to 3")
	})

	t.Run("PreservesGuidedVerificationBlockedErrorAndNoPartialMutationOnError", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "1")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-fides-guided", "Fides Guided Floor", "Preserve GuidedVerificationBlockedError on standing floor",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.GuidedReview = true
				r.DefaultWitnessCount = 1
				r.DefaultWitnessStrategy = "least_loaded"
			},
		)
		w := f.spawn("w1", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "gemini-3-pro") // only 1 verifier enrolled!

		// Breach raises standing floor to 2 witnesses.
		f.mgr.StandingStore().RecordDelta(StandingDelta{
			ResultHash:  "guided-breach-1",
			WorkerPubID: w.PublicID,
			Outcome:     nex.TaskRejected,
			Breach:      true,
		})

		// 1. Default selection with only 1 verifier MUST fail closed with GuidedVerificationBlockedError
		//    and leave both the passed *TaskRecord and aggregate task completely unmutated!
		f.task("t_guided_auto", "Guided escalated auto task")
		ls := f.live()
		ls.mu.Lock()
		autoRec := ls.aggregate.Task("t_guided_auto")
		_, err := f.mgr.selectWitnessesWithPolicyLocked(ls, autoRec, "w1", ClaimTaskRequest{})
		ls.mu.Unlock()
		requireGuidedBlockedErr(t, err, "insufficient_verifiers")
		wantTrue(t, autoRec.DissentPolicy != "block_fast", "failed select must NOT mutate passed TaskRecord.DissentPolicy, got %q", autoRec.DissentPolicy)

		_, err = f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:         f.id,
			CallerConvID:    w.ConversationID,
			TaskName:        "t_guided_auto",
			AllowMultiLease: true,
		})
		requireGuidedBlockedErr(t, err, "insufficient_verifiers")
		ls.mu.Lock()
		autoAgg := ls.aggregate.Task("t_guided_auto")
		ls.mu.Unlock()
		wantTrue(t, autoAgg.DissentPolicy != "block_fast", "failed ClaimTask must NOT mutate aggregate DissentPolicy, got %q", autoAgg.DissentPolicy)
		wantEq(t, autoAgg.Status, TaskStatusUnclaimed, "blocked task must remain unclaimed")

		// 2. Explicit singular witness cannot weaken standing floor under guided review -> policy_weakening_blocked.
		f.task("t_guided_single", "Guided singular attempt")
		ls.mu.Lock()
		singleRec := ls.aggregate.Task("t_guided_single")
		_, err = f.mgr.selectWitnessesWithPolicyLocked(ls, singleRec, "w1", ClaimTaskRequest{Witness: "v1"})
		ls.mu.Unlock()
		requireGuidedBlockedErr(t, err, "policy_weakening_blocked")
		wantTrue(t, singleRec.DissentPolicy != "block_fast", "blocked singular select must NOT mutate passed TaskRecord.DissentPolicy, got %q", singleRec.DissentPolicy)

		// 3. Recovery: enrolling a second verifier unblocks ClaimTask cleanly and commits block_fast.
		f.spawn("v2", RoleVerifier, "claude-opus-4-6")
		recoveredClaim, err := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:         f.id,
			CallerConvID:    w.ConversationID,
			TaskName:        "t_guided_auto",
			AllowMultiLease: true,
		})
		noErr(t, err, "recovery ClaimTask after enrolling second verifier")
		wantEq(t, len(recoveredClaim.RequiredWitnesses), 2, "recovered witness count")
		ls.mu.Lock()
		recoveredPol := ls.aggregate.Task("t_guided_auto").DissentPolicy
		ls.mu.Unlock()
		wantEq(t, recoveredPol, "block_fast", "recovered ClaimTask must commit block_fast")
	})

	t.Run("SelectHostForTaskProfileAutoPopulatesPeerStandingDeltas", func(t *testing.T) {
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-fides-place", "Fides Placement Feed", "Populate PeerStandingDeltas from LocalStandingStore",
			func(r *InitSwarmRequest) { r.AutoDispatch = boolPtr(false) },
		)
		const badPeer = "peer-standing-bad"
		f.mgr.StandingStore().RecordDelta(StandingDelta{
			ResultHash:       "place-breach-1",
			ComlinkPeerPubID: badPeer,
			Outcome:          nex.TaskRejected,
			Breach:           true,
		})
		fed := &modeATaskProfileFed{
			selectFn: func(req RemoteHostProfileRequest) (RemoteHostProfileSelection, error) {
				return RemoteHostProfileSelection{Local: true, Peer: "local", Reason: "ok"}, nil
			},
		}
		f.mgr.SetFederationDispatcher(fed)
		_, err := f.mgr.selectHostForTaskProfile(RemoteHostProfileRequest{SwarmID: f.id})
		noErr(t, err, "selectHostForTaskProfile")
		lastReq, ok := fed.lastReq()
		wantTrue(t, ok, "expected captured RemoteHostProfileRequest")
		wantTrue(t, lastReq.PeerStandingDeltas[badPeer] < 0 && lastReq.PeerStandingDeltas[badPeer] >= StandingPlacementDeltaMin,
			"expected clamped negative standing delta for %s, got %+v", badPeer, lastReq.PeerStandingDeltas)
	})

	t.Run("AutoBindsRemoteWorkerComlinkPeerFromClaimThroughSettlementToPlacement", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-fides-e2e", "Fides Comlink Auto-Bind", "Auto-bind remote worker ComlinkPeer on claim",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DefaultWitnessCount = 1
				r.DefaultWitnessStrategy = "least_loaded"
			},
		)
		fidesFix := fidestest.New(t)
		rejHandoff := fidesFix.Handoff(t, 1, nex.TaskRejected, true)
		const remotePeer = "peer-auto-bound-west"

		w := f.spawn("w_remote", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "gemini-3-pro")
		ls := f.live()
		ls.mu.Lock()
		editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) {
			m.PublicID = rejHandoff.Claim.WorkerID
			m.ComlinkPeer = remotePeer
		})
		ls.mu.Unlock()

		// Claim-time witness selection auto-binds swarm store and (workerPubID -> remotePeer).
		f.task("t_remote", "Remote worker task")
		_, err := selectGuidedForTest(t, f, "t_remote", w.Name, ClaimTaskRequest{})
		noErr(t, err, "select remote task witnesses")

		// Settlement projection indexes verified rejection -> updates both workerPubID and remotePeer.
		indexOutcomeHandoff(f.id, rejHandoff, nex.Hash(rejHandoff.Result), false)

		peerSum, ok := f.mgr.StandingStore().LookupSubject(remotePeer)
		wantTrue(t, ok, "expected auto-indexed standing under remote ComlinkPeer %s", remotePeer)
		wantEq(t, peerSum.Rejected, uint64(1), "peer rejected count")
		wantEq(t, peerSum.WithDissent, uint64(1), "peer dissent count")

		fed := &modeATaskProfileFed{
			selectFn: func(req RemoteHostProfileRequest) (RemoteHostProfileSelection, error) {
				return RemoteHostProfileSelection{Local: true, Peer: "local", Reason: "ok"}, nil
			},
		}
		f.mgr.SetFederationDispatcher(fed)
		_, err = f.mgr.selectHostForTaskProfile(RemoteHostProfileRequest{SwarmID: f.id})
		noErr(t, err, "selectHostForTaskProfile after auto-bind")
		lastReq, ok := fed.lastReq()
		wantTrue(t, ok, "expected captured RemoteHostProfileRequest")
		wantTrue(t, lastReq.PeerStandingDeltas[remotePeer] < 0,
			"expected negative advisory delta for auto-bound %s, got %+v", remotePeer, lastReq.PeerStandingDeltas)
	})
}
