package runtime_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
)

func openRawSQLiteForTest(t *testing.T, dbPath string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open raw sqlite: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, pragma := range []string{
		"PRAGMA journal_mode=WAL",
		"PRAGMA synchronous=FULL",
		"PRAGMA foreign_keys=ON",
		"PRAGMA busy_timeout=5000",
	} {
		if _, err := db.Exec(pragma); err != nil {
			t.Fatalf("pragma %s: %v", pragma, err)
		}
	}
	return db
}

func makeN03SampleSnapshotAndBatch(swarmID, decisionID, actionID, triggerID string) (contract.DecisionSnapshot, contract.DecisionBatch, []contract.Action) {
	now := time.Date(2026, 12, 27, 20, 0, 0, 0, time.UTC)
	snap := contract.DecisionSnapshot{
		SchemaVersion:     contract.SchemaVersion,
		VocabularyVersion: contract.VocabularyVersion,
		VocabularyDigest:  contract.VocabularyDigest(),
		SnapshotID:        "snap:" + decisionID,
		TriggerEventID:    triggerID,
		TriggerPhase:      contract.PhasePostTurn,
		ObservedAt:        now,
		BootID:            "boot-n03",
		BootElapsed:       time.Second,
		SwarmID:           swarmID,
		RootSwarmID:       swarmID,
		PlanHead:          "plan-head-1",
		TaskGenerations:   map[string]uint64{"t1": 2},
		WorkforceRev:      1,
		DemandRev:         1,
		PolicyVersion:     "n03-test-v1",
		Pool: contract.PoolCapacitySnapshot{
			PoolID:          "pool-n03",
			PoolIncarnation: "inc-n03",
			OwnerEpoch:      1,
		},
		TrustedSource: true,
	}
	act := contract.Action{
		ActionID:      actionID,
		Kind:          contract.ActionStartVerification,
		AuthorityMode: contract.AuthorityAutoApply,
		Subject:       contract.ActionSubject{TaskName: "t1"},
		Params:        contract.ActionParams{ReviewTaskNames: []string{"t1"}},
		Preconditions: contract.ActionPreconditions{
			ExpectedPlanHead:     "plan-head-1",
			ExpectedWorkforceRev: 1,
			ExpectedDemandRev:    1,
		},
	}
	batch := contract.DecisionBatch{
		SchemaVersion:        contract.SchemaVersion,
		VocabularyVersion:    contract.VocabularyVersion,
		VocabularyDigest:     contract.VocabularyDigest(),
		DecisionID:           decisionID,
		SnapshotID:           snap.SnapshotID,
		SnapshotDigest:       "digest-" + decisionID,
		PolicyVersion:        "n03-test-v1",
		ExpectedPlanHead:     "plan-head-1",
		ExpectedWorkforceRev: 1,
		ExpectedDemandRev:    1,
		Actions:              []contract.Action{act},
	}
	return snap, batch, []contract.Action{act}
}

func TestN03MigrationPreUpgradeInterruptedAndRetry(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "pre_upgrade.db")

	// Seed a genuinely pre-migration database with ONLY the legacy 5 tables and
	// 1 historical legacy decision + 1 pending legacy outbox row.
	rawDB := openRawSQLiteForTest(t, dbPath)
	preSchema := `
CREATE TABLE turn_observations (
	seq_order INTEGER PRIMARY KEY AUTOINCREMENT,
	source TEXT NOT NULL, event_id TEXT NOT NULL, swarm_id TEXT NOT NULL,
	runtime TEXT NOT NULL, session_incarnation TEXT NOT NULL,
	member_name TEXT NOT NULL DEFAULT '', monotonic_seq INTEGER NOT NULL,
	phase TEXT NOT NULL, record_json TEXT NOT NULL, recorded_at_ns INTEGER NOT NULL,
	UNIQUE (source, event_id)
);
CREATE TABLE decisions (
	seq_order INTEGER PRIMARY KEY AUTOINCREMENT,
	decision_id TEXT NOT NULL UNIQUE, swarm_id TEXT NOT NULL,
	trigger_source TEXT NOT NULL, trigger_event_id TEXT NOT NULL,
	snapshot_id TEXT NOT NULL, snapshot_digest TEXT NOT NULL,
	policy_version TEXT NOT NULL, status TEXT NOT NULL,
	rebase_count INTEGER NOT NULL DEFAULT 0,
	snapshot_json TEXT NOT NULL, batch_json TEXT NOT NULL,
	created_at_ns INTEGER NOT NULL, updated_at_ns INTEGER NOT NULL,
	UNIQUE (swarm_id, trigger_source, trigger_event_id)
);
CREATE TABLE action_outbox (
	decision_id TEXT NOT NULL, action_id TEXT NOT NULL, swarm_id TEXT NOT NULL,
	seq_order INTEGER NOT NULL, action_json TEXT NOT NULL, status TEXT NOT NULL,
	attempts INTEGER NOT NULL DEFAULT 0, reason TEXT NOT NULL DEFAULT '',
	receipt_ref TEXT NOT NULL DEFAULT '', pending_launch_count INTEGER NOT NULL DEFAULT 0,
	resulting_plan_head TEXT NOT NULL DEFAULT '', resulting_demand_rev INTEGER NOT NULL DEFAULT 0,
	resulting_workforce_rev INTEGER NOT NULL DEFAULT 0, result_json TEXT NOT NULL DEFAULT '',
	created_at_ns INTEGER NOT NULL, updated_at_ns INTEGER NOT NULL,
	PRIMARY KEY (decision_id, action_id),
	FOREIGN KEY (decision_id) REFERENCES decisions(decision_id)
);
CREATE TABLE swarm_cursors (
	swarm_id TEXT PRIMARY KEY, last_decision_id TEXT NOT NULL DEFAULT '', updated_at_ns INTEGER NOT NULL
);
CREATE TABLE pool_watch_cursors (
	pool_id TEXT PRIMARY KEY, last_seq INTEGER NOT NULL DEFAULT 0, next_turn_seq INTEGER NOT NULL DEFAULT 0, updated_at_ns INTEGER NOT NULL
);`
	if _, err := rawDB.Exec(preSchema); err != nil {
		t.Fatalf("seed pre-upgrade schema: %v", err)
	}
	if _, err := rawDB.Exec(`
INSERT INTO decisions (
	decision_id, swarm_id, trigger_source, trigger_event_id, snapshot_id, snapshot_digest,
	policy_version, status, rebase_count, snapshot_json, batch_json, created_at_ns, updated_at_ns
) VALUES ('dec-hist-1', 'swm-hist', 'driver', 'ev-hist-1', 'snap-hist-1', 'dig-1',
	'legacy-v1', 'committed', 0, '{}', '{}', 1000, 1000)`); err != nil {
		t.Fatalf("insert historical decision: %v", err)
	}
	if _, err := rawDB.Exec(`
INSERT INTO action_outbox (
	decision_id, action_id, swarm_id, seq_order, action_json, status, attempts, created_at_ns, updated_at_ns
) VALUES ('dec-hist-1', 'act-hist-1', 'swm-hist', 0, '{"action_id":"act-hist-1","kind":"start_verification"}', 'pending', 0, 1000, 1000)`); err != nil {
		t.Fatalf("insert historical outbox: %v", err)
	}
	_ = rawDB.Close()

	// Interrupt the migration mid-transaction before commit.
	injectedErr := errors.New("simulated power loss during migration")
	_, err := runtime.OpenOutboxStoreWithMigrationHook(ctx, dbPath, func(tx *sql.Tx) error {
		return injectedErr
	})
	if !errors.Is(err, injectedErr) {
		t.Fatalf("expected injected migration error, got %v", err)
	}

	// Verify zero partial migration tables exist after rollback.
	checkDB := openRawSQLiteForTest(t, dbPath)
	var tableCount int
	if err := checkDB.QueryRow(`SELECT COUNT(1) FROM sqlite_master WHERE type='table' AND name IN ('turnloop_schema_migrations','execution_assignments','action_operation_mappings')`).Scan(&tableCount); err != nil {
		t.Fatalf("check tables after interrupted migration: %v", err)
	}
	if tableCount != 0 {
		t.Fatalf("expected 0 migration tables after interrupted rollback, got %d", tableCount)
	}
	_ = checkDB.Close()

	// Retry migration cleanly.
	store, err := runtime.OpenOutboxStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("retry OpenOutboxStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	ver, err := store.OwnershipSchemaVersion(ctx)
	if err != nil || ver != 1 {
		t.Fatalf("expected ownership schema version 1, got %d (err=%v)", ver, err)
	}

	// Historical legacy decision remains untouched and visible to legacy owner.
	dec, found, err := store.LookupDecisionByTrigger(ctx, "swm-hist", contract.SourceDriver, "ev-hist-1")
	if err != nil || !found || dec.DecisionID != "dec-hist-1" {
		t.Fatalf("historical legacy decision altered or missing: found=%v dec=%+v err=%v", found, dec, err)
	}
	incomplete, err := store.LoadIncompleteDecisionsForOwner(ctx, "swm-hist", runtime.OwnerPathLegacy)
	if err != nil || len(incomplete) != 1 || incomplete[0].DecisionID != "dec-hist-1" {
		t.Fatalf("expected 1 historical legacy incomplete decision, got %d (err=%v)", len(incomplete), err)
	}
	// Candidate cannot claim historical legacy action.
	_, err = store.ClaimActionForDispatch(ctx, runtime.ActionClaimRequest{
		DecisionID: "dec-hist-1",
		ActionID:   "act-hist-1",
		OwnerPath:  runtime.OwnerPathCandidate,
		OwnerEpoch: 1,
		ClaimantID: "cand-1",
		NowUTC:     time.Now().UTC(),
	})
	if !errors.Is(err, runtime.ErrOwnershipConflict) {
		t.Fatalf("expected ErrOwnershipConflict when candidate claims historical legacy row, got %v", err)
	}
	// Legacy CAN claim historical legacy action.
	receipt, err := store.ClaimActionForDispatch(ctx, runtime.ActionClaimRequest{
		DecisionID: "dec-hist-1",
		ActionID:   "act-hist-1",
		OwnerPath:  runtime.OwnerPathLegacy,
		OwnerEpoch: 1,
		ClaimantID: "legacy-1",
		NowUTC:     time.Now().UTC(),
	})
	if err != nil || receipt.Attempts != 1 {
		t.Fatalf("legacy claim of historical row failed: receipt=%+v err=%v", receipt, err)
	}
}

func TestN03AssignmentImmutabilityTupleAndConflict(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "assign.db")
	store, err := runtime.OpenOutboxStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = store.Close() }()

	now := time.Date(2026, 12, 27, 20, 10, 0, 0, time.UTC)
	base := runtime.ExecutionAssignment{
		SwarmID:        "swm-a",
		TriggerSource:  contract.SourceDriver,
		TriggerEventID: "ev-shared-1",
		RequestDigest:  "dig-a",
		GraphPin:       "graph-v1",
		ProfilePin:     "prof-v1",
		OwnerPath:      runtime.OwnerPathCandidate,
		OwnerEpoch:     1,
		CreatedAtUTC:   now,
	}
	got, created, err := store.EnsureExecutionAssignment(ctx, base)
	if err != nil || !created || got.OwnerPath != runtime.OwnerPathCandidate {
		t.Fatalf("initial assignment failed: got=%+v created=%v err=%v", got, created, err)
	}

	// Same event_id on a different swarm_id MUST succeed (never keyed by event_id alone).
	otherSwarm := base
	otherSwarm.SwarmID = "swm-b"
	otherSwarm.OwnerPath = runtime.OwnerPathLegacy
	if _, created2, err := store.EnsureExecutionAssignment(ctx, otherSwarm); err != nil || !created2 {
		t.Fatalf("same event_id on different swarm should succeed: created=%v err=%v", created2, err)
	}

	// Exact retry succeeds idempotently.
	if _, createdRetry, err := store.EnsureExecutionAssignment(ctx, base); err != nil || createdRetry {
		t.Fatalf("identical retry should succeed with created=false: created=%v err=%v", createdRetry, err)
	}

	// Retry with mismatched request_digest fails closed.
	badDigest := base
	badDigest.RequestDigest = "dig-tampered"
	if _, _, err := store.EnsureExecutionAssignment(ctx, badDigest); !errors.Is(err, runtime.ErrAssignmentConflict) {
		t.Fatalf("expected ErrAssignmentConflict on digest mismatch, got %v", err)
	}

	// Cross-owner retry fails closed.
	badOwner := base
	badOwner.OwnerPath = runtime.OwnerPathLegacy
	if _, _, err := store.EnsureExecutionAssignment(ctx, badOwner); !errors.Is(err, runtime.ErrOwnershipConflict) {
		t.Fatalf("expected ErrOwnershipConflict on owner mismatch, got %v", err)
	}

	// DB-level immutability trigger blocks UPDATE on execution_assignments.
	rawDB := openRawSQLiteForTest(t, dbPath)
	if _, err := rawDB.Exec(`UPDATE execution_assignments SET owner_path = 'legacy' WHERE swarm_id = 'swm-a'`); err == nil {
		t.Fatalf("expected SQLite immutability trigger to reject UPDATE on execution_assignments")
	}

	// Cross-incarnation restart replay produces the exact same request digest
	// (only SessionIncarnation, ObservedAt, and BootElapsed are excluded), while
	// altering ANY semantic field (LogicalTurnID, CorrectionOfEventID, Progress,
	// EvidenceRefs, MissingHook, CoverageGapReason, Cogito) or action
	// DependsOnActions produces a distinct digest and fails closed.
	evBase := contract.TurnEvent{
		SchemaVersion:      contract.SchemaVersion,
		EventID:            "ev-inc-1",
		Source:             contract.SourceDriver,
		Runtime:            contract.RuntimeCodex,
		SessionIncarnation: "inc-boot-1",
		SwarmID:            "swm-inc",
		RootSwarmID:        "swm-inc",
		MemberName:         "w1",
		MemberRole:         contract.RoleWorker,
		LogicalTurnID:      "turn-1",
		Phase:              contract.PhasePostTurn,
		MonotonicSeq:       1,
		TaskName:           "t1",
		TaskGeneration:     2,
		ObservedAt:         now,
		BootElapsed:        time.Second,
	}
	baseDig, err := runtime.ComputeTriggerRequestDigest(evBase)
	if err != nil {
		t.Fatalf("ComputeTriggerRequestDigest(base): %v", err)
	}
	evRestart := evBase
	evRestart.SessionIncarnation = "inc-boot-2"
	evRestart.ObservedAt = now.Add(time.Minute)
	evRestart.BootElapsed = 5 * time.Second
	restartDig, err := runtime.ComputeTriggerRequestDigest(evRestart)
	if err != nil || baseDig != restartDig {
		t.Fatalf("cross-incarnation restart replay must preserve ComputeTriggerRequestDigest: err=%v base=%s restart=%s", err, baseDig, restartDig)
	}
	semanticMutations := []struct {
		name   string
		mutate func(*contract.TurnEvent)
	}{
		{"logical_turn_id", func(e *contract.TurnEvent) { e.LogicalTurnID = "turn-tampered" }},
		{"correction_of_event_id", func(e *contract.TurnEvent) { e.CorrectionOfEventID = "ev-prev-0" }},
		{"progress", func(e *contract.TurnEvent) { e.Progress.AcceptedOutputs = 1 }},
		{"evidence_refs", func(e *contract.TurnEvent) { e.EvidenceRefs = []contract.EvidenceRef{{Kind: "task", RefID: "t1"}} }},
		{"missing_hook", func(e *contract.TurnEvent) { e.MissingHook = true }},
		{"coverage_gap_reason", func(e *contract.TurnEvent) { e.CoverageGapReason = contract.ReasonCoverageGap }},
		{"cogito", func(e *contract.TurnEvent) {
			e.Cogito = &contract.CogitoObservation{
				ChangedSinceCheckpoint: true,
				Blocker:                contract.BlockerEvidence,
				BlockerReason:          contract.ReasonMissingEvidence,
			}
		}},
	}
	for _, tc := range semanticMutations {
		mut := evBase
		tc.mutate(&mut)
		mutDig, mErr := runtime.ComputeTriggerRequestDigest(mut)
		if mErr != nil || mutDig == baseDig {
			t.Fatalf("semantic mutation %s must change ComputeTriggerRequestDigest: err=%v", tc.name, mErr)
		}
	}

	// Action DependsOnActions mutation MUST change ComputeActionBindingDigest and fail ClaimActionForDispatch.
	snapDep, batchDep, actionsDep := makeN03SampleSnapshotAndBatch("swm-dep-dig", "dec-dep-dig", "act-dep-dig", "ev-dep-dig")
	actOrig := actionsDep[0]
	actMutDep := actOrig
	actMutDep.DependsOnActions = []string{"prior-act-1"}
	digOrig, err := runtime.ComputeActionBindingDigest("swm-dep-dig", "dec-dep-dig", actOrig)
	if err != nil {
		t.Fatalf("ComputeActionBindingDigest(orig): %v", err)
	}
	digMutDep, err := runtime.ComputeActionBindingDigest("swm-dep-dig", "dec-dep-dig", actMutDep)
	if err != nil || digOrig == digMutDep {
		t.Fatalf("mutating DependsOnActions must change ComputeActionBindingDigest: err=%v", err)
	}
	depAssign := &runtime.ExecutionAssignment{
		SwarmID:        "swm-dep-dig",
		TriggerSource:  contract.SourceDriver,
		TriggerEventID: "ev-dep-dig",
		RequestDigest:  "req-dep-dig",
		GraphPin:       "graph-v1",
		ProfilePin:     "prof-v1",
		OwnerPath:      runtime.OwnerPathCandidate,
		OwnerEpoch:     1,
		CreatedAtUTC:   now,
	}
	if _, _, err := store.CommitDecisionAndOutboxWithAssignment(
		ctx, contract.SourceDriver, "ev-dep-dig", snapDep, batchDep, actionsDep, 0, "", depAssign, now,
	); err != nil {
		t.Fatalf("commit dep-dig decision: %v", err)
	}
	if _, err := store.ClaimActionForDispatch(ctx, runtime.ActionClaimRequest{
		DecisionID:            "dec-dep-dig",
		ActionID:              "act-dep-dig",
		OwnerPath:             runtime.OwnerPathCandidate,
		OwnerEpoch:            1,
		ClaimantID:            "cand-dep",
		ExpectedBindingDigest: digMutDep,
		NowUTC:                now,
	}); !errors.Is(err, runtime.ErrClaimLost) {
		t.Fatalf("expected ErrClaimLost when claiming action with altered DependsOnActions digest, got %v", err)
	}

	// Real Service end-to-end negative control: replay same trigger tuple with altered
	// CorrectionOfEventID fails closed with ErrAssignmentConflict.
	h := newHarness(t)
	h.seedFromSnapshot(snapDep)
	svcPath := filepath.Join(t.TempDir(), "semantic_replay.db")
	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        svcPath,
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
	})
	if err != nil {
		t.Fatalf("open semantic replay svc: %v", err)
	}
	defer func() { _ = svc.Close() }()
	evSvc := evBase
	evSvc.SwarmID = "swm-dep-dig"
	evSvc.RootSwarmID = "swm-dep-dig"
	evSvc.EventID = "ev-sem-svc-1"
	if _, err := svc.ObserveTurnWithResult(ctx, evSvc); err != nil {
		t.Fatalf("first ObserveTurnWithResult: %v", err)
	}
	evSvcTampered := evSvc
	evSvcTampered.CorrectionOfEventID = "ev-forged-parent"
	if _, err := svc.ObserveTurnWithResult(ctx, evSvcTampered); !errors.Is(err, runtime.ErrAssignmentConflict) {
		t.Fatalf("expected ErrAssignmentConflict on replay with altered CorrectionOfEventID, got %v", err)
	}
}

func TestEnrichedReplayAcceptsCommittedObservationAndRejectsTampering(t *testing.T) {
	ctx := context.Background()
	snap, _, _ := makeN03SampleSnapshotAndBatch("swm-enrich-replay", "dec-er-1", "act-er-1", "ev-er-1")
	h := newHarness(t)
	h.seedFromSnapshot(snap)

	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        filepath.Join(t.TempDir(), "enriched_replay.db"),
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
	})
	if err != nil {
		t.Fatalf("open service: %v", err)
	}
	defer func() { _ = svc.Close() }()

	ev := contract.TurnEvent{
		SchemaVersion:      contract.SchemaVersion,
		Source:             contract.SourceDriver,
		EventID:            "ev-enrich-1",
		LogicalTurnID:      "turn-enrich-1",
		Runtime:            contract.RuntimeExec,
		SessionIncarnation: "inc-boot-1",
		SwarmID:            snap.SwarmID,
		RootSwarmID:        snap.SwarmID,
		MemberName:         "w1",
		MemberRole:         contract.RoleWorker,
		MonotonicSeq:       1,
		Phase:              contract.PhasePostTurn,
		TaskName:           "t1",
		TaskGeneration:     1,
		ObservedAt:         h.clock.NowUTC(),
		BootElapsed:        time.Second,
	}
	if _, err := svc.ObserveTurnWithResult(ctx, ev); err != nil {
		t.Fatalf("initial ObserveTurnWithResult: %v", err)
	}

	obs, found, err := svc.Outbox().LookupTurnObservation(ctx, ev.Source, ev.EventID)
	if err != nil || !found {
		t.Fatalf("LookupTurnObservation: found=%v err=%v", found, err)
	}
	if obs.Event.Cogito == nil {
		t.Fatalf("expected committed observation to be enriched with Cogito")
	}

	// 1. Original un-enriched event replay is still accepted as duplicate.
	origReplay, err := svc.ObserveTurnWithResult(ctx, ev)
	if err != nil || !origReplay.Duplicate {
		t.Fatalf("original replay: duplicate=%v err=%v", origReplay.Duplicate, err)
	}

	// 2. Exact committed enriched observation replay (across restart metadata) is accepted as duplicate.
	enrichedReplay := obs.Event
	enrichedReplay.SessionIncarnation = "inc-boot-2"
	enrichedReplay.ObservedAt = h.clock.NowUTC().Add(time.Minute)
	enrichedReplay.BootElapsed = 10 * time.Second
	res, err := svc.ObserveTurnWithResult(ctx, enrichedReplay)
	if err != nil || !res.Duplicate {
		t.Fatalf("exact enriched replay: duplicate=%v err=%v", res.Duplicate, err)
	}

	// 3. Replay with tampered Cogito observation is rejected with ErrAssignmentConflict.
	tamperedCogito := obs.Event
	cogCopy := *obs.Event.Cogito
	cogCopy.ChangedSinceCheckpoint = !cogCopy.ChangedSinceCheckpoint
	cogCopy.Blocker = contract.BlockerEvidence
	cogCopy.BlockerReason = contract.ReasonMissingEvidence
	tamperedCogito.Cogito = &cogCopy
	if _, err := svc.ObserveTurnWithResult(ctx, tamperedCogito); !errors.Is(err, runtime.ErrAssignmentConflict) {
		t.Fatalf("expected ErrAssignmentConflict on tampered Cogito replay, got %v", err)
	}

	// 4. Replay with altered semantic field is rejected with ErrAssignmentConflict.
	tamperedSemantic := obs.Event
	tamperedSemantic.CorrectionOfEventID = "ev-forged-parent"
	if _, err := svc.ObserveTurnWithResult(ctx, tamperedSemantic); !errors.Is(err, runtime.ErrAssignmentConflict) {
		t.Fatalf("expected ErrAssignmentConflict on altered semantic field replay, got %v", err)
	}
}

func TestEnrichedReplayRejectsInconsistentRowAndNilCogito(t *testing.T) {
	ctx := context.Background()
	rewriteObservationEvent := func(t *testing.T, dbPath string, src contract.EventSource, eventID string, mutate func(*contract.TurnEvent)) contract.TurnEvent {
		t.Helper()
		db := openRawSQLiteForTest(t, dbPath)
		var raw string
		if err := db.QueryRowContext(ctx, `SELECT record_json FROM turn_observations WHERE source = ? AND event_id = ?`, string(src), eventID).Scan(&raw); err != nil {
			t.Fatalf("select turn_observations: %v", err)
		}
		var doc map[string]any
		if err := json.Unmarshal([]byte(raw), &doc); err != nil {
			t.Fatalf("unmarshal record_json: %v", err)
		}
		evVal, ok := doc["Event"]
		if !ok {
			t.Fatalf("record_json missing Event key: %s", raw)
		}
		evRaw, err := json.Marshal(evVal)
		if err != nil {
			t.Fatalf("marshal event: %v", err)
		}
		var ev contract.TurnEvent
		if err := json.Unmarshal(evRaw, &ev); err != nil {
			t.Fatalf("unmarshal event: %v", err)
		}
		mutate(&ev)
		doc["Event"] = ev
		updated, err := json.Marshal(doc)
		if err != nil {
			t.Fatalf("marshal updated record_json: %v", err)
		}
		res, err := db.ExecContext(ctx, `UPDATE turn_observations SET record_json = ? WHERE source = ? AND event_id = ?`, string(updated), string(src), eventID)
		if err != nil {
			t.Fatalf("update turn_observations: %v", err)
		}
		if n, _ := res.RowsAffected(); n != 1 {
			t.Fatalf("expected 1 updated row, got %d", n)
		}
		return ev
	}

	openSeeded := func(t *testing.T, name string) (string, *runtime.Service, contract.TurnEvent, contract.TurnEvent) {
		t.Helper()
		snap, _, _ := makeN03SampleSnapshotAndBatch("swm-"+name, "dec-"+name, "act-"+name, "ev-"+name)
		h := newHarness(t)
		h.seedFromSnapshot(snap)
		dbPath := filepath.Join(t.TempDir(), name+".db")
		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        dbPath,
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
		})
		if err != nil {
			t.Fatalf("open service: %v", err)
		}
		t.Cleanup(func() { _ = svc.Close() })
		ev := contract.TurnEvent{
			SchemaVersion:      contract.SchemaVersion,
			Source:             contract.SourceDriver,
			EventID:            "ev-" + name,
			LogicalTurnID:      "turn-" + name,
			Runtime:            contract.RuntimeExec,
			SessionIncarnation: "inc-boot-1",
			SwarmID:            snap.SwarmID,
			RootSwarmID:        snap.SwarmID,
			MemberName:         "w1",
			MemberRole:         contract.RoleWorker,
			MonotonicSeq:       1,
			Phase:              contract.PhasePostTurn,
			TaskName:           "t1",
			TaskGeneration:     1,
			ObservedAt:         h.clock.NowUTC(),
			BootElapsed:        time.Second,
		}
		if _, err := svc.ObserveTurnWithResult(ctx, ev); err != nil {
			t.Fatalf("initial ObserveTurnWithResult: %v", err)
		}
		obs, found, err := svc.Outbox().LookupTurnObservation(ctx, ev.Source, ev.EventID)
		if err != nil || !found || obs.Event.Cogito == nil {
			t.Fatalf("LookupTurnObservation: found=%v cogito=%v err=%v", found, obs.Event.Cogito, err)
		}
		return dbPath, svc, ev, obs.Event
	}

	t.Run("inconsistent_row_non_nil_cogito", func(t *testing.T) {
		dbPath, svc, ev, _ := openSeeded(t, "inc-nonnil")
		mutated := rewriteObservationEvent(t, dbPath, ev.Source, ev.EventID, func(e *contract.TurnEvent) {
			e.CorrectionOfEventID = "other"
		})
		if mutated.Cogito == nil {
			t.Fatalf("expected non-nil Cogito in mutated row")
		}
		if _, err := svc.ObserveTurnWithResult(ctx, mutated); !errors.Is(err, runtime.ErrAssignmentConflict) {
			t.Fatalf("expected ErrAssignmentConflict on inconsistent row with non-nil Cogito, got %v", err)
		}
	})

	t.Run("inconsistent_row_nil_cogito", func(t *testing.T) {
		dbPath, svc, ev, _ := openSeeded(t, "inc-nil")
		mutated := rewriteObservationEvent(t, dbPath, ev.Source, ev.EventID, func(e *contract.TurnEvent) {
			e.CorrectionOfEventID = "other"
			e.Cogito = nil
		})
		if _, err := svc.ObserveTurnWithResult(ctx, mutated); !errors.Is(err, runtime.ErrAssignmentConflict) {
			t.Fatalf("expected ErrAssignmentConflict on inconsistent row with nil Cogito, got %v", err)
		}
	})

	t.Run("nil_replay_cogito_with_altered_field", func(t *testing.T) {
		_, svc, ev, _ := openSeeded(t, "nil-replay")
		altered := ev
		altered.CorrectionOfEventID = "other"
		altered.Cogito = nil
		if _, err := svc.ObserveTurnWithResult(ctx, altered); !errors.Is(err, runtime.ErrAssignmentConflict) {
			t.Fatalf("expected ErrAssignmentConflict on nil-Cogito replay with altered field, got %v", err)
		}
	})

	t.Run("nil_stored_cogito_with_non_nil_replay", func(t *testing.T) {
		dbPath, svc, ev, enriched := openSeeded(t, "nil-stored")
		rewriteObservationEvent(t, dbPath, ev.Source, ev.EventID, func(e *contract.TurnEvent) {
			e.Cogito = nil
		})
		if _, err := svc.ObserveTurnWithResult(ctx, enriched); !errors.Is(err, runtime.ErrAssignmentConflict) {
			t.Fatalf("expected ErrAssignmentConflict when stored observation has nil Cogito, got %v", err)
		}
	})
}

func TestN03ActionMappingUniquenessAndAccounting(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "mapping.db")
	store, err := runtime.OpenOutboxStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = store.Close() }()

	snap, batch, actions := makeN03SampleSnapshotAndBatch("swm-cand-1", "dec-1", "act-1", "ev-1")
	assign := &runtime.ExecutionAssignment{
		SwarmID:        "swm-cand-1",
		TriggerSource:  contract.SourceDriver,
		TriggerEventID: "ev-1",
		RequestDigest:  "req-1",
		GraphPin:       "graph-v1",
		ProfilePin:     "prof-v1",
		OwnerPath:      runtime.OwnerPathCandidate,
		OwnerEpoch:     1,
		CreatedAtUTC:   snap.ObservedAt,
	}
	_, created, err := store.CommitDecisionAndOutboxWithAssignment(
		ctx, contract.SourceDriver, "ev-1", snap, batch, actions, 0, "", assign, snap.ObservedAt,
	)
	if err != nil || !created {
		t.Fatalf("commit candidate decision failed: created=%v err=%v", created, err)
	}

	m, found, err := store.LoadActionOperationMapping(ctx, "dec-1", "act-1")
	if err != nil || !found {
		t.Fatalf("expected action operation mapping: found=%v err=%v", found, err)
	}
	if m.MaterOpID == "" || m.State != runtime.MappingAdmitted || m.TaskGeneration != 2 {
		t.Fatalf("unexpected mapping fields: %+v", m)
	}

	// Second mapping or mismatched body MUST be refused.
	dup := m
	dup.MaterOpID = "materop:second"
	if err := store.RegisterActionOperationMapping(ctx, dup); !errors.Is(err, runtime.ErrMappingConflict) {
		t.Fatalf("expected ErrMappingConflict on second mapping, got %v", err)
	}
}

func TestN03RaceTwoClaimantsDifferentConnections(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "race.db")
	storeA, err := runtime.OpenOutboxStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("open storeA: %v", err)
	}
	defer func() { _ = storeA.Close() }()
	storeB, err := runtime.OpenOutboxStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("open storeB: %v", err)
	}
	defer func() { _ = storeB.Close() }()

	snap, batch, actions := makeN03SampleSnapshotAndBatch("swm-race", "dec-race-1", "act-race-1", "ev-race-1")
	assign := &runtime.ExecutionAssignment{
		SwarmID:        "swm-race",
		TriggerSource:  contract.SourceDriver,
		TriggerEventID: "ev-race-1",
		RequestDigest:  "req-race-1",
		GraphPin:       "graph-v1",
		ProfilePin:     "prof-v1",
		OwnerPath:      runtime.OwnerPathCandidate,
		OwnerEpoch:     3,
		CreatedAtUTC:   snap.ObservedAt,
	}
	if _, _, err := storeA.CommitDecisionAndOutboxWithAssignment(
		ctx, contract.SourceDriver, "ev-race-1", snap, batch, actions, 0, "", assign, snap.ObservedAt,
	); err != nil {
		t.Fatalf("commit: %v", err)
	}

	// Wrong epoch fence fails closed before racing.
	if _, err := storeA.ClaimActionForDispatch(ctx, runtime.ActionClaimRequest{
		DecisionID: "dec-race-1",
		ActionID:   "act-race-1",
		OwnerPath:  runtime.OwnerPathCandidate,
		OwnerEpoch: 2, // stale fence
		ClaimantID: "stale-worker",
		NowUTC:     snap.ObservedAt,
	}); !errors.Is(err, runtime.ErrClaimLost) {
		t.Fatalf("expected ErrClaimLost on stale epoch fence, got %v", err)
	}

	// Race two claimants on two distinct SQLite connections simultaneously.
	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	winners := 0
	losers := 0
	var winnerResID string

	runClaim := func(st *runtime.OutboxStore, claimant string) {
		defer wg.Done()
		<-start
		rec, err := st.ClaimActionForDispatch(ctx, runtime.ActionClaimRequest{
			DecisionID:    "dec-race-1",
			ActionID:      "act-race-1",
			OwnerPath:     runtime.OwnerPathCandidate,
			OwnerEpoch:    3,
			ClaimantID:    claimant,
			ReservationID: "res-" + claimant,
			NowUTC:        snap.ObservedAt,
		})
		mu.Lock()
		defer mu.Unlock()
		if err == nil {
			winners++
			winnerResID = rec.ReservationID
		} else if errors.Is(err, runtime.ErrClaimLost) {
			losers++
		} else {
			t.Errorf("unexpected error for %s: %v", claimant, err)
		}
	}

	wg.Add(2)
	go runClaim(storeA, "conn-A")
	go runClaim(storeB, "conn-B")
	close(start)
	wg.Wait()

	if winners != 1 || losers != 1 {
		t.Fatalf("expected exactly 1 winner and 1 loser across two connections, got winners=%d losers=%d", winners, losers)
	}
	m, found, err := storeA.LoadActionOperationMapping(ctx, "dec-race-1", "act-race-1")
	if err != nil || !found || m.State != runtime.MappingSending || m.ReservationID != winnerResID || m.AttemptCount != 1 {
		t.Fatalf("unexpected persisted mapping after race: found=%v m=%+v err=%v", found, m, err)
	}
}

func TestN03OldReaderInvisibilityAndMalformedCandidateFailClosed(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "invis.db")
	store, err := runtime.OpenOutboxStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = store.Close() }()

	snap, batch, actions := makeN03SampleSnapshotAndBatch("swm-cand-invis", "dec-invis-1", "act-invis-1", "ev-invis-1")
	assign := &runtime.ExecutionAssignment{
		SwarmID:        "swm-cand-invis",
		TriggerSource:  contract.SourceDriver,
		TriggerEventID: "ev-invis-1",
		RequestDigest:  "req-invis-1",
		GraphPin:       "graph-v1",
		ProfilePin:     "prof-v1",
		OwnerPath:      runtime.OwnerPathCandidate,
		OwnerEpoch:     1,
		CreatedAtUTC:   snap.ObservedAt,
	}
	if _, _, err := store.CommitDecisionAndOutboxWithAssignment(
		ctx, contract.SourceDriver, "ev-invis-1", snap, batch, actions, 0, "", assign, snap.ObservedAt,
	); err != nil {
		t.Fatalf("commit candidate: %v", err)
	}

	// Simulate an OLDER binary that ignores execution_assignments and runs the
	// legacy LoadIncompleteDecisions SQL query directly.
	rawDB := openRawSQLiteForTest(t, dbPath)
	var oldReaderCount int
	if err := rawDB.QueryRow(`
SELECT COUNT(DISTINCT d.decision_id)
FROM decisions d
LEFT JOIN action_outbox a ON a.decision_id = d.decision_id
WHERE a.status IN ('pending', 'dispatched') OR d.status = 'stale_pending_rebase'`).Scan(&oldReaderCount); err != nil {
		t.Fatalf("old reader query: %v", err)
	}
	if oldReaderCount != 0 {
		t.Fatalf("older binary saw %d open candidate rows; expected 0", oldReaderCount)
	}

	// Delete the mapping row to simulate malformed/incomplete candidate state;
	// ClaimActionForDispatch MUST fail closed with ErrMalformedCandidateState.
	if _, err := rawDB.Exec(`DELETE FROM action_operation_mappings WHERE decision_id = 'dec-invis-1'`); err != nil {
		t.Fatalf("delete mapping: %v", err)
	}
	_, err = store.ClaimActionForDispatch(ctx, runtime.ActionClaimRequest{
		DecisionID: "dec-invis-1",
		ActionID:   "act-invis-1",
		OwnerPath:  runtime.OwnerPathCandidate,
		OwnerEpoch: 1,
		ClaimantID: "cand-1",
		NowUTC:     snap.ObservedAt,
	})
	if !errors.Is(err, runtime.ErrMalformedCandidateState) {
		t.Fatalf("expected ErrMalformedCandidateState on missing candidate mapping, got %v", err)
	}
}

func TestN03RollbackFlagAndDrainProcedure(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "rollback.db")
	h := newHarness(t)
	snap, batch, actions := makeN03SampleSnapshotAndBatch("swm-rb", "dec-rb-cand", "act-rb-cand", "ev-rb-cand")
	h.seedFromSnapshot(snap)

	// Commit one open candidate decision directly in the store (simulating an
	// interrupted candidate turn before rollback).
	store, err := runtime.OpenOutboxStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	assign := &runtime.ExecutionAssignment{
		SwarmID:        "swm-rb",
		TriggerSource:  contract.SourceDriver,
		TriggerEventID: "ev-rb-cand",
		RequestDigest:  "req-rb-cand",
		GraphPin:       "graph-v1",
		ProfilePin:     "prof-v1",
		OwnerPath:      runtime.OwnerPathCandidate,
		OwnerEpoch:     1,
		CreatedAtUTC:   snap.ObservedAt,
	}
	if _, _, err := store.CommitDecisionAndOutboxWithAssignment(
		ctx, contract.SourceDriver, "ev-rb-cand", snap, batch, actions, 0, "", assign, snap.ObservedAt,
	); err != nil {
		t.Fatalf("commit open candidate: %v", err)
	}
	_ = store.Close()

	// Reopen Service with compatible rollback flag (CandidateDrainOnly=true):
	// new admissions go to legacy, while DrainCandidateOutbox drains the open
	// candidate row under its original assignment.
	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        dbPath,
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
		Ownership: &runtime.OwnershipConfig{
			OwnerPath:          runtime.OwnerPathLegacy,
			OwnerEpoch:         1,
			ClaimantID:         "rollback-drainer",
			CandidateDrainOnly: true,
		},
	})
	if err != nil {
		t.Fatalf("open rollback service: %v", err)
	}
	defer func() { _ = svc.Close() }()

	// Legacy RecoverAll does NOT touch candidate work.
	legRec, err := svc.RecoverAll(ctx)
	if err != nil || legRec.DecisionsReconciled != 0 {
		t.Fatalf("legacy RecoverAll should not touch candidate work: rec=%+v err=%v", legRec, err)
	}

	// DrainCandidateOutbox drains the open candidate row cleanly once.
	drainRec, err := svc.DrainCandidateOutbox(ctx, "swm-rb")
	if err != nil || drainRec.DecisionsReconciled != 1 || drainRec.ActionsDispatched != 1 {
		t.Fatalf("expected 1 drained candidate decision/action, got rec=%+v err=%v", drainRec, err)
	}
	// Second drain is a no-op (0 duplicate sends).
	drainRec2, err := svc.DrainCandidateOutbox(ctx, "swm-rb")
	if err != nil || drainRec2.DecisionsReconciled != 0 || drainRec2.ActionsDispatched != 0 {
		t.Fatalf("second drain should be no-op: rec=%+v err=%v", drainRec2, err)
	}

	// New trigger in rollback mode is admitted as legacy.
	evNew := contract.TurnEvent{
		SchemaVersion:      contract.SchemaVersion,
		EventID:            "ev-rb-new-legacy",
		Source:             contract.SourceDriver,
		Runtime:            contract.RuntimeLeaseWorker,
		SessionIncarnation: "inc-1",
		SwarmID:            "swm-rb",
		RootSwarmID:        "swm-rb",
		MemberName:         "w1",
		MemberRole:         contract.RoleWorker,
		LogicalTurnID:      "turn-new",
		Phase:              contract.PhasePostTurn,
		MonotonicSeq:       1,
		ObservedAt:         snap.ObservedAt.Add(time.Second),
		BootElapsed:        2 * time.Second,
	}
	if _, err := svc.ObserveTurnWithResult(ctx, evNew); err != nil {
		t.Fatalf("observe new legacy turn after rollback: %v", err)
	}
	gotAssign, found, err := svc.Outbox().LookupExecutionAssignment(ctx, "swm-rb", contract.SourceDriver, "ev-rb-new-legacy")
	if err != nil || !found || gotAssign.OwnerPath != runtime.OwnerPathLegacy {
		t.Fatalf("expected new trigger after rollback to be legacy: found=%v assign=%+v err=%v", found, gotAssign, err)
	}
}

func TestN03RealSubprocessChildKillBeforeAndAfterVisibility(t *testing.T) {
	for _, mode := range []string{"pre_visible", "post_visible", "after_mark_dispatched"} {
		t.Run(mode, func(t *testing.T) {
			dbPath := filepath.Join(t.TempDir(), mode+".db")
			cmd := exec.Command(os.Args[0], "-test.run=^TestN03ChildProcessHelper$")
			cmd.Env = append(os.Environ(),
				"N03_CHILD_MODE="+mode,
				"N03_CHILD_DB="+dbPath,
			)
			err := cmd.Run()
			if err == nil {
				t.Fatalf("expected child process to be killed by SIGKILL, but it exited 0")
			}

			// Verify durable state after real SIGKILL.
			ctx := context.Background()
			store, err := runtime.OpenOutboxStore(ctx, dbPath)
			if err != nil {
				t.Fatalf("reopen store after SIGKILL: %v", err)
			}
			defer func() { _ = store.Close() }()

			decs, err := store.LoadAllDecisions(ctx)
			if err != nil {
				t.Fatalf("load decisions: %v", err)
			}
			assign, hasAssign, err := store.LookupExecutionAssignment(ctx, "swm-kill", contract.SourceDriver, "ev-kill-1")
			if err != nil {
				t.Fatalf("lookup assignment: %v", err)
			}
			if !hasAssign || assign.OwnerPath != runtime.OwnerPathLegacy {
				t.Fatalf("expected durable assignment before ack even after %s SIGKILL: has=%v assign=%+v", mode, hasAssign, assign)
			}

			switch mode {
			case "pre_visible":
				if len(decs) != 0 {
					t.Fatalf("pre_visible SIGKILL must leave 0 decisions, got %d", len(decs))
				}
			case "post_visible":
				if len(decs) != 1 {
					t.Fatalf("post_visible SIGKILL must leave 1 durable decision, got %d", len(decs))
				}
			case "after_mark_dispatched":
				if len(decs) != 1 {
					t.Fatalf("after_mark_dispatched SIGKILL must leave 1 durable decision, got %d", len(decs))
				}
				rows, rErr := store.LoadOutboxActions(ctx, decs[0].DecisionID)
				if rErr != nil || len(rows) == 0 || rows[0].Status != runtime.OutboxDispatched || rows[0].Attempts != 1 {
					t.Fatalf("expected dispatched row with attempts=1 after SIGKILL, got rows=%+v err=%v", rows, rErr)
				}
				_ = store.Close()
				// Real Service recovery MUST acquire the OS flock released by SIGKILL,
				// prove absence, reclaim (attempts=2), and execute exactly once.
				h := newHarness(t)
				snap, _, _ := makeN03SampleSnapshotAndBatch("swm-kill", "dec-kill", "act-kill", "ev-kill-1")
				h.seedFromSnapshot(snap)
				receiver := newNonDedupCountingActuator(h.clock)
				recSvc, oErr := runtime.OpenService(ctx, runtime.Config{
					DBPath:        dbPath,
					StateProvider: h,
					Actuator:      receiver,
					Clock:         h.clock,
					Ownership:     &runtime.OwnershipConfig{OwnerPath: runtime.OwnerPathLegacy, OwnerEpoch: 1, ClaimantID: "post-sigkill-recoverer"},
				})
				if oErr != nil {
					t.Fatalf("open recovery service after SIGKILL: %v", oErr)
				}
				defer func() { _ = recSvc.Close() }()
				summary, recErr := recSvc.ReconcileOutbox(ctx, "swm-kill")
				if recErr != nil || summary.DecisionsReconciled != 1 || summary.ActionsDispatched != 1 {
					t.Fatalf("expected post-SIGKILL recovery to reclaim & dispatch once, got summary=%+v err=%v", summary, recErr)
				}
				execs, lookups := receiver.counts()
				if execs != 1 || lookups != 1 {
					t.Fatalf("expected 1 lookup and 1 execute after SIGKILL reclaim, got execs=%d lookups=%d", execs, lookups)
				}
			}
		})
	}
}

func TestN03ChildProcessHelper(t *testing.T) {
	mode := os.Getenv("N03_CHILD_MODE")
	dbPath := os.Getenv("N03_CHILD_DB")
	if mode == "" || dbPath == "" {
		return
	}
	ctx := context.Background()
	h := newHarness(t)
	snap, batch, actions := makeN03SampleSnapshotAndBatch("swm-kill", "dec-kill", "act-kill", "ev-kill-1")
	h.seedFromSnapshot(snap)

	hooks := &runtime.FaultHooks{}
	switch mode {
	case "pre_visible":
		hooks.BeforeDecisionCommit = func(context.Context, contract.DecisionSnapshot, contract.DecisionBatch) error {
			_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
			return errors.New("unreachable")
		}
	case "post_visible":
		hooks.AfterDecisionCommit = func(context.Context, runtime.CommittedDecision) error {
			_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
			return errors.New("unreachable")
		}
	case "after_mark_dispatched":
		hooks.AfterMarkDispatched = func(context.Context, string, contract.Action) error {
			_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
			return errors.New("unreachable")
		}
	}

	if mode == "after_mark_dispatched" {
		seedStore, err := runtime.OpenOutboxStore(ctx, dbPath)
		if err != nil {
			os.Exit(2)
		}
		assign := &runtime.ExecutionAssignment{
			SwarmID:        "swm-kill",
			TriggerSource:  contract.SourceDriver,
			TriggerEventID: "ev-kill-1",
			RequestDigest:  "req-kill-1",
			GraphPin:       "graph-v1",
			ProfilePin:     "prof-v1",
			OwnerPath:      runtime.OwnerPathLegacy,
			OwnerEpoch:     1,
			CreatedAtUTC:   snap.ObservedAt,
		}
		if _, _, err := seedStore.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-kill-1", snap, batch, actions, 0, "", assign, snap.ObservedAt,
		); err != nil {
			os.Exit(3)
		}
		_ = seedStore.Close()
		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        dbPath,
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
			Faults:        hooks,
		})
		if err != nil {
			os.Exit(4)
		}
		_, _ = svc.ReconcileOutbox(ctx, "swm-kill")
		return
	}

	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        dbPath,
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
		Faults:        hooks,
	})
	if err != nil {
		os.Exit(2)
	}
	ev := contract.TurnEvent{
		SchemaVersion:      contract.SchemaVersion,
		EventID:            "ev-kill-1",
		Source:             contract.SourceDriver,
		Runtime:            contract.RuntimeLeaseWorker,
		SessionIncarnation: "inc-kill",
		SwarmID:            "swm-kill",
		RootSwarmID:        "swm-kill",
		MemberName:         "w1",
		MemberRole:         contract.RoleWorker,
		LogicalTurnID:      "turn-kill",
		Phase:              contract.PhasePostTurn,
		MonotonicSeq:       1,
		ObservedAt:         snap.ObservedAt,
		BootElapsed:        time.Second,
	}
	_, _ = svc.ObserveTurnWithResult(ctx, ev)
}

func TestN03SyntheticCounterexampleUnsafeLegacyFastPath(t *testing.T) {
	// Counterexample: an unsafe legacy fast path that keys by event_id alone
	// or ignores execution_assignments would silently claim an existing legacy
	// scope for candidate or hijack a candidate trigger from legacy.
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "counterexample.db")
	h := newHarness(t)
	snap, _, _ := makeN03SampleSnapshotAndBatch("swm-existing-legacy", "dec-leg-1", "act-leg-1", "ev-leg-1")
	h.seedFromSnapshot(snap)

	legSvc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        dbPath,
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
	})
	if err != nil {
		t.Fatalf("open legacy service: %v", err)
	}
	ev := contract.TurnEvent{
		SchemaVersion:      contract.SchemaVersion,
		EventID:            "ev-leg-1",
		Source:             contract.SourceDriver,
		Runtime:            contract.RuntimeLeaseWorker,
		SessionIncarnation: "inc-1",
		SwarmID:            "swm-existing-legacy",
		RootSwarmID:        "swm-existing-legacy",
		MemberName:         "w1",
		MemberRole:         contract.RoleWorker,
		LogicalTurnID:      "turn-1",
		Phase:              contract.PhasePostTurn,
		MonotonicSeq:       1,
		ObservedAt:         snap.ObservedAt,
		BootElapsed:        time.Second,
	}
	if _, err := legSvc.ObserveTurnWithResult(ctx, ev); err != nil {
		t.Fatalf("legacy observe: %v", err)
	}
	_ = legSvc.Close()

	// Attempting to open a candidate service that silently claims swm-existing-legacy
	// MUST fail closed even if swm-existing-legacy is in AllowedCandidateScopes.
	candSvc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        dbPath,
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
		Ownership: &runtime.OwnershipConfig{
			OwnerPath:              runtime.OwnerPathCandidate,
			OwnerEpoch:             1,
			AllowedCandidateScopes: []string{"swm-existing-legacy"},
		},
	})
	if err != nil {
		t.Fatalf("open candidate service: %v", err)
	}
	defer func() { _ = candSvc.Close() }()

	ev2 := ev
	ev2.EventID = "ev-leg-2"
	ev2.MonotonicSeq = 2
	ev2.ObservedAt = snap.ObservedAt.Add(time.Second)
	if _, err := candSvc.ObserveTurnWithResult(ctx, ev2); !errors.Is(err, runtime.ErrOwnershipConflict) {
		t.Fatalf("expected ErrOwnershipConflict when candidate tries to claim existing legacy scope, got %v", err)
	}
}

func TestN03SequentialClaimWhileLiveAFailsAcrossTwoConnections(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 27, 21, 5, 0, 0, time.UTC)

	t.Run("mapped_legacy_row", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "seq_mapped_legacy.db")
		storeA, err := runtime.OpenOutboxStore(ctx, dbPath)
		if err != nil {
			t.Fatalf("open storeA: %v", err)
		}
		defer func() { _ = storeA.Close() }()
		storeB, err := runtime.OpenOutboxStore(ctx, dbPath)
		if err != nil {
			t.Fatalf("open storeB: %v", err)
		}
		defer func() { _ = storeB.Close() }()

		snap, batch, actions := makeN03SampleSnapshotAndBatch("swm-seq-leg", "dec-seq-leg", "act-seq-leg", "ev-seq-leg")
		assign := &runtime.ExecutionAssignment{
			SwarmID:        "swm-seq-leg",
			TriggerSource:  contract.SourceDriver,
			TriggerEventID: "ev-seq-leg",
			RequestDigest:  "req-seq-leg",
			GraphPin:       "graph-v1",
			ProfilePin:     "prof-v1",
			OwnerPath:      runtime.OwnerPathLegacy,
			OwnerEpoch:     1,
			CreatedAtUTC:   now,
		}
		if _, _, err := storeA.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-seq-leg", snap, batch, actions, 0, "", assign, now,
		); err != nil {
			t.Fatalf("commit mapped legacy: %v", err)
		}

		// Connection A acquires dispatch lease and claims pending -> dispatched/sending.
		leaseA, err := storeA.AcquireActionDispatchLease(ctx, "dec-seq-leg", "act-seq-leg")
		if err != nil {
			t.Fatalf("acquire lease A: %v", err)
		}
		recA, err := storeA.ClaimActionForDispatch(ctx, runtime.ActionClaimRequest{
			DecisionID:    "dec-seq-leg",
			ActionID:      "act-seq-leg",
			OwnerPath:     runtime.OwnerPathLegacy,
			OwnerEpoch:    1,
			ClaimantID:    "conn-A",
			ReservationID: "res-A",
			Lease:         leaseA,
			NowUTC:        now,
		})
		if err != nil || recA.Attempts != 1 || recA.ReservationID != "res-A" {
			t.Fatalf("claim A failed: rec=%+v err=%v", recA, err)
		}

		// While A holds leaseA, Connection B CANNOT acquire dispatch lease OR claim OR reclaim.
		if _, err := storeB.AcquireActionDispatchLease(ctx, "dec-seq-leg", "act-seq-leg"); !errors.Is(err, runtime.ErrSenderActive) {
			t.Fatalf("expected ErrSenderActive when B tries to acquire lease while A is live, got %v", err)
		}
		if _, err := storeB.ClaimActionForDispatch(ctx, runtime.ActionClaimRequest{
			DecisionID:    "dec-seq-leg",
			ActionID:      "act-seq-leg",
			OwnerPath:     runtime.OwnerPathLegacy,
			OwnerEpoch:    1,
			ClaimantID:    "conn-B",
			ReservationID: "res-B",
			NowUTC:        now.Add(time.Second),
		}); !errors.Is(err, runtime.ErrClaimLost) {
			t.Fatalf("expected ErrClaimLost when B sequentially claims live A's legacy row, got %v", err)
		}
		m, found, err := storeA.LoadActionOperationMapping(ctx, "dec-seq-leg", "act-seq-leg")
		if err != nil || !found || m.ReservationID != "res-A" || m.ClaimantID != "conn-A" || m.AttemptCount != 1 {
			t.Fatalf("A's reservation was overwritten: found=%v m=%+v err=%v", found, m, err)
		}

		// Simulate A crashing (releasing leaseA). Now B acquires leaseB.
		if err := leaseA.Release(); err != nil {
			t.Fatalf("release leaseA: %v", err)
		}
		leaseB, err := storeB.AcquireActionDispatchLease(ctx, "dec-seq-leg", "act-seq-leg")
		if err != nil {
			t.Fatalf("acquire lease B after A release: %v", err)
		}
		defer func() { _ = leaseB.Release() }()

		// Even after A releases, ordinary ClaimActionForDispatch still refuses dispatched row.
		if _, err := storeB.ClaimActionForDispatch(ctx, runtime.ActionClaimRequest{
			DecisionID:    "dec-seq-leg",
			ActionID:      "act-seq-leg",
			OwnerPath:     runtime.OwnerPathLegacy,
			OwnerEpoch:    1,
			ClaimantID:    "conn-B",
			ReservationID: "res-B",
			Lease:         leaseB,
			NowUTC:        now.Add(2 * time.Second),
		}); !errors.Is(err, runtime.ErrClaimLost) {
			t.Fatalf("expected ErrClaimLost for ordinary claim on dispatched row, got %v", err)
		}

		// Reclaim WITHOUT verified ReceiverAbsenceProof fails closed (zero-value proof rejected).
		if _, err := storeB.ReclaimActionAfterProvenAbsence(ctx, runtime.ActionReclaimRequest{
			DecisionID:         "dec-seq-leg",
			ActionID:           "act-seq-leg",
			OwnerPath:          runtime.OwnerPathLegacy,
			OwnerEpoch:         1,
			ClaimantID:         "conn-B",
			ReservationID:      "res-B-reclaim",
			PriorReservationID: "res-A",
			PriorAttempts:      1,
			Lease:              leaseB,
			NowUTC:             now.Add(2 * time.Second),
		}); !errors.Is(err, runtime.ErrClaimLost) {
			t.Fatalf("expected ErrClaimLost without verified absence proof, got %v", err)
		}
		// ProveReceiverAbsence invokes the actual Actuator.LookupActionResult under
		// the active lease; found=true or error MUST NOT mint a proof.
		absentAct := newNonDedupCountingActuator(contract.NewFakeClock(now, "boot-seq"))
		presentAct := newNonDedupCountingActuator(contract.NewFakeClock(now, "boot-seq"))
		_, _ = presentAct.ExecuteAction(ctx, "swm-seq-leg", "dec-seq-leg", actions[0])
		if badProof, _, found, pErr := runtime.ProveReceiverAbsence(ctx, presentAct, "swm-seq-leg", "dec-seq-leg", "act-seq-leg", 1, "res-A", leaseB); pErr != nil || !found || badProof.Matches(leaseB, "swm-seq-leg", "dec-seq-leg", "act-seq-leg", 1, "res-A") {
			t.Fatalf("expected ProveReceiverAbsence on present receiver to return found=true with invalid proof: found=%v err=%v", found, pErr)
		}
		// Wrong swarm_id returning not-found while true swarm_id already has a receiver
		// result MUST be rejected by ReclaimActionAfterProvenAbsence against persisted swarm_id.
		wrongScopeProof, _, wrongFound, wsErr := runtime.ProveReceiverAbsence(ctx, presentAct, "swm-wrong-scope", "dec-seq-leg", "act-seq-leg", 1, "res-A", leaseB)
		if wsErr != nil || wrongFound {
			t.Fatalf("expected wrong-scope lookup to return not-found: found=%v err=%v", wrongFound, wsErr)
		}
		if _, err := storeB.ReclaimActionAfterProvenAbsence(ctx, runtime.ActionReclaimRequest{
			DecisionID:         "dec-seq-leg",
			ActionID:           "act-seq-leg",
			OwnerPath:          runtime.OwnerPathLegacy,
			OwnerEpoch:         1,
			ClaimantID:         "conn-B-wrong-scope",
			ReservationID:      "res-B-wrong-scope",
			PriorReservationID: "res-A",
			PriorAttempts:      1,
			Lease:              leaseB,
			AbsenceProof:       wrongScopeProof,
			NowUTC:             now.Add(2 * time.Second),
		}); !errors.Is(err, runtime.ErrClaimLost) {
			t.Fatalf("expected ErrClaimLost when wrong-scope proof is presented against persisted swarm_id, got %v", err)
		}
		proof, _, foundLookup, err := runtime.ProveReceiverAbsence(ctx, absentAct, "swm-seq-leg", "dec-seq-leg", "act-seq-leg", 1, "res-A", leaseB)
		if err != nil || foundLookup || !proof.Matches(leaseB, "swm-seq-leg", "dec-seq-leg", "act-seq-leg", 1, "res-A") {
			t.Fatalf("ProveReceiverAbsence failed: found=%v err=%v", foundLookup, err)
		}

		// Reclaim WITHOUT active lease fails closed even with valid proof.
		if _, err := storeB.ReclaimActionAfterProvenAbsence(ctx, runtime.ActionReclaimRequest{
			DecisionID:         "dec-seq-leg",
			ActionID:           "act-seq-leg",
			OwnerPath:          runtime.OwnerPathLegacy,
			OwnerEpoch:         1,
			ClaimantID:         "conn-B",
			ReservationID:      "res-B-reclaim",
			PriorReservationID: "res-A",
			PriorAttempts:      1,
			AbsenceProof:       proof,
			NowUTC:             now.Add(2 * time.Second),
		}); !errors.Is(err, runtime.ErrClaimLost) {
			t.Fatalf("expected ErrClaimLost without active dispatch lease, got %v", err)
		}

		// Reclaim with wrong PriorReservationID fails closed.
		if _, err := storeB.ReclaimActionAfterProvenAbsence(ctx, runtime.ActionReclaimRequest{
			DecisionID:         "dec-seq-leg",
			ActionID:           "act-seq-leg",
			OwnerPath:          runtime.OwnerPathLegacy,
			OwnerEpoch:         1,
			ClaimantID:         "conn-B",
			ReservationID:      "res-B-reclaim",
			PriorReservationID: "res-WRONG",
			PriorAttempts:      1,
			Lease:              leaseB,
			AbsenceProof:       proof,
			NowUTC:             now.Add(2 * time.Second),
		}); !errors.Is(err, runtime.ErrClaimLost) {
			t.Fatalf("expected ErrClaimLost with wrong prior reservation, got %v", err)
		}

		// Separately fenced reclaim tied to leaseB + proof + res-A + attempts=1 succeeds ONCE.
		recB, err := storeB.ReclaimActionAfterProvenAbsence(ctx, runtime.ActionReclaimRequest{
			DecisionID:         "dec-seq-leg",
			ActionID:           "act-seq-leg",
			OwnerPath:          runtime.OwnerPathLegacy,
			OwnerEpoch:         1,
			ClaimantID:         "conn-B",
			ReservationID:      "res-B-reclaim",
			PriorReservationID: "res-A",
			PriorAttempts:      1,
			Lease:              leaseB,
			AbsenceProof:       proof,
			NowUTC:             now.Add(3 * time.Second),
		})
		if err != nil || recB.Attempts != 2 || recB.ReservationID != "res-B-reclaim" {
			t.Fatalf("fenced reclaim B failed: rec=%+v err=%v", recB, err)
		}

		// Replaying proof minted on attempts=1 / res-A against attempts=2 / res-B-reclaim MUST fail closed.
		if _, err := storeB.ReclaimActionAfterProvenAbsence(ctx, runtime.ActionReclaimRequest{
			DecisionID:         "dec-seq-leg",
			ActionID:           "act-seq-leg",
			OwnerPath:          runtime.OwnerPathLegacy,
			OwnerEpoch:         1,
			ClaimantID:         "conn-B-replay",
			ReservationID:      "res-B-reclaim-2",
			PriorReservationID: "res-B-reclaim",
			PriorAttempts:      2,
			Lease:              leaseB,
			AbsenceProof:       proof,
			NowUTC:             now.Add(3500 * time.Millisecond),
		}); !errors.Is(err, runtime.ErrClaimLost) {
			t.Fatalf("expected ErrClaimLost when replaying proof from prior attempt/reservation, got %v", err)
		}

		// Replaying proof after releasing leaseB and acquiring a new leaseC MUST fail closed.
		_ = leaseB.Release()
		leaseC, err := storeB.AcquireActionDispatchLease(ctx, "dec-seq-leg", "act-seq-leg")
		if err != nil {
			t.Fatalf("acquire leaseC: %v", err)
		}
		defer func() { _ = leaseC.Release() }()
		if _, err := storeB.ReclaimActionAfterProvenAbsence(ctx, runtime.ActionReclaimRequest{
			DecisionID:         "dec-seq-leg",
			ActionID:           "act-seq-leg",
			OwnerPath:          runtime.OwnerPathLegacy,
			OwnerEpoch:         1,
			ClaimantID:         "conn-C-replay",
			ReservationID:      "res-C-reclaim",
			PriorReservationID: "res-A",
			PriorAttempts:      1,
			Lease:              leaseC,
			AbsenceProof:       proof,
			NowUTC:             now.Add(3800 * time.Millisecond),
		}); !errors.Is(err, runtime.ErrClaimLost) {
			t.Fatalf("expected ErrClaimLost when replaying proof on a different lease, got %v", err)
		}

		// Stale outcome write from A (attempts=1, res-A) MUST be rejected with ErrStaleOutcomeWrite.
		staleRes := contract.ActionResult{
			DecisionID: "dec-seq-leg",
			ActionID:   "act-seq-leg",
			Status:     contract.ApplyApplied,
			Reason:     contract.ReasonOK,
			ReceiptRef: "stale-A-receipt",
			RecordedAt: now.Add(4 * time.Second),
		}
		if err := storeA.RecordActionOutcomeFenced(ctx, staleRes, 1, "res-A", now.Add(4*time.Second)); !errors.Is(err, runtime.ErrStaleOutcomeWrite) {
			t.Fatalf("expected ErrStaleOutcomeWrite for stale A write, got %v", err)
		}

		// Valid fenced write from B (attempts=2, res-B-reclaim) succeeds; subsequent fenced write fails closed.
		validRes := staleRes
		validRes.ReceiptRef = "valid-B-receipt"
		if err := storeB.RecordActionOutcomeFenced(ctx, validRes, 2, "res-B-reclaim", now.Add(5*time.Second)); err != nil {
			t.Fatalf("fenced outcome write B failed: %v", err)
		}
		if err := storeA.RecordActionOutcomeFenced(ctx, staleRes, 2, "res-B-reclaim", now.Add(6*time.Second)); !errors.Is(err, runtime.ErrStaleOutcomeWrite) {
			t.Fatalf("expected ErrStaleOutcomeWrite on post-terminal fenced overwrite, got %v", err)
		}
		// Unfenced RecordActionOutcome preserves exact idempotent replay without mutation
		// while rejecting conflicting writes against terminal state.
		if err := storeB.RecordActionOutcome(ctx, validRes, now.Add(7*time.Second)); err != nil {
			t.Fatalf("expected identical idempotent terminal RecordActionOutcome to succeed, got %v", err)
		}
		conflictingRes := validRes
		conflictingRes.ReceiptRef = "conflicting-receipt"
		if err := storeA.RecordActionOutcome(ctx, conflictingRes, now.Add(8*time.Second)); !errors.Is(err, runtime.ErrStaleOutcomeWrite) {
			t.Fatalf("expected ErrStaleOutcomeWrite on conflicting terminal RecordActionOutcome, got %v", err)
		}
	})

	t.Run("historical_legacy_row", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "seq_hist_legacy.db")
		storeA, err := runtime.OpenOutboxStore(ctx, dbPath)
		if err != nil {
			t.Fatalf("open storeA: %v", err)
		}
		defer func() { _ = storeA.Close() }()
		storeB, err := runtime.OpenOutboxStore(ctx, dbPath)
		if err != nil {
			t.Fatalf("open storeB: %v", err)
		}
		defer func() { _ = storeB.Close() }()

		// Commit a genuinely historical legacy row (nil assignment -> no assignment/mapping rows).
		snap, batch, actions := makeN03SampleSnapshotAndBatch("swm-seq-hist", "dec-seq-hist", "act-seq-hist", "ev-seq-hist")
		if _, _, err := storeA.CommitDecisionAndOutbox(
			ctx, contract.SourceDriver, "ev-seq-hist", snap, batch, actions, 0, "", now,
		); err != nil {
			t.Fatalf("commit historical legacy: %v", err)
		}

		// Connection A acquires lease and claims pending -> dispatched (attempts=1).
		leaseA, err := storeA.AcquireActionDispatchLease(ctx, "dec-seq-hist", "act-seq-hist")
		if err != nil {
			t.Fatalf("acquire historical lease A: %v", err)
		}
		recA, err := storeA.ClaimActionForDispatch(ctx, runtime.ActionClaimRequest{
			DecisionID: "dec-seq-hist",
			ActionID:   "act-seq-hist",
			OwnerPath:  runtime.OwnerPathLegacy,
			OwnerEpoch: 1,
			ClaimantID: "conn-A",
			Lease:      leaseA,
			NowUTC:     now,
		})
		if err != nil || recA.Attempts != 1 {
			t.Fatalf("historical claim A failed: rec=%+v err=%v", recA, err)
		}

		// Connection B sequentially tries lease + ClaimActionForDispatch while A is live -> MUST fail.
		if _, err := storeB.AcquireActionDispatchLease(ctx, "dec-seq-hist", "act-seq-hist"); !errors.Is(err, runtime.ErrSenderActive) {
			t.Fatalf("expected ErrSenderActive on historical row while A live, got %v", err)
		}
		if _, err := storeB.ClaimActionForDispatch(ctx, runtime.ActionClaimRequest{
			DecisionID: "dec-seq-hist",
			ActionID:   "act-seq-hist",
			OwnerPath:  runtime.OwnerPathLegacy,
			OwnerEpoch: 1,
			ClaimantID: "conn-B",
			NowUTC:     now.Add(time.Second),
		}); !errors.Is(err, runtime.ErrClaimLost) {
			t.Fatalf("expected ErrClaimLost when B sequentially claims live historical legacy row, got %v", err)
		}
		rows, err := storeA.LoadOutboxActions(ctx, "dec-seq-hist")
		if err != nil || len(rows) != 1 || rows[0].Attempts != 1 {
			t.Fatalf("historical attempts mutated by ordinary claimant B: rows=%+v err=%v", rows, err)
		}

		// After A releases (crash), B acquires leaseB and reclaims ONCE with verified proof.
		_ = leaseA.Release()
		leaseB, err := storeB.AcquireActionDispatchLease(ctx, "dec-seq-hist", "act-seq-hist")
		if err != nil {
			t.Fatalf("acquire historical lease B: %v", err)
		}
		defer func() { _ = leaseB.Release() }()
		absentAct := newNonDedupCountingActuator(contract.NewFakeClock(now, "boot-hist"))
		proof, _, foundLookup, err := runtime.ProveReceiverAbsence(ctx, absentAct, "swm-seq-hist", "dec-seq-hist", "act-seq-hist", 1, "", leaseB)
		if err != nil || foundLookup {
			t.Fatalf("ProveReceiverAbsence historical: found=%v err=%v", foundLookup, err)
		}
		recB, err := storeB.ReclaimActionAfterProvenAbsence(ctx, runtime.ActionReclaimRequest{
			DecisionID:    "dec-seq-hist",
			ActionID:      "act-seq-hist",
			OwnerPath:     runtime.OwnerPathLegacy,
			OwnerEpoch:    1,
			ClaimantID:    "conn-B",
			PriorAttempts: 1,
			Lease:         leaseB,
			AbsenceProof:  proof,
			NowUTC:        now.Add(2 * time.Second),
		})
		if err != nil || recB.Attempts != 2 {
			t.Fatalf("historical fenced reclaim B failed: rec=%+v err=%v", recB, err)
		}

		// Stale duplicate historical reclaim with PriorAttempts=1 fails closed.
		if _, err := storeB.ReclaimActionAfterProvenAbsence(ctx, runtime.ActionReclaimRequest{
			DecisionID:    "dec-seq-hist",
			ActionID:      "act-seq-hist",
			OwnerPath:     runtime.OwnerPathLegacy,
			OwnerEpoch:    1,
			ClaimantID:    "conn-B-dup",
			PriorAttempts: 1,
			Lease:         leaseB,
			AbsenceProof:  proof,
			NowUTC:        now.Add(3 * time.Second),
		}); !errors.Is(err, runtime.ErrClaimLost) {
			t.Fatalf("expected ErrClaimLost on stale duplicate historical reclaim, got %v", err)
		}
	})

	t.Run("candidate_row", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "seq_cand.db")
		storeA, err := runtime.OpenOutboxStore(ctx, dbPath)
		if err != nil {
			t.Fatalf("open storeA: %v", err)
		}
		defer func() { _ = storeA.Close() }()
		storeB, err := runtime.OpenOutboxStore(ctx, dbPath)
		if err != nil {
			t.Fatalf("open storeB: %v", err)
		}
		defer func() { _ = storeB.Close() }()

		snap, batch, actions := makeN03SampleSnapshotAndBatch("swm-seq-cand", "dec-seq-cand", "act-seq-cand", "ev-seq-cand")
		assign := &runtime.ExecutionAssignment{
			SwarmID:        "swm-seq-cand",
			TriggerSource:  contract.SourceDriver,
			TriggerEventID: "ev-seq-cand",
			RequestDigest:  "req-seq-cand",
			GraphPin:       "graph-v1",
			ProfilePin:     "prof-v1",
			OwnerPath:      runtime.OwnerPathCandidate,
			OwnerEpoch:     2,
			CreatedAtUTC:   now,
		}
		if _, _, err := storeA.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-seq-cand", snap, batch, actions, 0, "", assign, now,
		); err != nil {
			t.Fatalf("commit candidate: %v", err)
		}

		leaseA, err := storeA.AcquireActionDispatchLease(ctx, "dec-seq-cand", "act-seq-cand")
		if err != nil {
			t.Fatalf("acquire cand lease A: %v", err)
		}
		recA, err := storeA.ClaimActionForDispatch(ctx, runtime.ActionClaimRequest{
			DecisionID:    "dec-seq-cand",
			ActionID:      "act-seq-cand",
			OwnerPath:     runtime.OwnerPathCandidate,
			OwnerEpoch:    2,
			ClaimantID:    "cand-A",
			ReservationID: "cand-res-A",
			Lease:         leaseA,
			NowUTC:        now,
		})
		if err != nil || recA.Attempts != 1 {
			t.Fatalf("candidate claim A failed: rec=%+v err=%v", recA, err)
		}

		if _, err := storeB.ClaimActionForDispatch(ctx, runtime.ActionClaimRequest{
			DecisionID:    "dec-seq-cand",
			ActionID:      "act-seq-cand",
			OwnerPath:     runtime.OwnerPathCandidate,
			OwnerEpoch:    2,
			ClaimantID:    "cand-B",
			ReservationID: "cand-res-B",
			NowUTC:        now.Add(time.Second),
		}); !errors.Is(err, runtime.ErrClaimLost) {
			t.Fatalf("expected ErrClaimLost on sequential candidate claim B, got %v", err)
		}

		_ = leaseA.Release()
		leaseB, err := storeB.AcquireActionDispatchLease(ctx, "dec-seq-cand", "act-seq-cand")
		if err != nil {
			t.Fatalf("acquire cand lease B: %v", err)
		}
		defer func() { _ = leaseB.Release() }()
		absentAct := newNonDedupCountingActuator(contract.NewFakeClock(now, "boot-cand"))
		proof, _, foundLookup, err := runtime.ProveReceiverAbsence(ctx, absentAct, "swm-seq-cand", "dec-seq-cand", "act-seq-cand", 1, "cand-res-A", leaseB)
		if err != nil || foundLookup {
			t.Fatalf("ProveReceiverAbsence candidate: found=%v err=%v", foundLookup, err)
		}
		recB, err := storeB.ReclaimActionAfterProvenAbsence(ctx, runtime.ActionReclaimRequest{
			DecisionID:         "dec-seq-cand",
			ActionID:           "act-seq-cand",
			OwnerPath:          runtime.OwnerPathCandidate,
			OwnerEpoch:         2,
			ClaimantID:         "cand-B",
			ReservationID:      "cand-res-B-reclaim",
			PriorReservationID: "cand-res-A",
			PriorAttempts:      1,
			Lease:              leaseB,
			AbsenceProof:       proof,
			NowUTC:             now.Add(2 * time.Second),
		})
		if err != nil || recB.Attempts != 2 || recB.ReservationID != "cand-res-B-reclaim" {
			t.Fatalf("candidate fenced reclaim B failed: rec=%+v err=%v", recB, err)
		}
	})
}

// nonDedupCountingActuator counts EVERY ExecuteAction invocation without
// receiver-side deduplication so any double send is immediately exposed.
type nonDedupCountingActuator struct {
	mu           sync.Mutex
	clock        *contract.FakeClock
	executeCount int
	lookupCount  int
	results      map[string]contract.ActionResult
}

func newNonDedupCountingActuator(clock *contract.FakeClock) *nonDedupCountingActuator {
	return &nonDedupCountingActuator{
		clock:   clock,
		results: make(map[string]contract.ActionResult),
	}
}

func (a *nonDedupCountingActuator) ExecuteAction(_ context.Context, swarmID string, decisionID string, action contract.Action) (contract.ActionResult, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.executeCount++
	res := contract.ActionResult{
		DecisionID: decisionID,
		ActionID:   action.ActionID,
		Status:     contract.ApplyApplied,
		Reason:     contract.ReasonOK,
		ReceiptRef: "non-dedup-receipt",
		RecordedAt: a.clock.NowUTC(),
	}
	a.results[swarmID+"/"+decisionID+"/"+action.ActionID] = res
	return res, nil
}

func (a *nonDedupCountingActuator) LookupActionResult(_ context.Context, swarmID string, decisionID, actionID string) (contract.ActionResult, bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.lookupCount++
	res, ok := a.results[swarmID+"/"+decisionID+"/"+actionID]
	return res, ok, nil
}

func (a *nonDedupCountingActuator) counts() (execs, lookups int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.executeCount, a.lookupCount
}

func TestN03TwoRealServicesLiveSenderExclusionAndPausedRetry(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 27, 21, 10, 0, 0, time.UTC)

	runLivePauseDrill := func(t *testing.T, historical bool) {
		t.Helper()
		dbPath := filepath.Join(t.TempDir(), "two_services.db")
		h := newHarness(t)
		snap, batch, actions := makeN03SampleSnapshotAndBatch("swm-live2", "dec-live2", "act-live2", "ev-live2")
		h.seedFromSnapshot(snap)
		receiver := newNonDedupCountingActuator(h.clock)

		// Pre-commit one pending decision in the shared WAL database.
		seedStore, err := runtime.OpenOutboxStore(ctx, dbPath)
		if err != nil {
			t.Fatalf("open seed store: %v", err)
		}
		if historical {
			if _, _, err := seedStore.CommitDecisionAndOutbox(
				ctx, contract.SourceDriver, "ev-live2", snap, batch, actions, 0, "", now,
			); err != nil {
				t.Fatalf("seed historical decision: %v", err)
			}
		} else {
			assign := &runtime.ExecutionAssignment{
				SwarmID:        "swm-live2",
				TriggerSource:  contract.SourceDriver,
				TriggerEventID: "ev-live2",
				RequestDigest:  "req-live2",
				GraphPin:       "graph-v1",
				ProfilePin:     "prof-v1",
				OwnerPath:      runtime.OwnerPathLegacy,
				OwnerEpoch:     1,
				CreatedAtUTC:   now,
			}
			if _, _, err := seedStore.CommitDecisionAndOutboxWithAssignment(
				ctx, contract.SourceDriver, "ev-live2", snap, batch, actions, 0, "", assign, now,
			); err != nil {
				t.Fatalf("seed mapped legacy decision: %v", err)
			}
		}
		_ = seedStore.Close()

		enteredA := make(chan struct{})
		releaseA := make(chan struct{})
		svcA, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        dbPath,
			StateProvider: h,
			Actuator:      receiver,
			Clock:         h.clock,
			Ownership:     &runtime.OwnershipConfig{OwnerPath: runtime.OwnerPathLegacy, OwnerEpoch: 1, ClaimantID: "svc-A"},
			Faults: &runtime.FaultHooks{
				AfterMarkDispatched: func(context.Context, string, contract.Action) error {
					close(enteredA)
					<-releaseA
					return nil // A resumes and calls ExecuteAction!
				},
			},
		})
		if err != nil {
			t.Fatalf("open svcA: %v", err)
		}
		defer func() { _ = svcA.Close() }()

		svcB, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        dbPath,
			StateProvider: h,
			Actuator:      receiver,
			Clock:         h.clock,
			Ownership:     &runtime.OwnershipConfig{OwnerPath: runtime.OwnerPathLegacy, OwnerEpoch: 1, ClaimantID: "svc-B"},
		})
		if err != nil {
			t.Fatalf("open svcB: %v", err)
		}
		defer func() { _ = svcB.Close() }()

		doneA := make(chan error, 1)
		go func() {
			_, rErr := svcA.ReconcileOutbox(ctx, "swm-live2")
			doneA <- rErr
		}()

		// Wait until A has durably marked dispatched and is paused BEFORE ExecuteAction.
		<-enteredA

		// Service B runs real recovery on its own separate SQLite connection while A is live.
		recB, err := svcB.ReconcileOutbox(ctx, "swm-live2")
		if err != nil {
			t.Fatalf("svcB ReconcileOutbox while A live returned error: %v", err)
		}
		execs, lookups := receiver.counts()
		if execs != 0 || lookups != 0 || recB.ActionsDispatched != 0 {
			t.Fatalf("svcB must conservatively hold while A is live: execs=%d lookups=%d recB=%+v", execs, lookups, recB)
		}
		rowsMid, err := svcB.Outbox().LoadOutboxActions(ctx, "dec-live2")
		if err != nil || len(rowsMid) != 1 || rowsMid[0].Attempts != 1 || rowsMid[0].Status != runtime.OutboxDispatched {
			t.Fatalf("A's in-flight row altered while A paused: rows=%+v err=%v", rowsMid, err)
		}

		// Resume A: A sends exactly once and persists terminal OutboxApplied.
		close(releaseA)
		if err := <-doneA; err != nil {
			t.Fatalf("svcA ReconcileOutbox failed on resume: %v", err)
		}
		execs, _ = receiver.counts()
		if execs != 1 {
			t.Fatalf("expected exactly 1 receiver ExecuteAction call, got %d", execs)
		}

		// Subsequent recovery by B observes terminal state and sends 0 more times.
		if _, err := svcB.ReconcileOutbox(ctx, "swm-live2"); err != nil {
			t.Fatalf("post-settle svcB ReconcileOutbox: %v", err)
		}
		execs, _ = receiver.counts()
		if execs != 1 {
			t.Fatalf("expected exactly 1 total receiver ExecuteAction call after B re-reconcile, got %d", execs)
		}
	}

	t.Run("mapped_legacy_live_A_paused_before_send", func(t *testing.T) {
		runLivePauseDrill(t, false)
	})
	t.Run("historical_legacy_live_A_paused_before_send", func(t *testing.T) {
		runLivePauseDrill(t, true)
	})

	t.Run("paused_retry_after_genuine_crash_excludes_third_service", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "paused_retry.db")
		h := newHarness(t)
		snap, batch, actions := makeN03SampleSnapshotAndBatch("swm-retry", "dec-retry", "act-retry", "ev-retry")
		h.seedFromSnapshot(snap)
		receiver := newNonDedupCountingActuator(h.clock)

		seedStore, err := runtime.OpenOutboxStore(ctx, dbPath)
		if err != nil {
			t.Fatalf("open seed store: %v", err)
		}
		assign := &runtime.ExecutionAssignment{
			SwarmID:        "swm-retry",
			TriggerSource:  contract.SourceDriver,
			TriggerEventID: "ev-retry",
			RequestDigest:  "req-retry",
			GraphPin:       "graph-v1",
			ProfilePin:     "prof-v1",
			OwnerPath:      runtime.OwnerPathLegacy,
			OwnerEpoch:     1,
			CreatedAtUTC:   now,
		}
		if _, _, err := seedStore.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-retry", snap, batch, actions, 0, "", assign, now,
		); err != nil {
			t.Fatalf("seed decision: %v", err)
		}
		_ = seedStore.Close()

		// Step 1: Service A genuinely crashes right after marking dispatched (before ExecuteAction).
		svcA, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        dbPath,
			StateProvider: h,
			Actuator:      receiver,
			Clock:         h.clock,
			Ownership:     &runtime.OwnershipConfig{OwnerPath: runtime.OwnerPathLegacy, OwnerEpoch: 1, ClaimantID: "svc-A"},
			Faults: &runtime.FaultHooks{
				AfterMarkDispatched: func(context.Context, string, contract.Action) error {
					return errors.New("simulated genuine crash before send")
				},
			},
		})
		if err != nil {
			t.Fatalf("open svcA: %v", err)
		}
		if _, err := svcA.ReconcileOutbox(ctx, "swm-retry"); !errors.Is(err, runtime.ErrInterruptedInFlight) {
			t.Fatalf("expected ErrInterruptedInFlight from crashing svcA, got %v", err)
		}
		_ = svcA.Close()

		// Step 2: Service B recovers, proves absence, reclaims (attempts=2), and pauses in AfterMarkDispatched.
		enteredB := make(chan struct{})
		releaseB := make(chan struct{})
		svcB, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        dbPath,
			StateProvider: h,
			Actuator:      receiver,
			Clock:         h.clock,
			Ownership:     &runtime.OwnershipConfig{OwnerPath: runtime.OwnerPathLegacy, OwnerEpoch: 1, ClaimantID: "svc-B"},
			Faults: &runtime.FaultHooks{
				AfterMarkDispatched: func(context.Context, string, contract.Action) error {
					close(enteredB)
					<-releaseB
					return nil // B resumes its retry send!
				},
			},
		})
		if err != nil {
			t.Fatalf("open svcB: %v", err)
		}
		defer func() { _ = svcB.Close() }()

		svcC, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        dbPath,
			StateProvider: h,
			Actuator:      receiver,
			Clock:         h.clock,
			Ownership:     &runtime.OwnershipConfig{OwnerPath: runtime.OwnerPathLegacy, OwnerEpoch: 1, ClaimantID: "svc-C"},
		})
		if err != nil {
			t.Fatalf("open svcC: %v", err)
		}
		defer func() { _ = svcC.Close() }()

		doneB := make(chan error, 1)
		go func() {
			_, rErr := svcB.ReconcileOutbox(ctx, "swm-retry")
			doneB <- rErr
		}()
		<-enteredB

		// Step 3: While B is paused in its retry, Service C runs recovery -> MUST hold (0 sends, attempts stays 2).
		if _, err := svcC.ReconcileOutbox(ctx, "swm-retry"); err != nil {
			t.Fatalf("svcC ReconcileOutbox while B paused: %v", err)
		}
		execs, _ := receiver.counts()
		if execs != 0 {
			t.Fatalf("svcC sent while B was paused in retry: execs=%d", execs)
		}
		rowsMid, err := svcC.Outbox().LoadOutboxActions(ctx, "dec-retry")
		if err != nil || len(rowsMid) != 1 || rowsMid[0].Attempts != 2 {
			t.Fatalf("expected attempts=2 during paused retry, got rows=%+v err=%v", rowsMid, err)
		}

		// Step 4: Resume B -> sends exactly once and settles.
		close(releaseB)
		if err := <-doneB; err != nil {
			t.Fatalf("svcB ReconcileOutbox failed on retry resume: %v", err)
		}
		execs, _ = receiver.counts()
		if execs != 1 {
			t.Fatalf("expected exactly 1 total non-dedup receiver execution, got %d", execs)
		}
	})
}

func TestN03LeaseSafetyCanonicalPathPanicAndConcurrency(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 27, 21, 18, 0, 0, time.UTC)

	t.Run("symlink_canonical_namespace_and_hardlink_fail_closed", func(t *testing.T) {
		dir := t.TempDir()
		realPath := filepath.Join(dir, "real.db")
		symPath := filepath.Join(dir, "alias.db")
		hardPath := filepath.Join(dir, "hardlink.db")

		storeA, err := runtime.OpenOutboxStore(ctx, realPath)
		if err != nil {
			t.Fatalf("open real store: %v", err)
		}
		defer func() { _ = storeA.Close() }()

		if err := os.Symlink(realPath, symPath); err != nil {
			t.Fatalf("symlink db: %v", err)
		}
		storeSym, err := runtime.OpenOutboxStore(ctx, symPath)
		if err != nil {
			t.Fatalf("open symlink store: %v", err)
		}
		defer func() { _ = storeSym.Close() }()

		leaseA, err := storeA.AcquireActionDispatchLease(ctx, "dec-canon", "act-canon")
		if err != nil {
			t.Fatalf("acquire lease on real path: %v", err)
		}
		// Symlink connection MUST share the exact same canonical lock namespace!
		if _, err := storeSym.AcquireActionDispatchLease(ctx, "dec-canon", "act-canon"); !errors.Is(err, runtime.ErrSenderActive) {
			t.Fatalf("expected ErrSenderActive across symlinked DB path, got %v", err)
		}

		// Concurrent Active() vs Release() race check (verified under -race).
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 50 {
					_ = leaseA.Active()
				}
			}()
		}
		_ = leaseA.Release()
		wg.Wait()
		if leaseA.Active() {
			t.Fatalf("leaseA must be inactive after Release")
		}

		// Hardlink alias MUST fail closed on OpenOutboxStore.
		if err := os.Link(realPath, hardPath); err != nil {
			t.Fatalf("hardlink db: %v", err)
		}
		if badStore, err := runtime.OpenOutboxStore(ctx, hardPath); !errors.Is(err, runtime.ErrInvalidConfig) {
			if badStore != nil {
				_ = badStore.Close()
			}
			t.Fatalf("expected ErrInvalidConfig on hardlink-aliased DB path, got %v", err)
		}
	})

	t.Run("recovered_panic_releases_dispatch_lease", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "panic_release.db")
		h := newHarness(t)
		snap, batch, actions := makeN03SampleSnapshotAndBatch("swm-panic", "dec-panic", "act-panic", "ev-panic")
		h.seedFromSnapshot(snap)
		receiver := newNonDedupCountingActuator(h.clock)

		seedStore, err := runtime.OpenOutboxStore(ctx, dbPath)
		if err != nil {
			t.Fatalf("open seed store: %v", err)
		}
		assign := &runtime.ExecutionAssignment{
			SwarmID:        "swm-panic",
			TriggerSource:  contract.SourceDriver,
			TriggerEventID: "ev-panic",
			RequestDigest:  "req-panic",
			GraphPin:       "graph-v1",
			ProfilePin:     "prof-v1",
			OwnerPath:      runtime.OwnerPathLegacy,
			OwnerEpoch:     1,
			CreatedAtUTC:   now,
		}
		if _, _, err := seedStore.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-panic", snap, batch, actions, 0, "", assign, now,
		); err != nil {
			t.Fatalf("seed decision: %v", err)
		}
		_ = seedStore.Close()

		svcPanic, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        dbPath,
			StateProvider: h,
			Actuator:      receiver,
			Clock:         h.clock,
			Faults: &runtime.FaultHooks{
				AfterMarkDispatched: func(context.Context, string, contract.Action) error {
					panic("simulated hook panic while holding lease")
				},
			},
		})
		if err != nil {
			t.Fatalf("open panic svc: %v", err)
		}
		defer func() { _ = svcPanic.Close() }()

		panicked := false
		func() {
			defer func() {
				if r := recover(); r != nil {
					panicked = true
				}
			}()
			_, _ = svcPanic.ReconcileOutbox(ctx, "swm-panic")
		}()
		if !panicked {
			t.Fatalf("expected simulated panic inside AfterMarkDispatched")
		}

		// Lease MUST have been released by defer even on recovered panic; a second
		// Service immediately recovers and executes once.
		svcRec, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        dbPath,
			StateProvider: h,
			Actuator:      receiver,
			Clock:         h.clock,
		})
		if err != nil {
			t.Fatalf("open recovery svc: %v", err)
		}
		defer func() { _ = svcRec.Close() }()
		summary, err := svcRec.ReconcileOutbox(ctx, "swm-panic")
		if err != nil || summary.DecisionsReconciled != 1 || summary.ActionsDispatched != 1 {
			t.Fatalf("expected recovery after panic to reclaim & send once: summary=%+v err=%v", summary, err)
		}
		execs, _ := receiver.counts()
		if execs != 1 {
			t.Fatalf("expected 1 execution after panic recovery, got %d", execs)
		}
	})
}

func TestN03DuplicateCommitGuardsAssignmentsPinsEpochAndMappings(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 27, 23, 0, 0, 0, time.UTC)

	t.Run("candidate_duplicate_guards_and_missing_mapping", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "dup_cand_guards.db")
		store, err := runtime.OpenOutboxStore(ctx, dbPath)
		if err != nil {
			t.Fatalf("open store: %v", err)
		}
		defer func() { _ = store.Close() }()

		snap, batch, actions := makeN03SampleSnapshotAndBatch("swm-dup-cand", "dec-dup-cand", "act-dup-cand", "ev-dup-cand")
		assign := &runtime.ExecutionAssignment{
			SwarmID:        "swm-dup-cand",
			TriggerSource:  contract.SourceDriver,
			TriggerEventID: "ev-dup-cand",
			RequestDigest:  "req-dup-cand",
			GraphPin:       "graph-v1",
			ProfilePin:     "prof-v1",
			OwnerPath:      runtime.OwnerPathCandidate,
			OwnerEpoch:     2,
			CreatedAtUTC:   now,
		}
		if _, created, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-dup-cand", snap, batch, actions, 0, "", assign, now,
		); err != nil || !created {
			t.Fatalf("initial candidate commit: created=%v err=%v", created, err)
		}

		// 1. Legacy CommitDecisionAndOutbox (nil assignment) on same tuple MUST fail closed.
		if _, _, err := store.CommitDecisionAndOutbox(
			ctx, contract.SourceDriver, "ev-dup-cand", snap, batch, actions, 0, "", now,
		); !errors.Is(err, runtime.ErrOwnershipConflict) {
			t.Fatalf("expected ErrOwnershipConflict for legacy nil-assignment duplicate on candidate tuple, got %v", err)
		}

		// 2. Identical candidate replay succeeds idempotently (created=false).
		dupDec, createdDup, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-dup-cand", snap, batch, actions, 0, "", assign, now,
		)
		if err != nil || createdDup || dupDec.DecisionID != "dec-dup-cand" {
			t.Fatalf("identical candidate replay failed: dec=%+v created=%v err=%v", dupDec, createdDup, err)
		}

		// 3. Non-nil candidate replay with changed OwnerEpoch (identical trigger digest) MUST fail closed.
		badEpoch := *assign
		badEpoch.OwnerEpoch = 3
		if _, _, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-dup-cand", snap, batch, actions, 0, "", &badEpoch, now,
		); !errors.Is(err, runtime.ErrAssignmentConflict) {
			t.Fatalf("expected ErrAssignmentConflict on changed OwnerEpoch replay, got %v", err)
		}

		// 4. Non-nil candidate replay with changed GraphPin MUST fail closed.
		badPin := *assign
		badPin.GraphPin = "graph-v2"
		if _, _, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-dup-cand", snap, batch, actions, 0, "", &badPin, now,
		); !errors.Is(err, runtime.ErrAssignmentConflict) {
			t.Fatalf("expected ErrAssignmentConflict on changed GraphPin replay, got %v", err)
		}

		// 5. Non-nil candidate replay with changed DependsOnActions (identical trigger digest/epoch/pins) MUST fail closed.
		mutAction := actions[0]
		mutAction.DependsOnActions = []string{"other-act-1"}
		mutBatch := batch
		mutBatch.Actions = []contract.Action{mutAction}
		if _, _, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-dup-cand", snap, mutBatch, []contract.Action{mutAction}, 0, "", assign, now,
		); !errors.Is(err, runtime.ErrMappingConflict) {
			t.Fatalf("expected ErrMappingConflict on changed DependsOnActions duplicate replay, got %v", err)
		}

		// 6. Missing persisted candidate action_operation_mapping MUST fail closed on duplicate return.
		rawDB := openRawSQLiteForTest(t, dbPath)
		if _, err := rawDB.Exec(`DELETE FROM action_operation_mappings WHERE decision_id = 'dec-dup-cand'`); err != nil {
			t.Fatalf("delete candidate mapping: %v", err)
		}
		if _, _, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-dup-cand", snap, batch, actions, 0, "", assign, now,
		); !errors.Is(err, runtime.ErrMalformedCandidateState) {
			t.Fatalf("expected ErrMalformedCandidateState on duplicate commit with missing candidate mapping, got %v", err)
		}

		// 7. Missing persisted candidate execution_assignments row MUST fail closed even for nil caller.
		if _, err := rawDB.Exec(`DELETE FROM execution_assignments WHERE swarm_id = 'swm-dup-cand'`); err != nil {
			t.Fatalf("delete candidate assignment: %v", err)
		}
		if _, _, err := store.CommitDecisionAndOutbox(
			ctx, contract.SourceDriver, "ev-dup-cand", snap, batch, actions, 0, "", now,
		); !errors.Is(err, runtime.ErrMalformedCandidateState) {
			t.Fatalf("expected ErrMalformedCandidateState on nil duplicate commit with missing candidate assignment, got %v", err)
		}
	})

	t.Run("historical_legacy_replay_preserved", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "dup_hist_legacy.db")
		store, err := runtime.OpenOutboxStore(ctx, dbPath)
		if err != nil {
			t.Fatalf("open store: %v", err)
		}
		defer func() { _ = store.Close() }()

		snap, batch, actions := makeN03SampleSnapshotAndBatch("swm-dup-hist", "dec-dup-hist", "act-dup-hist", "ev-dup-hist")
		if _, created, err := store.CommitDecisionAndOutbox(
			ctx, contract.SourceDriver, "ev-dup-hist", snap, batch, actions, 0, "", now,
		); err != nil || !created {
			t.Fatalf("historical legacy commit: created=%v err=%v", created, err)
		}

		// Historical legacy nil replay MUST still succeed idempotently.
		rec, created2, err := store.CommitDecisionAndOutbox(
			ctx, contract.SourceDriver, "ev-dup-hist", snap, batch, actions, 0, "", now,
		)
		if err != nil || created2 || rec.DecisionID != "dec-dup-hist" {
			t.Fatalf("historical legacy nil replay failed: rec=%+v created=%v err=%v", rec, created2, err)
		}

		// Historical legacy replay with explicit legacy assignment succeeds idempotently.
		legAssign := &runtime.ExecutionAssignment{
			SwarmID:        "swm-dup-hist",
			TriggerSource:  contract.SourceDriver,
			TriggerEventID: "ev-dup-hist",
			RequestDigest:  "req-dup-hist",
			GraphPin:       "graph-v1",
			ProfilePin:     "prof-v1",
			OwnerPath:      runtime.OwnerPathLegacy,
			OwnerEpoch:     1,
			CreatedAtUTC:   now,
		}
		if _, created3, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-dup-hist", snap, batch, actions, 0, "", legAssign, now,
		); err != nil || created3 {
			t.Fatalf("historical legacy explicit-legacy replay failed: created=%v err=%v", created3, err)
		}

		// Candidate caller attempting to claim historical legacy trigger MUST fail closed.
		candAssign := *legAssign
		candAssign.OwnerPath = runtime.OwnerPathCandidate
		if _, _, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-dup-hist", snap, batch, actions, 0, "", &candAssign, now,
		); !errors.Is(err, runtime.ErrOwnershipConflict) {
			t.Fatalf("expected ErrOwnershipConflict when candidate replays historical legacy trigger, got %v", err)
		}
	})

	t.Run("one_to_one_action_bijection_assigned_legacy_and_rebase_parent_guards", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "dup_bijection_rebase.db")
		store, err := runtime.OpenOutboxStore(ctx, dbPath)
		if err != nil {
			t.Fatalf("open store: %v", err)
		}
		defer func() { _ = store.Close() }()

		// 1. Persist candidate [A, B], replay [A, A] -> MUST fail closed with ErrMappingConflict.
		snapAB, batchAB, actionsA := makeN03SampleSnapshotAndBatch("swm-bij", "dec-bij-ab", "act-A", "ev-bij-ab")
		actA := actionsA[0]
		actB := actA
		actB.ActionID = "act-B"
		actB.Subject = contract.ActionSubject{TaskName: "t2"}
		actB.Params = contract.ActionParams{ReviewTaskNames: []string{"t2"}}
		batchAB.Actions = []contract.Action{actA, actB}
		assignAB := &runtime.ExecutionAssignment{
			SwarmID:        "swm-bij",
			TriggerSource:  contract.SourceDriver,
			TriggerEventID: "ev-bij-ab",
			RequestDigest:  "req-bij-ab",
			GraphPin:       "graph-v1",
			ProfilePin:     "prof-v1",
			OwnerPath:      runtime.OwnerPathCandidate,
			OwnerEpoch:     1,
			CreatedAtUTC:   now,
		}
		if _, created, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-bij-ab", snapAB, batchAB, []contract.Action{actA, actB}, 0, "", assignAB, now,
		); err != nil || !created {
			t.Fatalf("commit [A,B]: created=%v err=%v", created, err)
		}
		if _, _, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-bij-ab", snapAB, batchAB, []contract.Action{actA, actA}, 0, "", assignAB, now,
		); !errors.Is(err, runtime.ErrMappingConflict) {
			t.Fatalf("expected ErrMappingConflict when replaying [A,A] for persisted [A,B], got %v", err)
		}

		// 2. Assigned legacy [A]: replay [C] MUST fail with ErrMappingConflict, and missing
		// mapping MUST fail with ErrMalformedCandidateState.
		snapLeg, batchLeg, actionsLeg := makeN03SampleSnapshotAndBatch("swm-leg-bij", "dec-leg-bij", "act-leg-A", "ev-leg-bij")
		assignLeg := &runtime.ExecutionAssignment{
			SwarmID:        "swm-leg-bij",
			TriggerSource:  contract.SourceDriver,
			TriggerEventID: "ev-leg-bij",
			RequestDigest:  "req-leg-bij",
			GraphPin:       "graph-v1",
			ProfilePin:     "prof-v1",
			OwnerPath:      runtime.OwnerPathLegacy,
			OwnerEpoch:     1,
			CreatedAtUTC:   now,
		}
		if _, created, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-leg-bij", snapLeg, batchLeg, actionsLeg, 0, "", assignLeg, now,
		); err != nil || !created {
			t.Fatalf("commit assigned legacy [A]: created=%v err=%v", created, err)
		}
		actC := actionsLeg[0]
		actC.ActionID = "act-leg-C"
		if _, _, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-leg-bij", snapLeg, batchLeg, []contract.Action{actC}, 0, "", assignLeg, now,
		); !errors.Is(err, runtime.ErrMappingConflict) {
			t.Fatalf("expected ErrMappingConflict when assigned legacy replays [C] for [A], got %v", err)
		}
		rawDB := openRawSQLiteForTest(t, dbPath)
		if _, err := rawDB.Exec(`DELETE FROM action_operation_mappings WHERE decision_id = 'dec-leg-bij'`); err != nil {
			t.Fatalf("delete assigned legacy mapping: %v", err)
		}
		if _, _, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-leg-bij", snapLeg, batchLeg, actionsLeg, 0, "", assignLeg, now,
		); !errors.Is(err, runtime.ErrMalformedCandidateState) {
			t.Fatalf("expected ErrMalformedCandidateState when assigned legacy mapping is missing, got %v", err)
		}

		// 3. Rebase parent guards: cross-swarm, cross-owner, pin mismatch, and nonexistent
		// parent MUST fail closed BEFORE visibility and leave the parent untouched.
		snapChild, batchChild, actionsChild := makeN03SampleSnapshotAndBatch("swm-other", "dec-child-xswarm", "act-child-1", "ev-child-xswarm")
		assignChild := &runtime.ExecutionAssignment{
			SwarmID:        "swm-other",
			TriggerSource:  contract.SourceDriver,
			TriggerEventID: "ev-child-xswarm",
			RequestDigest:  "req-child-xswarm",
			GraphPin:       "graph-v1",
			ProfilePin:     "prof-v1",
			OwnerPath:      runtime.OwnerPathCandidate,
			OwnerEpoch:     1,
			CreatedAtUTC:   now,
		}
		if _, _, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-child-xswarm", snapChild, batchChild, actionsChild, 1, "dec-bij-ab", assignChild, now,
		); !errors.Is(err, runtime.ErrOwnershipConflict) {
			t.Fatalf("expected ErrOwnershipConflict for cross-swarm rebasedFromID, got %v", err)
		}

		// Cross-owner (nil/legacy trying to retire candidate parent in same swarm) MUST fail.
		snapSameSwarm, batchSameSwarm, actionsSameSwarm := makeN03SampleSnapshotAndBatch("swm-bij", "dec-child-nil", "act-child-nil", "ev-bij-ab#rebase:1")
		if _, _, err := store.CommitDecisionAndOutbox(
			ctx, contract.SourceDriver, "ev-bij-ab#rebase:1", snapSameSwarm, batchSameSwarm, actionsSameSwarm, 1, "dec-bij-ab", now,
		); !errors.Is(err, runtime.ErrOwnershipConflict) {
			t.Fatalf("expected ErrOwnershipConflict when nil/legacy commit tries to retire candidate parent, got %v", err)
		}

		// Pin mismatch on rebase child MUST fail.
		assignBadPin := &runtime.ExecutionAssignment{
			SwarmID:              "swm-bij",
			TriggerSource:        contract.SourceDriver,
			TriggerEventID:       "ev-bij-ab#rebase:1",
			RequestDigest:        "req-bij-ab",
			GraphPin:             "graph-v99-mismatch",
			ProfilePin:           "prof-v1",
			OwnerPath:            runtime.OwnerPathCandidate,
			OwnerEpoch:           1,
			LogicalParentEventID: "ev-bij-ab",
			CreatedAtUTC:         now,
		}
		if _, _, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-bij-ab#rebase:1", snapSameSwarm, batchSameSwarm, actionsSameSwarm, 1, "dec-bij-ab", assignBadPin, now,
		); !errors.Is(err, runtime.ErrAssignmentConflict) {
			t.Fatalf("expected ErrAssignmentConflict for pin mismatch on rebase child, got %v", err)
		}

		// Nonexistent parent MUST fail before visibility.
		assignGoodRebase := *assignBadPin
		assignGoodRebase.GraphPin = "graph-v1"
		if _, _, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-bij-ab#rebase:1", snapSameSwarm, batchSameSwarm, actionsSameSwarm, 1, "dec-does-not-exist", &assignGoodRebase, now,
		); !errors.Is(err, runtime.ErrAssignmentConflict) {
			t.Fatalf("expected ErrAssignmentConflict for nonexistent rebasedFromID, got %v", err)
		}

		// Rebase against parent in ineligible candidate_committed state MUST fail closed.
		if _, _, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-bij-ab#rebase:1", snapSameSwarm, batchSameSwarm, actionsSameSwarm, 1, "dec-bij-ab", &assignGoodRebase, now,
		); !errors.Is(err, runtime.ErrAssignmentConflict) {
			t.Fatalf("expected ErrAssignmentConflict when rebasing ineligible candidate_committed parent, got %v", err)
		}

		// Verify parent decision dec-bij-ab was NEVER retired and failed child never became visible.
		parentAfter, foundParent, err := store.LoadDecision(ctx, "dec-bij-ab")
		if err != nil || !foundParent || parentAfter.Status != runtime.DecisionCandidateCommitted {
			t.Fatalf("parent decision unexpectedly mutated: found=%v status=%s err=%v", foundParent, parentAfter.Status, err)
		}
		if _, foundChild, err := store.LoadDecision(ctx, "dec-child-nil"); err != nil || foundChild {
			t.Fatalf("failed rebase child unexpectedly became visible: found=%v err=%v", foundChild, err)
		}

		// Mark parent eligible (candidate_stale_pending_rebase) -> valid matching candidate rebase succeeds and retires dec-bij-ab cleanly.
		if err := store.UpdateDecisionStatus(ctx, "dec-bij-ab", runtime.DecisionCandidateStalePendingRebase, now); err != nil {
			t.Fatalf("mark parent candidate_stale_pending_rebase: %v", err)
		}
		if _, created, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-bij-ab#rebase:1", snapSameSwarm, batchSameSwarm, actionsSameSwarm, 1, "dec-bij-ab", &assignGoodRebase, now,
		); err != nil || !created {
			t.Fatalf("valid matching candidate rebase failed: created=%v err=%v", created, err)
		}
		parentRetired, _, err := store.LoadDecision(ctx, "dec-bij-ab")
		if err != nil || parentRetired.Status != runtime.DecisionStaleRebased {
			t.Fatalf("expected parent decision status stale_rebased after valid rebase, got %s (err=%v)", parentRetired.Status, err)
		}
	})

	t.Run("rebase_substitutions_unassigned_legacy_and_same_pin_candidate_parent_B", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "rebase_substitutions.db")
		store, err := runtime.OpenOutboxStore(ctx, dbPath)
		if err != nil {
			t.Fatalf("open store: %v", err)
		}
		defer func() { _ = store.Close() }()
		rawDB := openRawSQLiteForTest(t, dbPath)

		snapshotState := func(swarmID string) (cursor string, decCount, outboxCount, assignCount int) {
			t.Helper()
			_ = rawDB.QueryRow(`SELECT last_decision_id FROM swarm_cursors WHERE swarm_id = ?`, swarmID).Scan(&cursor)
			if err := rawDB.QueryRow(`SELECT COUNT(1) FROM decisions WHERE swarm_id = ?`, swarmID).Scan(&decCount); err != nil {
				t.Fatalf("count decisions: %v", err)
			}
			if err := rawDB.QueryRow(`SELECT COUNT(1) FROM action_outbox WHERE swarm_id = ?`, swarmID).Scan(&outboxCount); err != nil {
				t.Fatalf("count outbox: %v", err)
			}
			if err := rawDB.QueryRow(`SELECT COUNT(1) FROM execution_assignments WHERE swarm_id = ?`, swarmID).Scan(&assignCount); err != nil {
				t.Fatalf("count assignments: %v", err)
			}
			return cursor, decCount, outboxCount, assignCount
		}

		// Substitution 1: Assigned legacy parent in swm-sub-leg; fresh unassigned (nil) legacy
		// child pointing rebasedFromID at it MUST fail closed with unchanged cursor/parent/outbox.
		snapLP, batchLP, actLP := makeN03SampleSnapshotAndBatch("swm-sub-leg", "dec-sub-leg-p", "act-sub-leg-p", "ev-sub-leg-p")
		assignLP := &runtime.ExecutionAssignment{
			SwarmID:        "swm-sub-leg",
			TriggerSource:  contract.SourceDriver,
			TriggerEventID: "ev-sub-leg-p",
			RequestDigest:  "req-sub-leg-p",
			GraphPin:       "graph-leg-v1",
			ProfilePin:     "prof-leg-v1",
			OwnerPath:      runtime.OwnerPathLegacy,
			OwnerEpoch:     1,
			CreatedAtUTC:   now,
		}
		if _, created, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-sub-leg-p", snapLP, batchLP, actLP, 0, "", assignLP, now,
		); err != nil || !created {
			t.Fatalf("commit assigned legacy parent: created=%v err=%v", created, err)
		}
		if err := store.UpdateDecisionStatus(ctx, "dec-sub-leg-p", runtime.DecisionStalePendingRebase, now); err != nil {
			t.Fatalf("mark assigned legacy parent stale_pending_rebase: %v", err)
		}
		beforeCur, beforeDecs, beforeOutbox, beforeAssigns := snapshotState("swm-sub-leg")

		snapLC, batchLC, actLC := makeN03SampleSnapshotAndBatch("swm-sub-leg", "dec-sub-leg-c", "act-sub-leg-c", "ev-sub-leg-p#rebase:1")
		if _, _, err := store.CommitDecisionAndOutbox(
			ctx, contract.SourceDriver, "ev-sub-leg-p#rebase:1", snapLC, batchLC, actLC, 1, "dec-sub-leg-p", now,
		); !errors.Is(err, runtime.ErrOwnershipConflict) {
			t.Fatalf("expected ErrOwnershipConflict when unassigned legacy child tries to retire assigned legacy parent, got %v", err)
		}
		afterCur, afterDecs, afterOutbox, afterAssigns := snapshotState("swm-sub-leg")
		parentLP, _, _ := store.LoadDecision(ctx, "dec-sub-leg-p")
		if afterCur != beforeCur || afterDecs != beforeDecs || afterOutbox != beforeOutbox || afterAssigns != beforeAssigns || parentLP.Status != runtime.DecisionStalePendingRebase {
			t.Fatalf("state mutated on rejected unassigned legacy rebase: before=(%q,%d,%d,%d) after=(%q,%d,%d,%d) parentStatus=%s",
				beforeCur, beforeDecs, beforeOutbox, beforeAssigns, afterCur, afterDecs, afterOutbox, afterAssigns, parentLP.Status)
		}

		// Substitution 2: Two same-pin candidate parents A & B in swm-sub-cand; child bound to A
		// attempting to retire B MUST fail closed with unchanged cursor/parent/outbox.
		snapA, batchA, actA := makeN03SampleSnapshotAndBatch("swm-sub-cand", "dec-cand-A", "act-cand-A", "ev-cand-A")
		assignA := &runtime.ExecutionAssignment{
			SwarmID:        "swm-sub-cand",
			TriggerSource:  contract.SourceDriver,
			TriggerEventID: "ev-cand-A",
			RequestDigest:  "req-cand-A",
			GraphPin:       "graph-shared-v1",
			ProfilePin:     "prof-shared-v1",
			OwnerPath:      runtime.OwnerPathCandidate,
			OwnerEpoch:     1,
			CreatedAtUTC:   now,
		}
		if _, created, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-cand-A", snapA, batchA, actA, 0, "", assignA, now,
		); err != nil || !created {
			t.Fatalf("commit candidate parent A: created=%v err=%v", created, err)
		}
		snapB, batchB, actB := makeN03SampleSnapshotAndBatch("swm-sub-cand", "dec-cand-B", "act-cand-B", "ev-cand-B")
		assignB := *assignA
		assignB.TriggerEventID = "ev-cand-B"
		assignB.RequestDigest = "req-cand-B"
		if _, created, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-cand-B", snapB, batchB, actB, 0, "", &assignB, now,
		); err != nil || !created {
			t.Fatalf("commit candidate parent B: created=%v err=%v", created, err)
		}
		if err := store.UpdateDecisionStatus(ctx, "dec-cand-A", runtime.DecisionCandidateStalePendingRebase, now); err != nil {
			t.Fatalf("mark parent A pending rebase: %v", err)
		}
		if err := store.UpdateDecisionStatus(ctx, "dec-cand-B", runtime.DecisionCandidateStalePendingRebase, now); err != nil {
			t.Fatalf("mark parent B pending rebase: %v", err)
		}
		beforeCurC, beforeDecsC, beforeOutboxC, beforeAssignsC := snapshotState("swm-sub-cand")

		snapChildA, batchChildA, actChildA := makeN03SampleSnapshotAndBatch("swm-sub-cand", "dec-cand-A-r1", "act-cand-A-r1", "ev-cand-A#rebase:1")
		assignChildA := *assignA
		assignChildA.TriggerEventID = "ev-cand-A#rebase:1"
		assignChildA.LogicalParentEventID = "ev-cand-A"
		if _, _, err := store.CommitDecisionAndOutboxWithAssignment(
			ctx, contract.SourceDriver, "ev-cand-A#rebase:1", snapChildA, batchChildA, actChildA, 1, "dec-cand-B", &assignChildA, now,
		); !errors.Is(err, runtime.ErrAssignmentConflict) {
			t.Fatalf("expected ErrAssignmentConflict when child of A tries to retire same-pin candidate parent B, got %v", err)
		}
		afterCurC, afterDecsC, afterOutboxC, afterAssignsC := snapshotState("swm-sub-cand")
		parentA, _, _ := store.LoadDecision(ctx, "dec-cand-A")
		parentB, _, _ := store.LoadDecision(ctx, "dec-cand-B")
		if afterCurC != beforeCurC || afterDecsC != beforeDecsC || afterOutboxC != beforeOutboxC || afterAssignsC != beforeAssignsC ||
			parentA.Status != runtime.DecisionCandidateStalePendingRebase || parentB.Status != runtime.DecisionCandidateStalePendingRebase {
			t.Fatalf("state mutated on rejected A->B substitution: before=(%q,%d,%d,%d) after=(%q,%d,%d,%d) A=%s B=%s",
				beforeCurC, beforeDecsC, beforeOutboxC, beforeAssignsC, afterCurC, afterDecsC, afterOutboxC, afterAssignsC, parentA.Status, parentB.Status)
		}

		// Genuine historical legacy rebase (unassigned parent -> unassigned child of same root event) MUST remain preserved.
		snapHP, batchHP, actHP := makeN03SampleSnapshotAndBatch("swm-sub-hist", "dec-hist-p", "act-hist-p", "ev-hist-p")
		if _, created, err := store.CommitDecisionAndOutbox(
			ctx, contract.SourceDriver, "ev-hist-p", snapHP, batchHP, actHP, 0, "", now,
		); err != nil || !created {
			t.Fatalf("commit historical parent: created=%v err=%v", created, err)
		}
		if err := store.UpdateDecisionStatus(ctx, "dec-hist-p", runtime.DecisionStalePendingRebase, now); err != nil {
			t.Fatalf("mark historical parent stale_pending_rebase: %v", err)
		}
		snapHC, batchHC, actHC := makeN03SampleSnapshotAndBatch("swm-sub-hist", "dec-hist-c", "act-hist-c", "ev-hist-p#rebase:1")
		if _, created, err := store.CommitDecisionAndOutbox(
			ctx, contract.SourceDriver, "ev-hist-p#rebase:1", snapHC, batchHC, actHC, 1, "dec-hist-p", now,
		); err != nil || !created {
			t.Fatalf("expected historical legacy rebase to succeed: created=%v err=%v", created, err)
		}
		histRetired, _, _ := store.LoadDecision(ctx, "dec-hist-p")
		if histRetired.Status != runtime.DecisionStaleRebased {
			t.Fatalf("expected historical parent retired to stale_rebased, got %s", histRetired.Status)
		}
	})
}
