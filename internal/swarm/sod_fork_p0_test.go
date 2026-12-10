package swarm

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/nexumledger"
)

func TestBB21_VerifierForkFromRejectedFailClosed(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })
	coordConv := "conv-coord-bb21-ban"

	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "BB-21 Verifier Fork Ban",
		GoalPurpose:       "Reject RoleVerifier with fork_from across all spawn paths",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "w1",
		Role:         RoleWorker,
		Brief:        "Base worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w1): %v", err)
	}

	// 1. Direct SpawnMember with RoleVerifier + fork_from MUST fail closed.
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "v-bad-single",
		Role:         RoleVerifier,
		ForkFrom:     w1.Name,
		Brief:        "Must fail",
	}); err == nil || !strings.Contains(err.Error(), "RoleVerifier") {
		t.Fatalf("expected RoleVerifier SpawnMember with fork_from rejected, got err=%v", err)
	}

	// 2. SpawnMemberBatch with RoleVerifier + fork_from MUST fail closed.
	if _, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "v-bad-batch",
		N:            2,
		Role:         RoleVerifier,
		ForkFrom:     w1.Name,
		Brief:        "Must fail batch",
	}); err == nil || !strings.Contains(err.Error(), "RoleVerifier") {
		t.Fatalf("expected RoleVerifier SpawnMemberBatch with fork_from rejected, got err=%v", err)
	}

	// 3. SpawnMembersMixed with RoleVerifier + fork_from MUST fail closed even when sharing a fork_from with a worker.
	if _, err := mgr.SpawnMembersMixed(ctx, SpawnMembersMixedRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Members: []SpawnMemberRequest{
			{Name: "w-ok", Role: RoleWorker, ForkFrom: w1.Name, Brief: "Worker fork"},
			{Name: "v-bad-mixed", Role: RoleVerifier, ForkFrom: w1.Name, Brief: "Verifier fork must fail"},
		},
	}); err == nil || !strings.Contains(err.Error(), "RoleVerifier") {
		t.Fatalf("expected RoleVerifier SpawnMembersMixed with fork_from rejected, got err=%v", err)
	}

	// 4. Direct resolveForkTarget call with RoleVerifier MUST fail closed.
	ls, err := mgr.getLive(sid)
	if err != nil {
		t.Fatalf("getLive: %v", err)
	}
	if _, err := mgr.resolveForkTarget(ctx, ls, w1.Name, WorkspaceInherit, RoleVerifier); err == nil || !strings.Contains(err.Error(), "RoleVerifier") {
		t.Fatalf("expected resolveForkTarget(RoleVerifier) rejected, got err=%v", err)
	}
}

func TestBB21_ForkRootConvIDPersistenceSQLiteMigrationAndSoD(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	key, err := nexumledger.LoadOrCreateVaultKey(filepath.Join(dataDir, "vault.key"))
	if err != nil {
		t.Fatalf("LoadOrCreateVaultKey: %v", err)
	}
	backend, err := NewSQLiteFileBackend(filepath.Join(dataDir, "swarms"), "sqlite", "", key)
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend: %v", err)
	}
	t.Cleanup(func() { _ = backend.Close() })

	mgr, err := NewManager(nil, dataDir, dataDir, backend)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })
	coordConv := "conv-coord-bb21-sod"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "BB-21 ForkRootConvID SoD & Migration",
		GoalPurpose:       "Verify ForkSourceConvID/ForkRootConvID persistence, attestation, and SoD",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "w1",
		Role:         RoleWorker,
		Brief:        "Root worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w1): %v", err)
	}
	if w1.ForkSourceConvID != "" || w1.ForkRootConvID != "" {
		t.Fatalf("expected fresh worker empty fork fields, got src=%q root=%q", w1.ForkSourceConvID, w1.ForkRootConvID)
	}

	w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "w2",
		Role:         RoleWorker,
		ForkFrom:     "w1",
		Brief:        "First hop fork",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w2): %v", err)
	}
	if w2.ForkSourceConvID != w1.ConversationID || w2.ForkRootConvID != w1.ConversationID {
		t.Fatalf("expected w2 fork=(%q,%q), got (%q,%q)", w1.ConversationID, w1.ConversationID, w2.ForkSourceConvID, w2.ForkRootConvID)
	}

	w3, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "w3",
		Role:         RoleWorker,
		ForkFrom:     "w2",
		Brief:        "Second hop fork (transitive root)",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w3): %v", err)
	}
	if w3.ForkSourceConvID != w2.ConversationID || w3.ForkRootConvID != w1.ConversationID {
		t.Fatalf("expected transitive w3 fork=(src=%q, root=%q), got (src=%q, root=%q)",
			w2.ConversationID, w1.ConversationID, w3.ForkSourceConvID, w3.ForkRootConvID)
	}

	vClean, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "v-clean",
		Role:         RoleVerifier,
		Brief:        "Clean verifier",
	})
	if err != nil {
		t.Fatalf("SpawnMember(v-clean): %v", err)
	}
	planner, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "lead-planner",
		Role:         RolePlanner,
		Brief:        "Planner must not be allowed as witness",
	})
	if err != nil {
		t.Fatalf("SpawnMember(lead-planner): %v", err)
	}

	// RolePlanner witness ban in CreateTask.
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "t_bad_planner_wit",
		Purpose:      "Must reject planner witness",
		Witnesses:    []string{planner.Name},
	}); err == nil || !strings.Contains(err.Error(), "planner") {
		t.Fatalf("expected planner witness rejected in CreateTask, got err=%v", err)
	}

	// Create valid task and verify fork SoD checks.
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "t_fork_att",
		Purpose:      "Verify fork provenance in ExecutionAttestation and SoD",
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}

	// RolePlanner witness ban in ClaimTask.
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     "t_fork_att",
		Assignee:     w3.Name,
		Witness:      planner.Name,
	}); err == nil || !strings.Contains(err.Error(), "planner") {
		t.Fatalf("expected planner witness rejected in ClaimTask, got err=%v", err)
	}

	// Forked member (w2 has ForkRootConvID != "") MUST be rejected as witness for w1!
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     "t_fork_att",
		Assignee:     w1.Name,
		Witness:      w2.Name,
	}); err == nil || !strings.Contains(err.Error(), "independence") {
		t.Fatalf("expected forked witness w2 rejected by isCrossTreeWitnessDisjointLocked, got err=%v", err)
	}

	// Fork ancestor w1 (ConversationID == w3.ForkRootConvID) MUST be rejected as witness for w3!
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     "t_fork_att",
		Assignee:     w3.Name,
		Witness:      w1.Name,
	}); err == nil || !strings.Contains(err.Error(), "independence") {
		t.Fatalf("expected fork-root ancestor w1 rejected as witness for forked worker w3, got err=%v", err)
	}

	// Clean claim by w3 with clean witness v-clean succeeds and commits fork provenance hash into ExecutionAttestation.
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     "t_fork_att",
		Assignee:     w3.Name,
		Witness:      vClean.Name,
	}); err != nil {
		t.Fatalf("ClaimTask(w3, v-clean): %v", err)
	}
	rep, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:      sid,
		CallerConvID: w3.ConversationID,
		TaskName:     "t_fork_att",
		Content:      "Forked worker deliverable with provenance attestation.",
		Summary:      "Forked report",
	})
	if err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	wantForkHash := ComputeForkProvenanceHash(w3.ForkSourceConvID, w3.ForkRootConvID)
	if rep.ReportAttestation == nil || rep.ReportAttestation.MetadataHash != wantForkHash {
		t.Fatalf("expected ReportAttestation.MetadataHash=%q, got %+v", wantForkHash, rep.ReportAttestation)
	}

	// Tamper a verifier's ForkRootConvID in memory and verify SubmitWitnessReview rejects it fail-closed!
	ls, err := mgr.getLive(sid)
	if err != nil {
		t.Fatalf("getLive: %v", err)
	}
	ls.mu.Lock()
	ls.state.Members[vClean.Name].ForkRootConvID = "injected-fork-root"
	ls.mu.Unlock()
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:      sid,
		CallerConvID: vClean.ConversationID,
		TaskName:     "t_fork_att",
		Dissent:      false,
		Assessment:   "Must fail due to non-empty ForkRootConvID",
	}); err == nil || !strings.Contains(err.Error(), "independence") {
		t.Fatalf("expected WitnessReview rejected when witness has non-empty ForkRootConvID, got err=%v", err)
	}
	// Restore clean witness and finalize to verify offline proof attestation survives VerifySwarmProofs!
	ls.mu.Lock()
	ls.state.Members[vClean.Name].ForkRootConvID = ""
	ls.mu.Unlock()
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:      sid,
		CallerConvID: vClean.ConversationID,
		TaskName:     "t_fork_att",
		Dissent:      false,
		Assessment:   "Verified clean",
	}); err != nil {
		t.Fatalf("WitnessReview(clean): %v", err)
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     "t_fork_att",
		Outcome:      "accept",
		Reason:       "Verified",
	}); err != nil {
		t.Fatalf("ResolveTask: %v", err)
	}
	proofs, err := mgr.VerifySwarmProofs(sid, false)
	if err != nil || !proofs.AllVerified {
		t.Fatalf("VerifySwarmProofs failed: err=%v proofs=%+v", err, proofs)
	}

	// Restart manager from SQLite and confirm ForkSourceConvID & ForkRootConvID persist cleanly!
	mgr.Close()
	_ = backend.Close()
	backend2, err := NewSQLiteFileBackend(filepath.Join(dataDir, "swarms"), "sqlite", "", key)
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend(reload): %v", err)
	}
	t.Cleanup(func() { _ = backend2.Close() })
	mgr2, err := NewManager(nil, dataDir, dataDir, backend2)
	if err != nil {
		t.Fatalf("NewManager(reload): %v", err)
	}
	t.Cleanup(func() { mgr2.Close() })
	reloaded, ok := mgr2.GetSwarm(sid)
	if !ok {
		t.Fatalf("reloaded swarm %q not found", sid)
	}
	rw3 := reloaded.Members["w3"]
	if rw3 == nil || rw3.ForkSourceConvID != w2.ConversationID || rw3.ForkRootConvID != w1.ConversationID {
		t.Fatalf("expected persisted w3 fork=(%q,%q) after SQLite restart, got %+v", w2.ConversationID, w1.ConversationID, rw3)
	}
}

func TestBB21_SQLiteSwarmMembersLegacySchemaMigrationAndImmutability(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "legacy_nexum.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Simulate pre-Wave-1 swarm_members table WITHOUT fork_source_conv_id / fork_root_conv_id columns.
	legacyDDL := `
	CREATE TABLE swarm_meta (
		swarm_id TEXT PRIMARY KEY,
		status TEXT NOT NULL,
		board_seq INTEGER NOT NULL,
		updated_at TEXT NOT NULL,
		meta_json BLOB NOT NULL
	);
	CREATE TABLE swarm_members (
		swarm_id TEXT NOT NULL,
		name TEXT NOT NULL,
		conv_id TEXT NOT NULL,
		role TEXT NOT NULL,
		state TEXT NOT NULL,
		last_read_seq INTEGER NOT NULL,
		last_seen_seq INTEGER NOT NULL,
		member_json BLOB NOT NULL,
		PRIMARY KEY (swarm_id, name)
	);`
	if _, err := db.ExecContext(ctx, legacyDDL); err != nil {
		t.Fatalf("exec legacy DDL: %v", err)
	}

	// Run schema migration.
	if err := initSQLStateSchema(ctx, db); err != nil {
		t.Fatalf("initSQLStateSchema migration: %v", err)
	}
	// Idempotent re-run MUST succeed.
	if err := initSQLStateSchema(ctx, db); err != nil {
		t.Fatalf("initSQLStateSchema second run: %v", err)
	}

	// Verify immutable fork columns cannot be cleared on subsequent upsert.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	now := time.Now().UTC()
	mem := &MemberRecord{
		Name:             "w-fork",
		Role:             RoleWorker,
		ConversationID:   "conv-w-fork",
		ForkSourceConvID: "conv-src",
		ForkRootConvID:   "conv-root",
		State:            MemberStateWorking,
		CreatedAt:        now,
		LastActiveAt:     now,
	}
	if err := upsertMemberTx(ctx, tx, "swm-mig", "w-fork", mem); err != nil {
		t.Fatalf("upsertMemberTx initial: %v", err)
	}
	// Attempt to clear fork fields on re-upsert: SQL column MUST remain immutable!
	tampered := *mem
	tampered.ForkSourceConvID = ""
	tampered.ForkRootConvID = ""
	if err := upsertMemberTx(ctx, tx, "swm-mig", "w-fork", &tampered); err != nil {
		t.Fatalf("upsertMemberTx re-upsert: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	var gotSrc, gotRoot string
	if err := db.QueryRowContext(ctx,
		`SELECT fork_source_conv_id, fork_root_conv_id FROM swarm_members WHERE swarm_id = ? AND name = ?`,
		"swm-mig", "w-fork",
	).Scan(&gotSrc, &gotRoot); err != nil {
		t.Fatalf("query migrated columns: %v", err)
	}
	if gotSrc != "conv-src" || gotRoot != "conv-root" {
		t.Fatalf("expected immutable fork columns (conv-src, conv-root), got (%q, %q)", gotSrc, gotRoot)
	}
}

func TestP07_RequiredAgentAndCapabilityTagsPreventTaskHijack(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })
	coordConv := "conv-coord-p07"

	autoDisp := true
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "P0-7 Specialist Task Hijack Prevention",
		GoalPurpose:       "Enforce required_agent, reserve_for_agent alias, and capability_tags across dispatch, next_ready, explicit claim, and MarkWait steals",
		CoordinatorConvID: coordConv,
		AutoDispatch:      &autoDisp,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID

	// Conflicting required_agent vs reserve_for_agent MUST be rejected.
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:         sid,
		CallerConvID:    coordConv,
		Name:            "t_conflict_agent",
		Purpose:         "Conflicting agent reservations",
		RequiredAgent:   "security-auditor",
		ReserveForAgent: "go-specialist",
	}); err == nil || !strings.Contains(err.Error(), "conflicting") {
		t.Fatalf("expected conflicting required_agent/reserve_for_agent rejected, got err=%v", err)
	}

	// Spawn verifier + generalist + 3 specialists (start parked so we control dispatch/steal ordering).
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "ver-1", Role: RoleVerifier, StartParked: true, Brief: "Witness",
	}); err != nil {
		t.Fatalf("SpawnMember(ver-1): %v", err)
	}
	genW, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "gen-1", Role: RoleWorker, Agent: "nexum-worker", Brief: "Generalist",
	})
	if err != nil {
		t.Fatalf("SpawnMember(gen-1): %v", err)
	}
	secW, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "sec-1", Role: RoleWorker, Agent: "security-auditor", Brief: "Security specialist",
	})
	if err != nil {
		t.Fatalf("SpawnMember(sec-1): %v", err)
	}
	goW, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "go-1", Role: RoleWorker, Agent: "go-specialist", CapabilityTags: []string{"Go", "Race"}, Brief: "Go specialist",
	})
	if err != nil {
		t.Fatalf("SpawnMember(go-1): %v", err)
	}

	// Create 3 specialist-reserved tasks (via required_agent, reserve_for_agent alias, and capability_tags).
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:       sid,
		CallerConvID:  coordConv,
		Name:          "t_sec_audit",
		Purpose:       "Security audit task",
		RequiredAgent: "security-auditor",
	}); err != nil {
		t.Fatalf("CreateTask(t_sec_audit): %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:         sid,
		CallerConvID:    coordConv,
		Name:            "t_go_race",
		Purpose:         "Go race detector task via reserve_for_agent alias",
		ReserveForAgent: "go-specialist",
		CapabilityTags:  []string{"go", "race"},
	}); err != nil {
		t.Fatalf("CreateTask(t_go_race): %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:        sid,
		CallerConvID:   coordConv,
		Name:           "t_ebpf_only",
		Purpose:        "Capability-tag-only task",
		CapabilityTags: []string{"ebpf"},
	}); err != nil {
		t.Fatalf("CreateTask(t_ebpf_only): %v", err)
	}

	// 1. ClaimNextReady by generalist MUST skip all 3 specialist tasks (queue_empty=true)!
	resGen, err := mgr.ClaimNextReady(ClaimTaskRequest{
		SwarmID:      sid,
		CallerConvID: genW.ConversationID,
		NextReady:    true,
	})
	if err != nil {
		t.Fatalf("ClaimNextReady(gen-1): %v", err)
	}
	if resGen.Claimed || !resGen.QueueEmpty {
		t.Fatalf("expected generalist ClaimNextReady to skip specialist tasks (QueueEmpty=true), got %+v", resGen)
	}

	// 2. Explicit ClaimTask by generalist on specialist task MUST be rejected!
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      sid,
		CallerConvID: genW.ConversationID,
		TaskName:     "t_sec_audit",
	}); err == nil || !strings.Contains(err.Error(), "requires agent") {
		t.Fatalf("expected explicit generalist claim on t_sec_audit rejected, got err=%v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      sid,
		CallerConvID: genW.ConversationID,
		TaskName:     "t_ebpf_only",
	}); err == nil || !strings.Contains(err.Error(), "capability_tags") {
		t.Fatalf("expected explicit generalist claim on t_ebpf_only rejected, got err=%v", err)
	}

	// 3. MarkWait inline steal by generalist MUST park cleanly instead of hijacking specialist tasks!
	waitGen, err := mgr.MarkWait(sid, genW.ConversationID, WakeModeMentions)
	if err != nil {
		t.Fatalf("MarkWait(gen-1): %v", err)
	}
	if !waitGen.Parked {
		t.Fatalf("expected generalist MarkWait to park without hijacking specialist tasks, got %+v", waitGen)
	}

	// 4. MarkWait inline steal by security-auditor IMMEDIATELY steals t_sec_audit!
	waitSec, err := mgr.MarkWait(sid, secW.ConversationID, WakeModeMentions)
	if err != nil {
		t.Fatalf("MarkWait(sec-1): %v", err)
	}
	if waitSec.Parked || waitSec.PendingWork == nil || len(waitSec.PendingWork.ActiveTasks) != 1 || waitSec.PendingWork.ActiveTasks[0] != "t_sec_audit" {
		t.Fatalf("expected security-auditor MarkWait inline steal of t_sec_audit, got %+v", waitSec)
	}

	// 5. ClaimNextReady by go-specialist claims t_go_race (matched reserve_for_agent alias + capability_tags)!
	resGo, err := mgr.ClaimNextReady(ClaimTaskRequest{
		SwarmID:      sid,
		CallerConvID: goW.ConversationID,
		NextReady:    true,
	})
	if err != nil {
		t.Fatalf("ClaimNextReady(go-1): %v", err)
	}
	if !resGo.Claimed || resGo.Task == nil || resGo.Task.Name != "t_go_race" {
		t.Fatalf("expected go-1 to claim t_go_race, got %+v", resGo)
	}

	// 6. autoDispatchUnlockedLocked dispatches t_ebpf_only ONLY when a matching ebpf worker is parked!
	// First confirm generalist (parked) did NOT receive t_ebpf_only when autoDispatch runs.
	ls, err := mgr.getLive(sid)
	if err != nil {
		t.Fatalf("getLive: %v", err)
	}
	ls.mu.Lock()
	wakes := ls.autoDispatchUnlockedLocked(false)
	ls.mu.Unlock()
	if len(wakes) != 0 || mgr.GetSwarmOrNil(sid).Tasks["t_ebpf_only"].Status != TaskStatusUnclaimed {
		t.Fatalf("expected autoDispatch NOT to assign t_ebpf_only to parked generalist, wakes=%d status=%s",
			len(wakes), mgr.GetSwarmOrNil(sid).Tasks["t_ebpf_only"].Status)
	}

	// Now spawn a parked ebpf specialist and trigger autoDispatch -> MUST claim t_ebpf_only!
	ebpfW, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "ebpf-1", Role: RoleWorker,
		Agent: "nexum-worker", CapabilityTags: []string{"ebpf"}, StartParked: true, Brief: "eBPF specialist",
	})
	if err != nil {
		t.Fatalf("SpawnMember(ebpf-1): %v", err)
	}
	ls.mu.Lock()
	wakes2 := ls.autoDispatchUnlockedLocked(false)
	ls.mu.Unlock()
	if len(wakes2) != 1 || mgr.GetSwarmOrNil(sid).Tasks["t_ebpf_only"].Assignee != ebpfW.Name {
		t.Fatalf("expected autoDispatch to assign t_ebpf_only to @%s, got wakes=%d assignee=%q",
			ebpfW.Name, len(wakes2), mgr.GetSwarmOrNil(sid).Tasks["t_ebpf_only"].Assignee)
	}
}
