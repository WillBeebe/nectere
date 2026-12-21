package swarm

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
)

func TestBB21_VerifierForkFromRejectedFailClosed(t *testing.T) {
	f := newTestHarness(t, withNoLS()).initSwarm("conv-coord-bb21-ban", "BB-21 Verifier Fork Ban", "Reject RoleVerifier fork_from")
	w1 := f.spawn("w1", RoleWorker, "")
	ls := f.live()
	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"SpawnMember", func() error {
			return drop(f.mgr.SpawnMember(f.h.ctx, SpawnMemberRequest{SwarmID: f.id, CallerConvID: f.coordConv, Name: "v-bad", Role: RoleVerifier, ForkFrom: w1.Name, Brief: "Fail"}))
		}},
		{"SpawnMemberBatch", func() error {
			return drop(f.mgr.SpawnMemberBatch(f.h.ctx, SpawnMemberBatchRequest{SwarmID: f.id, CallerConvID: f.coordConv, Name: "v-batch", N: 2, Role: RoleVerifier, ForkFrom: w1.Name, Brief: "Fail"}))
		}},
		{"SpawnMembersMixed", func() error {
			return drop(f.mgr.SpawnMembersMixed(f.h.ctx, SpawnMembersMixedRequest{SwarmID: f.id, CallerConvID: f.coordConv, Members: []SpawnMemberRequest{{Name: "w-ok", Role: RoleWorker, ForkFrom: w1.Name, Brief: "OK"}, {Name: "v-mix", Role: RoleVerifier, ForkFrom: w1.Name, Brief: "Fail"}}}))
		}},
		{"resolveForkTarget", func() error {
			return drop(f.mgr.resolveForkTarget(f.h.ctx, ls, w1.Name, WorkspaceInherit, RoleVerifier))
		}},
	} {
		wantErr(t, tc.call(), "RoleVerifier")
	}
}

func TestBB21_ForkRootConvIDPersistenceSQLiteMigrationAndSoD(t *testing.T) {
	dataDir, ctx := t.TempDir(), context.Background()
	key, err := nexumledger.LoadOrCreateVaultKey(filepath.Join(dataDir, "vault.key"))
	noErr(t, err, "LoadOrCreateVaultKey")
	backend, err := NewSQLiteFileBackend(filepath.Join(dataDir, "swarms"), "sqlite", "", key)
	noErr(t, err, "NewSQLiteFileBackend")
	t.Cleanup(func() { _ = backend.Close() })

	mgr, err := NewManager(nil, dataDir, dataDir, backend)
	noErr(t, err, "NewManager")
	t.Cleanup(mgr.Close)
	coordConv := "conv-coord-bb21-sod"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "BB-21 ForkRootConvID", GoalPurpose: "Fork provenance & SoD", CoordinatorConvID: coordConv})
	noErr(t, err, "InitSwarm")
	f := &swarmFixture{t: t, h: &testHarness{t: t, ctx: ctx, mgr: mgr}, mgr: mgr, id: snap.SwarmID, coordConv: coordConv, convs: map[string]string{RoleCoordinator: coordConv}}

	w1 := f.spawn("w1", RoleWorker, "")
	w2 := f.spawn("w2", RoleWorker, "", func(r *SpawnMemberRequest) { r.ForkFrom = "w1" })
	w3 := f.spawn("w3", RoleWorker, "", func(r *SpawnMemberRequest) { r.ForkFrom = "w2" })
	vClean := f.spawn("v-clean", RoleVerifier, "")
	planner := f.spawn("lead-planner", RolePlanner, "")

	wantTrue(t, w1.ForkSourceConvID == "" && w1.ForkRootConvID == "" &&
		w2.ForkSourceConvID == w1.ConversationID && w2.ForkRootConvID == w1.ConversationID &&
		w3.ForkSourceConvID == w2.ConversationID && w3.ForkRootConvID == w1.ConversationID, "unexpected fork lineage")

	wantErr(t, drop(mgr.CreateTask(CreateTaskRequest{SwarmID: f.id, CallerConvID: coordConv, Name: "t_bad_planner", Purpose: "Fail", Witnesses: []string{planner.Name}})), "planner")
	f.task("t_fork_att", "Fork attestation & SoD")

	for _, tc := range []struct{ assignee, witness, want string }{
		{w3.Name, planner.Name, "planner"}, {w1.Name, w2.Name, "independence"}, {w3.Name, w1.Name, "independence"},
	} {
		wantErr(t, drop(mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: coordConv, TaskName: "t_fork_att", Assignee: tc.assignee, Witness: tc.witness})), tc.want)
	}

	f.claim("t_fork_att", w3.Name, func(r *ClaimTaskRequest) { r.Witness = vClean.Name })
	rep := f.report("w3", "t_fork_att", "Deliverable")
	wantHash := ComputeForkProvenanceHash(w3.ForkSourceConvID, w3.ForkRootConvID)
	wantTrue(t, rep.ReportAttestation != nil && rep.ReportAttestation.MetadataHash == wantHash, "expected MetadataHash=%q, got %+v", wantHash, rep.ReportAttestation)

	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, vClean.Name, func(member *MemberRecord) { member.ForkRootConvID = "injected-fork-root" })
	ls.mu.Unlock()
	wantErr(t, drop(mgr.WitnessReview(WitnessReviewRequest{SwarmID: f.id, CallerConvID: vClean.ConversationID, TaskName: "t_fork_att", Assessment: "Fail"})), "independence")
	ls.mu.Lock()
	mutateMemberForTest(ls, vClean.Name, func(member *MemberRecord) { member.ForkRootConvID = "" })
	ls.mu.Unlock()

	f.review("v-clean", "t_fork_att", false, "Clean")
	f.resolve("t_fork_att", "accept", "Verified")
	wantTrue(t, f.verifyProofs(false).AllVerified, "expected VerifySwarmProofs AllVerified")

	mgr.Close()
	_ = backend.Close()
	backend2, err := NewSQLiteFileBackend(filepath.Join(dataDir, "swarms"), "sqlite", "", key)
	noErr(t, err, "reopen backend")
	t.Cleanup(func() { _ = backend2.Close() })
	mgr2, err := NewManager(nil, dataDir, dataDir, backend2)
	noErr(t, err, "reopen manager")
	t.Cleanup(mgr2.Close)
	reloaded, ok := mgr2.GetSwarm(f.id)
	wantTrue(t, ok && reloaded.Members["w3"] != nil && reloaded.Members["w3"].ForkSourceConvID == w2.ConversationID && reloaded.Members["w3"].ForkRootConvID == w1.ConversationID, "expected persisted fork fields after reload")
}

func TestBB21_SQLiteSwarmMembersLegacySchemaMigrationAndImmutability(t *testing.T) {
	ctx := context.Background()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "legacy_nexum.db"))
	noErr(t, err, "sql.Open")
	defer func() { _ = db.Close() }()

	_, err = db.ExecContext(ctx, `
		CREATE TABLE swarm_meta (swarm_id TEXT PRIMARY KEY, status TEXT NOT NULL, board_seq INTEGER NOT NULL, updated_at TEXT NOT NULL, meta_json BLOB NOT NULL);
		CREATE TABLE swarm_members (swarm_id TEXT NOT NULL, name TEXT NOT NULL, conv_id TEXT NOT NULL, role TEXT NOT NULL, state TEXT NOT NULL, last_read_seq INTEGER NOT NULL, last_seen_seq INTEGER NOT NULL, member_json BLOB NOT NULL, PRIMARY KEY (swarm_id, name));
	`)
	noErr(t, err, "create legacy schema")
	for range 2 {
		noErr(t, initSQLStateSchema(ctx, db), "initSQLStateSchema")
	}

	tx, err := db.BeginTx(ctx, nil)
	noErr(t, err, "BeginTx")
	now := time.Now().UTC()
	mem := &MemberRecord{Name: "w-fork", Role: RoleWorker, ConversationID: "conv-w-fork", ForkSourceConvID: "conv-src", ForkRootConvID: "conv-root", State: MemberStateWorking, CreatedAt: now, LastActiveAt: now}
	noErr(t, upsertMemberTx(ctx, tx, "swm-mig", "w-fork", mem), "insert member")
	tampered := *mem
	tampered.ForkSourceConvID, tampered.ForkRootConvID = "", ""
	noErr(t, upsertMemberTx(ctx, tx, "swm-mig", "w-fork", &tampered), "tamper member")
	noErr(t, tx.Commit(), "Commit")

	var gotSrc, gotRoot string
	noErr(t, db.QueryRowContext(ctx, `SELECT fork_source_conv_id, fork_root_conv_id FROM swarm_members WHERE swarm_id = ? AND name = ?`, "swm-mig", "w-fork").Scan(&gotSrc, &gotRoot), "query migrated columns")
	wantTrue(t, gotSrc == "conv-src" && gotRoot == "conv-root", "expected immutable (conv-src, conv-root), got (%q, %q)", gotSrc, gotRoot)
}

func TestP07_RequiredAgentAndCapabilityTagsPreventTaskHijack(t *testing.T) {
	f := newTestHarness(t, withNoLS()).initSwarm("conv-coord-p07", "P0-7 Task Hijack Prevention", "Enforce required_agent & capability_tags", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(true)
	})
	wantErr(t, drop(f.mgr.CreateTask(CreateTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, Name: "t_conflict", Purpose: "Conflict", RequiredAgent: "security-auditor", ReserveForAgent: "go-specialist"})), "conflicting")

	f.spawn("ver-1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
	genW := f.spawn("gen-1", RoleWorker, "", func(r *SpawnMemberRequest) { r.Agent = "nexum-worker" })
	secW := f.spawn("sec-1", RoleWorker, "", func(r *SpawnMemberRequest) { r.Agent = "security-auditor" })
	goW := f.spawn("go-1", RoleWorker, "", func(r *SpawnMemberRequest) { r.Agent, r.CapabilityTags = "go-specialist", []string{"Go", "Race"} })

	f.task("t_sec_audit", "Sec", func(r *CreateTaskRequest) { r.RequiredAgent = "security-auditor" })
	f.task("t_go_race", "Go", func(r *CreateTaskRequest) {
		r.ReserveForAgent, r.CapabilityTags = "go-specialist", []string{"go", "race"}
	})
	f.task("t_ebpf_only", "eBPF", func(r *CreateTaskRequest) { r.CapabilityTags = []string{"ebpf"} })

	resGen, err := f.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: genW.ConversationID, NextReady: true})
	noErr(t, err, "ClaimNextReady(gen-1)")
	wantTrue(t, !resGen.Claimed && resGen.QueueEmpty, "expected generalist QueueEmpty, got %+v", resGen)
	for taskName, want := range map[string]string{"t_sec_audit": "requires agent", "t_ebpf_only": "capability_tags"} {
		wantErr(t, drop(f.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: genW.ConversationID, TaskName: taskName})), want)
	}
	waitGen, err := f.mgr.MarkWait(f.id, genW.ConversationID, WakeModeMentions)
	noErr(t, err, "MarkWait(gen-1)")
	wantTrue(t, waitGen.Parked, "expected gen-1 parked")
	waitSec, err := f.mgr.MarkWait(f.id, secW.ConversationID, WakeModeMentions)
	noErr(t, err, "MarkWait(sec-1)")
	wantTrue(t, !waitSec.Parked && waitSec.PendingWork != nil && len(waitSec.PendingWork.ActiveTasks) == 1 && waitSec.PendingWork.ActiveTasks[0] == "t_sec_audit", "expected sec-1 steal t_sec_audit, got %+v", waitSec)
	resGo, err := f.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: goW.ConversationID, NextReady: true})
	noErr(t, err, "ClaimNextReady(go-1)")
	wantTrue(t, resGo.Claimed && resGo.Task != nil && resGo.Task.Name == "t_go_race", "expected go-1 claim t_go_race, got %+v", resGo)

	ls := f.live()
	ls.mu.Lock()
	wakes := f.mgr.autoDispatchUnlockedLocked(ls, false)
	ls.mu.Unlock()
	wantTrue(t, len(wakes) == 0 && f.state().Tasks["t_ebpf_only"].Status == TaskStatusUnclaimed, "expected autoDispatch not to assign t_ebpf_only to generalist")
	ebpfW := f.spawn("ebpf-1", RoleWorker, "", func(r *SpawnMemberRequest) {
		r.Agent, r.CapabilityTags, r.StartParked = "nexum-worker", []string{"ebpf"}, true
	})
	ls.mu.Lock()
	wakes2 := f.mgr.autoDispatchUnlockedLocked(ls, false)
	ls.mu.Unlock()
	wantTrue(t, len(wakes2) == 1 && f.state().Tasks["t_ebpf_only"].Assignee == ebpfW.Name, "expected autoDispatch assign t_ebpf_only to @%s, got wakes=%d", ebpfW.Name, len(wakes2))
}
