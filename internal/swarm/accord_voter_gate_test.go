package swarm

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestAccordVoterGate_FariParityAndTruthTable(t *testing.T) {
	src, err := os.ReadFile(filepath.Join("accord_voter_gate.fari"))
	if err != nil {
		t.Fatalf("read accord_voter_gate.fari: %v", err)
	}
	gen, err := os.ReadFile(filepath.Join("accord_voter_gate_gen.go"))
	if err != nil {
		t.Fatalf("read accord_voter_gate_gen.go: %v", err)
	}
	if err := faribuild.CheckGenerated("swarm", src, gen); err != nil {
		t.Fatalf("faribuild.CheckGenerated(accord_voter_gate): %v", err)
	}

	cases := []struct {
		name       string
		in         AccordVoterCapabilityInput
		wantRuling string
		wantVal    bool
	}{
		{
			name:       "zero_value_fails_closed",
			in:         AccordVoterCapabilityInput{},
			wantRuling: "deny",
			wantVal:    false,
		},
		{
			name:       "killed_member_fails_closed",
			in:         AccordVoterCapabilityInput{MemberPresent: true, Killed: true, Transport: TransportLocal, ActualTransport: TransportLocal},
			wantRuling: "deny",
			wantVal:    false,
		},
		{
			name:       "local_empty_transport_allowed",
			in:         AccordVoterCapabilityInput{MemberPresent: true},
			wantRuling: "grant",
			wantVal:    true,
		},
		{
			name:       "local_explicit_transport_allowed",
			in:         AccordVoterCapabilityInput{MemberPresent: true, Transport: TransportLocal, ActualTransport: TransportLocal},
			wantRuling: "grant",
			wantVal:    true,
		},
		{
			name:       "local_exec_transport_allowed",
			in:         AccordVoterCapabilityInput{MemberPresent: true, Transport: TransportExec, ActualTransport: TransportExec},
			wantRuling: "grant",
			wantVal:    true,
		},
		{
			name:       "remote_member_fails_closed",
			in:         AccordVoterCapabilityInput{MemberPresent: true, RemoteMember: true, Transport: TransportComlink, ActualTransport: TransportComlink},
			wantRuling: "deny",
			wantVal:    false,
		},
		{
			name:       "comlink_conv_only_fails_closed",
			in:         AccordVoterCapabilityInput{MemberPresent: true, ComlinkConv: true},
			wantRuling: "deny",
			wantVal:    false,
		},
		{
			name:       "comlink_peer_only_fails_closed",
			in:         AccordVoterCapabilityInput{MemberPresent: true, HasComlinkPeer: true},
			wantRuling: "deny",
			wantVal:    false,
		},
		{
			name:       "host_kind_comlink_fails_closed",
			in:         AccordVoterCapabilityInput{MemberPresent: true, HostKindComlink: true},
			wantRuling: "deny",
			wantVal:    false,
		},
		{
			name:       "actual_transport_comlink_fails_closed",
			in:         AccordVoterCapabilityInput{MemberPresent: true, Transport: TransportLocal, ActualTransport: TransportComlink},
			wantRuling: "deny",
			wantVal:    false,
		},
		{
			name:       "unknown_transport_fails_closed",
			in:         AccordVoterCapabilityInput{MemberPresent: true, Transport: "unknown", ActualTransport: TransportLocal},
			wantRuling: "deny",
			wantVal:    false,
		},
		{
			name:       "unresolved_auto_transport_fails_closed",
			in:         AccordVoterCapabilityInput{MemberPresent: true, Transport: TransportAuto},
			wantRuling: "deny",
			wantVal:    false,
		},
		{
			name:       "unknown_actual_transport_fails_closed",
			in:         AccordVoterCapabilityInput{MemberPresent: true, Transport: TransportLocal, ActualTransport: "mystery"},
			wantRuling: "deny",
			wantVal:    false,
		},
		{
			name:       "negotiated_manifest_allows_remote",
			in:         AccordVoterCapabilityInput{MemberPresent: true, RemoteMember: true, ComlinkConv: true, HasComlinkPeer: true, Transport: TransportComlink, ActualTransport: TransportComlink, HasNegotiatedAccordVote: true},
			wantRuling: "grant",
			wantVal:    true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, err := AccordVoterCapability(tc.in)
			if err != nil {
				t.Fatalf("AccordVoterCapability(%+v) error: %v", tc.in, err)
			}
			if res.Ruling != tc.wantRuling || res.Value != tc.wantVal {
				t.Fatalf("AccordVoterCapability(%+v) = {Ruling:%q Value:%v Reason:%q}, want {Ruling:%q Value:%v}",
					tc.in, res.Ruling, res.Value, res.Reason, tc.wantRuling, tc.wantVal)
			}
		})
	}
}

func assertNoOpenAccordSideEffects(t *testing.T, f *swarmFixture, gateID string, beforeAccords int, beforePlanHead string, beforeGoalHeight uint64, beforeBoardSeq uint64, beforeSent int) {
	t.Helper()
	snap := f.mgr.GetSwarmOrNil(f.id)
	if snap == nil {
		t.Fatalf("swarm %q missing", f.id)
	}
	if snap.Accords[gateID] != nil {
		t.Fatalf("expected rejected Accord %q absent from snapshot, got %+v", gateID, snap.Accords[gateID])
	}
	if len(snap.Accords) != beforeAccords {
		t.Fatalf("accord count changed after rejected open: got %d, want %d", len(snap.Accords), beforeAccords)
	}
	if f.live().aggregate.Accords().Has(gateID) {
		t.Fatalf("expected rejected Accord %q absent from live aggregate", gateID)
	}
	if snap.NexumPlanHead != beforePlanHead {
		t.Fatalf("GoalPlan head mutated on rejected open: got %q, want %q", snap.NexumPlanHead, beforePlanHead)
	}
	disc, err := f.mgr.DiscoverSwarmGoal(f.id)
	if err != nil {
		t.Fatalf("DiscoverSwarmGoal: %v", err)
	}
	if disc.Height != beforeGoalHeight {
		t.Fatalf("GoalStore height changed on rejected open: got %d, want %d", disc.Height, beforeGoalHeight)
	}
	gateBoard, _, err := f.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", gateID, 100)
	if err != nil {
		t.Fatalf("ReadBoard(gate=%s): %v", gateID, err)
	}
	if len(gateBoard) != 0 {
		t.Fatalf("expected 0 board entries for rejected Accord %q, got %+v", gateID, gateBoard)
	}
	_, boardSeq, err := f.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 100)
	if err != nil {
		t.Fatalf("ReadBoard(all): %v", err)
	}
	if boardSeq != beforeBoardSeq {
		t.Fatalf("board seq advanced on rejected open: got %d, want %d", boardSeq, beforeBoardSeq)
	}
	if ent := f.mgr.getCustodyGateEntry(f.id, gateID); ent != nil {
		t.Fatalf("expected nil custody gate entry for rejected Accord %q, got %+v", gateID, ent)
	}
	if gotSent := len(f.h.ls.sentAll()); gotSent != beforeSent {
		t.Fatalf("unexpected member wake messages on rejected open: got %d, want %d", gotSent, beforeSent)
	}
}

func TestAccordVoterGate_RejectsComlinkDRPAllSourcesWithZeroSideEffects(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker(), withFed())
	f := h.initSwarm("conv-coord-voter-gate", "Accord Voter Gate", "Fail-closed Comlink DRP voter gate")

	wLocal := f.spawn("w_local", RoleWorker, "pro", parked)
	vLocal := f.spawn("v_local", RoleVerifier, "pro", parked)
	opLocal := f.spawn("op_local", RoleOperator, "pro", parked)
	vExec := f.spawn("v_exec", RoleVerifier, "pro", parked)
	ls := f.live()
	ls.mu.Lock()
	editMemberFixtureLocked(ls, vExec.Name, func(m *MemberRecord) {
		m.Transport = TransportExec
		m.ActualTransport = TransportExec
	})
	ls.mu.Unlock()

	// Remote Comlink DRP members carrying misleading roles, flagship models, CapabilityTags, and Permissions
	// MUST still fail closed without an authoritative negotiated nex_accord_vote tool manifest.
	remWorker := f.spawn("rem_worker", RoleWorker, "pro", func(r *SpawnMemberRequest) {
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-1"
		r.CapabilityTags = []string{"nex_accord_vote", "accord", "accord_vote", "consensus"}
		r.Permissions = []string{PermitAssignWitnesses, PermitExternalEffects, PermitSteer}
	})
	remVerifier := f.spawn("rem_verifier", RoleVerifier, "opus-high", func(r *SpawnMemberRequest) {
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-1"
		r.CapabilityTags = []string{"nex_accord_vote", "gate_witness"}
		r.Permissions = []string{PermitAssignWitnesses, PermitExternalEffects, PermitSteer}
	})
	remOp := f.spawn("rem_operator", RoleOperator, "pro", func(r *SpawnMemberRequest) {
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-1"
		r.CapabilityTags = []string{"nex_accord_vote"}
	})
	_ = remOp

	// Non-DRP-looking edge fixtures whose actual transport or transport state is remote/unknown MUST fail closed.
	remActual := f.spawn("rem_actual", RoleVerifier, "pro", parked)
	remUnknown := f.spawn("rem_unknown", RoleVerifier, "pro", parked)
	remAuto := f.spawn("rem_auto", RoleVerifier, "pro", parked)
	remExt := f.spawn("rem_ext", RoleVerifier, "pro", parked)
	ls.mu.Lock()
	editMemberFixtureLocked(ls, remActual.Name, func(m *MemberRecord) {
		m.Transport = ""
		m.ActualTransport = TransportComlink
	})
	editMemberFixtureLocked(ls, remUnknown.Name, func(m *MemberRecord) {
		m.Transport = "unknown-rpc"
		m.ActualTransport = ""
	})
	editMemberFixtureLocked(ls, remAuto.Name, func(m *MemberRecord) {
		m.Transport = TransportAuto
		m.ActualTransport = ""
	})
	editMemberFixtureLocked(ls, remExt.Name, func(m *MemberRecord) {
		m.Transport = TransportComlink
		m.ActualTransport = TransportComlink
		m.ComlinkPeer = "peer-ext"
		m.ConversationID = "comlink-ext:peer-ext:" + f.id + ":rem_ext"
		m.CapabilityTags = []string{"nex_accord_vote"}
		m.Permissions = []string{PermitAssignWitnesses, "nex_accord_vote"}
	})
	ls.mu.Unlock()

	// Tasks for DeriveFromTasks source coverage:
	// 1. Remote assignee on local-witnessed task
	f.task("t_rem_assignee", "Remote worker task", func(r *CreateTaskRequest) {
		r.Witnesses = []string{vLocal.Name}
	})
	f.claim("t_rem_assignee", remWorker.Name)

	// 2. Remote required witness on local-assigned task
	f.task("t_rem_witness", "Remote witness task", func(r *CreateTaskRequest) {
		r.Witnesses = []string{remVerifier.Name}
	})
	f.claim("t_rem_witness", f.spawn("w_witness", RoleWorker, "pro", parked).Name)

	// 3. Fully local task completed by local worker + local witness
	completeTestTask(t, f.mgr, f.id, f.coordConv, wLocal.ConversationID, vLocal.ConversationID,
		"t_local_ok", wLocal.Name, vLocal.Name, "Local deliverable", false)

	opts := []AccordOptionSpec{
		{ID: "opt_a", Title: "Option A"},
		{ID: "opt_b", Title: "Option B"},
	}

	rejectCases := []struct {
		name string
		req  OpenAccordRequest
	}{
		{
			name: "explicit_remote_worker_public",
			req: OpenAccordRequest{
				GateID: "g_reject_explicit_wrk", Purpose: "Reject remote worker", Privacy: nex.BallotPrivacyPublic,
				Voters: []string{remWorker.Name}, Options: opts,
			},
		},
		{
			name: "explicit_mixed_local_and_remote_verifier_sealed",
			req: OpenAccordRequest{
				GateID: "g_reject_mixed_sealed", Purpose: "Reject remote verifier in sealed accord", Privacy: nex.BallotPrivacyTwoPhaseSealed,
				Voters: []string{vLocal.Name, remVerifier.Name}, Options: opts,
			},
		},
		{
			name: "explicit_remote_operator_public",
			req: OpenAccordRequest{
				GateID: "g_reject_explicit_op", Purpose: "Reject remote operator", Privacy: nex.BallotPrivacyPublic,
				Voters: []string{"rem_operator"}, Options: opts,
			},
		},
		{
			name: "subcommittee_remote_with_local_voters_public",
			req: OpenAccordRequest{
				GateID: "g_reject_sub_pub", Purpose: "Reject remote subcommittee", Privacy: nex.BallotPrivacyPublic,
				Voters: []string{vLocal.Name}, SubcommitteeMembers: []string{remVerifier.Name}, Options: opts,
			},
		},
		{
			name: "subcommittee_only_remote_sealed",
			req: OpenAccordRequest{
				GateID: "g_reject_sub_sealed", Purpose: "Reject subcommittee-only remote", Privacy: nex.BallotPrivacyTwoPhaseSealed,
				SubcommitteeMembers: []string{remWorker.Name}, Options: opts,
			},
		},
		{
			name: "derive_from_tasks_remote_assignee",
			req: OpenAccordRequest{
				GateID: "g_reject_derive_assignee", Purpose: "Reject derived remote assignee", Privacy: nex.BallotPrivacyPublic,
				DeriveFromTasks: []string{"t_rem_assignee"}, Options: opts,
			},
		},
		{
			name: "derive_from_tasks_remote_witness_sealed",
			req: OpenAccordRequest{
				GateID: "g_reject_derive_witness", Purpose: "Reject derived remote witness", Privacy: nex.BallotPrivacyTwoPhaseSealed,
				DeriveFromTasks: []string{"t_rem_witness"}, Options: opts,
			},
		},
		{
			name: "actual_transport_comlink_fails_closed",
			req: OpenAccordRequest{
				GateID: "g_reject_actual_comlink", Purpose: "Reject actual_transport=comlink", Privacy: nex.BallotPrivacyPublic,
				Voters: []string{vLocal.Name, remActual.Name}, Options: opts,
			},
		},
		{
			name: "unknown_transport_fails_closed",
			req: OpenAccordRequest{
				GateID: "g_reject_unknown_transport", Purpose: "Reject unknown transport", Privacy: nex.BallotPrivacyPublic,
				Voters: []string{remUnknown.Name}, Options: opts,
			},
		},
		{
			name: "unresolved_auto_transport_fails_closed",
			req: OpenAccordRequest{
				GateID: "g_reject_auto_transport", Purpose: "Reject unresolved auto transport", Privacy: nex.BallotPrivacyPublic,
				Voters: []string{remAuto.Name}, Options: opts,
			},
		},
		{
			name: "comlink_ext_without_manifest_fails_closed",
			req: OpenAccordRequest{
				GateID: "g_reject_comlink_ext", Purpose: "Reject comlink-ext without manifest", Privacy: nex.BallotPrivacyPublic,
				Voters: []string{remExt.Name}, Options: opts,
			},
		},
	}

	for _, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			beforeSnap := f.mgr.GetSwarmOrNil(f.id)
			beforeAccords := len(beforeSnap.Accords)
			beforePlanHead := beforeSnap.NexumPlanHead
			beforeDisc, err := f.mgr.DiscoverSwarmGoal(f.id)
			if err != nil {
				t.Fatalf("DiscoverSwarmGoal(before): %v", err)
			}
			_, beforeSeq, err := f.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 100)
			if err != nil {
				t.Fatalf("ReadBoard(before): %v", err)
			}
			beforeSent := len(h.ls.sentAll())

			req := tc.req
			req.SwarmID = f.id
			req.CallerConvID = f.coordConv
			ac, openErr := f.mgr.OpenAccord(req)
			if openErr == nil || ac != nil {
				t.Fatalf("expected OpenAccord(%s) to fail closed, got ac=%+v err=%v", tc.name, ac, openErr)
			}
			if !strings.Contains(openErr.Error(), "nex_accord_vote") {
				t.Fatalf("expected error mentioning nex_accord_vote capability for %s, got: %v", tc.name, openErr)
			}

			assertNoOpenAccordSideEffects(t, f, req.GateID, beforeAccords, beforePlanHead, beforeDisc.Height, beforeSeq, beforeSent)
		})
	}

	// Eligible local voters remain completely unchanged across explicit, subcommittee, derived, and exec sources.
	localCases := []struct {
		name string
		req  OpenAccordRequest
	}{
		{
			name: "local_explicit_public",
			req: OpenAccordRequest{
				GateID: "g_ok_local_pub", Purpose: "Local explicit public", Privacy: nex.BallotPrivacyPublic,
				Voters: []string{vLocal.Name, wLocal.Name}, Options: opts,
			},
		},
		{
			name: "local_explicit_and_subcommittee_sealed",
			req: OpenAccordRequest{
				GateID: "g_ok_local_sealed", Purpose: "Local sealed + subcommittee", Privacy: nex.BallotPrivacyTwoPhaseSealed,
				Voters: []string{vLocal.Name}, SubcommitteeMembers: []string{opLocal.Name}, Options: opts,
			},
		},
		{
			name: "local_derived_task",
			req: OpenAccordRequest{
				GateID: "g_ok_local_derived", Purpose: "Local derived", Privacy: nex.BallotPrivacyPublic,
				DeriveFromTasks: []string{"t_local_ok"}, Options: opts,
			},
		},
		{
			name: "local_exec_voter",
			req: OpenAccordRequest{
				GateID: "g_ok_local_exec", Purpose: "Local exec voter", Privacy: nex.BallotPrivacyPublic,
				Voters: []string{vExec.Name, vLocal.Name}, Options: opts,
			},
		},
	}

	for _, tc := range localCases {
		t.Run(tc.name, func(t *testing.T) {
			req := tc.req
			req.SwarmID = f.id
			req.CallerConvID = f.coordConv
			ac, openErr := f.mgr.OpenAccord(req)
			if openErr != nil || ac == nil {
				t.Fatalf("expected OpenAccord(%s) for eligible local voters to succeed, got err=%v", tc.name, openErr)
			}
		})
	}
}

func TestAccordVoterGate_PromoteAccordRejectsComlinkDRPAndAllowsLocal(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker(), withFed())
	f := h.initSwarm("conv-coord-promote-gate", "Promote Voter Gate", "PromoteAccord inherits common voter gate")

	vLocal := f.spawn("v_local", RoleVerifier, "pro", parked)
	opLocal := f.spawn("op_local", RoleOperator, "pro", parked)
	wLocal := f.spawn("w_local", RoleWorker, "pro", parked)
	remVerifier := f.spawn("rem_verifier", RoleVerifier, "opus-high", func(r *SpawnMemberRequest) {
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-1"
		r.CapabilityTags = []string{"nex_accord_vote"}
		r.Permissions = []string{PermitAssignWitnesses, PermitExternalEffects, PermitSteer}
	})
	f.task("t_rem_wit", "Task witnessed by remote", func(r *CreateTaskRequest) {
		r.Witnesses = []string{remVerifier.Name}
	})
	f.claim("t_rem_wit", wLocal.Name)

	autoRes := true
	stage1 := f.openAccord("g_stage1", "Stage 1 shortlist", []string{vLocal.Name, opLocal.Name}, []AccordOptionSpec{
		{ID: "opt_a", Title: "Opt A"},
		{ID: "opt_b", Title: "Opt B"},
	}, func(r *OpenAccordRequest) {
		r.BallotMode = nex.BallotApproval
		r.AutoResolve = &autoRes
	})
	if stage1 == nil {
		t.Fatal("expected non-nil Stage-1 Accord")
	}

	for _, voter := range []*MemberRecord{vLocal, opLocal} {
		if _, err := f.mgr.CastAccordBallot(CastBallotRequest{
			SwarmID: f.id, CallerConvID: voter.ConversationID, GateID: "g_stage1",
			Choices: map[string]nex.BallotPosition{"opt_a": nex.BallotApprove}, Rationale: "Approve A",
		}); err != nil {
			t.Fatalf("CastAccordBallot(%s): %v", voter.Name, err)
		}
	}

	promoteReject := []struct {
		name string
		req  PromoteAccordRequest
	}{
		{
			name: "promote_explicit_remote",
			req:  PromoteAccordRequest{SourceGateID: "g_stage1", TargetGateID: "g_stage2_exp", Voters: []string{vLocal.Name, remVerifier.Name}},
		},
		{
			name: "promote_subcommittee_remote",
			req:  PromoteAccordRequest{SourceGateID: "g_stage1", TargetGateID: "g_stage2_sub", Voters: []string{vLocal.Name}, SubcommitteeMembers: []string{remVerifier.Name}},
		},
		{
			name: "promote_derived_remote",
			req:  PromoteAccordRequest{SourceGateID: "g_stage1", TargetGateID: "g_stage2_der", DeriveFromTasks: []string{"t_rem_wit"}},
		},
	}

	ctx := context.Background()
	for _, tc := range promoteReject {
		t.Run(tc.name, func(t *testing.T) {
			beforeSnap := f.mgr.GetSwarmOrNil(f.id)
			beforeAccords := len(beforeSnap.Accords)
			beforePlanHead := beforeSnap.NexumPlanHead
			beforeDisc, err := f.mgr.DiscoverSwarmGoal(f.id)
			if err != nil {
				t.Fatalf("DiscoverSwarmGoal(before): %v", err)
			}
			_, beforeSeq, err := f.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 100)
			if err != nil {
				t.Fatalf("ReadBoard(before): %v", err)
			}
			beforeSent := len(h.ls.sentAll())

			ac, err := f.mgr.PromoteAccord(ctx, f.id, f.coordConv, tc.req)
			if err == nil || ac != nil {
				t.Fatalf("expected PromoteAccord(%s) rejected, got ac=%+v err=%v", tc.name, ac, err)
			}
			if !strings.Contains(err.Error(), "nex_accord_vote") {
				t.Fatalf("expected nex_accord_vote capability rejection, got: %v", err)
			}
			assertNoOpenAccordSideEffects(t, f, tc.req.TargetGateID, beforeAccords, beforePlanHead, beforeDisc.Height, beforeSeq, beforeSent)
		})
	}

	promoted, err := f.mgr.PromoteAccord(ctx, f.id, f.coordConv, PromoteAccordRequest{
		SourceGateID: "g_stage1",
		TargetGateID: "g_stage2_local_ok",
		Voters:       []string{vLocal.Name, opLocal.Name},
	})
	if err != nil || promoted == nil {
		t.Fatalf("expected PromoteAccord with local voters to succeed, got err=%v", err)
	}
}

func TestAccordVoterGate_UnitMemberRecordFailClosed(t *testing.T) {
	if err := checkAccordVoterCapabilityLocked(nil); err == nil {
		t.Fatal("expected nil MemberRecord to fail closed")
	}

	denyCases := []struct {
		name string
		mem  *MemberRecord
	}{
		{
			name: "killed_local",
			mem:  &MemberRecord{Name: "k1", State: MemberStateKilled, Transport: TransportLocal, ActualTransport: TransportLocal},
		},
		{
			name: "comlink_transport_with_misleading_metadata",
			mem: &MemberRecord{
				Name:            "c1",
				Role:            RoleVerifier,
				Agent:           "nexum-verifier",
				ModelRequested:  "opus-high",
				ModelEnum:       "claude-opus-4-6",
				Transport:       TransportComlink,
				ActualTransport: TransportComlink,
				ComlinkPeer:     "peer-1",
				ConversationID:  "comlink:sw-1:c1",
				Permissions:     []string{PermitAssignWitnesses, "nex_accord_vote"},
				CapabilityTags:  []string{"nex_accord_vote", "accord", "accord_vote"},
			},
		},
		{
			name: "comlink_conv_only",
			mem:  &MemberRecord{Name: "c2", Role: RoleVerifier, ConversationID: "comlink:sw-1:c2"},
		},
		{
			name: "comlink_ext_conv_only",
			mem:  &MemberRecord{Name: "c3", Role: RoleVerifier, ConversationID: "comlink-ext:peer-1:sw-1:c3"},
		},
		{
			name: "comlink_peer_only",
			mem:  &MemberRecord{Name: "c4", Role: RoleWorker, ComlinkPeer: "peer-1"},
		},
		{
			name: "host_kind_comlink",
			mem:  &MemberRecord{Name: "c5", Role: RoleVerifier, HostKind: TransportComlink},
		},
		{
			name: "actual_transport_comlink",
			mem:  &MemberRecord{Name: "c6", Role: RoleVerifier, Transport: TransportLocal, ActualTransport: TransportComlink},
		},
		{
			name: "unknown_transport",
			mem:  &MemberRecord{Name: "u1", Role: RoleVerifier, Transport: "ssh-bridge"},
		},
		{
			name: "non_ascii_transport_sanitized_fail_closed",
			mem:  &MemberRecord{Name: "u2", Role: RoleVerifier, Transport: "local\xff"},
		},
		{
			name: "oversized_transport_sanitized_fail_closed",
			mem:  &MemberRecord{Name: "u3", Role: RoleVerifier, Transport: strings.Repeat("a", 200)},
		},
	}

	for _, tc := range denyCases {
		t.Run("deny_"+tc.name, func(t *testing.T) {
			if err := checkAccordVoterCapabilityLocked(tc.mem); err == nil {
				t.Fatalf("expected fail-closed rejection for %+v", tc.mem)
			}
		})
	}

	allowCases := []struct {
		name string
		mem  *MemberRecord
	}{
		{name: "empty_default_local", mem: &MemberRecord{Name: "l1", Role: RoleVerifier, State: MemberStateWaiting}},
		{name: "explicit_local_mixed_case", mem: &MemberRecord{Name: "l2", Role: RoleWorker, Transport: " Local ", ActualTransport: "local"}},
		{name: "explicit_exec", mem: &MemberRecord{Name: "l3", Role: RoleVerifier, Transport: TransportExec, ActualTransport: TransportExec}},
	}

	for _, tc := range allowCases {
		t.Run("allow_"+tc.name, func(t *testing.T) {
			if err := checkAccordVoterCapabilityLocked(tc.mem); err != nil {
				t.Fatalf("expected local member %+v allowed, got err=%v", tc.mem, err)
			}
		})
	}
}
