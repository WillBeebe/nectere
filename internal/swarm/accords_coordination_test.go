//go:build !google3

package swarm

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/coordination"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestLocalCoordinationAccordLifecycle(t *testing.T) {
	f := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker()).initSwarm("coord", "local accord", "verify voter commands")
	voters := []string{"v1", "v2"}
	for _, name := range voters {
		f.spawn(name, RoleVerifier, "flash-lite", parked)
	}
	tap, call, controller := tapLocalCoordination(t, f)
	const gate = "direction"
	// A failed transport cannot advance either store. Retry the same
	// operation, then independently verify its packet against the board.
	apply := func(sender, op, action string, submit func() (*AccordRecord, error)) map[string]any {
		t.Helper()
		before := f.state()
		tap.alter = corruptLocalPacket
		if _, err := submit(); err == nil || !strings.Contains(err.Error(), "local coordination") {
			t.Fatalf("%s accepted a corrupt operation: %v", action, err)
		}
		after := f.state()
		if after.BoardSeq != before.BoardSeq || !reflect.DeepEqual(before.Accords[gate], after.Accords[gate]) {
			t.Fatalf("%s changed state on a failed delivery", action)
		}
		tap.alter = nil
		prior := tap.count
		rec, err := submit()
		noErr(t, err, action)
		if tap.count != prior+1 {
			t.Fatalf("%s sent %d commands", action, tap.count-prior)
		}
		pub, _, err := f.live().vault.PublicKey(sender)
		noErr(t, err, "sender public key")
		payload, frame, err := coordination.OpenWithReceipt(call, pub, controller, tap.last)
		noErr(t, err, "verify "+action)
		var cmd localCommand
		noErr(t, json.Unmarshal(payload, &cmd), "decode "+action)
		entries := boardEntriesWithAction(t, f, action)
		if len(entries) == 0 {
			t.Fatalf("%s missing board entry", action)
		}
		meta := entries[len(entries)-1].Meta
		request, ok := cmd.Request.(map[string]any)
		if !ok || request["gate_id"] != gate || cmd.SwarmID != f.id || cmd.From != sender || cmd.Op != op || cmd.To != "$controller" || op != "accord_open" && cmd.ProtocolID != rec.AccordID {
			t.Fatalf("%s incorrect command %+v", action, cmd)
		}
		if meta["fari_id"] != frame.ID || meta["fari_root"] != frame.Root || meta["fari_sender"] != pub.ID() || meta["fari_op"] != op {
			t.Fatalf("%s incorrect receipt %+v", action, meta)
		}
		return request
	}
	auto := false
	apply(RoleCoordinator, "accord_open", "accord_opened", func() (*AccordRecord, error) {
		return f.mgr.OpenAccord(OpenAccordRequest{SwarmID: f.id, CallerConvID: f.coordConv, GateID: gate, Purpose: "Choose a direction", Voters: voters, AllowProposals: true, RequireProposalClose: true, AutoResolve: &auto, Options: []AccordOptionSpec{{ID: "left", Title: "Left"}}})
	})
	apply("v1", "accord_propose", "accord_proposed", func() (*AccordRecord, error) {
		return f.mgr.ProposeAccordOption(ProposeOptionRequest{SwarmID: f.id, CallerConvID: f.conv("v1"), GateID: gate, Option: AccordOptionSpec{ID: "right", Title: "Right"}})
	})
	closeReq := apply(RoleCoordinator, "accord_propose", "accord_proposals_closed", func() (*AccordRecord, error) {
		return f.mgr.CloseAccordProposals(CloseProposalsRequest{SwarmID: f.id, CallerConvID: f.coordConv, GateID: gate})
	})
	if closeReq["close_proposals"] != true {
		t.Fatal("missing signed proposal close")
	}
	for _, name := range voters {
		vote := apply(name, "accord_vote", "accord_vote", func() (*AccordRecord, error) {
			return f.mgr.CastAccordBallot(CastBallotRequest{SwarmID: f.id, CallerConvID: f.conv(name), GateID: gate, OptionID: "right", Rationale: "shorter route"})
		})
		if vote["option_id"] != "right" || vote["rationale"] != "shorter route" {
			t.Fatal("missing public vote details")
		}
	}
	apply(RoleCoordinator, "accord_resolve", "accord_resolved", func() (*AccordRecord, error) {
		return f.mgr.ResolveAccord(ResolveAccordRequest{SwarmID: f.id, CallerConvID: f.coordConv, GateID: gate})
	})
	count := tap.count
	f.resolveAccord(gate, "already resolved")
	wantEq(t, tap.count, count, "terminal read emitted another resolution")
}

func TestLocalCoordinationAccordRemoteVote(t *testing.T) {
	f := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker()).initSwarm("coord", "remote voter", "keep inbound signatures")
	// Open the Accord while "remote" is an eligible local member: OpenAccord
	// rejects unverified DRP remote voters at admission, whereas a previously
	// admitted voter whose transport shifts to TransportComlink afterward still
	// bypasses local Fari signing on inbound authenticated votes.
	f.spawn("remote", RoleWorker, "pro", parked, func(r *SpawnMemberRequest) { r.Transport = TransportLocal })
	f.spawn("v2", RoleVerifier, "flash-lite", parked)
	f.openAccord("gate", "Decide", []string{"remote", "v2"}, []AccordOptionSpec{{ID: "left", Title: "Left"}, {ID: "right", Title: "Right"}})
	ls := f.live()
	ls.mu.Lock()
	editMemberFixtureLocked(ls, "remote", func(m *MemberRecord) {
		m.Transport = TransportComlink
		m.ActualTransport = TransportComlink
		m.ComlinkPeer = "peer-1"
	})
	ls.mu.Unlock()
	tap, _, _ := tapLocalCoordination(t, f)
	tap.alter = corruptLocalPacket
	f.vote("remote", "gate", "left", nex.BallotApprove, "remote ballot")
	wantEq(t, tap.count, 0, "remote vote passed through local Fari")
	entries := boardEntriesWithAction(t, f, "accord_vote")
	if len(entries) != 1 || entries[0].Meta["fari_id"] != "" {
		t.Fatal("remote vote should have no local receipt")
	}
}

func TestLocalCoordinationAccordSealedIntent(t *testing.T) {
	f := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker()).initSwarm("coord", "sealed accord", "keep votes private")
	f.spawn("v1", RoleVerifier, "flash-lite", parked)
	f.spawn("v2", RoleVerifier, "flash-lite", parked)
	tap, call, controller := tapLocalCoordination(t, f)
	const gate = "private"
	rec := f.openAccord(gate, "Decide privately", []string{"v1", "v2"}, []AccordOptionSpec{{ID: "left", Title: "Left"}, {ID: "right", Title: "Right"}}, func(req *OpenAccordRequest) { req.Privacy = BallotPrivacyTwoPhaseSealed })
	pub, _, err := f.live().vault.PublicKey("v1")
	noErr(t, err, "voter key")
	f.vote("v1", gate, "left", nex.BallotApprove, "sensitive rationale")
	body, frame, err := coordination.OpenWithReceipt(call, pub, controller, tap.last)
	noErr(t, err, "verify sealed intent")
	var cmd localCommand
	noErr(t, json.Unmarshal(body, &cmd), "decode sealed intent")
	if cmd.ProtocolID != rec.AccordID || cmd.Op != "accord_vote" || !reflect.DeepEqual(cmd.Request, map[string]any{"gate_id": gate, "privacy": string(rec.Privacy)}) {
		t.Fatal("sealed packet must contain only public voting intent")
	}
	entries := boardEntriesWithAction(t, f, "accord_ballot_sealed")
	if len(entries) != 1 || !reflect.DeepEqual(entries[0].Meta, map[string]string{"sealed": "true", "protocol_version": fmt.Sprintf("%d", nex.ProtocolVersionV3), "fari_id": frame.ID, "fari_root": frame.Root, "fari_op": cmd.Op, "fari_sender": pub.ID()}) {
		t.Fatal("unexpected sealed vote metadata")
	}
	count := tap.count
	f.vote("v2", gate, "left", nex.BallotApprove, "another reason")
	wantEq(t, tap.count, count+1, "automatic resolution signed as coordinator")
	resolved := boardEntriesWithAction(t, f, "accord_resolved")
	if len(resolved) != 1 || resolved[0].Meta["fari_id"] != "" {
		t.Fatal("automatic resolution must not carry a member receipt")
	}
}

func TestLocalCoordinationAccordPrivateModes(t *testing.T) {
	request := CastBallotRequest{CallerConvID: "voter", OptionID: "a", Choices: map[string]nex.BallotPosition{"b": nex.BallotDissent}, VetoOptionID: "b", VetoEvidenceIDs: []string{"evidence"}, VetoReason: "private veto", Rationale: "private reasoning"}
	for _, privacy := range []nex.BallotPrivacy{BallotPrivacyTwoPhaseSealed, BallotPrivacyThresholdPaillier} {
		cmd := accordBallotCommand("v1", &AccordRecord{GateID: "g", Privacy: privacy}, request)
		got, err := json.Marshal(cmd.Request)
		noErr(t, err, "marshal voting intent")
		if string(got) != `{"gate_id":"g","privacy":"`+string(privacy)+`"}` {
			t.Fatalf("%s exposed private data", privacy)
		}
	}
}
