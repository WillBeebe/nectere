package comlinkbridge

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/circuit"
)

func TestCL3_MaxCalls128_ConfigRegisterAndFederationStatus(t *testing.T) {
	check(t, DefaultMaxCalls == 128 && MaxAllowedCalls == 128, "unexpected MaxCalls defaults %d/%d", DefaultMaxCalls, MaxAllowedCalls)
	t.Setenv("NECTERE_COMLINK_HANDSET", "/usr/local/bin/comlink")
	t.Setenv("NECTERE_COMLINK_STATE", t.TempDir())
	for _, tc := range []struct {
		env  string
		want int
	}{{"", 128}, {"1", 1}, {"64", 64}, {"128", 128}, {"0", 128}, {"-1", 128}, {"129", 128}, {"512", 128}} {
		t.Setenv("NECTERE_COMLINK_MAX_CALLS", tc.env)
		c, ok := ConfigFromEnv()
		check(t, ok && c.MaxCalls == tc.want, "MAX_CALLS=%q -> ok=%v max=%d want=%d", tc.env, ok, c.MaxCalls, tc.want)
	}

	selfNum := testPeerNum("mother00", "a")
	client, srv := startCL2FakeHandset(t, selfNum, true, nil)
	num, mc := mustReg(t, client, 128)
	srv.mu.Lock()
	gotReg := srv.maxCallsReg
	srv.mu.Unlock()
	_, mcClamped := mustReg(t, client, 256)
	check(t, num == selfNum && mc == 128 && gotReg == 128 && mcClamped == 128, "register mismatch num=%q mc=%d reg=%d clamp=%d", num, mc, gotReg, mcClamped)

	fed := newTestFedBridge(t, client, nil, FederationOptions{SelfNumber: selfNum, MaxCalls: mc, DualLane: true})
	st := fed.FederationStatus()
	check(t, st.Configured && st.MaxCalls == 128 && st.DualLaneEnabled && st.OutcomesNegotiated, "unexpected FederationStatus: %+v", st)
}

func TestCL2_OutcomesV1NegotiationAndDeliveryEnvelopes(t *testing.T) {
	selfNum, peerNum := testPeerNum("mother00", "1"), testPeerNum("mother00", "2")
	legacyClient, _ := startCL2FakeHandset(t, selfNum, false, nil)
	check(t, !legacyClient.SupportsOutcomes(), "expected SupportsOutcomes() == false")
	legacyCall, err := legacyClient.Dial(context.Background(), peerNum)
	must(t, err)
	check(t, callHex64Pattern.MatchString(legacyCall), "invalid call %q", legacyCall)
	must(t, legacyClient.Say(context.Background(), legacyCall, "hello legacy"))

	cl, srv := startCL2FakeHandset(t, selfNum, true, nil)
	check(t, cl.SupportsOutcomes(), "expected SupportsOutcomes() == true")
	dialEnv, err := cl.DialWithOutcome(context.Background(), peerNum)
	check(t, err == nil && dialEnv.Outcome == OutcomeSwitchAccepted && callHex64Pattern.MatchString(dialEnv.Call) && dialEnv.Seq == 1, "DialWithOutcome: %+v err=%v", dialEnv, err)
	for _, fn := range []func() (DeliveryEnvelope, error){
		func() (DeliveryEnvelope, error) { return cl.AnswerWithOutcome(context.Background(), dialEnv.Call) },
		func() (DeliveryEnvelope, error) {
			return cl.SayFrameWithOutcome(context.Background(), dialEnv.Call, `{"nectere_op":"host_heartbeat"}`)
		},
		func() (DeliveryEnvelope, error) { return cl.RejectWithOutcome(context.Background(), dialEnv.Call) },
		func() (DeliveryEnvelope, error) { return cl.HangupWithOutcome(context.Background(), dialEnv.Call) },
	} {
		env, err := fn()
		check(t, err == nil && env.Outcome == OutcomeSwitchAccepted && env.Call == dialEnv.Call, "WithOutcome: %+v err=%v", env, err)
	}

	for _, outcome := range []string{OutcomeRefused, OutcomeNotSubmitted, OutcomeUnknown, OutcomeCallClosed} {
		srv.mu.Lock()
		srv.sayOutcome, srv.sayIsError = &DeliveryEnvelope{Outcome: outcome, Call: dialEnv.Call, Seq: 9, Reason: "exchange_" + outcome + "\x00\x07_control"}, true
		srv.mu.Unlock()
		env, err := cl.SayWithOutcome(context.Background(), dialEnv.Call, "test")
		deEnv, ok := DeliveryEnvelopeFromError(err)
		check(t, err != nil && env.Outcome == outcome && env.Seq == 9 && !strings.ContainsAny(env.Reason, "\x00\x07") && ok && deEnv.Outcome == outcome, "outcome %q: env=%+v err=%v", outcome, env, err)
	}

	srv.mu.Lock()
	srv.sayOutcome, srv.sayIsError, srv.malformedPacketOK = nil, false, true
	srv.mu.Unlock()
	envU, errU := cl.SayWithOutcome(context.Background(), dialEnv.Call, "missing envelope")
	check(t, errU != nil && envU.Outcome == OutcomeUnknown, "expected OutcomeUnknown, got %+v %v", envU, errU)
	envO, errO := cl.SayFrameWithOutcome(context.Background(), dialEnv.Call, strings.Repeat("x", MaxEventTextBytes+1))
	check(t, errO != nil && envO.Outcome == OutcomeNotSubmitted, "expected ErrFrameTooLarge, got %+v %v", envO, errO)
}

func TestCL2_SignedIntroductionProfileAndPeerDirectory(t *testing.T) {
	mother, _ := circuit.NewIdentity()
	peerAID, _ := circuit.NewIdentity()
	peerBID, _ := circuit.NewIdentity()
	attackerID, _ := circuit.NewIdentity()
	peerAPub, _ := peerAID.Public()
	peerBPub, _ := peerBID.Public()

	selfNum, peerANum, peerBNum, peerCNum := testPeerNum("mother00", "0"), testPeerNum("mother00", "a"), testPeerNum("mother00", "b"), testPeerNum("mother00", "c")
	credA, _ := circuit.Mint(mother, peerANum, peerAPub)
	credB, _ := circuit.Mint(mother, peerBNum, peerBPub)

	check(t, (IntroductionProfile{Name: "gpu-farm-1", Bio: "role=verifier_farm;tags=gpu,go"}).Valid(), "expected valid IntroductionProfile")
	for _, bad := range []IntroductionProfile{{Name: strings.Repeat("a", 65)}, {Bio: strings.Repeat("b", 281)}, {Name: "bad\nname"}, {Bio: "bad\u200bbio"}} {
		check(t, !bad.Valid(), "invalid profile accepted: %+v", bad)
	}

	profA := IntroductionProfile{Name: "VerFarm-Alpha", Bio: "role=verifier_farm;tags=gpu,flash;region=us-west"}
	signedA, err := SignIntroduction(peerAID, peerANum, "sess-alpha-1", profA)
	must(t, err)
	tamperedA := *signedA
	tamperedA.Profile.Bio = "role=attacker"
	forgedByAttacker, err := SignIntroduction(attackerID, peerANum, "sess-alpha-1", profA)
	must(t, err)
	check(t, signedA.Verify(credA) && !tamperedA.Verify(credA) && !forgedByAttacker.Verify(credA), "SignedIntroduction verify mismatch")

	cl, srv := startCL2FakeHandset(t, selfNum, true, nil)
	_, _, err = cl.RegisterWithProfile(context.Background(), 128, &IntroductionProfile{Name: "local-host", Bio: "role=worker;tags=go"})
	must(t, err)
	updated, err := cl.UpdateProfile(context.Background(), IntroductionProfile{Name: "local-host-v2", Bio: "role=general;tags=go,rust"})
	check(t, err == nil && updated.Name == "local-host-v2", "UpdateProfile: %+v err=%v", updated, err)

	srv.mu.Lock()
	srv.whoisResponses[peerANum] = map[string]any{"online": true, "credential": credA, "introduction": signedA}
	srv.whoisResponses[peerBNum] = map[string]any{"online": true, "credential": credB, "introduction": IntroductionProfile{Name: "Worker-Beta", Bio: "role=worker;tags=cpu,go"}, "introduction_self_described": true}
	srv.whoisResponses[peerCNum] = map[string]any{"online": true, "credential": credA, "introduction": tamperedA}
	srv.mu.Unlock()

	for _, wtc := range []struct{ num, name string }{{peerANum, "VerFarm-Alpha"}, {peerBNum, "Worker-Beta"}} {
		w, err := cl.WhoisProfile(context.Background(), wtc.num)
		check(t, err == nil && w.Online && w.IntroductionVerified && w.Introduction != nil && w.Introduction.Name == wtc.name, "WhoisProfile %s: %+v err=%v", wtc.name, w, err)
	}
	_, err = cl.WhoisProfile(context.Background(), peerCNum)
	check(t, err != nil, "tampered WhoisProfile succeeded")

	var hookCalls atomic.Int32
	fed := newTestFedBridge(t, cl, nil, FederationOptions{
		SelfNumber: selfNum, AllowedParentsRaw: peerANum + "," + peerBNum, DualLane: true, MaxCalls: 128,
		Hooks: FederationHooks{OnPeerProfile: func(_ context.Context, _ string, _ IntroductionProfile, verified bool) {
			if verified {
				hookCalls.Add(1)
			}
		}},
	})
	now := time.Now().UTC()
	seedAutoRoutingCircuit(fed, peerANum, fmt.Sprintf("%064x", 0xA1), HostCapacity{MaxLocalWorkers: 32, ActiveWorkers: 16, FreeSlots: 16, RoleHint: "verifier_farm", Models: []string{"gemini-pro", "claude-opus-high"}, FamilyQuotaPct: map[string]int{"google": 95, "anthropic": 80}, SupportsGitRefRemote: true, RTTMs: 12, UpdatedAt: now})
	fed.mu.Lock()
	fed.circuits[peerANum].peerDualLane, fed.circuits[peerANum].bulkCallID = true, fmt.Sprintf("%064x", 0xA2)
	fed.mu.Unlock()
	seedAutoRoutingCircuit(fed, peerBNum, fmt.Sprintf("%064x", 0xB1), HostCapacity{MaxLocalWorkers: 16, ActiveWorkers: 8, FreeSlots: 8, RoleHint: "worker", FamilyQuotaPct: map[string]int{"google": 60}, RTTMs: 40, UpdatedAt: now})

	check(t, fed.UpsertVerifiedPeerProfile(peerANum, credA, *forgedByAttacker) != nil, "forged UpsertVerifiedPeerProfile succeeded")
	must(t, fed.UpsertVerifiedPeerProfile(peerANum, credA, *signedA))
	check(t, hookCalls.Load() >= 1, "expected OnPeerProfile hook")

	var wg sync.WaitGroup
	for i := range 6 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if peers, err := fed.ListFederationPeers(context.Background(), swarm.FederationPeerQuery{PreferredRole: "verifier_farm", TargetFamily: "google", RequireOnline: true, RefreshProfiles: idx == 0}); err != nil || len(peers) != 2 || peers[0].PeerNumber != peerANum {
				t.Errorf("ListFederationPeers: err=%v peers=%+v", err, peers)
			}
		}(i)
	}
	wg.Wait()

	peers, err := fed.ListFederationPeers(context.Background(), swarm.FederationPeerQuery{PreferredRole: "verifier_farm", TargetFamily: "google", RequireGitRef: true, RequireVerifiedProfile: true, MinFreeSlots: 4})
	check(t, err == nil && len(peers) == 1 && peers[0].PeerNumber == peerANum && peers[0].Eligible && peers[0].DualLaneActive && peers[0].ProfileVerified && peers[0].ProfileName == "VerFarm-Alpha" && len(peers[0].ProfileTags) > 0, "filtered peers mismatch: %+v err=%v", peers, err)
}

func TestCL4_ActionCardSchemaSizeCapAndEd25519Verification(t *testing.T) {
	hugeSummary, hugeDetail := strings.Repeat("summary-chunk-\r\x07-", 2000), strings.Repeat("detail-payload-\x00\u200b-", 3000)
	exp := time.Now().UTC().Add(time.Hour).Truncate(time.Second)
	for _, kind := range []string{swarm.EscalationKindPendingPermission, swarm.EscalationKindPendingQuestion, swarm.EscalationKindEffectQuarantined, swarm.EscalationKindBudgetThreshold, swarm.EscalationKindCustom, "custom:deploy_gate"} {
		tag := strings.ReplaceAll(kind, ":", "-")
		card, err := BuildEscalationActionCard(swarm.EscalationEvent{SwarmID: "sw-cl4", EventID: "ev-" + tag, Kind: kind, MemberName: "w1", TaskName: "t10", GateID: "g1", Summary: hugeSummary, Detail: hugeDetail}, "nonce-"+tag, exp)
		must(t, err)
		wire, err := card.MarshalWire()
		check(t, err == nil && len(wire) <= MaxActionCardBytes && len(wire) < 4096, "MarshalWire(%q) len=%d err=%v", kind, len(wire), err)
		parsed, isCard, err := ParseActionCardWire(wire)
		check(t, err == nil && isCard && parsed.Schema == ActionCardSchema && parsed.Kind == kind && len(parsed.Actions) > 0, "ParseActionCardWire(%q): isCard=%v err=%v", kind, isCard, err)
		p2, ok2, err2 := ParseActionCardWire(ActionCardWirePrefix + wire)
		check(t, err2 == nil && ok2 && p2.ID == parsed.ID, "prefixed ParseActionCardWire(%q): err=%v", kind, err2)
	}
	for _, coordKind := range []string{swarm.EscalationKindAccordDeadlocked, swarm.EscalationKindReworkExhausted, swarm.EscalationKindSpecDefect, swarm.EscalationKindSpecDefectReported, swarm.EscalationKindSpecDefectRenegotiate, swarm.EscalationKindAccordRefused, swarm.EscalationKindAccordHold, swarm.EscalationKindAccordRenegotiate} {
		if _, err := BuildEscalationActionCard(swarm.EscalationEvent{SwarmID: "sw-cl4", EventID: "ev-" + coordKind, Kind: coordKind, Summary: "Coordinator-only"}, "nonce-"+coordKind, exp); err == nil {
			t.Fatalf("expected coordinator-only kind %q to fail BuildEscalationActionCard", coordKind)
		}
	}

	ownerID, _ := circuit.NewIdentity()
	ownerPub, _ := ownerID.Public()
	wrongID, _ := circuit.NewIdentity()
	wrongPub, _ := wrongID.Public()
	signedAt := time.Date(2026, 12, 9, 16, 45, 0, 0, time.UTC)
	signed, err := SignActionCardReply(ownerID, ActionCardReply{Schema: ActionCardReplySchema, CardID: "ev-effect-1", ActionID: "approve", Text: "Retry with idempotency key", Nonce: "deadbeef12345678", SwarmID: "sw-cl4", TaskName: "t10", CallID: fmt.Sprintf("%064x", 1), SignerNumber: testPeerNum("mother00", "b"), SignedAt: signedAt})
	must(t, err)
	canonJSON, _ := json.Marshal(struct {
		Schema       string    `json:"schema"`
		CardID       string    `json:"card_id"`
		ActionID     string    `json:"action_id"`
		Text         string    `json:"text,omitempty"`
		Nonce        string    `json:"nonce"`
		SwarmID      string    `json:"swarm_id,omitempty"`
		TaskName     string    `json:"task_name,omitempty"`
		GateID       string    `json:"gate_id,omitempty"`
		CallID       string    `json:"call_id,omitempty"`
		SignerNumber string    `json:"signer_number,omitempty"`
		OwnerPubKey  []byte    `json:"owner_pub_key"`
		SignedAt     time.Time `json:"signed_at"`
	}{ActionCardReplySchema, signed.CardID, signed.ActionID, signed.Text, signed.Nonce, signed.SwarmID, signed.TaskName, signed.GateID, signed.CallID, signed.SignerNumber, ownerPub.Signing, signedAt.UTC()})
	check(t, ed25519.Verify(ed25519.PublicKey(ownerPub.Signing), append([]byte("comlink/action-card-reply/v1\x00"), canonJSON...), signed.Signature), "independent Ed25519 verification failed")
	must(t, VerifyActionCardReply(signed, ed25519.PublicKey(ownerPub.Signing)))
	tampered := signed
	tampered.ActionID = "deny"
	check(t, VerifyActionCardReply(signed, ed25519.PublicKey(wrongPub.Signing)) != nil && VerifyActionCardReply(tampered, ed25519.PublicKey(ownerPub.Signing)) != nil, "forged/tampered ActionCardReply accepted")
	for _, rawKey := range []string{hex.EncodeToString(ownerPub.Signing), base64.StdEncoding.EncodeToString(ownerPub.Signing)} {
		k, err := ParseEd25519PublicKey(rawKey)
		check(t, err == nil && string(k) == string(ownerPub.Signing), "ParseEd25519PublicKey(%q): %v", rawKey, err)
	}
	_, err = ParseEd25519PublicKey("not-a-valid-key")
	check(t, err != nil, "invalid key accepted")
}

func TestCL4_EscalationBridge_PinnedEd25519AndGeneralizedKindsEndToEnd(t *testing.T) {
	selfNum, ownerNum := testPeerNum("mother00", "e"), testPeerNum("mother00", "f")
	ownerID, _ := circuit.NewIdentity()
	ownerPub, _ := ownerID.Public()
	attackerID, _ := circuit.NewIdentity()

	client, srv := startCL2FakeHandset(t, selfNum, true, peerContacts("owner-ios", ownerNum))
	mustReg(t, client, 128)
	mgr := newTestSwarmMgr(t, nil)
	snap, err := mgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{CoordinatorConvID: "conv-coord-cl4", Title: "CL-4 Test", GoalPurpose: "Verify >4 kinds & Ed25519"})
	must(t, err)
	esc, err := NewEscalationBridgeWithOwnerKey(client, mgr, "owner-ios", ed25519.PublicKey(ownerPub.Signing))
	must(t, err)
	mgr.SetEscalationNotifier(esc)
	startEscalationLoop(t, client, esc)

	esc.NotifyEscalation(swarm.EscalationEvent{SwarmID: snap.SwarmID, EventID: "sys-1", Kind: "system", Summary: "routine"})
	esc.NotifyEscalation(swarm.EscalationEvent{SwarmID: snap.SwarmID, EventID: "wake-1", Kind: "wake", Summary: "routine"})
	assertNoRecv(t, srv.sayCh, 60*time.Millisecond, "say for routine event")

	must(t, mgr.EmitEscalation(snap.SwarmID, swarm.AttentionEvent{ID: "eff-q-1", Kind: swarm.EscalationKindEffectQuarantined, MemberName: "w1", TaskName: "deploy_step", Summary: "Quarantined", Detail: "HTTP 503"}))
	escCall := waitForDialCall(t, srv, ownerNum)
	srv.emitEvent(Event{Type: "answer", Call: escCall, From: ownerNum})
	msg := mustRecv(t, srv.sayCh, 2*time.Second, "ActionCard prompt")
	card, isCard, parseErr := ParseActionCardWire(msg.Text)
	check(t, parseErr == nil && isCard && len(msg.Text) <= MaxActionCardBytes && card.ID == "eff-q-1" && card.Kind == swarm.EscalationKindEffectQuarantined && card.Nonce != "", "invalid ActionCard: len=%d isCard=%v err=%v", len(msg.Text), isCard, parseErr)

	signWire := func(id circuit.Identity, cardID, action, text, nonce, tamperAction string) string {
		r, err := SignActionCardReply(id, ActionCardReply{CardID: cardID, ActionID: action, Text: text, Nonce: nonce, SwarmID: snap.SwarmID, CallID: escCall, SignerNumber: ownerNum})
		must(t, err)
		if tamperAction != "" {
			r.ActionID = tamperAction
		}
		raw, err := r.MarshalJSONBounded()
		must(t, err)
		return string(raw)
	}
	sendAndExpect := func(wire, want string) {
		srv.emitEvent(Event{Type: "say", Call: escCall, From: ownerNum, Text: wire})
		check(t, strings.Contains(mustRecv(t, srv.sayCh, 2*time.Second, "bridge reply").Text, want), "expected substring %q", want)
	}
	for _, adv := range []struct{ wire, want string }{
		{"approve eff-q-1", "Rejected unsigned reply"},
		{signWire(attackerID, card.ID, "approve", "spoofed", card.Nonce, ""), "Rejected action_card_reply"},
		{signWire(ownerID, card.ID, "approve", "legit", card.Nonce, "deny"), "Rejected action_card_reply"},
		{signWire(ownerID, card.ID, "approve", "", "wrong-nonce-1234", ""), "nonce mismatch"},
	} {
		sendAndExpect(adv.wire, adv.want)
	}
	curSnap, _ := mgr.GetSwarm(snap.SwarmID)
	check(t, !slices.ContainsFunc(curSnap.Attention, func(ae swarm.AttentionEvent) bool { return ae.ID == "eff-q-1" && !ae.Pending }), "eff-q-1 resolved by rejected replies")

	goodWire := signWire(ownerID, card.ID, "approve", "Retry effect now", card.Nonce, "")
	sendAndExpect(goodWire, "Resolved blocker eff-q-1 (approve)")
	sendAndExpect(goodWire, "No pending blocker")

	for _, coordKind := range []string{swarm.EscalationKindReworkExhausted, swarm.EscalationKindAccordDeadlocked, swarm.EscalationKindSpecDefect} {
		if err := mgr.EmitEscalation(snap.SwarmID, swarm.AttentionEvent{ID: "coord-" + coordKind, Kind: coordKind, Summary: "Coordinator-only"}); err == nil {
			t.Fatalf("expected EmitEscalation(%q) to fail", coordKind)
		}
	}
	assertNoRecv(t, srv.sayCh, 60*time.Millisecond, "coordinator-only kind must not emit user card")

	for _, tc := range []struct{ id, kind, action, text string }{
		{"bud-1", swarm.EscalationKindBudgetThreshold, "approve", "Raise cap by 20%"},
		{"cust-1", swarm.EscalationKindCustom, "dismiss", ""},
	} {
		must(t, mgr.EmitEscalation(snap.SwarmID, swarm.AttentionEvent{ID: tc.id, Kind: tc.kind, Summary: "Escalation for " + tc.kind}))
		c, isC, err := ParseActionCardWire(mustRecv(t, srv.sayCh, 2*time.Second, "kind prompt").Text)
		check(t, err == nil && isC && c.ID == tc.id && c.Kind == tc.kind, "kind %s card parse failed: isCard=%v err=%v", tc.kind, isC, err)
		sendAndExpect(ActionCardReplyWirePrefix+signWire(ownerID, c.ID, tc.action, tc.text, c.Nonce, ""), "Resolved blocker "+tc.id)
	}

	finalSnap, _ := mgr.GetSwarm(snap.SwarmID)
	for _, wantID := range []string{"eff-q-1", "bud-1", "cust-1"} {
		check(t, slices.ContainsFunc(finalSnap.Attention, func(ae swarm.AttentionEvent) bool { return ae.ID == wantID && !ae.Pending }), "attention %s not resolved", wantID)
	}
}
