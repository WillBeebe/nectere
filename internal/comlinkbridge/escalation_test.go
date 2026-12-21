package comlinkbridge

import (
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestEscalationBridge_IgnoresCoordinatorOnlyAndRoutesHumanKinds(t *testing.T) {
	selfNum, ownerNum := testPeerNum("mother00", "a"), testPeerNum("mother00", "b")
	client, srv := startRegisteredHandset(t, selfNum, peerContacts("owner-phone", ownerNum), ClientOptions{}, 32)
	mockSwarms := &mockAttentionSwarms{doneCh: make(chan struct{}, 4)}
	esc := NewEscalationBridge(client, mockSwarms, "owner-phone")
	startEscalationLoop(t, client, esc)

	for _, kind := range []string{
		swarm.EscalationKindAccordDeadlocked,
		swarm.EscalationKindReworkExhausted,
		swarm.EscalationKindSpecDefect,
		swarm.EscalationKindSpecDefectReported,
		swarm.EscalationKindSpecDefectRenegotiate,
		swarm.EscalationKindAccordRefused,
		swarm.EscalationKindAccordHold,
		swarm.EscalationKindAccordRenegotiate,
	} {
		esc.NotifyEscalation(swarm.EscalationEvent{
			SwarmID:  "sw-esc",
			EventID:  "coord-only-" + kind,
			Kind:     kind,
			TaskName: "t1",
			GateID:   "g1",
			Summary:  "Coordinator-only " + kind,
		})
	}
	assertNoRecv(t, srv.sayCh, 60*time.Millisecond, "coordinator-only kind must not send user card")
	assertNoRecv(t, srv.dialCh, 60*time.Millisecond, "coordinator-only kind must not dial owner")

	esc.NotifyEscalation(swarm.EscalationEvent{SwarmID: "sw-esc", EventID: "eff-q-9", Kind: swarm.EscalationKindEffectQuarantined, MemberName: "w1", TaskName: "t1", Summary: "External effect quarantined"})
	escCall := waitForDialCall(t, srv, ownerNum)
	srv.emitEvent(Event{Type: "answer", Call: escCall, From: ownerNum})
	check(t, strings.Contains(mustRecv(t, srv.sayCh, 2*time.Second, "effect_quarantined prompt").Text, "eff-q-9"), "expected effect_quarantined card")

	srv.emitEvent(Event{Type: "say", Call: escCall, From: ownerNum, Text: "dismiss eff-q-9"})
	mustRecv(t, mockSwarms.doneCh, 2*time.Second, "dismiss resolve")
	drainChan(srv.sayCh, 1, 2*time.Second)

	esc.NotifyEscalation(swarm.EscalationEvent{SwarmID: "sw-esc", EventID: "bud-12", Kind: swarm.EscalationKindBudgetThreshold, MemberName: "w1", TaskName: "t1", Summary: "Budget at 85%"})
	check(t, strings.Contains(mustRecv(t, srv.sayCh, 2*time.Second, "budget_threshold prompt").Text, "bud-12"), "expected budget_threshold card")
	srv.emitEvent(Event{Type: "say", Call: escCall, From: ownerNum, Text: "reply bud-12 Approve extra budget"})
	mustRecv(t, mockSwarms.doneCh, 2*time.Second, "reply resolve")

	mockSwarms.mu.Lock()
	defer mockSwarms.mu.Unlock()
	r := mockSwarms.resolved
	check(t, len(r) == 2 && r[0].EventID == "eff-q-9" && r[0].Answer == "" && r[0].Allow &&
		r[1].EventID == "bud-12" && strings.Contains(r[1].Answer, "Approve extra budget") && r[1].Allow, "unexpected resolved: %+v", r)
}

func TestEscalationBridgeDeliveryDedupRetryAndReopen(t *testing.T) {
	self, owner := testPeerNum("mother00", "u"), testPeerNum("mother00", "v")
	client, srv := startCL2FakeHandset(t, self, true, peerContacts("owner", owner))
	mustReg(t, client, 32)
	esc := NewEscalationBridge(client, &mockAttentionSwarms{doneCh: make(chan struct{}, 4)}, "owner")
	startEscalationLoop(t, client, esc)
	ev := swarm.EscalationEvent{SwarmID: "sw-one", EventID: "question", Revision: "v1", Kind: swarm.EscalationKindPendingQuestion, Summary: "which branch?"}
	esc.NotifyEscalation(ev)
	esc.NotifyEscalation(ev)
	call := waitForDialCall(t, srv, owner)
	srv.mu.Lock()
	srv.sayOutcome, srv.sayIsError = &DeliveryEnvelope{Outcome: OutcomeNotSubmitted, Call: call, Reason: "offline"}, true
	srv.mu.Unlock()
	srv.emitEvent(Event{Type: "answer", Call: call, From: owner})
	first := mustRecv(t, srv.sayCh, 2*time.Second, "first attempt")
	srv.mu.Lock()
	srv.sayOutcome, srv.sayIsError = nil, false
	srv.mu.Unlock()
	retry := mustRecv(t, srv.sayCh, 3*time.Second, "retry")
	if first.Text != retry.Text {
		t.Fatal("retry replaced action identity")
	}
	esc.NotifyEscalation(ev)
	assertNoRecv(t, srv.sayCh, 80*time.Millisecond, "unchanged observation")
	ev.Revision = "v2"
	esc.NotifyEscalation(ev)
	reopened := mustRecv(t, srv.sayCh, 2*time.Second, "reopened")
	if reopened.Text == retry.Text {
		t.Fatal("reopened action reused old card")
	}
	ev.SwarmID = "sw-two"
	esc.NotifyEscalation(ev)
	_ = mustRecv(t, srv.sayCh, 2*time.Second, "other swarm")
	if _, ok := esc.PendingActionCard(ev.EventID); ok {
		t.Fatal("unscoped lookup returned ambiguous action")
	}
	if _, _, _, _, ok := esc.lookupPending("sw-one", ev.EventID); !ok {
		t.Fatal("second swarm overwrote first pending prompt")
	}
}

func TestRevisionPermissionActionCardRequiresFullInput(t *testing.T) {
	ev := swarm.EscalationEvent{SwarmID: "one", EventID: "permission", Revision: "v2", Kind: swarm.EscalationKindPendingPermission, Summary: "Publish?", Detail: `{"target":"preview"}`}
	card, err := BuildEscalationActionCard(ev, "nonce", time.Time{})
	must(t, err)
	if len(card.Actions) != 2 || card.Actions[0].ID != "approve" || card.Actions[1].ID != "deny" {
		t.Fatalf("permission choices: %+v", card.Actions)
	}
	ev.Detail = strings.Repeat("payload ", 500)
	card, err = BuildEscalationActionCard(ev, "nonce", time.Time{})
	must(t, err)
	if len(card.Actions) != 1 || card.Actions[0].ID != "deny" || !strings.Contains(card.Summary, "dashboard") {
		t.Fatalf("truncated approval: %+v", card)
	}
}
