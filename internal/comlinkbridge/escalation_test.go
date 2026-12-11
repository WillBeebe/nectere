package comlinkbridge

import (
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
)

func TestEscalationBridge_AccordDeadlockedAndReworkExhausted(t *testing.T) {
	selfNum, ownerNum := testPeerNum("mother00", "a"), testPeerNum("mother00", "b")
	client, srv := startRegisteredHandset(t, selfNum, peerContacts("owner-phone", ownerNum), ClientOptions{}, 32)
	mockSwarms := &mockAttentionSwarms{doneCh: make(chan struct{}, 4)}
	esc := NewEscalationBridge(client, mockSwarms, "owner-phone")
	startEscalationLoop(t, client, esc)

	esc.NotifyEscalation(swarm.EscalationEvent{SwarmID: "sw-esc", EventID: "accord-deadlock-slate_s1-9", Kind: "accord_deadlocked", GateID: "slate_s1", Summary: `Accord "slate_s1" deadlocked`})
	escCall := waitForDialCall(t, srv, ownerNum)
	srv.emitEvent(Event{Type: "answer", Call: escCall, From: ownerNum})
	check(t, strings.Contains(mustRecv(t, srv.sayCh, 2*time.Second, "accord_deadlocked prompt").Text, "dismiss accord-deadlock-slate_s1-9"), "expected dismiss command")

	srv.emitEvent(Event{Type: "say", Call: escCall, From: ownerNum, Text: "dismiss accord-deadlock-slate_s1-9"})
	mustRecv(t, mockSwarms.doneCh, 2*time.Second, "dismiss resolve")
	drainChan(srv.sayCh, 1, 2*time.Second)

	esc.NotifyEscalation(swarm.EscalationEvent{SwarmID: "sw-esc", EventID: "rework-exhausted-t1-g3-12", Kind: "rework_exhausted", MemberName: "w1", TaskName: "t1", Summary: `Task "t1" exhausted max_auto_rework=2`})
	check(t, strings.Contains(mustRecv(t, srv.sayCh, 2*time.Second, "rework_exhausted prompt").Text, "dismiss rework-exhausted-t1-g3-12"), "expected dismiss command")
	srv.emitEvent(Event{Type: "say", Call: escCall, From: ownerNum, Text: "reply rework-exhausted-t1-g3-12 Accept partial deliverable"})
	mustRecv(t, mockSwarms.doneCh, 2*time.Second, "reply resolve")

	mockSwarms.mu.Lock()
	defer mockSwarms.mu.Unlock()
	r := mockSwarms.resolved
	check(t, len(r) == 2 && r[0].EventID == "accord-deadlock-slate_s1-9" && r[0].Answer == "" && r[0].Allow &&
		r[1].EventID == "rework-exhausted-t1-g3-12" && strings.Contains(r[1].Answer, "Accept partial deliverable") && r[1].Allow, "unexpected resolved: %+v", r)
}
