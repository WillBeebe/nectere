package comlinkbridge

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
)

func TestEscalationBridge_AccordDeadlockedAndReworkExhausted(t *testing.T) {
	selfNum := "mother00" + strings.Repeat("a", 120)
	ownerNum := "mother00" + strings.Repeat("b", 120)

	client, events, srv := startFakeHandset(t, selfNum, []Contact{
		{Name: "owner-phone", Number: ownerNum, CommunicationApproved: true},
	})
	if _, _, err := client.Register(context.Background(), 32); err != nil {
		t.Fatal(err)
	}
	mockSwarms := &mockAttentionSwarms{doneCh: make(chan struct{}, 4)}
	esc := NewEscalationBridge(client, mockSwarms, "owner-phone")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case ev := <-events:
				esc.HandleEvent(ctx, ev)
			}
		}
	}()

	// Trigger accord_deadlocked escalation.
	esc.NotifyEscalation(swarm.EscalationEvent{
		SwarmID: "sw-esc",
		EventID: "accord-deadlock-slate_s1-9",
		Kind:    "accord_deadlocked",
		GateID:  "slate_s1",
		Summary: `Accord "slate_s1" deadlocked`,
	})

	var escCall string
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		srv.mu.Lock()
		for cid, to := range srv.calls {
			if to == ownerNum {
				escCall = cid
			}
		}
		srv.mu.Unlock()
		if escCall != "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if escCall == "" {
		t.Fatal("expected escalation bridge to dial owner for accord_deadlocked")
	}

	srv.emitEvent(Event{Type: "answer", Call: escCall, From: ownerNum})
	select {
	case prompt := <-srv.sayCh:
		if !strings.Contains(prompt.Text, "dismiss accord-deadlock-slate_s1-9") {
			t.Fatalf("expected dismiss command in accord_deadlocked prompt, got: %s", prompt.Text)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for accord_deadlocked prompt")
	}

	// Owner dismisses deadlocked accord cleanly -> calls ResolvePendingAttention with empty answer.
	srv.emitEvent(Event{Type: "say", Call: escCall, From: ownerNum, Text: "dismiss accord-deadlock-slate_s1-9"})
	select {
	case <-mockSwarms.doneCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ResolvePendingAttention on dismiss")
	}
	// Drain confirmation say.
	select {
	case <-srv.sayCh:
	case <-time.After(2 * time.Second):
	}

	// Trigger rework_exhausted on active call and reply with guidance.
	esc.NotifyEscalation(swarm.EscalationEvent{
		SwarmID:    "sw-esc",
		EventID:    "rework-exhausted-t1-g3-12",
		Kind:       "rework_exhausted",
		MemberName: "w1",
		TaskName:   "t1",
		Summary:    `Task "t1" exhausted max_auto_rework=2`,
	})
	select {
	case prompt := <-srv.sayCh:
		if !strings.Contains(prompt.Text, "dismiss rework-exhausted-t1-g3-12") {
			t.Fatalf("expected dismiss command in rework_exhausted prompt, got: %s", prompt.Text)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for rework_exhausted prompt")
	}

	srv.emitEvent(Event{Type: "say", Call: escCall, From: ownerNum, Text: "reply rework-exhausted-t1-g3-12 Accept partial deliverable"})
	select {
	case <-mockSwarms.doneCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ResolvePendingAttention on reply")
	}

	mockSwarms.mu.Lock()
	defer mockSwarms.mu.Unlock()
	if len(mockSwarms.resolved) != 2 {
		t.Fatalf("expected 2 ResolvePendingAttention calls, got %+v", mockSwarms.resolved)
	}
	if mockSwarms.resolved[0].EventID != "accord-deadlock-slate_s1-9" || mockSwarms.resolved[0].Answer != "" || !mockSwarms.resolved[0].Allow {
		t.Fatalf("unexpected dismiss call: %+v", mockSwarms.resolved[0])
	}
	if mockSwarms.resolved[1].EventID != "rework-exhausted-t1-g3-12" || !strings.Contains(mockSwarms.resolved[1].Answer, "Accept partial deliverable") || !mockSwarms.resolved[1].Allow {
		t.Fatalf("unexpected guidance call: %+v", mockSwarms.resolved[1])
	}
}
