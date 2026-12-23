package main

import (
	"context"
	"errors"
	"testing"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// Stop at the first port call so tests control exactly when a pass completes.
type blockingReviewPort struct {
	evnectere.ReviewPort
	calls chan chan struct{}
}

func (p *blockingReviewPort) ReviewCapabilities(ctx context.Context) (evnectere.ReviewPortCapabilities, error) {
	release := make(chan struct{})
	select {
	case p.calls <- release:
		select {
		case <-release:
			return evnectere.ReviewPortCapabilities{}, errors.New("not found")
		case <-ctx.Done():
		}
	case <-ctx.Done():
	}
	return evnectere.ReviewPortCapabilities{}, ctx.Err()
}

func TestEventumLoopCoalescesAndStops(t *testing.T) {
	port := &blockingReviewPort{calls: make(chan chan struct{})}
	r, err := newEventumReviewReconciler(eventumReviewConfig{DataDir: t.TempDir(), Port: port, SweepInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Stop()
	waitCall := func() chan struct{} {
		t.Helper()
		select {
		case release := <-port.calls:
			return release
		case <-time.After(3 * time.Second):
			t.Fatal("no prompt review pass")
			return nil
		}
	}
	r.NotifySwarm("swm-test")
	r.Start()
	r.Start()
	first := waitCall()
	for range 100 {
		r.NotifySwarm(" swm-test ")
	}
	r.mu.Lock()
	queued := len(r.pending)
	r.mu.Unlock()
	if queued != 1 {
		t.Fatalf("queued %d swarms, want one", queued)
	}
	close(first)
	waitCall() // Leave the follow-up blocked; Stop must cancel it and join.
	stopped := make(chan struct{})
	go func() { r.Stop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("Stop did not cancel the in-flight review")
	}
	r.NotifySwarm("late")
	r.Start()
	if len(r.pending) != 0 {
		t.Fatal("notification accepted after Stop")
	}
}

func TestEventumLoopPeriodicSweep(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	r, err := newEventumReviewReconciler(eventumReviewConfig{DataDir: dir, Port: &blockingReviewPort{}, SweepInterval: 10 * time.Millisecond, SwarmMgr: mgr})
	if err != nil {
		t.Fatal(err)
	}
	r.lastLoggedAttention["inactive"] = 1
	r.Start()
	defer r.Stop()
	deadline := time.Now().Add(3 * time.Second)
	for {
		r.lastAttMu.Lock()
		_, present := r.lastLoggedAttention["inactive"]
		r.lastAttMu.Unlock()
		if !present {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("inactive swarm was never swept")
		}
		time.Sleep(time.Millisecond)
	}
}
