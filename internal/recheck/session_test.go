package recheck

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/vestigium"
)

func TestSessionRetriesOnlyChangedInputs(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	g := vestigium.New()
	addClaim(t, g, now, "source", nil, now.Add(24*time.Hour))
	addClaim(t, g, now, "build", []string{"source"}, now.Add(time.Minute))
	addClaim(t, g, now, "independent", nil, now.Add(2*time.Minute))
	path := saveTestGraph(t, g)
	bindings := map[string]Binding{"build": {TTL: "1h"}, "independent": {TTL: "1h"}}
	var calls []string
	execute := func(_ context.Context, id string, _ Binding) (Receipt, error) {
		calls = append(calls, id)
		if len(calls) == 1 {
			return Receipt{RunID: "failed-run"}, errors.New("model failed")
		}
		return Receipt{RunID: "success", Digest: testDigest("success")}, nil
	}
	var s Session
	pass := func(unresolved bool) Report {
		t.Helper()
		r, err := s.Run(t.Context(), path, bindings, execute, func() time.Time { return now })
		if errors.Is(err, ErrUnresolvedWork) != unresolved || (!unresolved && err != nil) {
			t.Fatalf("pass error %v, %+v", err, r)
		}
		return r
	}
	pass(false)
	now = now.Add(time.Minute)
	pass(true)
	now = now.Add(time.Minute)
	pass(true)
	if got := findItem(t, pass(true), "build"); got.Status != StatusFailed || got.RunID != "failed-run" {
		t.Fatalf("lost failure: %+v", got)
	}
	if !slices.Equal(calls, []string{"build", "independent"}) {
		t.Fatalf("retried unchanged failure: %q", calls)
	}
	if err := vestigium.Update(path, func(g *vestigium.Graph) error {
		digest := testDigest("changed")
		_, err := g.Revise(vestigium.ClaimRevision{ID: "source", EvidenceSHA256: &digest}, now)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	pass(false)
	pass(false)
	if !slices.Equal(calls, []string{"build", "independent", "build"}) {
		t.Fatalf("unexpected dispatches: %q", calls)
	}
}

func TestSessionBoundedConcurrencyAndJoin(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	runAt := base.Add(2 * time.Hour)
	g := vestigium.New()
	var rootIDs []string
	bindings := make(map[string]Binding)
	for i := range 6 {
		id := fmt.Sprintf("root_%d", i)
		rootIDs = append(rootIDs, id)
		addClaim(t, g, base, id, nil, base.Add(30*time.Minute))
		bindings[id] = Binding{PipelineID: "p", Node: "n", TTL: "2h"}
	}
	addClaim(t, g, base, "join", rootIDs, runAt.Add(3*time.Hour))
	bindings["join"] = Binding{PipelineID: "p", Node: "n", TTL: "2h"}
	path := saveTestGraph(t, g)

	const limit = 3
	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	entered := make(chan struct{}, 6)
	release := make(chan struct{})
	var releaseOnce sync.Once
	var orderMu sync.Mutex
	var order []string

	execute := func(ctx context.Context, id string, _ Binding) (Receipt, error) {
		if id != "join" {
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			entered <- struct{}{}
			if cur >= limit {
				releaseOnce.Do(func() { close(release) })
			}
			select {
			case <-release:
			case <-time.After(2 * time.Second):
			case <-ctx.Done():
				inFlight.Add(-1)
				return Receipt{}, ctx.Err()
			}
			inFlight.Add(-1)
		}
		orderMu.Lock()
		order = append(order, id)
		orderMu.Unlock()
		return Receipt{RunID: "run-" + id, Digest: testDigest("ok:" + id)}, nil
	}

	s := Session{Concurrency: limit}
	rep, err := s.Run(t.Context(), path, bindings, execute, func() time.Time { return runAt })
	if err != nil {
		t.Fatalf("Session.Run: %v (%+v)", err, rep)
	}
	if len(rep.Items) != 7 {
		t.Fatalf("items = %d, want 7", len(rep.Items))
	}
	if got := maxInFlight.Load(); got < 2 || got > limit {
		t.Fatalf("maxInFlight = %d, want in [2, %d]", got, limit)
	}
	if len(order) != 7 || order[len(order)-1] != "join" {
		t.Fatalf("expected join last after all roots refreshed, order = %v", order)
	}
}

func TestSessionTransientFailureBackoffDoesNotWedgeIndependent(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	g := vestigium.New()
	addClaim(t, g, now.Add(-2*time.Hour), "flaky", nil, now.Add(-time.Minute))
	addClaim(t, g, now.Add(-2*time.Hour), "healthy_a", nil, now.Add(-time.Minute))
	addClaim(t, g, now.Add(-2*time.Hour), "healthy_b", nil, now.Add(4*time.Second))
	path := saveTestGraph(t, g)
	bindings := map[string]Binding{
		"flaky":     {TTL: "1h"},
		"healthy_a": {TTL: "1h"},
		"healthy_b": {TTL: "1h"},
	}

	var mu sync.Mutex
	counts := map[string]int{}
	execute := func(_ context.Context, id string, _ Binding) (Receipt, error) {
		mu.Lock()
		counts[id]++
		attempt := counts[id]
		mu.Unlock()
		if id == "flaky" && attempt <= 2 {
			return Receipt{RunID: fmt.Sprintf("fail-%d", attempt)}, errors.New("transient error")
		}
		return Receipt{RunID: "ok-" + id, Digest: testDigest("ok:" + id)}, nil
	}

	s := Session{
		Concurrency: DefaultConcurrency,
		BackoffBase: 10 * time.Second,
		BackoffMax:  30 * time.Second,
	}
	clock := func() time.Time { return now }

	// Pass 1 (t=0): flaky fails (nextRetry = t+10s), healthy_a still refreshes in same pass.
	rep, err := s.Run(t.Context(), path, bindings, execute, clock)
	if !errors.Is(err, ErrUnresolvedWork) {
		t.Fatalf("pass 1 err = %v, want ErrUnresolvedWork", err)
	}
	if got := findItem(t, rep, "healthy_a"); got.Status != StatusRefreshed {
		t.Fatalf("healthy_a wedged by flaky: %+v", got)
	}
	if got := findItem(t, rep, "flaky"); got.Status != StatusFailed || got.NextRetryAt == "" {
		t.Fatalf("flaky pass 1 = %+v", got)
	}

	// Pass 2 (t+5s): flaky is in cooldown; newly expired healthy_b refreshes without retrying flaky.
	now = now.Add(5 * time.Second)
	rep, err = s.Run(t.Context(), path, bindings, execute, clock)
	if !errors.Is(err, ErrUnresolvedWork) {
		t.Fatalf("pass 2 err = %v, want ErrUnresolvedWork", err)
	}
	if got := findItem(t, rep, "healthy_b"); got.Status != StatusRefreshed {
		t.Fatalf("healthy_b wedged during flaky backoff: %+v", got)
	}
	if counts["flaky"] != 1 {
		t.Fatalf("flaky retried early during backoff: count=%d", counts["flaky"])
	}

	// Pass 3 (t+10s): first backoff (10s) elapsed -> attempt 2 fails -> next backoff doubles to 20s (t+30s).
	now = now.Add(5 * time.Second)
	rep, err = s.Run(t.Context(), path, bindings, execute, clock)
	if !errors.Is(err, ErrUnresolvedWork) || counts["flaky"] != 2 {
		t.Fatalf("pass 3 err=%v count=%d rep=%+v", err, counts["flaky"], rep)
	}

	// Pass 4 (t+25s): still within 20s exponential backoff -> no retry.
	now = now.Add(15 * time.Second)
	_, err = s.Run(t.Context(), path, bindings, execute, clock)
	if !errors.Is(err, ErrUnresolvedWork) || counts["flaky"] != 2 {
		t.Fatalf("pass 4 retried before exponential 20s backoff: err=%v count=%d", err, counts["flaky"])
	}

	// Pass 5 (t+30s): 20s backoff elapsed -> attempt 3 succeeds and clears unresolved work.
	now = now.Add(5 * time.Second)
	rep, err = s.Run(t.Context(), path, bindings, execute, clock)
	if err != nil {
		t.Fatalf("pass 5 err = %v, want nil (%+v)", err, rep)
	}
	if got := findItem(t, rep, "flaky"); got.Status != StatusRefreshed || counts["flaky"] != 3 {
		t.Fatalf("flaky did not recover after backoff: %+v count=%d", got, counts["flaky"])
	}
}
