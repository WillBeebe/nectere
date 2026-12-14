package recheck

import (
	"context"
	"errors"
	"slices"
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
