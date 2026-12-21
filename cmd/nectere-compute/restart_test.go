package main

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/exchange"
)

// Exercise the actual requester checkpoint and the provider's on-disk
// SQLite ledger across independent failures at each end of a job.
func TestResumeAcrossProviderRestarts(t *testing.T) {
	f := newTestFixture(t)
	checkpoint := filepath.Join(f.root, "request.json")
	job := f.makeJob(nil)
	restart := func() {
		t.Helper()
		if err := f.ledger.Close(); err != nil {
			t.Fatal(err)
		}
		l, err := compute.OpenLedger(compute.LedgerConfig{
			Path:    filepath.Join(f.provider.Dir, "provider.sqlite"),
			Machine: f.provider.Machine, Key: f.provGrant, Now: f.now,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = l.Close() })
		if err := l.Ready(t.Context()); err != nil {
			t.Fatal(err)
		}
		f.ledger = l
	}
	lost := errors.New("lost response after commit")
	offers, starts := 0, 0
	var fence int64
	var receipt []byte
	call := func(ctx context.Context, _ string, cmd exchange.Command) (exchange.Response, error) {
		var decision compute.Decision
		var err error
		switch cmd.Op {
		case "offer":
			offers++
			return exchange.Response{Offer: &job}, nil
		case "reserve":
			decision, err = f.ledger.Reserve(ctx, f.bindRequest(*cmd.Job))
			if err != nil {
				return exchange.Response{}, err
			}
			if fence == 0 {
				if decision.State != compute.Granted || decision.Fence < 1 {
					t.Fatalf("grant failed: %s", decision.Reason)
				}
				fence = decision.Fence
				return exchange.Response{}, lost
			}
			if decision.Fence != fence {
				t.Fatal("grant changed during restart")
			}
			if receipt != nil && !bytes.Equal(receipt, decision.Signature) {
				t.Fatal("release changed during restart")
			}
		case "start":
			starts++
			decision, err = f.ledger.Begin(ctx, cmd.ID, cmd.Fence)
		case "status":
			decision, err = f.ledger.Finish(ctx, cmd.ID, fence, f.buildEvidence(job), "")
			if err != nil {
				return exchange.Response{}, err
			}
			receipt = decision.Signature
			return exchange.Response{}, lost
		default:
			t.Fatalf("unexpected operation %s", cmd.Op)
		}
		return exchange.Response{Decision: &decision}, err
	}
	var output bytes.Buffer
	run := func() error { return runRecoverable(t.Context(), f.requester, checkpoint, f.opts(call), &output) }
	for _, step := range []string{"grant", "release"} {
		if err := run(); !errors.Is(err, lost) || output.Len() != 0 {
			t.Fatalf("dropped %s response: %v, output %q", step, err, output.String())
		}
		restart()
		q, err := f.ledger.Quote(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if step == "grant" && (q.FreeCPU != 0 || q.FreeMemory != 0) {
			t.Fatal("lost hold after restart")
		}
		if step == "release" && (q.FreeCPU != 1000 || q.FreeMemory != 1024) {
			t.Fatal("release lost after restart")
		}
	}
	if err := run(); err != nil {
		t.Fatal(err)
	}
	assertAgentReport(t, output.Bytes(), job)
	if offers != 1 || starts != 1 {
		t.Fatalf("offers=%d starts=%d", offers, starts)
	}
}
