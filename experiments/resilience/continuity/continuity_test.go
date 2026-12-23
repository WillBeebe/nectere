package continuity

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/bridge"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/fari"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/modeldir"
	"github.com/WillBeebe/nexum/v3/nex"
)

func testBaseClock() *ManualClock {
	return NewManualClock(time.Date(2026, 12, 23, 15, 0, 0, 0, time.UTC))
}

func assertContainsFact(t *testing.T, resp bridge.RecallResponse, factID, wantSubstr string) {
	t.Helper()
	for _, h := range resp.Result.Hits {
		if h.ID == factID {
			if wantSubstr != "" && h.Text != wantSubstr {
				t.Fatalf("fact %s text = %q, want %q", factID, h.Text, wantSubstr)
			}
			return
		}
	}
	t.Fatalf("expected fact %s in recall hits %+v", factID, resp.Result.Hits)
}

func assertAbsentFact(t *testing.T, resp bridge.RecallResponse, factID string) {
	t.Helper()
	for _, h := range resp.Result.Hits {
		if h.ID == factID {
			t.Fatalf("withdrawn/rolled-back fact %s unexpectedly present in hits: %+v", factID, resp.Result.Hits)
		}
	}
}

func TestFullGenerationalReplacementAndColdReaderProofs(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	clk := testBaseClock()
	c, err := NewCluster(ClusterConfig{
		ClusterID:       "swm-continuity-test",
		Scope:           "org/resilience/continuity",
		ManualClock:     clk,
		InitialWorkers:  3,
		InitialReplicas: 2,
		WorkerRooms: map[string][]string{
			"worker-1": {"alpha"},
			"worker-2": {"beta"},
			// worker-3 gets all rooms by omission
		},
		BeforeHandoffCutoverHook: func(_ context.Context, _ Tier) {
			clk.Advance(25 * time.Millisecond)
		},
	})
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer c.Close()

	nc1 := c.ActiveNectereCoordinator()
	mc1 := c.ActiveMemoriaCoordinator()
	w1 := c.ActiveWorkers()
	r1 := c.ActiveReplicas()
	if len(w1) != 3 || len(r1) != 2 {
		t.Fatalf("unexpected initial counts workers=%d replicas=%d", len(w1), len(r1))
	}

	// Commit facts under Gen 1.
	if _, err := nc1.CommitFact(ctx, "fact-keep-1", "alpha", "quorum consensus checkpoint verified"); err != nil {
		t.Fatalf("CommitFact fact-keep-1: %v", err)
	}
	if _, err := nc1.CommitFact(ctx, "fact-keep-2", "beta", "model card digest pinned"); err != nil {
		t.Fatalf("CommitFact fact-keep-2: %v", err)
	}
	if _, err := nc1.CommitFact(ctx, "fact-retract-1", "alpha", "ephemeral unverified rumor"); err != nil {
		t.Fatalf("CommitFact fact-retract-1: %v", err)
	}
	if _, err := nc1.CommitFact(ctx, "fact-retract-only", "temp-room", "temporary room secret"); err != nil {
		t.Fatalf("CommitFact fact-retract-only: %v", err)
	}

	// Verify Gen-1 worker recall works with attested model receipts.
	respGen1, err := w1[0].Recall(ctx, memread.Query{Question: "all", Rooms: []string{"alpha"}, Limit: 8})
	if err != nil {
		t.Fatalf("Gen-1 worker recall: %v", err)
	}
	assertContainsFact(t, respGen1, "fact-keep-1", "quorum consensus checkpoint verified")
	assertContainsFact(t, respGen1, "fact-retract-1", "ephemeral unverified rumor")

	// Permanently retract two facts in Gen 1.
	if _, err := nc1.WithdrawFact(ctx, "fact-retract-1", "retracted-rumor"); err != nil {
		t.Fatalf("WithdrawFact fact-retract-1: %v", err)
	}
	if _, err := nc1.WithdrawFact(ctx, "fact-retract-only", "retracted-room"); err != nil {
		t.Fatalf("WithdrawFact fact-retract-only: %v", err)
	}

	// Attempting to re-commit a withdrawn fact must fail closed.
	if _, err := nc1.CommitFact(ctx, "fact-retract-1", "alpha", "resurrected"); !errors.Is(err, ErrFactWithdrawn) {
		t.Fatalf("expected ErrFactWithdrawn on re-commit, got %v", err)
	}

	// 100% rolling generational replacement from Gen 1 -> Gen 2.
	rep2, err := c.RolloutGeneration(ctx, 2)
	if err != nil {
		t.Fatalf("RolloutGeneration(2): %v", err)
	}
	if rep2.Gen1Remaining != 0 || c.Gen1Remaining() != 0 {
		t.Fatalf("expected Gen-1 remaining == 0 across all tiers, got %d", c.Gen1Remaining())
	}

	// Verify exact per-tier population counts at Gen 1 (all retired) and Gen 2 (all active).
	pop := c.Population()
	wantActiveG2 := map[Tier]uint64{
		TierWorker:             3,
		TierNectereCoordinator: 1,
		TierMemoriaCoordinator: 1,
		TierReplica:            2,
	}
	seenG2 := make(map[Tier]bool)
	for _, p := range pop {
		if p.Generation == 1 {
			if p.Active != 0 || p.Draining != 0 || p.Retired != wantActiveG2[p.Tier] {
				t.Fatalf("Gen-1 tier %s unexpected counts: %+v", p.Tier, p)
			}
		}
		if p.Generation == 2 {
			seenG2[p.Tier] = true
			if p.Active != wantActiveG2[p.Tier] || p.Draining != 0 || p.Retired != 0 {
				t.Fatalf("Gen-2 tier %s unexpected counts: %+v", p.Tier, p)
			}
		}
	}
	for _, tier := range AllTiers() {
		if !seenG2[tier] {
			t.Fatalf("missing Gen-2 tier %s in population: %+v", tier, pop)
		}
	}

	// Commit an additional fact under Gen 2, then execute a second rollout Gen 2 -> Gen 3.
	nc2 := c.ActiveNectereCoordinator()
	if nc2.ID() == nc1.ID() || c.ActiveMemoriaCoordinator().ID() == mc1.ID() {
		t.Fatalf("coordinators were not replaced")
	}
	if _, err := nc2.CommitFact(ctx, "fact-keep-gen2", "beta", "post replacement continuity fact"); err != nil {
		t.Fatalf("Gen-2 CommitFact: %v", err)
	}
	rep3, err := c.RolloutGeneration(ctx, 3)
	if err != nil {
		t.Fatalf("RolloutGeneration(3): %v", err)
	}
	if rep3.Gen1Remaining != 0 || c.RemainingBelow(3) != 0 {
		t.Fatalf("expected 0 instances remaining below Gen 3, got gen1=%d below3=%d", rep3.Gen1Remaining, c.RemainingBelow(3))
	}

	// Brand-new ColdReader proofs across all three backing sources post-replacement.
	sources := []struct {
		name string
		src  ColdReaderSource
	}{
		{"live-coordinator", ColdSourceLiveCoordinator},
		{"live-replica", ColdSourceLiveReplica},
		{"archive-replay", ColdSourceArchiveReplay},
	}

	for _, sc := range sources {
		t.Run(sc.name, func(t *testing.T) {
			cr, err := c.NewColdReader(ctx, ColdReaderConfig{
				ReaderID: "cold-" + sc.name,
				Source:   sc.src,
			})
			if err != nil {
				t.Fatalf("NewColdReader(%s): %v", sc.name, err)
			}
			defer cr.Close()

			if cr.ObservedGeneration() != 3 {
				t.Fatalf("ObservedGeneration = %d, want 3", cr.ObservedGeneration())
			}
			if !slices.Equal(cr.Rooms(), []string{"alpha", "beta"}) {
				t.Fatalf("ColdReader rooms = %v, want [alpha beta] (temp-room must be absent)", cr.Rooms())
			}
			if !slices.Equal(cr.ActiveFactIDs(), []string{"fact-keep-1", "fact-keep-2", "fact-keep-gen2"}) {
				t.Fatalf("ActiveFactIDs = %v", cr.ActiveFactIDs())
			}
			if !slices.Equal(cr.WithdrawnFactIDs(), []string{"fact-retract-1", "fact-retract-only"}) {
				t.Fatalf("WithdrawnFactIDs = %v", cr.WithdrawnFactIDs())
			}

			qAlpha := memread.Query{Question: "all", Rooms: []string{"alpha"}, Limit: 16}
			rAlpha, err := cr.Recall(ctx, qAlpha)
			if err != nil {
				t.Fatalf("ColdReader alpha Recall: %v", err)
			}
			assertContainsFact(t, rAlpha, "fact-keep-1", "quorum consensus checkpoint verified")
			assertAbsentFact(t, rAlpha, "fact-retract-1")
			if rAlpha.ModelReply == nil || rAlpha.ReceiptDigest == "" {
				t.Fatalf("expected attested model reply and receipt on cold reader recall")
			}
			inv := bridge.BuildModelInvocation("org/resilience/continuity", qAlpha, rAlpha.Result.Hits, rAlpha.ModelReply.ModelID)
			if err := modeldir.VerifyReplyDigests(inv, *rAlpha.ModelReply); err != nil {
				t.Fatalf("VerifyReplyDigests: %v", err)
			}

			rBeta, err := cr.Recall(ctx, memread.Query{Question: "all", Rooms: []string{"beta"}, Limit: 16})
			if err != nil {
				t.Fatalf("ColdReader beta Recall: %v", err)
			}
			assertContainsFact(t, rBeta, "fact-keep-2", "model card digest pinned")
			assertContainsFact(t, rBeta, "fact-keep-gen2", "post replacement continuity fact")

			// Withdrawn-only room query must fail closed.
			if _, err := cr.Recall(ctx, memread.Query{Question: "all", Rooms: []string{"temp-room"}, Limit: 4}); !errors.Is(err, bridge.ErrScopeMismatch) {
				t.Fatalf("expected ErrScopeMismatch for withdrawn room temp-room, got %v", err)
			}
		})
	}

	// Verify modeldir AuditedInvoker ledger on active Gen-3 Nectere coordinator.
	nc3 := c.ActiveNectereCoordinator()
	if err := c.VerifyInvariants(); err != nil {
		t.Fatalf("VerifyInvariants: %v", err)
	}
	if nc3.AuditedModel() != nil {
		if err := nc3.AuditedModel().VerifyLedger(); err != nil {
			t.Fatalf("AuditedModel.VerifyLedger: %v", err)
		}
	}
}

func TestTamperEvidentGenerationLedger(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	clk := testBaseClock()
	c, err := NewCluster(ClusterConfig{
		ManualClock:     clk,
		InitialWorkers:  2,
		InitialReplicas: 2,
		SeedFacts:       []SeedFact{{ID: "f1", Room: "alpha", Text: "seed fact"}},
	})
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer c.Close()

	clk.Advance(10 * time.Millisecond)
	if _, err := c.RolloutGeneration(ctx, 2); err != nil {
		t.Fatalf("RolloutGeneration: %v", err)
	}

	signerPub := c.Ledger().SignerPublic()
	if err := c.Ledger().Verify(signerPub); err != nil {
		t.Fatalf("Verify clean ledger: %v", err)
	}

	entries := c.Ledger().Entries()
	if len(entries) < 10 {
		t.Fatalf("expected >= 10 ledger entries, got %d", len(entries))
	}

	// Verify active, draining, and retired counts were explicitly recorded per tier.
	sawActive := make(map[Tier]bool)
	sawDraining := make(map[Tier]bool)
	sawRetired := make(map[Tier]bool)
	for _, e := range entries {
		for _, p := range e.Population {
			if p.Active > 0 {
				sawActive[p.Tier] = true
			}
			if p.Draining > 0 {
				sawDraining[p.Tier] = true
			}
			if p.Retired > 0 {
				sawRetired[p.Tier] = true
			}
		}
	}
	for _, tier := range AllTiers() {
		if !sawActive[tier] || !sawDraining[tier] || !sawRetired[tier] {
			t.Fatalf("ledger missing lifecycle state for tier %s: active=%v draining=%v retired=%v",
				tier, sawActive[tier], sawDraining[tier], sawRetired[tier])
		}
	}

	// 1. Wrong or empty expected signer fails.
	if err := VerifyLedgerEntries(entries, nex.Public{}); !errors.Is(err, ErrLedgerTampered) {
		t.Fatalf("empty signer: want ErrLedgerTampered, got %v", err)
	}
	otherID, _ := nex.NewIdentity()
	otherPub, _ := otherID.Public()
	if err := VerifyLedgerEntries(entries, otherPub); !errors.Is(err, ErrLedgerTampered) {
		t.Fatalf("wrong signer: want ErrLedgerTampered, got %v", err)
	}

	// 2. Mutated population count fails.
	tamperPop := make([]LedgerEntry, len(entries))
	for i, e := range entries {
		tamperPop[i] = e.Clone()
	}
	tamperPop[len(tamperPop)-1].Population[0].Active++
	if err := VerifyLedgerEntries(tamperPop, signerPub); !errors.Is(err, ErrLedgerTampered) {
		t.Fatalf("tampered population: want ErrLedgerTampered, got %v", err)
	}

	// 3. Mutated state/details fails.
	tamperState := make([]LedgerEntry, len(entries))
	for i, e := range entries {
		tamperState[i] = e.Clone()
	}
	tamperState[0].Details = "forged"
	if err := VerifyLedgerEntries(tamperState, signerPub); !errors.Is(err, ErrLedgerTampered) {
		t.Fatalf("tampered details: want ErrLedgerTampered, got %v", err)
	}

	// 4. Forged signature fails.
	tamperSig := make([]LedgerEntry, len(entries))
	for i, e := range entries {
		tamperSig[i] = e.Clone()
	}
	tamperSig[1].Signature[0] ^= 0xff
	if err := VerifyLedgerEntries(tamperSig, signerPub); !errors.Is(err, ErrLedgerTampered) {
		t.Fatalf("tampered signature: want ErrLedgerTampered, got %v", err)
	}

	// 5. Truncation / missing middle entry fails.
	truncated := append([]LedgerEntry{entries[0].Clone()}, entries[2].Clone())
	if err := VerifyLedgerEntries(truncated, signerPub); !errors.Is(err, ErrLedgerTampered) {
		t.Fatalf("truncated ledger: want ErrLedgerTampered, got %v", err)
	}

	// 6. Resurrecting a retired instance even in a properly signed ledger fails closed.
	evilSigner, _ := nex.NewIdentity()
	evilLedger, _ := NewGenerationLedger(evilSigner)
	_, err = evilLedger.Append(LedgerEntry{
		Timestamp:  clk.Now(),
		Generation: 1,
		Epoch:      1,
		EventKind:  EventInstanceRegistered,
		Tier:       TierWorker,
		InstanceID: "w-1",
		NewState:   StateActive,
	})
	if err != nil {
		t.Fatalf("Append register: %v", err)
	}
	_, err = evilLedger.Append(LedgerEntry{
		Timestamp:  clk.Now(),
		Generation: 1,
		Epoch:      1,
		EventKind:  EventInstanceRetired,
		Tier:       TierWorker,
		InstanceID: "w-1",
		PrevState:  StateActive,
		NewState:   StateRetired,
	})
	if err != nil {
		t.Fatalf("Append retire: %v", err)
	}
	if _, err := evilLedger.Append(LedgerEntry{
		Timestamp:  clk.Now(),
		Generation: 1,
		Epoch:      2,
		EventKind:  EventInstanceRegistered,
		Tier:       TierWorker,
		InstanceID: "w-1",
		NewState:   StateActive,
	}); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("expected ErrInvalidTransition on retired instance resurrection, got %v", err)
	}
}

func TestControlledWriteSuspensionBoundedDrainAndZeroSplitBrain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Part A: Clean bounded drain with concurrent write rejections during suspension.
	clk := testBaseClock()
	inflightEntered := make(chan struct{})
	releaseInflight := make(chan struct{})
	var hookOnce sync.Once

	var rejectedErrs []error
	var c *Cluster
	var err error
	c, err = NewCluster(ClusterConfig{
		ManualClock:     clk,
		InitialWorkers:  2,
		InitialReplicas: 2,
		DrainTimeout:    500 * time.Millisecond,
		SeedFacts:       []SeedFact{{ID: "f-init", Room: "alpha", Text: "initial committed fact"}},
		BeforeCommitHook: func(_ context.Context, op, factID string) {
			if op == "commit" && factID == "f-inflight" {
				hookOnce.Do(func() {
					close(inflightEntered)
					<-releaseInflight
				})
			}
		},
		BeforeHandoffCutoverHook: func(hCtx context.Context, tier Tier) {
			if tier == TierMemoriaCoordinator {
				// Advance deterministic clock during cutover and confirm new writes fail closed.
				clk.Advance(250 * time.Millisecond)
				_, err1 := c.ActiveNectereCoordinator().CommitFact(hCtx, "f-blocked-coord", "alpha", "must fail")
				_, err2 := c.ActiveWorkers()[0].ProposeWrite(hCtx, "f-blocked-worker", "alpha", "must fail")
				rejectedErrs = append(rejectedErrs, err1, err2)
			}
		},
	})
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer c.Close()

	nc1 := c.ActiveNectereCoordinator()
	commitDone := make(chan error, 1)
	go func() {
		_, cErr := nc1.CommitFact(ctx, "f-inflight", "alpha", "in-flight pre-suspend write")
		commitDone <- cErr
	}()
	<-inflightEntered

	handoffDone := make(chan error, 1)
	go func() {
		_, hErr := c.ReplaceMemoriaCoordinator(ctx, 2)
		handoffDone <- hErr
	}()

	// Wait until controlled write suspension is active before advancing clock & rejecting writes.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if c.Metrics().CurrentlySuspended {
			break
		}
		time.Sleep(1 * time.Millisecond)
	}
	if !c.Metrics().CurrentlySuspended {
		t.Fatalf("expected cluster to enter controlled write suspension")
	}

	clk.Advance(150 * time.Millisecond)
	if _, err := nc1.CommitFact(ctx, "f-during-drain", "alpha", "blocked during drain"); !errors.Is(err, ErrWritesSuspended) {
		t.Fatalf("expected ErrWritesSuspended during drain, got %v", err)
	}

	// Release pre-admitted in-flight write; bounded drain completes within 500ms limit.
	close(releaseInflight)
	if err := <-commitDone; err != nil {
		t.Fatalf("pre-admitted in-flight write failed: %v", err)
	}
	if err := <-handoffDone; err != nil {
		t.Fatalf("ReplaceMemoriaCoordinator failed: %v", err)
	}

	if len(rejectedErrs) != 2 || !errors.Is(rejectedErrs[0], ErrWritesSuspended) || !errors.Is(rejectedErrs[1], ErrWritesSuspended) {
		t.Fatalf("expected ErrWritesSuspended during cutover hook, got %v", rejectedErrs)
	}

	m := c.Metrics()
	if m.WriteSuspensionCount != 1 {
		t.Fatalf("WriteSuspensionCount = %d, want 1", m.WriteSuspensionCount)
	}
	if m.TotalDrainDuration != 150*time.Millisecond {
		t.Fatalf("TotalDrainDuration = %v, want 150ms", m.TotalDrainDuration)
	}
	if m.TotalWriteUnavailable != 400*time.Millisecond {
		t.Fatalf("TotalWriteUnavailable = %v, want 400ms", m.TotalWriteUnavailable)
	}
	if m.RejectedWritesDuringSuspend != 3 {
		t.Fatalf("RejectedWritesDuringSuspend = %d, want 3", m.RejectedWritesDuringSuspend)
	}
	if m.DrainTimeouts != 0 {
		t.Fatalf("DrainTimeouts = %d, want 0", m.DrainTimeouts)
	}
	if err := c.Store().VerifyCommitLog(); err != nil {
		t.Fatalf("VerifyCommitLog: %v", err)
	}

	// Part B: Bounded drain timeout fences stalled writer so zero split-brain is possible.
	clk2 := testBaseClock()
	stalledEntered := make(chan struct{})
	releaseStalled := make(chan struct{})
	c2, err := NewCluster(ClusterConfig{
		ManualClock:     clk2,
		InitialWorkers:  2,
		InitialReplicas: 2,
		DrainTimeout:    200 * time.Millisecond,
		SeedFacts:       []SeedFact{{ID: "f0", Room: "alpha", Text: "seed"}},
		BeforeCommitHook: func(_ context.Context, op, factID string) {
			if op == "commit" && factID == "f-stalled" {
				close(stalledEntered)
				<-releaseStalled
			}
		},
	})
	if err != nil {
		t.Fatalf("NewCluster Part B: %v", err)
	}
	defer c2.Close()

	stalledErrCh := make(chan error, 1)
	go func() {
		_, sErr := c2.ActiveNectereCoordinator().CommitFact(ctx, "f-stalled", "alpha", "should be fenced")
		stalledErrCh <- sErr
	}()
	<-stalledEntered

	toHandoffCh := make(chan error, 1)
	go func() {
		_, hErr := c2.ReplaceMemoriaCoordinator(ctx, 2)
		toHandoffCh <- hErr
	}()

	deadline2 := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline2) {
		if c2.Metrics().CurrentlySuspended {
			break
		}
		time.Sleep(1 * time.Millisecond)
	}
	clk2.Advance(200 * time.Millisecond)

	if err := <-toHandoffCh; !errors.Is(err, ErrDrainTimeout) {
		t.Fatalf("expected ErrDrainTimeout, got %v", err)
	}
	// Now release the stalled writer: it MUST be rejected with ErrStaleOwner because its epoch was fenced.
	close(releaseStalled)
	if err := <-stalledErrCh; !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("expected ErrStaleOwner for fenced stalled writer, got %v", err)
	}
	if m2 := c2.Metrics(); m2.DrainTimeouts != 1 {
		t.Fatalf("DrainTimeouts = %d, want 1", m2.DrainTimeouts)
	}
	if err := c2.Store().VerifyCommitLog(); err != nil {
		t.Fatalf("VerifyCommitLog after drain timeout: %v", err)
	}

	// Part C: Concurrent write/read storm across live RolloutGeneration under -race.
	clk3 := testBaseClock()
	c3, err := NewCluster(ClusterConfig{
		ManualClock:     clk3,
		InitialWorkers:  3,
		InitialReplicas: 2,
		SeedFacts:       []SeedFact{{ID: "f-storm-0", Room: "alpha", Text: "storm seed"}},
	})
	if err != nil {
		t.Fatalf("NewCluster Part C: %v", err)
	}
	defer c3.Close()

	var wg sync.WaitGroup
	var seq atomic.Int64
	stopStorm := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(workerIdx int) {
			defer wg.Done()
			for {
				select {
				case <-stopStorm:
					return
				default:
				}
				n := seq.Add(1)
				nc := c3.ActiveNectereCoordinator()
				if nc != nil {
					_, wErr := nc.CommitFact(ctx, fmt.Sprintf("f-storm-%d-%d", workerIdx, n), "alpha", "concurrent write")
					if wErr != nil && !errors.Is(wErr, ErrStaleOwner) && !errors.Is(wErr, ErrWritesSuspended) && !errors.Is(wErr, fari.ErrSessionClosed) {
						t.Errorf("unexpected concurrent write error: %v", wErr)
					}
				}
				for _, w := range c3.ActiveWorkers() {
					_, rErr := w.Recall(ctx, memread.Query{Question: "all", Rooms: []string{"alpha"}, Limit: 4})
					if rErr != nil && !errors.Is(rErr, ErrStaleOwner) && !errors.Is(rErr, bridge.ErrRunEnded) && !errors.Is(rErr, fari.ErrSessionClosed) {
						t.Errorf("unexpected concurrent recall error: %v", rErr)
					}
				}
				for _, rep := range c3.ActiveReplicas() {
					_, repErr := rep.ServeRead(ctx, memread.Query{Question: "all", Rooms: []string{"alpha"}, Limit: 4})
					if repErr != nil && !errors.Is(repErr, ErrStaleOwner) {
						t.Errorf("unexpected concurrent replica read error: %v", repErr)
					}
				}
			}
		}(i)
	}

	if _, err := c3.RolloutGeneration(ctx, 2); err != nil {
		close(stopStorm)
		wg.Wait()
		t.Fatalf("concurrent RolloutGeneration(2): %v", err)
	}
	close(stopStorm)
	wg.Wait()

	if c3.Gen1Remaining() != 0 {
		t.Fatalf("expected Gen1Remaining == 0 after concurrent rollout, got %d", c3.Gen1Remaining())
	}
	if err := c3.VerifyInvariants(); err != nil {
		t.Fatalf("VerifyInvariants after concurrent rollout: %v", err)
	}
}

func TestStaleOwnerRejectionAcrossAllTiersAndFariFence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	clk := testBaseClock()
	c, err := NewCluster(ClusterConfig{
		ManualClock:     clk,
		InitialWorkers:  2,
		InitialReplicas: 2,
		SeedFacts:       []SeedFact{{ID: "f1", Room: "alpha", Text: "committed fact"}},
	})
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer c.Close()

	oldNC := c.ActiveNectereCoordinator()
	oldMC := c.ActiveMemoriaCoordinator()
	oldWorkers := c.ActiveWorkers()
	oldReplicas := c.ActiveReplicas()
	savedRawReader := oldWorkers[0].RawReader()
	if savedRawReader == nil {
		t.Fatalf("expected non-nil raw reader for Gen-1 worker")
	}

	if _, err := c.RolloutGeneration(ctx, 2); err != nil {
		t.Fatalf("RolloutGeneration(2): %v", err)
	}

	// Retired Nectere Coordinator stale rejections.
	if _, err := oldNC.CommitFact(ctx, "f-late-nc", "alpha", "late"); !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("retired NectereCoordinator.CommitFact: want ErrStaleOwner, got %v", err)
	}
	if _, err := oldNC.WithdrawFact(ctx, "f1", "late"); !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("retired NectereCoordinator.WithdrawFact: want ErrStaleOwner, got %v", err)
	}
	if _, err := oldNC.Rollback(ctx, 1, "late"); !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("retired NectereCoordinator.Rollback: want ErrStaleOwner, got %v", err)
	}
	if err := oldNC.AttemptLateReply(ctx, "org/resilience/continuity", "late-call", []byte("x")); !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("retired NectereCoordinator.AttemptLateReply: want ErrStaleOwner, got %v", err)
	}
	if _, err := oldNC.IssueWorkerReader(c.ActiveWorkers()[0]); !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("retired NectereCoordinator.IssueWorkerReader: want ErrStaleOwner, got %v", err)
	}

	// Retired Memoria Coordinator stale rejections.
	if _, err := oldMC.SubmitDirectWrite(ctx, "f-late-mc", "alpha", "late"); !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("retired MemoriaCoordinator.SubmitDirectWrite: want ErrStaleOwner, got %v", err)
	}
	if err := oldMC.AttemptLateReply(ctx, "late-mc-reply", []byte("late")); !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("retired MemoriaCoordinator.AttemptLateReply: want ErrStaleOwner, got %v", err)
	}

	// Retired Worker stale rejections.
	if _, err := oldWorkers[0].ProposeWrite(ctx, "f-late-w", "alpha", "late"); !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("retired Worker.ProposeWrite: want ErrStaleOwner, got %v", err)
	}
	if err := oldWorkers[0].AttemptLateReply(ctx, "late-w-reply", []byte("late")); !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("retired Worker.AttemptLateReply: want ErrStaleOwner, got %v", err)
	}
	if _, err := oldWorkers[0].Recall(ctx, memread.Query{Question: "all", Rooms: []string{"alpha"}, Limit: 2}); !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("retired Worker.Recall: want ErrStaleOwner, got %v", err)
	}
	if _, err := savedRawReader.Recall(ctx, memread.Query{Question: "all", Rooms: []string{"alpha"}, Limit: 2}); !errors.Is(err, bridge.ErrRunEnded) {
		t.Fatalf("saved old MemoriaReader.Recall: want ErrRunEnded, got %v", err)
	}

	// Retired Replica stale rejections.
	if err := oldReplicas[0].AttemptLateWrite(ctx, "f-late-rep", "alpha", "late"); !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("retired Replica.AttemptLateWrite: want ErrStaleOwner, got %v", err)
	}
	if err := oldReplicas[0].AttemptLateReply(ctx, "late-rep-reply", []byte("late")); !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("retired Replica.AttemptLateReply: want ErrStaleOwner, got %v", err)
	}
	if _, err := oldReplicas[0].ServeRead(ctx, memread.Query{Question: "all", Rooms: []string{"alpha"}, Limit: 2}); !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("retired Replica.ServeRead: want ErrStaleOwner, got %v", err)
	}
	if err := oldReplicas[0].SyncFrom(c.Store().Snapshot(), c.CurrentEpoch()); !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("retired Replica.SyncFrom: want ErrStaleOwner, got %v", err)
	}
	if _, _, err := oldReplicas[0].ExportArchive(ctx, nil); !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("retired Replica.ExportArchive: want ErrStaleOwner, got %v", err)
	}

	// Fari GenerationFence rejects re-binding the retired Gen-1 control link binding.
	staleBind := fari.ControlBinding{
		Protocol:      fari.Protocol,
		Principal:     oldNC.ID(),
		PeerPrincipal: oldMC.ID(),
		SessionID:     "ctrl-link-1-g1",
		Generation:    1,
		Parent: fari.ParentRef{
			ParentSwarmID:   "continuity-cluster",
			ParentTaskName:  "continuity-ctrl",
			ParentSessionID: "ctrl-link-1-g1",
		},
		Expiry: clk.Now().Add(time.Hour),
		Limits: fari.Limits{
			MaxCalls:      16,
			MaxFrames:     256,
			MaxBytes:      1 << 20,
			MaxTokens:     10000,
			AllowedScopes: []string{"org/resilience/continuity"},
		},
	}
	epA, epB, err := fari.NewVirtualPair("replay-gen1-drill")
	if err != nil {
		t.Fatalf("NewVirtualPair: %v", err)
	}
	defer epA.Close()
	defer epB.Close()
	if _, err := fari.NewSession(epA, fari.RoleInitiator, fari.Config{
		Binding:         staleBind,
		Clock:           clk.Now,
		GenerationFence: c.GenerationFence(),
	}); !errors.Is(err, fari.ErrGenerationFenced) {
		t.Fatalf("expected ErrGenerationFenced re-binding retired Gen-1 link, got %v", err)
	}

	m := c.Metrics()
	if m.StaleCoordinatorRejections == 0 || m.StaleWorkerRejections == 0 || m.StaleReplicaRejections == 0 {
		t.Fatalf("expected stale rejections recorded across all tiers: %+v", m)
	}
	if err := c.VerifyInvariants(); err != nil {
		t.Fatalf("VerifyInvariants: %v", err)
	}
}

func TestRollbackUnderNewGenerationWithoutResurrectingOwnershipOrWithdrawnFacts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	clk := testBaseClock()
	c, err := NewCluster(ClusterConfig{
		ManualClock:     clk,
		InitialWorkers:  2,
		InitialReplicas: 2,
	})
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer c.Close()

	nc1 := c.ActiveNectereCoordinator()
	mc1 := c.ActiveMemoriaCoordinator()
	w1 := c.ActiveWorkers()[0]
	r1 := c.ActiveReplicas()[0]

	if _, err := nc1.CommitFact(ctx, "f-base-keep", "alpha", "durable baseline fact"); err != nil {
		t.Fatalf("Commit f-base-keep: %v", err)
	}
	if _, err := nc1.CommitFact(ctx, "f-base-later-withdrawn", "alpha", "will be withdrawn post-checkpoint"); err != nil {
		t.Fatalf("Commit f-base-later-withdrawn: %v", err)
	}
	if _, err := nc1.CommitFact(ctx, "f-early-withdrawn", "alpha", "early retracted fact"); err != nil {
		t.Fatalf("Commit f-early-withdrawn: %v", err)
	}
	if _, err := nc1.WithdrawFact(ctx, "f-early-withdrawn", "retracted-in-gen1"); err != nil {
		t.Fatalf("Withdraw f-early-withdrawn: %v", err)
	}
	cp1, err := nc1.CreateCheckpoint(ctx, "cp-gen1")
	if err != nil {
		t.Fatalf("CreateCheckpoint: %v", err)
	}

	// Replace 100% of population to Gen 2.
	if _, err := c.RolloutGeneration(ctx, 2); err != nil {
		t.Fatalf("RolloutGeneration(2): %v", err)
	}
	if c.Gen1Remaining() != 0 {
		t.Fatalf("Gen1Remaining = %d, want 0", c.Gen1Remaining())
	}

	nc2 := c.ActiveNectereCoordinator()
	epochBeforeRollback := c.CurrentEpoch()

	// Commit speculative Gen-2 facts and withdraw f-base-later-withdrawn after cp1.
	if _, err := nc2.CommitFact(ctx, "f-spec-1", "beta", "speculative fact 1"); err != nil {
		t.Fatalf("Commit f-spec-1: %v", err)
	}
	if _, err := nc2.CommitFact(ctx, "f-spec-2", "alpha", "speculative fact 2"); err != nil {
		t.Fatalf("Commit f-spec-2: %v", err)
	}
	if _, err := nc2.WithdrawFact(ctx, "f-base-later-withdrawn", "retracted-in-gen2"); err != nil {
		t.Fatalf("Withdraw f-base-later-withdrawn: %v", err)
	}

	// Execute rollback to cp1 under Gen 2.
	rbRec, err := nc2.Rollback(ctx, cp1.LogSeq, "rollback speculative gen-2 batch")
	if err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	if rbRec.Generation != 2 || rbRec.Epoch <= epochBeforeRollback {
		t.Fatalf("rollback must stay in gen 2 and advance epoch: rec=%+v prevEpoch=%d", rbRec, epochBeforeRollback)
	}
	if c.CurrentGeneration() != 2 || c.Gen1Remaining() != 0 {
		t.Fatalf("rollback resurrected old generation: curGen=%d gen1Rem=%d", c.CurrentGeneration(), c.Gen1Remaining())
	}

	// Retired Gen-1 owners remain strictly rejected after rollback.
	if _, err := nc1.CommitFact(ctx, "f-zomb-nc", "alpha", "resurrect"); !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("retired nc1 after rollback: want ErrStaleOwner, got %v", err)
	}
	if _, err := mc1.SubmitDirectWrite(ctx, "f-zomb-mc", "alpha", "resurrect"); !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("retired mc1 after rollback: want ErrStaleOwner, got %v", err)
	}
	if _, err := w1.ProposeWrite(ctx, "f-zomb-w", "alpha", "resurrect"); !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("retired w1 after rollback: want ErrStaleOwner, got %v", err)
	}
	if err := r1.AttemptLateWrite(ctx, "f-zomb-r", "alpha", "resurrect"); !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("retired r1 after rollback: want ErrStaleOwner, got %v", err)
	}

	// Commit new post-rollback fact under Gen 2.
	if _, err := nc2.CommitFact(ctx, "f-post-rollback", "beta", "committed cleanly after rollback"); err != nil {
		t.Fatalf("Commit f-post-rollback: %v", err)
	}

	// Cold reader created post-rollback retains committed non-withdrawn facts,
	// omits rolled-back speculative facts, and keeps BOTH withdrawn facts permanently withdrawn.
	cr, err := c.NewColdReader(ctx, ColdReaderConfig{
		ReaderID: "cold-post-rollback",
		Source:   ColdSourceLiveReplica,
	})
	if err != nil {
		t.Fatalf("NewColdReader: %v", err)
	}
	defer cr.Close()

	if !slices.Equal(cr.ActiveFactIDs(), []string{"f-base-keep", "f-post-rollback"}) {
		t.Fatalf("ActiveFactIDs = %v, want [f-base-keep f-post-rollback]", cr.ActiveFactIDs())
	}
	if !slices.Equal(cr.WithdrawnFactIDs(), []string{"f-base-later-withdrawn", "f-early-withdrawn"}) {
		t.Fatalf("WithdrawnFactIDs = %v", cr.WithdrawnFactIDs())
	}

	rAlpha, err := cr.Recall(ctx, memread.Query{Question: "all", Rooms: []string{"alpha"}, Limit: 16})
	if err != nil {
		t.Fatalf("ColdReader alpha Recall: %v", err)
	}
	assertContainsFact(t, rAlpha, "f-base-keep", "durable baseline fact")
	assertAbsentFact(t, rAlpha, "f-early-withdrawn")
	assertAbsentFact(t, rAlpha, "f-base-later-withdrawn")
	assertAbsentFact(t, rAlpha, "f-spec-2")

	rBeta, err := cr.Recall(ctx, memread.Query{Question: "all", Rooms: []string{"beta"}, Limit: 16})
	if err != nil {
		t.Fatalf("ColdReader beta Recall: %v", err)
	}
	assertContainsFact(t, rBeta, "f-post-rollback", "committed cleanly after rollback")
	assertAbsentFact(t, rBeta, "f-spec-1")

	if m := c.Metrics(); m.RollbackCount != 1 {
		t.Fatalf("RollbackCount = %d, want 1", m.RollbackCount)
	}
	if err := c.VerifyInvariants(); err != nil {
		t.Fatalf("VerifyInvariants: %v", err)
	}
}

func TestDeterministicClockUnavailabilityAccounting(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	clk := testBaseClock()
	cutoverDurations := map[Tier][]time.Duration{
		TierReplica:            {100 * time.Millisecond, 50 * time.Millisecond},
		TierMemoriaCoordinator: {100 * time.Millisecond},
		TierNectereCoordinator: {100 * time.Millisecond},
	}
	callIdx := make(map[Tier]int)

	c, err := NewCluster(ClusterConfig{
		ManualClock:     clk,
		InitialWorkers:  2,
		InitialReplicas: 2,
		SeedFacts:       []SeedFact{{ID: "f1", Room: "alpha", Text: "clock test"}},
		BeforeHandoffCutoverHook: func(_ context.Context, tier Tier) {
			idx := callIdx[tier]
			callIdx[tier]++
			d := cutoverDurations[tier][idx]
			clk.Advance(d)
		},
	})
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer c.Close()

	clk.Advance(1000 * time.Millisecond)
	if _, err := c.ReplaceAllReplicas(ctx, 2); err != nil {
		t.Fatalf("ReplaceAllReplicas: %v", err)
	}
	clk.Advance(2000 * time.Millisecond)
	if _, err := c.ReplaceMemoriaCoordinator(ctx, 2); err != nil {
		t.Fatalf("ReplaceMemoriaCoordinator: %v", err)
	}
	if _, err := c.ReplaceNectereCoordinator(ctx, 2); err != nil {
		t.Fatalf("ReplaceNectereCoordinator: %v", err)
	}
	if _, err := c.ReplaceAllWorkers(ctx, 2); err != nil {
		t.Fatalf("ReplaceAllWorkers: %v", err)
	}
	clk.Advance(650 * time.Millisecond)

	m := c.Metrics()
	if m.TotalObserved != 4000*time.Millisecond {
		t.Fatalf("TotalObserved = %v, want 4s", m.TotalObserved)
	}
	if m.WriteSuspensionCount != 4 {
		t.Fatalf("WriteSuspensionCount = %d, want 4", m.WriteSuspensionCount)
	}
	if m.TotalWriteUnavailable != 350*time.Millisecond {
		t.Fatalf("TotalWriteUnavailable = %v, want 350ms", m.TotalWriteUnavailable)
	}
	if m.MaxWriteUnavailable != 100*time.Millisecond || m.LastWriteUnavailable != 100*time.Millisecond {
		t.Fatalf("unexpected max/last write unavailable: max=%v last=%v", m.MaxWriteUnavailable, m.LastWriteUnavailable)
	}
	if m.TotalReadUnavailable != 0 || m.ReadAvailabilityRatio != 1.0 {
		t.Fatalf("expected 0 read unavailability, got dur=%v ratio=%v", m.TotalReadUnavailable, m.ReadAvailabilityRatio)
	}
	wantWriteRatio := float64(4000-350) / 4000.0
	if diff := m.WriteAvailabilityRatio - wantWriteRatio; diff < -1e-9 || diff > 1e-9 {
		t.Fatalf("WriteAvailabilityRatio = %.6f, want %.6f", m.WriteAvailabilityRatio, wantWriteRatio)
	}
}

func TestSubprocessMemoriaCoordinatorReplacement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	clk := testBaseClock()
	fence := fari.NewGenerationFence()
	scope := "org/resilience/continuity"

	// Gen 1 facts: f-keep + f-retract.
	grantGen1 := memread.Grant{
		Scope:   scope,
		Version: 1,
		Rooms:   []memread.Room{{Name: "alpha", IDs: []string{"f-keep", "f-retract"}}},
	}
	grantGen1JSON, _ := json.Marshal(grantGen1)
	b1 := fari.ControlBinding{
		Protocol:      fari.Protocol,
		Principal:     "nectere-coord",
		PeerPrincipal: "memoria-coord",
		SessionID:     "subproc-gen1",
		Generation:    1,
		Parent: fari.ParentRef{
			ParentSwarmID:   "swm-subproc",
			ParentTaskName:  "n11-continuity",
			ParentSessionID: "subproc-root",
		},
		Expiry: clk.Now().Add(1 * time.Hour),
		Limits: fari.Limits{
			MaxCalls:      64,
			MaxFrames:     1024,
			MaxBytes:      1 << 20,
			MaxTokens:     100000,
			AllowedScopes: []string{scope},
		},
	}

	exePath, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	launchSubproc := func(b fari.ControlBinding, grantJSON []byte) (*exec.Cmd, *fari.Session) {
		bPeerJSON, _ := json.Marshal(b.PeerBinding())
		cmd := exec.CommandContext(ctx, exePath, "-test.run=^TestContinuityHelperSubprocess$")
		cmd.Env = append(os.Environ(),
			"CONTINUITY_HELPER_PEER=1",
			"CONTINUITY_HELPER_NOW="+clk.Now().Format(time.RFC3339Nano),
			"CONTINUITY_HELPER_BINDING="+string(bPeerJSON),
			"CONTINUITY_HELPER_GRANT="+string(grantJSON),
		)
		stdin, err := cmd.StdinPipe()
		if err != nil {
			t.Fatalf("StdinPipe: %v", err)
		}
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatalf("StdoutPipe: %v", err)
		}
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatalf("cmd.Start: %v", err)
		}
		sess, err := fari.Dial(ctx, stdout, stdin, fari.Config{
			Binding:          b,
			Clock:            clk.Now,
			GenerationFence:  fence,
			BootstrapTimeout: 10 * time.Second,
		})
		if err != nil {
			_ = cmd.Process.Kill()
			t.Fatalf("fari.Dial gen %d: %v", b.Generation, err)
		}
		return cmd, sess
	}

	// Gen 1 ephemeral subprocess coordinator.
	cmd1, sess1 := launchSubproc(b1, grantGen1JSON)
	host1, _ := bridge.NewHost("nectere-g1", clk.Now, nil)
	run1, err := host1.OpenMemoriaLive(sess1, []bridge.MemoriaGrant{{Agent: "worker-g1", Rooms: []string{"alpha"}}}, bridge.RunConfig{
		Scope:      scope,
		Binding:    b1,
		GrantRooms: []string{"alpha"},
	})
	if err != nil {
		t.Fatalf("OpenMemoriaLive gen 1: %v", err)
	}
	r1, _ := run1.Reader("worker-g1")
	resp1, err := r1.Recall(ctx, memread.Query{Question: "all", Rooms: []string{"alpha"}, Limit: 8})
	if err != nil {
		t.Fatalf("Gen-1 subprocess Recall: %v", err)
	}
	assertContainsFact(t, resp1, "f-keep", "fact f-keep text")
	assertContainsFact(t, resp1, "f-retract", "fact f-retract text")

	// Drain and retire Gen-1 subprocess cleanly (retires b1 on GenerationFence).
	if err := run1.Finish(ctx); err != nil {
		t.Fatalf("run1.Finish: %v", err)
	}
	if !run1.FinishedAcked() {
		t.Fatalf("expected run1.FinishedAcked() == true")
	}
	_ = sess1.Close()
	if err := cmd1.Wait(); err != nil {
		t.Fatalf("Gen-1 subprocess exit: %v", err)
	}

	// Replaying Gen-1 binding must fail closed on GenerationFence.
	if err := fence.Admit(b1); !errors.Is(err, fari.ErrGenerationFenced) {
		t.Fatalf("expected ErrGenerationFenced after Gen-1 retirement, got %v", err)
	}

	// Gen 2 ephemeral subprocess coordinator with f-retract permanently withdrawn.
	grantGen2 := memread.Grant{
		Scope:   scope,
		Version: 2,
		Rooms:   []memread.Room{{Name: "alpha", IDs: []string{"f-keep"}}},
	}
	grantGen2JSON, _ := json.Marshal(grantGen2)
	b2 := b1.Clone()
	b2.SessionID = "subproc-gen2"
	b2.Generation = 2

	cmd2, sess2 := launchSubproc(b2, grantGen2JSON)
	host2, _ := bridge.NewHost("cold-nectere-g2", clk.Now, nil)
	run2, err := host2.OpenMemoriaLive(sess2, []bridge.MemoriaGrant{{Agent: "cold-reader-g2", Rooms: []string{"alpha"}}}, bridge.RunConfig{
		Scope:      scope,
		Binding:    b2,
		GrantRooms: []string{"alpha"},
	})
	if err != nil {
		t.Fatalf("OpenMemoriaLive gen 2: %v", err)
	}
	coldReader, _ := run2.Reader("cold-reader-g2")
	resp2, err := coldReader.Recall(ctx, memread.Query{Question: "all", Rooms: []string{"alpha"}, Limit: 8})
	if err != nil {
		t.Fatalf("Gen-2 subprocess cold Recall: %v", err)
	}
	assertContainsFact(t, resp2, "f-keep", "fact f-keep text")
	assertAbsentFact(t, resp2, "f-retract")

	if err := run2.Finish(ctx); err != nil {
		t.Fatalf("run2.Finish: %v", err)
	}
	if !run2.FinishedAcked() {
		t.Fatalf("expected run2.FinishedAcked() == true")
	}
	_ = sess2.Close()
	if err := cmd2.Wait(); err != nil {
		t.Fatalf("Gen-2 subprocess exit: %v", err)
	}
}

func TestInFlightWorkerRetirementAndOutOfOrderRollbackInvariants(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Part A: Pre-admitted in-flight write from a worker that is retired before
	// commit MUST fail closed with ErrStaleOwner.
	clk := testBaseClock()
	entered := make(chan struct{})
	release := make(chan struct{})
	var hookOnce sync.Once
	c, err := NewCluster(ClusterConfig{
		ManualClock:     clk,
		InitialWorkers:  2,
		InitialReplicas: 2,
		SeedFacts:       []SeedFact{{ID: "f-seed", Room: "alpha", Text: "seed"}},
		BeforeCommitHook: func(_ context.Context, op, factID string) {
			if op == "commit" && factID == "f-worker-inflight" {
				hookOnce.Do(func() {
					close(entered)
					<-release
				})
			}
		},
	})
	if err != nil {
		t.Fatalf("NewCluster Part A: %v", err)
	}
	defer c.Close()

	oldW := c.ActiveWorkers()[0]
	oldRep := c.ActiveReplicas()[0]
	writeErrCh := make(chan error, 1)
	go func() {
		_, wErr := oldW.ProposeWrite(ctx, "f-worker-inflight", "alpha", "must fence on retirement")
		writeErrCh <- wErr
	}()
	<-entered

	newW, err := c.ReplaceWorker(ctx, oldW.ID())
	if err != nil {
		close(release)
		t.Fatalf("ReplaceWorker: %v", err)
	}
	if newW.Generation() != 2 || oldW.State() != StateRetired {
		close(release)
		t.Fatalf("unexpected worker states: newGen=%d oldState=%s", newW.Generation(), oldW.State())
	}

	close(release)
	if err := <-writeErrCh; !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("expected ErrStaleOwner for worker retired mid-write, got %v", err)
	}
	snap := c.Store().Snapshot()
	for _, f := range snap.Active {
		if f.ID == "f-worker-inflight" {
			t.Fatalf("retired worker write unexpectedly committed: %+v", f)
		}
	}

	// Verify concurrent retired SyncFrom and AllInstances do not invert locks.
	if _, err := c.ReplaceReplica(ctx, oldRep.ID(), 2); err != nil {
		t.Fatalf("ReplaceReplica: %v", err)
	}
	var lockWG sync.WaitGroup
	for i := 0; i < 4; i++ {
		lockWG.Add(2)
		go func() {
			defer lockWG.Done()
			for j := 0; j < 20; j++ {
				_ = oldRep.SyncFrom(snap, c.CurrentEpoch())
			}
		}()
		go func() {
			defer lockWG.Done()
			for j := 0; j < 20; j++ {
				_ = c.AllInstances()
			}
		}()
	}
	lockWG.Wait()

	// Part B: Out-of-order replacement (NectereCoordinator replaced to Gen 2 while
	// MemoriaCoordinator remains Gen 1) followed by Rollback and CommitFact
	// preserves VerifyInvariants and linearizable single-owner-per-epoch logs.
	clk2 := testBaseClock()
	c2, err := NewCluster(ClusterConfig{
		ManualClock:     clk2,
		InitialWorkers:  2,
		InitialReplicas: 2,
		SeedFacts:       []SeedFact{{ID: "f-base", Room: "alpha", Text: "baseline"}},
	})
	if err != nil {
		t.Fatalf("NewCluster Part B: %v", err)
	}
	defer c2.Close()

	cp, err := c2.ActiveNectereCoordinator().CreateCheckpoint(ctx, "cp-pre-ooo")
	if err != nil {
		t.Fatalf("CreateCheckpoint: %v", err)
	}
	nc2, err := c2.ReplaceNectereCoordinator(ctx, 2)
	if err != nil {
		t.Fatalf("ReplaceNectereCoordinator(2): %v", err)
	}
	if _, err := nc2.CommitFact(ctx, "f-spec-ooo", "alpha", "speculative before rollback"); err != nil {
		t.Fatalf("CommitFact speculative: %v", err)
	}
	if _, err := nc2.Rollback(ctx, cp.LogSeq, "rollback while MC still gen 1"); err != nil {
		t.Fatalf("Rollback under split-gen coords: %v", err)
	}
	if _, err := nc2.CommitFact(ctx, "f-after-ooo-rb", "alpha", "post rollback commit"); err != nil {
		t.Fatalf("CommitFact post-rollback: %v", err)
	}
	if err := c2.VerifyInvariants(); err != nil {
		t.Fatalf("VerifyInvariants after out-of-order rollback: %v", err)
	}
}

// TestContinuityHelperSubprocess serves an isolated ephemeral MemoriaPeer over
// stdin/stdout pipes via fari.Answer when invoked by TestSubprocessMemoriaCoordinatorReplacement.
func TestContinuityHelperSubprocess(t *testing.T) {
	if os.Getenv("CONTINUITY_HELPER_PEER") != "1" {
		return
	}
	now, err := time.Parse(time.RFC3339Nano, os.Getenv("CONTINUITY_HELPER_NOW"))
	if err != nil {
		t.Fatalf("parse CONTINUITY_HELPER_NOW: %v", err)
	}
	var binding fari.ControlBinding
	if err := json.Unmarshal([]byte(os.Getenv("CONTINUITY_HELPER_BINDING")), &binding); err != nil {
		t.Fatalf("unmarshal binding: %v", err)
	}
	var grant memread.Grant
	if err := json.Unmarshal([]byte(os.Getenv("CONTINUITY_HELPER_GRANT")), &grant); err != nil {
		t.Fatalf("unmarshal grant: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sess, err := fari.Answer(ctx, os.Stdin, os.Stdout, fari.Config{
		Binding:          binding,
		Clock:            func() time.Time { return now },
		BootstrapTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("fari.Answer: %v", err)
	}
	defer sess.Close()

	peer, err := bridge.NewMemoriaPeer(bridge.PeerConfig{
		Scope: grant.Scope,
		Grant: grant,
		Search: func(_ context.Context, req memread.Request) ([]memread.Hit, error) {
			hits := make([]memread.Hit, 0, len(req.IDs))
			for _, id := range req.IDs {
				hits = append(hits, memread.Hit{ID: id, Text: fmt.Sprintf("fact %s text", id)})
			}
			if len(hits) > req.Limit {
				hits = hits[:req.Limit]
			}
			return hits, nil
		},
	})
	if err != nil {
		t.Fatalf("NewMemoriaPeer: %v", err)
	}
	if err := peer.Serve(ctx, sess); err != nil {
		t.Fatalf("peer.Serve: %v", err)
	}
}

func TestOutOfOrderReplacementAllFactsWithdrawnAndGrantFence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	clk := testBaseClock()
	c, err := NewCluster(ClusterConfig{
		ManualClock:     clk,
		InitialWorkers:  2,
		InitialReplicas: 2,
		SeedFacts:       []SeedFact{{ID: "only-fact", Room: "alpha", Text: "sole seed fact"}},
	})
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer c.Close()

	oldWorker := c.ActiveWorkers()[0]
	oldGrant := oldWorker.ControlGrant()

	// Out-of-order tier replacement: Workers -> NectereCoord -> MemoriaCoord -> Replicas.
	if _, err := c.ReplaceAllWorkers(ctx, 2); err != nil {
		t.Fatalf("ReplaceAllWorkers: %v", err)
	}
	if _, err := c.ReplaceNectereCoordinator(ctx, 2); err != nil {
		t.Fatalf("ReplaceNectereCoordinator: %v", err)
	}
	if _, err := c.ReplaceMemoriaCoordinator(ctx, 2); err != nil {
		t.Fatalf("ReplaceMemoriaCoordinator: %v", err)
	}
	if _, err := c.ReplaceAllReplicas(ctx, 2); err != nil {
		t.Fatalf("ReplaceAllReplicas: %v", err)
	}
	if c.Gen1Remaining() != 0 {
		t.Fatalf("expected Gen1Remaining == 0 after out-of-order replacement, got %d", c.Gen1Remaining())
	}

	// Gen-1 worker's signed ControlGrant fails closed when presented against Gen-2 expected binding.
	epA, epB, err := fari.NewVirtualPair("stale-grant-check")
	if err != nil {
		t.Fatalf("NewVirtualPair: %v", err)
	}
	defer epA.Close()
	defer epB.Close()
	_ = epA
	_ = epB
	gen2Expected := oldGrant.Binding.Clone()
	gen2Expected.Generation = 2
	if err := oldGrant.Verify(c.Ledger().SignerPublic(), oldWorker.Public(), gen2Expected, clk.Now()); !errors.Is(err, fari.ErrStaleGeneration) {
		t.Fatalf("expected ErrStaleGeneration verifying Gen-1 worker grant against Gen-2, got %v", err)
	}

	// Active Gen-2 worker works seamlessly after out-of-order coordinator replacement.
	w2 := c.ActiveWorkers()[0]
	resp, err := w2.Recall(ctx, memread.Query{Question: "all", Rooms: []string{"alpha"}, Limit: 4})
	if err != nil {
		t.Fatalf("Gen-2 worker Recall: %v", err)
	}
	assertContainsFact(t, resp, "only-fact", "sole seed fact")

	// Withdraw ALL remaining active facts -> zero active facts remain.
	nc2 := c.ActiveNectereCoordinator()
	if _, err := nc2.WithdrawFact(ctx, "only-fact", "retracted last fact"); err != nil {
		t.Fatalf("WithdrawFact only-fact: %v", err)
	}

	emptyCR, err := c.NewColdReader(ctx, ColdReaderConfig{ReaderID: "cold-empty", Source: ColdSourceLiveReplica})
	if err != nil {
		t.Fatalf("NewColdReader empty store: %v", err)
	}
	defer emptyCR.Close()
	if len(emptyCR.Rooms()) != 0 || len(emptyCR.ActiveFactIDs()) != 0 {
		t.Fatalf("expected empty rooms/facts when all withdrawn, got rooms=%v facts=%v", emptyCR.Rooms(), emptyCR.ActiveFactIDs())
	}
	if _, err := emptyCR.Recall(ctx, memread.Query{Question: "all", Rooms: []string{"alpha"}, Limit: 2}); !errors.Is(err, ErrNoActiveFacts) {
		t.Fatalf("expected ErrNoActiveFacts on empty store cold reader, got %v", err)
	}

	// Commit a fresh fact under Gen 2; only-fact must remain permanently withdrawn.
	if _, err := nc2.CommitFact(ctx, "new-gen2-fact", "alpha", "fresh gen-2 fact"); err != nil {
		t.Fatalf("CommitFact new-gen2-fact: %v", err)
	}
	crAfter, err := c.NewColdReader(ctx, ColdReaderConfig{ReaderID: "cold-recovered", Source: ColdSourceLiveCoordinator})
	if err != nil {
		t.Fatalf("NewColdReader recovered: %v", err)
	}
	defer crAfter.Close()
	rAfter, err := crAfter.Recall(ctx, memread.Query{Question: "all", Rooms: []string{"alpha"}, Limit: 8})
	if err != nil {
		t.Fatalf("cold Recall recovered: %v", err)
	}
	assertContainsFact(t, rAfter, "new-gen2-fact", "fresh gen-2 fact")
	assertAbsentFact(t, rAfter, "only-fact")
	if err := c.VerifyInvariants(); err != nil {
		t.Fatalf("VerifyInvariants: %v", err)
	}
}

func TestWorkerReplacementStormNeverReturnsErrNoActiveFacts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	clk := testBaseClock()
	c, err := NewCluster(ClusterConfig{
		ManualClock:     clk,
		InitialWorkers:  3,
		InitialReplicas: 2,
		WorkerRooms: map[string][]string{
			"worker-1": {"alpha"},
			"worker-2": {"alpha"},
			// worker-3 has all rooms; empty-room behavior checked separately below.
		},
		SeedFacts: []SeedFact{{ID: "f-active", Room: "alpha", Text: "active fact during worker replacement"}},
	})
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer c.Close()

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				for _, w := range c.ActiveWorkers() {
					_, rErr := w.Recall(ctx, memread.Query{Question: "all", Rooms: []string{"alpha"}, Limit: 4})
					if rErr != nil && !errors.Is(rErr, ErrStaleOwner) && !errors.Is(rErr, bridge.ErrRunEnded) && !errors.Is(rErr, fari.ErrSessionClosed) {
						t.Errorf("unexpected worker recall error during replacement storm: %v", rErr)
					}
				}
			}
		}()
	}

	for gen := uint64(2); gen <= 5; gen++ {
		if _, err := c.ReplaceAllWorkers(ctx, gen); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("ReplaceAllWorkers(%d): %v", gen, err)
		}
	}
	close(stop)
	wg.Wait()

	// Verify a worker scoped exclusively to an empty room still reports ErrNoActiveFacts.
	c2, err := NewCluster(ClusterConfig{
		ManualClock:     testBaseClock(),
		InitialWorkers:  2,
		InitialReplicas: 1,
		WorkerRooms: map[string][]string{
			"worker-1": {"alpha"},
			"worker-2": {"beta"},
		},
		SeedFacts: []SeedFact{{ID: "f-alpha-only", Room: "alpha", Text: "alpha only"}},
	})
	if err != nil {
		t.Fatalf("NewCluster empty-room check: %v", err)
	}
	defer c2.Close()

	var betaWorker *WorkerHandle
	for _, w := range c2.ActiveWorkers() {
		if slices.Equal(w.AllowedRooms(), []string{"beta"}) {
			betaWorker = w
		}
	}
	if betaWorker == nil {
		t.Fatalf("missing beta-scoped worker")
	}
	if _, err := betaWorker.Recall(ctx, memread.Query{Question: "all", Rooms: []string{"beta"}, Limit: 4}); !errors.Is(err, ErrNoActiveFacts) {
		t.Fatalf("expected ErrNoActiveFacts for worker with zero facts in allowed rooms, got %v", err)
	}
}

func TestOfflineArchiveColdReaderFailClosedAndHonorsModelInvoker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Custom valid ModelInvoker is honored by ColdSourceArchiveReplay (and ExportArchive).
	clk := testBaseClock()
	pinCardDigest := "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	customAdapter, err := modeldir.NewDeterministicAdapter(modeldir.DeterministicConfig{
		ModelID:    "custom-archive-model",
		Provider:   "continuity-custom",
		CardDigest: pinCardDigest,
		Clock:      clk.Now,
		FallbackRule: &modeldir.ScriptedRule{
			Name:         "custom-rule",
			ModelID:      "custom-archive-model",
			ReplyText:    "custom-invoker-attested-reply",
			FinishReason: "stop",
			Usage:        &modeldir.TokenUsage{InputTokens: 12, OutputTokens: 6, TotalTokens: 18},
		},
	})
	if err != nil {
		t.Fatalf("NewDeterministicAdapter custom: %v", err)
	}

	c, err := NewCluster(ClusterConfig{
		ManualClock:     clk,
		InitialWorkers:  2,
		InitialReplicas: 1,
		ModelID:         "custom-archive-model",
		CardDigest:      pinCardDigest,
		ModelInvoker:    customAdapter,
		SeedFacts: []SeedFact{
			{ID: "f-keep", Room: "alpha", Text: "retained fact"},
			{ID: "f-gone", Room: "temp-room", Text: "soon withdrawn"},
		},
	})
	if err != nil {
		t.Fatalf("NewCluster custom invoker: %v", err)
	}
	defer c.Close()

	if _, err := c.ActiveNectereCoordinator().WithdrawFact(ctx, "f-gone", "retracted"); err != nil {
		t.Fatalf("WithdrawFact f-gone: %v", err)
	}

	cr, err := c.NewColdReader(ctx, ColdReaderConfig{
		ReaderID: "cold-custom-archive",
		Source:   ColdSourceArchiveReplay,
	})
	if err != nil {
		t.Fatalf("NewColdReader custom archive: %v", err)
	}
	defer cr.Close()

	qAlpha := memread.Query{Question: "all", Rooms: []string{"alpha"}, Limit: bridge.MaxRecallLimit}
	resp, err := cr.Recall(ctx, qAlpha)
	if err != nil {
		t.Fatalf("ColdReader Recall custom archive: %v", err)
	}
	assertContainsFact(t, resp, "f-keep", "retained fact")
	if resp.ModelReply == nil || resp.ModelReply.Text != "custom-invoker-attested-reply" {
		t.Fatalf("expected custom ModelInvoker reply in ArchiveReplay, got %+v", resp.ModelReply)
	}
	inv := bridge.BuildModelInvocation("org/resilience/continuity", qAlpha, resp.Result.Hits, resp.ModelReply.ModelID)
	if err := modeldir.VerifyReplyDigests(inv, *resp.ModelReply); err != nil {
		t.Fatalf("VerifyReplyDigests custom archive reply: %v", err)
	}

	// 2. Caller-supplied negative ArchiveQueries for withdrawn rooms are skipped without failing positive queries,
	//    while invalid queries targeting granted rooms fail closed.
	crScoped, err := c.NewColdReader(ctx, ColdReaderConfig{
		ReaderID: "cold-neg-query",
		Source:   ColdSourceArchiveReplay,
		ArchiveQueries: []memread.Query{
			qAlpha,
			{Question: "all", Rooms: []string{"temp-room"}, Limit: 4},
		},
	})
	if err != nil {
		t.Fatalf("NewColdReader with negative ArchiveQueries: %v", err)
	}
	defer crScoped.Close()
	if _, err := crScoped.Recall(ctx, qAlpha); err != nil {
		t.Fatalf("crScoped valid Recall: %v", err)
	}
	if _, err := crScoped.Recall(ctx, memread.Query{Question: "all", Rooms: []string{"temp-room"}, Limit: 4}); !errors.Is(err, bridge.ErrScopeMismatch) {
		t.Fatalf("expected ErrScopeMismatch for withdrawn room, got %v", err)
	}
	if _, err := c.NewColdReader(ctx, ColdReaderConfig{
		ReaderID: "cold-bad-granted-query",
		Source:   ColdSourceArchiveReplay,
		ArchiveQueries: []memread.Query{
			{Question: "all", Rooms: []string{"alpha"}, Limit: 999},
		},
	}); !errors.Is(err, bridge.ErrScopeMismatch) {
		t.Fatalf("expected ErrScopeMismatch for invalid query on granted room, got %v", err)
	}

	// 3. Canceled context during archive replay construction must fail closed (both default & explicit queries).
	canceledCtx, cancelNow := context.WithCancel(ctx)
	cancelNow()
	if _, err := c.NewColdReader(canceledCtx, ColdReaderConfig{
		ReaderID: "cold-canceled",
		Source:   ColdSourceArchiveReplay,
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled for ColdSourceArchiveReplay with canceled ctx, got %v", err)
	}
	if _, _, err := buildSignedArchiveForAgent(canceledCtx, "org/resilience/continuity", "cold-canceled-direct", c.ActiveMemoriaCoordinator().identity, c.modelCfg(1), c.Store().Snapshot(), []memread.Query{qAlpha}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled for direct buildSignedArchiveForAgent, got %v", err)
	}

	// 4. Failing ModelInvoker must fail closed on ColdSourceArchiveReplay & ExportArchive.
	errModelFault := errors.New("synthetic model fault")
	failingAdapter, err := modeldir.NewDeterministicAdapter(modeldir.DeterministicConfig{
		ModelID:    "failing-model",
		Provider:   "continuity-custom",
		CardDigest: pinCardDigest,
		Clock:      clk.Now,
		FallbackRule: &modeldir.ScriptedRule{
			Name:    "fail-rule",
			ModelID: "failing-model",
			Err:     errModelFault,
		},
	})
	if err != nil {
		t.Fatalf("NewDeterministicAdapter failing: %v", err)
	}
	cFail, err := NewCluster(ClusterConfig{
		ManualClock:     clk,
		InitialWorkers:  1,
		InitialReplicas: 1,
		ModelID:         "failing-model",
		CardDigest:      pinCardDigest,
		ModelInvoker:    failingAdapter,
		SeedFacts:       []SeedFact{{ID: "f1", Room: "alpha", Text: "fact"}},
	})
	if err != nil {
		t.Fatalf("NewCluster failing invoker: %v", err)
	}
	defer cFail.Close()

	if _, err := cFail.NewColdReader(ctx, ColdReaderConfig{
		ReaderID: "cold-model-fail",
		Source:   ColdSourceArchiveReplay,
	}); !errors.Is(err, errModelFault) {
		t.Fatalf("expected errModelFault on ColdSourceArchiveReplay, got %v", err)
	}
	if _, _, err := cFail.ActiveMemoriaCoordinator().ExportArchive(ctx, nil); !errors.Is(err, errModelFault) {
		t.Fatalf("expected errModelFault on ExportArchive, got %v", err)
	}

	// 5. Model pin mismatch from custom ModelInvoker must fail closed with ErrModelPinMismatch.
	wrongPinAdapter, err := modeldir.NewDeterministicAdapter(modeldir.DeterministicConfig{
		ModelID:    "pin-model",
		Provider:   "continuity-custom",
		CardDigest: "wrong-card-digest",
		Clock:      clk.Now,
		FallbackRule: &modeldir.ScriptedRule{
			Name:         "wrong-pin-rule",
			ModelID:      "pin-model",
			ReplyText:    "wrong-pin",
			FinishReason: "stop",
		},
	})
	if err != nil {
		t.Fatalf("NewDeterministicAdapter wrong pin: %v", err)
	}
	cPin, err := NewCluster(ClusterConfig{
		ManualClock:     clk,
		InitialWorkers:  1,
		InitialReplicas: 1,
		ModelID:         "pin-model",
		CardDigest:      pinCardDigest,
		ModelInvoker:    wrongPinAdapter,
		SeedFacts:       []SeedFact{{ID: "f1", Room: "alpha", Text: "fact"}},
	})
	if err != nil {
		t.Fatalf("NewCluster wrong pin: %v", err)
	}
	defer cPin.Close()

	if _, err := cPin.NewColdReader(ctx, ColdReaderConfig{
		ReaderID: "cold-pin-mismatch",
		Source:   ColdSourceArchiveReplay,
	}); !errors.Is(err, bridge.ErrModelPinMismatch) {
		t.Fatalf("expected ErrModelPinMismatch on ColdSourceArchiveReplay, got %v", err)
	}
}

func TestConcurrentLedgerMonotonicityOnStaleAndDrainTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	clk := testBaseClock()
	c, err := NewCluster(ClusterConfig{
		ManualClock:     clk,
		InitialWorkers:  2,
		InitialReplicas: 2,
		DrainTimeout:    50 * time.Millisecond,
		SeedFacts:       []SeedFact{{ID: "f1", Room: "alpha", Text: "seed"}},
	})
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer c.Close()

	oldWorker := c.ActiveWorkers()[0]
	oldRep := c.ActiveReplicas()[0]
	if _, err := c.ReplaceWorker(ctx, oldWorker.ID()); err != nil {
		t.Fatalf("ReplaceWorker: %v", err)
	}
	if _, err := c.ReplaceReplica(ctx, oldRep.ID(), 2); err != nil {
		t.Fatalf("ReplaceReplica: %v", err)
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	const staleCalls = 40

	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < staleCalls; i++ {
			_, _ = oldWorker.ProposeWrite(ctx, "f-stale", "alpha", "stale")
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < staleCalls; i++ {
			_ = oldRep.AttemptLateWrite(ctx, "f-stale-rep", "alpha", "stale")
		}
	}()

	// Concurrently advance clock and roll generations/epochs.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				clk.Advance(time.Millisecond)
				time.Sleep(100 * time.Microsecond)
			}
		}
	}()

	if _, err := c.ReplaceMemoriaCoordinator(ctx, 2); err != nil {
		close(stop)
		wg.Wait()
		t.Fatalf("ReplaceMemoriaCoordinator: %v", err)
	}
	if _, err := c.ReplaceNectereCoordinator(ctx, 2); err != nil {
		close(stop)
		wg.Wait()
		t.Fatalf("ReplaceNectereCoordinator: %v", err)
	}
	close(stop)
	wg.Wait()

	if err := c.VerifyInvariants(); err != nil {
		t.Fatalf("VerifyInvariants: %v", err)
	}

	var staleLogged uint64
	for _, e := range c.Ledger().Entries() {
		if e.EventKind == EventStaleRejected {
			staleLogged++
		}
	}
	if staleLogged != 2*staleCalls {
		t.Fatalf("expected %d EventStaleRejected ledger entries (zero drops), got %d", 2*staleCalls, staleLogged)
	}
}
