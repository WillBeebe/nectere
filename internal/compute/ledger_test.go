package compute

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nexum/v3/pactum"
)

var unitPattern = regexp.MustCompile(`^nectere-lease-[0-9a-f]{32}\.service$`)

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func newTestClock(start time.Time) *testClock {
	return &testClock{now: start.UTC()}
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return c.now
}

func testKeypair(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	return pub, priv
}

func testMachine(id, isolation string, cpuMilli, memMiB int64) fabrica.Machine {
	return fabrica.Machine{
		ID:        id,
		Labels:    map[string]string{"isolation": isolation, "arch": "arm64"},
		CPUMilli:  cpuMilli,
		MemoryMiB: memMiB,
		Cost: fabrica.CostModel{
			BasePerSec: 2,
		},
	}
}

func testRequest(reqID, owner, taskID string, gen uint64, provider, isolation string, cpu, mem, durSec, maxCharge int64, deadline time.Time) Request {
	return Request{
		Job: Job{
			Request: fabrica.ReserveRequest{
				RequestID:       reqID,
				Owner:           owner,
				CPUMilli:        cpu,
				MemoryMiB:       mem,
				DurationSeconds: durSec,
			},
			TaskID:        taskID,
			Generation:    gen,
			Provider:      provider,
			Profile:       "go-test",
			Isolation:     isolation,
			ProfileDigest: "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
			Outputs:       []string{"report.json"},
			MaxCharge:     maxCharge,
			Deadline:      deadline,
		},
		Agreement: pactum.Agreement{
			Schema:          pactum.AgreementSchema,
			Revision:        1,
			AgreementDigest: "sha256:fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210",
		},
		ProtocolID: "compute/v1",
	}
}

func chargeCount(t *testing.T, l *Ledger, reqID string) (int, int64) {
	t.Helper()
	var count int
	var sum int64
	err := l.DB().QueryRow(`SELECT COUNT(*), COALESCE(SUM(amount), 0) FROM charges WHERE request_id = ?`, reqID).Scan(&count, &sum)
	if err != nil {
		t.Fatalf("query charges: %v", err)
	}
	return count, sum
}

func TestLedger_SoleProcessLockAndConfigValidation(t *testing.T) {
	_, priv := testKeypair(t)
	machine := testMachine("mac-1", Cooperative, 2000, 4096)
	dbPath := filepath.Join(t.TempDir(), "compute.db")

	if _, err := OpenLedger(LedgerConfig{Path: ":memory:", Machine: machine, Key: priv}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for :memory:, got %v", err)
	}
	if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: ed25519.PrivateKey{1, 2, 3}}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for bad key, got %v", err)
	}
	if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: fabrica.Machine{}, Key: priv}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for invalid machine, got %v", err)
	}

	l1, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv})
	if err != nil {
		t.Fatalf("OpenLedger l1: %v", err)
	}
	defer l1.Close()

	// Second open while first holds lock must fail with ErrLedgerLocked.
	if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv}); !errors.Is(err, ErrLedgerLocked) {
		t.Fatalf("expected ErrLedgerLocked on concurrent open, got %v", err)
	}

	if err := l1.Close(); err != nil {
		t.Fatalf("Close l1: %v", err)
	}
	// Idempotent close.
	if err := l1.Close(); err != nil {
		t.Fatalf("second Close l1: %v", err)
	}

	// After Close, reopening succeeds.
	l2, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv})
	if err != nil {
		t.Fatalf("reopen after close: %v", err)
	}
	defer l2.Close()
}

func TestLedger_DisabledUntilReadyAndReopenInventoryMatch(t *testing.T) {
	ctx := context.Background()
	pub, priv := testKeypair(t)
	_, priv2 := testKeypair(t)
	clk := newTestClock(time.Date(2026, 12, 14, 1, 0, 0, 0, time.UTC))
	machine := testMachine("elora", Isolated, 4000, 8192)
	machine.Accelerators = []fabrica.Accelerator{
		{Model: "gpu-b", Count: 1, VRAMMiB: 16384},
		{Model: "gpu-a", Count: 2, VRAMMiB: 8192},
	}
	dbPath := filepath.Join(t.TempDir(), "elora.db")

	l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
	if err != nil {
		t.Fatalf("OpenLedger: %v", err)
	}

	req := testRequest("req-1", "alice", "task-1", 1, "elora", Isolated, 1000, 1024, 60, 200, clk.Now().Add(2*time.Minute))

	// Reserve, Begin, Quote all disabled before Ready.
	if _, err := l.Reserve(ctx, req); !errors.Is(err, ErrNotReady) {
		t.Fatalf("Reserve before Ready: got %v, want ErrNotReady", err)
	}
	if _, err := l.Begin(ctx, "req-1", 1); !errors.Is(err, ErrNotReady) {
		t.Fatalf("Begin before Ready: got %v, want ErrNotReady", err)
	}
	if _, err := l.Quote(ctx); !errors.Is(err, ErrNotReady) {
		t.Fatalf("Quote before Ready: got %v, want ErrNotReady", err)
	}

	// Active and Status work before Ready.
	if active, err := l.Active(ctx); err != nil || len(active) != 0 {
		t.Fatalf("Active before Ready: active=%v err=%v", active, err)
	}
	if _, err := l.Status(ctx, "req-1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Status before Ready: got %v, want ErrNotFound", err)
	}

	if err := l.Ready(ctx); err != nil {
		t.Fatalf("Ready: %v", err)
	}
	q, err := l.Quote(ctx)
	if err != nil {
		t.Fatalf("Quote after Ready: %v", err)
	}
	if q.Provider != "elora" || q.FreeCPU != 4000 || q.FreeMemory != 8192 || q.Isolation != Isolated || !q.Expires.After(clk.Now()) {
		t.Fatalf("unexpected quote: %+v", q)
	}

	dec, err := l.Reserve(ctx, req)
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if dec.State != Granted || VerifyDecision(dec, pub) != nil {
		t.Fatalf("expected valid Granted decision, got %+v", dec)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen with mismatched inventory must fail.
	badMachine := machine
	badMachine.CPUMilli = 8000
	if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: badMachine, Key: priv, Now: clk.Now}); !errors.Is(err, ErrInventoryMismatch) {
		t.Fatalf("expected ErrInventoryMismatch, got %v", err)
	}

	// Reopen with mismatched signing key must fail.
	if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv2, Now: clk.Now}); !errors.Is(err, ErrKeyMismatch) {
		t.Fatalf("expected ErrKeyMismatch, got %v", err)
	}

	// Reopen with semantically identical machine (reordered accelerators) succeeds.
	reordered := cloneMachine(machine)
	reordered.Accelerators = []fabrica.Accelerator{
		{Model: "gpu-a", Count: 2, VRAMMiB: 8192},
		{Model: "gpu-b", Count: 1, VRAMMiB: 16384},
	}
	l2, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: reordered, Key: priv, Now: clk.Now})
	if err != nil {
		t.Fatalf("reopen with canonical equivalent machine: %v", err)
	}
	defer l2.Close()

	// Still disabled until Ready after reopen.
	if _, err := l2.Quote(ctx); !errors.Is(err, ErrNotReady) {
		t.Fatalf("Quote before Ready after reopen: got %v, want ErrNotReady", err)
	}
	// Active and Finish work before Ready for restart reconciliation.
	active, err := l2.Active(ctx)
	if err != nil || len(active) != 1 || active[0].Request.Job.Request.RequestID != "req-1" {
		t.Fatalf("Active after reopen: active=%v err=%v", active, err)
	}
	fin, err := l2.Finish(ctx, "req-1", dec.Fence, nil, "reconciled")
	if err != nil || fin.State != Released {
		t.Fatalf("Finish before Ready: fin=%+v err=%v", fin, err)
	}
	if err := l2.Ready(ctx); err != nil {
		t.Fatalf("Ready after reconcile: %v", err)
	}
	q2, err := l2.Quote(ctx)
	if err != nil || q2.FreeCPU != 4000 {
		t.Fatalf("Quote after reconcile finish: q=%+v err=%v", q2, err)
	}
}

// TestLedger_FirstAcceptanceTest_RaceDropRestartReplayExpireStale exercises the
// exact scenario from deployment.md: two harnesses race for a single slot,
// connection drops after commit, provider restarts, both requests are replayed,
// lease expires, stale start is submitted, and capacity stays held until Finish.
func TestLedger_FirstAcceptanceTest_RaceDropRestartReplayExpireStale(t *testing.T) {
	ctx := context.Background()
	pub, priv := testKeypair(t)
	clk := newTestClock(time.Date(2026, 12, 14, 2, 0, 0, 0, time.UTC))
	machine := testMachine("elora", Isolated, 1000, 1024)
	dbPath := filepath.Join(t.TempDir(), "race.db")

	l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
	if err != nil {
		t.Fatalf("OpenLedger: %v", err)
	}
	if err := l.Ready(ctx); err != nil {
		t.Fatalf("Ready: %v", err)
	}

	reqA := testRequest("race-a", "harness-a", "task-a", 1, "elora", Isolated, 1000, 1024, 30, 100, clk.Now().Add(time.Minute))
	reqB := testRequest("race-b", "harness-b", "task-b", 1, "elora", Isolated, 1000, 1024, 30, 100, clk.Now().Add(time.Minute))

	// 1. Two harnesses race concurrently for the single slot.
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	var decA, decB Decision
	var errA, errB error

	wg.Add(2)
	go func() {
		defer wg.Done()
		<-startCh
		decA, errA = l.Reserve(ctx, reqA)
	}()
	go func() {
		defer wg.Done()
		<-startCh
		decB, errB = l.Reserve(ctx, reqB)
	}()
	close(startCh)
	wg.Wait()

	if errA != nil || errB != nil {
		t.Fatalf("unexpected reserve errors: errA=%v errB=%v", errA, errB)
	}
	if err := VerifyDecision(decA, pub); err != nil {
		t.Fatalf("VerifyDecision A: %v", err)
	}
	if err := VerifyDecision(decB, pub); err != nil {
		t.Fatalf("VerifyDecision B: %v", err)
	}

	var winnerReq, loserReq Request
	var winnerDec, loserDec Decision
	switch {
	case decA.State == Granted && decB.State == Denied:
		winnerReq, winnerDec = reqA, decA
		loserReq, loserDec = reqB, decB
	case decB.State == Granted && decA.State == Denied:
		winnerReq, winnerDec = reqB, decB
		loserReq, loserDec = reqA, decA
	default:
		t.Fatalf("expected exactly one Granted and one Denied, got A=%s B=%s", decA.State, decB.State)
	}

	if winnerDec.Fence != 1 || !unitPattern.MatchString(winnerDec.Unit) {
		t.Fatalf("invalid winner fence/unit: fence=%d unit=%q", winnerDec.Fence, winnerDec.Unit)
	}
	if loserDec.Fence != 0 || loserDec.Unit != "" || loserDec.Reason == "" {
		t.Fatalf("invalid loser denial: %+v", loserDec)
	}

	// 2. Drop connection and restart provider (close and reopen).
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	l2, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer l2.Close()

	if err := l2.Ready(ctx); err != nil {
		t.Fatalf("Ready after restart: %v", err)
	}

	// 3. Replay both requests after restart.
	replayWin, err := l2.Reserve(ctx, winnerReq)
	if err != nil {
		t.Fatalf("replay winner: %v", err)
	}
	if replayWin.State != Granted || replayWin.Fence != winnerDec.Fence || replayWin.Unit != winnerDec.Unit || !bytes.Equal(replayWin.Signature, winnerDec.Signature) {
		t.Fatalf("winner replay mismatch: got %+v want %+v", replayWin, winnerDec)
	}

	replayLose, err := l2.Reserve(ctx, loserReq)
	if err != nil {
		t.Fatalf("replay loser: %v", err)
	}
	if replayLose.State != Denied || replayLose.Reason != loserDec.Reason || !bytes.Equal(replayLose.Signature, loserDec.Signature) {
		t.Fatalf("loser replay mismatch: got %+v want %+v", replayLose, loserDec)
	}

	// Conflicting payload under either existing ID must be refused.
	conflictWin := winnerReq
	conflictWin.Job.MaxCharge++
	if _, err := l2.Reserve(ctx, conflictWin); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("expected ErrRequestConflict on winner ID conflict, got %v", err)
	}
	conflictLose := loserReq
	conflictLose.Job.Request.CPUMilli = 500
	if _, err := l2.Reserve(ctx, conflictLose); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("expected ErrRequestConflict on loser ID conflict, got %v", err)
	}

	// 4. Advance clock past lease expiry.
	clk.Advance(31 * time.Second)

	// Capacity MUST NOT be reclaimed before Finish even though expired!
	q, err := l2.Quote(ctx)
	if err != nil {
		t.Fatalf("Quote while expired hold un-finished: %v", err)
	}
	if q.FreeCPU != 0 || q.FreeMemory != 0 {
		t.Fatalf("expected 0 free capacity until Finish, got cpu=%d mem=%d", q.FreeCPU, q.FreeMemory)
	}
	active, err := l2.Active(ctx)
	if err != nil || len(active) != 1 {
		t.Fatalf("expected expired hold to remain in Active, got len=%d err=%v", len(active), err)
	}

	// Competing request must still be denied while expired hold awaits Finish.
	reqC := testRequest("race-c", "harness-c", "task-c", 1, "elora", Isolated, 1000, 1024, 30, 100, clk.Now().Add(time.Minute))
	decC, err := l2.Reserve(ctx, reqC)
	if err != nil || decC.State != Denied {
		t.Fatalf("expected denial while expired hold un-finished, got dec=%+v err=%v", decC, err)
	}

	// 5. Submit stale start (expired lease) and wrong fence: both must fail.
	winID := winnerReq.Job.Request.RequestID
	if _, err := l2.Begin(ctx, winID, winnerDec.Fence); !errors.Is(err, ErrExpired) {
		t.Fatalf("expected ErrExpired on stale start, got %v", err)
	}
	if _, err := l2.Begin(ctx, winID, winnerDec.Fence+1); !errors.Is(err, ErrStaleFence) {
		t.Fatalf("expected ErrStaleFence on wrong fence, got %v", err)
	}

	// Reopen again while expired hold is still active: Fabrica must reconstruct the expired hold.
	if err := l2.Close(); err != nil {
		t.Fatalf("Close l2: %v", err)
	}
	l3, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
	if err != nil {
		t.Fatalf("reopen l3: %v", err)
	}
	defer l3.Close()
	if err := l3.Ready(ctx); err != nil {
		t.Fatalf("Ready l3: %v", err)
	}
	q3, err := l3.Quote(ctx)
	if err != nil || q3.FreeCPU != 0 {
		t.Fatalf("expected reconstructed expired hold to occupy slot after restart, q=%+v err=%v", q3, err)
	}

	// 6. Coordinator stops worker and calls Finish: atomic charge once + release.
	fin1, err := l3.Finish(ctx, winID, winnerDec.Fence, nil, "expired")
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if fin1.State != Released || fin1.Cost != winnerDec.Cost || fin1.Reason != "expired" {
		t.Fatalf("unexpected finished decision: %+v", fin1)
	}
	if err := VerifyDecision(fin1, pub); err != nil {
		t.Fatalf("VerifyDecision fin1: %v", err)
	}

	cnt, sum := chargeCount(t, l3, winID)
	if cnt != 1 || sum != winnerDec.Cost {
		t.Fatalf("expected 1 charge of %d, got count=%d sum=%d", winnerDec.Cost, cnt, sum)
	}

	// Idempotent Finish replay must return the exact same signed outcome and NOT double charge.
	fin2, err := l3.Finish(ctx, winID, winnerDec.Fence, []byte("ignored"), "different-reason")
	if err != nil {
		t.Fatalf("second Finish: %v", err)
	}
	if !bytes.Equal(fin2.Signature, fin1.Signature) || fin2.Reason != "expired" || len(fin2.Result) != 0 {
		t.Fatalf("Finish replay was not idempotent: fin1=%+v fin2=%+v", fin1, fin2)
	}
	cnt, sum = chargeCount(t, l3, winID)
	if cnt != 1 || sum != winnerDec.Cost {
		t.Fatalf("expected still 1 charge after idempotent Finish, got count=%d sum=%d", cnt, sum)
	}

	// 7. Slot is now free and can be reserved cleanly with next increasing Fence.
	qAfter, err := l3.Quote(ctx)
	if err != nil || qAfter.FreeCPU != 1000 || qAfter.FreeMemory != 1024 {
		t.Fatalf("expected full free slot after Finish, got %+v err=%v", qAfter, err)
	}
	reqD := testRequest("race-d", "harness-d", "task-d", 1, "elora", Isolated, 1000, 1024, 30, 100, clk.Now().Add(time.Minute))
	decD, err := l3.Reserve(ctx, reqD)
	if err != nil || decD.State != Granted || decD.Fence != 2 {
		t.Fatalf("expected new grant with fence 2, got dec=%+v err=%v", decD, err)
	}
}

func TestLedger_BeginAtomicOnceAndStaleGeneration(t *testing.T) {
	ctx := context.Background()
	pub, priv := testKeypair(t)
	clk := newTestClock(time.Date(2026, 12, 14, 3, 0, 0, 0, time.UTC))
	machine := testMachine("elora", Isolated, 4000, 8192)
	dbPath := filepath.Join(t.TempDir(), "begin.db")

	l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
	if err != nil {
		t.Fatalf("OpenLedger: %v", err)
	}
	defer l.Close()
	if err := l.Ready(ctx); err != nil {
		t.Fatalf("Ready: %v", err)
	}

	req1 := testRequest("b-1", "alice", "task-1", 1, "elora", Isolated, 1000, 1024, 60, 200, clk.Now().Add(2*time.Minute))
	dec1, err := l.Reserve(ctx, req1)
	if err != nil || dec1.State != Granted {
		t.Fatalf("Reserve req1: dec=%+v err=%v", dec1, err)
	}

	// 12 goroutines race to Begin the same grant: exactly one succeeds.
	const workers = 12
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	var wins int
	var alreadyStarted int
	var runningDec Decision

	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			<-startCh
			d, err := l.Begin(ctx, "b-1", dec1.Fence)
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				wins++
				runningDec = d
			} else if errors.Is(err, ErrAlreadyStarted) {
				alreadyStarted++
			} else {
				t.Errorf("unexpected Begin error: %v", err)
			}
		}()
	}
	close(startCh)
	wg.Wait()

	if wins != 1 || alreadyStarted != workers-1 {
		t.Fatalf("expected 1 win and %d ErrAlreadyStarted, got wins=%d already=%d", workers-1, wins, alreadyStarted)
	}
	if runningDec.State != Running || runningDec.Unit != dec1.Unit || VerifyDecision(runningDec, pub) != nil {
		t.Fatalf("invalid running decision: %+v", runningDec)
	}

	// Finish running hold with result bytes.
	payload := []byte(`{"status":"ok","digest":"sha256:abc"}`)
	fin, err := l.Finish(ctx, "b-1", dec1.Fence, payload, "")
	if err != nil || fin.State != Released || !bytes.Equal(fin.Result, payload) {
		t.Fatalf("Finish running: fin=%+v err=%v", fin, err)
	}
	if err := VerifyDecision(fin, pub); err != nil {
		t.Fatalf("VerifyDecision fin: %v", err)
	}
	// Begin after Finish must fail.
	if _, err := l.Begin(ctx, "b-1", dec1.Fence); !errors.Is(err, ErrAlreadyFinished) {
		t.Fatalf("expected ErrAlreadyFinished, got %v", err)
	}

	// Superseded generation: grant gen=2 then gen=3 for same (owner, task);
	// gen=2 must NOT be allowed to Begin once gen=3 is granted.
	req2 := testRequest("b-2", "alice", "task-1", 2, "elora", Isolated, 1000, 1024, 60, 200, clk.Now().Add(2*time.Minute))
	dec2, err := l.Reserve(ctx, req2)
	if err != nil || dec2.State != Granted {
		t.Fatalf("Reserve req2: dec=%+v err=%v", dec2, err)
	}
	req3 := testRequest("b-3", "alice", "task-1", 3, "elora", Isolated, 1000, 1024, 60, 200, clk.Now().Add(2*time.Minute))
	dec3, err := l.Reserve(ctx, req3)
	if err != nil || dec3.State != Granted {
		t.Fatalf("Reserve req3: dec=%+v err=%v", dec3, err)
	}
	if dec3.Fence <= dec2.Fence {
		t.Fatalf("expected strictly increasing fence: dec2=%d dec3=%d", dec2.Fence, dec3.Fence)
	}
	if _, err := l.Begin(ctx, "b-2", dec2.Fence); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("expected ErrStaleGeneration starting superseded gen=2, got %v", err)
	}
	// Stale gen=2 can still be Finished to release its held capacity.
	if fin2, err := l.Finish(ctx, "b-2", dec2.Fence, nil, "superseded"); err != nil || fin2.State != Released {
		t.Fatalf("Finish superseded gen=2: fin=%+v err=%v", fin2, err)
	}
	// Latest gen=3 can Begin normally.
	if run3, err := l.Begin(ctx, "b-3", dec3.Fence); err != nil || run3.State != Running {
		t.Fatalf("Begin latest gen=3: run=%+v err=%v", run3, err)
	}
}

func TestLedger_ExpiryMinDeadlineDurationAndReopenReconstruction(t *testing.T) {
	ctx := context.Background()
	pub, priv := testKeypair(t)
	clk := newTestClock(time.Date(2026, 12, 14, 4, 0, 0, 0, time.UTC))
	machine := testMachine("mac", Cooperative, 2000, 4096) // BasePerSec = 2
	dbPath := filepath.Join(t.TempDir(), "expiry.db")

	l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
	if err != nil {
		t.Fatalf("OpenLedger: %v", err)
	}
	if err := l.Ready(ctx); err != nil {
		t.Fatalf("Ready: %v", err)
	}

	// Case 1: Job.Deadline (10s) < DurationSeconds (100s).
	// Cost at effective duration (10s) is 20 <= MaxBudget(25), whereas full 100s would be 200 > 25!
	dl1 := clk.Now().Add(10 * time.Second)
	req1 := testRequest("exp-1", "alice", "t1", 1, "mac", Cooperative, 1000, 1024, 100, 25, dl1)
	req1.Job.Request.MaxBudget = 25
	dec1, err := l.Reserve(ctx, req1)
	if err != nil || dec1.State != Granted {
		t.Fatalf("expected grant capped by deadline, got dec=%+v err=%v", dec1, err)
	}
	if !dec1.Expires.Equal(dl1) {
		t.Fatalf("expected Expires=%s, got %s", dl1, dec1.Expires)
	}
	if dec1.Cost != 20 {
		t.Fatalf("expected cost=20 for 10s effective duration, got %d", dec1.Cost)
	}

	// Case 2: DurationSeconds (15s) < Job.Deadline (5m).
	req2 := testRequest("exp-2", "alice", "t2", 1, "mac", Cooperative, 1000, 1024, 15, 100, clk.Now().Add(5*time.Minute))
	dec2, err := l.Reserve(ctx, req2)
	if err != nil || dec2.State != Granted {
		t.Fatalf("expected grant capped by duration, got dec=%+v err=%v", dec2, err)
	}
	wantExp2 := clk.Now().Add(15 * time.Second)
	if !dec2.Expires.Equal(wantExp2) {
		t.Fatalf("expected Expires=%s, got %s", wantExp2, dec2.Expires)
	}

	// Case 3: Job.Deadline already in the past -> denied.
	req3 := testRequest("exp-3", "alice", "t3", 1, "mac", Cooperative, 500, 512, 10, 100, clk.Now().Add(-time.Second))
	dec3, err := l.Reserve(ctx, req3)
	if err != nil || dec3.State != Denied || VerifyDecision(dec3, pub) != nil {
		t.Fatalf("expected signed denial for expired deadline, got dec=%+v err=%v", dec3, err)
	}

	// Reopen ledger and verify Fabrica reconstructs exp-1 (with effectiveDurationSec=10, MaxBudget=25) cleanly!
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	l2, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
	if err != nil {
		t.Fatalf("reopen with deadline-capped hold: %v", err)
	}
	defer l2.Close()
	if err := l2.Ready(ctx); err != nil {
		t.Fatalf("Ready l2: %v", err)
	}
	q, err := l2.Quote(ctx)
	if err != nil || q.FreeCPU != 0 || q.FreeMemory != 2048 {
		t.Fatalf("unexpected quote after reopen: %+v err=%v", q, err)
	}
}

func TestLedger_GenerationIsolationProviderAndMaxCharge(t *testing.T) {
	ctx := context.Background()
	pub, priv := testKeypair(t)
	clk := newTestClock(time.Date(2026, 12, 14, 5, 0, 0, 0, time.UTC))
	machine := testMachine("mac", Cooperative, 4000, 8192) // BasePerSec = 2
	dbPath := filepath.Join(t.TempDir(), "policy.db")

	l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
	if err != nil {
		t.Fatalf("OpenLedger: %v", err)
	}
	defer l.Close()
	if err := l.Ready(ctx); err != nil {
		t.Fatalf("Ready: %v", err)
	}

	dl := clk.Now().Add(5 * time.Minute)

	// Unsupported isolation (linux-isolated on cooperative Mac) -> signed denial.
	isoReq := testRequest("iso-1", "alice", "task-iso", 1, "mac", Isolated, 500, 512, 10, 50, dl)
	isoDec, err := l.Reserve(ctx, isoReq)
	if err != nil || isoDec.State != Denied || VerifyDecision(isoDec, pub) != nil {
		t.Fatalf("expected signed denial for unsupported isolation, got %+v err=%v", isoDec, err)
	}

	// Wrong provider -> signed denial.
	provReq := testRequest("prov-1", "alice", "task-prov", 1, "elora", Cooperative, 500, 512, 10, 50, dl)
	provDec, err := l.Reserve(ctx, provReq)
	if err != nil || provDec.State != Denied || VerifyDecision(provDec, pub) != nil {
		t.Fatalf("expected signed denial for provider mismatch, got %+v err=%v", provDec, err)
	}

	// Cost (2 * 10 = 20) exceeds MaxCharge (10) -> signed denial.
	costReq := testRequest("cost-1", "alice", "task-cost", 1, "mac", Cooperative, 500, 512, 10, 10, dl)
	costDec, err := l.Reserve(ctx, costReq)
	if err != nil || costDec.State != Denied || VerifyDecision(costDec, pub) != nil {
		t.Fatalf("expected signed denial for max_charge exceeded, got %+v err=%v", costDec, err)
	}

	// Generation monotonicity per (owner, task).
	g1, err := l.Reserve(ctx, testRequest("g-1", "alice", "build", 1, "mac", Cooperative, 500, 512, 10, 50, dl))
	if err != nil || g1.State != Granted || g1.Fence != 1 {
		t.Fatalf("g-1: dec=%+v err=%v", g1, err)
	}
	// Duplicate generation=1 under new request ID -> denied.
	g1Dup, err := l.Reserve(ctx, testRequest("g-1-dup", "alice", "build", 1, "mac", Cooperative, 500, 512, 10, 50, dl))
	if err != nil || g1Dup.State != Denied {
		t.Fatalf("g-1-dup expected Denied, got %+v err=%v", g1Dup, err)
	}
	// Higher generation=3 -> granted with Fence=2.
	g3, err := l.Reserve(ctx, testRequest("g-3", "alice", "build", 3, "mac", Cooperative, 500, 512, 10, 50, dl))
	if err != nil || g3.State != Granted || g3.Fence != 2 {
		t.Fatalf("g-3: dec=%+v err=%v", g3, err)
	}
	// Lower generation=2 after 3 -> denied.
	g2, err := l.Reserve(ctx, testRequest("g-2", "alice", "build", 2, "mac", Cooperative, 500, 512, 10, 50, dl))
	if err != nil || g2.State != Denied {
		t.Fatalf("g-2 expected Denied, got %+v err=%v", g2, err)
	}
	// Different owner with same task at generation=1 -> granted with Fence=3.
	otherOwner, err := l.Reserve(ctx, testRequest("g-bob", "bob", "build", 1, "mac", Cooperative, 500, 512, 10, 50, dl))
	if err != nil || otherOwner.State != Granted || otherOwner.Fence != 3 {
		t.Fatalf("g-bob: dec=%+v err=%v", otherOwner, err)
	}
	// Deterministic unit format and uniqueness.
	units := map[string]bool{g1.Unit: true, g3.Unit: true, otherOwner.Unit: true}
	if len(units) != 3 {
		t.Fatalf("expected 3 unique units, got %v", units)
	}
	for u := range units {
		if !unitPattern.MatchString(u) {
			t.Fatalf("unit %q does not match required format", u)
		}
	}
}

func TestLedger_VerifyDecisionAndTamperDetection(t *testing.T) {
	ctx := context.Background()
	pub, priv := testKeypair(t)
	otherPub, _ := testKeypair(t)
	clk := newTestClock(time.Date(2026, 12, 14, 6, 0, 0, 0, time.UTC))
	machine := testMachine("elora", Isolated, 2000, 4096)
	dbPath := filepath.Join(t.TempDir(), "tamper.db")

	l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
	if err != nil {
		t.Fatalf("OpenLedger: %v", err)
	}
	if err := l.Ready(ctx); err != nil {
		t.Fatalf("Ready: %v", err)
	}

	req := testRequest("t-1", "alice", "task-1", 1, "elora", Isolated, 1000, 1024, 30, 100, clk.Now().Add(time.Minute))
	dec, err := l.Reserve(ctx, req)
	if err != nil || dec.State != Granted {
		t.Fatalf("Reserve: dec=%+v err=%v", dec, err)
	}

	// JSON round-trip must still verify cleanly.
	raw, err := json.Marshal(dec)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var roundTripped Decision
	if err := json.Unmarshal(raw, &roundTripped); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if err := VerifyDecision(roundTripped, pub); err != nil {
		t.Fatalf("VerifyDecision roundTripped: %v", err)
	}

	// Wrong public key fails.
	if err := VerifyDecision(dec, otherPub); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature with wrong key, got %v", err)
	}
	// Mutated fields fail.
	for _, tc := range []struct {
		name   string
		mutate func(*Decision)
	}{
		{"state", func(d *Decision) { d.State = Running }},
		{"fence", func(d *Decision) { d.Fence++ }},
		{"unit", func(d *Decision) { d.Unit = "nectere-lease-00000000000000000000000000000000.service" }},
		{"cost", func(d *Decision) { d.Cost++ }},
		{"reason", func(d *Decision) { d.Reason = "forged" }},
		{"result", func(d *Decision) { d.Result = []byte("forged") }},
		{"expires", func(d *Decision) { d.Expires = d.Expires.Add(time.Second) }},
		{"request_max_charge", func(d *Decision) { d.Request.Job.MaxCharge++ }},
		{"signature_bit", func(d *Decision) { d.Signature[0] ^= 0xff }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			copyDec := cloneDecision(dec)
			tc.mutate(&copyDec)
			if err := VerifyDecision(copyDec, pub); !errors.Is(err, ErrInvalidSignature) {
				t.Fatalf("mutated %s: got %v, want ErrInvalidSignature", tc.name, err)
			}
		})
	}

	// Direct SQLite column tampering must be caught on Status, Active, Begin, Finish, and Reopen.
	if _, err := l.DB().Exec(`UPDATE decisions SET state = ? WHERE request_id = ?`, Running, "t-1"); err != nil {
		t.Fatalf("tamper SQL: %v", err)
	}
	if _, err := l.Status(ctx, "t-1"); !errors.Is(err, ErrCorruptLedger) {
		t.Fatalf("Status after tamper: got %v, want ErrCorruptLedger", err)
	}
	if _, err := l.Active(ctx); !errors.Is(err, ErrCorruptLedger) {
		t.Fatalf("Active after tamper: got %v, want ErrCorruptLedger", err)
	}
	if _, err := l.Begin(ctx, "t-1", dec.Fence); !errors.Is(err, ErrCorruptLedger) {
		t.Fatalf("Begin after tamper: got %v, want ErrCorruptLedger", err)
	}
	if _, err := l.Finish(ctx, "t-1", dec.Fence, nil, "stop"); !errors.Is(err, ErrCorruptLedger) {
		t.Fatalf("Finish after tamper: got %v, want ErrCorruptLedger", err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now}); !errors.Is(err, ErrCorruptLedger) {
		t.Fatalf("OpenLedger after tamper: got %v, want ErrCorruptLedger", err)
	}
}

func TestLedger_PaidQuotaAtomicTransaction(t *testing.T) {
	ctx := context.Background()
	pub, priv := testKeypair(t)
	clk := newTestClock(time.Date(2026, 12, 14, 7, 0, 0, 0, time.UTC))
	machine := testMachine("elora", Isolated, 4000, 8192)
	dbPath := filepath.Join(t.TempDir(), "quota.db")

	l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
	if err != nil {
		t.Fatalf("OpenLedger: %v", err)
	}
	defer l.Close()
	if err := l.Ready(ctx); err != nil {
		t.Fatalf("Ready: %v", err)
	}

	reset := clk.Now().Add(time.Hour)
	dl := clk.Now().Add(5 * time.Minute)

	// 1. Without authority/telemetry configured, paid grant must fail closed (signed Denied) and NOT consume CPU.
	paidReq1 := testRequest("paid-1", "alice", "pt-1", 1, "elora", Isolated, 1000, 1024, 30, 100, dl)
	paidReq1.Job.Paid = &Allowance{Account: "acct-main", Bucket: "pro", Reset: reset, Units: 60}
	d1, err := l.Reserve(ctx, paidReq1)
	if err != nil || d1.State != Denied || VerifyDecision(d1, pub) != nil {
		t.Fatalf("expected signed denial without quota authority, got %+v err=%v", d1, err)
	}
	q, err := l.Quote(ctx)
	if err != nil || q.FreeCPU != 4000 {
		t.Fatalf("denied paid request must not consume CPU, quote=%+v err=%v", q, err)
	}

	// 2. Configure local quota authority and refresh fresh telemetry via l.DB().
	if err := ConfigureQuotaAuthority(ctx, l.DB(), QuotaAuthority{
		Account:    "acct-main",
		Bucket:     "pro",
		Provider:   "elora",
		AllowGrant: true,
	}); err != nil {
		t.Fatalf("ConfigureQuotaAuthority: %v", err)
	}
	if err := RefreshQuota(ctx, l.DB(), Telemetry{
		Account:    "acct-main",
		Bucket:     "pro",
		Reset:      reset,
		Provider:   "elora",
		Harness:    "nectere",
		Sequence:   1,
		ObservedAt: clk.Now(),
		ExpiresAt:  clk.Now().Add(10 * time.Minute),
		Limit:      100,
		Used:       0,
	}, clk.Now()); err != nil {
		t.Fatalf("RefreshQuota: %v", err)
	}

	// 3. Paid request within remaining 100 units succeeds atomically.
	paidReq2 := testRequest("paid-2", "alice", "pt-2", 1, "elora", Isolated, 1000, 1024, 30, 100, dl)
	paidReq2.Job.Paid = &Allowance{Account: "acct-main", Bucket: "pro", Reset: reset, Units: 60}
	d2, err := l.Reserve(ctx, paidReq2)
	if err != nil || d2.State != Granted || d2.Fence != 1 {
		t.Fatalf("expected paid grant, got %+v err=%v", d2, err)
	}

	// Replaying paid-2 must return cached Granted decision without double-deducting quota.
	d2Replay, err := l.Reserve(ctx, paidReq2)
	if err != nil || d2Replay.State != Granted || !bytes.Equal(d2Replay.Signature, d2.Signature) {
		t.Fatalf("paid-2 replay mismatch: got %+v err=%v", d2Replay, err)
	}

	// 4. Paid request exceeding remaining 40 units is denied and does NOT consume CPU or fence.
	paidReq3 := testRequest("paid-3", "alice", "pt-3", 1, "elora", Isolated, 1000, 1024, 30, 100, dl)
	paidReq3.Job.Paid = &Allowance{Account: "acct-main", Bucket: "pro", Reset: reset, Units: 50}
	d3, err := l.Reserve(ctx, paidReq3)
	if err != nil || d3.State != Denied {
		t.Fatalf("expected denial when paid quota exhausted, got %+v err=%v", d3, err)
	}
	q, err = l.Quote(ctx)
	if err != nil || q.FreeCPU != 3000 {
		t.Fatalf("expected 3000m free CPU after paid-3 denial, got %+v err=%v", q, err)
	}

	// 5. Paid request for exact remaining 40 units succeeds with Fence=2!
	paidReq4 := testRequest("paid-4", "alice", "pt-4", 1, "elora", Isolated, 1000, 1024, 30, 100, dl)
	paidReq4.Job.Paid = &Allowance{Account: "acct-main", Bucket: "pro", Reset: reset, Units: 40}
	d4, err := l.Reserve(ctx, paidReq4)
	if err != nil || d4.State != Granted || d4.Fence != 2 {
		t.Fatalf("expected paid-4 grant with fence 2, got %+v err=%v", d4, err)
	}

	// 6. Free (CPU-only) job still succeeds even when paid quota is exhausted.
	freeReq := testRequest("free-1", "bob", "ft-1", 1, "elora", Isolated, 1000, 1024, 30, 100, dl)
	dFree, err := l.Reserve(ctx, freeReq)
	if err != nil || dFree.State != Granted || dFree.Fence != 3 {
		t.Fatalf("expected free job to succeed despite exhausted paid bucket, got %+v err=%v", dFree, err)
	}

	// 7. Concurrent paid race: refresh limit to 110 (only 10 units left), 4 goroutines race for 10 units each -> only 1 wins!
	clk.Advance(time.Second) // A larger allowance requires a fresh observation.
	if err := RefreshQuota(ctx, l.DB(), Telemetry{
		Account:    "acct-main",
		Bucket:     "pro",
		Reset:      reset,
		Provider:   "elora",
		Harness:    "nectere",
		Sequence:   2,
		ObservedAt: clk.Now(),
		ExpiresAt:  clk.Now().Add(10 * time.Minute),
		Limit:      110,
		Used:       0,
	}, clk.Now()); err != nil {
		t.Fatalf("RefreshQuota seq 2: %v", err)
	}
	const racers = 4
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	var grantedCount, deniedCount int
	wg.Add(racers)
	for i := 0; i < racers; i++ {
		i := i
		go func() {
			defer wg.Done()
			<-startCh
			r := testRequest(fmt.Sprintf("prace-%d", i), "carol", fmt.Sprintf("pt-race-%d", i), 1, "elora", Isolated, 200, 128, 30, 100, dl)
			r.Job.Paid = &Allowance{Account: "acct-main", Bucket: "pro", Reset: reset, Units: 10}
			d, err := l.Reserve(ctx, r)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				t.Errorf("prace-%d err: %v", i, err)
				return
			}
			if d.State == Granted {
				grantedCount++
			} else if d.State == Denied {
				deniedCount++
			}
		}()
	}
	close(startCh)
	wg.Wait()
	if grantedCount != 1 || deniedCount != racers-1 {
		t.Fatalf("expected 1 paid grant and %d denials, got granted=%d denied=%d", racers-1, grantedCount, deniedCount)
	}
}

func TestLedger_MaxUint64GenerationPactumPreservationAndConcurrentRefresh(t *testing.T) {
	ctx := context.Background()
	pub, priv := testKeypair(t)
	clk := newTestClock(time.Date(2026, 12, 14, 8, 0, 0, 0, time.UTC))
	machine := testMachine("elora", Isolated, 4000, 8192)
	dbPath := filepath.Join(t.TempDir(), "edge.db")

	l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
	if err != nil {
		t.Fatalf("OpenLedger: %v", err)
	}
	if err := l.Ready(ctx); err != nil {
		t.Fatalf("Ready: %v", err)
	}

	dl := clk.Now().Add(5 * time.Minute)

	// 1. Adversarial Generation > math.MaxInt64 produces a signed denial that survives reopen.
	hugeGenReq := testRequest("huge-gen", "alice", "task-huge", math.MaxUint64, "elora", Isolated, 500, 512, 10, 50, dl)
	hugeDec, err := l.Reserve(ctx, hugeGenReq)
	if err != nil || hugeDec.State != Denied || VerifyDecision(hugeDec, pub) != nil {
		t.Fatalf("expected signed denial for MaxUint64 generation, got %+v err=%v", hugeDec, err)
	}
	stHuge, err := l.Status(ctx, "huge-gen")
	if err != nil || stHuge.State != Denied || stHuge.Request.Job.Generation != math.MaxUint64 {
		t.Fatalf("Status huge-gen: dec=%+v err=%v", stHuge, err)
	}

	// 2. Signed Pactum Agreement empty vs nil slices must not be altered by canonicalization.
	pactumReq := testRequest("pactum-exact", "alice", "task-p", 1, "elora", Isolated, 500, 512, 10, 50, dl)
	pactumReq.Agreement.Terms.Tools.Allowed = []string{"go"}
	pactumReq.Agreement.Terms.Tools.Required = []string{} // non-nil empty array -> []
	pactumReq.Agreement.Terms.DataRegions = nil           // nil -> null
	pactumReq.Agreement.Terms.Review.AllowedModes = []string{}
	pactumReq.Agreement.Terms.Review.RequiredModes = nil
	origAgJSON, err := json.Marshal(pactumReq.Agreement)
	if err != nil {
		t.Fatalf("marshal orig agreement: %v", err)
	}

	pDec, err := l.Reserve(ctx, pactumReq)
	if err != nil || pDec.State != Granted {
		t.Fatalf("Reserve pactumReq: dec=%+v err=%v", pDec, err)
	}
	gotAgJSON, err := json.Marshal(pDec.Request.Agreement)
	if err != nil {
		t.Fatalf("marshal stored agreement: %v", err)
	}
	if !bytes.Equal(origAgJSON, gotAgJSON) {
		t.Fatalf("Agreement JSON altered:\norig=%s\ngot =%s", origAgJSON, gotAgJSON)
	}

	// Reopen ledger and verify both MaxUint64 denial and Pactum Agreement survive cleanly.
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	l2, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
	if err != nil {
		t.Fatalf("reopen l2: %v", err)
	}
	defer l2.Close()
	if err := l2.Ready(ctx); err != nil {
		t.Fatalf("Ready l2: %v", err)
	}

	reopenedP, err := l2.Status(ctx, "pactum-exact")
	if err != nil {
		t.Fatalf("Status pactum-exact after reopen: %v", err)
	}
	reopenedAgJSON, err := json.Marshal(reopenedP.Request.Agreement)
	if err != nil {
		t.Fatalf("marshal reopened agreement: %v", err)
	}
	if !bytes.Equal(origAgJSON, reopenedAgJSON) {
		t.Fatalf("Agreement JSON altered after reopen:\norig=%s\ngot =%s", origAgJSON, reopenedAgJSON)
	}

	// 3. Concurrent RefreshQuota via l2.DB() alongside Reserve calls must not deadlock or race.
	reset := clk.Now().Add(time.Hour)
	if err := ConfigureQuotaAuthority(ctx, l2.DB(), QuotaAuthority{
		Account:    "acct-conc",
		Bucket:     "pro",
		Provider:   "elora",
		AllowGrant: true,
	}); err != nil {
		t.Fatalf("ConfigureQuotaAuthority: %v", err)
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for seq := uint64(1); seq <= 5; seq++ {
			if err := RefreshQuota(ctx, l2.DB(), Telemetry{
				Account:    "acct-conc",
				Bucket:     "pro",
				Reset:      reset,
				Provider:   "elora",
				Harness:    "nectere",
				Sequence:   seq,
				ObservedAt: clk.Now(),
				ExpiresAt:  clk.Now().Add(10 * time.Minute),
				Limit:      1000,
				Used:       0,
			}, clk.Now()); err != nil {
				t.Errorf("RefreshQuota seq %d: %v", seq, err)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 1; i <= 5; i++ {
			r := testRequest(fmt.Sprintf("conc-%d", i), "bob", fmt.Sprintf("ct-%d", i), 1, "elora", Isolated, 200, 128, 10, 50, dl)
			r.Job.Paid = &Allowance{Account: "acct-conc", Bucket: "pro", Reset: reset, Units: 10}
			d, err := l2.Reserve(ctx, r)
			if err != nil {
				t.Errorf("Reserve conc-%d: %v", i, err)
				continue
			}
			if err := VerifyDecision(d, pub); err != nil {
				t.Errorf("VerifyDecision conc-%d: %v", i, err)
			}
		}
	}()
	wg.Wait()
}

func TestLedger_SubprocessLockHelper(t *testing.T) {
	path := os.Getenv("NECTERE_TEST_LOCK_DB")
	keyHex := os.Getenv("NECTERE_TEST_LOCK_KEY")
	wantKind := os.Getenv("NECTERE_TEST_LOCK_EXPECT")
	if path == "" || keyHex == "" {
		return
	}
	keyBytes, err := hex.DecodeString(keyHex)
	if err != nil {
		t.Fatalf("decode key: %v", err)
	}
	machine := testMachine("mac-lock", Cooperative, 2000, 4096)
	l, err := OpenLedger(LedgerConfig{Path: path, Machine: machine, Key: ed25519.PrivateKey(keyBytes)})
	if err == nil {
		_ = l.Close()
		t.Fatalf("expected error in subprocess for %s, but OpenLedger succeeded", path)
	}
	wantErr := ErrLedgerLocked
	if wantKind == "hardlink" {
		wantErr = ErrHardlinkRejected
	}
	if !errors.Is(err, wantErr) {
		t.Fatalf("expected %v in subprocess for %s, got: %v", wantErr, path, err)
	}
}

func TestLedger_SubprocessCrashHelper(t *testing.T) {
	path := os.Getenv("NECTERE_TEST_CRASH_DB")
	keyHex := os.Getenv("NECTERE_TEST_CRASH_KEY")
	if path == "" || keyHex == "" {
		return
	}
	keyBytes, err := hex.DecodeString(keyHex)
	if err != nil {
		t.Fatalf("decode key: %v", err)
	}
	ctx := context.Background()
	now := time.Date(2026, 12, 14, 11, 0, 0, 0, time.UTC)
	machine := testMachine("elora-crash", Isolated, 1000, 1024)
	l, err := OpenLedger(LedgerConfig{
		Path:    path,
		Machine: machine,
		Key:     ed25519.PrivateKey(keyBytes),
		Now:     func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("OpenLedger in crash helper: %v", err)
	}
	if err := l.Ready(ctx); err != nil {
		t.Fatalf("Ready in crash helper: %v", err)
	}
	req := testRequest("crash-req-1", "alice", "crash-task", 1, "elora-crash", Isolated, 1000, 1024, 60, 200, now.Add(5*time.Minute))
	dec, err := l.Reserve(ctx, req)
	if err != nil || dec.State != Granted || dec.Fence != 1 {
		t.Fatalf("Reserve in crash helper: dec=%+v err=%v", dec, err)
	}
	// Exit abruptly without calling l.Close(), leaving committed grant in WAL.
	os.Exit(42)
}

func TestLedger_LockRejectsSymlinkAndHardlinkAliases(t *testing.T) {
	_, priv := testKeypair(t)
	machine := testMachine("mac-lock", Cooperative, 2000, 4096)
	baseDir := t.TempDir()
	realDir := filepath.Join(baseDir, "real")
	aliasDir := filepath.Join(baseDir, "alias")
	if err := os.MkdirAll(realDir, 0o700); err != nil {
		t.Fatalf("mkdir realDir: %v", err)
	}
	if err := os.MkdirAll(aliasDir, 0o700); err != nil {
		t.Fatalf("mkdir aliasDir: %v", err)
	}

	realDB := filepath.Join(realDir, "compute.db")
	l1, err := OpenLedger(LedgerConfig{Path: realDB, Machine: machine, Key: priv})
	if err != nil {
		t.Fatalf("OpenLedger realDB: %v", err)
	}

	// Simulate an ordinary descriptor open+close (os.ReadFile) of the database
	// by the owning process. This must NOT drop sole-process exclusion.
	if _, err := os.ReadFile(realDB); err != nil {
		t.Fatalf("ReadFile realDB: %v", err)
	}

	fileSym := filepath.Join(aliasDir, "sym.db")
	if err := os.Symlink(realDB, fileSym); err != nil {
		t.Fatalf("symlink file: %v", err)
	}
	dirSym := filepath.Join(baseDir, "dir-sym")
	if err := os.Symlink(realDir, dirSym); err != nil {
		t.Fatalf("symlink dir: %v", err)
	}
	dirSymDB := filepath.Join(dirSym, "compute.db")
	hardDB := filepath.Join(realDir, "hard.db")
	if err := os.Link(realDB, hardDB); err != nil {
		t.Fatalf("hardlink db: %v", err)
	}

	// Same-process opens via hardlink and symlinks while multiply linked must fail.
	if _, err := OpenLedger(LedgerConfig{Path: hardDB, Machine: machine, Key: priv}); !errors.Is(err, ErrHardlinkRejected) {
		t.Fatalf("same-process hardDB: got %v, want ErrHardlinkRejected", err)
	}
	// Cross-process open via hardlink after owner os.ReadFile must fail with ErrHardlinkRejected.
	keyHex := hex.EncodeToString(priv)
	{
		cmd := exec.Command(os.Args[0], "-test.run=^TestLedger_SubprocessLockHelper$")
		cmd.Env = append(os.Environ(),
			"NECTERE_TEST_LOCK_DB="+hardDB,
			"NECTERE_TEST_LOCK_KEY="+keyHex,
			"NECTERE_TEST_LOCK_EXPECT=hardlink",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("cross-process hardDB failed: %v\n%s", err, out)
		}
	}

	// Remove hardlink (restoring Nlink=1) and re-run os.ReadFile in owning process.
	if err := os.Remove(hardDB); err != nil {
		t.Fatalf("remove hardDB: %v", err)
	}
	if _, err := os.ReadFile(realDB); err != nil {
		t.Fatalf("second ReadFile realDB: %v", err)
	}

	// Same-process and cross-process opens via real path, file symlink, and dir symlink must all fail with ErrLedgerLocked.
	for _, alias := range []string{realDB, fileSym, dirSymDB} {
		if _, err := OpenLedger(LedgerConfig{Path: alias, Machine: machine, Key: priv}); !errors.Is(err, ErrLedgerLocked) {
			t.Fatalf("same-process alias %s: got %v, want ErrLedgerLocked", alias, err)
		}
		cmd := exec.Command(os.Args[0], "-test.run=^TestLedger_SubprocessLockHelper$")
		cmd.Env = append(os.Environ(),
			"NECTERE_TEST_LOCK_DB="+alias,
			"NECTERE_TEST_LOCK_KEY="+keyHex,
			"NECTERE_TEST_LOCK_EXPECT=locked",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("cross-process alias %s failed: %v\n%s", alias, err, out)
		}
	}

	if err := l1.Close(); err != nil {
		t.Fatalf("Close l1: %v", err)
	}

	// Opening via symlink after Close succeeds and blocks opening via real path.
	lSym, err := OpenLedger(LedgerConfig{Path: fileSym, Machine: machine, Key: priv})
	if err != nil {
		t.Fatalf("OpenLedger via symlink after close: %v", err)
	}
	if _, err := OpenLedger(LedgerConfig{Path: realDB, Machine: machine, Key: priv}); !errors.Is(err, ErrLedgerLocked) {
		t.Fatalf("realDB while symlink holds lock: got %v, want ErrLedgerLocked", err)
	}
	if err := lSym.Close(); err != nil {
		t.Fatalf("Close lSym: %v", err)
	}

	// Dangling symlink pointing to a not-yet-created DB file must resolve to the target identity.
	danglingTarget := filepath.Join(realDir, "dangling-target.db")
	danglingSym := filepath.Join(aliasDir, "dangling.db")
	if err := os.Symlink(danglingTarget, danglingSym); err != nil {
		t.Fatalf("dangling symlink: %v", err)
	}
	lDang, err := OpenLedger(LedgerConfig{Path: danglingSym, Machine: machine, Key: priv})
	if err != nil {
		t.Fatalf("OpenLedger via dangling symlink: %v", err)
	}
	defer lDang.Close()
	if _, err := OpenLedger(LedgerConfig{Path: danglingTarget, Machine: machine, Key: priv}); !errors.Is(err, ErrLedgerLocked) {
		t.Fatalf("danglingTarget while danglingSym holds lock: got %v, want ErrLedgerLocked", err)
	}
}

func TestLedger_AbruptCrashAliasReopen(t *testing.T) {
	ctx := context.Background()
	pub, priv := testKeypair(t)
	now := time.Date(2026, 12, 14, 11, 0, 0, 0, time.UTC)
	machine := testMachine("elora-crash", Isolated, 1000, 1024)
	baseDir := t.TempDir()
	realDB := filepath.Join(baseDir, "crash.db")

	// Launch subprocess that commits a full-slot grant into WAL and exits abruptly (exit code 42) without Close().
	cmd := exec.Command(os.Args[0], "-test.run=^TestLedger_SubprocessCrashHelper$")
	cmd.Env = append(os.Environ(),
		"NECTERE_TEST_CRASH_DB="+realDB,
		"NECTERE_TEST_CRASH_KEY="+hex.EncodeToString(priv),
	)
	out, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 42 {
		t.Fatalf("expected crash subprocess exit code 42, got err=%v\n%s", err, out)
	}

	// 1. Opening a hardlink to the crashed DB must fail closed (prevents missing realDB-wal).
	hardDB := filepath.Join(baseDir, "crash-hard.db")
	if err := os.Link(realDB, hardDB); err != nil {
		t.Fatalf("Link hardDB: %v", err)
	}
	if _, err := OpenLedger(LedgerConfig{Path: hardDB, Machine: machine, Key: priv, Now: func() time.Time { return now }}); !errors.Is(err, ErrHardlinkRejected) {
		t.Fatalf("expected ErrHardlinkRejected on hardlink after crash, got %v", err)
	}
	if err := os.Remove(hardDB); err != nil {
		t.Fatalf("Remove hardDB: %v", err)
	}

	// 2. Reopening via a symlink resolves to canonical realDB, recovers realDB-wal,
	// preserves the committed grant, and refuses overlapping work.
	symDB := filepath.Join(baseDir, "crash-sym.db")
	if err := os.Symlink(realDB, symDB); err != nil {
		t.Fatalf("Symlink symDB: %v", err)
	}
	lSym, err := OpenLedger(LedgerConfig{Path: symDB, Machine: machine, Key: priv, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("reopen via symlink after abrupt crash: %v", err)
	}
	active, err := lSym.Active(ctx)
	if err != nil || len(active) != 1 || active[0].Request.Job.Request.RequestID != "crash-req-1" || active[0].Fence != 1 {
		t.Fatalf("expected recovered hold fence=1 via symlink, got active=%+v err=%v", active, err)
	}
	if err := VerifyDecision(active[0], pub); err != nil {
		t.Fatalf("VerifyDecision recovered hold: %v", err)
	}
	if err := lSym.Ready(ctx); err != nil {
		t.Fatalf("Ready after crash recovery: %v", err)
	}
	overlapReq := testRequest("overlap-req", "bob", "other", 1, "elora-crash", Isolated, 1000, 1024, 60, 200, now.Add(5*time.Minute))
	overlapDec, err := lSym.Reserve(ctx, overlapReq)
	if err != nil || overlapDec.State != Denied {
		t.Fatalf("expected overlapping request to be denied after crash recovery, got dec=%+v err=%v", overlapDec, err)
	}
	if err := lSym.Close(); err != nil {
		t.Fatalf("Close lSym: %v", err)
	}

	// 3. Abrupt crash followed IMMEDIATELY by ln+rm rename (NO clean Close in between):
	// because OpenLedger checkpoints ledger_meta into the main DB file on every open,
	// movedDB still sees canonical_path == crashDB2 and must fail with ErrPathMismatch.
	crashDB2 := filepath.Join(baseDir, "crash2.db")
	cmd2 := exec.Command(os.Args[0], "-test.run=^TestLedger_SubprocessCrashHelper$")
	cmd2.Env = append(os.Environ(),
		"NECTERE_TEST_CRASH_DB="+crashDB2,
		"NECTERE_TEST_CRASH_KEY="+hex.EncodeToString(priv),
	)
	out2, err2 := cmd2.CombinedOutput()
	var exitErr2 *exec.ExitError
	if !errors.As(err2, &exitErr2) || exitErr2.ExitCode() != 42 {
		t.Fatalf("expected second crash subprocess exit code 42, got err=%v\n%s", err2, out2)
	}
	movedDB := filepath.Join(baseDir, "moved.db")
	if err := os.Link(crashDB2, movedDB); err != nil {
		t.Fatalf("Link movedDB: %v", err)
	}
	if err := os.Remove(crashDB2); err != nil {
		t.Fatalf("Remove crashDB2: %v", err)
	}
	if _, err := OpenLedger(LedgerConfig{Path: movedDB, Machine: machine, Key: priv, Now: func() time.Time { return now }}); !errors.Is(err, ErrPathMismatch) {
		t.Fatalf("expected ErrPathMismatch after abrupt crash + immediate ln+rm rename, got %v", err)
	}
}

func TestLedger_UnlinkedLockSidecarStillBlocksSecondProcess(t *testing.T) {
	_, priv := testKeypair(t)
	machine := testMachine("mac-lock", Cooperative, 2000, 4096)
	realDB := filepath.Join(t.TempDir(), "sidecar.db")

	l1, err := OpenLedger(LedgerConfig{Path: realDB, Machine: machine, Key: priv})
	if err != nil {
		t.Fatalf("OpenLedger l1: %v", err)
	}
	defer l1.Close()

	// A duplicate attempt in the same process must leave SQLite's POSIX
	// locks intact before the sidecar disappears.
	alias := realDB + ".alias"
	if err := os.Symlink(realDB, alias); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{realDB, alias} {
		if d, err := OpenLedger(LedgerConfig{Path: path, Machine: machine, Key: priv}); !errors.Is(err, ErrLedgerLocked) {
			if d != nil {
				d.Close()
			}
			t.Fatalf("duplicate open via %s: %v", path, err)
		}
	}
	// Unlink the .lock sidecar while the owner is still running.
	if err := os.Remove(realDB + ".lock"); err != nil {
		t.Fatalf("remove .lock sidecar: %v", err)
	}

	// A second process opening realDB must STILL be rejected by SQLite's
	// EXCLUSIVE lock on the database file itself.
	cmd := exec.Command(os.Args[0], "-test.run=^TestLedger_SubprocessLockHelper$")
	cmd.Env = append(os.Environ(),
		"NECTERE_TEST_LOCK_DB="+realDB,
		"NECTERE_TEST_LOCK_KEY="+hex.EncodeToString(priv),
		"NECTERE_TEST_LOCK_EXPECT=locked",
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("cross-process open after unlinking .lock failed: %v\n%s", err, out)
	}
}

func TestLedger_CombinedReadFileAndUnlinkedLockStillBlocksSecondProcess(t *testing.T) {
	_, priv := testKeypair(t)
	machine := testMachine("mac-lock", Cooperative, 2000, 4096)
	baseDir := t.TempDir()
	realDir := filepath.Join(baseDir, "dbdir")
	aliasDir := filepath.Join(baseDir, "alias")
	if err := os.MkdirAll(realDir, 0o700); err != nil {
		t.Fatalf("mkdir realDir: %v", err)
	}
	if err := os.MkdirAll(aliasDir, 0o700); err != nil {
		t.Fatalf("mkdir aliasDir: %v", err)
	}
	realDB := filepath.Join(realDir, "combined.db")
	aliasDB := filepath.Join(aliasDir, "combined-sym.db")

	l1, err := OpenLedger(LedgerConfig{Path: realDB, Machine: machine, Key: priv})
	if err != nil {
		t.Fatalf("OpenLedger l1: %v", err)
	}
	if err := os.Symlink(realDB, aliasDB); err != nil {
		t.Fatalf("symlink aliasDB: %v", err)
	}

	// 1. Trigger duplicate same-process opens via real path and symlink.
	for _, p := range []string{realDB, aliasDB} {
		if d, err := OpenLedger(LedgerConfig{Path: p, Machine: machine, Key: priv}); !errors.Is(err, ErrLedgerLocked) {
			if d != nil {
				_ = d.Close()
			}
			t.Fatalf("duplicate open via %s: got %v, want ErrLedgerLocked", p, err)
		}
	}

	// 2. Perform an ordinary os.ReadFile(realDB) in the owning process (which
	// closes an fd on the DB inode and drops process-owned POSIX fcntl locks).
	if _, err := os.ReadFile(realDB); err != nil {
		t.Fatalf("ReadFile realDB: %v", err)
	}

	// 3. Unlink the .lock sidecar while the owner is still running.
	if err := os.Remove(realDB + ".lock"); err != nil {
		t.Fatalf("remove .lock sidecar: %v", err)
	}

	// 4. Cross-process opens via BOTH realDB and symlink aliasDB must STILL fail
	// with ErrLedgerLocked thanks to the non-unlinkable primary BSD flock.
	keyHex := hex.EncodeToString(priv)
	for _, target := range []string{realDB, aliasDB} {
		cmd := exec.Command(os.Args[0], "-test.run=^TestLedger_SubprocessLockHelper$")
		cmd.Env = append(os.Environ(),
			"NECTERE_TEST_LOCK_DB="+target,
			"NECTERE_TEST_LOCK_KEY="+keyHex,
			"NECTERE_TEST_LOCK_EXPECT=locked",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("cross-process open after ReadFile + unlink(.lock) via %s failed: %v\n%s", target, err, out)
		}
	}

	// 5. After owner Close, reopening succeeds cleanly.
	if err := l1.Close(); err != nil {
		t.Fatalf("Close l1: %v", err)
	}
	l2, err := OpenLedger(LedgerConfig{Path: realDB, Machine: machine, Key: priv})
	if err != nil {
		t.Fatalf("reopen after close: %v", err)
	}
	defer l2.Close()
}

func TestLedger_QuoteFailsClosedOnTamperAndFailedReady(t *testing.T) {
	ctx := context.Background()
	_, priv := testKeypair(t)
	clk := newTestClock(time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC))
	dl := clk.Now().Add(5 * time.Minute)
	machine := testMachine("elora", Isolated, 2000, 4096)

	t.Run("quote_direct_after_signature_tamper", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "quote-tamper.db")
		l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
		if err != nil {
			t.Fatalf("OpenLedger: %v", err)
		}
		defer l.Close()
		if err := l.Ready(ctx); err != nil {
			t.Fatalf("Ready: %v", err)
		}
		req := testRequest("qt-1", "alice", "t1", 1, "elora", Isolated, 1000, 1024, 60, 200, dl)
		if d, err := l.Reserve(ctx, req); err != nil || d.State != Granted {
			t.Fatalf("Reserve: dec=%+v err=%v", d, err)
		}
		q, err := l.Quote(ctx)
		if err != nil || q.FreeCPU != 1000 {
			t.Fatalf("Quote before tamper: q=%+v err=%v", q, err)
		}

		// Tamper the persisted signature in SQLite.
		badSig := make([]byte, ed25519.SignatureSize)
		if _, err := l.DB().Exec(`UPDATE decisions SET signature = ? WHERE request_id = ?`, badSig, "qt-1"); err != nil {
			t.Fatalf("tamper signature: %v", err)
		}

		// Quote must reverify authoritative state and fail closed with ErrCorruptLedger.
		if _, err := l.Quote(ctx); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Quote after signature tamper: got %v, want ErrCorruptLedger", err)
		}
		// Failed Quote must also clear ready so subsequent Quote/Reserve fail closed.
		if _, err := l.Quote(ctx); !errors.Is(err, ErrNotReady) {
			t.Fatalf("second Quote after failed reverification: got %v, want ErrNotReady", err)
		}
	})

	t.Run("failed_ready_clears_ready_and_blocks_quote", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "ready-tamper.db")
		l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
		if err != nil {
			t.Fatalf("OpenLedger: %v", err)
		}
		defer l.Close()
		if err := l.Ready(ctx); err != nil {
			t.Fatalf("Ready: %v", err)
		}
		req := testRequest("rt-1", "alice", "t1", 1, "elora", Isolated, 1000, 1024, 60, 200, dl)
		if d, err := l.Reserve(ctx, req); err != nil || d.State != Granted {
			t.Fatalf("Reserve: dec=%+v err=%v", d, err)
		}

		// Tamper the persisted signature in SQLite.
		badSig := make([]byte, ed25519.SignatureSize)
		if _, err := l.DB().Exec(`UPDATE decisions SET signature = ? WHERE request_id = ?`, badSig, "rt-1"); err != nil {
			t.Fatalf("tamper signature: %v", err)
		}

		// Re-calling Ready must detect corruption AND clear l.ready = false.
		if err := l.Ready(ctx); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Ready after signature tamper: got %v, want ErrCorruptLedger", err)
		}
		// Quote must now fail closed (ErrNotReady) rather than advertising cached capacity.
		if _, err := l.Quote(ctx); !errors.Is(err, ErrNotReady) {
			t.Fatalf("Quote after failed Ready: got %v, want ErrNotReady", err)
		}
	})
}

func TestLedger_MissingMetadataOnExistingSchemaRejected(t *testing.T) {
	ctx := context.Background()
	_, priv := testKeypair(t)
	clk := newTestClock(time.Date(2026, 12, 14, 16, 0, 0, 0, time.UTC))
	dl := clk.Now().Add(5 * time.Minute)
	machine := testMachine("elora", Isolated, 2000, 4096)

	t.Run("missing_meta_and_sole_running_decision", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "lost-meta.db")
		l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
		if err != nil {
			t.Fatalf("OpenLedger: %v", err)
		}
		if err := l.Ready(ctx); err != nil {
			t.Fatalf("Ready: %v", err)
		}
		req := testRequest("run-only", "alice", "t1", 1, "elora", Isolated, 1000, 1024, 60, 200, dl)
		d, err := l.Reserve(ctx, req)
		if err != nil || d.State != Granted {
			t.Fatalf("Reserve: dec=%+v err=%v", d, err)
		}
		if _, err := l.Begin(ctx, "run-only", d.Fence); err != nil {
			t.Fatalf("Begin: %v", err)
		}

		// Delete both ledger_meta and the sole running decision (leaving 0 charges
		// on an established schema). Reopen MUST fail closed instead of re-initializing.
		if _, err := l.DB().Exec(`DELETE FROM decisions; DELETE FROM ledger_meta;`); err != nil {
			t.Fatalf("delete meta and decisions: %v", err)
		}
		if err := l.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now}); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("reopen after missing ledger_meta + decisions: got %v, want ErrCorruptLedger", err)
		}
	})

	t.Run("missing_meta_on_empty_established_schema", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "lost-meta-empty.db")
		l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
		if err != nil {
			t.Fatalf("OpenLedger: %v", err)
		}
		if _, err := l.DB().Exec(`DELETE FROM ledger_meta;`); err != nil {
			t.Fatalf("delete meta: %v", err)
		}
		if err := l.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now}); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("reopen after deleting ledger_meta on empty schema: got %v, want ErrCorruptLedger", err)
		}
	})
}

func TestLedger_ContextCancellationPreservesReadiness(t *testing.T) {
	ctx := context.Background()
	_, priv := testKeypair(t)
	clk := newTestClock(time.Date(2026, 12, 14, 17, 0, 0, 0, time.UTC))
	dl := clk.Now().Add(5 * time.Minute)
	machine := testMachine("elora", Isolated, 2000, 4096)
	dbPath := filepath.Join(t.TempDir(), "cancel.db")

	l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
	if err != nil {
		t.Fatalf("OpenLedger: %v", err)
	}
	defer l.Close()
	if err := l.Ready(ctx); err != nil {
		t.Fatalf("Ready: %v", err)
	}
	req1 := testRequest("c-1", "alice", "t1", 1, "elora", Isolated, 1000, 1024, 60, 200, dl)
	if d, err := l.Reserve(ctx, req1); err != nil || d.State != Granted {
		t.Fatalf("Reserve c-1: dec=%+v err=%v", d, err)
	}

	// 1. loadVerifiedStateTx with canceled context returns context.Canceled, NOT ErrCorruptLedger.
	tx, err := l.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	canceledCtx, cancelNow := context.WithCancel(ctx)
	cancelNow()
	if _, _, _, _, err := l.loadVerifiedStateTx(canceledCtx, tx, true); !errors.Is(err, context.Canceled) || errors.Is(err, ErrCorruptLedger) {
		_ = tx.Rollback()
		t.Fatalf("loadVerifiedStateTx(canceledCtx): got %v, want context.Canceled (not ErrCorruptLedger)", err)
	}

	// 2. While tx holds the sole DB pool connection, Quote and Ready with short
	// deadlines pass their initial ctx.Err() checks and time out inside BeginTx.
	// Neither may misclassify the timeout as ErrCorruptLedger or clear l.ready.
	qTimeoutCtx, cancelQ := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancelQ()
	if _, err := l.Quote(qTimeoutCtx); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrCorruptLedger) {
		_ = tx.Rollback()
		t.Fatalf("Quote(timeout): got %v, want context.DeadlineExceeded (not ErrCorruptLedger)", err)
	}
	rTimeoutCtx, cancelR := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancelR()
	if err := l.Ready(rTimeoutCtx); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrCorruptLedger) {
		_ = tx.Rollback()
		t.Fatalf("Ready(timeout): got %v, want context.DeadlineExceeded (not ErrCorruptLedger)", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback tx: %v", err)
	}

	// 3. Authority remains ready without calling Ready() again: Quote, Reserve, and Begin succeed.
	q, err := l.Quote(ctx)
	if err != nil || q.FreeCPU != 1000 {
		t.Fatalf("Quote after transient timeouts: q=%+v err=%v", q, err)
	}
	req2 := testRequest("c-2", "bob", "t2", 1, "elora", Isolated, 1000, 1024, 60, 200, dl)
	d2, err := l.Reserve(ctx, req2)
	if err != nil || d2.State != Granted {
		t.Fatalf("Reserve after transient timeouts: d2=%+v err=%v", d2, err)
	}
	if run2, err := l.Begin(ctx, "c-2", d2.Fence); err != nil || run2.State != Running {
		t.Fatalf("Begin after transient timeouts: run2=%+v err=%v", run2, err)
	}
}

func TestLedger_PaidQuotaReservationTamperAndDeletionBlocked(t *testing.T) {
	ctx := context.Background()
	_, priv := testKeypair(t)
	clk := newTestClock(time.Date(2026, 12, 14, 18, 0, 0, 0, time.UTC))
	reset := clk.Now().Add(time.Hour)
	dl := clk.Now().Add(5 * time.Minute)
	machine := testMachine("elora", Isolated, 4000, 8192)

	setupPaid := func(t *testing.T) (*Ledger, string) {
		t.Helper()
		dbPath := filepath.Join(t.TempDir(), "paid-integrity.db")
		l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
		if err != nil {
			t.Fatalf("OpenLedger: %v", err)
		}
		if err := l.Ready(ctx); err != nil {
			t.Fatalf("Ready: %v", err)
		}
		if err := ConfigureQuotaAuthority(ctx, l.DB(), QuotaAuthority{
			Account:    "acct-check",
			Bucket:     "pro",
			Provider:   "elora",
			AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority: %v", err)
		}
		if err := RefreshQuota(ctx, l.DB(), Telemetry{
			Account:    "acct-check",
			Bucket:     "pro",
			Reset:      reset,
			Provider:   "elora",
			Harness:    "nectere",
			Sequence:   1,
			ObservedAt: clk.Now(),
			ExpiresAt:  clk.Now().Add(10 * time.Minute),
			Limit:      100,
			Used:       0,
		}, clk.Now()); err != nil {
			t.Fatalf("RefreshQuota: %v", err)
		}
		req := testRequest("pq-1", "alice", "t1", 1, "elora", Isolated, 1000, 1024, 60, 200, dl)
		req.Job.Paid = &Allowance{Account: "acct-check", Bucket: "pro", Reset: reset, Units: 60}
		if d, err := l.Reserve(ctx, req); err != nil || d.State != Granted {
			t.Fatalf("Reserve pq-1: dec=%+v err=%v", d, err)
		}
		return l, dbPath
	}

	t.Run("deleted_quota_reservation_blocks_double_spend_and_reopen", func(t *testing.T) {
		l, dbPath := setupPaid(t)
		if _, err := l.DB().Exec(`DELETE FROM quota_reservations WHERE reservation_id = ?`, "pq-1"); err != nil {
			t.Fatalf("delete quota reservation: %v", err)
		}

		// Attempting another paid grant for 60 units must fail closed (not double-spend).
		req2 := testRequest("pq-2", "bob", "t2", 1, "elora", Isolated, 1000, 1024, 60, 200, dl)
		req2.Job.Paid = &Allowance{Account: "acct-check", Bucket: "pro", Reset: reset, Units: 60}
		if _, err := l.Reserve(ctx, req2); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Reserve after deleting quota_reservations row: got %v, want ErrCorruptLedger", err)
		}
		if _, err := l.Status(ctx, "pq-1"); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Status after deleting quota_reservations row: got %v, want ErrCorruptLedger", err)
		}
		if _, err := l.Quote(ctx); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Quote after deleting quota_reservations row: got %v, want ErrCorruptLedger", err)
		}
		_ = l.Close()
		if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now}); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("OpenLedger after deleting quota_reservations row: got %v, want ErrCorruptLedger", err)
		}
	})

	t.Run("altered_quota_reservation_units_blocked", func(t *testing.T) {
		l, dbPath := setupPaid(t)
		if _, err := l.DB().Exec(`UPDATE quota_reservations SET units = 1 WHERE reservation_id = ?`, "pq-1"); err != nil {
			t.Fatalf("tamper quota reservation units: %v", err)
		}
		if _, err := l.Quote(ctx); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Quote after altering quota_reservations units: got %v, want ErrCorruptLedger", err)
		}
		_ = l.Close()
		if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now}); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("OpenLedger after altering quota_reservations units: got %v, want ErrCorruptLedger", err)
		}
	})

	t.Run("orphan_quota_reservation_rejected_on_admission_and_reopen", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "paid-orphan.db")
		l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
		if err != nil {
			t.Fatalf("OpenLedger: %v", err)
		}
		if err := l.Ready(ctx); err != nil {
			t.Fatalf("Ready: %v", err)
		}
		// Insert an orphan quota_reservations row for a brand-new request ID with NO
		// authority or telemetry configured. Without 1-to-1 bijection verification,
		// reservePaid would accept the matching row before checking authorization.
		if _, err := l.DB().Exec(
			`INSERT INTO quota_reservations (reservation_id, account, bucket, reset_ns, units, base_used, created_at_ns) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			"orphan-paid", "acct-unauth", "pro", reset.UTC().UnixNano(), 25, 0, clk.Now().UTC().UnixNano(),
		); err != nil {
			t.Fatalf("insert orphan quota reservation: %v", err)
		}

		orphanReq := testRequest("orphan-paid", "mallory", "t-orphan", 1, "elora", Isolated, 1000, 1024, 60, 200, dl)
		orphanReq.Job.Paid = &Allowance{Account: "acct-unauth", Bucket: "pro", Reset: reset, Units: 25}
		if _, err := l.Reserve(ctx, orphanReq); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Reserve with orphan quota_reservations row: got %v, want ErrCorruptLedger", err)
		}
		if _, err := l.Quote(ctx); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Quote with orphan quota_reservations row: got %v, want ErrCorruptLedger", err)
		}
		_ = l.Close()
		if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now}); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("OpenLedger with orphan quota_reservations row: got %v, want ErrCorruptLedger", err)
		}
	})

	t.Run("reduced_base_used_below_floor_and_altered_created_at_blocked", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "paid-floor.db")
		l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
		if err != nil {
			t.Fatalf("OpenLedger: %v", err)
		}
		if err := l.Ready(ctx); err != nil {
			t.Fatalf("Ready: %v", err)
		}
		if err := ConfigureQuotaAuthority(ctx, l.DB(), QuotaAuthority{
			Account:    "acct-floor",
			Bucket:     "pro",
			Provider:   "elora",
			AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority: %v", err)
		}
		if err := RefreshQuota(ctx, l.DB(), Telemetry{
			Account:    "acct-floor",
			Bucket:     "pro",
			Reset:      reset,
			Provider:   "elora",
			Harness:    "nectere",
			Sequence:   1,
			ObservedAt: clk.Now(),
			ExpiresAt:  clk.Now().Add(10 * time.Minute),
			Limit:      100,
			Used:       50,
		}, clk.Now()); err != nil {
			t.Fatalf("RefreshQuota: %v", err)
		}
		req1 := testRequest("pf-1", "alice", "t1", 1, "elora", Isolated, 1000, 1024, 60, 200, dl)
		req1.Job.Paid = &Allowance{Account: "acct-floor", Bucket: "pro", Reset: reset, Units: 30}
		if d, err := l.Reserve(ctx, req1); err != nil || d.State != Granted {
			t.Fatalf("Reserve pf-1: dec=%+v err=%v", d, err)
		}

		// Reducing base_used from 50 to 0 must be rejected (prevents double-allocating 30 more).
		if _, err := l.DB().Exec(`UPDATE quota_reservations SET base_used = 0 WHERE reservation_id = ?`, "pf-1"); err != nil {
			t.Fatalf("reduce base_used: %v", err)
		}
		req2 := testRequest("pf-2", "bob", "t2", 1, "elora", Isolated, 1000, 1024, 60, 200, dl)
		req2.Job.Paid = &Allowance{Account: "acct-floor", Bucket: "pro", Reset: reset, Units: 30}
		if _, err := l.Reserve(ctx, req2); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Reserve after reducing base_used below floor: got %v, want ErrCorruptLedger", err)
		}
		// Restore base_used=50, then tamper created_at_ns -> must ALSO be rejected.
		if _, err := l.DB().Exec(`UPDATE quota_reservations SET base_used = 50, created_at_ns = created_at_ns - 1 WHERE reservation_id = ?`, "pf-1"); err != nil {
			t.Fatalf("tamper created_at_ns: %v", err)
		}
		if _, err := l.Quote(ctx); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Quote after altering created_at_ns: got %v, want ErrCorruptLedger", err)
		}
		_ = l.Close()
		if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now}); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("OpenLedger after altering created_at_ns: got %v, want ErrCorruptLedger", err)
		}
	})

	t.Run("legitimate_delayed_usage_refresh_raises_base_used_and_passes", func(t *testing.T) {
		c := newTestClock(time.Date(2026, 12, 14, 18, 0, 0, 0, time.UTC))
		rWin := c.Now().Add(time.Hour)
		dlWin := c.Now().Add(5 * time.Minute)
		dbPath := filepath.Join(t.TempDir(), "paid-delayed-refresh.db")
		l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: c.Now})
		if err != nil {
			t.Fatalf("OpenLedger: %v", err)
		}
		if err := l.Ready(ctx); err != nil {
			t.Fatalf("Ready: %v", err)
		}
		if err := ConfigureQuotaAuthority(ctx, l.DB(), QuotaAuthority{
			Account:    "acct-delay",
			Bucket:     "pro",
			Provider:   "elora",
			AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority: %v", err)
		}
		t0 := c.Now()
		if err := RefreshQuota(ctx, l.DB(), Telemetry{
			Account:    "acct-delay",
			Bucket:     "pro",
			Reset:      rWin,
			Provider:   "elora",
			Harness:    "nectere",
			Sequence:   1,
			ObservedAt: t0,
			ExpiresAt:  t0.Add(10 * time.Minute),
			Limit:      100,
			Used:       20,
		}, t0); err != nil {
			t.Fatalf("RefreshQuota seq 1: %v", err)
		}

		// Reserve 30 units at t0+10s -> created_at_ns = t0+10s, base_used = 20.
		c.Advance(10 * time.Second)
		req1 := testRequest("pd-1", "alice", "t1", 1, "elora", Isolated, 1000, 1024, 60, 200, dlWin)
		req1.Job.Paid = &Allowance{Account: "acct-delay", Bucket: "pro", Reset: rWin, Units: 30}
		if d, err := l.Reserve(ctx, req1); err != nil || d.State != Granted {
			t.Fatalf("Reserve pd-1: dec=%+v err=%v", d, err)
		}

		// At t0+12s, delayed aggregate telemetry observed at t0+5s (BEFORE created_at_ns!)
		// reports Used=40, triggering quota.go's UPDATE quota_reservations SET base_used = 40.
		c.Advance(2 * time.Second)
		if err := RefreshQuota(ctx, l.DB(), Telemetry{
			Account:    "acct-delay",
			Bucket:     "pro",
			Reset:      rWin,
			Provider:   "elora",
			Harness:    "nectere",
			Sequence:   2,
			ObservedAt: t0.Add(5 * time.Second),
			ExpiresAt:  t0.Add(10 * time.Minute),
			Limit:      100,
			Used:       40,
		}, c.Now()); err != nil {
			t.Fatalf("RefreshQuota seq 2 (delayed): %v", err)
		}
		var updatedBase int64
		if err := l.DB().QueryRow(`SELECT base_used FROM quota_reservations WHERE reservation_id = ?`, "pd-1").Scan(&updatedBase); err != nil {
			t.Fatalf("read updated base_used: %v", err)
		}
		if updatedBase != 40 {
			t.Fatalf("expected delayed RefreshQuota to raise base_used from 20 to 40, got %d", updatedBase)
		}

		// Ledger must accept the legitimate base_used increase, deny 31 units (40+30+31 > 100),
		// grant 30 units (40+30+30 == 100), and reopen cleanly.
		if _, err := l.Quote(ctx); err != nil {
			t.Fatalf("Quote after delayed base_used increase: %v", err)
		}
		reqOver := testRequest("pd-over", "bob", "t2", 1, "elora", Isolated, 1000, 1024, 60, 200, dlWin)
		reqOver.Job.Paid = &Allowance{Account: "acct-delay", Bucket: "pro", Reset: rWin, Units: 31}
		if d, err := l.Reserve(ctx, reqOver); err != nil || d.State != Denied {
			t.Fatalf("expected denial for 31 units (committed=70/100), got dec=%+v err=%v", d, err)
		}
		reqFit := testRequest("pd-fit", "bob", "t3", 1, "elora", Isolated, 1000, 1024, 60, 200, dlWin)
		reqFit.Job.Paid = &Allowance{Account: "acct-delay", Bucket: "pro", Reset: rWin, Units: 30}
		if d, err := l.Reserve(ctx, reqFit); err != nil || d.State != Granted {
			t.Fatalf("expected grant for 30 units (committed=70+30==100), got dec=%+v err=%v", d, err)
		}
		if err := l.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		l2, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: c.Now})
		if err != nil {
			t.Fatalf("reopen after delayed RefreshQuota: %v", err)
		}
		// Extend with a subsequent matching 30-unit usage report while aggregate
		// Used remains 40 (reconciling pd-1), then roll base_used back from 40
		// to its initial admission value 20: authenticated ratchet must reject it!
		c.Advance(2 * time.Second)
		if err := RefreshQuota(ctx, l2.DB(), Telemetry{
			Account:    "acct-delay",
			Bucket:     "pro",
			Reset:      rWin,
			Provider:   "elora",
			Harness:    "nectere",
			Sequence:   3,
			ObservedAt: t0.Add(11 * time.Second),
			ExpiresAt:  t0.Add(10 * time.Minute),
			Limit:      100,
			Used:       40,
			Usage:      []UsageReport{{ID: "pd-1", Harness: "nectere", Units: 30}},
		}, c.Now()); err != nil {
			t.Fatalf("RefreshQuota seq 3 (reconcile pd-1): %v", err)
		}
		if err := l2.Ready(ctx); err != nil {
			t.Fatalf("Ready l2: %v", err)
		}
		if _, err := l2.DB().Exec(`UPDATE quota_reservations SET base_used = 20 WHERE reservation_id = ?`, "pd-1"); err != nil {
			t.Fatalf("rollback base_used from 40 to 20: %v", err)
		}
		reqOverAfterReconcile := testRequest("pd-over-reconcile", "carol", "t4", 1, "elora", Isolated, 1000, 1024, 60, 200, dlWin)
		reqOverAfterReconcile.Job.Paid = &Allowance{Account: "acct-delay", Bucket: "pro", Reset: rWin, Units: 31}
		if _, err := l2.Reserve(ctx, reqOverAfterReconcile); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Reserve after rolling back refreshed base_used: got %v, want ErrCorruptLedger", err)
		}
		if _, err := l2.Quote(ctx); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Quote after rolling back refreshed base_used: got %v, want ErrCorruptLedger", err)
		}
		_ = l2.Close()
		if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: c.Now}); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("OpenLedger after rolling back refreshed base_used: got %v, want ErrCorruptLedger", err)
		}
	})

	t.Run("consecutive_refreshes_authenticate_baseline_without_intervening_ledger_call", func(t *testing.T) {
		c := newTestClock(time.Date(2026, 12, 14, 18, 30, 0, 0, time.UTC))
		rWin := c.Now().Add(time.Hour)
		dlWin := c.Now().Add(5 * time.Minute)
		dbPath := filepath.Join(t.TempDir(), "paid-consecutive-refresh.db")
		l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: c.Now})
		if err != nil {
			t.Fatalf("OpenLedger: %v", err)
		}
		if err := l.Ready(ctx); err != nil {
			t.Fatalf("Ready: %v", err)
		}
		if err := ConfigureQuotaAuthority(ctx, l.DB(), QuotaAuthority{
			Account:    "acct-consec",
			Bucket:     "pro",
			Provider:   "elora",
			AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority: %v", err)
		}
		t0 := c.Now()
		if err := RefreshQuota(ctx, l.DB(), Telemetry{
			Account:    "acct-consec",
			Bucket:     "pro",
			Reset:      rWin,
			Provider:   "elora",
			Harness:    "nectere",
			Sequence:   1,
			ObservedAt: t0,
			ExpiresAt:  t0.Add(10 * time.Minute),
			Limit:      100,
			Used:       20,
		}, t0); err != nil {
			t.Fatalf("RefreshQuota seq 1: %v", err)
		}

		// Reserve 30 units at t0+10s -> created_at_ns = t0+10s, base_used = 20.
		c.Advance(10 * time.Second)
		req1 := testRequest("pd-c1", "alice", "t1", 1, "elora", Isolated, 1000, 1024, 60, 200, dlWin)
		req1.Job.Paid = &Allowance{Account: "acct-consec", Bucket: "pro", Reset: rWin, Units: 30}
		if d, err := l.Reserve(ctx, req1); err != nil || d.State != Granted {
			t.Fatalf("Reserve pd-c1: dec=%+v err=%v", d, err)
		}

		// Perform RefreshQuota seq 2 (delayed observation raising base_used 20->40)
		// and RefreshQuota seq 3 (reconciling pd-c1 with 30 units while aggregate Used=40)
		// CONSECUTIVELY with ZERO intervening Ledger calls!
		c.Advance(2 * time.Second)
		if err := RefreshQuota(ctx, l.DB(), Telemetry{
			Account:    "acct-consec",
			Bucket:     "pro",
			Reset:      rWin,
			Provider:   "elora",
			Harness:    "nectere",
			Sequence:   2,
			ObservedAt: t0.Add(5 * time.Second),
			ExpiresAt:  t0.Add(10 * time.Minute),
			Limit:      100,
			Used:       40,
		}, c.Now()); err != nil {
			t.Fatalf("RefreshQuota seq 2: %v", err)
		}

		// Verify the raised baseline was authenticated inside RefreshQuota seq 2's
		// own transaction without any intervening Ledger call.
		var sealedFloor int64
		if err := l.DB().QueryRow(`SELECT paid_base_used_floor FROM decisions WHERE request_id = ?`, "pd-c1").Scan(&sealedFloor); err != nil {
			t.Fatalf("query paid_base_used_floor after seq 2: %v", err)
		}
		if sealedFloor != 40 {
			t.Fatalf("expected RefreshQuota seq 2 to seal paid_base_used_floor=40 atomically, got %d", sealedFloor)
		}

		c.Advance(2 * time.Second)
		if err := RefreshQuota(ctx, l.DB(), Telemetry{
			Account:    "acct-consec",
			Bucket:     "pro",
			Reset:      rWin,
			Provider:   "elora",
			Harness:    "nectere",
			Sequence:   3,
			ObservedAt: t0.Add(11 * time.Second),
			ExpiresAt:  t0.Add(10 * time.Minute),
			Limit:      100,
			Used:       40,
			Usage:      []UsageReport{{ID: "pd-c1", Harness: "nectere", Units: 30}},
		}, c.Now()); err != nil {
			t.Fatalf("RefreshQuota seq 3: %v", err)
		}

		// Roll quota_reservations.base_used back from 40 to 20 (the initial admission value).
		// Without atomic baseline sealing in seq 2, committed would compute max(40, 20+30)=50
		// and wrongly allow 31 more units (101/100). With atomic sealing, every read/admission
		// and reopen must fail closed with ErrCorruptLedger.
		if _, err := l.DB().Exec(`UPDATE quota_reservations SET base_used = 20 WHERE reservation_id = ?`, "pd-c1"); err != nil {
			t.Fatalf("rollback base_used to 20: %v", err)
		}
		reqOver := testRequest("pd-c-over", "bob", "t2", 1, "elora", Isolated, 1000, 1024, 60, 200, dlWin)
		reqOver.Job.Paid = &Allowance{Account: "acct-consec", Bucket: "pro", Reset: rWin, Units: 31}
		if _, err := l.Reserve(ctx, reqOver); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Reserve after consecutive-refresh rollback: got %v, want ErrCorruptLedger", err)
		}
		if _, err := l.Quote(ctx); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Quote after consecutive-refresh rollback: got %v, want ErrCorruptLedger", err)
		}
		if _, err := l.Status(ctx, "pd-c1"); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Status after consecutive-refresh rollback: got %v, want ErrCorruptLedger", err)
		}
		_ = l.Close()
		if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: c.Now}); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("OpenLedger after consecutive-refresh rollback: got %v, want ErrCorruptLedger", err)
		}
	})

	t.Run("refresh_ratchet_fails_closed_and_rolls_back_on_corrupt_ledger", func(t *testing.T) {
		c := newTestClock(time.Date(2026, 12, 14, 18, 45, 0, 0, time.UTC))
		rWin := c.Now().Add(time.Hour)
		dlWin := c.Now().Add(5 * time.Minute)
		dbPath := filepath.Join(t.TempDir(), "paid-refresh-corrupt.db")
		l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: c.Now})
		if err != nil {
			t.Fatalf("OpenLedger: %v", err)
		}
		defer l.Close()
		if err := l.Ready(ctx); err != nil {
			t.Fatalf("Ready: %v", err)
		}
		if err := ConfigureQuotaAuthority(ctx, l.DB(), QuotaAuthority{
			Account:    "acct-bad",
			Bucket:     "pro",
			Provider:   "elora",
			AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority: %v", err)
		}
		t0 := c.Now()
		if err := RefreshQuota(ctx, l.DB(), Telemetry{
			Account:    "acct-bad",
			Bucket:     "pro",
			Reset:      rWin,
			Provider:   "elora",
			Harness:    "nectere",
			Sequence:   1,
			ObservedAt: t0,
			ExpiresAt:  t0.Add(10 * time.Minute),
			Limit:      100,
			Used:       20,
		}, t0); err != nil {
			t.Fatalf("RefreshQuota seq 1: %v", err)
		}
		c.Advance(10 * time.Second)
		req1 := testRequest("pd-bad-1", "alice", "t1", 1, "elora", Isolated, 1000, 1024, 60, 200, dlWin)
		req1.Job.Paid = &Allowance{Account: "acct-bad", Bucket: "pro", Reset: rWin, Units: 30}
		if d, err := l.Reserve(ctx, req1); err != nil || d.State != Granted {
			t.Fatalf("Reserve pd-bad-1: dec=%+v err=%v", d, err)
		}
		// Inject an orphan quota_reservations row so ledger state is corrupt before RefreshQuota seq 2.
		if _, err := l.DB().Exec(
			`INSERT INTO quota_reservations (reservation_id, account, bucket, reset_ns, units, base_used, created_at_ns) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			"orphan-corrupt", "acct-bad", "pro", rWin.UnixNano(), 10, 0, c.Now().UnixNano(),
		); err != nil {
			t.Fatalf("insert orphan: %v", err)
		}
		c.Advance(2 * time.Second)
		err = RefreshQuota(ctx, l.DB(), Telemetry{
			Account:    "acct-bad",
			Bucket:     "pro",
			Reset:      rWin,
			Provider:   "elora",
			Harness:    "nectere",
			Sequence:   2,
			ObservedAt: t0.Add(5 * time.Second),
			ExpiresAt:  t0.Add(10 * time.Minute),
			Limit:      100,
			Used:       40,
		}, c.Now())
		if !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("RefreshQuota seq 2 on corrupt ledger: got %v, want ErrCorruptLedger", err)
		}
		// Verify the failed RefreshQuota rolled back base_used (still 20, not 40).
		var baseUsed int64
		if err := l.DB().QueryRow(`SELECT base_used FROM quota_reservations WHERE reservation_id = ?`, "pd-bad-1").Scan(&baseUsed); err != nil {
			t.Fatalf("query base_used after rolled-back refresh: %v", err)
		}
		if baseUsed != 20 {
			t.Fatalf("expected rolled-back RefreshQuota to leave base_used=20, got %d", baseUsed)
		}
	})

	t.Run("non_canonical_blob_storage_class_and_duplicate_id_masking_blocked", func(t *testing.T) {
		c := newTestClock(time.Date(2026, 12, 14, 19, 0, 0, 0, time.UTC))
		rWin := c.Now().Add(time.Hour)
		dlWin := c.Now().Add(5 * time.Minute)
		dbPath := filepath.Join(t.TempDir(), "paid-blob.db")
		l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: c.Now})
		if err != nil {
			t.Fatalf("OpenLedger: %v", err)
		}
		if err := l.Ready(ctx); err != nil {
			t.Fatalf("Ready: %v", err)
		}
		if err := ConfigureQuotaAuthority(ctx, l.DB(), QuotaAuthority{
			Account:    "acct-blob",
			Bucket:     "pro",
			Provider:   "elora",
			AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority: %v", err)
		}
		if err := RefreshQuota(ctx, l.DB(), Telemetry{
			Account:    "acct-blob",
			Bucket:     "pro",
			Reset:      rWin,
			Provider:   "elora",
			Harness:    "nectere",
			Sequence:   1,
			ObservedAt: c.Now(),
			ExpiresAt:  c.Now().Add(10 * time.Minute),
			Limit:      100,
			Used:       0,
		}, c.Now()); err != nil {
			t.Fatalf("RefreshQuota: %v", err)
		}

		req1 := testRequest("blob-1", "alice", "tb1", 1, "elora", Isolated, 1000, 1024, 60, 200, dlWin)
		req1.Job.Paid = &Allowance{Account: "acct-blob", Bucket: "pro", Reset: rWin, Units: 40}
		if d, err := l.Reserve(ctx, req1); err != nil || d.State != Granted {
			t.Fatalf("Reserve blob-1: dec=%+v err=%v", d, err)
		}
		req2 := testRequest("blob-2", "bob", "tb2", 1, "elora", Isolated, 1000, 1024, 60, 200, dlWin)
		req2.Job.Paid = &Allowance{Account: "acct-blob", Bucket: "pro", Reset: rWin, Units: 40}
		if d, err := l.Reserve(ctx, req2); err != nil || d.State != Granted {
			t.Fatalf("Reserve blob-2: dec=%+v err=%v", d, err)
		}
		var createdNS1 int64
		if err := l.DB().QueryRow(`SELECT created_at_ns FROM quota_reservations WHERE reservation_id = ?`, "blob-1").Scan(&createdNS1); err != nil {
			t.Fatalf("read blob-1 created_at_ns: %v", err)
		}

		// 1. Replace account TEXT with identical-byte BLOB -> must fail with ErrCorruptLedger.
		if _, err := l.DB().Exec(`UPDATE quota_reservations SET account = CAST(account AS BLOB) WHERE reservation_id = ?`, "blob-1"); err != nil {
			t.Fatalf("cast account to blob: %v", err)
		}
		reqOver := testRequest("blob-over", "carol", "tb3", 1, "elora", Isolated, 1000, 1024, 60, 200, dlWin)
		reqOver.Job.Paid = &Allowance{Account: "acct-blob", Bucket: "pro", Reset: rWin, Units: 40}
		if _, err := l.Reserve(ctx, reqOver); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Reserve after BLOB account tamper: got %v, want ErrCorruptLedger", err)
		}
		if _, err := l.Status(ctx, "blob-1"); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Status after BLOB account tamper: got %v, want ErrCorruptLedger", err)
		}

		// 2. Restore account TEXT, replace bucket TEXT with identical-byte BLOB -> must fail with ErrCorruptLedger.
		if _, err := l.DB().Exec(`UPDATE quota_reservations SET account = 'acct-blob', bucket = CAST(bucket AS BLOB) WHERE reservation_id = ?`, "blob-1"); err != nil {
			t.Fatalf("cast bucket to blob: %v", err)
		}
		if _, err := l.Status(ctx, "blob-1"); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Status after BLOB bucket tamper: got %v, want ErrCorruptLedger", err)
		}

		// 3. Restore bucket TEXT, delete blob-2, and insert a BLOB variant of blob-1 so
		// raw row count remains 2 == len(paidGrants) -> must fail with ErrCorruptLedger.
		if _, err := l.DB().Exec(`UPDATE quota_reservations SET bucket = 'pro' WHERE reservation_id = ?`, "blob-1"); err != nil {
			t.Fatalf("restore bucket: %v", err)
		}
		if _, err := l.DB().Exec(`DELETE FROM quota_reservations WHERE reservation_id = ?`, "blob-2"); err != nil {
			t.Fatalf("delete blob-2: %v", err)
		}
		if _, err := l.DB().Exec(
			`INSERT INTO quota_reservations (reservation_id, account, bucket, reset_ns, units, base_used, created_at_ns) VALUES (CAST('blob-1' AS BLOB), 'acct-blob', 'pro', ?, 40, 0, ?)`,
			rWin.UTC().UnixNano(), createdNS1,
		); err != nil {
			t.Fatalf("insert BLOB duplicate of blob-1: %v", err)
		}
		if _, err := l.Status(ctx, "blob-1"); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Status after BLOB duplicate masking missing blob-2: got %v, want ErrCorruptLedger", err)
		}
		_ = l.Close()
		if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: c.Now}); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("OpenLedger after BLOB duplicate masking missing blob-2: got %v, want ErrCorruptLedger", err)
		}
	})
}

func TestLedger_Gen4StateRollbackDenialDeleteAndChargeTamper(t *testing.T) {
	ctx := context.Background()
	_, priv := testKeypair(t)
	clk := newTestClock(time.Date(2026, 12, 14, 14, 0, 0, 0, time.UTC))
	dl := clk.Now().Add(5 * time.Minute)

	// 1. Restoring a saved signed Granted row after Begin must be caught by state_digest (Begin cannot succeed twice).
	t.Run("rollback_granted_snapshot_after_begin", func(t *testing.T) {
		machine := testMachine("elora", Isolated, 2000, 4096)
		dbPath := filepath.Join(t.TempDir(), "rollback-begin.db")
		l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
		if err != nil {
			t.Fatalf("OpenLedger: %v", err)
		}
		if err := l.Ready(ctx); err != nil {
			t.Fatalf("Ready: %v", err)
		}
		req := testRequest("rb-1", "alice", "task-rb", 1, "elora", Isolated, 1000, 1024, 60, 200, dl)
		granted, err := l.Reserve(ctx, req)
		if err != nil || granted.State != Granted {
			t.Fatalf("Reserve: dec=%+v err=%v", granted, err)
		}

		// Save the exact signed Granted row before Begin.
		var (
			savedState string
			savedSig   []byte
			savedSeal  []byte
			savedJSON  string
		)
		if err := l.DB().QueryRow(
			`SELECT state, signature, record_seal, decision_json FROM decisions WHERE request_id = ?`, "rb-1",
		).Scan(&savedState, &savedSig, &savedSeal, &savedJSON); err != nil {
			t.Fatalf("save granted row: %v", err)
		}

		// Transition Granted -> Running.
		if runDec, err := l.Begin(ctx, "rb-1", granted.Fence); err != nil || runDec.State != Running {
			t.Fatalf("Begin: dec=%+v err=%v", runDec, err)
		}

		// Restore the previously valid signed Granted row over the Running row.
		if _, err := l.DB().Exec(
			`UPDATE decisions SET state = ?, signature = ?, record_seal = ?, decision_json = ?, started_at_ns = NULL WHERE request_id = ?`,
			savedState, savedSig, savedSeal, savedJSON, "rb-1",
		); err != nil {
			t.Fatalf("restore granted row: %v", err)
		}

		// Second Begin, Status, Active, Reserve, Finish, and Reopen must all fail closed.
		if _, err := l.Begin(ctx, "rb-1", granted.Fence); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("second Begin after row rollback: got %v, want ErrCorruptLedger", err)
		}
		if _, err := l.Status(ctx, "rb-1"); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Status after row rollback: got %v, want ErrCorruptLedger", err)
		}
		if _, err := l.Active(ctx); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Active after row rollback: got %v, want ErrCorruptLedger", err)
		}
		_ = l.Close()
		if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now}); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("OpenLedger after row rollback: got %v, want ErrCorruptLedger", err)
		}
	})

	// 2. Deleting a signed denial must be caught by state_digest so replaying that ID can never become a grant.
	t.Run("delete_signed_denial", func(t *testing.T) {
		machine := testMachine("elora", Isolated, 1000, 1024)
		dbPath := filepath.Join(t.TempDir(), "delete-denial.db")
		l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
		if err != nil {
			t.Fatalf("OpenLedger: %v", err)
		}
		if err := l.Ready(ctx); err != nil {
			t.Fatalf("Ready: %v", err)
		}
		req1 := testRequest("den-1", "alice", "t1", 1, "elora", Isolated, 1000, 1024, 60, 200, dl)
		d1, err := l.Reserve(ctx, req1)
		if err != nil || d1.State != Granted {
			t.Fatalf("Reserve den-1: dec=%+v err=%v", d1, err)
		}
		req2 := testRequest("den-2", "bob", "t2", 1, "elora", Isolated, 1000, 1024, 60, 200, dl)
		d2, err := l.Reserve(ctx, req2)
		if err != nil || d2.State != Denied {
			t.Fatalf("Reserve den-2: dec=%+v err=%v", d2, err)
		}
		// Free capacity so replaying req2 would otherwise be grantable if denial were forgotten.
		if _, err := l.Finish(ctx, "den-1", d1.Fence, nil, "done"); err != nil {
			t.Fatalf("Finish den-1: %v", err)
		}
		// Delete the signed denial row directly from SQLite.
		if _, err := l.DB().Exec(`DELETE FROM decisions WHERE request_id = ?`, "den-2"); err != nil {
			t.Fatalf("delete denial: %v", err)
		}
		if _, err := l.Reserve(ctx, req2); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Reserve replay after deleting denial: got %v, want ErrCorruptLedger", err)
		}
		_ = l.Close()
		if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now}); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("OpenLedger after deleting denial: got %v, want ErrCorruptLedger", err)
		}
	})

	// 3. Modifying or deleting a charge row must be caught on Finish idempotency, Status, and OpenLedger.
	t.Run("charge_modified_or_deleted", func(t *testing.T) {
		machine := testMachine("elora", Isolated, 2000, 4096)
		dbPath := filepath.Join(t.TempDir(), "charge-tamper.db")
		l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
		if err != nil {
			t.Fatalf("OpenLedger: %v", err)
		}
		if err := l.Ready(ctx); err != nil {
			t.Fatalf("Ready: %v", err)
		}
		req := testRequest("ch-1", "alice", "tc", 1, "elora", Isolated, 1000, 1024, 60, 200, dl)
		d, err := l.Reserve(ctx, req)
		if err != nil || d.State != Granted {
			t.Fatalf("Reserve ch-1: dec=%+v err=%v", d, err)
		}
		if _, err := l.Begin(ctx, "ch-1", d.Fence); err != nil {
			t.Fatalf("Begin ch-1: %v", err)
		}
		if fin, err := l.Finish(ctx, "ch-1", d.Fence, []byte("ok"), ""); err != nil || fin.State != Released {
			t.Fatalf("Finish ch-1: fin=%+v err=%v", fin, err)
		}

		// Tamper charge amount.
		if _, err := l.DB().Exec(`UPDATE charges SET amount = 0 WHERE request_id = ?`, "ch-1"); err != nil {
			t.Fatalf("tamper charge amount: %v", err)
		}
		if _, err := l.Finish(ctx, "ch-1", d.Fence, nil, "retry"); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Finish after charge amount tamper: got %v, want ErrCorruptLedger", err)
		}
		if _, err := l.Status(ctx, "ch-1"); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Status after charge amount tamper: got %v, want ErrCorruptLedger", err)
		}

		// Delete charge row completely.
		if _, err := l.DB().Exec(`DELETE FROM charges WHERE request_id = ?`, "ch-1"); err != nil {
			t.Fatalf("delete charge: %v", err)
		}
		if _, err := l.Finish(ctx, "ch-1", d.Fence, nil, "retry"); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Finish after charge delete: got %v, want ErrCorruptLedger", err)
		}
		_ = l.Close()
		if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now}); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("OpenLedger after charge delete: got %v, want ErrCorruptLedger", err)
		}
	})
}

func TestLedger_DeletedSignedRecordDetected(t *testing.T) {
	ctx := context.Background()
	_, priv := testKeypair(t)
	clk := newTestClock(time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC))
	dl := clk.Now().Add(5 * time.Minute)

	t.Run("delete_tail_gen2_row", func(t *testing.T) {
		machine := testMachine("elora", Isolated, 4000, 8192)
		dbPath := filepath.Join(t.TempDir(), "del-tail.db")
		l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
		if err != nil {
			t.Fatalf("OpenLedger: %v", err)
		}
		if err := l.Ready(ctx); err != nil {
			t.Fatalf("Ready: %v", err)
		}
		d1, err := l.Reserve(ctx, testRequest("del-1", "alice", "build", 1, "elora", Isolated, 1000, 1024, 60, 200, dl))
		if err != nil || d1.State != Granted || d1.Fence != 1 {
			t.Fatalf("Reserve del-1: dec=%+v err=%v", d1, err)
		}
		d2, err := l.Reserve(ctx, testRequest("del-2", "alice", "build", 2, "elora", Isolated, 1000, 1024, 60, 200, dl))
		if err != nil || d2.State != Granted || d2.Fence != 2 {
			t.Fatalf("Reserve del-2: dec=%+v err=%v", d2, err)
		}

		// Delete uncharged gen-2 row directly from SQLite.
		if _, err := l.DB().Exec(`DELETE FROM decisions WHERE request_id = ?`, "del-2"); err != nil {
			t.Fatalf("delete del-2: %v", err)
		}

		// Begin(gen-1), Reserve, Active, Status, Ready, and OpenLedger must all fail closed.
		if _, err := l.Begin(ctx, "del-1", d1.Fence); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Begin(gen-1) after deleting gen-2: got %v, want ErrCorruptLedger", err)
		}
		if _, err := l.Reserve(ctx, testRequest("del-3", "bob", "other", 1, "elora", Isolated, 1000, 1024, 60, 200, dl)); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Reserve after deleting gen-2: got %v, want ErrCorruptLedger", err)
		}
		if _, err := l.Active(ctx); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Active after deleting gen-2: got %v, want ErrCorruptLedger", err)
		}
		if _, err := l.Status(ctx, "del-1"); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Status after deleting gen-2: got %v, want ErrCorruptLedger", err)
		}
		if err := l.Ready(ctx); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Ready after deleting gen-2: got %v, want ErrCorruptLedger", err)
		}

		// Also decrementing unsigned last_fence in ledger_meta must be caught by meta_seal
		// (and failed Ready above already cleared ready so Begin also fails closed).
		if _, err := l.DB().Exec(`UPDATE ledger_meta SET last_fence = 1 WHERE id = 1`); err != nil {
			t.Fatalf("tamper last_fence: %v", err)
		}
		if _, err := l.Status(ctx, "del-1"); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Status after deleting gen-2 + tampering last_fence: got %v, want ErrCorruptLedger", err)
		}
		if _, err := l.Begin(ctx, "del-1", d1.Fence); !errors.Is(err, ErrNotReady) {
			t.Fatalf("Begin after failed Ready + tampering last_fence: got %v, want ErrNotReady", err)
		}
		_ = l.Close()
		if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now}); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("OpenLedger after deleting gen-2: got %v, want ErrCorruptLedger", err)
		}
	})

	t.Run("delete_earlier_fence_gap", func(t *testing.T) {
		machine := testMachine("elora", Isolated, 4000, 8192)
		dbPath := filepath.Join(t.TempDir(), "del-gap.db")
		l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
		if err != nil {
			t.Fatalf("OpenLedger: %v", err)
		}
		if err := l.Ready(ctx); err != nil {
			t.Fatalf("Ready: %v", err)
		}
		d1, err := l.Reserve(ctx, testRequest("gap-1", "alice", "t1", 1, "elora", Isolated, 1000, 1024, 60, 200, dl))
		if err != nil || d1.State != Granted {
			t.Fatalf("Reserve gap-1: %v", err)
		}
		d2, err := l.Reserve(ctx, testRequest("gap-2", "bob", "t2", 1, "elora", Isolated, 1000, 1024, 60, 200, dl))
		if err != nil || d2.State != Granted {
			t.Fatalf("Reserve gap-2: %v", err)
		}
		if _, err := l.DB().Exec(`DELETE FROM decisions WHERE request_id = ?`, "gap-1"); err != nil {
			t.Fatalf("delete gap-1: %v", err)
		}
		if _, err := l.Begin(ctx, "gap-2", d2.Fence); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Begin(gap-2) after deleting gap-1: got %v, want ErrCorruptLedger", err)
		}
		_ = l.Close()
		if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now}); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("OpenLedger after deleting gap-1: got %v, want ErrCorruptLedger", err)
		}
	})
}

func TestLedger_InvalidUTF8RejectedWithoutCorruptingLedger(t *testing.T) {
	ctx := context.Background()
	pub, priv := testKeypair(t)
	clk := newTestClock(time.Date(2026, 12, 14, 13, 0, 0, 0, time.UTC))
	machine := testMachine("elora", Isolated, 2000, 4096)
	dbPath := filepath.Join(t.TempDir(), "utf8.db")

	l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
	if err != nil {
		t.Fatalf("OpenLedger: %v", err)
	}
	if err := l.Ready(ctx); err != nil {
		t.Fatalf("Ready: %v", err)
	}

	dl := clk.Now().Add(5 * time.Minute)

	// Invalid UTF-8 in Request fields must be rejected before touching SQLite.
	badReq := testRequest("utf8-bad-req", "alice", "task-\xff\xfe", 1, "elora", Isolated, 1000, 1024, 60, 200, dl)
	if _, err := l.Reserve(ctx, badReq); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("Reserve with invalid UTF-8 task_id: got %v, want ErrInvalidRequest", err)
	}

	// Valid Reserve + Begin.
	req := testRequest("utf8-ok", "alice", "task-ok", 1, "elora", Isolated, 1000, 1024, 60, 200, dl)
	dec, err := l.Reserve(ctx, req)
	if err != nil || dec.State != Granted {
		t.Fatalf("Reserve ok: dec=%+v err=%v", dec, err)
	}
	if _, err := l.Begin(ctx, "utf8-ok", dec.Fence); err != nil {
		t.Fatalf("Begin ok: %v", err)
	}

	// Finish with invalid UTF-8 reason must fail with ErrInvalidRequest and NOT charge, release, or corrupt the ledger.
	if _, err := l.Finish(ctx, "utf8-ok", dec.Fence, []byte("out"), "bad-\xff\xfe-reason"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("Finish with invalid UTF-8 reason: got %v, want ErrInvalidRequest", err)
	}
	if cnt, _ := chargeCount(t, l, "utf8-ok"); cnt != 0 {
		t.Fatalf("expected 0 charges after rejected invalid-UTF8 Finish, got %d", cnt)
	}
	st, err := l.Status(ctx, "utf8-ok")
	if err != nil || st.State != Running {
		t.Fatalf("Status after rejected invalid-UTF8 Finish: st=%+v err=%v", st, err)
	}

	// Subsequent valid Finish succeeds, charges once, and survives reopen cleanly.
	fin, err := l.Finish(ctx, "utf8-ok", dec.Fence, []byte("out"), "clean-stop")
	if err != nil || fin.State != Released || fin.Reason != "clean-stop" || VerifyDecision(fin, pub) != nil {
		t.Fatalf("valid Finish after rejected UTF-8: fin=%+v err=%v", fin, err)
	}
	if cnt, sum := chargeCount(t, l, "utf8-ok"); cnt != 1 || sum != dec.Cost {
		t.Fatalf("expected 1 charge of %d, got cnt=%d sum=%d", dec.Cost, cnt, sum)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	l2, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
	if err != nil {
		t.Fatalf("reopen after valid Finish: %v", err)
	}
	defer l2.Close()
	if st2, err := l2.Status(ctx, "utf8-ok"); err != nil || st2.State != Released || st2.Reason != "clean-stop" {
		t.Fatalf("Status after reopen: st2=%+v err=%v", st2, err)
	}
}

func TestLedger_ConcreteAcceleratorReplayOutOfOrderFinish(t *testing.T) {
	ctx := context.Background()
	pub, priv := testKeypair(t)
	clk := newTestClock(time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC))
	machine := testMachine("elora-gpu", Isolated, 8000, 32768)
	machine.Accelerators = []fabrica.Accelerator{
		{Model: "X", Count: 2, VRAMMiB: 8192},
		{Model: "Y", Count: 2, VRAMMiB: 16384},
	}
	dbPath := filepath.Join(t.TempDir(), "accel.db")

	l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
	if err != nil {
		t.Fatalf("OpenLedger: %v", err)
	}
	if err := l.Ready(ctx); err != nil {
		t.Fatalf("Ready: %v", err)
	}

	dl := clk.Now().Add(5 * time.Minute)

	// Reserve A: 1 exact X device (leaving X=1, Y=2).
	reqA := testRequest("acc-a", "alice", "ta", 1, "elora-gpu", Isolated, 1000, 1024, 60, 500, dl)
	reqA.Job.Request.Accelerators = []fabrica.AcceleratorRequirement{{Model: "X", Count: 1}}
	decA, err := l.Reserve(ctx, reqA)
	if err != nil || decA.State != Granted {
		t.Fatalf("Reserve A: dec=%+v err=%v", decA, err)
	}

	// Reserve B: 2 wildcard devices >= 8192 MiB -> Fabrica must assign concrete Y:2 (leaving X=1, Y=0).
	reqB := testRequest("acc-b", "bob", "tb", 1, "elora-gpu", Isolated, 1000, 1024, 60, 500, dl)
	reqB.Job.Request.Accelerators = []fabrica.AcceleratorRequirement{{Count: 2, MinVRAMMiB: 8192}}
	decB, err := l.Reserve(ctx, reqB)
	if err != nil || decB.State != Granted {
		t.Fatalf("Reserve B: dec=%+v err=%v", decB, err)
	}

	// Reserve C: 1 exact X device (leaving X=0, Y=0).
	reqC := testRequest("acc-c", "carol", "tc", 1, "elora-gpu", Isolated, 1000, 1024, 60, 500, dl)
	reqC.Job.Request.Accelerators = []fabrica.AcceleratorRequirement{{Model: "X", Count: 1}}
	decC, err := l.Reserve(ctx, reqC)
	if err != nil || decC.State != Granted {
		t.Fatalf("Reserve C: dec=%+v err=%v", decC, err)
	}

	// Out-of-order Finish(A) must preserve B's concrete Y:2 allocation instead of re-packing B onto X:2.
	finA, err := l.Finish(ctx, "acc-a", decA.Fence, []byte("done-a"), "")
	if err != nil || finA.State != Released || VerifyDecision(finA, pub) != nil {
		t.Fatalf("Finish A failed: fin=%+v err=%v", finA, err)
	}
	cnt, sum := chargeCount(t, l, "acc-a")
	if cnt != 1 || sum != decA.Cost {
		t.Fatalf("expected 1 charge of %d for A, got cnt=%d sum=%d", decA.Cost, cnt, sum)
	}

	// Reopen ledger and verify concrete allocations survive restart (X=1 free, Y=0 free).
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	l2, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
	if err != nil {
		t.Fatalf("reopen after out-of-order Finish: %v", err)
	}
	defer l2.Close()
	if err := l2.Ready(ctx); err != nil {
		t.Fatalf("Ready l2: %v", err)
	}

	// Requesting Y:1 must be denied because B still holds concrete Y:2.
	reqY := testRequest("acc-y", "dave", "ty", 1, "elora-gpu", Isolated, 1000, 1024, 60, 500, dl)
	reqY.Job.Request.Accelerators = []fabrica.AcceleratorRequirement{{Model: "Y", Count: 1}}
	decY, err := l2.Reserve(ctx, reqY)
	if err != nil || decY.State != Denied {
		t.Fatalf("expected Y:1 to be denied while B holds Y:2, got dec=%+v err=%v", decY, err)
	}

	// Requesting X:1 must succeed using the X freed by A.
	reqX := testRequest("acc-x", "dave", "tx", 1, "elora-gpu", Isolated, 1000, 1024, 60, 500, dl)
	reqX.Job.Request.Accelerators = []fabrica.AcceleratorRequirement{{Model: "X", Count: 1}}
	decX, err := l2.Reserve(ctx, reqX)
	if err != nil || decX.State != Granted {
		t.Fatalf("expected X:1 to succeed using freed X slot, got dec=%+v err=%v", decX, err)
	}
}

func TestLedger_UnsignedColumnTamperBypassBlocked(t *testing.T) {
	ctx := context.Background()
	_, priv := testKeypair(t)
	clk := newTestClock(time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC))
	dl := clk.Now().Add(5 * time.Minute)

	// Subtest 1: Flipping an active running hold's unsigned state column to 'released'
	// must NOT hide it from Active, Reserve reconstruction, Ready, Status, or OpenLedger.
	t.Run("active_state_tampered_to_released", func(t *testing.T) {
		machine := testMachine("elora", Isolated, 1000, 1024)
		dbPath := filepath.Join(t.TempDir(), "tamper-released.db")
		l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
		if err != nil {
			t.Fatalf("OpenLedger: %v", err)
		}
		if err := l.Ready(ctx); err != nil {
			t.Fatalf("Ready: %v", err)
		}
		reqA := testRequest("run-a", "alice", "ta", 1, "elora", Isolated, 1000, 1024, 60, 200, dl)
		decA, err := l.Reserve(ctx, reqA)
		if err != nil || decA.State != Granted {
			t.Fatalf("Reserve A: dec=%+v err=%v", decA, err)
		}
		if _, err := l.Begin(ctx, "run-a", decA.Fence); err != nil {
			t.Fatalf("Begin A: %v", err)
		}

		// Tamper unsigned state column from 'running' to 'released'.
		if _, err := l.DB().Exec(`UPDATE decisions SET state = ? WHERE request_id = ?`, Released, "run-a"); err != nil {
			t.Fatalf("tamper state: %v", err)
		}

		if _, err := l.Active(ctx); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Active after state->released tamper: got %v, want ErrCorruptLedger", err)
		}
		reqB := testRequest("run-b", "bob", "tb", 1, "elora", Isolated, 1000, 1024, 60, 200, dl)
		if _, err := l.Reserve(ctx, reqB); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Reserve after state->released tamper: got %v, want ErrCorruptLedger", err)
		}
		if err := l.Ready(ctx); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Ready after state->released tamper: got %v, want ErrCorruptLedger", err)
		}
		if _, err := l.Status(ctx, "run-a"); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Status after state->released tamper: got %v, want ErrCorruptLedger", err)
		}
		_ = l.Close()
		if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now}); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("OpenLedger after state->released tamper: got %v, want ErrCorruptLedger", err)
		}
	})

	// Subtest 2: Tampering a newer generation's unsigned state/generation columns
	// must NOT allow stale generation Begin or duplicate generation Reserve.
	t.Run("generation_columns_tampered", func(t *testing.T) {
		machine := testMachine("elora", Isolated, 4000, 8192)
		dbPath := filepath.Join(t.TempDir(), "tamper-gen.db")
		l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
		if err != nil {
			t.Fatalf("OpenLedger: %v", err)
		}
		defer l.Close()
		if err := l.Ready(ctx); err != nil {
			t.Fatalf("Ready: %v", err)
		}

		dec1, err := l.Reserve(ctx, testRequest("gen-1", "alice", "build", 1, "elora", Isolated, 1000, 1024, 60, 200, dl))
		if err != nil || dec1.State != Granted {
			t.Fatalf("Reserve gen-1: dec=%+v err=%v", dec1, err)
		}
		dec2, err := l.Reserve(ctx, testRequest("gen-2", "alice", "build", 2, "elora", Isolated, 1000, 1024, 60, 200, dl))
		if err != nil || dec2.State != Granted {
			t.Fatalf("Reserve gen-2: dec=%+v err=%v", dec2, err)
		}

		// Tamper unsigned state='denied' and generation=0 on gen-2 to try hiding it from SQL MAX(generation).
		if _, err := l.DB().Exec(`UPDATE decisions SET state = ?, generation = 0 WHERE request_id = ?`, Denied, "gen-2"); err != nil {
			t.Fatalf("tamper gen-2: %v", err)
		}
		if _, err := l.Begin(ctx, "gen-1", dec1.Fence); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Begin stale gen-1 after gen-2 tamper: got %v, want ErrCorruptLedger", err)
		}
		if _, err := l.Reserve(ctx, testRequest("gen-2-dup", "alice", "build", 2, "elora", Isolated, 1000, 1024, 60, 200, dl)); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Reserve duplicate gen-2 after tamper: got %v, want ErrCorruptLedger", err)
		}
	})

	// Subtest 3: Tampering granted_accelerators_json must be caught by record_seal verification.
	t.Run("granted_accelerators_tampered", func(t *testing.T) {
		machine := testMachine("elora-gpu", Isolated, 4000, 8192)
		machine.Accelerators = []fabrica.Accelerator{{Model: "X", Count: 1, VRAMMiB: 8192}}
		dbPath := filepath.Join(t.TempDir(), "tamper-accel.db")
		l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
		if err != nil {
			t.Fatalf("OpenLedger: %v", err)
		}
		defer l.Close()
		if err := l.Ready(ctx); err != nil {
			t.Fatalf("Ready: %v", err)
		}
		req := testRequest("gpu-1", "alice", "tg", 1, "elora-gpu", Isolated, 1000, 1024, 60, 500, dl)
		req.Job.Request.Accelerators = []fabrica.AcceleratorRequirement{{Count: 1, MinVRAMMiB: 8192}}
		if dec, err := l.Reserve(ctx, req); err != nil || dec.State != Granted {
			t.Fatalf("Reserve gpu-1: dec=%+v err=%v", dec, err)
		}
		if _, err := l.DB().Exec(`UPDATE decisions SET granted_accelerators_json = '[]' WHERE request_id = ?`, "gpu-1"); err != nil {
			t.Fatalf("tamper granted_accelerators_json: %v", err)
		}
		if _, err := l.Active(ctx); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Active after accelerator tamper: got %v, want ErrCorruptLedger", err)
		}
		req2 := testRequest("gpu-2", "bob", "tg2", 1, "elora-gpu", Isolated, 1000, 1024, 60, 500, dl)
		req2.Job.Request.Accelerators = []fabrica.AcceleratorRequirement{{Count: 1, MinVRAMMiB: 8192}}
		if _, err := l.Reserve(ctx, req2); !errors.Is(err, ErrCorruptLedger) {
			t.Fatalf("Reserve after accelerator tamper: got %v, want ErrCorruptLedger", err)
		}
	})
}

func TestLedger_PaidAllowanceResetWindowEnforced(t *testing.T) {
	ctx := context.Background()
	pub, priv := testKeypair(t)
	machine := testMachine("elora", Isolated, 4000, 8192)
	clk := newTestClock(time.Date(2026, 12, 14, 20, 0, 0, 0, time.UTC))

	dbPath := filepath.Join(t.TempDir(), "paid-reset-window.db")
	l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
	if err != nil {
		t.Fatalf("OpenLedger: %v", err)
	}
	defer l.Close()
	if err := l.Ready(ctx); err != nil {
		t.Fatalf("Ready: %v", err)
	}
	if err := ConfigureQuotaAuthority(ctx, l.DB(), QuotaAuthority{
		Account:    "acct-reset",
		Bucket:     "pro",
		Provider:   "elora",
		AllowGrant: true,
	}); err != nil {
		t.Fatalf("ConfigureQuotaAuthority: %v", err)
	}

	t0 := clk.Now()
	reset := t0.Add(5 * time.Second)
	if err := RefreshQuota(ctx, l.DB(), Telemetry{
		Account:    "acct-reset",
		Bucket:     "pro",
		Reset:      reset,
		Provider:   "elora",
		Harness:    "nectere",
		Sequence:   1,
		ObservedAt: t0,
		ExpiresAt:  t0.Add(10 * time.Minute),
		Limit:      100,
		Used:       0,
	}, t0); err != nil {
		t.Fatalf("RefreshQuota: %v", err)
	}

	// 1. A 60-second paid lease requested 5 seconds before Paid.Reset (with Deadline
	// past reset) must be Denied and must NOT burn a fence or quota reservation.
	reqPastReset := testRequest("paid-past-reset", "alice", "t-past", 1, "elora", Isolated, 1000, 1024, 60, 200, t0.Add(5*time.Minute))
	reqPastReset.Job.Paid = &Allowance{Account: "acct-reset", Bucket: "pro", Reset: reset, Units: 10}
	decPast, err := l.Reserve(ctx, reqPastReset)
	if err != nil {
		t.Fatalf("Reserve past reset: %v", err)
	}
	if decPast.State != Denied || decPast.Fence != 0 {
		t.Fatalf("expected Denied with fence=0 for paid lease extending past reset, got %+v", decPast)
	}
	if err := VerifyDecision(decPast, pub); err != nil {
		t.Fatalf("VerifyDecision denied past-reset: %v", err)
	}
	var resCount int
	if err := l.DB().QueryRow(`SELECT COUNT(*) FROM quota_reservations WHERE reservation_id = ?`, "paid-past-reset").Scan(&resCount); err != nil {
		t.Fatalf("count quota_reservations: %v", err)
	}
	if resCount != 0 {
		t.Fatalf("expected 0 quota_reservations for denied past-reset request, got %d", resCount)
	}

	// 2. A paid lease whose Paid.Reset is already at or before now must be Denied.
	reqExpiredWin := testRequest("paid-already-reset", "alice", "t-old", 1, "elora", Isolated, 1000, 1024, 5, 200, reset)
	reqExpiredWin.Job.Paid = &Allowance{Account: "acct-reset", Bucket: "pro", Reset: t0, Units: 10}
	decExpiredWin, err := l.Reserve(ctx, reqExpiredWin)
	if err != nil {
		t.Fatalf("Reserve already-reset: %v", err)
	}
	if decExpiredWin.State != Denied || decExpiredWin.Fence != 0 {
		t.Fatalf("expected Denied with fence=0 for already-reset paid allowance, got %+v", decExpiredWin)
	}

	// 3. Paid leases whose effective expiry fits within Paid.Reset (either clamped
	// by Job.Deadline == reset or by DurationSeconds == 5) are Granted with
	// Expires <= Paid.Reset.
	reqDeadlineBound := testRequest("paid-fits-deadline", "alice", "t-fit-1", 1, "elora", Isolated, 1000, 1024, 60, 200, reset)
	reqDeadlineBound.Job.Paid = &Allowance{Account: "acct-reset", Bucket: "pro", Reset: reset, Units: 10}
	decFit1, err := l.Reserve(ctx, reqDeadlineBound)
	if err != nil || decFit1.State != Granted {
		t.Fatalf("Reserve deadline-bounded paid job: dec=%+v err=%v", decFit1, err)
	}
	if decFit1.Expires.After(reset) {
		t.Fatalf("expected Granted Expires <= reset (%s), got %s", reset, decFit1.Expires)
	}

	reqDurBound := testRequest("paid-fits-dur", "bob", "t-fit-2", 1, "elora", Isolated, 1000, 1024, 5, 200, t0.Add(5*time.Minute))
	reqDurBound.Job.Paid = &Allowance{Account: "acct-reset", Bucket: "pro", Reset: reset, Units: 10}
	decFit2, err := l.Reserve(ctx, reqDurBound)
	if err != nil || decFit2.State != Granted {
		t.Fatalf("Reserve duration-bounded paid job: dec=%+v err=%v", decFit2, err)
	}
	if decFit2.Expires.After(reset) {
		t.Fatalf("expected Granted Expires <= reset (%s), got %s", reset, decFit2.Expires)
	}

	// 4. Before reset (t0+4s), Begin succeeds.
	clk.Advance(4 * time.Second)
	decRun1, err := l.Begin(ctx, "paid-fits-deadline", decFit1.Fence)
	if err != nil || decRun1.State != Running {
		t.Fatalf("Begin before reset boundary: dec=%+v err=%v", decRun1, err)
	}

	// 5. At exact reset boundary (t0+5s) and after reset (t0+10s), Begin MUST fail with ErrExpired.
	clk.Advance(1 * time.Second)
	if _, err := l.Begin(ctx, "paid-fits-dur", decFit2.Fence); !errors.Is(err, ErrExpired) {
		t.Fatalf("Begin at Paid.Reset boundary: got %v, want ErrExpired", err)
	}
	clk.Advance(5 * time.Second)
	if _, err := l.Begin(ctx, "paid-fits-dur", decFit2.Fence); !errors.Is(err, ErrExpired) {
		t.Fatalf("Begin after Paid.Reset: got %v, want ErrExpired", err)
	}

	// 6. Both holds still Finish cleanly and idempotently after reset.
	if fin1, err := l.Finish(ctx, "paid-fits-deadline", decFit1.Fence, []byte("ok"), ""); err != nil || fin1.State != Released {
		t.Fatalf("Finish paid-fits-deadline: dec=%+v err=%v", fin1, err)
	}
	if fin2, err := l.Finish(ctx, "paid-fits-dur", decFit2.Fence, nil, "window reset before start"); err != nil || fin2.State != Released {
		t.Fatalf("Finish paid-fits-dur: dec=%+v err=%v", fin2, err)
	}

	// 7. Reopening a pre-fix signed Granted paid hold whose Expires extends
	// beyond Paid.Reset must preserve the hold across OpenLedger/Active/Ready
	// while rejecting Begin even BEFORE reset (retaining capacity until Finish).
	t.Run("reopened_prefix_signed_grant_extending_past_reset_rejected_on_begin", func(t *testing.T) {
		c := newTestClock(time.Date(2026, 12, 14, 21, 0, 0, 0, time.UTC))
		prePath := filepath.Join(t.TempDir(), "paid-prefix-grant.db")
		preL, err := OpenLedger(LedgerConfig{Path: prePath, Machine: machine, Key: priv, Now: c.Now})
		if err != nil {
			t.Fatalf("OpenLedger pre-fix: %v", err)
		}
		if err := preL.Ready(ctx); err != nil {
			t.Fatalf("Ready pre-fix: %v", err)
		}
		if err := ConfigureQuotaAuthority(ctx, preL.DB(), QuotaAuthority{
			Account:    "acct-prefix",
			Bucket:     "pro",
			Provider:   "elora",
			AllowGrant: true,
		}); err != nil {
			t.Fatalf("ConfigureQuotaAuthority: %v", err)
		}
		baseT0 := c.Now()
		preReset := baseT0.Add(5 * time.Second)
		if err := RefreshQuota(ctx, preL.DB(), Telemetry{
			Account:    "acct-prefix",
			Bucket:     "pro",
			Reset:      preReset,
			Provider:   "elora",
			Harness:    "nectere",
			Sequence:   1,
			ObservedAt: baseT0,
			ExpiresAt:  baseT0.Add(10 * time.Minute),
			Limit:      100,
			Used:       0,
		}, baseT0); err != nil {
			t.Fatalf("RefreshQuota: %v", err)
		}

		// Persist a genuinely signed pre-fix 60-second paid grant issued 5 seconds
		// before Paid.Reset (so Expires = baseT0+60s > preReset = baseT0+5s),
		// matching what pre-gen-11 Reserve produced.
		preReq := testRequest("prefix-paid-1", "alice", "t-pre", 1, "elora", Isolated, 1000, 1024, 60, 200, baseT0.Add(5*time.Minute))
		preReq.Job.Paid = &Allowance{Account: "acct-prefix", Bucket: "pro", Reset: preReset, Units: 20}
		canonReq, reqBytes, reqDigest, err := canonicalizeRequest(preReq)
		if err != nil {
			t.Fatalf("canonicalizeRequest: %v", err)
		}
		tx, err := preL.DB().BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx pre-fix seed: %v", err)
		}
		if err := reservePaid(ctx, tx, "prefix-paid-1", cloneAllowance(canonReq.Job.Paid), baseT0); err != nil {
			_ = tx.Rollback()
			t.Fatalf("reservePaid pre-fix seed: %v", err)
		}
		var baseUsed, createdAtNS int64
		if err := tx.QueryRowContext(ctx, `SELECT base_used, created_at_ns FROM quota_reservations WHERE reservation_id = ?`, "prefix-paid-1").Scan(&baseUsed, &createdAtNS); err != nil {
			_ = tx.Rollback()
			t.Fatalf("read seeded quota_reservations: %v", err)
		}
		const preFence int64 = 1
		preUnit := deterministicUnit(machine.ID, "prefix-paid-1", canonReq.Job.TaskID, canonReq.Job.Generation, preFence)
		preExpires := baseT0.Add(60 * time.Second)
		preGranted, err := preL.signDecision(Decision{
			Request: canonReq,
			State:   Granted,
			Fence:   preFence,
			Unit:    preUnit,
			Expires: preExpires,
			Cost:    60,
		})
		if err != nil {
			_ = tx.Rollback()
			t.Fatalf("signDecision pre-fix: %v", err)
		}
		preSeal, err := preL.signRecordSeal("prefix-paid-1", 60, nil, baseUsed, createdAtNS, preGranted.Signature)
		if err != nil {
			_ = tx.Rollback()
			t.Fatalf("signRecordSeal pre-fix: %v", err)
		}
		if err := insertDecisionTx(ctx, tx, preGranted, reqBytes, reqDigest, 60, nil, baseUsed, createdAtNS, preSeal, baseT0); err != nil {
			_ = tx.Rollback()
			t.Fatalf("insertDecisionTx pre-fix: %v", err)
		}
		preRecs := []verifiedRecord{{
			dec:               preGranted,
			reqBytes:          reqBytes,
			reqDigest:         reqDigest,
			effSec:            60,
			paidBaseUsedFloor: baseUsed,
			paidCreatedAtNS:   createdAtNS,
			recordSeal:        preSeal,
		}}
		if err := preL.updateMetaStateTx(ctx, tx, preRecs, nil, 0, preFence); err != nil {
			_ = tx.Rollback()
			t.Fatalf("updateMetaStateTx pre-fix: %v", err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("commit pre-fix seed: %v", err)
		}
		if err := preL.Close(); err != nil {
			t.Fatalf("Close pre-fix: %v", err)
		}

		// Reopen after restart at baseT0+4s (1 second BEFORE Paid.Reset, 56 seconds
		// before dec.Expires). Reopen, Active, and Ready must succeed and retain
		// the hold, while Begin MUST reject starting it.
		c.Advance(4 * time.Second)
		reopened, err := OpenLedger(LedgerConfig{Path: prePath, Machine: machine, Key: priv, Now: c.Now})
		if err != nil {
			t.Fatalf("reopen pre-fix ledger: %v", err)
		}
		defer reopened.Close()
		active, err := reopened.Active(ctx)
		if err != nil {
			t.Fatalf("Active after reopen: %v", err)
		}
		if len(active) != 1 || active[0].Request.Job.Request.RequestID != "prefix-paid-1" || active[0].State != Granted {
			t.Fatalf("expected 1 preserved Granted pre-fix hold, got %+v", active)
		}
		if err := reopened.Ready(ctx); err != nil {
			t.Fatalf("Ready after reopen: %v", err)
		}
		qBeforeFinish, err := reopened.Quote(ctx)
		if err != nil {
			t.Fatalf("Quote before Finish: %v", err)
		}
		if qBeforeFinish.FreeCPU != 3000 {
			t.Fatalf("expected pre-fix hold to occupy 1000m CPU (FreeCPU=3000), got %d", qBeforeFinish.FreeCPU)
		}
		if _, err := reopened.Begin(ctx, "prefix-paid-1", preFence); !errors.Is(err, ErrExpired) {
			t.Fatalf("Begin pre-fix paid grant extending past reset (1s before reset): got %v, want ErrExpired", err)
		}
		// Hold must remain Granted and intact for Finish.
		stAfterBegin, err := reopened.Status(ctx, "prefix-paid-1")
		if err != nil || stAfterBegin.State != Granted {
			t.Fatalf("Status after rejected Begin: dec=%+v err=%v", stAfterBegin, err)
		}
		fin, err := reopened.Finish(ctx, "prefix-paid-1", preFence, nil, "paid lease extends beyond reset")
		if err != nil || fin.State != Released {
			t.Fatalf("Finish pre-fix hold: dec=%+v err=%v", fin, err)
		}
		qAfterFinish, err := reopened.Quote(ctx)
		if err != nil {
			t.Fatalf("Quote after Finish: %v", err)
		}
		if qAfterFinish.FreeCPU != 4000 {
			t.Fatalf("expected capacity released after Finish (FreeCPU=4000), got %d", qAfterFinish.FreeCPU)
		}
	})
}

func TestLedger_CloseDrainsAndSealsPendingRefresh(t *testing.T) {
	ctx := context.Background()
	_, priv := testKeypair(t)
	machine := testMachine("elora", Isolated, 4000, 8192)
	clk := newTestClock(time.Date(2026, 12, 14, 22, 0, 0, 0, time.UTC))
	rWin := clk.Now().Add(time.Hour)
	dlWin := clk.Now().Add(5 * time.Minute)

	dbPath := filepath.Join(t.TempDir(), "close-drain-refresh.db")
	l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now})
	if err != nil {
		t.Fatalf("OpenLedger: %v", err)
	}
	if err := l.Ready(ctx); err != nil {
		t.Fatalf("Ready: %v", err)
	}
	if err := ConfigureQuotaAuthority(ctx, l.DB(), QuotaAuthority{
		Account:    "acct-close",
		Bucket:     "pro",
		Provider:   "elora",
		AllowGrant: true,
	}); err != nil {
		t.Fatalf("ConfigureQuotaAuthority: %v", err)
	}
	t0 := clk.Now()
	if err := RefreshQuota(ctx, l.DB(), Telemetry{
		Account:    "acct-close",
		Bucket:     "pro",
		Reset:      rWin,
		Provider:   "elora",
		Harness:    "nectere",
		Sequence:   1,
		ObservedAt: t0,
		ExpiresAt:  t0.Add(10 * time.Minute),
		Limit:      100,
		Used:       20,
	}, t0); err != nil {
		t.Fatalf("RefreshQuota seq 1: %v", err)
	}

	clk.Advance(10 * time.Second)
	req1 := testRequest("pd-close-1", "alice", "t1", 1, "elora", Isolated, 1000, 1024, 60, 200, dlWin)
	req1.Job.Paid = &Allowance{Account: "acct-close", Bucket: "pro", Reset: rWin, Units: 30}
	if d, err := l.Reserve(ctx, req1); err != nil || d.State != Granted {
		t.Fatalf("Reserve pd-close-1: dec=%+v err=%v", d, err)
	}

	// Open an in-flight write transaction on l.DB() matching RefreshQuota's
	// delayed-observation baseline increase (20 -> 40), BEFORE calling Close().
	tx, err := l.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx pending refresh: %v", err)
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE quota_reservations SET base_used = 40 WHERE reservation_id = ?`,
		"pd-close-1",
	); err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE base_used in pending tx: %v", err)
	}

	// Start Close() concurrently while the refresh transaction is still uncommitted.
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- l.Close()
	}()

	// Deterministically wait until Close() has entered the draining state.
	deadline := time.Now().Add(5 * time.Second)
	for !l.isDBClosing() {
		if time.Now().After(deadline) {
			_ = tx.Rollback()
			t.Fatal("timed out waiting for Close() to enter dbClosing state")
		}
		time.Sleep(time.Millisecond)
	}

	// Close() must still be blocked draining the pending transaction and must
	// still hold sole-owner locks (blocking a concurrent OpenLedger).
	select {
	case err := <-closeDone:
		_ = tx.Rollback()
		t.Fatalf("Close() returned prematurely before pending refresh committed: %v", err)
	default:
	}
	if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now}); !errors.Is(err, ErrLedgerLocked) {
		_ = tx.Rollback()
		t.Fatalf("OpenLedger while Close() draining pending refresh: got %v, want ErrLedgerLocked", err)
	}

	// Now commit the pending refresh transaction while Close() is draining.
	// Atomic quota sealing MUST still be active and seal paid_base_used_floor=40!
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit pending refresh tx during Close(): %v", err)
	}

	// Close() must now complete cleanly.
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close() after pending refresh committed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Close() to finish after pending refresh committed")
	}

	// Verify both base_used=40 and sealed paid_base_used_floor=40 persisted,
	// and that rolling base_used back to 20 before reopen fails closed!
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open rawDB: %v", err)
	}
	var gotBaseUsed, gotSealedFloor int64
	if err := rawDB.QueryRow(`SELECT base_used FROM quota_reservations WHERE reservation_id = ?`, "pd-close-1").Scan(&gotBaseUsed); err != nil {
		_ = rawDB.Close()
		t.Fatalf("raw query base_used: %v", err)
	}
	if err := rawDB.QueryRow(`SELECT paid_base_used_floor FROM decisions WHERE request_id = ?`, "pd-close-1").Scan(&gotSealedFloor); err != nil {
		_ = rawDB.Close()
		t.Fatalf("raw query paid_base_used_floor: %v", err)
	}
	if gotBaseUsed != 40 || gotSealedFloor != 40 {
		_ = rawDB.Close()
		t.Fatalf("expected atomic seal during Close drain (base_used=40, paid_base_used_floor=40), got base_used=%d floor=%d", gotBaseUsed, gotSealedFloor)
	}
	if _, err := rawDB.Exec(`UPDATE quota_reservations SET base_used = 20 WHERE reservation_id = ?`, "pd-close-1"); err != nil {
		_ = rawDB.Close()
		t.Fatalf("rollback base_used before reopen: %v", err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("close rawDB: %v", err)
	}

	if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv, Now: clk.Now}); !errors.Is(err, ErrCorruptLedger) {
		t.Fatalf("OpenLedger after rolling back baseline sealed during Close(): got %v, want ErrCorruptLedger", err)
	}
}
