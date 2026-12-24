package compute

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/pactum"
	"github.com/WillBeebe/speculum"
)

var (
	errRecoveryDropped    = errors.New("connection dropped after commit")
	errRecoveryStopFailed = errors.New("unit process tree still active")
)

type recoveryClock struct {
	mu  sync.Mutex
	now time.Time
}

func newRecoveryClock(start time.Time) *recoveryClock {
	return &recoveryClock{now: start.UTC()}
}

func (c *recoveryClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *recoveryClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return c.now
}

type recoveryRunRecord struct {
	RequestID string
	Unit      string
	Fence     int64
	State     string
	Signature []byte
}

type recoveryRunner struct {
	mu         sync.Mutex
	pub        ed25519.PublicKey
	workspace  string
	launches   []recoveryRunRecord
	live       map[string]bool
	stopCalls  map[string]int
	stopErr    map[string]error
	onRun      func(ctx context.Context, d Decision) ([]byte, error)
	violation  error
	runStarted chan recoveryRunRecord
	stopTried  chan string
}

func newRecoveryRunner(pub ed25519.PublicKey, workspace string) *recoveryRunner {
	return &recoveryRunner{
		pub:        slices.Clone(pub),
		workspace:  workspace,
		live:       make(map[string]bool),
		stopCalls:  make(map[string]int),
		stopErr:    make(map[string]error),
		runStarted: make(chan recoveryRunRecord, 16),
		stopTried:  make(chan string, 32),
	}
}

func (r *recoveryRunner) SetOnRun(fn func(ctx context.Context, d Decision) ([]byte, error)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.onRun = fn
}

func (r *recoveryRunner) SetStopError(unit string, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err == nil {
		delete(r.stopErr, unit)
		return
	}
	r.stopErr[unit] = err
}

func (r *recoveryRunner) Run(ctx context.Context, d Decision) ([]byte, error) {
	r.mu.Lock()
	if r.violation == nil {
		switch {
		case d.State != Running:
			r.violation = fmt.Errorf("Run invoked with state %q, want %q", d.State, Running)
		case d.Fence <= 0:
			r.violation = fmt.Errorf("Run invoked with non-positive fence %d", d.Fence)
		case leaseworker.ValidateUnit(d.Unit) != nil:
			r.violation = fmt.Errorf("Run invoked with invalid unit %q", d.Unit)
		case VerifyDecision(d, r.pub) != nil:
			r.violation = fmt.Errorf("Run invoked with invalid decision signature")
		}
	}
	rec := recoveryRunRecord{
		RequestID: d.Request.Job.Request.RequestID,
		Unit:      d.Unit,
		Fence:     d.Fence,
		State:     d.State,
		Signature: slices.Clone(d.Signature),
	}
	r.launches = append(r.launches, rec)
	// A launched unit remains live until Stop confirms it has exited.
	r.live[d.Unit] = true
	fn := r.onRun
	r.mu.Unlock()

	select {
	case r.runStarted <- rec:
	default:
	}

	if fn != nil {
		return fn(ctx, d)
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func (r *recoveryRunner) Stop(_ context.Context, unit string) error {
	r.mu.Lock()
	r.stopCalls[unit]++
	err := r.stopErr[unit]
	if err == nil {
		delete(r.live, unit)
	}
	r.mu.Unlock()

	select {
	case r.stopTried <- unit:
	default:
	}
	return err
}

func (r *recoveryRunner) LaunchCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.launches)
}

func (r *recoveryRunner) IsLive(unit string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.live[unit]
}

func (r *recoveryRunner) LiveUnits() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.live))
	for unit := range r.live {
		out = append(out, unit)
	}
	slices.Sort(out)
	return out
}

func (r *recoveryRunner) StopCalls(unit string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stopCalls[unit]
}

func (r *recoveryRunner) Violation() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.violation
}

// recoveryLink wraps Store.Reserve to simulate a transport drop immediately
// after the provider durably commits the winning Granted decision.
type recoveryLink struct {
	store Store

	mu           sync.Mutex
	dropFirstWin bool
	dropped      bool
	committedWin Decision
}

func (l *recoveryLink) Reserve(ctx context.Context, req Request) (Decision, error) {
	dec, err := l.store.Reserve(ctx, req)
	if err != nil {
		return Decision{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.dropFirstWin && !l.dropped && dec.State == Granted {
		l.dropped = true
		l.committedWin = cloneDecision(dec)
		return Decision{}, errRecoveryDropped
	}
	return dec, nil
}

type recoveryEnv struct {
	dbPath     string
	workspace  string
	clock      *recoveryClock
	machine    fabrica.Machine
	profile    Profile
	pub        ed25519.PublicKey
	priv       ed25519.PrivateKey
	builder    nex.Identity
	builderPub nex.Public
	providerKP pactum.Keypair
	ownerAKP   pactum.Keypair
	ownerBKP   pactum.Keypair
	pins       map[string]string
}

func newRecoveryEnv(t *testing.T) *recoveryEnv {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	builder, err := nex.NewIdentity()
	if err != nil {
		t.Fatalf("nex.NewIdentity: %v", err)
	}
	builderPub, err := builder.Public()
	if err != nil {
		t.Fatalf("builder.Public: %v", err)
	}

	var provSeed, aSeed, bSeed [ed25519.SeedSize]byte
	provSeed[0] = 0x41
	aSeed[0] = 0x42
	bSeed[0] = 0x43
	providerKP, err := pactum.KeypairFromSeed("elora", provSeed)
	if err != nil {
		t.Fatalf("provider KeypairFromSeed: %v", err)
	}
	ownerAKP, err := pactum.KeypairFromSeed("mac-harness-a", aSeed)
	if err != nil {
		t.Fatalf("ownerA KeypairFromSeed: %v", err)
	}
	ownerBKP, err := pactum.KeypairFromSeed("mac-harness-b", bSeed)
	if err != nil {
		t.Fatalf("ownerB KeypairFromSeed: %v", err)
	}
	pins := map[string]string{
		providerKP.PartyID: providerKP.PublicKey,
		ownerAKP.PartyID:   ownerAKP.PublicKey,
		ownerBKP.PartyID:   ownerBKP.PublicKey,
	}

	workspace := t.TempDir()
	spec := leaseworker.Spec{
		Workspace:      workspace,
		Command:        []string{"/bin/true"},
		WriteDirs:      []string{"out"},
		MemoryBytes:    1024 << 20,
		CPUPercent:     100,
		TimeoutSeconds: 120,
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("spec.Validate: %v", err)
	}
	profile := Profile{
		Name:      "small-build-v1",
		Isolation: Cooperative,
		Outputs:   []string{"out/result.txt"},
		Spec:      spec,
		MaxCharge: 500,
	}
	machine := fabrica.Machine{
		ID:        "elora",
		Labels:    map[string]string{"isolation": Cooperative, "arch": "arm64"},
		CPUMilli:  1000,
		MemoryMiB: 1024,
		Cost: fabrica.CostModel{
			BasePerSec: 2,
		},
	}

	// Anchor clock at wall-clock UTC so Authority.Start's context.WithDeadline
	// stays live until the test explicitly advances the clock past expiry.
	base := time.Now().UTC().Truncate(time.Second)
	return &recoveryEnv{
		dbPath:     filepath.Join(t.TempDir(), "compute-recovery.db"),
		workspace:  workspace,
		clock:      newRecoveryClock(base),
		machine:    machine,
		profile:    profile,
		pub:        pub,
		priv:       priv,
		builder:    builder,
		builderPub: builderPub,
		providerKP: providerKP,
		ownerAKP:   ownerAKP,
		ownerBKP:   ownerBKP,
		pins:       pins,
	}
}

func (e *recoveryEnv) openLedger(t *testing.T) *Ledger {
	t.Helper()
	l, err := OpenLedger(LedgerConfig{
		Path:    e.dbPath,
		Machine: e.machine,
		Key:     e.priv,
		Now:     e.clock.Now,
	})
	if err != nil {
		t.Fatalf("OpenLedger: %v", err)
	}
	return l
}

func (e *recoveryEnv) signedRequest(t *testing.T, owner pactum.Keypair, reqID, taskLabel string, gen uint64, durSec int64, deadline time.Time) Request {
	t.Helper()
	taskSum := sha256.Sum256([]byte(taskLabel))
	j := Job{
		Request: fabrica.ReserveRequest{
			RequestID:       reqID,
			Owner:           owner.PartyID,
			AllowedMachines: []string{e.machine.ID},
			CPUMilli:        1000,
			MemoryMiB:       1024,
			DurationSeconds: durSec,
			MaxBudget:       e.profile.MaxCharge,
		},
		TaskID:        hex.EncodeToString(taskSum[:]),
		Generation:    gen,
		Provider:      e.machine.ID,
		Profile:       e.profile.Name,
		Isolation:     e.profile.Isolation,
		ProfileDigest: e.profile.Spec.Digest(e.profile.Spec.Workspace),
		Outputs:       slices.Clone(e.profile.Outputs),
		MaxCharge:     e.profile.MaxCharge,
		Deadline:      deadline.UTC(),
	}
	aOwner, err := Approve(j, owner)
	if err != nil {
		t.Fatalf("Approve(owner %s): %v", owner.PartyID, err)
	}
	aProv, err := Approve(j, e.providerKP)
	if err != nil {
		t.Fatalf("Approve(provider): %v", err)
	}
	agr, err := Bind(j, []pactum.Approval{aOwner, aProv}, e.pins)
	if err != nil {
		t.Fatalf("Bind(%s): %v", reqID, err)
	}
	req := Request{
		Job:        j,
		Agreement:  agr,
		ProtocolID: "compute/recovery/v1",
	}
	if err := VerifyRequest(req, e.pins); err != nil {
		t.Fatalf("VerifyRequest(%s): %v", reqID, err)
	}
	return req
}

func recoveryAssertFailClosed(t *testing.T, ctx context.Context, l *Ledger, req Request) {
	t.Helper()
	if _, err := l.Reserve(ctx, req); !errors.Is(err, ErrNotReady) {
		t.Fatalf("Reserve before Ready: got %v, want ErrNotReady", err)
	}
	if _, err := l.Begin(ctx, req.Job.Request.RequestID, 1); !errors.Is(err, ErrNotReady) {
		t.Fatalf("Begin before Ready: got %v, want ErrNotReady", err)
	}
	if _, err := l.Quote(ctx); !errors.Is(err, ErrNotReady) {
		t.Fatalf("Quote before Ready: got %v, want ErrNotReady", err)
	}
}

func recoveryTotalCharges(t *testing.T, l *Ledger) (int, int64) {
	t.Helper()
	var count int
	var sum int64
	if err := l.DB().QueryRow(`SELECT COUNT(*), COALESCE(SUM(amount), 0) FROM charges`).Scan(&count, &sum); err != nil {
		t.Fatalf("query total charges: %v", err)
	}
	return count, sum
}

func recoveryReqCharges(t *testing.T, l *Ledger, reqID string) (int, int64, int64) {
	t.Helper()
	var count int
	var sum, fence int64
	if err := l.DB().QueryRow(
		`SELECT COUNT(*), COALESCE(SUM(amount), 0), COALESCE(MAX(fence), 0) FROM charges WHERE request_id = ?`,
		reqID,
	).Scan(&count, &sum, &fence); err != nil {
		t.Fatalf("query charges for %s: %v", reqID, err)
	}
	return count, sum, fence
}

func recoveryWaitChan[T any](t *testing.T, ch <-chan T, desc string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", desc)
		var zero T
		return zero
	}
}

func recoveryRaceTwo(t *testing.T, ctx context.Context, reserve func(context.Context, Request) (Decision, error), reqA, reqB Request) (Decision, error, Decision, error) {
	t.Helper()
	start := make(chan struct{})
	var wg sync.WaitGroup
	var decA, decB Decision
	var errA, errB error

	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		decA, errA = reserve(ctx, reqA)
	}()
	go func() {
		defer wg.Done()
		<-start
		decB, errB = reserve(ctx, reqB)
	}()
	close(start)
	wg.Wait()
	return decA, errA, decB, errB
}

func recoveryAssertDecisionEqual(t *testing.T, got, want Decision) {
	t.Helper()
	if got.State != want.State || got.Fence != want.Fence || got.Unit != want.Unit ||
		!got.Expires.Equal(want.Expires) || got.Cost != want.Cost || got.Reason != want.Reason ||
		!bytes.Equal(got.Result, want.Result) || !bytes.Equal(got.Signature, want.Signature) {
		t.Fatalf("decision mismatch:\n got: %+v\nwant: %+v", got, want)
	}
}

// TestRecovery_FirstAcceptance exercises the deployment.md first acceptance test
// end-to-end against real OpenLedger (temp SQLite), real NewAuthority, and a
// controllable fake Runner: two concurrent clients race for a single slot, the
// connection drops after committing the winning grant, the provider restarts,
// both requests replay, the saved unit launches at most once, expiry + failed
// Stop blocks reclaim and restart until Stop confirms worker exit, stale starts
// are rejected, charges and release happen exactly once, and the slot is
// reclaimed exactly once.
func TestRecovery_FirstAcceptance(t *testing.T) {
	ctx := context.Background()
	env := newRecoveryEnv(t)
	runner := newRecoveryRunner(env.pub, env.workspace)

	deadline1 := env.clock.Now().Add(2 * time.Minute)
	reqA := env.signedRequest(t, env.ownerAKP, "req-race-a", "shared-slot-task", 1, 60, deadline1)
	reqB := env.signedRequest(t, env.ownerBKP, "req-race-b", "shared-slot-task", 1, 60, deadline1)

	// 1. Open ledger (fail-closed before Ready) and start Authority #1.
	l1 := env.openLedger(t)
	recoveryAssertFailClosed(t, ctx, l1, reqA)

	if _, err := NewAuthority(ctx, l1, runner, env.pub, env.profile, &env.builder, env.clock.Now); err != nil {
		t.Fatalf("NewAuthority #1: %v", err)
	}
	q, err := l1.Quote(ctx)
	if err != nil {
		t.Fatalf("initial Quote: %v", err)
	}
	if q.FreeCPU != 1000 || q.FreeMemory != 1024 {
		t.Fatalf("initial Quote = %+v, want 1000m CPU and 1024 MiB RAM", q)
	}

	// 2. Two concurrent clients race for the single slot; drop connection right
	// after the provider commits the winning grant.
	link := &recoveryLink{store: l1, dropFirstWin: true}
	decA, errA, decB, errB := recoveryRaceTwo(t, ctx, link.Reserve, reqA, reqB)

	var winnerReq, loserReq Request
	var loserDec Decision
	switch {
	case errors.Is(errA, errRecoveryDropped) && errB == nil:
		winnerReq, loserReq, loserDec = reqA, reqB, decB
	case errors.Is(errB, errRecoveryDropped) && errA == nil:
		winnerReq, loserReq, loserDec = reqB, reqA, decA
	default:
		t.Fatalf("expected exactly one dropped winner and one loser; A=(%q, %v) B=(%q, %v)", decA.State, errA, decB.State, errB)
	}
	committedWin := link.committedWin
	winnerID := winnerReq.Job.Request.RequestID
	loserID := loserReq.Job.Request.RequestID

	if committedWin.State != Granted || committedWin.Fence != 1 || committedWin.Cost != 120 {
		t.Fatalf("unexpected committed winning grant: %+v", committedWin)
	}
	if err := leaseworker.ValidateUnit(committedWin.Unit); err != nil {
		t.Fatalf("invalid saved unit %q: %v", committedWin.Unit, err)
	}
	if err := VerifyDecision(committedWin, env.pub); err != nil {
		t.Fatalf("VerifyDecision(committedWin): %v", err)
	}
	if loserDec.State != Denied || loserDec.Fence != 0 || loserDec.Unit != "" || loserDec.Cost != 0 {
		t.Fatalf("unexpected losing decision: %+v", loserDec)
	}
	if err := VerifyDecision(loserDec, env.pub); err != nil {
		t.Fatalf("VerifyDecision(loserDec): %v", err)
	}
	savedUnit := committedWin.Unit

	if runner.LaunchCount() != 0 || len(runner.LiveUnits()) != 0 {
		t.Fatalf("expected no launched/live units before Start; launches=%d live=%v", runner.LaunchCount(), runner.LiveUnits())
	}
	if cnt, sum := recoveryTotalCharges(t, l1); cnt != 0 || sum != 0 {
		t.Fatalf("charges before release = (%d, %d), want (0, 0)", cnt, sum)
	}
	if q, err := l1.Quote(ctx); err != nil || q.FreeCPU != 0 || q.FreeMemory != 0 {
		t.Fatalf("Quote while grant held = %+v, err=%v; want 0 free", q, err)
	}

	// 3. Abrupt provider restart after committing the grant and dropping the link.
	// Close l1 directly (no workers were started yet) and reopen from temp SQLite.
	if err := l1.Close(); err != nil {
		t.Fatalf("Close l1: %v", err)
	}
	l2 := env.openLedger(t)
	recoveryAssertFailClosed(t, ctx, l2, winnerReq)

	a2, err := NewAuthority(ctx, l2, runner, env.pub, env.profile, &env.builder, env.clock.Now)
	if err != nil {
		t.Fatalf("NewAuthority #2: %v", err)
	}
	if q, err := l2.Quote(ctx); err != nil || q.FreeCPU != 0 || q.FreeMemory != 0 {
		t.Fatalf("Quote after restart with unexpired grant = %+v, err=%v; want 0 free", q, err)
	}

	// 4. Replay both requests after restart; verify byte-identical signed outcomes
	// and refusal of conflicting payloads under the same RequestID.
	replayedWin, err := l2.Reserve(ctx, winnerReq)
	if err != nil {
		t.Fatalf("replay winner Reserve: %v", err)
	}
	if err := VerifyDecision(replayedWin, env.pub); err != nil {
		t.Fatalf("VerifyDecision(replayedWin): %v", err)
	}
	recoveryAssertDecisionEqual(t, replayedWin, committedWin)

	replayedLose, err := l2.Reserve(ctx, loserReq)
	if err != nil {
		t.Fatalf("replay loser Reserve: %v", err)
	}
	if err := VerifyDecision(replayedLose, env.pub); err != nil {
		t.Fatalf("VerifyDecision(replayedLose): %v", err)
	}
	recoveryAssertDecisionEqual(t, replayedLose, loserDec)

	conflictReq := cloneRequest(winnerReq)
	conflictReq.Job.MaxCharge++
	if _, err := l2.Reserve(ctx, conflictReq); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("conflicting payload under winner ID: got %v, want ErrRequestConflict", err)
	}

	// A new third client must still be denied while the recovered grant holds the slot.
	reqC := env.signedRequest(t, env.ownerBKP, "req-while-granted", "other-task", 1, 60, deadline1)
	if decC, err := l2.Reserve(ctx, reqC); err != nil || decC.State != Denied || VerifyDecision(decC, env.pub) != nil {
		t.Fatalf("third request while grant held: dec=%+v err=%v, want signed Denied", decC, err)
	}

	// 5. Reject stale/mismatched fence before launch, then start the saved unit once.
	if _, err := a2.Start(ctx, winnerID, committedWin.Fence+1); err == nil {
		t.Fatalf("expected Start with wrong fence %d to fail", committedWin.Fence+1)
	}
	if _, err := l2.Begin(ctx, winnerID, committedWin.Fence+1); !errors.Is(err, ErrStaleFence) {
		t.Fatalf("Begin with wrong fence %d: got %v, want ErrStaleFence", committedWin.Fence+1, err)
	}
	if runner.LaunchCount() != 0 {
		t.Fatalf("wrong fence launched worker: launches=%d", runner.LaunchCount())
	}

	startedDec, err := a2.Start(ctx, winnerID, committedWin.Fence)
	if err != nil {
		t.Fatalf("Start winner: %v", err)
	}
	if startedDec.State != Running || startedDec.Unit != savedUnit || startedDec.Fence != committedWin.Fence {
		t.Fatalf("unexpected Running decision: %+v", startedDec)
	}
	if err := VerifyDecision(startedDec, env.pub); err != nil {
		t.Fatalf("VerifyDecision(startedDec): %v", err)
	}

	runRec := recoveryWaitChan(t, runner.runStarted, "runner.Run invocation")
	if runRec.RequestID != winnerID || runRec.Unit != savedUnit || runRec.Fence != committedWin.Fence || runRec.State != Running {
		t.Fatalf("unexpected run record: %+v", runRec)
	}
	if err := runner.Violation(); err != nil {
		t.Fatalf("runner launch invariant violated: %v", err)
	}
	if runner.LaunchCount() != 1 || !runner.IsLive(savedUnit) {
		t.Fatalf("expected 1 live launch of %q; launches=%d live=%v", savedUnit, runner.LaunchCount(), runner.LiveUnits())
	}

	// Duplicate Start must be rejected and never launch a second worker.
	if _, err := a2.Start(ctx, winnerID, committedWin.Fence); err == nil {
		t.Fatalf("expected duplicate Start while running to fail")
	}
	if runner.LaunchCount() != 1 {
		t.Fatalf("duplicate Start caused extra launch: %d", runner.LaunchCount())
	}
	// Replay of winning request while Running returns the persisted Running decision.
	if replayRunning, err := l2.Reserve(ctx, winnerReq); err != nil || replayRunning.State != Running || replayRunning.Unit != savedUnit || VerifyDecision(replayRunning, env.pub) != nil {
		t.Fatalf("replay while Running = %+v, err=%v", replayRunning, err)
	}

	// 6. Expire the lease while Runner.Stop fails: worker stays live, slot stays
	// occupied, no charge is recorded, and provider restart fails closed.
	runner.SetStopError(savedUnit, errRecoveryStopFailed)
	env.clock.Advance(90 * time.Second)

	// Reconcile cancels the expired live worker; its settle calls Stop and fails.
	if err := a2.Reconcile(ctx); err != nil {
		t.Fatalf("first Reconcile (cancel live expired worker): %v", err)
	}
	if stoppedUnit := recoveryWaitChan(t, runner.stopTried, "failed worker settle Stop"); stoppedUnit != savedUnit {
		t.Fatalf("Stop called for %q, want saved unit %q", stoppedUnit, savedUnit)
	}

	// Second Reconcile acquires a2.mu after the goroutine's failed settle finishes,
	// retries Stop on the durable Running hold, and must return the stop error.
	reconcileErr := a2.Reconcile(ctx)
	if reconcileErr == nil || !errors.Is(reconcileErr, errRecoveryStopFailed) {
		t.Fatalf("Reconcile with failing Stop: got %v, want wrapped %v", reconcileErr, errRecoveryStopFailed)
	}
	_ = recoveryWaitChan(t, runner.stopTried, "reconcile retry Stop")

	// Live state, charges, and slot availability MUST reflect the surviving worker.
	if !runner.IsLive(savedUnit) {
		t.Fatalf("expected saved unit %q to remain live after failed Stop", savedUnit)
	}
	if st, err := l2.Status(ctx, winnerID); err != nil || st.State != Running || st.Unit != savedUnit || VerifyDecision(st, env.pub) != nil {
		t.Fatalf("status after failed Stop = %+v, err=%v; want signed Running", st, err)
	}
	if cnt, sum := recoveryTotalCharges(t, l2); cnt != 0 || sum != 0 {
		t.Fatalf("charges while Stop failing = (%d, %d), want (0, 0)", cnt, sum)
	}
	if q, err := l2.Quote(ctx); err != nil || q.FreeCPU != 0 || q.FreeMemory != 0 {
		t.Fatalf("Quote while worker still live = %+v, err=%v; want 0 free", q, err)
	}
	reqWhileLive := env.signedRequest(t, env.ownerBKP, "req-while-stop-fails", "post-expiry-task", 1, 60, env.clock.Now().Add(2*time.Minute))
	if decLive, err := l2.Reserve(ctx, reqWhileLive); err != nil || decLive.State != Denied || VerifyDecision(decLive, env.pub) != nil {
		t.Fatalf("new request while Stop failing = %+v, err=%v; want signed Denied", decLive, err)
	}

	// Shutdown a2 (drains worker wg cleanly; returns stop error while leaving
	// durable Running hold intact) and restart into l3 while Stop still fails.
	if err := a2.Shutdown(ctx); !errors.Is(err, errRecoveryStopFailed) {
		t.Fatalf("a2.Shutdown with failing Stop: got %v, want wrapped %v", err, errRecoveryStopFailed)
	}
	_ = recoveryWaitChan(t, runner.stopTried, "shutdown reconcile Stop")
	if err := l2.Close(); err != nil {
		t.Fatalf("Close l2: %v", err)
	}

	l3 := env.openLedger(t)
	defer l3.Close()
	if _, err := NewAuthority(ctx, l3, runner, env.pub, env.profile, &env.builder, env.clock.Now); !errors.Is(err, errRecoveryStopFailed) {
		t.Fatalf("NewAuthority #3 with failing Stop: got %v, want wrapped %v", err, errRecoveryStopFailed)
	}
	_ = recoveryWaitChan(t, runner.stopTried, "restart #3 failed Stop")
	// Must remain fail-closed until reconciliation confirms the worker is gone.
	recoveryAssertFailClosed(t, ctx, l3, reqWhileLive)
	if !runner.IsLive(savedUnit) {
		t.Fatalf("saved unit %q unexpectedly cleared while Stop failed", savedUnit)
	}
	if cnt, _ := recoveryTotalCharges(t, l3); cnt != 0 {
		t.Fatalf("charges after failed restart reconcile = %d, want 0", cnt)
	}

	// 7. Allow Stop to succeed: NewAuthority reconciles savedUnit, confirms exit,
	// persists signed Released outcome, charges once, and unlocks Ready.
	runner.SetStopError(savedUnit, nil)
	a3, err := NewAuthority(ctx, l3, runner, env.pub, env.profile, &env.builder, env.clock.Now)
	if err != nil {
		t.Fatalf("NewAuthority #3 after Stop recovered: %v", err)
	}
	defer a3.Shutdown(ctx)
	if stoppedUnit := recoveryWaitChan(t, runner.stopTried, "final confirming Stop"); stoppedUnit != savedUnit {
		t.Fatalf("final Stop unit = %q, want %q", stoppedUnit, savedUnit)
	}

	if len(runner.LiveUnits()) != 0 || runner.IsLive(savedUnit) {
		t.Fatalf("surviving workers after reconciliation: %v", runner.LiveUnits())
	}
	if runner.LaunchCount() != 1 {
		t.Fatalf("reconciliation re-launched saved unit: launches=%d, want 1", runner.LaunchCount())
	}
	if runner.StopCalls(savedUnit) < 4 {
		t.Fatalf("expected repeated Stop attempts on %q, got %d", savedUnit, runner.StopCalls(savedUnit))
	}

	releasedWin, err := l3.Status(ctx, winnerID)
	if err != nil {
		t.Fatalf("Status(winnerID): %v", err)
	}
	if releasedWin.State != Released || releasedWin.Reason != "expired" || releasedWin.Fence != committedWin.Fence || releasedWin.Unit != savedUnit || releasedWin.Cost != 120 {
		t.Fatalf("unexpected released winner outcome: %+v", releasedWin)
	}
	if err := VerifyDecision(releasedWin, env.pub); err != nil {
		t.Fatalf("VerifyDecision(releasedWin): %v", err)
	}
	if active, err := l3.Active(ctx); err != nil || len(active) != 0 {
		t.Fatalf("Active after reconciliation = %v, err=%v; want empty", active, err)
	}
	if cnt, sum, fence := recoveryReqCharges(t, l3, winnerID); cnt != 1 || sum != 120 || fence != committedWin.Fence {
		t.Fatalf("winner charges = (cnt=%d, sum=%d, fence=%d), want (1, 120, %d)", cnt, sum, fence, committedWin.Fence)
	}
	if cnt, sum := recoveryTotalCharges(t, l3); cnt != 1 || sum != 120 {
		t.Fatalf("total charges = (%d, %d), want (1, 120)", cnt, sum)
	}
	if cnt, sum, _ := recoveryReqCharges(t, l3, loserID); cnt != 0 || sum != 0 {
		t.Fatalf("denied loser must never be charged: (%d, %d)", cnt, sum)
	}

	// 8. Submit stale start and duplicate Release/Finish; verify rejection,
	// idempotency, at-most-one launch, and single charge.
	if _, err := a3.Start(ctx, winnerID, committedWin.Fence); err == nil {
		t.Fatalf("expected stale Start after expiry/release to fail")
	}
	if _, err := l3.Begin(ctx, winnerID, committedWin.Fence); !errors.Is(err, ErrAlreadyFinished) {
		t.Fatalf("stale Begin after release: got %v, want ErrAlreadyFinished", err)
	}
	if dupRel, err := a3.Release(ctx, winnerID); err != nil {
		t.Fatalf("idempotent Release: %v", err)
	} else {
		recoveryAssertDecisionEqual(t, dupRel, releasedWin)
	}
	if dupFin, err := l3.Finish(ctx, winnerID, committedWin.Fence, []byte("overwrite"), "second-release"); err != nil {
		t.Fatalf("idempotent Finish: %v", err)
	} else {
		recoveryAssertDecisionEqual(t, dupFin, releasedWin)
	}
	if runner.LaunchCount() != 1 {
		t.Fatalf("stale start caused extra launch: %d", runner.LaunchCount())
	}
	if cnt, sum := recoveryTotalCharges(t, l3); cnt != 1 || sum != 120 {
		t.Fatalf("charges after idempotent Release/Finish = (%d, %d), want (1, 120)", cnt, sum)
	}

	// 9. Reclaim exactly once: full single-slot capacity is offered again, only
	// one of two new concurrent clients wins with strictly increasing Fence=2
	// and a distinct saved unit, and completes with verified signed evidence.
	if q, err := l3.Quote(ctx); err != nil || q.FreeCPU != 1000 || q.FreeMemory != 1024 {
		t.Fatalf("Quote after reclaim = %+v, err=%v; want full single slot", q, err)
	}

	deadline2 := env.clock.Now().Add(2 * time.Minute)
	nextA := env.signedRequest(t, env.ownerAKP, "req-reclaimed-a", "shared-slot-task", 2, 60, deadline2)
	nextB := env.signedRequest(t, env.ownerBKP, "req-reclaimed-b", "shared-slot-task", 2, 60, deadline2)
	nextDecA, errNA, nextDecB, errNB := recoveryRaceTwo(t, ctx, l3.Reserve, nextA, nextB)
	if errNA != nil || errNB != nil {
		t.Fatalf("reclaimed race errors: A=%v B=%v", errNA, errNB)
	}

	var nextWin, nextLose Decision
	switch {
	case nextDecA.State == Granted && nextDecB.State == Denied:
		nextWin, nextLose = nextDecA, nextDecB
	case nextDecB.State == Granted && nextDecA.State == Denied:
		nextWin, nextLose = nextDecB, nextDecA
	default:
		t.Fatalf("reclaimed slot must admit exactly one client; got A=%q B=%q", nextDecA.State, nextDecB.State)
	}
	if nextWin.Fence != 2 || nextWin.Unit == savedUnit || leaseworker.ValidateUnit(nextWin.Unit) != nil {
		t.Fatalf("unexpected reclaimed grant: %+v (previous unit=%q)", nextWin, savedUnit)
	}
	if err := VerifyDecision(nextWin, env.pub); err != nil {
		t.Fatalf("VerifyDecision(nextWin): %v", err)
	}
	if err := VerifyDecision(nextLose, env.pub); err != nil {
		t.Fatalf("VerifyDecision(nextLose): %v", err)
	}

	// Execute the reclaimed slot cleanly and verify Speculum/Vestigium/Legatus evidence.
	runner.SetOnRun(func(_ context.Context, _ Decision) ([]byte, error) {
		outPath := filepath.Join(env.workspace, "out", "result.txt")
		if err := os.MkdirAll(filepath.Dir(outPath), 0o700); err != nil {
			return nil, err
		}
		if err := os.WriteFile(outPath, []byte("reclaimed-slot-ok\n"), 0o600); err != nil {
			return nil, err
		}
		return []byte("ok"), nil
	})
	nextID := nextWin.Request.Job.Request.RequestID
	nextLoseID := nextLose.Request.Job.Request.RequestID
	// Old stale fence from generation 1 must not start generation 2.
	if _, err := a3.Start(ctx, nextID, committedWin.Fence); err == nil {
		t.Fatalf("expected stale fence %d to be rejected for new grant %q (fence %d)", committedWin.Fence, nextID, nextWin.Fence)
	}
	if runner.LaunchCount() != 1 {
		t.Fatalf("stale fence against new grant caused launch: %d", runner.LaunchCount())
	}
	if _, err := a3.Start(ctx, nextID, nextWin.Fence); err != nil {
		t.Fatalf("Start reclaimed winner: %v", err)
	}
	nextRun := recoveryWaitChan(t, runner.runStarted, "reclaimed winner Run")
	if nextRun.Unit != nextWin.Unit || nextRun.Fence != 2 {
		t.Fatalf("unexpected reclaimed run record: %+v", nextRun)
	}
	if stopped := recoveryWaitChan(t, runner.stopTried, "reclaimed winner Stop"); stopped != nextWin.Unit {
		t.Fatalf("Stop unit = %q, want %q", stopped, nextWin.Unit)
	}
	// Reconcile synchronizes on a3.mu so a3.settle -> l3.Finish has committed.
	if err := a3.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile after reclaimed completion: %v", err)
	}

	nextFinal, err := l3.Status(ctx, nextID)
	if err != nil {
		t.Fatalf("Status(nextID): %v", err)
	}
	if nextFinal.State != Released || nextFinal.Reason != "" || len(nextFinal.Result) == 0 {
		t.Fatalf("unexpected reclaimed final decision: %+v", nextFinal)
	}
	if err := VerifyDecision(nextFinal, env.pub); err != nil {
		t.Fatalf("VerifyDecision(nextFinal): %v", err)
	}
	legatusBytes, err := VerifyEvidence(nextWin.Request.Job, nextFinal.Result, env.builderPub)
	if err != nil {
		t.Fatalf("VerifyEvidence(nextFinal): %v", err)
	}
	var report struct {
		Schema string                `json:"schema"`
		Status speculum.ReportStatus `json:"status"`
	}
	if err := json.Unmarshal(legatusBytes, &report); err != nil {
		t.Fatalf("unmarshal Legatus report: %v", err)
	}
	if report.Schema != speculum.AgentReportSchema || report.Status != speculum.StatusOK {
		t.Fatalf("unexpected Legatus report: %+v", report)
	}
	if err := runner.Violation(); err != nil {
		t.Fatalf("runner launch invariant violated: %v", err)
	}
	if len(runner.LiveUnits()) != 0 {
		t.Fatalf("surviving workers after final run: %v", runner.LiveUnits())
	}
	if runner.LaunchCount() != 2 {
		t.Fatalf("total launches across 2 grants = %d, want 2", runner.LaunchCount())
	}
	if cnt, sum, fence := recoveryReqCharges(t, l3, nextID); cnt != 1 || sum != 120 || fence != nextWin.Fence {
		t.Fatalf("reclaimed winner charges = (cnt=%d, sum=%d, fence=%d), want (1, 120, %d)", cnt, sum, fence, nextWin.Fence)
	}
	if cnt, sum, _ := recoveryReqCharges(t, l3, nextLoseID); cnt != 0 || sum != 0 {
		t.Fatalf("reclaimed loser must never be charged: (%d, %d)", cnt, sum)
	}
	if cnt, sum := recoveryTotalCharges(t, l3); cnt != 2 || sum != 240 {
		t.Fatalf("final total charges = (%d, %d), want (2, 240)", cnt, sum)
	}
	if err := a3.Shutdown(ctx); err != nil {
		t.Fatalf("final a3.Shutdown: %v", err)
	}
}

// TestRecovery_ExpiredBeforeStartAndStaleFence covers the zero-launch branch
// of the deployment.md acceptance test: race, drop, restart, replay, expire
// before Start, reject stale start with zero launches, charge and release once,
// and reclaim the slot once.
func TestRecovery_ExpiredBeforeStartAndStaleFence(t *testing.T) {
	ctx := context.Background()
	env := newRecoveryEnv(t)
	runner := newRecoveryRunner(env.pub, env.workspace)

	deadline := env.clock.Now().Add(2 * time.Minute)
	reqA := env.signedRequest(t, env.ownerAKP, "req-zero-a", "zero-launch-task", 1, 60, deadline)
	reqB := env.signedRequest(t, env.ownerBKP, "req-zero-b", "zero-launch-task", 1, 60, deadline)

	l1 := env.openLedger(t)
	if _, err := NewAuthority(ctx, l1, runner, env.pub, env.profile, &env.builder, env.clock.Now); err != nil {
		t.Fatalf("NewAuthority #1: %v", err)
	}

	link := &recoveryLink{store: l1, dropFirstWin: true}
	decA, errA, decB, errB := recoveryRaceTwo(t, ctx, link.Reserve, reqA, reqB)
	var winnerReq, loserReq Request
	var loserDec Decision
	switch {
	case errors.Is(errA, errRecoveryDropped) && errB == nil:
		winnerReq, loserReq, loserDec = reqA, reqB, decB
	case errors.Is(errB, errRecoveryDropped) && errA == nil:
		winnerReq, loserReq, loserDec = reqB, reqA, decA
	default:
		t.Fatalf("expected one dropped winner and one loser; A=(%q,%v) B=(%q,%v)", decA.State, errA, decB.State, errB)
	}
	committedWin := link.committedWin
	winnerID := winnerReq.Job.Request.RequestID

	if err := l1.Close(); err != nil {
		t.Fatalf("Close l1: %v", err)
	}
	l2 := env.openLedger(t)
	defer l2.Close()
	a2, err := NewAuthority(ctx, l2, runner, env.pub, env.profile, &env.builder, env.clock.Now)
	if err != nil {
		t.Fatalf("NewAuthority #2: %v", err)
	}
	defer a2.Shutdown(ctx)

	// Replay both requests after restart.
	if repWin, err := l2.Reserve(ctx, winnerReq); err != nil {
		t.Fatalf("replay winner: %v", err)
	} else {
		recoveryAssertDecisionEqual(t, repWin, committedWin)
	}
	if repLose, err := l2.Reserve(ctx, loserReq); err != nil {
		t.Fatalf("replay loser: %v", err)
	} else {
		recoveryAssertDecisionEqual(t, repLose, loserDec)
	}

	// Expire the lease BEFORE Start is ever attempted.
	env.clock.Advance(90 * time.Second)

	// Stale start on expired unstarted grant must be rejected without launching.
	if _, err := a2.Start(ctx, winnerID, committedWin.Fence); err == nil {
		t.Fatalf("expected stale Start on expired unstarted grant to fail")
	}
	if _, err := l2.Begin(ctx, winnerID, committedWin.Fence); !errors.Is(err, ErrExpired) {
		t.Fatalf("Begin on expired unstarted grant: got %v, want ErrExpired", err)
	}
	if runner.LaunchCount() != 0 {
		t.Fatalf("expired unstarted grant launched worker: %d", runner.LaunchCount())
	}

	// Capacity stays held until Reconcile settles the expired hold.
	if q, err := l2.Quote(ctx); err != nil || q.FreeCPU != 0 || q.FreeMemory != 0 {
		t.Fatalf("Quote before Reconcile of expired grant = %+v, err=%v; want 0 free", q, err)
	}

	if err := a2.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile expired unstarted grant: %v", err)
	}
	if runner.StopCalls(committedWin.Unit) != 0 {
		t.Fatalf("unstarted grant should not invoke Stop, got %d calls", runner.StopCalls(committedWin.Unit))
	}
	st, err := l2.Status(ctx, winnerID)
	if err != nil {
		t.Fatalf("Status(winnerID): %v", err)
	}
	if st.State != Released || st.Reason != "expired" || VerifyDecision(st, env.pub) != nil {
		t.Fatalf("unexpected settled unstarted grant: %+v", st)
	}
	if cnt, sum := recoveryTotalCharges(t, l2); cnt != 1 || sum != committedWin.Cost {
		t.Fatalf("charges after unstarted expiry = (%d, %d), want (1, %d)", cnt, sum, committedWin.Cost)
	}

	// Slot is now reclaimed once and offered with strictly increasing fence=2.
	nextReq := env.signedRequest(t, env.ownerAKP, "req-zero-next", "zero-launch-task", 2, 60, env.clock.Now().Add(2*time.Minute))
	nextDec, err := l2.Reserve(ctx, nextReq)
	if err != nil || nextDec.State != Granted || nextDec.Fence != 2 || VerifyDecision(nextDec, env.pub) != nil {
		t.Fatalf("Reserve after unstarted expiry reclaim = %+v, err=%v", nextDec, err)
	}
	if runner.LaunchCount() != 0 || len(runner.LiveUnits()) != 0 {
		t.Fatalf("unexpected launches/live units: launches=%d live=%v", runner.LaunchCount(), runner.LiveUnits())
	}
}

// TestRecovery_RestartWhileRunningNeverRelaunches verifies that an interrupted
// Running unit reconciled across restart is stopped via its saved unit name,
// never re-launched, fails closed while Stop errors, records reason "interrupted",
// charges once, and rejects stale starts.
func TestRecovery_RestartWhileRunningNeverRelaunches(t *testing.T) {
	ctx := context.Background()
	env := newRecoveryEnv(t)
	runner := newRecoveryRunner(env.pub, env.workspace)

	req := env.signedRequest(t, env.ownerAKP, "req-interrupted", "interrupted-task", 1, 60, env.clock.Now().Add(2*time.Minute))
	reqID := req.Job.Request.RequestID

	l1 := env.openLedger(t)
	a1, err := NewAuthority(ctx, l1, runner, env.pub, env.profile, &env.builder, env.clock.Now)
	if err != nil {
		t.Fatalf("NewAuthority #1: %v", err)
	}

	grant, err := l1.Reserve(ctx, req)
	if err != nil || grant.State != Granted {
		t.Fatalf("Reserve: dec=%+v err=%v", grant, err)
	}
	if _, err := a1.Start(ctx, reqID, grant.Fence); err != nil {
		t.Fatalf("Start: %v", err)
	}
	rec := recoveryWaitChan(t, runner.runStarted, "initial Run")
	if rec.Unit != grant.Unit || !runner.IsLive(grant.Unit) {
		t.Fatalf("unexpected running state: rec=%+v live=%v", rec, runner.LiveUnits())
	}

	// Simulate provider exit while worker stop cannot yet be confirmed (before expiry).
	runner.SetStopError(grant.Unit, errRecoveryStopFailed)
	if err := a1.Shutdown(ctx); !errors.Is(err, errRecoveryStopFailed) {
		t.Fatalf("a1.Shutdown with failing Stop: got %v, want wrapped %v", err, errRecoveryStopFailed)
	}
	_ = recoveryWaitChan(t, runner.stopTried, "worker settle Stop")
	_ = recoveryWaitChan(t, runner.stopTried, "shutdown reconcile Stop")
	if err := l1.Close(); err != nil {
		t.Fatalf("Close l1: %v", err)
	}

	// Reopen before expiry: must fail closed while Stop still fails.
	l2 := env.openLedger(t)
	defer l2.Close()
	if _, err := NewAuthority(ctx, l2, runner, env.pub, env.profile, &env.builder, env.clock.Now); !errors.Is(err, errRecoveryStopFailed) {
		t.Fatalf("NewAuthority #2 with failing Stop: got %v, want wrapped %v", err, errRecoveryStopFailed)
	}
	_ = recoveryWaitChan(t, runner.stopTried, "restart failed Stop")
	recoveryAssertFailClosed(t, ctx, l2, req)

	// Confirm Stop succeeds before expiry: reconciles as "interrupted", never re-runs.
	runner.SetStopError(grant.Unit, nil)
	a2, err := NewAuthority(ctx, l2, runner, env.pub, env.profile, &env.builder, env.clock.Now)
	if err != nil {
		t.Fatalf("NewAuthority #2 after Stop recovered: %v", err)
	}
	defer a2.Shutdown(ctx)
	if stopped := recoveryWaitChan(t, runner.stopTried, "confirming Stop"); stopped != grant.Unit {
		t.Fatalf("Stop unit = %q, want %q", stopped, grant.Unit)
	}

	st, err := l2.Status(ctx, reqID)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.State != Released || st.Reason != "interrupted" || VerifyDecision(st, env.pub) != nil {
		t.Fatalf("unexpected interrupted outcome: %+v", st)
	}
	if runner.LaunchCount() != 1 || len(runner.LiveUnits()) != 0 {
		t.Fatalf("expected 1 launch and 0 live units; launches=%d live=%v", runner.LaunchCount(), runner.LiveUnits())
	}
	if cnt, sum := recoveryTotalCharges(t, l2); cnt != 1 || sum != grant.Cost {
		t.Fatalf("charges after interrupted restart = (%d, %d), want (1, %d)", cnt, sum, grant.Cost)
	}
	if _, err := a2.Start(ctx, reqID, grant.Fence); err == nil {
		t.Fatalf("expected stale Start after interrupted recovery to fail")
	}
	if q, err := l2.Quote(ctx); err != nil || q.FreeCPU != 1000 || q.FreeMemory != 1024 {
		t.Fatalf("Quote after interrupted reclaim = %+v, err=%v", q, err)
	}
	if !strings.HasPrefix(grant.Unit, "nectere-lease-") {
		t.Fatalf("unexpected unit format %q", grant.Unit)
	}
}
