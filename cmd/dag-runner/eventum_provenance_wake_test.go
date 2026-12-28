package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	evapply "github.com/WillBeebe/eventum/adapter/vestigium/apply"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/trigger"
	"github.com/WillBeebe/mater/activity"
	"github.com/WillBeebe/nectere/v2/internal/provenance"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/vestigium"
)

const provTestWallTimeout = 5 * time.Second

// DropTransientPendingForTest discards strictly non-authoritative in-memory
// wake maps to verify restart reconstruction purely from durable storage.
func (r *eventumProvenanceReconciler) DropTransientPendingForTest() {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.pending = make(map[string]struct{})
	r.graphIDToSwarmID = make(map[string]string)
	r.mu.Unlock()
}

func (r *eventumProvenanceReconciler) ConsumerProgressForTest(ctx context.Context, swarmID string) (eventumReviewConsumerState, bool, error) {
	if r == nil || r.wakeBridge == nil || r.wakeBridge.hostStore == nil {
		return eventumReviewConsumerState{}, false, fmt.Errorf("eventum provenance wake host unavailable")
	}
	return r.wakeBridge.hostStore.GetConsumerProgress(ctx, strings.TrimSpace(swarmID))
}

func (r *eventumProvenanceReconciler) IngressStateForTest(ctx context.Context, swarmID string) (eventumReviewIngressState, bool, error) {
	if r == nil || r.wakeBridge == nil || r.wakeBridge.hostStore == nil {
		return eventumReviewIngressState{}, false, fmt.Errorf("eventum provenance wake host unavailable")
	}
	st, ok, err := r.wakeBridge.hostStore.GetIngress(ctx, strings.TrimSpace(swarmID))
	return st.eventumReviewIngressState, ok, err
}

type provLoopPassEvent struct {
	cause            activity.Cause
	remainingPending int
}

// provLoopTestClock implements activity.Clock with explicit readiness barriers,
// interval verification, and indexed one-shot firing (no broadcast to stale timers).
type provLoopTestClock struct {
	mu        sync.Mutex
	durations []time.Duration
	waiters   []chan time.Time
	fired     []bool
	armedCh   chan struct{}
}

func newProvLoopTestClock() *provLoopTestClock {
	return &provLoopTestClock{armedCh: make(chan struct{}, 64)}
}

func (c *provLoopTestClock) After(d time.Duration) <-chan time.Time {
	ch := make(chan time.Time, 1)
	c.mu.Lock()
	c.durations = append(c.durations, d)
	c.waiters = append(c.waiters, ch)
	c.fired = append(c.fired, false)
	c.mu.Unlock()
	select {
	case c.armedCh <- struct{}{}:
	default:
	}
	return ch
}

func (c *provLoopTestClock) waitArmed(t *testing.T, wantCount int, wantInterval time.Duration) {
	t.Helper()
	deadline := time.NewTimer(provTestWallTimeout)
	defer deadline.Stop()
	for {
		c.mu.Lock()
		n := len(c.waiters)
		var gotDur time.Duration
		if n >= wantCount {
			gotDur = c.durations[wantCount-1]
		}
		c.mu.Unlock()
		if n >= wantCount {
			if gotDur != wantInterval {
				t.Fatalf("activity.Loop timer[%d] armed with %s, want %s", wantCount-1, gotDur, wantInterval)
			}
			return
		}
		select {
		case <-c.armedCh:
		case <-deadline.C:
			t.Fatalf("timed out waiting for activity.Loop to arm timer %d (have %d)", wantCount, n)
		}
	}
}

func (c *provLoopTestClock) fireAt(t *testing.T, tickIndex int, ts time.Time) {
	t.Helper()
	c.mu.Lock()
	if tickIndex >= len(c.waiters) {
		n := len(c.waiters)
		c.mu.Unlock()
		t.Fatalf("cannot fire unarmed timer index %d (have %d)", tickIndex, n)
	}
	if c.fired[tickIndex] {
		c.mu.Unlock()
		t.Fatalf("timer index %d already fired", tickIndex)
	}
	c.fired[tickIndex] = true
	ch := c.waiters[tickIndex]
	c.mu.Unlock()
	ch <- ts
}

func advanceClockTo(t *testing.T, clk *wakeTestClock, target time.Time) time.Time {
	t.Helper()
	cur := clk.Now()
	d := target.Sub(cur)
	if d < 0 {
		t.Fatalf("clock regression: current=%s target=%s", cur, target)
	}
	if d == 0 {
		return cur
	}
	return clk.Advance(d)
}

func waitNextPass(t *testing.T, passes <-chan provLoopPassEvent, label string) provLoopPassEvent {
	t.Helper()
	select {
	case ev := <-passes:
		return ev
	case <-time.After(provTestWallTimeout):
		t.Fatalf("timed out waiting for loop pass (%s)", label)
		return provLoopPassEvent{}
	}
}

func waitLoopReady(t *testing.T, loopClk *provLoopTestClock, passes <-chan provLoopPassEvent, interval time.Duration) {
	t.Helper()
	loopClk.waitArmed(t, 1, interval)
	for {
		ev := waitNextPass(t, passes, "startup readiness")
		if ev.cause == activity.Changed && ev.remainingPending == 0 {
			return
		}
	}
}

func waitReconcileAndSettle(t *testing.T, passes <-chan provLoopPassEvent, label string) {
	t.Helper()
	var ev provLoopPassEvent
	for {
		ev = waitNextPass(t, passes, label+" (await Reconcile)")
		if ev.cause == activity.Reconcile {
			break
		}
	}
	for ev.remainingPending > 0 {
		ev = waitNextPass(t, passes, label+" (drain follow-up Changed)")
	}
}

// countingWakePort wraps a real trigger.WakePort to enforce per-call ReadChanges bounds
// and record per-scope fact/read/ack counts directly at the WakePort boundary.
type countingWakePort struct {
	trigger.WakePort
	mu                sync.Mutex
	factsByScope      map[string]int64
	readsByScope      map[string]int64
	scannedByScope    map[string]int64
	bytesByScope      map[string]int64
	acksByScope       map[string]int64
	boundViolations   []string
	maxSingleRows     int
	maxSingleScanned  int
	maxSingleBytes    int
	maxAllowedRows    int
	maxAllowedScanned int
	maxAllowedBytes   int
}

func newCountingWakePort(inner trigger.WakePort, lim eventumReviewPageLimits) *countingWakePort {
	return &countingWakePort{
		WakePort:          inner,
		factsByScope:      make(map[string]int64),
		readsByScope:      make(map[string]int64),
		scannedByScope:    make(map[string]int64),
		bytesByScope:      make(map[string]int64),
		acksByScope:       make(map[string]int64),
		maxAllowedRows:    lim.MaxRows,
		maxAllowedScanned: lim.MaxScannedRecords,
		maxAllowedBytes:   lim.MaxBytes,
	}
}

func (c *countingWakePort) RecordChange(ctx context.Context, fact trigger.ChangeFact, opts ...trigger.PublishOption) (trigger.ChangeReceipt, error) {
	sk, _ := fact.Scope.CorrelationKey()
	c.mu.Lock()
	c.factsByScope[sk]++
	c.mu.Unlock()
	return c.WakePort.RecordChange(ctx, fact, opts...)
}

func (c *countingWakePort) ReadChanges(ctx context.Context, req trigger.ScopedReadRequest) (trigger.ScopedReadResult, error) {
	sk, _ := req.Scope.CorrelationKey()
	res, err := c.WakePort.ReadChanges(ctx, req)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.readsByScope[sk]++
	c.scannedByScope[sk] += int64(res.ScannedRecords)
	c.bytesByScope[sk] += int64(res.BytesRead)
	if len(res.Records) > c.maxSingleRows {
		c.maxSingleRows = len(res.Records)
	}
	if res.ScannedRecords > c.maxSingleScanned {
		c.maxSingleScanned = res.ScannedRecords
	}
	if res.BytesRead > c.maxSingleBytes {
		c.maxSingleBytes = res.BytesRead
	}
	if req.MaxRows <= 0 || req.MaxScannedRecords <= 0 || req.MaxBytes <= 0 {
		c.boundViolations = append(c.boundViolations, fmt.Sprintf("non-positive caps: %+v", req))
	}
	if c.maxAllowedRows > 0 && (req.MaxRows > c.maxAllowedRows || len(res.Records) > c.maxAllowedRows) {
		c.boundViolations = append(c.boundViolations, fmt.Sprintf("rows exceeded cap %d: req=%d got=%d", c.maxAllowedRows, req.MaxRows, len(res.Records)))
	}
	if c.maxAllowedScanned > 0 && (req.MaxScannedRecords > c.maxAllowedScanned || res.ScannedRecords > c.maxAllowedScanned) {
		c.boundViolations = append(c.boundViolations, fmt.Sprintf("scanned exceeded cap %d: req=%d got=%d", c.maxAllowedScanned, req.MaxScannedRecords, res.ScannedRecords))
	}
	if c.maxAllowedBytes > 0 && (req.MaxBytes > c.maxAllowedBytes || res.BytesRead > c.maxAllowedBytes) {
		c.boundViolations = append(c.boundViolations, fmt.Sprintf("bytes exceeded cap %d: req=%d got=%d", c.maxAllowedBytes, req.MaxBytes, res.BytesRead))
	}
	return res, err
}

func (c *countingWakePort) AcknowledgeScoped(ctx context.Context, req trigger.ScopedAckRequest) (trigger.ScopedAckOutcome, error) {
	sk, _ := req.Scope.CorrelationKey()
	c.mu.Lock()
	c.acksByScope[sk]++
	c.mu.Unlock()
	return c.WakePort.AcknowledgeScoped(ctx, req)
}

func (c *countingWakePort) scopeCounts(scope trigger.ConsumerScope) (facts, reads, scanned, bytes, acks int64) {
	sk, _ := scope.CorrelationKey()
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.factsByScope[sk], c.readsByScope[sk], c.scannedByScope[sk], c.bytesByScope[sk], c.acksByScope[sk]
}

func (c *countingWakePort) totalCounts() (facts, reads, scanned, acks int64, violations []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, v := range c.factsByScope {
		facts += v
	}
	for _, v := range c.readsByScope {
		reads += v
	}
	for _, v := range c.scannedByScope {
		scanned += v
	}
	for _, v := range c.acksByScope {
		acks += v
	}
	return facts, reads, scanned, acks, append([]string(nil), c.boundViolations...)
}

func provScopeFor(tenant, app, swarmID, consumer string) trigger.ConsumerScope {
	return trigger.ConsumerScope{
		Tenant:      sanitizeEventumToken(tenant, 48),
		Application: sanitizeEventumToken(app, 48),
		Subject:     sanitizeEventumToken(swarmID, 80),
		Workflow:    trigger.DefaultChangeWorkflowID,
		Consumer:    consumer,
	}
}

func stableEvidenceSHA(scenario, scopeName, role, version string) string {
	return vestigium.DigestString("e03-cmp|" + scenario + "|" + scopeName + "|" + role + "|" + version)
}

// seedStableProvenanceGraphClaims writes a 2-claim up->down Vestigium graph using
// explicit stable evidence digests (instead of per-swarm random TaskRecord.ResultHash)
// so separate legacy and Eventum swarm instances are directly comparable.
func seedStableProvenanceGraphClaims(
	t *testing.T,
	graphPath string,
	now time.Time,
	upTask, downTask *swarm.TaskRecord,
	upSHA, downSHA, inputsPrefix, capSHA, method string,
) (upClaimID, downClaimID string) {
	t.Helper()
	upClaimID = provenance.ClaimID(upTask.TaskID)
	downClaimID = provenance.ClaimID(downTask.TaskID)
	mkStmt := func(rec *swarm.TaskRecord, sha, role string) string {
		var pins []string
		if rec.Result != nil {
			for _, a := range rec.Result.Artifacts {
				pins = append(pins, nex.Hash(a))
			}
		}
		raw, err := json.Marshal(provenance.HandoffEvidence{
			TaskID:       rec.TaskID,
			TaskName:     rec.Name,
			ResultHash:   sha,
			ProtocolID:   rec.ProtocolID,
			Head:         rec.ProtocolHead,
			Generation:   rec.Generation,
			ArtifactPins: pins,
			InputsHash:   vestigium.DigestString(inputsPrefix + "|" + role),
		})
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	if err := os.Remove(graphPath); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if err := vestigium.Update(graphPath, func(g *vestigium.Graph) error {
		if _, err := g.Add(vestigium.ClaimInput{
			ID:                 upClaimID,
			Statement:          mkStmt(upTask, upSHA, "up"),
			EvidenceSHA256:     upSHA,
			Author:             "nectere/nexum",
			Confidence:         1,
			Expiry:             now.Add(24 * time.Hour),
			CapsuleSHA256:      capSHA,
			VerificationMethod: method,
		}, now); err != nil {
			return err
		}
		_, err := g.Add(vestigium.ClaimInput{
			ID:                 downClaimID,
			Statement:          mkStmt(downTask, downSHA, "down"),
			EvidenceSHA256:     downSHA,
			Author:             "nectere/nexum",
			Dependencies:       []string{upClaimID},
			Confidence:         1,
			Expiry:             now.Add(24 * time.Hour),
			CapsuleSHA256:      capSHA,
			VerificationMethod: method,
		}, now)
		return err
	}); err != nil {
		t.Fatalf("seed stable vestigium graph: %v", err)
	}
	return upClaimID, downClaimID
}

func openTestProvWakePort(t *testing.T, ctx context.Context, dbPath, ns, ownerID string, clk contract.Clock, prefixes []string) trigger.WakePort {
	t.Helper()
	wp, err := trigger.OpenWakePort(ctx, trigger.WakeConfig{
		DBPath:             dbPath,
		Namespace:          ns,
		Principal:          defaultEventumReviewPrincipal,
		OwnerID:            ownerID,
		Clock:              clk,
		Executor:           newEventumReviewWakeExecutor(clk, nil),
		TargetID:           defaultEventumWakeTargetID,
		WorkflowID:         trigger.DefaultChangeWorkflowID,
		AllowedSources:     append(trigger.DefaultChangeSources(), defaultEventumReviewFactSource, "nectere-provenance"),
		AllowedRefPrefixes: prefixes,
	})
	if err != nil {
		t.Fatalf("OpenWakePort(%s): %v", dbPath, err)
	}
	return wp
}

// TestEventumProvenanceWake_DisabledByDefaultPreserves30sSweepAndZeroWakeDB verifies
// that zero-config eventumProvenanceConfig keeps legacy 30s sweep untouched, creates
// no WakePort/host/shadow SQLite databases, and still runs legacy ReconcileSwarm.
func TestEventumProvenanceWake_DisabledByDefaultPreserves30sSweepAndZeroWakeDB(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 4, 0, 0, 0, time.UTC)
	clk := newWakeTestClock(t0)
	fix := setupProvenanceSwarmFixture(t, t0)

	upTask := fix.settleTask(t, "up_task", "upstream-v1", "", "")
	downTask := fix.settleTask(t, "down_task", "downstream-v1", "", "")
	target, _ := fix.mgr.ProvenanceGraphTarget(fix.swarmID)
	upClaimID, downClaimID := seedProvenanceGraphClaims(t, target.GraphPath, t0, upTask, downTask, vestigium.DigestString("cap-def"), "provenance")
	clk.Advance(time.Minute)
	revUp := vestigium.DigestString("upstream-v2")
	if err := vestigium.Update(target.GraphPath, func(g *vestigium.Graph) error {
		_, err := g.Revise(vestigium.ClaimRevision{ID: upClaimID, EvidenceSHA256: &revUp}, clk.Now())
		return err
	}); err != nil {
		t.Fatal(err)
	}

	recheckSHA := vestigium.DigestString("legacy-default-v2")
	rec, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
		DataDir:  fix.dir,
		Clock:    clk,
		SwarmMgr: fix.mgr,
		AutoVerify: func(_ context.Context, _ string, ref swarm.ProvenanceTaskRef, _ contract.ClaimView) (provenanceAutoVerifyResult, error) {
			if ref.TaskName != "down_task" {
				return provenanceAutoVerifyResult{}, nil
			}
			return provenanceAutoVerifyResult{
				Verified:       true,
				EvidenceSHA256: recheckSHA,
				CompletedAt:    clk.Now(),
				ReceiptRef:     "buildbroker:default-v2",
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("newEventumProvenanceReconciler(default): %v", err)
	}
	defer rec.Stop()

	if rec.sweepInterval != defaultProvenanceSweepInterval || defaultProvenanceSweepInterval != 30*time.Second {
		t.Fatalf("sweepInterval=%s, want untouched 30s legacy default", rec.sweepInterval)
	}
	if rec.mode != eventumProvenanceModeLegacy {
		t.Fatalf("default mode=%q, want empty legacy mode", rec.mode)
	}
	if rec.wakeBridge != nil || rec.shadow != nil {
		t.Fatalf("disabled default must not initialize wakeBridge=%v or shadow=%v", rec.wakeBridge != nil, rec.shadow != nil)
	}
	for _, unexpected := range []string{
		filepath.Join(fix.dir, "eventum", "provenance_host.db"),
		filepath.Join(fix.dir, "eventum", "provenance_wake.db"),
		filepath.Join(fix.dir, "eventum", "provenance_shadow.db"),
	} {
		if _, err := osStatNotExistCheck(unexpected); !errors.Is(err, errFileDoesNotExist) {
			t.Fatalf("unexpected WakePort/shadow db %s created under disabled default: %v", unexpected, err)
		}
	}

	rep, err := rec.ReconcileSwarm(ctx, fix.swarmID)
	if err != nil || rep.Applied != 1 {
		t.Fatalf("legacy default ReconcileSwarm: rep=%+v err=%v", rep, err)
	}
	g, _ := vestigium.Load(target.GraphPath)
	c, _ := g.Get(downClaimID)
	if c.Revision != 2 || c.EvidenceSHA256 != recheckSHA || c.Stale {
		t.Fatalf("legacy default claim mismatch: rev=%d sha=%s stale=%t", c.Revision, c.EvidenceSHA256, c.Stale)
	}
}

// TestEventumProvenanceWake_ObserveVerifyApplySeparationAndStaleWriteRejection verifies:
//  1. Observe, candidate verify, and conditional apply run in strict order as separate steps.
//  2. Expected evidence head, original apply intent, and independent Executor.Verify are preserved.
//  3. Negative controls for stale writes, unverified results, nil Executor, and mismatched digests.
func TestEventumProvenanceWake_ObserveVerifyApplySeparationAndStaleWriteRejection(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 4, 5, 0, 0, time.UTC)
	clk := newWakeTestClock(t0)
	fix := setupProvenanceSwarmFixture(t, t0)

	upTask := fix.settleTask(t, "up_task", "upstream-v1", "", "")
	downTask := fix.settleTask(t, "down_task", "downstream-v1", "", "")
	target, ok := fix.mgr.ProvenanceGraphTarget(fix.swarmID)
	if !ok {
		t.Fatal("ProvenanceGraphTarget missing")
	}
	upClaimID, downClaimID := seedProvenanceGraphClaims(
		t, target.GraphPath, t0, upTask, downTask, vestigium.DigestString("cap-e03-sep"), "provenance",
	)

	clk.Advance(time.Minute)
	revUp := vestigium.DigestString("upstream-v2")
	if err := vestigium.Update(target.GraphPath, func(g *vestigium.Graph) error {
		_, err := g.Revise(vestigium.ClaimRevision{ID: upClaimID, EvidenceSHA256: &revUp}, clk.Now())
		return err
	}); err != nil {
		t.Fatal(err)
	}

	newerHeadSHA := vestigium.DigestString("newer-authoritative-head-v2")
	staleCandidateSHA := vestigium.DigestString("stale-candidate-v1")
	var (
		mu              sync.Mutex
		stages          []string
		verifyHookCalls atomic.Int32
		returnUnverif   atomic.Bool
	)
	recordStage := func(s string) {
		mu.Lock()
		stages = append(stages, s)
		mu.Unlock()
	}

	rec, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
		DataDir:       fix.dir,
		Clock:         clk,
		SweepInterval: defaultProvenanceSweepInterval,
		SwarmMgr:      fix.mgr,
		Mode:          eventumProvenanceModeEventumScheduler,
		Wake: &eventumProvenanceWakeOptions{
			AutoHandoff: true,
		},
		OnObserve: func(_ string) {
			recordStage("observe")
		},
		OnRescan: func(_ string, out contract.ApplyOutcome) {
			recordStage("apply_" + string(out.Status))
		},
		AutoVerify: func(_ context.Context, _ string, ref swarm.ProvenanceTaskRef, cv contract.ClaimView) (provenanceAutoVerifyResult, error) {
			verifyHookCalls.Add(1)
			recordStage("verify")
			if ref.TaskName != "down_task" {
				return provenanceAutoVerifyResult{}, nil
			}
			if returnUnverif.Load() {
				return provenanceAutoVerifyResult{
					Verified:       false,
					EvidenceSHA256: vestigium.DigestString("unverified-output"),
					Summary:        "unit tests failed",
				}, nil
			}
			if cv.Revision == 1 {
				clk.Advance(time.Second)
				if uErr := vestigium.Update(target.GraphPath, func(g *vestigium.Graph) error {
					_, rErr := g.Revise(vestigium.ClaimRevision{
						ID:             downClaimID,
						EvidenceSHA256: &newerHeadSHA,
					}, clk.Now())
					return rErr
				}); uErr != nil {
					return provenanceAutoVerifyResult{}, uErr
				}
			}
			return provenanceAutoVerifyResult{
				Verified:           true,
				EvidenceSHA256:     staleCandidateSHA,
				VerificationMethod: "provenance",
				CompletedAt:        clk.Now(),
				ReceiptRef:         "buildbroker:stale-race",
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("newEventumProvenanceReconciler: %v", err)
	}
	defer rec.Stop()

	// Negative control 1: unverified AutoVerify result does not mutate graph and surfaces attention.
	returnUnverif.Store(true)
	repUnv, err := rec.ReconcileViaScheduler(ctx, fix.swarmID)
	if err != nil || repUnv.Applied != 0 || repUnv.AttentionSurfaced != 1 {
		t.Fatalf("expected unverified candidate rejected with 1 attention item, got rep=%+v err=%v", repUnv, err)
	}
	gUnv, _ := vestigium.Load(target.GraphPath)
	cUnv, _ := gUnv.Get(downClaimID)
	if cUnv.Revision != 1 || !cUnv.Stale {
		t.Fatalf("unverified candidate mutated claim: rev=%d stale=%t", cUnv.Revision, cUnv.Stale)
	}

	// Negative control 2: stale candidate after concurrent advance to rev 2 is rejected as ApplySuperseded.
	returnUnverif.Store(false)
	mu.Lock()
	stages = nil
	mu.Unlock()
	clk.Advance(time.Second)
	revUp2 := vestigium.DigestString("upstream-v3")
	if err := vestigium.Update(target.GraphPath, func(g *vestigium.Graph) error {
		_, err := g.Revise(vestigium.ClaimRevision{ID: upClaimID, EvidenceSHA256: &revUp2}, clk.Now())
		return err
	}); err != nil {
		t.Fatal(err)
	}

	rep, err := rec.ReconcileViaScheduler(ctx, fix.swarmID)
	if err != nil {
		t.Fatalf("ReconcileViaScheduler(stale race): %v", err)
	}
	if rep.Applied != 0 || rep.Superseded != 1 {
		t.Fatalf("expected stale write rejection (Applied=0, Superseded=1), got %+v", rep)
	}
	if verifyHookCalls.Load() != 2 {
		t.Fatalf("AutoVerify calls=%d, want 2", verifyHookCalls.Load())
	}
	mu.Lock()
	gotStages := strings.Join(stages, "->")
	mu.Unlock()
	if gotStages != "observe->verify->apply_superseded" {
		t.Fatalf("domain stage order=%q, want observe->verify->apply_superseded", gotStages)
	}

	gAfter, err := vestigium.Load(target.GraphPath)
	if err != nil {
		t.Fatal(err)
	}
	gotDown, ok := gAfter.Get(downClaimID)
	if !ok {
		t.Fatal("missing downClaimID")
	}
	if gotDown.Revision != 2 || gotDown.EvidenceSHA256 != newerHeadSHA {
		t.Fatalf("stale write overwrote newer head! got rev=%d sha=%s, want rev=2 sha=%s",
			gotDown.Revision, gotDown.EvidenceSHA256, newerHeadSHA)
	}

	// Negative control 3: nil Executor ApplyRequest fails closed.
	var emptyReq evapply.ApplyRequest
	if res, applyErr := rec.applier.VerifyAndApply(ctx, emptyReq); applyErr == nil || res.Outcome.Status == contract.ApplyApplied {
		t.Fatalf("expected nil-Executor ApplyRequest to fail closed, got res=%+v err=%v", res, applyErr)
	}

	// Negative control 4: nectereProvenanceExecutor rejects mismatched OutputDigest / PolicyDigest.
	wantOut := contract.Digest(vestigium.DigestString("expected-out"))
	exec := &nectereProvenanceExecutor{
		clock:          clk,
		expectedHandle: "buildbroker:down_task",
		expectedOutput: wantOut,
		expectedTaskID: downTask.TaskID,
		policyDigest:   rec.policyDigest,
		completedAt:    clk.Now(),
		receiptRef:     "buildbroker:neg",
	}
	if _, vErr := exec.Verify(ctx, contract.Pins{
		Handle:       "buildbroker:down_task",
		PolicyDigest: rec.policyDigest,
	}, contract.Observation{
		Handle:       "buildbroker:down_task",
		Status:       contract.EffectCompleted,
		TaskID:       downTask.TaskID,
		OutputDigest: contract.Digest(vestigium.DigestString("tampered-out")),
	}); vErr == nil || contract.ReasonOf(vErr) != contract.ReasonReceiptMismatch {
		t.Fatalf("expected ReasonReceiptMismatch on tampered OutputDigest, got %v", vErr)
	}
	if _, vErr := exec.Verify(ctx, contract.Pins{
		Handle:       "buildbroker:down_task",
		PolicyDigest: contract.Digest(vestigium.DigestString("wrong-policy")),
	}, contract.Observation{
		Handle:       "buildbroker:down_task",
		Status:       contract.EffectCompleted,
		TaskID:       downTask.TaskID,
		OutputDigest: wantOut,
	}); vErr == nil || contract.ReasonOf(vErr) != contract.ReasonReceiptMismatch {
		t.Fatalf("expected ReasonReceiptMismatch on mismatched PolicyDigest, got %v", vErr)
	}
}

// TestEventumProvenanceWake_IndependentCursorReviewAckCannotDrainProvenanceAndRestart verifies
// symmetric review/provenance cursor isolation across a shared WakePort SQLite DB and full restart.
func TestEventumProvenanceWake_IndependentCursorReviewAckCannotDrainProvenanceAndRestart(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 4, 10, 0, 0, time.UTC)
	clk := newWakeTestClock(t0)
	fix := setupProvenanceSwarmFixture(t, t0)

	upTask := fix.settleTask(t, "up_task", "upstream-v1", "", "")
	downTask := fix.settleTask(t, "down_task", "downstream-v1", "", "")
	target, _ := fix.mgr.ProvenanceGraphTarget(fix.swarmID)
	upClaimID, downClaimID := seedProvenanceGraphClaims(
		t, target.GraphPath, t0, upTask, downTask, vestigium.DigestString("cap-dual"), "provenance",
	)
	clk.Advance(time.Minute)
	revUp := vestigium.DigestString("upstream-v2")
	if err := vestigium.Update(target.GraphPath, func(g *vestigium.Graph) error {
		_, err := g.Revise(vestigium.ClaimRevision{ID: upClaimID, EvidenceSHA256: &revUp}, clk.Now())
		return err
	}); err != nil {
		t.Fatal(err)
	}

	sharedWakeDB := filepath.Join(fix.dir, "eventum", "shared_dual_wake.db")
	sharedWake := openTestProvWakePort(t, ctx, sharedWakeDB, defaultEventumReviewNamespace, "dual-consumer-host", clk, []string{"review.", "provenance."})

	reviewScope := provScopeFor(defaultEventumReviewTenant, defaultEventumReviewApplication, fix.swarmID, trigger.ConsumerReview)
	provScope := provScopeFor(defaultEventumReviewTenant, defaultEventumReviewApplication, fix.swarmID, trigger.ConsumerProvenance)

	revRcpt, err := sharedWake.RecordChange(ctx, trigger.ChangeFact{
		Topic:         trigger.TopicReviewChanged,
		Namespace:     defaultEventumReviewNamespace,
		Source:        defaultEventumReviewFactSource,
		ID:            "rev.dual.1",
		OccurredAt:    clk.Now(),
		Scope:         reviewScope,
		RecordRef:     "review.seq.00000000000000000001.test",
		PayloadDigest: contract.Digest(vestigium.DigestString("rev-dual-1")),
	})
	if err != nil {
		_ = sharedWake.Close()
		t.Fatalf("RecordChange(review.1): %v", err)
	}
	provRcpt, err := sharedWake.RecordChange(ctx, trigger.ChangeFact{
		Topic:         trigger.TopicProvenanceChanged,
		Namespace:     defaultEventumReviewNamespace,
		Source:        "nectere-provenance",
		ID:            "prov.dual.1",
		OccurredAt:    clk.Now(),
		Scope:         provScope,
		RecordRef:     "provenance.seq.00000000000000000001.drift",
		PayloadDigest: contract.Digest(vestigium.DigestString("prov-dual-1")),
		GraphID:       sanitizeProvenanceGraphID(fix.swarmID),
		ClaimID:       downClaimID,
		HeadDigest:    contract.Digest(revUp),
	})
	if err != nil {
		_ = sharedWake.Close()
		t.Fatalf("RecordChange(prov.1): %v", err)
	}
	if revRcpt.WakeState.ScopeKey == provRcpt.WakeState.ScopeKey {
		_ = sharedWake.Close()
		t.Fatalf("review and provenance collided on ScopeKey=%s", revRcpt.WakeState.ScopeKey)
	}
	if _, err := sharedWake.Drain(ctx); err != nil {
		_ = sharedWake.Close()
		t.Fatalf("sharedWake.Drain: %v", err)
	}

	revWS, okRev, err := sharedWake.LookupScopedWake(ctx, reviewScope)
	if err != nil || !okRev || revWS.ActiveGeneration == 0 || revWS.DeliveredThroughSeq == 0 {
		_ = sharedWake.Close()
		t.Fatalf("review wake not delivered: ok=%t ws=%+v err=%v", okRev, revWS, err)
	}
	revAckReceipt := trigger.FormatScopedAckReceipt(revWS.ScopeKey, revWS.ActiveGeneration, revWS.DeliveredThroughSeq, "rev-only")
	if _, err := sharedWake.AcknowledgeScoped(ctx, trigger.ScopedAckRequest{
		Scope:      reviewScope,
		Generation: revWS.ActiveGeneration,
		ThroughSeq: revWS.DeliveredThroughSeq,
		ReceiptRef: revAckReceipt,
		WriterID:   "dual-consumer-host",
	}); err != nil {
		_ = sharedWake.Close()
		t.Fatalf("AcknowledgeScoped(review): %v", err)
	}

	provWS, foundProv, err := sharedWake.LookupScopedWake(ctx, provScope)
	if err != nil || !foundProv {
		_ = sharedWake.Close()
		t.Fatalf("LookupScopedWake(provenance): found=%t err=%v", foundProv, err)
	}
	if provWS.AckedThroughSeq != 0 || !provWS.Dirty || provWS.PendingFacts == 0 || provWS.DeliveredThroughSeq == 0 {
		_ = sharedWake.Close()
		t.Fatalf("review ack leaked into provenance wake state: %+v", provWS)
	}

	if err := sharedWake.Close(); err != nil {
		t.Fatalf("close sharedWake: %v", err)
	}
	clk.Advance(5 * time.Second)
	reopenedWake := openTestProvWakePort(t, ctx, sharedWakeDB, defaultEventumReviewNamespace, "dual-consumer-host", clk, []string{"review.", "provenance."})
	defer reopenedWake.Close()

	revAfterReopen, _, _ := reopenedWake.LookupScopedWake(ctx, reviewScope)
	if revAfterReopen.AckedThroughSeq != revWS.DeliveredThroughSeq || revAfterReopen.Dirty || revAfterReopen.LastAckReceipt != revAckReceipt {
		t.Fatalf("review ack lost across restart: %+v", revAfterReopen)
	}
	provAfterReopen, _, _ := reopenedWake.LookupScopedWake(ctx, provScope)
	if provAfterReopen.AckedThroughSeq != 0 || !provAfterReopen.Dirty || provAfterReopen.PendingFacts == 0 {
		t.Fatalf("provenance pending state lost across restart: %+v", provAfterReopen)
	}

	recheckSHA := vestigium.DigestString("recheck-after-restart-v2")
	recRestart, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
		DataDir:       fix.dir,
		Clock:         clk,
		SweepInterval: defaultProvenanceSweepInterval,
		SwarmMgr:      fix.mgr,
		Mode:          eventumProvenanceModeEventumScheduler,
		Wake: &eventumProvenanceWakeOptions{
			WakePort:    reopenedWake,
			Namespace:   defaultEventumReviewNamespace,
			Tenant:      defaultEventumReviewTenant,
			Application: defaultEventumReviewApplication,
			WriterID:    "dual-consumer-host",
			AutoHandoff: true,
		},
		AutoVerify: func(_ context.Context, _ string, ref swarm.ProvenanceTaskRef, _ contract.ClaimView) (provenanceAutoVerifyResult, error) {
			if ref.TaskName != "down_task" {
				return provenanceAutoVerifyResult{}, nil
			}
			return provenanceAutoVerifyResult{
				Verified:           true,
				EvidenceSHA256:     recheckSHA,
				VerificationMethod: "provenance",
				CompletedAt:        clk.Now(),
				ReceiptRef:         "buildbroker:after-restart",
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("newEventumProvenanceReconciler(restart): %v", err)
	}
	defer recRestart.Stop()
	recRestart.DropTransientPendingForTest()

	rep, err := recRestart.ReconcileViaScheduler(ctx, fix.swarmID)
	if err != nil || rep.Applied != 1 {
		t.Fatalf("expected provenance consumer to drain pending work after restart, got rep=%+v err=%v", rep, err)
	}
	gAfter, _ := vestigium.Load(target.GraphPath)
	cAfter, _ := gAfter.Get(downClaimID)
	if cAfter.Revision != 2 || cAfter.EvidenceSHA256 != recheckSHA || cAfter.Stale {
		t.Fatalf("downClaimID after restart drain = (rev=%d sha=%s stale=%t), want (2,%s,false)",
			cAfter.Revision, cAfter.EvidenceSHA256, cAfter.Stale, recheckSHA)
	}
	provWSDone, _, _ := reopenedWake.LookupScopedWake(ctx, provScope)
	if provWSDone.AckedThroughSeq == 0 || provWSDone.AckedThroughSeq != provWSDone.HighestFactSeq || provWSDone.Dirty || provWSDone.PendingFacts != 0 {
		t.Fatalf("expected provenance fully acked after drain, got %+v", provWSDone)
	}
	revWSDone, _, _ := reopenedWake.LookupScopedWake(ctx, reviewScope)
	if revWSDone.AckedThroughSeq != revWS.DeliveredThroughSeq || revWSDone.LastAckReceipt != revAckReceipt {
		t.Fatalf("review ack state altered by provenance drain: got %+v want receipt=%s", revWSDone, revAckReceipt)
	}

	// Reverse negative control: enqueue rev.dual.2 and prov.dual.2; draining/acking provenance MUST NOT drain review.
	clk.Advance(time.Second)
	rev2Rcpt, err := reopenedWake.RecordChange(ctx, trigger.ChangeFact{
		Topic:         trigger.TopicReviewChanged,
		Namespace:     defaultEventumReviewNamespace,
		Source:        defaultEventumReviewFactSource,
		ID:            "rev.dual.2",
		OccurredAt:    clk.Now(),
		Scope:         reviewScope,
		RecordRef:     "review.seq.00000000000000000002.test",
		PayloadDigest: contract.Digest(vestigium.DigestString("rev-dual-2")),
	})
	if err != nil {
		t.Fatalf("RecordChange(review.2): %v", err)
	}
	if _, err := reopenedWake.RecordChange(ctx, trigger.ChangeFact{
		Topic:         trigger.TopicProvenanceChanged,
		Namespace:     defaultEventumReviewNamespace,
		Source:        "nectere-provenance",
		ID:            "prov.dual.2",
		OccurredAt:    clk.Now(),
		Scope:         provScope,
		RecordRef:     "provenance.seq.00000000000000000002.rescan",
		PayloadDigest: contract.Digest(vestigium.DigestString("prov-dual-2")),
		GraphID:       sanitizeProvenanceGraphID(fix.swarmID),
	}); err != nil {
		t.Fatalf("RecordChange(prov.2): %v", err)
	}
	if _, err := reopenedWake.Drain(ctx); err != nil {
		t.Fatalf("reopenedWake.Drain(2): %v", err)
	}
	if _, err := recRestart.ReconcileViaScheduler(ctx, fix.swarmID); err != nil {
		t.Fatalf("ReconcileViaScheduler(2): %v", err)
	}
	revWS2, _, _ := reopenedWake.LookupScopedWake(ctx, reviewScope)
	if revWS2.AckedThroughSeq != revWS.DeliveredThroughSeq || revWS2.HighestFactSeq < rev2Rcpt.Record.Seq || !revWS2.Dirty || revWS2.PendingFacts != 1 {
		t.Fatalf("provenance ack leaked into rev.dual.2: %+v", revWS2)
	}

	// Close & reopen WakePort again while provenance is acked and rev.dual.2 remains pending.
	provWS2, _, _ := reopenedWake.LookupScopedWake(ctx, provScope)
	recRestart.Stop()
	if err := reopenedWake.Close(); err != nil {
		t.Fatalf("close reopenedWake: %v", err)
	}
	reopenedWake2 := openTestProvWakePort(t, ctx, sharedWakeDB, defaultEventumReviewNamespace, "dual-consumer-host", clk, []string{"review.", "provenance."})
	defer reopenedWake2.Close()
	provAfter2, _, _ := reopenedWake2.LookupScopedWake(ctx, provScope)
	if provAfter2.AckedThroughSeq != provWS2.AckedThroughSeq || provAfter2.Dirty || provAfter2.PendingFacts != 0 {
		t.Fatalf("provenance ack lost across reverse restart: %+v", provAfter2)
	}
	revAfter2, _, _ := reopenedWake2.LookupScopedWake(ctx, reviewScope)
	if revAfter2.AckedThroughSeq != revWS.DeliveredThroughSeq || !revAfter2.Dirty || revAfter2.PendingFacts != 1 {
		t.Fatalf("pending rev.dual.2 lost across reverse restart: %+v", revAfter2)
	}
}
