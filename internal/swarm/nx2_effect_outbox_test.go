package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/adapter"
	"github.com/WillBeebe/nexum/v3/nex"
)

func initNX2TestSwarm(t *testing.T, mgr *Manager, coordConv, title string) *SwarmSnapshot {
	t.Helper()
	snap, err := mgr.InitSwarm(context.Background(), InitSwarmRequest{
		Title:             title,
		GoalPurpose:       "Verify NX-2 crash-safe adapter outbox and fencing",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm(%s): %v", title, err)
	}
	return snap
}

func assertPrivatePerms(t *testing.T, dir string) {
	t.Helper()
	info, err := os.Lstat(dir)
	if err != nil {
		t.Fatalf("Lstat(%s): %v", dir, err)
	}
	if !info.IsDir() || info.Mode().Perm()&0o077 != 0 {
		t.Fatalf("expected 0700 private dir for %s, got %#o", dir, info.Mode().Perm())
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	for _, e := range entries {
		p := filepath.Join(dir, e.Name())
		fi, err := os.Lstat(p)
		if err != nil {
			t.Fatalf("Lstat(%s): %v", p, err)
		}
		if fi.Mode().Perm()&0o077 != 0 {
			t.Fatalf("expected 0600 private file for %s, got %#o", p, fi.Mode().Perm())
		}
	}
}

func TestNX2_EffectOutbox_LifecyclePermissionsAndSignedOutbox(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	coordConv := "conv-nx2-lifecycle-coord"
	snap := initNX2TestSwarm(t, mgr, coordConv, "NX2 Lifecycle Swarm")

	var execCount atomic.Int32
	var sealedGens []uint64
	var sealMu sync.Mutex

	ciDest := &FuncEffectDestination{
		Space:      EffectNamespaceCI,
		Idempotent: true,
		ExecFn: func(intent adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
			if fence.Generation == 0 || len(fence.Token) != 32 {
				return adapter.OutcomeUnknown, adapter.ErrFenced
			}
			execCount.Add(1)
			return adapter.OutcomeConfirmed, nil
		},
		QueryFn: func(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
			if execCount.Load() > 0 {
				return adapter.OutcomeConfirmed, nil
			}
			return adapter.OutcomeNotDispatched, nil
		},
		SealFn: func(_ context.Context, _ string, generation uint64) error {
			sealMu.Lock()
			sealedGens = append(sealedGens, generation)
			sealMu.Unlock()
			return nil
		},
	}
	if err := mgr.RegisterEffectDestination(ciDest); err != nil {
		t.Fatalf("RegisterEffectDestination(ci): %v", err)
	}

	// 1. Intend -> phase=intended.
	intended, err := mgr.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID:        snap.SwarmID,
		CallerConvID:   coordConv,
		EffectID:       "ci-run-001",
		Namespace:      EffectNamespaceCI,
		Action:         "trigger_ci",
		IdempotencyKey: "idem-ci-001",
		Payload:        json.RawMessage(`{"workflow":"race-gate","sha":"abc123"}`),
	})
	if err != nil {
		t.Fatalf("EnqueueExternalEffect: %v", err)
	}
	if intended.Phase != adapter.EffectPhaseIntended || intended.AdapterPhase != adapter.EffectPhaseIntended {
		t.Fatalf("expected phase=intended, got phase=%q adapter=%q", intended.Phase, intended.AdapterPhase)
	}
	if intended.Confirmed {
		t.Fatal("intended effect must not be confirmed yet")
	}
	if execCount.Load() != 0 {
		t.Fatalf("expected 0 executions on intend, got %d", execCount.Load())
	}

	// Idempotent re-intend with identical spec succeeds cleanly.
	if _, err := mgr.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID:        snap.SwarmID,
		CallerConvID:   coordConv,
		EffectID:       "ci-run-001",
		Namespace:      EffectNamespaceCI,
		Action:         "trigger_ci",
		IdempotencyKey: "idem-ci-001",
		Payload:        json.RawMessage(`{"sha":"abc123","workflow":"race-gate"}`),
	}); err != nil {
		t.Fatalf("idempotent re-intend failed: %v", err)
	}

	// Conflicting re-intend with mutated payload fails closed with adapter.ErrConflict.
	if _, err := mgr.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		EffectID:     "ci-run-001",
		Namespace:    EffectNamespaceCI,
		Action:       "trigger_ci",
		Payload:      json.RawMessage(`{"workflow":"tampered"}`),
	}); !errors.Is(err, adapter.ErrConflict) {
		t.Fatalf("expected adapter.ErrConflict on mutated payload, got %v", err)
	}

	// 2. Apply -> intended -> dispatching -> confirmed.
	applied, err := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		EffectID:     "ci-run-001",
	})
	if err != nil {
		t.Fatalf("ApplyExternalEffect: %v", err)
	}
	if applied.Phase != adapter.EffectPhaseConfirmed || !applied.Confirmed {
		t.Fatalf("expected confirmed effect, got phase=%q confirmed=%v", applied.Phase, applied.Confirmed)
	}
	if !strings.HasPrefix(applied.ConfirmEvidence, "execute:") {
		t.Fatalf("expected execute:<digest> confirm evidence, got %q", applied.ConfirmEvidence)
	}
	if applied.FenceGeneration != 1 || applied.Attempts != 1 || applied.ReceiptHash == "" {
		t.Fatalf("unexpected apply metadata: gen=%d attempts=%d receipt=%q", applied.FenceGeneration, applied.Attempts, applied.ReceiptHash)
	}
	wantHistory := []string{adapter.EffectPhaseIntended, adapter.EffectPhaseDispatching, adapter.EffectPhaseConfirmed}
	if !slices.Equal(applied.PhaseHistory, wantHistory) {
		t.Fatalf("expected phase_history=%v, got %v", wantHistory, applied.PhaseHistory)
	}
	if execCount.Load() != 1 {
		t.Fatalf("expected exactly 1 execution, got %d", execCount.Load())
	}

	// Re-applying already confirmed effect is strictly idempotent (zero duplicate execution).
	reapplied, err := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		EffectID:     "ci-run-001",
	})
	if err != nil {
		t.Fatalf("idempotent re-apply: %v", err)
	}
	if reapplied.Phase != adapter.EffectPhaseConfirmed || execCount.Load() != 1 {
		t.Fatalf("expected idempotent re-apply with 1 total execution, got phase=%q count=%d", reapplied.Phase, execCount.Load())
	}

	// 3. Exercise AEAD adapter.Outbox with a real signed nex.Operation + RecordVerified.
	storeDir := filepath.Join(t.TempDir(), "nex-store")
	storeKey := make([]byte, 32)
	for i := range storeKey {
		storeKey[i] = byte(i + 7)
	}
	nexStore, err := nex.OpenStore(storeDir, storeKey)
	if err != nil {
		t.Fatalf("nex.OpenStore: %v", err)
	}
	alice, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	bob, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	alicePub, _ := alice.Public()
	bobPub, _ := bob.Public()
	authID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	authPub, _ := authID.Public()
	now := time.Now().UTC()
	contract, err := nex.New("work.bounty", alicePub, bobPub, 10, "nx2-outbox-test", now, now.Add(time.Hour))
	if err != nil {
		t.Fatalf("nex.New: %v", err)
	}
	if err := nexStore.Create(contract); err != nil {
		t.Fatalf("nexStore.Create: %v", err)
	}
	agID := contract.ID()
	op, err := nexStore.Prepare(agID, "op-sign-1", "lock", "nx2-checked")
	if err != nil {
		t.Fatalf("nexStore.Prepare: %v", err)
	}
	opSig := nex.Sign(alice, "operation", op)
	signedObj, err := adapter.EncodeOperation(op, opSig, now)
	if err != nil {
		t.Fatalf("EncodeOperation: %v", err)
	}
	if err := mgr.EnqueueSignedOutboxItem(ctx, snap.SwarmID, adapter.OutboundItem{
		Version:      adapter.Version,
		Tenant:       snap.SwarmID,
		AgreementID:  agID,
		OperationID:  op.ID,
		Kind:         adapter.KindAgreement,
		SignedObject: signedObj,
		Destination:  "store-auth",
		CreatedAt:    now,
	}); err != nil {
		t.Fatalf("EnqueueSignedOutboxItem: %v", err)
	}
	storeAuth := &adapter.StoreAuthority{Tenant: snap.SwarmID, Store: nexStore, Now: func() time.Time { return now }}
	resp, err := mgr.ReconcileSignedOutboxItem(ctx, snap.SwarmID, op.ID, storeAuth)
	if err != nil {
		t.Fatalf("ReconcileSignedOutboxItem: %v", err)
	}
	respSig := adapter.SignResponse(authID, resp)
	receiptRec, err := mgr.RecordExternalEffectReceipt(ctx, ExternalEffectReceiptRequest{
		SwarmID:           snap.SwarmID,
		CallerConvID:      coordConv,
		EffectID:          "ci-run-001",
		ConfirmEvidence:   "verified-outbox:" + resp.ReceiptHead,
		OutboxOperationID: op.ID,
		OutboxResponse:    &resp,
		OutboxAuthority:   authPub,
		OutboxSignature:   respSig,
	})
	if err != nil {
		t.Fatalf("RecordExternalEffectReceipt: %v", err)
	}
	if receiptRec.ConfirmEvidence != "verified-outbox:"+resp.ReceiptHead {
		t.Fatalf("expected updated confirm evidence, got %q", receiptRec.ConfirmEvidence)
	}

	// 4. Verify 0700 dirs and 0600 files for effects/, outbox/, coordinator/, and effects_manifest.enc.
	swarmDir := filepath.Join(dir, "swarms", snap.SwarmID)
	assertPrivatePerms(t, filepath.Join(swarmDir, "effects"))
	assertPrivatePerms(t, filepath.Join(swarmDir, "outbox"))
	assertPrivatePerms(t, filepath.Join(swarmDir, "coordinator"))
	manifestInfo, err := os.Lstat(filepath.Join(swarmDir, "effects_manifest.enc"))
	if err != nil {
		t.Fatalf("Lstat(effects_manifest.enc): %v", err)
	}
	if manifestInfo.Mode().Perm()&0o077 != 0 {
		t.Fatalf("expected 0600 effects_manifest.enc, got %#o", manifestInfo.Mode().Perm())
	}

	// 5. Manager.Close() cleanly seals epoch & adapter.Outbox admission.
	mgr.Close()
	sealMu.Lock()
	gotSealed := slices.Clone(sealedGens)
	sealMu.Unlock()
	if !slices.Contains(gotSealed, uint64(1)) {
		t.Fatalf("expected EpochSealer to seal generation 1 on Close, got %v", gotSealed)
	}
	reopenedOutbox, err := adapter.OpenOutbox(filepath.Join(swarmDir, "outbox"), mgr.vaultKey)
	if err != nil {
		t.Fatalf("reopen adapter.Outbox: %v", err)
	}
	sealed, gen, err := reopenedOutbox.AdmissionSealed()
	if err != nil || !sealed || gen != 1 {
		t.Fatalf("expected outbox admission sealed at gen 1 after Close, got sealed=%v gen=%d err=%v", sealed, gen, err)
	}
}

func TestNX2_EffectOutbox_CrashRestartReconcileAndQuarantine(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// Persistent synthetic backends surviving Manager crash/restart.
	var (
		mu             sync.Mutex
		ciExecuted     = map[string]bool{}
		ciExecCount    int
		ciQueryCount   int
		notDispExec    int
		webhookExec    int
		webhookAttempt int
	)

	// --- Process 1 (will suffer simulated hard crashes without Close) ---
	m1, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(m1): %v", err)
	}
	coordConv := "conv-nx2-crash-coord"
	snap := initNX2TestSwarm(t, m1, coordConv, "NX2 Crash Recovery Swarm")

	// Dest A: "ci" — executes remote mutation then panics (simulating SIGKILL while EffectAdapter is in "dispatching"!).
	if err := m1.RegisterEffectDestination(&FuncEffectDestination{
		Space:      EffectNamespaceCI,
		Idempotent: true,
		ExecFn: func(intent adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
			mu.Lock()
			ciExecCount++
			ciExecuted[ref.Digest] = true
			mu.Unlock()
			panic("simulated SIGKILL mid-dispatch after remote mutation")
		},
		QueryFn: func(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
			mu.Lock()
			defer mu.Unlock()
			if ciExecuted[ref.Digest] {
				return adapter.OutcomeConfirmed, nil
			}
			return adapter.OutcomeNotDispatched, nil
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Dest B: "notdisp" — panics BEFORE remote mutation so Query returns OutcomeNotDispatched.
	if err := m1.RegisterEffectDestination(&FuncEffectDestination{
		Space:      "notdisp",
		Idempotent: false,
		ExecFn: func(intent adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
			panic("simulated SIGKILL before remote mutation")
		},
		QueryFn: func(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
			return adapter.OutcomeNotDispatched, nil
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Dest C: "webhook" — non-idempotent sink returning ErrLostResponse (persisting "unknown") and OutcomeUnknown on Query.
	if err := m1.RegisterEffectDestination(&FuncEffectDestination{
		Space:      EffectNamespaceWebhook,
		Idempotent: false,
		ExecFn: func(intent adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
			mu.Lock()
			webhookExec++
			webhookAttempt++
			mu.Unlock()
			return adapter.OutcomeUnknown, adapter.ErrLostResponse
		},
		QueryFn: func(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
			return adapter.OutcomeUnknown, nil
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Enqueue all 3 effects.
	for _, tc := range []struct {
		id string
		ns string
	}{
		{"eff-crash-confirmed", EffectNamespaceCI},
		{"eff-crash-notdisp", "notdisp"},
		{"eff-crash-ambiguous", EffectNamespaceWebhook},
	} {
		if _, err := m1.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			EffectID:     tc.id,
			Namespace:    tc.ns,
			Payload:      json.RawMessage(fmt.Sprintf(`{"id":%q}`, tc.id)),
		}); err != nil {
			t.Fatalf("EnqueueExternalEffect(%s): %v", tc.id, err)
		}
	}

	// Trigger simulated mid-dispatch crash on eff-crash-confirmed (leaves .effect in "dispatching"!).
	func() {
		defer func() { _ = recover() }()
		_, _ = m1.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
			SwarmID:  snap.SwarmID,
			EffectID: "eff-crash-confirmed",
		})
	}()

	// Trigger simulated pre-mutation crash on eff-crash-notdisp (leaves .effect in "dispatching"!).
	func() {
		defer func() { _ = recover() }()
		_, _ = m1.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
			SwarmID:  snap.SwarmID,
			EffectID: "eff-crash-notdisp",
		})
	}()

	// Trigger lost-response on eff-crash-ambiguous (leaves .effect in "unknown"!).
	if _, err := m1.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID:  snap.SwarmID,
		EffectID: "eff-crash-ambiguous",
	}); !errors.Is(err, adapter.ErrEffectUnknown) {
		t.Fatalf("expected adapter.ErrEffectUnknown for lost webhook response, got %v", err)
	}

	// Verify exact pre-restart durable phases directly on adapter.EffectAdapter!
	eo1, err := m1.SwarmEffectOutbox(snap.SwarmID)
	if err != nil {
		t.Fatal(err)
	}
	if aRec, err := eo1.Effects().Get(snap.SwarmID, "eff-crash-confirmed"); err != nil || aRec.Phase != adapter.EffectPhaseDispatching {
		t.Fatalf("expected eff-crash-confirmed on disk in dispatching, got phase=%q err=%v", aRec.Phase, err)
	}
	if aRec, err := eo1.Effects().Get(snap.SwarmID, "eff-crash-notdisp"); err != nil || aRec.Phase != adapter.EffectPhaseDispatching {
		t.Fatalf("expected eff-crash-notdisp on disk in dispatching, got phase=%q err=%v", aRec.Phase, err)
	}
	if aRec, err := eo1.Effects().Get(snap.SwarmID, "eff-crash-ambiguous"); err != nil || aRec.Phase != adapter.EffectPhaseUnknown {
		t.Fatalf("expected eff-crash-ambiguous on disk in unknown, got phase=%q err=%v", aRec.Phase, err)
	}
	staleGen1Fence, err := eo1.ActiveFence()
	if err != nil || staleGen1Fence.Generation != 1 {
		t.Fatalf("expected gen 1 active fence before crash, got gen=%d err=%v", staleGen1Fence.Generation, err)
	}

	// Simulate hard daemon crash: stop m1's background goroutines WITHOUT closing effect outbox
	// (so coordinator.gate stays in coordStateActive gen=1 on disk!) by detaching m1's outbox map first.
	m1.effects.mu.Lock()
	m1.effects.outboxes = make(map[string]*SwarmEffectOutbox)
	m1.effects.mu.Unlock()
	m1.Close()

	// --- Process 2 (Daemon Reboot & Reconciliation) ---
	m2, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(m2): %v", err)
	}
	defer m2.Close()

	// Verify Process 2 took over the coordinator after hard crash and advanced fence to Generation 2!
	gen2Fence, err := m2.ActiveSwarmFence(snap.SwarmID)
	if err != nil {
		t.Fatalf("m2.ActiveSwarmFence: %v", err)
	}
	if gen2Fence.Generation != 2 {
		t.Fatalf("expected crash-takeover fence generation 2, got %d", gen2Fence.Generation)
	}

	// Register pluggable destinations on m2 pointing to the same durable remote state.
	if err := m2.RegisterEffectDestination(&FuncEffectDestination{
		Space:      EffectNamespaceCI,
		Idempotent: true,
		ExecFn: func(intent adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
			mu.Lock()
			ciExecCount++
			mu.Unlock()
			return adapter.OutcomeConfirmed, nil
		},
		QueryFn: func(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
			mu.Lock()
			ciQueryCount++
			ok := ciExecuted[ref.Digest]
			mu.Unlock()
			if ok {
				return adapter.OutcomeConfirmed, nil
			}
			return adapter.OutcomeNotDispatched, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := m2.RegisterEffectDestination(&FuncEffectDestination{
		Space:      "notdisp",
		Idempotent: false,
		ExecFn: func(intent adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
			mu.Lock()
			notDispExec++
			mu.Unlock()
			return adapter.OutcomeConfirmed, nil
		},
		QueryFn: func(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
			return adapter.OutcomeNotDispatched, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := m2.RegisterEffectDestination(&FuncEffectDestination{
		Space:      EffectNamespaceWebhook,
		Idempotent: false,
		ExecFn: func(intent adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
			mu.Lock()
			webhookExec++
			mu.Unlock()
			return adapter.OutcomeConfirmed, nil
		},
		QueryFn: func(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
			return adapter.OutcomeUnknown, nil
		},
	}); err != nil {
		t.Fatal(err)
	}

	rep, err := m2.ReconcilePendingEffects(ctx, snap.SwarmID)
	if err != nil {
		t.Fatalf("ReconcilePendingEffects: %v", err)
	}
	if rep.FenceGeneration != 2 || rep.Checked != 3 || rep.Confirmed != 2 || rep.Replayed != 1 || rep.Quarantined != 1 {
		t.Fatalf("unexpected reconcile report: %+v", rep)
	}

	mu.Lock()
	gotCIExec, gotCIQuery, gotNotDispExec, gotWebhookExec := ciExecCount, ciQueryCount, notDispExec, webhookExec
	mu.Unlock()

	if gotCIExec != 1 {
		t.Fatalf("DOUBLE-EXECUTION BUG: expected ciExecCount==1 (zero double-fire across restart), got %d", gotCIExec)
	}
	if gotCIQuery != 1 {
		t.Fatalf("expected ciQueryCount==1, got %d", gotCIQuery)
	}
	if gotNotDispExec != 1 {
		t.Fatalf("expected notDispExec==1 (replayed once after proven not_dispatched), got %d", gotNotDispExec)
	}
	if gotWebhookExec != 1 {
		t.Fatalf("DOUBLE-EXECUTION BUG: ambiguous webhook must NOT re-execute on reconcile, got webhookExec=%d", gotWebhookExec)
	}

	// Verify converged phases and ConfirmEvidence.
	recCI, err := m2.GetExternalEffect(snap.SwarmID, coordConv, "eff-crash-confirmed")
	if err != nil || recCI.Phase != adapter.EffectPhaseConfirmed || !strings.HasPrefix(recCI.ConfirmEvidence, "query:") {
		t.Fatalf("expected eff-crash-confirmed converged via query:, got rec=%+v err=%v", recCI, err)
	}
	recND, err := m2.GetExternalEffect(snap.SwarmID, coordConv, "eff-crash-notdisp")
	if err != nil || recND.Phase != adapter.EffectPhaseConfirmed || !strings.HasPrefix(recND.ConfirmEvidence, "execute:") {
		t.Fatalf("expected eff-crash-notdisp converged via execute:, got rec=%+v err=%v", recND, err)
	}
	recAmb, err := m2.GetExternalEffect(snap.SwarmID, coordConv, "eff-crash-ambiguous")
	if err != nil || recAmb.Phase != adapter.EffectPhaseQuarantined || recAmb.QuarantineReason == "" {
		t.Fatalf("expected eff-crash-ambiguous quarantined, got rec=%+v err=%v", recAmb, err)
	}

	// Verify AttentionEvent (effect_quarantined) AND Blackboard hazard were emitted!
	reloadedSnap, ok := m2.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatal("GetSwarm failed")
	}
	foundAttn := false
	for _, ev := range reloadedSnap.Attention {
		if ev.Kind == "effect_quarantined" && ev.Pending && strings.Contains(ev.Summary, "eff-crash-ambiguous") {
			foundAttn = true
			break
		}
	}
	if !foundAttn {
		t.Fatalf("expected pending AttentionEvent(kind=effect_quarantined) for eff-crash-ambiguous, got %+v", reloadedSnap.Attention)
	}

	hazards, err := m2.QueryBlackboard(QueryBlackboardRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Kind:         BlackboardKindHazard,
		Domain:       "effect_outbox",
	})
	if err != nil {
		t.Fatalf("QueryBlackboard(hazards): %v", err)
	}
	if len(hazards) != 1 || hazards[0].EvidenceRef != recAmb.Digest {
		t.Fatalf("expected 1 effect_outbox hazard with evidence_ref=%s, got %+v", recAmb.Digest, hazards)
	}

	// Quarantined effect MUST fail closed on subsequent Apply and Intend.
	if _, err := m2.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID:  snap.SwarmID,
		EffectID: "eff-crash-ambiguous",
	}); !errors.Is(err, ErrEffectQuarantined) {
		t.Fatalf("expected ErrEffectQuarantined on Apply, got %v", err)
	}
	if _, err := m2.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID:   snap.SwarmID,
		EffectID:  "eff-crash-ambiguous",
		Namespace: EffectNamespaceWebhook,
		Payload:   json.RawMessage(`{"id":"eff-crash-ambiguous"}`),
	}); !errors.Is(err, ErrEffectQuarantined) {
		t.Fatalf("expected ErrEffectQuarantined on Intend, got %v", err)
	}

	// Second ReconcilePendingEffects must NOT emit duplicate AttentionEvent or Blackboard hazard!
	if _, err := m2.ReconcilePendingEffects(ctx, snap.SwarmID); err != nil {
		t.Fatalf("second ReconcilePendingEffects: %v", err)
	}
	hazards2, _ := m2.QueryBlackboard(QueryBlackboardRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Kind: BlackboardKindHazard, Domain: "effect_outbox",
	})
	if len(hazards2) != 1 {
		t.Fatalf("expected idempotent single hazard after second reconcile, got %d", len(hazards2))
	}

	// Stale Gen 1 fence from Process 1 MUST fail closed with adapter.ErrFenced!
	if _, err := m2.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID:   snap.SwarmID,
		EffectID:  "eff-stale-fence",
		Namespace: EffectNamespaceCI,
		Payload:   json.RawMessage(`{"check":"stale"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := m2.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID:  snap.SwarmID,
		EffectID: "eff-stale-fence",
		Fence:    &staleGen1Fence,
	}); !errors.Is(err, adapter.ErrFenced) {
		t.Fatalf("expected adapter.ErrFenced for stale Gen 1 fence, got %v", err)
	}
	mu.Lock()
	afterStaleCI := ciExecCount
	mu.Unlock()
	if afterStaleCI != 1 {
		t.Fatalf("stale Gen 1 fence must NEVER execute destination, got ciExecCount=%d", afterStaleCI)
	}
}

func TestNX2_EffectOutbox_StartupAutoReconcileBlackboard(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	m1, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	coordConv := "conv-nx2-bb-startup"
	snap := initNX2TestSwarm(t, m1, coordConv, "NX2 Startup Blackboard Reconcile")

	// Intentionally wrap blackboard destination on m1 to write the blackboard entry
	// and then panic mid-dispatch before EffectAdapter persists "confirmed".
	origDest, ok := m1.lookupEffectDestination(EffectNamespaceBlackboard)
	if !ok {
		t.Fatal("built-in blackboard destination missing")
	}
	if err := m1.RegisterEffectDestination(&FuncEffectDestination{
		Space:      EffectNamespaceBlackboard,
		Idempotent: true,
		ExecFn: func(intent adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
			out, err := origDest.Execute(intent, ref, fence)
			if err != nil || out != adapter.OutcomeConfirmed {
				return out, err
			}
			panic("simulated crash after blackboard write before confirm")
		},
		QueryFn: origDest.Query,
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := m1.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		EffectID:     "bb-auto-reconcile-1",
		Namespace:    EffectNamespaceBlackboard,
		Payload:      json.RawMessage(`{"kind":"contract","domain":"nx2","title":"Crash-safe contract","body":"persisted before crash"}`),
	}); err != nil {
		t.Fatalf("EnqueueExternalEffect: %v", err)
	}
	func() {
		defer func() { _ = recover() }()
		_, _ = m1.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
			SwarmID:  snap.SwarmID,
			EffectID: "bb-auto-reconcile-1",
		})
	}()
	m1.Close()

	// Reboot m2: NewManager automatically runs reconcilePendingEffectsOnStartup()!
	m2, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(m2): %v", err)
	}
	defer m2.Close()

	rec, err := m2.GetExternalEffect(snap.SwarmID, coordConv, "bb-auto-reconcile-1")
	if err != nil {
		t.Fatalf("GetExternalEffect: %v", err)
	}
	if rec.Phase != adapter.EffectPhaseConfirmed || !rec.Confirmed || !strings.HasPrefix(rec.ConfirmEvidence, "query:") {
		t.Fatalf("expected startup reconciliation to converge blackboard effect via query:, got %+v", rec)
	}
	entries, err := m2.QueryBlackboard(QueryBlackboardRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Kind: BlackboardKindContract, Domain: "nx2",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected exactly 1 deduplicated blackboard entry, got %d", len(entries))
	}
}

func TestNX2_EffectOutbox_FencingEpochSealerAndFailClosedNamespaces(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	coordConv := "conv-nx2-fence-coord"
	snap := initNX2TestSwarm(t, mgr, coordConv, "NX2 Fencing & Namespaces")

	// 1. Fail-closed rejection of unregistered namespaces (webhook, ci, arbitrary).
	for _, ns := range []string{EffectNamespaceWebhook, EffectNamespaceCI, "arbitrary_unregistered"} {
		if _, err := mgr.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			Namespace:    ns,
			Payload:      json.RawMessage(`{"k":"v"}`),
		}); !errors.Is(err, ErrUnregisteredEffectNamespace) {
			t.Fatalf("namespace %q: expected ErrUnregisteredEffectNamespace, got %v", ns, err)
		}
	}

	// 2. Register webhook destination + custom EpochSealer that can fail once to verify fenced_unproven fail-closed.
	var execCalls atomic.Int32
	var failSealer atomic.Bool
	var sealedList []uint64
	var sealMu sync.Mutex

	mgr.SetEffectEpochSealer(epochSealerFunc(func(_ context.Context, _ string, generation uint64) error {
		if failSealer.Load() {
			return errors.New("external destination unreachable for epoch seal")
		}
		sealMu.Lock()
		sealedList = append(sealedList, generation)
		sealMu.Unlock()
		return nil
	}))

	webhookDest := &FuncEffectDestination{
		Space:      EffectNamespaceWebhook,
		Idempotent: false,
		ExecFn: func(intent adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
			execCalls.Add(1)
			return adapter.OutcomeConfirmed, nil
		},
		QueryFn: func(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
			return adapter.OutcomeNotDispatched, nil
		},
	}
	if err := mgr.RegisterEffectDestination(webhookDest); err != nil {
		t.Fatal(err)
	}

	gen1Fence, err := mgr.ActiveSwarmFence(snap.SwarmID)
	if err != nil || gen1Fence.Generation != 1 {
		t.Fatalf("expected gen 1 fence, got gen=%d err=%v", gen1Fence.Generation, err)
	}

	// Rotate epoch Gen 1 -> Gen 2 (invokes EpochSealer & seals webhookDest at gen 1).
	gen2Fence, err := mgr.RotateSwarmFenceEpoch(ctx, snap.SwarmID, "owner-gen2")
	if err != nil {
		t.Fatalf("RotateSwarmFenceEpoch: %v", err)
	}
	if gen2Fence.Generation != 2 || webhookDest.SealedGeneration() != 1 {
		t.Fatalf("expected gen 2 active & webhookDest sealed at 1, got gen=%d sealed=%d", gen2Fence.Generation, webhookDest.SealedGeneration())
	}

	// Intend effect, then attempt Apply with stale Gen 1 fence -> MUST fail closed with ErrFenced!
	if _, err := mgr.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID:   snap.SwarmID,
		EffectID:  "wh-stale-1",
		Namespace: EffectNamespaceWebhook,
		Payload:   json.RawMessage(`{"url":"https://example.invalid"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID:  snap.SwarmID,
		EffectID: "wh-stale-1",
		Fence:    &gen1Fence,
	}); !errors.Is(err, adapter.ErrFenced) {
		t.Fatalf("expected adapter.ErrFenced for stale fence, got %v", err)
	}
	if execCalls.Load() != 0 {
		t.Fatalf("expected 0 executions on stale fence, got %d", execCalls.Load())
	}

	// Reconciling with stale Gen 1 fence MUST transition to quarantined + emit hazard!
	rep, err := mgr.ReconcilePendingEffectsWithFence(ctx, snap.SwarmID, &gen1Fence)
	if err != nil {
		t.Fatalf("ReconcilePendingEffectsWithFence: %v", err)
	}
	if rep.Quarantined != 1 {
		t.Fatalf("expected fenced reconciliation to quarantine 1 effect, got %+v", rep)
	}
	rec, _ := mgr.GetExternalEffect(snap.SwarmID, coordConv, "wh-stale-1")
	if rec.Phase != adapter.EffectPhaseQuarantined || !strings.Contains(rec.QuarantineReason, adapter.ErrFenced.Error()) {
		t.Fatalf("expected quarantined with ErrFenced reason, got %+v", rec)
	}

	// EpochSealer failure keeps DurableCoordinator fenced_unproven and refuses Activate until confirmed!
	failSealer.Store(true)
	if _, err := mgr.RotateSwarmFenceEpoch(ctx, snap.SwarmID, "owner-gen3"); err == nil {
		t.Fatal("expected RotateSwarmFenceEpoch to fail when EpochSealer errors")
	}
	eo, _ := mgr.SwarmEffectOutbox(snap.SwarmID)
	if err := eo.Coordinator().ReadyForHandoff(); !errors.Is(err, adapter.ErrActivation) {
		t.Fatalf("expected ErrActivation while fenced_unproven, got %v", err)
	}
	// Restore sealer, confirm proof, and activate Gen 3!
	failSealer.Store(false)
	if err := eo.Coordinator().ConfirmFenceProofContext(ctx, "owner-gen2"); err != nil {
		t.Fatalf("ConfirmFenceProofContext: %v", err)
	}
	if err := eo.Coordinator().ReadyForHandoff(); err != nil {
		t.Fatalf("ReadyForHandoff after ConfirmFenceProofContext: %v", err)
	}

	// Unregistering webhook before explicit reconcile fails closed to quarantined!
	if _, err := mgr.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID:   snap.SwarmID,
		EffectID:  "wh-unreg-1",
		Namespace: EffectNamespaceWebhook,
		Payload:   json.RawMessage(`{"x":1}`),
	}); err != nil {
		t.Fatal(err)
	}
	// Re-activate gen 3 so coordinator is active again, leave wh-unreg-1 in unknown, unregister namespace, reconcile.
	eo.mu.Lock()
	cpHead := eo.manifest.CheckpointHead
	eo.mu.Unlock()
	gen3Fence, err := eo.Coordinator().Activate("owner-gen3", cpHead)
	if err != nil {
		t.Fatalf("Activate(owner-gen3): %v", err)
	}
	if err := eo.commitActivatedFence(gen3Fence); err != nil {
		t.Fatalf("commitActivatedFence(gen3): %v", err)
	}
	if _, err := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID:  snap.SwarmID,
		EffectID: "wh-unreg-1",
		Fence:    &gen1Fence, // moves wh-unreg-1 into unknown
	}); !errors.Is(err, adapter.ErrFenced) {
		t.Fatalf("expected ErrFenced moving wh-unreg-1 to unknown, got %v", err)
	}
	mgr.UnregisterEffectDestination(EffectNamespaceWebhook)
	unregRep, err := mgr.ReconcilePendingEffects(ctx, snap.SwarmID)
	if err != nil {
		t.Fatalf("ReconcilePendingEffects(unregistered): %v", err)
	}
	recUnreg, _ := mgr.GetExternalEffect(snap.SwarmID, coordConv, "wh-unreg-1")
	if recUnreg.Phase != adapter.EffectPhaseQuarantined || !strings.Contains(recUnreg.QuarantineReason, "unregistered") {
		t.Fatalf("expected unregistered namespace quarantined during reconcile, got rec=%+v rep=%+v", recUnreg, unregRep)
	}
}

type epochSealerFunc func(ctx context.Context, scope string, generation uint64) error

func (f epochSealerFunc) SealFenceEpoch(ctx context.Context, scope string, generation uint64) error {
	return f(ctx, scope, generation)
}

func TestNX2_AccordBindingActuationFenced_IdempotentAcrossRestart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	var actCount atomic.Int32
	var lastActMu sync.Mutex
	var lastAct AccordBindingActuation

	m1, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	m1.SetAccordActuationHandler(func(_ context.Context, act AccordBindingActuation) error {
		actCount.Add(1)
		lastActMu.Lock()
		lastAct = act
		lastActMu.Unlock()
		return nil
	})

	coordConv := "conv-nx2-accord-coord"
	snap := initNX2TestSwarm(t, m1, coordConv, "NX2 Accord Actuation Swarm")
	v1, err := m1.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, StartParked: true, Brief: "voter 1",
	})
	if err != nil {
		t.Fatal(err)
	}
	v2, err := m1.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v2", Role: RoleVerifier, StartParked: true, Brief: "voter 2",
	})
	if err != nil {
		t.Fatal(err)
	}

	autoRes := true
	accord, err := m1.OpenAccord(OpenAccordRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		GateID:       "release-gate",
		Purpose:      "Authorize release actuation",
		Privacy:      nex.BallotPrivacyPublic,
		Voters:       []string{"v1", "v2"},
		AutoResolve:  &autoRes,
		Options: []AccordOptionSpec{
			{ID: "ship", Title: "Ship release", Disposition: "continue"},
			{ID: "hold", Title: "Hold release", Disposition: "hold"},
		},
	})
	if err != nil {
		t.Fatalf("OpenAccord: %v", err)
	}

	if _, err := m1.CastAccordBallot(CastBallotRequest{
		SwarmID: snap.SwarmID, CallerConvID: v1.ConversationID, GateID: accord.GateID, OptionID: "ship", Rationale: "tests pass",
	}); err != nil {
		t.Fatalf("CastAccordBallot(v1): %v", err)
	}
	resolved, err := m1.CastAccordBallot(CastBallotRequest{
		SwarmID: snap.SwarmID, CallerConvID: v2.ConversationID, GateID: accord.GateID, OptionID: "ship", Rationale: "verified clean",
	})
	if err != nil {
		t.Fatalf("CastAccordBallot(v2): %v", err)
	}
	if resolved.Phase != nex.AccordPhaseDecided || resolved.Outcome == nil || resolved.Outcome.WinningBinding == nil {
		t.Fatalf("expected decided accord with WinningBinding, got phase=%s outcome=%+v", resolved.Phase, resolved.Outcome)
	}
	// Resolve automatically invoked ActuateAccordBindingFenced exactly once!
	if actCount.Load() != 1 {
		t.Fatalf("expected automatic Accord resolution actuation count==1, got %d", actCount.Load())
	}
	winCommit := nonEmpty(resolved.Outcome.WinningCommitment, resolved.Outcome.WinningBinding.Commitment())
	lastActMu.Lock()
	gotAct := lastAct
	lastActMu.Unlock()
	if gotAct.AccordID != resolved.AccordID || gotAct.Head != resolved.Head || gotAct.WinningCommitment != winCommit {
		t.Fatalf("unexpected actuation payload: %+v", gotAct)
	}

	// Duplicate ActuateAccordBindingFenced call on m1 must NOT double-actuate!
	dupRec, err := m1.ActuateAccordBindingFenced(ctx, AccordBindingActuationRequest{
		SwarmID:           snap.SwarmID,
		GateID:            resolved.GateID,
		AccordID:          resolved.AccordID,
		Head:              resolved.Head,
		WinningOptionID:   resolved.Outcome.WinningOptionID,
		WinningCommitment: winCommit,
		Binding:           resolved.Outcome.WinningBinding,
	}, func(_ context.Context, _ AccordBindingActuation) error {
		actCount.Add(1)
		return nil
	})
	if err != nil {
		t.Fatalf("duplicate ActuateAccordBindingFenced: %v", err)
	}
	if dupRec.Phase != adapter.EffectPhaseConfirmed || actCount.Load() != 1 {
		t.Fatalf("expected duplicate actuation suppressed (count==1), got phase=%q count=%d", dupRec.Phase, actCount.Load())
	}

	// Restart daemon (m2) and replay ActuateAccordBindingFenced -> STILL count==1!
	m1.Close()
	m2, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(m2): %v", err)
	}
	defer m2.Close()

	afterRestartRec, err := m2.ActuateAccordBindingFenced(ctx, AccordBindingActuationRequest{
		SwarmID:           snap.SwarmID,
		GateID:            resolved.GateID,
		AccordID:          resolved.AccordID,
		Head:              resolved.Head,
		WinningOptionID:   resolved.Outcome.WinningOptionID,
		WinningCommitment: winCommit,
		Binding:           resolved.Outcome.WinningBinding,
	}, func(_ context.Context, _ AccordBindingActuation) error {
		actCount.Add(1)
		return nil
	})
	if err != nil {
		t.Fatalf("post-restart ActuateAccordBindingFenced: %v", err)
	}
	if afterRestartRec.Phase != adapter.EffectPhaseConfirmed || actCount.Load() != 1 {
		t.Fatalf("DOUBLE-ACTUATION ACROSS RESTART: expected count==1, got phase=%q count=%d", afterRestartRec.Phase, actCount.Load())
	}
}

type mockComlinkEffectHandler struct {
	mu       sync.Mutex
	calls    int
	failNext bool
	sent     map[string]bool
}

func (h *mockComlinkEffectHandler) ExecuteComlinkEffect(_ context.Context, _ string, _ json.RawMessage, ref adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.calls++
	if h.failNext {
		h.failNext = false
		return adapter.OutcomeUnknown, adapter.ErrLostResponse
	}
	if h.sent == nil {
		h.sent = make(map[string]bool)
	}
	h.sent[ref.Digest] = true
	return adapter.OutcomeConfirmed, nil
}

func (h *mockComlinkEffectHandler) QueryComlinkEffect(_ context.Context, _ string, ref adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.sent != nil && h.sent[ref.Digest] {
		return adapter.OutcomeConfirmed, nil
	}
	return adapter.OutcomeUnknown, nil
}

func TestNX2_EffectOutbox_ComlinkDispatchAuthorizationAndRace(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	coordConv := "conv-nx2-auth-coord"
	snap := initNX2TestSwarm(t, mgr, coordConv, "NX2 Auth & Race Swarm")

	// Spawn members across roles & capability scopes.
	actuator, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "act-1", Role: RoleActuator, Brief: "actuator",
	})
	if err != nil {
		t.Fatal(err)
	}
	scopedWorker, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w-ci", Role: RoleWorker,
		CapabilityTags: []string{"effect:ci"}, Brief: "ci-only worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	permWorker, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w-perm", Role: RoleWorker,
		Permissions: []string{PermitExternalEffects}, Brief: "permitted worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	plainWorker, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w-plain", Role: RoleWorker, Brief: "plain worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v-1", Role: RoleVerifier,
		CapabilityTags: []string{"external_effect"}, StartParked: true, Brief: "verifier",
	})
	if err != nil {
		t.Fatal(err)
	}
	planner, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "p-1", Role: RolePlanner, Brief: "planner",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Non-coordinator planner MUST NOT be able to grant PermitExternalEffects.
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: planner.ConversationID, Name: "w-esc", Role: RoleWorker,
		Permissions: []string{PermitExternalEffects}, Brief: "privilege escalation attempt",
	}); err == nil {
		t.Fatal("expected planner granting PermitExternalEffects to be rejected")
	}

	// Authorization matrix checks.
	if _, err := mgr.AuthorizeExternalEffectCaller(snap.SwarmID, coordConv, EffectActionApply, EffectNamespaceBlackboard); err != nil {
		t.Fatalf("coordinator should be authorized: %v", err)
	}
	if _, err := mgr.AuthorizeExternalEffectCaller(snap.SwarmID, actuator.ConversationID, EffectActionApply, EffectNamespaceBlackboard); err != nil {
		t.Fatalf("RoleActuator should be authorized: %v", err)
	}
	if _, err := mgr.AuthorizeExternalEffectCaller(snap.SwarmID, permWorker.ConversationID, EffectActionApply, EffectNamespaceComlinkDispatch); err != nil {
		t.Fatalf("worker with PermitExternalEffects should be authorized: %v", err)
	}
	if _, err := mgr.AuthorizeExternalEffectCaller(snap.SwarmID, scopedWorker.ConversationID, EffectActionApply, EffectNamespaceCI); err != nil {
		t.Fatalf("worker with effect:ci should be authorized for ci: %v", err)
	}
	if _, err := mgr.AuthorizeExternalEffectCaller(snap.SwarmID, scopedWorker.ConversationID, EffectActionApply, EffectNamespaceBlackboard); !errors.Is(err, ErrExternalEffectUnauthorized) {
		t.Fatalf("worker with effect:ci MUST be denied for blackboard, got %v", err)
	}
	if _, err := mgr.AuthorizeExternalEffectCaller(snap.SwarmID, plainWorker.ConversationID, EffectActionApply, EffectNamespaceBlackboard); !errors.Is(err, ErrExternalEffectUnauthorized) {
		t.Fatalf("plain worker MUST be denied, got %v", err)
	}
	if _, err := mgr.AuthorizeExternalEffectCaller(snap.SwarmID, verifier.ConversationID, EffectActionStatus, ""); !errors.Is(err, ErrExternalEffectUnauthorized) {
		t.Fatalf("read-only verifier MUST be denied even with external_effect tag, got %v", err)
	}

	// Comlink dispatch happy path + lost-response quarantine.
	comlinkHandler := &mockComlinkEffectHandler{}
	mgr.SetComlinkEffectHandler(comlinkHandler)
	if _, err := mgr.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID: snap.SwarmID, CallerConvID: actuator.ConversationID, EffectID: "cl-ok-1",
		Namespace: EffectNamespaceComlinkDispatch, Payload: json.RawMessage(`{"op":"custom","peer":"peer-1"}`),
	}); err != nil {
		t.Fatalf("EnqueueExternalEffect(comlink): %v", err)
	}
	clRec, err := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID: snap.SwarmID, CallerConvID: actuator.ConversationID, EffectID: "cl-ok-1",
	})
	if err != nil || clRec.Phase != adapter.EffectPhaseConfirmed {
		t.Fatalf("expected comlink_dispatch confirmed, got rec=%+v err=%v", clRec, err)
	}

	// Concurrent -race stress: 8 goroutines racing Apply on the same effect + distinct effects + List.
	var raceExec atomic.Int32
	if err := mgr.RegisterEffectDestination(&FuncEffectDestination{
		Space:      EffectNamespaceCI,
		Idempotent: true,
		ExecFn: func(_ adapter.EffectIntent, _ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			raceExec.Add(1)
			return adapter.OutcomeConfirmed, nil
		},
		QueryFn: func(_ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			return adapter.OutcomeConfirmed, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID: snap.SwarmID, CallerConvID: scopedWorker.ConversationID, EffectID: "race-shared-1",
		Namespace: EffectNamespaceCI, Payload: json.RawMessage(`{"shared":true}`),
	}); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if _, err := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
				SwarmID: snap.SwarmID, CallerConvID: scopedWorker.ConversationID, EffectID: "race-shared-1",
			}); err != nil {
				errs <- fmt.Errorf("shared apply %d: %w", idx, err)
				return
			}
			uniqID := fmt.Sprintf("race-uniq-%d", idx)
			if _, err := mgr.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
				SwarmID: snap.SwarmID, CallerConvID: actuator.ConversationID, EffectID: uniqID,
				Namespace: EffectNamespaceBlackboard, Payload: json.RawMessage(fmt.Sprintf(`{"title":"item-%d"}`, idx)),
			}); err != nil {
				errs <- fmt.Errorf("uniq intend %d: %w", idx, err)
				return
			}
			if _, err := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
				SwarmID: snap.SwarmID, CallerConvID: actuator.ConversationID, EffectID: uniqID,
			}); err != nil {
				errs <- fmt.Errorf("uniq apply %d: %w", idx, err)
				return
			}
			if _, err := mgr.ListExternalEffects(snap.SwarmID, coordConv, "", ""); err != nil {
				errs <- fmt.Errorf("list %d: %w", idx, err)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatalf("concurrent -race error: %v", e)
	}
	if raceExec.Load() != 1 {
		t.Fatalf("expected shared effect race-shared-1 to execute strictly once under 8 concurrent callers, got %d", raceExec.Load())
	}
}

func TestNX2_EffectOutbox_ConcurrentReconcileAndApplyNoDoubleExecute(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	coordConv := "conv-nx2-toctou-coord"
	snap := initNX2TestSwarm(t, mgr, coordConv, "NX2 Concurrent Reconcile vs Apply TOCTOU")

	// 1. Reproduce exact TOCTOU interleaving:
	//    - Effect E starts in `unknown` (after an earlier fenced attempt that never mutated remote state).
	//    - ReconcilePendingEffects enters Query (which pauses on a channel barrier while holding effect.lock!).
	//    - Concurrent ApplyExternalEffect AND an independent second adapter.EffectAdapter handle on the
	//      same vault dir race Apply(E) while Reconcile's Query is in flight.
	//    - Because Query, dispatching write, Execute, and persistOutcome all run atomically inside
	//      EffectAdapter.Apply under effect.lock (no cached query outside the lock!), neither racer can
	//      slip between Query and Execute -> execCount MUST be strictly 1.
	var (
		mu             sync.Mutex
		remoteApplied  bool
		execCount      int
		queryCount     int
		queryEntered   = make(chan struct{})
		releaseQuery   = make(chan struct{})
		queryEnteredOn atomic.Bool
	)
	dest := &FuncEffectDestination{
		Space:      "toctou_sink",
		Idempotent: false, // non-idempotent: double-execution would be catastrophic!
		ExecFn: func(_ adapter.EffectIntent, _ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			mu.Lock()
			execCount++
			remoteApplied = true
			mu.Unlock()
			return adapter.OutcomeConfirmed, nil
		},
		QueryFn: func(_ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			mu.Lock()
			queryCount++
			already := remoteApplied
			mu.Unlock()
			if queryEnteredOn.CompareAndSwap(false, true) {
				close(queryEntered)
				<-releaseQuery
			}
			if already {
				return adapter.OutcomeConfirmed, nil
			}
			return adapter.OutcomeNotDispatched, nil
		},
	}
	if err := mgr.RegisterEffectDestination(dest); err != nil {
		t.Fatal(err)
	}

	// Capture gen 1 fence, rotate to gen 2, then fail once with stale gen 1 fence to place E in `unknown`.
	staleGen1, err := mgr.ActiveSwarmFence(snap.SwarmID)
	if err != nil {
		t.Fatal(err)
	}
	activeGen2, err := mgr.RotateSwarmFenceEpoch(ctx, snap.SwarmID, "toctou-gen2")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		EffectID:     "eff-toctou-1",
		Namespace:    "toctou_sink",
		Payload:      json.RawMessage(`{"critical":"once"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID:  snap.SwarmID,
		EffectID: "eff-toctou-1",
		Fence:    &staleGen1,
	}); !errors.Is(err, adapter.ErrFenced) {
		t.Fatalf("expected ErrFenced moving eff-toctou-1 to unknown, got %v", err)
	}

	// Open a second independent EffectAdapter handle on the SAME vault directory (bypassing in-process
	// eo.lockEffect) to prove EffectAdapter's vault lock (effect.lock) itself serializes Query+Execute!
	effectsDir := filepath.Join(dir, "swarms", snap.SwarmID, "effects")
	secondEffects, err := adapter.OpenEffects(effectsDir, mgr.vaultKey)
	if err != nil {
		t.Fatalf("OpenEffects(second handle): %v", err)
	}
	eo, err := mgr.SwarmEffectOutbox(snap.SwarmID)
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	reconcileDone := make(chan *ReconcileEffectsReport, 1)
	reconcileErr := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		rep, rErr := mgr.ReconcilePendingEffects(ctx, snap.SwarmID)
		reconcileErr <- rErr
		reconcileDone <- rep
	}()

	// Wait until ReconcilePendingEffects is actively inside dest.Query (holding effect.lock!).
	<-queryEntered

	// Launch concurrent in-process ApplyExternalEffect AND cross-handle EffectAdapter.Apply racers!
	secondHandleFinished := atomic.Bool{}
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
			SwarmID:  snap.SwarmID,
			EffectID: "eff-toctou-1",
		})
	}()
	go func() {
		defer wg.Done()
		_ = secondEffects.Apply(snap.SwarmID, "eff-toctou-1", &fencedEffectDestination{
			inner:  dest,
			coord:  eo.Coordinator(),
			sealer: eo.sealer,
		}, activeGen2)
		secondHandleFinished.Store(true)
	}()

	// Yield briefly while Reconcile holds effect.lock inside Query: secondHandle MUST stay blocked!
	time.Sleep(40 * time.Millisecond)
	if secondHandleFinished.Load() {
		t.Fatal("TOCTOU VIOLATION: independent EffectAdapter handle bypassed effect.lock while Reconcile was inside Query!")
	}
	close(releaseQuery)
	wg.Wait()

	if rErr := <-reconcileErr; rErr != nil {
		t.Fatalf("ReconcilePendingEffects: %v", rErr)
	}
	rep := <-reconcileDone
	if rep.Confirmed != 1 || rep.Replayed != 1 || rep.Quarantined != 0 {
		t.Fatalf("unexpected reconcile report: %+v", rep)
	}
	mu.Lock()
	gotExec, gotQuery := execCount, queryCount
	mu.Unlock()
	if gotExec != 1 {
		t.Fatalf("DOUBLE-EXECUTION BUG under concurrent Reconcile+Apply: expected execCount==1, got %d (queryCount=%d)", gotExec, gotQuery)
	}

	// 2. High-contention -race storm: 8 Apply + 8 Reconcile goroutines racing on a fresh `unknown` effect.
	var stormExec atomic.Int32
	var stormApplied atomic.Bool
	if err := mgr.RegisterEffectDestination(&FuncEffectDestination{
		Space:      "storm_sink",
		Idempotent: false,
		ExecFn: func(_ adapter.EffectIntent, _ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			stormExec.Add(1)
			stormApplied.Store(true)
			return adapter.OutcomeConfirmed, nil
		},
		QueryFn: func(_ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			if stormApplied.Load() {
				return adapter.OutcomeConfirmed, nil
			}
			return adapter.OutcomeNotDispatched, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID: snap.SwarmID, EffectID: "eff-storm-1", Namespace: "storm_sink",
		Payload: json.RawMessage(`{"storm":1}`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID: snap.SwarmID, EffectID: "eff-storm-1", Fence: &staleGen1,
	}); !errors.Is(err, adapter.ErrFenced) {
		t.Fatalf("expected ErrFenced placing eff-storm-1 in unknown, got %v", err)
	}

	startCh := make(chan struct{})
	var stormWG sync.WaitGroup
	for i := 0; i < 8; i++ {
		stormWG.Add(2)
		go func() {
			defer stormWG.Done()
			<-startCh
			_, _ = mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
				SwarmID: snap.SwarmID, EffectID: "eff-storm-1",
			})
		}()
		go func() {
			defer stormWG.Done()
			<-startCh
			_, _ = mgr.ReconcilePendingEffectsForNamespace(ctx, snap.SwarmID, "storm_sink")
		}()
	}
	close(startCh)
	stormWG.Wait()

	if stormExec.Load() != 1 {
		t.Fatalf("DOUBLE-EXECUTION BUG in 16-goroutine storm: expected stormExec==1, got %d", stormExec.Load())
	}
	finalRec, err := mgr.GetExternalEffect(snap.SwarmID, coordConv, "eff-storm-1")
	if err != nil || finalRec.Phase != adapter.EffectPhaseConfirmed || !finalRec.Confirmed {
		t.Fatalf("expected eff-storm-1 confirmed, got rec=%+v err=%v", finalRec, err)
	}
}
