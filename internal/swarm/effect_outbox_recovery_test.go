package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/adapter"
	"github.com/WillBeebe/nexum/v3/nex"
)

func makeSignedTestOutboxItem(t *testing.T, swarmID, opID, dest string) (string, adapter.OutboundItem) {
	t.Helper()
	storeKey := make([]byte, 32)
	for i := range storeKey {
		storeKey[i] = byte(i + 19)
	}
	store, err := nex.OpenStore(filepath.Join(t.TempDir(), "nex-outbox-store"), storeKey)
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
	now := time.Now().UTC()
	contract, err := nex.New("work.bounty", alicePub, bobPub, 10, "outbox-recovery-test", now, now.Add(time.Hour))
	if err != nil {
		t.Fatalf("nex.New: %v", err)
	}
	if err := store.Create(contract); err != nil {
		t.Fatalf("store.Create: %v", err)
	}
	agID := contract.ID()
	op, err := store.Prepare(agID, opID, "lock", "outbox-recovery-op")
	if err != nil {
		t.Fatalf("store.Prepare: %v", err)
	}
	opSig := nex.Sign(alice, "operation", op)
	signedObj, err := adapter.EncodeOperation(op, opSig, now)
	if err != nil {
		t.Fatalf("adapter.EncodeOperation: %v", err)
	}
	return agID, adapter.OutboundItem{
		Version:      adapter.Version,
		Tenant:       swarmID,
		AgreementID:  agID,
		OperationID:  op.ID,
		Kind:         adapter.KindAgreement,
		SignedObject: signedObj,
		Destination:  dest,
		CreatedAt:    now,
	}
}

func TestEffectOutbox_RetryDuplicateRetainsOperationIDAndReceipt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	coordConv := "conv-retry-dup-coord"
	snap := initNX2TestSwarm(t, mgr, coordConv, "Retry Duplicate Outbox Swarm")

	var execCount atomic.Int32
	if err := mgr.RegisterEffectDestination(&FuncEffectDestination{
		Space:      EffectNamespaceCI,
		Idempotent: true,
		ExecFn: func(_ adapter.EffectIntent, _ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			execCount.Add(1)
			return adapter.OutcomeConfirmed, nil
		},
		QueryFn: func(_ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			if execCount.Load() > 0 {
				return adapter.OutcomeConfirmed, nil
			}
			return adapter.OutcomeNotDispatched, nil
		},
	}); err != nil {
		t.Fatalf("RegisterEffectDestination: %v", err)
	}

	agID, item1 := makeSignedTestOutboxItem(t, snap.SwarmID, "op-stable-001", EffectNamespaceCI)
	first, err := mgr.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID:        snap.SwarmID,
		CallerConvID:   coordConv,
		Namespace:      EffectNamespaceCI,
		Action:         "trigger_ci",
		AgreementID:    agID,
		IdempotencyKey: "idem-retry-dup-001",
		Payload:        json.RawMessage(`{"b":2,"a":1}`),
		OutboxItem:     &item1,
	})
	if err != nil {
		t.Fatalf("first EnqueueExternalEffect: %v", err)
	}
	if first.OutboxOperationID != "op-stable-001" {
		t.Fatalf("expected OutboxOperationID=op-stable-001, got %q", first.OutboxOperationID)
	}

	// Duplicate enqueue with reordered JSON keys and same idempotency key must retain
	// the exact EffectID and original OutboxOperationID without creating a second manifest entry.
	dup, err := mgr.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID:        snap.SwarmID,
		CallerConvID:   coordConv,
		Namespace:      EffectNamespaceCI,
		Action:         "trigger_ci",
		AgreementID:    agID,
		IdempotencyKey: "idem-retry-dup-001",
		Payload:        json.RawMessage(`{"a":1, "b":2}`),
		OutboxItem:     &item1,
	})
	if err != nil {
		t.Fatalf("duplicate EnqueueExternalEffect: %v", err)
	}
	if dup.EffectID != first.EffectID || dup.OutboxOperationID != first.OutboxOperationID {
		t.Fatalf("duplicate enqueue drifted identity: got (%q,%q) want (%q,%q)", dup.EffectID, dup.OutboxOperationID, first.EffectID, first.OutboxOperationID)
	}
	listed, err := mgr.ListExternalEffects(snap.SwarmID, coordConv, EffectNamespaceCI, "")
	if err != nil || len(listed) != 1 {
		t.Fatalf("expected 1 deduplicated effect in manifest, got len=%d err=%v", len(listed), err)
	}

	applied, err := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		EffectID:     first.EffectID,
	})
	if err != nil {
		t.Fatalf("ApplyExternalEffect: %v", err)
	}
	if !applied.Confirmed || applied.Phase != adapter.EffectPhaseConfirmed || applied.ReceiptHash == "" || applied.OutboxOperationID != "op-stable-001" {
		t.Fatalf("unexpected confirmed record: %+v", applied)
	}
	if execCount.Load() != 1 {
		t.Fatalf("expected exactly 1 execution, got %d", execCount.Load())
	}

	// Repeated Apply, duplicate Intend, and Reconcile must never re-execute or alter receipt/operation ID.
	for i := 0; i < 3; i++ {
		again, err := mgr.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			EffectID:     first.EffectID,
		})
		if err != nil {
			t.Fatalf("idempotent Apply #%d: %v", i, err)
		}
		if again.ReceiptHash != applied.ReceiptHash || again.OutboxOperationID != applied.OutboxOperationID {
			t.Fatalf("idempotent Apply #%d drifted receipt/opID: got (%q,%q) want (%q,%q)", i, again.ReceiptHash, again.OutboxOperationID, applied.ReceiptHash, applied.OutboxOperationID)
		}
	}
	if _, err := mgr.ReconcilePendingEffects(ctx, snap.SwarmID); err != nil {
		t.Fatalf("ReconcilePendingEffects: %v", err)
	}
	if execCount.Load() != 1 {
		t.Fatalf("expected zero duplicate executions after retries and reconcile, got %d", execCount.Load())
	}
}

func TestEffectOutbox_CrashRestartUnknownHeldAndConcurrentReconcileIdempotent(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	coordConv := "conv-restart-unknown-coord"

	// Process 1: enqueue with signed OutboxItem and suffer an unknown-outcome failure during Apply.
	m1, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(m1): %v", err)
	}
	snap := initNX2TestSwarm(t, m1, coordConv, "Restart Unknown Hold Swarm")

	var (
		mu             sync.Mutex
		remoteExecuted bool
		remoteCalls    int
	)
	if err := m1.RegisterEffectDestination(&FuncEffectDestination{
		Space:      EffectNamespaceCI,
		Idempotent: true,
		ExecFn: func(_ adapter.EffectIntent, _ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			return adapter.OutcomeUnknown, adapter.ErrLostResponse
		},
		QueryFn: func(_ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			return adapter.OutcomeUnknown, nil
		},
	}); err != nil {
		t.Fatalf("RegisterEffectDestination(m1): %v", err)
	}

	agID, item := makeSignedTestOutboxItem(t, snap.SwarmID, "op-crash-001", EffectNamespaceCI)
	intended, err := m1.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID:        snap.SwarmID,
		CallerConvID:   coordConv,
		Namespace:      EffectNamespaceCI,
		Action:         "deploy_check",
		AgreementID:    agID,
		IdempotencyKey: "idem-crash-hold-001",
		Payload:        json.RawMessage(`{"job":"verify"}`),
		OutboxItem:     &item,
	})
	if err != nil {
		t.Fatalf("EnqueueExternalEffect: %v", err)
	}
	failedRec, applyErr := m1.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		EffectID:     intended.EffectID,
	})
	if applyErr == nil {
		t.Fatal("expected ApplyExternalEffect to fail with OutcomeUnknown")
	}
	if failedRec.Phase != adapter.EffectPhaseUnknown || failedRec.Confirmed || failedRec.ReceiptHash != "" || failedRec.OutboxOperationID != "op-crash-001" {
		t.Fatalf("unknown outcome must remain held with original opID and no receipt: %+v", failedRec)
	}

	// Process 2: restart BEFORE registering custom CI destination. Startup auto-reconcile
	// must defer unregistered destinations and keep the effect held in unknown (not quarantined).
	m2, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(m2): %v", err)
	}
	defer m2.Close()

	heldAfterRestart, err := m2.GetExternalEffect(snap.SwarmID, coordConv, intended.EffectID)
	if err != nil {
		t.Fatalf("GetExternalEffect after restart: %v", err)
	}
	if heldAfterRestart.Phase != adapter.EffectPhaseUnknown || heldAfterRestart.Confirmed || heldAfterRestart.ReceiptHash != "" || heldAfterRestart.OutboxOperationID != "op-crash-001" {
		t.Fatalf("expected unknown effect held across restart with retained opID, got %+v", heldAfterRestart)
	}

	// Now register the recovered idempotent destination and race concurrent Reconcile + Apply.
	if err := m2.RegisterEffectDestination(&FuncEffectDestination{
		Space:      EffectNamespaceCI,
		Idempotent: true,
		ExecFn: func(_ adapter.EffectIntent, _ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			mu.Lock()
			defer mu.Unlock()
			remoteCalls++
			remoteExecuted = true
			return adapter.OutcomeConfirmed, nil
		},
		QueryFn: func(_ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			mu.Lock()
			defer mu.Unlock()
			if remoteExecuted {
				return adapter.OutcomeConfirmed, nil
			}
			return adapter.OutcomeNotDispatched, nil
		},
	}); err != nil {
		t.Fatalf("RegisterEffectDestination(m2): %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _ = m2.ReconcilePendingEffects(ctx, snap.SwarmID)
		}()
		go func() {
			defer wg.Done()
			_, _ = m2.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
				SwarmID:      snap.SwarmID,
				CallerConvID: coordConv,
				EffectID:     intended.EffectID,
			})
		}()
	}
	wg.Wait()

	mu.Lock()
	calls := remoteCalls
	mu.Unlock()
	if calls != 1 {
		t.Fatalf("expected exactly 1 destination execution across concurrent reconcile/apply, got %d", calls)
	}
	confirmed, err := m2.GetExternalEffect(snap.SwarmID, coordConv, intended.EffectID)
	if err != nil {
		t.Fatalf("GetExternalEffect(confirmed): %v", err)
	}
	if !confirmed.Confirmed || confirmed.Phase != adapter.EffectPhaseConfirmed || confirmed.ReceiptHash == "" || confirmed.OutboxOperationID != "op-crash-001" {
		t.Fatalf("expected confirmed effect with retained opID and receipt, got %+v", confirmed)
	}

	// Process 3: restart again and verify confirmed receipt survives with zero re-executions.
	m2.Close()
	m3, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(m3): %v", err)
	}
	defer m3.Close()

	reloaded, err := m3.GetExternalEffect(snap.SwarmID, coordConv, intended.EffectID)
	if err != nil {
		t.Fatalf("GetExternalEffect(m3): %v", err)
	}
	if !reloaded.Confirmed || reloaded.Phase != adapter.EffectPhaseConfirmed || reloaded.ReceiptHash != confirmed.ReceiptHash || reloaded.OutboxOperationID != "op-crash-001" {
		t.Fatalf("confirmed effect drifted across second restart: got %+v want receipt=%q", reloaded, confirmed.ReceiptHash)
	}
	mu.Lock()
	afterRestartCalls := remoteCalls
	mu.Unlock()
	if afterRestartCalls != 1 {
		t.Fatalf("expected zero replays on second restart, got %d total calls", afterRestartCalls)
	}
}

func TestEffectOutbox_RestartAmbiguousUnknownQuarantinesWithoutRepeat(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	coordConv := "conv-ambig-quarantine-coord"

	var execCalls atomic.Int32
	m1, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(m1): %v", err)
	}
	snap := initNX2TestSwarm(t, m1, coordConv, "Ambiguous Quarantine Swarm")

	if err := m1.RegisterEffectDestination(&FuncEffectDestination{
		Space:      EffectNamespaceWebhook,
		Idempotent: false,
		ExecFn: func(_ adapter.EffectIntent, _ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			execCalls.Add(1)
			return adapter.OutcomeUnknown, adapter.ErrLostResponse
		},
		QueryFn: func(_ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			return adapter.OutcomeUnknown, nil
		},
	}); err != nil {
		t.Fatalf("RegisterEffectDestination(m1): %v", err)
	}

	intended, err := m1.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID:        snap.SwarmID,
		CallerConvID:   coordConv,
		Namespace:      EffectNamespaceWebhook,
		IdempotencyKey: "idem-ambig-001",
		Payload:        json.RawMessage(`{"hook":"notify"}`),
	})
	if err != nil {
		t.Fatalf("EnqueueExternalEffect: %v", err)
	}
	if _, err := m1.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		EffectID:     intended.EffectID,
	}); err == nil {
		t.Fatal("expected lost response error on ApplyExternalEffect")
	}
	if execCalls.Load() != 1 {
		t.Fatalf("expected 1 initial execute attempt, got %d", execCalls.Load())
	}

	// Restart into m2 with ambiguous Query returning OutcomeUnknown.
	m2, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(m2): %v", err)
	}
	defer m2.Close()

	if err := m2.RegisterEffectDestination(&FuncEffectDestination{
		Space:      EffectNamespaceWebhook,
		Idempotent: false,
		ExecFn: func(_ adapter.EffectIntent, _ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			execCalls.Add(1)
			return adapter.OutcomeConfirmed, nil
		},
		QueryFn: func(_ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
			return adapter.OutcomeUnknown, nil
		},
	}); err != nil {
		t.Fatalf("RegisterEffectDestination(m2): %v", err)
	}

	rep1, err := m2.ReconcilePendingEffects(ctx, snap.SwarmID)
	if err != nil {
		t.Fatalf("ReconcilePendingEffects(1): %v", err)
	}
	if rep1.Quarantined != 1 || rep1.Replayed != 0 || execCalls.Load() != 1 {
		t.Fatalf("ambiguous unknown must quarantine without repeating effect: rep=%+v execCalls=%d", rep1, execCalls.Load())
	}

	// Second reconcile must not emit duplicate hazards or re-execute.
	rep2, err := m2.ReconcilePendingEffects(ctx, snap.SwarmID)
	if err != nil {
		t.Fatalf("ReconcilePendingEffects(2): %v", err)
	}
	if rep2.Quarantined != 1 || execCalls.Load() != 1 {
		t.Fatalf("second reconcile must remain quarantined with zero replays: rep=%+v execCalls=%d", rep2, execCalls.Load())
	}
	hazards, err := m2.QueryBlackboard(QueryBlackboardRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Kind:         BlackboardKindHazard,
		Domain:       "effect_outbox",
	})
	if err != nil || len(hazards) != 1 {
		t.Fatalf("expected exactly 1 deduplicated quarantine hazard, got len=%d err=%v", len(hazards), err)
	}
	if _, err := m2.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		EffectID:     intended.EffectID,
	}); !errors.Is(err, ErrEffectQuarantined) {
		t.Fatalf("expected ErrEffectQuarantined on retry Apply, got %v", err)
	}
}
