package fabricaadmit

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nexum/v3/chargeledger"
)

func sampleLease(gen uint64, tag string) LeaseRef {
	return LeaseRef{
		GoalID:      "goal-1",
		TaskID:      "task-" + tag,
		ProtocolID:  "proto-" + tag,
		Generation:  gen,
		WorkerID:    "worker-" + tag,
		GrantDigest: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
	}
}

func TestAdmitterAcceleratorContentionRestartAndBudgetConservation(t *testing.T) {
	clock := fabrica.NewManualClock(time.Date(2026, 12, 14, 1, 0, 0, 0, time.UTC))
	statePath := filepath.Join(t.TempDir(), "fabrica", "state.json")
	inv := fabrica.Inventory{
		TotalBudget: 500,
		Machines: []fabrica.Machine{{
			ID:           "gpu-host",
			CPUMilli:     4000,
			MemoryMiB:    8192,
			Accelerators: []fabrica.Accelerator{{Model: "nvidia-l4", Count: 1, VRAMMiB: 24576}},
			Cost:         fabrica.CostModel{BasePerSec: 1, AccelPerUnitPerSec: map[string]int64{"nvidia-l4": 4}},
		}},
	}
	a1, err := Open(statePath, inv, fabrica.WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	spec := leaseworker.Spec{
		Workspace:      "/tmp/ws-a",
		Command:        []string{"/bin/true"},
		CPUPercent:     200,
		MemoryBytes:    2 << 30,
		TimeoutSeconds: 60,
		Accelerators:   []leaseworker.AcceleratorSpec{{Model: "nvidia-l4", Count: 1}},
	}
	l1 := sampleLease(1, "a")
	g1, err := a1.Reserve(ReserveInput{
		Owner:        "run-a",
		Profile:      "gpu-job",
		Lease:        l1,
		Spec:         &spec,
		TTL:          20 * time.Second,
		AllocateUnit: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(g1.RuntimeGrant.VisibleDevices, []int64{0}) || g1.Reservation.Cost != 100 || g1.RuntimeGrant.Unit == "" {
		t.Fatalf("unexpected grant: %+v", g1)
	}
	for _, sr := range g1.BudgetReceipts {
		if err := chargeledger.VerifySignedScopeReceipt(sr, a1.PublicKey()); err != nil {
			t.Fatalf("invalid budget receipt signature: %v", err)
		}
	}

	// Competing agreement fails while slot is held.
	l2 := sampleLease(1, "b")
	if _, err := a1.Reserve(ReserveInput{Owner: "run-b", Profile: "gpu-job", Lease: l2, Spec: &spec, TTL: 10 * time.Second}); !errors.Is(err, fabrica.ErrInsufficientCapacity) {
		t.Fatalf("expected ErrInsufficientCapacity, got %v", err)
	}

	// Extend increases reservation and chargeledger hold atomically.
	ext, err := a1.Extend(g1.Reservation.ID, g1.Reservation.FenceToken, l1, 10*time.Second)
	if err != nil {
		t.Fatalf("Extend failed: %v", err)
	}
	if ext.Reservation.Cost != 150 || ext.Binding.BudgetReserved != 150 {
		t.Fatalf("unexpected extended grant: %+v", ext)
	}

	// Restart scheduler from disk; verify only current grant with matching lease passes Check.
	a2, err := Open(statePath, inv, fabrica.WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	if err := a2.Check(g1.Reservation.ID, g1.Reservation.FenceToken, l1); err != nil {
		t.Fatalf("Check failed after restart: %v", err)
	}
	if err := a2.Check(g1.Reservation.ID, g1.Reservation.FenceToken+1, l1); !errors.Is(err, ErrBindingMismatch) {
		t.Fatalf("expected ErrBindingMismatch on stale fence, got %v", err)
	}
	if err := a2.Check(g1.Reservation.ID, g1.Reservation.FenceToken, l2); !errors.Is(err, ErrBindingMismatch) {
		t.Fatalf("expected ErrBindingMismatch on wrong lease, got %v", err)
	}

	// Release restores capacity once and commits exact pro-rata spend to chargeledger.
	clock.Advance(4 * time.Second)
	tr, err := a2.Release(g1.Reservation.ID, g1.Reservation.FenceToken, l1)
	if err != nil {
		t.Fatalf("Release failed: %v", err)
	}
	if tr.Reservation.FinalCost != 20 || tr.Digest == "" || tr.After.ActiveReservations != 0 {
		t.Fatalf("unexpected transcript: %+v", tr)
	}
	if _, err := a2.Release(g1.Reservation.ID, g1.Reservation.FenceToken, l1); !errors.Is(err, fabrica.ErrAlreadyReleased) {
		t.Fatalf("expected ErrAlreadyReleased on second release, got %v", err)
	}
	bsnap, err := a2.BudgetSnapshot()
	if err != nil || bsnap == nil {
		t.Fatalf("BudgetSnapshot failed: %+v err=%v", bsnap, err)
	}
	rootAcct := bsnap.Scopes[rootScopeName]
	if rootAcct.Spent != 20 || rootAcct.Reserved != 0 || rootAcct.Available != 480 {
		t.Fatalf("unexpected root budget account: %+v", rootAcct)
	}

	// Competitor now acquires the freed accelerator cleanly.
	g2, err := a2.Reserve(ReserveInput{Owner: "run-b", Profile: "gpu-job", Lease: l2, Spec: &spec, TTL: 10 * time.Second})
	if err != nil || !slices.Equal(g2.RuntimeGrant.VisibleDevices, []int64{0}) {
		t.Fatalf("expected competitor to claim freed slot, got %+v err=%v", g2, err)
	}

	// Tampered persisted ledger fails closed on reload.
	raw, err := os.ReadFile(statePath + ".nexum.json")
	if err != nil {
		t.Fatal(err)
	}
	var pl persistedLedger
	if err := json.Unmarshal(raw, &pl); err != nil {
		t.Fatal(err)
	}
	pl.Receipts[0].Receipt.Amount++
	bad, _ := json.Marshal(pl)
	if err := os.WriteFile(statePath+".nexum.json", bad, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(statePath, inv, fabrica.WithClock(clock)); !errors.Is(err, ErrCorruptLedger) {
		t.Fatalf("expected ErrCorruptLedger, got %v", err)
	}
}

func TestAdmitterReconcileFailClosedAndPreemptionAndGang(t *testing.T) {
	clock := fabrica.NewManualClock(time.Date(2026, 12, 14, 2, 0, 0, 0, time.UTC))
	statePath := filepath.Join(t.TempDir(), "state.json")
	inv := fabrica.Inventory{
		TotalBudget: 1000,
		Machines: []fabrica.Machine{
			{ID: "h1", CPUMilli: 4000, MemoryMiB: 4096, Cost: fabrica.CostModel{BasePerSec: 1}},
			{ID: "h2", CPUMilli: 4000, MemoryMiB: 4096, Cost: fabrica.CostModel{BasePerSec: 1}},
		},
	}
	a, err := Open(statePath, inv, fabrica.WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	gAlive, err := a.Reserve(ReserveInput{
		Owner:        "o",
		Lease:        sampleLease(1, "alive"),
		Request:      &fabrica.ReserveRequest{CPUMilli: 2000, DurationSeconds: 60},
		AllocateUnit: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	gDead, err := a.Reserve(ReserveInput{
		Owner:        "o",
		Lease:        sampleLease(1, "dead"),
		Request:      &fabrica.ReserveRequest{CPUMilli: 2000, DurationSeconds: 60},
		AllocateUnit: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	gUnknown, err := a.Reserve(ReserveInput{
		Owner:        "o",
		Lease:        sampleLease(1, "unk"),
		Request:      &fabrica.ReserveRequest{CPUMilli: 2000, DurationSeconds: 60},
		AllocateUnit: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	gRemote, err := a.Reserve(ReserveInput{
		Owner:   "o",
		Lease:   sampleLease(1, "remote"),
		Request: &fabrica.ReserveRequest{CPUMilli: 2000, DurationSeconds: 60, Priority: 1, Preemptible: true},
	})
	if err != nil {
		t.Fatal(err)
	}

	rec, err := a.Reconcile(context.Background(), func(_ context.Context, unit string) (bool, bool) {
		switch unit {
		case gAlive.Binding.Unit:
			return true, true
		case gDead.Binding.Unit:
			return false, true
		default:
			return false, false
		}
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(rec.Released, []string{gDead.Reservation.ID}) || len(rec.Retained) != 3 {
		t.Fatalf("unexpected reconcile result: %+v", rec)
	}
	_ = gUnknown

	_ = gRemote

	// Expire everything, then verify deterministic preemption with budget refund.
	clock.Advance(120 * time.Second)
	gVictim, err := a.Reserve(ReserveInput{
		Owner:   "batch",
		Lease:   sampleLease(1, "victim"),
		Request: &fabrica.ReserveRequest{CPUMilli: 4000, DurationSeconds: 40, Priority: 1, Preemptible: true, AllowedMachines: []string{"h1"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	clock.Advance(10 * time.Second)
	gUrgent, err := a.Reserve(ReserveInput{
		Owner:           "urgent",
		Lease:           sampleLease(1, "urgent"),
		Request:         &fabrica.ReserveRequest{CPUMilli: 4000, DurationSeconds: 20, Priority: 10, AllowedMachines: []string{"h1"}},
		AllowPreemption: true,
	})
	if err != nil {
		t.Fatalf("preempt reserve failed: %v", err)
	}
	if len(gUrgent.Preempted) != 1 || gUrgent.Preempted[0].ID != gVictim.Reservation.ID || gUrgent.Preempted[0].Refunded != 30 {
		t.Fatalf("unexpected preempted victim: %+v", gUrgent.Preempted)
	}

	// Expire everything, then run an atomic distinct-machine gang reservation.
	clock.Advance(120 * time.Second)
	gang, err := a.ReserveGroup("gang-1", []ReserveInput{
		{Owner: "g", Lease: sampleLease(1, "gm1"), Request: &fabrica.ReserveRequest{CPUMilli: 2000, DurationSeconds: 20}},
		{Owner: "g", Lease: sampleLease(1, "gm2"), Request: &fabrica.ReserveRequest{CPUMilli: 2000, DurationSeconds: 20}},
	}, fabrica.GroupOptions{DistinctMachines: true})
	if err != nil || len(gang) != 2 || gang[0].Reservation.MachineID == gang[1].Reservation.MachineID {
		t.Fatalf("unexpected gang result: %+v err=%v", gang, err)
	}
}

func TestAdmitterRejectsUnfundedPricedReservation(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "state.json")
	inv := fabrica.Inventory{
		Machines: []fabrica.Machine{{ID: "h1", CPUMilli: 1000, Cost: fabrica.CostModel{BasePerSec: 1}}},
	}
	a, err := Open(statePath, inv)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Reserve(ReserveInput{
		Owner:   "o",
		Lease:   sampleLease(1, "unfunded"),
		Request: &fabrica.ReserveRequest{CPUMilli: 1000, DurationSeconds: 10},
	}); !errors.Is(err, ErrBudgetUnfunded) {
		t.Fatalf("expected ErrBudgetUnfunded, got %v", err)
	}
}
