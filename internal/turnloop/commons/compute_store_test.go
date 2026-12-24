package commons

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// Structural compile-time assertion matching comlinkbridge.FabricaComputeOwner
// without pulling comlinkbridge/swarm into commons test deps.
var _ interface {
	FabricaSnapshot(context.Context) (fabrica.Snapshot, error)
	FabricaGet(context.Context, string) (fabrica.Reservation, bool, error)
	FabricaReserve(context.Context, string, string, fabrica.ReserveRequest, bool) (fabrica.Reservation, []int64, fabrica.MachineStatus, fabrica.MachineStatus, []fabrica.Reservation, error)
	FabricaExtend(context.Context, string, uint64, string, time.Duration) (fabrica.Reservation, []int64, error)
	FabricaRelease(context.Context, string, uint64, string) (fabrica.Reservation, fabrica.MachineStatus, error)
} = (*Service)(nil)

func newTestEd25519Key(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	return pub, priv
}

func makeComputeReq(poolID, reqID, owner, taskID string, gen uint64, cpuMilli, memMiB, durSec int64, deadline time.Time, accels ...fabrica.AcceleratorRequirement) compute.Request {
	return compute.Request{
		Job: compute.Job{
			Provider:   poolID,
			TaskID:     taskID,
			Generation: gen,
			Isolation:  compute.Cooperative,
			Deadline:   deadline,
			MaxCharge:  1_000_000,
			Request: fabrica.ReserveRequest{
				RequestID:       reqID,
				Owner:           owner,
				CPUMilli:        cpuMilli,
				MemoryMiB:       memMiB,
				DurationSeconds: durSec,
				Accelerators:    accels,
			},
		},
	}
}

func TestComputeStore_SharedPoolZeroOvercommit(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	pub, priv := newTestEd25519Key(t)

	cfg := newTestConfig(t, clk, "pool-unified-1", "inc-01", 4000, 8192)
	accels := []contract.AcceleratorReq{
		{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920},
		{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576},
	}
	cfg.OperatorCaps.Accelerators = accels
	cfg.ParentLimits.Accelerators = accels
	cfg.AcceleratorDeviceMap = map[string][]int64{
		"nvidia-a100": {2},
		"nvidia-l4":   {5},
	}
	cfg.CostModel = fabrica.CostModel{BasePerSec: 1}

	svc, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer svc.Close()

	cs, err := svc.ComputeStore(ComputeStoreConfig{Key: priv, Isolation: compute.Cooperative})
	if err != nil {
		t.Fatalf("ComputeStore: %v", err)
	}
	defer cs.Close()
	if err := cs.Ready(ctx); err != nil {
		t.Fatalf("Ready: %v", err)
	}

	// 1. Local Service.Submit claims 2000m CPU, 4096 MiB RAM, and the single A100 (physical GPU 2).
	localReq := makeGPUReq(clk, "pool-unified-1", "inc-01", "runner-local", "root-local", "swarm-local", "inv-a100", 1, 60*time.Second,
		contract.AcceleratorReq{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920})
	subLocal, err := svc.Submit(ctx, localReq)
	if err != nil || subLocal.State != contract.ExecHeld || subLocal.Grant == nil {
		t.Fatalf("local Submit failed: sub=%+v err=%v", subLocal, err)
	}
	if len(subLocal.Grant.VisibleDevices) != 1 || subLocal.Grant.VisibleDevices[0] != 2 {
		t.Fatalf("local A100 VisibleDevices = %v, want [2]", subLocal.Grant.VisibleDevices)
	}

	// 2. ComputeStore.Reserve claims 1500m CPU, 2048 MiB RAM, and the single L4 (physical GPU 5).
	deadline := clk.NowUTC().Add(5 * time.Minute)
	dec1, err := cs.Reserve(ctx, makeComputeReq(
		"pool-unified-1", "ex-req-1", "peer-ex", "task-ex-1", 1, 1500, 2048, 60, deadline,
		fabrica.AcceleratorRequirement{Model: "nvidia-l4", Count: 1},
	))
	if err != nil || dec1.State != compute.Granted {
		t.Fatalf("ComputeStore.Reserve 1: dec=%+v err=%v", dec1, err)
	}
	if err := compute.VerifyDecision(dec1, pub); err != nil {
		t.Fatalf("VerifyDecision failed: %v", err)
	}
	if err := leaseworker.ValidateUnit(dec1.Unit); err != nil {
		t.Fatalf("ValidateUnit(%q) failed: %v", dec1.Unit, err)
	}

	// All 3 visibility surfaces (Service.Status, ComputeStore.Quote, Service.FabricaSnapshot)
	// must agree on remaining capacity: 500m CPU, 2048 MiB RAM, 0 free GPUs.
	st, err := svc.Status(ctx)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.Capacity.Free.CPUMilli != 500 || st.Capacity.Free.MemoryMiB != 2048 || len(st.Capacity.Free.Accelerators) != 0 {
		t.Fatalf("Status free mismatch: %+v", st.Capacity.Free)
	}
	q, err := cs.Quote(ctx)
	if err != nil {
		t.Fatalf("Quote: %v", err)
	}
	if q.FreeCPU != 500 || q.FreeMemory != 2048 || q.Provider != "pool-unified-1" {
		t.Fatalf("Quote mismatch: %+v", q)
	}
	fsnap, err := svc.FabricaSnapshot(ctx)
	if err != nil {
		t.Fatalf("FabricaSnapshot: %v", err)
	}
	if fsnap.FreeCPUMilli != 500 || fsnap.FreeMemoryMiB != 2048 || fsnap.FreeAccelerators != 0 {
		t.Fatalf("FabricaSnapshot mismatch: %+v", fsnap)
	}

	// 3. Contending ComputeStore.Reserve exceeding remaining 500m CPU -> signed Denied (zero overcommit).
	decDeny, err := cs.Reserve(ctx, makeComputeReq("pool-unified-1", "ex-req-over", "peer-ex", "task-ex-2", 1, 1000, 1024, 60, deadline))
	if err != nil || decDeny.State != compute.Denied {
		t.Fatalf("expected signed Denied on overcommit ComputeStore.Reserve, got dec=%+v err=%v", decDeny, err)
	}
	if err := compute.VerifyDecision(decDeny, pub); err != nil {
		t.Fatalf("VerifyDecision(denied): %v", err)
	}

	// 4. Contending Comlink FabricaReserve for 1000m CPU or occupied A100 -> ErrInsufficientCapacity.
	if _, _, _, _, _, err := svc.FabricaReserve(ctx, "peer:remote-a", "digest-over-cpu", fabrica.ReserveRequest{
		RequestID: "rem-over-cpu", CPUMilli: 1000, MemoryMiB: 1024, DurationSeconds: 30,
	}, false); !errors.Is(err, fabrica.ErrInsufficientCapacity) {
		t.Fatalf("expected ErrInsufficientCapacity on remote CPU overcommit, got %v", err)
	}
	if _, _, _, _, _, err := svc.FabricaReserve(ctx, "peer:remote-a", "digest-over-gpu", fabrica.ReserveRequest{
		RequestID: "rem-over-gpu", CPUMilli: 500, MemoryMiB: 512, DurationSeconds: 30,
		Accelerators: []fabrica.AcceleratorRequirement{{Model: "nvidia-a100", Count: 1}},
	}, false); !errors.Is(err, fabrica.ErrInsufficientCapacity) {
		t.Fatalf("expected ErrInsufficientCapacity on occupied A100, got %v", err)
	}

	// 5. Contending local Submit needing 1000m CPU queues without overcommit.
	queuedLocalReq := makeTaskReq(clk, "pool-unified-1", "inc-01", "runner-local-2", "root-local-2", "swarm-local-2", "inv-queued", 1, 1000, 1024, 60*time.Second)
	subQueued, err := svc.Submit(ctx, queuedLocalReq)
	if err != nil || subQueued.State != contract.ExecQueued || subQueued.Grant != nil {
		t.Fatalf("expected local request queued while shared pool full, got sub=%+v err=%v", subQueued, err)
	}

	// 6. Begin + Finish ComputeStore hold -> releases 1500m CPU + L4 -> queued local request wakes up & admits!
	runningDec, err := cs.Begin(ctx, "ex-req-1", dec1.Fence)
	if err != nil || runningDec.State != compute.Running {
		t.Fatalf("Begin: dec=%+v err=%v", runningDec, err)
	}
	finishedDec, err := cs.Finish(ctx, "ex-req-1", dec1.Fence, []byte(`{"ok":true}`), "")
	if err != nil || finishedDec.State != compute.Released {
		t.Fatalf("Finish: dec=%+v err=%v", finishedDec, err)
	}
	// Idempotent Finish replay returns original signed decision without double-charging.
	finishedReplay, err := cs.Finish(ctx, "ex-req-1", dec1.Fence, []byte("ignored"), "ignored")
	if err != nil || finishedReplay.State != compute.Released || string(finishedReplay.Result) != `{"ok":true}` {
		t.Fatalf("Finish replay: dec=%+v err=%v", finishedReplay, err)
	}

	wokenRec, found, err := svc.GetExecution(ctx, queuedLocalReq.Key)
	if err != nil || !found || wokenRec.State != contract.ExecHeld || wokenRec.Grant == nil {
		t.Fatalf("expected queued local execution admitted immediately after ComputeStore.Finish, got rec=%+v err=%v", wokenRec, err)
	}

	// 7. Remote Comlink FabricaReserve now claims the freed L4 (physical GPU 5) + remaining 1000m CPU.
	remRes, remVis, beforeSt, duringSt, _, err := svc.FabricaReserve(ctx, "peer:remote-b", "digest-l4", fabrica.ReserveRequest{
		RequestID: "rem-l4", CPUMilli: 1000, MemoryMiB: 1024, DurationSeconds: 20,
		Accelerators: []fabrica.AcceleratorRequirement{{Model: "nvidia-l4", Count: 1}},
	}, false)
	if err != nil {
		t.Fatalf("FabricaReserve L4: %v", err)
	}
	if len(remVis) != 1 || remVis[0] != 5 {
		t.Fatalf("remote L4 visible devices = %v, want [5]", remVis)
	}
	if beforeSt.CPUMilliFree != 1000 || duringSt.CPUMilliFree != 0 {
		t.Fatalf("unexpected before/during CPU free: before=%d during=%d", beforeSt.CPUMilliFree, duringSt.CPUMilliFree)
	}

	// Extend with matching lease binding succeeds; mismatched binding fails closed.
	if _, _, err := svc.FabricaExtend(ctx, remRes.ID, remRes.FenceToken, "wrong-digest", 10*time.Second); !errors.Is(err, ErrFabricaBindingMismatch) {
		t.Fatalf("expected ErrFabricaBindingMismatch on wrong extend binding, got %v", err)
	}
	extRes, extVis, err := svc.FabricaExtend(ctx, remRes.ID, remRes.FenceToken, "digest-l4", 10*time.Second)
	if err != nil || extRes.DurationSeconds != 30 || len(extVis) != 1 || extVis[0] != 5 {
		t.Fatalf("FabricaExtend: res=%+v vis=%v err=%v", extRes, extVis, err)
	}

	// Release frees L4 + 1000m CPU; second release returns ErrAlreadyReleased.
	relRes, afterSt, err := svc.FabricaRelease(ctx, remRes.ID, remRes.FenceToken, "digest-l4")
	if err != nil || relRes.Status != fabrica.StatusReleased || afterSt.CPUMilliFree != 1000 {
		t.Fatalf("FabricaRelease: res=%+v after=%+v err=%v", relRes, afterSt, err)
	}
	if _, _, err := svc.FabricaRelease(ctx, remRes.ID, remRes.FenceToken, "digest-l4"); !errors.Is(err, fabrica.ErrAlreadyReleased) {
		t.Fatalf("expected ErrAlreadyReleased on second release, got %v", err)
	}

	// Close both local holds -> full 4000m / 8192MiB / 2 GPUs reclaimed.
	closeHoldClean(t, ctx, svc, clk, *subLocal.Grant)
	closeHoldClean(t, ctx, svc, clk, *wokenRec.Grant)
	finalSnap, err := svc.FabricaSnapshot(ctx)
	if err != nil {
		t.Fatalf("final FabricaSnapshot: %v", err)
	}
	if finalSnap.FreeCPUMilli != 4000 || finalSnap.FreeMemoryMiB != 8192 || finalSnap.FreeAccelerators != 2 || finalSnap.ActiveReservations != 0 {
		t.Fatalf("expected full reclaimed pool, got %+v", finalSnap)
	}
}

func TestComputeStore_ConcurrentAllThreePathsZeroOvercommit(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	_, priv := newTestEd25519Key(t)

	cfg := newTestConfig(t, clk, "pool-conc-1", "inc-01", 4000, 8192)
	svc, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer svc.Close()

	cs, err := svc.ComputeStore(ComputeStoreConfig{Key: priv})
	if err != nil {
		t.Fatalf("ComputeStore: %v", err)
	}
	defer cs.Close()
	if err := cs.Ready(ctx); err != nil {
		t.Fatalf("Ready: %v", err)
	}

	const workersPerPath = 4
	var (
		wg            sync.WaitGroup
		localAdmitted atomic.Int32
		exAdmitted    atomic.Int32
		remAdmitted   atomic.Int32
	)
	deadline := clk.NowUTC().Add(5 * time.Minute)
	startCh := make(chan struct{})

	for i := 0; i < workersPerPath; i++ {
		i := i
		wg.Add(3)
		go func() {
			defer wg.Done()
			<-startCh
			req := makeTaskReq(clk, "pool-conc-1", "inc-01", fmt.Sprintf("r-%d", i), fmt.Sprintf("root-%d", i), fmt.Sprintf("sw-%d", i), fmt.Sprintf("inv-%d", i), 1, 1000, 2048, 60*time.Second)
			if sub, err := svc.Submit(ctx, req); err == nil && sub.State == contract.ExecHeld {
				localAdmitted.Add(1)
			}
		}()
		go func() {
			defer wg.Done()
			<-startCh
			dec, err := cs.Reserve(ctx, makeComputeReq("pool-conc-1", fmt.Sprintf("cs-%d", i), fmt.Sprintf("peer-cs-%d", i), fmt.Sprintf("t-%d", i), 1, 1000, 2048, 60, deadline))
			if err == nil && dec.State == compute.Granted {
				exAdmitted.Add(1)
			}
		}()
		go func() {
			defer wg.Done()
			<-startCh
			_, _, _, _, _, err := svc.FabricaReserve(ctx, fmt.Sprintf("peer:rem-%d", i), fmt.Sprintf("dig-%d", i), fabrica.ReserveRequest{
				RequestID: fmt.Sprintf("rem-%d", i), CPUMilli: 1000, MemoryMiB: 2048, DurationSeconds: 60,
			}, false)
			if err == nil {
				remAdmitted.Add(1)
			}
		}()
	}
	close(startCh)
	wg.Wait()

	total := int(localAdmitted.Load() + exAdmitted.Load() + remAdmitted.Load())
	if total != 4 {
		t.Fatalf("expected exactly 4 admitted 1000m slots across all 3 paths (zero overcommit), got total=%d (local=%d ex=%d rem=%d)",
			total, localAdmitted.Load(), exAdmitted.Load(), remAdmitted.Load())
	}
	st, err := svc.Status(ctx)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.Capacity.Free.CPUMilli != 0 || st.Capacity.Free.MemoryMiB != 0 || st.Capacity.Cordoned {
		t.Fatalf("unexpected post-contention status: %+v", st.Capacity)
	}
}

func TestComputeStore_ExpiredHoldPinnedUntilFinish(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	_, priv := newTestEd25519Key(t)

	cfg := newTestConfig(t, clk, "pool-pin-1", "inc-01", 2000, 4096)
	svc, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer svc.Close()

	cs, err := svc.ComputeStore(ComputeStoreConfig{Key: priv})
	if err != nil {
		t.Fatalf("ComputeStore: %v", err)
	}
	defer cs.Close()
	if err := cs.Ready(ctx); err != nil {
		t.Fatalf("Ready: %v", err)
	}

	dec, err := cs.Reserve(ctx, makeComputeReq("pool-pin-1", "pin-1", "peer-a", "task-pin", 1, 2000, 4096, 15, clk.NowUTC().Add(time.Minute)))
	if err != nil || dec.State != compute.Granted {
		t.Fatalf("Reserve: dec=%+v err=%v", dec, err)
	}
	if _, err := cs.Begin(ctx, "pin-1", dec.Fence); err != nil {
		t.Fatalf("Begin: %v", err)
	}

	// Advance clock past Fabrica reservation expiry WITHOUT calling Finish.
	clk.Advance(30 * time.Second)

	// Capacity MUST stay pinned across all 3 paths until Finish confirms unit exit.
	if q, err := cs.Quote(ctx); err != nil || q.FreeCPU != 0 || q.FreeMemory != 0 {
		t.Fatalf("expected 0 free capacity while expired ComputeStore hold unfinished, got q=%+v err=%v", q, err)
	}
	if deny, err := cs.Reserve(ctx, makeComputeReq("pool-pin-1", "pin-2", "peer-b", "task-pin-2", 1, 1000, 1024, 30, clk.NowUTC().Add(time.Minute))); err != nil || deny.State != compute.Denied {
		t.Fatalf("expected Denied while expired hold unfinished, got dec=%+v err=%v", deny, err)
	}
	if _, _, _, _, _, err := svc.FabricaReserve(ctx, "peer:rem", "dig-pin", fabrica.ReserveRequest{
		RequestID: "rem-pin", CPUMilli: 1000, MemoryMiB: 1024, DurationSeconds: 30,
	}, false); !errors.Is(err, fabrica.ErrInsufficientCapacity) {
		t.Fatalf("expected ErrInsufficientCapacity while expired ComputeStore hold unfinished, got %v", err)
	}
	localReq := makeTaskReq(clk, "pool-pin-1", "inc-01", "runner-a", "root-a", "swarm-a", "inv-pin", 1, 1000, 1024, 30*time.Second)
	if sub, err := svc.Submit(ctx, localReq); err != nil || sub.State != contract.ExecQueued {
		t.Fatalf("expected local Submit queued while expired ComputeStore hold unfinished, got sub=%+v err=%v", sub, err)
	}

	// Finish releases the expired hold and immediately wakes queued local work.
	if fin, err := cs.Finish(ctx, "pin-1", dec.Fence, nil, "expired"); err != nil || fin.State != compute.Released {
		t.Fatalf("Finish: dec=%+v err=%v", fin, err)
	}
	rec, found, err := svc.GetExecution(ctx, localReq.Key)
	if err != nil || !found || rec.State != contract.ExecHeld {
		t.Fatalf("expected queued local work admitted after expired ComputeStore.Finish, got rec=%+v err=%v", rec, err)
	}
}

func TestComputeStore_CommitVisibilityBoundaryFaultsAndRestartRecovery(t *testing.T) {
	ctx := context.Background()

	t.Run("before_commit_fault_leaves_zero_state_and_retry_succeeds", func(t *testing.T) {
		clk := testClock()
		_, priv := newTestEd25519Key(t)
		var failBefore atomic.Bool
		failBefore.Store(true)
		cfg := newTestConfig(t, clk, "pool-cs-pre", "inc-01", 4000, 8192)
		cfg.FaultHooks = &FaultHooks{
			BeforeCommit: func(op string) error {
				if op == "compute_reserve" && failBefore.CompareAndSwap(true, false) {
					return errors.New("simulated pre-commit I/O error")
				}
				return nil
			},
		}
		svc, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer svc.Close()

		cs, err := svc.ComputeStore(ComputeStoreConfig{Key: priv})
		if err != nil {
			t.Fatalf("ComputeStore: %v", err)
		}
		defer cs.Close()
		if err := cs.Ready(ctx); err != nil {
			t.Fatalf("Ready: %v", err)
		}

		req := makeComputeReq("pool-cs-pre", "req-pre-1", "peer-a", "task-pre", 1, 1000, 2048, 60, clk.NowUTC().Add(5*time.Minute))
		if _, err := cs.Reserve(ctx, req); !errors.Is(err, ErrStorageFailure) {
			t.Fatalf("expected ErrStorageFailure on BeforeCommit fault, got %v", err)
		}
		// Zero durable decisions or active holds leaked.
		if active, err := cs.Active(ctx); err != nil || len(active) != 0 {
			t.Fatalf("expected 0 active holds after pre-commit abort, got %+v err=%v", active, err)
		}
		if _, err := cs.Status(ctx, "req-pre-1"); !errors.Is(err, compute.ErrNotFound) {
			t.Fatalf("expected ErrNotFound after pre-commit abort, got %v", err)
		}

		// Reconcile clears storageFault cordon, then retry succeeds cleanly once.
		if _, err := svc.Reconcile(ctx, contract.NewFakeSupervisor(clk, contract.SupervisorFaults{})); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		dec, err := cs.Reserve(ctx, req)
		if err != nil || dec.State != compute.Granted || dec.Fence != 1 {
			t.Fatalf("retry after pre-commit recovery: dec=%+v err=%v", dec, err)
		}
	})

	t.Run("after_commit_before_publish_fault_replays_idempotently_and_survives_restart", func(t *testing.T) {
		clk := testClock()
		pub, priv := newTestEd25519Key(t)
		_, wrongPriv := newTestEd25519Key(t)
		var failAfter atomic.Bool
		failAfter.Store(true)

		cfg := newTestConfig(t, clk, "pool-cs-post", "inc-01", 4000, 8192)
		cfg.FaultHooks = &FaultHooks{
			AfterCommitBeforePublish: func(op string) error {
				if op == "compute_reserve" && failAfter.CompareAndSwap(true, false) {
					return errors.New("simulated crash after commit before reply")
				}
				return nil
			},
		}
		svc1, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("Open 1: %v", err)
		}
		cs1, err := svc1.ComputeStore(ComputeStoreConfig{Key: priv})
		if err != nil {
			t.Fatalf("ComputeStore 1: %v", err)
		}
		if err := cs1.Ready(ctx); err != nil {
			t.Fatalf("Ready 1: %v", err)
		}

		req := makeComputeReq("pool-cs-post", "req-post-1", "peer-a", "task-post", 1, 2000, 4096, 60, clk.NowUTC().Add(5*time.Minute))
		if _, err := cs1.Reserve(ctx, req); !errors.Is(err, ErrStorageFailure) {
			t.Fatalf("expected simulated AfterCommitBeforePublish error, got %v", err)
		}

		// Retrying identical request replays exact committed decision with Fence=1.
		dec, err := cs1.Reserve(ctx, req)
		if err != nil || dec.State != compute.Granted || dec.Fence != 1 {
			t.Fatalf("idempotent replay after post-commit fault: dec=%+v err=%v", dec, err)
		}
		if err := compute.VerifyDecision(dec, pub); err != nil {
			t.Fatalf("VerifyDecision: %v", err)
		}
		// Conflicting payload on same request_id fails closed with ErrRequestConflict.
		conflictReq := req
		conflictReq.Job.Request.CPUMilli = 1000
		if _, err := cs1.Reserve(ctx, conflictReq); !errors.Is(err, compute.ErrRequestConflict) {
			t.Fatalf("expected ErrRequestConflict, got %v", err)
		}

		if _, err := cs1.Begin(ctx, "req-post-1", dec.Fence); err != nil {
			t.Fatalf("Begin: %v", err)
		}
		if err := cs1.Close(); err != nil {
			t.Fatalf("Close cs1: %v", err)
		}
		if err := svc1.Close(); err != nil {
			t.Fatalf("Close svc1: %v", err)
		}

		// Reopen after restart.
		cfg2 := cfg
		cfg2.FaultHooks = nil
		svc2, err := Open(ctx, cfg2)
		if err != nil {
			t.Fatalf("Open 2: %v", err)
		}
		defer svc2.Close()

		// Wrong signing key fails closed with ErrKeyMismatch.
		if _, err := svc2.ComputeStore(ComputeStoreConfig{Key: wrongPriv}); !errors.Is(err, compute.ErrKeyMismatch) {
			t.Fatalf("expected ErrKeyMismatch with wrong key, got %v", err)
		}

		cs2, err := svc2.ComputeStore(ComputeStoreConfig{Key: priv})
		if err != nil {
			t.Fatalf("ComputeStore 2: %v", err)
		}
		defer cs2.Close()

		// Before Ready: Reserve/Begin/Quote fail with ErrNotReady, while Active/Finish work for reconciliation.
		if _, err := cs2.Quote(ctx); !errors.Is(err, compute.ErrNotReady) {
			t.Fatalf("expected ErrNotReady before Ready, got %v", err)
		}
		active, err := cs2.Active(ctx)
		if err != nil || len(active) != 1 || active[0].State != compute.Running || active[0].Fence != 1 {
			t.Fatalf("expected 1 running hold on restart Active, got %+v err=%v", active, err)
		}
		if fin, err := cs2.Finish(ctx, "req-post-1", 1, nil, "interrupted"); err != nil || fin.State != compute.Released {
			t.Fatalf("reconcile Finish before Ready: dec=%+v err=%v", fin, err)
		}
		if err := cs2.Ready(ctx); err != nil {
			t.Fatalf("Ready 2: %v", err)
		}
		if q, err := cs2.Quote(ctx); err != nil || q.FreeCPU != 4000 || q.FreeMemory != 8192 {
			t.Fatalf("expected full capacity after reconcile Finish, got q=%+v err=%v", q, err)
		}
	})
}

func TestComputeStore_ValidatedAcceleratorDeviceMapAndRestartPersistence(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	_, priv := newTestEd25519Key(t)

	// 1. ValidateAcceleratorDeviceMap rejects invalid, partial, duplicate, negative, and CPU-only maps.
	env, err := contract.DerivePoolEnvelope("pool-devmap", "inc-01",
		contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192, Accelerators: []contract.AcceleratorReq{
			{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920},
			{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576},
		}},
		contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192, Accelerators: []contract.AcceleratorReq{
			{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920},
			{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576},
		}},
	)
	if err != nil {
		t.Fatalf("DerivePoolEnvelope: %v", err)
	}
	for name, bad := range map[string]map[string][]int64{
		"duplicate_physical_ordinal": {"nvidia-a100": {0}, "nvidia-l4": {0}},
		"negative_ordinal":           {"nvidia-a100": {-1}, "nvidia-l4": {1}},
		"partial_models":             {"nvidia-a100": {0}},
		"wrong_count":                {"nvidia-a100": {0, 1}, "nvidia-l4": {2}},
		"unknown_model":              {"nvidia-a100": {0}, "nvidia-l4": {1}, "nvidia-t4": {2}},
	} {
		if _, err := ValidateAcceleratorDeviceMap(env, bad); !errors.Is(err, ErrDeviceMappingAmbiguous) {
			t.Fatalf("%s: expected ErrDeviceMappingAmbiguous, got %v", name, err)
		}
	}
	validMap, err := ValidateAcceleratorDeviceMap(env, map[string][]int64{"nvidia-a100": {4}, "nvidia-l4": {7}})
	if err != nil || len(validMap["nvidia-a100"]) != 1 || validMap["nvidia-a100"][0] != 4 {
		t.Fatalf("ValidateAcceleratorDeviceMap valid failed: %v err=%v", validMap, err)
	}

	// 2. Strict enforcement mode without AcceleratorDeviceMap fails closed for GPU requests
	// across ComputeStore.Reserve and Service.FabricaReserve.
	strictCfg := newTestConfig(t, clk, "pool-strict-gpu", "inc-01", 4000, 8192)
	strictCfg.EnforcementMode = contract.EnforcementProcessGroupBounded
	strictCfg.AllowPGIDFallback = true
	strictCfg.OperatorCaps.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576}}
	strictCfg.ParentLimits.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576}}
	strictSvc, err := Open(ctx, strictCfg)
	if err != nil {
		t.Fatalf("Open strict: %v", err)
	}
	strictCS, err := strictSvc.ComputeStore(ComputeStoreConfig{Key: priv})
	if err != nil {
		t.Fatalf("strict ComputeStore: %v", err)
	}
	if err := strictCS.Ready(ctx); err != nil {
		t.Fatalf("strict Ready: %v", err)
	}
	denyGPU, err := strictCS.Reserve(ctx, makeComputeReq(
		"pool-strict-gpu", "gpu-unmapped", "peer-a", "task-gpu", 1, 1000, 1024, 30, clk.NowUTC().Add(time.Minute),
		fabrica.AcceleratorRequirement{Model: "nvidia-l4", Count: 1},
	))
	if err != nil || denyGPU.State != compute.Denied {
		t.Fatalf("expected Denied for unmapped strict GPU ComputeStore.Reserve, got dec=%+v err=%v", denyGPU, err)
	}
	if _, _, _, _, _, err := strictSvc.FabricaReserve(ctx, "peer:a", "dig-unmapped", fabrica.ReserveRequest{
		RequestID: "rem-unmapped", CPUMilli: 1000, MemoryMiB: 1024, DurationSeconds: 30,
		Accelerators: []fabrica.AcceleratorRequirement{{Model: "nvidia-l4", Count: 1}},
	}, false); !errors.Is(err, ErrDeviceMappingAmbiguous) {
		t.Fatalf("expected ErrDeviceMappingAmbiguous for unmapped strict FabricaReserve, got %v", err)
	}
	strictCS.Close()
	strictSvc.Close()

	// 3. Remote Comlink FabricaReserve with valid AcceleratorDeviceMap survives same-boot restart
	// AND local supervisor Reconcile without false orphan cordon or premature eviction.
	cfg := heteroGPUConfig(t, clk, "pool-rem-restart", "inc-01", 1, 1, map[string][]int64{
		"nvidia-a100": {3},
		"nvidia-l4":   {6},
	})
	svc1, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open rem 1: %v", err)
	}
	res1, vis1, _, _, _, err := svc1.FabricaReserve(ctx, "peer:host-a", "dig-r1", fabrica.ReserveRequest{
		RequestID: "rem-restart-1", CPUMilli: 2000, MemoryMiB: 4096, DurationSeconds: 60,
		Accelerators: []fabrica.AcceleratorRequirement{{Model: "nvidia-l4", Count: 1}},
	}, false)
	if err != nil || len(vis1) != 1 || vis1[0] != 6 {
		t.Fatalf("FabricaReserve 1: res=%+v vis=%v err=%v", res1, vis1, err)
	}
	if err := svc1.Close(); err != nil {
		t.Fatalf("Close rem 1: %v", err)
	}

	// Conflicting AcceleratorDeviceMap on reopen fails closed with ErrDeviceMappingMismatch.
	badReopen := cfg
	badReopen.AcceleratorDeviceMap = map[string][]int64{"nvidia-a100": {3}, "nvidia-l4": {9}}
	if _, err := Open(ctx, badReopen); !errors.Is(err, ErrDeviceMappingMismatch) {
		t.Fatalf("expected ErrDeviceMappingMismatch on conflicting device map reopen, got %v", err)
	}

	svc2, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open rem 2: %v", err)
	}
	defer svc2.Close()

	// Contending GPU request after restart still hits ErrInsufficientCapacity.
	if _, _, _, _, _, err := svc2.FabricaReserve(ctx, "peer:host-a", "dig-r2", fabrica.ReserveRequest{
		RequestID: "rem-restart-2", CPUMilli: 1000, MemoryMiB: 1024, DurationSeconds: 30,
		Accelerators: []fabrica.AcceleratorRequirement{{Model: "nvidia-l4", Count: 1}},
	}, false); !errors.Is(err, fabrica.ErrInsufficientCapacity) {
		t.Fatalf("expected ErrInsufficientCapacity after restart while remote L4 held, got %v", err)
	}

	// Local supervisor Reconcile preserves live remote reservation with zero mismatches or cordon.
	rep, err := svc2.Reconcile(ctx, contract.NewFakeSupervisor(clk, contract.SupervisorFaults{}))
	if err != nil || rep.PoolCordoned || len(rep.AccountingMismatches) != 0 {
		t.Fatalf("Reconcile with live remote reservation should stay clean: rep=%+v err=%v", rep, err)
	}
	if _, _, err := svc2.FabricaRelease(ctx, res1.ID, res1.FenceToken, "dig-r1"); err != nil {
		t.Fatalf("FabricaRelease after restart+reconcile: %v", err)
	}
	snap, err := svc2.FabricaSnapshot(ctx)
	if err != nil || snap.FreeAccelerators != 2 || snap.ActiveReservations != 0 {
		t.Fatalf("expected full capacity after release, got snap=%+v err=%v", snap, err)
	}
}

func TestFabricaComputeOwner_TerminalReplayAndConflictFailClosed(t *testing.T) {
	ctx := context.Background()
	clk := testClock()

	cfg := heteroGPUConfig(t, clk, "pool-rem-replay", "inc-01", 1, 1, map[string][]int64{
		"nvidia-a100": {1},
		"nvidia-l4":   {4},
	})
	svc, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer svc.Close()

	baseReq := fabrica.ReserveRequest{
		RequestID:       "r1",
		CPUMilli:        1000,
		MemoryMiB:       2048,
		DurationSeconds: 30,
		Accelerators:    []fabrica.AcceleratorRequirement{{Model: "nvidia-l4", Count: 1}},
	}
	res1, vis1, _, _, _, err := svc.FabricaReserve(ctx, "peer:host-a", "lease-dig-1", baseReq, false)
	if err != nil || res1.Status != fabrica.StatusActive || len(vis1) != 1 || vis1[0] != 4 {
		t.Fatalf("initial FabricaReserve: res=%+v vis=%v err=%v", res1, vis1, err)
	}

	// 1. Exact idempotent retry while active succeeds and returns real ExpiresAt + VisibleDevices.
	repActive, repVis, _, _, _, err := svc.FabricaReserve(ctx, "peer:host-a", "lease-dig-1", baseReq, false)
	if err != nil || !repActive.Replayed || repActive.ID != res1.ID || !repActive.ExpiresAt.Equal(res1.ExpiresAt) || len(repVis) != 1 || repVis[0] != 4 {
		t.Fatalf("active idempotent replay failed: res=%+v vis=%v err=%v", repActive, repVis, err)
	}

	// 2. Parameter-conflict retry while active returns fabrica.ErrRequestConflict.
	conflictReq := baseReq
	conflictReq.CPUMilli = 2000
	if _, _, _, _, _, err := svc.FabricaReserve(ctx, "peer:host-a", "lease-dig-1", conflictReq, false); !errors.Is(err, fabrica.ErrRequestConflict) {
		t.Fatalf("expected ErrRequestConflict on active parameter conflict, got %v", err)
	}

	// 3. Reusing the same leaseBindingDigest with a different RequestID fails closed.
	otherIDReq := baseReq
	otherIDReq.RequestID = "arb-2"
	if _, _, _, _, _, err := svc.FabricaReserve(ctx, "peer:host-a", "lease-dig-1", otherIDReq, false); !errors.Is(err, fabrica.ErrRequestConflict) {
		t.Fatalf("expected ErrRequestConflict when reusing leaseBindingDigest with different RequestID, got %v", err)
	}

	// 4. Release reservation, then test BOTH exact terminal replay and conflicting terminal replay.
	if _, _, err := svc.FabricaRelease(ctx, res1.ID, res1.FenceToken, "lease-dig-1"); err != nil {
		t.Fatalf("FabricaRelease: %v", err)
	}
	if _, _, _, _, _, err := svc.FabricaReserve(ctx, "peer:host-a", "lease-dig-1", baseReq, false); !errors.Is(err, ErrTerminalReplay) || !errors.Is(err, fabrica.ErrAlreadyReleased) {
		t.Fatalf("expected ErrTerminalReplay + ErrAlreadyReleased on released replay, got %v", err)
	}
	conflictTerminal := baseReq
	conflictTerminal.CPUMilli = 999999
	if _, _, _, _, _, err := svc.FabricaReserve(ctx, "peer:host-a", "lease-dig-1", conflictTerminal, false); !errors.Is(err, fabrica.ErrRequestConflict) {
		t.Fatalf("expected ErrRequestConflict on released parameter conflict, got %v", err)
	}

	// 5. Expired reservation replay also fails closed (ErrTerminalReplay + ErrAlreadyExpired)
	// and parameter conflict after expiry still returns fabrica.ErrRequestConflict.
	expReq := fabrica.ReserveRequest{
		RequestID:       "r-exp",
		CPUMilli:        1000,
		MemoryMiB:       1024,
		DurationSeconds: 15,
	}
	if _, _, _, _, _, err := svc.FabricaReserve(ctx, "peer:host-a", "lease-dig-exp", expReq, false); err != nil {
		t.Fatalf("FabricaReserve expReq: %v", err)
	}
	clk.Advance(30 * time.Second)
	if _, _, _, _, _, err := svc.FabricaReserve(ctx, "peer:host-a", "lease-dig-exp", expReq, false); !errors.Is(err, ErrTerminalReplay) || !errors.Is(err, fabrica.ErrAlreadyExpired) {
		t.Fatalf("expected ErrTerminalReplay + ErrAlreadyExpired on expired replay, got %v", err)
	}
	expConflict := expReq
	expConflict.CPUMilli = 4000
	if _, _, _, _, _, err := svc.FabricaReserve(ctx, "peer:host-a", "lease-dig-exp", expConflict, false); !errors.Is(err, fabrica.ErrRequestConflict) {
		t.Fatalf("expected ErrRequestConflict on expired parameter conflict, got %v", err)
	}
}

