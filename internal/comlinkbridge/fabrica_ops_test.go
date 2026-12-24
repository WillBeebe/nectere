package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
)

type testFabricaOwner struct {
	mu       sync.Mutex
	store    *fabrica.Store
	bindings map[string]string
}

func openTestFabricaOwner(t *testing.T, statePath string, inv fabrica.Inventory) *testFabricaOwner {
	t.Helper()
	st, err := fabrica.OpenStore(statePath, inv)
	must(t, err)
	return &testFabricaOwner{store: st, bindings: make(map[string]string)}
}

func (o *testFabricaOwner) FabricaSnapshot(context.Context) (fabrica.Snapshot, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.store.Snapshot()
}

func (o *testFabricaOwner) FabricaGet(_ context.Context, reservationID string) (fabrica.Reservation, bool, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	var res fabrica.Reservation
	var ok bool
	err := o.store.Read(func(s *fabrica.Scheduler) error {
		res, ok = s.Get(reservationID)
		return nil
	})
	return res, ok, err
}

func (o *testFabricaOwner) FabricaReserve(_ context.Context, owner, leaseBindingDigest string, req fabrica.ReserveRequest, allowPreemption bool) (fabrica.Reservation, []int64, fabrica.MachineStatus, fabrica.MachineStatus, []fabrica.Reservation, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	var res fabrica.Reservation
	var before, during fabrica.MachineStatus
	var preempted []fabrica.Reservation
	err := o.store.Update(func(s *fabrica.Scheduler) error {
		if prev, ok := o.bindings[req.RequestID]; ok && prev != leaseBindingDigest {
			return fmt.Errorf("%w: %s", ErrFabricaBindingMismatch, req.RequestID)
		}
		if req.Owner == "" {
			req.Owner = owner
		}
		snapBefore := s.Snapshot()
		if len(snapBefore.Machines) > 0 {
			before = snapBefore.Machines[0]
		}
		var rErr error
		if allowPreemption {
			res, preempted, rErr = s.ReserveWithPreemption(req)
		} else {
			res, rErr = s.Reserve(req)
		}
		if rErr != nil {
			return rErr
		}
		o.bindings[res.ID] = leaseBindingDigest
		o.bindings[req.RequestID] = leaseBindingDigest
		snapDuring := s.Snapshot()
		if len(snapDuring.Machines) > 0 {
			during = snapDuring.Machines[0]
		}
		return nil
	})
	return res, nil, before, during, preempted, err
}

func (o *testFabricaOwner) FabricaExtend(_ context.Context, reservationID string, fenceToken uint64, leaseBindingDigest string, extra time.Duration) (fabrica.Reservation, []int64, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if prev, ok := o.bindings[reservationID]; ok && prev != leaseBindingDigest {
		return fabrica.Reservation{}, nil, ErrFabricaBindingMismatch
	}
	res, err := o.store.ExtendFenced(reservationID, fenceToken, extra)
	return res, nil, err
}

func (o *testFabricaOwner) FabricaRelease(_ context.Context, reservationID string, fenceToken uint64, leaseBindingDigest string) (fabrica.Reservation, fabrica.MachineStatus, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if prev, ok := o.bindings[reservationID]; ok && prev != leaseBindingDigest {
		return fabrica.Reservation{}, fabrica.MachineStatus{}, ErrFabricaBindingMismatch
	}
	var res fabrica.Reservation
	var after fabrica.MachineStatus
	err := o.store.Update(func(s *fabrica.Scheduler) error {
		var rErr error
		res, rErr = s.ReleaseFenced(reservationID, fenceToken)
		if rErr != nil {
			return rErr
		}
		snap := s.Snapshot()
		if len(snap.Machines) > 0 {
			after = snap.Machines[0]
		}
		return nil
	})
	return res, after, err
}

func newTestFabricaOwner(t *testing.T, statePath, machineID string, gpus int64) *testFabricaOwner {
	t.Helper()
	m := fabrica.Machine{
		ID:        machineID,
		CPUMilli:  4000,
		MemoryMiB: 8192,
		Cost:      fabrica.CostModel{BasePerSec: 1},
	}
	if gpus > 0 {
		m.Accelerators = []fabrica.Accelerator{{Model: "nvidia-l4", Count: gpus, VRAMMiB: 24576}}
	}
	return openTestFabricaOwner(t, statePath, fabrica.Inventory{TotalBudget: 10000, Machines: []fabrica.Machine{m}})
}

type fabricaRoute struct {
	fromNum string
	dst     *FederationBridge
	dstCall string
}

func relayFabricaServer(ctx context.Context, srv *fakeHandsetServer, routes map[string]fabricaRoute) {
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case s := <-srv.sayCh:
				route, ok := routes[s.Call]
				if !ok {
					continue
				}
				var op remoteOpMessage
				if json.Unmarshal([]byte(s.Text), &op) == nil && IsFabricaOp(op.NectereOp) {
					go func(r fabricaRoute, m remoteOpMessage) {
						_ = r.dst.HandleFabricaOp(ctx, r.fromNum, r.dstCall, m)
					}(route, op)
				}
			}
		}
	}()
}

func TestFabricaOps_BidirectionalNexumExchangeRestartAndAuth(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	numA := testPeerNum("fab", "a")
	numB := testPeerNum("fab", "b")
	numC := testPeerNum("fab", "c")
	idA, pubA := mustID(t)
	idB, pubB := mustID(t)
	idC, pubC := mustID(t)
	_, workerPub := mustID(t)

	clientA, srvA := startFakeHandsetWithOpts(t, numA, nil, ClientOptions{})
	clientB, srvB := startFakeHandsetWithOpts(t, numB, nil, ClientOptions{})
	clientC, srvC := startFakeHandsetWithOpts(t, numC, nil, ClientOptions{})
	mustReg(t, clientA, 32)
	mustReg(t, clientB, 32)
	mustReg(t, clientC, 32)

	fedA := NewFederationBridgeWithOptions(clientA, nil, FederationOptions{
		SelfNumber:        numA,
		DaemonIdentity:    &idA,
		AllowedParentsRaw: numB + "=" + pubB.ID(),
		AllowedWorkersRaw: numB + "=" + pubB.ID() + "," + numC + "=" + pubC.ID(),
	})
	defer fedA.Close()
	fedB := NewFederationBridgeWithOptions(clientB, nil, FederationOptions{
		SelfNumber:        numB,
		DaemonIdentity:    &idB,
		AllowedParentsRaw: numA + "=" + pubA.ID(),
		AllowedWorkersRaw: numA + "=" + pubA.ID(),
	})
	defer fedB.Close()
	fedC := NewFederationBridgeWithOptions(clientC, nil, FederationOptions{
		SelfNumber:        numC,
		DaemonIdentity:    &idC,
		AllowedParentsRaw: numA + "=" + pubA.ID(),
	})
	defer fedC.Close()

	stateA := filepath.Join(t.TempDir(), "a.json")
	stateB := filepath.Join(t.TempDir(), "b.json")
	stateC := filepath.Join(t.TempDir(), "c.json")
	fedA.SetFabricaComputeOwner(newTestFabricaOwner(t, stateA, "host-a", 1))
	fedB.SetFabricaComputeOwner(newTestFabricaOwner(t, stateB, "host-b", 1))
	fedC.SetFabricaComputeOwner(newTestFabricaOwner(t, stateC, "host-c", 0))

	caps := append(DefaultFederationCapabilities(), CapabilityFabricaCompute)
	seedVerifiedDecisionCircuit(fedA, numB, "call-ab", pubB.ID(), ComlinkProtoV3, 4, caps)
	seedVerifiedDecisionCircuit(fedB, numA, "call-ba", pubA.ID(), ComlinkProtoV3, 4, caps)
	seedVerifiedDecisionCircuit(fedA, numC, "call-ac", pubC.ID(), ComlinkProtoV3, 4, caps)
	seedVerifiedDecisionCircuit(fedC, numA, "call-ca", pubA.ID(), ComlinkProtoV3, 4, caps)

	for _, op := range []string{OpFabricaReserve, OpFabricaExtend, OpFabricaRelease, OpFabricaCapacity, OpFabricaResp} {
		check(t, IsKnownFederationOp(op) && normalizeNectereOp(op) == op, "op %q not registered", op)
	}

	relayFabricaServer(ctx, srvA, map[string]fabricaRoute{
		"call-ab": {fromNum: numA, dst: fedB, dstCall: "call-ba"},
		"call-ac": {fromNum: numA, dst: fedC, dstCall: "call-ca"},
	})
	relayFabricaServer(ctx, srvB, map[string]fabricaRoute{
		"call-ba": {fromNum: numB, dst: fedA, dstCall: "call-ab"},
	})
	relayFabricaServer(ctx, srvC, map[string]fabricaRoute{
		"call-ca": {fromNum: numC, dst: fedA, dstCall: "call-ac"},
	})

	deadline := time.Now().UTC().Add(2 * time.Minute)
	grantDigest := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

	// Round 1: A reserves B's GPU via signed Nexum claim, then B reserves A's GPU.
	authAB, err := SignFabricaNexumAuth(idA, "goal-ex", "r1", "fabrica/r1", grantDigest, "", 1, deadline, workerPub)
	must(t, err)
	gAB, peer, err := fedA.RequestFabricaReserve(ctx, numB, authAB, fabrica.ReserveRequest{
		CPUMilli:        1000,
		MemoryMiB:       1024,
		DurationSeconds: 20,
		Accelerators:    []fabrica.AcceleratorRequirement{{Model: "nvidia-l4", Count: 1}},
	}, false)
	must(t, err)
	check(t, peer == numB && gAB.Reservation.MachineID == "host-b" && gAB.Reservation.FenceToken > 0, "unexpected gAB: %+v", gAB)

	authBA, err := SignFabricaNexumAuth(idB, "goal-ex", "r2", "fabrica/r2", grantDigest, "", 1, deadline, workerPub)
	must(t, err)
	gBA, _, err := fedB.RequestFabricaReserve(ctx, numA, authBA, fabrica.ReserveRequest{
		CPUMilli:        1000,
		MemoryMiB:       1024,
		DurationSeconds: 20,
		Accelerators:    []fabrica.AcceleratorRequirement{{Model: "nvidia-l4", Count: 1}},
	}, false)
	must(t, err)
	check(t, gBA.Reservation.MachineID == "host-a", "unexpected gBA: %+v", gBA)

	// Extend A's reservation on B within signed deadline.
	extAB, _, err := fedA.RequestFabricaExtend(ctx, numB, authAB, gAB.Reservation.ID, gAB.Reservation.FenceToken, 10*time.Second)
	must(t, err)
	check(t, extAB.Reservation.DurationSeconds == 30, "expected 30s duration, got %d", extAB.Reservation.DurationSeconds)

	// Restart B's owner; contending request for B's GPU still hits ErrInsufficientCapacity.
	restartedB := openTestFabricaOwner(t, stateB, fabrica.Inventory{Machines: []fabrica.Machine{{ID: "ignored", CPUMilli: 1}}})
	fedB.SetFabricaComputeOwner(restartedB)

	authAB2, err := SignFabricaNexumAuth(idA, "goal-ex", "r1-contend", "fabrica/r1c", grantDigest, "", 1, deadline, workerPub)
	must(t, err)
	_, _, err = fedA.RequestFabricaReserve(ctx, numB, authAB2, fabrica.ReserveRequest{
		CPUMilli:        1000,
		DurationSeconds: 10,
		Accelerators:    []fabrica.AcceleratorRequirement{{Model: "nvidia-l4", Count: 1}},
	}, false)
	check(t, errors.Is(err, fabrica.ErrInsufficientCapacity), "expected ErrInsufficientCapacity, got %v", err)

	// Fail-closed auth checks: forged authority, tampered signature, duration past deadline, spoofed owner, expired deadline.
	forged, err := SignFabricaNexumAuth(idC, "goal-ex", "forged", "fabrica/f", grantDigest, "", 1, deadline, workerPub)
	must(t, err)
	_, _, err = fedA.RequestFabricaReserve(ctx, numB, forged, fabrica.ReserveRequest{CPUMilli: 500, DurationSeconds: 10}, false)
	check(t, errors.Is(err, ErrFabricaAuthInvalid), "expected ErrFabricaAuthInvalid for forged authority, got %v", err)

	tampered := authAB2
	tampered.Claim.Signature = append([]byte(nil), tampered.Claim.Signature...)
	tampered.Claim.Signature[0] ^= 0xff
	_, _, err = fedA.RequestFabricaReserve(ctx, numB, tampered, fabrica.ReserveRequest{CPUMilli: 500, DurationSeconds: 10}, false)
	check(t, errors.Is(err, ErrFabricaAuthInvalid), "expected ErrFabricaAuthInvalid for tampered sig, got %v", err)

	_, _, err = fedA.RequestFabricaReserve(ctx, numB, authAB2, fabrica.ReserveRequest{CPUMilli: 500, DurationSeconds: 600}, false)
	check(t, errors.Is(err, ErrFabricaAuthInvalid), "expected ErrFabricaAuthInvalid for duration > deadline, got %v", err)

	_, _, err = fedA.RequestFabricaReserve(ctx, numB, authAB2, fabrica.ReserveRequest{Owner: "peer:someone-else", CPUMilli: 500, DurationSeconds: 10}, false)
	check(t, errors.Is(err, ErrFabricaOwnerMismatch), "expected ErrFabricaOwnerMismatch, got %v", err)

	expiredAuth, err := SignFabricaNexumAuth(idA, "goal-ex", "exp", "fabrica/e", grantDigest, "", 1, time.Now().UTC().Add(-time.Second), workerPub)
	must(t, err)
	_, _, err = fedA.RequestFabricaReserve(ctx, numB, expiredAuth, fabrica.ReserveRequest{CPUMilli: 500, DurationSeconds: 10}, false)
	check(t, errors.Is(err, ErrFabricaAuthInvalid), "expected ErrFabricaAuthInvalid for expired auth, got %v", err)

	// Worker-only peer C (not in A's AllowedParents) cannot reserve on A.
	rawPayload, _ := json.Marshal(fabricaWireRequest{RequestID: "unauth-1", Auth: &forged, Reserve: &fabrica.ReserveRequest{CPUMilli: 500, DurationSeconds: 10}})
	err = fedA.HandleFabricaOp(ctx, numC, "call-ac", remoteOpMessage{NectereOp: OpFabricaReserve, ProtoVersion: ComlinkProtoV3, MsgID: "m-unauth-c", Payload: rawPayload})
	check(t, errors.Is(err, ErrPeerNotAllowed), "expected ErrPeerNotAllowed for worker-only peer, got %v", err)

	// Cross-peer OpFabricaResp spoofing is rejected fail-closed.
	stA := fedA.getOrCreateFabricaState()
	stA.mu.Lock()
	stA.pending["spoof-req"] = pendingFabricaRPC{ch: make(chan fabricaWireResponse, 1), peerNum: numB}
	stA.mu.Unlock()
	spoofPayload, _ := json.Marshal(fabricaWireResponse{RequestID: "spoof-req"})
	err = fedA.HandleFabricaOp(ctx, numC, "call-ac", remoteOpMessage{NectereOp: OpFabricaResp, ProtoVersion: ComlinkProtoV3, MsgID: "m-spoof-resp", Payload: spoofPayload})
	check(t, errors.Is(err, ErrUnauthorizedStream), "expected ErrUnauthorizedStream for spoofed resp, got %v", err)
	stA.mu.Lock()
	delete(stA.pending, "spoof-req")
	stA.mu.Unlock()

	// Release both slots once; second release returns ErrAlreadyReleased.
	trAB, _, err := fedA.RequestFabricaRelease(ctx, numB, authAB, gAB.Reservation.ID, gAB.Reservation.FenceToken)
	must(t, err)
	check(t, trAB.Digest != "" && trAB.After.ActiveReservations == 0, "unexpected trAB: %+v", trAB)
	_, _, err = fedA.RequestFabricaRelease(ctx, numB, authAB, gAB.Reservation.ID, gAB.Reservation.FenceToken)
	check(t, errors.Is(err, fabrica.ErrAlreadyReleased), "expected ErrAlreadyReleased, got %v", err)
	_, _, err = fedB.RequestFabricaRelease(ctx, numA, authBA, gBA.Reservation.ID, gBA.Reservation.FenceToken)
	must(t, err)

	// Query capacity after release.
	snapB, _, err := fedA.QueryFabricaCapacity(ctx, numB)
	must(t, err)
	check(t, snapB.ActiveReservations == 0 && snapB.FreeAccelerators == 1, "unexpected snapB: %+v", snapB)

	// Cross-host gang reservation rolls back B when C lacks requested GPU.
	authG1, _ := SignFabricaNexumAuth(idA, "goal-g", "gm1", "fabrica/gm1", grantDigest, "", 1, deadline, workerPub)
	authG2, _ := SignFabricaNexumAuth(idA, "goal-g", "gm2", "fabrica/gm2", grantDigest, "", 1, deadline, workerPub)
	_, err = fedA.RequestFabricaReserveGroup(ctx, []RemoteFabricaMember{
		{Peer: numB, Auth: authG1, Request: fabrica.ReserveRequest{CPUMilli: 1000, DurationSeconds: 20, Accelerators: []fabrica.AcceleratorRequirement{{Model: "nvidia-l4", Count: 1}}}},
		{Peer: numC, Auth: authG2, Request: fabrica.ReserveRequest{CPUMilli: 1000, DurationSeconds: 20, Accelerators: []fabrica.AcceleratorRequirement{{Model: "nvidia-l4", Count: 1}}}},
	})
	check(t, errors.Is(err, fabrica.ErrNoMatchingMachine), "expected ErrNoMatchingMachine, got %v", err)
	snapB, _, err = fedA.QueryFabricaCapacity(ctx, numB)
	must(t, err)
	check(t, snapB.ActiveReservations == 0, "expected B slot rolled back after gang failure, got %+v", snapB)
}
