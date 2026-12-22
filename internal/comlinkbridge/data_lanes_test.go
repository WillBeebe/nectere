package comlinkbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestDataLanes_StripedDispatchAndHeartbeatIsolation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	numA := testPeerNum("dddd1111", "a")
	numB := testPeerNum("eeee2222", "b")

	var mu sync.Mutex
	dispatched := make(map[string]string) // taskName -> callID on receiver B
	dispatchedCh := make(chan struct{}, 64)

	brA, _, brB, _, router := setupTwoDaemonPair(t, ctx, numA, numB,
		FederationOptions{
			DualLane:      true,
			DataLaneCount: 4,
		},
		FederationOptions{
			AllowedParentsRaw: numA,
			DualLane:          true,
			DataLaneCount:     4,
			Hooks: FederationHooks{
				OnTaskDispatch: func(_ context.Context, meta InboundMessageContext, op remoteOpMessage) error {
					if op.fariBinding == "" || op.fariDispatchID == "" || op.fariDispatchID != op.MsgID {
						t.Errorf("striped task %s missing its verified Fari dispatch binding", op.TaskName)
					}
					mu.Lock()
					dispatched[op.TaskName] = meta.CallID
					mu.Unlock()
					dispatchedCh <- struct{}{}
					return nil
				},
			},
		},
	)

	mustRegMember(t, brA.Federation, "swm-lanes", "w-init", swarm.RoleWorker, "peer-b")
	waitCondition(t, 5*time.Second, "both circuits online v2", func() bool {
		ia, okA := brA.Federation.CircuitInfo(numB)
		ib, okB := brB.Federation.CircuitInfo(numA)
		return okA && okB && ia.State == CircuitOnline && ia.HelloVerified && ia.ProtoVersion == ComlinkProtoV2 &&
			ib.State == CircuitOnline && ib.HelloVerified && ib.ProtoVersion == ComlinkProtoV2
	})

	brA.Federation.ensureDataLanesAsync(numB)
	waitCondition(t, 6*time.Second, "4 striped data lanes active on A and B", func() bool {
		return brA.Federation.ActiveDataLaneCount(numB) == 4 && brB.Federation.ActiveDataLaneCount(numA) == 4
	})

	infoA, _ := brA.Federation.CircuitInfo(numB)
	infoB, _ := brB.Federation.CircuitInfo(numA)
	aCtrl := infoA.CallID
	bCtrl := infoB.CallID

	const totalTasks = 16
	var wg sync.WaitGroup
	for i := 0; i < totalTasks; i++ {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			mem := &swarm.MemberRecord{Name: fmt.Sprintf("w-%d", idx), Role: swarm.RoleWorker, ComlinkPeer: "peer-b"}
			task := &swarm.TaskRecord{
				Name:       fmt.Sprintf("t-%02d", idx),
				TaskID:     fmt.Sprintf("tid-%02d", idx),
				Generation: 1,
				Purpose:    "striped lane probe",
				ReadOnly:   true,
			}
			_, _ = brA.Federation.RegisterRemoteMember(ctx, "swm-lanes", mem)
			if err := brA.Federation.DispatchRemoteTask(ctx, "swm-lanes", mem, task, nil); err != nil {
				t.Errorf("DispatchRemoteTask(%s): %v", task.Name, err)
			}
		}()
	}
	wg.Wait()

	for i := 0; i < totalTasks; i++ {
		select {
		case <-dispatchedCh:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for dispatched task %d/%d", i+1, totalTasks)
		}
	}

	usedCalls := make(map[string]int)
	mu.Lock()
	for _, cid := range dispatched {
		usedCalls[cid]++
	}
	mu.Unlock()
	if len(usedCalls) < 2 {
		t.Fatalf("expected tasks striped across >=2 data lanes, got calls=%v", usedCalls)
	}
	if _, usedCtrl := usedCalls[bCtrl]; usedCtrl {
		t.Fatalf("expected data ops off primary control lane %s, got calls=%v", bCtrl, usedCalls)
	}

	// Verify heartbeat still travels strictly on primary control callID.
	brA.Federation.SendHeartbeats(ctx)
	waitCondition(t, 4*time.Second, "heartbeat observed on primary control call", func() bool {
		router.mu.Lock()
		defer router.mu.Unlock()
		for _, rec := range router.aSays {
			if rec.Op == OpHostHeartbeat && rec.Call == aCtrl {
				return true
			}
		}
		return false
	})

	// Drop ONE data lane and verify primary control circuit + remaining 3 lanes stay online.
	var dropLane string
	brA.Federation.mu.Lock()
	if c := brA.Federation.circuits[numB]; c != nil && len(c.dataLanes) > 0 {
		dropLane = c.dataLanes[0].callID
	}
	brA.Federation.mu.Unlock()
	if dropLane == "" {
		t.Fatal("expected at least 1 data lane to drop")
	}
	brA.Federation.HandleEvent(ctx, Event{Type: "hangup", Call: dropLane, From: numB})
	if got := brA.Federation.ActiveDataLaneCount(numB); got != 3 {
		t.Fatalf("ActiveDataLaneCount after single lane drop = %d, want 3", got)
	}
	infoAfter, okAfter := brA.Federation.CircuitInfo(numB)
	if !okAfter || infoAfter.State != CircuitOnline || infoAfter.CallID != aCtrl {
		t.Fatalf("primary control circuit disrupted on single data lane drop: %+v", infoAfter)
	}
}

func TestTaskDispatchBatch_CoalescesAndDeliversAllOps(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	numA := testPeerNum("ffff3333", "a")
	numB := testPeerNum("aaaa4444", "b")

	var recvCount atomic.Int32

	brA, _, brB, _, router := setupTwoDaemonPair(t, ctx, numA, numB,
		FederationOptions{
			DualLane:        true,
			DataLaneCount:   2,
			TaskBatchWindow: 25 * time.Millisecond,
		},
		FederationOptions{
			AllowedParentsRaw: numA,
			DualLane:          true,
			DataLaneCount:     2,
			Hooks: FederationHooks{
				OnTaskDispatch: func(_ context.Context, _ InboundMessageContext, op remoteOpMessage) error {
					if op.fariBinding == "" || op.fariDispatchID == "" || op.fariDispatchID != op.MsgID {
						t.Errorf("batched task %s missing its verified Fari dispatch binding", op.TaskName)
					}
					recvCount.Add(1)
					return nil
				},
			},
		},
	)

	mustRegMember(t, brA.Federation, "swm-batch", "bw-0", swarm.RoleWorker, "peer-b")
	waitCondition(t, 5*time.Second, "both circuits online v2", func() bool {
		ia, okA := brA.Federation.CircuitInfo(numB)
		ib, okB := brB.Federation.CircuitInfo(numA)
		return okA && okB && ia.State == CircuitOnline && ia.HelloVerified && ib.State == CircuitOnline && ib.HelloVerified
	})

	const batchN = 20
	for i := 1; i < batchN; i++ {
		_, _ = brA.Federation.RegisterRemoteMember(ctx, "swm-batch", &swarm.MemberRecord{Name: fmt.Sprintf("bw-%d", i), Role: swarm.RoleWorker, ComlinkPeer: "peer-b"})
	}
	var wg sync.WaitGroup
	for i := 0; i < batchN; i++ {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			mem := &swarm.MemberRecord{Name: fmt.Sprintf("bw-%d", idx), Role: swarm.RoleWorker, ComlinkPeer: "peer-b"}
			task := &swarm.TaskRecord{
				Name:       fmt.Sprintf("bt-%02d", idx),
				TaskID:     fmt.Sprintf("btid-%02d", idx),
				Generation: 1,
				Purpose:    "micro-batch coalescing probe",
				ReadOnly:   true,
			}
			if err := brA.Federation.DispatchRemoteTask(ctx, "swm-batch", mem, task, nil); err != nil {
				t.Errorf("DispatchRemoteTask(%s): %v", task.Name, err)
			}
		}()
	}
	wg.Wait()

	waitCondition(t, 5*time.Second, "all 20 batched tasks received on B", func() bool {
		return recvCount.Load() == batchN
	})

	batchFrames := 0
	singleFrames := 0
	router.mu.Lock()
	for _, rec := range router.aSays {
		switch rec.Op {
		case OpTaskDispatchBatch:
			batchFrames++
		case OpTaskDispatch:
			singleFrames++
		}
	}
	router.mu.Unlock()
	if batchFrames == 0 {
		t.Fatalf("expected >=1 OpTaskDispatchBatch frame, got batchFrames=%d singleFrames=%d", batchFrames, singleFrames)
	}
	if batchFrames+singleFrames >= batchN/2 {
		t.Fatalf("expected coalescing to cut wire frames for %d tasks, got batch=%d single=%d", batchN, batchFrames, singleFrames)
	}
}

func TestSelectHostForProfile_SpreadBatchDistributesAcrossPeers(t *testing.T) {
	now := time.Now().UTC()
	fed := newTestFedBridge(t, nil, nil, FederationOptions{
		SelfNumber: syntheticPeerNumber(210),
		LocalCapacityFn: func() HostCapacity {
			return HostCapacity{
				MaxLocalWorkers: 16,
				FreeSlots:       0,
				CPUCores:        8,
				CPUIdlePct:      10,
				MemTotalBytes:   32 << 30,
				MemAvailBytes:   10 << 30,
				DiskFreeBytes:   20 << 30,
				AvailableTools:  []string{"go1.27", "cmd_exec"},
			}
		},
	})
	peers := []string{
		syntheticPeerNumber(211),
		syntheticPeerNumber(212),
		syntheticPeerNumber(213),
		syntheticPeerNumber(214),
	}
	for i, p := range peers {
		seedAutoRoutingCircuit(fed, p, fmt.Sprintf("call-spread-%d", i), HostCapacity{
			HostLabel:            fmt.Sprintf("peer-%d", i),
			MaxLocalWorkers:      64,
			FreeSlots:            64,
			CPUCores:             64,
			CPUIdlePct:           98,
			MemTotalBytes:        118 << 30,
			MemAvailBytes:        107 << 30,
			DiskFreeBytes:        300 << 30,
			RoleHint:             "worker",
			SupportsGitRefRemote: true,
			GoCacheWarm:          true,
			DualLaneReady:        true,
			FamilyQuotaPct:       map[string]int{"google": 95, "anthropic": 90},
			BucketQuotaPct:       map[string]int{"flash-lite": 95},
			RTTMs:                50 + int64(i*5),
			AcceptsSelf:          true,
			UpdatedAt:            now,
		})
	}

	picked := make(map[string]int)
	for i := 0; i < 16; i++ {
		res := fed.SelectHostForProfile(TaskProfile{
			SwarmID:         "swm-spread",
			TaskKind:        TaskKindLLMWorker,
			PlacementPolicy: PlacementPolicyAutoResource,
			PreferredRole:   "worker",
			ModelFamily:     "google",
			SpreadBatch:     true,
			ReserveSlotKey:  fmt.Sprintf("swm-spread:w-%d", i),
			Now:             now,
		})
		if res.Winner == nil || res.Winner.IsLocal {
			t.Fatalf("iter %d: expected remote winner, got %+v", i, res)
		}
		picked[res.Winner.PeerID]++
	}
	if len(picked) != 4 {
		raw, _ := json.Marshal(picked)
		t.Fatalf("expected SpreadBatch to fan out across all 4 peers, got %s", string(raw))
	}
	for p, cnt := range picked {
		if cnt < 2 || cnt > 6 {
			t.Fatalf("expected balanced spread across 4 peers (2..6 each for 16 workers), peer %.16s got %d (%v)", p, cnt, picked)
		}
	}
}

func TestCircuitDialingTimeout_SelfHealsAndRedials(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	numA := testPeerNum("cccc5555", "a")
	numB := testPeerNum("dddd6666", "b")

	brA, _, brB, _, _ := setupTwoDaemonPair(t, ctx, numA, numB,
		FederationOptions{
			WorkspacePeersRaw: numB,
			RedialBaseDelay:   20 * time.Millisecond,
			RedialMaxDelay:    50 * time.Millisecond,
		},
		FederationOptions{
			AllowedParentsRaw: numA,
			WorkspacePeersRaw: numA,
		},
	)

	// Simulate a circuit stuck in CircuitDialing for >20s whose ring was missed.
	staleCall := "deadbeef00000000000000000000000000000000000000000000000000000001"
	brA.Federation.mu.Lock()
	brA.Federation.circuits[numB] = &hostCircuit{
		peerNumber:   numB,
		peerSpec:     numB,
		callID:       staleCall,
		state:        CircuitDialing,
		streams:      make(map[streamKey]*virtualStream),
		lastActivity: time.Now().UTC().Add(-30 * time.Second),
	}
	brA.Federation.callToPeer[staleCall] = numB
	brA.Federation.publishPeerDirSnapshotLocked()
	brA.Federation.mu.Unlock()

	brA.Federation.SendHeartbeats(ctx)

	waitCondition(t, 5*time.Second, "wedged CircuitDialing self-heals and reaches CircuitOnline", func() bool {
		ia, okA := brA.Federation.CircuitInfo(numB)
		ib, okB := brB.Federation.CircuitInfo(numA)
		return okA && okB && ia.State == CircuitOnline && ia.HelloVerified && ia.CallID != staleCall &&
			ib.State == CircuitOnline && ib.HelloVerified
	})
}
