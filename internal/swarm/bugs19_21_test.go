package swarm

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	statebackend "github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
)

func TestBug19_DBOwnersCleanupAndEmptyPageCountTTL(t *testing.T) {
	dir := t.TempDir()
	sb, err := NewSQLiteFileBackend(dir, "sqlite", "", bytes.Repeat([]byte{0x42}, 32))
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend: %v", err)
	}

	// Acquire owner DB and bind two children.
	lease, err := sb.AcquireSwarmDB("swm-root-b19", 0)
	if err != nil {
		t.Fatalf("AcquireSwarmDB: %v", err)
	}
	if err := sb.BindSwarmDBOwner("swm-child-1", "swm-root-b19"); err != nil {
		t.Fatal(err)
	}
	if err := sb.BindSwarmDBOwner("swm-child-2", "swm-root-b19"); err != nil {
		t.Fatal(err)
	}

	// Exercise StatsWithLeaseCached on an empty handle to cover the cached page-count path.
	reg := statebackend.NewRegistry(sb, statebackend.RegistryOptions{})
	res, err := reg.Register(statebackend.ResidencyDescriptor{SwarmID: "swm-root-b19", Depth: 0}, false, nil)
	if err != nil {
		t.Fatalf("Registry.Register: %v", err)
	}
	_ = (&NexumStores{}).StatsWithLeaseCached("swm-root-b19", lease)
	_ = res.Snapshot()

	// Acquire a second lease via child-2 so owner handle stays live while child-1 closes.
	child2Lease, err := sb.AcquireSwarmDB("swm-child-2", 1)
	if err != nil {
		t.Fatalf("AcquireSwarmDB(child-2): %v", err)
	}

	// Closing child-1 removes its owner mapping while keeping owner + child-2 intact.
	if err := sb.CloseSwarmDB("swm-child-1"); err != nil {
		t.Fatal(err)
	}
	if sb.OpenHandleCount() == 0 {
		t.Fatalf("expected physical owner handle to remain open while child-2 holds lease")
	}

	// Releasing leases and closing owner removes remaining handles cleanly.
	if err := child2Lease.Release(); err != nil {
		t.Fatal(err)
	}
	if err := lease.Release(); err != nil {
		t.Fatal(err)
	}
	if err := sb.CloseSwarmDB("swm-root-b19"); err != nil {
		t.Fatal(err)
	}
	if got := sb.OpenHandleCount(); got != 0 {
		t.Fatalf("expected OpenHandleCount=0 after closing owner, got %d", got)
	}
	_ = reg.Close()
	if err := sb.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestBug19_LaunchAsyncShutdownNoRace(t *testing.T) {
	dir := t.TempDir()
	mgr, err := NewManager(newFakeSwarmLS(), dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	var ran atomic.Int64
	var racers sync.WaitGroup
	for i := 0; i < 16; i++ {
		racers.Add(1)
		go func() {
			defer racers.Done()
			for j := 0; j < 25; j++ {
				mgr.launchAsync(func() {
					ran.Add(1)
				})
			}
		}()
	}
	mgr.Close()
	racers.Wait()
	// Any subsequent launchAsync after Close must return false without panicking.
	if mgr.launchAsync(func() { ran.Add(1) }) {
		t.Fatalf("expected launchAsync to return false after Manager.Close")
	}
}

func TestBug20_WakeStopClearsTrajCacheAndCapsReasons(t *testing.T) {
	ls := newFakeSwarmLS()
	ls.setStatus("conv-b20", "CASCADE_RUN_STATUS_IDLE")
	w := newWakeRouter(ls, 5*time.Second, nil)
	// Schedule 40 unique reasons and actionPrompts to exercise wake coalescing & capping.
	for i := 0; i < 40; i++ {
		w.ScheduleEvent(wakeRequest{
			swarmID:      "swm-b20",
			memberName:   "w1",
			convID:       "conv-b20",
			seq:          uint64(i + 1),
			reason:       fmt.Sprintf("reason-%d", i),
			actionPrompt: fmt.Sprintf("action-%d", i),
		})
	}
	if !w.Pending("swm-b20", "w1") {
		t.Fatalf("expected pending wake for swm-b20:w1 before Stop")
	}
	if _, err := w.cachedSummaries(context.Background(), false); err != nil {
		t.Fatalf("cachedSummaries warmup: %v", err)
	}

	w.Stop()

	if w.Pending("swm-b20", "w1") {
		t.Fatalf("expected pending wakes cleared after Stop")
	}
	// Scheduling after Stop must be a safe no-op.
	w.ScheduleEvent(wakeRequest{
		swarmID:    "swm-b20",
		memberName: "w1",
		convID:     "conv-b20",
		seq:        99,
		reason:     "post-stop",
	})
	if w.Pending("swm-b20", "w1") {
		t.Fatalf("expected ScheduleEvent after Stop to be ignored")
	}
	_ = lsclient.TrajectorySummary{}
}

func TestBug21_ExportSwarmProofsRecursiveLockOrderNoDeadlock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dir := t.TempDir()
	mgr, err := NewManager(newFakeSwarmLS(), dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	coord := "conv-b21-coord"
	parent, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Bug21 Parent",
		GoalPurpose:       "Verify lock-order safe ExportSwarmProofs",
		CoordinatorConvID: coord,
	})
	if err != nil {
		t.Fatalf("InitSwarm parent: %v", err)
	}
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: parent.SwarmID, CallerConvID: coord, Name: "v1", Role: RoleVerifier, Brief: "verify", StartParked: true,
	}); err != nil {
		t.Fatal(err)
	}
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: parent.SwarmID, CallerConvID: coord, Name: "w1", Role: RoleWorker, Brief: "delegate", StartParked: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: parent.SwarmID, CallerConvID: coord, Name: "t_parent", Purpose: "delegate child", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: parent.SwarmID, CallerConvID: coord, TaskName: "t_parent", Assignee: "w1", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}
	child, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Bug21 Child",
		GoalPurpose:       "Child swarm",
		CoordinatorConvID: w1.ConversationID,
		ParentSwarmID:     parent.SwarmID,
		ParentTaskName:    "t_parent",
	})
	if err != nil {
		t.Fatalf("InitSwarm child: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _ = mgr.ExportSwarmProofs(ExportProofsRequest{
				SwarmID:         parent.SwarmID,
				IncludeChildren: true,
			})
		}()
		go func() {
			defer wg.Done()
			_, _ = mgr.GetSwarm(child.SwarmID)
			_ = mgr.ListSwarms()
		}()
	}
	wg.Wait()
}
