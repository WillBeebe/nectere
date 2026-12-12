package swarm

import (
	"fmt"
	"testing"
	"time"
)

func historicalOwnerFixture(id string) *liveSwarm {
	ls := &liveSwarm{swarmID: id}
	ls.aggregate.Restore(&SwarmSnapshot{SwarmID: id, Status: SwarmStatusCompleted})
	return ls
}

// Present the owner as the oldest terminal entry, then admit one more snapshot.
func forceHistoricalEvictionForTest(m *Manager, victim *liveSwarm) {
	m.histLRUMu.Lock()
	m.histLRU = []*liveSwarm{victim}
	for i := 1; i < maxHistoricalSnapshotLRU; i++ {
		m.histLRU = append(m.histLRU, historicalOwnerFixture(fmt.Sprintf("filler-%d", i)))
	}
	m.histLRUMu.Unlock()
	m.recordHistoricalLRUHit(historicalOwnerFixture("trigger"))
}

func TestHistoricalEvictionRetainsTaskOperationOwner(t *testing.T) {
	m := &Manager{}
	ls := historicalOwnerFixture("task-in-flight")
	ls.mu.Lock()
	token, owned, err := ls.aggregate.AcquireTaskOperation("task", 0)
	if err != nil {
		t.Fatal(err)
	}
	ls.mu.Unlock()
	forceHistoricalEvictionForTest(m, ls)
	ls.mu.Lock()
	if !ls.aggregate.Hydrated() {
		t.Fatal("evicted records while task receipt still had a reservation")
	}
	ls.aggregate.ReleaseTaskOperation("task", token, owned)
	ls.mu.Unlock()
	forceHistoricalEvictionForTest(m, ls)
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if ls.aggregate.Hydrated() {
		t.Fatal("idle terminal owner was not evicted")
	}
}

func TestHistoricalEvictionRetainsAccordHolderAndWaiter(t *testing.T) {
	m := &Manager{}
	ls := historicalOwnerFixture(t.Name())
	release, err := m.lockAccordOperation(ls, "gate")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	type result struct {
		release func()
		err     error
	}
	ready := make(chan result, 1)
	go func() { fn, err := m.lockAccordOperation(ls, "gate"); ready <- result{fn, err} }()
	deadline := time.Now().Add(time.Second)
	for {
		ls.mu.RLock()
		count := ls.aggregate.AccordOperationCount()
		ls.mu.RUnlock()
		if count == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("gate waiter did not pin aggregate residency")
		}
		time.Sleep(time.Millisecond)
	}
	forceHistoricalEvictionForTest(m, ls)
	ls.mu.RLock()
	retained := ls.aggregate.Hydrated()
	ls.mu.RUnlock()
	if !retained {
		t.Fatal("evicted records while gate operation was active")
	}
	release()
	var second result
	select {
	case second = <-ready:
	case <-time.After(time.Second):
		t.Fatal("gate waiter did not acquire after holder release")
	}
	if second.err != nil {
		t.Fatal(second.err)
	}
	defer second.release()
	forceHistoricalEvictionForTest(m, ls)
	ls.mu.RLock()
	retained = ls.aggregate.Hydrated()
	ls.mu.RUnlock()
	if !retained {
		t.Fatal("first release removed the next gate holder's residency pin")
	}
	second.release()
	forceHistoricalEvictionForTest(m, ls)
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if ls.aggregate.Hydrated() {
		t.Fatal("released gate operation retained idle snapshot")
	}
}
