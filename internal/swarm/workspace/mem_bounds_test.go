package workspace

import (
	"fmt"
	"testing"
	"time"
)

func TestWorkspaceMemBounds_RoomLogAndRecentTouchCaps(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	wb := newWorkspaceBus(t.TempDir(), func() time.Time { return now })
	defer wb.close()

	wb.mu.Lock()
	room := wb.ensureRoomLocked("ws-bounds")

	// 1. recentTouches must stay bounded at maxRecentTouchesPerRoom (512), evicting oldest paths.
	for i := range maxRecentTouchesPerRoom + 40 {
		ts := now.Add(time.Duration(i) * time.Millisecond)
		recordRecentTouchLocked(room, fmt.Sprintf("pkg/f%04d.go", i), "swm-1/@w1", ts, true, ts)
	}
	if got := len(room.recentTouches); got != maxRecentTouchesPerRoom {
		wb.mu.Unlock()
		t.Fatalf("recentTouches len = %d, want %d", got, maxRecentTouchesPerRoom)
	}
	if _, oldestKept := room.recentTouches["pkg/f0000.go"]; oldestKept {
		wb.mu.Unlock()
		t.Fatal("expected oldest recentTouch pkg/f0000.go to be evicted past cap")
	}

	// 2. Exceeding workspaceLogMaxEvents (1000) compacts room.events down to workspaceLogCompactKeep (500).
	for i := range workspaceLogMaxEvents + 1 {
		if _, err := wb.appendEventLocked(room, WorkspaceEvent{
			Kind:        WorkspaceEventNote,
			FromSession: "swm-1/@w1",
			Body:        fmt.Sprintf("ev-%d", i),
		}); err != nil {
			wb.mu.Unlock()
			t.Fatalf("appendEventLocked %d: %v", i, err)
		}
	}
	keptCount := len(room.events)
	approxBytes := room.approxLogBytes
	wb.mu.Unlock()

	if keptCount != workspaceLogCompactKeep {
		t.Fatalf("expected compacted room.events len = %d, got %d", workspaceLogCompactKeep, keptCount)
	}
	if approxBytes <= 0 || approxBytes > workspaceLogMaxBytes {
		t.Fatalf("unexpected approxLogBytes after compaction: %d", approxBytes)
	}

	// 3. PathIndex ReleaseSwarm frees byTask/bySwarm/wsSwarm maps cleanly.
	idx := NewPathIndex()
	ws := []string{"ws-bounds"}
	for i := range 20 {
		if c, err := idx.TryAcquire(ws, LeaseRequest{
			RootSwarmID: "swm-bounds",
			SwarmID:     "swm-bounds",
			TaskName:    fmt.Sprintf("t-%d", i),
			Assignee:    "w1",
			OwnedPaths:  []string{fmt.Sprintf("pkg/p%d.go", i)},
		}); err != nil || c != nil {
			t.Fatalf("TryAcquire %d: conflict=%+v err=%v", i, c, err)
		}
	}
	idx.ReleaseSwarm("swm-bounds")
	idx.mu.Lock()
	remTasks, remSwarms, remWS := len(idx.byTask), len(idx.bySwarm), len(idx.wsSwarm)
	idx.mu.Unlock()
	if remTasks != 0 || remSwarms != 0 || remWS != 0 {
		t.Fatalf("expected empty PathIndex maps after ReleaseSwarm, got tasks=%d swarms=%d ws=%d", remTasks, remSwarms, remWS)
	}
}
