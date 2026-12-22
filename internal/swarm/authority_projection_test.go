package swarm

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
)

func TestEpochProjectionRejectsOutOfOrderAuthorityStatus(t *testing.T) {
	live := liveFromSnapshotForTest(&liveSwarm{}, &SwarmSnapshot{})

	live.mu.Lock()
	live.applyEpochStatusLocked(&V3AuthorityClusterStatus{Height: 12, HeadHash: "head12", StateRoot: "root12"})
	live.applyEpochStatusLocked(&V3AuthorityClusterStatus{Height: 7, HeadHash: "head7", StateRoot: "root7"})
	live.mu.Unlock()
	if live.aggregate.EpochHeight() != 12 || live.aggregate.EpochHead() != "head12" || live.aggregate.StateRoot() != "root12" {
		t.Fatalf("late status produced a mixed authority projection: %+v", live.snapshotLocked())
	}
}

func TestTaskAnchorProjectionRejectsReplacedAttempt(t *testing.T) {
	original := &TaskRecord{Name: "task", TaskID: "spec", Generation: 3, ProtocolID: "protocol", ProtocolHead: "head", Status: TaskStatusReported}
	observed := taskAnchorObservation{Version: lifecycle.VersionOf(original), TaskID: original.TaskID, ProtocolID: original.ProtocolID}
	for _, kind := range []string{"generation", "protocol", "specification", "head", "status"} {
		t.Run(kind, func(t *testing.T) {
			current := cloneTask(original)
			switch kind {
			case "generation":
				current.Generation++
			case "protocol":
				current.ProtocolID = "replacement"
			case "specification":
				current.TaskID = "replacement"
			case "head":
				current.ProtocolHead = "replacement"
			case "status":
				current.Status = TaskStatusCancelled
			}
			live := liveFromSnapshotForTest(&liveSwarm{}, &SwarmSnapshot{Tasks: map[string]*TaskRecord{"task": current}})

			live.mu.Lock()
			live.applyTaskAnchorProjectionLocked("task", observed, &V3AuthorityClusterStatus{Height: 8, HeadHash: "epoch8", StateRoot: "root8"})
			live.mu.Unlock()
			if live.aggregate.Task("task").EpochHeight != 0 {
				t.Fatal("historical anchor annotated a changed task")
			}
			if live.aggregate.EpochHeight() != 8 {
				t.Fatal("valid global authority observation was lost")
			}
		})
	}
	live := liveFromSnapshotForTest(&liveSwarm{}, &SwarmSnapshot{Tasks: map[string]*TaskRecord{"task": cloneTask(original)}})

	live.mu.Lock()
	live.applyTaskAnchorProjectionLocked("task", observed, &V3AuthorityClusterStatus{Height: 8, HeadHash: "epoch8", StateRoot: "root8"})
	live.applyTaskAnchorProjectionLocked("task", observed, &V3AuthorityClusterStatus{Height: 6, HeadHash: "epoch6", StateRoot: "root6"})
	live.mu.Unlock()
	if live.aggregate.Task("task").EpochHeight != 8 || live.aggregate.EpochHeight() != 8 || live.aggregate.EpochHead() != "epoch8" || live.aggregate.StateRoot() != "root8" {
		t.Fatal("out-of-order anchor projection regressed task/global authority state")
	}
}
