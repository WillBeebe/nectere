package swarm

import (
	"testing"

	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
)

func TestEpochProjectionRejectsOutOfOrderAuthorityStatus(t *testing.T) {
	live := &liveSwarm{state: &SwarmSnapshot{}}
	live.mu.Lock()
	live.applyEpochStatusLocked(&V3AuthorityClusterStatus{Height: 12, HeadHash: "head12", StateRoot: "root12"})
	live.applyEpochStatusLocked(&V3AuthorityClusterStatus{Height: 7, HeadHash: "head7", StateRoot: "root7"})
	live.mu.Unlock()
	if live.state.EpochHeight != 12 || live.state.EpochHead != "head12" || live.state.StateRoot != "root12" {
		t.Fatalf("late status produced a mixed authority projection: %+v", live.state)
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
			live := &liveSwarm{state: &SwarmSnapshot{Tasks: map[string]*TaskRecord{"task": current}}}
			live.mu.Lock()
			live.applyTaskAnchorProjectionLocked("task", observed, &V3AuthorityClusterStatus{Height: 8, HeadHash: "epoch8", StateRoot: "root8"})
			live.mu.Unlock()
			if current.EpochHeight != 0 {
				t.Fatal("historical anchor annotated a changed task")
			}
			if live.state.EpochHeight != 8 {
				t.Fatal("valid global authority observation was lost")
			}
		})
	}
	live := &liveSwarm{state: &SwarmSnapshot{Tasks: map[string]*TaskRecord{"task": cloneTask(original)}}}
	live.mu.Lock()
	live.applyTaskAnchorProjectionLocked("task", observed, &V3AuthorityClusterStatus{Height: 8, HeadHash: "epoch8", StateRoot: "root8"})
	live.applyTaskAnchorProjectionLocked("task", observed, &V3AuthorityClusterStatus{Height: 6, HeadHash: "epoch6", StateRoot: "root6"})
	live.mu.Unlock()
	if live.state.Tasks["task"].EpochHeight != 8 || live.state.EpochHeight != 8 || live.state.EpochHead != "epoch8" || live.state.StateRoot != "root8" {
		t.Fatal("out-of-order anchor projection regressed task/global authority state")
	}
}
