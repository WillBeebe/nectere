package swarm

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

// A report's preflight lock and contribution lock are separated. Model a
// re-claim in that gap by giving the bridge the old observed generation.
func TestStageContributionRejectsPreflightGenerationChangeBeforeWriting(t *testing.T) {
	dir := t.TempDir()
	arts, err := OpenArtifactStore(filepath.Join(dir, "artifacts"))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	prior := now.Add(-time.Minute)
	rec := &TaskRecord{Name: "task", TaskID: "task-id", Generation: 2, ProtocolID: "protocol", ProtocolHead: "claim-head", Status: TaskStatusActive, Assignee: "worker", Outputs: []string{"output", "secondary"}, Lease: &nex.TaskLease{Generation: 2, ProtocolID: "protocol"}, UpdatedAt: prior}
	mem := &MemberRecord{Name: "worker", Role: RoleWorker, LastActiveAt: prior}
	ls := liveFromSnapshotForTest(&liveSwarm{dir: dir, swarmID: "swarm", artifacts: arts, boardLoaded: true}, &SwarmSnapshot{SwarmID: "swarm", Status: SwarmStatusActive, Tasks: map[string]*TaskRecord{"task": rec}, Members: map[string]*MemberRecord{"worker": mem}, UpdatedAt: prior})

	mgr := &Manager{lineageClockNow: func() time.Time { return now }}
	req := ReportWorkRequest{TaskName: "task", Slot: "secondary", Content: "late output", MediaType: "text/markdown"}
	beforeTask, beforeMember := cloneTask(rec), cloneMember(mem)
	if _, err := mgr.stageContributionSubSlot(ls, "worker", "task", "secondary", req, 1, localReceipt{}); err == nil || !strings.Contains(err.Error(), "generation mismatch: expected=1 live=2") {
		t.Fatalf("stale preflight generation accepted: %v", err)
	}
	files, err := os.ReadDir(filepath.Join(dir, "artifacts"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 0 || !reflect.DeepEqual(ls.aggregate.Task("task"), beforeTask) || !reflect.DeepEqual(ls.aggregate.Member("worker"), beforeMember) || ls.aggregate.BoardSeq() != 0 || len(ls.boardCache) != 0 || ls.aggregate.TaskOperationCount() != 0 || ls.dirty.Load() || !ls.aggregate.UpdatedAt().Equal(prior) {
		t.Fatal("rejected stale contribution wrote artifacts, task/member/board state, or left an operation reservation")
	}
	got, err := mgr.stageContributionSubSlot(ls, "worker", "task", "secondary", req, 2, localReceipt{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != TaskStatusActive || got.Generation != 2 || got.Artifacts["secondary"].Digest == "" || got.ReportHash != "" || got.ReportedAt != nil || ls.aggregate.BoardSeq() != 1 || !ls.aggregate.Member("worker").LastActiveAt.Equal(now) || ls.aggregate.TaskOperationCount() != 0 {
		t.Fatalf("same-generation contribution did not remain staged: %+v", got)
	}
	stored, err := arts.GetVerified(got.Artifacts["secondary"])
	if err != nil || string(stored) != req.Content {
		t.Fatalf("staged artifact unavailable: %q %v", stored, err)
	}
}
