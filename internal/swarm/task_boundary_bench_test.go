package swarm

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
)

// BenchmarkTaskBoundary isolates the four public task operations. Every sample
// uses a fresh one-task SQLite swarm; manager setup, prerequisite operations and
// shutdown run with the timer stopped. Only the fake language server is used.
// Run with -benchtime=20x -count=3 for a bounded before/after comparison.
func BenchmarkTaskBoundary(b *testing.B) {
	b.Setenv(EnvStoreBackend, StoreBackendSQLite)
	b.Setenv(EnvSQLiteLayout, SQLiteLayoutPerSwarm)
	b.Setenv(EnvGoalStore, GoalStoreDefault)
	b.Setenv(EnvCongestionPickerPath, "")
	for phase, name := range []string{"Claim", "Report", "Review", "Resolve"} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			b.StopTimer()
			root := b.TempDir()
			content := strings.Repeat("verified task output\n", 64)
			for i := 0; i < b.N; i++ {
				dir, err := os.MkdirTemp(root, "sample-")
				if err != nil {
					b.Fatal(err)
				}
				fake := newFakeSwarmLS()
				mgr, err := NewManager(fake, dir, dir, nil)
				if err != nil {
					b.Fatal(err)
				}
				mgr.SetTimingForTests(time.Hour, time.Hour)
				const coordinator = "bench-coordinator"
				autoDispatch := false
				snap, err := mgr.InitSwarm(context.Background(), InitSwarmRequest{
					Title: "Task boundary benchmark", GoalPurpose: "Measure public task operations",
					CoordinatorConvID: coordinator, AutoSettle: false, AutoDispatch: &autoDispatch, DefaultWitnessCount: 1,
				})
				if err != nil {
					mgr.Close()
					b.Fatal(err)
				}
				spawn := func(name, role string) *MemberRecord {
					member, spawnErr := mgr.SpawnMember(context.Background(), SpawnMemberRequest{
						SwarmID: snap.SwarmID, CallerConvID: coordinator, Name: name, Role: role, Brief: name, StartParked: true,
					})
					if spawnErr != nil {
						mgr.Close()
						b.Fatal(spawnErr)
					}
					return member
				}
				worker, witness := spawn("worker", RoleWorker), spawn("witness", RoleVerifier)
				if _, err = mgr.CreateTask(CreateTaskRequest{
					SwarmID: snap.SwarmID, CallerConvID: coordinator, Name: "task", Purpose: "Produce a verified artifact",
					AcceptanceCriteria: "Artifact contains the requested output", Witnesses: []string{witness.Name},
				}); err != nil {
					mgr.Close()
					b.Fatal(err)
				}
				step := func(index int) error {
					var stepErr error
					switch index {
					case 0:
						_, stepErr = mgr.ClaimTask(ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coordinator, TaskName: "task", Assignee: worker.Name, Witnesses: []string{witness.Name}})
					case 1:
						_, stepErr = mgr.ReportWork(ReportWorkRequest{SwarmID: snap.SwarmID, CallerConvID: worker.ConversationID, TaskName: "task", Content: content, Summary: "Completed output"})
					case 2:
						_, stepErr = mgr.WitnessReview(WitnessReviewRequest{SwarmID: snap.SwarmID, CallerConvID: witness.ConversationID, TaskName: "task", Assessment: "Verified output"})
					case 3:
						_, stepErr = mgr.ResolveTask(ResolveTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coordinator, TaskName: "task", Outcome: "accept", Reason: "Independent review passed"})
					}
					return stepErr
				}
				for prerequisite := 0; prerequisite < phase; prerequisite++ {
					if err := step(prerequisite); err != nil {
						mgr.Close()
						b.Fatal(err)
					}
				}
				b.StartTimer()
				err = step(phase)
				b.StopTimer()
				mgr.Close()
				if err != nil {
					b.Fatal(err)
				}
				if err := os.RemoveAll(dir); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
