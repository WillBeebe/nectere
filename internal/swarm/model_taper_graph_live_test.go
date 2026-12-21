package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
)

func TestLiveTaperGraphFrontierAndRework(t *testing.T) {
	key := taperTaskKey{swarmID: "graph", taskName: "join"}
	join := &TaskRecord{Name: key.taskName, Generation: 7}
	tasks := map[string]*TaskRecord{join.Name: join}
	for i := 1; i <= 25; i++ {
		name := fmt.Sprintf("dep-%02d", i)
		join.PendingDeps = append(join.PendingDeps, PendingTaskDep{TaskName: name})
		tasks[name] = &TaskRecord{Name: name}
	}
	// The last eligible branch has the most unseen upstream evidence.
	// A second rework just outside the frontier must never affect the taper.
	wantSeen := []string{"a", "b", "c", "d", "e", "f"}
	last := tasks["dep-24"]
	last.CodeReworkCount = 1
	for _, name := range wantSeen {
		tasks[name] = &TaskRecord{Name: name}
		last.PendingDeps = append(last.PendingDeps, PendingTaskDep{TaskName: name})
	}
	tasks["dep-25"].CodeReworkCount = 1
	ls := liveFromSnapshotForTest(&liveSwarm{}, &SwarmSnapshot{Tasks: tasks})
	branches := taperBranches(ls, key, join.Generation)
	if len(branches) != 24 {
		t.Fatalf("frontier size=%d, want 24", len(branches))
	}
	for i, branch := range branches {
		if want := join.PendingDeps[i].TaskName; branch.Name != want {
			t.Fatalf("branch %d=%q, want %q", i+1, branch.Name, want)
		}
	}
	if !branches[23].Reworked || !slices.Equal(branches[23].Neighbors, wantSeen) {
		t.Fatalf("missing rework or neighbors at the frontier: %+v", branches[23])
	}

	trial := &taperTrialState{Generation: join.Generation}
	c := &dynamicModelController{trials: map[taperTaskKey]*taperTrialState{key: trial}}
	check := func(wantRework bool) {
		t.Helper()
		rework, err := c.exploreTaperDependencies(t.Context(), ls, key, join.Generation)
		if err != nil || rework != wantRework {
			t.Fatalf("rework=%t, want %t, err=%v", rework, wantRework, err)
		}
		var wantReworked []string
		if wantRework {
			wantReworked = []string{last.Name}
		}
		m := trial.GraphMemory
		if !slices.Equal(m.Seen, wantSeen) || !slices.Equal(m.Reworked, wantReworked) {
			t.Fatalf("memory=%+v, want seen=%v reworked=%v", m, wantSeen, wantReworked)
		}
	}
	check(true)
	check(true) // Already seen neighbors must not erase confirmed rework.
	ls.mu.Lock()
	mutateTaskForTest(ls, last.Name, func(task *TaskRecord) { task.CodeReworkCount = 0 })
	ls.mu.Unlock()
	check(false)
}

func TestLiveTaperGraphSkipsStaleOrCanceledRead(t *testing.T) {
	key := taperTaskKey{swarmID: "graph", taskName: "join"}
	ls := liveFromSnapshotForTest(&liveSwarm{}, &SwarmSnapshot{Tasks: map[string]*TaskRecord{
		"join": {Name: "join", Generation: 7, PendingDeps: []PendingTaskDep{{TaskName: "up"}}},
		"up":   {Name: "up", CodeReworkCount: 1, PendingDeps: []PendingTaskDep{{TaskName: "new"}}},
		"new":  {Name: "new"},
	}})
	for _, tc := range []struct {
		name          string
		gen, trialGen uint64
		wantErr       error
	}{
		{"task advanced", 6, 6, nil},
		{"trial advanced", 7, 8, nil},
		{"canceled", 7, 7, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trial := &taperTrialState{
				Generation:  tc.trialGen,
				GraphMemory: cogitamus.Memory{Seen: []string{"prior"}, Reworked: []string{"old"}},
			}
			c := &dynamicModelController{trials: map[taperTaskKey]*taperTrialState{key: trial}}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.wantErr == context.Canceled {
				cancel()
			}
			rework, err := c.exploreTaperDependencies(ctx, ls, key, tc.gen)
			if rework || !errors.Is(err, tc.wantErr) {
				t.Fatalf("rework=%t err=%v, want false and %v", rework, err, tc.wantErr)
			}
			m := trial.GraphMemory
			if !slices.Equal(m.Seen, []string{"prior"}) || !slices.Equal(m.Reworked, []string{"old"}) {
				t.Fatalf("discarded read changed memory: %+v", m)
			}
		})
	}
}
