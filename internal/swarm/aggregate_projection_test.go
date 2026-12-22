package swarm

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	statebackend "github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
)

func TestAggregateAttentionProjectionSurvivesActiveAndHistoricalRestart(t *testing.T) {
	for _, backend := range []string{StoreBackendLocal, StoreBackendSQLite} {
		t.Run(backend, func(t *testing.T) {
			t.Setenv(statebackend.EnvStoreBackend, backend)
			h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
			f := h.initSwarm("aggregate-coord", "aggregate", "private attention projection")
			event := AttentionEvent{ID: "owned", Timestamp: time.Now().UTC(), Kind: "pending_question", Pending: true, Questions: []model.AttentionQuestion{{Question: "owned question", SelectedOptionIDs: []string{"a"}}}}
			f.mgr.recordAttention(f.id, event)
			event.Questions[0].SelectedOptionIDs[0] = "input mutation"
			live := f.live()
			live.mu.Lock()
			if live.aggregate.Metadata().Attention != nil || len(live.aggregate.Attention()) != 1 {
				t.Fatal("live DTO retained canonical attention slice")
			}
			noErr(t, live.persistStateLocked(), "persist private attention")
			live.mu.Unlock()
			snapshot := f.state()
			if len(snapshot.Attention) != 1 || snapshot.Attention[0].Questions[0].SelectedOptionIDs[0] != "a" {
				t.Fatal("public snapshot lost private attention")
			}
			snapshot.Attention[0].Questions[0].SelectedOptionIDs[0] = "snapshot mutation"
			f = f.bind(h.reopen())
			if got := f.state().Attention; len(got) != 1 || !got[0].Pending || got[0].Questions[0].SelectedOptionIDs[0] != "a" {
				t.Fatalf("active restart attention=%+v", got)
			}
			finished, err := f.mgr.FinishSwarmWithOptions(h.ctx, f.id, f.coordConv, SwarmStatusCompleted, false)
			noErr(t, err, "finish private attention")
			if len(finished.Attention) != 1 || finished.Attention[0].Pending {
				t.Fatal("finish did not resolve owner attention")
			}
			f = f.bind(h.reopen())
			if got := f.state().Attention; len(got) != 1 || got[0].Pending || got[0].Questions[0].SelectedOptionIDs[0] != "a" {
				t.Fatalf("historical hydration attention=%+v", got)
			}
		})
	}
}

func TestAggregateTasksProjectionSurvivesRestart(t *testing.T) {
	for _, backend := range []string{StoreBackendLocal, StoreBackendSQLite} {
		t.Run(backend, func(t *testing.T) {
			t.Setenv(statebackend.EnvStoreBackend, backend)
			h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
			f := h.initSwarm("task-owner-coord", "aggregate", "private task projection", func(r *InitSwarmRequest) { r.AutoDispatch = boolPtr(false) })
			f.task("owned", "preserve this task", roTask)
			live := f.live()
			live.mu.Lock()
			if live.aggregate.Metadata().Tasks != nil || live.aggregate.Metadata().TaskOrder != nil || live.aggregate.TaskCount() != 1 {
				t.Fatal("live DTO retained canonical task records")
			}
			noErr(t, live.persistStateLocked(), "persist private tasks")
			live.mu.Unlock()
			snapshot := f.state()
			id := snapshot.Tasks["owned"].TaskID
			snapshot.Tasks["owned"].Purpose = "caller mutation"
			snapshot.TaskOrder[0] = "caller mutation"
			if f.state().Tasks["owned"].Purpose != "preserve this task" {
				t.Fatal("snapshot leaked task ownership")
			}
			f = f.bind(h.reopen())
			if got := f.state(); got.Tasks["owned"].TaskID != id || got.TaskOrder[0] != "owned" {
				t.Fatalf("restart lost private task projection: %+v", got.Tasks)
			}
			live = f.live()
			live.mu.RLock()
			defer live.mu.RUnlock()
			if live.aggregate.Metadata().Tasks != nil || live.aggregate.Metadata().TaskOrder != nil {
				t.Fatal("hydration retained duplicate task owner")
			}
		})
	}
}
