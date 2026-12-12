package swarm

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/model"
	statebackend "github.com/WillBeebe/nectere/internal/swarm/state/backend"
)

func TestAggregateAttentionProjectionSurvivesActiveAndHistoricalRestart(t *testing.T) {
	for _, backend := range []string{StoreBackendLocal, StoreBackendSQLite} {
		t.Run(backend, func(t *testing.T) {
			t.Setenv(statebackend.EnvStoreBackend, backend)
			h := newTestHarness(t, withStoppedWatchdog(), withStoppedWaker())
			f := h.initSwarm("aggregate-coord", "aggregate", "private attention projection")
			event := AttentionEvent{ID: "owned", Timestamp: time.Now().UTC(), Kind: "pending_question", Pending: true, Questions: []model.AttentionQuestion{{Question: "owned question", SelectedOptionIDs: []string{"a"}}}}
			f.mgr.recordAttention(f.id, event)
			event.Questions[0].SelectedOptionIDs[0] = "input mutation"
			live := f.live()
			live.mu.Lock()
			if live.state.Attention != nil || len(live.aggregate.Attention()) != 1 {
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
