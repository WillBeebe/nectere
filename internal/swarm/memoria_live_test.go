package swarm

import (
	"fmt"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
)

func TestMemoriaAcrossCompletedSwarms(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "forecast")
	h := newTestHarness(t)
	start := func(id string) *swarmFixture {
		f := h.initSwarm("coord-"+id, "Duration cohort "+id, "Measure a local task", func(r *InitSwarmRequest) { r.AutoDispatch = boolPtr(false) })
		spawnParked(f, "worker", RoleWorker, "pro-next")
		spawnParked(f, "reviewer", RoleVerifier, "opus-high")
		return f
	}
	task := func(f *swarmFixture, name string) map[string]string {
		f.task(name, "Inspect a measurement", func(r *CreateTaskRequest) { r.ReadOnly = true })
		f.claim(name, "worker")
		entries, _, err := h.mgr.ReadBoard(f.id, f.coordConv, 0, "", name, "", 100)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			if entry.Action == "task_claimed" {
				return entry.Meta
			}
		}
		t.Fatal("missing claim")
		return nil
	}
	first := start("first")
	for i := range 12 {
		name := fmt.Sprintf("check%d", i)
		if meta := task(first, name); meta["duration_memoria_pin"] != "" {
			t.Fatal("cold root learned from itself")
		}
		first.complete(name, "worker", "reviewer", "checked the measurement")
	}
	overlap := start("overlap")
	snap := first.finish(SwarmStatusCompleted, false)
	if events := MemoriaEvents(snap); len(events) != 12 {
		t.Fatalf("accepted events = %d", len(events))
	}
	if meta := task(overlap, "later"); meta["duration_memoria_pin"] != "" {
		t.Fatal("a root gained evidence after its pin")
	}
	second := start("second")
	got := task(second, "work")
	if got["duration_memoria_total_n"] != "12" || got["duration_memoria_context_n"] != "12" ||
		got["duration_memoria_pin"] == "" || got["duration_p_under_60s"] == "" {
		t.Fatalf("missing first root's forecast: %v", got)
	}
	h.mgr.rememberCompleted(snap)
	current, err := memoria.Current(h.mgr.memory.dir, got["duration_memoria_room"])
	if err != nil || current != got["duration_memoria_pin"] {
		t.Fatalf("duplicate moved pin %v", err)
	}
}

func TestMemoriaAdvisoryScope(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "off")
	if newSwarmMemory(t.TempDir()) != nil {
		t.Fatal("opt-out ignored")
	}
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "assist")
	h := newTestHarness(t)
	rows := make([]memoria.Event, 24)
	for i := range rows {
		rows[i] = memoria.Event{A: 0, B: 0, Outcome: 2}
	}
	if err := h.mgr.memory.store.Learn("earlier", rows); err != nil {
		t.Fatal(err)
	}
	f := h.initSwarm("coord-p", "Inspect timings", "Check an outcome")
	live, err := h.mgr.getLiveShallow(f.id)
	if err != nil {
		t.Fatal(err)
	}
	live.mu.RLock()
	defer live.mu.RUnlock()
	for _, tc := range []struct {
		task        TaskRecord
		prior, want int
	}{
		{TaskRecord{ReadOnly: true}, 0, 1},
		{TaskRecord{ReadOnly: true}, 2, 2},
		{TaskRecord{}, 0, 0},
		{TaskRecord{ReadOnly: true, Generation: 1}, 0, 0},
	} {
		if got := h.mgr.durationPriorLocked(live, &tc.task, tc.prior); got != tc.want {
			t.Fatalf("adjusted prior=%d, want %d", got, tc.want)
		}
	}
	h.mgr.memory.assist = false
	if h.mgr.durationPriorLocked(live, &TaskRecord{ReadOnly: true}, 0) != 0 {
		t.Fatal("forecast changed routing")
	}
}

func TestMemoriaBootFromCompletedHistory(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "off")
	h := newTestHarness(t)
	first := h.initSwarm("legacy-coord", "Past work", "Measure completed work", func(r *InitSwarmRequest) { r.AutoDispatch = boolPtr(false) })
	spawnParked(first, "worker", RoleWorker, "pro-next")
	spawnParked(first, "reviewer", RoleVerifier, "opus-high")
	for i := range 12 {
		name := fmt.Sprintf("work%d", i)
		first.task(name, "Review the work", roTask)
		first.claim(name, "worker")
		first.complete(name, "worker", "reviewer", "reviewed")
	}
	first.finish(SwarmStatusCompleted, false)
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "forecast")
	for i := range 2 {
		m := h.reopen()
		p, err := m.memory.store.Pin(fmt.Sprintf("new-root-%d", i))
		if err != nil {
			t.Fatal(err)
		}
		if got := p.Forecast(0, 0); got.Samples != 12 || got.Evidence != 12 {
			t.Fatalf("restart %d: %+v", i, got)
		}
	}
}

func TestMemoriaExcludeNonLive(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "forecast")
	h := newTestHarness(t)
	e := make([]memoria.Event, 12)
	if err := h.mgr.memory.store.Learn("prior", e); err != nil {
		t.Fatal(err)
	}
	f := h.initSwarm("synthetic-coord", "[stress] Example", "Observe stress traffic")
	live, err := h.mgr.getLiveShallow(f.id)
	if err != nil {
		t.Fatal(err)
	}
	live.mu.RLock()
	defer live.mu.RUnlock()
	if live.taskMemory != nil {
		t.Fatal("stress traffic received a live model")
	}
}
