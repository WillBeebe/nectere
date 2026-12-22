package swarm

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestMemoriaAdaptiveTrial(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "adaptive-trial")
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
	t.Setenv("NECTERE_COGITAMUS_TAPER", "1")
	const easy = "Repair this Go snippet. Return the sum."
	const hard = "Repair this Go snippet. Parse the header and trim empty fields using strings.Split."
	models := []lsclient.ModelInfo{{ModelEnum: "gpt-test", IsDefault: true, SupportedReasoningEfforts: []string{"low", "medium", "high"}}}
	for _, tc := range []struct {
		assist                      bool
		purpose, seed, want, phrase string
	}{
		{true, hard, "[false,false,false,false]", "high", "counterexample"},
		{true, easy, "[false,false,false,false,false,false,false,false]", "low", "failure-prone"},
		{false, hard, "[false,false,false,false]", "medium", ""},
		{false, easy, "[false,false,false,false,false,false,false,false]", "medium", ""},
		{true, easy, "[true]", "high", "counterexample"},
	} {
		f := codexRecoveryFixture(t, models, func(r *InitSwarmRequest) {
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		worker := spawnTaperable(f, "worker", "auto:standard")
		spawnParked(f, "witness", RoleVerifier, "auto:standard")
		f.task("repair", tc.purpose, func(r *CreateTaskRequest) { r.ReadOnly = true; r.CostTier = "trivial" })
		live := f.live()
		store := f.mgr.memory.store
		noErr(t, store.Learn("prior", make([]memoria.Event, 48)))
		pin, err := store.Pin("later")
		noErr(t, err)
		noErr(t, os.WriteFile(filepath.Join(f.mgr.memory.dir, "repair-seed.json"), []byte(`{"guarded":[],"ordinary":`+tc.seed+"}"), 0600))
		func() {
			live.mu.Lock()
			defer live.mu.Unlock()
			_, err = store.Assign(memoryRoot(live), time.Now(), 48, tc.assist)
			noErr(t, err)
			live.taskMemory, live.memoryArm = pin, experience.ForecastArm
			if tc.assist {
				live.memoryArm = experience.AssistArm
			}
			_, wake, err := f.mgr.claimTaskLocked(live, RoleCoordinator, ClaimTaskRequest{SwarmID: f.id, TaskName: "repair", Assignee: worker.Name}, false, "", 0, false)
			noErr(t, err)
			if wake == nil || wake.modelEnum != "gpt-test:"+tc.want || !strings.Contains(wake.actionPrompt, tc.phrase) ||
				!tc.assist && (strings.Contains(wake.actionPrompt, "failure-prone") || strings.Contains(wake.actionPrompt, "counterexample")) {
				t.Fatalf("wrong adaptive decision %+v %+v", tc, wake)
			}
		}()
	}
}
