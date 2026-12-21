package swarm

import (
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"strings"
	"testing"
)

func TestMemoriaReworkTrial(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "rework-trial")
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
	models := []lsclient.ModelInfo{{ModelEnum: "gpt-test", IsDefault: true, SupportedReasoningEfforts: []string{"low", "medium", "high"}}}
	const hard = "Repair this Go snippet. Parse the header and trim empty fields using strings.Split."
	const easy = "Repair this Go snippet. Return the sum."
	for _, tc := range []struct {
		purpose, arm, model string
		check               bool
	}{
		{hard, experience.ForecastArm, "gpt-test:medium", false},
		{hard, experience.AssistArm, "gpt-test:high", true},
		{easy, experience.AssistArm, "gpt-test:medium", false},
	} {
		f := codexRecoveryFixture(t, models, func(r *InitSwarmRequest) {
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		worker := spawnTaperable(f, "worker", "auto:standard")
		spawnParked(f, "witness", RoleVerifier, "auto:standard")
		f.task("repair", tc.purpose, func(r *CreateTaskRequest) { r.ReadOnly = true; r.CostTier = "trivial" })
		noErr(t, f.mgr.memory.store.Learn("prior", make([]memoria.Event, 48)))
		pin, err := f.mgr.memory.store.Pin("later")
		noErr(t, err)
		live := f.live()
		func() {
			live.mu.Lock()
			defer live.mu.Unlock()
			live.taskMemory, live.memoryArm = pin, tc.arm
			rec, w, err := f.mgr.claimTaskLocked(live, RoleCoordinator, ClaimTaskRequest{SwarmID: f.id, TaskName: "repair", Assignee: worker.Name}, false, "", 0, false)
			noErr(t, err)
			if w == nil || w.modelEnum != tc.model || strings.Contains(w.actionPrompt, "counterexample") != tc.check {
				t.Fatalf("unexpected wake for %s: %+v", tc.arm, w)
			}
			member := live.aggregate.Member(worker.Name)
			for _, retry := range []TaskRecord{
				{Purpose: hard, Name: "repair", ReadOnly: true, CostTier: "trivial", Generation: rec.Generation},
				{Purpose: hard, Name: "repair", ReadOnly: false, CostTier: "trivial"},
				{Purpose: hard, Name: "other", ReadOnly: true, CostTier: "trivial"},
			} {
				meta := map[string]string{}
				if f.mgr.memoryWakeModelLocked(live, &retry, member, member.ModelEnum, meta) != member.ModelEnum || meta["rework_check"] != "" {
					t.Fatal("invalid rework intervention")
				}
			}
			if f.mgr.durationPriorLocked(live, &TaskRecord{ReadOnly: true}, 0) != 0 {
				t.Fatal("timing influenced rework trial")
			}
		}()
	}
}
