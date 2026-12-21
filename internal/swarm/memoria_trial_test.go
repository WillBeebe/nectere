package swarm

import (
	"fmt"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestMemoriaTrialCodexEffort(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "trial")
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
	models := []lsclient.ModelInfo{{ModelEnum: "gpt-test", IsDefault: true, SupportedReasoningEfforts: []string{"low", "medium", "high"}}}
	f := codexRecoveryFixture(t, models, func(r *InitSwarmRequest) {
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
	})
	m := f.mgr
	noErr(t, m.memory.store.Learn("verified", make([]memoria.Event, 24)))
	model, err := m.memory.store.Pin("future")
	noErr(t, err)
	m.refreshCodexRecoveryModels()
	live := f.live()
	live.mu.Lock()
	defer live.mu.Unlock()
	live.taskMemory = model
	task := TaskRecord{ReadOnly: true, CostTier: "trivial"}
	member := MemberRecord{Name: "analyst", Role: RoleWorker, ModelEnum: "gpt-test:medium"}
	for _, c := range []struct {
		arm    string
		pinned bool
		want   string
	}{
		{experience.ForecastArm, false, "gpt-test:medium"}, {experience.AssistArm, false, "gpt-test:low"}, {experience.AssistArm, true, "gpt-test:medium"},
	} {
		live.memoryArm = c.arm
		member.ExplicitModelPin = c.pinned
		meta := map[string]string{}
		got := m.memoryWakeModelLocked(live, &task, &member, member.ModelEnum, meta)
		if got != c.want || member.ModelEnum != "gpt-test:medium" || (meta["duration_effort_requested"] == "true") != (c.want != member.ModelEnum) {
			t.Fatalf("%+v: %s %v", c, got, meta)
		}
	}
	if memoryEffort(models, "gpt-test:medium", "standard", -1) != "gpt-test:medium" || memoryEffort(models, "gpt-test:high", "standard", 1) != "gpt-test:high" || memoryEffort(nil, "gpt-test:medium", "trivial", -1) != "gpt-test:medium" || memoryEffort(models, "gpt-test:medium", "standard", 1) != "gpt-test:high" {
		t.Fatal("ignored catalog or effort bounds")
	}
}

func TestMemoriaTrialCodexWakeAndReceipt(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "trial")
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
	models := []lsclient.ModelInfo{{ModelEnum: "gpt-test", IsDefault: true, SupportedReasoningEfforts: []string{"low", "medium", "high"}}}
	f := codexRecoveryFixture(t, models, func(r *InitSwarmRequest) {
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
	})
	worker := spawnTaperable(f, "worker", "auto:standard")
	spawnParked(f, "witness", RoleVerifier, "auto:standard")
	f.task("review", "Review a file", func(r *CreateTaskRequest) { r.ReadOnly = true; r.CostTier = "trivial" })
	live := f.live()
	noErr(t, f.mgr.memory.store.Learn("earlier", make([]memoria.Event, 24)))
	p, err := f.mgr.memory.store.Pin("trial")
	noErr(t, err)
	live.mu.Lock()
	defer live.mu.Unlock()
	live.taskMemory = p
	live.memoryArm = experience.AssistArm
	rec, wake, err := f.mgr.claimTaskLocked(live, RoleCoordinator, ClaimTaskRequest{SwarmID: f.id, TaskName: "review", Assignee: worker.Name}, false, "", 0, false)
	noErr(t, err)
	member := live.aggregate.Member(worker.Name)
	if wake == nil || wake.modelEnum != "gpt-test:low" || member.ModelEnum != "gpt-test:medium" {
		t.Fatalf("bad effort for member %q, wake %+v", member.ModelEnum, wake)
	}
	launched := cloneMember(member)
	launched.ModelEnum = wake.modelEnum
	if rec.ClaimModelSHA256 != claimModelSHA256(launched) || reportModelStable(rec, member, nil) {
		t.Fatal("claim lost first-turn effort or treated a mixed report as stable")
	}
}

func TestMemoriaTrialPairedStarts(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "trial")
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
	h, _, _ := newTaperTestHarness(t, nil)
	rows := make([]memoria.Event, 24)
	noErr(t, h.mgr.memory.store.Learn("previous", rows))
	for i := range 2 {
		f := h.initSwarm(fmt.Sprintf("review-coord-%d", i), "Review changes", "Verify the new logic", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
		})
		w := spawnTaperable(f, "analyst", "pro-next")
		spawnParked(f, "witness", RoleVerifier, "opus-high")
		f.task("review", "review the logic", roTask)
		f.claim("review", w.Name)
		f.complete("review", w.Name, "witness", "checked the logic")
		f.finish(SwarmStatusCompleted, false)
	}
	got, err := h.mgr.memory.store.Report(time.Now().Add(2 * time.Hour))
	noErr(t, err)
	a, b := got.Overall.Assist, got.Overall.Forecast
	if a.Assigned != 1 || b.Assigned != 1 || a.Completed != 1 || b.Completed != 1 || a.Lowered != 1 || b.Lowered != 0 || a.Evaluated != 1 || b.Evaluated != 1 || a.FirstPass != 1 || b.FirstPass != 1 || got.Overall.CappedSeconds == nil {
		t.Fatalf("arms: %+v, %+v", a, b)
	}
}

func TestMemoriaTrialChildPinAndPolicy(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "trial")
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
	h := newFastHarness(t)
	p := testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
	h.mgr.SetDynamicModelPolicy(p)
	f := h.initSwarm("nested-forecasts", "Parent", "Check inheritance", func(r *InitSwarmRequest) { r.AutoDispatch = boolPtr(false) })
	w := spawnParked(f, "worker", RoleWorker, "pro-next")
	f.task("work", "Check records", roTask)
	f.claim("work", w.Name)
	noErr(t, h.mgr.memory.store.Learn("intervening", make([]memoria.Event, 24)))
	child := h.initSwarm(w.ConversationID, "Child", "Check record")
	live, err := h.mgr.getLiveShallow(child.id)
	noErr(t, err)
	parent, err := h.mgr.getLiveShallow(f.id)
	noErr(t, err)
	if parent.memoryArm == "" || live.memoryArm != parent.memoryArm || live.taskMemory == nil || live.taskMemory.Forecast(0, 0).Samples != 0 {
		t.Fatalf("child arm=%q parent=%q", live.memoryArm, parent.memoryArm)
	}
	for i, mode := range []string{TaperModeOff, TaperModeShadow, TaperModeAB} {
		h.initSwarm(fmt.Sprintf("ineligible-%d", i), "Unrelated work", "Inspect scope", func(r *InitSwarmRequest) {
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.Mode = mode; p.TreatmentPct = 50; p.StartRoutingEnabled = true })
		})
	}
	r, err := h.mgr.memory.store.Report(time.Now())
	noErr(t, err)
	if r.Overall.Assist.Assigned+r.Overall.Forecast.Assigned != 1 {
		t.Fatal("ineligible roots or children enrolled")
	}
}

func TestMemoriaTrialRework(t *testing.T) {
	s := &SwarmSnapshot{Tasks: map[string]*TaskRecord{
		"manual":    {Generation: 3, InfraRetryCount: 1},
		"auto":      {Generation: 3, CodeReworkCount: 2},
		"infra":     {Generation: 2, InfraRetryCount: 1},
		"passed":    {Generation: 1, Status: TaskStatusAccepted},
		"unclaimed": {},
	}}
	o := trialOutcome(s)
	if o.Tasks != 4 || o.Reworked != 2 || o.Reworks != 3 || o.CodeReworks != 2 || o.InfraRetries != 2 || o.FirstPass != 1 {
		t.Fatalf("%+v", o)
	}
}

func TestMemoriaTrialDoesNotLowerWrites(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "trial")
	h := newTestHarness(t)
	rows := make([]memoria.Event, 48)
	for i := range 24 {
		rows[i].A = 1
	}
	noErr(t, h.mgr.memory.store.Learn("previous", rows))
	f := h.initSwarm("control-coord", "Review changes", "Observe forecasts")
	ls, err := h.mgr.getLiveShallow(f.id)
	noErr(t, err)
	ls.mu.Lock()
	defer ls.mu.Unlock()
	ls.memoryArm = experience.AssistArm
	for _, tc := range []struct {
		t           TaskRecord
		prior, want int
	}{
		{TaskRecord{}, 0, 0}, {TaskRecord{ReadOnly: true}, 0, -1}, {TaskRecord{ReadOnly: true}, 1, 1}, {TaskRecord{ReadOnly: true, Generation: 1}, 0, 0},
	} {
		if got := h.mgr.durationPriorLocked(ls, &tc.t, tc.prior); got != tc.want {
			t.Fatalf("prior=%d, want %d", got, tc.want)
		}
	}
}
