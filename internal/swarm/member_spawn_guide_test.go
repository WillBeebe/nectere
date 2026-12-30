package swarm

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

// Public guide IDs are synthetic catalog labels. Each provider still receives
// its actual model enum, never the guide's identifier.
func TestSpawnModelGuideAuto(t *testing.T) {
	tests := []struct {
		name, role, brief, want string
		models                  []lsclient.ModelInfo
	}{
		{"implementation", RoleWorker, "Update all the fixtures", "gpt-6-test-terra", []lsclient.ModelInfo{
			mkInfo("regular", "gpt-6.1-terra-high", 90),
			mkInfo("implementation-specialist", "gpt-6-test-terra", 75),
			mkInfo("architecture", "gpt-6.3-astra", 100),
		}},
		{"catalog effort", RoleWorker, "Refresh imports", "gemini-4-test-low", []lsclient.ModelInfo{
			mkInfo("Gemini Flash Next", "MODEL_GEMINI_FLASH_NEXT", 95),
			mkInfo("implementation-specialist", "gemini-4-test-medium", 95),
			mkInfo("implementation-specialist", "gemini-4-test-low", 75),
		}},
		{"design", RoleWorker, "Design the storage architecture", "gpt-6.3-astra", []lsclient.ModelInfo{
			mkInfo("implementation-specialist", "gpt-6-test-terra", 100),
			mkInfo("architecture", "gpt-6.3-astra", 90),
		}},
		{"witness", RoleVerifier, "Check the result", "claude-opus-test", []lsclient.ModelInfo{
			mkInfo("regular", "claude-opus-4-6", 100),
			mkInfo("review-specialist", "claude-opus-test", 80),
		}},
		{"deny writable fallback", RoleWorker, "Review the code and apply edits", "claude-sonnet-4-5", []lsclient.ModelInfo{
			mkInfo("review-specialist", "claude-sonnet-test", 100),
			mkInfo("regular", "claude-sonnet-4-5", 75),
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newCascadeHarness(t)
			h.ls.setModels(tt.models)
			f := h.initSwarm("conv-guide", "Model selection", "Route an assignment")
			member := spawnParked(f, "candidate", tt.role, "auto", func(r *SpawnMemberRequest) {
				r.Brief = tt.brief
			})
			if member.ModelEnum != tt.want || member.ExplicitModelPin {
				t.Fatalf("got %q (pinned %t), want automatic %q", member.ModelEnum, member.ExplicitModelPin, tt.want)
			}
		})
	}
}

func TestSpawnModelGuideHostRanks(t *testing.T) {
	for _, test := range []struct {
		effort string
		rank   int
	}{{"Low", 2}, {"Medium", 3}, {"High", 3}, {"XHigh", 4}} {
		label := "Gemini 4 Implementation Specialist (" + test.effort + ")"
		enum := "gemini-4-test-" + strings.ToLower(test.effort)
		if rank := InferModelCostRank(label, enum, ""); rank != test.rank {
			t.Errorf("rank for %s = %d, want %d", label, rank, test.rank)
		}
	}
}

func TestSpawnModelGuideKeepsCodexEffort(t *testing.T) {
	h := newCascadeHarness(t)
	model := mkInfo("implementation-specialist", "gpt-6-test-terra", 75)
	model.SupportedReasoningEfforts = []string{"low", "medium", "high"}
	h.ls.setModels([]lsclient.ModelInfo{mkInfo("ordinary", "gpt-6.1-terra", 95), model})
	f := h.initSwarm("conv-guide", "Codex effort", "Check the selected effort")
	got := spawnParked(f, "fixture", RoleWorker, "auto:standard")
	if got.ModelEnum != model.ModelEnum+":medium" || got.ModelRequested != model.ModelEnum {
		t.Fatalf("selected enum %q, requested alias %q", got.ModelEnum, got.ModelRequested)
	}
}

func TestSpawnModelGuideUsesAssignmentScope(t *testing.T) {
	for _, tt := range []struct {
		name, brief, purpose string
		allow                bool
	}{
		{"research", "Review the changes", "Locate all runtime dependencies", false},
		{"review", "Work on the next assignment", "Review the patch", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor())
			f := h.initSwarm("conv-scope", "Scope", "Use exact task facts", func(req *InitSwarmRequest) { req.AutoDispatch = boolPtr(false) })
			f.spawn("witness", RoleVerifier, "", parked)
			worker := spawnParked(f, "reader", RoleWorker, "auto", func(req *SpawnMemberRequest) { req.Brief = tt.brief })
			task := f.task("work", tt.purpose, roTask)
			ls := f.live()
			ls.mu.RLock()
			selected := ls.spawnModelGuideLocked(SpawnMemberRequest{TaskName: task.Name, Brief: tt.brief}, RoleWorker, QuotaClassWorker, "", task.CostTier, task.ReadOnly, 0)
			ls.mu.RUnlock()
			proposed := &MemberRecord{Role: RoleWorker, ModelEnum: "review-specialist"}
			claim := guideForTask(proposed, task)
			if claim.Allowed != tt.allow || selected.work != claim.Work {
				t.Fatalf("claim=%+v spawn=%+v", claim, selected.work)
			}
			f.claim(task.Name, worker.Name, func(req *ClaimTaskRequest) { req.SuppressWake = true })
			switched, err := h.mgr.SwitchModel(h.ctx, f.id, f.coordConv, worker.Name, proposed.ModelEnum)
			if tt.allow {
				noErr(t, err, "switch while reviewing")
				if switched.ModelEnum != proposed.ModelEnum {
					t.Fatal("did not update model")
				}
			} else if err == nil || !strings.Contains(err.Error(), "model guide") {
				t.Fatalf("research switch should fail on the assignment despite review brief: %v", err)
			}
		})
	}
}

func TestSpawnModelGuideRetainsGuards(t *testing.T) {
	h := newCascadeHarness(t)
	baseline := mkInfo("ordinary", "gpt-6.1-terra", 95)
	choice := mkInfo("architecture", "gpt-6.3-astra", 80)
	for _, tc := range []string{"disabled", "depleted", "pin", "cap", "standard", "family", "avoid", "neutral"} {
		t.Run(tc, func(t *testing.T) {
			guide := spawnModelGuide{work: modelGuideWork(RoleWorker, "", false, "Design the architecture")}
			req := CascadeRequest{Role: RoleWorker, Requested: "auto:standard", IsAuto: true}
			candidate := choice
			switch tc {
			case "disabled":
				candidate.Disabled = true
			case "depleted":
				candidate.QuotaPct = 0
			case "pin":
				req.IsAuto, req.StrictPin, req.Requested = false, true, baseline.ModelEnum
			case "cap":
				guide.maxRank = 2
			case "standard":
				guide.work.Tier = CostTierStandard
			case "family":
				guide.family = "google"
			case "avoid":
				req.AvoidCheckpoints = []string{candidate.ModelEnum}
			case "neutral":
				guide.work = modelGuideWork(RoleWorker, CostTierComplex, false)
			}
			models := []lsclient.ModelInfo{baseline, candidate}
			got, err := h.mgr.resolveSpawnCascade(models, req, guide, true)
			noErr(t, err, "resolveSpawnCascade")
			if got.Resolved.Enum != baseline.ModelEnum {
				t.Fatalf("%s: guide overrode baseline, got %q", tc, got.Resolved.Enum)
			}
		})
	}
}

func TestSpawnModelGuidePreferNeutralToNegative(t *testing.T) {
	h := newCascadeHarness(t)
	models := []lsclient.ModelInfo{
		mkInfo("architecture", "gpt-6.3-astra", 90),
		mkInfo("ordinary", "gpt-6.1-terra", 80),
	}
	// Model selection has already supplied a default; this isn't a user pin.
	req := CascadeRequest{Role: RoleWorker, Requested: models[0].ModelEnum, AllowSpillover: true}
	initial, err := ResolveModelWithCascadeFromModels(models, req)
	noErr(t, err, "resolve baseline")
	if initial.Resolved.Enum != models[0].ModelEnum {
		t.Fatalf("bad test baseline %q", initial.Resolved.Enum)
	}
	guide := spawnModelGuide{work: modelGuideWork(RoleWorker, CostTierStandard, false)}
	got, err := h.mgr.resolveSpawnCascade(models, req, guide, true)
	noErr(t, err, "resolve neutral")
	if got.Resolved.Enum != models[1].ModelEnum {
		t.Fatalf("routine implementation kept discouraged model %q", got.Resolved.Enum)
	}
	guide.work = modelGuideWork(RoleVerifier, CostTierCritical, true)
	models[1] = mkInfo("review-specialist", "gpt-6-test-terra", 80)
	got, err = h.mgr.resolveSpawnCascade(models, req, guide, true)
	noErr(t, err, "resolve critical")
	if got.Resolved.Enum != models[0].ModelEnum {
		t.Fatalf("review preference defeated critical floor: %q", got.Resolved.Enum)
	}
}

func TestSpawnModelGuideNoAllowedFallback(t *testing.T) {
	h := newCascadeHarness(t)
	h.ls.setModels([]lsclient.ModelInfo{mkInfo("review-specialist", "claude-opus-test", 100)})
	f := h.initSwarm("conv-guide", "Restricted catalog", "No writable models")
	_, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, Name: "blocked", Role: RoleWorker, Model: "auto", Brief: "Edit code", StartParked: true,
	})
	if err == nil || !strings.Contains(err.Error(), "model guide") {
		t.Fatalf("restricted catalog escaped via host fallback: %v", err)
	}
	// A blocked write should not disable the same catalog for review.
	v := spawnParked(f, "reviewer", RoleVerifier, "auto")
	if v.ModelEnum != "claude-opus-test" {
		t.Fatalf("catalog lost valid reviewer: %q", v.ModelEnum)
	}
}

func TestSpawnModelGuideRejectsWritablePinAndSwitch(t *testing.T) {
	h := newCascadeHarness(t)
	f := h.initSwarm("conv-guide", "Pin guard", "Keep writes off review models")
	const denied = "review-specialist"
	_, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, Name: "blocked", Role: RoleWorker,
		Brief: "Review and edit", Model: denied, StrictModelPin: true, StartParked: true,
	})
	if err == nil || !strings.Contains(err.Error(), "model guide") {
		t.Fatalf("writable spawn accepted restricted model or returned wrong error: %v", err)
	}
	member := spawnParked(f, "writer", RoleWorker, "flash")
	_, err = h.mgr.SwitchModel(h.ctx, f.id, f.coordConv, member.Name, denied)
	if err == nil || !strings.Contains(err.Error(), "model guide") {
		t.Fatalf("writable switch accepted restricted model or returned wrong error: %v", err)
	}
	h.ls.mu.Lock()
	resolved := slices.Contains(h.ls.resolveModelCalls, denied)
	h.ls.mu.Unlock()
	if resolved {
		t.Fatal("a known rejected pin reached host model resolution")
	}
	task := f.task("edit", "Apply the change", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/main.go"} })
	ls := f.live()
	ls.mu.Lock()
	defer ls.mu.Unlock()
	if ls.aggregate.Member(member.Name).ModelEnum != member.ModelEnum || ls.aggregate.Member("blocked") != nil {
		t.Fatal("rejection changed enrollment")
	}
	if h.mgr.dynamicModel.targetPassesCommitGuardsLocked(ls, task, member, TaperRungDecision{Enum: denied, CostRank: 2}) {
		t.Fatal("taper accepted restricted model for writable work")
	}
}

func TestSpawnModelGuideBlocks1PWorkerTo3PHijackAndAllows3PVerifierChoice(t *testing.T) {
	h := newCascadeHarness(t)
	now := time.Date(2026, 12, 23, 15, 0, 0, 0, time.UTC)
	reset := now.Add(6 * time.Hour).Format(time.RFC3339)

	// 1. An unpinned 1P Google worker on a "design" task must stay on 1P Google
	// and never be silently hijacked onto 3P OpenAI (e.g. gpt-6.3-astra) solely
	// because a 3P model guide scored higher.
	workerModels := []lsclient.ModelInfo{
		{Label: "Gemini Flash", ModelEnum: "flash", BucketID: "g-flash", QuotaKnown: true, QuotaPct: 90, ResetTime: reset},
		{Label: "Gemini Pro Next", ModelEnum: "pro-next", BucketID: "g-pro", QuotaKnown: true, QuotaPct: 85, ResetTime: reset},
		{Label: "architecture", ModelEnum: "gpt-6.3-astra", BucketID: "3p-wtu-daily", QuotaKnown: true, QuotaPct: 95, ResetTime: reset},
	}
	workerGuide := spawnModelGuide{work: modelGuideWork(RoleWorker, CostTierCritical, false, "Design the storage architecture")}
	workerReq := CascadeRequest{Role: RoleWorker, QuotaClass: QuotaClassWorker, Requested: "pro-next", IsAuto: true, CostTier: CostTierCritical, Now: now}
	gotWorker, err := h.mgr.resolveSpawnCascade(workerModels, workerReq, workerGuide, true)
	noErr(t, err, "resolveSpawnCascade worker")
	if Is3PQuotaFamily(gotWorker.Family) || gotWorker.Resolved.Enum == "gpt-6.3-astra" {
		t.Fatalf("1P Google worker was hijacked onto 3P model: %+v", gotWorker)
	}

	// 2. A requested 3P verifier model stays when the guide rates nothing
	// permitted above it: gpt-6.3-astra ties on score and exceeds the tier.
	verGuide := spawnModelGuide{work: modelGuideWork(RoleVerifier, CostTierComplex, true, "Review deliverable")}
	verReq := CascadeRequest{
		Role:                     RoleVerifier,
		QuotaClass:               QuotaClassVerifier,
		Requested:                "claude-opus-4-6",
		IsAuto:                   true,
		RequireStrictCrossFamily: true,
		CostTier:                 CostTierComplex,
		Now:                      now,
	}
	gotVer, err := h.mgr.resolveSpawnCascade([]lsclient.ModelInfo{
		{Label: "regular", ModelEnum: "claude-opus-4-6", BucketID: "3p-wtu-daily", QuotaKnown: true, QuotaPct: 95, ResetTime: reset},
		{Label: "review-specialist", ModelEnum: "gpt-6.3-astra", BucketID: "3p-wtu-daily", QuotaKnown: true, QuotaPct: 95, ResetTime: reset},
	}, verReq, verGuide, true)
	noErr(t, err, "resolveSpawnCascade requested verifier")
	if gotVer.Resolved.Enum != "claude-opus-4-6" {
		t.Fatalf("requested verifier model was replaced without a better guide score: %+v", gotVer)
	}

	// 3. Under RequireStrictCrossFamily a 3P verifier can still move to a
	// higher-scoring 3P family (OpenAI over Anthropic), staying cross-family
	// vs 1P Google. This enum has no guide of its own, so the label's applies.
	gotVer, err = h.mgr.resolveSpawnCascade([]lsclient.ModelInfo{
		{Label: "regular", ModelEnum: "claude-opus-4-6", BucketID: "3p-wtu-daily", QuotaKnown: true, QuotaPct: 95, ResetTime: reset},
		{Label: "review-specialist", ModelEnum: "gpt-6.3-terra", BucketID: "3p-wtu-daily", QuotaKnown: true, QuotaPct: 95, ResetTime: reset},
	}, verReq, verGuide, true)
	noErr(t, err, "resolveSpawnCascade upgraded verifier")
	if gotVer.Resolved.Enum != "gpt-6.3-terra" || gotVer.TelemetryReason != "model_guide" {
		t.Fatalf("expected the guide to upgrade to the higher-scoring 3P OpenAI reviewer, got %+v", gotVer)
	}
}
