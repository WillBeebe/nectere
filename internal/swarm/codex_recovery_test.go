package swarm

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/harness"
	"github.com/WillBeebe/nectere/internal/lsclient"
)

type codexRecoveryHost struct{ *testFakeLS }

func (*codexRecoveryHost) DriverMeta() harness.Meta {
	return harness.Meta{Name: harness.HostCodex, Connected: true}
}

func (host *codexRecoveryHost) ResolveModel(ctx context.Context, query string) (lsclient.ResolvedModel, error) {
	models, err := host.GetModels(ctx)
	if err != nil {
		return lsclient.ResolvedModel{}, err
	}
	decision, err := resolveCodexCascade(models, CascadeRequest{Requested: query})
	return decision.Resolved, err
}

func codexRecoveryFixture(t *testing.T, models []lsclient.ModelInfo, opts ...func(*InitSwarmRequest)) *swarmFixture {
	t.Helper()
	ls := newTestFakeLS()
	ls.setModels(models)
	h := &testHarness{t: t, ctx: context.Background(), dir: t.TempDir(), ls: ls}
	h.mgr = h.initManager(&codexRecoveryHost{ls}, harnessConfig{poll: time.Hour, wake: time.Hour})
	h.mgr.watchdog.Stop()
	h.mgr.waker.Stop()
	return h.initSwarm("coordinator", "Codex recovery", "Verify model selection during recovery", append([]func(*InitSwarmRequest){func(req *InitSwarmRequest) {
		req.AutoEscalate, req.AutoDispatch = boolPtr(true), boolPtr(false)
	}}, opts...)...)
}

func recoverCodexIdle(f *swarmFixture, task *TaskRecord) *MemberRecord {
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, task.Assignee, func(member *MemberRecord) {
		member.State, member.WaitingExplicit = MemberStateWorking, false
	})
	member := ls.aggregate.Member(task.Assignee)
	ls.mu.Unlock()
	f.mgr.recoverStalledActiveTask(stalledActiveTask{
		swarmID: f.id, taskName: task.Name, generation: task.Generation, assignee: member.Name,
		assigneeConvID: member.ConversationID, assigneeModel: member.ModelEnum, assigneeLabel: member.ModelLabel,
	})
	return f.state().Members[member.Name]
}

func TestCodexCatalogUpdatesOnEnrollment(t *testing.T) {
	old := lsclient.ModelInfo{ModelEnum: "gpt-6.2-astra", IsDefault: true, SupportedReasoningEfforts: []string{"high"}}
	newer := lsclient.ModelInfo{ModelEnum: "gpt-6.3-astra", SupportedReasoningEfforts: []string{"high", "xhigh", "persistent"}}
	f := codexRecoveryFixture(t, []lsclient.ModelInfo{old})
	first := f.spawn("first", RoleWorker, "astra:high")
	f.ls.setModels([]lsclient.ModelInfo{old, newer})
	second := f.spawn("second", RoleWorker, "astra:persistent")
	automatic := f.spawn("automatic", RoleWorker, "auto:critical")
	f.task("work", "use the new effort")
	f.claim("work", second.Name)
	state := f.state()
	if got := state.Members[first.Name]; got.ModelEnum != "gpt-6.2-astra:high" || !got.ExplicitModelPin {
		t.Fatalf("existing family pin changed: %s", got.ModelEnum)
	}
	if got := state.Members[second.Name]; got.ModelEnum != "gpt-6.3-astra:persistent" || !got.ExplicitModelPin {
		t.Fatalf("new family pin lost its model or effort: %s", got.ModelEnum)
	}
	if automatic.ModelEnum != "gpt-6.3-astra:xhigh" || automatic.ExplicitModelPin {
		t.Fatalf("unexpected critical model: %s", automatic.ModelEnum)
	}
	future := lsclient.ModelInfo{ModelEnum: "gpt-6.10-astra", SupportedReasoningEfforts: []string{"future-effort"}}
	f.ls.setModels([]lsclient.ModelInfo{newer, future, old})
	latest := f.spawn("latest", RoleWorker, "auto:critical")
	if latest.ModelEnum != "gpt-6.10-astra:future-effort" {
		t.Fatalf("expected the newest generation and its supported effort, got %s", latest.ModelEnum)
	}
}

func TestCodexRecoveryIdleUsesLiveCatalogAndPreservesPins(t *testing.T) {
	luna := lsclient.ModelInfo{ModelEnum: "gpt-6-luna", SupportedReasoningEfforts: []string{"low", "medium"}}
	terra := lsclient.ModelInfo{ModelEnum: "gpt-6.1-terra", SupportedReasoningEfforts: []string{"low", "medium"}}
	sol := lsclient.ModelInfo{ModelEnum: "gpt-6.2-sol", SupportedReasoningEfforts: []string{"high"}}
	astra := lsclient.ModelInfo{ModelEnum: "gpt-6.2-astra", SupportedReasoningEfforts: []string{"high", "max"}}
	models := []lsclient.ModelInfo{luna, terra, sol, astra}

	t.Run("explicit model survives healthy idle and catalog removal", func(t *testing.T) {
		f := codexRecoveryFixture(t, models)
		worker := f.spawn("worker", RoleWorker, "gpt-6-luna:medium")
		task := f.task("work", "produce an output")
		task = f.claim(task.Name, worker.Name)
		for _, catalog := range [][]lsclient.ModelInfo{models, {sol, astra}} {
			f.ls.setModels(catalog)
			got := recoverCodexIdle(f, task)
			if !got.ExplicitModelPin || got.ModelEnum != "gpt-6-luna:medium" || got.EscalationRung != 0 || got.HorizontalSwitches != 0 {
				t.Fatalf("idle changed the explicit Codex route: %+v", got)
			}
		}
	})

	t.Run("repeated vertical escalation with quota-less catalog", func(t *testing.T) {
		f := codexRecoveryFixture(t, models)
		worker := f.spawn("worker", RoleWorker, "auto:standard")
		f.task("work", "produce an output")
		task := f.claim("work", worker.Name)
		for i, want := range []string{"gpt-6.2-sol:high", "gpt-6.2-astra:high"} {
			got := recoverCodexIdle(f, task)
			if got.ExplicitModelPin || got.ModelEnum != want || got.EscalationRung != i+1 {
				t.Fatalf("idle recovery %d wanted %s, got %+v", i+1, want, got)
			}
		}
	})

	for _, scenario := range []string{"disabled targets", "empty catalog", "catalog error"} {
		t.Run(scenario, func(t *testing.T) {
			f := codexRecoveryFixture(t, models)
			worker := f.spawn("worker", RoleWorker, "auto:standard")
			f.task("work", "produce an output")
			task := f.claim("work", worker.Name)
			switch scenario {
			case "disabled targets":
				f.ls.setModels([]lsclient.ModelInfo{terra, {ModelEnum: sol.ModelEnum, Disabled: true}})
			case "empty catalog":
				f.ls.setModels([]lsclient.ModelInfo{})
			case "catalog error":
				f.ls.setModelsErr(errors.New("fixture catalog unavailable"))
			}
			got := recoverCodexIdle(f, task)
			if got.ModelEnum != worker.ModelEnum || got.EscalationRung != 0 || got.HorizontalSwitches != 0 {
				t.Fatalf("idle selected an unavailable Codex replacement: %+v", got)
			}
		})
	}
}

func TestCodexRecoveryQuotaCanRerouteRepeatedly(t *testing.T) {
	newer := lsclient.ModelInfo{ModelEnum: "gpt-6.2-terra", BucketID: "newer", QuotaKnown: true, QuotaPct: 100, SupportedReasoningEfforts: []string{"low", "medium"}}
	older := lsclient.ModelInfo{ModelEnum: "gpt-6.1-terra", BucketID: "older", QuotaKnown: true, QuotaPct: 100, SupportedReasoningEfforts: []string{"low"}}
	sol := lsclient.ModelInfo{ModelEnum: "gpt-6.2-sol", BucketID: "sol", QuotaKnown: true, QuotaPct: 100, SupportedReasoningEfforts: []string{"high"}}

	t.Run("idle quota recovery after two bucket depletions", func(t *testing.T) {
		newer, older := newer, older
		f := codexRecoveryFixture(t, []lsclient.ModelInfo{newer, older, sol})
		worker := f.spawn("worker", RoleWorker, "")
		f.task("work", "produce an output")
		task := f.claim("work", worker.Name)
		newer.QuotaPct = 0
		f.ls.setModels([]lsclient.ModelInfo{newer, older, sol})
		got := recoverCodexIdle(f, task)
		if got.ExplicitModelPin || got.ModelEnum != "gpt-6.1-terra:low" || got.HorizontalSwitches != 1 {
			t.Fatalf("first quota replacement: %+v", got)
		}
		older.QuotaPct = 0
		f.ls.setModels([]lsclient.ModelInfo{newer, older, sol})
		got = recoverCodexIdle(f, task)
		if got.ExplicitModelPin || got.ModelEnum != "gpt-6.2-sol:high" || got.HorizontalSwitches != 2 || got.EscalationRung != 0 {
			t.Fatalf("second quota replacement: %+v", got)
		}
	})

	for _, tc := range []struct {
		name, query   string
		spill, remove bool
	}{
		{"auto", "auto:standard", false, false},
		{"pin", "gpt-6.2-terra:low", false, false},
		{"pin with quota spillover", "gpt-6.2-terra:low", true, false},
		{"auto after removal", "auto:standard", false, true},
		{"pin after removal", "gpt-6.2-terra:low", false, true},
	} {
		t.Run("dispatch/"+tc.name, func(t *testing.T) {
			newer, older := newer, older
			f := codexRecoveryFixture(t, []lsclient.ModelInfo{newer, older, sol})
			worker := f.spawn("worker", RoleWorker, tc.query, func(req *SpawnMemberRequest) { req.AllowSpillover = tc.spill })
			f.task("work", "produce an output")
			newer.QuotaPct = 0
			if tc.remove {
				f.ls.setModels([]lsclient.ModelInfo{older, sol})
			} else {
				f.ls.setModels([]lsclient.ModelInfo{newer, older, sol})
			}
			claimed, err := f.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: worker.ConversationID})
			noErr(t, err, "ClaimNextReady")
			got := f.state().Members[worker.Name]
			if worker.ExplicitModelPin && !tc.spill {
				if claimed.Claimed || got.ModelEnum != "gpt-6.2-terra:low" || got.HorizontalSwitches != 0 {
					t.Fatalf("dispatch changed a pinned route: claimed=%t member=%+v", claimed.Claimed, got)
				}
			} else if !claimed.Claimed || got.ModelEnum != "gpt-6.1-terra:low" || got.HorizontalSwitches != 1 {
				t.Fatalf("dispatch failed to use the available catalog route: claimed=%t member=%+v", claimed.Claimed, got)
			}
		})
	}

	t.Run("removed effort on the same model", func(t *testing.T) {
		f := codexRecoveryFixture(t, []lsclient.ModelInfo{newer})
		worker := f.spawn("worker", RoleWorker, "auto:standard")
		f.task("work", "produce an output")
		changed := newer
		changed.SupportedReasoningEfforts = []string{"low"}
		f.ls.setModels([]lsclient.ModelInfo{changed})
		claim, err := f.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: worker.ConversationID})
		noErr(t, err, "claim after effort removal")
		got := f.state().Members[worker.Name]
		if !claim.Claimed || got.ModelEnum != newer.ModelEnum+":low" || got.HorizontalSwitches != 1 {
			t.Fatalf("claim did not recover onto the available effort: claimed=%t model=%s", claim.Claimed, got.ModelEnum)
		}
	})

	t.Run("wake rate limits use the refreshed catalog", func(t *testing.T) {
		f := codexRecoveryFixture(t, []lsclient.ModelInfo{newer, older, sol})
		worker := f.spawn("worker", RoleWorker, "auto:standard")
		f.task("work", "produce an output")
		f.claim("work", worker.Name)
		f.mgr.handleMemberRateLimitForConversation(f.id, worker.Name, worker.ConversationID, worker.ModelEnum)
		if got := f.state().Members[worker.Name]; got.ModelEnum != worker.ModelEnum {
			t.Fatalf("first rate limit switched prematurely: %+v", got)
		}
		f.ls.setModels([]lsclient.ModelInfo{newer, sol})
		f.mgr.handleMemberRateLimitForConversation(f.id, worker.Name, worker.ConversationID, worker.ModelEnum)
		if got := f.state().Members[worker.Name]; got.ModelEnum != "gpt-6.2-sol:high" || got.HorizontalSwitches != 1 {
			t.Fatalf("rate-limit recovery should skip the removed model: %+v", got)
		}
		oldCount := f.mgr.bucketCtrl.Recent429Count(newer.BucketID)
		newCount := f.mgr.bucketCtrl.Recent429Count(sol.BucketID)
		f.mgr.handleMemberRateLimitForConversation(f.id, worker.Name, worker.ConversationID, worker.ModelEnum)
		if f.mgr.bucketCtrl.Recent429Count(newer.BucketID) != oldCount+1 || f.mgr.bucketCtrl.Recent429Count(sol.BucketID) != newCount {
			t.Fatal("a delayed rate limit should count against its originating bucket")
		}
	})
}

func TestCodexRecoveryClaimAfterCatalogRemoval(t *testing.T) {
	astra := lsclient.ModelInfo{ModelEnum: "gpt-6.2-astra", SupportedReasoningEfforts: []string{"xhigh"}}
	terra := lsclient.ModelInfo{ModelEnum: "gpt-6.1-terra", SupportedReasoningEfforts: []string{"medium"}}
	for _, entry := range []string{"named claim", "work steal"} {
		for _, query := range []string{"auto:critical", "gpt-6.2-astra:xhigh"} {
			t.Run(entry+"/"+query, func(t *testing.T) {
				f := codexRecoveryFixture(t, []lsclient.ModelInfo{terra, astra})
				worker := f.spawn("worker", RoleWorker, query)
				f.task("work", "produce an output")
				if worker.ModelEnum != astra.ModelEnum+":xhigh" {
					t.Fatalf("unexpected initial model %s", worker.ModelEnum)
				}
				f.ls.setModels([]lsclient.ModelInfo{terra})
				if entry == "named claim" {
					_, err := f.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: worker.ConversationID, TaskName: "work"})
					if (err != nil) != worker.ExplicitModelPin {
						t.Fatalf("named claim with pin=%t returned %v", worker.ExplicitModelPin, err)
					}
				} else {
					ls := f.live()
					ls.mu.Lock()
					mutateMetadataForTest(ls, func(st *SwarmSnapshot) { st.AutoDispatch = true })
					ls.mu.Unlock()
					wait, err := f.mgr.MarkWait(f.id, worker.ConversationID, WakeModeMentions)
					noErr(t, err, "MarkWait")
					if wait.Parked != worker.ExplicitModelPin {
						t.Fatalf("work steal with pin=%t returned %s", worker.ExplicitModelPin, wait.Reason)
					}
				}
				snap := f.state()
				task, member := snap.Tasks["work"], snap.Members[worker.Name]
				if worker.ExplicitModelPin {
					if task.Status != TaskStatusUnclaimed || member.ModelEnum != worker.ModelEnum {
						t.Fatalf("unavailable pin: status=%s model=%s", task.Status, member.ModelEnum)
					}
				} else if task.Status != TaskStatusActive || task.Assignee != worker.Name || member.ModelEnum != terra.ModelEnum+":medium" {
					t.Fatalf("automatic route: status=%s assignee=%s model=%s", task.Status, task.Assignee, member.ModelEnum)
				}
			})
		}
	}
}

func TestCodexRecoveryAnnealingAndDissentRework(t *testing.T) {
	terra := lsclient.ModelInfo{ModelEnum: "gpt-6.1-terra", SupportedReasoningEfforts: []string{"low", "medium"}}
	sol := lsclient.ModelInfo{ModelEnum: "gpt-6.2-sol", SupportedReasoningEfforts: []string{"high"}}
	astra := lsclient.ModelInfo{ModelEnum: "gpt-6.2-astra", SupportedReasoningEfforts: []string{"low", "xhigh"}}
	for _, tc := range []struct {
		name, query, afterClaim, afterDissent string
		changeCatalog                         string
	}{
		{"explicit blocks annealing", "gpt-6.2-astra:low", "gpt-6.2-astra:low", "gpt-6.2-astra:low", ""},
		{"explicit blocks dissent promotion", "gpt-6.1-terra:low", "gpt-6.1-terra:low", "gpt-6.1-terra:low", ""},
		{"reheat", "auto:critical", "gpt-6.1-terra:medium", "gpt-6.2-astra:xhigh", ""},
		{"final approval follows blocking dissent", "auto:critical", "gpt-6.1-terra:medium", "gpt-6.2-sol:high", "late dissent"},
		{"disabled reheat target", "auto:critical", "gpt-6.1-terra:medium", "gpt-6.2-sol:high", "disabled"},
		{"unsupported reheat effort", "auto:critical", "gpt-6.1-terra:medium", "gpt-6.2-sol:high", "effort"},
		{"unavailable catalog", "auto:critical", "gpt-6.2-astra:xhigh", "gpt-6.2-astra:xhigh", "error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := codexRecoveryFixture(t, []lsclient.ModelInfo{terra, sol, astra}, func(req *InitSwarmRequest) {
				req.AutoSettle, req.AnnealingMode = true, AnnealingModeBalanced
			})
			worker := f.spawn("worker", RoleWorker, tc.query, func(req *SpawnMemberRequest) { req.AllowSpillover = true })
			f.spawn("verifier", RoleVerifier, "gpt-6.2-sol:high")
			witnesses := []string{"verifier"}
			if tc.changeCatalog == "late dissent" {
				f.spawn("second", RoleVerifier, "gpt-6.2-sol:high")
				witnesses = append(witnesses, "second")
			}
			f.task("work", "produce an output", func(req *CreateTaskRequest) {
				req.Witnesses, req.DissentPolicy = witnesses, "block"
			})
			bb, err := NewBlackboardStore(f.id, &annealReplacementPersistence{})
			noErr(t, err, "create blackboard")
			_, err = bb.Put(BlackboardEntry{Kind: BlackboardKindContract, Domain: "api", Author: worker.Name, Title: "contract", Body: "synthetic interface"})
			noErr(t, err, "post contract")
			if tc.changeCatalog == "error" {
				f.ls.setModelsErr(errors.New("fixture catalog unavailable"))
			}
			f.claim("work", worker.Name)
			if got := f.state().Members[worker.Name]; !got.ContractPosted || got.ModelEnum != tc.afterClaim {
				t.Fatalf("claim wanted %s after contract, got %+v", tc.afterClaim, got)
			}
			f.report(worker.Name, "work", "first attempt")
			switch tc.changeCatalog {
			case "disabled", "late dissent":
				if tc.changeCatalog == "late dissent" {
					f.review("verifier", "work", true, "revise the fixture output")
				}
				updated := astra
				updated.Disabled = true
				f.ls.setModels([]lsclient.ModelInfo{terra, sol, updated})
			case "effort":
				updated := astra
				updated.SupportedReasoningEfforts = []string{"low"}
				f.ls.setModels([]lsclient.ModelInfo{terra, sol, updated})
			}
			resolver, dissent := "verifier", true
			if tc.changeCatalog == "late dissent" {
				resolver, dissent = "second", false
			}
			rework := f.review(resolver, "work", dissent, "review the fixture output")
			if got := f.state().Members[worker.Name]; rework.Generation != 2 || got.ModelEnum != tc.afterDissent {
				t.Fatalf("dissent wanted generation 2 on %s, got generation %d member=%+v", tc.afterDissent, rework.Generation, got)
			}
		})
	}
}

func TestCodexRecoveryHonorsOperatorSwitch(t *testing.T) {
	f := codexRecoveryFixture(t, []lsclient.ModelInfo{
		{ModelEnum: "gpt-6.1-terra", SupportedReasoningEfforts: []string{"low", "medium"}},
		{ModelEnum: "gpt-6.2-sol", SupportedReasoningEfforts: []string{"low", "high"}},
		{ModelEnum: "gpt-6.2-astra", SupportedReasoningEfforts: []string{"xhigh"}},
	})
	worker := f.spawn("worker", RoleWorker, "auto:standard")
	f.task("work", "produce an output")
	task := f.claim("work", worker.Name)
	got, err := f.mgr.SwitchModel(f.h.ctx, f.id, worker.ConversationID, "", "gpt-6.2-sol:low")
	noErr(t, err, "worker SwitchModel")
	if !got.ExplicitModelPin || got.ModelEnum != "gpt-6.2-sol:low" {
		t.Fatalf("operator switch did not pin the selected effort: %+v", got)
	}
	if got := recoverCodexIdle(f, task); got.ModelEnum != "gpt-6.2-sol:low" {
		t.Fatalf("idle recovery changed the operator's model: %+v", got)
	}
	got, err = f.mgr.SwitchModel(f.h.ctx, f.id, f.coordConv, worker.Name, "gpt-6.1-terra:medium")
	noErr(t, err, "coordinator SwitchModel")
	if !got.ExplicitModelPin || got.ModelEnum != "gpt-6.1-terra:medium" {
		t.Fatalf("coordinator could not replace the pin: %+v", got)
	}
}
