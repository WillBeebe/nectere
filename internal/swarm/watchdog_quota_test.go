package swarm

import (
	"context"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
)

func TestWatchdogLiteQuotaCascadeFencesHostObservation(t *testing.T) {
	for _, quota := range []string{"depleted", "healthy"} {
		for _, mode := range []string{"matching", "model", "enrollment", "generation"} {
			t.Run(quota+"/"+mode, func(t *testing.T) {
				base := newTestFakeLS()
				base.setModels([]lsclient.ModelInfo{mkInfo("Gemini 3.5 Flash Lite", "M198", 80), mkInfo("Gemini Flash Next", "M381", 90)})
				api := &recoveryHookLS{testFakeLS: base}
				h := &testHarness{t: t, ctx: context.Background(), dir: t.TempDir(), ls: base}
				h.mgr = h.initManager(api, harnessConfig{poll: time.Hour, wake: time.Hour})
				h.mgr.watchdog.Stop()
				h.mgr.waker.Stop()
				f := h.initSwarm("coordinator", "quota recovery", "fence the Lite quota decision", func(r *InitSwarmRequest) {
					r.AutoEscalate, r.AutoDispatch = boolPtr(true), boolPtr(false)
				})
				worker := f.spawn("worker", RoleWorker, "flash-lite", parked)
				f.task("task", "work", roTask)
				task := f.claim("task", worker.Name)
				live := f.live()
				live.mu.Lock()
				mutateMemberForTest(live, worker.Name, func(member *MemberRecord) {
					member.State, member.WaitingExplicit = MemberStateWorking, false
				})
				live.mu.Unlock()
				if quota == "depleted" {
					base.setModels([]lsclient.ModelInfo{mkInfo("Gemini 3.5 Flash Lite", "M198", 0), mkInfo("Gemini Flash Next", "M381", 90)})
				}
				observed := stalledActiveTask{swarmID: f.id, taskName: task.Name, generation: task.Generation,
					assignee: worker.Name, assigneeConvID: worker.ConversationID, assigneeModel: worker.ModelEnum, assigneeLabel: worker.ModelLabel}
				var before *MemberRecord
				var boardSeq uint64
				var attention []AttentionEvent
				called := false
				api.hookMu.Lock()
				api.hook = func() {
					live.mu.Lock()
					defer live.mu.Unlock()
					called = true
					switch mode {
					case "model":
						mutateMemberForTest(live, worker.Name, func(member *MemberRecord) {
							member.ModelRequested, member.ModelEnum, member.ModelLabel = "hydrogen-high", mp("M483"), "Gemini 4 Hydrogen (High)"
						})
					case "enrollment":
						mutateMemberForTest(live, worker.Name, func(member *MemberRecord) { member.PublicID = "replacement-public-id" })
					case "generation":
						mutateTaskForTest(live, task.Name, func(task *TaskRecord) { task.Generation++ })
					}
					before = live.aggregate.Member(worker.Name)
					boardSeq, attention = live.aggregate.BoardSeq(), live.aggregate.Attention()
				}
				api.hookMu.Unlock()
				h.mgr.recoverStalledActiveTask(observed)
				if !called {
					t.Fatal("recovery did not cross the model-catalog I/O seam")
				}
				live.mu.RLock()
				after := live.aggregate.Member(worker.Name)
				afterSeq, afterAttention := live.aggregate.BoardSeq(), live.aggregate.Attention()
				live.mu.RUnlock()
				if mode == "matching" {
					if quota == "healthy" {
						if after.ModelEnum != mp("M381") || after.EscalationRung != before.EscalationRung+1 || after.HorizontalSwitches != before.HorizontalSwitches {
							t.Fatalf("healthy recovery did not escalate capability: before=%+v after=%+v", before, after)
						}
						return
					}
					if after.ModelEnum != mp("M381") || after.ModelRequested != "flash-next" || after.EscalationRung != before.EscalationRung || after.HorizontalSwitches != before.HorizontalSwitches+1 {
						t.Fatalf("matching quota recovery did not cascade horizontally: before=%+v after=%+v", before, after)
					}
					if afterSeq <= boardSeq || !slices.ContainsFunc(afterAttention, func(event AttentionEvent) bool {
						return event.Kind == "model_cascaded" && event.MemberName == worker.Name
					}) {
						t.Fatal("quota recovery omitted its board or attention projection")
					}
					return
				}
				if !reflect.DeepEqual(before, after) || boardSeq != afterSeq || !reflect.DeepEqual(attention, afterAttention) {
					t.Fatalf("stale %s quota decision changed member, board or attention", mode)
				}
			})
		}
	}
}
