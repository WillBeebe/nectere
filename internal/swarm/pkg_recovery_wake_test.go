package swarm

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
)

func TestTypedWait_RequestFieldsDefaultsAndBackwardCompat(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("conv-coord-tw1", "TypedWait Defaults", "Verify typed wait fields and backward compat")
	w1 := f.spawn("w1", RoleWorker, "")
	w2 := f.spawn("w2", RoleWorker, "")
	f.spawn("v1", RoleVerifier, "", parked)
	f.task("t1", "Worker task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.selfClaim("t1", "w1")

	// Backward compatibility: omitting all typed wait fields on MarkWait keeps MaxWaitSec=0.
	wrPlain, err := h.mgr.MarkWait(f.id, w2.ConversationID, WakeModeMentions)
	noErr(t, err, "plain MarkWait")
	wantTrue(t, wrPlain.Parked && wrPlain.WaitingExplicit, "w2 parked cleanly")
	wantEq(t, wrPlain.MaxWaitSec, 0, "MaxWaitSec must stay 0 when omitted without AllowParkWithActiveLease")
	wantEq(t, wrPlain.BlockedOnPkg, "", "BlockedOnPkg empty")

	// Invalid MaxWaitSec and unsafe BlockedOnPkg must fail closed.
	_, err = h.mgr.MarkWaitWithOptions(f.id, w1.ConversationID, WakeModeMentions, model.WaitRequest{
		AllowParkWithActiveLease: true,
		MaxWaitSec:               -5,
	})
	wantErr(t, err, "non-negative")

	_, err = h.mgr.MarkWaitWithOptions(f.id, w1.ConversationID, WakeModeMentions, model.WaitRequest{
		AllowParkWithActiveLease: true,
		BlockedOnPkg:             "../escape",
	})
	wantErr(t, err, "path traversal rejected")

	// Typed wait with AllowParkWithActiveLease=true defaults MaxWaitSec=180 and persists barrier fields.
	wrTyped, err := h.mgr.MarkWaitWithOptions(f.id, w1.ConversationID, WakeModeMentions, model.WaitRequest{
		AllowParkWithActiveLease: true,
		BlockedOnPkg:             "./internal/broken",
		BlockedOnTask:            "t_upstream",
		BlockedOnMember:          "@w2",
	})
	noErr(t, err, "typed MarkWaitWithOptions")
	wantTrue(t, wrTyped.Parked && wrTyped.WaitingExplicit, "w1 parked with typed wait barrier")
	wantEq(t, wrTyped.MaxWaitSec, 180, "default MaxWaitSec=180 when AllowParkWithActiveLease=true")
	wantEq(t, wrTyped.BlockedOnPkg, "./internal/broken", "BlockedOnPkg stored on result")
	wantEq(t, wrTyped.BlockedOnTask, "t_upstream", "BlockedOnTask stored on result")
	wantEq(t, wrTyped.BlockedOnMember, "w2", "BlockedOnMember normalized without @")
	wantTrue(t, !wrTyped.ParkedSince.IsZero(), "ParkedSince recorded")

	// Verify state stored in ls.aggregate retains the barrier fields identically.
	stMem := f.state().Members["w1"]
	wantEq(t, stMem.BlockedOnPkg, "./internal/broken", "persisted BlockedOnPkg")
	wantEq(t, stMem.BlockedOnTask, "t_upstream", "persisted BlockedOnTask")
	wantEq(t, stMem.BlockedOnMember, "w2", "persisted BlockedOnMember")
	wantEq(t, stMem.MaxWaitSec, 180, "persisted MaxWaitSec")

	// Custom MaxWaitSec override is honored.
	wrCustom, err := h.mgr.MarkWaitWithOptions(f.id, w1.ConversationID, WakeModeMentions, model.WaitRequest{
		AllowParkWithActiveLease: true,
		BlockedOnPkg:             "./internal/broken",
		MaxWaitSec:               45,
	})
	noErr(t, err, "custom MaxWaitSec")
	wantEq(t, wrCustom.MaxWaitSec, 45, "explicit MaxWaitSec preserved")
}

func TestPkgRecovery_VerifyReceiptAndTaskTransitionsWakeMentionsWorkers(t *testing.T) {
	t.Run("verify_run_receipt_wakes_mentions_worker", func(t *testing.T) {
		h := newFastHarness(t, withStoppedPromptSupervisor())
		f := h.initSwarm("conv-coord-rec1", "Pkg Recovery Receipt", "Wake mentions worker on BuildBroker verify receipt")
		wBlocked := f.spawn("w-blocked", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", parked)
		f.task("t_consumer", "Wait on broken package", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
		f.selfClaim("t_consumer", "w-blocked")

		wr, err := h.mgr.MarkWaitWithOptions(f.id, wBlocked.ConversationID, WakeModeMentions, WaitOptions{
			AllowParkWithActiveLease: true,
			BlockedOnPkg:             "./internal/pkgb",
			BlockedOnMember:          "w-producer",
		})
		noErr(t, err, "park w-blocked in mentions mode")
		wantTrue(t, wr.Parked && wr.WakeMode == WakeModeMentions, "parked in mentions mode")

		// Non-zero exit receipt must NOT wake parked worker.
		beforeSent := len(h.ls.sentFor(wBlocked.ConversationID))
		n := h.mgr.NotifyVerifyRunReceipt(f.id, "", []string{"go", "build", "./internal/pkgb"}, buildbroker.ExecutionReceipt{ExitCode: 2})
		wantEq(t, n, 0, "failed build receipt must not wake worker")
		wantTrue(t, f.state().Members["w-blocked"].WaitingExplicit, "still WaitingExplicit after red receipt")

		// Unrelated package receipt must NOT wake parked worker.
		n = h.mgr.NotifyVerifyRunReceipt(f.id, "", []string{"go", "test", "-race", "./internal/other"}, buildbroker.ExecutionReceipt{ExitCode: 0})
		wantEq(t, n, 0, "unrelated package receipt must not wake worker")

		// Green receipt on matching package MUST wake worker even in wake_mode='mentions'.
		n = h.mgr.NotifyVerifyRunReceipt(f.id, "", []string{"go", "test", "-race", "./internal/pkgb"}, buildbroker.ExecutionReceipt{ExitCode: 0})
		wantEq(t, n, 1, "expected 1 woken worker on green package receipt")

		waitUntil(t, 2*time.Second, "w-blocked woken on package_build_recovered", func() bool {
			for _, msg := range h.ls.sentFor(wBlocked.ConversationID)[beforeSent:] {
				if strings.Contains(msg.Prompt, "[PACKAGE BUILD RECOVERED]") && strings.Contains(msg.Prompt, "./internal/pkgb") {
					return true
				}
			}
			return false
		})
		stMem := f.state().Members["w-blocked"]
		wantTrue(t, !stMem.WaitingExplicit && stMem.BlockedOnPkg == "", "barrier cleared on wake")
		expectSysEntry(t, f, "package_build_recovered", func(e BoardEntry) bool {
			return e.Meta["member"] == "w-blocked" && e.Meta["blocked_on_pkg"] == "./internal/pkgb"
		}, "expected package_build_recovered board entry")
	})

	t.Run("task_report_and_accept_wake_blocked_on_task_and_owned_pkg", func(t *testing.T) {
		h := newFastHarness(t, withStoppedPromptSupervisor())
		f := h.initSwarm("conv-coord-rec2", "Task Blocker Recovery", "Wake BlockedOnTask and BlockedOnPkg on report/accept")
		wTaskWaiter := f.spawn("w-task", RoleWorker, "")
		wPkgWaiter := f.spawn("w-pkg", RoleWorker, "")
		_ = f.spawn("w-prod", RoleWorker, "")
		_ = f.spawn("v1", RoleVerifier, "", parked)

		f.task("t_upstream", "Fix shared package", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"internal/shared/api.go"}
			r.Witnesses = []string{"v1"}
		})
		f.task("t_wait_task", "Wait on task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
		f.task("t_wait_pkg", "Wait on pkg", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })

		f.selfClaim("t_upstream", "w-prod")
		f.selfClaim("t_wait_task", "w-task")
		f.selfClaim("t_wait_pkg", "w-pkg")

		_, err := h.mgr.MarkWaitWithOptions(f.id, wTaskWaiter.ConversationID, WakeModeMentions, WaitOptions{
			AllowParkWithActiveLease: true,
			BlockedOnTask:            "t_upstream",
		})
		noErr(t, err, "park w-task")
		_, err = h.mgr.MarkWaitWithOptions(f.id, wPkgWaiter.ConversationID, WakeModeMentions, WaitOptions{
			AllowParkWithActiveLease: true,
			BlockedOnPkg:             "./internal/shared",
		})
		noErr(t, err, "park w-pkg")

		beforeTask := len(h.ls.sentFor(wTaskWaiter.ConversationID))
		beforePkg := len(h.ls.sentFor(wPkgWaiter.ConversationID))

		// Upstream task reports -> ReportWork automatically triggers NotifyTaskReportedOrAccepted,
		// waking both w-task (BlockedOnTask) and w-pkg (OwnedPaths BlockedOnPkg).
		f.report("w-prod", "t_upstream", "fixed shared API")

		waitUntil(t, 2*time.Second, "w-task woken on report", func() bool {
			return len(h.ls.sentFor(wTaskWaiter.ConversationID)) > beforeTask
		})
		waitUntil(t, 2*time.Second, "w-pkg woken on report", func() bool {
			return len(h.ls.sentFor(wPkgWaiter.ConversationID)) > beforePkg
		})
		stAfterRep := f.state()
		wantTrue(t, !stAfterRep.Members["w-task"].WaitingExplicit && stAfterRep.Members["w-task"].BlockedOnTask == "", "w-task barrier cleared on report")
		wantTrue(t, !stAfterRep.Members["w-pkg"].WaitingExplicit && stAfterRep.Members["w-pkg"].BlockedOnPkg == "", "w-pkg barrier cleared on report")
		// Subsequent call is idempotent (0 duplicate wakes).
		wantEq(t, h.mgr.NotifyTaskReportedOrAccepted(f.id, "t_upstream"), 0, "idempotent post-report notification")

		// Re-park w-task against t_upstream and verify ResolveTask(accept) triggers task_settlement hook automatically.
		_, err = h.mgr.MarkWaitWithOptions(f.id, wTaskWaiter.ConversationID, WakeModeMentions, WaitOptions{
			AllowParkWithActiveLease: true,
			BlockedOnTask:            "t_upstream",
		})
		noErr(t, err, "re-park w-task before accept")
		f.review("v1", "t_upstream", false, "looks good")
		beforeAccept := len(h.ls.sentFor(wTaskWaiter.ConversationID))
		f.resolve("t_upstream", "accept", "accepted")

		waitUntil(t, 2*time.Second, "w-task auto-woken via task_settlement accept hook", func() bool {
			return len(h.ls.sentFor(wTaskWaiter.ConversationID)) > beforeAccept
		})
		wantTrue(t, !f.state().Members["w-task"].WaitingExplicit, "w-task unparked after accept")
	})
}


func TestPkgRecovery_BuildBrokerProbe(t *testing.T) {
	wsDir := t.TempDir()
	homeDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(wsDir, "go.mod"), []byte("module example.com/testprobe\n\ngo 1.24.0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	pkgDir := filepath.Join(wsDir, "pkg", "b")
	if err := os.MkdirAll(pkgDir, 0o755); err != nil {
		t.Fatal(err)
	}
	badSrc := "package b\n\nfunc Broken() int { return undefinedIdent }\n"
	srcPath := filepath.Join(pkgDir, "b.go")
	if err := os.WriteFile(srcPath, []byte(badSrc), 0o644); err != nil {
		t.Fatal(err)
	}

	broker, err := buildbroker.NewBroker(buildbroker.Config{
		RunnerID:      "test-probe-broker",
		HomeDir:       homeDir,
		MaxConcurrent: 1,
	})
	noErr(t, err, "new BuildBroker")
	t.Cleanup(func() { _ = broker.Close() })

	// Red probe against broken workspace package.
	red := probePackageWithBuildBroker(context.Background(), broker, wsDir, "./pkg/b")
	wantTrue(t, red.Err == nil && !red.Green && red.ExitCode != 0, "expected red BuildBroker probe, got %+v", red)

	// Fix source file and confirm real BuildBroker probe immediately detects green.
	goodSrc := "package b\n\nfunc Fixed() int { return 42 }\n"
	if err := os.WriteFile(srcPath, []byte(goodSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	green := probePackageWithBuildBroker(context.Background(), broker, wsDir, "./pkg/b")
	wantTrue(t, green.Err == nil && green.Green && green.ExitCode == 0, "expected green BuildBroker probe, got %+v", green)
}

func TestN1_UniversalMaxWaitSecAndSwarmHeldCoordinatorWake(t *testing.T) {
	t.Run("universal_max_wait_sec_without_pkg_or_lease", func(t *testing.T) {
		t0 := time.Date(2026, 12, 26, 5, 0, 0, 0, time.UTC)
		h := newFastHarness(t, withClock(t0), withStoppedPromptSupervisor())
		f := h.initSwarm("coord-n1a", "Universal MaxWaitSec", "Wake parked member after MaxWaitSec without blocked_on_pkg")
		wIdle := f.spawn("w-idle", RoleWorker, "")

		wr, err := h.mgr.MarkWaitWithOptions(f.id, wIdle.ConversationID, WakeModeMentions, WaitOptions{
			MaxWaitSec: 10,
		})
		noErr(t, err, "MarkWaitWithOptions(MaxWaitSec=10)")
		wantTrue(t, wr.Parked && wr.WaitingExplicit && wr.MaxWaitSec == 10, "w-idle parked with MaxWaitSec=10")

		before := len(h.ls.sentFor(wIdle.ConversationID))
		// Before TTL -> zero wakes.
		h.advance(5 * time.Second)
		wantEq(t, h.mgr.sweepExpiredMaxWait(h.ctx), 0, "before TTL expires")
		wantTrue(t, f.state().Members["w-idle"].WaitingExplicit, "still parked before TTL")

		// Past TTL -> auto-wake + wait barrier cleared + idempotent on repeat tick.
		h.advance(6 * time.Second)
		wantEq(t, h.mgr.sweepExpiredMaxWait(h.ctx), 1, "at TTL expiry")
		h.ls.waitSentContains(t, wIdle.ConversationID, "WAIT TTL EXPIRED", 2*time.Second)
		wantEq(t, len(h.ls.sentFor(wIdle.ConversationID)), before+1, "exactly one wake")
		stMem := f.state().Members["w-idle"]
		wantTrue(t, !stMem.WaitingExplicit && stMem.MaxWaitSec == 0, "wait state cleared")

		wantEq(t, h.mgr.sweepExpiredMaxWait(h.ctx), 0, "repeat tick must not spam")
	})

	t.Run("blocked_on_pkg_probe_gates_yield_at_exact_deadline", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			seed func(ls *liveSwarm, memName, taskName string, gen uint64, parkedSince time.Time)
			wantRed int
		}{
			{
				name: "capped_red_probes",
				seed: func(ls *liveSwarm, memName, _ string, _ uint64, _ time.Time) {
					mutateMemberForTest(ls, memName, func(m *MemberRecord) {
						m.RedProbeFailures = swarmruntime.MaxPkgProbeRedFailures
					})
				},
				wantRed: swarmruntime.MaxPkgProbeRedFailures,
			},
			{
				name: "recently_probed",
				seed: func(ls *liveSwarm, memName, _ string, _ uint64, parkedSince time.Time) {
					mutateMemberForTest(ls, memName, func(m *MemberRecord) {
						m.RedProbeFailures = 1
						m.LastPkgProbeAt = parkedSince.Add(8 * time.Second)
					})
				},
				wantRed: 1,
			},
			{
				name: "deferred_probe",
				seed: func(ls *liveSwarm, memName, taskName string, gen uint64, parkedSince time.Time) {
					ls.aggregate.AppendAttention(AttentionEvent{
						ID:         fmt.Sprintf("pkg-probe-deferred-%s-%d-%s-%d", taskName, gen, memName, parkedSince.UnixNano()),
						Timestamp:  parkedSince.Add(2 * time.Second),
						MemberName: memName,
						TaskName:   taskName,
						Kind:       "package_probe_deferred",
						Summary:    "deferred",
						Pending:    true,
					})
				},
				wantRed: 0,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t0 := time.Date(2026, 12, 26, 5, 0, 0, 0, time.UTC)
				h := newFastHarness(t, withClock(t0), withStoppedPromptSupervisor())
				f := h.initSwarm("coord-n1a-"+tc.name, "MaxWait Gate "+tc.name, "Expired TTL supersedes probe gates")
				w := f.spawn("w-pkg", RoleWorker, "")
				f.spawn("v1", RoleVerifier, "", parked)
				f.task("t_pkg", "Blocked task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
				claimed := f.selfClaim("t_pkg", w.Name)

				wr, err := h.mgr.MarkWaitWithOptions(f.id, w.ConversationID, WakeModeMentions, WaitOptions{
					AllowParkWithActiveLease: true,
					BlockedOnPkg:             "./pkg/b",
					MaxWaitSec:               10,
				})
				noErr(t, err, "MarkWaitWithOptions")
				wantTrue(t, wr.Parked && wr.WaitingExplicit, "expected w-pkg parked: %+v", wr)

				ls := f.live()
				ls.mu.Lock()
				tc.seed(ls, w.Name, claimed.Name, claimed.Generation, wr.ParkedSince)
				ls.mu.Unlock()

				before := len(h.ls.sentFor(w.ConversationID))
				// 1ns before exact deadline: probe state & parked wait remain untouched.
				h.advance(10*time.Second - time.Nanosecond)
				wantEq(t, h.mgr.sweepExpiredMaxWait(h.ctx), 0, "must not fire before exact deadline")
				pre := f.state().Members[w.Name]
				wantTrue(t, pre.WaitingExplicit && pre.MaxWaitSec == 10 && pre.BlockedOnPkg == "./pkg/b", "wait preserved pre-deadline: %+v", pre)
				wantEq(t, pre.RedProbeFailures, tc.wantRed, "RedProbeFailures preserved pre-deadline")
				wantEq(t, len(h.ls.sentFor(w.ConversationID)), before, "no wake before deadline")

				// At exact deadline (now - ParkedSince == MaxWaitSec): wakes once, clears wait state.
				h.advance(time.Nanosecond)
				wantEq(t, h.mgr.sweepExpiredMaxWait(h.ctx), 1, "must wake at exact deadline")
				h.ls.waitSentContains(t, w.ConversationID, "WAIT TTL EXPIRED", 2*time.Second)
				msgs := h.ls.sentFor(w.ConversationID)[before:]
				wantEq(t, len(msgs), 1, "exactly one TTL wake")
				wantContains(t, msgs[0].Prompt, "blocked_on_pkg=./pkg/b", "wake prompt mentions blocked_on_pkg")
				post := f.state().Members[w.Name]
				wantTrue(t, !post.WaitingExplicit && post.MaxWaitSec == 0 && post.ParkedSince.IsZero() &&
					post.BlockedOnPkg == "" && post.RedProbeFailures == 0 && post.LastPkgProbeAt.IsZero() &&
					post.State == MemberStateWorking, "wait state cleared at deadline: %+v", post)

				// Immediate and delayed repeat ticks emit zero additional wakes.
				wantEq(t, h.mgr.sweepExpiredMaxWait(h.ctx), 0, "no immediate repeat wake")
				h.advance(30 * time.Second)
				wantEq(t, h.mgr.sweepExpiredMaxWait(h.ctx), 0, "no delayed repeat wake")
				time.Sleep(25 * time.Millisecond)
				wantEq(t, len(h.ls.sentFor(w.ConversationID)), before+1, "still exactly one wake after repeats")
			})
		}
	})

	t.Run("prompt_supervisor_tick_and_dedup_evid", func(t *testing.T) {
		t0 := time.Date(2026, 12, 26, 5, 0, 0, 0, time.UTC)
		h := newFastHarness(t, withClock(t0), withTiming(time.Hour, 5*time.Millisecond))
		f := h.initSwarm("coord-n1a-tick", "Tick MaxWaitSec", "Verify promptSupervisor.tick invokes sweep and respects evID dedup")
		wr, err := h.mgr.MarkWaitWithOptions(f.id, f.coordConv, WakeModeEvents, WaitOptions{MaxWaitSec: 5})
		noErr(t, err, "MarkWaitWithOptions(coordinator)")
		wantTrue(t, wr.Parked && wr.WaitingExplicit, "coordinator parked")

		before := len(h.ls.sentFor(f.coordConv))
		h.advance(5 * time.Second)
		// Calling promptSupervisor.tick() directly exercises the HostPromptSupervisor hook.
		h.mgr.promptSupervisor.tick()
		h.ls.waitSentContains(t, f.coordConv, "WAIT TTL EXPIRED", 2*time.Second)
		wantEq(t, len(h.ls.sentFor(f.coordConv)), before+1, "coordinator woken once via tick")

		// Pre-seeded evID dedup prevents duplicate wake even if WaitingExplicit were somehow still set.
		w2 := f.spawn("w-dedup", RoleWorker, "")
		wr2, err := h.mgr.MarkWaitWithOptions(f.id, w2.ConversationID, WakeModeMentions, WaitOptions{MaxWaitSec: 5})
		noErr(t, err, "MarkWaitWithOptions(w-dedup)")
		ls := f.live()
		ls.mu.Lock()
		ls.aggregate.AppendAttention(AttentionEvent{
			ID:         fmt.Sprintf("max-wait-expired-%s-%d", w2.Name, wr2.ParkedSince.UnixNano()),
			Timestamp:  wr2.ParkedSince.Add(5 * time.Second),
			MemberName: w2.Name,
			Kind:       "wait_ttl_expired",
			Summary:    "already fired",
			Pending:    false,
		})
		ls.mu.Unlock()
		beforeW2 := len(h.ls.sentFor(w2.ConversationID))
		h.advance(5 * time.Second)
		wantEq(t, h.mgr.sweepExpiredMaxWait(h.ctx), 0, "pre-existing evID deduplicates wake")
		wantEq(t, len(h.ls.sentFor(w2.ConversationID)), beforeW2, "no wake for deduplicated evID")
	})

	t.Run("auto_settle_accept_wakes_coordinator_swarm_held", func(t *testing.T) {
		h := newFastHarness(t, withStoppedPromptSupervisor())
		f := h.initSwarm("coord-n1b", "AutoSettle Swarm Held", "Wake coordinator with SWARM HELD when only ready held tasks remain", func(r *InitSwarmRequest) {
			r.AutoSettle = true
		})
		w1 := f.spawn("w1", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", parked)
		f.task("t_work", "Initial task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
		f.task("t_held", "Held downstream", func(r *CreateTaskRequest) {
			r.Witnesses = []string{"v1"}
			r.DependsOn = []PendingTaskDep{{TaskName: "t_work"}}
		})
		_, err := h.mgr.HoldTask(HoldTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_held"})
		noErr(t, err, "HoldTask(t_held)")
		f.claim("t_work", w1.Name)
		f.report(w1.Name, "t_work", "done")
		beforeCoord := len(h.ls.sentFor(f.coordConv))
		_ = f.review("v1", "t_work", false, "approved")

		h.ls.waitSentContains(t, f.coordConv, "SWARM HELD", 2*time.Second)
		msgs := h.ls.sentFor(f.coordConv)[beforeCoord:]
		wantContains(t, msgs[len(msgs)-1].Prompt, "t_held", "SWARM HELD lists ready held task")
	})
}
