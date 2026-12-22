package swarm

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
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
