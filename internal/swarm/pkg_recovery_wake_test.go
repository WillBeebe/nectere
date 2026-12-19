package swarm

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/buildbroker"
	"github.com/WillBeebe/nectere/internal/swarm/model"
	swarmruntime "github.com/WillBeebe/nectere/internal/swarm/runtime"
)

func TestTypedWait_RequestFieldsDefaultsAndBackwardCompat(t *testing.T) {
	h := newTestHarness(t, withStoppedWatchdog(), withStoppedWaker())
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
		h := newFastHarness(t, withStoppedWatchdog())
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
		h := newFastHarness(t, withStoppedWatchdog())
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

func TestWatchdog_TypedWaitMaxWaitProbeGreenAndTwoRedEscalation(t *testing.T) {
	t.Run("ttl_expiry_green_probe_wakes_immediately", func(t *testing.T) {
		h := newFastHarness(t, withStoppedWatchdog())
		wd := newSwarmWatchdog(h.mgr, h.ls, 20*time.Millisecond)
		t.Cleanup(wd.Stop)
		wd.SetActiveStallTimeout(40 * time.Millisecond)
		wd.SetWaitingActiveLeaseStallTimeout(50 * time.Millisecond)
		wd.SetSwarmQuiescenceTimeout(10 * time.Minute)

		var probes atomic.Int32
		h.mgr.SetPkgBuildProbe(func(ctx context.Context, workspaceDir, pkg string) swarmruntime.PkgProbeResult {
			probes.Add(1)
			return swarmruntime.PkgProbeResult{
				Package:       pkg,
				NormalizedPkg: "./internal/broken",
				Green:         true,
				ExitCode:      0,
				ReceiptHash:   "green-receipt-001",
			}
		})

		f := h.initSwarm("conv-coord-probe-g", "Probe Green", "TTL expiry probe wakes on green")
		w1 := f.spawn("w1", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", parked)
		f.task("t1", "Work task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
		f.selfClaim("t1", "w1")

		_, err := h.mgr.MarkWaitWithOptions(f.id, w1.ConversationID, WakeModeMentions, WaitOptions{
			AllowParkWithActiveLease: true,
			BlockedOnPkg:             "./internal/broken",
			MaxWaitSec:               1,
		})
		noErr(t, err, "park w1 with MaxWaitSec=1")

		// Move timestamps 2s into past so 1s MaxWaitSec TTL has expired.
		past := time.Now().UTC().Add(-2 * time.Second)
		ls := f.live()
		ls.mu.Lock()
		mutateMemberForTest(ls, "w1", func(m *MemberRecord) { m.LastActiveAt = past })
		mutateTaskForTest(ls, "t1", func(task *TaskRecord) { task.UpdatedAt = past })
		ls.mu.Unlock()
		clearMemberAtomicActivityForTest(h.mgr, f.id, "w1", w1.ConversationID)
		h.ls.setStatus(w1.ConversationID, "CASCADE_RUN_STATUS_IDLE")

		beforeW1 := len(h.ls.sentFor(w1.ConversationID))
		wd.tick()
		wd.Join()

		waitUntil(t, 2*time.Second, "w1 woken by green probe", func() bool {
			for _, msg := range h.ls.sentFor(w1.ConversationID)[beforeW1:] {
				if strings.Contains(msg.Prompt, "[PACKAGE BUILD RECOVERED]") && strings.Contains(msg.Prompt, "green-receip") {
					return true
				}
			}
			return false
		})
		wantEq(t, probes.Load(), int32(1), "expected exactly 1 probe")
		wantTrue(t, !f.state().Members["w1"].WaitingExplicit, "WaitingExplicit cleared after green probe")
	})

	t.Run("two_red_probes_escalate_breaking_peer_and_coordinator", func(t *testing.T) {
		h := newFastHarness(t, withStoppedWatchdog())
		wd := newSwarmWatchdog(h.mgr, h.ls, 20*time.Millisecond)
		t.Cleanup(wd.Stop)
		wd.SetActiveStallTimeout(25 * time.Millisecond)
		wd.SetWaitingActiveLeaseStallTimeout(50 * time.Millisecond)
		wd.SetSwarmQuiescenceTimeout(10 * time.Minute)

		var probes atomic.Int32
		h.mgr.SetPkgBuildProbe(func(ctx context.Context, workspaceDir, pkg string) swarmruntime.PkgProbeResult {
			probes.Add(1)
			return swarmruntime.PkgProbeResult{
				Package:       pkg,
				NormalizedPkg: "./internal/broken",
				Green:         false,
				ExitCode:      2,
				StdoutTail:    "internal/broken/b.go:12: undefined: MissingSym",
			}
		})

		f := h.initSwarm("conv-coord-probe-r", "Probe Red", "Escalate breaking peer and coordinator after 2 red probes")
		wBlocked := f.spawn("w-blocked", RoleWorker, "")
		wBreaker := f.spawn("w-breaker", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", parked)
		f.task("t_consumer", "Wait on broken package", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
		f.task("t_breaker", "Owned broken package", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"internal/broken/b.go"}
			r.Witnesses = []string{"v1"}
		})
		f.selfClaim("t_consumer", "w-blocked")
		f.selfClaim("t_breaker", "w-breaker")

		_, err := h.mgr.MarkWaitWithOptions(f.id, wBlocked.ConversationID, WakeModeMentions, WaitOptions{
			AllowParkWithActiveLease: true,
			BlockedOnPkg:             "./internal/broken",
			BlockedOnTask:            "t_breaker",
			MaxWaitSec:               1,
		})
		noErr(t, err, "park w-blocked")

		past := time.Now().UTC().Add(-2 * time.Second)
		ls := f.live()
		ls.mu.Lock()
		mutateMemberForTest(ls, "w-blocked", func(m *MemberRecord) { m.LastActiveAt = past })
		mutateTaskForTest(ls, "t_consumer", func(task *TaskRecord) { task.UpdatedAt = past })
		ls.mu.Unlock()
		clearMemberAtomicActivityForTest(h.mgr, f.id, "w-blocked", wBlocked.ConversationID)
		h.ls.setStatus(wBlocked.ConversationID, "CASCADE_RUN_STATUS_IDLE")

		beforeBlocked := len(h.ls.sentFor(wBlocked.ConversationID))
		beforeBreaker := len(h.ls.sentFor(wBreaker.ConversationID))
		beforeCoord := len(h.ls.sentFor(f.coordConv))

		// Tick 1 -> Probe #1 (red): must record RedProbeFailures=1 and NOT escalate or wake w-blocked.
		wd.tick()
		wd.Join()
		waitUntil(t, 2*time.Second, "1st red probe recorded", func() bool {
			return f.state().Members["w-blocked"].RedProbeFailures == 1
		})
		wantEq(t, probes.Load(), int32(1), "1 probe after first tick")
		wantTrue(t, f.state().Members["w-blocked"].WaitingExplicit, "still parked after 1st red probe")
		wantEq(t, len(h.ls.sentFor(wBlocked.ConversationID)), beforeBlocked, "no premature wake on red build")
		wantEq(t, len(h.ls.sentFor(f.coordConv)), beforeCoord, "no escalation after single red probe")
		wantEq(t, len(h.ls.sentFor(wBreaker.ConversationID)), beforeBreaker, "no peer escalation after single red probe")

		// Tick 2 after activeStallTimeout -> Probe #2 (red): must escalate BOTH breaking peer and @coordinator.
		time.Sleep(35 * time.Millisecond)
		wd.tick()
		wd.Join()

		waitUntil(t, 2*time.Second, "breaking peer escalation wake", func() bool {
			for _, msg := range h.ls.sentFor(wBreaker.ConversationID)[beforeBreaker:] {
				if strings.Contains(msg.Prompt, "[BREAKING PACKAGE BUILD ESCALATION]") && strings.Contains(msg.Prompt, "./internal/broken") {
					return true
				}
			}
			return false
		})
		waitUntil(t, 2*time.Second, "coordinator typed wait escalation wake", func() bool {
			for _, msg := range h.ls.sentFor(f.coordConv)[beforeCoord:] {
				if strings.Contains(msg.Prompt, "[TYPED WAIT ESCALATION]") && strings.Contains(msg.Prompt, "w-breaker") {
					return true
				}
			}
			return false
		})
		wantEq(t, probes.Load(), int32(2), "2 probes before escalation")
		wantEq(t, f.state().Members["w-blocked"].RedProbeFailures, 2, "RedProbeFailures=2 persisted")
		expectSysEntry(t, f, "package_probe_escalated", func(e BoardEntry) bool {
			return e.Meta["breaking_peer"] == "w-breaker" && e.Meta["red_probe_failures"] == "2"
		}, "expected package_probe_escalated board entry")
	})

	t.Run("real_buildbroker_read_only_probe", func(t *testing.T) {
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
	})

	t.Run("max_wait_sec_not_expired_before_ttl", func(t *testing.T) {
		h := newFastHarness(t, withStoppedWatchdog())
		f := h.initSwarm("conv-coord-ttl-hold", "TTL Hold", "Do not fire before MaxWaitSec expires")
		w1 := f.spawn("w1", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", parked)
		f.task("t1", "Work task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
		f.selfClaim("t1", "w1")

		_, err := h.mgr.MarkWaitWithOptions(f.id, w1.ConversationID, WakeModeMentions, WaitOptions{
			AllowParkWithActiveLease: true,
			BlockedOnPkg:             "./internal/broken",
			MaxWaitSec:               10,
		})
		noErr(t, err, "park w1 with MaxWaitSec=10")

		past := time.Now().UTC().Add(-2 * time.Second)
		ls := f.live()
		ls.mu.Lock()
		mutateMemberForTest(ls, "w1", func(m *MemberRecord) { m.LastActiveAt = past })
		mutateTaskForTest(ls, "t1", func(task *TaskRecord) { task.UpdatedAt = past })
		ls.mu.Unlock()
		clearMemberAtomicActivityForTest(h.mgr, f.id, "w1", w1.ConversationID)

		// Even if waitingActiveTimeout is 2m default, 2s < MaxWaitSec(10s) must stay parked.
		_, _, _, stalled, _ := h.mgr.collectWatchdogSnapshotWithWaitingTimeout(time.Minute, 20*time.Millisecond, defaultWaitingActiveLeaseStallTimeout)
		wantEq(t, len(stalled), 0, "must not stall before MaxWaitSec expires")

		// Moving timestamps past 10s puts t1 into StalledActive with waitingExplicit=true.
		expired := time.Now().UTC().Add(-12 * time.Second)
		ls.mu.Lock()
		mutateMemberForTest(ls, "w1", func(m *MemberRecord) { m.LastActiveAt = expired })
		mutateTaskForTest(ls, "t1", func(task *TaskRecord) { task.UpdatedAt = expired })
		ls.mu.Unlock()
		_, _, _, stalled, _ = h.mgr.collectWatchdogSnapshotWithWaitingTimeout(time.Minute, 20*time.Millisecond, defaultWaitingActiveLeaseStallTimeout)
		wantTrue(t, len(stalled) == 1 && stalled[0].taskName == "t1" && stalled[0].waitingExplicit, "expected t1 stalled after MaxWaitSec expiry, got %+v", stalled)
	})
}

func TestPkgRecovery_NormalizeAndExtractPackages(t *testing.T) {
	if _, err := swarmruntime.NormalizeGoPkgTarget("-exec=evil"); err == nil {
		t.Fatal("expected flag injection to fail")
	}
	if _, err := swarmruntime.NormalizeGoPkgTarget("pkg;rm -rf /"); err == nil {
		t.Fatal("expected shell metacharacters to fail")
	}
	if !swarmruntime.PackageTargetsMatch("./internal/swarm", "internal/swarm/foo.go") {
		t.Fatal("expected file path in OwnedPaths to match package")
	}
	if !swarmruntime.PackageTargetsMatch("github.com/WillBeebe/nectere/internal/mcp", "./...") {
		t.Fatal("expected ./... wildcard receipt to match module package")
	}
	pkgs := ExtractGoVerifyPackages([]string{"go", "test", "-race", "-run", "TestFoo", "./internal/swarm", "./internal/mcp"})
	if len(pkgs) != 2 || pkgs[0] != "./internal/swarm" || pkgs[1] != "./internal/mcp" {
		t.Fatalf("unexpected extracted packages: %v", pkgs)
	}
	defaultPkgs := ExtractGoVerifyPackages([]string{"go", "build", "-v"})
	if len(defaultPkgs) != 1 || defaultPkgs[0] != "." {
		t.Fatalf("expected default package '.', got %v", defaultPkgs)
	}
	// Verify OwnedPaths globs (/** and /*) normalize cleanly for BlockedOnPkg matching.
	globPkgs := packagesFromOwnedPaths([]string{"internal/pkgb/**", "internal/pkgc/*", "internal/pkgd/*.go"})
	wantTrue(t, len(globPkgs) == 3, "expected 3 glob packages, got %v", globPkgs)
	wantTrue(t, swarmruntime.PackageTargetsMatch("./internal/pkgb", globPkgs[0]), "/** must match package dir")
	wantTrue(t, swarmruntime.PackageTargetsMatch("./internal/pkgb/sub", globPkgs[0]), "/** must match nested subpackage")
	wantTrue(t, swarmruntime.PackageTargetsMatch("./internal/pkgc", globPkgs[1]), "/* must match package dir")
	wantTrue(t, swarmruntime.PackageTargetsMatch("./internal/pkgd", globPkgs[2]), "/*.go must match package dir")
}

func TestWatchdog_TypedWait_RepeatParkAndEarlyWakeResetWatchdogLatches(t *testing.T) {
	t.Run("green_wake_then_repark_runs_two_red_probes_and_escalates", func(t *testing.T) {
		h := newFastHarness(t, withStoppedWatchdog())
		wd := newSwarmWatchdog(h.mgr, h.ls, 20*time.Millisecond)
		t.Cleanup(wd.Stop)
		h.mgr.watchdog = wd
		wd.SetActiveStallTimeout(25 * time.Millisecond)
		wd.SetWaitingActiveLeaseStallTimeout(50 * time.Millisecond)
		wd.SetSwarmQuiescenceTimeout(10 * time.Minute)

		var pkg1Green atomic.Bool
		pkg1Green.Store(true)
		var pkg2Probes atomic.Int32
		h.mgr.SetPkgBuildProbe(func(ctx context.Context, workspaceDir, pkg string) swarmruntime.PkgProbeResult {
			if pkg == "./pkg1" && pkg1Green.Load() {
				return swarmruntime.PkgProbeResult{Package: pkg, NormalizedPkg: pkg, Green: true, ExitCode: 0, ReceiptHash: "pkg1-green"}
			}
			pkg2Probes.Add(1)
			return swarmruntime.PkgProbeResult{Package: pkg, NormalizedPkg: pkg, Green: false, ExitCode: 2, StdoutTail: "pkg2/a.go:9: undefined: X"}
		})

		f := h.initSwarm("conv-coord-repark", "Repeat Park Watchdog", "Green wake followed by re-park on ./pkg2 still escalates after 2 red probes")
		w1 := f.spawn("w1", RoleWorker, "")
		wBreaker := f.spawn("w-breaker", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", parked)
		f.task("t1", "Consumer task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
		f.task("t_pkg2", "Breaker task", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"pkg2/**"}
			r.Witnesses = []string{"v1"}
		})
		f.selfClaim("t1", "w1")
		f.selfClaim("t_pkg2", "w-breaker")

		// Episode 1: park on ./pkg1, expire TTL, get woken by green probe.
		_, err := h.mgr.MarkWaitWithOptions(f.id, w1.ConversationID, WakeModeMentions, WaitOptions{
			AllowParkWithActiveLease: true,
			BlockedOnPkg:             "./pkg1",
			MaxWaitSec:               1,
		})
		noErr(t, err, "park 1 on ./pkg1")

		past := time.Now().UTC().Add(-3 * time.Second)
		ls := f.live()
		ls.mu.Lock()
		mutateMemberForTest(ls, "w1", func(m *MemberRecord) { m.LastActiveAt = past })
		mutateTaskForTest(ls, "t1", func(task *TaskRecord) { task.UpdatedAt = past })
		ls.mu.Unlock()
		clearMemberAtomicActivityForTest(h.mgr, f.id, "w1", w1.ConversationID)
		h.ls.setStatus(w1.ConversationID, "CASCADE_RUN_STATUS_IDLE")

		beforeGreen := len(h.ls.sentFor(w1.ConversationID))
		wd.tick()
		wd.Join()
		waitUntil(t, 2*time.Second, "w1 green wake on ./pkg1", func() bool {
			return len(h.ls.sentFor(w1.ConversationID)) > beforeGreen && !f.state().Members["w1"].WaitingExplicit
		})

		// Episode 2: re-park on SAME (t1, gen 1) waiting on ./pkg2 (red).
		_, err = h.mgr.MarkWaitWithOptions(f.id, w1.ConversationID, WakeModeMentions, WaitOptions{
			AllowParkWithActiveLease: true,
			BlockedOnPkg:             "./pkg2",
			MaxWaitSec:               1,
		})
		noErr(t, err, "park 2 on ./pkg2")

		past2 := time.Now().UTC().Add(-3 * time.Second)
		ls.mu.Lock()
		mutateMemberForTest(ls, "w1", func(m *MemberRecord) { m.LastActiveAt = past2 })
		mutateTaskForTest(ls, "t1", func(task *TaskRecord) { task.UpdatedAt = past2 })
		ls.mu.Unlock()
		clearMemberAtomicActivityForTest(h.mgr, f.id, "w1", w1.ConversationID)

		beforeBreaker := len(h.ls.sentFor(wBreaker.ConversationID))
		beforeCoord := len(h.ls.sentFor(f.coordConv))

		// Tick 1 after re-park -> Probe #1 (red): must NOT escalate yet and must NOT wedge.
		wd.tick()
		wd.Join()
		waitUntil(t, 2*time.Second, "pkg2 probe #1 recorded", func() bool {
			return f.state().Members["w1"].RedProbeFailures == 1
		})
		wantEq(t, pkg2Probes.Load(), int32(1), "expected 1 red probe on ./pkg2")
		wantEq(t, len(h.ls.sentFor(f.coordConv)), beforeCoord, "no escalation after 1st red probe")

		// Tick 2 after activeStallTimeout -> Probe #2 (red): must escalate BOTH breaking peer (matched via pkg2/**) and @coordinator.
		time.Sleep(35 * time.Millisecond)
		wd.tick()
		wd.Join()
		waitUntil(t, 2*time.Second, "breaking peer escalated on repeat park", func() bool {
			for _, msg := range h.ls.sentFor(wBreaker.ConversationID)[beforeBreaker:] {
				if strings.Contains(msg.Prompt, "[BREAKING PACKAGE BUILD ESCALATION]") && strings.Contains(msg.Prompt, "./pkg2") {
					return true
				}
			}
			return false
		})
		waitUntil(t, 2*time.Second, "coordinator escalated on repeat park", func() bool {
			for _, msg := range h.ls.sentFor(f.coordConv)[beforeCoord:] {
				if strings.Contains(msg.Prompt, "[TYPED WAIT ESCALATION]") && strings.Contains(msg.Prompt, "./pkg2") {
					return true
				}
			}
			return false
		})
		wantEq(t, pkg2Probes.Load(), int32(2), "expected exactly 2 red probes on ./pkg2")
	})

	t.Run("early_notify_wake_and_prepopulated_escalate_latch_still_run_two_probes", func(t *testing.T) {
		h := newFastHarness(t, withStoppedWatchdog())
		wd := newSwarmWatchdog(h.mgr, h.ls, 20*time.Millisecond)
		t.Cleanup(wd.Stop)
		h.mgr.watchdog = wd
		wd.SetActiveStallTimeout(25 * time.Millisecond)
		wd.SetWaitingActiveLeaseStallTimeout(50 * time.Millisecond)
		wd.SetSwarmQuiescenceTimeout(10 * time.Minute)

		var probes atomic.Int32
		h.mgr.SetPkgBuildProbe(func(ctx context.Context, workspaceDir, pkg string) swarmruntime.PkgProbeResult {
			probes.Add(1)
			return swarmruntime.PkgProbeResult{Package: pkg, NormalizedPkg: pkg, Green: false, ExitCode: 2, StdoutTail: "compile error"}
		})

		f := h.initSwarm("conv-coord-early-reset", "Early Wake Latch Reset", "Early NotifyPackageBuildRecovered clears watchdog recovery latch")
		w1 := f.spawn("w1", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", parked)
		f.task("t1", "Consumer task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
		f.selfClaim("t1", "w1")

		// Park, fail Probe #1 (sets activeRecovered), then wake early via NotifyPackageBuildRecovered.
		_, err := h.mgr.MarkWaitWithOptions(f.id, w1.ConversationID, WakeModeMentions, WaitOptions{
			AllowParkWithActiveLease: true,
			BlockedOnPkg:             "./pkg1",
			MaxWaitSec:               1,
		})
		noErr(t, err, "park on ./pkg1")
		past := time.Now().UTC().Add(-3 * time.Second)
		ls := f.live()
		ls.mu.Lock()
		mutateMemberForTest(ls, "w1", func(m *MemberRecord) { m.LastActiveAt = past })
		mutateTaskForTest(ls, "t1", func(task *TaskRecord) { task.UpdatedAt = past })
		ls.mu.Unlock()
		clearMemberAtomicActivityForTest(h.mgr, f.id, "w1", w1.ConversationID)
		h.ls.setStatus(w1.ConversationID, "CASCADE_RUN_STATUS_IDLE")

		wd.tick()
		wd.Join()
		waitUntil(t, 2*time.Second, "probe #1 on ./pkg1", func() bool {
			return f.state().Members["w1"].RedProbeFailures == 1
		})

		// Early recovery clears WaitingExplicit AND Watchdog latches.
		wantEq(t, h.mgr.NotifyPackageBuildRecovered(f.id, "", []string{"./pkg1"}, "peer fixed pkg1"), 1, "early wake")
		wantTrue(t, !f.state().Members["w1"].WaitingExplicit, "unparked by early notify")

		// Re-park on ./pkg2 AND simulate stale pre-existing activeRecovered (e.g. from prior IDLE recovery
		// before park) by directly forcing EscalateActive path via ResetActiveTaskEscalation with an old timestamp.
		_, err = h.mgr.MarkWaitWithOptions(f.id, w1.ConversationID, WakeModeMentions, WaitOptions{
			AllowParkWithActiveLease: true,
			BlockedOnPkg:             "./pkg2",
			MaxWaitSec:               1,
		})
		noErr(t, err, "re-park on ./pkg2")
		wd.ResetActiveTaskEscalation(f.id, "t1", 1, "w1", time.Now().UTC().Add(-time.Second))

		ls.mu.Lock()
		mutateMemberForTest(ls, "w1", func(m *MemberRecord) { m.LastActiveAt = past })
		mutateTaskForTest(ls, "t1", func(task *TaskRecord) { task.UpdatedAt = past })
		ls.mu.Unlock()
		clearMemberAtomicActivityForTest(h.mgr, f.id, "w1", w1.ConversationID)

		beforeCoord := len(h.ls.sentFor(f.coordConv))
		// Tick 1 enters EscalateActive (fromEscalate=true) with RedProbeFailures 0->1 -> must clear activeEscalated latch!
		wd.tick()
		wd.Join()
		waitUntil(t, 2*time.Second, "fromEscalate probe #1 recorded", func() bool {
			return f.state().Members["w1"].RedProbeFailures == 1
		})
		wantEq(t, len(h.ls.sentFor(f.coordConv)), beforeCoord, "must not escalate on 1st red probe")

		// Tick 2 after activeStallTimeout -> enters EscalateActive again for Probe #2 -> escalates @coordinator!
		time.Sleep(35 * time.Millisecond)
		wd.tick()
		wd.Join()
		waitUntil(t, 2*time.Second, "coordinator escalated after 2nd red probe from EscalateActive retry", func() bool {
			for _, msg := range h.ls.sentFor(f.coordConv)[beforeCoord:] {
				if strings.Contains(msg.Prompt, "[TYPED WAIT ESCALATION]") && strings.Contains(msg.Prompt, "./pkg2") {
					return true
				}
			}
			return false
		})
		wantEq(t, probes.Load(), int32(3), "expected 1 probe on pkg1 + 2 probes on pkg2")
	})
}
