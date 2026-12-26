package swarm

import (
	"context"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/collaboration"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestN7_AcceptanceCriteriaTruncationPointerEndToEnd(t *testing.T) {
	h := newTestHarness(t)
	longCriteria := strings.Repeat("Verify boundary handling and deterministic state transitions. ", 45) + "UNTRUNCATED_AC_TAIL_MARKER"
	wantTrue(t, len(longCriteria) > maxWakeTaskTextLen, "expected criteria > %d bytes, got %d", maxWakeTaskTextLen, len(longCriteria))

	f := h.initSwarm("conv-coord-n7-ac", "N7 AC Pointer", "Verify long acceptance_criteria wakes expose fetchable artifact digest")
	w1 := f.spawn("w1", RoleWorker, "auto", parked)
	v1 := f.spawn("v1", RoleVerifier, "auto", parked)
	f.task("t_long_ac", "Check long acceptance criteria pointer", func(r *CreateTaskRequest) {
		r.AcceptanceCriteria = longCriteria
		r.Witnesses = []string{"v1"}
	})

	f.claim("t_long_ac", "w1")
	claimMsg := h.ls.waitSentContains(t, w1.ConversationID, "nex_artifact_read", 3*time.Second)
	digestRe := regexp.MustCompile(`nex_artifact_read\(swarm_id="([^"]+)", digest="([0-9a-f]{64})"\)`)
	matches := digestRe.FindStringSubmatch(claimMsg)
	if len(matches) != 3 {
		t.Fatalf("expected nex_artifact_read(swarm_id=..., digest=...) in claim wake, got:\n%s", claimMsg)
	}
	wantEq(t, matches[1], f.id, "swarm_id in AC pointer")

	artRes, err := h.mgr.ReadArtifact(ReadArtifactRequest{SwarmID: f.id, Digest: matches[2], MaxBytes: -1})
	noErr(t, err, "ReadArtifact(AC digest)")
	wantEq(t, artRes.Content, longCriteria, "fetched AC artifact must match full untruncated criteria")
	wantContains(t, artRes.Content, "UNTRUNCATED_AC_TAIL_MARKER", "full AC marker")

	// Also exercise ProbeWatchObligation ([WATCH LEASE PROBE] at watch_port.go:1130) when w1 is waiting:
	// the lease probe wake must carry the exact same actionable nex_artifact_read digest pointer.
	mutateMemberForTest(f.live(), "w1", func(m *MemberRecord) {
		m.State = MemberStateWaiting
	})
	snapProbe := f.state()
	taskRec := snapProbe.Tasks["t_long_ac"]
	probeRes, pErr := h.mgr.ProbeWatchObligation(
		context.Background(),
		f.id,
		WatchObligationID(WatchClassReadyTask, f.id, "t_long_ac"),
		max(uint64(1), taskRec.Generation),
		max(uint64(1), taskRec.EpochHeight),
		"probe-ac-watch-1130",
	)
	noErr(t, pErr, "ProbeWatchObligation active lease AC pointer")
	wantEq(t, probeRes.Action, "rewoken", "expected watch lease probe rewake")
	watchProbeMsg := h.ls.waitSentContains(t, w1.ConversationID, "[WATCH LEASE PROBE]", 3*time.Second)
	wantContains(t, watchProbeMsg, matches[2], "watch_port active-lease probe must include AC artifact digest")

	// Submitting work report also gives local witness v1 an actionable AC fetch pointer on wake,
	// pending work, and PreInvocation delta.
	f.report("w1", "t_long_ac", "Completed work against full criteria.")
	witMsg := h.ls.waitSentContains(t, v1.ConversationID, matches[2], 3*time.Second)
	wantContains(t, witMsg, "nex_artifact_read(swarm_id=", "witness wake AC fetch pointer")

	live := f.live()
	live.mu.Lock()
	pw, _ := live.collectPendingWorkLocked(live.aggregate.Member("v1"))
	live.mu.Unlock()
	if len(pw.PendingReviews) != 1 || !strings.Contains(pw.PendingReviews[0].AcceptanceCriteria, matches[2]) {
		t.Fatalf("expected PendingReviews AC pointer with digest %s, got %+v", matches[2], pw.PendingReviews)
	}
	preDelta := h.mgr.BuildPreInvocationDelta(v1.ConversationID)
	wantContains(t, preDelta, matches[2], "PreInvocation AC fetch pointer")

	// Even with nil artifact store, fallback points to StructuredContent JSON (never vague bare prompt).
	noStore := formatWakeAcceptanceCriteriaWithStore(nil, f.id, "t_long_ac", longCriteria, maxWakeTaskTextLen)
	wantContains(t, noStore, "structuredContent.swarm.tasks", "fallback JSON pointer without artifact store")
}

func TestN7_SteeringComposerShadowedPri100AndBudgetWarnings(t *testing.T) {
	h := newTestHarness(t)
	f := h.initSwarm("conv-coord-n7-steer", "N7 Steering Warnings", "Detect same-layer op=replace pri=100 shadowing and byte budgets")
	f.spawn("w1", RoleWorker, "auto", parked)

	layer2 := 2
	r1, err := h.mgr.Steer(SteerRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, Action: "set",
		DirectiveID: "dir-p100-a", Layer: &layer2, Op: nex.SteerReplace, Priority: 100,
		Content: "Primary pri=100 directive.",
	})
	noErr(t, err, "Steer set #1")
	wantTrue(t, r1.Telemetry != nil && len(r1.Warnings) == 0, "first pri=100 set should have no warnings: %+v", r1)

	r2, err := h.mgr.Steer(SteerRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, Action: "set",
		DirectiveID: "dir-p100-b", Layer: &layer2, Op: nex.SteerReplace, Priority: 100,
		Content: "Second pri=100 replace directive.",
	})
	noErr(t, err, "Steer set #2")
	wantTrue(t, r2.Telemetry != nil && r2.Telemetry.ShadowedCount == 1 && r2.Telemetry.HighPriorityShadowed == 1, "expected 1st shadow on 2nd pri=100 replace: %+v", r2.Telemetry)
	wantContains(t, strings.Join(r2.Warnings, "\n"), "dir-p100-b", "2nd pri=100 warning immediately on set #2")
	r3, err := h.mgr.Steer(SteerRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, Action: "set",
		DirectiveID: "dir-p100-c", Layer: &layer2, Op: nex.SteerReplace, Priority: 100,
		Content: "Third pri=100 replace directive.",
	})
	noErr(t, err, "Steer set #3")

	if r3.Telemetry == nil || r3.Telemetry.ShadowedCount != 2 || r3.Telemetry.HighPriorityShadowed != 2 {
		t.Fatalf("expected ShadowedCount=2 HighPriorityShadowed=2 on 3rd pri=100 set, got %+v", r3.Telemetry)
	}
	wantContains(t, strings.Join(r3.Warnings, "\n"), "dir-p100-b", "2nd pri=100 shadowed warning on set")
	wantContains(t, strings.Join(r3.Warnings, "\n"), "dir-p100-c", "3rd pri=100 shadowed warning on set")

	comp, err := h.mgr.Steer(SteerRequest{SwarmID: f.id, CallerConvID: f.coordConv, Action: "compose", Member: "w1"})
	noErr(t, err, "Steer compose w1")
	wantEq(t, len(comp.Layers), 1, "Nexum deterministic composition keeps winning replace")
	wantEq(t, comp.Layers[0].DirectiveID, "dir-p100-a", "lexicographically first pri=100 replace wins deterministically")
	if comp.Telemetry == nil || comp.Telemetry.RenderedBytes == 0 || len(comp.Telemetry.LayerStats) != 1 || comp.Telemetry.LayerStats[0].Layer != 2 {
		t.Fatalf("expected layer budget telemetry on compose, got %+v", comp.Telemetry)
	}
	wantContains(t, strings.Join(comp.Warnings, "\n"), "HIGH-PRIORITY STEERING DROPPED", "loud pri=100 warning on compose")

	// Soft byte budget warning when rendered context exceeds DefaultSteeringSoftBudgetBytes.
	layer3 := 3
	rBig, err := h.mgr.Steer(SteerRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, Action: "set",
		DirectiveID: "dir-oversize", Layer: &layer3, Op: nex.SteerAppend, Priority: 50,
		Content: strings.Repeat("Z", collaboration.DefaultSteeringSoftBudgetBytes+128),
	})
	noErr(t, err, "Steer set oversized")
	wantTrue(t, rBig.Telemetry != nil && rBig.Telemetry.OverByteBudget, "expected OverByteBudget=true, got %+v", rBig.Telemetry)
	wantContains(t, strings.Join(rBig.Warnings, "\n"), "STEERING BUDGET WARNING", "soft budget warning")
}

func TestN7_SteeringSetMoreThan16MatchingMembersConsistentTelemetry(t *testing.T) {
	h := newTestHarness(t)
	f := h.initSwarm("conv-coord-n7-18m", "N7 >16 Members Steering", "Evaluate all matching members beyond 16 without inconsistent stats")
	for i := 1; i <= 18; i++ {
		f.spawn(fmt.Sprintf("w%02d", i), RoleWorker, "auto", parked)
	}

	layer2 := 2
	layer3 := 3
	// Scope a pri=100 directive and an oversized directive ONLY to w18 (beyond any 16-member slice).
	_, err := h.mgr.Steer(SteerRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, Action: "set",
		DirectiveID: "w18-p100", Layer: &layer2, Op: nex.SteerAppend, Priority: 100,
		Selector: &SteerSelectorInput{AgentIDs: []string{"w18"}},
		Content:  "Member 18 specific pri=100 rule.",
	})
	noErr(t, err, "Steer set w18-p100")

	_, err = h.mgr.Steer(SteerRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, Action: "set",
		DirectiveID: "w18-big", Layer: &layer3, Op: nex.SteerAppend, Priority: 50,
		Selector: &SteerSelectorInput{AgentIDs: []string{"w18"}},
		Content:  strings.Repeat("M", collaboration.DefaultSteeringSoftBudgetBytes+100),
	})
	noErr(t, err, "Steer set w18-big")

	// Set a higher-priority wide op=replace on L2 matching all 18 workers.
	// It must detect shadowing of w18-p100 on member #18 AND aggregate consistent LayerStats & OverByteBudget.
	wideRes, err := h.mgr.Steer(SteerRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, Action: "set",
		DirectiveID: "wide-replace-l2", Layer: &layer2, Op: nex.SteerReplace, Priority: 200,
		Selector: &SteerSelectorInput{Roles: []string{RoleWorker}},
		Content:  "Wide L2 replace directive.",
	})
	noErr(t, err, "Steer set wide-replace-l2")

	tel := wideRes.Telemetry
	if tel == nil {
		t.Fatal("expected non-nil Telemetry")
	}
	wantEq(t, tel.ShadowedCount, 1, "must catch shadowed w18-p100 beyond 16 members")
	wantEq(t, tel.HighPriorityShadowed, 1, "w18-p100 has HighPriority=true")
	wantEq(t, len(tel.ShadowedDirectives), 1, "exactly 1 shadowed directive")
	wantEq(t, tel.ShadowedDirectives[0].DirectiveID, "w18-p100", "shadowed directive ID")
	wantTrue(t, tel.OverByteBudget && tel.RenderedBytes > collaboration.DefaultSteeringSoftBudgetBytes,
		"expected consistent OverByteBudget=true and RenderedBytes>%d from w18 profile, got %+v", collaboration.DefaultSteeringSoftBudgetBytes, tel)

	layerShadowSum := 0
	for _, ls := range tel.LayerStats {
		layerShadowSum += ls.ShadowedCount
	}
	wantEq(t, layerShadowSum, tel.ShadowedCount, "LayerStats shadowed sum must match Telemetry.ShadowedCount")

	warnJoined := strings.Join(wideRes.Warnings, "\n")
	wantContains(t, warnJoined, "w18-p100", "warnings must name w18-p100")
	wantContains(t, warnJoined, "STEERING BUDGET WARNING", "warnings must include byte budget warning matching OverByteBudget=true")
}

func TestN6_LocalWitnessReceivesDiffBundleAndSiblingScopes(t *testing.T) {
	repoDir := initTestGitRepo(t, "pkg/owned.go", "pkg/sibling.go", "pkg/unrelated.go")
	writeTestFile(t, filepath.Join(repoDir, "pkg/owned.go"), "package pkg\nfunc Owned() string { return \"updated\" }\n")
	writeTestFile(t, filepath.Join(repoDir, "pkg/new_owned.go"), "package pkg\nfunc NewOwned() int { return 99 }\n")
	writeTestFile(t, filepath.Join(repoDir, "pkg/sibling.go"), "package pkg\nfunc Sibling() string { return \"concurrent_sibling_edit\" }\n")
	writeTestFile(t, filepath.Join(repoDir, "pkg/unrelated.go"), "package pkg\nfunc Unrelated() string { return \"secret_unrelated\" }\n")

	h := newTestHarness(t)
	auto := false
	f := h.initSwarm("conv-coord-n6-local", "N6 Local Witness Bundle", "Wire bounded diff bundle and sibling owned_paths into local witness wakes", func(r *InitSwarmRequest) {
		r.WorkspaceURIs = []string{"file://" + repoDir}
		r.AutoDispatch = &auto
	})
	f.spawn("w1", RoleWorker, "auto", parked)
	f.spawn("w2", RoleWorker, "auto", parked)
	v1 := f.spawn("v1", RoleVerifier, "auto", parked)

	f.task("t_target", "Update pkg/owned.go and add pkg/new_owned.go", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/owned.go", "pkg/new_owned.go"}
		r.Witnesses = []string{"v1"}
	})
	f.task("t_sibling", "Sibling active work in pkg/sibling.go", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/sibling.go"}
		r.Witnesses = []string{"v1"}
	})

	f.claim("t_target", "w1")
	f.claim("t_sibling", "w2")
	f.report("w1", "t_target", "Implemented pkg/owned.go and pkg/new_owned.go.")

	witMsg := h.ls.waitSentContains(t, v1.ConversationID, "Diff Bundle: diff_bundle[sha256=", 3*time.Second)
	wantContains(t, witMsg, "Diff Stat:", "local witness wake diff stat")
	wantContains(t, witMsg, "Sibling active owned_paths", "local witness wake sibling scopes header")
	wantContains(t, witMsg, "t_sibling", "local witness wake sibling task name")
	wantContains(t, witMsg, "pkg/sibling.go", "local witness wake sibling path")
	wantTrue(t, !strings.Contains(witMsg, "secret_unrelated"), "unrelated patch content must not leak into witness wake")

	bundleRe := regexp.MustCompile(`Fetch full diff bundle: ` + "`" + `nex_artifact_read\(swarm_id="([^"]+)", digest="([0-9a-f]{64})"\)` + "`")
	matches := bundleRe.FindStringSubmatch(witMsg)
	if len(matches) != 3 {
		t.Fatalf("expected fetch full diff bundle digest in witness wake, got:\n%s", witMsg)
	}
	artRes, err := h.mgr.ReadArtifact(ReadArtifactRequest{SwarmID: f.id, Digest: matches[2], MaxBytes: -1})
	noErr(t, err, "ReadArtifact(N6 diff bundle)")
	wantContains(t, artRes.Content, "diff --git a/pkg/owned.go b/pkg/owned.go", "scoped tracked diff in bundle")
	wantContains(t, artRes.Content, "pkg/new_owned.go", "untracked owned file in bundle")
	wantContains(t, artRes.Content, "t_sibling", "sibling task scope in bundle")
	wantTrue(t, !strings.Contains(artRes.Content, "secret_unrelated"), "unrelated file must not appear in staged bundle")

	preDelta := h.mgr.BuildPreInvocationDelta(v1.ConversationID)
	wantContains(t, preDelta, "Diff Bundle: diff_bundle[sha256=", "PreInvocation witness diff bundle")
	wantContains(t, preDelta, "t_sibling", "PreInvocation sibling active owned_paths")
	wantContains(t, preDelta, matches[2], "PreInvocation diff bundle digest")
}

func TestN2_Issue214MissedAutoReclaimWakeRecoveredEndToEnd(t *testing.T) {
	h := newTestHarness(t)
	h.ls.setStatus("conv-coord-214", "CASCADE_RUN_STATUS_IDLE")
	f := h.initSwarm("conv-coord-214", "Issue 214 Recovery", "Verify claim/reclaim deliveryKey, freshStatus, and exhausted PendingWakeSeq recovery")
	w1 := f.spawn("w1", RoleWorker, "auto", parked)
	f.spawn("v1", RoleVerifier, "auto", parked)

	f.task("t_214", "Fix target behavior", func(r *CreateTaskRequest) {
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_214", "w1")
	w1ClaimSent := h.ls.waitSentContains(t, w1.ConversationID, "t_214", 3*time.Second)
	wantContains(t, w1ClaimSent, "t_214", "initial claim wake")

	f.report("w1", "t_214", "Initial report")
	f.review("v1", "t_214", true, "Needs edge-case handling")

	// Auto-reclaim assigns gen 2 to w1 with deterministic claim deliveryKey and freshStatus=true.
	reclaimed := f.resolve("t_214", "reject", "Handle edge case per @v1", func(r *ResolveTaskRequest) { r.AutoReclaim = true })
	wantEq(t, reclaimed.Generation, uint64(2), "gen incremented on auto_reclaim")
	reclaimMsg := h.ls.waitSentContains(t, w1.ConversationID, "Handle edge case per @v1", 3*time.Second)
	wantContains(t, reclaimMsg, "t_214", "reclaim wake delivered to w1")

	allWakes := h.ls.sentFor(w1.ConversationID)
	lastWake := allWakes[len(allWakes)-1]
	wantContains(t, lastWake.ClientMessageID, "-claim-t_214-g2", "deterministic claim deliveryKey")

	// Simulate an exhausted/dropped local worker PendingWakeSeq with no active WakeRouter timer:
	// (a) FlushPendingMemberWake recovers it cleanly when Stop fires, and
	// (b) CheckStrandedSwarmsForTests also recovers it cleanly for local workers.
	ls := f.live()
	beforeCount := len(h.ls.sentFor(w1.ConversationID))
	ls.mu.Lock()
	missedSeq := ls.aggregate.BoardSeq() + 7
	ls.mu.Unlock()
	mutateMemberForTest(ls, "w1", func(m *MemberRecord) {
		m.PendingWakeSeq = missedSeq
		m.LastReadSeq = 0
		m.LastWokenSeq = 0
	})

	wantTrue(t, !h.mgr.waker.Pending(f.id, "w1"), "expected no active WakeRouter timer before recovery")
	wantTrue(t, h.mgr.FlushPendingMemberWake(w1.ConversationID), "FlushPendingMemberWake should schedule recovery wake")
	waitFor(t, 3*time.Second, "recovered wake delivered via FlushPendingMemberWake", func() bool {
		return len(h.ls.sentFor(w1.ConversationID)) > beforeCount
	})
	msgs := h.ls.sentFor(w1.ConversationID)
	wantContains(t, msgs[len(msgs)-1].Prompt, "t_214", "recovered flush prompt names active task")

	// Also verify CheckStrandedSwarmsForTests recovers an exhausted worker PendingWakeSeq directly.
	beforeStrandedCount := len(h.ls.sentFor(w1.ConversationID))
	ls.mu.Lock()
	missedSeq2 := ls.aggregate.BoardSeq() + 11
	ls.mu.Unlock()
	mutateMemberForTest(ls, "w1", func(m *MemberRecord) {
		m.PendingWakeSeq = missedSeq2
		m.LastReadSeq = 0
		m.LastWokenSeq = 0
	})
	wantTrue(t, !h.mgr.waker.Pending(f.id, "w1"), "expected no active WakeRouter timer before stranded recovery sweep")
	h.mgr.CheckStrandedSwarmsForTests(context.Background(), time.Now().UTC())
	waitFor(t, 3*time.Second, "recovered wake delivered via CheckStrandedSwarmsForTests", func() bool {
		return len(h.ls.sentFor(w1.ConversationID)) > beforeStrandedCount
	})
}
