package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

func initTestGitRepoForWorktrees(t *testing.T) string {
	t.Helper()
	repo := t.TempDir()
	run := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Nectere Test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Nectere Test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, out)
		}
	}
	run("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(repo, "README.md"), []byte("hello\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	run("add", "README.md")
	run("commit", "-m", "initial commit")
	return repo
}

func mintExecTokenForTestMember(t *testing.T, iss *execauth.Issuer, snap *swarm.SwarmSnapshot, memberName string) string {
	t.Helper()
	mem := snap.Members[memberName]
	if mem == nil {
		t.Fatalf("member %q not found in swarm %s", memberName, snap.SwarmID)
	}
	tok, _, err := iss.Mint(execauth.MintRequest{
		SwarmID:        snap.SwarmID,
		MemberName:     mem.Name,
		Role:           mem.Role,
		PublicID:       mem.PublicID,
		ConversationID: mem.ConversationID,
		TTL:            10 * time.Minute,
	})
	if err != nil {
		t.Fatalf("Mint exec token for %s: %v", memberName, err)
	}
	return tok
}

func doReqWithHeaders(t *testing.T, h http.Handler, method, path string, body any, headers map[string]string) (int, []byte) {
	t.Helper()
	var bodyReader *strings.Reader
	hasBody := false
	switch v := body.(type) {
	case nil:
		bodyReader = strings.NewReader("")
	case string:
		bodyReader = strings.NewReader(v)
		hasBody = v != ""
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		bodyReader = strings.NewReader(string(raw))
		hasBody = true
	}
	req, err := http.NewRequest(method, path, bodyReader)
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, path, err)
	}
	if hasBody {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code, rec.Body.Bytes()
}

func waitForImmediateSwarmSSE(t *testing.T, sse *sseTestClient, wantSwarmID, wantAction string, maxWait time.Duration) {
	t.Helper()
	type sseOutcome struct {
		evName string
		data   string
		err    error
	}
	deadline := time.Now().Add(maxWait)
	for {
		rem := time.Until(deadline)
		if rem <= 0 {
			t.Fatalf("timed out waiting for immediate SSE event action=%q swarm=%s", wantAction, wantSwarmID)
		}
		ch := make(chan sseOutcome, 1)
		go func() {
			ev, data, err := readSSEEvent(t, sse.br)
			ch <- sseOutcome{evName: ev, data: data, err: err}
		}()
		select {
		case out := <-ch:
			if out.err != nil {
				t.Fatalf("readSSEEvent failed waiting for action=%q: %v", wantAction, out.err)
			}
			if out.evName != "swarm" {
				continue
			}
			var payload struct {
				SwarmID string `json:"swarm_id"`
				Action  string `json:"action"`
			}
			if json.Unmarshal([]byte(out.data), &payload) == nil && payload.SwarmID == wantSwarmID && payload.Action == wantAction {
				return
			}
		case <-time.After(rem):
			t.Fatalf("timed out after %v waiting for SSE swarm action=%q", maxWait, wantAction)
		}
	}
}

func TestDagSurgeryEndpoints_ProgressParityAndOrphanHints(t *testing.T) {
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "tok-surgery-parity"
		c.LS = &tkStubLS{idle: true}
	})
	coordConv := "conv-coord-parity"
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "DAG Surgery Parity Swarm",
		GoalPurpose:       "Verify ComputeEffectiveTaskStats parity & orphan hints",
		CoordinatorConvID: coordConv,
	})
	w1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: swarm.RoleWorker, Brief: "worker",
	})
	v1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1", Role: swarm.RoleVerifier, Brief: "verifier", StartParked: true,
	})
	tryV(h.Swarms.CreateTasksBatch(snap.SwarmID, coordConv, []swarm.CreateTaskRequest{
		{Name: "t_done", Purpose: "Implement pkg/a", OwnedPaths: []string{"pkg/a/a.go"}, Witnesses: []string{"v1"}},
		{Name: "t_orphan", Purpose: "Duplicate pkg/a work", OwnedPaths: []string{"pkg/a/a.go"}, Witnesses: []string{"v1"}},
		{Name: "t_after_orphan", Purpose: "Depends on t_orphan", DependsOn: []swarm.PendingTaskDep{{TaskName: "t_orphan"}}, Witnesses: []string{"v1"}},
		{Name: "t_hold_me", Purpose: "Holdable task", OwnedPaths: []string{"pkg/b/b.go"}, Witnesses: []string{"v1"}},
	}))(t, "CreateTasksBatch")

	// Complete & accept t_done so t_orphan is 100% covered by an accepted sibling.
	tryV(h.Swarms.ClaimTask(swarm.ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "t_done", Assignee: "w1"}))(t, "ClaimTask(t_done)")
	tryV(h.Swarms.ReportWork(swarm.ReportWorkRequest{SwarmID: snap.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_done", Content: "done", Summary: "done"}))(t, "ReportWork(t_done)")
	tryV(h.Swarms.WitnessReview(swarm.WitnessReviewRequest{SwarmID: snap.SwarmID, CallerConvID: v1.ConversationID, TaskName: "t_done", Assessment: "ok"}))(t, "WitnessReview(t_done)")
	tryV(h.Swarms.ResolveTask(swarm.ResolveTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "t_done", Outcome: "accept"}))(t, "ResolveTask(t_done)")

	// GET /api/swarms/{id} must attach effective_stats and orphan_hints flagging t_orphan.
	var detail struct {
		Swarm          *swarm.SwarmSnapshot     `json:"swarm"`
		ReadyTasks     []string                 `json:"ready_tasks"`
		EffectiveStats swarm.EffectiveTaskStats `json:"effective_stats"`
		OrphanHints    []swarm.OrphanTaskHint   `json:"orphan_hints"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/swarms/"+snap.SwarmID, nil, &detail); code != http.StatusOK {
		t.Fatalf("GET /api/swarms/{id} status=%d, want 200", code)
	}
	if detail.EffectiveStats.TotalTasks != 4 || detail.EffectiveStats.EffectiveTotal != 4 || detail.EffectiveStats.Accepted != 1 {
		t.Fatalf("unexpected initial effective_stats: %+v", detail.EffectiveStats)
	}
	if len(detail.OrphanHints) != 1 || detail.OrphanHints[0].TaskName != "t_orphan" ||
		len(detail.OrphanHints[0].CoveredByTasks) != 1 || detail.OrphanHints[0].CoveredByTasks[0] != "t_done" {
		t.Fatalf("expected orphan_hints for t_orphan covered by t_done, got %+v", detail.OrphanHints)
	}

	// GET /api/conversations/{convId}/swarm also carries effective_stats and orphan_hints.
	var byConv struct {
		EffectiveStats swarm.EffectiveTaskStats `json:"effective_stats"`
		OrphanHints    []swarm.OrphanTaskHint   `json:"orphan_hints"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/conversations/"+coordConv+"/swarm", nil, &byConv); code != http.StatusOK {
		t.Fatalf("GET /api/conversations/{convId}/swarm status=%d, want 200", code)
	}
	if len(byConv.OrphanHints) != 1 || byConv.EffectiveStats.EffectiveTotal != 4 {
		t.Fatalf("unexpected by-conversation effective_stats/orphan_hints: %+v", byConv)
	}

	// Skip t_orphan as superseded by t_done with cascade=true -> auto-bypasses t_after_orphan.
	tryV(h.Swarms.SkipTask(swarm.SkipTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "t_orphan",
		SupersededBy: []string{"t_done"}, Cascade: true, Reason: "covered by t_done",
	}))(t, "SkipTask(t_orphan)")
	// Pause the swarm to verify paused=true surfaces in GET /api/swarms.
	tryV(h.Swarms.SetSwarmPaused(snap.SwarmID, coordConv, true, "operator hold"))(t, "SetSwarmPaused")
	tryV(h.Swarms.SetSwarmArchived(snap.SwarmID, true))(t, "SetSwarmArchived")

	// GET /api/swarms must match swarm.ComputeEffectiveTaskStats(snap) exactly.
	var listResp struct {
		Swarms []struct {
			SwarmID            string   `json:"swarm_id"`
			TaskCount          int      `json:"task_count"`
			AcceptedTasks      int      `json:"accepted_tasks"`
			EffectiveTaskCount int      `json:"effective_task_count"`
			SkippedTasks       int      `json:"skipped_tasks"`
			ActiveTasks        int      `json:"active_tasks"`
			BlockedTasks       int      `json:"blocked_tasks"`
			FailedTasks        int      `json:"failed_tasks"`
			IssueCount         int      `json:"issue_count"`
			Archived           bool     `json:"archived"`
			Paused             bool     `json:"paused"`
			TaskBuckets        []string `json:"task_buckets"`
		} `json:"swarms"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/swarms", nil, &listResp); code != http.StatusOK || len(listResp.Swarms) != 1 {
		t.Fatalf("GET /api/swarms code=%d resp=%+v", code, listResp)
	}
	got := listResp.Swarms[0]
	liveSnap, _ := h.Swarms.GetSwarm(snap.SwarmID)
	wantEff := swarm.ComputeEffectiveTaskStats(liveSnap)
	if got.TaskCount != 4 || got.AcceptedTasks != 1 || got.EffectiveTaskCount != 2 || got.SkippedTasks != 2 ||
		got.ActiveTasks != wantEff.Active || got.BlockedTasks != 0 || got.FailedTasks != 0 || got.IssueCount != 0 ||
		!got.Archived || !got.Paused {
		t.Fatalf("GET /api/swarms progress mismatch: got=%+v wantEff=%+v", got, wantEff)
	}
	if len(got.TaskBuckets) != 2 || got.TaskBuckets[0] != "ok" || got.TaskBuckets[1] != "pending" {
		t.Fatalf("expected lineage-aware active task_buckets [ok pending], got %v", got.TaskBuckets)
	}

	// Verify effective_task_count=0 is explicitly serialized (not omitted) when all tasks are skipped.
	snapAllSkip := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "All Skipped Swarm", GoalPurpose: "Verify effective_task_count:0 JSON key", CoordinatorConvID: "conv-coord-allskip",
	})
	tryV(h.Swarms.CreateTask(swarm.CreateTaskRequest{SwarmID: snapAllSkip.SwarmID, CallerConvID: "conv-coord-allskip", Name: "only_task", Purpose: "skip me"}))(t, "CreateTask")
	tryV(h.Swarms.SkipTask(swarm.SkipTaskRequest{SwarmID: snapAllSkip.SwarmID, CallerConvID: "conv-coord-allskip", TaskName: "only_task"}))(t, "SkipTask")

	rec := h.doRec(http.MethodGet, "/api/swarms", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/swarms code=%d", rec.Code)
	}
	var rawList struct {
		Swarms []map[string]any `json:"swarms"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &rawList); err != nil {
		t.Fatalf("unmarshal raw swarms: %v", err)
	}
	foundZero := false
	for _, m := range rawList.Swarms {
		if m["swarm_id"] == snapAllSkip.SwarmID {
			v, exists := m["effective_task_count"]
			if !exists || v != float64(0) {
				t.Fatalf("expected explicit effective_task_count=0 key, got exists=%v val=%v", exists, v)
			}
			if m["skipped_tasks"] != float64(1) {
				t.Fatalf("expected skipped_tasks=1, got %v", m["skipped_tasks"])
			}
			foundZero = true
		}
	}
	if !foundZero {
		t.Fatalf("all-skipped swarm %s missing from GET /api/swarms", snapAllSkip.SwarmID)
	}
}

func TestDagSurgeryEndpoints_OperatorActionsAndImmediateSSE(t *testing.T) {
	hmacKey := "test-hmac-key-dag-surgery-32bytes!!"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "tok-surgery-ops"
		c.HMACKey = hmacKey
		c.LS = &tkStubLS{idle: true}
	})
	h.Swarms.SetExecAuthIssuer(iss)
	// Keep default 150ms coalesce window to prove Immediate=true bypasses coalescing cleanly.
	ts := mustLiveServer(t, h.Handler)

	coordConv := "conv-coord-ops"
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "DAG Surgery Operator Actions",
		GoalPurpose:       "Verify all 5 operator POST endpoints, SSE broadcast, auth, and proofs",
		CoordinatorConvID: coordConv,
	})
	_ = mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: swarm.RoleWorker, Brief: "worker",
	})
	_ = mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1", Role: swarm.RoleVerifier, Brief: "verifier", StartParked: true,
	})
	tryV(h.Swarms.CreateTasksBatch(snap.SwarmID, coordConv, []swarm.CreateTaskRequest{
		{Name: "t_ref", Purpose: "Reference task", OwnedPaths: []string{"pkg/ref.go"}, Witnesses: []string{"v1"}},
		{Name: "t_hold", Purpose: "Hold/resume task", OwnedPaths: []string{"pkg/hold.go"}, Witnesses: []string{"v1"}},
		{Name: "t_skip", Purpose: "Skip task", OwnedPaths: []string{"pkg/skip.go"}, Witnesses: []string{"v1"}},
		{Name: "t_skip_child", Purpose: "Depends on t_skip", DependsOn: []swarm.PendingTaskDep{{TaskName: "t_skip"}}, Witnesses: []string{"v1"}},
		{Name: "t_cancel", Purpose: "Active cancellable task", OwnedPaths: []string{"pkg/cancel.go"}, Witnesses: []string{"v1"}},
		{Name: "t_cancel_child", Purpose: "Depends on t_cancel", DependsOn: []swarm.PendingTaskDep{{TaskName: "t_cancel"}}, Witnesses: []string{"v1"}},
	}))(t, "CreateTasksBatch")
	tryV(h.Swarms.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "t_cancel", Assignee: "w1",
	}))(t, "ClaimTask(t_cancel)")

	curSnap, _ := h.Swarms.GetSwarm(snap.SwarmID)
	workerExecTok := mintExecTokenForTestMember(t, iss, curSnap, "w1")

	// Auth matrix: unauthenticated -> 401; worker exec token -> 403 Forbidden on ALL 5 operator routes.
	opPaths := []string{
		"/api/swarms/" + snap.SwarmID + "/tasks/t_hold/hold",
		"/api/swarms/" + snap.SwarmID + "/tasks/t_hold/resume",
		"/api/swarms/" + snap.SwarmID + "/tasks/t_skip/skip",
		"/api/swarms/" + snap.SwarmID + "/tasks/t_cancel/cancel",
		"/api/swarms/" + snap.SwarmID + "/archive",
	}
	for _, p := range opPaths {
		if code, _ := doReqWithHeaders(t, h.Handler, http.MethodPost, p, map[string]any{}, nil); code != http.StatusUnauthorized {
			t.Fatalf("unauthenticated POST %s = %d, want 401", p, code)
		}
		if code, _ := doReqWithHeaders(t, h.Handler, http.MethodPost, p, map[string]any{}, map[string]string{
			"Authorization": "Bearer " + workerExecTok,
		}); code != http.StatusForbidden {
			t.Fatalf("exec-token POST %s = %d, want 403", p, code)
		}
	}

	// Open filtered SSE stream for this swarm.
	sseClient := &http.Client{}
	sse := openSSEStream(t, sseClient, ts.URL, h.Token, 10*time.Second)
	defer sse.close()
	waitActiveCount(t, h.Srv.events, 1, 2*time.Second)

	type taskOpResp struct {
		Task           *swarm.TaskRecord        `json:"task"`
		Swarm          *swarm.SwarmSnapshot     `json:"swarm"`
		ReadyTasks     []string                 `json:"ready_tasks"`
		EffectiveStats swarm.EffectiveTaskStats `json:"effective_stats"`
		OrphanHints    []swarm.OrphanTaskHint   `json:"orphan_hints"`
	}

	// 1) POST /tasks/{name}/hold
	var holdResp taskOpResp
	if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/swarms/"+snap.SwarmID+"/tasks/t_hold/hold",
		map[string]any{"reason": "wait for API freeze"}, &holdResp); code != http.StatusOK {
		t.Fatalf("hold status=%d, want 200", code)
	}
	if holdResp.Task == nil || holdResp.Task.Status != swarm.TaskStatusWaitingHold || holdResp.Task.HoldReason != "wait for API freeze" {
		t.Fatalf("unexpected hold response: %+v", holdResp.Task)
	}
	waitForImmediateSwarmSSE(t, sse, snap.SwarmID, "task_held", 2*time.Second)

	// 2) POST /tasks/{name}/resume
	var resumeResp taskOpResp
	if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/swarms/"+snap.SwarmID+"/tasks/t_hold/resume",
		map[string]any{"reason": "API frozen"}, &resumeResp); code != http.StatusOK {
		t.Fatalf("resume status=%d, want 200", code)
	}
	if resumeResp.Task == nil || resumeResp.Task.Status != swarm.TaskStatusUnclaimed {
		t.Fatalf("unexpected resume response: %+v", resumeResp.Task)
	}
	waitForImmediateSwarmSSE(t, sse, snap.SwarmID, "task_resumed", 2*time.Second)

	// Resuming a non-held task must fail with 400.
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+snap.SwarmID+"/tasks/t_hold/resume", map[string]any{}, nil); code != http.StatusBadRequest {
		t.Fatalf("resume non-held task = %d, want 400", code)
	}

	// 3) POST /tasks/{name}/skip (with superseded_by + cascade=true)
	var skipResp taskOpResp
	if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/swarms/"+snap.SwarmID+"/tasks/t_skip/skip",
		map[string]any{"reason": "superseded by t_ref", "superseded_by": []string{"t_ref"}, "cascade": true}, &skipResp); code != http.StatusOK {
		t.Fatalf("skip status=%d, want 200", code)
	}
	if skipResp.Task == nil || skipResp.Task.Status != swarm.TaskStatusSuperseded || skipResp.Task.LifecycleReceipt == nil {
		t.Fatalf("unexpected skip response: %+v", skipResp.Task)
	}
	if skipResp.Swarm == nil || skipResp.Swarm.Tasks["t_skip_child"].Status != swarm.TaskStatusBypassed {
		t.Fatalf("expected t_skip_child bypassed on cascade, got %+v", skipResp.Swarm.Tasks["t_skip_child"])
	}
	waitForImmediateSwarmSSE(t, sse, snap.SwarmID, "task_superseded", 2*time.Second)

	// Plain skip without superseded_by on t_hold -> status=skipped, action=task_skipped.
	var plainSkipResp taskOpResp
	if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/swarms/"+snap.SwarmID+"/tasks/t_hold/skip",
		map[string]any{"reason": "no longer needed"}, &plainSkipResp); code != http.StatusOK {
		t.Fatalf("plain skip status=%d, want 200", code)
	}
	if plainSkipResp.Task == nil || plainSkipResp.Task.Status != swarm.TaskStatusSkipped {
		t.Fatalf("unexpected plain skip status: %+v", plainSkipResp.Task)
	}
	waitForImmediateSwarmSSE(t, sse, snap.SwarmID, "task_skipped", 2*time.Second)

	// Skipping an active task must fail with 400.
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+snap.SwarmID+"/tasks/t_cancel/skip", map[string]any{}, nil); code != http.StatusBadRequest {
		t.Fatalf("skip active task = %d, want 400", code)
	}

	// 4) POST /tasks/{name}/cancel on active task with cascade=true
	var cancelResp taskOpResp
	if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/swarms/"+snap.SwarmID+"/tasks/t_cancel/cancel",
		map[string]any{"reason": "abort track", "cascade": true}, &cancelResp); code != http.StatusOK {
		t.Fatalf("cancel status=%d, want 200", code)
	}
	if cancelResp.Task == nil || cancelResp.Task.Status != swarm.TaskStatusCancelled || cancelResp.Task.Lease != nil || cancelResp.Task.LifecycleReceipt == nil {
		t.Fatalf("unexpected cancel response: %+v", cancelResp.Task)
	}
	if cancelResp.Swarm == nil || cancelResp.Swarm.Tasks["t_cancel_child"].Status != swarm.TaskStatusBypassed {
		t.Fatalf("expected t_cancel_child bypassed on cancel cascade, got %+v", cancelResp.Swarm.Tasks["t_cancel_child"])
	}
	if cancelResp.EffectiveStats.Skipped != 5 || cancelResp.EffectiveStats.EffectiveTotal != 1 {
		t.Fatalf("unexpected effective_stats after surgery: %+v", cancelResp.EffectiveStats)
	}
	waitForImmediateSwarmSSE(t, sse, snap.SwarmID, "task_cancelled", 2*time.Second)

	// 5) POST /archive (true, false, and default empty body -> true)
	type archiveRespT struct {
		Summary        *swarm.SwarmSummary      `json:"summary"`
		Archived       bool                     `json:"archived"`
		Swarm          *swarm.SwarmSnapshot     `json:"swarm"`
		EffectiveStats swarm.EffectiveTaskStats `json:"effective_stats"`
	}
	var archResp archiveRespT
	if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/swarms/"+snap.SwarmID+"/archive",
		map[string]any{"archived": true}, &archResp); code != http.StatusOK || !archResp.Archived || archResp.Summary == nil || !archResp.Summary.Archived {
		t.Fatalf("archive(true) code=%d resp=%+v", code, archResp)
	}
	waitForImmediateSwarmSSE(t, sse, snap.SwarmID, "swarm_archived", 2*time.Second)

	var archFalseResp archiveRespT
	if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/swarms/"+snap.SwarmID+"/archive",
		map[string]any{"archived": false}, &archFalseResp); code != http.StatusOK || archFalseResp.Archived || archFalseResp.Summary == nil || archFalseResp.Summary.Archived {
		t.Fatalf("archive(false) code=%d resp=%+v", code, archFalseResp)
	}
	waitForImmediateSwarmSSE(t, sse, snap.SwarmID, "swarm_archived", 2*time.Second)

	var archDefaultResp archiveRespT
	if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/swarms/"+snap.SwarmID+"/archive",
		map[string]any{}, &archDefaultResp); code != http.StatusOK || !archDefaultResp.Archived || archDefaultResp.Summary == nil || !archDefaultResp.Summary.Archived {
		t.Fatalf("archive({}) default true code=%d resp=%+v", code, archDefaultResp)
	}
	waitForImmediateSwarmSSE(t, sse, snap.SwarmID, "swarm_archived", 2*time.Second)

	// Malformed JSON -> 400; unknown task/swarm -> 404.
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+snap.SwarmID+"/tasks/t_ref/hold", "{bad-json", nil); code != http.StatusBadRequest {
		t.Fatalf("malformed JSON hold = %d, want 400", code)
	}
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+snap.SwarmID+"/tasks/does_not_exist/skip", map[string]any{}, nil); code != http.StatusNotFound {
		t.Fatalf("unknown task skip = %d, want 404", code)
	}
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/swm-unknown/archive", map[string]any{"archived": true}, nil); code != http.StatusNotFound {
		t.Fatalf("unknown swarm archive = %d, want 404", code)
	}

	// Offline proof verification must stay green with signed lifecycle receipts.
	var verifyRep struct {
		AllVerified bool `json:"all_verified"`
	}
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+snap.SwarmID+"/verify", map[string]any{"raw": false}, &verifyRep); code != http.StatusOK || !verifyRep.AllVerified {
		t.Fatalf("POST /verify after DAG surgery code=%d all_verified=%v", code, verifyRep.AllVerified)
	}
}

func TestPhase0Server_BuildBrokerVerifyRunEndpoint(t *testing.T) {
	hmacKey := "test-hmac-key-verify-run-32bytes!!!"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "tok-broker-api"
		c.HMACKey = hmacKey
		c.LS = &tkStubLS{idle: true}
	})
	h.Swarms.SetExecAuthIssuer(iss)

	wsDir := t.TempDir()

	// 1) Fail-closed 503 when broker is nil.
	if code := h.recJSON(t, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsDir, "argv": []string{"go", "version"},
	}, nil); code != http.StatusServiceUnavailable {
		t.Fatalf("POST /api/verify/run with nil broker = %d, want 503", code)
	}

	// 2) Wire broker via SetBuildBroker.
	var runCount atomic.Int32
	broker, err := buildbroker.NewBroker(buildbroker.Config{
		RunnerID: "test-broker-runner",
		HomeDir:  t.TempDir(),
		TreeHashProvider: func(_ context.Context, _ string) (string, string, error) {
			return "deadbeef1234", "treehash-abc123", nil
		},
		PkgClosureProvider: func(_ context.Context, _ string, _ []string) (string, error) {
			return "closure-xyz", nil
		},
		Runner: func(_ context.Context, spec buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
			n := runCount.Add(1)
			msg := "ok run #" + string(rune('0'+n)) + "\n"
			sum := sha256.Sum256([]byte(msg))
			return buildbroker.ExecOutput{
				ExitCode:     0,
				StdoutSHA256: hex.EncodeToString(sum[:]),
				StdoutTail:   msg,
				StdoutBytes:  int64(len(msg)),
				DurationMs:   12,
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	t.Cleanup(func() { _ = broker.Close() })
	h.Srv.SetBuildBroker(broker)

	// Unauthenticated must be rejected (401).
	if code, _ := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsDir, "argv": []string{"go", "version"},
	}, nil); code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated POST /api/verify/run = %d, want 401", code)
	}

	// Sidecar token execution -> signed ExecutionReceipt + P2C pure_pinned cache hit + force_refresh.
	var r1 buildbroker.RunResult
	if code := h.recJSON(t, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsDir,
		"argv":          []string{"go", "test", "./..."},
		"env":           map[string]string{"CGO_ENABLED": "0"},
		"timeout_sec":   30,
		"run_class":     "pure_pinned",
		"scope":         "test-scope",
	}, &r1); code != http.StatusOK {
		t.Fatalf("1st POST /api/verify/run = %d, want 200", code)
	}
	if r1.CacheHit || runCount.Load() != 1 {
		t.Fatalf("expected fresh run (cache_hit=false, runs=1), got hit=%v runs=%d", r1.CacheHit, runCount.Load())
	}
	if err := buildbroker.VerifyExecutionReceipt(r1.Receipt, broker.PublicKey()); err != nil {
		t.Fatalf("VerifyExecutionReceipt failed: %v", err)
	}

	// 2nd identical pure_pinned call hits cache.
	var r2 buildbroker.RunResult
	if code := h.recJSON(t, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir":   wsDir,
		"argv":            []string{"go", "test", "./..."},
		"env":             map[string]string{"CGO_ENABLED": "0"},
		"timeout_seconds": 30,
		"run_class":       "pure_pinned",
		"scope":           "test-scope",
	}, &r2); code != http.StatusOK || !r2.CacheHit || runCount.Load() != 1 {
		t.Fatalf("expected cache hit on 2nd call: code=%d hit=%v runs=%d", code, r2.CacheHit, runCount.Load())
	}

	// force_refresh=true bypasses cache.
	var r3 buildbroker.RunResult
	if code := h.recJSON(t, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsDir,
		"argv":          []string{"go", "test", "./..."},
		"env":           map[string]string{"CGO_ENABLED": "0"},
		"run_class":     "pure_pinned",
		"scope":         "test-scope",
		"force_refresh": true,
	}, &r3); code != http.StatusOK || r3.CacheHit || runCount.Load() != 2 {
		t.Fatalf("expected force_refresh cache bypass: code=%d hit=%v runs=%d", code, r3.CacheHit, runCount.Load())
	}

	// PascalCase buildbroker.RunRequest + bypass_cache works too.
	var r4 buildbroker.RunResult
	if code := h.recJSON(t, http.MethodPost, "/api/verify/run", buildbroker.RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "test", "./..."},
		Env:          map[string]string{"CGO_ENABLED": "0"},
		Timeout:      15 * time.Second,
		BypassCache:  true,
		RunClass:     buildbroker.RunClassPurePinned,
		Scope:        "test-scope",
	}, &r4); code != http.StatusOK || r4.CacheHit || runCount.Load() != 3 {
		t.Fatalf("expected direct buildbroker.RunRequest bypass: code=%d hit=%v runs=%d", code, r4.CacheHit, runCount.Load())
	}

	// Worker & read-only verifier NECTERE_EXEC_TOKEN must BOTH succeed on POST /api/verify/run!
	coordConv := "conv-coord-broker-auth"
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Broker Auth Swarm", GoalPurpose: "Test worker & verifier exec tokens", CoordinatorConvID: coordConv,
	})
	_ = mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: swarm.RoleWorker, Brief: "worker",
	})
	_ = mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1", Role: swarm.RoleVerifier, Brief: "verifier", StartParked: true,
	})
	curSnap, _ := h.Swarms.GetSwarm(snap.SwarmID)
	workerTok := mintExecTokenForTestMember(t, iss, curSnap, "w1")
	verifierTok := mintExecTokenForTestMember(t, iss, curSnap, "v1")

	for label, hdrs := range map[string]map[string]string{
		"worker-bearer":   {"Authorization": "Bearer " + workerTok},
		"verifier-header": {execauth.HeaderExecToken: verifierTok},
		"verifier-dual":   {"Authorization": "Bearer " + verifierTok, execauth.HeaderExecToken: verifierTok},
	} {
		code, raw := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
			"workspace_dir": wsDir, "argv": []string{"go", "test", "./..."}, "env": map[string]string{"CGO_ENABLED": "0"}, "timeout_ms": 5000,
		}, hdrs)
		if code != http.StatusOK {
			t.Fatalf("%s POST /api/verify/run = %d body=%s", label, code, string(raw))
		}
		var rr buildbroker.RunResult
		if err := json.Unmarshal(raw, &rr); err != nil {
			t.Fatalf("%s unmarshal RunResult: %v", label, err)
		}
		if err := buildbroker.VerifyExecutionReceipt(rr.Receipt, broker.PublicKey()); err != nil {
			t.Fatalf("%s receipt verification failed: %v", label, err)
		}
	}

	// Conflicting dual headers and malformed/tampered exec tokens must fail closed (401).
	for label, hdrs := range map[string]map[string]string{
		"conflicting-dual": {"Authorization": "Bearer " + workerTok, execauth.HeaderExecToken: verifierTok},
		"malformed-hdr":    {execauth.HeaderExecToken: "not-an-exec-token"},
		"tampered-bearer":  {"Authorization": "Bearer " + workerTok + "tamper"},
	} {
		if code, _ := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
			"workspace_dir": wsDir, "argv": []string{"go", "version"},
		}, hdrs); code != http.StatusUnauthorized {
			t.Fatalf("%s POST /api/verify/run = %d, want 401", label, code)
		}
	}

	// Killed member's exec token must fail closed (401).
	tryV(h.Swarms.KillMember(context.Background(), snap.SwarmID, coordConv, "w1", true))(t, "KillMember(w1)")
	if code, _ := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsDir, "argv": []string{"go", "version"},
	}, map[string]string{"Authorization": "Bearer " + workerTok}); code != http.StatusUnauthorized {
		t.Fatalf("killed member exec token POST /api/verify/run = %d, want 401", code)
	}

	// Validation errors -> 400 (disallowed command, forbidden flag, forbidden env, path traversal, negative timeout, bad JSON).
	for label, body := range map[string]any{
		"disallowed-cmd":   map[string]any{"workspace_dir": wsDir, "argv": []string{"sh", "-c", "id"}},
		"forbidden-flag":   map[string]any{"workspace_dir": wsDir, "argv": []string{"go", "test", "-exec=/bin/sh", "./..."}},
		"forbidden-env":    map[string]any{"workspace_dir": wsDir, "argv": []string{"go", "version"}, "env": map[string]string{"LD_PRELOAD": "/tmp/evil.so"}},
		"path-traversal":   map[string]any{"workspace_dir": filepath.Join(wsDir, "..", "escape"), "argv": []string{"go", "version"}},
		"negative-timeout": map[string]any{"workspace_dir": wsDir, "argv": []string{"go", "version"}, "timeout_sec": -5},
		"malformed-json":   "{broken",
		"empty-body":       "",
	} {
		if code := h.recJSON(t, http.MethodPost, "/api/verify/run", body, nil); code != http.StatusBadRequest {
			t.Fatalf("%s POST /api/verify/run = %d, want 400", label, code)
		}
	}

	// Concurrent SetBuildBroker + POST /api/verify/run under -race.
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if i%2 == 0 {
				h.Srv.SetBuildBroker(broker)
			}
			rec := h.doRec(http.MethodPost, "/api/verify/run", map[string]any{
				"workspace_dir": wsDir, "argv": []string{"go", "test", "./..."}, "env": map[string]string{"CGO_ENABLED": "0"},
			})
			if rec.Code != http.StatusOK {
				t.Errorf("concurrent verify/run got %d: %s", rec.Code, rec.Body.String())
			}
		}(i)
	}
	wg.Wait()

	// Closed broker -> 503.
	if err := broker.Close(); err != nil {
		t.Fatalf("broker.Close: %v", err)
	}
	if code := h.recJSON(t, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsDir, "argv": []string{"go", "version"},
	}, nil); code != http.StatusServiceUnavailable {
		t.Fatalf("closed broker POST /api/verify/run = %d, want 503", code)
	}
}

func TestVerifyRun_P2C_SpoofIgnoredAndErrorStatuses(t *testing.T) {
	hmacKey := "test-hmac-key-p2c-verify-32bytes!!!!"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "tok-p2c-verify"
		c.HMACKey = hmacKey
		c.LS = &tkStubLS{idle: true}
	})
	h.Swarms.SetExecAuthIssuer(iss)

	wsDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(wsDir, "go.mod"), []byte("module example.com/p2c\n\ngo 1.22\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wsDir, "main.go"), []byte("package main\nfunc main() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var runCount atomic.Int32
	var mutateDuringRun atomic.Bool
	broker, err := buildbroker.NewBroker(buildbroker.Config{
		RunnerID: "runner-trusted",
		HomeDir:  t.TempDir(),
		Authorizer: func(_ context.Context, req buildbroker.AuthCheckRequest) error {
			if req.Scope == "denied-scope" || req.Principal == "denied-principal" {
				return errors.New("scope denied by policy")
			}
			return nil
		},
		Runner: func(_ context.Context, spec buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
			n := runCount.Add(1)
			if mutateDuringRun.Load() {
				_ = os.WriteFile(filepath.Join(spec.Dir, "dirty.txt"), []byte("mutated-mid-run"), 0o644)
			}
			msg := "p2c-ok-" + strconv.Itoa(int(n)) + "\n"
			sum := sha256.Sum256([]byte(msg))
			return buildbroker.ExecOutput{
				ExitCode:     0,
				StdoutSHA256: hex.EncodeToString(sum[:]),
				StdoutTail:   msg,
				StdoutBytes:  int64(len(msg)),
				DurationMs:   5,
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	t.Cleanup(func() { _ = broker.Close() })
	h.Srv.SetBuildBroker(broker)

	_, realTree, _, err := buildbroker.ComputeWorkspaceTreeDigest(context.Background(), wsDir)
	if err != nil {
		t.Fatalf("ComputeWorkspaceTreeDigest: %v", err)
	}
	norm, err := broker.ValidateCommand(wsDir, []string{"go", "test", "./..."}, nil)
	if err != nil {
		t.Fatalf("ValidateCommand: %v", err)
	}
	realClosure, err := buildbroker.ComputePkgClosureHash(context.Background(), wsDir, norm.Argv)
	if err != nil {
		t.Fatalf("ComputePkgClosureHash: %v", err)
	}

	// (a) Caller-supplied tree_sha256 and pkg_closure_hash are ignored and recomputed server-side.
	spoofTree := strings.Repeat("a", 64)
	spoofClosure := strings.Repeat("b", 64)
	var rSpoof buildbroker.RunResult
	if code := h.recJSON(t, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir":    wsDir,
		"tree_sha256":      spoofTree,
		"pkg_closure_hash": spoofClosure,
		"argv":             []string{"go", "test", "./..."},
		"run_class":        "pure_pinned",
		"scope":            "scope-ok",
	}, &rSpoof); code != http.StatusOK {
		t.Fatalf("POST /api/verify/run with spoofed hashes = %d, want 200", code)
	}
	if rSpoof.Receipt.TreeSHA256 != realTree || rSpoof.Receipt.TreeSHA256 == spoofTree {
		t.Fatalf("handleVerifyRun forwarded spoofed TreeSHA256: got=%q want=%q", rSpoof.Receipt.TreeSHA256, realTree)
	}
	if rSpoof.Receipt.PkgClosureHash != realClosure || rSpoof.Receipt.PkgClosureHash == spoofClosure {
		t.Fatalf("handleVerifyRun forwarded spoofed PkgClosureHash: got=%q want=%q", rSpoof.Receipt.PkgClosureHash, realClosure)
	}
	if !rSpoof.Reusable || rSpoof.RunClass != buildbroker.RunClassPurePinned || rSpoof.Scope != "scope-ok" {
		t.Fatalf("unexpected P2C RunResult metadata: %+v", rSpoof)
	}

	// Unclassified (omitted run_class) fails closed to no reuse.
	var rUnclass buildbroker.RunResult
	if code := h.recJSON(t, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsDir,
		"argv":          []string{"go", "test", "./..."},
		"scope":         "scope-ok",
	}, &rUnclass); code != http.StatusOK || rUnclass.CacheHit || rUnclass.Reusable {
		t.Fatalf("expected unclassified call to miss cache and not be reusable: code=%d res=%+v", code, rUnclass)
	}

	// fresh_independent with repetition_id executes fresh without cache hit.
	var rFresh buildbroker.RunResult
	if code := h.recJSON(t, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsDir,
		"argv":          []string{"go", "test", "./..."},
		"run_class":     "fresh_independent",
		"repetition_id": "rep-http-1",
		"scope":         "scope-ok",
	}, &rFresh); code != http.StatusOK || rFresh.CacheHit || rFresh.RepetitionID != "rep-http-1" || rFresh.RunClass != buildbroker.RunClassFreshIndependent {
		t.Fatalf("unexpected fresh_independent response: code=%d res=%+v", code, rFresh)
	}

	// mutable_bounded with allow_bounded_reuse and string bounded_validity works.
	var rMut1, rMut2 buildbroker.RunResult
	if code := h.recJSON(t, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir":       wsDir,
		"argv":                []string{"go", "test", "./..."},
		"run_class":           "mutable_bounded",
		"scope":               "scope-mut",
		"allow_bounded_reuse": true,
		"bounded_validity":    "60s",
	}, &rMut1); code != http.StatusOK || rMut1.CacheHit {
		t.Fatalf("mutable_bounded 1st call unexpected: code=%d hit=%v", code, rMut1.CacheHit)
	}
	if code := h.recJSON(t, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir":       wsDir,
		"argv":                []string{"go", "test", "./..."},
		"run_class":           "mutable_bounded",
		"scope":               "scope-mut",
		"allow_bounded_reuse": true,
		"bounded_validity":    "60s",
	}, &rMut2); code != http.StatusOK || !rMut2.CacheHit {
		t.Fatalf("mutable_bounded 2nd call expected cache hit: code=%d hit=%v", code, rMut2.CacheHit)
	}

	// Mid-run mutation is still caught even if caller supplies a static spoofed tree_sha256.
	mutateDuringRun.Store(true)
	var rMutated buildbroker.RunResult
	if code := h.recJSON(t, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsDir,
		"tree_sha256":   spoofTree,
		"argv":          []string{"go", "test", "-v", "./..."},
		"run_class":     "pure_pinned",
		"scope":         "scope-ok",
	}, &rMutated); code != http.StatusOK {
		t.Fatalf("mid-run mutated verify/run = %d, want 200", code)
	}
	mutateDuringRun.Store(false)
	if rMutated.Reusable || !rMutated.Receipt.InputManifest.Mutable {
		t.Fatalf("expected mid-run mutation withheld despite spoofed tree_sha256: reusable=%v manifest=%+v", rMutated.Reusable, rMutated.Receipt.InputManifest)
	}

	// (b) ErrInvalidRunClass -> 400 Bad Request; invalid bounded_validity -> 400 Bad Request.
	if code := h.recJSON(t, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsDir,
		"argv":          []string{"go", "test", "./..."},
		"run_class":     "bogus_class",
	}, nil); code != http.StatusBadRequest {
		t.Fatalf("ErrInvalidRunClass POST /api/verify/run = %d, want 400", code)
	}
	if code := h.recJSON(t, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir":    wsDir,
		"argv":             []string{"go", "test", "./..."},
		"bounded_validity": "not-a-duration",
	}, nil); code != http.StatusBadRequest {
		t.Fatalf("invalid bounded_validity POST /api/verify/run = %d, want 400", code)
	}

	// (c) ErrUnauthorized -> 403 Forbidden (both broker Authorizer and exec-token scope mismatch).
	if code := h.recJSON(t, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsDir,
		"argv":          []string{"go", "test", "./..."},
		"run_class":     "pure_pinned",
		"scope":         "denied-scope",
	}, nil); code != http.StatusForbidden {
		t.Fatalf("ErrUnauthorized POST /api/verify/run = %d, want 403", code)
	}

	// (d) ErrUntrustedRunner -> 403 Forbidden.
	if code := h.recJSON(t, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir":   wsDir,
		"argv":            []string{"go", "test", "./..."},
		"run_class":       "pure_pinned",
		"scope":           "scope-ok",
		"trusted_runners": []string{"runner-other"},
	}, nil); code != http.StatusForbidden {
		t.Fatalf("ErrUntrustedRunner POST /api/verify/run = %d, want 403", code)
	}

	// Exec-token caller cannot spoof another swarm's scope or another principal -> 403 Forbidden.
	coordConv := "conv-coord-p2c-scope"
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "P2C Scope Swarm", GoalPurpose: "Verify exec token scope enforcement", CoordinatorConvID: coordConv,
	})
	_ = mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: swarm.RoleWorker, Brief: "worker",
	})
	curSnap, _ := h.Swarms.GetSwarm(snap.SwarmID)
	wTok := mintExecTokenForTestMember(t, iss, curSnap, "w1")
	if code, _ := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsDir,
		"argv":          []string{"go", "test", "./..."},
		"run_class":     "pure_pinned",
		"scope":         "swm-other-swarm",
	}, map[string]string{execauth.HeaderExecToken: wTok}); code != http.StatusForbidden {
		t.Fatalf("cross-swarm scope with exec token = %d, want 403", code)
	}
	if code, _ := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/verify/run", map[string]any{
		"workspace_dir": wsDir,
		"argv":          []string{"go", "test", "./..."},
		"run_class":     "pure_pinned",
		"principal":     "local-operator",
	}, map[string]string{execauth.HeaderExecToken: wTok}); code != http.StatusForbidden {
		t.Fatalf("spoofed principal with exec token = %d, want 403", code)
	}
}

func TestPhase0Server_WorktreesListAndPruneEndpoints(t *testing.T) {
	ctx := context.Background()
	hmacKey := "test-hmac-key-worktrees-32bytes!!!!"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "tok-wt-api"
		c.HMACKey = hmacKey
		c.LS = &tkStubLS{idle: true}
	})
	h.Swarms.SetExecAuthIssuer(iss)

	repo := initTestGitRepoForWorktrees(t)
	wtMgr := worktree.NewManager(filepath.Join(h.DataDir, "worktrees"))
	t.Cleanup(func() { _ = wtMgr.Close() })
	h.Srv.SetWorktreeManager(wtMgr)

	coordConv := "conv-coord-wt"
	activeSnap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Active WT Swarm", GoalPurpose: "Protect active worktrees", CoordinatorConvID: coordConv,
	})
	_ = mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID: activeSnap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: swarm.RoleWorker, Brief: "worker",
	})
	curSnap, _ := h.Swarms.GetSwarm(activeSnap.SwarmID)
	workerTok := mintExecTokenForTestMember(t, iss, curSnap, "w1")

	// Provision 1 worktree for the active swarm and 1 clean merged orphan worktree for an inactive swarm.
	activeWT, err := wtMgr.Create(ctx, repo, activeSnap.SwarmID, "w1")
	if err != nil {
		t.Fatalf("Create active worktree: %v", err)
	}
	orphanWT, err := wtMgr.Create(ctx, repo, "swm-orphan-finished", "w-orphan")
	if err != nil {
		t.Fatalf("Create orphan worktree: %v", err)
	}

	// Auth matrix: unauthenticated -> 401; worker exec token -> 403 Forbidden.
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/api/worktrees"},
		{http.MethodPost, "/api/worktrees/prune"},
	} {
		if code, _ := doReqWithHeaders(t, h.Handler, tc.method, tc.path, nil, nil); code != http.StatusUnauthorized {
			t.Fatalf("unauth %s %s = %d, want 401", tc.method, tc.path, code)
		}
		if code, _ := doReqWithHeaders(t, h.Handler, tc.method, tc.path, nil, map[string]string{
			"Authorization": "Bearer " + workerTok,
		}); code != http.StatusForbidden {
			t.Fatalf("exec-token %s %s = %d, want 403", tc.method, tc.path, code)
		}
	}

	// GET /api/worktrees lists both worktrees.
	var listResp struct {
		Worktrees      []worktree.WorktreeEntry `json:"worktrees"`
		Count          int                      `json:"count"`
		ActiveSwarmIDs []string                 `json:"active_swarm_ids"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/worktrees", nil, &listResp); code != http.StatusOK {
		t.Fatalf("GET /api/worktrees = %d, want 200", code)
	}
	if listResp.Count != 2 || len(listResp.Worktrees) != 2 {
		t.Fatalf("expected 2 worktrees, got count=%d len=%d (%+v)", listResp.Count, len(listResp.Worktrees), listResp.Worktrees)
	}
	if len(listResp.ActiveSwarmIDs) != 1 || listResp.ActiveSwarmIDs[0] != activeSnap.SwarmID {
		t.Fatalf("unexpected active_swarm_ids: %v", listResp.ActiveSwarmIDs)
	}

	// POST /api/worktrees/prune dry_run=true reports orphan without deleting it.
	var dryRes worktree.PruneResult
	if code := h.recJSON(t, http.MethodPost, "/api/worktrees/prune", map[string]any{"dry_run": true}, &dryRes); code != http.StatusOK {
		t.Fatalf("dry-run prune = %d, want 200", code)
	}
	if len(dryRes.Pruned) != 1 || dryRes.Pruned[0] != orphanWT.Path || len(dryRes.SkippedActive) != 1 || dryRes.SkippedActive[0] != activeWT.Path {
		t.Fatalf("unexpected dry-run prune result: %+v", dryRes)
	}
	if _, err := os.Stat(orphanWT.Path); err != nil {
		t.Fatalf("dry-run deleted orphan worktree unexpectedly: %v", err)
	}

	// POST /api/worktrees/prune with max_age_seconds=3600 skips freshly created orphan.
	var recentRes worktree.PruneResult
	if code := h.recJSON(t, http.MethodPost, "/api/worktrees/prune", map[string]any{"max_age_seconds": 3600}, &recentRes); code != http.StatusOK {
		t.Fatalf("recent prune = %d, want 200", code)
	}
	if len(recentRes.Pruned) != 0 || len(recentRes.SkippedRecent) != 1 {
		t.Fatalf("expected orphan skipped as recent, got %+v", recentRes)
	}

	// Invalid max_age -> 400.
	if code := h.recJSON(t, http.MethodPost, "/api/worktrees/prune", map[string]any{"max_age_seconds": -1}, nil); code != http.StatusBadRequest {
		t.Fatalf("negative max_age_seconds = %d, want 400", code)
	}
	if code := h.recJSON(t, http.MethodPost, "/api/worktrees/prune", map[string]any{"max_age": "not-a-dur"}, nil); code != http.StatusBadRequest {
		t.Fatalf("bad max_age = %d, want 400", code)
	}

	// Real prune (maxAge=0) removes orphan worktree while preserving active swarm worktree.
	var pruneRes worktree.PruneResult
	if code := h.recJSON(t, http.MethodPost, "/api/worktrees/prune", map[string]any{}, &pruneRes); code != http.StatusOK {
		t.Fatalf("prune = %d, want 200", code)
	}
	if len(pruneRes.Pruned) != 1 || pruneRes.Pruned[0] != orphanWT.Path || len(pruneRes.SkippedActive) != 1 || pruneRes.SkippedActive[0] != activeWT.Path {
		t.Fatalf("unexpected prune result: %+v", pruneRes)
	}
	if _, err := os.Stat(orphanWT.Path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected orphan worktree removed, stat err=%v", err)
	}
	if _, err := os.Stat(activeWT.Path); err != nil {
		t.Fatalf("active worktree should still exist: %v", err)
	}

	// Fallback path without SetWorktreeManager (uses filepath.Join(cfg.DataDir, "worktrees")) also works!
	h.Srv.SetWorktreeManager(nil)
	var listFallback struct {
		Worktrees []worktree.WorktreeEntry `json:"worktrees"`
		Count     int                      `json:"count"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/worktrees", nil, &listFallback); code != http.StatusOK || listFallback.Count != 1 {
		t.Fatalf("fallback GET /api/worktrees code=%d resp=%+v", code, listFallback)
	}

	// Swarms==nil and no explicit worktree manager -> fail-closed 503.
	hNoSw := newServerTestHarness(t, false, func(c *Config) { c.Token = "tok-wt-nosw"; c.LS = nil })
	if code := hNoSw.recJSON(t, http.MethodGet, "/api/worktrees", nil, nil); code != http.StatusServiceUnavailable {
		t.Fatalf("GET /api/worktrees with nil Swarms = %d, want 503", code)
	}
	if code := hNoSw.recJSON(t, http.MethodPost, "/api/worktrees/prune", map[string]any{}, nil); code != http.StatusServiceUnavailable {
		t.Fatalf("POST /api/worktrees/prune with nil Swarms = %d, want 503", code)
	}
}

func TestPhase0Server_ExecTokenCLIFallbackMCPCall(t *testing.T) {
	hmacKey := "test-hmac-key-cli-fallback-32bytes!"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	mcpExec := &mcp.Executor{
		LS:       &tkStubLS{idle: true},
		Token:    "tok-cli-fallback",
		HMACKey:  hmacKey,
		ExecAuth: iss,
	}
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "tok-cli-fallback"
		c.HMACKey = hmacKey
		c.LS = &tkStubLS{idle: true}
		c.MCP = mcpExec
	})
	h.Swarms.SetExecAuthIssuer(iss)

	coordConv := "conv-coord-cli"
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "CLI Fallback Swarm", GoalPurpose: "Test NECTERE_EXEC_TOKEN on /api/mcp/call", CoordinatorConvID: coordConv,
	})
	_ = mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: swarm.RoleWorker, Brief: "worker",
	})
	_ = mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1", Role: swarm.RoleVerifier, Brief: "verifier", StartParked: true,
	})
	tryV(h.Swarms.CreateTask(swarm.CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "t_cli", Purpose: "CLI report task", Witnesses: []string{"v1"},
	}))(t, "CreateTask")
	tryV(h.Swarms.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "t_cli", Assignee: "w1",
	}))(t, "ClaimTask")

	curSnap, _ := h.Swarms.GetSwarm(snap.SwarmID)
	workerTok := mintExecTokenForTestMember(t, iss, curSnap, "w1")
	verifierTok := mintExecTokenForTestMember(t, iss, curSnap, "v1")

	callMCPWithExec := func(tok, tool string, args map[string]any) (int, mcp.CallResult) {
		t.Helper()
		code, raw := doReqWithHeaders(t, h.Handler, http.MethodPost, "/api/mcp/call", map[string]any{
			"name":      tool,
			"arguments": args,
		}, map[string]string{
			"Authorization":          "Bearer " + tok,
			execauth.HeaderExecToken: tok,
		})
		var res mcp.CallResult
		_ = json.Unmarshal(raw, &res)
		return code, res
	}

	// 1) board-post
	if code, res := callMCPWithExec(workerTok, "nex_board_post", map[string]any{
		"swarm_id": snap.SwarmID, "text": "CLI fallback board post", "silent": true,
	}); code != http.StatusOK || res.IsError {
		t.Fatalf("nex_board_post via exec token failed: code=%d err=%s", code, firstMCPText(res))
	}

	// 2) blackboard-put
	if code, res := callMCPWithExec(workerTok, "nex_blackboard_put", map[string]any{
		"swarm_id": snap.SwarmID, "kind": "finding", "domain": "cli", "title": "CLI finding", "body": "recorded via exec token",
	}); code != http.StatusOK || res.IsError {
		t.Fatalf("nex_blackboard_put via exec token failed: code=%d err=%s", code, firstMCPText(res))
	}

	// 3) work-report
	if code, res := callMCPWithExec(workerTok, "nex_work_report", map[string]any{
		"swarm_id": snap.SwarmID, "task_name": "t_cli", "content": "delivered via dag-ctl", "summary": "CLI work report",
	}); code != http.StatusOK || res.IsError {
		t.Fatalf("nex_work_report via exec token failed: code=%d err=%s", code, firstMCPText(res))
	}

	// 4) witness-review (by verifier's exec token)
	if code, res := callMCPWithExec(verifierTok, "nex_witness_review", map[string]any{
		"swarm_id": snap.SwarmID, "task_name": "t_cli", "dissent": false, "assessment": "verified via CLI fallback",
	}); code != http.StatusOK || res.IsError {
		t.Fatalf("nex_witness_review via exec token failed: code=%d err=%s", code, firstMCPText(res))
	}

	// 5) wait
	if code, res := callMCPWithExec(workerTok, "nex_wait", map[string]any{
		"swarm_id": snap.SwarmID, "wake_mode": "mentions",
	}); code != http.StatusOK || res.IsError {
		t.Fatalf("nex_wait via exec token failed: code=%d err=%s", code, firstMCPText(res))
	}

	// Smuggled mismatched _caller_exec_token in body must be rejected (403 Forbidden).
	if code, _ := callMCPWithExec(workerTok, "nex_board_post", map[string]any{
		"swarm_id":                      snap.SwarmID,
		"text":                          "smuggle",
		activeconv.CallerExecTokenField: verifierTok,
	}); code != http.StatusForbidden {
		t.Fatalf("smuggled _caller_exec_token = %d, want 403", code)
	}

	// Cross-swarm target must be rejected fail-closed by MCP executor.
	if code, res := callMCPWithExec(workerTok, "nex_board_post", map[string]any{
		"swarm_id": "swm-other-swarm", "text": "cross-swarm",
	}); code != http.StatusOK || !res.IsError || !strings.Contains(strings.ToLower(firstMCPText(res)), "scope mismatch") {
		t.Fatalf("expected cross-swarm scope mismatch error, got code=%d isErr=%v text=%q", code, res.IsError, firstMCPText(res))
	}
}
