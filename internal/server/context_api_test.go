package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

type contextAPITestFedStub struct {
	status swarm.FederationStatusSnapshot
	peers  []swarm.FederationPeerInfo
}

func (f *contextAPITestFedStub) RegisterRemoteMember(context.Context, string, *swarm.MemberRecord) (string, error) {
	return "", nil
}
func (f *contextAPITestFedStub) DispatchRemoteTask(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, []string) error {
	return nil
}
func (f *contextAPITestFedStub) DispatchRemoteReview(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, string, []byte) error {
	return nil
}
func (f *contextAPITestFedStub) CloseRemoteMember(context.Context, string, *swarm.MemberRecord) error {
	return nil
}
func (f *contextAPITestFedStub) FederationStatus() swarm.FederationStatusSnapshot { return f.status }
func (f *contextAPITestFedStub) ListFederationPeersForSwarm(context.Context, swarm.FederationPeerQuery) ([]swarm.FederationPeerInfo, error) {
	return f.peers, nil
}

func TestContextAPI_IndexAndInvalidation(t *testing.T) {
	// 1. Omitted federation_configured when ComlinkStatus is nil.
	hNil := newServerTestHarness(t, true, func(cfg *Config) {
		cfg.HostLabel = "host-nil"
	})
	var idxNil ContextIndexResponse
	if code := hNil.recJSON(t, http.MethodGet, "/api/context/index", nil, &idxNil); code != http.StatusOK {
		t.Fatalf("GET /api/context/index status=%d, want 200", code)
	}
	if idxNil.FederationConfigured != nil {
		t.Fatalf("expected nil federation_configured when ComlinkStatus is nil, got %v", *idxNil.FederationConfigured)
	}
	if idxNil.HostLabel != "host-nil" {
		t.Fatalf("host_label=%q, want host-nil", idxNil.HostLabel)
	}

	// 2. federation_configured=false when unconfigured, and true + peers when configured.
	comlinkState := swarm.FederationLifecycleStatus{Configured: false, State: "unconfigured"}
	exec := &mcp.Executor{LS: &tkStubLS{}}
	h := newServerTestHarness(t, true, func(cfg *Config) {
		cfg.HostLabel = "host-main"
		cfg.MCP = exec
		cfg.ComlinkStatus = func() swarm.FederationLifecycleStatus { return comlinkState }
	})
	ts := mustLiveServer(t, h.Handler)

	pipeDir := filepath.Join(h.PluginRoot, "pipelines")
	mustOK(t, "mkdir pipelines", os.MkdirAll(pipeDir, 0o755))
	mustOK(t, "write pipeline", os.WriteFile(filepath.Join(pipeDir, "sample.yaml"), []byte("name: sample\ndescription: sample pipeline\nnodes:\n  - id: n1\n    agent: worker\n    prompt: check\n"), 0o644))

	// Create 5 active swarms; only top 4 should be hydrated with tasks/accords/members/blackboard.
	swarms := make([]*swarm.SwarmSnapshot, 5)
	for i := range 5 {
		swarms[i] = mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
			Title:             fmt.Sprintf("Swarm %d", i+1),
			GoalPurpose:       fmt.Sprintf("Goal %d", i+1),
			CoordinatorConvID: fmt.Sprintf("coord-%d", i+1),
		})
		_, err := h.Swarms.CreateTask(swarm.CreateTaskRequest{
			SwarmID:      swarms[i].SwarmID,
			CallerConvID: swarms[i].CoordinatorConvID,
			Name:         fmt.Sprintf("task_%d", i+1),
			Purpose:      "verify context index",
			ReadOnly:     true,
		})
		mustOK(t, "CreateTask", err)
		time.Sleep(5 * time.Millisecond)
	}

	// Add an accord, members, dissenting review task, and blackboard entry on newest swarm (index 4).
	newest := swarms[4]
	w1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID:      newest.SwarmID,
		CallerConvID: newest.CoordinatorConvID,
		Name:         "w1",
		Role:         swarm.RoleWorker,
		Brief:        "worker for context index test",
	})
	v1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID:      newest.SwarmID,
		CallerConvID: newest.CoordinatorConvID,
		Name:         "v1",
		Role:         swarm.RoleVerifier,
		Model:        "flash-next",
		Brief:        "verifier for context index test",
	})
	_, err := h.Swarms.CreateTask(swarm.CreateTaskRequest{
		SwarmID:       newest.SwarmID,
		CallerConvID:  newest.CoordinatorConvID,
		Name:          "task_dissent",
		Purpose:       "verify dissent_policy and reviews in context index",
		ReadOnly:      true,
		Witnesses:     []string{"v1"},
		DissentPolicy: "block_fast",
	})
	mustOK(t, "CreateTask task_dissent", err)
	_, err = h.Swarms.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      newest.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "task_dissent",
	})
	mustOK(t, "ClaimTask task_dissent", err)
	_, err = h.Swarms.ReportWork(swarm.ReportWorkRequest{
		SwarmID:      newest.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "task_dissent",
		Content:      "draft report",
		Summary:      "draft summary",
	})
	mustOK(t, "ReportWork task_dissent", err)
	_, err = h.Swarms.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID:      newest.SwarmID,
		CallerConvID: v1.ConversationID,
		TaskName:     "task_dissent",
		Dissent:      true,
		Assessment:   "blocking dissent for index ranking",
	})
	mustOK(t, "WitnessReview task_dissent", err)
	_, err = h.Swarms.OpenAccord(swarm.OpenAccordRequest{
		SwarmID:      newest.SwarmID,
		CallerConvID: newest.CoordinatorConvID,
		GateID:       "gate_ctx",
		Purpose:      "Approve context API",
		Domain:       "api",
		Voters:       []string{"w1", "v1"},
		Options: []swarm.AccordOptionSpec{
			{ID: "yes", Title: "Yes"},
			{ID: "no", Title: "No"},
		},
	})
	mustOK(t, "OpenAccord", err)
	_, err = h.Swarms.PutBlackboardEntry(context.Background(), swarm.PutBlackboardRequest{
		SwarmID:      newest.SwarmID,
		CallerConvID: newest.CoordinatorConvID,
		Kind:         "finding",
		Domain:       "api",
		Title:        "Initial context finding",
		Body:         "Read-only index body",
	})
	mustOK(t, "PutBlackboardEntry", err)

	// Capture a FRESH snapshot immediately before GET /api/context/index to prove strict zero side effects.
	preSummaries := h.Swarms.ListSwarmSummaries()
	preSnap, ok := h.Swarms.GetSwarmReadOnly(newest.SwarmID)
	if !ok || preSnap == nil {
		t.Fatalf("GetSwarmReadOnly(%s) missing", newest.SwarmID)
	}
	preBoardSeq := preSnap.BoardSeq
	preTaskCount := len(preSnap.Tasks)
	preMemberCount := len(preSnap.Members)

	var idx1 ContextIndexResponse
	rec1 := h.doRec(http.MethodGet, "/api/context/index", nil)
	if rec1.Code != http.StatusOK {
		t.Fatalf("GET /api/context/index status=%d body=%s", rec1.Code, rec1.Body.String())
	}
	if err := json.Unmarshal(rec1.Body.Bytes(), &idx1); err != nil {
		t.Fatalf("decode index: %v", err)
	}
	if idx1.FederationConfigured == nil || *idx1.FederationConfigured {
		t.Fatalf("expected federation_configured=false, got %v", idx1.FederationConfigured)
	}
	if idx1.ActiveSwarms != 5 || len(idx1.Swarms) != 5 {
		t.Fatalf("active_swarms=%d len=%d, want 5/5", idx1.ActiveSwarms, len(idx1.Swarms))
	}
	hydrated := 0
	for _, sw := range idx1.Swarms {
		if len(sw.Tasks) > 0 || len(sw.Members) > 0 || len(sw.Accords) > 0 || len(sw.Blackboard) > 0 {
			hydrated++
		}
		if sw.SwarmID == newest.SwarmID {
			if len(sw.Tasks) == 0 || len(sw.Accords) == 0 || len(sw.Members) == 0 || len(sw.Blackboard) == 0 {
				t.Fatalf("expected newest swarm %s hydrated with tasks/accords/members/blackboard, got tasks=%d accords=%d members=%d bb=%d",
					newest.SwarmID, len(sw.Tasks), len(sw.Accords), len(sw.Members), len(sw.Blackboard))
			}
			dt, ok := sw.Tasks["task_dissent"]
			if !ok {
				t.Fatalf("expected task_dissent in hydrated index tasks")
			}
			if dt.DissentPolicy != "block_fast" {
				t.Fatalf("task_dissent dissent_policy=%q, want block_fast", dt.DissentPolicy)
			}
			if len(dt.Reviews) != 1 || dt.Reviews[0].Witness != "v1" || !dt.Reviews[0].Dissent {
				t.Fatalf("task_dissent reviews=%+v, want [{Witness:v1 Dissent:true}]", dt.Reviews)
			}
		}
	}
	if hydrated != contextIndexHydrateTopSwarms {
		t.Fatalf("hydrated=%d, want %d", hydrated, contextIndexHydrateTopSwarms)
	}
	if len(idx1.Pipelines) != 1 || idx1.Pipelines[0].ID != "sample" {
		t.Fatalf("expected pipeline sample in index, got %+v", idx1.Pipelines)
	}

	// Second request within 2s hits cache without rebuilding (no self-invalidation on cold build) and preserves ETag / 304 behavior.
	if got := h.Srv.contextIndexCache.buildCount.Load(); got != 1 {
		t.Fatalf("expected buildCount=1 after cold GET /api/context/index, got %d", got)
	}
	etag1 := rec1.Header().Get("ETag")
	if etag1 == "" {
		t.Fatalf("expected non-empty ETag on /api/context/index")
	}
	rec2 := h.doRec(http.MethodGet, "/api/context/index", nil)
	if rec2.Code != http.StatusOK || rec2.Header().Get("ETag") != etag1 {
		t.Fatalf("expected cache hit with identical ETag %q, got code=%d etag=%q", etag1, rec2.Code, rec2.Header().Get("ETag"))
	}
	if got := h.Srv.contextIndexCache.buildCount.Load(); got != 1 {
		t.Fatalf("expected Call 2 after cold build to hit cache (buildCount=1), got %d", got)
	}
	req304, _ := h.buildReq(http.MethodGet, "/api/context/index", nil)
	req304.Header.Set("If-None-Match", etag1)
	rec304 := httptestResponse(h.Handler, req304)
	if rec304.Code != http.StatusNotModified {
		t.Fatalf("expected 304 Not Modified for matching ETag, got %d", rec304.Code)
	}

	// Verify strict equality (zero side effects) on swarm state after index reads.
	postSummaries := h.Swarms.ListSwarmSummaries()
	if len(postSummaries) != len(preSummaries) {
		t.Fatalf("swarm count changed after read-only index: %d -> %d", len(preSummaries), len(postSummaries))
	}
	postSnap, ok := h.Swarms.GetSwarmReadOnly(newest.SwarmID)
	if !ok || postSnap == nil {
		t.Fatalf("post-read GetSwarmReadOnly missing")
	}
	if postSnap.BoardSeq != preBoardSeq || len(postSnap.Tasks) != preTaskCount || len(postSnap.Members) != preMemberCount {
		t.Fatalf("read-only index mutated swarm state: seq %d->%d, tasks %d->%d, members %d->%d",
			preBoardSeq, postSnap.BoardSeq, preTaskCount, len(postSnap.Tasks), preMemberCount, len(postSnap.Members))
	}

	// Production blackboard put via POST /api/mcp/call invalidates cache immediately through onMCPToolSuccess (no manual bbVersion bump).
	putRes := callSignedMCPHTTP(t, h, ts.URL, newest.CoordinatorConvID, 1, "nex_blackboard_put", map[string]any{
		"swarm_id": newest.SwarmID,
		"kind":     "contract",
		"domain":   "api",
		"title":    "Cache invalidation contract",
		"body":     "Must bust context index cache via MCP",
	})
	if putRes.IsError {
		t.Fatalf("nex_blackboard_put via /api/mcp/call failed: %+v", putRes)
	}
	rec3 := h.doRec(http.MethodGet, "/api/context/index", nil)
	var idx3 ContextIndexResponse
	_ = json.Unmarshal(rec3.Body.Bytes(), &idx3)
	if rec3.Header().Get("ETag") == etag1 {
		t.Fatalf("expected index cache invalidation on MCP nex_blackboard_put")
	}
	if got := h.Srv.contextIndexCache.buildCount.Load(); got != 2 {
		t.Fatalf("expected buildCount=2 after MCP invalidation rebuild, got %d", got)
	}
	// Call 4 immediately after invalidated rebuild must hit the freshly committed cache.
	rec4 := h.doRec(http.MethodGet, "/api/context/index", nil)
	if rec4.Code != http.StatusOK || rec4.Header().Get("ETag") != rec3.Header().Get("ETag") {
		t.Fatalf("expected Call 4 after invalidation to hit cache with ETag %q, got code=%d etag=%q", rec3.Header().Get("ETag"), rec4.Code, rec4.Header().Get("ETag"))
	}
	if got := h.Srv.contextIndexCache.buildCount.Load(); got != 2 {
		t.Fatalf("expected Call 4 to hit cache (buildCount=2), got %d", got)
	}
	foundContract := false
	for _, sw := range idx3.Swarms {
		if sw.SwarmID == newest.SwarmID {
			for _, bb := range sw.Blackboard {
				if bb.Title == "Cache invalidation contract" {
					foundContract = true
				}
			}
		}
	}
	if !foundContract {
		t.Fatalf("expected newly put blackboard entry after MCP cache invalidation")
	}

	// Within the 200ms swarmListCache coalescing window, accepting an existing task
	// (leaving Status/Archived/Paused/MemberCount/TaskCount unchanged) must still
	// report fresh summary counters matching hydrated tasks in /api/context/index.
	if recList := h.doRec(http.MethodGet, "/api/swarms", nil); recList.Code != http.StatusOK {
		t.Fatalf("prime GET /api/swarms status=%d", recList.Code)
	}
	_, err = h.Swarms.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      newest.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "task_5",
	})
	mustOK(t, "ClaimTask task_5", err)
	_, err = h.Swarms.ReportWork(swarm.ReportWorkRequest{
		SwarmID:      newest.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "task_5",
		Content:      "completed task_5",
		Summary:      "task_5 done",
	})
	mustOK(t, "ReportWork task_5", err)
	_, err = h.Swarms.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID:      newest.SwarmID,
		CallerConvID: v1.ConversationID,
		TaskName:     "task_5",
		Dissent:      false,
		Assessment:   "approved task_5",
	})
	mustOK(t, "WitnessReview task_5", err)
	_, err = h.Swarms.ResolveTask(swarm.ResolveTaskRequest{
		SwarmID:      newest.SwarmID,
		CallerConvID: newest.CoordinatorConvID,
		TaskName:     "task_5",
		Outcome:      "accept",
		Reason:       "accepted immediately",
	})
	mustOK(t, "ResolveTask task_5", err)
	liveAfterAccept, ok := h.Swarms.GetSwarmReadOnly(newest.SwarmID)
	if !ok || liveAfterAccept == nil {
		t.Fatalf("GetSwarmReadOnly after accept missing")
	}
	var idxFresh ContextIndexResponse
	if code := h.recJSON(t, http.MethodGet, "/api/context/index", nil, &idxFresh); code != http.StatusOK {
		t.Fatalf("GET /api/context/index after accept status=%d", code)
	}
	checkedFresh := false
	for _, sw := range idxFresh.Swarms {
		if sw.SwarmID != newest.SwarmID {
			continue
		}
		checkedFresh = true
		if sw.Tasks["task_5"].Status != swarm.TaskStatusAccepted {
			t.Fatalf("hydrated task_5 status=%q, want accepted", sw.Tasks["task_5"].Status)
		}
		if sw.AcceptedTasks != 1 {
			t.Fatalf("summary accepted_tasks=%d within 200ms coalesce window, want 1 matching hydrated tasks", sw.AcceptedTasks)
		}
		if sw.BoardSeq != liveAfterAccept.BoardSeq {
			t.Fatalf("summary board_seq=%d within 200ms coalesce window, want live %d", sw.BoardSeq, liveAfterAccept.BoardSeq)
		}
	}
	if !checkedFresh {
		t.Fatalf("newest swarm %s missing from fresh index", newest.SwarmID)
	}

	// Configured federation populates federation_configured=true and peers.
	comlinkState = swarm.FederationLifecycleStatus{Configured: true, State: "connected"}
	h.Swarms.SetFederationDispatcher(&contextAPITestFedStub{
		status: swarm.FederationStatusSnapshot{Configured: true, HostLabel: "host-main"},
		peers:  []swarm.FederationPeerInfo{{PeerShortID: "peer1234", HostLabel: "remote-1", State: "online", Online: true, Eligible: true, FreeSlots: 8, MaxLocalWorkers: 16}},
	})
	h.Srv.invalidateContextIndexCache()
	var idxFed ContextIndexResponse
	if code := h.recJSON(t, http.MethodGet, "/api/context/index", nil, &idxFed); code != http.StatusOK {
		t.Fatalf("GET /api/context/index fed status=%d", code)
	}
	if idxFed.FederationConfigured == nil || !*idxFed.FederationConfigured || len(idxFed.Peers) != 1 {
		t.Fatalf("expected federation_configured=true and 1 peer, got %v len=%d", idxFed.FederationConfigured, len(idxFed.Peers))
	}
}

func TestContextAPI_IndexCancelAndTimeoutDoNotPoisonCache(t *testing.T) {
	h := newServerTestHarness(t, true)
	expectedWT := worktree.WorktreeEntry{
		Info:       worktree.Info{Path: "/tmp/wt-alpha", Branch: "feat/alpha"},
		SwarmID:    "swm-wt-1",
		MemberName: "w1",
		Exists:     true,
		Tracked:    true,
	}

	// A) Caller cancels request mid-build while ListWorktrees is running:
	// build runs under context.WithoutCancel with its own bounded timeout, so
	// ListWorktrees succeeds cleanly and the next request returns the worktrees.
	reqCtx, cancelReq := context.WithCancel(context.Background())
	var sawDetachedCtx atomic.Bool
	h.Srv.contextIndexCache.mu.Lock()
	h.Srv.contextIndexCache.listWorktrees = func(ctx context.Context, _ *worktree.Manager) ([]worktree.WorktreeEntry, error) {
		cancelReq()
		// Detached build context must remain active and carry a bounded deadline.
		_, hasDeadline := ctx.Deadline()
		if ctx.Err() == nil && hasDeadline {
			sawDetachedCtx.Store(true)
		}
		return []worktree.WorktreeEntry{expectedWT}, nil
	}
	h.Srv.contextIndexCache.mu.Unlock()

	req1, _ := h.buildReq(http.MethodGet, "/api/context/index", nil)
	req1 = req1.WithContext(reqCtx)
	_ = httptestResponse(h.Handler, req1)
	if !sawDetachedCtx.Load() {
		t.Fatalf("expected ListWorktrees to receive a non-cancelled deadline-bounded context")
	}

	var idxAfterCancel ContextIndexResponse
	if code := h.recJSON(t, http.MethodGet, "/api/context/index", nil, &idxAfterCancel); code != http.StatusOK {
		t.Fatalf("follow-up GET /api/context/index status=%d", code)
	}
	if len(idxAfterCancel.Worktrees) != 1 || idxAfterCancel.Worktrees[0].Info.Branch != "feat/alpha" {
		t.Fatalf("expected follow-up request to return worktree feat/alpha, got %+v", idxAfterCancel.Worktrees)
	}

	// B) Worktree listing times out / errors on call 1: response still succeeds
	// degraded with worktrees=[], but MUST NOT be cached so call 2 recovers cleanly.
	h.Srv.invalidateContextIndexCache()
	var calls atomic.Int32
	h.Srv.contextIndexCache.mu.Lock()
	h.Srv.contextIndexCache.listWorktrees = func(ctx context.Context, _ *worktree.Manager) ([]worktree.WorktreeEntry, error) {
		if calls.Add(1) == 1 {
			return nil, context.DeadlineExceeded
		}
		return []worktree.WorktreeEntry{expectedWT}, nil
	}
	h.Srv.contextIndexCache.mu.Unlock()

	var idxDegraded ContextIndexResponse
	if code := h.recJSON(t, http.MethodGet, "/api/context/index", nil, &idxDegraded); code != http.StatusOK {
		t.Fatalf("degraded GET /api/context/index status=%d", code)
	}
	if len(idxDegraded.Worktrees) != 0 {
		t.Fatalf("expected empty worktrees on timed-out build, got %+v", idxDegraded.Worktrees)
	}

	var idxRecovered ContextIndexResponse
	if code := h.recJSON(t, http.MethodGet, "/api/context/index", nil, &idxRecovered); code != http.StatusOK {
		t.Fatalf("recovered GET /api/context/index status=%d", code)
	}
	if len(idxRecovered.Worktrees) != 1 || idxRecovered.Worktrees[0].Info.Branch != "feat/alpha" {
		t.Fatalf("degraded build poisoned cache; expected recovered worktree, got %+v", idxRecovered.Worktrees)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 2 worktree calls (degraded uncached + recovery), got %d", calls.Load())
	}

	// C) Pre-cancelled request before build starts leaves cache untouched.
	h.Srv.invalidateContextIndexCache()
	preCancelCtx, cancelPre := context.WithCancel(context.Background())
	cancelPre()
	reqPre, _ := h.buildReq(http.MethodGet, "/api/context/index", nil)
	_ = httptestResponse(h.Handler, reqPre.WithContext(preCancelCtx))
	if calls.Load() != 2 {
		t.Fatalf("pre-cancelled request should not have invoked worktree listing")
	}
	var idxFresh ContextIndexResponse
	if code := h.recJSON(t, http.MethodGet, "/api/context/index", nil, &idxFresh); code != http.StatusOK {
		t.Fatalf("fresh GET after pre-cancel status=%d", code)
	}
	if len(idxFresh.Worktrees) != 1 {
		t.Fatalf("expected fresh build with 1 worktree after pre-cancelled request, got %+v", idxFresh.Worktrees)
	}
}

func TestContextAPI_PlanDraftCacheAndSSE(t *testing.T) {
	h := newServerTestHarness(t, true)
	ts := mustLiveServer(t, h.Handler)
	sse := openSSEStream(t, ts.Client(), ts.URL, h.Token, 4*time.Second)
	defer sse.close()
	waitActiveCount(t, h.Srv.events, 1, 2*time.Second)

	// Empty query with empty cache returns [] without mutating swarms.
	var emptyResp struct {
		Drafts []ContextPlanDraft `json:"drafts"`
		Cached bool               `json:"cached"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/context/plan-draft", nil, &emptyResp); code != http.StatusOK {
		t.Fatalf("empty GET /api/context/plan-draft status=%d", code)
	}
	if emptyResp.Drafts == nil || len(emptyResp.Drafts) != 0 {
		t.Fatalf("expected non-nil empty drafts slice, got %+v", emptyResp.Drafts)
	}

	// Generate speculative plan drafts with preview=1 while SSE subscriber > 0.
	var genResp struct {
		Drafts       []ContextPlanDraft `json:"drafts"`
		GenerationMs float64            `json:"generation_ms"`
		Cached       bool               `json:"cached"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/context/plan-draft?q=Audit+authentication+middleware+and+add+tests&constraints=read-only+audit&preview=1", nil, &genResp); code != http.StatusOK {
		t.Fatalf("GET /api/context/plan-draft status=%d", code)
	}
	if genResp.Cached {
		t.Fatalf("expected first generation cached=false")
	}
	if len(genResp.Drafts) == 0 {
		t.Fatalf("expected at least 1 generated draft")
	}
	seenIDs := map[string]bool{}
	for _, d := range genResp.Drafts {
		if !strings.HasPrefix(d.ID, "drf-") || len(d.ID) != 16 {
			t.Fatalf("unexpected draft ID %q", d.ID)
		}
		if d.URI != "nectere://draft/"+d.ID {
			t.Fatalf("unexpected draft URI %q", d.URI)
		}
		if seenIDs[d.ID] {
			t.Fatalf("duplicate draft ID %q not deduplicated", d.ID)
		}
		seenIDs[d.ID] = true
		if len(d.Tasks) == 0 || d.TaskCount != len(d.Tasks) {
			t.Fatalf("invalid tasks/task_count on draft %+v", d)
		}
	}

	// Verify read-only SSE event context_plan_preview arrived.
	evName, evData, sseErr := readSSEEvent(t, sse.br)
	if sseErr != nil || evName != "context_plan_preview" || !strings.Contains(evData, genResp.Drafts[0].ID) {
		t.Fatalf("expected context_plan_preview SSE event with draft ID %q, got err=%v event=%q data=%q", genResp.Drafts[0].ID, sseErr, evName, evData)
	}

	// Verify zero side effects on SwarmManager.
	if got := h.Swarms.ListSwarmSummaries(); len(got) != 0 {
		t.Fatalf("plan-draft must have zero side effects, found %d swarms", len(got))
	}

	// Second identical query returns cached=true.
	var cachedResp struct {
		Drafts []ContextPlanDraft `json:"drafts"`
		Cached bool               `json:"cached"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/context/plan-draft?q=Audit+authentication+middleware+and+add+tests&constraints=read-only+audit", nil, &cachedResp); code != http.StatusOK {
		t.Fatalf("cached GET /api/context/plan-draft status=%d", code)
	}
	if !cachedResp.Cached || len(cachedResp.Drafts) != len(genResp.Drafts) {
		t.Fatalf("expected cached=true with %d drafts, got cached=%v len=%d", len(genResp.Drafts), cachedResp.Cached, len(cachedResp.Drafts))
	}

	// Two long constraint strings (>90 bytes) sharing an identical 95-byte prefix must get
	// distinct draft IDs and preserve their own full constraints without overwriting each other.
	longPrefix := strings.Repeat("strict-constraint-prefix-", 4) // 100 bytes > 90-byte cogitamus excerpt limit
	cA := longPrefix + "variant-alpha-only"
	cB := longPrefix + "variant-beta-only"
	var respA, respB struct {
		Drafts []ContextPlanDraft `json:"drafts"`
	}
	qA := url.Values{"q": {"Audit auth middleware"}, "constraints": {cA}}.Encode()
	qB := url.Values{"q": {"Audit auth middleware"}, "constraints": {cB}}.Encode()
	if code := h.recJSON(t, http.MethodGet, "/api/context/plan-draft?"+qA, nil, &respA); code != http.StatusOK || len(respA.Drafts) == 0 {
		t.Fatalf("plan-draft long constraints A failed: code=%d", code)
	}
	if code := h.recJSON(t, http.MethodGet, "/api/context/plan-draft?"+qB, nil, &respB); code != http.StatusOK || len(respB.Drafts) == 0 {
		t.Fatalf("plan-draft long constraints B failed: code=%d", code)
	}
	if respA.Drafts[0].ID == respB.Drafts[0].ID {
		t.Fatalf("long constraints differing past 90 bytes collided on draft ID %q", respA.Drafts[0].ID)
	}
	var fetchedA struct {
		Draft ContextPlanDraft `json:"draft"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/context/plan-draft/"+respA.Drafts[0].ID, nil, &fetchedA); code != http.StatusOK {
		t.Fatalf("GET draft A status=%d", code)
	}
	if fetchedA.Draft.Constraints != cA {
		t.Fatalf("draft A constraints overwritten: got %q, want %q", fetchedA.Draft.Constraints, cA)
	}

	// Resolve cached draft by ID and verify 404 on unknown ID.
	var byIDResp struct {
		Draft ContextPlanDraft `json:"draft"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/context/plan-draft/"+genResp.Drafts[0].ID, nil, &byIDResp); code != http.StatusOK {
		t.Fatalf("GET /api/context/plan-draft/{id} status=%d", code)
	}
	if byIDResp.Draft.ID != genResp.Drafts[0].ID {
		t.Fatalf("got draft ID %q, want %q", byIDResp.Draft.ID, genResp.Drafts[0].ID)
	}
	if rec404 := h.doRec(http.MethodGet, "/api/context/plan-draft/drf-000000000000", nil); rec404.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown draft, got %d", rec404.Code)
	}

	// Verify bounded 64-entry LRU + 15m TTL eviction in contextPlanDraftCache.
	curTime := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	cache := newContextPlanDraftCache()
	cache.nowFn = func() time.Time { return curTime }
	for i := range 70 {
		id := fmt.Sprintf("drf-%012d", i)
		cache.putBatch(fmt.Sprintf("goal-%d", i), "", []ContextPlanDraft{{
			ID:        id,
			URI:       "nectere://draft/" + id,
			Variant:   "balanced",
			Title:     fmt.Sprintf("Draft %d", i),
			Goal:      fmt.Sprintf("goal-%d", i),
			CreatedAt: curTime,
		}})
	}
	if len(cache.byID) != contextDraftCacheMax {
		t.Fatalf("expected bounded cache size %d, got %d", contextDraftCacheMax, len(cache.byID))
	}
	if _, ok := cache.get("drf-000000000000"); ok {
		t.Fatalf("expected oldest entry drf-000000000000 evicted")
	}
	if _, ok := cache.get("drf-000000000006"); !ok {
		t.Fatalf("expected drf-000000000006 present before touch")
	}
	cache.putBatch("goal-extra", "", []ContextPlanDraft{{ID: "drf-extra0000001", CreatedAt: curTime}})
	if _, ok := cache.get("drf-000000000006"); !ok {
		t.Fatalf("expected recently touched drf-000000000006 to survive LRU eviction")
	}
	if _, ok := cache.get("drf-000000000007"); ok {
		t.Fatalf("expected untouched drf-000000000007 to be evicted")
	}
	curTime = curTime.Add(16 * time.Minute)
	if _, ok := cache.get("drf-extra0000001"); ok {
		t.Fatalf("expected entry expired after 16m > 15m TTL")
	}
}

func TestContextAPI_PackagesFilterOlderSwarms(t *testing.T) {
	h := newServerTestHarness(t, true)
	var oldestID string
	for i := range 33 {
		title := fmt.Sprintf("Recent Swarm %02d", i+1)
		if i == 0 {
			title = "Ancient Target Swarm 01"
		}
		snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
			Title:             title,
			GoalPurpose:       fmt.Sprintf("Goal %d", i+1),
			CoordinatorConvID: fmt.Sprintf("coord-old-%d", i+1),
		})
		if i == 0 {
			oldestID = snap.SwarmID
		}
		time.Sleep(2 * time.Millisecond)
	}

	// Empty query caps at 32 swarms (128 packages).
	var allResp struct {
		Packages []ContextPackageSummary `json:"packages"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/context/packages", nil, &allResp); code != http.StatusOK {
		t.Fatalf("GET /api/context/packages status=%d", code)
	}
	if len(allResp.Packages) != contextPackageMaxSwarms*len(contextTierSpecs) {
		t.Fatalf("expected %d capped packages on empty query, got %d", contextPackageMaxSwarms*len(contextTierSpecs), len(allResp.Packages))
	}

	// Filtering applies BEFORE capping so the 33rd (oldest) swarm is found by exact title.
	var oldResp struct {
		Packages []ContextPackageSummary `json:"packages"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/context/packages?q=Ancient+Target+Swarm+01", nil, &oldResp); code != http.StatusOK {
		t.Fatalf("GET /api/context/packages?q=Ancient status=%d", code)
	}
	if len(oldResp.Packages) != 4 {
		t.Fatalf("expected 4 packages for oldest 33rd swarm, got %d", len(oldResp.Packages))
	}
	for _, pkg := range oldResp.Packages {
		if pkg.SwarmID != oldestID {
			t.Fatalf("unexpected swarm_id %q, want oldest %q", pkg.SwarmID, oldestID)
		}
	}
}

func TestContextAPI_PackagesBudgetsAndRevisionPinning(t *testing.T) {
	h := newServerTestHarness(t, true)
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Budget & Pinning Swarm",
		GoalPurpose:       "Verify context package assembly, token budgets, and @seq pinning",
		Constraints:       "strictly read-only",
		CoordinatorConvID: "coord-pkg",
	})
	w1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		Name:         "w1",
		Role:         swarm.RoleWorker,
		Brief:        "worker for package test",
	})
	v1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		Name:         "ver1",
		Role:         swarm.RoleVerifier,
		Model:        "flash-next",
		Brief:        "verifier for package test",
	})

	// 1. Create lifecycle task and pin BEFORE it is claimed, reported, or accepted.
	_, err := h.Swarms.CreateTask(swarm.CreateTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		Name:         "t_lifecycle",
		Purpose:      "lifecycle pin test task",
		ReadOnly:     true,
		Outputs:      []string{"output", "z_extra", "a_extra"},
		Witnesses:    []string{"ver1"},
	})
	mustOK(t, "CreateTask t_lifecycle", err)

	bEarly, err := h.Swarms.PostBoard(swarm.PostBoardRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		Text:         "BOARD_MARKER_EARLY",
		Silent:       true,
	})
	mustOK(t, "PostBoard early", err)
	seqBeforeClaim := bEarly.Seq

	time.Sleep(5 * time.Millisecond)

	// 2. Claim t_lifecycle, record seqAfterClaim.
	_, err = h.Swarms.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "t_lifecycle",
	})
	mustOK(t, "ClaimTask t_lifecycle", err)
	afterClaimSnap, _ := h.Swarms.GetSwarmReadOnly(snap.SwarmID)
	seqAfterClaim := afterClaimSnap.BoardSeq

	// 3. Report with multiple artifact slots (to verify sorted slot order in deep tier), review, and accept.
	_, err = h.Swarms.ReportWork(swarm.ReportWorkRequest{
		SwarmID:         snap.SwarmID,
		CallerConvID:    w1.ConversationID,
		TaskName:        "t_lifecycle",
		Content:         "primary output",
		AdditionalSlots: map[string]string{"z_extra": "zeta", "a_extra": "alpha"},
		Summary:         "LATER_REPORT_SUMMARY",
	})
	mustOK(t, "ReportWork t_lifecycle", err)
	_, err = h.Swarms.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: v1.ConversationID,
		TaskName:     "t_lifecycle",
		Assessment:   "LGTM",
	})
	mustOK(t, "WitnessReview t_lifecycle", err)
	_, err = h.Swarms.ResolveTask(swarm.ResolveTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		TaskName:     "t_lifecycle",
		Outcome:      "accept",
		Reason:       "verified",
	})
	mustOK(t, "ResolveTask t_lifecycle", err)

	// 4. Add a later task, later blackboard entry, and later board message AFTER seqBeforeClaim.
	_, err = h.Swarms.PutBlackboardEntry(context.Background(), swarm.PutBlackboardRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		Kind:         "finding",
		Domain:       "pin",
		Title:        "LATER_BB_TITLE",
		Body:         "LATER_BB_BODY",
	})
	mustOK(t, "PutBlackboardEntry late", err)

	longText := strings.Repeat("token-budget-payload-segment ", 220)
	for i := range 30 {
		_, err := h.Swarms.CreateTask(swarm.CreateTaskRequest{
			SwarmID:            snap.SwarmID,
			CallerConvID:       snap.CoordinatorConvID,
			Name:               fmt.Sprintf("pkg_task_%d", i),
			Purpose:            longText,
			AcceptanceCriteria: longText,
			ReadOnly:           true,
		})
		mustOK(t, "CreateTask bulk", err)
	}
	_, err = h.Swarms.PostBoard(swarm.PostBoardRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		Text:         "BOARD_MARKER_LATER_AFTER_PIN",
		Silent:       true,
	})
	mustOK(t, "PostBoard late", err)

	liveSnap, _ := h.Swarms.GetSwarmReadOnly(snap.SwarmID)

	// Verify budget enforcement across all 4 live tiers + deterministic sorted artifact slots in deep tier.
	for _, tc := range []struct {
		tier   string
		budget int
	}{
		{"glance", 250},
		{"brief", 1000},
		{"handoff", 4000},
		{"deep", 16000},
	} {
		var detResp struct {
			Package ContextPackageDetail `json:"package"`
		}
		if code := h.recJSON(t, http.MethodGet, fmt.Sprintf("/api/context/packages/%s/%s", snap.SwarmID, tc.tier), nil, &detResp); code != http.StatusOK {
			t.Fatalf("GET /api/context/packages/%s/%s status=%d", snap.SwarmID, tc.tier, code)
		}
		pkg := detResp.Package
		if pkg.TokenBudget != tc.budget {
			t.Fatalf("tier %s budget=%d, want %d", tc.tier, pkg.TokenBudget, tc.budget)
		}
		if pkg.EstimatedTokens > tc.budget {
			t.Fatalf("tier %s exceeded budget: est=%d > budget=%d", tc.tier, pkg.EstimatedTokens, tc.budget)
		}
		if len(pkg.Content) > tc.budget*4 {
			t.Fatalf("tier %s exceeded byte budget: len=%d > %d", tc.tier, len(pkg.Content), tc.budget*4)
		}
		if tc.tier == "brief" && !pkg.Truncated {
			t.Fatalf("expected brief tier to be marked truncated for large swarm")
		}
		if pkg.SnapshotPinned {
			t.Fatalf("expected live package snapshot_pinned=false")
		}
		if tc.tier == "deep" {
			idxA := strings.Index(pkg.Content, "Artifact `a_extra`")
			idxOut := strings.Index(pkg.Content, "Artifact `output`")
			idxZ := strings.Index(pkg.Content, "Artifact `z_extra`")
			if idxA < 0 || idxOut < 0 || idxZ < 0 || !(idxA < idxOut && idxOut < idxZ) {
				t.Fatalf("deep tier artifacts not in sorted order: a=%d output=%d z=%d", idxA, idxOut, idxZ)
			}
		}
	}

	// Pin at seqBeforeClaim: timeline and blackboard stop at seqBeforeClaim, while live sections note seq#M.
	var pinBeforeResp struct {
		Package ContextPackageDetail `json:"package"`
	}
	if code := h.recJSON(t, http.MethodGet, fmt.Sprintf("/api/context/packages/%s/handoff@%d", snap.SwarmID, seqBeforeClaim), nil, &pinBeforeResp); code != http.StatusOK {
		t.Fatalf("GET pinned package before claim status=%d", code)
	}
	pinBefore := pinBeforeResp.Package
	if !pinBefore.SnapshotPinned || pinBefore.BoardSeq != seqBeforeClaim || pinBefore.RequestedSeq != seqBeforeClaim || pinBefore.LiveSeq != liveSnap.BoardSeq {
		t.Fatalf("unexpected pin metadata: %+v (want live_seq=%d)", pinBefore, liveSnap.BoardSeq)
	}
	wantHeader := fmt.Sprintf("pinned `@%d`: the timeline and blackboard stop at #%d. Progress, tasks, accords and members are live as of `seq#%d`.", seqBeforeClaim, seqBeforeClaim, liveSnap.BoardSeq)
	if !strings.Contains(pinBefore.Content, wantHeader) {
		t.Fatalf("expected pinned header %q, got:\n%s", wantHeader, pinBefore.Content)
	}
	if strings.Contains(pinBefore.Content, "LATER_BB_TITLE") || strings.Contains(pinBefore.Content, "BOARD_MARKER_LATER_AFTER_PIN") {
		t.Fatalf("future blackboard/board entries leaked past @%d:\n%s", seqBeforeClaim, pinBefore.Content)
	}
	if !strings.Contains(pinBefore.Content, "BOARD_MARKER_EARLY") {
		t.Fatalf("expected early board marker at @%d", seqBeforeClaim)
	}

	// Glance tier pinned at seqBeforeClaim must report live_seq and pinned header.
	var glancePinResp struct {
		Package ContextPackageDetail `json:"package"`
	}
	if code := h.recJSON(t, http.MethodGet, fmt.Sprintf("/api/context/packages/%s/glance@%d", snap.SwarmID, seqBeforeClaim), nil, &glancePinResp); code != http.StatusOK {
		t.Fatalf("GET pinned glance status=%d", code)
	}
	if !glancePinResp.Package.SnapshotPinned || glancePinResp.Package.BoardSeq != seqBeforeClaim || glancePinResp.Package.LiveSeq != liveSnap.BoardSeq {
		t.Fatalf("unexpected glance pin metadata: %+v", glancePinResp.Package)
	}
	if !strings.Contains(glancePinResp.Package.Content, wantHeader) {
		t.Fatalf("expected glance@%d header %q, got:\n%s", seqBeforeClaim, wantHeader, glancePinResp.Package.Content)
	}

	// Pin at seqAfterClaim: timeline stops at seqAfterClaim and does not leak later board entries.
	var pinClaimResp struct {
		Package ContextPackageDetail `json:"package"`
	}
	if code := h.recJSON(t, http.MethodGet, fmt.Sprintf("/api/context/packages/%s/handoff@%d", snap.SwarmID, seqAfterClaim), nil, &pinClaimResp); code != http.StatusOK {
		t.Fatalf("GET pinned package after claim status=%d", code)
	}
	if !pinClaimResp.Package.SnapshotPinned || pinClaimResp.Package.BoardSeq != seqAfterClaim || pinClaimResp.Package.LiveSeq != liveSnap.BoardSeq {
		t.Fatalf("unexpected after-claim pin metadata: %+v", pinClaimResp.Package)
	}
	if strings.Contains(pinClaimResp.Package.Content, "BOARD_MARKER_LATER_AFTER_PIN") || !strings.Contains(pinClaimResp.Package.Content, "BOARD_MARKER_EARLY") {
		t.Fatalf("unexpected timeline cutoff at @%d:\n%s", seqAfterClaim, pinClaimResp.Package.Content)
	}

	// Verify unreached @<seq> reports snapshot_pinned=false with live board_seq and live_seq.
	var futureResp struct {
		Package ContextPackageDetail `json:"package"`
	}
	if code := h.recJSON(t, http.MethodGet, fmt.Sprintf("/api/context/packages/%s/handoff?seq=%d", snap.SwarmID, liveSnap.BoardSeq+500), nil, &futureResp); code != http.StatusOK {
		t.Fatalf("GET future seq status=%d", code)
	}
	if futureResp.Package.SnapshotPinned || futureResp.Package.BoardSeq != liveSnap.BoardSeq || futureResp.Package.LiveSeq != liveSnap.BoardSeq || futureResp.Package.RequestedSeq != liveSnap.BoardSeq+500 {
		t.Fatalf("unexpected future seq metadata: %+v", futureResp.Package)
	}

	// Error paths: invalid tier -> 400, unknown swarm -> 404.
	if rec := h.doRec(http.MethodGet, fmt.Sprintf("/api/context/packages/%s/bogus", snap.SwarmID), nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid tier, got %d", rec.Code)
	}
	if rec := h.doRec(http.MethodGet, "/api/context/packages/swm-missing/brief", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown swarm, got %d", rec.Code)
	}
}

func TestContextAPI_PinnedDependencyUnlockAndDeepArtifacts(t *testing.T) {
	h := newServerTestHarness(t, true)
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Pinned Dependency & Artifacts Swarm",
		GoalPurpose:       "Verify live task/artifact fidelity and timeline/blackboard cutoff when pinned @N",
		CoordinatorConvID: "coord-dep-pin",
	})
	w1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		Name:         "w1",
		Role:         swarm.RoleWorker,
		Brief:        "worker for dep pin test",
	})
	v1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		Name:         "ver1",
		Role:         swarm.RoleVerifier,
		Model:        "flash-next",
		Brief:        "verifier for dep pin test",
	})

	const (
		primaryPayload = "primary artifact output payload"
		alphaPayload   = "alpha secondary payload"
		zetaPayload    = "zeta trailing payload"
	)
	_, err := h.Swarms.CreateTask(swarm.CreateTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		Name:         "task_a",
		Purpose:      "upstream producer",
		ReadOnly:     true,
		Outputs:      []string{"output", "z_extra", "a_extra"},
		Witnesses:    []string{"ver1"},
	})
	mustOK(t, "CreateTask task_a", err)
	_, err = h.Swarms.CreateTask(swarm.CreateTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		Name:         "task_b",
		Purpose:      "downstream consumer",
		ReadOnly:     true,
		DependsOn:    []swarm.PendingTaskDep{{Input: "task_a", TaskName: "task_a", Outcome: "accepted", Slot: "output"}},
	})
	mustOK(t, "CreateTask task_b", err)

	_, err = h.Swarms.PutBlackboardEntry(context.Background(), swarm.PutBlackboardRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		Kind:         "finding",
		Domain:       "pin",
		Title:        "BB_BEFORE_ACCEPT",
		Body:         "early blackboard item",
	})
	mustOK(t, "PutBlackboardEntry before accept", err)

	_, err = h.Swarms.ClaimTask(swarm.ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: w1.ConversationID, TaskName: "task_a"})
	mustOK(t, "ClaimTask task_a", err)
	_, err = h.Swarms.ReportWork(swarm.ReportWorkRequest{
		SwarmID:         snap.SwarmID,
		CallerConvID:    w1.ConversationID,
		TaskName:        "task_a",
		Content:         primaryPayload,
		AdditionalSlots: map[string]string{"z_extra": zetaPayload, "a_extra": alphaPayload},
		Summary:         "task_a produced multi-slot artifacts",
	})
	mustOK(t, "ReportWork task_a", err)
	_, err = h.Swarms.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: v1.ConversationID,
		TaskName:     "task_a",
		Dissent:      false,
		Assessment:   "approved",
	})
	mustOK(t, "WitnessReview task_a", err)
	_, err = h.Swarms.ResolveTask(swarm.ResolveTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		TaskName:     "task_a",
		Outcome:      "accept",
		Reason:       "verified",
	})
	mustOK(t, "ResolveTask task_a", err)

	snapAtN, ok := h.Swarms.GetSwarmReadOnly(snap.SwarmID)
	if !ok || snapAtN == nil {
		t.Fatalf("GetSwarmReadOnly after accept missing")
	}
	seqN := snapAtN.BoardSeq

	time.Sleep(5 * time.Millisecond)
	_, err = h.Swarms.PutBlackboardEntry(context.Background(), swarm.PutBlackboardRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		Kind:         "finding",
		Domain:       "pin",
		Title:        "BB_AFTER_N",
		Body:         "later blackboard entry excluded at @N",
	})
	mustOK(t, "PutBlackboardEntry after N", err)
	_, err = h.Swarms.PostBoard(swarm.PostBoardRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		Text:         "BOARD_AFTER_N",
		Silent:       true,
	})
	mustOK(t, "PostBoard after N", err)

	liveSnap, ok := h.Swarms.GetSwarmReadOnly(snap.SwarmID)
	if !ok || liveSnap == nil {
		t.Fatalf("GetSwarmReadOnly live missing")
	}
	seqM := liveSnap.BoardSeq
	if seqM <= seqN {
		t.Fatalf("expected live seq %d > pinned seq %d", seqM, seqN)
	}

	// handoff@N must show task_b as unclaimed, name the live sections in the header, and stop timeline/blackboard at N.
	var handoffResp struct {
		Package ContextPackageDetail `json:"package"`
	}
	if code := h.recJSON(t, http.MethodGet, fmt.Sprintf("/api/context/packages/%s/handoff@%d", snap.SwarmID, seqN), nil, &handoffResp); code != http.StatusOK {
		t.Fatalf("GET handoff@%d status=%d", seqN, code)
	}
	handoffPkg := handoffResp.Package
	if !handoffPkg.SnapshotPinned || handoffPkg.BoardSeq != seqN || handoffPkg.RequestedSeq != seqN || handoffPkg.LiveSeq != seqM {
		t.Fatalf("unexpected handoff@%d metadata: %+v (want board_seq=%d live_seq=%d)", seqN, handoffPkg, seqN, seqM)
	}
	wantHeader := fmt.Sprintf("pinned `@%d`: the timeline and blackboard stop at #%d. Progress, tasks, accords and members are live as of `seq#%d`.", seqN, seqN, seqM)
	if !strings.Contains(handoffPkg.Content, wantHeader) {
		t.Fatalf("handoff@%d header missing %q:\n%s", seqN, wantHeader, handoffPkg.Content)
	}
	if !strings.Contains(handoffPkg.Content, "**task_b** [`unclaimed`]") {
		t.Fatalf("expected handoff@%d to show task_b as unclaimed:\n%s", seqN, handoffPkg.Content)
	}
	if strings.Contains(handoffPkg.Content, "BOARD_AFTER_N") || strings.Contains(handoffPkg.Content, "BB_AFTER_N") {
		t.Fatalf("handoff@%d leaked post-@N board/blackboard entry:\n%s", seqN, handoffPkg.Content)
	}
	if !strings.Contains(handoffPkg.Content, "BB_BEFORE_ACCEPT") {
		t.Fatalf("handoff@%d missing pre-@N blackboard entry:\n%s", seqN, handoffPkg.Content)
	}

	// deep@N must show real non-zero artifact sizes and every slot.
	var deepResp struct {
		Package ContextPackageDetail `json:"package"`
	}
	if code := h.recJSON(t, http.MethodGet, fmt.Sprintf("/api/context/packages/%s/deep@%d", snap.SwarmID, seqN), nil, &deepResp); code != http.StatusOK {
		t.Fatalf("GET deep@%d status=%d", seqN, code)
	}
	deepPkg := deepResp.Package
	if !deepPkg.SnapshotPinned || deepPkg.LiveSeq != seqM {
		t.Fatalf("unexpected deep@%d metadata: %+v", seqN, deepPkg)
	}
	taskA := liveSnap.Tasks["task_a"]
	for _, slot := range []string{"a_extra", "output", "z_extra"} {
		ref, ok := taskA.Artifacts[slot]
		if !ok || ref.Size == 0 {
			t.Fatalf("expected non-zero live artifact %q on task_a, got %+v", slot, ref)
		}
		wantLine := fmt.Sprintf("Artifact `%s`: `%s` (%d bytes)", slot, ref.Digest, ref.Size)
		if !strings.Contains(deepPkg.Content, wantLine) {
			t.Fatalf("deep@%d missing real artifact line %q:\n%s", seqN, wantLine, deepPkg.Content)
		}
	}

	// resolveContextURI metadata map must include live_seq alongside board_seq/requested_seq/snapshot_pinned.
	_, _, _, meta, err := h.Srv.resolveContextURI(context.Background(), fmt.Sprintf("nectere://context/%s/handoff@%d", snap.SwarmID, seqN))
	mustOK(t, "resolveContextURI handoff@N", err)
	if meta["board_seq"] != seqN || meta["live_seq"] != seqM || meta["requested_seq"] != seqN || meta["snapshot_pinned"] != true {
		t.Fatalf("unexpected resolveContextURI metadata: %+v (want board_seq=%d live_seq=%d requested_seq=%d pinned=true)", meta, seqN, seqM, seqN)
	}

	// Newest-entries check: 10 blackboard entries + brief tail-slicing (includes BB_ENTRY_10, excludes BB_ENTRY_01).
	for i := 1; i <= 10; i++ {
		_, err = h.Swarms.PutBlackboardEntry(context.Background(), swarm.PutBlackboardRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: snap.CoordinatorConvID,
			Kind:         "finding",
			Domain:       "tail",
			Title:        fmt.Sprintf("BB_ENTRY_%02d", i),
			Body:         fmt.Sprintf("body %02d", i),
		})
		mustOK(t, "PutBlackboardEntry tail", err)
	}
	var briefResp struct {
		Package ContextPackageDetail `json:"package"`
	}
	if code := h.recJSON(t, http.MethodGet, fmt.Sprintf("/api/context/packages/%s/brief", snap.SwarmID), nil, &briefResp); code != http.StatusOK {
		t.Fatalf("GET live brief status=%d", code)
	}
	if !strings.Contains(briefResp.Package.Content, "BB_ENTRY_10") || strings.Contains(briefResp.Package.Content, "BB_ENTRY_01") {
		t.Fatalf("expected brief tier to tail-slice newest blackboard entries (include BB_ENTRY_10, exclude BB_ENTRY_01), got:\n%s", briefResp.Package.Content)
	}
}

func TestContextAPI_BlackboardTailKeepsNewestEntries(t *testing.T) {
	h := newServerTestHarness(t, true)
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Blackboard Tail Swarm",
		GoalPurpose:       "Verify context index and package queries retain newest N blackboard entries",
		CoordinatorConvID: "coord-bb-tail",
	})

	putN := func(from, to int) *swarm.BlackboardEntry {
		t.Helper()
		var last *swarm.BlackboardEntry
		for i := from; i <= to; i++ {
			e, err := h.Swarms.PutBlackboardEntry(context.Background(), swarm.PutBlackboardRequest{
				SwarmID:      snap.SwarmID,
				CallerConvID: snap.CoordinatorConvID,
				Kind:         "finding",
				Domain:       "tail",
				Title:        fmt.Sprintf("BB_ITEM_%03d", i),
				Body:         fmt.Sprintf("b%03d", i),
			})
			mustOK(t, fmt.Sprintf("PutBlackboardEntry %d", i), err)
			last = e
		}
		return last
	}

	// (a) With 60 blackboard entries (>50 limit), GET /api/context/index keeps newest 50 including the 60th entry.
	_ = putN(1, 60)
	var idxResp ContextIndexResponse
	if code := h.recJSON(t, http.MethodGet, "/api/context/index", nil, &idxResp); code != http.StatusOK {
		t.Fatalf("GET /api/context/index status=%d", code)
	}
	var found60 bool
	var found01 bool
	var bbLen int
	for _, sw := range idxResp.Swarms {
		if sw.SwarmID != snap.SwarmID {
			continue
		}
		bbLen = len(sw.Blackboard)
		for _, bb := range sw.Blackboard {
			if bb.Title == "BB_ITEM_060" {
				found60 = true
			}
			if bb.Title == "BB_ITEM_001" {
				found01 = true
			}
		}
	}
	if bbLen != contextIndexBlackboardLimit || !found60 || found01 {
		t.Fatalf("expected index blackboard tail len=%d with BB_ITEM_060 and without BB_ITEM_001, got len=%d found60=%v found01=%v",
			contextIndexBlackboardLimit, bbLen, found60, found01)
	}

	// (b) With 205 blackboard entries (>200 limit), GET /api/context/packages/{id}/brief contains the 205th entry.
	entry205 := putN(61, 205)
	var briefResp struct {
		Package ContextPackageDetail `json:"package"`
	}
	if code := h.recJSON(t, http.MethodGet, fmt.Sprintf("/api/context/packages/%s/brief", snap.SwarmID), nil, &briefResp); code != http.StatusOK {
		t.Fatalf("GET /api/context/packages/{id}/brief status=%d", code)
	}
	if !strings.Contains(briefResp.Package.Content, "BB_ITEM_205") || strings.Contains(briefResp.Package.Content, "BB_ITEM_001") {
		t.Fatalf("expected brief package to contain BB_ITEM_205 and exclude BB_ITEM_001, got:\n%s", briefResp.Package.Content)
	}

	// Nearest edge check: deep tier retains the last 200 (006..205, excluding 001), and URI lookup finds the 205th entry.
	var deepResp struct {
		Package ContextPackageDetail `json:"package"`
	}
	if code := h.recJSON(t, http.MethodGet, fmt.Sprintf("/api/context/packages/%s/deep", snap.SwarmID), nil, &deepResp); code != http.StatusOK {
		t.Fatalf("GET /api/context/packages/{id}/deep status=%d", code)
	}
	if !strings.Contains(deepResp.Package.Content, "BB_ITEM_205") || strings.Contains(deepResp.Package.Content, "BB_ITEM_001") {
		t.Fatalf("expected deep package to contain BB_ITEM_205 and exclude BB_ITEM_001, got:\n%s", deepResp.Package.Content)
	}
	content, _, _, _, err := h.Srv.resolveContextURI(context.Background(), fmt.Sprintf("nectere://blackboard/%s/%s", snap.SwarmID, entry205.ID))
	mustOK(t, "resolveContextURI 205th blackboard entry", err)
	if !strings.Contains(content, "BB_ITEM_205") {
		t.Fatalf("resolveContextURI missing BB_ITEM_205:\n%s", content)
	}
}

func TestContextAPI_PinnedBeyond1000BoardEntries(t *testing.T) {
	h := newServerTestHarness(t, true)
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Deep History Swarm",
		GoalPurpose:       "Verify forward pagination for pins older than last 1000 board entries",
		CoordinatorConvID: "coord-deep-hist",
	})
	_, err := h.Swarms.PutBlackboardEntry(context.Background(), swarm.PutBlackboardRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		Kind:         "finding",
		Domain:       "hist",
		Title:        "EARLY_BB_BEFORE_1000",
		Body:         "early blackboard entry",
	})
	mustOK(t, "PutBlackboardEntry early", err)
	earlyPost, err := h.Swarms.PostBoard(swarm.PostBoardRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		Text:         "EARLY_BOARD_BEFORE_1000",
		Silent:       true,
	})
	mustOK(t, "PostBoard early", err)
	pinSeq := earlyPost.Seq

	time.Sleep(5 * time.Millisecond)
	for i := range 1005 {
		_, err := h.Swarms.PostBoard(swarm.PostBoardRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: snap.CoordinatorConvID,
			Text:         fmt.Sprintf("filler-%d", i),
			Silent:       true,
		})
		mustOK(t, "PostBoard filler", err)
	}
	_, err = h.Swarms.PutBlackboardEntry(context.Background(), swarm.PutBlackboardRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		Kind:         "finding",
		Domain:       "hist",
		Title:        "LATE_BB_AFTER_1000",
		Body:         "late blackboard entry that must be excluded",
	})
	mustOK(t, "PutBlackboardEntry late", err)

	var pinResp struct {
		Package ContextPackageDetail `json:"package"`
	}
	if code := h.recJSON(t, http.MethodGet, fmt.Sprintf("/api/context/packages/%s/handoff@%d", snap.SwarmID, pinSeq), nil, &pinResp); code != http.StatusOK {
		t.Fatalf("GET handoff@%d status=%d", pinSeq, code)
	}
	pkg := pinResp.Package
	if !pkg.SnapshotPinned || pkg.BoardSeq != pinSeq {
		t.Fatalf("unexpected pin metadata: %+v", pkg)
	}
	if !strings.Contains(pkg.Content, "EARLY_BOARD_BEFORE_1000") || !strings.Contains(pkg.Content, "EARLY_BB_BEFORE_1000") {
		t.Fatalf("pin older than 1000 entries lost early board/blackboard data:\n%s", pkg.Content)
	}
	if strings.Contains(pkg.Content, "LATE_BB_AFTER_1000") || strings.Contains(pkg.Content, "filler-1000") {
		t.Fatalf("pin older than 1000 entries leaked late blackboard/board data:\n%s", pkg.Content)
	}
}

func TestContextAPI_ResolveContextURI(t *testing.T) {
	h := newServerTestHarness(t, true, func(cfg *Config) {
		cfg.HostLabel = "host-uri"
	})
	pipeDir := filepath.Join(h.PluginRoot, "pipelines")
	mustOK(t, "mkdir pipelines", os.MkdirAll(pipeDir, 0o755))
	mustOK(t, "write pipeline", os.WriteFile(filepath.Join(pipeDir, "uri-dag.yaml"), []byte("name: uri-dag\nnodes:\n  - id: s1\n    agent: worker\n    prompt: go\n"), 0o644))

	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "URI Resolution Swarm",
		GoalPurpose:       "Resolve all Nectere URI kinds",
		CoordinatorConvID: "coord-uri",
	})
	w1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		Name:         "w1",
		Role:         swarm.RoleWorker,
		Brief:        "worker for URI test",
	})
	mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		Name:         "v1",
		Role:         swarm.RoleVerifier,
		Model:        "flash-next",
		Brief:        "verifier for URI test",
	})
	_, err := h.Swarms.CreateTask(swarm.CreateTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		Name:         "t_uri",
		Purpose:      "produce artifact",
		ReadOnly:     true,
		Witnesses:    []string{"v1"},
	})
	mustOK(t, "CreateTask", err)
	_, err = h.Swarms.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "t_uri",
	})
	mustOK(t, "ClaimTask", err)
	_, err = h.Swarms.ReportWork(swarm.ReportWorkRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "t_uri",
		Content:      "# Artifact Output\nverified payload",
		Summary:      "done",
	})
	mustOK(t, "ReportWork", err)
	_, err = h.Swarms.OpenAccord(swarm.OpenAccordRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		GateID:       "g_uri",
		Purpose:      "URI gate",
		Voters:       []string{"w1", "v1"},
		Options:      []swarm.AccordOptionSpec{{ID: "a", Title: "Opt A"}, {ID: "b", Title: "Opt B"}},
	})
	mustOK(t, "OpenAccord", err)
	bbEntry, err := h.Swarms.PutBlackboardEntry(context.Background(), swarm.PutBlackboardRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		Kind:         "finding",
		Domain:       "uri",
		Title:        "URI Blackboard",
		Body:         "Blackboard body text",
	})
	mustOK(t, "PutBlackboardEntry", err)

	// Seed a plan draft via HTTP so nectere://draft/<id> resolves.
	var draftResp struct {
		Drafts []ContextPlanDraft `json:"drafts"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/context/plan-draft?q=Design+context+bridge", nil, &draftResp); code != http.StatusOK || len(draftResp.Drafts) == 0 {
		t.Fatalf("failed to seed plan draft: code=%d", code)
	}

	ctx := context.Background()
	cases := []struct {
		uri         string
		wantSubstr  string
		wantKind    string
		wantErrText string
	}{
		{"nectere://swarm/" + snap.SwarmID, "URI Resolution Swarm", "swarm", ""},
		{"nectere://context/" + snap.SwarmID + "/brief", "URI Resolution Swarm", "context", ""},
		{"nectere://draft/" + draftResp.Drafts[0].ID, "Design context bridge", "draft", ""},
		{"nectere://task/" + snap.SwarmID + "/t_uri", "produce artifact", "task", ""},
		{"nectere://accord/" + snap.SwarmID + "/g_uri", "URI gate", "accord", ""},
		{"nectere://member/" + snap.SwarmID + "/w1", "worker", "member", ""},
		{"nectere://blackboard/" + snap.SwarmID + "/" + bbEntry.ID, "Blackboard body text", "blackboard", ""},
		{"nectere://artifact/" + snap.SwarmID + "/t_uri/output", "verified payload", "artifact", ""},
		{"nectere://dag/uri-dag", "uri-dag", "dag", ""},
		{"sidecar://nectere/dag_runner", "Nectere Sidecar Overview", "sidecar", ""},
		{"http://127.0.0.1:43210/?swarm=" + snap.SwarmID, "URI Resolution Swarm", "swarm", ""},
		{"sidecar://other/dag_runner", "", "", "unsupported sidecar URI"},
		{"http://example.com/swarm", "", "", "unsupported http host"},
	}

	for _, tc := range cases {
		content, title, mediaType, meta, err := h.Srv.resolveContextURI(ctx, tc.uri)
		if tc.wantErrText != "" {
			if err == nil || !strings.Contains(err.Error(), tc.wantErrText) {
				t.Errorf("resolveContextURI(%q) err=%v, want substring %q", tc.uri, err, tc.wantErrText)
			}
			continue
		}
		if err != nil {
			t.Errorf("resolveContextURI(%q) unexpected err: %v", tc.uri, err)
			continue
		}
		if title == "" || mediaType == "" || !strings.Contains(content, tc.wantSubstr) {
			t.Errorf("resolveContextURI(%q) missing expected output; title=%q media=%q content=%q", tc.uri, title, mediaType, content)
		}
		if meta["kind"] != tc.wantKind {
			t.Errorf("resolveContextURI(%q) meta[kind]=%v, want %q", tc.uri, meta["kind"], tc.wantKind)
		}
	}
}

func httptestResponse(handler http.Handler, req *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func BenchmarkContextAPI(b *testing.B) {
	cfg := Config{PluginRoot: b.TempDir(), DataDir: b.TempDir(), Token: "bench-tok", LS: &tkStubLS{}}
	mgr, err := swarm.NewManager(cfg.LS, cfg.DataDir, cfg.DataDir, nil)
	if err != nil {
		b.Fatalf("NewManager: %v", err)
	}
	b.Cleanup(mgr.Close)
	cfg.Swarms = mgr
	srv := New(cfg)
	b.Cleanup(srv.Close)

	snap, err := mgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "Bench Swarm",
		GoalPurpose:       "Benchmark context API endpoints",
		CoordinatorConvID: "coord-bench",
	})
	if err != nil {
		b.Fatalf("InitSwarm: %v", err)
	}
	for i := range 4 {
		_, _ = mgr.CreateTask(swarm.CreateTaskRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: snap.CoordinatorConvID,
			Name:         fmt.Sprintf("bench_t%d", i),
			Purpose:      "benchmark task",
			ReadOnly:     true,
		})
	}
	h := &serverTestHarness{Srv: srv, Handler: srv.Handler(), Swarms: mgr, Token: cfg.Token}

	// Warm caches.
	_ = h.doRec(http.MethodGet, "/api/context/index", nil)
	_ = h.doRec(http.MethodGet, "/api/context/plan-draft?q=Benchmark+context+routing", nil)

	b.Run("IndexCacheHit", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			req, _ := h.buildReq(http.MethodGet, "/api/context/index", nil)
			rec := httptest.NewRecorder()
			h.Handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				b.Fatalf("status=%d", rec.Code)
			}
		}
	})
	b.Run("IndexColdBuild", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			srv.invalidateContextIndexCache()
			req, _ := h.buildReq(http.MethodGet, "/api/context/index", nil)
			rec := httptest.NewRecorder()
			h.Handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				b.Fatalf("status=%d", rec.Code)
			}
		}
	})
	b.Run("PlanDraftCached", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			req, _ := h.buildReq(http.MethodGet, "/api/context/plan-draft?q=Benchmark+context+routing", nil)
			rec := httptest.NewRecorder()
			h.Handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				b.Fatalf("status=%d", rec.Code)
			}
		}
	})
	b.Run("PackageBrief", func(b *testing.B) {
		b.ReportAllocs()
		target := fmt.Sprintf("/api/context/packages/%s/brief", snap.SwarmID)
		for b.Loop() {
			req, _ := h.buildReq(http.MethodGet, target, nil)
			rec := httptest.NewRecorder()
			h.Handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				b.Fatalf("status=%d", rec.Code)
			}
		}
	})
	b.Run("ResolveContextURI", func(b *testing.B) {
		uri := "nectere://context/" + snap.SwarmID + "/brief"
		ctx := context.Background()
		b.ReportAllocs()
		for b.Loop() {
			if _, _, _, _, err := srv.resolveContextURI(ctx, uri); err != nil {
				b.Fatalf("resolveContextURI: %v", err)
			}
		}
	})
}
