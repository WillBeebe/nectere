package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/swarm"
)

// TestUIMemory100x_GoWireCacheBlackboardTranscriptVerifyAndChunks verifies
// server-side memory invariants (b) snapshot byte cap & same-board_seq eviction,
// (c) ?view=ui + gzip + ETag/304 + X-Uncompressed-Bytes + since_seq deltas +
// CountBlackboard + paged outcome/patch cache + transcripts limit cap +
// single-item raw /verify, and (h) lazy chunk endpoints + index.html chunking.
func TestUIMemory100x_GoWireCacheBlackboardTranscriptVerifyAndChunks(t *testing.T) {
	// (b) swarmSnapshotCache 16 MiB byte cap and same-board_seq variant eviction.
	cache := newSwarmSnapshotCache(64)
	if defaultSwarmSnapshotCacheMaxBytes != 16<<20 {
		t.Fatalf("defaultSwarmSnapshotCacheMaxBytes = %d, want %d", defaultSwarmSnapshotCacheMaxBytes, 16<<20)
	}
	bigBlob := bytes.Repeat([]byte("x"), 2<<20)
	for i := 0; i < 12; i++ {
		sw := &swarm.SwarmSnapshot{
			SwarmID:  "swm-cap-" + strconv.Itoa(i),
			Status:   swarm.SwarmStatusActive,
			BoardSeq: 1,
		}
		key := makeSwarmSnapshotCacheKey(sw, swarmViewUI, false, 0, 0)
		cache.put(key, &cachedSwarmPayload{raw: append([]byte(nil), bigBlob...), etag: key.etag()})
	}
	st := cache.Stats()
	if st.Bytes > st.MaxBytes {
		t.Fatalf("snapshot cache exceeded max bytes: %d > %d", st.Bytes, st.MaxBytes)
	}
	// Same-board_seq variant eviction when memberCount/blackboardCount changes.
	kSeqA := makeSwarmSnapshotCacheKey(&swarm.SwarmSnapshot{SwarmID: "swm-same-seq", Status: swarm.SwarmStatusActive, BoardSeq: 42}, swarmViewUI, false, 0, 0)
	kSeqB := makeSwarmSnapshotCacheKey(&swarm.SwarmSnapshot{SwarmID: "swm-same-seq", Status: swarm.SwarmStatusActive, BoardSeq: 42}, swarmViewUI, false, 5, 0)
	cache.put(kSeqA, &cachedSwarmPayload{raw: []byte(`{"swarm":{"swarm_id":"swm-same-seq","board_seq":42}}`), etag: kSeqA.etag()})
	cache.put(kSeqB, &cachedSwarmPayload{raw: []byte(`{"swarm":{"swarm_id":"swm-same-seq","board_seq":42,"blackboard_count":5}}`), etag: kSeqB.etag()})
	if cache.get(kSeqA) != nil {
		t.Fatal("expected older same-board_seq variant kSeqA to be evicted when kSeqB was inserted")
	}

	// (c) + (h) End-to-end HTTP routes with real Manager & Server.
	h := newServerTestHarness(t, true, func(c *Config) { c.Token = "tok-uimem-100x" })
	ctx := context.Background()
	coordConv := "conv-uimem-coord"
	parent := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "UI Mem Integration Parent",
		GoalPurpose:       "Integration test for 100x UI memory routes",
		CoordinatorConvID: coordConv,
		ConstitutionalL0:  strings.Repeat("L0 clause ", 30),
	})
	w1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID: parent.SwarmID, CallerConvID: coordConv,
		Name: "w1", Role: swarm.RoleWorker, Brief: strings.Repeat("brief ", 100), StartParked: true,
	})
	v1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID: parent.SwarmID, CallerConvID: coordConv,
		Name: "v1", Role: swarm.RoleVerifier, Brief: "verifier", StartParked: true,
	})
	_, err := h.Swarms.CreateTasksBatch(parent.SwarmID, coordConv, []swarm.CreateTaskRequest{
		{Name: "t1", Purpose: strings.Repeat("task purpose ", 80), Witnesses: []string{"v1"}, Outputs: []string{"output", "patch"}},
		{Name: "t2", Purpose: "second task", Witnesses: []string{"v1"}},
	})
	srvMust(t, err)
	_, err = h.Swarms.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: parent.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t1", Assignee: "w1",
	})
	srvMust(t, err)
	patchText := "--- a/foo.go\n+++ b/foo.go\n" + strings.Repeat("line\n", 4000)
	_, err = h.Swarms.ReportWork(swarm.ReportWorkRequest{
		SwarmID: parent.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t1",
		Content: "delivered", Summary: "done t1", Slot: "output",
		AdditionalSlots: map[string]string{"patch": patchText},
	})
	srvMust(t, err)
	_, err = h.Swarms.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID: parent.SwarmID, CallerConvID: v1.ConversationID, TaskName: "t1", Assessment: "ok",
	})
	srvMust(t, err)
	_, err = h.Swarms.ResolveTask(swarm.ResolveTaskRequest{
		SwarmID: parent.SwarmID, CallerConvID: coordConv, TaskName: "t1", Outcome: "accept",
	})
	srvMust(t, err)
	_, err = h.Swarms.PutBlackboardEntry(ctx, swarm.PutBlackboardRequest{
		SwarmID: parent.SwarmID, CallerConvID: coordConv,
		Kind: swarm.BlackboardKindFinding, Domain: "contracts", Title: "Memory check", Body: "ok",
	})
	srvMust(t, err)

	authedGet := func(path string, headers map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("X-Sidecar-Token", "tok-uimem-100x")
		req.Header.Set("Accept-Encoding", "gzip")
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, req)
		return rec
	}

	// /api/conversations/{convId}/swarm?view=ui -> gzip, X-Uncompressed-Bytes, ETag/304, Cache-Control.
	convRec := authedGet("/api/conversations/"+coordConv+"/swarm?view=ui", nil)
	if convRec.Code != http.StatusOK {
		t.Fatalf("GET /api/conversations/%s/swarm?view=ui status=%d body=%s", coordConv, convRec.Code, convRec.Body.String())
	}
	convETag := convRec.Header().Get("ETag")
	if convETag == "" || convRec.Header().Get("X-Uncompressed-Bytes") == "" {
		t.Fatalf("missing ETag or X-Uncompressed-Bytes on conv swarm response: etag=%q uncomp=%q",
			convETag, convRec.Header().Get("X-Uncompressed-Bytes"))
	}
	if !strings.Contains(convRec.Header().Get("Cache-Control"), "must-revalidate") {
		t.Fatalf("expected must-revalidate Cache-Control, got %q", convRec.Header().Get("Cache-Control"))
	}
	if rec304 := authedGet("/api/conversations/"+coordConv+"/swarm?view=ui", map[string]string{"If-None-Match": convETag}); rec304.Code != http.StatusNotModified {
		t.Fatalf("expected 304 on matching If-None-Match, got %d", rec304.Code)
	}
	var convEnv struct {
		Swarm struct {
			SwarmID                 string `json:"swarm_id"`
			BoardSeq                uint64 `json:"board_seq"`
			ConstitutionalL0Omitted bool   `json:"constitutional_l0_omitted"`
		} `json:"swarm"`
	}
	srvMust(t, json.Unmarshal(decodeRecBody(t, convRec), &convEnv))
	if convEnv.Swarm.SwarmID != parent.SwarmID || !convEnv.Swarm.ConstitutionalL0Omitted {
		t.Fatalf("unexpected ?view=ui payload: %+v", convEnv)
	}

	// Trigger a board post -> BoardSeq advances -> since_seq delta returns delta:true.
	fromSeq := convEnv.Swarm.BoardSeq
	_, err = h.Swarms.PostBoard(swarm.PostBoardRequest{
		SwarmID: parent.SwarmID, CallerConvID: coordConv, Text: "delta bump", Silent: true,
	})
	srvMust(t, err)
	deltaRec := authedGet("/api/conversations/"+coordConv+"/swarm?view=ui&since_seq="+strconv.FormatUint(fromSeq, 10), nil)
	if deltaRec.Code != http.StatusOK {
		t.Fatalf("delta GET status=%d", deltaRec.Code)
	}
	var deltaPayload map[string]any
	srvMust(t, json.Unmarshal(decodeRecBody(t, deltaRec), &deltaPayload))
	if deltaPayload["delta"] != true {
		t.Fatalf("expected delta=true on since_seq=%d response, got %+v", fromSeq, deltaPayload)
	}

	// CountBlackboard matches total without JSON row decode errors even under direct count query.
	if gotBB := h.Swarms.CountBlackboard(parent.SwarmID, false); gotBB != 1 {
		t.Fatalf("CountBlackboard = %d, want 1", gotBB)
	}

	// Outcome/patch caches verified blob across pages.
	patchSw := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Patch Cache Swarm",
		GoalPurpose:       "Verify outcome patch cache across pages",
		CoordinatorConvID: "conv-uimem-patch",
	})
	pw := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID: patchSw.SwarmID, CallerConvID: "conv-uimem-patch",
		Name: "pw", Role: swarm.RoleWorker, Brief: "worker", StartParked: true,
	})
	pv := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID: patchSw.SwarmID, CallerConvID: "conv-uimem-patch",
		Name: "pv", Role: swarm.RoleVerifier, Brief: "verifier", StartParked: true,
	})
	_, err = h.Swarms.CreateTasksBatch(patchSw.SwarmID, "conv-uimem-patch", []swarm.CreateTaskRequest{
		{Name: "tp", Purpose: "patch task", Witnesses: []string{"pv"}, Outputs: []string{"output", "patch"}},
	})
	srvMust(t, err)
	_, err = h.Swarms.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: patchSw.SwarmID, CallerConvID: pw.ConversationID, TaskName: "tp", Assignee: "pw",
	})
	srvMust(t, err)
	_, err = h.Swarms.ReportWork(swarm.ReportWorkRequest{
		SwarmID: patchSw.SwarmID, CallerConvID: pw.ConversationID, TaskName: "tp",
		Content: "delivered", Summary: "done tp", Slot: "output",
		AdditionalSlots: map[string]string{"patch": patchText},
	})
	srvMust(t, err)
	_, err = h.Swarms.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID: patchSw.SwarmID, CallerConvID: pv.ConversationID, TaskName: "tp", Assessment: "ok",
	})
	srvMust(t, err)
	_, err = h.Swarms.ResolveTask(swarm.ResolveTaskRequest{
		SwarmID: patchSw.SwarmID, CallerConvID: "conv-uimem-patch", TaskName: "tp", Outcome: "accept",
	})
	srvMust(t, err)
	snapRO, ok := h.Swarms.GetSwarmReadOnly(patchSw.SwarmID)
	if !ok || snapRO.Tasks["tp"] == nil || snapRO.Tasks["tp"].Artifacts["patch"].Digest == "" {
		t.Fatal("expected tp patch artifact on snapshot")
	}
	tp := snapRO.Tasks["tp"]
	digest := tp.Artifacts["patch"].Digest
	p1, err := h.Swarms.OutcomePatch(patchSw.SwarmID, "tp", tp.Generation, tp.ReportHash, digest, 0)
	srvMust(t, err)
	if p1.NextOffset == nil {
		t.Fatal("expected multi-page outcome patch to return NextOffset")
	}
	p2, err := h.Swarms.OutcomePatch(patchSw.SwarmID, "tp", tp.Generation, tp.ReportHash, digest, *p1.NextOffset)
	srvMust(t, err)
	if p1.Content+p2.Content != patchText {
		t.Fatalf("reconstructed paged outcome patch mismatch (len=%d vs %d)", len(p1.Content)+len(p2.Content), len(patchText))
	}

	// Single-item raw /verify returns targeted export_json only.
	verifyReqBody, _ := json.Marshal(map[string]any{
		"raw":        true,
		"item_index": 0,
		"item_key":   "task_handoff:t1",
	})
	vReq := httptest.NewRequest(http.MethodPost, "/api/swarms/"+parent.SwarmID+"/verify", bytes.NewReader(verifyReqBody))
	vReq.Header.Set("X-Sidecar-Token", "tok-uimem-100x")
	vReq.Header.Set("Content-Type", "application/json")
	vRec := httptest.NewRecorder()
	h.Handler.ServeHTTP(vRec, vReq)
	if vRec.Code != http.StatusOK {
		t.Fatalf("POST /verify single raw status=%d body=%s", vRec.Code, vRec.Body.String())
	}
	var vOut struct {
		ExportJSON string `json:"export_json"`
		Items      []struct {
			ExportJSON string `json:"export_json"`
		} `json:"items"`
	}
	srvMust(t, json.Unmarshal(vRec.Body.Bytes(), &vOut))
	if vOut.ExportJSON == "" {
		t.Fatalf("single-item raw /verify missing top-level export_json: %s", vRec.Body.String())
	}

	// Transcripts default limit=200 / max=2000; limit=10000000 clamps to 2000 with gzip, ETag/304, X-Uncompressed-Bytes.
	txItems := make([]mockStructuralTranscriptItem, 2150)
	for i := range txItems {
		txItems[i] = mockStructuralTranscriptItem{
			ID:   "item-" + strconv.Itoa(i),
			Role: "assistant",
			Kind: "agentMessage",
			Text: strings.Repeat("transcript-line-payload-", 4) + strconv.Itoa(i),
		}
	}
	txDrv := &mockCodexDriverLS{
		meta: mockStructuralMeta{
			Name:         "codex",
			Connected:    true,
			Capabilities: mockStructuralCaps{SupportsTranscriptRead: true},
		},
		transcripts: map[string]*mockStructuralTranscript{
			"thr-uimem-huge": {
				ConversationID: "thr-uimem-huge",
				Driver:         "codex",
				Title:          "Huge Thread",
				Status:         "running",
				Items:          txItems,
			},
		},
	}
	txH := newMCPTestServer(t, false, func(c *Config) {
		c.LS = txDrv
		c.Token = "tok-uimem-tx"
	})
	txGet := func(path string, headers map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("X-Sidecar-Token", txH.Token)
		req.Header.Set("Accept-Encoding", "gzip")
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		txH.Handler.ServeHTTP(rec, req)
		return rec
	}
	txDefRec := txGet("/api/transcripts/thr-uimem-huge", nil)
	if txDefRec.Code != http.StatusOK {
		t.Fatalf("GET /api/transcripts/thr-uimem-huge status=%d body=%s", txDefRec.Code, txDefRec.Body.String())
	}
	txETag := txDefRec.Header().Get("ETag")
	if txETag == "" || txDefRec.Header().Get("X-Uncompressed-Bytes") == "" {
		t.Fatalf("transcript response missing ETag=%q or X-Uncompressed-Bytes=%q", txETag, txDefRec.Header().Get("X-Uncompressed-Bytes"))
	}
	if txDefRec.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("expected gzip Content-Encoding on 200-item transcript, got %q", txDefRec.Header().Get("Content-Encoding"))
	}
	var txDef transcriptPayload
	srvMust(t, json.Unmarshal(decodeRecBody(t, txDefRec), &txDef))
	if len(txDef.Items) != defaultTranscriptLimit {
		t.Fatalf("default transcript limit returned %d items, want %d", len(txDef.Items), defaultTranscriptLimit)
	}
	if tx304 := txGet("/api/transcripts/thr-uimem-huge", map[string]string{"If-None-Match": txETag}); tx304.Code != http.StatusNotModified {
		t.Fatalf("expected 304 on transcript If-None-Match, got %d", tx304.Code)
	}
	txMaxRec := txGet("/api/transcripts/thr-uimem-huge?limit=10000000", nil)
	if txMaxRec.Code != http.StatusOK {
		t.Fatalf("GET /api/transcripts/thr-uimem-huge?limit=10000000 status=%d", txMaxRec.Code)
	}
	var txMax transcriptPayload
	srvMust(t, json.Unmarshal(decodeRecBody(t, txMaxRec), &txMax))
	if len(txMax.Items) != maxTranscriptLimit {
		t.Fatalf("huge transcript limit returned %d items, want clamped %d", len(txMax.Items), maxTranscriptLimit)
	}

	// Verify real child-swarm ?view=ui + gzip + ETag/304 + X-Uncompressed-Bytes + since_seq delta + CountBlackboard.
	_, err = h.Swarms.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: parent.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t2", Assignee: "w1",
	})
	srvMust(t, err)
	child := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "UI Mem Child Swarm",
		GoalPurpose:       strings.Repeat("Child swarm goal purpose ", 30),
		CoordinatorConvID: w1.ConversationID,
		ParentSwarmID:     parent.SwarmID,
		ParentTaskName:    "t2",
		ConstitutionalL0:  strings.Repeat("Child L0 clause ", 80),
	})
	if got := h.Swarms.CountBlackboard(child.SwarmID, false); got != 0 {
		t.Fatalf("child CountBlackboard(includeAncestors=false) = %d, want 0", got)
	}
	if got := h.Swarms.CountBlackboard(child.SwarmID, true); got != 1 {
		t.Fatalf("child CountBlackboard(includeAncestors=true) = %d, want 1", got)
	}
	childRec := authedGet("/api/swarms/"+child.SwarmID+"?view=ui", nil)
	if childRec.Code != http.StatusOK || childRec.Header().Get("X-Uncompressed-Bytes") == "" || childRec.Header().Get("ETag") == "" {
		t.Fatalf("GET /api/swarms/{childID}?view=ui failed: code=%d etag=%q uncomp=%q",
			childRec.Code, childRec.Header().Get("ETag"), childRec.Header().Get("X-Uncompressed-Bytes"))
	}
	if childRec.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("expected gzip Content-Encoding on child ?view=ui response, got %q", childRec.Header().Get("Content-Encoding"))
	}
	var childEnv struct {
		Swarm struct {
			SwarmID                 string `json:"swarm_id"`
			BoardSeq                uint64 `json:"board_seq"`
			ConstitutionalL0Omitted bool   `json:"constitutional_l0_omitted"`
		} `json:"swarm"`
	}
	srvMust(t, json.Unmarshal(decodeRecBody(t, childRec), &childEnv))
	if childEnv.Swarm.SwarmID != child.SwarmID || !childEnv.Swarm.ConstitutionalL0Omitted {
		t.Fatalf("unexpected child ?view=ui payload: %+v", childEnv)
	}
	if child304 := authedGet("/api/swarms/"+child.SwarmID+"?view=ui", map[string]string{"If-None-Match": childRec.Header().Get("ETag")}); child304.Code != http.StatusNotModified {
		t.Fatalf("expected 304 on /api/swarms/{childID}?view=ui, got %d", child304.Code)
	}
	_, err = h.Swarms.PostBoard(swarm.PostBoardRequest{
		SwarmID: child.SwarmID, CallerConvID: w1.ConversationID, Text: "child delta bump", Silent: true,
	})
	srvMust(t, err)
	childDeltaRec := authedGet("/api/swarms/"+child.SwarmID+"?view=ui&since_seq="+strconv.FormatUint(childEnv.Swarm.BoardSeq, 10), nil)
	if childDeltaRec.Code != http.StatusOK {
		t.Fatalf("child delta GET status=%d", childDeltaRec.Code)
	}
	var childDelta map[string]any
	srvMust(t, json.Unmarshal(decodeRecBody(t, childDeltaRec), &childDelta))
	if childDelta["delta"] != true {
		t.Fatalf("expected delta=true on child since_seq=%d response, got %+v", childEnv.Swarm.BoardSeq, childDelta)
	}

	// Direct parent swarm fetch ?view=ui + ETag/304 + X-Uncompressed-Bytes.
	swRec := authedGet("/api/swarms/"+parent.SwarmID+"?view=ui", nil)
	if swRec.Code != http.StatusOK || swRec.Header().Get("X-Uncompressed-Bytes") == "" || swRec.Header().Get("ETag") == "" {
		t.Fatalf("GET /api/swarms/{id}?view=ui failed: code=%d etag=%q", swRec.Code, swRec.Header().Get("ETag"))
	}
	if sw304 := authedGet("/api/swarms/"+parent.SwarmID+"?view=ui", map[string]string{"If-None-Match": swRec.Header().Get("ETag")}); sw304.Code != http.StatusNotModified {
		t.Fatalf("expected 304 on /api/swarms/{id}?view=ui, got %d", sw304.Code)
	}

	// (h) Lazy chunk routes + /shared-worker.js + index.html loads /app-core.js.
	for _, route := range []string{
		"/app-core.js",
		"/app-backdrop.js",
		"/app-celestial.js",
		"/app-workspace-graph.js",
		"/app-panels.js",
		"/app-example.js",
		"/shared-worker.js",
	} {
		r1 := authedGet(route, nil)
		if r1.Code != http.StatusOK || r1.Header().Get("ETag") == "" || len(decodeRecBody(t, r1)) == 0 {
			t.Fatalf("GET %s failed: code=%d etag=%q", route, r1.Code, r1.Header().Get("ETag"))
		}
		if r304 := authedGet(route, map[string]string{"If-None-Match": r1.Header().Get("ETag")}); r304.Code != http.StatusNotModified {
			t.Fatalf("GET %s 304 check got %d", route, r304.Code)
		}
	}
	idxRec := authedGet("/", nil)
	if idxRec.Code != http.StatusOK {
		t.Fatalf("GET / status=%d", idxRec.Code)
	}
	idxHTML := string(decodeRecBody(t, idxRec))
	if !strings.Contains(idxHTML, `/app-core.js`) {
		t.Fatalf("index.html must load /app-core.js")
	}
	if strings.Contains(idxHTML, `src="/app.js"`) {
		t.Fatalf("index.html must not eagerly load unchunked /app.js")
	}
}

// TestUIMemory100x_StoreSubscribersEstimatorsAndOcclusion_JSRuntime verifies
// (a) store sub.lastState & subscribeKeyed non-pinning, (b) estimatePayloadBytes /
// estimateSwarmBytes accuracy across >64 keys and X-Uncompressed-Bytes, and
// (d) data-host-occluded='1' pausing SSE/polling/BC and invoking onColdCachePrune.
func TestUIMemory100x_StoreSubscribersEstimatorsAndOcclusion_JSRuntime(t *testing.T) {
	prelude := storeScaleTestPrelude + `
globalThis.navigator = { scheduling: {} };
globalThis.document.documentElement = __makeFakeEl('__html');
`
	body := `
runPromise((async () => {
  const N = window.__nectere;

  // (a) subscribe does not pass or retain prior root state as 4th arg; unsubscribe clears cleanly.
  const store = N.store;
  let seenPrevState = 'unset';
  let calls = 0;
  const unsub = store.subscribe(
    (st) => st.selection.selectedSwarmId,
    (_val, _old, _cur, prevState) => { calls += 1; seenPrevState = prevState; }
  );
  store.dispatch(N.actions.swarmDetailLoaded({ swarm_id: 'sw-pin-1', board_seq: 1, status: 'active' }));
  store.dispatch(N.actions.swarmSelected('sw-pin-1'));
  assert(calls >= 1, 'subscribe listener fired');
  assert(seenPrevState === undefined, 'subscribe must not pin/pass sub.lastState, got ' + typeof seenPrevState);
  unsub();
  const prevCalls = calls;
  store.dispatch(N.actions.swarmSelected('sw-pin-2'));
  assert(calls === prevCalls, 'unsubscribed listener must not fire');

  // subscribeKeyed receives { key } only (does not pin full sw/usage objects).
  assert(typeof N._swarmInternals?.subscribeKeyed === 'function', 'subscribeKeyed exported');
  let keyedSlice = null;
  const unsubK = N._swarmInternals.subscribeKeyed(
    (st) => ({ key: String(st.selection.selectedSwarmId || '') }),
    (slice) => { keyedSlice = slice; }
  );
  store.dispatch(N.actions.swarmDetailLoaded({ swarm_id: 'sw-pin-3', board_seq: 2, status: 'active', huge: 'x'.repeat(2000) }));
  store.dispatch(N.actions.swarmSelected('sw-pin-3'));
  assert(keyedSlice && keyedSlice.key === 'sw-pin-3' && Object.keys(keyedSlice).length === 1, 'subscribeKeyed pins only primitive { key }');
  unsubK();

  // (b) estimatePayloadBytes: X-Uncompressed-Bytes * 3 and >64 evenly-sampled keys; estimateSwarmBytes.
  const mkHdrs = (m) => ({ get: (k) => m[k.toLowerCase()] || '' });
  const estHdr = N.api.estimatePayloadBytes({ small: 1 }, mkHdrs({ 'x-uncompressed-bytes': '4000', 'content-length': '120', 'content-encoding': 'gzip' }));
  assert(estHdr === 12000, 'estimatePayloadBytes uses X-Uncompressed-Bytes * 3, got ' + estHdr);
  const obj300 = {};
  for (let i = 0; i < 300; i += 1) obj300['k_' + i] = 'v'.repeat(400);
  const est300 = N.api.estimatePayloadBytes(obj300, mkHdrs({ 'content-length': '100', 'content-encoding': 'gzip' }));
  assert(est300 > 100000, 'estimatePayloadBytes extrapolates >64 keys accurately, got ' + est300);

  const smallSw = { swarm_id: 's-small', tasks: { t1: { name: 't1' } }, members: {} };
  const bigSw = { swarm_id: 's-big', tasks: obj300, members: {} };
  N.store.dispatch(N.actions.swarmDetailLoaded(smallSw));
  N.store.dispatch(N.actions.swarmDetailLoaded(bigSw));
  assert(N.api.getApproxBytes(bigSw) > N.api.getApproxBytes(smallSw) * 5, 'estimateSwarmBytes populates real payload scale on active store cache');
  // Dispatch 6 ~1.1 MiB swarms (total > 4 MiB ACTIVE_CACHE_MAX_BYTES) to confirm estimateSwarmBytes triggers byte-cap eviction before 16 entries.
  for (let i = 0; i < 6; i += 1) {
    const bigTask = { payload: 'p'.repeat(1100000) };
    N.store.dispatch(N.actions.swarmDetailLoaded({ swarm_id: 'sw-bytecap-' + i, board_seq: 1, tasks: { t: bigTask } }));
  }
  assert(Object.keys(N.store.getState().active.byId).length < 6, 'ACTIVE_CACHE_MAX_BYTES=4MiB evicts via estimateSwarmBytes');
})());
`
	t.Run("store_and_estimators", func(t *testing.T) {
		runJSHarness(t, "uimem_100x_store_estimators", appJSFamilyModules("store", "format", "api", "swarm"), false, prelude, body)
	})

	// (d) Real 07_boot.js + 02_api.js createEventStream + BroadcastChannel + 05_swarm.js/05_swarm_events.js
	// host-occlusion lifecycle: pauses SSE, closes BroadcastChannels, skips polling intervals,
	// and fires the 15s COLD_SHED_DELAY_MS timer to trigger real coldCachesPruned + trimCaches + onColdCachePrune
	// without re-rendering the overview graph while occluded.
	t.Run("occlusion_sse_polling_bc_and_cold_shed", func(t *testing.T) {
		occPrelude := storeScaleTestPrelude + `
globalThis.navigator = { scheduling: {} };
globalThis.SharedWorker = undefined;
globalThis.localStorage = { getItem: () => null, setItem() {}, removeItem() {} };
globalThis.matchMedia = () => ({ matches: false });
globalThis.TextDecoder = function TextDecoder() { this.decode = (v) => String(v || ''); };
globalThis.window.location = { protocol: 'http:', search: '', href: 'http://127.0.0.1:46599/', pathname: '/' };
const __winLs = {};
globalThis.window.addEventListener = (ev, fn) => { (__winLs[ev] = __winLs[ev] || []).push(fn); };
globalThis.window.removeEventListener = (ev, fn) => { if (__winLs[ev]) __winLs[ev] = __winLs[ev].filter((f) => f !== fn); };
globalThis.window.dispatchEvent = (ev) => { for (const fn of (__winLs[ev.type] || []).slice()) fn(ev); };
const __origMake = __makeFakeEl;
const __elEnhance = (el) => {
  if (el._uimemEnhanced) return el;
  el._uimemEnhanced = true;
  const ls = {};
  el.style = el.style || {};
  el.dataset = el.dataset || {};
  el.addEventListener = (ev, fn) => { (ls[ev] = ls[ev] || []).push(fn); };
  el.removeEventListener = (ev, fn) => { if (ls[ev]) ls[ev] = ls[ev].filter((f) => f !== fn); };
  el.dispatchEvent = (ev) => { for (const fn of (ls[ev.type] || []).slice()) fn(ev); };
  el.querySelectorAll = () => [];
  el.closest = () => null;
  el.getBoundingClientRect = () => ({ left: 0, top: 0, width: 1000, height: 600 });
  return el;
};
globalThis.document.getElementById = (id) => __elEnhance(__origMake(id));
globalThis.document.createElement = (tag) => __elEnhance(makeEl('dyn-' + tag, ''));
globalThis.document.documentElement = __elEnhance(makeEl('__html', ''));
globalThis.document.head = __elEnhance(makeEl('__head', ''));
globalThis.document.body = __elEnhance(makeEl('__body', ''));

const __channels = [];
globalThis.BroadcastChannel = function BroadcastChannel(name) {
  const ch = { name, closed: false, posted: [], onmessage: null,
    postMessage(m) { if (!this.closed) this.posted.push(m); },
    close() { this.closed = true; },
  };
  __channels.push(ch);
  return ch;
};

let __tid = 1;
const __timeouts = [];
globalThis.setTimeout = (fn, ms = 0) => { const e = { id: __tid++, fn, ms: Number(ms) || 0, cleared: false, ran: false }; __timeouts.push(e); return e.id; };
globalThis.clearTimeout = (id) => { const e = __timeouts.find((x) => x.id === id); if (e) e.cleared = true; };
const __intervals = [];
globalThis.setInterval = (fn, ms = 0) => { const e = { id: __tid++, fn, ms: Number(ms) || 0, cleared: false }; __intervals.push(e); return e.id; };
globalThis.clearInterval = (id) => { const e = __intervals.find((x) => x.id === id); if (e) e.cleared = true; };
const __rafs = [];
globalThis.requestAnimationFrame = (fn) => { const id = __tid++; __rafs.push({ id, fn, cleared: false }); return id; };
globalThis.cancelAnimationFrame = (id) => { const e = __rafs.find((x) => x.id === id); if (e) e.cleared = true; };

const __sseConns = [];
const __probeInms = [];
let __healthFetches = 0;
let __swarmFetches = 0;
const __mkHdrs = (m) => ({ get: (k) => m[String(k || '').toLowerCase()] || '' });
globalThis.fetch = (url, opts = {}) => {
  const u = String(url || '');
  const hdrs = opts.headers || {};
  const inm = hdrs['If-None-Match'] || hdrs['if-none-match'] || '';
  if (u.startsWith('/api/events')) {
    const conn = { url: u, signal: opts.signal, cancelled: false };
    __sseConns.push(conn);
    return Promise.resolve({
      ok: true, status: 200,
      headers: __mkHdrs({ 'content-type': 'text/event-stream' }),
      body: { getReader: () => ({ read: () => new Promise(() => {}), cancel: () => { conn.cancelled = true; return Promise.resolve(); } }) },
    });
  }
  if (u === '/api/etag-probe') {
    __probeInms.push(inm);
    if (inm === '"probe-v1"') return Promise.resolve({ ok: true, status: 304, headers: __mkHdrs({ etag: '"probe-v1"' }), json: async () => ({}) });
    return Promise.resolve({ ok: true, status: 200, headers: __mkHdrs({ etag: '"probe-v1"', 'x-uncompressed-bytes': '64' }), json: async () => ({ ok: true }) });
  }
  if (u.startsWith('/api/health')) {
    __healthFetches += 1;
    return Promise.resolve({ ok: true, status: 200, headers: __mkHdrs({ 'content-type': 'application/json' }), json: async () => ({ ok: true, ls_connected: true }) });
  }
  if (u.startsWith('/api/swarms') || u.startsWith('/api/conversations/')) {
    __swarmFetches += 1;
    const sw = { swarm_id: 'sw-active', title: 'Active', status: 'active', board_seq: 1, tasks: {}, members: {} };
    return Promise.resolve({ ok: true, status: 200, headers: __mkHdrs({ 'content-type': 'application/json' }), json: async () => ({ swarms: [sw], swarm: sw, ready_tasks: [] }) });
  }
  return Promise.resolve({ ok: true, status: 200, headers: __mkHdrs({ 'content-type': 'application/json' }), json: async () => ({ models: [], workspaces: [], capabilities: {} }) });
};
`
		occSpy := `js:
(function() {
  const N = window.__nectere;
  window.__occSpy = { pruneCalls: 0, trimCalls: 0, refreshCalls: 0, graphUpdates: 0, graphReleases: 0, wsClears: 0, gyroReleases: 0 };
  N.ui = {
    bindStoreSubscriptions() {}, bindConfirmDialog() {}, bindPopovers() {},
    bindEscapeHandler() {}, bindPrefsControls() {}, closeAllPopovers() {},
    syncSheetBodyPadding() {}, updateFreshnessUI() {}, renderFederationMesh() {},
    syncConnectionBanner() {}, applyUIScaleDOM() {}, syncUIScaleButtons() {},
    syncGraphBgTextureUI() {}, setAuthExpired() {},
    getProgressStyle: () => 'breakout', getGraphOrientation: () => 'TD',
    getUIScale: () => 'auto', getModelIconPack: () => 'elements',
    getGraphBgTexture: () => 'strokes',
    readLocalModelIconPack: () => 'elements', readLocalGraphBgTexture: () => 'strokes', readLocalUIScale: () => 'auto',
  };
  const fakeCtrl = {
    update() { window.__occSpy.graphUpdates += 1; },
    resize() {}, reflow() {}, clearLayers() {}, setSelectedKey() {}, focusNode() {},
    clearManualOrientation() {}, getOrientation: () => 'TD',
    releaseTransient() { window.__occSpy.graphReleases += 1; },
  };
  N.graph = {
    createGraphController: () => fakeCtrl,
    computeTaskRecoveryLineage: () => ({ supersededBy: new Map(), bypassedBy: new Map() }),
    extractTaskDeps: () => [],
  };
  N._swarmInternals.swarmGraph = fakeCtrl;
  N.wsGraph = { clear() { window.__occSpy.wsClears += 1; } };
  N.gyro = { releaseBuffers() { window.__occSpy.gyroReleases += 1; }, scan() {} };
  const origPrune = N.swarm.onColdCachePrune;
  N.swarm.onColdCachePrune = (...a) => { window.__occSpy.pruneCalls += 1; return origPrune.apply(N.swarm, a); };
  const origTrim = N.api.trimCaches;
  N.api.trimCaches = (...a) => { window.__occSpy.trimCalls += 1; return origTrim.apply(N.api, a); };
  const origRefresh = N.swarm.refresh;
  N.swarm.refresh = (...a) => { window.__occSpy.refreshCalls += 1; return origRefresh.apply(N.swarm, a); };
  N.swarm.bindStoreSubscriptions();
})();
`
		occBody := `
runPromise((async () => {
  const N = window.__nectere;
  const spy = window.__occSpy;
  const flushMicro = async () => { for (let i = 0; i < 16; i += 1) await Promise.resolve(); };
  await flushMicro();

  // Real createEventStream opens BroadcastChannel and after 180ms discovery connects /api/events SSE.
  const openSseBc = () => __channels.filter((c) => c.name.startsWith('nectere-sse-v1:') && !c.closed);
  const openUsageBc = () => __channels.filter((c) => c.name.startsWith('nectere-usage-v1:') && !c.closed);
  assert(openSseBc().length === 1, 'expected 1 open SSE BroadcastChannel after boot, got ' + openSseBc().length);
  for (const t of __timeouts.slice()) { if (!t.cleared && !t.ran && t.ms === 180) { t.ran = true; t.fn(); } }
  await flushMicro();
  assert(__sseConns.length === 1 && !__sseConns[0].signal.aborted && !__sseConns[0].cancelled, 'expected active /api/events SSE connection');

  // Open usage BroadcastChannel via real N.api.onUsageShare.
  const unsubUsage = N.api.onUsageShare(() => {});
  assert(openUsageBc().length === 1, 'expected 1 open usage BroadcastChannel');

  // Populate real ETag cache.
  await N.api.fetch('/api/etag-probe', { etag: true, priority: 'high' });
  await N.api.fetch('/api/etag-probe', { etag: true, priority: 'high' });
  assert(__probeInms[0] === '' && __probeInms[1] === '"probe-v1"', 'expected ETag cache hit before occlusion: ' + JSON.stringify(__probeInms));

  // Populate store caches (including usageBySwarm & proofsBySwarm which used to trigger overview rerender on COLD_CACHES_PRUNED)
  // and real inspectedDetailCache inside 05_swarm.js.
  const swActive = { swarm_id: 'sw-active', title: 'Active', status: 'active', board_seq: 1, tasks: { t1: { name: 't1', status: 'active', generation: 1, updated_at: '2026-12-17T00:00:00Z' } }, members: {} };
  N.store.dispatch(N.actions.swarmsLoaded([swActive]));
  N.store.dispatch(N.actions.swarmSelected('sw-active'));
  N.store.dispatch(N.actions.swarmDetailLoaded(swActive, []));
  N.store.dispatch(N.actions.swarmDetailLoaded({ swarm_id: 'sw-cold', status: 'active', board_seq: 1, tasks: {}, members: {} }, []));
  N.store.dispatch(N.actions.childSwarmCached('sw-child-1', { swarm: { swarm_id: 'sw-child-1', status: 'active', tasks: {}, members: {} }, loading: false }));
  N.store.dispatch(N.actions.boardLoaded('sw-active', [{ seq: 1, text: 'hello' }], 1));
  N.store.dispatch(N.actions.proofsLoaded('sw-active', { all_verified: true, verified_at_utc: '2026-12-17T00:00:00Z', items: [] }));
  N.store.dispatch(N.actions.usageLoaded('sw-active', { total: { input_tokens: 500, output_tokens: 200 } }, { key: 'k1' }));
  N.swarm.cacheInspectedDetail('sw-active', 'task', 't1', { name: 't1', purpose: 'SECRET_DETAIL', status: 'active', generation: 1, updated_at: '2026-12-17T00:00:00Z' });
  const prePreserved = N.swarm.preserveInspectedDetail(
    { swarm_id: 'sw-active', tasks: { t1: { name: 't1', detail_omitted: true, status: 'active', generation: 1, updated_at: '2026-12-17T00:00:00Z' } } },
    null, { kind: 'task', id: 't1' }
  );
  assert(prePreserved.tasks.t1.purpose === 'SECRET_DETAIL', 'expected inspectedDetailCache populated before prune');
  await flushMicro();

  // While visible, running polling intervals triggers swarm refresh on the 7th tick.
  spy.refreshCalls = 0;
  for (let i = 0; i < 7; i += 1) {
    for (const iv of __intervals) { if (!iv.cleared && iv.ms === 1500) iv.fn(); }
  }
  assert(spy.refreshCalls >= 1, 'polling interval should refresh while visible');
  // Cancel any background coalesce timer spawned by visible refresh before checking occlusion.
  for (const t of __timeouts) { if (!t.cleared && !t.ran && t.ms !== 15000) t.cleared = true; }
  await flushMicro();

  // Trigger host occlusion via data-host-occluded="1" + nectere:host-visibility.
  const tStart = __timeouts.length;
  document.documentElement.setAttribute('data-host-occluded', '1');
  window.dispatchEvent({ type: 'nectere:host-visibility', detail: { occluded: true } });
  await flushMicro();
  assert(N.api.isHostOccluded() === true, 'isHostOccluded must be true under data-host-occluded=1');
  assert(__sseConns[0].signal.aborted === true && __sseConns[0].cancelled === true, 'SSE stream must abort/cancel on occlusion');
  assert(openSseBc().length === 0, 'SSE BroadcastChannel must close on occlusion');
  assert(openUsageBc().length === 0, 'usage BroadcastChannel must close on occlusion');

  // All setInterval polling loops must no-op while occluded.
  spy.refreshCalls = 0;
  __healthFetches = 0;
  __swarmFetches = 0;
  spy.graphUpdates = 0;
  spy.pruneCalls = 0;
  spy.trimCalls = 0;
  spy.graphReleases = 0;
  for (let i = 0; i < 14; i += 1) {
    for (const iv of __intervals) { if (!iv.cleared) iv.fn(); }
  }
  assert(spy.refreshCalls === 0 && __healthFetches === 0 && __swarmFetches === 0,
    'polling must skip fetches while occluded, got r=' + spy.refreshCalls + ' h=' + __healthFetches + ' s=' + __swarmFetches);

  // 15s deferred cold-cache shed timer is scheduled and has not fired yet.
  const shed = __timeouts.slice(tStart).find((t) => !t.cleared && !t.ran && t.ms === 15000);
  assert(Boolean(shed), 'expected 15000ms COLD_SHED_DELAY_MS timer on occlusion');
  assert(Object.keys(N.store.getState().swarms.childById).length === 1, 'childById retained until shed timer fires');

  // Fire 15s timer -> real COLD_CACHES_PRUNED + real trimCaches() + real onColdCachePrune().
  shed.ran = true;
  shed.fn();
  const stAfter = N.store.getState();
  assert(Object.keys(stAfter.active.byId).join(',') === 'sw-active', 'cold shed pruned sw-cold, kept sw-active');
  assert(Object.keys(stAfter.swarms.childById).length === 0, 'cold shed cleared childById');
  assert(Object.keys(stAfter.boardBySwarm).length === 0, 'cold shed cleared boardBySwarm');
  assert(Object.keys(stAfter.proofsBySwarm).length === 0, 'cold shed cleared proofsBySwarm');
  assert(Object.keys(stAfter.usageBySwarm.byId).length === 0, 'cold shed cleared usageBySwarm');
  assert(spy.pruneCalls === 1, 'real onColdCachePrune invoked once, got ' + spy.pruneCalls);
  assert(spy.trimCalls >= 1, 'real trimCaches invoked, got ' + spy.trimCalls);
  assert(spy.graphReleases === 1, 'real onColdCachePrune called swarmGraph.releaseTransient()');
  assert(spy.wsClears >= 1 && spy.gyroReleases >= 1, 'real onColdCachePrune cleared wsGraph and gyro buffers');
  assert(spy.graphUpdates === 0, 'cold shed while occluded must NOT re-trigger overview swarmGraph.update(), got ' + spy.graphUpdates);
  const postPreserved = N.swarm.preserveInspectedDetail(
    { swarm_id: 'sw-active', tasks: { t1: { name: 't1', detail_omitted: true, status: 'active', generation: 1, updated_at: '2026-12-17T00:00:00Z' } } },
    null, { kind: 'task', id: 't1' }
  );
  assert(postPreserved.tasks.t1.purpose === undefined, 'real onColdCachePrune cleared inspectedDetailCache');
  // ETag cache trimmed: next fetch sends no If-None-Match.
  await N.api.fetch('/api/etag-probe', { etag: true, priority: 'high' });
  assert(__probeInms[2] === '', 'trimCaches must drop ETag cache entry, got ' + JSON.stringify(__probeInms));

  // Un-occlude -> SSE BroadcastChannel & /api/events stream resume.
  const tResume = __timeouts.length;
  document.documentElement.removeAttribute('data-host-occluded');
  window.dispatchEvent({ type: 'nectere:host-visibility', detail: { occluded: false } });
  await flushMicro();
  assert(openSseBc().length === 1, 'SSE BroadcastChannel reopened on un-occlusion');
  for (const t of __timeouts.slice(tResume)) { if (!t.cleared && !t.ran && t.ms === 180) { t.ran = true; t.fn(); } }
  await flushMicro();
  assert(__sseConns.length >= 2 && !__sseConns[__sseConns.length - 1].signal.aborted, 'SSE stream reconnected on un-occlusion');

  // visibilitychange (document.hidden = true) also pauses SSE, closes BroadcastChannel, and schedules 15s shed.
  const tVis = __timeouts.length;
  document.__emitVisibility(true);
  await flushMicro();
  assert(__sseConns[__sseConns.length - 1].signal.aborted === true, 'visibilitychange hidden aborts SSE');
  assert(openSseBc().length === 0, 'visibilitychange hidden closes SSE BroadcastChannel');
  assert(Boolean(__timeouts.slice(tVis).find((t) => !t.cleared && t.ms === 15000)), 'visibilitychange hidden schedules 15s shed');
  unsubUsage();
})());
`
		runJSHarness(t, "uimem_100x_occlusion_full",
			appJSFixtureAssets("store", "format", "api", "swarm", occSpy, "assets/js/07_boot.js"),
			false, occPrelude, occBody)
	})
}

// TestUIMemory100x_QuestionListenerDomRecyclingAndClosing_JSRuntime verifies
// (e) mountQuestionCard O(1) click listener count after 20 clicks and
// (g) sliding-window recycling across 1000 members / 372 switcher cards / 500 proofs,
// closing dialogs/inspector DOM teardown, and workspace graph wave=5000 column cap.
func TestUIMemory100x_QuestionListenerDomRecyclingAndClosing_JSRuntime(t *testing.T) {
	prelude := scalePanelDOMHarness + `
globalThis.CSS = { escape: String };
for (const [id, cls] of [
  ['tab-swarm', 'tab-panel active'],
  ['subtab-overview', 'subtab-panel active'],
  ['subtab-members', 'subtab-panel active'],
  ['subtab-board', 'subtab-panel active'],
  ['subtab-proofs', 'subtab-panel active'],
  ['subtab-blackboard', 'subtab-panel active'],
  ['swarm-blockers', 'blockers hidden'],
  ['swarm-switcher-popover', 'popover runs-popover'],
  ['swarm-switcher-bar', 'switcher-triage-bar'],
  ['swarm-switcher-list', 'runs-list'],
  ['swarm-details-drawer', 'details-drawer hidden'],
  ['sw-workspace-split', 'workspace-split'],
  ['sw-inspector-panel', 'inspector-panel hidden'],
  ['sw-inspector-head', 'inspector-head'],
  ['sw-detail-title', 'inspector-title'],
  ['sw-detail-status-pill', 'pill hidden'],
  ['sw-detail-hmetrics', 'h-metrics hidden'],
  ['sw-detail-body', 'inspector-body'],
  ['btn-sw-inspector-chat', 'btn-secondary hidden'],
  ['proofs-bar', 'proofs-bar'],
  ['proofs-summary-text', 'muted-text'],
  ['btn-run-verify', 'btn-ghost'],
  ['proofs-v3-strip', 'meta-row hidden'],
  ['proofs-list', 'proofs-list'],
  ['blackboard-list', 'blackboard-list'],
  ['btn-bb-ancestors', 'btn-secondary hidden'],
  ['members-list', 'members-list'],
  ['board-feed', 'board-feed'],
  ['board-members-datalist', ''],
  ['board-channel-pills', 'facet-pills'],
  ['board-thread-pills', 'facet-pills'],
  ['swarm-hero-header', 'topic-header'],
  ['swarm-hero-actions', 'header-actions'],
  ['btn-sw-tokens', 'token-chip hidden'],
  ['sw-tokens-popover', 'popover hidden'],
]) makeScaleEl('div', id, cls);
`
	body := `
const N = window.__nectere;
N.graph = {
  createGraphController: () => ({ update: () => {}, resize: () => {}, focusNode: () => {}, setSelectedKey: () => {}, getOrientation: () => 'TD' }),
  computeTaskRecoveryLineage: () => ({ supersededBy: new Map(), bypassedBy: new Map() }),
  extractTaskDeps: () => [],
};

// (e) mountQuestionCard click-listener count remains O(1) across 20 clicks.
const qSw = {
  swarm_id: 'swm-q20', status: 'active', board_seq: 1, members: {}, tasks: {}, accords: {},
  attention: [{
    id: 'q20', revision: 'r1', pending: true, kind: 'pending_question', member_name: 'w1',
    questions: [{ question: 'Choose?', options: [{ id: 'a', text: 'A' }, { id: 'b', text: 'B' }] }],
  }],
};
N.store.dispatch(N.actions.swarmsLoaded([qSw]));
N.store.dispatch(N.actions.swarmDetailLoaded(qSw));
N.swarm.bindStoreSubscriptions();
const qCard = byIdMap['swarm-blockers'].querySelector('.blocker-card');
assert(Boolean(qCard), 'question card rendered');
for (let k = 0; k < 20; k += 1) {
  qCard.querySelector(k % 2 === 0 ? '[data-q-opt="a"]' : '[data-q-opt="b"]').click();
}
assert((qCard.listeners.click || []).length === 1, 'click listeners stay O(1)=1 after 20 clicks, got ' + (qCard.listeners.click || []).length);

// (g) 1000 members sliding window.
const members1k = { coordinator: { name: 'coordinator', role: 'coordinator', state: 'working', model_label: 'Gemini Pro' } };
for (let i = 1; i <= 1000; i += 1) {
  members1k['w-' + String(i).padStart(4, '0')] = { name: 'w-' + i, role: 'worker', state: 'working', model_label: 'Gemini Flash' };
}
const sw1k = { swarm_id: 'swm-1k', title: '1k', status: 'active', board_seq: 2, members: members1k, tasks: {}, accords: {}, attention: [] };
N.state = Object.assign(N.state || {}, { swarms: [sw1k], activeSwarm: sw1k, selectedSwarmId: 'swm-1k', activeSubTab: 'members' });
const mList = byIdMap['members-list'];
mList.clientHeight = 480;
N.swarm.renderSubTab('members');
assert(mList.querySelectorAll('.member-item').length <= 80, '1000 members bounded in DOM');

// (g) 372 switcher cards sliding window.
const swarms372 = Array.from({ length: 372 }, (_, i) => ({
  swarm_id: 'sw-' + i, title: 'Run ' + i, status: 'active',
  updated_at: new Date(Date.UTC(2026, 11, 15, 12, 0, 0) - i * 1000).toISOString(),
  task_count: 10, accepted_tasks: 5, active_tasks: 5, member_count: 10,
}));
N.store.dispatch(N.actions.swarmsLoaded(swarms372));
const swList = byIdMap['swarm-switcher-list'];
swList.clientHeight = 420;
N.swarm.renderSwitcherList();
assert(swList.querySelectorAll('.run-picker-item').length <= 60, '372 switcher cards bounded <= 60 in DOM');

// (g) 500 proofs sliding window + closing clears DOM.
const proofs500 = Array.from({ length: 500 }, (_, i) => ({
  name: 'task_' + i, kind: 'task_handoff', verified: true, outcome: 'completed', head: 'h' + i,
}));
N.state.proofSwarmId = 'swm-1k';
N.state.proofReport = { all_verified: true, total_checked: 500, verified_at_utc: '2026-12-17T00:00:00Z', items: proofs500 };
const pList = byIdMap['proofs-list'];
pList.clientHeight = 400;
N.swarm.renderSubTab('proofs');
assert(pList.querySelectorAll('.proof-item').length <= 72, '500 proofs bounded <= 72 in DOM');

N.swarm.onOverlayClosed('plan-detail');
assert(mList.innerHTML === '', 'closing plan-detail clears #members-list DOM');
assert(pList.innerHTML === '', 'closing plan-detail clears #proofs-list DOM');
`
	runJSHarness(t, "uimem_100x_panels_question_dom", appJSFamilyModules("store", "format", "api", "ui", "graph", "swarm"), false, prelude, body)
}

// TestUIMemory100x_CSSBackdropGyroCelestialAndCanvas_JSRuntime verifies
// (f) plan.css has no .g-edge drop-shadow, 05_example_plan show(false) destroys graph,
// 04_graph_backdrop 400k px cap + WEBGL_lose_context + webglcontextlost canvas swap,
// gyroPtPool non-truncation after low-Z draw, lazy per-body celestial atlases, and
// (g) 04_graph_canvas >48 node Canvas2D path + workspace graph wave=5000 cap.
func TestUIMemory100x_CSSBackdropGyroCelestialAndCanvas_JSRuntime(t *testing.T) {
	planCSS, err := embeddedAssets.ReadFile("assets/plan.css")
	if err != nil {
		t.Fatalf("read plan.css: %v", err)
	}
	planText := string(planCSS)
	if idx := strings.Index(planText, ".g-edge"); idx >= 0 {
		end := idx + 400
		if end > len(planText) {
			end = len(planText)
		}
		if strings.Contains(planText[idx:end], "drop-shadow") {
			t.Fatalf("plan.css .g-edge must not apply filter drop-shadow")
		}
	}

	// Verify 05_example_plan show(false) calls graph.destroy() and gyroPtPool / celestial / backdrop / canvas.
	prelude := jsDOMShim + `
let fakeNow = 1000;
globalThis.performance = { now: () => fakeNow };
globalThis.requestAnimationFrame = () => 1;
globalThis.cancelAnimationFrame = () => {};
globalThis.setTimeout = () => 1;
globalThis.clearTimeout = () => {};
globalThis.matchMedia = () => ({ matches: false });
globalThis.localStorage = { getItem: () => null, setItem: () => {} };
globalThis.devicePixelRatio = 2;

const created2D = [];
function make2DCtx() {
  const c = {
    globalAlpha: 1, fillStyle: '', strokeStyle: '', lineWidth: 1, lineCap: 'butt', lineJoin: 'miter',
    setTransform() {}, clearRect() {}, fillRect() {}, beginPath() {}, moveTo() {}, lineTo() {},
    bezierCurveTo() {}, setLineDash() {}, arcTo() {}, roundRect() {}, closePath() {}, clip() {},
    arc() {}, fill() {}, stroke() {}, save() {}, restore() {}, translate() {}, rotate() {}, scale() {},
    quadraticCurveTo() {}, drawImage() {}, fillText() {},
    createRadialGradient() { return { addColorStop() {} }; },
    createLinearGradient() { return { addColorStop() {} }; },
    getImageData(_x, _y, w, h) { return { data: new Uint8ClampedArray(w * h * 4) }; },
    createImageData(w, h) { return { data: new Uint8ClampedArray(w * h * 4) }; },
    putImageData() {},
  };
  created2D.push(c);
  return c;
}

const elCache = {};
let lostCalled = 0;
function mkEl(tag = 'div') {
  const cls = new Set();
  const attrs = {};
  const ls = {};
  const el = {
    tagName: tag.toUpperCase(), id: '', style: {}, dataset: {}, width: 0, height: 0,
    clientWidth: 1200, clientHeight: 800, isConnected: true, children: [],
    classList: {
      add: (...a) => a.forEach((x) => cls.add(x)),
      remove: (...a) => a.forEach((x) => cls.delete(x)),
      contains: (x) => cls.has(x),
      toggle: (x, f) => (f ? cls.add(x) : cls.delete(x)),
    },
    setAttribute(k, v) { attrs[k] = String(v); },
    getAttribute(k) { return k in attrs ? attrs[k] : null; },
    removeAttribute(k) { delete attrs[k]; },
    addEventListener(ev, fn) { (ls[ev] = ls[ev] || []).push(fn); },
    removeEventListener(ev, fn) { if (ls[ev]) ls[ev] = ls[ev].filter((f) => f !== fn); },
    dispatch(ev) { for (const fn of (ls[ev.type] || []).slice()) fn(ev); },
    appendChild(c) { c.parentNode = c.parentElement = el; el.children.push(c); return c; },
    insertBefore(c) { c.parentNode = c.parentElement = el; el.children.unshift(c); return c; },
    removeChild(c) { el.children = el.children.filter((x) => x !== c); c.parentNode = c.parentElement = null; return c; },
    remove() { if (el.parentNode) el.parentNode.removeChild(el); el.isConnected = false; },
    querySelectorAll() { return []; },
    closest() { return null; },
    getBoundingClientRect: () => ({ left: 0, top: 0, width: el.clientWidth, height: el.clientHeight }),
    getContext(kind) {
      if (kind === '2d') return make2DCtx();
      if (kind === 'webgl' || kind === 'webgl2') {
        return {
          createShader: () => ({}), shaderSource() {}, compileShader() {},
          getShaderParameter: () => true, createProgram: () => ({}), attachShader() {},
          linkProgram() {}, getProgramParameter: () => true, deleteShader() {},
          createBuffer: () => ({}), bindBuffer() {}, bufferData() {},
          createTexture: () => ({}), bindTexture() {}, texParameteri() {}, texImage2D() {},
          getUniformLocation: () => ({}), getAttribLocation: () => 0, enableVertexAttribArray() {},
          vertexAttribPointer() {}, uniform1f() {}, uniform2f() {}, uniform3fv() {}, uniform4fv() {},
          useProgram() {}, drawArrays() {}, viewport() {}, clearColor() {}, clear() {},
          deleteTexture() {}, deleteBuffer() {}, deleteProgram() {},
          getExtension: (n) => (n === 'WEBGL_lose_context' ? { loseContext: () => { lostCalled += 1; } } : null),
          ARRAY_BUFFER: 1, STATIC_DRAW: 2, TEXTURE_2D: 3, RGBA: 4, UNSIGNED_BYTE: 5,
          TEXTURE_MIN_FILTER: 6, TEXTURE_MAG_FILTER: 7, NEAREST: 8, CLAMP_TO_EDGE: 9,
          TEXTURE_WRAP_S: 10, TEXTURE_WRAP_T: 11, VERTEX_SHADER: 12, FRAGMENT_SHADER: 13,
          COMPILE_STATUS: 14, LINK_STATUS: 15, TRIANGLE_STRIP: 16, FLOAT: 17, COLOR_BUFFER_BIT: 18,
        };
      }
      return null;
    },
  };
  return el;
}
globalThis.document = {
  hidden: false,
  documentElement: mkEl('html'),
  getElementById: (id) => (elCache[id] = elCache[id] || Object.assign(mkEl('div'), { id })),
  createElement: (t) => mkEl(t),
  createElementNS: (_ns, t) => mkEl(t),
  querySelectorAll: () => [],
  addEventListener() {},
  removeEventListener() {},
};
globalThis.window.addEventListener = () => {};
globalThis.window.removeEventListener = () => {};
`
	body := `
const N = window.__nectere;

// (f) Lazy per-body celestial atlases: astra allocates 0 planet atlases (terra/luna/sol).
N.celestial.draw(make2DCtx(), 'astra', 32, 1.0, false, 1.0);
const stAstra = N.celestial.getStats();
assert(!stAstra.terra && !stAstra.luna && !stAstra.sol && stAstra.buffers === 0,
  'astra must allocate 0 planet atlases, got ' + JSON.stringify(stAstra));
N.celestial.release();

// (f) gyroPtPool is not truncated after a low-Z draw.
const highSpec = {
  key: 'xe', z: 54, coreType: 'nucleus', c1: [129, 140, 248], c2: [56, 189, 248], core: [238, 242, 255], coreHex: '#eef2ff',
  planes: [
    { radiusFrac: 0.25, count: 10, tiltX: 0.8, baseTiltZ: 0.1, speed: 2, precess: 0.1, lum: 0.8, outer: false },
    { radiusFrac: 0.4, count: 12, tiltX: -0.6, baseTiltZ: 0.4, speed: -1.5, precess: -0.1, lum: 1, outer: true },
  ],
};
const lowSpec = {
  key: 'h', z: 1, coreType: 'nucleus', c1: [244, 63, 94], c2: [56, 189, 248], core: [255, 228, 230], coreHex: '#ffe4e6',
  planes: [{ radiusFrac: 0.35, count: 1, tiltX: 0.9, baseTiltZ: -0.5, speed: 2.3, precess: 0.2, lum: 1, outer: true }],
};
N.gyro.drawElement(make2DCtx(), 28, highSpec, 1.0, false, 1.0, 0);
const poolHigh = N.gyro.getStats().poolSize;
N.gyro.drawElement(make2DCtx(), 28, lowSpec, 1.0, false, 1.0, 0);
const poolAfterLow = N.gyro.getStats().poolSize;
assert(poolHigh >= 22 && poolAfterLow === poolHigh,
  'gyroPtPool must stay pre-allocated at max capacity (' + poolHigh + '), got ' + poolAfterLow);

// (f) 04_graph_backdrop 400k px cap at 3840x2160, WEBGL_lose_context on release, swap on webglcontextlost.
const surf = document.createElement('div');
surf.classList.add('graph-surface');
surf.clientWidth = 3840;
surf.clientHeight = 2160;
const vp = document.createElement('div');
vp.parentElement = surf;
const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
const lg = N._graphInternals.createLivingAsciiGrid(vp, svg);
lg.setTheme('krypton');
lg.resize();
const bp = lg.getPerfStats();
assert(bp.backingW * bp.backingH > 0 && bp.backingW * bp.backingH <= 400000,
  '3840x2160 backdrop must enforce 400k px cap, got ' + (bp.backingW * bp.backingH));
const firstCv = surf.children.find((c) => c.tagName === 'CANVAS');
assert(Boolean(firstCv), 'backdrop created canvas');
firstCv.dispatch({ type: 'webglcontextlost', preventDefault() {} });
lg.releaseNow();
assert(lostCalled >= 1, 'backdrop releaseNow calls WEBGL_lose_context');
lg.setTheme('krypton');
lg.resize();
const swappedCv = surf.children.find((c) => c.tagName === 'CANVAS');
assert(swappedCv && swappedCv !== firstCv, 'webglcontextlost + resume swaps to fresh canvas');
lg.destroy();

// (f) 05_example_plan show(false) calls graph.destroy().
let destroyedCount = 0;
const origCreateCtrl = N.graph.createGraphController;
const exVp = document.getElementById('example-graph-box');
const exSurf = document.createElement('div');
exSurf.appendChild(exVp);
N.graph.createGraphController = () => ({ update() {}, resize() {}, setSelectedKey() {}, destroy() { destroyedCount += 1; } });
N.examplePlan.show(true);
N.examplePlan.show(false);
assert(destroyedCount === 1, 'examplePlan.show(false) must call graph.destroy()');
N.graph.createGraphController = origCreateCtrl;

// (g) 04_graph_canvas renders >48 nodes without 1000 SVG node subtrees.
const dagCont = document.createElement('div');
const dagVp = document.createElement('div');
const cScene = N._graphInternals.createCanvasGraphScene({ container: dagCont, viewport: dagVp });
const bigNodes = Array.from({ length: 200 }, (_, i) => ({
  key: 't:' + i, id: 't' + i, title: 'T' + i, subtitle: 'active', kind: 'task', bucket: 'running', shape: 'rect',
}));
const bigPos = new Map(bigNodes.map((n, i) => [n.key, { x: (i % 10) * 200, y: Math.floor(i / 10) * 90, w: 180, h: 64 }]));
cScene.setScene({ kind: 'dag', width: 2200, height: 2000, nodes: bigNodes, edges: [], pos: bigPos, theme: 'krypton' });
cScene.render(dagVp);
assert(cScene.getStats().nodeCount === 200, 'Canvas2D scene stores 200 nodes in TypedArrays without SVG subtrees');
assert(dagCont.querySelectorAll('.g-node').length === 0, 'Canvas2D path creates 0 SVG .g-node subtrees');
cScene.destroy();
`
	mods := slices.Clone(appJSFamilyModules("format", "graph"))
	mods = append(mods, "assets/js/05_example_plan.js")
	runJSHarness(t, "uimem_100x_backdrop_gyro_celestial_canvas", mods, false, prelude, body)
}

// TestUIMemory100x_WorkspaceGraphWaveCap_JSRuntime verifies (g) workspace graph
// caps sparse large waves (e.g. wave=5000) to existing columns without allocating
// 5000 empty column nodes.
func TestUIMemory100x_WorkspaceGraphWaveCap_JSRuntime(t *testing.T) {
	prelude := jsDOMShim + `
globalThis.devicePixelRatio = 1;
function makeWsEl(tag = 'div', w = 1120, h = 640) {
  const attrs = {};
  const ls = {};
  const children = [];
  const cls = new Set();
  const el = {
    nodeType: 1, tagName: String(tag || 'div').toUpperCase(), children,
    parentNode: null, parentElement: null, style: {},
    width: 0, height: 0, clientWidth: w, clientHeight: h,
    get firstChild() { return children[0] || null; },
    classList: {
      add: (...a) => a.forEach((c) => cls.add(c)),
      remove: (...a) => a.forEach((c) => cls.delete(c)),
      toggle: (c, f) => (f ? cls.add(c) : cls.delete(c)),
      contains: (c) => cls.has(c),
    },
    setAttribute(k, v) { attrs[k] = String(v); if (k === 'class') { cls.clear(); String(v).split(/\s+/).filter(Boolean).forEach((c) => cls.add(c)); } },
    getAttribute: (k) => (Object.prototype.hasOwnProperty.call(attrs, k) ? attrs[k] : null),
    removeAttribute(k) { delete attrs[k]; },
    addEventListener(ev, fn) { (ls[ev] = ls[ev] || []).push(fn); },
    removeEventListener() {},
    appendChild(c) { children.push(c); c.parentNode = c.parentElement = el; return c; },
    insertBefore(c) { children.push(c); c.parentNode = c.parentElement = el; return c; },
    removeChild(c) { const i = children.indexOf(c); if (i >= 0) children.splice(i, 1); return c; },
    remove() { if (el.parentNode) el.parentNode.removeChild(el); },
    closest() { return null; },
    getBoundingClientRect: () => ({ left: 0, top: 0, width: el.clientWidth, height: el.clientHeight }),
    getContext: () => null,
    queryAll(pred) {
      const out = [];
      const walk = (n) => { for (const c of n.children || []) { if (pred(c)) out.push(c); walk(c); } };
      walk(el);
      return out;
    },
    _text: '',
  };
  Object.defineProperty(el, 'className', { get: () => Array.from(cls).join(' '), set: (v) => el.setAttribute('class', v) });
  Object.defineProperty(el, 'textContent', { get: () => el._text, set: (v) => { el._text = String(v ?? ''); } });
  return el;
}
globalThis.document = {
  documentElement: makeWsEl('html'),
  createElement: (tag) => makeWsEl(tag),
  createElementNS: (_ns, tag) => makeWsEl(tag),
  getElementById: () => null,
};
`
	body := `
const N = window.__nectere;
const box = makeWsEl('div', 1120, 640);
N.wsGraph.render(box, {
  ws_key: 'ws-wave5000', repo_name: 'demo',
  swarms: [{ swarm_id: 's1', title: 'Wave 5000', status: 'active', nodes: [{ name: 't5000', wave: 5000, status: 'running' }], edges: [] }],
  links: [], solos: [], remotes: [], overlaps: [],
}, { layout: 'metro' });
const cols = box.queryAll((n) => n.classList.contains('ws-metro-col-title') && n.textContent.startsWith('WAVE '));
assert(cols.length === 1 && cols[0].textContent === 'WAVE 5000', 'wave=5000 renders 1 column instead of 5001, got ' + cols.length);
`
	mods := append(appJSFamilyModules("format"), "assets/js/04_graph_canvas.js")
	mods = append(mods, appJSFamilyModules("workspace_graph")...)
	runJSHarness(t, "uimem_100x_ws_wave_cap", mods, false, prelude, body)
}

// TestUIMemory100x_CanvasOcclusionCoalesceAndResume_JSRuntime verifies that
// releaseTransient() cancels any pending coalesceTimer (e.g. 400ms timer for >60 nodes)
// and clears pendingRaw, that occluded update/commit/resize/reflow/setSelectedKey calls
// leave 0 active Canvas2D backing-store pixels, and that un-occlusion restores cleanly.
func TestUIMemory100x_CanvasOcclusionCoalesceAndResume_JSRuntime(t *testing.T) {
	prelude := jsDOMShim + `
globalThis.performance = { now: () => 10000 };
globalThis.devicePixelRatio = 1;
globalThis.localStorage = { getItem: () => null, setItem() {}, removeItem() {} };
globalThis.matchMedia = () => ({ matches: false });
globalThis.CSS = { escape: String };
globalThis.location = { search: '', href: 'http://127.0.0.1:46599/', pathname: '/' };
const __winLs = {};
const __docLs = {};
globalThis.window.addEventListener = (ev, fn) => { (__winLs[ev] = __winLs[ev] || []).push(fn); };
globalThis.window.removeEventListener = (ev, fn) => { if (__winLs[ev]) __winLs[ev] = __winLs[ev].filter((f) => f !== fn); };
globalThis.window.dispatchEvent = (ev) => { for (const fn of (__winLs[ev.type] || []).slice()) fn(ev); };
let __seq = 1;
const __timers = [];
globalThis.setTimeout = (fn, ms = 0) => { const e = { id: __seq++, fn, ms: Number(ms) || 0, cleared: false }; __timers.push(e); return e.id; };
globalThis.clearTimeout = (id) => { const e = __timers.find((x) => x.id === id); if (e) e.cleared = true; };
const __rafs = [];
globalThis.requestAnimationFrame = (fn) => { const e = { id: __seq++, fn, cleared: false }; __rafs.push(e); return e.id; };
globalThis.cancelAnimationFrame = (id) => { const e = __rafs.find((x) => x.id === id); if (e) e.cleared = true; };
function make2D() {
  return {
    globalAlpha: 1, fillStyle: '', strokeStyle: '', lineWidth: 1, lineCap: 'butt', lineJoin: 'miter',
    font: '', textBaseline: 'alphabetic',
    setTransform() {}, translate() {}, clearRect() {}, fillRect() {}, beginPath() {}, moveTo() {}, lineTo() {},
    bezierCurveTo() {}, quadraticCurveTo() {}, setLineDash() {}, arc() {}, arcTo() {}, roundRect() {},
    closePath() {}, clip() {}, fill() {}, stroke() {}, save() {}, restore() {}, fillText() {}, drawImage() {},
    measureText: (s) => ({ width: String(s || '').length * 7 }),
    createRadialGradient: () => ({ addColorStop() {} }), createLinearGradient: () => ({ addColorStop() {} }),
  };
}
function mkNode(tag = 'div', isSvg = false) {
  const cls = new Set();
  const attrs = {};
  const ls = {};
  let text = '';
  const el = {
    nodeType: 1, tagName: String(tag || 'div').toUpperCase(), isSvg,
    style: {}, dataset: {}, width: 0, height: 0, scrollLeft: 0, scrollTop: 0,
    scrollWidth: 0, scrollHeight: 0, clientWidth: 1000, clientHeight: 600,
    isConnected: true, parentNode: null, parentElement: null, children: [],
    get firstChild() { return this.children[0] || null; },
    get className() { return Array.from(cls).join(' '); },
    set className(v) { cls.clear(); String(v || '').split(/\s+/).filter(Boolean).forEach((c) => cls.add(c)); },
    get textContent() { return text; },
    set textContent(v) { text = String(v ?? ''); },
    get innerHTML() { return ''; },
    set innerHTML(v) { if (!v) { for (const c of this.children) { c.parentNode = c.parentElement = null; c.isConnected = false; } this.children.length = 0; } },
    classList: {
      add: (...a) => a.forEach((c) => cls.add(c)),
      remove: (...a) => a.forEach((c) => cls.delete(c)),
      contains: (c) => cls.has(c),
      toggle: (c, f) => (f === undefined ? (cls.has(c) ? (cls.delete(c), false) : (cls.add(c), true)) : (f ? cls.add(c) : cls.delete(c), Boolean(f))),
    },
    setAttribute(k, v) { attrs[k] = String(v); if (k === 'class') this.className = v; if (k === 'id') this.id = String(v); },
    getAttribute: (k) => (Object.prototype.hasOwnProperty.call(attrs, k) ? attrs[k] : null),
    removeAttribute(k) { delete attrs[k]; },
    addEventListener(ev, fn) { (ls[ev] = ls[ev] || []).push(fn); },
    removeEventListener(ev, fn) { if (ls[ev]) ls[ev] = ls[ev].filter((f) => f !== fn); },
    dispatchEvent(ev) { for (const fn of (ls[ev.type] || []).slice()) fn(ev); },
    appendChild(c) {
      if (c && c.nodeType === 11) { for (const k of c.children.slice()) this.appendChild(k); c.children.length = 0; return c; }
      if (c.parentNode) c.parentNode.removeChild(c);
      c.parentNode = c.parentElement = this; c.isConnected = true; this.children.push(c); return c;
    },
    insertBefore(c, ref) {
      if (c && c.nodeType === 11) { for (const k of c.children.slice()) this.insertBefore(k, ref); c.children.length = 0; return c; }
      if (c.parentNode) c.parentNode.removeChild(c);
      c.parentNode = c.parentElement = this; c.isConnected = true;
      const idx = ref ? this.children.indexOf(ref) : -1;
      if (idx >= 0) this.children.splice(idx, 0, c); else this.children.push(c);
      return c;
    },
    removeChild(c) { const i = this.children.indexOf(c); if (i >= 0) this.children.splice(i, 1); c.parentNode = c.parentElement = null; c.isConnected = false; return c; },
    remove() { if (this.parentNode) this.parentNode.removeChild(this); },
    closest() { return null; },
    focus() {},
    querySelector(sel) { return this.querySelectorAll(sel)[0] || null; },
    querySelectorAll(sel) {
      const out = [];
      const walk = (n) => {
        for (const c of n.children || []) {
          if (sel === '.dag-canvas-layer' && c.classList.contains('dag-canvas-layer')) out.push(c);
          else if (sel === 'canvas' && c.tagName === 'CANVAS') out.push(c);
          else if (sel.startsWith('[data-node-key="') && c.getAttribute('data-node-key') === sel.slice(16, -2)) out.push(c);
          walk(c);
        }
      };
      walk(this);
      return out;
    },
    getBoundingClientRect() { return { left: 0, top: 0, width: this.clientWidth, height: this.clientHeight }; },
    getContext(kind) { return kind === '2d' ? make2D() : null; },
  };
  return el;
}
globalThis.document = {
  hidden: false,
  documentElement: mkNode('html'),
  head: mkNode('head'),
  body: mkNode('body'),
  createElement: (t) => mkNode(t, false),
  createElementNS: (_ns, t) => mkNode(t, true),
  createDocumentFragment: () => ({ nodeType: 11, children: [], appendChild(c) { this.children.push(c); return c; } }),
  getElementById: () => null,
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener: (ev, fn) => { (__docLs[ev] = __docLs[ev] || []).push(fn); },
  removeEventListener: (ev, fn) => { if (__docLs[ev]) __docLs[ev] = __docLs[ev].filter((f) => f !== fn); },
  dispatchEvent: (ev) => { for (const fn of (__docLs[ev.type] || []).slice()) fn(ev); },
};
`
	body := `
const N = window.__nectere;
const surface = document.createElement('div');
const viewport = document.createElement('div');
const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
svg.classList.add('dag-svg');
viewport.appendChild(svg);
surface.appendChild(viewport);
const makeModel = (n, tag) => ({
  graphId: 'swm-occ-96',
  nodes: Array.from({ length: n }, (_, i) => ({
    key: 'task:t' + i, id: 't' + i, kind: 'task', shape: 'rect', noCluster: true,
    title: 'Task ' + i + ' ' + tag, subtitle: tag, bucket: i % 3 === 0 ? 'running' : 'ok',
  })),
  edges: [],
  legend: [],
});
const ctrl = N.graph.createGraphController({ svg, viewport, prefix: 'occ' });
ctrl.update(makeModel(96, 'v1'), { immediate: true });
const st1 = ctrl.getPerfStats();
assert(st1.useCanvasScene === true && st1.canvasStats.backingW > 0 && st1.canvasStats.backingH > 0,
  'expected active Canvas2D scene on 96 nodes, got ' + JSON.stringify(st1));
const dagCv = surface.querySelector('.dag-canvas-layer');
assert(dagCv && dagCv.width > 0 && dagCv.height > 0, 'expected non-zero .dag-canvas-layer before occlusion');

// Non-immediate update on 96 (>60) nodes schedules a 400ms coalesceTimer.
const tBefore = __timers.length;
ctrl.update(makeModel(96, 'v2'));
const coal = __timers.slice(tBefore).find((t) => !t.cleared && t.ms === 400);
assert(Boolean(coal), 'expected 400ms coalesceTimer for 96-node non-immediate update');

// Occlude and run releaseTransient() (as 07_boot.js runColdCacheShed -> onColdCachePrune does).
document.documentElement.setAttribute('data-host-occluded', '1');
window.dispatchEvent({ type: 'nectere:host-visibility', detail: { occluded: true } });
ctrl.releaseTransient();
assert(coal.cleared === true, 'releaseTransient() must cancel pending coalesceTimer');
const stRel = ctrl.getPerfStats();
assert(stRel.useCanvasScene === false && stRel.mountedNodes === 0 && stRel.canvasStats.backingW === 0 && dagCv.width === 0 && dagCv.height === 0,
  'releaseTransient() must zero Canvas2D backing store, got ' + JSON.stringify(stRel));

// Stale coalesce callback + occluded update/resize/reflow/setSelectedKey must leave 0 active canvas pixels.
coal.fn();
ctrl.update(makeModel(96, 'v3'), { immediate: true });
ctrl.update(makeModel(96, 'v3'));
ctrl.resize();
ctrl.reflow();
ctrl.setSelectedKey('task:t1');
for (const r of __rafs.slice()) { if (!r.cleared) { r.cleared = true; r.fn(10500); } }
for (const cv of surface.querySelectorAll('canvas')) {
  assert((cv.width || 0) * (cv.height || 0) === 0, 'canvas backing pixels must remain 0 while occluded, got ' + cv.width + 'x' + cv.height);
}
assert(ctrl.getPerfStats().mountedNodes === 0, 'mounted SVG nodes must remain 0 while occluded');

// Un-occlude -> visibilityApi subscriber restores Canvas2D scene cleanly with latest model & selection.
document.documentElement.removeAttribute('data-host-occluded');
window.dispatchEvent({ type: 'nectere:host-visibility', detail: { occluded: false } });
const stRes = ctrl.getPerfStats();
assert(stRes.useCanvasScene === true && stRes.canvasStats.backingW > 0 && stRes.canvasStats.backingH > 0 && stRes.canvasStats.nodeCount === 96 && stRes.mountedNodes >= 1,
  'un-occlusion must restore 96-node Canvas2D scene, got ' + JSON.stringify(stRes));
assert(svg.querySelector('[data-node-key="task:t1"]') !== null, 'selection recorded while occluded must be restored on resume');

// Visible releaseTransient() also cancels pending coalesceTimer and stays released until resize().
const tVis = __timers.length;
ctrl.update(makeModel(96, 'v4'));
const coalVis = __timers.slice(tVis).find((t) => !t.cleared && t.ms === 400);
assert(Boolean(coalVis), 'expected visible 400ms coalesceTimer');
ctrl.releaseTransient();
assert(coalVis.cleared === true, 'visible releaseTransient() cancels coalesceTimer');
coalVis.fn();
assert(dagCv.width === 0 && dagCv.height === 0, 'stale coalesce callback after releaseTransient() must not reallocate');
ctrl.resize();
assert(dagCv.width > 0 && dagCv.height > 0, 'resize() after visible releaseTransient() remounts scene');
ctrl.destroy();
`
	runJSHarness(t, "uimem_100x_canvas_occlusion_coalesce", appJSFamilyModules("format", "graph"), false, prelude, body)
}
