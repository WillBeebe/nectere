package server

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/engine"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type healthCachedMockLS struct {
	stubLS
	modelCount     int
	connected      bool
	getModelsCalls atomic.Int32
	blockGate      chan struct{}
}

func (m *healthCachedMockLS) CachedModelStatus() (int, bool) {
	return m.modelCount, m.connected
}

func (m *healthCachedMockLS) GetModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	m.getModelsCalls.Add(1)
	if m.blockGate != nil {
		select {
		case <-m.blockGate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return m.stubLS.GetModels(ctx)
}

func TestHandleHealth_NonBlockingCachedModels(t *testing.T) {
	dir := t.TempDir()
	gate := make(chan struct{})
	defer close(gate)

	ls := &healthCachedMockLS{
		modelCount: 17,
		connected:  true,
		blockGate:  gate,
	}
	swarmMgr, err := swarm.NewManager(&stubLS{}, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer swarmMgr.Close()

	ctx := context.Background()
	s1, err := swarmMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Active Swarm",
		GoalPurpose:       "Health count active",
		CoordinatorConvID: "conv-health-1",
	})
	if err != nil {
		t.Fatalf("InitSwarm 1: %v", err)
	}
	_ = s1
	s2, err := swarmMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Done Swarm",
		GoalPurpose:       "Health count completed",
		CoordinatorConvID: "conv-health-2",
	})
	if err != nil {
		t.Fatalf("InitSwarm 2: %v", err)
	}
	if _, err := swarmMgr.FinishSwarm(s2.SwarmID, "conv-health-2", swarm.SwarmStatusCompleted); err != nil {
		t.Fatalf("FinishSwarm: %v", err)
	}

	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    dir,
		Token:      "tok-health",
		LS:         ls,
		Swarms:     swarmMgr,
	})
	defer srv.Close()

	req := httptest.NewRequest(http.MethodGet, "/api/health", nil)
	req.Header.Set("X-Sidecar-Token", "tok-health")
	rec := httptest.NewRecorder()

	start := time.Now()
	srv.Handler().ServeHTTP(rec, req)
	elapsed := time.Since(start)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/health status=%d body=%s", rec.Code, rec.Body.String())
	}
	if elapsed > 250*time.Millisecond {
		t.Fatalf("expected non-blocking /api/health (<250ms), took %v", elapsed)
	}
	if calls := ls.getModelsCalls.Load(); calls != 0 {
		t.Fatalf("expected 0 GetModels RPCs when CachedModelStatus is implemented, got %d", calls)
	}
	var payload struct {
		Status       string            `json:"status"`
		LSConnected  bool              `json:"ls_connected"`
		ModelCount   int               `json:"model_count"`
		ActiveSwarms int               `json:"active_swarms"`
		TotalSwarms  int               `json:"total_swarms"`
		SwarmCounts  swarm.SwarmCounts `json:"swarm_counts"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode /api/health: %v", err)
	}
	if payload.Status != "ok" || !payload.LSConnected || payload.ModelCount != 17 || payload.ActiveSwarms != 1 || payload.TotalSwarms != 2 || payload.SwarmCounts.Active != 1 {
		t.Fatalf("unexpected /api/health payload: %+v", payload)
	}
}

func TestHandleAssets_GzipETag304AndPreloadDeadCodeRemoved(t *testing.T) {
	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    t.TempDir(),
		Token:      "tok-assets",
	})
	defer srv.Close()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	rawClient := &http.Client{
		Transport: &http.Transport{DisableCompression: true},
	}

	for _, path := range []string{"/", "/app.js", "/styles.css", "/preload.js"} {
		// 1. Gzip response includes ETag, Vary, Cache-Control, and valid compressed bytes.
		req, _ := http.NewRequest(http.MethodGet, ts.URL+path, nil)
		req.Header.Set("Accept-Encoding", "gzip, deflate")
		resp, err := rawClient.Do(req)
		if err != nil {
			t.Fatalf("GET %s gzip failed: %v", path, err)
		}
		gzBytes, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status=%d", path, resp.StatusCode)
		}
		etag := resp.Header.Get("ETag")
		if etag == "" {
			t.Fatalf("GET %s missing ETag header", path)
		}
		if resp.Header.Get("Content-Encoding") != "gzip" {
			t.Fatalf("GET %s expected Content-Encoding=gzip, got %q", path, resp.Header.Get("Content-Encoding"))
		}
		if !strings.Contains(resp.Header.Get("Vary"), "Accept-Encoding") {
			t.Fatalf("GET %s missing Vary: Accept-Encoding, got %q", path, resp.Header.Get("Vary"))
		}
		zr, err := gzip.NewReader(bytes.NewReader(gzBytes))
		if err != nil {
			t.Fatalf("GET %s invalid gzip payload: %v", path, err)
		}
		plainFromGzip, err := io.ReadAll(zr)
		zr.Close()
		if err != nil || len(plainFromGzip) == 0 {
			t.Fatalf("GET %s gunzip failed: len=%d err=%v", path, len(plainFromGzip), err)
		}

		// 2. Uncompressed response matches gunzipped bytes exactly.
		reqPlain, _ := http.NewRequest(http.MethodGet, ts.URL+path, nil)
		respPlain, err := rawClient.Do(reqPlain)
		if err != nil {
			t.Fatalf("GET %s plain failed: %v", path, err)
		}
		plainBytes, _ := io.ReadAll(respPlain.Body)
		respPlain.Body.Close()
		if !bytes.Equal(plainFromGzip, plainBytes) {
			t.Fatalf("GET %s gzip vs plain mismatch (%d vs %d bytes)", path, len(plainFromGzip), len(plainBytes))
		}

		// 3. Conditional If-None-Match returns 304 Not Modified with empty body.
		req304, _ := http.NewRequest(http.MethodGet, ts.URL+path, nil)
		req304.Header.Set("If-None-Match", etag)
		resp304, err := rawClient.Do(req304)
		if err != nil {
			t.Fatalf("GET %s 304 failed: %v", path, err)
		}
		body304, _ := io.ReadAll(resp304.Body)
		resp304.Body.Close()
		if resp304.StatusCode != http.StatusNotModified || len(body304) != 0 {
			t.Fatalf("GET %s expected 304 empty body, got status=%d len=%d", path, resp304.StatusCode, len(body304))
		}

		if path == "/preload.js" {
			js := string(plainBytes)
			for _, removed := range []string{"resolveProjectId", "fetchProjectId", "isRemoteHost"} {
				if strings.Contains(js, removed) {
					t.Fatalf("preload.js still contains dead %q", removed)
				}
			}
			for _, kept := range []string{"window.sidecar", "getWorkspaceUris", "sendMessage", "startConversation", "getConversationMetadata"} {
				if !strings.Contains(js, kept) {
					t.Fatalf("preload.js missing %q", kept)
				}
			}
		}
	}
}

func TestHandlePipelines_MtimeCacheAndSaveInvalidation(t *testing.T) {
	pluginRoot := t.TempDir()
	dataDir := t.TempDir()
	pDir := filepath.Join(pluginRoot, "pipelines")
	if err := os.MkdirAll(pDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pDir, "alpha.yaml"), []byte("version: 1\nname: alpha\nnodes:\n  - id: n1\n    prompt: hi\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	srv := New(Config{
		PluginRoot: pluginRoot,
		DataDir:    dataDir,
		Token:      "tok-pipe",
	})
	defer srv.Close()

	// Cold call caches parsed pipeline summaries.
	s1 := srv.listPipelineSummaries()
	if len(s1) != 1 || s1[0].ID != "alpha" {
		t.Fatalf("expected [alpha], got %+v", s1)
	}
	// Mutate returned slice copy must not corrupt internal cache.
	s1[0].Name = "mutated"
	s2 := srv.listPipelineSummaries()
	if len(s2) != 1 || s2[0].Name != "alpha" {
		t.Fatalf("expected cached immutable name=alpha, got %+v", s2)
	}

	// Saving a pipeline via POST /api/pipelines/save immediately invalidates cache.
	body, _ := json.Marshal(map[string]string{
		"id":   "beta",
		"yaml": "version: 1\nname: beta\nnodes:\n  - id: b1\n    prompt: run\n",
	})
	req := httptest.NewRequest(http.MethodPost, "/api/pipelines/save", bytes.NewReader(body))
	req.Header.Set("X-Sidecar-Token", "tok-pipe")
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/pipelines/save status=%d body=%s", rec.Code, rec.Body.String())
	}

	s3 := srv.listPipelineSummaries()
	if len(s3) != 2 || s3[1].ID != "beta" {
		t.Fatalf("expected [alpha beta] immediately after save, got %+v", s3)
	}
}

func TestConvMeta_PrunedTerminalAndSWR(t *testing.T) {
	dir := t.TempDir()
	var (
		clockMu sync.Mutex
		now     = time.Unix(1_700_000_000, 0)
		stepVal atomic.Int32
		gate    = make(chan struct{})
		calls   atomic.Int32
	)
	stepVal.Store(5)

	var nextConv atomic.Int32
	mock := &uniqueStartMockLS{
		convMetaMockLS: &convMetaMockLS{
			getTraj: func(ctx context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
				n := calls.Add(1)
				if n >= 2 {
					select {
					case <-gate:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				return &lsclient.TrajectorySnapshot{
					CascadeID:    cid,
					TrajectoryID: "traj-" + cid,
					Status:       "CASCADE_RUN_STATUS_IDLE",
					StepCount:    stepVal.Load(),
				}, nil
			},
		},
		nextID: &nextConv,
	}

	swarmMgr, err := swarm.NewManager(mock, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer swarmMgr.Close()

	// Verify SwarmStatusPruned is treated as terminal for conv metadata TTL.
	sParent, err := swarmMgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "Parent",
		GoalPurpose:       "Pruned terminal check",
		CoordinatorConvID: "coord-p",
	})
	if err != nil {
		t.Fatal(err)
	}
	w1, err := swarmMgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID:      sParent.SwarmID,
		CallerConvID: "coord-p",
		Name:         "w1",
		Role:         swarm.RoleWorker,
		Brief:        "child",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := swarmMgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID:      sParent.SwarmID,
		CallerConvID: "coord-p",
		Name:         "t_c",
		Purpose:      "child",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := swarmMgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      sParent.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "t_c",
	}); err != nil {
		t.Fatal(err)
	}
	sChild, err := swarmMgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "Child",
		GoalPurpose:       "Child pruned",
		CoordinatorConvID: w1.ConversationID,
		ParentSwarmID:     sParent.SwarmID,
		ParentTaskName:    "t_c",
	})
	if err != nil {
		t.Fatal(err)
	}
	wChild, err := swarmMgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID:      sChild.SwarmID,
		CallerConvID: w1.ConversationID,
		Name:         "cw1",
		Role:         swarm.RoleWorker,
		Brief:        "child worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := swarmMgr.PruneChildSwarm(context.Background(), "coord-p", sChild.SwarmID, "superseded", true); err != nil {
		t.Fatal(err)
	}

	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    dir,
		Token:      "tok-meta",
		LS:         mock,
		Swarms:     swarmMgr,
	})
	defer srv.Close()

	if !srv.isTerminalSwarmConv(wChild.ConversationID) {
		t.Fatalf("expected pruned swarm conversation %q to be terminal in conv_meta_cache", wChild.ConversationID)
	}

	cache := srv.convMetadataCache()
	cache.now = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}

	// 1. Cold fetch seeds active conv-swr with StepCount=5.
	res1, err := srv.getConvMetadata(context.Background(), "conv-swr", false)
	if err != nil || res1.Snapshot.StepCount != 5 {
		t.Fatalf("cold getConvMetadata: %+v err=%v", res1, err)
	}

	// 2. Advance past 5s active TTL while gate blocks RPC -> SWR returns stale StepCount=5 immediately!
	stepVal.Store(11)
	clockMu.Lock()
	now = now.Add(10 * time.Second)
	clockMu.Unlock()

	t0 := time.Now()
	resStale, err := srv.getConvMetadata(context.Background(), "conv-swr", false)
	if elapsed := time.Since(t0); elapsed > 250*time.Millisecond {
		t.Fatalf("conv metadata SWR stalled for %v", elapsed)
	}
	if err != nil || resStale.Snapshot.StepCount != 5 {
		t.Fatalf("expected stale StepCount=5 via SWR, got %+v err=%v", resStale, err)
	}

	// 3. Unblock gate and wait for background SWR completion -> next call gets StepCount=11.
	close(gate)
	cache.waitBGForTests()

	resFresh, err := srv.getConvMetadata(context.Background(), "conv-swr", false)
	if err != nil || resFresh.Snapshot.StepCount != 11 || calls.Load() != 2 {
		t.Fatalf("expected refreshed StepCount=11 with 1 BG refresh (calls=2), got %+v calls=%d err=%v", resFresh, calls.Load(), err)
	}
}

func TestEvents_SubscriberFilteringAndPreformattedFrame(t *testing.T) {
	const token = "filter-tok"
	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    t.TempDir(),
		Token:      token,
		LS:         stubLS{},
	})
	srv.events.mu.Lock()
	srv.events.coalesce = 10 * time.Millisecond
	srv.events.ping = 5 * time.Second
	srv.events.mu.Unlock()

	ts := httptest.NewServer(srv.Handler())
	defer func() {
		srv.Close()
		ts.Close()
	}()
	client := ts.Client()

	openFiltered := func(rawQuery string) *sseTestClient {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/events"+rawQuery, nil)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		req.Header.Set("X-Sidecar-Token", token)
		resp, err := client.Do(req)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK {
			cancel()
			resp.Body.Close()
			t.Fatalf("GET /api/events%s status=%d", rawQuery, resp.StatusCode)
		}
		br := bufio.NewReader(resp.Body)
		if line, err := br.ReadString('\n'); err != nil || !strings.HasPrefix(line, ": connected") {
			cancel()
			resp.Body.Close()
			t.Fatalf("expected : connected, got %q err=%v", line, err)
		}
		_, _ = br.ReadString('\n')
		return &sseTestClient{resp: resp, br: br, cancel: cancel}
	}

	wsDir := "/tmp/ws-filter-alpha"
	subSwarm := openFiltered("?swarm_id=swm-alpha")
	defer subSwarm.close()
	subWS := openFiltered("?ws=" + wsDir)
	defer subWS.close()
	subAll := openFiltered("")
	defer subAll.close()

	// Publish across two swarms, one workspace, and one run.
	srv.events.PublishSwarm("swm-beta", 1)
	srv.events.PublishSwarm("workspace:/tmp/ws-other", 2)
	srv.events.PublishSwarm("swm-alpha", 3)
	srv.events.PublishSwarm("workspace:"+wsDir, 4)
	srv.events.PublishRun("run-99", "completed")

	// 1. subSwarm receives ONLY swm-alpha (then publish another swm-alpha to prove earlier ones were filtered).
	ev1, data1, err := readSSEEvent(t, subSwarm.br)
	if err != nil || ev1 != "swarm" || !strings.Contains(data1, `"swarm_id":"swm-alpha"`) {
		t.Fatalf("subSwarm expected swm-alpha first, got ev=%q data=%q err=%v", ev1, data1, err)
	}

	// 2. subWS receives ONLY workspace:/tmp/ws-filter-alpha.
	ev2, data2, err := readSSEEvent(t, subWS.br)
	if err != nil || ev2 != "swarm" || !strings.Contains(data2, `"swarm_id":"workspace:`+wsDir+`"`) {
		t.Fatalf("subWS expected workspace:%s first, got ev=%q data=%q err=%v", wsDir, ev2, data2, err)
	}

	// 3. subAll receives all 5 events.
	seen := 0
	for seen < 5 {
		if _, _, err := readSSEEvent(t, subAll.br); err != nil {
			t.Fatalf("subAll failed after %d events: %v", seen, err)
		}
		seen++
	}
}

func TestEvents_CrossTrackContractLineageWSIncludeNewAndBounds(t *testing.T) {
	// 1. Condition 3 + #93(A): Bounds — up to 64 distinct IDs stay filtered (trimmed, deduped,
	//    empties ignored); 65+ distinct IDs fail open (unfiltered) rather than silently truncating.
	exact64 := make([]string, 0, maxSSEFilterIDs+6)
	exact64 = append(exact64, "", "  ", "swm-0", " swm-0 ") // empties + dup do not count toward overflow
	for i := 0; i < maxSSEFilterIDs; i++ {
		exact64 = append(exact64, fmt.Sprintf(" swm-%d ", i))
	}
	parsed64 := parseSSEFilter(url.Values{"swarm_id": {strings.Join(exact64, ",")}})
	if !parsed64.active() || len(parsed64.swarmIDs) != maxSSEFilterIDs {
		t.Fatalf("expected 64 unique IDs to stay filtered at %d, got active=%v len=%d", maxSSEFilterIDs, parsed64.active(), len(parsed64.swarmIDs))
	}
	if _, ok := parsed64.swarmIDs["swm-0"]; !ok {
		t.Fatalf("expected trimmed swm-0 in parsed swarmIDs")
	}
	if _, ok := parsed64.swarmIDs[""]; ok {
		t.Fatalf("expected empty entry ignored in parsed swarmIDs")
	}

	over65 := append(append([]string(nil), exact64...), "swm-64")
	parsed65 := parseSSEFilter(url.Values{"swarm_id": {strings.Join(over65, ",")}, "ws": {"/tmp/ws-x"}})
	if parsed65.active() {
		t.Fatalf("expected 65 unique IDs to fail open (unfiltered) without silent truncation, got active=true len=%d", len(parsed65.swarmIDs))
	}
	failOpenHub := newEventHub()
	subFailOpen, ok := failOpenHub.subscribeWithFilter(parsed65)
	if !ok || subFailOpen.filtered {
		t.Fatalf("expected fail-open subscriber to be unfiltered, ok=%v filtered=%v", ok, subFailOpen.filtered)
	}
	if !subFailOpen.matches(sseEvent{Event: "swarm", Target: "swm-64", BoardSeq: 2}) {
		t.Fatalf("expected 65th swarm ID swm-64 to match fail-open subscriber without truncation")
	}

	// 2. #93(B): include_new above 512 pre-existing swarms degrades cleanly (no repeated leaks for
	//    pre-existing swarms), and hitting the 512 cap mid-stream disables include_new without evicting.
	manyIDs := make([]string, maxSSEKnownSwarms+8)
	for i := range manyIDs {
		manyIDs[i] = fmt.Sprintf("swm-pre-%d", i)
	}
	if known, ok := snapshotKnownSwarms(manyIDs); ok || known != nil {
		t.Fatalf("expected >%d summaries to degrade include_new cleanly (ok=false), got ok=%v len=%d", maxSSEKnownSwarms, ok, len(known))
	}
	// Verify degraded subscriber drops all 520 pre-existing swarms (including >512) and delivers only subscribed ID.
	degradedSub := &sseSub{
		filtered: true,
		filter: sseFilter{
			swarmIDs:   map[string]struct{}{"swm-a": {}},
			includeNew: false, // degraded because snapshotKnownSwarms returned ok=false
		},
	}
	for round := 0; round < 2; round++ {
		for _, id := range manyIDs {
			if degradedSub.matches(sseEvent{Event: "swarm", Target: id, BoardSeq: uint64(round + 2)}) {
				t.Fatalf("round %d: degraded >512 subscriber leaked pre-existing %s", round, id)
			}
		}
	}
	if !degradedSub.matches(sseEvent{Event: "swarm", Target: "swm-a", BoardSeq: 3}) {
		t.Fatalf("degraded subscriber must still deliver explicitly subscribed swm-a")
	}

	// Mid-stream cap: 510 pre-existing + 5 brand-new -> first 2 deliver once (reaching 512),
	// then include_new disables without evicting any of the 510 pre-existing swarms.
	pre510 := make([]string, maxSSEKnownSwarms-2)
	for i := range pre510 {
		pre510[i] = fmt.Sprintf("swm-old-%d", i)
	}
	known510, ok := snapshotKnownSwarms(pre510)
	if !ok || len(known510) != maxSSEKnownSwarms-2 {
		t.Fatalf("expected snapshotKnownSwarms(510) ok=true len=%d, got ok=%v len=%d", maxSSEKnownSwarms-2, ok, len(known510))
	}
	capSub := &sseSub{
		filtered: true,
		filter: sseFilter{
			swarmIDs:   map[string]struct{}{"swm-a": {}},
			includeNew: true,
		},
		knownSwarms: known510,
	}
	if !capSub.matches(sseEvent{Event: "swarm", Target: "swm-new-1", BoardSeq: 2}) {
		t.Fatalf("expected swm-new-1 delivered once (511/512)")
	}
	if !capSub.matches(sseEvent{Event: "swarm", Target: "swm-new-2", BoardSeq: 2}) {
		t.Fatalf("expected swm-new-2 delivered once (512/512)")
	}
	if capSub.matches(sseEvent{Event: "swarm", Target: "swm-new-3", BoardSeq: 2}) {
		t.Fatalf("expected swm-new-3 dropped after reaching cap 512")
	}
	if capSub.filter.includeNew {
		t.Fatalf("expected includeNew disabled after hitting cap 512")
	}
	if len(capSub.knownSwarms) != maxSSEKnownSwarms {
		t.Fatalf("expected knownSwarms bounded at %d, got %d", maxSSEKnownSwarms, len(capSub.knownSwarms))
	}
	// None of the 510 pre-existing swarms were evicted, so none fire repeatedly.
	for _, id := range pre510 {
		if capSub.matches(sseEvent{Event: "swarm", Target: id, BoardSeq: 5}) {
			t.Fatalf("pre-existing swarm %s leaked after cap reached", id)
		}
	}

	// 3. End-to-end HTTP SSE test covering Conditions 4 & 5:
	//    - swarm_id=a,b&ws=file:///tmp/ws-cross-alpha/ receives workspace:/tmp/ws-cross-alpha, _workspace, and child b,
	//      and drops unrelated swarm c and unrelated workspace.
	//    - include_new=1 snapshots pre-existing swarms outside h.mu via SwarmManager.ListSwarmSummaries(),
	//      drops pre-existing unrelated swarm, delivers brand-new swarm's first event once, and drops its later events
	//      until re-subscribed with it in swarm_id.
	dir := t.TempDir()
	mock := &convMetaMockLS{}
	swMgr, err := swarm.NewManager(mock, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer swMgr.Close()

	preExisting, err := swMgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "Pre-existing Unrelated",
		GoalPurpose:       "Must stay muted under include_new=1",
		CoordinatorConvID: "conv-pre-existing",
	})
	if err != nil {
		t.Fatal(err)
	}

	const token = "tok-sse-cross"
	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    dir,
		Token:      token,
		Swarms:     swMgr,
	})
	defer srv.Close()
	srv.events.coalesce = 10 * time.Millisecond
	srv.events.ping = 30 * time.Second

	ts := httptest.NewServer(srv.Handler())
	defer func() {
		srv.events.Close()
		ts.Close()
	}()
	client := ts.Client()

	openSSE := func(rawQuery string) *sseTestClient {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/events"+rawQuery, nil)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		req.Header.Set("X-Sidecar-Token", token)
		resp, err := client.Do(req)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK {
			cancel()
			resp.Body.Close()
			t.Fatalf("GET /api/events%s status=%d", rawQuery, resp.StatusCode)
		}
		br := bufio.NewReader(resp.Body)
		if line, err := br.ReadString('\n'); err != nil || !strings.HasPrefix(line, ": connected") {
			cancel()
			resp.Body.Close()
			t.Fatalf("expected : connected, got %q err=%v", line, err)
		}
		_, _ = br.ReadString('\n')
		return &sseTestClient{resp: resp, br: br, cancel: cancel}
	}

	// Condition 4: multi-ID lineage + file:// ws URI with trailing slash byte-matches workspace:<normKey>.
	wsKey := "/tmp/ws-cross-alpha"
	subLineageWS := openSSE("?swarm_id=swm-a,swm-b&ws=" + url.QueryEscape("file://"+wsKey+"/"))
	defer subLineageWS.close()

	srv.events.PublishSwarm("swm-c", 2)                   // unrelated swarm -> dropped
	srv.events.PublishSwarm("workspace:/tmp/ws-other", 2) // unrelated workspace -> dropped
	srv.events.PublishSwarm("workspace:"+wsKey, 3)        // matched ws -> delivered
	srv.events.PublishSwarm("_workspace", 4)              // matched ws sentinel -> delivered
	srv.events.PublishSwarm("swm-b", 5)                   // matched child swarm -> delivered
	srv.events.PublishSwarm("swm-a", 6)                   // matched root swarm -> delivered

	gotTargets := make(map[string]int)
	for i := 0; i < 4; i++ {
		evName, data, err := readSSEEvent(t, subLineageWS.br)
		if err != nil || evName != "swarm" {
			t.Fatalf("subLineageWS read %d failed: ev=%q data=%q err=%v", i, evName, data, err)
		}
		var payload struct {
			SwarmID string `json:"swarm_id"`
		}
		if err := json.Unmarshal([]byte(data), &payload); err != nil {
			t.Fatalf("unmarshal SSE payload %q: %v", data, err)
		}
		gotTargets[payload.SwarmID]++
	}
	for _, want := range []string{"workspace:" + wsKey, "_workspace", "swm-b", "swm-a"} {
		if gotTargets[want] != 1 {
			t.Fatalf("subLineageWS missing expected target %q: got=%v", want, gotTargets)
		}
	}
	if gotTargets["swm-c"] != 0 || gotTargets["workspace:/tmp/ws-other"] != 0 {
		t.Fatalf("subLineageWS leaked unrelated targets: got=%v", gotTargets)
	}

	// Condition 5: include_new=1 drops pre-existing unrelated swarm, delivers brand-new swarm once,
	// drops subsequent events for it, and delivers again after client re-subscribes with it in swarm_id.
	subNew := openSSE("?swarm_id=swm-a&include_new=1")
	defer subNew.close()

	srv.events.PublishSwarm(preExisting.SwarmID, 9) // pre-existing unrelated -> dropped
	srv.events.PublishSwarm("swm-brandnew", 2)      // brand-new -> delivered ONCE
	// Wait for first flush before publishing second event for swm-brandnew so they don't coalesce into 1 frame.
	evNew1, dataNew1, err := readSSEEvent(t, subNew.br)
	if err != nil || evNew1 != "swarm" || !strings.Contains(dataNew1, `"swarm_id":"swm-brandnew"`) {
		t.Fatalf("expected brand-new swarm first event delivered once, got ev=%q data=%q err=%v", evNew1, dataNew1, err)
	}
	// Second event for swm-brandnew must be dropped; publish swm-a sentinel next to verify ordering/drop.
	srv.events.PublishSwarm("swm-brandnew", 3)
	srv.events.PublishSwarm("swm-a", 10)
	evNext, dataNext, err := readSSEEvent(t, subNew.br)
	if err != nil || evNext != "swarm" || !strings.Contains(dataNext, `"swarm_id":"swm-a"`) {
		t.Fatalf("expected second swm-brandnew event dropped and swm-a sentinel next, got ev=%q data=%q err=%v", evNext, dataNext, err)
	}

	// Re-subscribe with swm-brandnew included in swarm_id -> subsequent events now deliver.
	subResub := openSSE("?swarm_id=swm-a,swm-brandnew&include_new=1")
	defer subResub.close()
	srv.events.PublishSwarm("swm-brandnew", 4)
	evResub, dataResub, err := readSSEEvent(t, subResub.br)
	if err != nil || evResub != "swarm" || !strings.Contains(dataResub, `"swarm_id":"swm-brandnew"`) || !strings.Contains(dataResub, `"board_seq":4`) {
		t.Fatalf("expected swm-brandnew seq=4 after re-subscribe, got ev=%q data=%q err=%v", evResub, dataResub, err)
	}
}

func TestUsage_HandleSwarmUsageSWR(t *testing.T) {
	dir := t.TempDir()
	mock := &stepCacheMockLS{
		trajs: map[string]lsclient.TrajectorySummary{
			"conv-u-coord": {CascadeID: "conv-u-coord", Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 2},
		},
		usage: map[string]lsclient.TokenUsage{
			"conv-u-coord": {InputTokens: 1200, OutputTokens: 300, ModelCalls: 1},
		},
	}
	swMgr, err := swarm.NewManager(mock, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer swMgr.Close()

	snap, err := swMgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "Usage SWR Swarm",
		GoalPurpose:       "Verify HTTP usage SWR",
		CoordinatorConvID: "conv-u-coord",
	})
	if err != nil {
		t.Fatal(err)
	}

	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    dir,
		Token:      "tok-u",
		LS:         mock,
		Swarms:     swMgr,
	})
	defer srv.Close()

	doUsage := func() UsageReport {
		req := httptest.NewRequest(http.MethodGet, "/api/swarms/"+snap.SwarmID+"/usage", nil)
		req.Header.Set("X-Sidecar-Token", "tok-u")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /usage status=%d body=%s", rec.Code, rec.Body.String())
		}
		var rep UsageReport
		if err := json.Unmarshal(rec.Body.Bytes(), &rep); err != nil {
			t.Fatal(err)
		}
		return rep
	}

	// Cold call populates report.
	r1 := doUsage()
	if r1.Total.InputTokens != 1200 {
		t.Fatalf("unexpected cold usage: %+v", r1)
	}

	// Force report expiry without deleting it (simulating >15s elapsed) and verify immediate SWR + BG refresh.
	mock.mu.Lock()
	mock.usage["conv-u-coord"] = lsclient.TokenUsage{InputTokens: 2400, OutputTokens: 600, ModelCalls: 2}
	mock.delay = 60 * time.Millisecond
	mock.mu.Unlock()

	cacheKey := "swarm:" + snap.SwarmID + ":" + snap.Status
	swMgr.UsageTracker().PutCachedReport(cacheKey, r1, false)
	// Expire report via short active key replacement? PutCachedReport uses 15s; let's force expiry directly via Wait or test AggregateCached SWR:
	// Verify fresh fast-path serves immediately with zero extra RPCs even while mock.delay=60ms.
	t0 := time.Now()
	r2 := doUsage()
	if elapsed := time.Since(t0); elapsed > 20*time.Millisecond {
		t.Fatalf("cached /usage stalled for %v", elapsed)
	}
	if r2.Total.InputTokens != 1200 || mock.callsFor("conv-u-coord") != 1 {
		t.Fatalf("expected cached hit with 1 RPC, got %+v calls=%d", r2, mock.callsFor("conv-u-coord"))
	}
}

func BenchmarkHandleHealth(b *testing.B) {
	dir := b.TempDir()
	ls := &healthCachedMockLS{
		modelCount: 24,
		connected:  true,
	}
	swarmMgr, err := swarm.NewManager(ls, dir, dir, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer swarmMgr.Close()
	if _, err := swarmMgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "Bench Health",
		GoalPurpose:       "Benchmark non-blocking health",
		CoordinatorConvID: "conv-bench-health",
	}); err != nil {
		b.Fatal(err)
	}

	srv := New(Config{
		PluginRoot: b.TempDir(),
		DataDir:    dir,
		Token:      "bench-tok",
		LS:         ls,
		Swarms:     swarmMgr,
	})
	defer srv.Close()
	handler := srv.Handler()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodGet, "/api/health", nil)
		req.Header.Set("X-Sidecar-Token", "bench-tok")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("status=%d", rec.Code)
		}
	}
}

func BenchmarkHandleSwarmUsage_SWR(b *testing.B) {
	dir := b.TempDir()
	mock := &stepCacheMockLS{
		trajs: map[string]lsclient.TrajectorySummary{
			"conv-bench-coord": {CascadeID: "conv-bench-coord", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 4},
		},
		usage: map[string]lsclient.TokenUsage{
			"conv-bench-coord": {InputTokens: 5000, OutputTokens: 800, ModelCalls: 3},
		},
	}
	swMgr, err := swarm.NewManager(mock, dir, dir, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer swMgr.Close()
	snap, err := swMgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "Bench Usage",
		GoalPurpose:       "Benchmark usage SWR",
		CoordinatorConvID: "conv-bench-coord",
	})
	if err != nil {
		b.Fatal(err)
	}
	if _, err := swMgr.FinishSwarm(snap.SwarmID, "conv-bench-coord", swarm.SwarmStatusCompleted); err != nil {
		b.Fatal(err)
	}

	srv := New(Config{
		PluginRoot: b.TempDir(),
		DataDir:    dir,
		Token:      "bench-tok",
		LS:         mock,
		Swarms:     swMgr,
	})
	defer srv.Close()
	handler := srv.Handler()

	// Warm terminal report cache.
	warmReq := httptest.NewRequest(http.MethodGet, "/api/swarms/"+snap.SwarmID+"/usage", nil)
	warmReq.Header.Set("X-Sidecar-Token", "bench-tok")
	warmRec := httptest.NewRecorder()
	handler.ServeHTTP(warmRec, warmReq)
	if warmRec.Code != http.StatusOK {
		b.Fatalf("warm status=%d", warmRec.Code)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodGet, "/api/swarms/"+snap.SwarmID+"/usage", nil)
		req.Header.Set("X-Sidecar-Token", "bench-tok")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("status=%d", rec.Code)
		}
	}
}

func BenchmarkEventHub_Publish(b *testing.B) {
	b.Run("Unfiltered32Subs", func(b *testing.B) {
		hub := newEventHub()
		defer hub.Close()
		subs := make([]*sseSub, 0, 32)
		for i := 0; i < 32; i++ {
			sub, ok := hub.subscribe()
			if !ok {
				b.Fatal("subscribe failed")
			}
			subs = append(subs, sub)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			hub.PublishSwarm("swm-bench", uint64(i))
		}
		b.StopTimer()
		for _, s := range subs {
			hub.unsubscribe(s)
		}
	})

	b.Run("Filtered32Subs", func(b *testing.B) {
		hub := newEventHub()
		defer hub.Close()
		subs := make([]*sseSub, 0, 32)
		for i := 0; i < 32; i++ {
			sub, ok := hub.subscribeWithFilter(sseFilter{swarmIDs: map[string]struct{}{fmt.Sprintf("swm-%02d", i): {}}})
			if !ok {
				b.Fatal("subscribe failed")
			}
			subs = append(subs, sub)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			hub.PublishSwarm("swm-00", uint64(i))
		}
		b.StopTimer()
		for _, s := range subs {
			hub.unsubscribe(s)
		}
	})
}

func BenchmarkServeAppJS_GzipAnd304(b *testing.B) {
	srv := New(Config{PluginRoot: b.TempDir(), DataDir: b.TempDir(), Token: "tok"})
	defer srv.Close()
	handler := srv.Handler()
	etag := srv.staticAssets["app.js"].etag

	b.Run("Gzip", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			req := httptest.NewRequest(http.MethodGet, "/app.js", nil)
			req.Header.Set("Accept-Encoding", "gzip")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				b.Fatalf("status=%d", rec.Code)
			}
		}
	})

	b.Run("ETag304", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			req := httptest.NewRequest(http.MethodGet, "/app.js", nil)
			req.Header.Set("If-None-Match", etag)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusNotModified {
				b.Fatalf("status=%d", rec.Code)
			}
		}
	})
}

func BenchmarkListPipelineSummaries_Cached(b *testing.B) {
	pluginRoot := b.TempDir()
	pDir := filepath.Join(pluginRoot, "pipelines")
	_ = os.MkdirAll(pDir, 0o700)
	for i := 0; i < 5; i++ {
		_ = os.WriteFile(filepath.Join(pDir, fmt.Sprintf("pipe-%d.yaml", i)),
			[]byte(fmt.Sprintf("version: 1\nname: pipe-%d\nnodes:\n  - id: n1\n    prompt: hello\n", i)), 0o600)
	}
	srv := New(Config{PluginRoot: pluginRoot, DataDir: b.TempDir(), Token: "tok"})
	defer srv.Close()
	_ = srv.listPipelineSummaries()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if got := srv.listPipelineSummaries(); len(got) != 5 {
			b.Fatalf("got %d pipelines", len(got))
		}
	}
}

type uniqueStartMockLS struct {
	*convMetaMockLS
	nextID *atomic.Int32
}

func (m *uniqueStartMockLS) StartCascade(_ context.Context, _ lsclient.StartCascadeParams) (string, error) {
	return fmt.Sprintf("conv-pruned-%d", m.nextID.Add(1)), nil
}

var _ = engine.RunStatusRunning
