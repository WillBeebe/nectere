package mcp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestContextURI_ParseStrict(t *testing.T) {
	t.Parallel()

	valid := []struct {
		raw       string
		kind      string
		swarmID   string
		tier      string
		draftID   string
		seq       uint64
		hasSeq    bool
		canonical string
	}{
		{
			raw:       "nectere://context/swm-20261222-123500-7bd24811/brief",
			kind:      "context",
			swarmID:   "swm-20261222-123500-7bd24811",
			tier:      "brief",
			canonical: "nectere://context/swm-20261222-123500-7bd24811/brief",
		},
		{
			raw:       "  nectere://context/swm_1.alpha/HANDOFF@42  ",
			kind:      "context",
			swarmID:   "swm_1.alpha",
			tier:      "handoff",
			seq:       42,
			hasSeq:    true,
			canonical: "nectere://context/swm_1.alpha/handoff@42",
		},
		{
			raw:       "nectere://context/swm-1/glance?seq=0",
			kind:      "context",
			swarmID:   "swm-1",
			tier:      "glance",
			seq:       0,
			hasSeq:    true,
			canonical: "nectere://context/swm-1/glance@0",
		},
		{
			raw:       "nectere://context/swm-1/deep@17?seq=17#section",
			kind:      "context",
			swarmID:   "swm-1",
			tier:      "deep",
			seq:       17,
			hasSeq:    true,
			canonical: "nectere://context/swm-1/deep@17",
		},
		{
			raw:       "nectere://draft/drf-0123456789ab",
			kind:      "draft",
			draftID:   "drf-0123456789ab",
			canonical: "nectere://draft/drf-0123456789ab",
		},
	}

	for _, tc := range valid {
		got, err := mcp.ParseContextURI(tc.raw)
		if err != nil {
			t.Fatalf("ParseContextURI(%q) unexpected error: %v", tc.raw, err)
		}
		if got.Kind != tc.kind || got.SwarmID != tc.swarmID || got.Tier != tc.tier ||
			got.DraftID != tc.draftID || got.Seq != tc.seq || got.HasSeq != tc.hasSeq ||
			got.Canonical != tc.canonical {
			t.Fatalf("ParseContextURI(%q) = %+v, want kind=%q swarm=%q tier=%q draft=%q seq=%d(%v) canon=%q",
				tc.raw, got, tc.kind, tc.swarmID, tc.tier, tc.draftID, tc.seq, tc.hasSeq, tc.canonical)
		}
	}

	invalid := []string{
		"",
		"   ",
		"http://127.0.0.1:8080/context/swm-1/brief",
		"sidecar://nectere/dag_runner",
		"nectere://swarm/swm-1",
		"nectere://context",
		"nectere://context/",
		"nectere://context/swm-1",
		"nectere://context/swm-1/",
		"nectere://context/swm-1/brief/",
		"nectere://context/swm-1/brief/extra",
		"nectere://context/swm-1/bogus",
		"nectere://context/swm-1/brief@",
		"nectere://context/swm-1/brief@abc",
		"nectere://context/swm-1/brief@-1",
		"nectere://context/swm-1/brief@+1",
		"nectere://context/swm-1/brief@1@2",
		"nectere://context/swm-1/brief@5?seq=6",
		"nectere://context/swm-1/brief?seq=abc",
		"nectere://context/swm-1/brief?foo=bar",
		"nectere://context/../brief",
		"nectere://context/swm%2f1/brief",
		"nectere://context/swm\\1/brief",
		"nectere://user@context/swm-1/brief",
		"nectere://context:8080/swm-1/brief",
		"nectere://draft",
		"nectere://draft/",
		"nectere://draft/drf-1/extra",
		"nectere://draft/drf-1/",
		"nectere://draft/..",
		"nectere://draft/drf-1?foo=bar",
		"nectere://context/swm 1/brief",
	}

	for _, raw := range invalid {
		if got, err := mcp.ParseContextURI(raw); err == nil {
			t.Fatalf("ParseContextURI(%q) unexpectedly succeeded: %+v", raw, got)
		}
	}
}

func TestContextURI_MCPArtifactReadBridge(t *testing.T) {
	t.Parallel()

	assertExtToolProps(t, "nex_artifact_read", "uri", "digest", "task_name", "task_names", "digests", "max_bytes", "offset")

	// 1. Graceful error when ContextResolver is nil.
	nilExec := &mcp.Executor{AllowUnverified: true}
	resNil := nilExec.Execute(context.Background(), "nex_artifact_read", map[string]any{
		"uri": "nectere://context/swm-1/brief",
	})
	if !resNil.IsError || !strings.Contains(firstText(resNil), "resolver unavailable") {
		t.Fatalf("expected resolver unavailable error, got isErr=%v text=%q", resNil.IsError, firstText(resNil))
	}

	// 2. Wire ContextResolver without needing swarm_id / Swarms when resolving draft or context URIs,
	// plus offset / max_bytes / unbounded slicing and unsupported URI errors.
	payload := "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
	var seenURIs []string
	exec := &mcp.Executor{
		AllowUnverified: true,
		ContextResolver: func(_ context.Context, rawURI string) (mcp.ContextURIResolution, error) {
			seenURIs = append(seenURIs, rawURI)
			switch rawURI {
			case "nectere://context/swm-abc/handoff@9":
				return mcp.ContextURIResolution{
					URI:       rawURI,
					Kind:      "context",
					Title:     "Alpha (handoff)",
					MediaType: "text/markdown",
					Content:   payload,
					Meta: map[string]any{
						"swarm_id":        "swm-abc",
						"tier":            "handoff",
						"board_seq":       uint64(9),
						"live_seq":        uint64(12),
						"snapshot_pinned": true,
					},
				}, nil
			case "nectere://draft/drf-112233445566":
				return mcp.ContextURIResolution{
					URI:       rawURI,
					Kind:      "draft",
					Title:     "[balanced] Plan Draft",
					MediaType: "text/markdown",
					Content:   "Draft content body",
					Meta:      map[string]any{"draft_id": "drf-112233445566"},
				}, nil
			default:
				return mcp.ContextURIResolution{}, errors.New("not found")
			}
		},
	}

	// Resolve via explicit uri parameter with offset & max_bytes slicing.
	rSlice := exec.Execute(context.Background(), "nex_artifact_read", map[string]any{
		"uri":       "nectere://context/swm-abc/handoff@9",
		"offset":    10,
		"max_bytes": 6,
	})
	if rSlice.IsError {
		t.Fatalf("nex_artifact_read(uri) failed: %s", firstText(rSlice))
	}
	scSlice := rSlice.StructuredContent.(map[string]any)
	if scSlice["content"] != "ABCDEF" || scSlice["total_size"] != len(payload) || scSlice["size"] != 6 || scSlice["offset"] != 10 || scSlice["truncated"] != true {
		t.Fatalf("unexpected sliced URI payload: %+v", scSlice)
	}
	metaOut, _ := scSlice["meta"].(map[string]any)
	if metaOut["live_seq"] != uint64(12) || metaOut["snapshot_pinned"] != true {
		t.Fatalf("expected preserved meta, got %+v", metaOut)
	}

	// Resolve via digest starting with nectere:// (draft URI) with max_bytes=-1 unbounded.
	rDraft := exec.Execute(context.Background(), "nex_artifact_read", map[string]any{
		"digest":    "nectere://draft/drf-112233445566",
		"max_bytes": -1,
	})
	if rDraft.IsError {
		t.Fatalf("nex_artifact_read(digest=nectere://draft/...) failed: %s", firstText(rDraft))
	}
	scDraft := rDraft.StructuredContent.(map[string]any)
	if scDraft["content"] != "Draft content body" || scDraft["kind"] != "draft" || scDraft["truncated"] != false {
		t.Fatalf("unexpected draft URI payload: %+v", scDraft)
	}

	// Reject malformed context URI strictly before hitting ContextResolver.
	seenBefore := len(seenURIs)
	rMalformed := exec.Execute(context.Background(), "nex_artifact_read", map[string]any{
		"uri": "nectere://context/swm-abc/not-a-tier",
	})
	if !rMalformed.IsError || len(seenURIs) != seenBefore {
		t.Fatalf("expected strict rejection before ContextResolver, got err=%v calls=%d->%d", rMalformed.IsError, seenBefore, len(seenURIs))
	}

	// Reject unsupported URI scheme before ContextResolver.
	rScheme := exec.Execute(context.Background(), "nex_artifact_read", map[string]any{
		"uri": "ftp://example.com/resource",
	})
	if !rScheme.IsError || !strings.Contains(firstText(rScheme), "unsupported URI scheme") || len(seenURIs) != seenBefore {
		t.Fatalf("expected unsupported URI scheme error, got %q", firstText(rScheme))
	}

	// Propagate resolver error on unknown URI.
	rMissing := exec.Execute(context.Background(), "nex_artifact_read", map[string]any{
		"uri": "nectere://draft/drf-missing",
	})
	if !rMissing.IsError || !strings.Contains(firstText(rMissing), "not found") {
		t.Fatalf("expected resolver error, got %q", firstText(rMissing))
	}

	// Reject conflicting uri + task_name/digest arguments.
	rConflict := exec.Execute(context.Background(), "nex_artifact_read", map[string]any{
		"uri":       "nectere://draft/drf-112233445566",
		"task_name": "t1",
	})
	if !rConflict.IsError || !strings.Contains(firstText(rConflict), "cannot be combined") {
		t.Fatalf("expected conflicting args error, got %q", firstText(rConflict))
	}
}

func TestContextURI_ServerMCPBridgeAndExecScope(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(mgr.Close)

	hmacKey := "test-hmac-key-context-bridge-32b!!"
	sidecarTok := "test-sidecar-token-context-bridge-32b!!"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	mgr.SetExecAuthIssuer(iss)

	exec := &mcp.Executor{
		Swarms:   mgr,
		Token:    sidecarTok,
		HMACKey:  hmacKey,
		ExecAuth: iss,
	}
	srv := server.New(server.Config{
		DataDir:    dir,
		PluginRoot: t.TempDir(),
		Token:      sidecarTok,
		HMACKey:    hmacKey,
		Swarms:     mgr,
		MCP:        exec,
	})
	t.Cleanup(srv.Close)

	if exec.ContextResolver == nil {
		t.Fatalf("expected server.New to wire Executor.ContextResolver")
	}

	// Create Swarm A and Swarm B with reported artifacts and blackboard entries.
	snapA, err := mgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "Swarm Alpha",
		GoalPurpose:       "Test scoped context resolution A",
		CoordinatorConvID: "coord-a",
	})
	if err != nil {
		t.Fatalf("InitSwarm A: %v", err)
	}
	wA, err := mgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID:      snapA.SwarmID,
		CallerConvID: snapA.CoordinatorConvID,
		Name:         "wa",
		Role:         swarm.RoleWorker,
		Brief:        "worker A",
	})
	if err != nil {
		t.Fatalf("SpawnMember wA: %v", err)
	}
	_, err = mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID:      snapA.SwarmID,
		CallerConvID: snapA.CoordinatorConvID,
		Name:         "t_a",
		Purpose:      "Swarm A deliverable",
		ReadOnly:     true,
	})
	if err != nil {
		t.Fatalf("CreateTask A: %v", err)
	}
	_, err = mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      snapA.SwarmID,
		CallerConvID: wA.ConversationID,
		TaskName:     "t_a",
	})
	if err != nil {
		t.Fatalf("ClaimTask A: %v", err)
	}
	repA, err := mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID:      snapA.SwarmID,
		CallerConvID: wA.ConversationID,
		TaskName:     "t_a",
		Content:      "SWARM_A_SECRET_PAYLOAD_0123456789",
		Summary:      "done A",
	})
	if err != nil {
		t.Fatalf("ReportWork A: %v", err)
	}
	digA := repA.Artifacts["output"].Digest
	if digA == "" {
		t.Fatalf("expected non-empty output artifact digest for A, got %+v", repA.Artifacts)
	}

	snapB, err := mgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "Swarm Beta",
		GoalPurpose:       "Test scoped context resolution B",
		CoordinatorConvID: "coord-b",
	})
	if err != nil {
		t.Fatalf("InitSwarm B: %v", err)
	}
	wB, err := mgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID:      snapB.SwarmID,
		CallerConvID: snapB.CoordinatorConvID,
		Name:         "wb",
		Role:         swarm.RoleWorker,
		Brief:        "worker B",
	})
	if err != nil {
		t.Fatalf("SpawnMember wB: %v", err)
	}
	_, err = mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID:      snapB.SwarmID,
		CallerConvID: snapB.CoordinatorConvID,
		Name:         "t_b",
		Purpose:      "Swarm B deliverable",
		ReadOnly:     true,
	})
	if err != nil {
		t.Fatalf("CreateTask B: %v", err)
	}
	_, err = mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      snapB.SwarmID,
		CallerConvID: wB.ConversationID,
		TaskName:     "t_b",
	})
	if err != nil {
		t.Fatalf("ClaimTask B: %v", err)
	}
	repB, err := mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID:      snapB.SwarmID,
		CallerConvID: wB.ConversationID,
		TaskName:     "t_b",
		Content:      "SWARM_B_CONFIDENTIAL_PAYLOAD_987654",
		Summary:      "done B",
	})
	if err != nil {
		t.Fatalf("ReportWork B: %v", err)
	}
	digB := repB.Artifacts["output"].Digest
	if digB == "" {
		t.Fatalf("expected non-empty output artifact digest for B, got %+v", repB.Artifacts)
	}

	bbB, err := mgr.PutBlackboardEntry(context.Background(), swarm.PutBlackboardRequest{
		SwarmID:      snapB.SwarmID,
		CallerConvID: snapB.CoordinatorConvID,
		Kind:         "finding",
		Domain:       "sec",
		Title:        "Swarm B Private Note",
		Body:         "SWARM_B_BB_SECRET",
	})
	if err != nil {
		t.Fatalf("PutBlackboardEntry B: %v", err)
	}

	wsSession, err := mgr.WorkspaceJoin(swarm.WorkspaceJoinRequest{
		CallerConvID:  "coord-ws",
		Label:         "Test Repo Workspace",
		Goal:          "Workspace URI scope check",
		WorkspaceURIs: []string{"file://" + dir},
	})
	if err != nil {
		t.Fatalf("WorkspaceJoin: %v", err)
	}

	// Obtain real member-scoped exec token bound ONLY to Swarm A member wA.
	tokA, ok := mgr.LookupExecTokenByConv(wA.ConversationID)
	if !ok || tokA == "" {
		tokA, _, err = iss.Mint(execauth.MintRequest{
			SwarmID:        snapA.SwarmID,
			MemberName:     wA.Name,
			ConversationID: wA.ConversationID,
			Role:           swarm.RoleWorker,
			PublicID:       wA.PublicID,
			Generation:     wA.ExecTokenGeneration,
		})
		if err != nil {
			t.Fatalf("Mint tokA: %v", err)
		}
	}

	// HTTP POST /api/mcp/call helper.
	callMCPHTTP := func(authHeader string, extraHeader http.Header, args map[string]any) mcp.CallResult {
		t.Helper()
		rawBody, _ := json.Marshal(map[string]any{
			"name":      "nex_artifact_read",
			"arguments": args,
		})
		req := httptest.NewRequest(http.MethodPost, "/api/mcp/call", bytes.NewReader(rawBody))
		req.Header.Set("Content-Type", "application/json")
		if authHeader != "" {
			req.Header.Set("Authorization", authHeader)
		}
		for k, vals := range extraHeader {
			for _, v := range vals {
				req.Header.Add(k, v)
			}
		}
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST /api/mcp/call HTTP %d: %s", rec.Code, rec.Body.String())
		}
		var res mcp.CallResult
		if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
			t.Fatalf("decode CallResult: %v (body=%s)", err, rec.Body.String())
		}
		return res
	}

	// 1. Exec token for Swarm A is REFUSED for:
	//    - Swarm B context/blackboard/artifact/swarm URIs
	//    - Bare artifact digest existing only in Swarm B (via uri OR digest)
	//    - Host-wide kinds (workspace, worktree, peer, dag, run, agent, draft)
	//    - sidecar:// and http:// links without swarm=<Swarm A> (including ?swarm=<Swarm B> and bare)
	forbiddenForA := []struct {
		name string
		args map[string]any
	}{
		{"swarmB_context", map[string]any{"uri": "nectere://context/" + snapB.SwarmID + "/brief"}},
		{"swarmB_swarm", map[string]any{"uri": "nectere://swarm/" + snapB.SwarmID}},
		{"swarmB_blackboard", map[string]any{"uri": "nectere://blackboard/" + snapB.SwarmID + "/" + bbB.ID}},
		{"swarmB_artifact_slot", map[string]any{"uri": "nectere://artifact/" + snapB.SwarmID + "/t_b/output"}},
		{"swarmB_bare_digest_uri", map[string]any{"uri": "nectere://artifact/" + digB}},
		{"swarmB_bare_digest_in_digest_field", map[string]any{"digest": "nectere://artifact/" + digB}},
		{"host_workspace", map[string]any{"uri": "nectere://workspace/" + filepath.Base(wsSession.WSKey)}},
		{"host_worktree", map[string]any{"uri": "nectere://worktree/main"}},
		{"host_peer", map[string]any{"uri": "nectere://peer/p1"}},
		{"host_dag", map[string]any{"uri": "nectere://dag/sample"}},
		{"host_run", map[string]any{"uri": "nectere://run/r1"}},
		{"host_agent", map[string]any{"uri": "nectere://agent/worker"}},
		{"host_draft", map[string]any{"uri": "nectere://draft/drf-0123456789ab"}},
		{"sidecar_swarmB", map[string]any{"uri": "sidecar://nectere/dag_runner?swarm=" + snapB.SwarmID}},
		{"sidecar_unscoped", map[string]any{"uri": "sidecar://nectere/dag_runner"}},
		{"http_swarmB", map[string]any{"uri": "http://127.0.0.1:43210/?swarm=" + snapB.SwarmID}},
		{"http_unscoped", map[string]any{"uri": "http://127.0.0.1:43210/"}},
		{"legacy_digest_only_in_B", map[string]any{"digest": digB}},
	}
	for _, tc := range forbiddenForA {
		res := callMCPHTTP("Bearer "+tokA, nil, tc.args)
		if !res.IsError {
			t.Fatalf("exec token for swarm A unexpectedly read %s: text=%s", tc.name, firstText(res))
		}
		txt := firstText(res)
		if strings.Contains(txt, "SWARM_B_CONFIDENTIAL") || strings.Contains(txt, "SWARM_B_BB_SECRET") || strings.Contains(txt, "Workspace") {
			t.Fatalf("exec token leak on %s: %s", tc.name, txt)
		}
	}

	// 2. Exec token for Swarm A SUCCEEDS for Swarm A URIs (and bare digest belonging to Swarm A, sliced!).
	allowedForA := []struct {
		name string
		args map[string]any
		want string
	}{
		{"swarmA_context", map[string]any{"uri": "nectere://context/" + snapA.SwarmID + "/brief"}, "Swarm Alpha"},
		{"swarmA_task", map[string]any{"uri": "nectere://task/" + snapA.SwarmID + "/t_a"}, "Swarm A deliverable"},
		{"swarmA_sidecar", map[string]any{"uri": "sidecar://nectere/dag_runner?swarm=" + snapA.SwarmID}, "Swarm Alpha"},
		{"swarmA_http", map[string]any{"uri": "http://127.0.0.1:43210/?swarm=" + snapA.SwarmID}, "Swarm Alpha"},
		{"swarmA_bare_digest", map[string]any{"uri": "nectere://artifact/" + digA, "offset": 8, "max_bytes": 14}, "SECRET_PAYLOAD"},
		{"legacy_task_name_A", map[string]any{"task_name": "t_a"}, "SWARM_A_SECRET_PAYLOAD"},
		{"legacy_digest_A", map[string]any{"digest": digA[:16], "offset": 0, "max_bytes": 14}, "SWARM_A_SECRET"},
		{"legacy_batch_A", map[string]any{"task_names": []string{"t_a"}, "max_bytes": 14}, "SWARM_A_SECRET"},
	}
	for _, tc := range allowedForA {
		res := callMCPHTTP("Bearer "+tokA, nil, tc.args)
		if res.IsError {
			t.Fatalf("exec token for swarm A failed on %s: %s", tc.name, firstText(res))
		}
		if !strings.Contains(firstText(res), tc.want) {
			t.Fatalf("%s missing %q in %q", tc.name, tc.want, firstText(res))
		}
	}

	// 3. Local callers (X-Sidecar-Token, non-exec) KEEP full access to cross-swarm,
	//    workspace, and sidecar:// host overview URIs for context chips.
	sidecarHdr := http.Header{"X-Sidecar-Token": []string{sidecarTok}}
	localAllowed := []struct {
		name string
		uri  string
		want string
	}{
		{"local_swarmB_context", "nectere://context/" + snapB.SwarmID + "/brief", "Swarm Beta"},
		{"local_swarmB_blackboard", "nectere://blackboard/" + snapB.SwarmID + "/" + bbB.ID, "SWARM_B_BB_SECRET"},
		{"local_swarmB_bare_digest", "nectere://artifact/" + digB, "SWARM_B_CONFIDENTIAL_PAYLOAD"},
		{"local_workspace", "nectere://workspace/" + filepath.Base(wsSession.WSKey), "Workspace:"},
		{"local_sidecar_overview", "sidecar://nectere/dag_runner", "Nectere Sidecar Overview"},
	}
	for _, tc := range localAllowed {
		res := callMCPHTTP("", sidecarHdr, map[string]any{"uri": tc.uri})
		if res.IsError {
			t.Fatalf("local caller failed on %s (%s): %s", tc.name, tc.uri, firstText(res))
		}
		if !strings.Contains(firstText(res), tc.want) {
			t.Fatalf("local caller %s missing %q in %q", tc.name, tc.want, firstText(res))
		}
	}
}
