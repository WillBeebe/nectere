package mcp_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestCursorTicketStore_SingleUseReplayExpiryAltHashAndBoundedLRU(t *testing.T) {
	now := time.Date(2026, 12, 12, 16, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	store := mcp.NewCursorTicketStore(30*time.Second, 3, clock)

	// 1. Validation rejects invalid tickets fail-closed.
	validHash := mcp.CanonicalArgsSHA256(map[string]any{"text": "hello"})
	for _, bad := range []mcp.CursorPreToolTicket{
		{ConversationID: "", ToolName: "nex_board_post", ArgsSHA256: validHash},
		{ConversationID: "exec:swm-1:w1", ToolName: "nex_board_post", ArgsSHA256: validHash},
		{ConversationID: "comlink:peer-1", ToolName: "nex_board_post", ArgsSHA256: validHash},
		{ConversationID: "conv-1", ToolName: "", ArgsSHA256: validHash},
		{ConversationID: "conv-1", ToolName: "nex_board_post", ArgsSHA256: "not-a-sha256"},
		{ConversationID: "conv-1", ToolName: "nex_board_post", ArgsSHA256: validHash, AltArgsSHA256: "zzzz"},
	} {
		if err := store.Store(bad); err == nil {
			t.Fatalf("expected validation error for ticket %+v", bad)
		}
	}

	// 2. Tool name normalization + single-use consumption + replay rejection.
	if err := store.Store(mcp.CursorPreToolTicket{
		ConversationID:     "conv-cur-1",
		RootConversationID: "conv-root-1",
		ToolName:           "mcp__nectere__nex_board_post",
		ArgsSHA256:         strings.ToUpper(validHash),
	}); err != nil {
		t.Fatalf("Store: %v", err)
	}
	// Wrong tool name must miss without consuming the valid ticket.
	if _, ok := store.Consume("nex_work_report", validHash); ok {
		t.Fatal("wrong tool name unexpectedly matched ticket")
	}
	// Wrong args hash must miss without consuming the valid ticket.
	wrongHash := mcp.CanonicalArgsSHA256(map[string]any{"text": "tampered"})
	if _, ok := store.Consume("nex_board_post", wrongHash); ok {
		t.Fatal("wrong args hash unexpectedly matched ticket")
	}
	// Exact normalized tool + digest consumes once.
	id, ok := store.Consume("MCP:nex_board_post", validHash)
	if !ok || id.ConversationID != "conv-cur-1" || id.RootConversationID != "conv-root-1" {
		t.Fatalf("Consume valid ticket failed: ok=%t id=%+v", ok, id)
	}
	// Replay must fail closed.
	if _, ok := store.Consume("nex_board_post", validHash); ok {
		t.Fatal("replayed ticket unexpectedly succeeded")
	}

	// 3. AltArgsSHA256 aliases the same single-use entry: consuming alt invalidates primary (and vice versa).
	hPrimary := mcp.CanonicalArgsSHA256(map[string]any{"action": "claim", "paths": []string{"a.go"}})
	hAlt := mcp.CanonicalArgsSHA256(map[string]any{"action": "claim", "paths": []string{"a.go"}, "workspace_uris": []string{"file:///ws"}})
	if err := store.Store(mcp.CursorPreToolTicket{
		ConversationID: "conv-cur-alt",
		ToolName:       "nex_workspace",
		ArgsSHA256:     hPrimary,
		AltArgsSHA256:  hAlt,
		WorkspacePaths: []string{"/ws"},
	}); err != nil {
		t.Fatalf("Store alt: %v", err)
	}
	idAlt, ok := store.Consume("nex_workspace", hAlt)
	if !ok || idAlt.ConversationID != "conv-cur-alt" || len(idAlt.WorkspacePaths) != 1 || idAlt.WorkspacePaths[0] != "/ws" {
		t.Fatalf("Consume alt failed: ok=%t id=%+v", ok, idAlt)
	}
	if _, ok := store.Consume("nex_workspace", hPrimary); ok {
		t.Fatal("primary hash survived after alt hash consumption (double-use vulnerability)")
	}

	// 4. Exact 30s TTL expiry fails closed.
	hTTL := mcp.CanonicalArgsSHA256(map[string]any{"text": "ttl-test"})
	if err := store.Store(mcp.CursorPreToolTicket{
		ConversationID: "conv-ttl",
		ToolName:       "nex_board_post",
		ArgsSHA256:     hTTL,
	}); err != nil {
		t.Fatalf("Store ttl: %v", err)
	}
	advance(30 * time.Second)
	if _, ok := store.Consume("nex_board_post", hTTL); ok {
		t.Fatal("expired ticket at exact 30s boundary unexpectedly succeeded")
	}

	// 5. Bounded LRU eviction (maxEntries=3): inserting 4th evicts oldest + its alt hash.
	var hashes [4]string
	for i := 0; i < 4; i++ {
		hashes[i] = mcp.CanonicalArgsSHA256(map[string]any{"i": i})
		alt := ""
		if i == 0 {
			alt = mcp.CanonicalArgsSHA256(map[string]any{"i": i, "alt": true})
		}
		if err := store.Store(mcp.CursorPreToolTicket{
			ConversationID: fmt.Sprintf("conv-lru-%d", i),
			ToolName:       "nex_board_post",
			ArgsSHA256:     hashes[i],
			AltArgsSHA256:  alt,
		}); err != nil {
			t.Fatalf("Store lru %d: %v", i, err)
		}
	}
	if store.Len() != 3 {
		t.Fatalf("store.Len() = %d, want 3", store.Len())
	}
	if _, ok := store.Consume("nex_board_post", hashes[0]); ok {
		t.Fatal("oldest LRU entry was not evicted")
	}
	if _, ok := store.Consume("nex_board_post", mcp.CanonicalArgsSHA256(map[string]any{"i": 0, "alt": true})); ok {
		t.Fatal("oldest LRU entry alt hash was not evicted")
	}
	for i := 1; i < 4; i++ {
		if _, ok := store.Consume("nex_board_post", hashes[i]); !ok {
			t.Fatalf("expected entry %d to remain in LRU", i)
		}
	}

	// 6. Concurrent single-use race: 32 goroutines racing on 1 ticket -> exactly 1 winner.
	hRace := mcp.CanonicalArgsSHA256(map[string]any{"race": true})
	if err := store.Store(mcp.CursorPreToolTicket{
		ConversationID: "conv-race",
		ToolName:       "nex_board_post",
		ArgsSHA256:     hRace,
	}); err != nil {
		t.Fatalf("Store race: %v", err)
	}
	const racers = 32
	var wins atomic.Int32
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if id, ok := store.Consume("nex_board_post", hRace); ok && id.ConversationID == "conv-race" {
				wins.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("concurrent Consume wins = %d, want 1", wins.Load())
	}
}

func TestCanonicalArgsSHA256_MatchesHookContractAndStripsCallerFields(t *testing.T) {
	// Empty and nil maps hash identically to "{}".
	emptySum := sha256.Sum256([]byte("{}"))
	wantEmpty := hex.EncodeToString(emptySum[:])
	if got := mcp.CanonicalArgsSHA256(nil); got != wantEmpty {
		t.Fatalf("CanonicalArgsSHA256(nil) = %q, want %q", got, wantEmpty)
	}
	if got := mcp.CanonicalArgsSHA256(map[string]any{}); got != wantEmpty {
		t.Fatalf("CanonicalArgsSHA256({}) = %q, want %q", got, wantEmpty)
	}

	// Stripping all _caller_* keys (and nested Arguments._caller_*) produces identical digest.
	cleanArgs := map[string]any{
		"action": "claim",
		"paths":  []string{"internal/server/server.go"},
		"Arguments": map[string]any{
			"task_name": "t5",
		},
	}
	rawJSON, _ := json.Marshal(cleanArgs)
	sum := sha256.Sum256(rawJSON)
	want := hex.EncodeToString(sum[:])

	dirtyArgs := map[string]any{
		"paths":                         []any{"internal/server/server.go"},
		"action":                        "claim",
		activeconv.CallerConvField:      "spoof-conv",
		activeconv.CallerStepField:      99,
		activeconv.CallerSigField:       "forged-sig",
		activeconv.CallerRootConvField:  "spoof-root",
		activeconv.CallerExecTokenField: "nexexec1.spoof",
		"_caller_custom":                "strip-me",
		"Arguments": map[string]any{
			"task_name":                "t5",
			activeconv.CallerConvField: "nested-spoof",
		},
	}
	if got := mcp.CanonicalArgsSHA256(dirtyArgs); got != want {
		t.Fatalf("CanonicalArgsSHA256(dirtyArgs) = %q, want %q", got, want)
	}
}

func TestExecutor_CursorTicketAuth_FailClosedMatrix(t *testing.T) {
	now := time.Date(2026, 12, 12, 16, 30, 0, 0, time.UTC)
	var clockMu sync.Mutex
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	h := newMCPExtHarness(t, true, clock)
	h.Exec.CursorTickets = mcp.NewCursorTicketStore(30*time.Second, 64, clock)
	sidecarCtx := mcp.WithSidecarTokenAuth(context.Background())

	coordConv := "cursor-coord-conv-1"
	wsDir := t.TempDir()

	// 1. Valid ticket + WithSidecarTokenAuth initializes swarm and attaches workspace_uris from ticket.
	initArgs := map[string]any{
		"title":        "Cursor Ticket Swarm",
		"goal_purpose": "Verify single-use ticket auth",
	}
	if err := h.Exec.RegisterCursorTicket(mcp.CursorPreToolTicket{
		ConversationID:     coordConv,
		RootConversationID: "cursor-root-1",
		ToolName:           "MCP:nex_swarm_init",
		ArgsSHA256:         mcp.CanonicalArgsSHA256(initArgs),
		WorkspacePaths:     []string{wsDir},
	}); err != nil {
		t.Fatalf("RegisterCursorTicket init: %v", err)
	}
	initRes := h.Exec.Execute(sidecarCtx, "nex_swarm_init", initArgs)
	if initRes.IsError {
		t.Fatalf("ticket-authed nex_swarm_init failed: %s", firstText(initRes))
	}
	snap, ok := initRes.StructuredContent.(*swarm.SwarmSnapshot)
	if !ok || snap == nil || snap.CoordinatorConvID != coordConv {
		t.Fatalf("unexpected swarm snapshot: ok=%t snap=%+v", ok, snap)
	}
	if len(snap.WorkspaceURIs) != 1 || snap.WorkspaceURIs[0] != "file://"+wsDir {
		t.Fatalf("expected ticket workspace_uris [file://%s], got %v", wsDir, snap.WorkspaceURIs)
	}
	sid := snap.SwarmID

	// 2. Valid ticket authorizes nex_board_post once; replay fails closed.
	postArgs := map[string]any{"swarm_id": sid, "text": "hello via ticket"}
	if err := h.Exec.RegisterCursorTicket(mcp.CursorPreToolTicket{
		ConversationID: coordConv,
		ToolName:       "nex_board_post",
		ArgsSHA256:     mcp.CanonicalArgsSHA256(postArgs),
	}); err != nil {
		t.Fatalf("RegisterCursorTicket post: %v", err)
	}
	if res := h.Exec.Execute(sidecarCtx, "nex_board_post", postArgs); res.IsError {
		t.Fatalf("first ticket-authed nex_board_post failed: %s", firstText(res))
	}
	replayRes := h.Exec.Execute(sidecarCtx, "nex_board_post", postArgs)
	if !replayRes.IsError || !strings.Contains(strings.ToLower(firstText(replayRes)), "unverified caller identity") {
		t.Fatalf("replayed nex_board_post should fail closed, got: %+v", replayRes)
	}

	// 3. Expired ticket fails closed.
	expArgs := map[string]any{"swarm_id": sid, "text": "expired call"}
	if err := h.Exec.RegisterCursorTicket(mcp.CursorPreToolTicket{
		ConversationID: coordConv,
		ToolName:       "nex_board_post",
		ArgsSHA256:     mcp.CanonicalArgsSHA256(expArgs),
	}); err != nil {
		t.Fatalf("RegisterCursorTicket exp: %v", err)
	}
	advance(31 * time.Second)
	if res := h.Exec.Execute(sidecarCtx, "nex_board_post", expArgs); !res.IsError || !strings.Contains(strings.ToLower(firstText(res)), "unverified caller identity") {
		t.Fatalf("expired ticket should fail closed, got: %+v", res)
	}

	// 4. Non-X-Sidecar-Token call (plain context.Background()) MUST NOT consume ticket and MUST fail closed.
	guardArgs := map[string]any{"swarm_id": sid, "text": "guard-ctx"}
	if err := h.Exec.RegisterCursorTicket(mcp.CursorPreToolTicket{
		ConversationID: coordConv,
		ToolName:       "nex_board_post",
		ArgsSHA256:     mcp.CanonicalArgsSHA256(guardArgs),
	}); err != nil {
		t.Fatalf("RegisterCursorTicket guard: %v", err)
	}
	if res := h.Exec.Execute(context.Background(), "nex_board_post", guardArgs); !res.IsError || !strings.Contains(strings.ToLower(firstText(res)), "unverified caller identity") {
		t.Fatalf("call without X-Sidecar-Token context should fail closed, got: %+v", res)
	}
	// Ticket must still be intact because non-sidecar call must not have consumed it.
	if res := h.Exec.Execute(sidecarCtx, "nex_board_post", guardArgs); res.IsError {
		t.Fatalf("subsequent X-Sidecar-Token call should still consume untouched ticket: %s", firstText(res))
	}

	// 5. Forged _caller_sig or invalid _caller_exec_token MUST fail closed even when a valid ticket exists.
	forgedArgs := map[string]any{"swarm_id": sid, "text": "forged-sig-call"}
	if err := h.Exec.RegisterCursorTicket(mcp.CursorPreToolTicket{
		ConversationID: coordConv,
		ToolName:       "nex_board_post",
		ArgsSHA256:     mcp.CanonicalArgsSHA256(forgedArgs),
	}); err != nil {
		t.Fatalf("RegisterCursorTicket forged: %v", err)
	}
	forgedCall := mergeExtArgs(forgedArgs, map[string]any{
		mcp.CallerConvField: coordConv,
		mcp.CallerStepField: 1,
		mcp.CallerSigField:  "deadbeef",
	})
	if res := h.Exec.Execute(sidecarCtx, "nex_board_post", forgedCall); !res.IsError || !strings.Contains(strings.ToLower(firstText(res)), "caller identity verification failed") {
		t.Fatalf("forged _caller_sig must fail closed (never fall back to ticket), got: %+v", res)
	}
	badExecCall := mergeExtArgs(forgedArgs, map[string]any{
		activeconv.CallerExecTokenField: "nexexec1.invalid.token",
	})
	if res := h.Exec.Execute(sidecarCtx, "nex_board_post", badExecCall); !res.IsError || !strings.Contains(strings.ToLower(firstText(res)), "exec token verification failed") {
		t.Fatalf("invalid _caller_exec_token must fail closed (never fall back to ticket), got: %+v", res)
	}
	// Valid HMAC call with X-Sidecar-Token must succeed via HMAC and leave the ticket untouched.
	hmacCall := mergeExtArgs(forgedArgs, map[string]any{
		mcp.CallerConvField: coordConv,
		mcp.CallerStepField: 2,
		mcp.CallerSigField:  mcp.SignCaller(h.HMACKey, coordConv, 2, "nex_board_post"),
	})
	if res := h.Exec.Execute(sidecarCtx, "nex_board_post", hmacCall); res.IsError {
		t.Fatalf("valid HMAC call failed: %s", firstText(res))
	}
	// Ticket is still available for one single-use unsigned sidecar call.
	if res := h.Exec.Execute(sidecarCtx, "nex_board_post", forgedArgs); res.IsError {
		t.Fatalf("ticket should still be unconsumed after HMAC call: %s", firstText(res))
	}

	// 6. Mismatched args or tool fail closed.
	mismatchArgs := map[string]any{"swarm_id": sid, "text": "original-msg"}
	if err := h.Exec.RegisterCursorTicket(mcp.CursorPreToolTicket{
		ConversationID: coordConv,
		ToolName:       "nex_board_post",
		ArgsSHA256:     mcp.CanonicalArgsSHA256(mismatchArgs),
	}); err != nil {
		t.Fatalf("RegisterCursorTicket mismatch: %v", err)
	}
	if res := h.Exec.Execute(sidecarCtx, "nex_board_post", map[string]any{"swarm_id": sid, "text": "altered-msg"}); !res.IsError {
		t.Fatal("mismatched args should fail closed")
	}
	if res := h.Exec.Execute(sidecarCtx, "nex_task_create", mismatchArgs); !res.IsError {
		t.Fatal("mismatched tool should fail closed")
	}

	// 6b. Spoofed _caller_root_conv_id is stripped before hashing and never overrides ticket RootConversationID.
	wsJoinArgs := map[string]any{
		"action":         "join",
		"ws_key":         wsDir,
		"workspace_uris": []string{"file://" + wsDir},
	}
	if err := h.Exec.RegisterCursorTicket(mcp.CursorPreToolTicket{
		ConversationID:     coordConv,
		RootConversationID: "cursor-trusted-root",
		ToolName:           "nex_workspace",
		ArgsSHA256:         mcp.CanonicalArgsSHA256(wsJoinArgs),
	}); err != nil {
		t.Fatalf("RegisterCursorTicket ws join: %v", err)
	}
	spoofedWSJoin := mergeExtArgs(wsJoinArgs, map[string]any{
		activeconv.CallerRootConvField: "evil-spoofed-root",
	})
	if res := h.Exec.Execute(sidecarCtx, "nex_workspace", spoofedWSJoin); res.IsError {
		t.Fatalf("nex_workspace join with ticket + stripped spoofed _caller_root_conv_id failed: %s", firstText(res))
	}
	if rep, err := h.Mgr.WorkspaceStatus(context.Background(), swarm.WorkspaceStatusRequest{WSKey: wsDir}); err != nil {
		t.Fatalf("WorkspaceStatus: %v", err)
	} else {
		rawRep, _ := json.Marshal(rep)
		if strings.Contains(string(rawRep), "evil-spoofed-root") {
			t.Fatalf("spoofed _caller_root_conv_id leaked into workspace status: %s", rawRep)
		}
	}

	// 7. Concurrent Execute race on 1 ticket -> exactly 1 succeeds, rest fail closed.
	raceArgs := map[string]any{"swarm_id": sid, "text": "concurrent-ticket-post"}
	if err := h.Exec.RegisterCursorTicket(mcp.CursorPreToolTicket{
		ConversationID: coordConv,
		ToolName:       "nex_board_post",
		ArgsSHA256:     mcp.CanonicalArgsSHA256(raceArgs),
	}); err != nil {
		t.Fatalf("RegisterCursorTicket race: %v", err)
	}
	const workers = 16
	var okCnt, errCnt atomic.Int32
	gate := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-gate
			res := h.Exec.Execute(sidecarCtx, "nex_board_post", raceArgs)
			if res.IsError {
				errCnt.Add(1)
			} else {
				okCnt.Add(1)
			}
		}()
	}
	close(gate)
	wg.Wait()
	if okCnt.Load() != 1 || errCnt.Load() != workers-1 {
		t.Fatalf("concurrent Execute race: ok=%d err=%d, want ok=1 err=%d", okCnt.Load(), errCnt.Load(), workers-1)
	}
}

type hostKindPeerStub struct {
	mu           sync.Mutex
	status       swarm.FederationStatusSnapshot
	peers        []swarm.FederationPeerInfo
	lastQ        swarm.FederationPeerQuery
	spawnedPeers map[string]string
}

func (s *hostKindPeerStub) RegisterRemoteMember(_ context.Context, _ string, mem *swarm.MemberRecord) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.spawnedPeers == nil {
		s.spawnedPeers = make(map[string]string)
	}
	s.spawnedPeers[mem.Name] = mem.ComlinkPeer
	return "call-" + mem.Name, nil
}
func (s *hostKindPeerStub) DispatchRemoteTask(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, []string) error {
	return nil
}
func (s *hostKindPeerStub) DispatchRemoteReview(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, string, []byte) error {
	return nil
}
func (s *hostKindPeerStub) CloseRemoteMember(context.Context, string, *swarm.MemberRecord) error {
	return nil
}
func (s *hostKindPeerStub) FederationStatus() swarm.FederationStatusSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}
func (s *hostKindPeerStub) ListFederationPeersForSwarm(_ context.Context, req swarm.FederationPeerQuery) ([]swarm.FederationPeerInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastQ = req
	out := make([]swarm.FederationPeerInfo, 0, len(s.peers))
	for _, p := range s.peers {
		if req.RequireOnline && !p.Online {
			continue
		}
		if req.MinFreeSlots > 0 && p.FreeSlots < req.MinFreeSlots {
			continue
		}
		cp := p
		if req.RequiredHostKind != "" {
			matched := false
			for _, hk := range cp.HostKinds {
				if strings.EqualFold(hk, req.RequiredHostKind) {
					matched = true
					break
				}
			}
			if !matched {
				cp.Eligible = false
				cp.IneligibleReason = "host_kind_mismatch"
			}
		}
		out = append(out, cp)
	}
	return out, nil
}

type driverMetaLSStub struct {
	lsclient.API
	meta harness.Meta
}

func (d driverMetaLSStub) DriverMeta() harness.Meta { return d.meta }

func TestMCPHostKindSchemas_WorkerSpawnAndFederationPeers(t *testing.T) {
	assertExtToolProps(t, "nex_federation_peers", "preferred_host_kind", "required_host_kind")
	spawnDef := assertExtToolProps(t, "nex_worker_spawn", "preferred_host_kind", "required_host_kind", "members", "pools")
	spawnProps := spawnDef.InputSchema["properties"].(map[string]any)
	for _, container := range []string{"members", "pools"} {
		arr, ok := spawnProps[container].(map[string]any)
		if !ok {
			t.Fatalf("nex_worker_spawn.%s schema missing", container)
		}
		items, ok := arr["items"].(map[string]any)
		if !ok {
			t.Fatalf("nex_worker_spawn.%s.items schema missing", container)
		}
		items = mcp.ResolveSchemaNode(spawnDef.InputSchema, items)
		props, ok := items["properties"].(map[string]any)
		if !ok {
			t.Fatalf("nex_worker_spawn.%s.items.properties schema missing", container)
		}
		for _, field := range []string{"preferred_host_kind", "required_host_kind"} {
			prop, ok := props[field].(map[string]any)
			if !ok || prop["type"] != "string" {
				t.Fatalf("nex_worker_spawn.%s.items.properties.%s = %#v, want string", container, field, props[field])
			}
		}
	}
}

func TestExecutor_HostKindRouting_FederationPeersAndWorkerSpawn(t *testing.T) {
	h := newMCPExtHarness(t, true, nil)
	h.Exec.AllowUnverified = true
	stub := &hostKindPeerStub{
		status: swarm.FederationStatusSnapshot{Configured: true, SelfNumber: "self-0001"},
		peers: []swarm.FederationPeerInfo{
			{
				PeerNumber:  "peer-claude-1111",
				PeerShortID: "peer-claude",
				HostLabel:   "claude-box",
				State:       "online",
				Online:      true,
				Eligible:    true,
				FreeSlots:   4,
				HostKinds:   []string{"claude"},
			},
			{
				PeerNumber:  "peer-cursor-2222",
				PeerShortID: "peer-cursor",
				HostLabel:   "cursor-box",
				State:       "online",
				Online:      true,
				Eligible:    true,
				FreeSlots:   2,
				HostKinds:   []string{"cursor"},
			},
			{
				PeerNumber:  "peer-opencode-offline",
				PeerShortID: "peer-oc-off",
				HostLabel:   "oc-off",
				State:       "offline",
				Online:      false,
				Eligible:    false,
				FreeSlots:   2,
				HostKinds:   []string{"opencode"},
			},
		},
	}
	h.Mgr.SetFederationDispatcher(stub)

	// 1. nex_federation_peers forwards trimmed lowercased preferred_host_kind & required_host_kind.
	peersRes := h.Exec.Execute(context.Background(), "nex_federation_peers", map[string]any{
		"preferred_host_kind": "  Claude  ",
		"required_host_kind":  "  CURSOR ",
	})
	if peersRes.IsError {
		t.Fatalf("nex_federation_peers failed: %s", firstText(peersRes))
	}
	stub.mu.Lock()
	gotQ := stub.lastQ
	stub.mu.Unlock()
	if gotQ.PreferredHostKind != "claude" || gotQ.RequiredHostKind != "cursor" {
		t.Fatalf("FederationPeerQuery host kinds = (pref=%q, req=%q), want (claude, cursor)", gotQ.PreferredHostKind, gotQ.RequiredHostKind)
	}

	// Initialize swarm for spawn tests.
	const coordConv = "coord-hostkind-1"
	initRes := h.Exec.Execute(context.Background(), "nex_swarm_init", map[string]any{
		"caller_conv_id": coordConv,
		"title":          "HostKind Routing Swarm",
		"goal_purpose":   "Test host kind routing in nex_worker_spawn",
	})
	if initRes.IsError {
		t.Fatalf("nex_swarm_init failed: %s", firstText(initRes))
	}
	sid := initRes.StructuredContent.(*swarm.SwarmSnapshot).SwarmID

	// 2. Top-level single spawn with required_host_kind="cursor" selects peer-cursor-2222.
	res := h.Exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id":     coordConv,
		"swarm_id":           sid,
		"name":               "w-cur-top",
		"brief":              "run on cursor",
		"required_host_kind": "  Cursor ",
		"start_parked":       true,
	})
	if res.IsError {
		t.Fatalf("single spawn required_host_kind=cursor failed: %s", firstText(res))
	}
	mem := res.StructuredContent.(*swarm.MemberRecord)
	if mem.Transport != swarm.TransportComlink || mem.ComlinkPeer != "peer-cursor-2222" {
		t.Fatalf("w-cur-top got transport=%q peer=%q, want comlink/peer-cursor-2222", mem.Transport, mem.ComlinkPeer)
	}

	// 3. Explicit comlink_peer with matching required_host_kind succeeds; mismatched or offline fails closed.
	res = h.Exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id":     coordConv,
		"swarm_id":           sid,
		"name":               "w-claude-exp",
		"brief":              "explicit peer match",
		"transport":          "comlink",
		"comlink_peer":       "peer-claude-1111",
		"required_host_kind": "claude",
		"start_parked":       true,
	})
	if res.IsError {
		t.Fatalf("explicit matching comlink_peer failed: %s", firstText(res))
	}
	if badExp := h.Exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id":     coordConv,
		"swarm_id":           sid,
		"name":               "w-bad-exp",
		"brief":              "explicit peer mismatch",
		"transport":          "comlink",
		"comlink_peer":       "peer-claude-1111",
		"required_host_kind": "cursor",
		"start_parked":       true,
	}); !badExp.IsError {
		t.Fatalf("expected fail-closed when explicit comlink_peer lacks required_host_kind")
	}
	if offExp := h.Exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id":     coordConv,
		"swarm_id":           sid,
		"name":               "w-off-exp",
		"brief":              "offline explicit peer",
		"transport":          "comlink",
		"comlink_peer":       "peer-opencode-offline",
		"required_host_kind": "opencode",
		"start_parked":       true,
	}); !offExp.IsError {
		t.Fatalf("expected fail-closed for offline explicit comlink_peer")
	}

	// 4. Missing required_host_kind fails closed; transport=local + required_host_kind fails closed.
	if missing := h.Exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id":     coordConv,
		"swarm_id":           sid,
		"name":               "w-missing-hk",
		"brief":              "no matching host kind",
		"required_host_kind": "opencode",
		"start_parked":       true,
	}); !missing.IsError {
		t.Fatalf("expected fail-closed when no eligible peer matches required_host_kind=opencode")
	}
	if localConflict := h.Exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id":     coordConv,
		"swarm_id":           sid,
		"name":               "w-local-conflict",
		"brief":              "local conflict",
		"transport":          "local",
		"required_host_kind": "cursor",
		"start_parked":       true,
	}); !localConflict.IsError {
		t.Fatalf("expected fail-closed when transport=local with required_host_kind")
	}

	// 5. Soft preferred_host_kind selects matching peer when present, and falls back softly when absent.
	prefHit := h.Exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id":      coordConv,
		"swarm_id":            sid,
		"name":                "w-pref-hit",
		"brief":               "prefer cursor",
		"preferred_host_kind": "cursor",
		"start_parked":        true,
	})
	if prefHit.IsError {
		t.Fatalf("preferred_host_kind=cursor failed: %s", firstText(prefHit))
	}
	if m := prefHit.StructuredContent.(*swarm.MemberRecord); m.ComlinkPeer != "peer-cursor-2222" {
		t.Fatalf("w-pref-hit got peer=%q, want peer-cursor-2222", m.ComlinkPeer)
	}
	prefMiss := h.Exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id":      coordConv,
		"swarm_id":            sid,
		"name":                "w-pref-miss",
		"brief":               "soft miss falls back",
		"transport":           "local",
		"preferred_host_kind": "nonexistent-host",
		"start_parked":        true,
	})
	if prefMiss.IsError {
		t.Fatalf("soft preferred_host_kind miss should not fail: %s", firstText(prefMiss))
	}
	if m := prefMiss.StructuredContent.(*swarm.MemberRecord); m.Transport != swarm.TransportLocal {
		t.Fatalf("w-pref-miss transport=%q, want local", m.Transport)
	}

	// 6. members[] per-item required_host_kind & preferred_host_kind + fail-closed.
	memRes := h.Exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id": coordConv,
		"swarm_id":       sid,
		"members": []map[string]any{
			{"name": "m-claude", "brief": "claude member", "required_host_kind": "claude", "start_parked": true},
			{"name": "m-cursor", "brief": "cursor member", "preferred_host_kind": "cursor", "start_parked": true},
		},
	})
	if memRes.IsError {
		t.Fatalf("members[] host_kind spawn failed: %s", firstText(memRes))
	}
	snapNow, _ := h.Mgr.GetSwarm(sid)
	if snapNow.Members["m-claude"].ComlinkPeer != "peer-claude-1111" {
		t.Fatalf("m-claude peer=%q, want peer-claude-1111", snapNow.Members["m-claude"].ComlinkPeer)
	}
	if snapNow.Members["m-cursor"].ComlinkPeer != "peer-cursor-2222" {
		t.Fatalf("m-cursor peer=%q, want peer-cursor-2222", snapNow.Members["m-cursor"].ComlinkPeer)
	}
	if badMem := h.Exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id": coordConv,
		"swarm_id":       sid,
		"members": []map[string]any{
			{"name": "m-fail", "brief": "missing kind", "required_host_kind": "opencode", "start_parked": true},
		},
	}); !badMem.IsError {
		t.Fatalf("expected members[] fail-closed on missing required_host_kind")
	}

	// 7. pools[] per-pool required_host_kind & preferred_host_kind + fail-closed.
	poolRes := h.Exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id": coordConv,
		"swarm_id":       sid,
		"pools": []map[string]any{
			{"name": "p-cur", "n": 1, "brief": "cursor pool", "required_host_kind": "cursor", "start_parked": true},
			{"name": "p-cla", "n": 1, "brief": "claude pool", "preferred_host_kind": "claude", "start_parked": true},
		},
	})
	if poolRes.IsError {
		t.Fatalf("pools[] host_kind spawn failed: %s", firstText(poolRes))
	}
	snapNow, _ = h.Mgr.GetSwarm(sid)
	if snapNow.Members["p-cur"].ComlinkPeer != "peer-cursor-2222" {
		t.Fatalf("p-cur peer=%q, want peer-cursor-2222", snapNow.Members["p-cur"].ComlinkPeer)
	}
	if snapNow.Members["p-cla"].ComlinkPeer != "peer-claude-1111" {
		t.Fatalf("p-cla peer=%q, want peer-claude-1111", snapNow.Members["p-cla"].ComlinkPeer)
	}
	if badPool := h.Exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id": coordConv,
		"swarm_id":       sid,
		"pools": []map[string]any{
			{"name": "p-fail", "n": 1, "brief": "fail pool", "transport": "local", "required_host_kind": "cursor", "start_parked": true},
		},
	}); !badPool.IsError {
		t.Fatalf("expected pools[] fail-closed on transport=local + required_host_kind")
	}
}

func TestExecutor_TokenlessDashboardURLMeta(t *testing.T) {
	h := newMCPExtHarness(t, true, nil)
	h.Exec.AllowUnverified = true
	h.Exec.Host = "cursor"
	// Even if DashboardBaseURL accidentally contains a query/token, it MUST be stripped.
	h.Exec.DashboardBaseURL = "http://127.0.0.1:18080/?token=must-never-leak#frag"

	sidecarCtx := mcp.WithSidecarTokenAuth(context.Background())
	coordConv := "dash-url-coord-1"

	// 1. nex_swarm_init on non-Antigravity sidecar-token call gets tokenless /?swarm=<id>.
	initRes := h.Exec.Execute(sidecarCtx, "nex_swarm_init", map[string]any{
		"caller_conv_id": coordConv,
		"title":          "Dashboard Meta Swarm",
		"goal_purpose":   "Verify tokenless dashboard_url metadata",
	})
	if initRes.IsError {
		t.Fatalf("nex_swarm_init failed: %s", firstText(initRes))
	}
	sid := initRes.StructuredContent.(*swarm.SwarmSnapshot).SwarmID
	wantInitURL := "http://127.0.0.1:18080/?swarm=" + url.QueryEscape(sid)
	if got, _ := initRes.Meta["dashboard_url"].(string); got != wantInitURL {
		t.Fatalf("nex_swarm_init _meta.dashboard_url = %q, want %q", got, wantInitURL)
	}
	if strings.Contains(initRes.Meta["dashboard_url"].(string), "token=") {
		t.Fatalf("dashboard_url leaked token: %q", initRes.Meta["dashboard_url"])
	}

	// 2. nex_proof_export gets tokenless /?swarm=<id>&subtab=proofs.
	proofRes := h.Exec.Execute(sidecarCtx, "nex_proof_export", map[string]any{
		"caller_conv_id": coordConv,
		"swarm_id":       sid,
	})
	if proofRes.IsError {
		t.Fatalf("nex_proof_export failed: %s", firstText(proofRes))
	}
	wantProofURL := "http://127.0.0.1:18080/?swarm=" + url.QueryEscape(sid) + "&subtab=proofs"
	if got, _ := proofRes.Meta["dashboard_url"].(string); got != wantProofURL {
		t.Fatalf("nex_proof_export _meta.dashboard_url = %q, want %q", got, wantProofURL)
	}

	// 3. nex_federation_peers gets tokenless /.
	peersRes := h.Exec.Execute(sidecarCtx, "nex_federation_peers", map[string]any{})
	if peersRes.IsError {
		t.Fatalf("nex_federation_peers failed: %s", firstText(peersRes))
	}
	if got, _ := peersRes.Meta["dashboard_url"].(string); got != "http://127.0.0.1:18080/" {
		t.Fatalf("nex_federation_peers _meta.dashboard_url = %q, want %q", got, "http://127.0.0.1:18080/")
	}

	// 4. nex_swarm_status MUST NEVER attach _meta.dashboard_url.
	statusRes := h.Exec.Execute(sidecarCtx, "nex_swarm_status", map[string]any{
		"caller_conv_id": coordConv,
		"swarm_id":       sid,
	})
	if statusRes.IsError {
		t.Fatalf("nex_swarm_status failed: %s", firstText(statusRes))
	}
	if _, has := statusRes.Meta["dashboard_url"]; has {
		t.Fatalf("nex_swarm_status must never attach _meta.dashboard_url, got %v", statusRes.Meta["dashboard_url"])
	}

	// 5. Non-sidecar-token call (plain context.Background()) MUST omit _meta.dashboard_url.
	plainPeers := h.Exec.Execute(context.Background(), "nex_federation_peers", map[string]any{})
	if _, has := plainPeers.Meta["dashboard_url"]; has {
		t.Fatalf("non-sidecar call must omit _meta.dashboard_url, got %v", plainPeers.Meta["dashboard_url"])
	}

	// 6. Exec-token call MUST NEVER attach _meta.dashboard_url even with WithSidecarTokenAuth.
	if _, err := h.Mgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "w-exec-dash",
		Role:         swarm.RoleWorker,
		Transport:    swarm.TransportLocal,
		Brief:        "exec dash test",
		StartParked:  true,
	}); err != nil {
		t.Fatalf("SpawnMember: %v", err)
	}
	curSnap, _ := h.Mgr.GetSwarm(sid)
	mem := curSnap.Members["w-exec-dash"]
	execTok, _, err := h.Iss.Mint(execauth.MintRequest{
		SwarmID:        sid,
		MemberName:     mem.Name,
		Role:           mem.Role,
		PublicID:       mem.PublicID,
		ConversationID: mem.ConversationID,
		TTL:            time.Minute,
	})
	if err != nil {
		t.Fatalf("Mint exec token: %v", err)
	}
	execPeers := h.Exec.Execute(sidecarCtx, "nex_federation_peers", map[string]any{
		activeconv.CallerExecTokenField: execTok,
	})
	if execPeers.IsError {
		t.Fatalf("exec-token nex_federation_peers failed: %s", firstText(execPeers))
	}
	if _, has := execPeers.Meta["dashboard_url"]; has {
		t.Fatalf("exec-token call must never attach _meta.dashboard_url, got %v", execPeers.Meta["dashboard_url"])
	}

	// 7. Antigravity host (via Host field OR LS.DriverMeta().Name fallback) MUST omit _meta.dashboard_url.
	for _, agyHost := range []string{"antigravity", harness.HostAntigravity} {
		h.Exec.Host = agyHost
		agyRes := h.Exec.Execute(sidecarCtx, "nex_federation_peers", map[string]any{})
		if _, has := agyRes.Meta["dashboard_url"]; has {
			t.Fatalf("Antigravity host=%q must omit _meta.dashboard_url, got %v", agyHost, agyRes.Meta["dashboard_url"])
		}
	}
	h.Exec.Host = ""
	origLS := h.Exec.LS
	h.Exec.LS = driverMetaLSStub{API: origLS, meta: harness.Meta{Name: harness.HostAntigravity}}
	agyFallback := h.Exec.Execute(sidecarCtx, "nex_federation_peers", map[string]any{})
	if _, has := agyFallback.Meta["dashboard_url"]; has {
		t.Fatalf("Antigravity DriverMeta fallback must omit _meta.dashboard_url, got %v", agyFallback.Meta["dashboard_url"])
	}

	// Non-Antigravity DriverMeta fallback (e.g. claude) attaches tokenless dashboard_url.
	h.Exec.LS = driverMetaLSStub{API: origLS, meta: harness.Meta{Name: harness.HostClaude}}
	claudeFallback := h.Exec.Execute(sidecarCtx, "nex_federation_peers", map[string]any{})
	if got, _ := claudeFallback.Meta["dashboard_url"].(string); got != "http://127.0.0.1:18080/" {
		t.Fatalf("claude DriverMeta fallback _meta.dashboard_url = %q, want http://127.0.0.1:18080/", got)
	}

	// 8. Empty DashboardBaseURL omits _meta.dashboard_url.
	h.Exec.DashboardBaseURL = ""
	emptyBase := h.Exec.Execute(sidecarCtx, "nex_federation_peers", map[string]any{})
	if _, has := emptyBase.Meta["dashboard_url"]; has {
		t.Fatalf("empty DashboardBaseURL must omit _meta.dashboard_url, got %v", emptyBase.Meta["dashboard_url"])
	}
}
