package comlinkbridge

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

// e2ePacketTransport bridges MeshPacketTransport directly onto Comlink duplex
// circuits using OpPacket* JSON envelopes transported via Client.Say and
// received via PeerSessions.SetPacketRouter.
type e2ePacketTransport struct {
	selfPeer   string
	peers      []string
	fed        *FederationBridge
	sentFrames atomic.Int64

	mu      sync.Mutex
	nextSub int
	subs    map[int]func(context.Context, MeshPacketDelivery)
}

func newE2EPacketTransport(selfPeer string, fed *FederationBridge, peers ...string) *e2ePacketTransport {
	return &e2ePacketTransport{
		selfPeer: selfPeer,
		peers:    slices.Clone(peers),
		fed:      fed,
		subs:     make(map[int]func(context.Context, MeshPacketDelivery)),
	}
}

func (tr *e2ePacketTransport) LocalPeerID() string { return tr.selfPeer }

func (tr *e2ePacketTransport) Peers() []string { return slices.Clone(tr.peers) }

func (tr *e2ePacketTransport) Send(ctx context.Context, peerID string, _ int, frame MeshPacketFrame) error {
	if tr == nil || tr.fed == nil || tr.fed.PeerSessions == nil {
		return errors.New("comlinkbridge: packet transport unavailable")
	}
	peerNum, _, err := tr.fed.ensureRemoteControlCircuit(ctx, peerID)
	if err != nil {
		return err
	}
	info, ok := tr.fed.CircuitInfo(peerNum)
	if !ok || info.CallID == "" {
		return fmt.Errorf("comlinkbridge: no active circuit call for peer %q", peerID)
	}
	raw, err := MarshalPacketEnvelope(frame.Envelope)
	if err != nil {
		return err
	}
	tr.fed.mu.Lock()
	cl := tr.fed.client
	tr.fed.mu.Unlock()
	if cl == nil {
		return errors.New("comlinkbridge: nil Comlink client")
	}
	tr.sentFrames.Add(1)
	return cl.Say(ctx, info.CallID, string(raw))
}

func (tr *e2ePacketTransport) Subscribe(handler func(context.Context, MeshPacketDelivery)) func() {
	tr.mu.Lock()
	tr.nextSub++
	id := tr.nextSub
	if handler != nil {
		tr.subs[id] = handler
	}
	tr.mu.Unlock()
	return func() {
		tr.mu.Lock()
		delete(tr.subs, id)
		tr.mu.Unlock()
	}
}

func makeE2EComlinkPacketNode(t *testing.T, tr *e2ePacketTransport, signingPriv ed25519.PrivateKey) *PacketSwarm {
	t.Helper()
	cache, err := NewPacketCache(PacketCacheConfig{
		DisableDiskSpill: true,
		EnforceSwarmACL:  false,
	})
	must(t, err)
	t.Cleanup(func() { _ = cache.Close() })

	sw, err := NewPacketSwarm(PacketSwarmConfig{
		NodeID:     tr.LocalPeerID(),
		Transport:  tr,
		Cache:      cache,
		SigningKey: signingPriv,
		RouterConfig: PacketRouterConfig{
			RequirePinnedAuthor: false,
		},
		SchedulerConfig: PacketSchedulerConfig{
			LanesPerPeer: 4,
			InitialRTT:   10 * time.Millisecond,
			MinRTO:       25 * time.Millisecond,
			InitialCwnd:  4.0,
			MaxCwnd:      16.0,
			BaseBackoff:  10 * time.Millisecond,
		},
		SeedHoldoff:        35 * time.Millisecond,
		HaveDiscoveryGrace: 10 * time.Millisecond,
	})
	must(t, err)
	t.Cleanup(func() { _ = sw.Close() })
	return sw
}

type e2eHubDecisionTransport struct {
	mu    sync.Mutex
	calls []decisions.CreateDecisionRequest
}

func (tr *e2eHubDecisionTransport) Name() string { return "e2e_hub_mock_decisions" }

func (tr *e2eHubDecisionTransport) CreateDecision(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
	tr.mu.Lock()
	tr.calls = append(tr.calls, req)
	tr.mu.Unlock()

	answers := make(map[string]decisions.Answer, len(req.Questions))
	for qid, q := range req.Questions {
		switch {
		case q.Choice != nil:
			choice := "standard"
			if _, ok := q.Choice.Criteria["complex"]; ok {
				choice = "complex"
			} else if len(q.Choice.OrderedIDs) > 0 {
				choice = q.Choice.OrderedIDs[0]
			} else {
				for cid := range q.Choice.Criteria {
					choice = cid
					break
				}
			}
			answers[qid] = decisions.Answer{
				Choice:     &decisions.ChoiceAnswer{Choice: choice},
				Confidence: 0.93,
			}
		case q.Noul != nil:
			answers[qid] = decisions.Answer{
				Noul: &decisions.NoulAnswer{
					Value:            true,
					Noul:             0.90,
					TrueProbability:  0.90,
					FalseProbability: 0.10,
				},
				Confidence: 0.90,
			}
		default:
			answers[qid] = decisions.Answer{
				Score:      &decisions.ScoreAnswer{Score: 0.9},
				Confidence: 0.9,
			}
		}
	}
	return decisions.CreateDecisionResponse{Answers: answers}, nil
}

func newE2ESwarmRPCHandler(swarmMgr *swarm.Manager, mcpExec *mcp.Executor) SwarmRPCHandler {
	var stepSeq atomic.Int64
	return func(ctx context.Context, _ InboundMessageContext, req swarm.RemoteSwarmRPCRequest) (swarm.RemoteSwarmRPCResult, error) {
		args := make(map[string]any)
		if len(req.Params) > 0 {
			if err := json.Unmarshal(req.Params, &args); err != nil {
				return swarm.RemoteSwarmRPCResult{}, fmt.Errorf("decode swarm RPC params: %w", err)
			}
		}
		for k := range args {
			if strings.HasPrefix(k, "_caller_") {
				delete(args, k)
			}
		}
		if sid := strings.TrimSpace(req.SwarmID); sid != "" {
			args["swarm_id"] = sid
		}

		convID := strings.TrimSpace(req.ConvID)
		normMember := normalizeRCMemberName(req.MemberName)
		if swarmMgr != nil && strings.TrimSpace(req.SwarmID) != "" {
			if snap, ok := swarmMgr.GetSwarmReadOnly(req.SwarmID); ok && snap != nil {
				resolved := false
				if normMember != "" {
					for _, m := range snap.Members {
						if m == nil {
							continue
						}
						if normalizeRCMemberName(m.Name) == normMember && strings.TrimSpace(m.ConversationID) != "" {
							convID = strings.TrimSpace(m.ConversationID)
							resolved = true
							break
						}
					}
				}
				if !resolved && (normMember == "" || normMember == swarm.RoleCoordinator) && strings.TrimSpace(snap.CoordinatorConvID) != "" {
					convID = strings.TrimSpace(snap.CoordinatorConvID)
				}
			}
		}

		step := int(stepSeq.Add(1))
		args[mcp.CallerConvField] = convID
		args[mcp.CallerStepField] = step
		args[mcp.CallerSigField] = mcp.SignCaller(mcpExec.HMACKey, convID, step, req.Method)

		res := mcpExec.Execute(ctx, req.Method, args)
		raw, err := json.Marshal(res)
		if err != nil {
			return swarm.RemoteSwarmRPCResult{}, err
		}
		if res.IsError {
			errMsg := "MCP RPC error"
			if len(res.Content) > 0 && strings.TrimSpace(res.Content[0].Text) != "" {
				errMsg = strings.TrimSpace(res.Content[0].Text)
			}
			return swarm.RemoteSwarmRPCResult{
				SwarmID: req.SwarmID,
				Method:  req.Method,
				OK:      false,
				Result:  raw,
				Error:   errMsg,
			}, nil
		}
		return swarm.RemoteSwarmRPCResult{
			SwarmID: req.SwarmID,
			Method:  req.Method,
			OK:      true,
			Result:  raw,
		}, nil
	}
}

func e2eCallMCP(t *testing.T, ctx context.Context, exec *mcp.Executor, stepCounter *atomic.Int64, convID, tool string, args map[string]any) mcp.CallResult {
	t.Helper()
	cp := make(map[string]any, len(args)+3)
	for k, v := range args {
		cp[k] = v
	}
	step := int(stepCounter.Add(1))
	cp[mcp.CallerConvField] = convID
	cp[mcp.CallerStepField] = step
	cp[mcp.CallerSigField] = mcp.SignCaller(exec.HMACKey, convID, step, tool)
	return exec.Execute(ctx, tool, cp)
}

func e2eMustCallMCP(t *testing.T, ctx context.Context, exec *mcp.Executor, stepCounter *atomic.Int64, convID, tool string, args map[string]any) mcp.CallResult {
	t.Helper()
	res := e2eCallMCP(t, ctx, exec, stepCounter, convID, tool, args)
	if res.IsError {
		t.Fatalf("%s(conv=%s) failed: %+v", tool, convID, res)
	}
	return res
}

// TestComposableMeshE2E_ThreeDaemonsFullLifecycle exercises the complete 3-daemon
// Composable Cross-Host Mesh lifecycle across Codex, Antigravity Hub, and Cursor
// using in-process Comlink duplex circuits, live PacketSwarm OpPacket* transport,
// fail-closed allowlists, 3-family SoD enforcement, deferred cross-host routing,
// Decisions API federation, MCP OpSwarmRPC, and autonomous OpMemberWake with
// Hub-attached SessionToken.
func TestComposableMeshE2E_ThreeDaemonsFullLifecycle(t *testing.T) {
	isolateComlinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	t.Setenv(swarm.EnvStoreBackend, swarm.StoreBackendLocal)

	idCodex, pubCodex := mustID(t)
	idHub, pubHub := mustID(t)
	idCursor, pubCursor := mustID(t)
	_, pubRogue := mustID(t)

	codexPeer := testPeerNum("cdxe2e", "1")
	hubPeer := testPeerNum("agye2e", "2")
	cursorPeer := testPeerNum("crse2e", "3")
	roguePeer := testPeerNum("rge2e9", "9")

	codexModels := []lsclient.ModelInfo{
		{Label: "OpenAI GPT 5.4", ModelEnum: "openai:gpt-5.4", QuotaKnown: true, QuotaPct: 90, IsDefault: true},
	}
	hubModels := []lsclient.ModelInfo{
		{Label: "Gemini Pro", ModelEnum: "MODEL_GEMINI_PRO", QuotaKnown: true, QuotaPct: 90, IsDefault: true},
		{Label: "Gemini Flash Lite", ModelEnum: "MODEL_GEMINI_FLASH_LITE", QuotaKnown: true, QuotaPct: 95},
	}
	cursorModels := []lsclient.ModelInfo{
		{Label: "Anthropic Claude 4.6 Sonnet", ModelEnum: "anthropic:claude-4.6-sonnet", QuotaKnown: true, QuotaPct: 90, IsDefault: true},
	}

	lsCodex := newInboundHostFakeLS(harness.HostCodex, codexModels, func(q string) (lsclient.ResolvedModel, error) {
		return lsclient.ResolvedModel{Enum: "openai:gpt-5.4", Label: "OpenAI GPT 5.4"}, nil
	})
	lsHub := newInboundHostFakeLS(harness.HostAntigravity, hubModels, func(q string) (lsclient.ResolvedModel, error) {
		switch {
		case strings.Contains(strings.ToUpper(q), "FLASH"):
			return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_FLASH_LITE", Label: "Gemini Flash Lite"}, nil
		default:
			return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO", Label: "Gemini Pro"}, nil
		}
	})
	lsCursor := newInboundHostFakeLS(harness.HostCursor, cursorModels, func(q string) (lsclient.ResolvedModel, error) {
		return lsclient.ResolvedModel{Enum: "anthropic:claude-4.6-sonnet", Label: "Anthropic Claude 4.6 Sonnet"}, nil
	})

	codexDir, hubDir, cursorDir := t.TempDir(), t.TempDir(), t.TempDir()
	mgrCodex, err := swarm.NewManager(lsCodex, codexDir, codexDir, nil)
	must(t, err)
	t.Cleanup(mgrCodex.Close)
	mgrHub, err := swarm.NewManager(lsHub, hubDir, hubDir, nil)
	must(t, err)
	t.Cleanup(mgrHub.Close)
	mgrCursor, err := swarm.NewManager(lsCursor, cursorDir, cursorDir, nil)
	must(t, err)
	t.Cleanup(mgrCursor.Close)

	attachStore := func(mgr *swarm.Manager, dir string) {
		st, sErr := swarm.NewRemoteAttachmentStore(filepath.Join(dir, "remote_attachments.json"))
		must(t, sErr)
		mgr.SetRemoteAttachmentStore(st)
	}
	attachStore(mgrCodex, codexDir)
	attachStore(mgrHub, hubDir)
	attachStore(mgrCursor, cursorDir)

	// Attach mock Decisions ShadowRunner onto Hub BEFORE starting bridges/circuits
	// so HostCapacity advertises CapabilityDecisionsAPI cleanly during host_hello.
	decTransport := &e2eHubDecisionTransport{}
	hubDecRunner := newBridgeTestDecisionRunner(t, decTransport)
	mgrHub.SetDecisionsRunner(hubDecRunner)
	mgrHub.SetJevRunner(hubDecRunner)

	// Pre-seed a discovery swarm on Hub for OpSwarmList verification.
	preSnap, err := mgrHub.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Discovery Seed Swarm",
		GoalPurpose:       "Verify OpSwarmList and deferred cross-host routing",
		CoordinatorConvID: "hub-preseed-coord",
	})
	must(t, err)

	// Create and wire full 3-daemon duplex mesh, tapping observed wire op names and OpMemberWake tokens.
	epCodex := startDuplexEndpoint(t, codexPeer, peerContacts("agy-hub", hubPeer, "cursor-host", cursorPeer))
	epHub := startDuplexEndpoint(t, hubPeer, peerContacts("codex-host", codexPeer, "cursor-host", cursorPeer))
	epCursor := startDuplexEndpoint(t, cursorPeer, peerContacts("codex-host", codexPeer, "agy-hub", hubPeer))

	var wireMu sync.Mutex
	observedOps := make(map[string]int)
	observedWakeTokens := make([]string, 0, 2)
	wireDuplexMesh(func(_, _ string, text string) {
		var op remoteOpMessage
		if json.Unmarshal([]byte(text), &op) == nil && op.NectereOp != "" {
			wireMu.Lock()
			observedOps[op.NectereOp]++
			if op.NectereOp == OpMemberWake {
				if p, pErr := decodeRemoteControlPayload[MemberWakeOpPayload](op); pErr == nil {
					observedWakeTokens = append(observedWakeTokens, p.Notification.SessionToken)
				}
			}
			wireMu.Unlock()
		}
	}, epCodex, epHub, epCursor)

	// Start Bridges with strict key-pinned AllowedParents/AllowedWorkers.
	allPeersRaw := fmt.Sprintf("%s=%s,%s=%s,%s=%s",
		codexPeer, pubCodex.ID(),
		hubPeer, pubHub.ID(),
		cursorPeer, pubCursor.ID(),
	)
	hubAllowedParents := fmt.Sprintf("%s=%s,%s=%s,%s=%s",
		codexPeer, pubCodex.ID(),
		cursorPeer, pubCursor.ID(),
		roguePeer, pubRogue.ID(),
	)
	brCodex := startTestBridge(t, epCodex.client, nil, "", mgrCodex, FederationOptions{
		DataDir:           codexDir,
		SelfNumber:        codexPeer,
		HostLabel:         "codex-host",
		DaemonIdentity:    &idCodex,
		AllowedParentsRaw: allPeersRaw,
		RedialBaseDelay:   10 * time.Millisecond,
		RedialMaxDelay:    30 * time.Millisecond,
	})
	brHub := startTestBridge(t, epHub.client, nil, "", mgrHub, FederationOptions{
		DataDir:           hubDir,
		SelfNumber:        hubPeer,
		HostLabel:         "agy-hub",
		DaemonIdentity:    &idHub,
		AllowedParentsRaw: hubAllowedParents,
		AllowedWorkersRaw: fmt.Sprintf("%s=%s,%s=%s", codexPeer, pubCodex.ID(), cursorPeer, pubCursor.ID()),
		RedialBaseDelay:   10 * time.Millisecond,
		RedialMaxDelay:    30 * time.Millisecond,
	})
	brCursor := startTestBridge(t, epCursor.client, nil, "", mgrCursor, FederationOptions{
		DataDir:           cursorDir,
		SelfNumber:        cursorPeer,
		HostLabel:         "cursor-host",
		DaemonIdentity:    &idCursor,
		AllowedParentsRaw: allPeersRaw,
		RedialBaseDelay:   10 * time.Millisecond,
		RedialMaxDelay:    30 * time.Millisecond,
	})

	brCodex.Federation.SetRemoteControlHostKind(harness.HostCodex)
	brHub.Federation.SetRemoteControlHostKind(harness.HostAntigravity)
	brCursor.Federation.SetRemoteControlHostKind(harness.HostCursor)
	brCodex.Federation.SetRemoteControlTimeout(10 * time.Second)
	brHub.Federation.SetRemoteControlTimeout(10 * time.Second)
	brCursor.Federation.SetRemoteControlTimeout(10 * time.Second)

	// 1. Fail-closed NECTERE_COMLINK_ALLOWED_OPERATORS enforcement:
	// Even with AllowedParents set, operators fail closed when NECTERE_COMLINK_ALLOWED_OPERATORS is unset,
	// and unallowlisted roguePeer stays rejected after allowing Codex + Cursor.
	check(t, !brHub.Federation.IsAllowedOperator(roguePeer, pubRogue.ID()), "expected rogue operator denied by default")
	check(t, !brHub.Federation.IsAllowedOperator(codexPeer, pubCodex.ID()), "expected codex operator denied before allowlist config")
	seedCircuit(brHub.Federation, roguePeer, "call-rogue-e2e", ComlinkProtoV2, true, HostCapacity{})
	brHub.Federation.mu.Lock()
	brHub.Federation.circuits[roguePeer].peerPub = &pubRogue
	brHub.Federation.circuits[roguePeer].peerPubID = pubRogue.ID()
	brHub.Federation.mu.Unlock()
	unauthListMsg, err := encodeRemoteControlOp(OpSwarmList, "msg-unauth", "req-unauth", "", "", "", SwarmListOpPayload{RequestID: "req-unauth"})
	must(t, err)
	unauthErr := brHub.Federation.HandleRemoteControlOp(ctx, roguePeer, "call-rogue-e2e", 256, unauthListMsg)
	check(t, errors.Is(unauthErr, ErrOperatorNotAllowed), "expected ErrOperatorNotAllowed before allowlist, got %v", unauthErr)

	must(t, brHub.Federation.SetAllowedOperators(codexPeer+"="+pubCodex.ID()+","+cursorPeer+"="+pubCursor.ID()))
	must(t, brCodex.Federation.SetAllowedOperators(hubPeer+"="+pubHub.ID()))
	must(t, brCursor.Federation.SetAllowedOperators(hubPeer+"="+pubHub.ID()))

	stillUnauthListMsg, err := encodeRemoteControlOp(OpSwarmList, "msg-unauth-2", "req-unauth-2", "", "", "", SwarmListOpPayload{RequestID: "req-unauth-2"})
	must(t, err)
	stillUnauthErr := brHub.Federation.HandleRemoteControlOp(ctx, roguePeer, "call-rogue-e2e", 256, stillUnauthListMsg)
	check(t, errors.Is(stillUnauthErr, ErrOperatorNotAllowed), "expected rogue operator still rejected after allowlisting peers, got %v", stillUnauthErr)

	// Attach InboundDaemonHandlers + MCP Executors + OpSwarmRPC handlers across all 3 daemons.
	mcpCodex := &mcp.Executor{Swarms: mgrCodex, LS: lsCodex, DataDir: codexDir, Host: harness.HostCodex, Token: "tok-codex", HMACKey: "hmac-codex-e2e"}
	mcpHub := &mcp.Executor{Swarms: mgrHub, LS: lsHub, DataDir: hubDir, Host: harness.HostAntigravity, Token: "tok-hub", HMACKey: "hmac-hub-e2e"}
	mcpCursor := &mcp.Executor{Swarms: mgrCursor, LS: lsCursor, DataDir: cursorDir, Host: harness.HostCursor, Token: "tok-cursor", HMACKey: "hmac-cursor-e2e"}

	hCodex, err := AttachInboundDaemonHandler(brCodex, mgrCodex, InboundDaemonOptions{DataDir: codexDir, LS: lsCodex, CompletionPollInterval: -1})
	must(t, err)
	t.Cleanup(hCodex.Close)
	hHub, err := AttachInboundDaemonHandler(brHub, mgrHub, InboundDaemonOptions{DataDir: hubDir, LS: lsHub, CompletionPollInterval: -1})
	must(t, err)
	t.Cleanup(hHub.Close)
	hCursor, err := AttachInboundDaemonHandler(brCursor, mgrCursor, InboundDaemonOptions{DataDir: cursorDir, LS: lsCursor, CompletionPollInterval: -1})
	must(t, err)
	t.Cleanup(hCursor.Close)

	brHub.SetDecisionsRunner(hubDecRunner)
	brCodex.SetSwarmRPCHandler(newE2ESwarmRPCHandler(mgrCodex, mcpCodex))
	brHub.SetSwarmRPCHandler(newE2ESwarmRPCHandler(mgrHub, mcpHub))
	brCursor.SetSwarmRPCHandler(newE2ESwarmRPCHandler(mgrCursor, mcpCursor))

	// Attach live PacketSwarm nodes over Comlink duplex OpPacket* transports.
	trCodexPkt := newE2EPacketTransport(codexPeer, brCodex.Federation, hubPeer, cursorPeer)
	trHubPkt := newE2EPacketTransport(hubPeer, brHub.Federation, codexPeer, cursorPeer)
	trCursorPkt := newE2EPacketTransport(cursorPeer, brCursor.Federation, codexPeer, hubPeer)

	psCodex := makeE2EComlinkPacketNode(t, trCodexPkt, idCodex.Signing)
	psHub := makeE2EComlinkPacketNode(t, trHubPkt, idHub.Signing)
	psCursor := makeE2EComlinkPacketNode(t, trCursorPkt, idCursor.Signing)

	brCodex.Federation.SetPacketRouter(psCodex.Router())
	brCodex.Federation.SetPacketMeshFetcher(psCodex)
	brHub.Federation.SetPacketRouter(psHub.Router())
	brHub.Federation.SetPacketMeshFetcher(psHub)
	brCursor.Federation.SetPacketRouter(psCursor.Router())
	brCursor.Federation.SetPacketMeshFetcher(psCursor)

	// Connect pairwise Comlink circuits so CapabilityDecisionsAPI and PacketSwarm peers are ready.
	for _, pair := range []struct {
		fed  *FederationBridge
		peer string
	}{
		{brCodex.Federation, hubPeer},
		{brCursor.Federation, hubPeer},
		{brCodex.Federation, cursorPeer},
	} {
		_, _, dialErr := pair.fed.ensureRemoteControlCircuit(ctx, pair.peer)
		must(t, dialErr)
	}

	var codexSteps, hubSteps, cursorSteps atomic.Int64

	// 2. OpSwarmList & CapabilityDecisionsAPI discovery from Codex -> Antigravity Hub.
	listRes := e2eMustCallMCP(t, ctx, mcpCodex, &codexSteps, "codex-disc-conv", "nex_swarm_join", map[string]any{
		"action":      "list",
		"peer":        hubPeer,
		"active_only": true,
	})
	listOut, ok := listRes.StructuredContent.(swarm.RemoteSwarmListResult)
	check(t, ok && listOut.HostKind == harness.HostAntigravity && len(listOut.Swarms) >= 1,
		"unexpected OpSwarmList output: %+v", listRes.StructuredContent)
	foundSeed := false
	for _, s := range listOut.Swarms {
		if s.SwarmID == preSnap.SwarmID {
			foundSeed = true
			break
		}
	}
	check(t, foundSeed, "expected pre-seeded swarm %s in OpSwarmList: %+v", preSnap.SwarmID, listOut.Swarms)

	hubInfoOnCodex, ok := brCodex.Federation.CircuitInfo(hubPeer)
	check(t, ok && slices.Contains(hubInfoOnCodex.Capacity.Capabilities, CapabilityDecisionsAPI),
		"expected Hub circuit on Codex to advertise %q, caps=%v", CapabilityDecisionsAPI, hubInfoOnCodex.Capacity.Capabilities)

	// 3. OpDecisionEval / nex_decision_eval from Codex -> Antigravity Hub (explicit peer & auto-routed capability match)
	// plus local_only=true fail-open bypass (zero OpSwarmRPC leaks).
	decExplicit := e2eMustCallMCP(t, ctx, mcpCodex, &codexSteps, "codex-disc-conv", "nex_decision_eval", map[string]any{
		"hook":    "cost_router",
		"prompt":  "Classify distributed cross-host verification task complexity",
		"context": "3-host composition across Codex, Antigravity Hub, Cursor",
		"peer":    hubPeer,
	})
	decOut := decExplicit.StructuredContent.(swarm.DecisionEvalResult)
	check(t, decOut.OK && decOut.Peer == hubPeer && decOut.PredictedLabel == "complex",
		"unexpected explicit OpDecisionEval result: %+v", decOut)

	decAuto := e2eMustCallMCP(t, ctx, mcpCodex, &codexSteps, "codex-disc-conv", "nex_decision_eval", map[string]any{
		"hook":    "custom",
		"prompt":  "Should cross-host mesh proceed?",
		"context": "all circuits online",
	})
	decAutoOut := decAuto.StructuredContent.(swarm.DecisionEvalResult)
	check(t, decAutoOut.OK && decAutoOut.Peer == hubPeer,
		"expected auto capability selection of Hub for OpDecisionEval, got %+v", decAutoOut)

	loBypass := e2eMustCallMCP(t, ctx, mcpCodex, &codexSteps, "codex-disc-conv", "nex_decision_eval", map[string]any{
		"hook":       "cost_router",
		"prompt":     "local only check",
		"peer":       hubPeer,
		"local_only": true,
	})
	loBypassOut := loBypass.StructuredContent.(swarm.DecisionEvalResult)
	check(t, !loBypassOut.OK && loBypassOut.Source == "fail_open",
		"expected local_only+peer fail_open bypass, got %+v", loBypassOut)

	// 4. OpSwarmInit from Codex targeting Antigravity Hub (host_peer).
	const codexInitConv = "codex-init-coord-e2e"
	initRes := e2eMustCallMCP(t, ctx, mcpCodex, &codexSteps, codexInitConv, "nex_swarm_init", map[string]any{
		"host_peer":                   hubPeer,
		"title":                       "Composable 3-Host Mesh E2E",
		"goal_purpose":                "Verify cross-host execution, 3-family SoD, OpPacket*, and autonomous OpMemberWake",
		"auto_settle":                 true,
		"default_witness_count":       2,
		"default_witness_strategy":    "cross_family",
		"require_strict_cross_family": true,
	})
	initOut, ok := initRes.StructuredContent.(map[string]any)
	check(t, ok && initOut["attached"] == true, "unexpected OpSwarmInit StructuredContent: %#v", initRes.StructuredContent)
	sid, _ := initOut["swarm_id"].(string)
	check(t, sid != "", "expected non-empty remote swarm_id from OpSwarmInit")

	hubSnap, ok := mgrHub.GetSwarmReadOnly(sid)
	check(t, ok && hubSnap != nil, "expected swarm %s hosted on Antigravity Hub", sid)
	hubCoordConv := hubSnap.CoordinatorConvID

	// 5. 3-host composition:
	// - Antigravity primary coder (@agy-coder, MODEL_GEMINI_PRO, google) + trivial scout (@agy-scout, MODEL_GEMINI_FLASH_LITE, google)
	// - Codex verifier (@codex-verifier, openai:gpt-5.4, openai) via OpSwarmJoin
	// - Cursor co-reviewer (@cursor-reviewer, anthropic:claude-4.6-sonnet, anthropic) via OpSwarmJoin
	agyCoder, err := mgrHub.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: hubCoordConv,
		Name:         "agy-coder",
		Role:         swarm.RoleWorker,
		Model:        "MODEL_GEMINI_PRO",
		Transport:    swarm.TransportLocal,
		Brief:        "Antigravity primary execution worker",
	})
	must(t, err)
	check(t, agyCoder.ModelFamily == "google" && agyCoder.ModelEnum == "MODEL_GEMINI_PRO",
		"unexpected agy-coder member: %+v", agyCoder)

	agyScout, err := mgrHub.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:        sid,
		CallerConvID:   hubCoordConv,
		Name:           "agy-scout",
		Role:           swarm.RoleWorker,
		CapabilityTags: []string{"trivial", "read_only"},
		Model:          "MODEL_GEMINI_FLASH_LITE",
		Transport:      swarm.TransportLocal,
		Brief:          "Antigravity trivial scout worker",
	})
	must(t, err)
	check(t, agyScout.ModelFamily == "google" && agyScout.ModelEnum == "MODEL_GEMINI_FLASH_LITE",
		"unexpected agy-scout member: %+v", agyScout)

	const codexVerifierConv = "codex-verifier-conv-e2e"
	codexJoinRes := e2eMustCallMCP(t, ctx, mcpCodex, &codexSteps, codexVerifierConv, "nex_swarm_join", map[string]any{
		"action":          "join",
		"peer":            hubPeer,
		"swarm_id":        sid,
		"role":            swarm.RoleVerifier,
		"name":            "codex-verifier",
		"host_kind":       harness.HostCodex,
		"provider_family": "openai",
		"model":           "openai:gpt-5.4",
		"brief":           "Independent Codex cross-family verifier",
	})
	codexJoinOut, ok := codexJoinRes.StructuredContent.(map[string]any)
	check(t, ok && codexJoinOut["attached"] == true && codexJoinOut["session_token"] == nil,
		"unexpected codex join output (or token leak): %#v", codexJoinRes.StructuredContent)
	codexVerPubID, _ := codexJoinOut["public_id"].(string)
	check(t, codexVerPubID != "", "expected codex-verifier PublicID")

	const cursorReviewerConv = "cursor-reviewer-conv-e2e"
	cursorJoinRes := e2eMustCallMCP(t, ctx, mcpCursor, &cursorSteps, cursorReviewerConv, "nex_swarm_join", map[string]any{
		"action":          "join",
		"peer":            hubPeer,
		"swarm_id":        sid,
		"role":            swarm.RoleVerifier,
		"name":            "cursor-reviewer",
		"host_kind":       harness.HostCursor,
		"provider_family": "anthropic",
		"model":           "anthropic:claude-4.6-sonnet",
		"brief":           "Independent Cursor cross-family co-reviewer",
	})
	cursorJoinOut, ok := cursorJoinRes.StructuredContent.(map[string]any)
	check(t, ok && cursorJoinOut["attached"] == true && cursorJoinOut["session_token"] == nil,
		"unexpected cursor join output (or token leak): %#v", cursorJoinRes.StructuredContent)

	// 6. Verify 3-family SoD enforcement (workers ∩ (reviewers ∪ deciders) = ∅):
	// (a) Reviewer PublicID cannot simultaneously join as worker.
	_, sodWorkerErr := brCodex.Federation.JoinRemoteSwarm(ctx, hubPeer, swarm.JoinExternalMemberRequest{
		SwarmID:        sid,
		MemberName:     "codex-dup-worker",
		Role:           swarm.RoleWorker,
		HostKind:       harness.HostCodex,
		PublicID:       codexVerPubID,
		RemoteConvID:   "codex-dup-worker-conv",
		CapabilityTags: []string{"provider_family:openai"},
		Model:          "openai:gpt-5.4",
	})
	check(t, errors.Is(sodWorkerErr, nex.ErrCausalSoDViolation) || (sodWorkerErr != nil && strings.Contains(sodWorkerErr.Error(), "separation-of-duties")),
		"expected SoD rejection when reviewer identity tries joining as worker, got %v", sodWorkerErr)

	// (b) Existing worker PublicID cannot join as verifier/reviewer.
	_, sodRevErr := brCodex.Federation.JoinRemoteSwarm(ctx, hubPeer, swarm.JoinExternalMemberRequest{
		SwarmID:        sid,
		MemberName:     "agy-dup-verifier",
		Role:           swarm.RoleVerifier,
		HostKind:       harness.HostCodex,
		PublicID:       agyCoder.PublicID,
		RemoteConvID:   "agy-dup-verifier-conv",
		CapabilityTags: []string{"provider_family:openai"},
		Model:          "openai:gpt-5.4",
	})
	check(t, errors.Is(sodRevErr, nex.ErrCausalSoDViolation) || (sodRevErr != nil && strings.Contains(sodRevErr.Error(), "separation-of-duties")),
		"expected SoD rejection when worker identity tries joining as verifier, got %v", sodRevErr)

	// 7. Verify deferred cross-host routing with ZERO foreign enum leaks across all 3 drivers:
	deferredCodex, err := mgrHub.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      preSnap.SwarmID,
		CallerConvID: preSnap.CoordinatorConvID,
		Name:         "deferred-codex-w",
		Role:         swarm.RoleWorker,
		HostKind:     harness.HostCodex,
		ComlinkPeer:  codexPeer,
		Transport:    swarm.TransportComlink,
		Model:        "openai:gpt-5.4",
		StartParked:  true,
		Brief:        "Deferred Codex cross-host spawn test",
	})
	must(t, err)
	check(t, deferredCodex.Transport == swarm.TransportComlink && deferredCodex.ModelEnum == "" && deferredCodex.ModelRequested == "openai:gpt-5.4",
		"expected Hub to defer openai:gpt-5.4 without local ResolveModel, got %+v", deferredCodex)

	deferredCursor, err := mgrHub.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      preSnap.SwarmID,
		CallerConvID: preSnap.CoordinatorConvID,
		Name:         "deferred-cursor-v",
		Role:         swarm.RoleVerifier,
		HostKind:     harness.HostCursor,
		ComlinkPeer:  cursorPeer,
		Transport:    swarm.TransportComlink,
		Model:        "anthropic:claude-4.6-sonnet",
		StartParked:  true,
		Brief:        "Deferred Cursor cross-host spawn test",
	})
	must(t, err)
	check(t, deferredCursor.Transport == swarm.TransportComlink && deferredCursor.ModelEnum == "" && deferredCursor.ModelRequested == "anthropic:claude-4.6-sonnet",
		"expected Hub to defer anthropic:claude-4.6-sonnet without local ResolveModel, got %+v", deferredCursor)

	// Confirm remote host inbound model resolvers stay strictly native as well.
	codexResolved := resolveInboundModel(ctx, lsCodex, remoteOpMessage{ModelRequested: "openai:gpt-5.4", CostTier: swarm.CostTierComplex}, false)
	check(t, codexResolved.Enum == "openai:gpt-5.4", "expected native codex resolve, got %+v", codexResolved)
	cursorResolved := resolveInboundModel(ctx, lsCursor, remoteOpMessage{ModelRequested: "anthropic:claude-4.6-sonnet", CostTier: swarm.CostTierComplex}, false)
	check(t, cursorResolved.Enum == "anthropic:claude-4.6-sonnet", "expected native cursor resolve, got %+v", cursorResolved)

	for _, q := range lsHub.recordedQueries() {
		uq := strings.ToUpper(q)
		check(t, !strings.Contains(uq, "OPENAI") && !strings.Contains(uq, "GPT-5.4") && !strings.Contains(uq, "CLAUDE") && !strings.Contains(uq, "ANTHROPIC"),
			"foreign model query leaked into Hub LS ResolveModel: %q", q)
	}
	for _, q := range lsCodex.recordedQueries() {
		uq := strings.ToUpper(q)
		check(t, !strings.Contains(uq, "MODEL_GEMINI") && !strings.Contains(uq, "CLAUDE") && !strings.Contains(uq, "ANTHROPIC"),
			"foreign model query leaked into Codex LS ResolveModel: %q", q)
	}
	for _, q := range lsCursor.recordedQueries() {
		uq := strings.ToUpper(q)
		check(t, !strings.Contains(uq, "MODEL_GEMINI") && !strings.Contains(uq, "OPENAI") && !strings.Contains(uq, "GPT-5.4"),
			"foreign model query leaked into Cursor LS ResolveModel: %q", q)
	}

	// 8. Create task, test self-witness claim rejection, claim validly, deliver signed
	// PacketKindWork + PacketKindReview over live Comlink OpPacket*, review via OpSwarmRPC, and settle.
	const taskName = "t_mesh_work"
	e2eMustCallMCP(t, ctx, mcpHub, &hubSteps, hubCoordConv, "nex_task_create", map[string]any{
		"swarm_id":      sid,
		"name":          taskName,
		"purpose":       "Deliver cross-host verified implementation over PacketSwarm OpPacket*",
		"witness_count": 2,
	})

	// Self-witness claim must fail closed.
	selfClaimRes := e2eCallMCP(t, ctx, mcpHub, &hubSteps, agyCoder.ConversationID, "nex_task_claim", map[string]any{
		"swarm_id":  sid,
		"task_name": taskName,
		"witness":   agyCoder.Name,
		"witnesses": []string{agyCoder.Name, "codex-verifier"},
	})
	check(t, selfClaimRes.IsError, "expected self-witness claim rejected fail-closed, got %+v", selfClaimRes)

	e2eMustCallMCP(t, ctx, mcpHub, &hubSteps, agyCoder.ConversationID, "nex_task_claim", map[string]any{
		"swarm_id":  sid,
		"task_name": taskName,
	})
	claimedSnap, ok := mgrHub.GetSwarmReadOnly(sid)
	check(t, ok && claimedSnap != nil && claimedSnap.Tasks[taskName] != nil, "expected claimed task snapshot")
	check(t, slices.Contains(claimedSnap.Tasks[taskName].RequiredWitnesses, "codex-verifier") &&
		slices.Contains(claimedSnap.Tasks[taskName].RequiredWitnesses, "cursor-reviewer"),
		"expected auto-assigned cross-family witnesses [codex-verifier, cursor-reviewer], got %v", claimedSnap.Tasks[taskName].RequiredWitnesses)

	// Hub coder publishes signed PacketKindWork artifact across live Comlink OpPacket* transport (~5 KiB multi-chunk).
	workPayload := append([]byte("signed-work-deliverable::"+sid+"::"+taskName+"::"), bytesRepeat("W", 4600)...)
	workRef, err := PublishRemoteArtifactPacket(ctx, PublishRemoteArtifactPacketRequest{
		Fetcher:      psHub,
		SwarmID:      sid,
		TaskID:       taskName,
		Generation:   1,
		Kind:         PacketKindWork,
		MTU:          1024,
		FinalSummary: "Implemented cross-host feature deliverable",
		AuthorID:     agyCoder.Name,
		AuthorPriv:   idHub.Signing,
		AuthorPub:    pubHub.Signing,
		Payload:      workPayload,
		Peers:        []string{codexPeer, cursorPeer},
	})
	must(t, err)

	// Codex verifier and Cursor co-reviewer fetch & verify signed PacketKindWork over Comlink OpPacket*.
	codexFetchedWork, err := FetchVerifiedRemoteArtifactPacket(ctx, FetchVerifiedRemoteArtifactPacketRequest{
		Fetcher:           psCodex,
		Ref:               workRef,
		ExpectedAuthorPub: pubHub.Signing,
	})
	must(t, err)
	check(t, string(codexFetchedWork.Payload) == string(workPayload) && codexFetchedWork.Seal.Kind == PacketKindWork,
		"Codex PacketKindWork verified payload mismatch")

	cursorFetchedWork, err := FetchVerifiedRemoteArtifactPacket(ctx, FetchVerifiedRemoteArtifactPacketRequest{
		Fetcher:           psCursor,
		Ref:               workRef,
		ExpectedAuthorPub: pubHub.Signing,
	})
	must(t, err)
	check(t, string(cursorFetchedWork.Payload) == string(workPayload) && cursorFetchedWork.Seal.Kind == PacketKindWork,
		"Cursor PacketKindWork verified payload mismatch")

	// Antigravity coder submits cryptographic nex_work_report.
	e2eMustCallMCP(t, ctx, mcpHub, &hubSteps, agyCoder.ConversationID, "nex_work_report", map[string]any{
		"swarm_id":  sid,
		"task_name": taskName,
		"summary":   "Work report with signed PacketKindWork artifact delivered over Comlink OpPacket*",
		"content":   fmt.Sprintf("## Deliverable\n- packet_stream=%s\n- sha256=%s\n", workRef.StreamID, workRef.TotalSHA256),
		"outcome":   "completed",
	})

	// Self-review by worker on own task must fail closed.
	selfRevRes := e2eCallMCP(t, ctx, mcpHub, &hubSteps, agyCoder.ConversationID, "nex_witness_review", map[string]any{
		"swarm_id":   sid,
		"task_name":  taskName,
		"verdict":    "approve",
		"assessment": "Self review attempt must be rejected",
	})
	check(t, selfRevRes.IsError, "expected self-witness review rejected fail-closed")

	// Codex verifier publishes signed PacketKindReview packet back to Antigravity Hub over live Comlink OpPacket*.
	reviewPayload := append([]byte("signed-review-verdict::"+sid+"::"+taskName+"::approve::"), bytesRepeat("R", 2400)...)
	reviewRef, err := PublishRemoteArtifactPacket(ctx, PublishRemoteArtifactPacketRequest{
		Fetcher:      psCodex,
		SwarmID:      sid,
		TaskID:       taskName,
		Generation:   1,
		Kind:         PacketKindReview,
		MTU:          1024,
		FinalSummary: "Cross-family Codex & Cursor witness audit approved",
		AuthorID:     "codex-verifier",
		AuthorPriv:   idCodex.Signing,
		AuthorPub:    pubCodex.Signing,
		Payload:      reviewPayload,
		Peers:        []string{hubPeer, cursorPeer},
	})
	must(t, err)

	hubFetchedReview, err := FetchVerifiedRemoteArtifactPacket(ctx, FetchVerifiedRemoteArtifactPacketRequest{
		Fetcher:           psHub,
		Ref:               reviewRef,
		ExpectedAuthorPub: pubCodex.Signing,
	})
	must(t, err)
	check(t, string(hubFetchedReview.Payload) == string(reviewPayload) && hubFetchedReview.Seal.Kind == PacketKindReview,
		"Hub PacketKindReview verified payload mismatch")

	// Codex verifier & Cursor co-reviewer approve via MCP -> OpSwarmRPC -> Hub mcpHub.
	e2eMustCallMCP(t, ctx, mcpCodex, &codexSteps, codexVerifierConv, "nex_witness_review", map[string]any{
		"swarm_id":   sid,
		"task_name":  taskName,
		"verdict":    "approve",
		"assessment": fmt.Sprintf("Verified signed PacketKindWork %s (review packet %s)", workRef.TotalSHA256, reviewRef.TotalSHA256),
	})
	e2eMustCallMCP(t, ctx, mcpCursor, &cursorSteps, cursorReviewerConv, "nex_witness_review", map[string]any{
		"swarm_id":   sid,
		"task_name":  taskName,
		"verdict":    "approve",
		"assessment": "Anthropic cross-family witness approval after independent PacketKindWork verification",
	})

	// Query nex_swarm_status from Codex via OpSwarmRPC and assert task settled cleanly.
	statusRes := e2eMustCallMCP(t, ctx, mcpCodex, &codexSteps, codexInitConv, "nex_swarm_status", map[string]any{
		"swarm_id": sid,
	})
	check(t, !statusRes.IsError && len(statusRes.Content) > 0, "expected nex_swarm_status via OpSwarmRPC ok")
	settledSnap, ok := mgrHub.GetSwarmReadOnly(sid)
	check(t, ok && settledSnap != nil && settledSnap.Tasks[taskName] != nil, "expected task snapshot")
	check(t, settledSnap.Tasks[taskName].Status == swarm.TaskStatusAccepted,
		"expected task %q accepted/settled after 3-family witnesses approved, got %q", taskName, settledSnap.Tasks[taskName].Status)

	// Confirm real Comlink OpPacket* wire traffic traversed the duplex circuit.
	check(t, trHubPkt.sentFrames.Load() > 0 && trCodexPkt.sentFrames.Load() > 0,
		"expected live Comlink OpPacket* sends (hub=%d, codex=%d)", trHubPkt.sentFrames.Load(), trCodexPkt.sentFrames.Load())

	// 9. Autonomous Hub-triggered OpMemberWake from Hub board @mention:
	// Hub posts @codex-verifier on the board -> Hub dispatchExternalWakeRequest invokes
	// WakeRemoteMember with empty SessionToken -> Hub attaches minted SessionToken ->
	// Codex validates SessionToken fail-closed -> updates active_convs + calls Codex LS!
	beforeSendCount := len(lsCodex.sendsSnapshot())
	e2eMustCallMCP(t, ctx, mcpHub, &hubSteps, hubCoordConv, "nex_board_post", map[string]any{
		"swarm_id":  sid,
		"task_name": taskName,
		"intent":    swarm.BoardIntentRequestReply,
		"text":      "Attention @codex-verifier please acknowledge settled mesh rollout audit.",
	})

	wokenCascade := mustRecv(t, lsCodex.sentCh, 6*time.Second, "Codex LS SendUserCascadeMessage from autonomous OpMemberWake")
	check(t, wokenCascade == codexVerifierConv, "expected LS wake on %q, got %q", codexVerifierConv, wokenCascade)

	sends := lsCodex.sendsSnapshot()
	check(t, len(sends) > beforeSendCount, "expected Codex LS sends incremented on wake")
	lastWakeSend := sends[len(sends)-1]
	check(t, lastWakeSend.CascadeID == codexVerifierConv && (strings.Contains(lastWakeSend.Prompt, "@codex-verifier") || strings.Contains(lastWakeSend.Prompt, sid)),
		"unexpected Codex LS wake SendMessageParams: %+v", lastWakeSend)

	meta, exists, err := activeconv.ReadConvMeta(codexDir, codexVerifierConv)
	must(t, err)
	check(t, exists && meta.AnyUnread && meta.AnyPendingAction && len(meta.Swarms) > 0,
		"expected Codex active_convs wake shard updated for %q: exists=%v meta=%+v", codexVerifierConv, exists, meta)
	matchedMeta := false
	for _, entry := range meta.Swarms {
		if entry.SwarmID == sid && entry.HasPendingAction && entry.RelevantBoardSeq > 0 {
			matchedMeta = true
			break
		}
	}
	check(t, matchedMeta, "expected active_convs entry for swarm %s with pending board seq > 0, got %+v", sid, meta.Swarms)

	// Verify the wire OpMemberWake actually carried the Hub-attached non-empty SessionToken
	// alongside all required Comlink ops (list, init, join, rpc, decision_eval, packet_*).
	wireMu.Lock()
	wakeToks := slices.Clone(observedWakeTokens)
	opsSnap := make(map[string]int, len(observedOps))
	for k, v := range observedOps {
		opsSnap[k] = v
	}
	wireMu.Unlock()

	check(t, len(wakeToks) >= 1 && wakeToks[0] != "" && strings.HasPrefix(wakeToks[0], "nst1."),
		"expected autonomous OpMemberWake wire frame to carry Hub-attached nst1 SessionToken, got %v", wakeToks)
	for _, reqOp := range []string{
		OpSwarmList, OpSwarmInit, OpSwarmJoin, OpSwarmRPC,
		OpDecisionEval, OpMemberWake,
		OpPacketManifest, OpPacketData, OpPacketSeal,
	} {
		check(t, opsSnap[reqOp] > 0, "expected wire Comlink op %q observed, counts=%v", reqOp, opsSnap)
	}
}

func bytesRepeat(s string, n int) []byte {
	return []byte(strings.Repeat(s, n))
}

func (m *inboundRunnerMockLS) sendsSnapshot() []lsclient.SendMessageParams {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.sends)
}
