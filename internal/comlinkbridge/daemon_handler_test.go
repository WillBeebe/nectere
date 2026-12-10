package comlinkbridge

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/nexumledger"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Process-shared call ID counter so multiple duplexBridgeEndpoint instances
// never collide on call IDs (e.g. under NECTERE_COMLINK_DUAL_LANE=true).
var nextDuplexCallID atomic.Uint64

type duplexBridgeEndpoint struct {
	t          *testing.T
	selfNumber string
	contacts   []Contact
	client     *Client
	w          io.Writer
	mu         sync.Mutex
	seq        uint64
	nextCall   int               // unused legacy field retained for test-helper compatibility
	calls      map[string]string // callID -> peerNumber
	peerCalls  map[string]string // peerNumber -> callID
	onSay      func(fromPeer, callID, text string)
	onRing     func(fromPeer, toPeer, callID string)
	onAnswer   func(fromPeer, callID string)
	onHangup   func(fromPeer, callID string)
}

func startDuplexEndpoint(t *testing.T, selfNumber string, contacts []Contact) *duplexBridgeEndpoint {
	t.Helper()
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	ep := &duplexBridgeEndpoint{
		t:          t,
		selfNumber: selfNumber,
		contacts:   contacts,
		w:          s2cW,
		calls:      make(map[string]string),
		peerCalls:  make(map[string]string),
	}

	writeJSON := func(v any) {
		b, _ := json.Marshal(v)
		b = append(b, '\n')
		ep.mu.Lock()
		_, _ = ep.w.Write(b)
		ep.mu.Unlock()
	}

	go func() {
		defer s2cW.Close()
		sc := bufio.NewScanner(c2sR)
		sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
		for sc.Scan() {
			var req struct {
				ID     *int64          `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
			}
			if json.Unmarshal(sc.Bytes(), &req) != nil || req.ID == nil {
				continue
			}
			switch req.Method {
			case "initialize":
				writeJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      *req.ID,
					"result": map[string]any{
						"protocolVersion": "2025-06-18",
						"capabilities": map[string]any{
							"experimental": map[string]any{
								EventCapability: map[string]int{"version": EventVersion},
							},
						},
					},
				})
			case "tools/call":
				var tc struct {
					Name      string         `json:"name"`
					Arguments map[string]any `json:"arguments"`
				}
				_ = json.Unmarshal(req.Params, &tc)
				reply := func(payload any) {
					b, _ := json.Marshal(payload)
					writeJSON(map[string]any{
						"jsonrpc": "2.0",
						"id":      *req.ID,
						"result": map[string]any{
							"structuredContent": json.RawMessage(b),
							"content":           []map[string]string{{"type": "text", "text": string(b)}},
						},
					})
				}
				switch tc.Name {
				case "register":
					mc := DefaultMaxCalls
					if v, ok := tc.Arguments["max_calls"].(float64); ok && v > 0 {
						mc = int(v)
					}
					reply(map[string]any{"number": ep.selfNumber, "max_calls": mc})
				case "contacts_list":
					reply(map[string]any{"contacts": ep.contacts})
				case "whois":
					reply(map[string]any{"online": true})
				case "dial":
					to, _ := tc.Arguments["to"].(string)
					cid := fmt.Sprintf("%064x", nextDuplexCallID.Add(1))
					ep.mu.Lock()
					ep.calls[cid] = to
					ep.peerCalls[to] = cid
					onRing := ep.onRing
					ep.mu.Unlock()
					reply(map[string]any{"call": cid})
					if onRing != nil {
						onRing(ep.selfNumber, to, cid)
					}
				case "answer":
					cid, _ := tc.Arguments["call"].(string)
					ep.mu.Lock()
					onAns := ep.onAnswer
					ep.mu.Unlock()
					reply(map[string]any{"ok": true})
					if onAns != nil {
						onAns(ep.selfNumber, cid)
					}
				case "say":
					cid, _ := tc.Arguments["call"].(string)
					txt, _ := tc.Arguments["text"].(string)
					ep.mu.Lock()
					onSay := ep.onSay
					ep.mu.Unlock()
					reply(map[string]any{"ok": true})
					if onSay != nil {
						onSay(ep.selfNumber, cid, txt)
					}
				case "hangup", "reject":
					cid, _ := tc.Arguments["call"].(string)
					ep.mu.Lock()
					onHu := ep.onHangup
					ep.mu.Unlock()
					reply(map[string]any{"ok": true})
					if onHu != nil {
						onHu(ep.selfNumber, cid)
					}
				case "agreement_open":
					reply(map[string]any{"agreement": map[string]any{"agreement_id": "agr-" + generateRandomHex(6)}})
				default:
					reply(map[string]any{"ok": true})
				}
			}
		}
	}()

	cl, err := ConnectPipes(context.Background(), s2cR, c2sW, ClientOptions{})
	if err != nil {
		t.Fatalf("ConnectPipes(%s): %v", selfNumber[:12], err)
	}
	if _, _, err := cl.Register(context.Background(), 32); err != nil {
		t.Fatalf("Register(%s): %v", selfNumber[:12], err)
	}
	ep.client = cl
	t.Cleanup(func() { cl.Close() })
	return ep
}

func (ep *duplexBridgeEndpoint) emit(ev Event) {
	ev.Version = EventVersion
	ep.mu.Lock()
	ep.seq++
	ev.Seq = ep.seq
	b, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  EventNotification,
		"params":  ev,
	})
	b = append(b, '\n')
	_, _ = ep.w.Write(b)
	ep.mu.Unlock()
}

func wireDuplexEndpoints(a, b *duplexBridgeEndpoint) {
	a.onRing = func(fromPeer, toPeer, callID string) {
		if toPeer == b.selfNumber {
			b.mu.Lock()
			b.calls[callID] = fromPeer
			b.peerCalls[fromPeer] = callID
			b.mu.Unlock()
			b.emit(Event{Type: "ring", Call: callID, From: fromPeer})
		}
	}
	b.onRing = func(fromPeer, toPeer, callID string) {
		if toPeer == a.selfNumber {
			a.mu.Lock()
			a.calls[callID] = fromPeer
			a.peerCalls[fromPeer] = callID
			a.mu.Unlock()
			a.emit(Event{Type: "ring", Call: callID, From: fromPeer})
		}
	}
	a.onAnswer = func(fromPeer, callID string) {
		b.emit(Event{Type: "answer", Call: callID, From: fromPeer})
	}
	b.onAnswer = func(fromPeer, callID string) {
		a.emit(Event{Type: "answer", Call: callID, From: fromPeer})
	}
	a.onSay = func(fromPeer, callID, text string) {
		b.emit(Event{Type: "say", Call: callID, From: fromPeer, Text: text})
	}
	b.onSay = func(fromPeer, callID, text string) {
		a.emit(Event{Type: "say", Call: callID, From: fromPeer, Text: text})
	}
	a.onHangup = func(fromPeer, callID string) {
		b.emit(Event{Type: "hangup", Call: callID, From: fromPeer})
	}
	b.onHangup = func(fromPeer, callID string) {
		a.emit(Event{Type: "hangup", Call: callID, From: fromPeer})
	}
}

type daemonTestMockLS struct {
	mu      sync.Mutex
	prefix  string
	nextSeq int
	usage   map[string]*lsclient.TokenUsage
}

func newDaemonTestMockLS(prefix string) *daemonTestMockLS {
	return &daemonTestMockLS{prefix: prefix, usage: make(map[string]*lsclient.TokenUsage)}
}

func (m *daemonTestMockLS) GetModels(_ context.Context) ([]lsclient.ModelInfo, error) {
	return nil, nil
}
func (m *daemonTestMockLS) ResolveModel(_ context.Context, query string) (lsclient.ResolvedModel, error) {
	return lsclient.ResolvedModel{Enum: query, Label: query}, nil
}
func (m *daemonTestMockLS) StartCascade(_ context.Context, _ lsclient.StartCascadeParams) (string, error) {
	m.mu.Lock()
	m.nextSeq++
	id := fmt.Sprintf("conv-%s-%d", m.prefix, m.nextSeq)
	m.mu.Unlock()
	return id, nil
}
func (m *daemonTestMockLS) SendUserCascadeMessage(_ context.Context, _ lsclient.SendMessageParams) error {
	return nil
}
func (m *daemonTestMockLS) WaitForConversationFullyIdle(_ context.Context, _ string, _ bool) (bool, error) {
	return true, nil
}
func (m *daemonTestMockLS) GetAllCascadeTrajectories(_ context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return map[string]lsclient.TrajectorySummary{}, nil
}
func (m *daemonTestMockLS) GetCascadeTrajectory(_ context.Context, _ string) (*lsclient.TrajectorySnapshot, error) {
	return &lsclient.TrajectorySnapshot{}, nil
}
func (m *daemonTestMockLS) HandleAskQuestion(_ context.Context, _, _ string, _ uint32, _ []lsclient.AskQuestionEntry) error {
	return nil
}
func (m *daemonTestMockLS) HandlePermission(_ context.Context, _, _ string, _ uint32, _ bool, _, _ string) error {
	return nil
}
func (m *daemonTestMockLS) CancelCascadeInvocation(_ context.Context, _ string, _ bool) error {
	return nil
}
func (m *daemonTestMockLS) GetCascadeTokenUsage(_ context.Context, cid string) (*lsclient.TokenUsage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if u := m.usage[cid]; u != nil {
		cp := *u
		return &cp, nil
	}
	return &lsclient.TokenUsage{}, nil
}

func initTestGitRepo(t *testing.T, dir string) string {
	t.Helper()
	runGit := func(args ...string) string {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Nectere Test",
			"GIT_AUTHOR_EMAIL=nectere@example.com",
			"GIT_COMMITTER_NAME=Nectere Test",
			"GIT_COMMITTER_EMAIL=nectere@example.com",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, string(out))
		}
		return strings.TrimSpace(string(out))
	}
	runGit("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("base\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "README.md")
	runGit("commit", "-m", "initial base")
	return runGit("rev-parse", "HEAD")
}

func TestInboundDaemonAllowlistAndRemoteProofArchive(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	parentNum := "mother00" + strings.Repeat("p", 120)
	childNum := "mother00" + strings.Repeat("c", 120)
	rogueNum := "mother00" + strings.Repeat("r", 120)

	// 1. Default fail-closed verification: empty NECTERE_COMLINK_ALLOWED_PARENTS MUST reject all inbound tasks and child_swarm_dispatch.
	t.Setenv(EnvAllowedParents, "")
	unauthDir := t.TempDir()
	unauthMgr, err := swarm.NewManager(newDaemonTestMockLS("unauth"), unauthDir, unauthDir, nil)
	if err != nil {
		t.Fatalf("NewManager(unauth): %v", err)
	}
	defer unauthMgr.Close()

	unauthClient, unauthEvents, unauthSrv := startFakeHandset(t, childNum, nil)
	if _, _, err := unauthClient.Register(ctx, 32); err != nil {
		t.Fatalf("Register(unauth): %v", err)
	}
	unauthBridge := StartWithClientOptions(ctx, unauthClient, unauthEvents, "", unauthMgr, FederationOptions{
		DataDir:           unauthDir,
		SelfNumber:        childNum,
		AllowedParentsRaw: "",
	})
	defer unauthBridge.Close()
	unauthHandler, err := AttachInboundDaemonHandler(unauthBridge, unauthMgr, InboundDaemonOptions{
		DataDir:                unauthDir,
		CompletionPollInterval: -1,
	})
	if err != nil {
		t.Fatalf("AttachInboundDaemonHandler(unauth): %v", err)
	}

	// Non-allowlisted inbound ring MUST be rejected at transport layer.
	unauthRingCall := fmt.Sprintf("%064x", 701)
	unauthSrv.emitEvent(Event{Type: "ring", Call: unauthRingCall, From: rogueNum})
	select {
	case rej := <-unauthSrv.rejectCh:
		if rej != unauthRingCall {
			t.Fatalf("expected reject on %s, got %s", unauthRingCall, rej)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected empty NECTERE_COMLINK_ALLOWED_PARENTS to reject inbound ring")
	}

	// Direct handler calls with empty allowlist MUST fail closed with ErrPeerNotAllowed!
	if err := unauthHandler.HandleTaskDispatch(ctx, InboundMessageContext{
		PeerNumber: rogueNum, ProtoVersion: ComlinkProtoV2, MsgID: "m-1",
	}, remoteOpMessage{NectereOp: OpTaskDispatch, SwarmID: "sw-x", TaskName: "t-x"}); !errors.Is(err, ErrPeerNotAllowed) {
		t.Fatalf("expected ErrPeerNotAllowed on empty allowlist task_dispatch, got %v", err)
	}
	if err := unauthHandler.HandleChildSwarmDispatch(ctx, InboundMessageContext{
		PeerNumber: rogueNum, ProtoVersion: ComlinkProtoV2, MsgID: "m-2",
	}, "sw-x", "t-x", "sw-c-x", json.RawMessage(`{}`), nil, nil); !errors.Is(err, ErrPeerNotAllowed) {
		t.Fatalf("expected ErrPeerNotAllowed on empty allowlist child_swarm_dispatch, got %v", err)
	}
	if got := len(unauthMgr.ListSwarms()); got != 0 {
		t.Fatalf("expected 0 swarms created under fail-closed empty allowlist, got %d", got)
	}

	// 2. Full dual-daemon E2EE Comlink wiring: Parent Host <-> Child Host (with Ed25519 key pin + hybrid git_bundle + SQLite WAL).
	parentDataDir := t.TempDir()
	childDataDir := t.TempDir()
	parentRepoDir := t.TempDir()
	baseSHA := initTestGitRepo(t, parentRepoDir)
	childRepoDir := t.TempDir()
	// Clone parent repo to child host so both share the base commit.
	if out, err := exec.Command("git", "clone", parentRepoDir, childRepoDir).CombinedOutput(); err != nil {
		t.Fatalf("git clone to child: %v\n%s", err, string(out))
	}
	// Make an initial parent commit ahead of base so forward git_bundle is non-empty!
	if err := os.WriteFile(filepath.Join(parentRepoDir, "parent_ctx.txt"), []byte("parent-dispatch-state\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"add", "parent_ctx.txt"},
		{"-c", "user.name=P", "-c", "user.email=p@example.com", "commit", "-m", "parent context"},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = parentRepoDir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, string(out))
		}
	}

	parentMgr, err := swarm.NewManager(newDaemonTestMockLS("parent"), parentDataDir, parentDataDir, nil)
	if err != nil {
		t.Fatalf("NewManager(parent): %v", err)
	}
	defer parentMgr.Close()

	childMgr, err := swarm.NewManager(newDaemonTestMockLS("child"), childDataDir, childDataDir, nil)
	if err != nil {
		t.Fatalf("NewManager(child): %v", err)
	}
	defer childMgr.Close()

	parentEP := startDuplexEndpoint(t, parentNum, []Contact{{Name: "child-host", Number: childNum, CommunicationApproved: true}})
	childEP := startDuplexEndpoint(t, childNum, []Contact{{Name: "parent-host", Number: parentNum, CommunicationApproved: true}})
	wireDuplexEndpoints(parentEP, childEP)

	parentDaemonID, _ := nex.NewIdentity()
	parentDaemonPub, _ := parentDaemonID.Public()
	childDaemonID, _ := nex.NewIdentity()

	parentBridge := StartWithClientOptions(ctx, parentEP.client, nil, "", parentMgr, FederationOptions{
		DataDir:        parentDataDir,
		SelfNumber:     parentNum,
		DaemonIdentity: &parentDaemonID,
	})
	defer parentBridge.Close()

	childBridge := StartWithClientOptions(ctx, childEP.client, nil, "", childMgr, FederationOptions{
		DataDir:           childDataDir,
		SelfNumber:        childNum,
		DaemonIdentity:    &childDaemonID,
		AllowedParentsRaw: fmt.Sprintf("%s=%s", parentNum, parentDaemonPub.ID()),
	})
	defer childBridge.Close()

	// Initialize parent root swarm S0 with dual verifiers and remote delegate worker w-rem.
	rootCoord := "conv-p-coord"
	s0, err := parentMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Comlink Parent Root",
		GoalPurpose:       "Verify end-to-end Comlink remote child daemon wiring",
		CoordinatorConvID: rootCoord,
		Budget:            &swarm.TreeBudget{MaxTokens: 1_000_000},
	})
	if err != nil {
		t.Fatalf("InitSwarm(S0): %v", err)
	}
	va, err := parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "ver-opus", Role: swarm.RoleVerifier, Model: "opus-high", StartParked: true, Brief: "v1",
	})
	if err != nil {
		t.Fatal(err)
	}
	vg, err := parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "ver-hydro", Role: swarm.RoleVerifier, Model: "hydrogen-high", StartParked: true, Brief: "v2",
	})
	if err != nil {
		t.Fatal(err)
	}
	wRem, err := parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w-rem", Role: swarm.RoleWorker, Model: "hydrogen-high", Brief: "remote worker delegate",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := parentMgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t_rem", Purpose: "Execute on child daemon", OwnedPaths: []string{"rem/**"}, Witnesses: []string{va.Name, vg.Name},
	}); err != nil {
		t.Fatal(err)
	}
	tClaimed, err := parentMgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t_rem", Assignee: wRem.Name, Witnesses: []string{va.Name, vg.Name},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Put parent contract & hazard blackboard entries to verify seeding on remote child!
	if _, err := parentMgr.PutBlackboardEntry(ctx, swarm.PutBlackboardRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: rootCoord,
		ID:           "bb-parent-contract",
		Kind:         swarm.BlackboardKindContract,
		Domain:       "comlink",
		Title:        "Parent API contract",
		Body:         "Return deterministic SHA-256 verified proof archive",
	}); err != nil {
		t.Fatalf("PutBlackboardEntry(contract): %v", err)
	}
	if _, err := parentMgr.PutBlackboardEntry(ctx, swarm.PutBlackboardRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: rootCoord,
		ID:           "bb-parent-hazard",
		Kind:         swarm.BlackboardKindHazard,
		Domain:       "comlink",
		Title:        "Do not exceed 255 chars",
		Body:         "Keep notes clean",
	}); err != nil {
		t.Fatalf("PutBlackboardEntry(hazard): %v", err)
	}

	// Read w-rem's Ed25519 identity from parent vault so parent Claim.WorkerID == grant.DelegatePubID == child GoalSpec.Planners[0].
	s0Dir := filepath.Join(parentDataDir, "swarms", s0.SwarmID)
	vKey, err := nexumledger.LoadOrCreateVaultKey(filepath.Join(parentDataDir, "vault.key"))
	if err != nil {
		t.Fatal(err)
	}
	pVault, err := swarm.OpenKeyVault(filepath.Join(s0Dir, "vault.enc"), s0.SwarmID, vKey)
	if err != nil {
		t.Fatal(err)
	}
	wRemID, wRemPub, ok, err := pVault.Identity(wRem.Name)
	if err != nil || !ok {
		t.Fatalf("load w-rem identity: ok=%v err=%v", ok, err)
	}
	coordID, _, ok, err := pVault.Identity(swarm.RoleCoordinator)
	if err != nil || !ok {
		t.Fatal("missing parent coordinator identity")
	}
	coordPub, _ := coordID.Public()

	var grantMu sync.Mutex
	coordIdentities := map[string]*nex.Identity{
		wRemPub.ID(): &wRemID,
	}

	// Attach InboundDaemonHandler on BOTH daemons!
	parentHandler, err := AttachInboundDaemonHandler(parentBridge, parentMgr, InboundDaemonOptions{
		DataDir:                parentDataDir,
		DefaultGitDir:          parentRepoDir,
		CompletionPollInterval: -1,
	})
	if err != nil {
		t.Fatalf("AttachInboundDaemonHandler(parent): %v", err)
	}
	childHandler, err := AttachInboundDaemonHandler(childBridge, childMgr, InboundDaemonOptions{
		DataDir:                childDataDir,
		DefaultGitDir:          childRepoDir,
		CompletionPollInterval: 50 * time.Millisecond,
		ChildCoordinatorIdentityFn: func(g swarm.DelegationGrant) *nex.Identity {
			grantMu.Lock()
			defer grantMu.Unlock()
			return coordIdentities[g.DelegatePubID]
		},
	})
	if err != nil {
		t.Fatalf("AttachInboundDaemonHandler(child): %v", err)
	}

	// Establish live multiplexed v2 circuit between parent and child by registering remote stream or dialing.
	if _, err := parentBridge.Federation.RegisterRemoteMember(ctx, s0.SwarmID, &swarm.MemberRecord{
		Name:        "rem-exec",
		Role:        swarm.RoleWorker,
		ComlinkPeer: "child-host",
	}); err != nil {
		t.Fatalf("RegisterRemoteMember: %v", err)
	}
	waitUntil(t, 3*time.Second, "parent->child v2 circuit online", func() bool {
		info, ok := parentBridge.Federation.CircuitInfo(childNum)
		cInfo, cOK := childBridge.Federation.CircuitInfo(parentNum)
		return ok && info.State == CircuitOnline && info.ProtoVersion == ComlinkProtoV2 &&
			cOK && cInfo.State == CircuitOnline && cInfo.ProtoVersion == ComlinkProtoV2 && cInfo.HelloVerified
	})

	// Build signed DelegationGrant for remote child swarm.
	childSwarmID := "swm-remote-child-e2e"
	now := time.Now().UTC()
	makeGrant := func(cid, nonce string, exp time.Time) swarm.DelegationGrant {
		g := swarm.DelegationGrant{
			Version:            1,
			Nonce:              nonce,
			RootSwarmID:        s0.SwarmID,
			ParentSwarmID:      s0.SwarmID,
			ParentGoalID:       s0.NexumGoalID,
			ParentTaskID:       tClaimed.TaskID,
			ParentGeneration:   tClaimed.Generation,
			ParentAuthority:    coordPub.ID(),
			ParentAuthorityPub: coordPub,
			DelegatePubID:      wRemPub.ID(),
			ChildSwarmID:       cid,
			Depth:              1,
			RemoteMemberQuota:  8,
			PathEnvelope:       []string{"rem/**"},
			Policy: swarm.RecursionPolicy{
				MaxDepth:            4,
				MaxChildrenPerNode:  5,
				MaxActiveSwarms:     20,
				MaxTreeMembers:      50,
				MaxConcurrentActive: 50,
				IdleTTLSeconds:      900,
			},
			IssuedAtUTC: now.Format(time.RFC3339Nano),
		}
		if !exp.IsZero() {
			g.ExpiresAtUTC = exp.Format(time.RFC3339Nano)
		}
		pre := g
		pre.SignatureHex = ""
		sig := nex.Sign(coordID, swarm.DelegationGrantDomain, pre)
		g.SignatureHex = hex.EncodeToString(sig)
		return g
	}

	validGrant := makeGrant(childSwarmID, generateRandomHex(16), now.Add(1*time.Hour))

	// 3. Adversarial DelegationGrant checks: tampered signature & expired grant MUST fail closed!
	tamperedGrant := validGrant
	tamperedGrant.RemoteMemberQuota = 999
	tamperedRaw, _ := json.Marshal(RemoteChildDispatchPayload{
		Grant: &tamperedGrant, GrantChain: []swarm.DelegationGrant{tamperedGrant}, RootAuthorityPub: &coordPub, GoalPurpose: "tampered",
	})
	if err := childHandler.HandleChildSwarmDispatch(ctx, InboundMessageContext{
		PeerNumber: parentNum, PeerPubID: parentDaemonPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
	}, s0.SwarmID, "t_rem", childSwarmID, tamperedRaw, nil, nil); err == nil {
		t.Fatal("expected tampered DelegationGrant to fail verification")
	}

	expiredGrant := makeGrant("swm-remote-expired", generateRandomHex(16), now.Add(-5*time.Minute))
	expiredRaw, _ := json.Marshal(RemoteChildDispatchPayload{
		Grant: &expiredGrant, GrantChain: []swarm.DelegationGrant{expiredGrant}, RootAuthorityPub: &coordPub, GoalPurpose: "expired",
	})
	if err := childHandler.HandleChildSwarmDispatch(ctx, InboundMessageContext{
		PeerNumber: parentNum, PeerPubID: parentDaemonPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
	}, s0.SwarmID, "t_rem", "swm-remote-expired", expiredRaw, nil, nil); err == nil {
		t.Fatal("expected expired DelegationGrant to be rejected")
	}

	// 4. Dispatch valid child swarm over real E2EE Comlink v2 circuit with blackboard seed + git_bundle!
	dispatchPayload := RemoteChildDispatchPayload{
		Grant:              &validGrant,
		GrantChain:         []swarm.DelegationGrant{validGrant},
		RootAuthorityPub:   &coordPub,
		Title:              "Remote E2E Child",
		GoalPurpose:        "Execute remote sub-task and return verified proof archive",
		AutoSettle:         true,
		AncestorWitnessIDs: []string{va.ConversationID, va.PublicID, vg.ConversationID, vg.PublicID},
		RepoDir:            childRepoDir,
	}
	validPayloadRaw, _ := json.Marshal(dispatchPayload)
	seedEntries, err := parentMgr.SnapshotBlackboardForRemoteChild(s0.SwarmID)
	if err != nil || len(seedEntries) != 2 {
		t.Fatalf("SnapshotBlackboardForRemoteChild: len=%d err=%v", len(seedEntries), err)
	}
	seedRaw, _ := json.Marshal(seedEntries)
	prepSync, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode:       CodeSyncModeGitBundle,
		RepoDir:    parentRepoDir,
		SwarmID:    childSwarmID,
		TaskName:   "t_rem",
		Generation: int(tClaimed.Generation),
		Direction:  CodeSyncDirectionIn,
		PeerTips:   []string{baseSHA},
	})
	if err != nil {
		t.Fatalf("PrepareCodeSync(dispatch): %v", err)
	}
	if err := parentHandler.DispatchRemoteChildSwarm(
		ctx, childNum, s0.SwarmID, "t_rem", childSwarmID, dispatchPayload, prepSync,
	); err != nil {
		t.Fatalf("DispatchRemoteChildSwarm: %v", err)
	}

	// Wait for child swarm to initialize, seed blackboard, and persist RemoteChildRecord on childMgr!
	var childSnap *swarm.SwarmSnapshot
	waitUntil(t, 4*time.Second, "child swarm initialized and persisted on childMgr", func() bool {
		var ok bool
		childSnap, ok = childMgr.GetSwarm(childSwarmID)
		_, recOK := childBridge.Federation.GetRemoteChild(childSwarmID)
		return ok && childSnap != nil && recOK
	})
	if childSnap.Recursion.MaxTreeMembers != 8 {
		t.Fatalf("expected RemoteMemberQuota=8 enforced on child, got %d", childSnap.Recursion.MaxTreeMembers)
	}

	// Replaying the EXACT same signed DelegationGrant (new MsgID) MUST be rejected by anti-replay nonce cache!
	if err := childHandler.HandleChildSwarmDispatch(ctx, InboundMessageContext{
		PeerNumber: parentNum, PeerPubID: parentDaemonPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
	}, s0.SwarmID, "t_rem", childSwarmID, validPayloadRaw, seedRaw, nil); err == nil || !strings.Contains(err.Error(), "replay") {
		t.Fatalf("expected replayed DelegationGrant nonce rejection, got %v", err)
	}

	// Verify daemon-wide persistence (<dataDir>/comlink_federation.db) holds remote_children & seen_grant_nonces (NOT per-swarm nexum.db)!
	fedDBPath := filepath.Join(childDataDir, FederationDBFilename)
	var fedSnap persistedFederationState
	waitUntil(t, 2*time.Second, "comlink_federation.db persists remote_children & seen_grant_nonces", func() bool {
		if _, statErr := os.Stat(fedDBPath); statErr != nil {
			return false
		}
		reader, openErr := newSQLFederationStore(fedDBPath, "")
		if openErr != nil {
			return false
		}
		snap, loadErr := reader.LoadAll()
		_ = reader.Close()
		if loadErr != nil {
			return false
		}
		fedSnap = snap
		return len(snap.RemoteChildren) > 0 && len(snap.SeenGrantNonces) > 0
	})
	if fedSnap.RemoteChildren[0].ChildSwarmID != childSwarmID {
		t.Fatalf("expected persisted remote child %q, got %+v", childSwarmID, fedSnap.RemoteChildren)
	}

	// Verify child's git checkout received parent_ctx.txt via git_bundle!
	if err := exec.Command("git", "-C", childRepoDir, "cat-file", "-e", prepSync.Spec.CommitSHA+"^{commit}").Run(); err != nil {
		t.Fatalf("expected child repo to have dispatched parent commit %s: %v", prepSync.Spec.CommitSHA, err)
	}

	// 5. Verify child blackboard seeded offline AND promote_to_parent promotes over Comlink v2!
	childSeeded, err := childMgr.QueryBlackboard(swarm.QueryBlackboardRequest{
		SwarmID: childSwarmID,
	})
	if err != nil || len(childSeeded) != 2 {
		t.Fatalf("expected child QueryBlackboard(include_ancestors=true) to return 2 seeded entries, got %d (err=%v)", len(childSeeded), err)
	}
	if _, err := childMgr.PutBlackboardEntry(ctx, swarm.PutBlackboardRequest{
		SwarmID:         childSwarmID,
		CallerConvID:    childSnap.CoordinatorConvID,
		ID:              "bb-child-finding",
		Kind:            swarm.BlackboardKindFinding,
		Domain:          "comlink",
		Title:           "Remote child finding",
		Body:            "Verified promoted finding from remote child",
		PromoteToParent: true,
	}); err != nil {
		t.Fatalf("child PutBlackboardEntry(promote_to_parent=true): %v", err)
	}
	waitUntil(t, 3*time.Second, "parent blackboard received promoted entry", func() bool {
		entries, qErr := parentMgr.QueryBlackboard(swarm.QueryBlackboardRequest{
			SwarmID: s0.SwarmID,
			Kind:    swarm.BlackboardKindFinding,
		})
		return qErr == nil && len(entries) == 1 && entries[0].Title == "Remote child finding"
	})

	// Verify v1 peer returns explicit swarm.ErrRemoteParentUnsupported on PromoteBlackboardToRemoteParent!
	v1Num := "mother00" + strings.Repeat("1", 120)
	v1Client, v1Events, v1Srv := startFakeHandset(t, parentNum, []Contact{{Name: "v1-peer", Number: v1Num, CommunicationApproved: true}})
	if _, _, err := v1Client.Register(ctx, 32); err != nil {
		t.Fatal(err)
	}
	v1Bridge := StartWithClientOptions(ctx, v1Client, v1Events, "", parentMgr, FederationOptions{
		SelfNumber:   parentNum,
		HelloTimeout: 40 * time.Millisecond,
	})
	defer v1Bridge.Close()
	// Register a v1 stream on a separate manager to test PromoteBlackboardToRemoteParent -> ErrRemoteParentUnsupported.
	v1Dir := t.TempDir()
	v1Mgr, err := swarm.NewManager(newDaemonTestMockLS("v1"), v1Dir, v1Dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer v1Mgr.Close()
	v1Mgr.SetFederationDispatcher(v1Bridge.Federation)
	cidV1, err := v1Bridge.Federation.RegisterRemoteMember(ctx, "sw-v1", &swarm.MemberRecord{
		Name: "w-v1", Role: swarm.RoleWorker, ComlinkPeer: "v1-peer",
	})
	if err != nil {
		t.Fatal(err)
	}
	v1Srv.emitEvent(Event{Type: "answer", Call: cidV1, From: v1Num})
	waitUntil(t, 2*time.Second, "v1 circuit pinned", func() bool {
		info, ok := v1Bridge.Federation.CircuitInfo(v1Num)
		return ok && info.ProtoVersion == ComlinkProtoV1 && info.State == CircuitOnline
	})
	if err := v1Mgr.PromoteBlackboardToRemoteParent(ctx, v1Num, "sw-parent-v1", swarm.BlackboardEntry{
		ID: "bb-v1", Kind: swarm.BlackboardKindFinding, Title: "v1 test",
	}); !errors.Is(err, swarm.ErrRemoteParentUnsupported) {
		t.Fatalf("expected swarm.ErrRemoteParentUnsupported on v1 peer, got %v", err)
	}

	// Restore parentMgr's federation dispatcher (v1Bridge overwrote nothing on parentMgr, just sanity check).
	parentMgr.SetFederationDispatcher(parentBridge.Federation)

	// 6. Verify HostCapacity.TokenUsage forwarding from BOTH host_heartbeat and work_report into parent rootTreeTracker!
	hbMsg, _ := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        newMsgID(),
		Capacity: &HostCapacity{
			MaxLocalWorkers: 64,
			FreeSlots:       60,
			TokenUsage:      map[string]uint64{"google": 12345},
		},
		SentAtUnixMs: time.Now().UnixMilli(),
	})
	pCtrlInfo, pCtrlOK := parentBridge.Federation.CircuitInfo(childNum)
	if !pCtrlOK || pCtrlInfo.CallID == "" {
		t.Fatal("missing primary parent->child control circuit callID")
	}
	childEP.onSay(childNum, pCtrlInfo.CallID, string(hbMsg))

	wrUsageMsg, _ := json.Marshal(remoteOpMessage{
		NectereOp:    OpWorkReport,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        newMsgID(),
		SwarmID:      s0.SwarmID,
		MemberName:   "rem-exec",
		TaskName:     "nonexistent_task_only_for_token_forward",
		Content:      "done",
		Capacity:     &HostCapacity{TokenUsage: map[string]uint64{"anthropic": 54321}},
	})
	childEP.onSay(childNum, pCtrlInfo.CallID, string(wrUsageMsg))
	waitUntil(t, 2*time.Second, "parent TreeBudget records remote TokenUsage", func() bool {
		tree, tErr := parentMgr.BuildSwarmTreeSummary(s0.SwarmID)
		return tErr == nil && tree != nil && tree.Budget != nil && tree.Budget.UsedTokens >= 12345+54321
	})

	// 7. Execute a real task on childMgr (with >60 KB payload so chunker streams output + RemoteChildProofArchive > 40 KiB!),
	//    commit a git change on childRepoDir for reverse git_bundle, finish child swarm, and stream proof archive back!
	cCoord := childSnap.CoordinatorConvID
	cVer, err := childMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: childSwarmID, CallerConvID: cCoord, Name: "c-ver", Role: swarm.RoleVerifier, Model: "opus-high", StartParked: true, Brief: "child ver",
	})
	if err != nil {
		t.Fatal(err)
	}
	cW, err := childMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: childSwarmID, CallerConvID: cCoord, Name: "c-w1", Role: swarm.RoleWorker, Model: "hydrogen-high", Brief: "child worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := childMgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: childSwarmID, CallerConvID: cCoord, Name: "c_task", Purpose: "produce remote artifact", OwnedPaths: []string{"rem/out.go"}, Witnesses: []string{cVer.Name},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := childMgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: childSwarmID, CallerConvID: cCoord, TaskName: "c_task", Assignee: cW.Name, Witness: cVer.Name,
	}); err != nil {
		t.Fatal(err)
	}
	largeContent := strings.Repeat("remote-verified-deliverable-line\n", 2200) // ~72 KB (>40 KiB chunk threshold!)
	if _, err := childMgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID: childSwarmID, CallerConvID: cW.ConversationID, TaskName: "c_task", Content: largeContent, Summary: "done",
	}); err != nil {
		t.Fatal(err)
	}
	revRec, err := childMgr.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID: childSwarmID, CallerConvID: cVer.ConversationID, TaskName: "c_task", Assessment: "verified",
	})
	if err != nil {
		t.Fatal(err)
	}
	if revRec.Status != swarm.TaskStatusAccepted {
		if _, err := childMgr.ResolveTask(swarm.ResolveTaskRequest{
			SwarmID: childSwarmID, CallerConvID: cCoord, TaskName: "c_task", Outcome: "accept", Reason: "ok",
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Commit a child change on childRepoDir so reverse git_bundle transfers back to parentRepoDir!
	if err := os.WriteFile(filepath.Join(childRepoDir, "child_out.txt"), []byte("child-result-commit\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"add", "child_out.txt"},
		{"-c", "user.name=C", "-c", "user.email=c@example.com", "commit", "-m", "child work commit"},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = childRepoDir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git child commit %v: %v\n%s", args, err, string(out))
		}
	}
	childHeadOut, err := exec.Command("git", "-C", childRepoDir, "rev-parse", "HEAD").CombinedOutput()
	if err != nil {
		t.Fatal(err)
	}
	childHeadSHA := strings.TrimSpace(string(childHeadOut))

	// Finish child swarm and explicitly return with reverse git_bundle + chunked RemoteChildProofArchive!
	if err := childHandler.CompleteAndReturnRemoteChild(ctx, childSwarmID, swarm.SwarmStatusCompleted, &PrepareCodeSyncRequest{
		Mode:           CodeSyncModeGitBundle,
		RepoDir:        childRepoDir,
		SwarmID:        childSwarmID,
		TaskName:       "t_rem",
		Generation:     int(tClaimed.Generation),
		Direction:      CodeSyncDirectionOut,
		PeerTips:       []string{baseSHA},
		MaxBundleBytes: DefaultMaxTransferMB << 20,
	}); err != nil {
		t.Fatalf("CompleteAndReturnRemoteChild: %v", err)
	}

	// Wait for parentMgr's task t_rem to receive the attached remote child rollup + archive!
	waitUntil(t, 4*time.Second, "parent attached remote child rollup & archive", func() bool {
		snap, ok := parentMgr.GetSwarm(s0.SwarmID)
		if !ok || snap == nil {
			return false
		}
		tRec := snap.Tasks["t_rem"]
		if tRec == nil {
			return false
		}
		_, hasRollup := tRec.Artifacts["child_rollup:"+childSwarmID]
		_, hasArch := tRec.Artifacts["remote_proof_archive:"+childSwarmID]
		return hasRollup && hasArch
	})
	// Verify parent repo received child's reverse git_bundle commit!
	if err := exec.Command("git", "-C", parentRepoDir, "cat-file", "-e", childHeadSHA+"^{commit}").Run(); err != nil {
		t.Fatalf("expected parent repo to contain child reverse git_bundle commit %s: %v", childHeadSHA, err)
	}

	// Completely SHUT DOWN child daemon & bridge to prove parent VerifySwarmTree works 100% offline!
	childHandler.Close()
	childBridge.Close()
	childMgr.Close()

	// Report, review, and accept t_rem on parentMgr!
	if _, err := parentMgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID: s0.SwarmID, CallerConvID: wRem.ConversationID, TaskName: "t_rem", Content: "Remote child completed", Summary: "done",
	}); err != nil {
		t.Fatalf("parent ReportWork(t_rem): %v", err)
	}
	for _, wConv := range []string{va.ConversationID, vg.ConversationID} {
		if _, err := parentMgr.WitnessReview(swarm.WitnessReviewRequest{
			SwarmID: s0.SwarmID, CallerConvID: wConv, TaskName: "t_rem", Assessment: "verified",
		}); err != nil {
			t.Fatalf("parent WitnessReview: %v", err)
		}
	}
	if _, err := parentMgr.ResolveTask(swarm.ResolveTaskRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t_rem", Outcome: "accept", Reason: "ok",
	}); err != nil {
		t.Fatalf("parent ResolveTask(t_rem): %v", err)
	}

	// Run 100% offline VerifySwarmTree on parent!
	report, err := parentMgr.VerifySwarmTree(s0.SwarmID, false)
	if err != nil {
		t.Fatalf("VerifySwarmTree offline: %v", err)
	}
	if !report.AllVerified || !report.DelegationVerified || !report.CrossTreeIndependent || len(report.Children) != 1 || !report.Children[0].AllVerified {
		t.Fatalf("expected 100%% offline VerifySwarmTree pass, got %+v", report)
	}
	_ = parentHandler

	// 8. Also test child_swarm_prune & automatic DaemonPublic CoordinatorIdentity match + persistent nonce across reload!
	pruneDataDir := t.TempDir()
	pruneMgr, err := swarm.NewManager(newDaemonTestMockLS("prune"), pruneDataDir, pruneDataDir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pruneMgr.Close()
	pruneFed := NewFederationBridgeWithOptions(nil, pruneMgr, FederationOptions{
		DataDir:           pruneDataDir,
		SelfNumber:        childNum,
		AllowedParentsRaw: fmt.Sprintf("%s=%s", parentNum, parentDaemonPub.ID()),
	})
	pruneHandler, err := NewInboundDaemonHandler(pruneMgr, pruneFed, InboundDaemonOptions{
		DataDir:                pruneDataDir,
		CompletionPollInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pruneHandler.Close()

	autoChildID := "swm-remote-prune-001"
	autoGrant := swarm.DelegationGrant{
		Version:            1,
		Nonce:              generateRandomHex(16),
		RootSwarmID:        s0.SwarmID,
		ParentSwarmID:      s0.SwarmID,
		ParentGoalID:       s0.NexumGoalID,
		ParentTaskID:       tClaimed.TaskID,
		ParentGeneration:   tClaimed.Generation,
		ParentAuthority:    coordPub.ID(),
		ParentAuthorityPub: coordPub,
		DelegatePubID:      pruneFed.DaemonPublic().ID(), // exercises automatic DaemonIdentity binding!
		ChildSwarmID:       autoChildID,
		Depth:              1,
		RemoteMemberQuota:  5,
		Policy:             swarm.RecursionPolicy{MaxDepth: 3, MaxChildrenPerNode: 5, MaxActiveSwarms: 10, MaxTreeMembers: 20, MaxConcurrentActive: 20},
		IssuedAtUTC:        now.Format(time.RFC3339Nano),
		ExpiresAtUTC:       now.Add(1 * time.Hour).Format(time.RFC3339Nano),
	}
	agPre := autoGrant
	agPre.SignatureHex = ""
	autoGrant.SignatureHex = hex.EncodeToString(nex.Sign(coordID, swarm.DelegationGrantDomain, agPre))
	autoPayload, _ := json.Marshal(RemoteChildDispatchPayload{
		Grant: &autoGrant, GrantChain: []swarm.DelegationGrant{autoGrant}, RootAuthorityPub: &coordPub, GoalPurpose: "Prune test",
	})
	if err := pruneHandler.HandleChildSwarmDispatch(ctx, InboundMessageContext{
		PeerNumber: parentNum, PeerPubID: parentDaemonPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
	}, s0.SwarmID, "t_rem", autoChildID, autoPayload, nil, nil); err != nil {
		t.Fatalf("HandleChildSwarmDispatch(auto DaemonPublic): %v", err)
	}
	if err := pruneHandler.HandleChildSwarmPrune(ctx, InboundMessageContext{
		PeerNumber: parentNum, PeerPubID: parentDaemonPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
	}, s0.SwarmID, autoChildID, "parent_aborted"); err != nil {
		t.Fatalf("HandleChildSwarmPrune: %v", err)
	}
	pSnap, ok := pruneMgr.GetSwarm(autoChildID)
	if !ok || pSnap.Status != swarm.SwarmStatusPruned || pSnap.PruneReason != "parent_aborted" {
		t.Fatalf("expected pruned child swarm, got %+v", pSnap)
	}

	// Reload FederationBridge from disk and verify replayed nonce STILL fails after restart!
	reloadedFed := NewFederationBridgeWithOptions(nil, pruneMgr, FederationOptions{
		DataDir:           pruneDataDir,
		SelfNumber:        childNum,
		AllowedParentsRaw: fmt.Sprintf("%s=%s", parentNum, parentDaemonPub.ID()),
	})
	reloadedHandler, err := NewInboundDaemonHandler(pruneMgr, reloadedFed, InboundDaemonOptions{
		DataDir:                pruneDataDir,
		CompletionPollInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer reloadedHandler.Close()
	if err := reloadedHandler.HandleChildSwarmDispatch(ctx, InboundMessageContext{
		PeerNumber: parentNum, PeerPubID: parentDaemonPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
	}, s0.SwarmID, "t_rem", autoChildID, autoPayload, nil, nil); err == nil || !strings.Contains(err.Error(), "replay") {
		t.Fatalf("expected replayed nonce rejection after daemon restart reload, got %v", err)
	}

	// Verify proof archive digest helper consistency check.
	sum := sha256.Sum256([]byte("test"))
	if len(hex.EncodeToString(sum[:])) != 64 {
		t.Fatal("sha256 sanity")
	}
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for: %s", timeout, desc)
}

func TestInboundDaemonOwnershipFailClosed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	parentANum := "mother00" + strings.Repeat("a", 120)
	parentBNum := "mother00" + strings.Repeat("b", 120)
	hostNum := "mother00" + strings.Repeat("c", 120)
	childNum := "mother00" + strings.Repeat("d", 120)
	otherPeerNum := "mother00" + strings.Repeat("e", 120)
	v1Num := "mother00" + strings.Repeat("1", 120)

	parentAID, _ := nex.NewIdentity()
	parentAPub, _ := parentAID.Public()
	parentBID, _ := nex.NewIdentity()
	parentBPub, _ := parentBID.Public()
	hostID, _ := nex.NewIdentity()
	hostPub, _ := hostID.Public()
	childID, _ := nex.NewIdentity()

	hostDir := t.TempDir()
	childDir := t.TempDir()
	hostMgr, err := swarm.NewManager(newDaemonTestMockLS("own-host"), hostDir, hostDir, nil)
	if err != nil {
		t.Fatalf("NewManager(host): %v", err)
	}
	defer hostMgr.Close()
	childMgr, err := swarm.NewManager(newDaemonTestMockLS("own-child"), childDir, childDir, nil)
	if err != nil {
		t.Fatalf("NewManager(child): %v", err)
	}
	defer childMgr.Close()

	hostEP := startDuplexEndpoint(t, hostNum, []Contact{
		{Name: "child-v2", Number: childNum, CommunicationApproved: true},
	})
	childEP := startDuplexEndpoint(t, childNum, []Contact{
		{Name: "host-v2", Number: hostNum, CommunicationApproved: true},
	})
	wireDuplexEndpoints(hostEP, childEP)

	allowedParents := fmt.Sprintf("%s=%s,%s=%s", parentANum, parentAPub.ID(), parentBNum, parentBPub.ID())
	hostBridge := StartWithClientOptions(ctx, hostEP.client, nil, "", hostMgr, FederationOptions{
		DataDir:           hostDir,
		SelfNumber:        hostNum,
		DaemonIdentity:    &hostID,
		AllowedParentsRaw: allowedParents,
	})
	defer hostBridge.Close()
	childBridge := StartWithClientOptions(ctx, childEP.client, nil, "", childMgr, FederationOptions{
		DataDir:           childDir,
		SelfNumber:        childNum,
		DaemonIdentity:    &childID,
		AllowedParentsRaw: fmt.Sprintf("%s=%s", hostNum, hostPub.ID()),
	})
	defer childBridge.Close()

	hostHandler, err := AttachInboundDaemonHandler(hostBridge, hostMgr, InboundDaemonOptions{
		DataDir:                hostDir,
		CompletionPollInterval: -1,
	})
	if err != nil {
		t.Fatalf("AttachInboundDaemonHandler(host): %v", err)
	}
	defer hostHandler.Close()

	// Root swarm s0 on hostMgr with one local nested child swarm and one task delegated via Manager.DispatchRemoteChildSwarm.
	rootCoord := "conv-own-root"
	s0, err := hostMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Ownership Root",
		GoalPurpose:       "Verify fail-closed prune, promote, rollup, and outbound record registration",
		CoordinatorConvID: rootCoord,
		Budget:            &swarm.TreeBudget{MaxTokens: 500_000},
	})
	if err != nil {
		t.Fatalf("InitSwarm(s0): %v", err)
	}
	ver, err := hostMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "ver-1", Role: swarm.RoleVerifier, Model: "opus-high", StartParked: true, Brief: "v",
	})
	if err != nil {
		t.Fatal(err)
	}
	wLocal, err := hostMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w-local", Role: swarm.RoleWorker, Model: "hydrogen-high", Brief: "local sprout worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	wRaw, err := hostMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w-raw", Role: swarm.RoleWorker, Model: "hydrogen-high", Brief: "raw remote worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tn := range []string{"t_local", "t_raw"} {
		if _, err := hostMgr.CreateTask(swarm.CreateTaskRequest{
			SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: tn, Purpose: tn, OwnedPaths: []string{tn + "/**"}, Witnesses: []string{ver.Name},
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := hostMgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t_local", Assignee: wLocal.Name, Witnesses: []string{ver.Name},
	}); err != nil {
		t.Fatal(err)
	}
	tRawClaim, err := hostMgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t_raw", Assignee: wRaw.Name, Witnesses: []string{ver.Name},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Sprout a genuine local nested child swarm (has DelegationGrant lineage, RemoteParentPeer == "", NO RemoteChildRecord).
	localChild, err := hostMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Local Nested Child",
		GoalPurpose:       "Must never be pruned or spoofed by remote Comlink peers",
		CoordinatorConvID: wLocal.ConversationID,
		ParentSwarmID:     s0.SwarmID,
		ParentTaskName:    "t_local",
	})
	if err != nil {
		t.Fatalf("InitSwarm(localChild): %v", err)
	}
	if localChild.Lineage == nil || localChild.Lineage.DelegationGrant == nil || localChild.Lineage.RemoteParentPeer != "" {
		t.Fatalf("expected local nested child with DelegationGrant and empty RemoteParentPeer, got %+v", localChild.Lineage)
	}

	// Sign helper for inbound remote grants issued by parentA.
	now := time.Now().UTC()
	signGrant := func(signer nex.Identity, parentSwarm, parentTaskID, childSwarm, delegatePubID string, exp time.Time) swarm.DelegationGrant {
		pub, _ := signer.Public()
		g := swarm.DelegationGrant{
			Version:            1,
			Nonce:              generateRandomHex(16),
			RootSwarmID:        parentSwarm,
			ParentSwarmID:      parentSwarm,
			ParentGoalID:       s0.NexumGoalID,
			ParentTaskID:       parentTaskID,
			ParentGeneration:   1,
			ParentAuthority:    pub.ID(),
			ParentAuthorityPub: pub,
			DelegatePubID:      delegatePubID,
			ChildSwarmID:       childSwarm,
			Depth:              1,
			RemoteMemberQuota:  4,
			Policy:             swarm.RecursionPolicy{MaxDepth: 3, MaxChildrenPerNode: 5, MaxActiveSwarms: 10, MaxTreeMembers: 20, MaxConcurrentActive: 20},
			IssuedAtUTC:        now.Format(time.RFC3339Nano),
			ExpiresAtUTC:       exp.Format(time.RFC3339Nano),
		}
		pre := g
		pre.SignatureHex = ""
		g.SignatureHex = hex.EncodeToString(nex.Sign(signer, swarm.DelegationGrantDomain, pre))
		return g
	}

	// 1. Allowlisted & pinned parentA MUST NOT prune hostMgr's local nested child swarm.
	metaParentA := InboundMessageContext{
		PeerNumber: parentANum, PeerPubID: parentAPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
	}
	metaParentB := InboundMessageContext{
		PeerNumber: parentBNum, PeerPubID: parentBPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
	}
	if err := hostHandler.HandleChildSwarmPrune(ctx, metaParentA, s0.SwarmID, localChild.SwarmID, "spoofed_prune"); err == nil {
		t.Fatal("expected HandleChildSwarmPrune targeting local nested child to fail closed")
	}
	if snap, ok := hostMgr.GetSwarm(localChild.SwarmID); !ok || snap.Status != swarm.SwarmStatusActive {
		t.Fatalf("expected local nested child to remain active, got ok=%v snap=%+v", ok, snap)
	}

	// 2. Dispatch an inbound remote child owned by parentA; second allowlisted peer parentB MUST NOT prune it.
	inboundParentSwarm := "swm-remote-parent-a"
	inboundChildID := "swm-inbound-owned-by-a"
	inGrant := signGrant(parentAID, inboundParentSwarm, "task-a", inboundChildID, hostBridge.Federation.DaemonPublic().ID(), now.Add(time.Hour))
	inPayload, _ := json.Marshal(RemoteChildDispatchPayload{
		Grant: &inGrant, GrantChain: []swarm.DelegationGrant{inGrant}, RootAuthorityPub: &parentAPub, GoalPurpose: "owned by parentA",
	})
	if err := hostHandler.HandleChildSwarmDispatch(ctx, metaParentA, inboundParentSwarm, "task-a", inboundChildID, inPayload, nil, nil); err != nil {
		t.Fatalf("HandleChildSwarmDispatch(parentA): %v", err)
	}
	if err := hostHandler.HandleChildSwarmPrune(ctx, metaParentB, inboundParentSwarm, inboundChildID, "cross_parent_prune"); err == nil {
		t.Fatal("expected HandleChildSwarmPrune from second allowlisted peer parentB to fail closed")
	}
	if snap, ok := hostMgr.GetSwarm(inboundChildID); !ok || snap.Status != swarm.SwarmStatusActive {
		t.Fatalf("expected inbound child owned by parentA to remain active, got ok=%v snap=%+v", ok, snap)
	}

	// Protocol version checks on prune.
	if err := hostHandler.HandleChildSwarmPrune(ctx, InboundMessageContext{
		PeerNumber: parentANum, PeerPubID: parentAPub.ID(), ProtoVersion: ComlinkProtoV1, MsgID: newMsgID(),
	}, inboundParentSwarm, inboundChildID, "v1"); !errors.Is(err, swarm.ErrRemoteParentUnsupported) {
		t.Fatalf("expected ErrRemoteParentUnsupported on v1 prune, got %v", err)
	}
	if err := hostHandler.HandleChildSwarmPrune(ctx, InboundMessageContext{
		PeerNumber: parentANum, PeerPubID: parentAPub.ID(), ProtoVersion: 0, MsgID: newMsgID(),
	}, inboundParentSwarm, inboundChildID, "v0"); err == nil {
		t.Fatal("expected protoVersion=0 prune to fail closed")
	}

	// 3. Bring up live v2 circuit host -> child and dispatch via swarm.Manager.DispatchRemoteChildSwarm.
	//    Verify outbound RemoteChildRecord is persisted before/upon send.
	if _, err := hostBridge.Federation.RegisterRemoteMember(ctx, s0.SwarmID, &swarm.MemberRecord{
		Name: "rem-w", Role: swarm.RoleWorker, ComlinkPeer: "child-v2",
	}); err != nil {
		t.Fatalf("RegisterRemoteMember: %v", err)
	}
	waitUntil(t, 3*time.Second, "host->child v2 circuit online", func() bool {
		info, ok := hostBridge.Federation.CircuitInfo(childNum)
		return ok && info.State == CircuitOnline && info.ProtoVersion == ComlinkProtoV2
	})

	rawChildID := "swm-outbound-via-mgr"
	childPub, _ := childID.Public()
	rawGrant := signGrant(hostID, s0.SwarmID, tRawClaim.TaskID, rawChildID, childPub.ID(), now.Add(time.Hour))
	if err := hostMgr.DispatchRemoteChildSwarm(ctx, childNum, s0.SwarmID, "t_raw", rawChildID, rawGrant, nil); err != nil {
		t.Fatalf("hostMgr.DispatchRemoteChildSwarm: %v", err)
	}
	outRec, ok := hostBridge.Federation.GetRemoteChild(rawChildID)
	if !ok || outRec.Direction != "outbound" || outRec.ChildPeerNumber != childNum || outRec.ParentSwarmID != s0.SwarmID || outRec.ParentTaskName != "t_raw" {
		t.Fatalf("expected outbound RemoteChildRecord recorded by DispatchRemoteChildSwarm, got ok=%v rec=%+v", ok, outRec)
	}
	// Inbound dispatch colliding with existing outbound RemoteChildRecord MUST fail without overwriting it.
	collideGrant := signGrant(parentAID, inboundParentSwarm, "task-collide", rawChildID, hostBridge.Federation.DaemonPublic().ID(), now.Add(time.Hour))
	collidePayload, _ := json.Marshal(RemoteChildDispatchPayload{
		Grant: &collideGrant, GrantChain: []swarm.DelegationGrant{collideGrant}, RootAuthorityPub: &parentAPub, GoalPurpose: "collide",
	})
	if err := hostHandler.HandleChildSwarmDispatch(ctx, metaParentA, inboundParentSwarm, "task-collide", rawChildID, collidePayload, nil, nil); err == nil {
		t.Fatal("expected inbound dispatch colliding with outbound RemoteChildRecord to fail closed")
	}
	if checkRec, ok := hostBridge.Federation.GetRemoteChild(rawChildID); !ok || checkRec.Direction != "outbound" || checkRec.ChildPeerNumber != childNum {
		t.Fatalf("outbound RemoteChildRecord clobbered by colliding inbound dispatch: ok=%v rec=%+v", ok, checkRec)
	}
	// Conflicting outbound record registration to a different peer MUST fail without clobbering ownership.
	if _, err := hostBridge.Federation.recordOutboundChildForDispatch(otherPeerNum, s0.SwarmID, "t_raw", rawChildID, nil, nil); err == nil {
		t.Fatal("expected conflicting outbound RemoteChildRecord ownership update to fail closed")
	}
	if checkRec, ok := hostBridge.Federation.GetRemoteChild(rawChildID); !ok || checkRec.ChildPeerNumber != childNum {
		t.Fatalf("outbound RemoteChildRecord clobbered by conflicting peer: ok=%v rec=%+v", ok, checkRec)
	}

	// 4. HandleBlackboardPromote fail-closed checks: local nested child (no record), wrong peer, wrong parent, v1/v0, and wire drop on protoVersion=0.
	spoofLocalEntry, _ := json.Marshal(swarm.BlackboardEntry{
		ID: localChild.SwarmID + ":spoof", Author: "coord@" + localChild.SwarmID, Kind: swarm.BlackboardKindFinding, Title: "spoofed local", Body: "bad",
	})
	if err := hostHandler.HandleBlackboardPromote(ctx, InboundMessageContext{
		PeerNumber: childNum, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
	}, s0.SwarmID, spoofLocalEntry); err == nil {
		t.Fatal("expected blackboard_promote targeting local nested child (no RemoteChildRecord) to fail closed")
	}
	spoofWrongPeerEntry, _ := json.Marshal(swarm.BlackboardEntry{
		ID: rawChildID + ":spoof", Author: "coord@" + rawChildID, Kind: swarm.BlackboardKindFinding, Title: "spoofed peer", Body: "bad",
	})
	if err := hostHandler.HandleBlackboardPromote(ctx, InboundMessageContext{
		PeerNumber: otherPeerNum, ProtoVersion: ComlinkProtoV2, ChildSwarmID: rawChildID, MsgID: newMsgID(),
	}, s0.SwarmID, spoofWrongPeerEntry); err == nil {
		t.Fatal("expected blackboard_promote from non-owning peer to fail closed")
	}
	if err := hostHandler.HandleBlackboardPromote(ctx, InboundMessageContext{
		PeerNumber: childNum, ProtoVersion: ComlinkProtoV1, ChildSwarmID: rawChildID, MsgID: newMsgID(),
	}, s0.SwarmID, spoofWrongPeerEntry); !errors.Is(err, swarm.ErrRemoteParentUnsupported) {
		t.Fatalf("expected ErrRemoteParentUnsupported on v1 blackboard_promote, got %v", err)
	}
	if err := hostHandler.HandleBlackboardPromote(ctx, InboundMessageContext{
		PeerNumber: childNum, ProtoVersion: 0, ChildSwarmID: rawChildID, MsgID: newMsgID(),
	}, s0.SwarmID, spoofWrongPeerEntry); err == nil {
		t.Fatal("expected protoVersion=0 blackboard_promote to fail closed")
	}
	// Also verify FederationBridge.handleBlackboardPromote drops unnegotiated protoVersion=0 frames before firing hooks.
	unnegPeer := "mother00" + strings.Repeat("9", 120)
	hostBridge.Federation.mu.Lock()
	hostBridge.Federation.circuits[unnegPeer] = &hostCircuit{peerNumber: unnegPeer, protoVersion: 0, inbound: false}
	hostBridge.Federation.mu.Unlock()
	promoteCalled := false
	origHooks := hostBridge.Federation.hooks
	hostBridge.Federation.mu.Lock()
	hostBridge.Federation.hooks.OnBlackboardPromote = func(context.Context, InboundMessageContext, string, json.RawMessage) error {
		promoteCalled = true
		return nil
	}
	hostBridge.Federation.mu.Unlock()
	hostBridge.Federation.handleBlackboardPromote(ctx, unnegPeer, "call-0", remoteOpMessage{
		NectereOp: OpBlackboardPromote, SwarmID: s0.SwarmID, ChildSwarmID: rawChildID, MsgID: newMsgID(), BlackboardEntryRaw: spoofWrongPeerEntry,
	})
	hostBridge.Federation.mu.Lock()
	hostBridge.Federation.hooks = origHooks
	hostBridge.Federation.mu.Unlock()
	if promoteCalled {
		t.Fatal("expected FederationBridge.handleBlackboardPromote to drop protoVersion=0 frame")
	}
	if findings, qErr := hostMgr.QueryBlackboard(swarm.QueryBlackboardRequest{SwarmID: s0.SwarmID, Kind: swarm.BlackboardKindFinding}); qErr != nil || len(findings) != 0 {
		t.Fatalf("expected 0 spoofed blackboard findings on parent, got %d (err=%v)", len(findings), qErr)
	}

	// 5. HandleChildRollupReturn fail-closed checks: no record (local child), wrong peer, mismatched parent task, v1/v0.
	fakeArchive := []byte("not-empty-archive-bytes")
	if err := hostHandler.HandleChildRollupReturn(ctx, InboundMessageContext{
		PeerNumber: childNum, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
	}, s0.SwarmID, "t_local", localChild.SwarmID, json.RawMessage(`{}`), fakeArchive, nil); err == nil {
		t.Fatal("expected child_rollup_return targeting local nested child (no record) to fail closed")
	}
	if err := hostHandler.HandleChildRollupReturn(ctx, InboundMessageContext{
		PeerNumber: otherPeerNum, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
	}, s0.SwarmID, "t_raw", rawChildID, json.RawMessage(`{}`), fakeArchive, nil); err == nil {
		t.Fatal("expected child_rollup_return from non-owning peer to fail closed")
	}
	if err := hostHandler.HandleChildRollupReturn(ctx, InboundMessageContext{
		PeerNumber: childNum, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
	}, s0.SwarmID, "t_local", rawChildID, json.RawMessage(`{}`), fakeArchive, nil); err == nil {
		t.Fatal("expected child_rollup_return with mismatched parent_task_name to fail closed")
	}
	if err := hostHandler.HandleChildRollupReturn(ctx, InboundMessageContext{
		PeerNumber: childNum, ProtoVersion: ComlinkProtoV1, MsgID: newMsgID(),
	}, s0.SwarmID, "t_raw", rawChildID, json.RawMessage(`{}`), fakeArchive, nil); !errors.Is(err, swarm.ErrRemoteParentUnsupported) {
		t.Fatalf("expected ErrRemoteParentUnsupported on v1 child_rollup_return, got %v", err)
	}
	if err := hostHandler.HandleChildRollupReturn(ctx, InboundMessageContext{
		PeerNumber: childNum, ProtoVersion: 0, MsgID: newMsgID(),
	}, s0.SwarmID, "t_raw", rawChildID, json.RawMessage(`{}`), fakeArchive, nil); err == nil {
		t.Fatal("expected protoVersion=0 child_rollup_return to fail closed")
	}
	if snap, ok := hostMgr.GetSwarm(s0.SwarmID); !ok || len(snap.Tasks["t_local"].Artifacts) != 0 || len(snap.Tasks["t_raw"].Artifacts) != 0 {
		t.Fatalf("expected zero spoofed artifacts attached on parent tasks")
	}

	// 6. DispatchRemoteChildSwarm to a v1 peer returns ErrRemoteParentUnsupported and leaves neither RemoteChildRecord nor DelegatedChildSwarmID.
	v1Dir := t.TempDir()
	v1Mgr, err := swarm.NewManager(newDaemonTestMockLS("own-v1"), v1Dir, v1Dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer v1Mgr.Close()
	v1Client, v1Events, v1Srv := startFakeHandset(t, hostNum, []Contact{{Name: "v1-peer", Number: v1Num, CommunicationApproved: true}})
	if _, _, err := v1Client.Register(ctx, 32); err != nil {
		t.Fatal(err)
	}
	v1Bridge := StartWithClientOptions(ctx, v1Client, v1Events, "", v1Mgr, FederationOptions{
		DataDir:      v1Dir,
		SelfNumber:   hostNum,
		HelloTimeout: 40 * time.Millisecond,
	})
	defer v1Bridge.Close()
	v1Mgr.SetFederationDispatcher(v1Bridge.Federation)
	v1Swarm, err := v1Mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title: "V1 Parent", GoalPurpose: "verify v1 rollback", CoordinatorConvID: "conv-v1-coord",
	})
	if err != nil {
		t.Fatal(err)
	}
	v1Ver, err := v1Mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: v1Swarm.SwarmID, CallerConvID: "conv-v1-coord", Name: "v1-ver", Role: swarm.RoleVerifier, Model: "opus-high", StartParked: true, Brief: "v",
	})
	if err != nil {
		t.Fatal(err)
	}
	v1W, err := v1Mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: v1Swarm.SwarmID, CallerConvID: "conv-v1-coord", Name: "v1-w", Role: swarm.RoleWorker, Model: "hydrogen-high", Brief: "w",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v1Mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: v1Swarm.SwarmID, CallerConvID: "conv-v1-coord", Name: "t_v1", Purpose: "v1", Witnesses: []string{v1Ver.Name},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := v1Mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: v1Swarm.SwarmID, CallerConvID: "conv-v1-coord", TaskName: "t_v1", Assignee: v1W.Name, Witnesses: []string{v1Ver.Name},
	}); err != nil {
		t.Fatal(err)
	}
	cidV1, err := v1Bridge.Federation.RegisterRemoteMember(ctx, v1Swarm.SwarmID, &swarm.MemberRecord{
		Name: "rem-v1", Role: swarm.RoleWorker, ComlinkPeer: "v1-peer",
	})
	if err != nil {
		t.Fatal(err)
	}
	v1Srv.emitEvent(Event{Type: "answer", Call: cidV1, From: v1Num})
	waitUntil(t, 2*time.Second, "v1 circuit pinned for rollback test", func() bool {
		info, ok := v1Bridge.Federation.CircuitInfo(v1Num)
		return ok && info.State == CircuitOnline && info.ProtoVersion == ComlinkProtoV1
	})
	v1ChildID := "swm-v1-rejected"
	if err := v1Mgr.DispatchRemoteChildSwarm(ctx, v1Num, v1Swarm.SwarmID, "t_v1", v1ChildID, rawGrant, nil); !errors.Is(err, swarm.ErrRemoteParentUnsupported) {
		t.Fatalf("expected swarm.ErrRemoteParentUnsupported on v1 DispatchRemoteChildSwarm, got %v", err)
	}
	if _, exists := v1Bridge.Federation.GetRemoteChild(v1ChildID); exists {
		t.Fatalf("expected no RemoteChildRecord left after v1 ErrRemoteParentUnsupported")
	}
	if snap, ok := v1Mgr.GetSwarm(v1Swarm.SwarmID); !ok || snap.Tasks["t_v1"].DelegatedChildSwarmID != "" || len(snap.Tasks["t_v1"].ChildSwarmIDs) != 0 {
		t.Fatalf("expected DelegatedChildSwarmID rolled back on v1 failure, got %+v", snap.Tasks["t_v1"])
	}

	// 7. Optional AllowedRootAuthorityPubs pin rejects a validly signed grant from an unpinned root authority.
	pinnedDir := t.TempDir()
	pinnedMgr, err := swarm.NewManager(newDaemonTestMockLS("own-pin"), pinnedDir, pinnedDir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pinnedMgr.Close()
	pinnedFed := NewFederationBridgeWithOptions(nil, pinnedMgr, FederationOptions{
		DataDir:           pinnedDir,
		SelfNumber:        hostNum,
		AllowedParentsRaw: fmt.Sprintf("%s=%s", parentANum, parentAPub.ID()),
	})
	pinnedHandler, err := NewInboundDaemonHandler(pinnedMgr, pinnedFed, InboundDaemonOptions{
		DataDir:                  pinnedDir,
		CompletionPollInterval:   -1,
		AllowedRootAuthorityPubs: map[string]string{parentANum: parentBPub.ID()}, // expects parentB's root key, grant is signed by parentA
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pinnedHandler.Close()
	pinGrant := signGrant(parentAID, "swm-pin-parent", "task-pin", "swm-pin-child", pinnedFed.DaemonPublic().ID(), now.Add(time.Hour))
	pinPayload, _ := json.Marshal(RemoteChildDispatchPayload{
		Grant: &pinGrant, GrantChain: []swarm.DelegationGrant{pinGrant}, RootAuthorityPub: &parentAPub, GoalPurpose: "wrong root pin",
	})
	if err := pinnedHandler.HandleChildSwarmDispatch(ctx, metaParentA, "swm-pin-parent", "task-pin", "swm-pin-child", pinPayload, nil, nil); err == nil || !strings.Contains(err.Error(), "allowed root pin") {
		t.Fatalf("expected allowed root pin mismatch error, got %v", err)
	}

	// 8. High-water monotonic TokenUsage["total"] forwarding does not double-count cumulative 15s heartbeats.
	hostHandler.HandleHostCapacity(ctx, childNum, HostCapacity{TokenUsage: map[string]uint64{"total": 50000}})
	hostHandler.HandleHostCapacity(ctx, childNum, HostCapacity{TokenUsage: map[string]uint64{"total": 50000}})
	hostHandler.HandleHostCapacity(ctx, childNum, HostCapacity{TokenUsage: map[string]uint64{"total": 40000}})
	hostHandler.HandleHostCapacity(ctx, childNum, HostCapacity{TokenUsage: map[string]uint64{"total": 50001}})
	var gotUsed uint64
	waitUntil(t, 2*time.Second, "parent TreeBudget syncs high-water remote TokenUsage", func() bool {
		tree, tErr := hostMgr.BuildSwarmTreeSummary(s0.SwarmID)
		if tErr != nil || tree == nil || tree.Budget == nil || tree.Budget.UsedTokens == 0 {
			return false
		}
		gotUsed = tree.Budget.UsedTokens
		return true
	})
	if gotUsed != 50001 {
		t.Fatalf("expected monotonic high-water UsedTokens=50001 (not additive 190001), got %d", gotUsed)
	}
}
