package comlinkbridge

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nectere/internal/worktree"
	"github.com/WillBeebe/nexum/v2/nex"
)

type meshDuplexEndpoint struct {
	t          *testing.T
	selfNumber string
	contacts   []Contact
	client     *Client
	w          io.Writer
	mu         sync.Mutex
	seq        uint64
	nextCall   int
	calls      map[string]string // callID -> peerNumber
	peerCalls  map[string]string // peerNumber -> callID
	onSay      func(fromPeer, callID, text string)
	onRing     func(fromPeer, toPeer, callID string)
	onAnswer   func(fromPeer, callID string)
	onHangup   func(fromPeer, callID string)
}

func startMeshDuplexEndpoint(t *testing.T, selfNumber string, contacts []Contact) *meshDuplexEndpoint {
	t.Helper()
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	ep := &meshDuplexEndpoint{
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
					ep.mu.Lock()
					ep.nextCall++
					cid := fmt.Sprintf("%064x", ep.nextCall)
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

func (ep *meshDuplexEndpoint) emit(ev Event) {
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

func wireMeshDuplexEndpoints(a, b *meshDuplexEndpoint) {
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

type meshTestMockLS struct {
	mu      sync.Mutex
	prefix  string
	nextSeq int
	usage   map[string]*lsclient.TokenUsage
}

func newMeshTestMockLS(prefix string) *meshTestMockLS {
	return &meshTestMockLS{prefix: prefix, usage: make(map[string]*lsclient.TokenUsage)}
}

func (m *meshTestMockLS) GetModels(_ context.Context) ([]lsclient.ModelInfo, error) {
	return nil, nil
}
func (m *meshTestMockLS) ResolveModel(_ context.Context, query string) (lsclient.ResolvedModel, error) {
	return lsclient.ResolvedModel{Enum: query, Label: query}, nil
}
func (m *meshTestMockLS) StartCascade(_ context.Context, _ lsclient.StartCascadeParams) (string, error) {
	m.mu.Lock()
	m.nextSeq++
	id := fmt.Sprintf("conv-%s-%d", m.prefix, m.nextSeq)
	m.mu.Unlock()
	return id, nil
}
func (m *meshTestMockLS) SendUserCascadeMessage(_ context.Context, _ lsclient.SendMessageParams) error {
	return nil
}
func (m *meshTestMockLS) WaitForConversationFullyIdle(_ context.Context, _ string, _ bool) (bool, error) {
	return true, nil
}
func (m *meshTestMockLS) GetAllCascadeTrajectories(_ context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return map[string]lsclient.TrajectorySummary{}, nil
}
func (m *meshTestMockLS) GetCascadeTrajectory(_ context.Context, _ string) (*lsclient.TrajectorySnapshot, error) {
	return &lsclient.TrajectorySnapshot{}, nil
}
func (m *meshTestMockLS) HandleAskQuestion(_ context.Context, _, _ string, _ uint32, _ []lsclient.AskQuestionEntry) error {
	return nil
}
func (m *meshTestMockLS) HandlePermission(_ context.Context, _, _ string, _ uint32, _ bool, _, _ string) error {
	return nil
}
func (m *meshTestMockLS) CancelCascadeInvocation(_ context.Context, _ string, _ bool) error {
	return nil
}
func (m *meshTestMockLS) GetCascadeTokenUsage(_ context.Context, cid string) (*lsclient.TokenUsage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if u := m.usage[cid]; u != nil {
		cp := *u
		return &cp, nil
	}
	return &lsclient.TokenUsage{}, nil
}

func runMeshTestGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Mesh Test",
		"GIT_AUTHOR_EMAIL=mesh@nectere.test",
		"GIT_COMMITTER_NAME=Mesh Test",
		"GIT_COMMITTER_EMAIL=mesh@nectere.test",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func setupClonedMeshRepos(t *testing.T) (bareDir, repoA, repoB, repoUnrelated string) {
	t.Helper()
	tmp := t.TempDir()
	bareDir = filepath.Join(tmp, "origin.git")
	repoA = filepath.Join(tmp, "repoA")
	repoB = filepath.Join(tmp, "repoB")
	repoUnrelated = filepath.Join(tmp, "repoUnrelated")

	runMeshTestGit(t, tmp, "init", "--bare", "-b", "main", bareDir)
	runMeshTestGit(t, tmp, "init", "-b", "main", repoA)
	if err := os.MkdirAll(filepath.Join(repoA, "pkg"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoA, "README.md"), []byte("shared repo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoA, "pkg", "a.go"), []byte("package pkg\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoA, "pkg", "b.go"), []byte("package pkg\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runMeshTestGit(t, repoA, "add", ".")
	runMeshTestGit(t, repoA, "commit", "-m", "initial shared commit")
	runMeshTestGit(t, repoA, "remote", "add", "origin", bareDir)
	runMeshTestGit(t, repoA, "push", "origin", "HEAD:refs/heads/main")

	runMeshTestGit(t, tmp, "clone", "--origin", "origin", bareDir, repoB)

	runMeshTestGit(t, tmp, "init", "-b", "main", repoUnrelated)
	if err := os.WriteFile(filepath.Join(repoUnrelated, "other.txt"), []byte("different root\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runMeshTestGit(t, repoUnrelated, "add", ".")
	runMeshTestGit(t, repoUnrelated, "commit", "-m", "unrelated root")
	return bareDir, repoA, repoB, repoUnrelated
}

func TestWorkspaceMeshSymmetricExchangeAndPrivilegeBoundary(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, repoA, repoB, repoUnrelated := setupClonedMeshRepos(t)

	idA, err := nex.NewIdentity()
	if err != nil {
		t.Fatalf("NewIdentity A: %v", err)
	}
	pubA, err := idA.Public()
	if err != nil {
		t.Fatalf("Public A: %v", err)
	}
	idB, err := nex.NewIdentity()
	if err != nil {
		t.Fatalf("NewIdentity B: %v", err)
	}
	pubB, err := idB.Public()
	if err != nil {
		t.Fatalf("Public B: %v", err)
	}

	// peerA < peerB deterministically so simultaneous symmetric dials test glare tie-breaking.
	peerA := "aaaa0001" + strings.Repeat("a", 120)
	peerB := "bbbb0002" + strings.Repeat("b", 120)

	dirA := t.TempDir()
	dirB := t.TempDir()
	mgrA, err := swarm.NewManager(newMeshTestMockLS("hostA"), dirA, dirA, nil)
	if err != nil {
		t.Fatalf("NewManager A: %v", err)
	}
	defer mgrA.Close()
	mgrB, err := swarm.NewManager(newMeshTestMockLS("hostB"), dirB, dirB, nil)
	if err != nil {
		t.Fatalf("NewManager B: %v", err)
	}
	defer mgrB.Close()

	epA := startMeshDuplexEndpoint(t, peerA, []Contact{{Name: "host-b", Number: peerB, CommunicationApproved: true}})
	epB := startMeshDuplexEndpoint(t, peerB, []Contact{{Name: "host-a", Number: peerA, CommunicationApproved: true}})
	epA.nextCall = 100
	epB.nextCall = 500
	wireMeshDuplexEndpoints(epA, epB)

	// CRITICAL TRUST BOUNDARY: AllowedParentsRaw is EMPTY on both hosts; peers are authorized
	// ONLY in WorkspacePeersRaw with Ed25519 key pins.
	bridgeA := StartWithClientOptions(ctx, epA.client, nil, "", mgrA, FederationOptions{
		DataDir:           dirA,
		SelfNumber:        peerA,
		DaemonIdentity:    &idA,
		AllowedParentsRaw: "",
		WorkspacePeersRaw: peerB + "=" + pubB.ID(),
		HostLabel:         "host-a",
		RedialBaseDelay:   15 * time.Millisecond,
		RedialMaxDelay:    50 * time.Millisecond,
	})
	defer bridgeA.Close()
	handlerA, err := AttachInboundDaemonHandler(bridgeA, mgrA, InboundDaemonOptions{
		DataDir:                dirA,
		CompletionPollInterval: -1,
	})
	if err != nil {
		t.Fatalf("AttachInboundDaemonHandler A: %v", err)
	}
	_ = handlerA

	var unexpectedParentOp atomic.Int32
	bridgeB := StartWithClientOptions(ctx, epB.client, nil, "", mgrB, FederationOptions{
		DataDir:           dirB,
		SelfNumber:        peerB,
		DaemonIdentity:    &idB,
		AllowedParentsRaw: "",
		WorkspacePeersRaw: peerA + "=" + pubA.ID(),
		HostLabel:         "host-b",
		RedialBaseDelay:   15 * time.Millisecond,
		RedialMaxDelay:    50 * time.Millisecond,
	})
	defer bridgeB.Close()
	handlerB, err := AttachInboundDaemonHandler(bridgeB, mgrB, InboundDaemonOptions{
		DataDir:                dirB,
		CompletionPollInterval: -1,
		OnInboundTaskDispatch: func(_ context.Context, _ InboundMessageContext, _ remoteOpMessage) error {
			unexpectedParentOp.Add(1)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("AttachInboundDaemonHandler B: %v", err)
	}

	// Start active swarms on Host A (repoA + repoUnrelated) and Host B (repoB).
	swA, err := mgrA.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Host A Refactor",
		GoalPurpose:       "Refactor pkg/a.go on Host A",
		CoordinatorConvID: "conv-a-coord",
		WorkspaceURIs:     []string{repoA},
	})
	if err != nil {
		t.Fatalf("InitSwarm A: %v", err)
	}
	workerA, err := mgrA.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      swA.SwarmID,
		CallerConvID: "conv-a-coord",
		Name:         "worker-a",
		Role:         swarm.RoleWorker,
		Brief:        "Work on pkg/a.go tasks",
		StartParked:  true,
	})
	if err != nil {
		t.Fatalf("SpawnMember worker-a: %v", err)
	}
	if _, err := mgrA.CreateTask(swarm.CreateTaskRequest{
		SwarmID:            swA.SwarmID,
		CallerConvID:       "conv-a-coord",
		Name:               "t_a1",
		Purpose:            "Edit pkg/a.go",
		AcceptanceCriteria: "tests pass",
		OwnedPaths:         []string{"pkg/a.go"},
	}); err != nil {
		t.Fatalf("CreateTask t_a1: %v", err)
	}
	if _, err := mgrA.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      swA.SwarmID,
		CallerConvID: workerA.ConversationID,
		TaskName:     "t_a1",
	}); err != nil {
		t.Fatalf("ClaimTask t_a1: %v", err)
	}

	// Unrelated repo swarm on Host A must NEVER leak into Host B's repoB workspace room.
	swUnrel, err := mgrA.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Host A Unrelated Repo",
		GoalPurpose:       "Secret work in unrelated repo",
		CoordinatorConvID: "conv-a-unrel",
		WorkspaceURIs:     []string{repoUnrelated},
	})
	if err != nil {
		t.Fatalf("InitSwarm unrelated: %v", err)
	}

	swB, err := mgrB.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Host B Feature",
		GoalPurpose:       "Build pkg/b.go on Host B",
		CoordinatorConvID: "conv-b-coord",
		WorkspaceURIs:     []string{repoB},
	})
	if err != nil {
		t.Fatalf("InitSwarm B: %v", err)
	}
	workerB, err := mgrB.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      swB.SwarmID,
		CallerConvID: "conv-b-coord",
		Name:         "worker-b",
		Role:         swarm.RoleWorker,
		Brief:        "Work on pkg/b.go tasks",
		StartParked:  true,
	})
	if err != nil {
		t.Fatalf("SpawnMember worker-b: %v", err)
	}
	if _, err := mgrB.CreateTask(swarm.CreateTaskRequest{
		SwarmID:            swB.SwarmID,
		CallerConvID:       "conv-b-coord",
		Name:               "t_b1",
		Purpose:            "Edit pkg/b.go",
		AcceptanceCriteria: "tests pass",
		OwnedPaths:         []string{"pkg/b.go"},
	}); err != nil {
		t.Fatalf("CreateTask t_b1: %v", err)
	}
	if _, err := mgrB.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      swB.SwarmID,
		CallerConvID: workerB.ConversationID,
		TaskName:     "t_b1",
	}); err != nil {
		t.Fatalf("ClaimTask t_b1: %v", err)
	}

	// Synchronize the initial symmetric dial pair so BOTH sides have installed
	// outbound CircuitDialing state before either ring is delivered — guaranteeing
	// deterministic simultaneous glare independent of jitterDuration() draws.
	origRingA := epA.onRing
	origRingB := epB.onRing
	var glareMu sync.Mutex
	var glareReleased bool
	var pendingRingA, pendingRingB func()
	var glareOnce sync.Once
	triggerGlareRelease := func() {
		go func() {
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				sa, okA := bridgeA.Federation.CircuitInfo(peerB)
				sb, okB := bridgeB.Federation.CircuitInfo(peerA)
				if okA && okB && sa.State == CircuitDialing && sa.CallID != "" && sb.State == CircuitDialing && sb.CallID != "" {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			glareMu.Lock()
			glareReleased = true
			rA, rB := pendingRingA, pendingRingB
			pendingRingA, pendingRingB = nil, nil
			glareMu.Unlock()
			if rA != nil {
				rA()
			}
			if rB != nil {
				rB()
			}
		}()
	}
	epA.mu.Lock()
	epA.onRing = func(fromPeer, toPeer, callID string) {
		glareMu.Lock()
		if !glareReleased && pendingRingA == nil {
			pendingRingA = func() { origRingA(fromPeer, toPeer, callID) }
			bothReady := pendingRingA != nil && pendingRingB != nil
			glareMu.Unlock()
			if bothReady {
				glareOnce.Do(triggerGlareRelease)
			}
			return
		}
		glareMu.Unlock()
		origRingA(fromPeer, toPeer, callID)
	}
	epA.mu.Unlock()
	epB.mu.Lock()
	epB.onRing = func(fromPeer, toPeer, callID string) {
		glareMu.Lock()
		if !glareReleased && pendingRingB == nil {
			pendingRingB = func() { origRingB(fromPeer, toPeer, callID) }
			bothReady := pendingRingA != nil && pendingRingB != nil
			glareMu.Unlock()
			if bothReady {
				glareOnce.Do(triggerGlareRelease)
			}
			return
		}
		glareMu.Unlock()
		origRingB(fromPeer, toPeer, callID)
	}
	epB.mu.Unlock()

	// Simultaneous symmetric dial via TriggerRedialAll() on BOTH hosts -> tests auto-dial + glare tie-break!
	bridgeA.Federation.TriggerRedialAll()
	bridgeB.Federation.TriggerRedialAll()

	waitCondition(t, 5*time.Second, "both circuits online v2", func() bool {
		sa, okA := bridgeA.Federation.CircuitInfo(peerB)
		sb, okB := bridgeB.Federation.CircuitInfo(peerA)
		return okA && okB &&
			sa.State == CircuitOnline && sa.ProtoVersion == ComlinkProtoV2 && sa.HelloVerified &&
			sb.State == CircuitOnline && sb.ProtoVersion == ComlinkProtoV2 && sb.HelloVerified &&
			sa.CallID == sb.CallID
	})

	// Glare tie-break invariant: peerA < peerB keeps outbound (!Inbound), peerB yields (Inbound).
	snapA, _ := bridgeA.Federation.CircuitInfo(peerB)
	snapB, _ := bridgeB.Federation.CircuitInfo(peerA)
	if snapA.Inbound {
		t.Fatalf("expected peerA (< peerB) to keep outbound circuit on glare, got Inbound=true")
	}
	if !snapB.Inbound {
		t.Fatalf("expected peerB (> peerA) to yield to inbound circuit on glare, got Inbound=false")
	}

	// 1. Verify automatic OnWorkspacePeerOnline announce matched by repo_fingerprint (and repoUnrelated isolated).
	waitCondition(t, 5*time.Second, "Host B sees Host A remote swarm in repoB", func() bool {
		rep, err := mgrB.WorkspaceStatus(ctx, swarm.WorkspaceStatusRequest{WSKey: repoB})
		if err != nil {
			return false
		}
		for _, rs := range rep.Remotes {
			if rs.SessionID == swA.SwarmID && rs.HostLabel == "host-a" && slices.Contains(rs.WritePaths, "pkg/a.go") {
				return true
			}
		}
		return false
	})
	repB, err := mgrB.WorkspaceStatus(ctx, swarm.WorkspaceStatusRequest{WSKey: repoB})
	if err != nil {
		t.Fatalf("WorkspaceStatus B: %v", err)
	}
	for _, rs := range repB.Remotes {
		if rs.SessionID == swUnrel.SwarmID {
			t.Fatalf("unrelated repo swarm %s leaked into repoB workspace status", swUnrel.SwarmID)
		}
		if strings.Contains(rs.Title, repoA) || strings.Contains(rs.Goal, repoA) {
			t.Fatalf("local absolute path %q leaked into remote projection %+v", repoA, rs)
		}
	}

	// Host A should likewise see Host B's swarm in repoA.
	waitCondition(t, 5*time.Second, "Host A sees Host B remote swarm in repoA", func() bool {
		rep, err := mgrA.WorkspaceStatus(ctx, swarm.WorkspaceStatusRequest{WSKey: repoA})
		if err != nil {
			return false
		}
		for _, rs := range rep.Remotes {
			if rs.SessionID == swB.SwarmID && rs.HostLabel == "host-b" && slices.Contains(rs.WritePaths, "pkg/b.go") {
				return true
			}
		}
		return false
	})

	// 2. Verify incremental workspace_lease_delta propagation.
	if _, err := mgrA.CreateTask(swarm.CreateTaskRequest{
		SwarmID:            swA.SwarmID,
		CallerConvID:       "conv-a-coord",
		Name:               "t_a2",
		Purpose:            "Edit pkg/a2.go",
		AcceptanceCriteria: "tests pass",
		OwnedPaths:         []string{"pkg/a2.go"},
	}); err != nil {
		t.Fatalf("CreateTask t_a2: %v", err)
	}
	if _, err := mgrA.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      swA.SwarmID,
		CallerConvID: workerA.ConversationID,
		TaskName:     "t_a2",
	}); err != nil {
		t.Fatalf("ClaimTask t_a2: %v", err)
	}
	waitCondition(t, 5*time.Second, "Host B receives workspace_lease_delta for pkg/a2.go", func() bool {
		rep, err := mgrB.WorkspaceStatus(ctx, swarm.WorkspaceStatusRequest{WSKey: repoB})
		if err != nil {
			return false
		}
		for _, rs := range rep.Remotes {
			if rs.SessionID == swA.SwarmID && slices.Contains(rs.WritePaths, "pkg/a2.go") {
				return true
			}
		}
		return false
	})

	// 3. Verify Ed25519-signed workspace_message (including handoff branch/SHA surfacing without mutating repoB HEAD).
	headA := runMeshTestGit(t, repoA, "rev-parse", "HEAD")
	headBBefore := runMeshTestGit(t, repoB, "rev-parse", "HEAD")
	peerBPrefix := peerB[:12]
	if _, err := mgrA.WorkspaceMessage(swarm.WorkspaceMessageRequest{
		WSKey:        repoA,
		CallerConvID: "conv-a-coord",
		SwarmID:      swA.SwarmID,
		To:           "peer:" + peerBPrefix + ":" + swB.SwarmID,
		Intent:       "handoff",
		Paths:        []string{"pkg/a.go"},
		Text:         "API refactor ready for cross-host pickup",
		Branch:       "main",
		CommitSHA:    headA,
	}); err != nil {
		t.Fatalf("WorkspaceMessage A->B: %v", err)
	}
	waitCondition(t, 5*time.Second, "Host B receives signed handoff workspace_message", func() bool {
		res, err := mgrB.WorkspaceRead(swarm.WorkspaceReadRequest{WSKey: repoB})
		if err != nil {
			return false
		}
		for _, ev := range res.Events {
			if ev.Intent == "handoff" &&
				strings.Contains(ev.Body, "API refactor ready") &&
				strings.Contains(ev.Body, headA) &&
				strings.Contains(ev.Body, "opt-in") &&
				ev.OriginPubID == pubA.ID() {
				return true
			}
		}
		return false
	})
	if headBAfter := runMeshTestGit(t, repoB, "rev-parse", "HEAD"); headBAfter != headBBefore {
		t.Fatalf("handoff message mutated Host B HEAD: %s -> %s", headBBefore, headBAfter)
	}

	// 4. Verify Ed25519-signed workspace_blackboard note replication.
	if _, err := mgrA.WorkspaceNote(swarm.WorkspaceNoteRequest{
		WSKey:        repoA,
		CallerConvID: "conv-a-coord",
		SwarmID:      swA.SwarmID,
		Kind:         "contract",
		Title:        "Cross-Host Schema v2",
		Body:         "Use sha256 root-commit repo_fingerprint",
		Paths:        []string{"pkg/a.go"},
	}); err != nil {
		t.Fatalf("WorkspaceNote A: %v", err)
	}
	waitCondition(t, 5*time.Second, "Host B receives signed workspace_blackboard note", func() bool {
		rep, err := mgrB.WorkspaceStatus(ctx, swarm.WorkspaceStatusRequest{WSKey: repoB})
		if err != nil {
			return false
		}
		for _, n := range rep.Notes {
			if n.Title == "Cross-Host Schema v2" && n.OriginPubID == pubA.ID() {
				return true
			}
		}
		return false
	})

	// 5. STRICT PRIVILEGE BOUNDARY: Peer A is in workspacePeers ONLY (not allowedParents).
	// Parent delegation operations MUST fail closed with ErrPeerNotAllowed!
	if bridgeB.Federation.IsAllowedParent(peerA, pubA.ID()) {
		t.Fatal("SECURITY FAILURE: workspace-only peer treated as allowedParent")
	}
	if !bridgeB.Federation.IsWorkspacePeer(peerA, pubA.ID()) {
		t.Fatal("expected peerA to be recognized as verified workspace peer")
	}
	metaA := InboundMessageContext{
		PeerNumber:   peerA,
		PeerPub:      &pubA,
		PeerPubID:    pubA.ID(),
		CallID:       snapA.CallID,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "priv-test-1",
	}
	if err := handlerB.HandleTaskDispatch(ctx, metaA, remoteOpMessage{
		NectereOp: OpTaskDispatch,
		SwarmID:   "sw-rogue",
		TaskName:  "t_rogue",
	}); !errors.Is(err, ErrPeerNotAllowed) {
		t.Fatalf("expected ErrPeerNotAllowed for workspace-only peer task_dispatch, got %v", err)
	}
	if err := handlerB.HandleChildSwarmDispatch(ctx, metaA, "sw-rogue", "t_rogue", "sw-child-rogue", json.RawMessage(`{}`), nil, nil); !errors.Is(err, ErrPeerNotAllowed) {
		t.Fatalf("expected ErrPeerNotAllowed for workspace-only peer child_swarm_dispatch, got %v", err)
	}

	// Also inject wire frames for task_dispatch and child_swarm_dispatch over the live workspace circuit.
	if err := bridgeA.Federation.SendRawOp(ctx, peerB, remoteOpMessage{
		NectereOp: OpTaskDispatch,
		MsgID:     newMsgID(),
		SwarmID:   "sw-rogue-wire",
		TaskName:  "t_wire",
	}); err != nil {
		t.Fatalf("SendRawOp task_dispatch: %v", err)
	}
	if err := bridgeA.Federation.SendRawOp(ctx, peerB, remoteOpMessage{
		NectereOp:          OpChildSwarmDispatch,
		MsgID:              newMsgID(),
		SwarmID:            "sw-rogue-wire",
		ParentTaskName:     "t_wire",
		ChildSwarmID:       "sw-child-wire",
		DelegationGrantRaw: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatalf("SendRawOp child_swarm_dispatch: %v", err)
	}
	time.Sleep(150 * time.Millisecond)
	if unexpectedParentOp.Load() != 0 {
		t.Fatalf("SECURITY FAILURE: wire task_dispatch executed from workspace-only peer (%d calls)", unexpectedParentOp.Load())
	}
	if _, exists := mgrB.GetSwarm("sw-child-wire"); exists {
		t.Fatal("SECURITY FAILURE: wire child_swarm_dispatch created child swarm from workspace-only peer")
	}
}

func TestWorkspaceMeshSecurityFailClosed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	selfID, _ := nex.NewIdentity()
	peerID, _ := nex.NewIdentity()
	peerPub, _ := peerID.Public()
	wrongID, _ := nex.NewIdentity()
	wrongPub, _ := wrongID.Public()

	selfNum := "self0001" + strings.Repeat("s", 120)
	peerNum := "peer0002" + strings.Repeat("p", 120)
	peerAlt := "peer0003" + strings.Repeat("q", 120)
	parentOnly := "prnt0004" + strings.Repeat("r", 120)

	// 1. Startup pin conflict between AllowedParentsRaw and WorkspacePeersRaw fails closed on BOTH maps.
	clientConflict, _, _ := startFakeHandset(t, selfNum, nil)
	fedConflict := NewFederationBridgeWithOptions(clientConflict, nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		AllowedParentsRaw: peerNum + "=" + peerPub.ID(),
		WorkspacePeersRaw: peerNum + "=" + wrongPub.ID(),
	})
	defer fedConflict.Close()
	if fedConflict.IsAllowedParent(peerNum, peerPub.ID()) {
		t.Fatal("conflicting pin peer must be stripped from allowedParents")
	}
	if fedConflict.IsWorkspacePeer(peerNum, wrongPub.ID()) {
		t.Fatal("conflicting pin peer must be stripped from workspacePeers")
	}
	if err := fedConflict.SetAllowedParents(peerNum + "=" + peerPub.ID()); err != nil {
		t.Fatalf("SetAllowedParents: %v", err)
	}
	if err := fedConflict.SetWorkspacePeers(peerNum + "=" + wrongPub.ID()); !errors.Is(err, ErrPeerKeyPinMismatch) {
		t.Fatalf("expected ErrPeerKeyPinMismatch on conflicting SetWorkspacePeers, got %v", err)
	}

	// 2. Wrong Ed25519 key pin on host_hello fails closed and hangs up circuit.
	clientPin, _, srvPin := startFakeHandset(t, selfNum, nil)
	fedPin := NewFederationBridgeWithOptions(clientPin, nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		WorkspacePeersRaw: peerNum + "=" + peerPub.ID(),
	})
	defer fedPin.Close()
	ringCall := fmt.Sprintf("%064x", 901)
	fedPin.HandleEvent(ctx, Event{Type: "ring", Call: ringCall, From: peerNum})
	// Peer sends host_hello signed by wrongID (mismatched pin).
	badHello := buildPeerSignedHello(t, wrongID, peerNum, selfNum, generateRandomHex(32), "", nil)
	fedPin.HandleEvent(ctx, Event{Type: "say", Call: ringCall, From: peerNum, Text: badHello})
	select {
	case hu := <-srvPin.hangupCh:
		if hu != ringCall {
			t.Fatalf("expected hangup on %s, got %s", ringCall, hu)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected wrong Ed25519 workspace pin to hang up circuit")
	}
	if _, ok := fedPin.CircuitInfo(peerNum); ok {
		t.Fatal("circuit with mismatched workspace key pin should be closed and removed")
	}

	// 3. Inbound workspace-only peer refuses v1 fallback on helloTimeout.
	clientV1In, _, srvV1In := startFakeHandset(t, selfNum, nil)
	fedV1In := NewFederationBridgeWithOptions(clientV1In, nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		WorkspacePeersRaw: peerNum,
		HelloTimeout:      40 * time.Millisecond,
	})
	defer fedV1In.Close()
	v1Call := fmt.Sprintf("%064x", 902)
	fedV1In.HandleEvent(ctx, Event{Type: "ring", Call: v1Call, From: peerNum})
	select {
	case hu := <-srvV1In.hangupCh:
		if hu != v1Call {
			t.Fatalf("expected hangup on v1 fallback %s, got %s", v1Call, hu)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected inbound workspace-only peer to reject v1 fallback on hello timeout")
	}

	// 4. Forged origin_sig, duplicate msg_id, re-wrapped origin_msg_id, oversized frame,
	//    and protoVersion==1 circuit all fail closed.
	clientSec, _, _ := startFakeHandset(t, selfNum, nil)
	var msgCount, bbCount atomic.Int32
	fedSec := NewFederationBridgeWithOptions(clientSec, nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		AllowedParentsRaw: parentOnly,
		WorkspacePeersRaw: peerNum + "=" + peerPub.ID() + "," + peerAlt,
		Hooks: FederationHooks{
			OnWorkspaceMessage: func(_ context.Context, _ InboundMessageContext, _ swarm.WorkspaceEvent) error {
				msgCount.Add(1)
				return nil
			},
			OnWorkspaceBlackboard: func(_ context.Context, _ InboundMessageContext, _ swarm.WorkspaceEvent) error {
				bbCount.Add(1)
				return nil
			},
		},
	})
	defer fedSec.Close()

	// Seed a verified v2 circuit for peerNum.
	callV2 := fmt.Sprintf("%064x", 903)
	fedSec.mu.Lock()
	pubCopy := peerPub
	fedSec.circuits[peerNum] = &hostCircuit{
		peerNumber:    peerNum,
		callID:        callV2,
		state:         CircuitOnline,
		answered:      true,
		protoVersion:  ComlinkProtoV2,
		peerPub:       &pubCopy,
		peerPubID:     peerPub.ID(),
		helloVerified: true,
		streams:       make(map[streamKey]*virtualStream),
		protocols:     make(map[string]string),
	}
	fedSec.callToPeer[callV2] = peerNum
	// Also seed a v1 circuit for peerAlt.
	callV1 := fmt.Sprintf("%064x", 904)
	fedSec.circuits[peerAlt] = &hostCircuit{
		peerNumber:    peerAlt,
		callID:        callV1,
		state:         CircuitOnline,
		answered:      true,
		protoVersion:  ComlinkProtoV1,
		helloVerified: false,
		streams:       make(map[streamKey]*virtualStream),
		protocols:     make(map[string]string),
	}
	fedSec.callToPeer[callV1] = peerAlt
	fedSec.mu.Unlock()

	makeSignedEvent := func(signer nex.Identity, originPubID, originMsgID, kind, body string) swarm.WorkspaceEvent {
		ev := swarm.WorkspaceEvent{
			OriginMsgID:     originMsgID,
			OriginPubID:     originPubID,
			RepoFingerprint: "fp-test-1",
			Kind:            kind,
			FromSession:     "swm-peer",
			Body:            body,
			Timestamp:       time.Now().UTC(),
		}
		ev.OriginSig = nex.Sign(signer, workspaceMsgSignDomain, canonicalWorkspaceEventPayload(ev))
		return ev
	}

	sendWorkspaceSay := func(callID, from string, op remoteOpMessage) {
		raw, _ := json.Marshal(op)
		fedSec.HandleEvent(ctx, Event{Type: "say", Call: callID, From: from, Text: string(raw)})
	}

	// 4a. Forged signature (tampered Body after signing) MUST fail closed.
	forgedEv := makeSignedEvent(peerID, peerPub.ID(), "orig-forged-1", swarm.WorkspaceEventMessage, "legit body")
	forgedEv.Body = "TAMPERED body"
	forgedRaw, _ := json.Marshal(forgedEv)
	sendWorkspaceSay(callV2, peerNum, remoteOpMessage{
		NectereOp:         OpWorkspaceMessage,
		ProtoVersion:      ComlinkProtoV2,
		MsgID:             "msg-forged-1",
		WorkspaceEventRaw: forgedRaw,
	})
	// 4b. Wrong signer key MUST fail closed.
	wrongSignedEv := makeSignedEvent(wrongID, peerPub.ID(), "orig-wrong-key", swarm.WorkspaceEventNote, "spoofed note")
	wrongSignedRaw, _ := json.Marshal(wrongSignedEv)
	sendWorkspaceSay(callV2, peerNum, remoteOpMessage{
		NectereOp:         OpWorkspaceBlackboard,
		ProtoVersion:      ComlinkProtoV2,
		MsgID:             "msg-wrong-key",
		WorkspaceEventRaw: wrongSignedRaw,
	})
	if msgCount.Load() != 0 || bbCount.Load() != 0 {
		t.Fatalf("forged/wrong-signer workspace events must be rejected: msg=%d bb=%d", msgCount.Load(), bbCount.Load())
	}

	// 4c. Valid signed event accepted ONCE; duplicate msg_id AND re-wrapped origin_msg_id rejected!
	validEv := makeSignedEvent(peerID, peerPub.ID(), "orig-valid-1", swarm.WorkspaceEventMessage, "authentic message")
	validRaw, _ := json.Marshal(validEv)
	sendWorkspaceSay(callV2, peerNum, remoteOpMessage{
		NectereOp:         OpWorkspaceMessage,
		ProtoVersion:      ComlinkProtoV2,
		MsgID:             "msg-dup-1",
		WorkspaceEventRaw: validRaw,
	})
	// Exact duplicate msg_id
	sendWorkspaceSay(callV2, peerNum, remoteOpMessage{
		NectereOp:         OpWorkspaceMessage,
		ProtoVersion:      ComlinkProtoV2,
		MsgID:             "msg-dup-1",
		WorkspaceEventRaw: validRaw,
	})
	// Fresh outer msg_id re-wrapping the same OriginMsgID
	sendWorkspaceSay(callV2, peerNum, remoteOpMessage{
		NectereOp:         OpWorkspaceMessage,
		ProtoVersion:      ComlinkProtoV2,
		MsgID:             "msg-dup-2-rewrapped",
		WorkspaceEventRaw: validRaw,
	})
	if msgCount.Load() != 1 {
		t.Fatalf("expected exactly 1 delivery after dedup, got %d", msgCount.Load())
	}
	// Also test OriginMsgID == outer MsgID followed by a re-wrapped outer MsgID.
	sameIDEv := makeSignedEvent(peerID, peerPub.ID(), "msg-same-origin-1", swarm.WorkspaceEventMessage, "same-id message")
	sameIDRaw, _ := json.Marshal(sameIDEv)
	sendWorkspaceSay(callV2, peerNum, remoteOpMessage{
		NectereOp:         OpWorkspaceMessage,
		ProtoVersion:      ComlinkProtoV2,
		MsgID:             "msg-same-origin-1",
		WorkspaceEventRaw: sameIDRaw,
	})
	sendWorkspaceSay(callV2, peerNum, remoteOpMessage{
		NectereOp:         OpWorkspaceMessage,
		ProtoVersion:      ComlinkProtoV2,
		MsgID:             "msg-same-origin-2-rewrapped",
		WorkspaceEventRaw: sameIDRaw,
	})
	if msgCount.Load() != 2 {
		t.Fatalf("expected exactly 2 deliveries after same-origin re-wrap dedup, got %d", msgCount.Load())
	}

	// 4d. protoVersion == 1 circuit MUST reject inbound workspace ops and outbound SendWorkspaceMessage!
	sendWorkspaceSay(callV1, peerAlt, remoteOpMessage{
		NectereOp:         OpWorkspaceMessage,
		ProtoVersion:      ComlinkProtoV1,
		MsgID:             "msg-v1-1",
		WorkspaceEventRaw: validRaw,
	})
	if msgCount.Load() != 2 {
		t.Fatalf("protoVersion==1 circuit must reject inbound workspace_message (count=%d)", msgCount.Load())
	}
	if err := fedSec.SendWorkspaceMessage(ctx, peerAlt[:12], swarm.WorkspaceEvent{
		RepoFingerprint: "fp-test-1",
		Kind:            swarm.WorkspaceEventMessage,
		Body:            "should fail on v1",
	}); !errors.Is(err, ErrRemoteParentUnsupported) {
		t.Fatalf("expected ErrRemoteParentUnsupported sending to v1 circuit, got %v", err)
	}

	// 4e. Oversized frame (> MaxEventTextBytes) fails closed in handleInboundWorkspaceOp.
	fedSec.handleInboundWorkspaceOp(ctx, peerNum, callV2, MaxEventTextBytes+1, remoteOpMessage{
		NectereOp:         OpWorkspaceMessage,
		ProtoVersion:      ComlinkProtoV2,
		MsgID:             "msg-oversized-1",
		WorkspaceEventRaw: validRaw,
	})
	if msgCount.Load() != 2 {
		t.Fatalf("oversized workspace frame must be rejected (count=%d)", msgCount.Load())
	}

	// 4f. Prefix resolution strictly scoped to workspacePeers (rejects parent-only & ambiguous prefixes).
	if err := fedSec.SendWorkspaceMessage(ctx, parentOnly[:12], swarm.WorkspaceEvent{
		RepoFingerprint: "fp-test-1",
		Kind:            swarm.WorkspaceEventMessage,
		Body:            "parent only",
	}); !errors.Is(err, ErrWorkspacePeerNotAllowed) {
		t.Fatalf("expected ErrWorkspacePeerNotAllowed for parent-only peer, got %v", err)
	}
	if err := fedSec.SendWorkspaceMessage(ctx, "peer000", swarm.WorkspaceEvent{
		RepoFingerprint: "fp-test-1",
		Kind:            swarm.WorkspaceEventMessage,
		Body:            "ambiguous",
	}); err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Fatalf("expected ambiguous prefix error, got %v", err)
	}
}

func TestWorkspaceMeshReconnectReannounceAndOversizedFit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 1. Verify EventRing 2-tier classification: announce/lease_delta = telemetry; message/blackboard = control.
	if !isTelemetryEvent(Event{Type: "say", Text: `{"nectere_op":"workspace_announce","nectere_proto":2}`}) {
		t.Fatal("OpWorkspaceAnnounce must be classified in droppable telemetry tier")
	}
	if !isTelemetryEvent(Event{Type: "say", Text: `{"nectere_op":"workspace_lease_delta","nectere_proto":2}`}) {
		t.Fatal("OpWorkspaceLeaseDelta must be classified in droppable telemetry tier")
	}
	if isTelemetryEvent(Event{Type: "say", Text: `{"nectere_op":"workspace_message","nectere_proto":2}`}) {
		t.Fatal("OpWorkspaceMessage must stay in non-droppable control tier")
	}
	if isTelemetryEvent(Event{Type: "say", Text: `{"nectere_op":"workspace_blackboard","nectere_proto":2}`}) {
		t.Fatal("OpWorkspaceBlackboard must stay in non-droppable control tier")
	}

	// 2. Verify oversized workspace_announce trims gracefully without returning ErrFrameTooLarge.
	huge := swarm.RemoteWorkspaceAnnounce{
		HostLabel:       "huge-host",
		RepoFingerprint: "fp-huge",
		Branch:          "main",
		Timestamp:       time.Now().UTC(),
	}
	for i := 0; i < 60; i++ {
		var paths []string
		for j := 0; j < 80; j++ {
			paths = append(paths, fmt.Sprintf("internal/module_%02d/subdir_%02d/file_long_name_%03d.go", i, j, j))
		}
		huge.Sessions = append(huge.Sessions, swarm.RemoteWorkspaceSession{
			SessionID:  fmt.Sprintf("swm-huge-%03d", i),
			Kind:       "swarm",
			Title:      fmt.Sprintf("Swarm %d", i),
			Goal:       strings.Repeat("goal-detail-", 20),
			WritePaths: paths,
		})
	}
	fittedRaw, err := fitWorkspaceAnnounceFrame(huge, FrameChunkTriggerBytes)
	if err != nil {
		t.Fatalf("fitWorkspaceAnnounceFrame failed: %v", err)
	}
	if len(fittedRaw) > FrameChunkTriggerBytes {
		t.Fatalf("fitted announce frame size %d exceeds %d", len(fittedRaw), FrameChunkTriggerBytes)
	}
	var opCheck remoteOpMessage
	if err := json.Unmarshal(fittedRaw, &opCheck); err != nil {
		t.Fatalf("unmarshal fitted op: %v", err)
	}
	var annCheck swarm.RemoteWorkspaceAnnounce
	if err := json.Unmarshal(opCheck.WorkspaceAnnounceRaw, &annCheck); err != nil {
		t.Fatalf("unmarshal fitted announce: %v", err)
	}
	if !annCheck.Truncated {
		t.Fatal("expected Truncated=true on oversized fitted announce")
	}

	// 3. Reconnect clears remote projection on drop and triggers full re-announce on CircuitOnline
	//    (plus RequestFullSync on LeaseSeq gap).
	_, repoA, repoB, _ := setupClonedMeshRepos(t)
	idA, _ := nex.NewIdentity()
	pubA, _ := idA.Public()
	idB, _ := nex.NewIdentity()
	pubB, _ := idB.Public()

	peerA := "reca0001" + strings.Repeat("a", 120)
	peerB := "recb0002" + strings.Repeat("b", 120)

	dirA := t.TempDir()
	dirB := t.TempDir()
	mgrA, err := swarm.NewManager(newMeshTestMockLS("recA"), dirA, dirA, nil)
	if err != nil {
		t.Fatalf("NewManager A: %v", err)
	}
	defer mgrA.Close()
	mgrB, err := swarm.NewManager(newMeshTestMockLS("recB"), dirB, dirB, nil)
	if err != nil {
		t.Fatalf("NewManager B: %v", err)
	}
	defer mgrB.Close()

	epA := startMeshDuplexEndpoint(t, peerA, []Contact{{Name: "b", Number: peerB, CommunicationApproved: true}})
	epB := startMeshDuplexEndpoint(t, peerB, []Contact{{Name: "a", Number: peerA, CommunicationApproved: true}})
	epA.nextCall = 200
	epB.nextCall = 600
	wireMeshDuplexEndpoints(epA, epB)

	bridgeA := StartWithClientOptions(ctx, epA.client, nil, "", mgrA, FederationOptions{
		DataDir:           dirA,
		SelfNumber:        peerA,
		DaemonIdentity:    &idA,
		WorkspacePeersRaw: peerB + "=" + pubB.ID(),
		HostLabel:         "rec-a",
		RedialBaseDelay:   20 * time.Millisecond,
		RedialMaxDelay:    60 * time.Millisecond,
	})
	defer bridgeA.Close()
	if _, err := AttachInboundDaemonHandler(bridgeA, mgrA, InboundDaemonOptions{DataDir: dirA, CompletionPollInterval: -1}); err != nil {
		t.Fatalf("AttachInboundDaemonHandler A: %v", err)
	}

	bridgeB := StartWithClientOptions(ctx, epB.client, nil, "", mgrB, FederationOptions{
		DataDir:           dirB,
		SelfNumber:        peerB,
		DaemonIdentity:    &idB,
		WorkspacePeersRaw: peerA + "=" + pubA.ID(),
		HostLabel:         "rec-b",
		RedialBaseDelay:   20 * time.Millisecond,
		RedialMaxDelay:    60 * time.Millisecond,
	})
	defer bridgeB.Close()
	if _, err := AttachInboundDaemonHandler(bridgeB, mgrB, InboundDaemonOptions{DataDir: dirB, CompletionPollInterval: -1}); err != nil {
		t.Fatalf("AttachInboundDaemonHandler B: %v", err)
	}

	swA, err := mgrA.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Reconnect Swarm A",
		GoalPurpose:       "Verify reconnect re-announce",
		CoordinatorConvID: "conv-rec-a",
		WorkspaceURIs:     []string{repoA},
	})
	if err != nil {
		t.Fatalf("InitSwarm A: %v", err)
	}
	if _, err := mgrB.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Reconnect Swarm B",
		GoalPurpose:       "Observe A across reconnect",
		CoordinatorConvID: "conv-rec-b",
		WorkspaceURIs:     []string{repoB},
	}); err != nil {
		t.Fatalf("InitSwarm B: %v", err)
	}

	bridgeA.Federation.TriggerRedialAll()
	waitCondition(t, 5*time.Second, "initial announce arrives on B", func() bool {
		rep, err := mgrB.WorkspaceStatus(ctx, swarm.WorkspaceStatusRequest{WSKey: repoB})
		if err != nil {
			return false
		}
		for _, rs := range rep.Remotes {
			if rs.SessionID == swA.SwarmID {
				return true
			}
		}
		return false
	})

	// Drop the circuit on BOTH sides; Host B clears remote peer on drop, then redial brings a new call online and re-announces!
	snapBefore, _ := bridgeA.Federation.CircuitInfo(peerB)
	oldCall := snapBefore.CallID
	epA.emit(Event{Type: "hangup", Call: oldCall, From: peerB})
	epB.emit(Event{Type: "hangup", Call: oldCall, From: peerA})

	waitCondition(t, 5*time.Second, "new call online after drop + re-announce", func() bool {
		sa, okA := bridgeA.Federation.CircuitInfo(peerB)
		sb, okB := bridgeB.Federation.CircuitInfo(peerA)
		if !okA || !okB || sa.CallID == "" || sa.CallID == oldCall || sa.State != CircuitOnline || sb.State != CircuitOnline {
			return false
		}
		rep, err := mgrB.WorkspaceStatus(ctx, swarm.WorkspaceStatusRequest{WSKey: repoB})
		if err != nil {
			return false
		}
		for _, rs := range rep.Remotes {
			if rs.SessionID == swA.SwarmID {
				return true
			}
		}
		return false
	})

	// Verify LeaseSeq gap triggers RequestFullSync -> Host A re-announces full state back to Host B.
	fpA, err := ComputeRepoFingerprint(ctx, repoA)
	if err != nil {
		t.Fatalf("ComputeRepoFingerprint A: %v", err)
	}
	var fullSyncRequested atomic.Bool
	origOnlineHook := bridgeA.Federation.hooks.OnWorkspacePeerOnline
	bridgeA.Federation.mu.Lock()
	bridgeA.Federation.hooks.OnWorkspacePeerOnline = func(hCtx context.Context, peerNumber, peerPubID string) {
		fullSyncRequested.Store(true)
		if origOnlineHook != nil {
			origOnlineHook(hCtx, peerNumber, peerPubID)
		}
	}
	bridgeA.Federation.mu.Unlock()

	if err := bridgeA.Federation.BroadcastWorkspaceLeaseDelta(ctx, swarm.RemoteWorkspaceLeaseDelta{
		HostLabel:       "rec-a",
		RepoFingerprint: fpA,
		SessionID:       swA.SwarmID,
		Kind:            "swarm",
		LeaseSeq:        99, // deliberate gap triggers needFullSync=true on Host B
		WritePaths:      []string{"pkg/a.go"},
		Timestamp:       time.Now().UTC(),
	}); err != nil {
		t.Fatalf("BroadcastWorkspaceLeaseDelta gap: %v", err)
	}
	waitCondition(t, 5*time.Second, "Host A receives RequestFullSync after LeaseSeq gap", func() bool {
		return fullSyncRequested.Load()
	})
}

func TestPrepareCodeSyncScopedPaths(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	_, repoA, repoB, _ := setupClonedMeshRepos(t)

	// 1. Verify ComputeRepoFingerprint delegates cleanly to worktree.RepoIdentity.
	_, _, _, _, wtFP, err := worktree.RepoIdentity(ctx, repoA)
	if err != nil {
		t.Fatalf("worktree.RepoIdentity: %v", err)
	}
	csFP, err := ComputeRepoFingerprint(ctx, repoA)
	if err != nil {
		t.Fatalf("ComputeRepoFingerprint: %v", err)
	}
	if csFP != wtFP {
		t.Fatalf("ComputeRepoFingerprint %s != worktree.RepoIdentity %s", csFP, wtFP)
	}

	// Capture peerB tips before introducing dirty files in repoA.
	_, tipsB, err := RepoTips(ctx, repoB, 16)
	if err != nil {
		t.Fatalf("RepoTips B: %v", err)
	}

	// Set up tracked files first so we can have staged, unstaged modified, and untracked peer files.
	if err := os.MkdirAll(filepath.Join(repoA, "peer"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(repoA, "mine"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(repoA, "clean_dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoA, "peer", "modified.txt"), []byte("v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoA, "clean_dir", "keep.txt"), []byte("clean\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runMeshTestGit(t, repoA, "add", "peer/modified.txt", "clean_dir/keep.txt")
	runMeshTestGit(t, repoA, "commit", "-m", "add base peer and clean files")
	runMeshTestGit(t, repoA, "push", "origin", "HEAD:refs/heads/main")
	runMeshTestGit(t, repoB, "pull", "--ff-only", "origin", "main")
	_, tipsB, err = RepoTips(ctx, repoB, 16)
	if err != nil {
		t.Fatalf("RepoTips B after pull: %v", err)
	}

	origHead := runMeshTestGit(t, repoA, "rev-parse", "HEAD")

	// Introduce unrelated peer dirty changes: staged + unstaged + untracked.
	if err := os.WriteFile(filepath.Join(repoA, "peer", "staged.txt"), []byte("peer staged\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runMeshTestGit(t, repoA, "add", "peer/staged.txt")
	if err := os.WriteFile(filepath.Join(repoA, "peer", "modified.txt"), []byte("peer unstaged edit\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoA, "peer", "untracked.txt"), []byte("peer untracked\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Introduce scoped dirty change in mine/.
	if err := os.WriteFile(filepath.Join(repoA, "mine", "work.go"), []byte("package mine\n// scoped snapshot\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// 2. Invalid scoped path fails closed with ErrInvalidGitSpec.
	if _, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode:        CodeSyncModeGitBundle,
		RepoDir:     repoA,
		SwarmID:     "swm-scoped",
		TaskName:    "t_bad",
		Generation:  1,
		PeerTips:    tipsB,
		ScopedPaths: []string{"../escape"},
	}); !errors.Is(err, ErrInvalidGitSpec) {
		t.Fatalf("expected ErrInvalidGitSpec for traversal scoped path, got %v", err)
	}

	// 3. Disjoint clean ScopedPaths ignores all unrelated peer/ and mine/ dirty files!
	cleanRes, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode:           CodeSyncModeGitBundle,
		RepoDir:        repoA,
		SwarmID:        "swm-scoped",
		TaskName:       "t_clean",
		Generation:     1,
		PeerTips:       tipsB,
		ScopedPaths:    []string{"clean_dir/"},
		AutoCheckpoint: false,
	})
	if err != nil {
		t.Fatalf("PrepareCodeSync disjoint clean ScopedPaths failed: %v", err)
	}
	if cleanRes.Spec.CommitSHA != origHead || len(cleanRes.BundleBytes) != 0 || cleanRes.Spec.TransferID != "" {
		t.Fatalf("expected zero-commit fast-path for clean ScopedPaths, got %+v", cleanRes.Spec)
	}

	// 4. Dirty ScopedPaths with AutoCheckpoint=false fails closed with ErrDirtyWorktree listing ONLY matched paths.
	_, err = PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode:           CodeSyncModeGitBundle,
		RepoDir:        repoA,
		SwarmID:        "swm-scoped",
		TaskName:       "t_mine",
		Generation:     1,
		PeerTips:       tipsB,
		ScopedPaths:    []string{"mine/"},
		AutoCheckpoint: false,
	})
	if !errors.Is(err, ErrDirtyWorktree) {
		t.Fatalf("expected ErrDirtyWorktree on dirty scoped path without AutoCheckpoint, got %v", err)
	}
	if !strings.Contains(err.Error(), "mine/work.go") || strings.Contains(err.Error(), "peer/") {
		t.Fatalf("expected error to list only matched scoped paths, got: %v", err)
	}

	// 5. Dirty ScopedPaths with AutoCheckpoint=true bundles ONLY mine/work.go via BuildScopedSnapshotCommit
	//    without mutating repoA HEAD, .git/index, or unrelated peer dirty files!
	var obsMu sync.Mutex
	var observed [][]string
	testGitArgObserverMu.Lock()
	testGitArgObserver = func(args []string) {
		obsMu.Lock()
		observed = append(observed, args)
		obsMu.Unlock()
	}
	testGitArgObserverMu.Unlock()
	defer func() {
		testGitArgObserverMu.Lock()
		testGitArgObserver = nil
		testGitArgObserverMu.Unlock()
	}()

	scopedRes, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode:           CodeSyncModeGitBundle,
		RepoDir:        repoA,
		SwarmID:        "swm-scoped",
		TaskName:       "t_mine",
		Generation:     1,
		PeerTips:       tipsB,
		ScopedPaths:    []string{"mine/"},
		AutoCheckpoint: true,
	})
	if err != nil {
		t.Fatalf("PrepareCodeSync scoped AutoCheckpoint failed: %v", err)
	}
	if scopedRes.Spec.CommitSHA == origHead || len(scopedRes.BundleBytes) == 0 {
		t.Fatalf("expected scoped snapshot bundle commit != origHead, got spec=%+v bundleLen=%d", scopedRes.Spec, len(scopedRes.BundleBytes))
	}

	// Verify repoA HEAD was NEVER mutated.
	if gotHead := runMeshTestGit(t, repoA, "rev-parse", "HEAD"); gotHead != origHead {
		t.Fatalf("PrepareCodeSync scoped mutated repoA HEAD: got %s want %s", gotHead, origHead)
	}
	// Verify repoA .git/index still has ONLY peer/staged.txt staged (not mine/work.go).
	stagedNames := runMeshTestGit(t, repoA, "diff", "--cached", "--name-only")
	if stagedNames != "peer/staged.txt" {
		t.Fatalf("repoA .git/index mutated: staged=%q want %q", stagedNames, "peer/staged.txt")
	}
	// Verify peer unstaged & untracked files remain byte-for-byte untouched.
	if raw, err := os.ReadFile(filepath.Join(repoA, "peer", "modified.txt")); err != nil || string(raw) != "peer unstaged edit\n" {
		t.Fatalf("peer/modified.txt altered: %q err=%v", string(raw), err)
	}
	if raw, err := os.ReadFile(filepath.Join(repoA, "peer", "untracked.txt")); err != nil || string(raw) != "peer untracked\n" {
		t.Fatalf("peer/untracked.txt altered: %q err=%v", string(raw), err)
	}

	// Apply bundle into repoB and verify ONLY mine/work.go arrived (no peer/* dirty files!).
	if err := ApplyCodeSync(ctx, ApplyCodeSyncRequest{
		RepoDir:      repoB,
		SwarmID:      "swm-scoped",
		TaskName:     "t_mine",
		Generation:   1,
		Spec:         scopedRes.Spec,
		BundleBytes:  scopedRes.BundleBytes,
		TargetBranch: "nectere-scoped-in",
	}); err != nil {
		t.Fatalf("ApplyCodeSync scoped bundle failed: %v", err)
	}
	if raw, err := os.ReadFile(filepath.Join(repoB, "mine", "work.go")); err != nil || !strings.Contains(string(raw), "scoped snapshot") {
		t.Fatalf("repoB missing scoped file mine/work.go: %q err=%v", string(raw), err)
	}
	if _, err := os.Stat(filepath.Join(repoB, "peer", "staged.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unrelated peer/staged.txt leaked into scoped bundle (stat err=%v)", err)
	}
	if _, err := os.Stat(filepath.Join(repoB, "peer", "untracked.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unrelated peer/untracked.txt leaked into scoped bundle (stat err=%v)", err)
	}
	if raw, err := os.ReadFile(filepath.Join(repoB, "peer", "modified.txt")); err != nil || string(raw) != "v1\n" {
		t.Fatalf("unrelated peer/modified.txt edit leaked into scoped bundle: %q err=%v", string(raw), err)
	}

	// Verify testGitArgObserver saw all 7 hardened UntrustedGitFlags on every observed git invocation.
	obsMu.Lock()
	calls := append([][]string(nil), observed...)
	obsMu.Unlock()
	if len(calls) == 0 {
		t.Fatal("expected testGitArgObserver to observe hardened git calls")
	}
	for i, argv := range calls {
		if len(argv) < len(worktree.UntrustedGitFlags) {
			t.Fatalf("git call #%d shorter than UntrustedGitFlags: %v", i, argv)
		}
		for j, wantFlag := range worktree.UntrustedGitFlags {
			if argv[j] != wantFlag {
				t.Fatalf("git call #%d arg[%d]=%q want %q (full=%v)", i, j, argv[j], wantFlag, argv)
			}
		}
	}
}

func startControllableAnswerHandset(t *testing.T, selfNumber string, beforeAnswerReply func(callID string)) (*Client, chan string, chan string) {
	cl, hangupCh, rejectCh, _ := startControllableGlareHandset(t, selfNumber, beforeAnswerReply, nil)
	return cl, hangupCh, rejectCh
}

func startControllableGlareHandset(
	t *testing.T,
	selfNumber string,
	beforeAnswerReply func(callID string),
	onDial func(to string, emit func(Event)) string,
) (*Client, chan string, chan string, func(Event)) {
	t.Helper()
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	hangupCh := make(chan string, 16)
	rejectCh := make(chan string, 16)

	var wMu sync.Mutex
	var evSeq atomic.Uint64
	writeJSON := func(v any) {
		b, _ := json.Marshal(v)
		b = append(b, '\n')
		wMu.Lock()
		_, _ = s2cW.Write(b)
		wMu.Unlock()
	}
	emitEvent := func(ev Event) {
		ev.Version = EventVersion
		ev.Seq = evSeq.Add(1)
		writeJSON(map[string]any{
			"jsonrpc": "2.0",
			"method":  EventNotification,
			"params":  ev,
		})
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
			reqID := *req.ID
			switch req.Method {
			case "initialize":
				writeJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      reqID,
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
				reply := func(structured any) {
					writeJSON(map[string]any{
						"jsonrpc": "2.0",
						"id":      reqID,
						"result":  map[string]any{"structuredContent": structured},
					})
				}
				switch tc.Name {
				case "register":
					reply(map[string]any{"number": selfNumber, "max_calls": DefaultMaxCalls})
				case "whois":
					reply(map[string]any{"online": true})
				case "dial":
					to, _ := tc.Arguments["to"].(string)
					go func() {
						cid := fmt.Sprintf("%064x", 1)
						if onDial != nil {
							cid = onDial(to, emitEvent)
						}
						reply(map[string]any{"call": cid})
					}()
				case "answer":
					cid, _ := tc.Arguments["call"].(string)
					// Run hook in a goroutine so subsequent RPCs (like hangup) aren't blocked by the scanner loop.
					go func() {
						if beforeAnswerReply != nil {
							beforeAnswerReply(cid)
						}
						reply(map[string]any{"ok": true})
					}()
				case "hangup":
					cid, _ := tc.Arguments["call"].(string)
					hangupCh <- cid
					reply(map[string]any{"ok": true})
				case "reject":
					cid, _ := tc.Arguments["call"].(string)
					rejectCh <- cid
					reply(map[string]any{"ok": true})
				default:
					reply(map[string]any{"ok": true})
				}
			}
		}
	}()

	cl, err := ConnectPipes(context.Background(), s2cR, c2sW, ClientOptions{})
	if err != nil {
		t.Fatalf("ConnectPipes: %v", err)
	}
	if _, _, err := cl.Register(context.Background(), DefaultMaxCalls); err != nil {
		t.Fatalf("Register: %v", err)
	}
	t.Cleanup(func() {
		cl.Close()
		_ = c2sR.Close()
	})
	return cl, hangupCh, rejectCh, emitEvent
}

func TestWorkspaceMeshGlareTOCTOUAndPickHostForTask(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	lowNum := "aaaa1001" + strings.Repeat("a", 120)
	highNum := "bbbb2002" + strings.Repeat("b", 120)
	idLow, _ := nex.NewIdentity()
	idHigh, _ := nex.NewIdentity()

	// 1. Post-answer TOCTOU glare: selfNumber (lowNum) < peerNum (highNum).
	//    When handleRing passes the pre-answer check (circuit is CircuitReconnecting with callID==""),
	//    and an outbound dial completes while client.Answer is in flight, handleRing MUST re-check
	//    after re-acquiring f.mu, keep the outbound circuit untouched, and hang up the duplicate inbound call.
	t.Run("PostAnswerTOCTOUKeepsOutboundForLowerNumber", func(t *testing.T) {
		answerEntered := make(chan struct{})
		releaseAnswer := make(chan struct{})
		cl, hangupCh, _ := startControllableAnswerHandset(t, lowNum, func(_ string) {
			close(answerEntered)
			<-releaseAnswer
		})
		fed := NewFederationBridgeWithOptions(cl, nil, FederationOptions{
			SelfNumber:        lowNum,
			DaemonIdentity:    &idLow,
			WorkspacePeersRaw: highNum,
		})
		defer fed.Close()

		// Seed reconnecting circuit (no callID yet -> passes pre-answer glare check).
		fed.mu.Lock()
		fed.circuits[highNum] = &hostCircuit{
			peerNumber: highNum,
			state:      CircuitReconnecting,
			streams:    make(map[streamKey]*virtualStream),
			protocols:  make(map[string]string),
		}
		fed.mu.Unlock()

		inboundCall := fmt.Sprintf("%064x", 0x1001)
		outboundCall := fmt.Sprintf("%064x", 0x2002)

		ringDone := make(chan bool, 1)
		go func() {
			ringDone <- fed.HandleEvent(ctx, Event{Type: "ring", Call: inboundCall, From: highNum})
		}()

		select {
		case <-answerEntered:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for handleRing to enter client.Answer")
		}

		// Simulate startRedialLocked completing client.Dial while handleRing is blocked in client.Answer.
		fed.mu.Lock()
		c := fed.circuits[highNum]
		c.inbound = false
		c.callID = outboundCall
		c.state = CircuitDialing
		fed.callToPeer[outboundCall] = highNum
		fed.mu.Unlock()

		close(releaseAnswer)

		select {
		case ok := <-ringDone:
			if !ok {
				t.Fatal("expected handleRing to return true")
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for handleRing to finish")
		}

		select {
		case hu := <-hangupCh:
			if hu != inboundCall {
				t.Fatalf("expected post-answer glare to hang up duplicate inbound call %s, got %s", inboundCall, hu)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("expected Hangup RPC on duplicate inbound call after post-answer glare")
		}

		info, ok := fed.CircuitInfo(highNum)
		if !ok {
			t.Fatal("expected outbound circuit to remain present")
		}
		if info.Inbound || info.CallID != outboundCall || info.State != CircuitDialing {
			t.Fatalf("outbound circuit corrupted by post-answer glare: got %+v, want outbound call=%s state=%s",
				info, outboundCall, CircuitDialing)
		}
		fed.mu.Lock()
		_, inboundMapped := fed.callToPeer[inboundCall]
		mappedPeer := fed.callToPeer[outboundCall]
		fed.mu.Unlock()
		if inboundMapped {
			t.Fatalf("duplicate inbound call %s must not be mapped in callToPeer", inboundCall)
		}
		if mappedPeer != highNum {
			t.Fatalf("outbound callToPeer[%s] = %q, want %q", outboundCall, mappedPeer, highNum)
		}
	})

	// 2. Post-answer TOCTOU reverse direction: selfNumber (highNum) > peerNum (lowNum).
	//    Higher number MUST yield to the inbound call and hang up its own duplicate outbound call.
	t.Run("PostAnswerTOCTOUYieldsForHigherNumber", func(t *testing.T) {
		answerEntered := make(chan struct{})
		releaseAnswer := make(chan struct{})
		cl, hangupCh, _ := startControllableAnswerHandset(t, highNum, func(_ string) {
			close(answerEntered)
			<-releaseAnswer
		})
		fed := NewFederationBridgeWithOptions(cl, nil, FederationOptions{
			SelfNumber:        highNum,
			DaemonIdentity:    &idHigh,
			WorkspacePeersRaw: lowNum,
		})
		defer fed.Close()

		fed.mu.Lock()
		fed.circuits[lowNum] = &hostCircuit{
			peerNumber: lowNum,
			state:      CircuitReconnecting,
			streams:    make(map[streamKey]*virtualStream),
			protocols:  make(map[string]string),
		}
		fed.mu.Unlock()

		inboundCall := fmt.Sprintf("%064x", 0x3003)
		outboundCall := fmt.Sprintf("%064x", 0x4004)

		ringDone := make(chan bool, 1)
		go func() {
			ringDone <- fed.HandleEvent(ctx, Event{Type: "ring", Call: inboundCall, From: lowNum})
		}()

		select {
		case <-answerEntered:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for handleRing to enter client.Answer")
		}

		fed.mu.Lock()
		c := fed.circuits[lowNum]
		c.inbound = false
		c.callID = outboundCall
		c.state = CircuitDialing
		fed.callToPeer[outboundCall] = lowNum
		fed.mu.Unlock()

		close(releaseAnswer)

		select {
		case <-ringDone:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for handleRing to finish")
		}

		select {
		case hu := <-hangupCh:
			if hu != outboundCall {
				t.Fatalf("expected higher-number peer to hang up duplicate outbound call %s, got %s", outboundCall, hu)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("expected Hangup RPC on replaced outbound call")
		}

		info, ok := fed.CircuitInfo(lowNum)
		if !ok || !info.Inbound || info.CallID != inboundCall || info.State != CircuitHandshaking {
			t.Fatalf("expected higher-number peer to adopt inbound call %s, got %+v", inboundCall, info)
		}
	})

	// 3. PickHostForTask MUST exclude workspace-only outbound circuits unless also in
	//    allowedParents or already hosting delegation streams (len(c.streams) > 0).
	t.Run("PickHostForTaskExcludesWorkspaceOnlyOutbound", func(t *testing.T) {
		cl, _, _ := startFakeHandset(t, lowNum, nil)
		fed := NewFederationBridgeWithOptions(cl, nil, FederationOptions{
			SelfNumber:        lowNum,
			DaemonIdentity:    &idLow,
			AllowedParentsRaw: "",
			WorkspacePeersRaw: highNum,
		})
		defer fed.Close()

		outCall := fmt.Sprintf("%064x", 0x5005)
		fed.mu.Lock()
		fed.circuits[highNum] = &hostCircuit{
			peerNumber:    highNum,
			callID:        outCall,
			inbound:       false,
			answered:      true,
			state:         CircuitOnline,
			protoVersion:  ComlinkProtoV2,
			helloVerified: true,
			capacity: HostCapacity{
				MaxLocalWorkers: 64,
				FreeSlots:       64,
				FamilyQuotaPct:  map[string]int{"google": 100},
			},
			streams:   make(map[streamKey]*virtualStream),
			protocols: make(map[string]string),
		}
		fed.callToPeer[outCall] = highNum
		fed.mu.Unlock()

		// Workspace-only outbound circuit with 0 streams must NOT be selected for delegation.
		if peer, _, ok := fed.PickHostForTask("google"); ok {
			t.Fatalf("PickHostForTask selected workspace-only outbound peer %q; want excluded", peer)
		}

		// Explicitly adding the peer to allowedParents makes it eligible.
		if err := fed.SetAllowedParents(highNum); err != nil {
			t.Fatalf("SetAllowedParents: %v", err)
		}
		if peer, _, ok := fed.PickHostForTask("google"); !ok || peer != highNum {
			t.Fatalf("PickHostForTask with allowedParents = (%q, %v), want (%q, true)", peer, ok, highNum)
		}

		// Removing from allowedParents excludes it again.
		if err := fed.SetAllowedParents(""); err != nil {
			t.Fatalf("SetAllowedParents clear: %v", err)
		}
		if peer, _, ok := fed.PickHostForTask("google"); ok {
			t.Fatalf("PickHostForTask after clearing allowedParents selected %q; want excluded", peer)
		}

		// Hosting an active delegation stream (len(c.streams) > 0) makes it eligible.
		fed.mu.Lock()
		fed.circuits[highNum].streams[streamKey{SwarmID: "sw-1", MemberName: "w1"}] = &virtualStream{
			SwarmID:    "sw-1",
			MemberName: "w1",
			Role:       swarm.RoleWorker,
		}
		fed.mu.Unlock()
		if peer, _, ok := fed.PickHostForTask("google"); !ok || peer != highNum {
			t.Fatalf("PickHostForTask with active stream = (%q, %v), want (%q, true)", peer, ok, highNum)
		}
	})

	// 4. Early "answer" arriving before redial Client.Dial() returns MUST adopt newCallID cleanly
	//    and MUST NOT trigger a spurious Hangup(newCallID) when Dial() completes.
	t.Run("EarlyAnswerBeforeRedialDialReturnDoesNotHangup", func(t *testing.T) {
		adoptedCall := fmt.Sprintf("%064x", 0x9901)
		dialEntered := make(chan struct{})
		releaseDial := make(chan struct{})
		dialOnce := sync.Once{}

		cl, hangupCh, _, _ := startControllableGlareHandset(t, lowNum, nil, func(_ string, _ func(Event)) string {
			dialOnce.Do(func() { close(dialEntered) })
			<-releaseDial
			return adoptedCall
		})

		fed := NewFederationBridgeWithOptions(cl, nil, FederationOptions{
			SelfNumber:        lowNum,
			DaemonIdentity:    &idLow,
			AllowedParentsRaw: "",
			WorkspacePeersRaw: highNum,
			HelloTimeout:      5 * time.Second,
			RedialBaseDelay:   10 * time.Millisecond,
			RedialMaxDelay:    20 * time.Millisecond,
		})
		defer fed.Close()

		fed.mu.Lock()
		fed.circuits[highNum] = &hostCircuit{
			peerNumber: highNum,
			state:      CircuitReconnecting,
			streams:    make(map[streamKey]*virtualStream),
			protocols:  make(map[string]string),
		}
		fed.mu.Unlock()

		fed.TriggerRedialAll()
		select {
		case <-dialEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for startRedialLocked to enter Client.Dial")
		}

		// Deliver early "answer" before Client.Dial() RPC returns -> handleAnswer adopts adoptedCall.
		fed.HandleEvent(ctx, Event{Type: "answer", Call: adoptedCall, From: highNum})

		waitCondition(t, 2*time.Second, "early answer adopts callID into CircuitHandshaking", func() bool {
			info, ok := fed.CircuitInfo(highNum)
			return ok && info.CallID == adoptedCall && info.State == CircuitHandshaking
		})

		close(releaseDial)

		select {
		case hu := <-hangupCh:
			t.Fatalf("expected NO Hangup on adopted redial call %s, got Hangup(%s)", adoptedCall, hu)
		case <-time.After(150 * time.Millisecond):
		}

		info, ok := fed.CircuitInfo(highNum)
		if !ok || info.CallID != adoptedCall || info.State != CircuitHandshaking {
			t.Fatalf("adopted circuit corrupted after Dial return: ok=%v info=%+v", ok, info)
		}
	})
}
