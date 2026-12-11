package swarm_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/internal/execagents"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func w2NoErr(t testing.TB, err error, label string) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", label, err)
	}
}

func w2MustErr(t testing.TB, err error, wantSubstr, label string) {
	t.Helper()
	if err == nil || (wantSubstr != "" && !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(wantSubstr))) {
		t.Fatalf("%s: expected err containing %q, got %v", label, wantSubstr, err)
	}
}

func w2JSON(v any) json.RawMessage { b, _ := json.Marshal(v); return b }

func w2Eng[T execagents.Engine](f func() T) func() execagents.Engine {
	return func() execagents.Engine { return f() }
}

func w2AtomicMax(dst *atomic.Int32, cur int32) {
	for prev := dst.Load(); cur > prev && !dst.CompareAndSwap(prev, cur); prev = dst.Load() {
	}
}

func w2NewMgr(t testing.TB, ls lsclient.API, dataDir string, backend swarm.StoreBackend) *swarm.Manager {
	t.Helper()
	mgr, err := swarm.NewManager(ls, dataDir, dataDir, backend)
	w2NoErr(t, err, "swarm.NewManager")
	t.Cleanup(mgr.Close)
	return mgr
}

func w2Init(t testing.TB, ctx context.Context, mgr *swarm.Manager, req swarm.InitSwarmRequest) *swarm.SwarmSnapshot {
	t.Helper()
	snap, err := mgr.InitSwarm(ctx, req)
	w2NoErr(t, err, "InitSwarm "+req.Title)
	return snap
}

func w2Spawn(t testing.TB, ctx context.Context, mgr *swarm.Manager, sid, caller, name, role, brief string) *swarm.MemberRecord {
	t.Helper()
	m, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: sid, CallerConvID: caller, Name: name, Role: role, StartParked: true, Brief: brief})
	w2NoErr(t, err, "SpawnMember "+name)
	return m
}

func w2SpawnMixed(t testing.TB, ctx context.Context, mgr *swarm.Manager, sid, caller string, members []swarm.SpawnMemberRequest) []*swarm.MemberRecord {
	t.Helper()
	out, err := mgr.SpawnMembersMixed(ctx, swarm.SpawnMembersMixedRequest{SwarmID: sid, CallerConvID: caller, Members: members})
	w2NoErr(t, err, "SpawnMembersMixed")
	return out
}

func w2Task(t testing.TB, mgr *swarm.Manager, sid, caller, name, purpose string, owned, witnesses []string) {
	t.Helper()
	_, err := mgr.CreateTask(swarm.CreateTaskRequest{SwarmID: sid, CallerConvID: caller, Name: name, Purpose: purpose, OwnedPaths: owned, Witnesses: witnesses})
	w2NoErr(t, err, "CreateTask "+name)
}

func w2TasksBatch(t testing.TB, mgr *swarm.Manager, sid, caller string, tasks []swarm.CreateTaskRequest) {
	t.Helper()
	_, err := mgr.CreateTasksBatch(sid, caller, tasks)
	w2NoErr(t, err, "CreateTasksBatch")
}

func w2Claim(t testing.TB, mgr *swarm.Manager, req swarm.ClaimTaskRequest) *swarm.TaskRecord {
	t.Helper()
	tr, err := mgr.ClaimTask(req)
	w2NoErr(t, err, "ClaimTask "+req.TaskName)
	return tr
}

func w2Report(t testing.TB, mgr *swarm.Manager, req swarm.ReportWorkRequest) *swarm.TaskRecord {
	t.Helper()
	res, err := mgr.ReportWork(req)
	w2NoErr(t, err, "ReportWork "+req.TaskName)
	return res
}

func w2BudgetTx(t testing.TB, mgr *swarm.Manager, req swarm.BudgetTransferRequest) *swarm.BudgetTransferResult {
	t.Helper()
	res, err := mgr.BudgetTransfer(req)
	w2NoErr(t, err, "BudgetTransfer "+req.Action)
	return res
}

func w2CallMCP(t testing.TB, exec *mcp.Executor, token, convID, tool string, args map[string]any, wantErr bool, substr string) mcp.CallResult {
	t.Helper()
	a := maps.Clone(args)
	if a == nil {
		a = map[string]any{}
	}
	a[mcp.CallerConvField], a[mcp.CallerStepField], a[mcp.CallerSigField] = convID, 1, mcp.SignCaller(token, convID, 1, tool)
	res := exec.Execute(context.Background(), tool, a)
	if res.IsError != wantErr || (wantErr && substr != "" && (len(res.Content) == 0 || !strings.Contains(strings.ToLower(res.Content[0].Text), strings.ToLower(substr)))) {
		t.Fatalf("%s(wantErr=%t sub=%q): %+v", tool, wantErr, substr, res)
	}
	return res
}

func w2RunTurn(t testing.TB, ctx context.Context, eng execagents.Engine, sid, role, mem, id string, payload json.RawMessage) (execagents.TurnResponse, error) {
	t.Helper()
	return eng.HandleTurn(ctx, &w2MockSidecarClient{}, activeconv.ExecAuthEnvelope{SwarmID: sid, MemberName: mem, Role: role}, execagents.TurnRequest{ID: id, SwarmID: sid, Payload: payload})
}

func w2RunGitBatch(ctx context.Context, dir string, cmds ...[]string) error {
	for _, args := range cmds {
		if out, err := exec.CommandContext(ctx, "git", append([]string{"-C", dir}, args...)...).CombinedOutput(); err != nil {
			return fmt.Errorf("git %v in %s: %w\n%s", args, dir, err, string(out))
		}
	}
	return nil
}

func w2StartReadDBReaders(mgr *swarm.Manager, rootID string, readers, itersPerReader int, pause time.Duration) func() (int64, error) {
	stopCh, errCh := make(chan struct{}), make(chan error, readers*2)
	var wg sync.WaitGroup
	var reads atomic.Int64
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; itersPerReader <= 0 || j < itersPerReader; j++ {
				select {
				case <-stopCh:
					return
				default:
				}
				_, err := mgr.DiscoverSwarmGoal(rootID)
				if err == nil {
					_, _, err = mgr.ReadBoard(rootID, "", 0, "", "", "", 10)
				}
				if err != nil {
					errCh <- err
					return
				}
				reads.Add(2)
				time.Sleep(pause)
			}
		}()
	}
	return func() (int64, error) {
		if itersPerReader <= 0 {
			close(stopCh)
		}
		wg.Wait()
		close(errCh)
		return reads.Load(), <-errCh
	}
}

type w2MockSidecarClient struct{}

func (*w2MockSidecarClient) CallMCP(context.Context, string, map[string]any) (*execagents.MCPCallResult, error) {
	return &execagents.MCPCallResult{Content: []execagents.MCPContentBlock{{Type: "text", Text: "ok"}}}, nil
}
func (*w2MockSidecarClient) GetJSON(context.Context, string, any) error       { return nil }
func (*w2MockSidecarClient) PostJSON(context.Context, string, any, any) error { return nil }
func (*w2MockSidecarClient) UpdateToken(string)                               {}

type w2MockFederation struct {
	peers  []swarm.FederationPeerInfo
	status swarm.FederationStatusSnapshot
}

func (*w2MockFederation) RegisterRemoteMember(context.Context, string, *swarm.MemberRecord) (string, error) {
	return "", nil
}
func (*w2MockFederation) DispatchRemoteTask(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, []string) error {
	return nil
}
func (*w2MockFederation) DispatchRemoteReview(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, string, []byte) error {
	return nil
}
func (*w2MockFederation) CloseRemoteMember(context.Context, string, *swarm.MemberRecord) error {
	return nil
}
func (f *w2MockFederation) ListFederationPeersForSwarm(_ context.Context, _ swarm.FederationPeerQuery) ([]swarm.FederationPeerInfo, error) {
	return slices.Clone(f.peers), nil
}
func (f *w2MockFederation) FederationStatus() swarm.FederationStatusSnapshot { return f.status }

type w2EscalationCapture struct{ ch chan swarm.EscalationEvent }

func (c *w2EscalationCapture) NotifyEscalation(ev swarm.EscalationEvent) {
	select {
	case c.ch <- ev:
	default:
	}
}

type w2MockLS struct {
	mu        sync.Mutex
	nextID    int
	trajs     map[string]lsclient.TrajectorySummary
	usage     map[string]lsclient.TokenUsage
	totalRPCs atomic.Int64
}

func newW2MockLS() *w2MockLS {
	return &w2MockLS{trajs: map[string]lsclient.TrajectorySummary{}, usage: map[string]lsclient.TokenUsage{}}
}
func (m *w2MockLS) setConvState(cid string, inTok, outTok int64, steps uint32, calls int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.trajs[cid] = lsclient.TrajectorySummary{CascadeID: cid, TrajectoryID: "traj-" + cid, Status: "CASCADE_RUN_STATUS_IDLE", StepCount: steps}
	m.usage[cid] = lsclient.TokenUsage{InputTokens: inTok, OutputTokens: outTok, ModelCalls: calls}
}
func (*w2MockLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	return []lsclient.ModelInfo{{Label: "Gemini 4 Hydrogen (XHigh)", ModelEnum: "MODEL_GEMINI_4_HYDROGEN_MEDIUM", IsDefault: true, QuotaPct: 92, QuotaKnown: true}, {Label: "Claude Opus 5.5 (High)", ModelEnum: "MODEL_CLAUDE_OPUS_5_5_HIGH", QuotaPct: 88, QuotaKnown: true}}, nil
}
func (*w2MockLS) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	if strings.Contains(strings.ToLower(q), "opus") {
		return lsclient.ResolvedModel{Enum: "MODEL_CLAUDE_OPUS_5_5_HIGH", Label: "Claude Opus 5.5 (High)"}, nil
	}
	return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_4_HYDROGEN_MEDIUM", Label: "Gemini 4 Hydrogen (XHigh)"}, nil
}
func (m *w2MockLS) StartCascade(_ context.Context, _ lsclient.StartCascadeParams) (string, error) {
	m.mu.Lock()
	m.nextID++
	cid := fmt.Sprintf("conv-soak-%05d", m.nextID)
	m.mu.Unlock()
	m.setConvState(cid, 1200, 320, 5, 2)
	return cid, nil
}
func (*w2MockLS) SendUserCascadeMessage(context.Context, lsclient.SendMessageParams) error {
	return nil
}
func (*w2MockLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return true, nil
}
func (m *w2MockLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return maps.Clone(m.trajs), nil
}
func (*w2MockLS) GetCascadeTrajectory(_ context.Context, id string) (*lsclient.TrajectorySnapshot, error) {
	return &lsclient.TrajectorySnapshot{CascadeID: id, TrajectoryID: "traj-" + id, Status: "CASCADE_RUN_STATUS_IDLE"}, nil
}
func (*w2MockLS) HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error {
	return nil
}
func (*w2MockLS) HandlePermission(context.Context, string, string, uint32, bool, string, string) error {
	return nil
}
func (*w2MockLS) CancelCascadeInvocation(context.Context, string, bool) error { return nil }
func (m *w2MockLS) GetCascadeTokenUsage(_ context.Context, cid string) (*lsclient.TokenUsage, error) {
	m.totalRPCs.Add(1)
	m.mu.Lock()
	defer m.mu.Unlock()
	u := m.usage[cid]
	return &u, nil
}

func w2OpenAndDecideAccord(t testing.TB, mgr *swarm.Manager, sid, coordConv, gateID, purpose string, privacy nex.BallotPrivacy, voters []*swarm.MemberRecord, optID, optTitle string, boundTask *nex.TaskSpec, autoActuate bool, rationales []string) *swarm.AccordRecord {
	t.Helper()
	voterNames, autoResolve := make([]string, len(voters)), true
	for i, v := range voters {
		voterNames[i] = v.Name
	}
	opened, err := mgr.OpenAccord(swarm.OpenAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: gateID, Purpose: purpose, Privacy: privacy, Voters: voterNames, AutoResolve: &autoResolve, AutoActuateBinding: autoActuate,
		Options: []swarm.AccordOptionSpec{{ID: optID, Title: optTitle}, {ID: "hold", Title: "Hold release", Disposition: "hold"}}, OptionBindings: map[string]nex.OptionBinding{optID: {Kind: nex.BindingTaskSpec, TaskSpec: boundTask}},
	})
	w2NoErr(t, err, "OpenAccord "+gateID)
	var last *swarm.AccordRecord
	for i, v := range voters {
		rat := fmt.Sprintf("%s approved %s", v.Name, gateID)
		if i < len(rationales) && rationales[i] != "" {
			rat = rationales[i]
		}
		last, err = mgr.CastAccordBallot(swarm.CastBallotRequest{SwarmID: sid, CallerConvID: v.ConversationID, GateID: opened.GateID, OptionID: optID, Position: nex.BallotApprove, Rationale: rat})
		w2NoErr(t, err, "CastAccordBallot "+gateID+"/"+v.Name)
	}
	if last == nil || last.Phase != nex.AccordPhaseDecided {
		t.Fatalf("Accord %s expected decided, got %+v", gateID, last)
	}
	return last
}

func w2FedPeers(n int, prefix, namePrefix string, now time.Time) []swarm.FederationPeerInfo {
	peers := make([]swarm.FederationPeerInfo, n)
	for i := range peers {
		num := fmt.Sprintf("%s%03d", prefix, i)
		if n == 1 {
			num = prefix
		}
		peers[i] = swarm.FederationPeerInfo{
			PeerNumber: num, PeerShortID: fmt.Sprintf("peer-%03d", i), State: "online", Online: true, ProtoVersion: 2,
			HelloVerified: true, DualLaneActive: true, Score: int64(900 - i), Eligible: true, FreeSlots: (i % 8) + 1,
			RoleHint: "verifier_farm", SupportsGitRefRemote: true, FamilyQuotaPct: map[string]int{"anthropic": 80, "google": 90},
			ProfileName: fmt.Sprintf("%s%03d", namePrefix, i), ProfileVerified: true, CapacityUpdatedAt: now,
		}
	}
	return peers
}

func w2VerifyFedPeers(t testing.TB, ctx context.Context, mgr *swarm.Manager, token, selfNum, host string, peers []swarm.FederationPeerInfo) swarm.FederationPeersSnapshot {
	t.Helper()
	mgr.SetFederationDispatcher(&w2MockFederation{
		status: swarm.FederationStatusSnapshot{Configured: true, SelfNumber: selfNum, HostLabel: host, DualLaneEnabled: true, OutcomesNegotiated: true, MaxCalls: 128},
		peers:  peers,
	})
	fedRes := (&mcp.Executor{Swarms: mgr, Token: token}).Execute(ctx, "nex_federation_peers", map[string]any{"require_online": true, "require_verified_profile": true})
	fedSnap, ok := fedRes.StructuredContent.(swarm.FederationPeersSnapshot)
	if fedRes.IsError || !ok || !fedSnap.Configured || !fedSnap.OutcomesNegotiated || fedSnap.MaxCalls != 128 || len(fedSnap.Peers) != len(peers) {
		t.Fatalf("unexpected FederationPeersSnapshot: err=%v ok=%t %+v", fedRes.IsError, ok, fedSnap)
	}
	return fedSnap
}

func w2MeshBrokerPayload(nowStr string, fedPeers []swarm.FederationPeerInfo, freeMod, qA, qG int, updatedAt string) json.RawMessage {
	peers := make([]execagents.MeshPeerSnapshot, len(fedPeers))
	for i, fp := range fedPeers {
		slots, quota := fp.FreeSlots, fp.FamilyQuotaPct
		if freeMod > 0 {
			slots = (i % freeMod) + 1
		}
		if qA > 0 || qG > 0 {
			quota = map[string]int{"anthropic": qA, "google": qG}
		}
		peers[i] = execagents.MeshPeerSnapshot{PeerNum: fp.PeerNumber, State: "online", ProtoVersion: 2, HelloVerified: true, FreeSlots: slots, RoleHint: fp.RoleHint, FamilyQuotaPct: quota, SupportsGitRefRemote: true, UpdatedAtUTC: updatedAt}
	}
	return w2JSON(execagents.MeshBrokerInput{NowUTC: nowStr, TargetFamily: "anthropic", PreferredRole: "verifier_farm", Peers: peers})
}

func w2VerifyEscalationCards(t testing.TB, events []swarm.EscalationEvent, ttl time.Duration, now time.Time) int {
	t.Helper()
	ownerPub, ownerPriv, err := ed25519.GenerateKey(rand.Reader)
	wrongPub, _, err2 := ed25519.GenerateKey(rand.Reader)
	w2NoErr(t, errors.Join(err, err2), "keygen")
	maxBytes := 0
	for _, ev := range events {
		card, err := comlinkbridge.BuildEscalationActionCard(ev, "nonce-"+ev.Kind, now.Add(ttl))
		w2NoErr(t, err, "BuildActionCard "+ev.Kind)
		raw, err := card.MarshalJSONBounded()
		if err != nil || len(raw) > comlinkbridge.MaxActionCardBytes {
			t.Fatalf("ActionCard(%s) marshal err=%v bytes=%d", ev.Kind, err, len(raw))
		}
		_, err = comlinkbridge.ParseActionCard(raw)
		w2NoErr(t, err, "ParseActionCard "+ev.Kind)
		reply, err := comlinkbridge.SignActionCardReplyWithKey(ownerPriv, comlinkbridge.ActionCardReply{CardID: card.ID, ActionID: card.Actions[0].ID, Nonce: card.Nonce, SwarmID: ev.SwarmID, TaskName: ev.TaskName, SignedAt: now})
		w2NoErr(t, err, "SignActionCardReply "+ev.Kind)
		w2NoErr(t, comlinkbridge.VerifyActionCardReply(reply, ownerPub), "VerifyActionCardReply "+ev.Kind)
		badAct, badNonce, unsigned := reply, reply, reply
		badAct.ActionID, badNonce.Nonce, unsigned.Signature = "forged_action", "forged-nonce", nil
		for _, tc := range []struct {
			r   comlinkbridge.ActionCardReply
			pub ed25519.PublicKey
		}{{reply, wrongPub}, {badAct, ownerPub}, {badNonce, ownerPub}, {unsigned, ownerPub}} {
			if err := comlinkbridge.VerifyActionCardReply(tc.r, tc.pub); err == nil {
				t.Fatalf("ActionCard(%s) invalid reply accepted", ev.Kind)
			}
		}
		maxBytes = max(maxBytes, len(raw))
	}
	return maxBytes
}

func w2ProbeHTTP[T any](t testing.TB, h http.Handler, token, path, label string, n int, check func(int, T, time.Duration)) (T, []time.Duration) {
	t.Helper()
	var last T
	lats := make([]time.Duration, 0, n)
	for i := 0; i < n; i++ {
		req, rec := httptest.NewRequest(http.MethodGet, path, nil), httptest.NewRecorder()
		req.Header.Set("Authorization", "Bearer "+token)
		t0 := time.Now()
		h.ServeHTTP(rec, req)
		dur := time.Since(t0)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s %s status=%d body=%s", label, path, rec.Code, rec.Body.String())
		}
		var val T
		w2NoErr(t, json.Unmarshal(rec.Body.Bytes(), &val), label+" decode "+path)
		last, lats = val, append(lats, dur)
		if check != nil {
			check(i, val, dur)
		}
	}
	return last, lats
}
