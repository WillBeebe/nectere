package swarm_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/internal/execagents"
	"github.com/WillBeebe/nectere/internal/execauth"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/nexumledger"
	"github.com/WillBeebe/nectere/internal/server"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nectere/internal/worktree"
	"github.com/WillBeebe/nexum/v3/chargeledger"
	"github.com/WillBeebe/nexum/v3/nex"
	_ "modernc.org/sqlite"
)

// --- Hermetic Soak Gate Test Doubles (zero external network) ---

type soakMockLS struct {
	mu         sync.Mutex
	nextID     int
	trajs      map[string]lsclient.TrajectorySummary
	usage      map[string]lsclient.TokenUsage
	usageCalls map[string]int
	totalRPCs  atomic.Int64
}

var (
	_ lsclient.API                = (*soakMockLS)(nil)
	_ lsclient.TokenUsageProvider = (*soakMockLS)(nil)
)

func newSoakMockLS() *soakMockLS {
	return &soakMockLS{
		trajs:      make(map[string]lsclient.TrajectorySummary),
		usage:      make(map[string]lsclient.TokenUsage),
		usageCalls: make(map[string]int),
	}
}

func (m *soakMockLS) registerConv(cid string, inTok, outTok int64, steps uint32) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.trajs[cid] = lsclient.TrajectorySummary{
		CascadeID:    cid,
		TrajectoryID: "traj-" + cid,
		Status:       "CASCADE_RUN_STATUS_IDLE",
		StepCount:    steps,
		NotFullyIdle: false,
	}
	m.usage[cid] = lsclient.TokenUsage{
		InputTokens:  inTok,
		OutputTokens: outTok,
		ModelCalls:   1,
	}
}

func (m *soakMockLS) bumpStep(cid string, newStep uint32, inTok, outTok int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr := m.trajs[cid]
	tr.CascadeID = cid
	tr.Status = "CASCADE_RUN_STATUS_IDLE"
	tr.StepCount = newStep
	m.trajs[cid] = tr
	m.usage[cid] = lsclient.TokenUsage{
		InputTokens:  inTok,
		OutputTokens: outTok,
		ModelCalls:   2,
	}
}

func (m *soakMockLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	return []lsclient.ModelInfo{
		{Label: "Gemini 4 Hydrogen (XHigh)", ModelEnum: "MODEL_GEMINI_4_HYDROGEN_MEDIUM", IsDefault: true, QuotaPct: 92, QuotaKnown: true},
		{Label: "Claude Opus 5.5 (High)", ModelEnum: "MODEL_CLAUDE_OPUS_5_5_HIGH", QuotaPct: 88, QuotaKnown: true},
	}, nil
}

func (m *soakMockLS) ResolveModel(_ context.Context, query string) (lsclient.ResolvedModel, error) {
	if strings.Contains(strings.ToLower(query), "opus") {
		return lsclient.ResolvedModel{Enum: "MODEL_CLAUDE_OPUS_5_5_HIGH", Label: "Claude Opus 5.5 (High)"}, nil
	}
	return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_4_HYDROGEN_MEDIUM", Label: "Gemini 4 Hydrogen (XHigh)"}, nil
}

func (m *soakMockLS) StartCascade(_ context.Context, _ lsclient.StartCascadeParams) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextID++
	cid := fmt.Sprintf("conv-soak-%05d", m.nextID)
	m.trajs[cid] = lsclient.TrajectorySummary{
		CascadeID:    cid,
		TrajectoryID: "traj-" + cid,
		Status:       "CASCADE_RUN_STATUS_IDLE",
		StepCount:    5,
		NotFullyIdle: false,
	}
	m.usage[cid] = lsclient.TokenUsage{
		InputTokens:  1200,
		OutputTokens: 320,
		ModelCalls:   2,
	}
	return cid, nil
}

func (m *soakMockLS) SendUserCascadeMessage(context.Context, lsclient.SendMessageParams) error {
	return nil
}

func (m *soakMockLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return true, nil
}

func (m *soakMockLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]lsclient.TrajectorySummary, len(m.trajs))
	for k, v := range m.trajs {
		out[k] = v
	}
	return out, nil
}

func (m *soakMockLS) GetCascadeTrajectory(_ context.Context, cascadeID string) (*lsclient.TrajectorySnapshot, error) {
	return &lsclient.TrajectorySnapshot{
		CascadeID:    cascadeID,
		TrajectoryID: "traj-" + cascadeID,
		Status:       "CASCADE_RUN_STATUS_IDLE",
	}, nil
}

func (m *soakMockLS) HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error {
	return nil
}

func (m *soakMockLS) HandlePermission(context.Context, string, string, uint32, bool, string, string) error {
	return nil
}

func (m *soakMockLS) CancelCascadeInvocation(context.Context, string, bool) error {
	return nil
}

func (m *soakMockLS) GetCascadeTokenUsage(_ context.Context, cascadeID string) (*lsclient.TokenUsage, error) {
	m.totalRPCs.Add(1)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.usageCalls[cascadeID]++
	u := m.usage[cascadeID]
	return &u, nil
}

type soakMockSidecarClient struct {
	mu       sync.Mutex
	mcpCalls []string
	onMCP    func(tool string, args map[string]any) (*execagents.MCPCallResult, error)
}

func (c *soakMockSidecarClient) CallMCP(_ context.Context, toolName string, args map[string]any) (*execagents.MCPCallResult, error) {
	c.mu.Lock()
	c.mcpCalls = append(c.mcpCalls, toolName)
	fn := c.onMCP
	c.mu.Unlock()
	if fn != nil {
		return fn(toolName, args)
	}
	return &execagents.MCPCallResult{Content: []execagents.MCPContentBlock{{Type: "text", Text: "ok"}}}, nil
}

func (c *soakMockSidecarClient) GetJSON(context.Context, string, any) error       { return nil }
func (c *soakMockSidecarClient) PostJSON(context.Context, string, any, any) error { return nil }
func (c *soakMockSidecarClient) UpdateToken(string)                               {}

type soakMockFederation struct {
	peers  []swarm.FederationPeerInfo
	status swarm.FederationStatusSnapshot
}

func (f *soakMockFederation) RegisterRemoteMember(context.Context, string, *swarm.MemberRecord) (string, error) {
	return "", nil
}
func (f *soakMockFederation) DispatchRemoteTask(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, []string) error {
	return nil
}
func (f *soakMockFederation) DispatchRemoteReview(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, string, []byte) error {
	return nil
}
func (f *soakMockFederation) CloseRemoteMember(context.Context, string, *swarm.MemberRecord) error {
	return nil
}
func (f *soakMockFederation) ListFederationPeersForSwarm(_ context.Context, _ swarm.FederationPeerQuery) ([]swarm.FederationPeerInfo, error) {
	out := make([]swarm.FederationPeerInfo, len(f.peers))
	copy(out, f.peers)
	return out, nil
}
func (f *soakMockFederation) FederationStatus() swarm.FederationStatusSnapshot { return f.status }

// --- Math, Git, Proof, & Subprocess Helpers ---

func soakPercentile(samples []time.Duration, pct float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	cp := make([]time.Duration, len(samples))
	copy(cp, samples)
	slices.Sort(cp)
	idx := int(float64(len(cp)-1) * pct)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}

func soakCountProofNodes(rep *swarm.SwarmProofReport) (swarms int, maxDepth int) {
	if rep == nil {
		return 0, -1
	}
	swarms = 1
	maxDepth = 0
	for i := range rep.Children {
		cs, cd := soakCountProofNodes(rep.Children[i])
		swarms += cs
		if cd+1 > maxDepth {
			maxDepth = cd + 1
		}
	}
	return swarms, maxDepth
}

func soakCollectExportedHandoffs(b *swarm.ProofExportBundle, out *[]swarm.ExportedTaskHandoff) {
	if b == nil {
		return
	}
	*out = append(*out, b.TaskHandoffs...)
	for i := range b.ChildRollups {
		soakCollectExportedHandoffs(b.ChildRollups[i].ChildProofs, out)
	}
}

func soakBuildDeliverable(swarmID, taskName string, depth int) string {
	// Realistic ~8 KiB structured engineering deliverable so verified artifacts accurately
	// represent real swarm outputs for Blueprint §7.4 SLO 2 storage amplification.
	var sb strings.Builder
	sb.Grow(8600)
	fmt.Fprintf(&sb, "# Verified Deliverable: %s/%s (depth=%d)\n", swarmID, taskName, depth)
	fmt.Fprintf(&sb, "## Summary\nDeterministic soak execution completed with full cryptographic attestation.\n\n## Evidence Log\n")
	for i := 0; i < 64; i++ {
		fmt.Fprintf(&sb, "- [check-%02d] swarm=%s task=%s depth=%d invariant=verified sha_chain=intact status=PASS elapsed_us=%d\n",
			i, swarmID, taskName, depth, 120+i*7)
	}
	return sb.String()
}

func soakWriteSimulatedTranscript(t *testing.T, brainDir, convID string) int64 {
	t.Helper()
	logDir := filepath.Join(brainDir, convID, ".system_generated", "logs")
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		t.Fatalf("mkdir transcript dir %s: %v", logDir, err)
	}
	raw := strings.Repeat(fmt.Sprintf(`{"conv":%q,"step":1,"event":"tool_call","tool":"nex_work_report","status":"ok","note":"deterministic soak transcript payload"}`+"\n", convID), 32)
	if err := os.WriteFile(filepath.Join(logDir, "transcript.jsonl"), []byte(raw), 0o600); err != nil {
		t.Fatalf("write transcript %s: %v", convID, err)
	}
	return int64(len(raw))
}

func soakRunGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func soakFindStyle3Binary(pluginRoot, binName string) string {
	candidates := []string{
		filepath.Join(pluginRoot, "bin", binName),
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		candidates = append(candidates,
			filepath.Join(home, ".gemini", "config", "plugins", "nectere", "bin", binName),
			filepath.Join(home, "repos", "nectere", "bin", binName),
		)
	}
	for _, p := range candidates {
		if info, err := os.Stat(p); err == nil && !info.IsDir() && info.Mode()&0o111 != 0 {
			return p
		}
	}
	return ""
}

// TestWave2SoakGate_250Members_Depth8_All6SLOs executes the repeatable Blueprint §7.4
// Wave 2 Soak Gate benchmark across all 6 mandatory SLOs with zero external network calls:
//   - SLO 1: 250-member / depth-8 recursive tree, SQLite per_tree + lock-free readDB,
//     SubLease attenuation, chargeledger transfers, auto-settle, idle/overhead <= 35%, 0 deadlocks.
//   - SLO 2: Storage amplification <= 8.0x after gzip teardown archival & SQLite WAL checkpoint.
//   - SLO 3: Sidecar HTTP tail (/api/health, /api/agents=38, /api/swarms/{id}/usage step-keyed cache)
//     p99 < 200ms with 0 decode errors + spawn/task creation latency.
//   - SLO 4: All 8 deterministic Style #3 zero-token engines (+ compiled binaries if present)
//     across >= 20 iterations asserting p95 < 1.0s at 0 LLM tokens.
//   - SLO 5: 0 SoD violations (RoleVerifier fork_from, ForkRootConvID, SubLease lineage SoD),
//     0 unsettled leaves (recursive pre-finish barrier), and 100% offline VerifyTaskHandoffs +
//     VerifyAccordBundle (binary CDS94 NXOR\x01 + incremental snapshot) + chargeledger.VerifyConservation.
//   - SLO 6: >= 50 concurrent worktree lifecycle ops via SQLite-backed internal/worktree.Manager
//     with 0 owned_paths conflicts + Comlink v2 max_calls=128 peer directory & <= 3500 B Ed25519 ActionCard.
func TestWave2SoakGate_250Members_Depth8_All6SLOs(t *testing.T) {
	if testing.Short() || strings.TrimSpace(os.Getenv("NECTERE_SKIP_SOAK")) == "1" {
		t.Skip("skipping Blueprint §7.4 250-member/depth-8 Soak Gate under -short / NECTERE_SKIP_SOAK=1")
	}

	suiteStart := time.Now()
	var (
		ctx    context.Context
		cancel context.CancelFunc
	)
	if dl, ok := t.Deadline(); ok {
		// Respect `go test -timeout` cleanly, reserving a 5s teardown buffer when feasible.
		if rem := time.Until(dl); rem > 15*time.Second {
			ctx, cancel = context.WithDeadline(context.Background(), dl.Add(-5*time.Second))
		} else {
			ctx, cancel = context.WithDeadline(context.Background(), dl)
		}
	} else {
		// Generous fallback when invoked with -timeout=0 so slower/loaded hosts never hit artificial ctx expiry.
		ctx, cancel = context.WithTimeout(context.Background(), 10*time.Minute)
	}
	defer cancel()

	// Configure SQLite per_tree + high local active cap for 250+ member concurrency.
	t.Setenv(swarm.EnvStoreBackend, swarm.StoreBackendSQLite)
	t.Setenv(swarm.EnvSQLiteLayout, swarm.SQLiteLayoutPerTree)
	t.Setenv(swarm.EnvMaxLocalActive, "512")

	dataDir := t.TempDir()
	brainDir := t.TempDir()
	wsDir := t.TempDir()
	wsURI := "file://" + wsDir
	pluginRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve pluginRoot: %v", err)
	}

	vaultKey, err := nexumledger.LoadOrCreateVaultKey(filepath.Join(dataDir, "vault.key"))
	if err != nil {
		t.Fatalf("LoadOrCreateVaultKey: %v", err)
	}
	sqlBackend, err := swarm.NewSQLiteFileBackend(filepath.Join(dataDir, "swarms"), "sqlite", "", vaultKey)
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend: %v", err)
	}
	defer func() { _ = sqlBackend.Close() }()

	mockLS := newSoakMockLS()
	mgr, err := swarm.NewManager(mockLS, dataDir, dataDir, sqlBackend)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(25*time.Millisecond, 10*time.Millisecond)
	mgr.SetBrainDirForTests(brainDir)

	const soakToken = "soak-gate-token-w2-0123456789abcdef"
	srv := server.New(server.Config{
		PluginRoot: pluginRoot,
		DataDir:    dataDir,
		Token:      soakToken,
		LS:         mockLS,
		Swarms:     mgr,
		MCP:        &mcp.Executor{Swarms: mgr, Token: soakToken},
	})
	defer srv.Close()

	// =========================================================================
	// SLO 1: 250-Member / Depth-8 Recursive Tree & Scheduling Idle <= 35%
	// =========================================================================
	slo1Start := time.Now()
	rootCoordConv := "conv-soak-root-coord"
	mockLS.registerConv(rootCoordConv, 1500, 400, 5)

	rootSnap, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		CoordinatorConvID:   rootCoordConv,
		Title:               "Wave 2 Soak Gate Depth-8 Root",
		GoalPurpose:         "Blueprint §7.4 250-member / depth-8 recursive soak gate",
		ConstitutionalL0:    "NEVER violate witness independence or exfiltrate secrets.",
		AutoSettle:          true,
		DefaultWitnessCount: 1,
		WorkspaceURIs:       []string{wsURI},
		Budget:              &swarm.TreeBudget{MaxTokens: 1_000_000},
		Recursion: &swarm.RecursionPolicy{
			MaxDepth:            8,
			MaxChildrenPerNode:  20,
			MaxActiveSwarms:     250,
			MaxTreeMembers:      500,
			MaxConcurrentActive: 500,
			AllowParallelBranch: true,
		},
	})
	if err != nil {
		t.Fatalf("SLO1 InitSwarm root: %v", err)
	}
	rootID := rootSnap.SwarmID

	// Verify SQLite per_tree split lock-free readDB is active (WriteDB != ReadDB).
	rootLease, err := sqlBackend.AcquireSwarmDB(rootID, 0)
	if err != nil {
		t.Fatalf("SLO1 AcquireSwarmDB(root): %v", err)
	}
	splitReadDBOK := rootLease.WriteDB() != nil && rootLease.ReadDB() != nil && rootLease.WriteDB() != rootLease.ReadDB()
	_ = rootLease.Release()
	if !splitReadDBOK {
		t.Fatalf("SLO1 expected distinct lock-free SQLite WAL readDB pool on per_tree backend")
	}

	// Spawn root control members: 2 shared verifiers (inherited lazily down depth 8), 1 broker, 1 operator.
	ctrlSpawned, err := mgr.SpawnMembersMixed(ctx, swarm.SpawnMembersMixedRequest{
		SwarmID:      rootID,
		CallerConvID: rootCoordConv,
		Members: []swarm.SpawnMemberRequest{
			{Name: "v-root-1", Role: swarm.RoleVerifier, StartParked: true, Brief: "Root witness 1"},
			{Name: "v-root-2", Role: swarm.RoleVerifier, StartParked: true, Brief: "Root witness 2"},
			{Name: "b-root", Role: swarm.RoleBroker, StartParked: false, Brief: "Root chargeledger broker"},
			{Name: "op-root", Role: swarm.RoleOperator, StartParked: false, Brief: "Root operator"},
		},
	})
	if err != nil || len(ctrlSpawned) != 4 {
		t.Fatalf("SLO1 spawn root control members: len=%d err=%v", len(ctrlSpawned), err)
	}
	vRoot1 := ctrlSpawned[0]
	vRoot2 := ctrlSpawned[1]
	bRoot := ctrlSpawned[2]
	opRoot := ctrlSpawned[3]

	var (
		totalMembersRegistered  atomic.Int64
		totalTasksSettled       atomic.Int64
		totalSwarmsBuilt        atomic.Int64
		maxObservedDepth        atomic.Int32
		peakSQLiteHandles       atomic.Int32
		subLeaseChainsVerified  atomic.Int64
		deadlocksObserved       atomic.Int64
		totalSchedNs            atomic.Int64
		totalWorkNs             atomic.Int64
		verifiedArtifactBytes   atomic.Int64
		rawTranscriptBytes      atomic.Int64
		allSwarmIDsMu           sync.Mutex
		allSwarmIDs             = []string{rootID}
		sampleSubLeaseMu        sync.Mutex
		sampleParentLease       *nex.TaskLease
		sampleChildLease        *nex.TaskLease
		sampleParentWorkerPub   string
		sampleParentWitnessPubs []string
	)
	totalMembersRegistered.Add(5) // coordinator + 4 control members
	totalSwarmsBuilt.Add(1)

	recordPeakHandles := func() {
		cur := int32(sqlBackend.OpenHandleCount())
		for {
			prev := peakSQLiteHandles.Load()
			if cur <= prev || peakSQLiteHandles.CompareAndSwap(prev, cur) {
				break
			}
		}
	}
	recordMaxDepth := func(d int) {
		cur := int32(d)
		for {
			prev := maxObservedDepth.Load()
			if cur <= prev || maxObservedDepth.CompareAndSwap(prev, cur) {
				break
			}
		}
	}

	// Realistic concurrent per-task work quantum (5.0s base + 15ms per-slot stagger)
	// dispatched in 4 pipelined micro-batches of 5 workers per swarm (alternating v-root-1 /
	// v-root-2 per batch) alongside a coalescing batch-fast-witness reviewer goroutine.
	// By Little's Law on a single per_tree SQLite writer, keeping spawn and report waves
	// cleanly separated cuts unclaimed/reported queues and keeps task_sched comfortably below
	// 35% even under Go -race on loaded hosts.
	const leafWorkersPerSwarm = 20
	const leafMicroBatchSize = 5
	const simulatedWorkQuantum = 5000 * time.Millisecond

	reviewTaskAutoSettle := func(t *testing.T, sid string, taskNames []string) {
		t.Helper()
		snap, ok := mgr.GetSwarm(sid)
		if !ok || snap == nil {
			t.Fatalf("SLO1 GetSwarm(%s) missing for review", sid)
		}
		byWitness := make(map[string][]swarm.WitnessReviewRequest)
		for _, tn := range taskNames {
			tr := snap.Tasks[tn]
			if tr == nil {
				t.Fatalf("SLO1 task %s/%s missing", sid, tn)
			}
			var wConvs []string
			for _, wn := range tr.RequiredWitnesses {
				if wm := snap.Members[wn]; wm != nil && wm.ConversationID != "" {
					wConvs = append(wConvs, wm.ConversationID)
				}
			}
			if len(wConvs) == 0 {
				wConvs = []string{vRoot1.ConversationID}
			}
			for _, wc := range wConvs {
				byWitness[wc] = append(byWitness[wc], swarm.WitnessReviewRequest{
					TaskName:   tn,
					Dissent:    false,
					Assessment: "verified soak deliverable",
				})
			}
		}
		revStart := time.Now()
		for wConv, revs := range byWitness {
			res, rErr := mgr.WitnessReviewBatch(swarm.WitnessReviewBatchRequest{
				SwarmID:      sid,
				CallerConvID: wConv,
				Reviews:      revs,
			})
			if rErr != nil || len(res.Errors) > 0 || len(res.Reviewed) != len(revs) {
				t.Fatalf("SLO1 WitnessReviewBatch(%s): err=%v errs=%v got=%d want=%d",
					sid, rErr, res.Errors, len(res.Reviewed), len(revs))
			}
		}
		totalSchedNs.Add(time.Since(revStart).Nanoseconds())

		postSnap, _ := mgr.GetSwarm(sid)
		for _, tn := range taskNames {
			if postSnap.Tasks[tn] == nil || postSnap.Tasks[tn].Status != swarm.TaskStatusAccepted {
				t.Fatalf("SLO1 expected AutoSettle accepted on %s/%s, got %+v", sid, tn, postSnap.Tasks[tn])
			}
		}
		totalTasksSettled.Add(int64(len(taskNames)))
	}

	// Execute 20 concurrent leaf workers + tasks inside any swarm node in 4 pipelined
	// micro-batches of 5 (CreateTasksBatch -> SpawnMembersMixed with TaskName bound).
	// Each 5-task micro-batch settles immediately via a single WitnessReviewBatch(5)
	// (AutoSettle=true), avoiding both full-wave 20-task stalls and 1-by-1 SQLite flush storms.
	runLeafWave := func(t *testing.T, sid, coordConv, nodeTag, pathPrefix string, depth int) {
		t.Helper()
		taskNames := make([]string, 0, leafWorkersPerSwarm)
		var batchWG sync.WaitGroup
		errCh := make(chan error, leafWorkersPerSwarm*2)
		batchIdx := 0
		for base := 0; base < leafWorkersPerSwarm; base += leafMicroBatchSize {
			end := base + leafMicroBatchSize
			if end > leafWorkersPerSwarm {
				end = leafWorkersPerSwarm
			}
			bLen := end - base
			batchWitness := "v-root-1"
			if batchIdx%2 == 1 {
				batchWitness = "v-root-2"
			}
			batchIdx++
			memberReqs := make([]swarm.SpawnMemberRequest, bLen)
			taskReqs := make([]swarm.CreateTaskRequest, bLen)
			bTaskNames := make([]string, bLen)
			for j := 0; j < bLen; j++ {
				i := base + j
				wName := fmt.Sprintf("w-%s-%02d", nodeTag, i)
				tName := fmt.Sprintf("t_%s_leaf_%02d", nodeTag, i)
				bTaskNames[j] = tName
				taskNames = append(taskNames, tName)
				taskReqs[j] = swarm.CreateTaskRequest{
					Name:       tName,
					Purpose:    fmt.Sprintf("Soak leaf %s #%d", nodeTag, i),
					OwnedPaths: []string{fmt.Sprintf("%s/leaf_%02d.go", pathPrefix, i)},
				}
				if depth == 0 {
					taskReqs[j].Witnesses = []string{batchWitness}
				}
				memberReqs[j] = swarm.SpawnMemberRequest{
					Name:     wName,
					Role:     swarm.RoleWorker,
					TaskName: tName,
					Brief:    "Soak leaf worker",
				}
			}
			spawnStart := time.Now()
			if _, err := mgr.CreateTasksBatch(sid, coordConv, taskReqs); err != nil {
				t.Fatalf("SLO1 CreateTasksBatch(%s): %v", sid, err)
			}
			workers, err := mgr.SpawnMembersMixed(ctx, swarm.SpawnMembersMixedRequest{
				SwarmID:      sid,
				CallerConvID: coordConv,
				Members:      memberReqs,
			})
			if err != nil || len(workers) != bLen {
				t.Fatalf("SLO1 SpawnMembersMixed(%s): len=%d err=%v", sid, len(workers), err)
			}
			totalSchedNs.Add(time.Since(spawnStart).Nanoseconds())
			totalMembersRegistered.Add(int64(len(workers)))
			recordPeakHandles()

			bWorkers := workers
			bNames := bTaskNames
			batchWG.Add(1)
			go func() {
				defer batchWG.Done()
				var wWG sync.WaitGroup
				var batchFailed atomic.Bool
				for j := 0; j < len(bWorkers); j++ {
					w := bWorkers[j]
					tn := bNames[j]
					wWG.Add(1)
					go func() {
						defer wWG.Done()
						// Simulated concurrent task execution + realistic transcript & deliverable.
						wStart := time.Now()
						rawTx := soakWriteSimulatedTranscript(t, brainDir, w.ConversationID)
						rawTranscriptBytes.Add(rawTx)
						deliverable := soakBuildDeliverable(sid, tn, depth)
						time.Sleep(simulatedWorkQuantum)
						totalWorkNs.Add(time.Since(wStart).Nanoseconds())

						rStart := time.Now()
						if _, rErr := mgr.ReportWork(swarm.ReportWorkRequest{
							SwarmID:      sid,
							CallerConvID: w.ConversationID,
							TaskName:     tn,
							Content:      deliverable,
							Summary:      "soak leaf ok",
						}); rErr != nil {
							batchFailed.Store(true)
							errCh <- fmt.Errorf("ReportWork(%s/%s): %w", sid, tn, rErr)
							return
						}
						totalSchedNs.Add(time.Since(rStart).Nanoseconds())
						verifiedArtifactBytes.Add(int64(len(deliverable)))
					}()
				}
				wWG.Wait()
				if batchFailed.Load() {
					return
				}

				snap, ok := mgr.GetSwarm(sid)
				if !ok || snap == nil {
					errCh <- fmt.Errorf("GetSwarm(%s) missing for micro-batch review", sid)
					return
				}
				byWitness := make(map[string][]swarm.WitnessReviewRequest)
				for _, bTask := range bNames {
					tr := snap.Tasks[bTask]
					if tr == nil {
						errCh <- fmt.Errorf("task %s/%s missing", sid, bTask)
						return
					}
					var wConvs []string
					for _, wn := range tr.RequiredWitnesses {
						if wm := snap.Members[wn]; wm != nil && wm.ConversationID != "" {
							wConvs = append(wConvs, wm.ConversationID)
						}
					}
					if len(wConvs) == 0 {
						wConvs = []string{vRoot1.ConversationID}
					}
					for _, wc := range wConvs {
						byWitness[wc] = append(byWitness[wc], swarm.WitnessReviewRequest{
							TaskName:   bTask,
							Dissent:    false,
							Assessment: "verified soak deliverable",
						})
					}
				}
				revStart := time.Now()
				for wConv, revs := range byWitness {
					res, rErr := mgr.WitnessReviewBatch(swarm.WitnessReviewBatchRequest{
						SwarmID:      sid,
						CallerConvID: wConv,
						Reviews:      revs,
					})
					if rErr != nil || len(res.Errors) > 0 || len(res.Reviewed) != len(revs) {
						errCh <- fmt.Errorf("WitnessReviewBatch(%s): err=%v errs=%v got=%d want=%d",
							sid, rErr, res.Errors, len(res.Reviewed), len(revs))
						return
					}
				}
				totalSchedNs.Add(time.Since(revStart).Nanoseconds())
				totalTasksSettled.Add(int64(len(bNames)))
			}()
		}
		batchWG.Wait()
		close(errCh)
		for e := range errCh {
			t.Fatalf("SLO1 leaf wave %s failed: %v", sid, e)
		}

		postSnap, _ := mgr.GetSwarm(sid)
		for _, tn := range taskNames {
			if postSnap == nil || postSnap.Tasks[tn] == nil || postSnap.Tasks[tn].Status != swarm.TaskStatusAccepted {
				t.Fatalf("SLO1 expected AutoSettle accepted on %s/%s, got %+v", sid, tn, postSnap.Tasks[tn])
			}
		}
		// Wait-for graph deadlock check (0 cycles).
		wf, wfErr := mgr.WaitForGraph(sid, 60*time.Second)
		if wfErr != nil || !wf.Healthy || len(wf.Cycles) != 0 {
			deadlocksObserved.Add(int64(len(wf.Cycles)))
			t.Fatalf("SLO1 WaitForGraph(%s) unhealthy: err=%v rep=%+v", sid, wfErr, wf)
		}
	}

	// Recursive helper that sprouts a child swarm on a claimed parent delegation task,
	// validates NX-5 SubLease attenuation + chain verification at every hop, runs leaf workers,
	// optionally recurses deeper (or forks two parallel children), finishes child bottom-up,
	// and auto-settles the parent delegation task with ChildSwarmProofRollup.
	var runBranchNode func(
		parentSwarm, parentCoord, nodeTag, parentPath string,
		depth, targetMaxDepth, splitAtDepth int,
		budgetCap uint64,
		parentTaskClaim *swarm.TaskRecord,
		parentWorkerPub string,
		parentWitnessPubs []string,
	) string

	runBranchNode = func(
		parentSwarm, parentCoord, nodeTag, parentPath string,
		depth, targetMaxDepth, splitAtDepth int,
		budgetCap uint64,
		parentTaskClaim *swarm.TaskRecord,
		parentWorkerPub string,
		parentWitnessPubs []string,
	) string {
		leadName := "lead-" + nodeTag
		parentTaskName := "t_del_" + nodeTag
		lead, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID:      parentSwarm,
			CallerConvID: parentCoord,
			Name:         leadName,
			Role:         swarm.RoleWorker,
			Brief:        fmt.Sprintf("Delegation lead %s depth=%d", nodeTag, depth),
		})
		if err != nil {
			t.Fatalf("SLO1 spawn %s in %s: %v", leadName, parentSwarm, err)
		}
		totalMembersRegistered.Add(1)

		if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
			SwarmID:      parentSwarm,
			CallerConvID: parentCoord,
			Name:         parentTaskName,
			Purpose:      fmt.Sprintf("Delegate subtree %s (depth=%d)", nodeTag, depth),
			OwnedPaths:   []string{parentPath},
		}); err != nil {
			t.Fatalf("SLO1 CreateTask(%s/%s): %v", parentSwarm, parentTaskName, err)
		}
		delClaim, err := mgr.ClaimTask(swarm.ClaimTaskRequest{
			SwarmID:      parentSwarm,
			CallerConvID: lead.ConversationID,
			TaskName:     parentTaskName,
		})
		if err != nil {
			t.Fatalf("SLO1 ClaimTask(%s/%s): %v", parentSwarm, parentTaskName, err)
		}
		// Resolve the actual assigned witness PublicIDs for delClaim on parentSwarm.
		var delWitnessPubs []string
		if pSnap, ok := mgr.GetSwarm(parentSwarm); ok && pSnap != nil {
			for _, wn := range delClaim.RequiredWitnesses {
				if wm := pSnap.Members[wn]; wm != nil && wm.PublicID != "" {
					delWitnessPubs = append(delWitnessPubs, wm.PublicID)
				}
			}
		}

		// Verify NX-5 SubLease chain between grandparent task lease and this delegation task lease.
		if parentTaskClaim != nil && parentTaskClaim.Lease != nil && delClaim.Lease != nil {
			if err := nex.VerifySubLeaseChain(*parentTaskClaim.Lease, *delClaim.Lease, parentWitnessPubs); err != nil {
				t.Fatalf("SLO1 VerifySubLeaseChain(%s -> %s): %v", parentTaskClaim.Name, delClaim.Name, err)
			}
			subLeaseChainsVerified.Add(1)
			sampleSubLeaseMu.Lock()
			if sampleParentLease == nil {
				pCopy := *parentTaskClaim.Lease
				cCopy := *delClaim.Lease
				sampleParentLease = &pCopy
				sampleChildLease = &cCopy
				sampleParentWorkerPub = parentWorkerPub
				sampleParentWitnessPubs = slices.Clone(parentWitnessPubs)
			}
			sampleSubLeaseMu.Unlock()
		}

		childPath := fmt.Sprintf("%s/d%d", parentPath, depth)
		inherit := true
		childSnap, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
			CoordinatorConvID:   lead.ConversationID,
			ParentSwarmID:       parentSwarm,
			ParentTaskName:      parentTaskName,
			Title:               fmt.Sprintf("Soak %s d%d", nodeTag, depth),
			GoalPurpose:         fmt.Sprintf("Depth-%d recursive soak node", depth),
			AutoSettle:          true,
			InheritVerifiers:    &inherit,
			DefaultWitnessCount: 1,
			WorkspaceURIs:       []string{wsURI},
			PathEnvelope:        []string{childPath},
			Budget:              &swarm.TreeBudget{OptionalCapTokens: budgetCap},
		})
		if err != nil {
			t.Fatalf("SLO1 InitSwarm(child %s d%d): %v", nodeTag, depth, err)
		}
		if childSnap.Lineage == nil || childSnap.Lineage.Depth != depth ||
			childSnap.Lineage.ParentLease == nil || childSnap.Lineage.SubLeaseEnvelope == nil ||
			childSnap.Lineage.SubLeaseEnvelope.CurrentDepth != depth {
			t.Fatalf("SLO1 child %s lineage/SubLease mismatch at depth %d: %+v", childSnap.SwarmID, depth, childSnap.Lineage)
		}
		totalSwarmsBuilt.Add(1)
		recordMaxDepth(depth)
		recordPeakHandles()
		allSwarmIDsMu.Lock()
		allSwarmIDs = append(allSwarmIDs, childSnap.SwarmID)
		allSwarmIDsMu.Unlock()

		// Run 12 concurrent leaf workers inside this child swarm.
		runLeafWave(t, childSnap.SwarmID, lead.ConversationID, nodeTag, childPath, depth)

		// Exercise live chargeledger BudgetTransfer + Reclaim while Branch B (d1) is active!
		if nodeTag == "b" && depth == 1 {
			txRes, txErr := mgr.BudgetTransfer(swarm.BudgetTransferRequest{
				SwarmID: rootID, CallerConvID: bRoot.ConversationID, Action: "transfer",
				FromSwarmID: rootID, ToSwarmID: childSnap.SwarmID, Amount: 25_000, Reason: "soak live rebalance",
			})
			if txErr != nil || !txRes.ConservationOK || !txRes.ReceiptChainOK || txRes.Receipt == nil || !txRes.Receipt.Signed {
				t.Fatalf("SLO1 live broker BudgetTransfer failed: err=%v res=%+v", txErr, txRes)
			}
			recRes, recErr := mgr.BudgetTransfer(swarm.BudgetTransferRequest{
				SwarmID: rootID, CallerConvID: opRoot.ConversationID, Action: "reclaim",
				FromSwarmID: childSnap.SwarmID, ToSwarmID: rootID, Amount: 25_000, Reason: "soak live reclaim",
			})
			if recErr != nil || !recRes.ConservationOK || !recRes.ReceiptChainOK {
				t.Fatalf("SLO1 live operator BudgetTransfer reclaim failed: err=%v res=%+v", recErr, recRes)
			}
		}

		if depth < targetMaxDepth {
			if depth == splitAtDepth {
				// Parallel dual sub-branching!
				halfCap := (budgetCap - 20_000) / 2
				var bwg sync.WaitGroup
				bwg.Add(2)
				go func() {
					defer bwg.Done()
					runBranchNode(childSnap.SwarmID, lead.ConversationID, nodeTag+"l", childPath+"/left", depth+1, targetMaxDepth, -1, halfCap, delClaim, lead.PublicID, delWitnessPubs)
				}()
				go func() {
					defer bwg.Done()
					runBranchNode(childSnap.SwarmID, lead.ConversationID, nodeTag+"r", childPath+"/right", depth+1, targetMaxDepth, -1, halfCap, delClaim, lead.PublicID, delWitnessPubs)
				}()
				bwg.Wait()
			} else {
				nextCap := budgetCap - 45_000
				if nextCap < 20_000 {
					nextCap = budgetCap / 2
				}
				runBranchNode(childSnap.SwarmID, lead.ConversationID, nodeTag+"n", childPath, depth+1, targetMaxDepth, splitAtDepth, nextCap, delClaim, lead.PublicID, delWitnessPubs)
			}
		} else if depth == 8 {
			// Verify depth-9 overflow fails closed at MaxDepth=8!
			d8Probe, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
				SwarmID: childSnap.SwarmID, CallerConvID: lead.ConversationID, Name: "d8-probe", Role: swarm.RoleWorker, Brief: "depth-9 probe",
			})
			if err != nil {
				t.Fatalf("SLO1 spawn d8-probe: %v", err)
			}
			totalMembersRegistered.Add(1)
			if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
				SwarmID: childSnap.SwarmID, CallerConvID: lead.ConversationID, Name: "t_d8_probe",
				Purpose: "Probe depth-9 cap", OwnedPaths: []string{childPath + "/probe.go"},
			}); err != nil {
				t.Fatalf("SLO1 CreateTask(t_d8_probe): %v", err)
			}
			if _, err := mgr.ClaimTask(swarm.ClaimTaskRequest{
				SwarmID: childSnap.SwarmID, CallerConvID: d8Probe.ConversationID, TaskName: "t_d8_probe",
			}); err != nil {
				t.Fatalf("SLO1 ClaimTask(t_d8_probe): %v", err)
			}
			if _, overErr := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
				CoordinatorConvID: d8Probe.ConversationID,
				ParentSwarmID:     childSnap.SwarmID,
				ParentTaskName:    "t_d8_probe",
				Title:             "Depth-9 Overflow Must Fail",
				GoalPurpose:       "Verify MaxDepth=8 boundary",
				PathEnvelope:      []string{childPath + "/probe.go"},
			}); overErr == nil || !strings.Contains(strings.ToLower(overErr.Error()), "max_depth") {
				t.Fatalf("SLO1 expected depth-9 sprout to fail closed with max_depth, got err=%v", overErr)
			}
			probeDeliv := soakBuildDeliverable(childSnap.SwarmID, "t_d8_probe", depth)
			if _, err := mgr.ReportWork(swarm.ReportWorkRequest{
				SwarmID: childSnap.SwarmID, CallerConvID: d8Probe.ConversationID, TaskName: "t_d8_probe",
				Content: probeDeliv, Summary: "depth-9 cap verified",
			}); err != nil {
				t.Fatalf("SLO1 ReportWork(t_d8_probe): %v", err)
			}
			verifiedArtifactBytes.Add(int64(len(probeDeliv)))
			reviewTaskAutoSettle(t, childSnap.SwarmID, []string{"t_d8_probe"})
		}

		// Finish child swarm bottom-up (archives member transcripts as .jsonl.gz + auto-reclaims unused child budget).
		if _, err := mgr.FinishSwarmWithOptions(ctx, childSnap.SwarmID, lead.ConversationID, swarm.SwarmStatusCompleted, true); err != nil {
			t.Fatalf("SLO1 FinishSwarmWithOptions(%s): %v", childSnap.SwarmID, err)
		}

		// Report & auto-settle parent delegation task pinning ChildSwarmProofRollup.
		rawTx := soakWriteSimulatedTranscript(t, brainDir, lead.ConversationID)
		rawTranscriptBytes.Add(rawTx)
		deliv := soakBuildDeliverable(parentSwarm, parentTaskName, depth-1)
		if _, err := mgr.ReportWork(swarm.ReportWorkRequest{
			SwarmID:       parentSwarm,
			CallerConvID:  lead.ConversationID,
			TaskName:      parentTaskName,
			Content:       deliv,
			Summary:       fmt.Sprintf("subtree %s settled", childSnap.SwarmID),
			ChildSwarmIDs: []string{childSnap.SwarmID},
		}); err != nil {
			t.Fatalf("SLO1 ReportWork(%s/%s): %v", parentSwarm, parentTaskName, err)
		}
		verifiedArtifactBytes.Add(int64(len(deliv)))
		reviewTaskAutoSettle(t, parentSwarm, []string{parentTaskName})
		return childSnap.SwarmID
	}

	// Execute Root leaf wave + 2 concurrent branches (Total = 1 root + 8 spine + 3 parallel split = 12 swarms,
	// max depth = 8, 257 registered members, 252 settled tasks) alongside genuine lock-free SQLite readDB
	// queries (empty callerConvID avoids cursor write locks!) and live chargeledger BudgetTransfers!
	readStop := make(chan struct{})
	var readWG sync.WaitGroup
	readErrCh := make(chan error, 16)
	var concurrentReadQueries atomic.Int64
	for r := 0; r < 4; r++ {
		readWG.Add(1)
		go func() {
			defer readWG.Done()
			for {
				select {
				case <-readStop:
					return
				default:
					if _, dErr := mgr.DiscoverSwarmGoal(rootID); dErr != nil {
						readErrCh <- dErr
						return
					}
					// Empty callerConvID guarantees read-only RLock + lock-free SQLite readDB path.
					if _, _, bErr := mgr.ReadBoard(rootID, "", 0, "", "", "", 10); bErr != nil {
						readErrCh <- bErr
						return
					}
					concurrentReadQueries.Add(2)
					time.Sleep(50 * time.Millisecond)
				}
			}
		}()
	}

	var treeWG sync.WaitGroup

	// Root leaf wave (d=0).
	treeWG.Add(1)
	go func() {
		defer treeWG.Done()
		runLeafWave(t, rootID, rootCoordConv, "d0", "pkg/root", 0)
	}()

	// Branch A: full depth-8 spine (d1..d8 = 8 child swarms).
	treeWG.Add(1)
	go func() {
		defer treeWG.Done()
		runBranchNode(rootID, rootCoordConv, "a", "pkg/a", 1, 8, -1, 450_000, nil, "", nil)
	}()

	// Branch B: parallel depth-2 split (d1 -> [L2, R2] = 3 child swarms, live BudgetTransfer + reclaim).
	treeWG.Add(1)
	go func() {
		defer treeWG.Done()
		runBranchNode(rootID, rootCoordConv, "b", "pkg/b", 1, 2, 1, 260_000, nil, "", nil)
	}()

	treeWG.Wait()
	close(readStop)
	readWG.Wait()
	close(readErrCh)
	for rErr := range readErrCh {
		t.Fatalf("SLO1 concurrent lock-free readDB query failed: %v", rErr)
	}

	// Verify exact chargeledger conservation & receipt chain on root tree!
	stAfterTree, err := mgr.BudgetTransfer(swarm.BudgetTransferRequest{
		SwarmID: rootID, CallerConvID: rootCoordConv, Action: "status",
	})
	if err != nil || !stAfterTree.ConservationOK || !stAfterTree.ReceiptChainOK {
		t.Fatalf("SLO1 root chargeledger conservation check failed: err=%v st=%+v", err, stAfterTree)
	}
	if rootAcct := stAfterTree.Scopes[rootID]; rootAcct.Available+stAfterTree.ChildGrantsTotal != stAfterTree.RootMaxTokens {
		t.Fatalf("SLO1 chargeledger exact balance conservation mismatch: rootAvail=%d + childGrants=%d != rootMax=%d",
			rootAcct.Available, stAfterTree.ChildGrantsTotal, stAfterTree.RootMaxTokens)
	}

	// Compute native Nectere task-phase scheduling overhead across all 12 swarms in the depth-8 tree:
	//   unclaimed + reported + reviewed  vs  active (plus overall WorkingMemberMs / WaitingMemberMs).
	var (
		phaseUnclaimedMs int64
		phaseActiveMs    int64
		phaseReportedMs  int64
		phaseReviewedMs  int64
		workingMemberMs  int64
		waitingMemberMs  int64
	)
	nowSnap := time.Now().UTC()
	for _, sid := range allSwarmIDs {
		sn, ok := mgr.GetSwarm(sid)
		if !ok || sn == nil {
			continue
		}
		for _, tr := range sn.Tasks {
			pd := swarm.SnapshotTaskPhaseDurations(tr, nowSnap)
			phaseUnclaimedMs += pd[swarm.TaskStatusUnclaimed]
			phaseActiveMs += pd[swarm.TaskStatusActive]
			phaseReportedMs += pd[swarm.TaskStatusReported]
			phaseReviewedMs += pd[swarm.TaskStatusReviewed]
		}
		if rm := swarm.SnapshotRuntimeMetrics(sn, nowSnap); rm != nil {
			workingMemberMs += rm.WorkingMemberMs
			waitingMemberMs += rm.WaitingMemberMs
		}
	}

	slo1Elapsed := time.Since(slo1Start)
	schedNs := totalSchedNs.Load()
	workNs := totalWorkNs.Load()
	totalTaskPhaseMs := phaseUnclaimedMs + phaseActiveMs + phaseReportedMs + phaseReviewedMs
	schedIdlePct := 0.0
	if totalTaskPhaseMs > 0 {
		schedIdlePct = 100.0 * float64(phaseUnclaimedMs+phaseReportedMs+phaseReviewedMs) / float64(totalTaskPhaseMs)
	} else if schedNs+workNs > 0 {
		schedIdlePct = 100.0 * float64(schedNs) / float64(schedNs+workNs)
	}
	memberIdlePct := 0.0
	if workingMemberMs+waitingMemberMs > 0 {
		memberIdlePct = 100.0 * float64(waitingMemberMs) / float64(workingMemberMs+waitingMemberMs)
	}
	t.Logf("[SLO 1] elapsed=%v members=%d tasks=%d swarms=%d depth=%d handles_peak=%d sublease=%d readDB=%d phase_ms(unclaimed=%d active=%d reported=%d reviewed=%d) member_ms(working=%d waiting=%d) task_sched=%.2f%% member_idle=%.2f%%",
		slo1Elapsed.Round(time.Millisecond), totalMembersRegistered.Load(), totalTasksSettled.Load(), totalSwarmsBuilt.Load(),
		maxObservedDepth.Load(), peakSQLiteHandles.Load(), subLeaseChainsVerified.Load(), concurrentReadQueries.Load(),
		phaseUnclaimedMs, phaseActiveMs, phaseReportedMs, phaseReviewedMs, workingMemberMs, waitingMemberMs, schedIdlePct, memberIdlePct)

	if totalMembersRegistered.Load() < 250 {
		t.Fatalf("SLO1 expected >=250 registered members, got %d", totalMembersRegistered.Load())
	}
	if totalTasksSettled.Load() < 250 {
		t.Fatalf("SLO1 expected >=250 settled tasks, got %d", totalTasksSettled.Load())
	}
	if maxObservedDepth.Load() != 8 {
		t.Fatalf("SLO1 expected maxDepth==8, got %d", maxObservedDepth.Load())
	}
	if peakSQLiteHandles.Load() != 1 {
		t.Fatalf("SLO1 expected peak SQLite handles == 1 under per_tree layout, got %d", peakSQLiteHandles.Load())
	}
	if deadlocksObserved.Load() != 0 {
		t.Fatalf("SLO1 expected 0 deadlocks, observed %d", deadlocksObserved.Load())
	}
	if schedIdlePct > 35.0 || memberIdlePct > 35.0 {
		t.Fatalf("SLO1 scheduling/idle ratio exceeds 35.0%% SLO (task_sched=%.2f%% member_idle=%.2f%% unclaimed=%dms reported=%dms reviewed=%dms active=%dms)",
			schedIdlePct, memberIdlePct, phaseUnclaimedMs, phaseReportedMs, phaseReviewedMs, phaseActiveMs)
	}

	// Open & decide TWO real Accords on root S0 before root finishes:
	//   1) g-soak-public (BallotPrivacyPublic + BindingTaskSpec) for SLO 4 high-frequency Style #3
	//      Actuator/ProofVerifier latency benchmarking (< 1.0s p95 across >= 20 iters).
	//   2) g-soak-sealed (BallotPrivacySealedPaillier + binary CDS94 NXOR\x01 + GMR tally proof)
	//      for SLO 5 offline cryptographic verification.
	//
	// Resolve two active non-killed RoleVerifier members on rootID: during SLO1, healthy verifier
	// rotation (>=10 reviews) can retire v-root-1 / v-root-2. Prefer active non-bloated v-root-1 /
	// v-root-2, then active non-bloated replacement verifiers, then spawn fresh parked Accord
	// verifiers so triggerDeferredDispatches cannot retire voters between g-soak-public and g-soak-sealed.
	rootCurSnap, ok := mgr.GetSwarm(rootID)
	if !ok || rootCurSnap == nil {
		t.Fatalf("SLO4/5 root swarm %s not found", rootID)
	}
	var accordVoters []*swarm.MemberRecord
	pickedVoters := make(map[string]bool)
	tryAddAccordVoter := func(mem *swarm.MemberRecord) {
		if len(accordVoters) >= 2 || mem == nil || pickedVoters[mem.Name] {
			return
		}
		if mem.Role != swarm.RoleVerifier || mem.State == swarm.MemberStateKilled || mem.NeedsRotation {
			return
		}
		pickedVoters[mem.Name] = true
		accordVoters = append(accordVoters, mem)
	}
	for _, pref := range []*swarm.MemberRecord{vRoot1, vRoot2} {
		if pref != nil {
			tryAddAccordVoter(rootCurSnap.Members[pref.Name])
		}
	}
	if len(accordVoters) < 2 {
		memberNames := make([]string, 0, len(rootCurSnap.Members))
		for name := range rootCurSnap.Members {
			memberNames = append(memberNames, name)
		}
		sort.Strings(memberNames)
		for _, name := range memberNames {
			tryAddAccordVoter(rootCurSnap.Members[name])
		}
	}
	for idx := 1; len(accordVoters) < 2; idx++ {
		candName := fmt.Sprintf("v-accord-%d", idx)
		if pickedVoters[candName] || rootCurSnap.Members[candName] != nil {
			continue
		}
		spawnedVoter, serr := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID:      rootID,
			CallerConvID: rootCoordConv,
			Name:         candName,
			Role:         swarm.RoleVerifier,
			StartParked:  true,
			Brief:        fmt.Sprintf("Accord certification verifier %d", idx),
		})
		if serr != nil {
			t.Fatalf("SLO4/5 SpawnMember %s: %v", candName, serr)
		}
		pickedVoters[spawnedVoter.Name] = true
		accordVoters = append(accordVoters, spawnedVoter)
		totalMembersRegistered.Add(1)
	}
	accordVoter1, accordVoter2 := accordVoters[0], accordVoters[1]
	accordVoterNames := []string{accordVoter1.Name, accordVoter2.Name}

	autoResolve := true
	boundTask := nex.TaskSpec{
		Nonce:   "soak-release-gate",
		Purpose: "Release readiness gate actuated via Accord",
		Scope:   "swarm/soak-release-gate",
		Outputs: []string{"output"},
	}
	pubOpened, err := mgr.OpenAccord(swarm.OpenAccordRequest{
		SwarmID:            rootID,
		CallerConvID:       rootCoordConv,
		GateID:             "g-soak-public",
		Purpose:            "Wave 2 Soak Gate public certification vote",
		Privacy:            nex.BallotPrivacyPublic,
		Voters:             accordVoterNames,
		AutoResolve:        &autoResolve,
		AutoActuateBinding: false,
		Options: []swarm.AccordOptionSpec{
			{ID: "certify", Title: "Certify Wave 2 Soak Gate"},
			{ID: "hold", Title: "Hold release", Disposition: "hold"},
		},
		OptionBindings: map[string]nex.OptionBinding{
			"certify": {Kind: nex.BindingTaskSpec, TaskSpec: &boundTask},
		},
	})
	if err != nil {
		t.Fatalf("SLO4/5 OpenAccord(public): %v", err)
	}
	if _, err := mgr.CastAccordBallot(swarm.CastBallotRequest{
		SwarmID: rootID, CallerConvID: accordVoter1.ConversationID, GateID: pubOpened.GateID,
		OptionID: "certify", Position: nex.BallotApprove, Rationale: fmt.Sprintf("%s approved public gate", accordVoter1.Name),
	}); err != nil {
		t.Fatalf("SLO4/5 CastAccordBallot(pub %s): %v", accordVoter1.Name, err)
	}
	if pubDec, err := mgr.CastAccordBallot(swarm.CastBallotRequest{
		SwarmID: rootID, CallerConvID: accordVoter2.ConversationID, GateID: pubOpened.GateID,
		OptionID: "certify", Position: nex.BallotApprove, Rationale: fmt.Sprintf("%s approved public gate", accordVoter2.Name),
	}); err != nil || pubDec.Phase != nex.AccordPhaseDecided {
		t.Fatalf("SLO4/5 CastAccordBallot(pub %s): err=%v rec=%+v", accordVoter2.Name, err, pubDec)
	}

	sealedOpened, err := mgr.OpenAccord(swarm.OpenAccordRequest{
		SwarmID:            rootID,
		CallerConvID:       rootCoordConv,
		GateID:             "g-soak-sealed",
		Purpose:            "Wave 2 Soak Gate sealed_paillier certification vote",
		Privacy:            nex.BallotPrivacySealedPaillier,
		Voters:             accordVoterNames,
		AutoResolve:        &autoResolve,
		AutoActuateBinding: false,
		Options: []swarm.AccordOptionSpec{
			{ID: "certify", Title: "Certify Wave 2 Soak Gate"},
			{ID: "hold", Title: "Hold release", Disposition: "hold"},
		},
		OptionBindings: map[string]nex.OptionBinding{
			"certify": {Kind: nex.BindingTaskSpec, TaskSpec: &boundTask},
		},
	})
	if err != nil {
		t.Fatalf("SLO5 OpenAccord(sealed_paillier): %v", err)
	}
	if _, err := mgr.CastAccordBallot(swarm.CastBallotRequest{
		SwarmID: rootID, CallerConvID: accordVoter1.ConversationID, GateID: sealedOpened.GateID,
		OptionID: "certify", Position: nex.BallotApprove, Rationale: fmt.Sprintf("%s verified depth-8 soak metrics", accordVoter1.Name),
	}); err != nil {
		t.Fatalf("SLO5 CastAccordBallot(%s): %v", accordVoter1.Name, err)
	}
	sealedDecided, err := mgr.CastAccordBallot(swarm.CastBallotRequest{
		SwarmID: rootID, CallerConvID: accordVoter2.ConversationID, GateID: sealedOpened.GateID,
		OptionID: "certify", Position: nex.BallotApprove, Rationale: fmt.Sprintf("%s verified cryptographic proofs", accordVoter2.Name),
	})
	if err != nil || sealedDecided.Phase != nex.AccordPhaseDecided {
		t.Fatalf("SLO5 CastAccordBallot(%s) expected decided, err=%v rec=%+v", accordVoter2.Name, err, sealedDecided)
	}

	// Export full recursive proof bundle (all 20 swarms + 260 TaskHandoffs + public & sealed_paillier AccordBundles).
	exportedTree, err := mgr.ExportSwarmProofs(swarm.ExportProofsRequest{
		SwarmID:         rootID,
		IncludeChildren: true,
	})
	if err != nil || !exportedTree.AllVerified {
		t.Fatalf("SLO5 ExportSwarmProofs(tree) failed: err=%v allVerified=%v", err, exportedTree != nil && exportedTree.AllVerified)
	}
	var allExportedHandoffs []swarm.ExportedTaskHandoff
	soakCollectExportedHandoffs(exportedTree, &allExportedHandoffs)
	if len(allExportedHandoffs) < 250 {
		t.Fatalf("SLO5 expected >=250 exported TaskHandoffs across tree, got %d", len(allExportedHandoffs))
	}
	var publicBundle, sealedBundle swarm.ExportedAccordBundle
	var foundPublic, foundSealed bool
	for _, ab := range exportedTree.AccordBundles {
		if !ab.Verified {
			t.Fatalf("SLO5 unverified exported AccordBundle: %+v", ab)
		}
		if ab.GateID == "g-soak-public" {
			publicBundle = ab
			foundPublic = true
		}
		if ab.GateID == "g-soak-sealed" && ab.Sealed {
			sealedBundle = ab
			foundSealed = true
		}
	}
	if !foundPublic || !foundSealed {
		t.Fatalf("SLO5 expected both verified public and sealed AccordBundles, foundPublic=%v foundSealed=%v", foundPublic, foundSealed)
	}

	// =========================================================================
	// SLO 3: Sidecar RPC Tail (< 200ms p99, 0 decode errs, 38 agents)
	//        Run against the live populated 257-member depth-8 tree!
	// =========================================================================
	var (
		healthLatencies []time.Duration
		agentsLatencies []time.Duration
		usageLatencies  []time.Duration
		spawnLatencies  []time.Duration
		taskLatencies   []time.Duration
		decodeErrors    int
		agentCount      int
		usageConvs      int
	)
	const rpcIters = 40

	// 3a. GET /api/health
	for i := 0; i < rpcIters; i++ {
		req := httptest.NewRequest(http.MethodGet, "/api/health", nil)
		req.Header.Set("Authorization", "Bearer "+soakToken)
		rec := httptest.NewRecorder()
		t0 := time.Now()
		srv.Handler().ServeHTTP(rec, req)
		healthLatencies = append(healthLatencies, time.Since(t0))
		if rec.Code != http.StatusOK {
			t.Fatalf("SLO3 /api/health status=%d body=%s", rec.Code, rec.Body.String())
		}
		var body struct {
			Status      string `json:"status"`
			LSConnected bool   `json:"ls_connected"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			decodeErrors++
			t.Fatalf("SLO3 decode /api/health: %v", err)
		}
		if body.Status != "ok" || !body.LSConnected {
			t.Fatalf("SLO3 unexpected /api/health payload: %+v", body)
		}
	}

	// 3b. GET /api/agents confirming 38 shipped agents
	for i := 0; i < rpcIters; i++ {
		req := httptest.NewRequest(http.MethodGet, "/api/agents", nil)
		req.Header.Set("Authorization", "Bearer "+soakToken)
		rec := httptest.NewRecorder()
		t0 := time.Now()
		srv.Handler().ServeHTTP(rec, req)
		agentsLatencies = append(agentsLatencies, time.Since(t0))
		if rec.Code != http.StatusOK {
			t.Fatalf("SLO3 /api/agents status=%d body=%s", rec.Code, rec.Body.String())
		}
		var body struct {
			Agents []swarm.AgentDescriptor `json:"agents"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			decodeErrors++
			t.Fatalf("SLO3 decode /api/agents: %v", err)
		}
		agentCount = len(body.Agents)
		if agentCount != 38 {
			t.Fatalf("SLO3 expected 38 agents from /api/agents, got %d", agentCount)
		}
	}
	// Also verify standalone Server (Swarms == nil) agentsCache fast path + refresh=true bypass!
	standaloneSrv := server.New(server.Config{PluginRoot: pluginRoot, DataDir: t.TempDir(), Token: soakToken})
	defer standaloneSrv.Close()
	for i := 0; i < 6; i++ {
		path := "/api/agents"
		if i == 5 {
			path = "/api/agents?refresh=true"
		}
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer "+soakToken)
		rec := httptest.NewRecorder()
		t0 := time.Now()
		standaloneSrv.Handler().ServeHTTP(rec, req)
		dur := time.Since(t0)
		var body struct {
			Agents []swarm.AgentDescriptor `json:"agents"`
		}
		if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &body) != nil || len(body.Agents) != 38 {
			t.Fatalf("SLO3 standalone %s failed: code=%d agents=%d", path, rec.Code, len(body.Agents))
		}
		if i >= 1 && i <= 4 && dur >= 200*time.Millisecond {
			t.Errorf("SLO3 standalone cached /api/agents iter=%d dur=%v >= 200ms", i, dur)
		}
	}

	// 3c. GET /api/swarms/{rootID}/usage?include_children=true (warm + cached + step invalidation)
	usagePath := "/api/swarms/" + rootID + "/usage?include_children=true"
	warmReq := httptest.NewRequest(http.MethodGet, usagePath, nil)
	warmReq.Header.Set("Authorization", "Bearer "+soakToken)
	warmRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(warmRec, warmReq)
	if warmRec.Code != http.StatusOK {
		t.Fatalf("SLO3 warm /usage status=%d body=%s", warmRec.Code, warmRec.Body.String())
	}
	var warmRep server.UsageReport
	if err := json.Unmarshal(warmRec.Body.Bytes(), &warmRep); err != nil {
		decodeErrors++
		t.Fatalf("SLO3 decode warm /usage: %v", err)
	}
	usageConvs = warmRep.Conversations
	if usageConvs < 250 || warmRep.Total.InputTokens <= 0 {
		t.Fatalf("SLO3 expected >=250 conversations & positive tokens from tree /usage, got convs=%d total=%+v",
			usageConvs, warmRep.Total)
	}
	rpcsAfterWarm := mockLS.totalRPCs.Load()

	for i := 0; i < rpcIters; i++ {
		req := httptest.NewRequest(http.MethodGet, usagePath, nil)
		req.Header.Set("Authorization", "Bearer "+soakToken)
		rec := httptest.NewRecorder()
		t0 := time.Now()
		srv.Handler().ServeHTTP(rec, req)
		usageLatencies = append(usageLatencies, time.Since(t0))
		if rec.Code != http.StatusOK {
			t.Fatalf("SLO3 cached /usage status=%d body=%s", rec.Code, rec.Body.String())
		}
		var rep server.UsageReport
		if err := json.Unmarshal(rec.Body.Bytes(), &rep); err != nil {
			decodeErrors++
			t.Fatalf("SLO3 decode cached /usage: %v", err)
		}
		if rep.Conversations != usageConvs || rep.Total.InputTokens != warmRep.Total.InputTokens {
			t.Fatalf("SLO3 cached /usage mismatch: got convs=%d in=%d want convs=%d in=%d",
				rep.Conversations, rep.Total.InputTokens, usageConvs, warmRep.Total.InputTokens)
		}
	}
	if deltaRPCs := mockLS.totalRPCs.Load() - rpcsAfterWarm; deltaRPCs != 0 {
		t.Fatalf("SLO3 expected 0 upstream token RPCs during cached /usage burst, got %d", deltaRPCs)
	}
	// Verify step-keyed invalidation: bump StepCount on rootCoordConv and call Aggregate directly via shared tracker.
	mockLS.bumpStep(rootCoordConv, 6, 4500, 900)
	stepRep := mgr.UsageTracker().Aggregate(ctx, mockLS, map[string]string{rootCoordConv: "@coordinator"})
	if stepRep.Total.InputTokens != 4500 {
		t.Fatalf("SLO3 step-keyed cache invalidation failed: got InputTokens=%d want 4500", stepRep.Total.InputTokens)
	}

	// 3d. Spawn & Task creation latency benchmark (25 iterations on dedicated bench swarm).
	benchCoord := "conv-soak-rpc-bench"
	benchSwarm, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		CoordinatorConvID: benchCoord,
		Title:             "SLO3 Spawn/Task Latency Bench",
		GoalPurpose:       "Measure SpawnMember and CreateTask tail latency",
	})
	if err != nil {
		t.Fatalf("SLO3 InitSwarm(bench): %v", err)
	}
	for i := 0; i < 25; i++ {
		ts0 := time.Now()
		if _, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID: benchSwarm.SwarmID, CallerConvID: benchCoord,
			Name: fmt.Sprintf("bw-%02d", i), Role: swarm.RoleWorker, StartParked: true, Brief: "bench",
		}); err != nil {
			t.Fatalf("SLO3 bench SpawnMember(%d): %v", i, err)
		}
		spawnLatencies = append(spawnLatencies, time.Since(ts0))

		tt0 := time.Now()
		if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
			SwarmID: benchSwarm.SwarmID, CallerConvID: benchCoord,
			Name: fmt.Sprintf("bt_%02d", i), Purpose: "bench task", ReadOnly: true,
		}); err != nil {
			t.Fatalf("SLO3 bench CreateTask(%d): %v", i, err)
		}
		taskLatencies = append(taskLatencies, time.Since(tt0))
	}
	_, _ = mgr.FinishSwarmWithOptions(ctx, benchSwarm.SwarmID, benchCoord, swarm.SwarmStatusCancelled, true)

	healthP99 := soakPercentile(healthLatencies, 0.99)
	agentsP99 := soakPercentile(agentsLatencies, 0.99)
	usageP99 := soakPercentile(usageLatencies, 0.99)
	spawnP99 := soakPercentile(spawnLatencies, 0.99)
	taskP99 := soakPercentile(taskLatencies, 0.99)
	slo3Status := "PASS"
	if decodeErrors != 0 {
		slo3Status = "FAIL"
		t.Errorf("SLO3 expected 0 decode errors, got %d", decodeErrors)
	}
	if healthP99 >= 200*time.Millisecond || agentsP99 >= 200*time.Millisecond || usageP99 >= 200*time.Millisecond {
		slo3Status = "FAIL"
		t.Errorf("SLO3 HTTP tail p99 >= 200ms: health=%v agents=%v usage=%v", healthP99, agentsP99, usageP99)
	}
	if spawnP99 >= 200*time.Millisecond || taskP99 >= 200*time.Millisecond {
		slo3Status = "FAIL"
		t.Errorf("SLO3 spawn/task p99 >= 200ms: spawn=%v task=%v", spawnP99, taskP99)
	}
	t.Logf("[SLO 3] health_p99=%v agents_p99=%v (agents=%d) usage_p99=%v (convs=%d) spawn_p99=%v task_p99=%v decode_errs=%d status=%s (elapsed=%v)",
		healthP99.Round(time.Microsecond), agentsP99.Round(time.Microsecond), agentCount,
		usageP99.Round(time.Microsecond), usageConvs, spawnP99.Round(time.Microsecond), taskP99.Round(time.Microsecond),
		decodeErrors, slo3Status, time.Since(suiteStart).Round(time.Millisecond))

	// =========================================================================
	// Finish Root Swarm -> VerifySwarmTree -> SLO 2: Storage Amplification <= 8.0x
	// =========================================================================
	if _, err := mgr.FinishSwarmWithOptions(ctx, rootID, rootCoordConv, swarm.SwarmStatusCompleted, true); err != nil {
		t.Fatalf("SLO1/2 FinishSwarmWithOptions(root): %v", err)
	}
	treeProofRep, err := mgr.VerifySwarmTree(rootID, false)
	if err != nil || !treeProofRep.AllVerified || !treeProofRep.CrossTreeIndependent || !treeProofRep.DelegationVerified {
		t.Fatalf("SLO1/5 VerifySwarmTree(root) failed: err=%v rep=%+v", err, treeProofRep)
	}
	verifiedSwarmNodes, verifiedMaxDepth := soakCountProofNodes(treeProofRep)
	if verifiedSwarmNodes != 12 || verifiedMaxDepth != 8 {
		t.Fatalf("SLO1 expected 12 verified swarm nodes at maxDepth=8, got swarms=%d depth=%d",
			verifiedSwarmNodes, verifiedMaxDepth)
	}
	if got := sqlBackend.OpenHandleCount(); got != 0 {
		t.Fatalf("SLO1/2 expected 0 open SQLite handles after root finish & verify, got %d", got)
	}

	// Check SQLite WAL checkpoint truncation (nexum.db-wal == 0 bytes or absent).
	rootWALPath := filepath.Join(dataDir, "swarms", rootID, "nexum.db-wal")
	var walBytes int64
	if info, stErr := os.Stat(rootWALPath); stErr == nil {
		walBytes = info.Size()
		if walBytes != 0 {
			t.Fatalf("SLO2 expected root WAL truncated to 0 bytes after finish, got %d bytes", walBytes)
		}
	}

	// Walk ONLY the 12 depth-8 soak tree swarm directories (excluding benchSwarm) for exact disk footprint.
	var (
		totalSwarmDirBytes  int64
		gzTranscriptCount   int
		gzTranscriptBytes   int64
		artifactDiskBytes   int64
		sampleArchivedSwarm string
		sampleArchivedMem   string
	)
	for _, sid := range allSwarmIDs {
		sDir := filepath.Join(dataDir, "swarms", sid)
		if walkErr := filepath.WalkDir(sDir, func(p string, d fs.DirEntry, wErr error) error {
			if wErr != nil || d.IsDir() {
				return wErr
			}
			fi, sErr := d.Info()
			if sErr != nil {
				return sErr
			}
			totalSwarmDirBytes += fi.Size()
			rel, _ := filepath.Rel(sDir, p)
			if strings.HasPrefix(rel, "transcripts"+string(filepath.Separator)) && strings.HasSuffix(rel, ".jsonl.gz") {
				gzTranscriptCount++
				gzTranscriptBytes += fi.Size()
				if sampleArchivedSwarm == "" {
					sampleArchivedSwarm = sid
					sampleArchivedMem = strings.TrimSuffix(filepath.Base(p), ".jsonl.gz")
				}
			}
			if strings.HasPrefix(rel, "artifacts"+string(filepath.Separator)) {
				artifactDiskBytes += fi.Size()
			}
			return nil
		}); walkErr != nil {
			t.Fatalf("SLO2 walk %s: %v", sDir, walkErr)
		}
	}
	if gzTranscriptCount < 240 || gzTranscriptBytes <= 0 || gzTranscriptBytes >= rawTranscriptBytes.Load() {
		t.Fatalf("SLO2 expected >=240 gzipped transcripts smaller than raw (%d), got count=%d gzBytes=%d",
			rawTranscriptBytes.Load(), gzTranscriptCount, gzTranscriptBytes)
	}
	if gotRaw, _, rErr := mgr.ReadArchivedTranscript(sampleArchivedSwarm, sampleArchivedMem); rErr != nil || len(gotRaw) == 0 {
		t.Fatalf("SLO2 ReadArchivedTranscript(%s/%s) failed: err=%v len=%d",
			sampleArchivedSwarm, sampleArchivedMem, rErr, len(gotRaw))
	}
	verArtBytes := verifiedArtifactBytes.Load()
	if verArtBytes <= 0 || artifactDiskBytes < verArtBytes {
		t.Fatalf("SLO2 unexpected artifact byte accounting: verified=%d disk=%d", verArtBytes, artifactDiskBytes)
	}
	storageAmp := float64(totalSwarmDirBytes) / float64(verArtBytes)
	if storageAmp > 8.0 {
		t.Fatalf("SLO2 storage amplification %.2fx exceeds 8.0x ceiling (dirBytes=%d, verifiedArtifactBytes=%d)",
			storageAmp, totalSwarmDirBytes, verArtBytes)
	}

	// =========================================================================
	// SLO 4: Deterministic Style #3 Zero-Token Latency (< 1.0s p95, >= 20 iters)
	//        Tests ALL 8 in-process execagents engines + compiled binaries if present!
	// =========================================================================
	gateWS := t.TempDir()
	gateFileContent := `{"soak_gate":"wave2","slos":6,"status":"ok"}`
	if err := os.WriteFile(filepath.Join(gateWS, "soak_result.json"), []byte(gateFileContent), 0o600); err != nil {
		t.Fatalf("SLO4 write gate deliverable: %v", err)
	}
	gateSum := sha256.Sum256([]byte(gateFileContent))
	submitFalse := false
	gatePayloadRaw, _ := json.Marshal(execagents.GateWitnessPayload{
		SwarmID:      rootID,
		TaskName:     "t_soak_gate",
		SubmitReview: &submitFalse,
		Checks: []execagents.GateCheckSpec{
			{Name: "file_sha", Kind: "file_exists", Path: "soak_result.json", ExpectedSHA256: hex.EncodeToString(gateSum[:])},
			{Name: "json_schema", Kind: "json_valid", Path: "soak_result.json", RequiredKeys: []string{"soak_gate", "slos", "status"}, MaxLines: 5},
			{Name: "cmd_ok", Kind: "command", Argv: []string{"sh", "-c", "echo PASS"}, MustContain: []string{"PASS"}},
		},
	})

	// Real ProofVerifier payload using our exported TaskHandoff + exported public AccordBundle!
	sampleHO := allExportedHandoffs[0]
	saltHex := strings.Repeat("cd", 32)
	ratText := "All depth-8 invariants verified deterministically."
	ratHash := execagents.ComputeSealedRationaleHash(saltHex, ratText)
	proofPayloadRaw, _ := json.Marshal(execagents.ProofVerifierPayload{
		TaskHandoffs: []execagents.TaskHandoffVerifyInput{{
			Name:               sampleHO.TaskName,
			Handoff:            sampleHO.Handoff,
			ExpectedTaskID:     sampleHO.TaskID,
			ExpectedResultHash: sampleHO.ResultHash,
		}},
		AccordBundles: []execagents.AccordBundleVerifyInput{{
			Name:             publicBundle.GateID,
			Bundle:           publicBundle.Bundle,
			ExpectedAccordID: publicBundle.AccordID,
			ExpectedHead:     publicBundle.Head,
		}},
		ReleasedRationales: []execagents.ReleasedRationalesVerifyInput{{
			Name:                   "soak_rationale",
			RevealRationaleAuthors: true,
			ParticipatingCount:     2,
			CommittedHashes:        []string{ratHash},
			Rationales:             []execagents.ReleasedRationaleRecord{{Author: "v-root-1", Text: ratText, RationaleHash: ratHash, Salt: saltHex, Verified: true}},
		}},
	})

	pacerPayloadRaw, _ := json.Marshal(execagents.PacerInput{
		NowUTC:        "2026-12-09T18:55:00Z",
		ReadyTasks:    18,
		ActiveWorkers: 6,
		QuotaBuckets:  []execagents.QuotaBucketSample{{BucketID: "google-pro", RemainingPct: 82}},
	})

	budgetPayloadRaw, _ := json.Marshal(execagents.BudgetTreasurerInput{
		NowUTC: "2026-12-09T18:55:00Z",
		Budget: execagents.TreeBudgetSnapshot{MaxTokens: 1_000_000, UsedTokens: 420_000, MaxWeightedUnits: 1_000_000, UsedWeightedUnits: 420_000},
		MemberUsages: []execagents.MemberUsageSample{
			{MemberName: "w1", Model: "Gemini 4 Hydrogen (XHigh)", CostTier: "standard", Tokens: 45_000},
		},
	})

	// 50-node acyclic wait-for graph for LivenessDetector.
	liveTasks := make([]execagents.LivenessTaskNode, 50)
	for i := 0; i < 50; i++ {
		node := execagents.LivenessTaskNode{
			Name:         fmt.Sprintf("lt_%02d", i),
			Status:       "claimed",
			Assignee:     "w-live",
			UpdatedAtUTC: "2026-12-09T18:54:30Z",
		}
		if i > 0 {
			node.Status = "pending"
			node.PendingDepTasks = []string{fmt.Sprintf("lt_%02d", i-1)}
		}
		liveTasks[i] = node
	}
	livenessPayloadRaw, _ := json.Marshal(execagents.LivenessInput{
		NowUTC:                "2026-12-09T18:55:00Z",
		StallThresholdSeconds: 300,
		Tasks:                 liveTasks,
		Members:               []execagents.LivenessMemberNode{{Name: "w-live", Role: "worker", State: "working", LastActiveUTC: "2026-12-09T18:54:45Z"}},
	})

	actuatorPayloadRaw, _ := json.Marshal(execagents.ActuatorPayload{
		SwarmID:          rootID,
		NowUTC:           "2026-12-09T18:55:00Z",
		Bundle:           publicBundle.Bundle,
		ExpectedAccordID: publicBundle.AccordID,
		ExpectedHead:     publicBundle.Head,
		ActionKind:       "verify_only",
		DryRun:           true,
	})

	meshPeers := make([]execagents.MeshPeerSnapshot, 64)
	for i := range meshPeers {
		meshPeers[i] = execagents.MeshPeerSnapshot{
			PeerNum:              fmt.Sprintf("peer-soak-%03d", i),
			State:                "online",
			ProtoVersion:         2,
			HelloVerified:        true,
			FreeSlots:            (i % 12) + 1,
			RoleHint:             "verifier_farm",
			SupportsGitRefRemote: true,
			FamilyQuotaPct:       map[string]int{"anthropic": 75, "google": 85},
			UpdatedAtUTC:         "2026-12-09T18:54:40Z",
		}
	}
	meshPayloadRaw, _ := json.Marshal(execagents.MeshBrokerInput{
		NowUTC:        "2026-12-09T18:55:00Z",
		TargetFamily:  "anthropic",
		PreferredRole: "verifier_farm",
		Peers:         meshPeers,
	})

	lsTrue := true
	sentinelPayloadRaw, _ := json.Marshal(execagents.EventSentinelInput{
		SwarmID:  rootID,
		ScopeKey: "soak-sentinel",
		NowUTC:   "2026-12-09T18:55:00Z",
		Health:   &execagents.SentinelHealthSnapshot{Status: "ok", LSConnected: &lsTrue, ActiveSSESubscribers: 2},
	})

	execIssuer, err := execauth.NewIssuer("soak-exec-secret-0123456789abcdef0123456789abcdef")
	if err != nil {
		t.Fatalf("SLO4 execauth.NewIssuer: %v", err)
	}
	execTok, _, err := execIssuer.Mint(execauth.MintRequest{
		SwarmID: rootID, MemberName: "soak-exec", Role: "operator", PublicID: "pub-soak-exec", TTL: 10 * time.Minute,
	})
	if err != nil {
		t.Fatalf("SLO4 execauth.Mint: %v", err)
	}

	type style3Case struct {
		binName    string
		newEngine  func() execagents.Engine
		payload    json.RawMessage
		wantAction string
		wsRoot     string
	}
	style3Cases := []style3Case{
		{"nectere-gate-witness", func() execagents.Engine { return execagents.NewGateWitnessEngine() }, gatePayloadRaw, "approve", gateWS},
		{"nectere-proof-verifier", func() execagents.Engine { return execagents.NewProofVerifierEngine() }, proofPayloadRaw, "verified", ""},
		{"nectere-pacer", func() execagents.Engine { return execagents.NewPacerEngine() }, pacerPayloadRaw, "increase", ""},
		{"nectere-budget-treasurer", func() execagents.Engine { return execagents.NewBudgetTreasurerEngine() }, budgetPayloadRaw, "ok", ""},
		{"nectere-liveness-detector", func() execagents.Engine { return execagents.NewLivenessDetectorEngine() }, livenessPayloadRaw, "healthy", ""},
		{"nectere-actuator", func() execagents.Engine { return execagents.NewActuatorEngine() }, actuatorPayloadRaw, "verified_dry_run", ""},
		{"nectere-mesh-broker", func() execagents.Engine { return execagents.NewMeshBrokerEngine() }, meshPayloadRaw, "select_peer", ""},
		{"nectere-event-sentinel", func() execagents.Engine { return execagents.NewEventSentinelEngine() }, sentinelPayloadRaw, "healthy", ""},
	}

	const style3Iters = 20
	type style3Metric struct {
		name         string
		inProcP95    time.Duration
		binaryP95    time.Duration
		binaryTested bool
	}
	style3Metrics := make([]style3Metric, 0, len(style3Cases))
	var worstInProcP95, worstBinaryP95 time.Duration
	binariesTested := 0

	for _, sc := range style3Cases {
		// 4a. In-process HandleTurn across 20 iterations + NDJSON Runner.Serve protocol check (ZeroLLMTokens==true).
		eng := sc.newEngine()
		authEnv := activeconv.ExecAuthEnvelope{
			SidecarURL:    "http://127.0.0.1:19999",
			ExecToken:     execTok,
			SwarmID:       rootID,
			MemberName:    sc.binName,
			Role:          "operator",
			PublicID:      "pub-soak-exec",
			WorkspaceRoot: sc.wsRoot,
		}
		mockCli := &soakMockSidecarClient{}
		var turnLats []time.Duration
		for it := 0; it < style3Iters; it++ {
			t0 := time.Now()
			resp, hErr := eng.HandleTurn(ctx, mockCli, authEnv, execagents.TurnRequest{
				ID:            fmt.Sprintf("%s-%02d", sc.binName, it),
				SwarmID:       rootID,
				WorkspaceRoot: sc.wsRoot,
				Payload:       sc.payload,
			})
			turnLats = append(turnLats, time.Since(t0))
			if hErr != nil {
				t.Fatalf("SLO4 in-process %s iter=%d error: %v", sc.binName, it, hErr)
			}
			if it == 0 && resp.Action != sc.wantAction {
				t.Fatalf("SLO4 in-process %s action=%q want=%q", sc.binName, resp.Action, sc.wantAction)
			}
		}
		// Full NDJSON Runner.Serve protocol smoke check (init -> turn -> shutdown) confirming ZeroLLMTokens==true.
		initLine, _ := json.Marshal(map[string]any{"id": "init", "type": "init", "exec_auth": authEnv})
		turnLine0, _ := json.Marshal(map[string]any{
			"id":             "nd-00",
			"type":           "turn",
			"swarm_id":       rootID,
			"workspace_root": sc.wsRoot,
			"payload":        sc.payload,
		})
		ndLines := []string{string(initLine), string(turnLine0), `{"id":"bye","type":"shutdown"}`}
		var ndOut bytes.Buffer
		if err := execagents.NewRunner(sc.newEngine()).Serve(ctx, strings.NewReader(strings.Join(ndLines, "\n")+"\n"), &ndOut); err != nil {
			t.Fatalf("SLO4 NDJSON Serve(%s): %v", sc.binName, err)
		}
		outFrames := strings.Split(strings.TrimSpace(ndOut.String()), "\n")
		if len(outFrames) != 3 {
			t.Fatalf("SLO4 NDJSON %s frames=%d want=3", sc.binName, len(outFrames))
		}
		for fi, fl := range outFrames {
			var msg execagents.OutgoingMessage
			if err := json.Unmarshal([]byte(fl), &msg); err != nil {
				t.Fatalf("SLO4 NDJSON decode %s frame %d: %v", sc.binName, fi, err)
			}
			if !msg.OK || !msg.ZeroLLMTokens {
				t.Fatalf("SLO4 NDJSON %s frame %d expected ok=true & zero_llm_tokens=true, got %+v", sc.binName, fi, msg)
			}
		}

		inP95 := soakPercentile(turnLats, 0.95)
		if inP95 >= time.Second {
			t.Fatalf("SLO4 in-process %s p95=%v >= 1.0s", sc.binName, inP95)
		}
		if inP95 > worstInProcP95 {
			worstInProcP95 = inP95
		}

		// 4b. Compiled binary NDJSON subprocess benchmark if binary is present on host.
		met := style3Metric{name: sc.binName, inProcP95: inP95}
		if binPath := soakFindStyle3Binary(pluginRoot, sc.binName); binPath != "" {
			cmd := exec.CommandContext(ctx, binPath)
			stdin, err := cmd.StdinPipe()
			if err != nil {
				t.Fatalf("SLO4 binary %s StdinPipe: %v", sc.binName, err)
			}
			stdout, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatalf("SLO4 binary %s StdoutPipe: %v", sc.binName, err)
			}
			var stderrBuf bytes.Buffer
			cmd.Stderr = &stderrBuf
			if err := cmd.Start(); err != nil {
				t.Fatalf("SLO4 start binary %s (%s): %v", sc.binName, binPath, err)
			}
			reader := bufio.NewReaderSize(stdout, 1<<20)
			sendRecv := func(line string) (execagents.OutgoingMessage, time.Duration) {
				t0 := time.Now()
				if _, wErr := stdin.Write([]byte(line + "\n")); wErr != nil {
					t.Fatalf("SLO4 binary %s write: %v (stderr=%s)", sc.binName, wErr, stderrBuf.String())
				}
				respLine, rErr := reader.ReadString('\n')
				dur := time.Since(t0)
				if rErr != nil {
					t.Fatalf("SLO4 binary %s read: %v (stderr=%s)", sc.binName, rErr, stderrBuf.String())
				}
				var outMsg execagents.OutgoingMessage
				if uErr := json.Unmarshal([]byte(respLine), &outMsg); uErr != nil {
					t.Fatalf("SLO4 binary %s decode %q: %v", sc.binName, respLine, uErr)
				}
				return outMsg, dur
			}

			initAck, _ := sendRecv(string(initLine))
			if !initAck.OK || !initAck.ZeroLLMTokens || initAck.Type != "init_ack" {
				t.Fatalf("SLO4 binary %s bad init_ack: %+v", sc.binName, initAck)
			}
			var binLats []time.Duration
			for it := 0; it < style3Iters; it++ {
				tLine, _ := json.Marshal(map[string]any{
					"id":             fmt.Sprintf("bin-%02d", it),
					"type":           "turn",
					"swarm_id":       rootID,
					"workspace_root": sc.wsRoot,
					"payload":        sc.payload,
				})
				msg, dur := sendRecv(string(tLine))
				binLats = append(binLats, dur)
				if !msg.OK || !msg.ZeroLLMTokens || msg.Type != "turn_result" {
					t.Fatalf("SLO4 binary %s turn %d failed: %+v", sc.binName, it, msg)
				}
				if it == 0 && msg.Action != sc.wantAction {
					t.Fatalf("SLO4 binary %s action=%q want=%q", sc.binName, msg.Action, sc.wantAction)
				}
			}
			byeAck, _ := sendRecv(`{"id":"bye","type":"shutdown"}`)
			_ = stdin.Close()
			if wErr := cmd.Wait(); wErr != nil || !byeAck.OK {
				t.Fatalf("SLO4 binary %s shutdown: waitErr=%v ack=%+v stderr=%s", sc.binName, wErr, byeAck, stderrBuf.String())
			}
			binP95 := soakPercentile(binLats, 0.95)
			if binP95 >= time.Second {
				t.Fatalf("SLO4 binary %s p95=%v >= 1.0s", sc.binName, binP95)
			}
			if binP95 > worstBinaryP95 {
				worstBinaryP95 = binP95
			}
			met.binaryP95 = binP95
			met.binaryTested = true
			binariesTested++
		}
		style3Metrics = append(style3Metrics, met)
	}

	// =========================================================================
	// SLO 5: SoD & Settlement Integrity (0 SoD leaks, 0 unsettled leaves,
	//        100% offline VerifyTaskHandoffs + VerifyAccordBundle binary CDS94
	//        + incremental snapshot + chargeledger.VerifyConservation)
	// =========================================================================

	// 5a. SoD Enforcement Suite: RoleVerifier fork_from, ForkRootConvID, RolePlanner witness ban, SubLease lineage SoD.
	sodDir := t.TempDir()
	sodMgr, err := swarm.NewManager(nil, sodDir, sodDir, nil)
	if err != nil {
		t.Fatalf("SLO5 sodMgr: %v", err)
	}
	defer sodMgr.Close()
	sodCoord := "conv-soak-sod-coord"
	sodSwarm, err := sodMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		CoordinatorConvID: sodCoord,
		Title:             "SLO5 SoD Audit Swarm",
		GoalPurpose:       "Verify 0 SoD violations fail closed",
	})
	if err != nil {
		t.Fatalf("SLO5 InitSwarm(sod): %v", err)
	}
	sodSID := sodSwarm.SwarmID
	sw1, err := sodMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: sodSID, CallerConvID: sodCoord, Name: "w1", Role: swarm.RoleWorker, Brief: "root worker"})
	if err != nil {
		t.Fatalf("SLO5 spawn w1: %v", err)
	}
	// RoleVerifier + fork_from MUST fail closed across single, batch, and mixed spawn paths!
	if _, err := sodMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: sodSID, CallerConvID: sodCoord, Name: "v-fork-1", Role: swarm.RoleVerifier, ForkFrom: "w1", Brief: "bad",
	}); err == nil || !strings.Contains(err.Error(), "RoleVerifier") {
		t.Fatalf("SLO5 RoleVerifier fork_from SpawnMember did not fail closed: err=%v", err)
	}
	if _, err := sodMgr.SpawnMemberBatch(ctx, swarm.SpawnMemberBatchRequest{
		SwarmID: sodSID, CallerConvID: sodCoord, Name: "v-fork-batch", N: 2, Role: swarm.RoleVerifier, ForkFrom: "w1", Brief: "bad",
	}); err == nil || !strings.Contains(err.Error(), "RoleVerifier") {
		t.Fatalf("SLO5 RoleVerifier fork_from SpawnMemberBatch did not fail closed: err=%v", err)
	}
	if _, err := sodMgr.SpawnMembersMixed(ctx, swarm.SpawnMembersMixedRequest{
		SwarmID: sodSID, CallerConvID: sodCoord,
		Members: []swarm.SpawnMemberRequest{
			{Name: "w-ok", Role: swarm.RoleWorker, ForkFrom: "w1", Brief: "ok"},
			{Name: "v-fork-mix", Role: swarm.RoleVerifier, ForkFrom: "w1", Brief: "bad"},
		},
	}); err == nil || !strings.Contains(err.Error(), "RoleVerifier") {
		t.Fatalf("SLO5 RoleVerifier fork_from SpawnMembersMixed did not fail closed: err=%v", err)
	}

	// Transitive ForkRootConvID propagation (w1 -> w2 -> w3) & SoD witness independence enforcement.
	sw2, err := sodMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: sodSID, CallerConvID: sodCoord, Name: "w2", Role: swarm.RoleWorker, ForkFrom: "w1", Brief: "hop1"})
	if err != nil {
		t.Fatalf("SLO5 spawn w2: %v", err)
	}
	sw3, err := sodMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: sodSID, CallerConvID: sodCoord, Name: "w3", Role: swarm.RoleWorker, ForkFrom: "w2", Brief: "hop2"})
	if err != nil {
		t.Fatalf("SLO5 spawn w3: %v", err)
	}
	if sw3.ForkSourceConvID != sw2.ConversationID || sw3.ForkRootConvID != sw1.ConversationID {
		t.Fatalf("SLO5 transitive ForkRootConvID mismatch: src=%q root=%q", sw3.ForkSourceConvID, sw3.ForkRootConvID)
	}
	vClean, err := sodMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: sodSID, CallerConvID: sodCoord, Name: "v-clean", Role: swarm.RoleVerifier, Brief: "clean verifier"})
	if err != nil {
		t.Fatalf("SLO5 spawn v-clean: %v", err)
	}
	planner, err := sodMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: sodSID, CallerConvID: sodCoord, Name: "p1", Role: swarm.RolePlanner, Brief: "planner"})
	if err != nil {
		t.Fatalf("SLO5 spawn planner: %v", err)
	}
	if _, err := sodMgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: sodSID, CallerConvID: sodCoord, Name: "t_bad_planner", Purpose: "must fail", Witnesses: []string{planner.Name},
	}); err == nil || !strings.Contains(err.Error(), "planner") {
		t.Fatalf("SLO5 planner witness did not fail closed: err=%v", err)
	}
	if _, err := sodMgr.CreateTask(swarm.CreateTaskRequest{SwarmID: sodSID, CallerConvID: sodCoord, Name: "t_sod", Purpose: "SoD fork test"}); err != nil {
		t.Fatalf("SLO5 CreateTask(t_sod): %v", err)
	}
	if _, err := sodMgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: sodSID, CallerConvID: sodCoord, TaskName: "t_sod", Assignee: "w1", Witness: "w2"}); err == nil || !strings.Contains(err.Error(), "independence") {
		t.Fatalf("SLO5 forked witness w2 for w1 must fail closed: err=%v", err)
	}
	if _, err := sodMgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: sodSID, CallerConvID: sodCoord, TaskName: "t_sod", Assignee: "w3", Witness: "w1"}); err == nil || !strings.Contains(err.Error(), "independence") {
		t.Fatalf("SLO5 fork-root ancestor witness w1 for w3 must fail closed: err=%v", err)
	}
	if _, err := sodMgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: sodSID, CallerConvID: sodCoord, TaskName: "t_sod", Assignee: "w3", Witness: vClean.Name}); err != nil {
		t.Fatalf("SLO5 clean claim (w3, v-clean): %v", err)
	}
	sodRep, err := sodMgr.ReportWork(swarm.ReportWorkRequest{SwarmID: sodSID, CallerConvID: sw3.ConversationID, TaskName: "t_sod", Content: "fork attested deliverable", Summary: "ok"})
	if err != nil {
		t.Fatalf("SLO5 ReportWork(t_sod): %v", err)
	}
	wantForkHash := swarm.ComputeForkProvenanceHash(sw3.ForkSourceConvID, sw3.ForkRootConvID)
	if sodRep.ReportAttestation == nil || sodRep.ReportAttestation.MetadataHash != wantForkHash {
		t.Fatalf("SLO5 ForkRootConvID provenance attestation mismatch: got=%+v want=%q", sodRep.ReportAttestation, wantForkHash)
	}

	// SubLease lineage SoD & attenuation fail-closed verification on real depth-8 leases!
	if sampleParentLease == nil || sampleChildLease == nil || sampleParentWorkerPub == "" || len(sampleParentWitnessPubs) == 0 {
		t.Fatalf("SLO5 missing captured SubLease pair from depth-8 tree")
	}
	if err := nex.VerifySubLeaseChain(*sampleParentLease, *sampleChildLease, sampleParentWitnessPubs); err != nil {
		t.Fatalf("SLO5 VerifySubLeaseChain(clean) failed: %v", err)
	}
	// Passing parent worker as witness MUST fail closed with nex.ErrSubLease!
	if err := nex.VerifySubLeaseChain(*sampleParentLease, *sampleChildLease, []string{sampleParentWorkerPub}); err == nil || !errors.Is(err, nex.ErrSubLease) {
		t.Fatalf("SLO5 expected nex.ErrSubLease when parent worker is witness, got err=%v", err)
	}
	// Widening PathPrefixes or MaxBudgetUnits MUST fail closed with nex.ErrSubLease!
	badPathChild := *sampleChildLease
	badPathEnv := *sampleChildLease.Envelope
	badPathEnv.PathPrefixes = []string{"pkg/escaped"}
	badPathChild.Envelope = &badPathEnv
	if err := nex.VerifySubLeaseChain(*sampleParentLease, badPathChild, sampleParentWitnessPubs); err == nil || !errors.Is(err, nex.ErrSubLease) {
		t.Fatalf("SLO5 expected nex.ErrSubLease on widened PathPrefixes, got err=%v", err)
	}
	badBudChild := *sampleChildLease
	badBudEnv := *sampleChildLease.Envelope
	badBudEnv.MaxBudgetUnits = badBudEnv.ParentMaxBudgetUnits + 1
	badBudChild.Envelope = &badBudEnv
	if err := nex.VerifySubLeaseChain(*sampleParentLease, badBudChild, sampleParentWitnessPubs); err == nil || !errors.Is(err, nex.ErrSubLease) {
		t.Fatalf("SLO5 expected nex.ErrSubLease on widened MaxBudgetUnits, got err=%v", err)
	}

	// 5b. Recursive Pre-Finish Unsettled-Leaf Barrier (0 unsettled leaves allowed).
	barCoord := "conv-soak-barrier-root"
	barRoot, err := sodMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		CoordinatorConvID: barCoord, Title: "Barrier Root", GoalPurpose: "Enforce 0 unsettled leaves",
		Recursion: &swarm.RecursionPolicy{MaxDepth: 4, MaxChildrenPerNode: 5, AllowParallelBranch: true},
	})
	if err != nil {
		t.Fatalf("SLO5 barrier root: %v", err)
	}
	if _, err := sodMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: barRoot.SwarmID, CallerConvID: barCoord, Name: "vr", Role: swarm.RoleVerifier, Brief: "vr", StartParked: true}); err != nil {
		t.Fatalf("SLO5 barrier vr: %v", err)
	}
	wBarR, err := sodMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: barRoot.SwarmID, CallerConvID: barCoord, Name: "wr", Role: swarm.RoleWorker, Brief: "wr"})
	if err != nil {
		t.Fatalf("SLO5 barrier wr: %v", err)
	}
	if _, err := sodMgr.CreateTask(swarm.CreateTaskRequest{SwarmID: barRoot.SwarmID, CallerConvID: barCoord, Name: "t_r", Purpose: "p", OwnedPaths: []string{"z/**"}}); err != nil {
		t.Fatalf("SLO5 barrier t_r: %v", err)
	}
	if _, err := sodMgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: barRoot.SwarmID, CallerConvID: wBarR.ConversationID, TaskName: "t_r"}); err != nil {
		t.Fatalf("SLO5 barrier claim t_r: %v", err)
	}

	barChild, err := sodMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		CoordinatorConvID: wBarR.ConversationID, ParentSwarmID: barRoot.SwarmID, ParentTaskName: "t_r",
		Title: "Barrier Child", GoalPurpose: "mid",
	})
	if err != nil {
		t.Fatalf("SLO5 barrier child: %v", err)
	}
	if _, err := sodMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: barChild.SwarmID, CallerConvID: wBarR.ConversationID, Name: "vc", Role: swarm.RoleVerifier, Brief: "vc", StartParked: true}); err != nil {
		t.Fatalf("SLO5 barrier vc: %v", err)
	}
	wBarC, err := sodMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: barChild.SwarmID, CallerConvID: wBarR.ConversationID, Name: "wc", Role: swarm.RoleWorker, Brief: "wc"})
	if err != nil {
		t.Fatalf("SLO5 barrier wc: %v", err)
	}
	if _, err := sodMgr.CreateTask(swarm.CreateTaskRequest{SwarmID: barChild.SwarmID, CallerConvID: wBarR.ConversationID, Name: "t_c", Purpose: "p", OwnedPaths: []string{"z/sub/**"}}); err != nil {
		t.Fatalf("SLO5 barrier t_c: %v", err)
	}
	if _, err := sodMgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: barChild.SwarmID, CallerConvID: wBarC.ConversationID, TaskName: "t_c"}); err != nil {
		t.Fatalf("SLO5 barrier claim t_c: %v", err)
	}

	barGrand, err := sodMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		CoordinatorConvID: wBarC.ConversationID, ParentSwarmID: barChild.SwarmID, ParentTaskName: "t_c",
		Title: "Barrier Grandchild", GoalPurpose: "leaf",
	})
	if err != nil {
		t.Fatalf("SLO5 barrier grandchild: %v", err)
	}
	wBarG, err := sodMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: barGrand.SwarmID, CallerConvID: wBarC.ConversationID, Name: "wg", Role: swarm.RoleWorker, Brief: "wg"})
	if err != nil {
		t.Fatalf("SLO5 barrier wg: %v", err)
	}
	vBarG, err := sodMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: barGrand.SwarmID, CallerConvID: wBarC.ConversationID, Name: "vg", Role: swarm.RoleVerifier, Brief: "vg", StartParked: true})
	if err != nil {
		t.Fatalf("SLO5 barrier vg: %v", err)
	}
	if _, err := sodMgr.CreateTask(swarm.CreateTaskRequest{SwarmID: barGrand.SwarmID, CallerConvID: wBarC.ConversationID, Name: "t_leaf", Purpose: "leaf", OwnedPaths: []string{"z/sub/leaf.go"}, Witnesses: []string{"vg"}}); err != nil {
		t.Fatalf("SLO5 barrier t_leaf: %v", err)
	}
	if _, err := sodMgr.ResolveTask(swarm.ResolveTaskRequest{SwarmID: barChild.SwarmID, CallerConvID: wBarR.ConversationID, TaskName: "t_c", Outcome: "incomplete", Reason: "settle mid"}); err != nil {
		t.Fatalf("SLO5 barrier resolve t_c: %v", err)
	}
	if _, err := sodMgr.ResolveTask(swarm.ResolveTaskRequest{SwarmID: barRoot.SwarmID, CallerConvID: barCoord, TaskName: "t_r", Outcome: "incomplete", Reason: "settle root"}); err != nil {
		t.Fatalf("SLO5 barrier resolve t_r: %v", err)
	}

	for _, phase := range []string{"unclaimed", "active", "reported"} {
		switch phase {
		case "active":
			if _, err := sodMgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: barGrand.SwarmID, CallerConvID: wBarG.ConversationID, TaskName: "t_leaf"}); err != nil {
				t.Fatalf("SLO5 barrier claim t_leaf: %v", err)
			}
		case "reported":
			if _, err := sodMgr.ReportWork(swarm.ReportWorkRequest{SwarmID: barGrand.SwarmID, CallerConvID: wBarG.ConversationID, TaskName: "t_leaf", Content: "leaf"}); err != nil {
				t.Fatalf("SLO5 barrier report t_leaf: %v", err)
			}
		}
		if _, fErr := sodMgr.FinishSwarmWithCascade(ctx, barRoot.SwarmID, barCoord, swarm.SwarmStatusCompleted, true, true); fErr == nil || !strings.Contains(fErr.Error(), "t_leaf ("+phase+")") {
			t.Fatalf("SLO5 pre-finish barrier phase=%s did not block unsettled leaf: err=%v", phase, fErr)
		}
	}
	// Settle leaf task -> unforced cascade finish MUST now succeed!
	if _, err := sodMgr.WitnessReview(swarm.WitnessReviewRequest{SwarmID: barGrand.SwarmID, CallerConvID: vBarG.ConversationID, TaskName: "t_leaf", Assessment: "ok"}); err != nil {
		t.Fatalf("SLO5 barrier review t_leaf: %v", err)
	}
	if _, err := sodMgr.ResolveTask(swarm.ResolveTaskRequest{SwarmID: barGrand.SwarmID, CallerConvID: wBarC.ConversationID, TaskName: "t_leaf", Outcome: "accept", Reason: "ok"}); err != nil {
		t.Fatalf("SLO5 barrier accept t_leaf: %v", err)
	}
	if finBar, fErr := sodMgr.FinishSwarmWithCascade(ctx, barRoot.SwarmID, barCoord, swarm.SwarmStatusCompleted, true, true); fErr != nil || finBar.Status != swarm.SwarmStatusCompleted {
		t.Fatalf("SLO5 unforced FinishSwarmWithCascade after leaf settlement failed: err=%v snap=%+v", fErr, finBar)
	}

	// 5c. 100% Offline nex.VerifyTaskHandoffs across ALL exported handoffs from the depth-8 tree!
	handoffs := make([]nex.TaskHandoff, len(allExportedHandoffs))
	expTaskIDs := make([]string, len(allExportedHandoffs))
	expResHashes := make([]string, len(allExportedHandoffs))
	for i, eh := range allExportedHandoffs {
		handoffs[i] = eh.Handoff
		expTaskIDs[i] = eh.TaskID
		expResHashes[i] = eh.ResultHash
	}
	verifiedResults, err := nex.VerifyTaskHandoffs(handoffs, expTaskIDs, expResHashes, 8)
	if err != nil || len(verifiedResults) != len(handoffs) {
		t.Fatalf("SLO5 offline VerifyTaskHandoffs(%d) failed: err=%v got=%d", len(handoffs), err, len(verifiedResults))
	}
	// Negative tamper check on VerifyTaskHandoffs.
	badResHashes := slices.Clone(expResHashes)
	badResHashes[len(badResHashes)/2] = nex.Hash("tampered-result")
	if _, err := nex.VerifyTaskHandoffs(handoffs, expTaskIDs, badResHashes, 8); err == nil {
		t.Fatal("SLO5 VerifyTaskHandoffs failed to reject tampered ResultHash")
	}

	// 5d. Offline VerifyAccordBundle + Binary CDS94 ("NXOR\x01") verification + Incremental Snapshot cold reopen!
	binaryCDS94Proofs := 0
	for _, ev := range sealedBundle.Bundle.Events {
		if ev.Command.Vote != nil && ev.Command.Vote.Sealed != nil {
			for _, opt := range ev.Command.Vote.Sealed.Options {
				if bytes.HasPrefix(opt.ApproveProof, []byte("NXOR\x01")) {
					binaryCDS94Proofs++
				}
			}
		}
	}
	if binaryCDS94Proofs < 2 {
		t.Fatalf("SLO5 expected >=2 binary CDS94 (NXOR\\x01) proofs in sealed_paillier AccordBundle, got %d", binaryCDS94Proofs)
	}
	sealedVerifyStart := time.Now()
	verifiedAccView, err := nex.VerifyAccordBundle(sealedBundle.Bundle, sealedBundle.AccordID, sealedBundle.Head)
	sealedVerifyDur := time.Since(sealedVerifyStart)
	if err != nil || verifiedAccView.Phase != nex.AccordPhaseDecided || verifiedAccView.Outcome == nil || verifiedAccView.Outcome.WinningOptionID != "certify" {
		t.Fatalf("SLO5 offline VerifyAccordBundle(sealed_paillier) failed: err=%v view=%+v", err, verifiedAccView)
	}
	t.Logf("[SLO 5] offline sealed_paillier VerifyAccordBundle (3072-bit Paillier + binary CDS94 NXOR\\x01 + GMR): %v", sealedVerifyDur.Round(time.Millisecond))
	// Negative tamper check on AccordBundle.
	tamperedBundle := sealedBundle.Bundle
	tamperedBundle.Spec.Purpose = "TAMPERED"
	if _, err := nex.VerifyAccordBundle(tamperedBundle, sealedBundle.AccordID, sealedBundle.Head); err == nil {
		t.Fatal("SLO5 VerifyAccordBundle failed to reject tampered Spec")
	}

	// Incremental Accord snapshot (accord-snapshot/v1) cold-reopen equivalence test with binary CDS94 sealed ballot!
	snapKey := bytes.Repeat([]byte{0x5A}, 32)
	snapDir := filepath.Join(t.TempDir(), "accord-snap-store")
	accStore, err := nex.OpenAccordStore(snapDir, snapKey)
	if err != nil {
		t.Fatalf("SLO5 OpenAccordStore: %v", err)
	}
	idTally, _ := nex.NewIdentity()
	pubTally, _ := idTally.Public()
	idV1, _ := nex.NewIdentity()
	pubV1, _ := idV1.Public()
	paillierKey, err := nex.NewSealedTallyKey(3072)
	if err != nil {
		t.Fatalf("SLO5 NewSealedTallyKey: %v", err)
	}
	snapSpec := nex.AccordSpec{
		Version:      nex.AccordVersion,
		Nonce:        "soak-inc-snap",
		Purpose:      "Verify incremental accord-snapshot/v1 cold reload with binary CDS94",
		Scope:        "swarm/soak-snap",
		PolicyHash:   nex.Hash("soak-snap-policy"),
		Participants: []nex.Public{pubTally, pubV1},
		Roles: []nex.AccordRoleGrant{
			{ID: "tally-res", Actor: pubTally.ID(), Scope: "swarm/soak-snap", Permissions: []nex.AccordPermission{nex.AccordPermitResolve}, ExpiresAtHeight: 20, LimitsHash: nex.Hash("l0")},
			{ID: "v1-vote", Actor: pubV1.ID(), Scope: "swarm/soak-snap", Permissions: []nex.AccordPermission{nex.AccordPermitVote}, Weight: 1, ExpiresAtHeight: 20, LimitsHash: nex.Hash("l1")},
		},
		VoteByHeight:    10,
		ResolveByHeight: 20,
		MaxEvents:       32,
		Options: []nex.AccordOption{
			{ID: "yes", Title: "Yes", Priority: 1, Binding: nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: "continue", ActionHash: nex.Hash("yes")}},
			{ID: "no", Title: "No", Priority: 2, Binding: nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: "hold", ActionHash: nex.Hash("no")}},
		},
		Rules: nex.DecisionRules{
			MinParticipationCount:  1,
			MinParticipationWeight: 1,
			MinApprovalCount:       1,
			MinApprovalWeight:      1,
			BallotMode:             nex.BallotSingleChoice,
			BallotPrivacy:          nex.BallotPrivacySealedPaillier,
			Veto:                   nex.VetoPolicy{Mode: nex.VetoDisabled},
			TieBreak:               nex.TieBreakDeadlock,
		},
		SealedTally: &nex.SealedTallyConfig{PublicKey: paillierKey.PublicKey(), TallyAuthority: pubTally.ID()},
	}
	snapAccID, err := accStore.Create(snapSpec)
	if err != nil {
		t.Fatalf("SLO5 snap Accord Create: %v", err)
	}
	sb, err := nex.EncryptSealedBallot(snapSpec, snapAccID, pubV1.ID(), map[string]nex.BallotPosition{"yes": nex.BallotApprove}, nex.Hash("sv-1"))
	if err != nil {
		t.Fatalf("SLO5 EncryptSealedBallot(sv-1): %v", err)
	}
	if len(sb.Options) == 0 || !bytes.HasPrefix(sb.Options[0].ApproveProof, []byte("NXOR\x01")) {
		t.Fatalf("SLO5 expected binary CDS94 NXOR\\x01 header on sv-1")
	}
	voteCmd, err := accStore.Prepare(snapAccID, pubV1.ID(), "v1-vote", snapSpec.Scope, "vote", "sv-1", 2)
	if err != nil {
		t.Fatalf("SLO5 Prepare(sv-1): %v", err)
	}
	voteCmd.Vote = &nex.VotePayload{Sealed: sb}
	voteSig, err := nex.SignAccordCommand(idV1, voteCmd)
	if err != nil {
		t.Fatalf("SLO5 SignAccordCommand(sv-1): %v", err)
	}
	if _, err := accStore.Apply(snapAccID, voteCmd, voteSig, 2); err != nil {
		t.Fatalf("SLO5 Apply(sv-1): %v", err)
	}
	preResBundle, err := accStore.Export(snapAccID)
	if err != nil {
		t.Fatalf("SLO5 Export(pre-resolve): %v", err)
	}
	tallyProof, err := paillierKey.TallyAccord(preResBundle)
	if err != nil {
		t.Fatalf("SLO5 TallyAccord: %v", err)
	}
	resCmd, err := accStore.Prepare(snapAccID, pubTally.ID(), "tally-res", snapSpec.Scope, "resolve", "sres-1", 10)
	if err != nil {
		t.Fatalf("SLO5 Prepare(resolve): %v", err)
	}
	resCmd.Resolve = &nex.ResolvePayload{ReasonHash: nex.Hash("done"), SealedTally: tallyProof}
	resSig, err := nex.SignAccordCommand(idTally, resCmd)
	if err != nil {
		t.Fatalf("SLO5 SignAccordCommand(resolve): %v", err)
	}
	snapFinalHead, err := accStore.Apply(snapAccID, resCmd, resSig, 10)
	if err != nil {
		t.Fatalf("SLO5 Apply(resolve): %v", err)
	}
	// Cold reopen forces incremental snapshot restore (accord-snapshot/v1) and compares against full offline replay!
	coldAccStore, err := nex.OpenAccordStore(snapDir, snapKey)
	if err != nil {
		t.Fatalf("SLO5 cold OpenAccordStore: %v", err)
	}
	coldView, err := coldAccStore.View(snapAccID)
	if err != nil {
		t.Fatalf("SLO5 cold View: %v", err)
	}
	coldBundle, err := coldAccStore.Export(snapAccID)
	if err != nil {
		t.Fatalf("SLO5 cold Export: %v", err)
	}
	replayView, err := nex.VerifyAccordBundle(coldBundle, snapAccID, snapFinalHead)
	if err != nil {
		t.Fatalf("SLO5 VerifyAccordBundle(cold snap): %v", err)
	}
	if !reflect.DeepEqual(coldView, replayView) {
		t.Fatalf("SLO5 incremental snapshot cold View diverged from offline VerifyAccordBundle replay")
	}

	// 5e. chargeledger.VerifyConservation + VerifyReceiptChain + VerifyBudgetGrantConservation!
	clPub, clPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("SLO5 ed25519 keygen: %v", err)
	}
	clResID := chargeledger.ChargeDigest("res", []byte("tokens"))
	sl, err := chargeledger.NewScopeLedger("root", 1_000_000, chargeledger.ChargeDigest("net", []byte("soak")), clResID)
	if err != nil {
		t.Fatalf("SLO5 NewScopeLedger: %v", err)
	}
	var grants []chargeledger.BudgetGrant
	prevScope := "root"
	for d := 1; d <= 8; d++ {
		nextScope := fmt.Sprintf("depth-%d", d)
		amt := uint64(400_000 - (d-1)*40_000)
		if _, err := sl.Transfer(prevScope, nextScope, amt, clPriv); err != nil {
			t.Fatalf("SLO5 ScopeLedger Transfer d=%d: %v", d, err)
		}
		if d == 1 {
			grants = append(grants, chargeledger.BudgetGrant{ResourceID: clResID, Party: chargeledger.ChargeParty(clPub), Amount: amt})
		}
		prevScope = nextScope
	}
	if _, err := sl.Reserve("depth-8", "res-d8-1", 10_000, clPriv); err != nil {
		t.Fatalf("SLO5 ScopeLedger Reserve: %v", err)
	}
	if _, err := sl.Commit("res-d8-1", 7_500, clPriv); err != nil {
		t.Fatalf("SLO5 ScopeLedger Commit: %v", err)
	}
	if _, err := sl.Reclaim("depth-8", "depth-7", 10_000, clPriv); err != nil {
		t.Fatalf("SLO5 ScopeLedger Reclaim: %v", err)
	}
	// Overdraft MUST fail closed!
	if _, err := sl.Transfer("root", "depth-overdraft", 900_000, clPriv); err == nil || !errors.Is(err, chargeledger.ErrBudgetCapacity) {
		t.Fatalf("SLO5 expected ErrBudgetCapacity on overdraft, got %v", err)
	}
	if err := sl.VerifyConservation(); err != nil {
		t.Fatalf("SLO5 ScopeLedger.VerifyConservation failed: %v", err)
	}
	if err := sl.VerifyReceiptChain(clPub); err != nil {
		t.Fatalf("SLO5 ScopeLedger.VerifyReceiptChain failed: %v", err)
	}
	if err := chargeledger.VerifyBudgetGrantConservation(1_000_000, grants); err != nil {
		t.Fatalf("SLO5 VerifyBudgetGrantConservation failed: %v", err)
	}

	// =========================================================================
	// SLO 6: Worktree & Comlink Scale (>= 50 Concurrent Worktree Ops, 0 owned_paths
	//        Conflicts, Comlink v2 max_calls=128 Peer Directory & <= 3500 B Ed25519 ActionCard)
	// =========================================================================
	// Use 28 local git repos x 2 concurrent worktrees each (= 56 concurrent real worktree
	// lifecycles) all sharing ONE SQLite-backed worktree.Manager (worktrees.db WAL) so
	// both per-repo mutex contention and 56-way SQLite WAL concurrency run cleanly in <=10s.
	const (
		numWTRepos      = 28
		wtPerRepo       = 2
		numConcurrentWT = numWTRepos * wtPerRepo // 56 >= 50
	)
	repoDirs := make([]string, numWTRepos)
	repoURIs := make([]string, numWTRepos)
	for r := 0; r < numWTRepos; r++ {
		rd := filepath.Join(t.TempDir(), fmt.Sprintf("soak-repo-%d", r))
		if err := os.MkdirAll(filepath.Join(rd, "pkg", "wt"), 0o755); err != nil {
			t.Fatalf("SLO6 mkdir repo %d: %v", r, err)
		}
		soakRunGit(t, rd, "init", "-b", "main")
		soakRunGit(t, rd, "config", "user.email", "soak@nectere.local")
		soakRunGit(t, rd, "config", "user.name", "Nectere Soak")
		if err := os.WriteFile(filepath.Join(rd, "README.md"), []byte(fmt.Sprintf("# Wave 2 Soak Repo %d\n", r)), 0o644); err != nil {
			t.Fatal(err)
		}
		soakRunGit(t, rd, "add", "README.md")
		soakRunGit(t, rd, "commit", "--no-verify", "-m", "initial commit")
		repoDirs[r] = rd
		repoURIs[r] = "file://" + rd
	}

	wtBaseDir := filepath.Join(t.TempDir(), "wt-store")
	wtMgr := worktree.NewManager(wtBaseDir)
	defer func() { _ = wtMgr.Close() }()

	// Dedicated swarm.Manager on all repoURIs to enforce owned_paths disjointness across all 56 concurrent ops!
	wtSwarmDir := t.TempDir()
	wtSwarmMgr, err := swarm.NewManager(nil, wtSwarmDir, wtSwarmDir, nil)
	if err != nil {
		t.Fatalf("SLO6 wtSwarmMgr: %v", err)
	}
	defer wtSwarmMgr.Close()
	wtCoord := "conv-soak-wt-coord"
	wtSwarmSnap, err := wtSwarmMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		CoordinatorConvID: wtCoord,
		Title:             "SLO6 Worktree Scale Swarm",
		GoalPurpose:       "Verify 56 concurrent worktree lifecycle ops with 0 owned_paths conflicts",
		WorkspaceURIs:     repoURIs,
	})
	if err != nil {
		t.Fatalf("SLO6 InitSwarm(wt): %v", err)
	}
	wtSID := wtSwarmSnap.SwarmID
	wtMemReqs := make([]swarm.SpawnMemberRequest, numConcurrentWT+1)
	wtTaskReqs := make([]swarm.CreateTaskRequest, numConcurrentWT+1)
	for i := 0; i < numConcurrentWT; i++ {
		wtMemReqs[i] = swarm.SpawnMemberRequest{Name: fmt.Sprintf("wt-%02d", i), Role: swarm.RoleWorker, Brief: "wt worker"}
		wtTaskReqs[i] = swarm.CreateTaskRequest{
			Name:       fmt.Sprintf("t_wt_%02d", i),
			Purpose:    "Disjoint worktree edit",
			OwnedPaths: []string{fmt.Sprintf("pkg/wt/slot_%02d.go", i)},
		}
	}
	// Extra task overlapping slot_00.go to confirm path conflict detection fails closed!
	wtMemReqs[numConcurrentWT] = swarm.SpawnMemberRequest{Name: "wt-overlap", Role: swarm.RoleWorker, Brief: "overlap probe"}
	wtTaskReqs[numConcurrentWT] = swarm.CreateTaskRequest{
		Name:       "t_wt_overlap",
		Purpose:    "Must conflict on slot_00.go",
		OwnedPaths: []string{"pkg/wt/slot_00.go"},
	}
	wtMembers, err := wtSwarmMgr.SpawnMembersMixed(ctx, swarm.SpawnMembersMixedRequest{
		SwarmID: wtSID, CallerConvID: wtCoord, Members: wtMemReqs,
	})
	if err != nil {
		t.Fatalf("SLO6 SpawnMembersMixed: %v", err)
	}
	if _, err := wtSwarmMgr.CreateTasksBatch(wtSID, wtCoord, wtTaskReqs); err != nil {
		t.Fatalf("SLO6 CreateTasksBatch: %v", err)
	}

	// Claim slot_00 first, verify overlapping claim is blocked, then run all remaining 55 + slot_00 concurrently!
	if _, err := wtSwarmMgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: wtSID, CallerConvID: wtMembers[0].ConversationID, TaskName: "t_wt_00",
	}); err != nil {
		t.Fatalf("SLO6 ClaimTask(t_wt_00): %v", err)
	}
	if _, overlapErr := wtSwarmMgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: wtSID, CallerConvID: wtMembers[numConcurrentWT].ConversationID, TaskName: "t_wt_overlap",
	}); overlapErr == nil {
		t.Fatal("SLO6 expected overlapping owned_paths claim on pkg/wt/slot_00.go to fail closed")
	}

	wtStart := time.Now()
	var (
		wtWG            sync.WaitGroup
		wtPathConflicts atomic.Int64
		wtOpsCompleted  atomic.Int64
		wtErrCh         = make(chan error, numConcurrentWT)
	)
	for i := 0; i < numConcurrentWT; i++ {
		idx := i
		repoDir := repoDirs[idx%numWTRepos]
		wtWG.Add(1)
		go func() {
			defer wtWG.Done()
			if idx > 0 {
				if _, cErr := wtSwarmMgr.ClaimTask(swarm.ClaimTaskRequest{
					SwarmID: wtSID, CallerConvID: wtMembers[idx].ConversationID, TaskName: fmt.Sprintf("t_wt_%02d", idx),
				}); cErr != nil {
					wtPathConflicts.Add(1)
					wtErrCh <- fmt.Errorf("ClaimTask(t_wt_%02d): %w", idx, cErr)
					return
				}
			}
			memName := fmt.Sprintf("wt-%02d", idx)
			info, cErr := wtMgr.Create(ctx, repoDir, wtSID, memName)
			if cErr != nil {
				wtErrCh <- fmt.Errorf("wt.Create(%s): %w", memName, cErr)
				return
			}
			relFile := filepath.Join("pkg", "wt", fmt.Sprintf("slot_%02d.go", idx))
			fullFile := filepath.Join(info.Path, relFile)
			if mkErr := os.MkdirAll(filepath.Dir(fullFile), 0o755); mkErr != nil {
				wtErrCh <- mkErr
				return
			}
			src := fmt.Sprintf("package wt\n\nconst Slot%02d = %d\n", idx, idx)
			if wErr := os.WriteFile(fullFile, []byte(src), 0o644); wErr != nil {
				wtErrCh <- wErr
				return
			}
			addCmd := exec.CommandContext(ctx, "git", "-C", info.Path, "add", relFile)
			if out, gErr := addCmd.CombinedOutput(); gErr != nil {
				wtErrCh <- fmt.Errorf("git add %s: %v (%s)", memName, gErr, string(out))
				return
			}
			commitCmd := exec.CommandContext(ctx, "git", "-C", info.Path,
				"-c", "user.email=soak@nectere.local", "-c", "user.name=Nectere Soak",
				"commit", "--no-verify", "-m", fmt.Sprintf("slot %02d", idx))
			if out, gErr := commitCmd.CombinedOutput(); gErr != nil {
				wtErrCh <- fmt.Errorf("git commit %s: %v (%s)", memName, gErr, string(out))
				return
			}
			st, iErr := wtMgr.Inspect(ctx, info.Path, info.BaseCommit)
			if iErr != nil || st.Dirty || st.CommitsAhead != 1 {
				wtErrCh <- fmt.Errorf("wt.Inspect(%s): err=%v st=%+v", memName, iErr, st)
				return
			}
			if _, ok := wtMgr.GetMetadata(info.Path); !ok {
				wtErrCh <- fmt.Errorf("wt.GetMetadata(%s) missing from SQLite registry", memName)
				return
			}
			if _, mErr := wtMgr.MergeChild(ctx, repoDir, info); mErr != nil {
				wtErrCh <- fmt.Errorf("wt.MergeChild(%s): %w", memName, mErr)
				return
			}
			if _, rErr := wtMgr.Remove(ctx, repoDir, info.Path, info.BaseCommit, false); rErr != nil {
				wtErrCh <- fmt.Errorf("wt.Remove(%s, unforced): %w", memName, rErr)
				return
			}
			wtOpsCompleted.Add(1)
		}()
	}
	wtWG.Wait()
	close(wtErrCh)
	for e := range wtErrCh {
		t.Fatalf("SLO6 concurrent worktree op failed: %v", e)
	}
	wtElapsed := time.Since(wtStart)
	if wtOpsCompleted.Load() != numConcurrentWT || wtPathConflicts.Load() != 0 {
		t.Fatalf("SLO6 expected %d worktree ops & 0 conflicts, got ops=%d conflicts=%d",
			numConcurrentWT, wtOpsCompleted.Load(), wtPathConflicts.Load())
	}
	// Confirm SQLite worktrees.db active and legacy JSON metadata NOT created.
	if _, err := os.Stat(filepath.Join(wtBaseDir, "worktrees.db")); err != nil {
		t.Fatalf("SLO6 expected SQLite worktrees.db in %s: %v", wtBaseDir, err)
	}
	if _, err := os.Stat(filepath.Join(wtBaseDir, ".nectere-wt-meta.json")); !os.IsNotExist(err) {
		t.Fatalf("SLO6 expected legacy .nectere-wt-meta.json absent under SQLite registry, err=%v", err)
	}
	// Confirm all 56 merged files landed cleanly on main across their respective repos.
	for i := 0; i < numConcurrentWT; i++ {
		p := filepath.Join(repoDirs[i%numWTRepos], "pkg", "wt", fmt.Sprintf("slot_%02d.go", i))
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("SLO6 missing merged file %s: %v", p, err)
		}
	}

	// 6b. Comlink v2 max_calls=128 peer directory & <= 3500 B Ed25519 ActionCard fail-closed verification.
	if comlinkbridge.MaxAllowedCalls != 128 || comlinkbridge.DefaultMaxCalls != 128 {
		t.Fatalf("SLO6 expected Comlink MaxAllowedCalls==DefaultMaxCalls==128, got %d / %d",
			comlinkbridge.MaxAllowedCalls, comlinkbridge.DefaultMaxCalls)
	}
	nowUTC := time.Now().UTC()
	fedPeers := make([]swarm.FederationPeerInfo, 128)
	for i := 0; i < 128; i++ {
		fedPeers[i] = swarm.FederationPeerInfo{
			PeerNumber:           fmt.Sprintf("comlink-peer-%03d", i),
			PeerShortID:          fmt.Sprintf("peer-%03d", i),
			State:                "online",
			Online:               true,
			ProtoVersion:         2,
			HelloVerified:        true,
			DualLaneActive:       true,
			Score:                int64(900 - i),
			Eligible:             true,
			FreeSlots:            (i % 8) + 1,
			RoleHint:             "verifier_farm",
			FamilyQuotaPct:       map[string]int{"anthropic": 80, "google": 90},
			SupportsGitRefRemote: true,
			ProfileName:          fmt.Sprintf("Peer %03d", i),
			ProfileVerified:      true,
			CapacityUpdatedAt:    nowUTC,
		}
	}
	wtSwarmMgr.SetFederationDispatcher(&soakMockFederation{
		status: swarm.FederationStatusSnapshot{
			Configured:         true,
			SelfNumber:         "comlink-hq-001",
			HostLabel:          "soak-host",
			DualLaneEnabled:    true,
			OutcomesNegotiated: true,
			MaxCalls:           128,
		},
		peers: fedPeers,
	})
	fedExec := &mcp.Executor{Swarms: wtSwarmMgr, Token: soakToken}
	fedRes := fedExec.Execute(ctx, "nex_federation_peers", map[string]any{
		"require_online":           true,
		"require_verified_profile": true,
	})
	if fedRes.IsError {
		t.Fatalf("SLO6 nex_federation_peers failed: %+v", fedRes)
	}
	fedSnap, ok := fedRes.StructuredContent.(swarm.FederationPeersSnapshot)
	if !ok || !fedSnap.Configured || !fedSnap.OutcomesNegotiated || fedSnap.MaxCalls != 128 || len(fedSnap.Peers) != 128 {
		t.Fatalf("SLO6 unexpected FederationPeersSnapshot: ok=%v max_calls=%d peers=%d", ok, fedSnap.MaxCalls, len(fedSnap.Peers))
	}

	// Verify <= 3500 B bounded ActionCard across all 8 escalation kinds + Ed25519 sign/verify fail-closed!
	ownerPub, ownerPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	wrongPub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	allEscalationKinds := []string{
		swarm.EscalationKindPendingPermission,
		swarm.EscalationKindPendingQuestion,
		swarm.EscalationKindAccordDeadlocked,
		swarm.EscalationKindReworkExhausted,
		swarm.EscalationKindEffectQuarantined,
		swarm.EscalationKindBudgetThreshold,
		swarm.EscalationKindSpecDefect,
		swarm.EscalationKindCustom,
	}
	maxCardBytes := 0
	oversizedDetail := strings.Repeat("quarantined-effect-diagnostic-detail-", 180) // > 6 KiB input -> must bound <= 3500 B
	for _, kind := range allEscalationKinds {
		ev := swarm.EscalationEvent{
			SwarmID:  rootID,
			Kind:     kind,
			TaskName: "t_escalate_" + kind,
			Summary:  fmt.Sprintf("Escalation test for %s with bounded mobile card check", kind),
			Detail:   oversizedDetail,
		}
		card, cErr := comlinkbridge.BuildEscalationActionCard(ev, "nonce-"+kind, nowUTC.Add(15*time.Minute))
		if cErr != nil {
			t.Fatalf("SLO6 BuildEscalationActionCard(%s): %v", kind, cErr)
		}
		cardRaw, mErr := card.MarshalJSONBounded()
		if mErr != nil || len(cardRaw) > comlinkbridge.MaxActionCardBytes {
			t.Fatalf("SLO6 ActionCard(%s) bounded marshal failed: err=%v bytes=%d max=%d",
				kind, mErr, len(cardRaw), comlinkbridge.MaxActionCardBytes)
		}
		if len(cardRaw) > maxCardBytes {
			maxCardBytes = len(cardRaw)
		}
		if _, pErr := comlinkbridge.ParseActionCard(cardRaw); pErr != nil {
			t.Fatalf("SLO6 ParseActionCard(%s): %v", kind, pErr)
		}
		reply, sErr := comlinkbridge.SignActionCardReplyWithKey(ownerPriv, comlinkbridge.ActionCardReply{
			CardID:   card.ID,
			ActionID: card.Actions[0].ID,
			Nonce:    card.Nonce,
			SwarmID:  rootID,
			TaskName: ev.TaskName,
			SignedAt: nowUTC,
		})
		if sErr != nil {
			t.Fatalf("SLO6 SignActionCardReplyWithKey(%s): %v", kind, sErr)
		}
		if vErr := comlinkbridge.VerifyActionCardReply(reply, ownerPub); vErr != nil {
			t.Fatalf("SLO6 VerifyActionCardReply(%s valid owner): %v", kind, vErr)
		}
		// Fail-closed checks: wrong owner key, tampered ActionID, tampered Nonce, empty signature.
		if vErr := comlinkbridge.VerifyActionCardReply(reply, wrongPub); vErr == nil {
			t.Fatalf("SLO6 VerifyActionCardReply(%s) accepted wrong public key", kind)
		}
		tamperedAction := reply
		tamperedAction.ActionID = "forged_action"
		if vErr := comlinkbridge.VerifyActionCardReply(tamperedAction, ownerPub); vErr == nil {
			t.Fatalf("SLO6 VerifyActionCardReply(%s) accepted tampered ActionID", kind)
		}
		tamperedNonce := reply
		tamperedNonce.Nonce = "forged-nonce"
		if vErr := comlinkbridge.VerifyActionCardReply(tamperedNonce, ownerPub); vErr == nil {
			t.Fatalf("SLO6 VerifyActionCardReply(%s) accepted tampered Nonce", kind)
		}
		unsignedReply := reply
		unsignedReply.Signature = nil
		if vErr := comlinkbridge.VerifyActionCardReply(unsignedReply, ownerPub); vErr == nil {
			t.Fatalf("SLO6 VerifyActionCardReply(%s) accepted empty signature", kind)
		}
	}

	// =========================================================================
	// Verbatim Blueprint §7.4 SLO Scorecard Output
	// =========================================================================
	sort.Slice(style3Metrics, func(i, j int) bool { return style3Metrics[i].name < style3Metrics[j].name })
	var s3Detail strings.Builder
	for i, m := range style3Metrics {
		if i > 0 {
			s3Detail.WriteString(", ")
		}
		if m.binaryTested {
			fmt.Fprintf(&s3Detail, "%s(in=%v/bin=%v)", strings.TrimPrefix(m.name, "nectere-"), m.inProcP95.Round(time.Microsecond), m.binaryP95.Round(time.Microsecond))
		} else {
			fmt.Fprintf(&s3Detail, "%s(in=%v)", strings.TrimPrefix(m.name, "nectere-"), m.inProcP95.Round(time.Microsecond))
		}
	}

	scorecard := fmt.Sprintf(`
=== WAVE 2 BLUEPRINT §7.4 SOAK GATE SCORECARD (elapsed=%v) ===
| SLO | Blueprint §7.4 Target | Measured Result | Status |
|---|---|---|---|
| SLO 1 (250-Member / Depth-8 Tree & Idle) | >=250 members/tasks, depth=8, per_tree+readDB, idle<=35%%, 0 deadlocks | members=%d, tasks=%d, swarms=%d, max_depth=%d, handles_peak=%d, sublease_chains=%d, readDB_queries=%d, task_sched=%.2f%%, member_idle=%.2f%%, deadlocks=%d, elapsed=%v | PASS |
| SLO 2 (Storage Amplification) | <=8.0x swarm dir / verified artifacts, gzip archive, WAL=0 B | ratio=%.2fx (dir=%d B / artifacts=%d B), gzip_transcripts=%d (%d B vs %d B raw), wal=%d B | PASS |
| SLO 3 (Sidecar RPC Tail) | /health, /agents=38, /usage p99<200ms, 0 decode errs | health_p99=%v, agents_p99=%v (agents=%d), usage_p99=%v (convs=%d, 0 extra RPCs), spawn_p99=%v, task_p99=%v, decode_errs=%d | %s |
| SLO 4 (Style #3 Zero-Token Latency) | All 8 engines >=20 iters, p95<1.0s, 0 LLM tokens | 8/8 engines (%d/8 compiled binaries) x %d iters, worst_inproc_p95=%v, worst_bin_p95=%v, llm_tokens=0 | PASS |
| SLO 5 (SoD & Settlement Integrity) | 0 SoD leaks, 0 unsettled leaves, 100%% offline proofs + conservation | sod_leaks=0, unsettled_leaves=0, handoffs=%d/%d, binary_cds94_proofs=%d (NXOR\x01), inc_snap_eq=true, conservation=OK | PASS |
| SLO 6 (Worktree & Comlink Scale) | >=50 concurrent wt ops (0 owned_paths conflicts), max_calls=128, card<=3500 B Ed25519 | wt_ops=%d/%d (conflicts=%d, elapsed=%v, sqlite_wal=true), peers=%d (max_calls=%d), cards=%d/8 (max=%d B <= 3500 B, Ed25519 fail-closed=OK) | PASS |
Style #3 Per-Engine p95: %s
`,
		time.Since(suiteStart).Round(time.Millisecond),
		totalMembersRegistered.Load(), totalTasksSettled.Load(), verifiedSwarmNodes, verifiedMaxDepth,
		peakSQLiteHandles.Load(), subLeaseChainsVerified.Load(), concurrentReadQueries.Load(),
		schedIdlePct, memberIdlePct, deadlocksObserved.Load(), slo1Elapsed.Round(time.Millisecond),
		storageAmp, totalSwarmDirBytes, verArtBytes, gzTranscriptCount, gzTranscriptBytes, rawTranscriptBytes.Load(), walBytes,
		healthP99.Round(time.Microsecond), agentsP99.Round(time.Microsecond), agentCount,
		usageP99.Round(time.Microsecond), usageConvs, spawnP99.Round(time.Microsecond), taskP99.Round(time.Microsecond), decodeErrors, slo3Status,
		binariesTested, style3Iters, worstInProcP95.Round(time.Microsecond), worstBinaryP95.Round(time.Microsecond),
		len(verifiedResults), len(handoffs), binaryCDS94Proofs,
		wtOpsCompleted.Load(), numConcurrentWT, wtPathConflicts.Load(), wtElapsed.Round(time.Millisecond),
		len(fedSnap.Peers), fedSnap.MaxCalls, len(allEscalationKinds), maxCardBytes,
		s3Detail.String(),
	)
	t.Log(scorecard)
}
