package engine

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nectere/internal/swarm"
)

type cascadeMockLS struct {
	mu               sync.Mutex
	seq              int
	models           []lsclient.ModelInfo
	modelsErr        error
	resolveCalls     []string
	startParams      []lsclient.StartCascadeParams
	sentMessages     []lsclient.SendMessageParams
	failFirstAttempt bool
	failAttempts     int
	attemptCount     map[string]int
	force429OnSend   error
	replies          map[string]string
	convAgent        map[string]string
}

func newCascadeMockLS(models []lsclient.ModelInfo) *cascadeMockLS {
	return &cascadeMockLS{
		models:       models,
		attemptCount: make(map[string]int),
		replies:      make(map[string]string),
		convAgent:    make(map[string]string),
	}
}

func fullRunnerTestCatalog(threePPct float64, threePDisabled bool) []lsclient.ModelInfo {
	future := time.Now().Add(8 * time.Hour).UTC().Format(time.RFC3339)
	return []lsclient.ModelInfo{
		{ModelEnum: "MODEL_TEST_FLASH_LITE", Label: "Gemini 4 Flash Lite", BucketID: "bucket-flash-lite", QuotaUnit: "calls", QuotaCapacity: 100000, QuotaKnown: true, QuotaPct: 95, ResetTime: future},
		{ModelEnum: "MODEL_TEST_HYDROGEN_LOW", Label: "Gemini 4 Hydrogen (Low)", BucketID: "bucket-hydrogen", QuotaUnit: "calls", QuotaCapacity: 20000, QuotaKnown: true, QuotaPct: 85, ResetTime: future},
		{ModelEnum: "MODEL_TEST_HYDROGEN_MED", Label: "Gemini 4 Hydrogen (Medium)", BucketID: "bucket-hydrogen", QuotaUnit: "calls", QuotaCapacity: 20000, QuotaKnown: true, QuotaPct: 85, ResetTime: future},
		{ModelEnum: "MODEL_TEST_HYDROGEN_HIGH", Label: "Gemini 4 Hydrogen (High)", BucketID: "bucket-hydrogen", QuotaUnit: "calls", QuotaCapacity: 20000, QuotaKnown: true, QuotaPct: 85, ResetTime: future},
		{ModelEnum: "MODEL_TEST_HYDROGEN_XHIGH", Label: "Gemini 4 Hydrogen (XHigh)", BucketID: "bucket-hydrogen", QuotaUnit: "calls", QuotaCapacity: 20000, QuotaKnown: true, QuotaPct: 85, ResetTime: future},
		{ModelEnum: "MODEL_TEST_NEON_LOW", Label: "Gemini 4 Neon (Low)", BucketID: "bucket-neon-wtu", QuotaUnit: "WTU", QuotaCapacity: 50000000, QuotaKnown: true, QuotaPct: 70, ResetTime: future},
		{ModelEnum: "MODEL_TEST_NEON_MED", Label: "Gemini 4 Neon (Medium)", BucketID: "bucket-neon-wtu", QuotaUnit: "WTU", QuotaCapacity: 50000000, QuotaKnown: true, QuotaPct: 70, ResetTime: future},
		{ModelEnum: "MODEL_TEST_NEON_HIGH", Label: "Gemini 4 Neon (High)", BucketID: "bucket-neon-wtu", QuotaUnit: "WTU", QuotaCapacity: 50000000, QuotaKnown: true, QuotaPct: 70, ResetTime: future},
		{ModelEnum: "MODEL_TEST_NEON_XHIGH", Label: "Gemini 4 Neon (XHigh)", BucketID: "bucket-neon-wtu", QuotaUnit: "WTU", QuotaCapacity: 50000000, QuotaKnown: true, QuotaPct: 70, ResetTime: future},
		{ModelEnum: "MODEL_TEST_ARGON_HIGH", Label: "Gemini 4 Argon (High)", BucketID: "bucket-argon", QuotaUnit: "calls", QuotaCapacity: 20000, QuotaKnown: true, QuotaPct: 80, ResetTime: future},
		{ModelEnum: "MODEL_TEST_CARBON_LOW", Label: "Gemini 4 Carbon (Low)", BucketID: "bucket-carbon", QuotaUnit: "calls", QuotaCapacity: 15000, QuotaKnown: true, QuotaPct: 75, ResetTime: future},
		{ModelEnum: "MODEL_TEST_CARBON_MED", Label: "Gemini 4 Carbon (Medium)", BucketID: "bucket-carbon", QuotaUnit: "calls", QuotaCapacity: 15000, QuotaKnown: true, QuotaPct: 75, ResetTime: future},
		{ModelEnum: "MODEL_TEST_CARBON_HIGH", Label: "Gemini 4 Carbon (High)", BucketID: "bucket-carbon", QuotaUnit: "calls", QuotaCapacity: 15000, QuotaKnown: true, QuotaPct: 75, ResetTime: future},
		{ModelEnum: "MODEL_TEST_CARBON_XHIGH", Label: "Gemini 4 Carbon (XHigh)", BucketID: "bucket-carbon", QuotaUnit: "calls", QuotaCapacity: 15000, QuotaKnown: true, QuotaPct: 75, ResetTime: future},
		{ModelEnum: "MODEL_TEST_OPUS_LOW", Label: "Claude Opus 5.5 (Low)", BucketID: "bucket-anthropic-wtu", QuotaUnit: "WTU", QuotaCapacity: 100000000, QuotaKnown: true, QuotaPct: threePPct, Disabled: threePDisabled, ResetTime: future},
		{ModelEnum: "MODEL_TEST_OPUS_MED", Label: "Claude Opus 5.5 (Medium)", BucketID: "bucket-anthropic-wtu", QuotaUnit: "WTU", QuotaCapacity: 100000000, QuotaKnown: true, QuotaPct: threePPct, Disabled: threePDisabled, ResetTime: future},
		{ModelEnum: "MODEL_TEST_OPUS_HIGH", Label: "Claude Opus 5.5 (High)", BucketID: "bucket-anthropic-wtu", QuotaUnit: "WTU", QuotaCapacity: 100000000, QuotaKnown: true, QuotaPct: threePPct, Disabled: threePDisabled, ResetTime: future},
		{ModelEnum: "MODEL_TEST_SONNET_HIGH", Label: "Claude Sonnet 5.5 (High)", BucketID: "bucket-anthropic-wtu", QuotaUnit: "WTU", QuotaCapacity: 100000000, QuotaKnown: true, QuotaPct: threePPct, Disabled: threePDisabled, ResetTime: future},
	}
}

func (m *cascadeMockLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.modelsErr != nil {
		return nil, m.modelsErr
	}
	return append([]lsclient.ModelInfo(nil), m.models...), nil
}

func (m *cascadeMockLS) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	m.mu.Lock()
	m.resolveCalls = append(m.resolveCalls, q)
	m.mu.Unlock()

	low := strings.ToLower(strings.TrimSpace(q))
	switch {
	case strings.Contains(low, "neon") && strings.Contains(low, "xhigh"):
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_NEON_XHIGH", Label: "Gemini 4 Neon (XHigh)"}, nil
	case strings.Contains(low, "neon"):
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_NEON_HIGH", Label: "Gemini 4 Neon (High)"}, nil
	case strings.Contains(low, "opus"):
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_OPUS_HIGH", Label: "Claude Opus 5.5 (High)"}, nil
	case strings.Contains(low, "lite"):
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_FLASH_LITE", Label: "Gemini 4 Flash Lite"}, nil
	default:
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_HYDROGEN_HIGH", Label: "Gemini 4 Hydrogen (High)"}, nil
	}
}

func (m *cascadeMockLS) StartCascade(_ context.Context, p lsclient.StartCascadeParams) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.startParams = append(m.startParams, p)
	m.seq++
	cid := fmt.Sprintf("conv-cascade-%d", m.seq)
	m.convAgent[cid] = p.AgentName
	return cid, nil
}

func (m *cascadeMockLS) SendUserCascadeMessage(_ context.Context, p lsclient.SendMessageParams) error {
	m.mu.Lock()
	m.sentMessages = append(m.sentMessages, p)
	agent := m.convAgent[p.CascadeID]
	if m.force429OnSend != nil {
		err := m.force429OnSend
		m.force429OnSend = nil
		m.mu.Unlock()
		return err
	}
	if agent == "dag-coordinator" {
		m.replies[p.CascadeID] = `{"verdict":"ACCEPT","assessment":"verified"}`
		m.mu.Unlock()
		return nil
	}
	failLimit := m.failAttempts
	if failLimit == 0 && m.failFirstAttempt {
		failLimit = 1
	}
	if failLimit > 0 {
		m.attemptCount["total"]++
		if m.attemptCount["total"] <= failLimit {
			attemptNum := m.attemptCount["total"] - 1
			m.mu.Unlock()
			return fmt.Errorf("simulated transient failure on attempt %d", attemptNum)
		}
	}
	m.replies[p.CascadeID] = "ok:" + p.PlanModel
	m.mu.Unlock()
	return nil
}

func (m *cascadeMockLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return false, nil
}
func (m *cascadeMockLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return map[string]lsclient.TrajectorySummary{}, nil
}
func (m *cascadeMockLS) GetCascadeTrajectory(_ context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return &lsclient.TrajectorySnapshot{
		CascadeID: cid,
		StepCount: 2,
		LastReply: m.replies[cid],
	}, nil
}
func (m *cascadeMockLS) HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error {
	return nil
}
func (m *cascadeMockLS) HandlePermission(context.Context, string, string, uint32, bool, string, string) error {
	return nil
}
func (m *cascadeMockLS) CancelCascadeInvocation(context.Context, string, bool) error { return nil }

func makeTest429Error(t *testing.T) error {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":"rate limited"}`))
	}))
	defer srv.Close()
	c := lsclient.New(srv.URL, "test-csrf")
	err := c.SendUserCascadeMessage(context.Background(), lsclient.SendMessageParams{
		CascadeID: "conv-probe",
		Prompt:    "probe",
	})
	if err == nil || !lsclient.IsRateLimitErr(err) {
		t.Fatalf("expected IsRateLimitErr(err) == true, got %v", err)
	}
	return err
}

func TestRunnerCascade_AutoTiersAndLiteSpillover(t *testing.T) {
	t.Setenv(swarm.EnvCongestionPickerPath, filepath.Join(t.TempDir(), "missing-picker.json"))
	catalog := fullRunnerTestCatalog(60, false)
	ls := newCascadeMockLS(catalog)
	mgr, err := NewManager(ls, t.TempDir())
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	ctx := context.Background()
	cases := []struct {
		requested string
		role      string
		wantEnum  string
	}{
		{"auto:trivial", swarm.RoleWorker, "MODEL_TEST_FLASH_LITE"},
		{"auto:standard", swarm.RoleWorker, "MODEL_TEST_HYDROGEN_MED"},
		{"auto:complex", swarm.RoleWorker, "MODEL_TEST_HYDROGEN_HIGH"},
		{"auto:critical", swarm.RoleWorker, "MODEL_TEST_NEON_XHIGH"},
		{"auto", swarm.RoleWorker, "MODEL_TEST_NEON_XHIGH"},
		{"auto", swarm.RoleVerifier, "MODEL_TEST_OPUS_HIGH"},
		{"flash-lite", swarm.RoleWorker, "MODEL_TEST_FLASH_LITE"},
	}
	for _, tc := range cases {
		res, _, err := mgr.resolveModelWithCascade(ctx, tc.requested, tc.role, 0, "", "")
		if err != nil {
			t.Fatalf("resolveModelWithCascade(%q, %q): %v", tc.requested, tc.role, err)
		}
		if res.Enum != tc.wantEnum {
			t.Fatalf("resolveModelWithCascade(%q, %q) = %s (%s), want %s", tc.requested, tc.role, res.Enum, res.Label, tc.wantEnum)
		}
	}

	// Exhaust Flash Lite (<=5%) -> auto:trivial and flash-lite spill over to hydrogen-low.
	for i := range catalog {
		if catalog[i].ModelEnum == "MODEL_TEST_FLASH_LITE" {
			catalog[i].QuotaPct = 2.0
		}
	}
	ls.mu.Lock()
	ls.models = catalog
	ls.mu.Unlock()

	for _, req := range []string{"auto:trivial", "flash-lite"} {
		res, note, err := mgr.resolveModelWithCascade(ctx, req, swarm.RoleWorker, 0, "", "")
		if err != nil {
			t.Fatalf("resolveModelWithCascade(%q) exhausted lite: %v", req, err)
		}
		if res.Enum != "MODEL_TEST_HYDROGEN_LOW" {
			t.Fatalf("expected %q to spill over to MODEL_TEST_HYDROGEN_LOW, got %s (%s)", req, res.Enum, res.Label)
		}
		if note == "" {
			t.Fatalf("expected cascade note for exhausted lite %q", req)
		}
	}
}

func TestRunnerCascade_3PExhaustedCascadesDAGNodeAndCoordinatorToGoogle(t *testing.T) {
	t.Setenv(swarm.EnvCongestionPickerPath, filepath.Join(t.TempDir(), "missing-picker.json"))
	ls := newCascadeMockLS(fullRunnerTestCatalog(1.5, false))
	dataDir := t.TempDir()
	mgr, err := NewManager(ls, dataDir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.SetPollInterval(10 * time.Millisecond)

	raw := []byte(`
version: 1
name: exhausted-3p-dag
coordinator:
  model: Claude Opus 5.5 (High)
nodes:
  - id: rev_node
    agent: nexum-verifier
    model: Claude Opus 5.5 (High)
    skip_goal_gate: true
    prompt: "Verify deliverables"
`)
	plan, err := schema.ParseAndValidate(raw, "")
	if err != nil {
		t.Fatalf("ParseAndValidate: %v", err)
	}
	st, err := mgr.StartRun(context.Background(), plan, nil, nil)
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	mgr.WaitAll()

	final, ok := mgr.GetRun(st.RunID)
	if !ok {
		t.Fatalf("GetRun missing %s", st.RunID)
	}
	if final.Status != RunStatusCompleted {
		t.Fatalf("expected run completed, got %s (%s)", final.Status, final.Error)
	}

	// Coordinator model in persisted plan must cascade away from MODEL_TEST_OPUS_HIGH to equivalent-rank Google.
	if final.Pipeline.Coordinator.Model == "MODEL_TEST_OPUS_HIGH" || final.Pipeline.Coordinator.Model == "Claude Opus 5.5 (High)" {
		t.Fatalf("expected coordinator model to cascade from exhausted 3P, got %q", final.Pipeline.Coordinator.Model)
	}
	n := final.Nodes["rev_node"]
	if n.ModelEnum == "" || n.ModelEnum == "MODEL_TEST_OPUS_HIGH" {
		t.Fatalf("expected rev_node to cascade from exhausted 3P to Google, got enum=%q label=%q", n.ModelEnum, n.ModelLabel)
	}
	if !strings.Contains(strings.ToLower(n.ModelLabel), "gemini") {
		t.Fatalf("expected Google fallback label for rev_node, got %q", n.ModelLabel)
	}
	if !strings.Contains(strings.ToLower(n.ModelWarning), "3p") {
		t.Fatalf("expected 3P cascade note in ModelWarning, got %q", n.ModelWarning)
	}

	// Also verify judgeFallbackGoalGate routes through resolveModelWithCascade and cascades away from 3P.
	plan.Pipeline.Coordinator.Model = "Claude Opus 5.5 (High)"
	ls.mu.Lock()
	ls.startParams = nil
	ls.mu.Unlock()
	verdict, err := mgr.judgeFallbackGoalGate(context.Background(), st.RunID, plan, plan.Pipeline.Nodes[0], n.ConversationID, nil, "goal", "acc", "out", "reason", 2, nil)
	if err != nil {
		t.Fatalf("judgeFallbackGoalGate: %v", err)
	}
	if verdict.Verdict != "ACCEPT" {
		t.Fatalf("expected ACCEPT verdict, got %+v", verdict)
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	if len(ls.sentMessages) == 0 {
		t.Fatal("expected sent messages")
	}
	lastSent := ls.sentMessages[len(ls.sentMessages)-1]
	if lastSent.PlanModel == "MODEL_TEST_OPUS_HIGH" {
		t.Fatalf("expected judgeFallbackGoalGate to cascade coordinator away from exhausted 3P, used %s", lastSent.PlanModel)
	}
}

func TestRunnerCascade_RetryVerticalEscalationSkipsFrozenRung(t *testing.T) {
	t.Setenv(swarm.EnvCongestionPickerPath, filepath.Join(t.TempDir(), "missing-picker.json"))
	// Freeze bucket-hydrogen at 1.0% while Neon (bucket-neon-wtu) is healthy at 70%
	// and Flash Lite (bucket-flash-lite) is healthy at 95%.
	catalog := fullRunnerTestCatalog(60, false)
	for i := range catalog {
		if catalog[i].BucketID == "bucket-hydrogen" {
			catalog[i].QuotaPct = 1.0
		}
	}
	ls := newCascadeMockLS(catalog)
	ls.failFirstAttempt = true

	dataDir := t.TempDir()
	sm, err := swarm.NewManager(ls, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	defer sm.Close()

	mgr, err := NewManager(ls, dataDir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.SetSwarmManager(sm)
	mgr.SetPollInterval(10 * time.Millisecond)

	raw := []byte(`
version: 1
name: retry-vertical-skip-frozen
coordinator:
  enabled: false
nodes:
  - id: step1
    agent: nexum-worker
    model: flash-lite
    max_retries: 1
    skip_goal_gate: true
    prompt: "Retry escalation test"
`)
	plan, err := schema.ParseAndValidate(raw, "")
	if err != nil {
		t.Fatalf("ParseAndValidate: %v", err)
	}
	st, err := mgr.StartRun(context.Background(), plan, nil, nil)
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	mgr.WaitAll()

	final, ok := mgr.GetRun(st.RunID)
	if !ok {
		t.Fatalf("GetRun missing %s", st.RunID)
	}
	if final.Status != RunStatusCompleted {
		t.Fatalf("expected completed on retry, got %s (%s)", final.Status, final.Error)
	}
	n := final.Nodes["step1"]
	if n.Attempts != 2 {
		t.Fatalf("expected 2 attempts, got %d", n.Attempts)
	}
	// Attempt 0 used MODEL_TEST_FLASH_LITE. Attempt 1 must escalate vertically skipping frozen
	// bucket-hydrogen (MODEL_TEST_HYDROGEN_MED at 1%) and land on healthy Rank 2 Neon Low.
	if n.ModelEnum != "MODEL_TEST_NEON_LOW" {
		t.Fatalf("expected retry escalation skipping frozen hydrogen to MODEL_TEST_NEON_LOW, got %s (%s)", n.ModelEnum, n.ModelLabel)
	}
	if n.ModelWarning == "" {
		t.Fatal("expected escalation note recorded in NodeRunState.ModelWarning")
	}

	var sawEscalationEvent bool
	for _, ev := range final.Events {
		if ev.NodeID == "step1" && ev.Kind == "model_escalated" {
			sawEscalationEvent = true
			break
		}
	}
	if !sawEscalationEvent {
		t.Fatalf("expected model_escalated coordinator event, got events=%+v", final.Events)
	}

	ls.mu.Lock()
	defer ls.mu.Unlock()
	if len(ls.sentMessages) != 2 {
		t.Fatalf("expected 2 sent messages (attempt 0 + attempt 1), got %d", len(ls.sentMessages))
	}
	if ls.sentMessages[0].PlanModel != "MODEL_TEST_FLASH_LITE" || ls.sentMessages[1].PlanModel != "MODEL_TEST_NEON_LOW" {
		t.Fatalf("expected attempt 0 MODEL_TEST_FLASH_LITE -> attempt 1 MODEL_TEST_NEON_LOW, got %q -> %q", ls.sentMessages[0].PlanModel, ls.sentMessages[1].PlanModel)
	}
}

func TestRunnerCascade_NonExhaustedExplicitPinUnchanged(t *testing.T) {
	t.Setenv(swarm.EnvCongestionPickerPath, filepath.Join(t.TempDir(), "missing-picker.json"))
	// 3P is healthy (60%), Neon is healthy (70%): explicit pins must remain untouched.
	ls := newCascadeMockLS(fullRunnerTestCatalog(60, false))
	mgr, err := NewManager(ls, t.TempDir())
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	ctx := context.Background()
	resAnth, noteAnth, err := mgr.resolveModelWithCascade(ctx, "Claude Opus 5.5 (High)", swarm.RoleWorker, 0, "", "")
	if err != nil {
		t.Fatalf("resolveModelWithCascade opus: %v", err)
	}
	if resAnth.Enum != "MODEL_TEST_OPUS_HIGH" || noteAnth != "" {
		t.Fatalf("expected unchanged MODEL_TEST_OPUS_HIGH with empty cascade note, got %+v note=%q", resAnth, noteAnth)
	}

	resNeon, noteNeon, err := mgr.resolveModelWithCascade(ctx, "Gemini 4 Neon (XHigh)", swarm.RoleWorker, 0, "", "")
	if err != nil {
		t.Fatalf("resolveModelWithCascade neon: %v", err)
	}
	if resNeon.Enum != "MODEL_TEST_NEON_XHIGH" || noteNeon != "" {
		t.Fatalf("expected unchanged MODEL_TEST_NEON_XHIGH with empty cascade note, got %+v note=%q", resNeon, noteNeon)
	}
}

func TestRunnerCascade_OfflineGetModelsErrorFallsBackToResolveModel(t *testing.T) {
	ls := newCascadeMockLS(nil)
	ls.modelsErr = errors.New("language server offline")
	mgr, err := NewManager(ls, t.TempDir())
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	res, note, err := mgr.resolveModelWithCascade(context.Background(), "Gemini 4 Neon (XHigh)", swarm.RoleWorker, 0, "", "")
	if err != nil {
		t.Fatalf("offline fallback failed: %v", err)
	}
	if res.Enum != "MODEL_TEST_NEON_XHIGH" || note != "" {
		t.Fatalf("unexpected offline fallback result: %+v note=%q", res, note)
	}
	ls.mu.Lock()
	calls := append([]string(nil), ls.resolveCalls...)
	ls.mu.Unlock()
	if len(calls) != 1 || calls[0] != "Gemini 4 Neon (XHigh)" {
		t.Fatalf("expected direct ResolveModel fallback call, got %v", calls)
	}
}

func TestRunnerCascade_429RecordsBucketAndTriggersSpillover(t *testing.T) {
	t.Setenv(swarm.EnvCongestionPickerPath, filepath.Join(t.TempDir(), "missing-picker.json"))
	ls := newCascadeMockLS(fullRunnerTestCatalog(60, false))
	ls.force429OnSend = makeTest429Error(t)

	dataDir := t.TempDir()
	sm, err := swarm.NewManager(ls, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	defer sm.Close()

	mgr, err := NewManager(ls, dataDir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.SetSwarmManager(sm)
	mgr.SetPollInterval(10 * time.Millisecond)

	raw := []byte(`
version: 1
name: record-429-bucket
coordinator:
  enabled: false
nodes:
  - id: n1
    agent: nexum-worker
    model: auto:standard
    max_retries: 1
    skip_goal_gate: true
    prompt: "Trigger 429 on attempt 0"
`)
	plan, err := schema.ParseAndValidate(raw, "")
	if err != nil {
		t.Fatalf("ParseAndValidate: %v", err)
	}
	st, err := mgr.StartRun(context.Background(), plan, nil, nil)
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	mgr.WaitAll()

	final, ok := mgr.GetRun(st.RunID)
	if !ok || final.Status != RunStatusCompleted {
		t.Fatalf("expected completed after retry, got ok=%v st=%+v", ok, final)
	}
	if cnt := sm.BucketController().Recent429Count("bucket-hydrogen"); cnt != 1 {
		t.Fatalf("expected Recent429Count(bucket-hydrogen) == 1, got %d", cnt)
	}
}

func TestRunnerCascade_SwarmManagerNilCongestionDegradedSkipped(t *testing.T) {
	dir := t.TempDir()
	pickerPath := filepath.Join(dir, "picker.json")
	payload := fmt.Sprintf(`{
		"generated_at": %d,
		"pools": {
			"Gemini 4 Hydrogen (High)": {
				"name": "Gemini 4 Hydrogen (High)",
				"enum_short": "MODEL_TEST_HYDROGEN_HIGH",
				"bucket": "degraded",
				"reroll_mode": "fast"
			}
		}
	}`, time.Now().UTC().Unix())
	if err := os.WriteFile(pickerPath, []byte(payload), 0o600); err != nil {
		t.Fatalf("WriteFile picker: %v", err)
	}
	t.Setenv(swarm.EnvCongestionPickerPath, pickerPath)

	ls := newCascadeMockLS(fullRunnerTestCatalog(60, false))
	mgr, err := NewManager(ls, dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	// Escalating from Rank 2 MODEL_TEST_HYDROGEN_MED while MODEL_TEST_HYDROGEN_HIGH is congested
	// should skip MODEL_TEST_HYDROGEN_HIGH and pick healthy Rank 3 Neon High.
	res, _, err := mgr.resolveModelWithCascade(context.Background(), "hydrogen-medium", swarm.RoleWorker, 1, "MODEL_TEST_HYDROGEN_MED", "Gemini 4 Hydrogen (Medium)")
	if err != nil {
		t.Fatalf("resolveModelWithCascade retry: %v", err)
	}
	if res.Enum != "MODEL_TEST_NEON_HIGH" {
		t.Fatalf("expected retry escalation skipping congested hydrogen-high to MODEL_TEST_NEON_HIGH, got %s (%s)", res.Enum, res.Label)
	}
}

func TestRunnerCascade_MultiRetryVerticalEscalationMonotonicAndCeilingHeld(t *testing.T) {
	t.Setenv(swarm.EnvCongestionPickerPath, filepath.Join(t.TempDir(), "missing-picker.json"))
	ls := newCascadeMockLS(fullRunnerTestCatalog(60, false))
	ls.failAttempts = 4

	mgr, err := NewManager(ls, t.TempDir())
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.SetPollInterval(10 * time.Millisecond)

	raw := []byte(`
version: 1
name: multi-retry-monotonic
coordinator:
  enabled: false
nodes:
  - id: worker_step
    agent: nexum-worker
    model: flash-lite
    max_retries: 4
    skip_goal_gate: true
    prompt: "Escalate monotonically through ceiling without stalling or downgrading"
`)
	plan, err := schema.ParseAndValidate(raw, "")
	if err != nil {
		t.Fatalf("ParseAndValidate: %v", err)
	}
	st, err := mgr.StartRun(context.Background(), plan, nil, nil)
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	mgr.WaitAll()

	final, ok := mgr.GetRun(st.RunID)
	if !ok || final.Status != RunStatusCompleted {
		t.Fatalf("expected run completed on attempt 5, got ok=%v st=%+v", ok, final)
	}
	n := final.Nodes["worker_step"]
	if n.Attempts != 5 {
		t.Fatalf("expected 5 attempts, got %d", n.Attempts)
	}

	wantSeq := []string{
		"MODEL_TEST_FLASH_LITE",
		"MODEL_TEST_HYDROGEN_MED",
		"MODEL_TEST_HYDROGEN_HIGH",
		"MODEL_TEST_NEON_XHIGH",
		"MODEL_TEST_NEON_XHIGH",
	}
	ls.mu.Lock()
	gotSeq := make([]string, len(ls.sentMessages))
	for i, msg := range ls.sentMessages {
		gotSeq[i] = msg.PlanModel
	}
	ls.mu.Unlock()
	if len(gotSeq) != len(wantSeq) {
		t.Fatalf("sent attempt count = %d (%v), want %d (%v)", len(gotSeq), gotSeq, len(wantSeq), wantSeq)
	}
	for i := range wantSeq {
		if gotSeq[i] != wantSeq[i] {
			t.Fatalf("attempt %d model = %s, want %s (full sequence: %v)", i, gotSeq[i], wantSeq[i], gotSeq)
		}
	}

	escEvents := 0
	for _, ev := range final.Events {
		if ev.NodeID == "worker_step" && ev.Kind == "model_escalated" {
			escEvents++
		}
	}
	if escEvents != 3 {
		t.Fatalf("expected exactly 3 model_escalated events (no spurious ceiling event), got %d", escEvents)
	}
}

func TestRunnerCascade_MultiRetryEdgeCasesNoDowngrade(t *testing.T) {
	t.Setenv(swarm.EnvCongestionPickerPath, filepath.Join(t.TempDir(), "missing-picker.json"))
	ctx := context.Background()

	t.Run("auto_standard_climbs_to_r4_and_holds", func(t *testing.T) {
		ls := newCascadeMockLS(fullRunnerTestCatalog(60, false))
		mgr, err := NewManager(ls, t.TempDir())
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		cur, _, err := mgr.resolveModelWithCascade(ctx, "auto:standard", swarm.RoleWorker, 0, "", "")
		if err != nil || cur.Enum != "MODEL_TEST_HYDROGEN_MED" {
			t.Fatalf("attempt 0 = %+v err=%v, want MODEL_TEST_HYDROGEN_MED", cur, err)
		}
		want := []string{"MODEL_TEST_HYDROGEN_HIGH", "MODEL_TEST_NEON_XHIGH", "MODEL_TEST_NEON_XHIGH"}
		for i, w := range want {
			next, _, err := mgr.resolveModelWithCascade(ctx, "auto:standard", swarm.RoleWorker, i+1, cur.Enum, cur.Label)
			if err != nil || next.Enum != w {
				t.Fatalf("attempt %d from %s = %+v err=%v, want %s", i+1, cur.Enum, next, err, w)
			}
			cur = next
		}
	})

	t.Run("verifier_ceiling_holds_without_downgrading_to_original", func(t *testing.T) {
		ls := newCascadeMockLS(fullRunnerTestCatalog(60, false))
		mgr, err := NewManager(ls, t.TempDir())
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		r1, _, err := mgr.resolveModelWithCascade(ctx, "opus-medium", swarm.RoleVerifier, 1, "MODEL_TEST_OPUS_MED", "Claude Opus 5.5 (Medium)")
		if err != nil || r1.Enum != "MODEL_TEST_OPUS_HIGH" {
			t.Fatalf("retry 1 = %+v err=%v, want MODEL_TEST_OPUS_HIGH", r1, err)
		}
		r2, _, err := mgr.resolveModelWithCascade(ctx, "opus-medium", swarm.RoleVerifier, 2, r1.Enum, r1.Label)
		if err != nil || r2.Enum != "MODEL_TEST_OPUS_HIGH" {
			t.Fatalf("retry 2 at ceiling = %+v err=%v, want MODEL_TEST_OPUS_HIGH", r2, err)
		}
	})

	t.Run("ceiling_frozen_spills_laterally_same_rank_only", func(t *testing.T) {
		catalog := fullRunnerTestCatalog(60, false)
		for i := range catalog {
			if catalog[i].BucketID == "bucket-neon-wtu" {
				catalog[i].QuotaPct = 1.0
			}
		}
		ls := newCascadeMockLS(catalog)
		mgr, err := NewManager(ls, t.TempDir())
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		res, note, err := mgr.resolveModelWithCascade(ctx, "flash-lite", swarm.RoleWorker, 4, "MODEL_TEST_NEON_XHIGH", "Gemini 4 Neon (XHigh)")
		if err != nil || res.Enum != "MODEL_TEST_CARBON_XHIGH" {
			t.Fatalf("frozen ceiling lateral spillover = %+v note=%q err=%v, want MODEL_TEST_CARBON_XHIGH", res, note, err)
		}

		// Freeze every R4 bucket (including 3P below reserve) -> stay on current R4 rather than downgrading to R3/R1.
		for i := range catalog {
			if catalog[i].BucketID == "bucket-carbon" || catalog[i].BucketID == "bucket-hydrogen" {
				catalog[i].QuotaPct = 1.0
			}
			if catalog[i].BucketID == "bucket-anthropic-wtu" {
				catalog[i].QuotaPct = 30.0
			}
		}
		ls.mu.Lock()
		ls.models = catalog
		ls.mu.Unlock()
		held, _, err := mgr.resolveModelWithCascade(ctx, "flash-lite", swarm.RoleWorker, 5, "MODEL_TEST_NEON_XHIGH", "Gemini 4 Neon (XHigh)")
		if err != nil || held.Enum != "MODEL_TEST_NEON_XHIGH" {
			t.Fatalf("all R4 frozen must hold MODEL_TEST_NEON_XHIGH without downgrading, got %+v err=%v", held, err)
		}
	})

	t.Run("offline_get_models_on_retry_preserves_escalated_model", func(t *testing.T) {
		ls := newCascadeMockLS(nil)
		ls.modelsErr = errors.New("temporary disconnect")
		mgr, err := NewManager(ls, t.TempDir())
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		res, note, err := mgr.resolveModelWithCascade(ctx, "flash-lite", swarm.RoleWorker, 2, "MODEL_TEST_HYDROGEN_HIGH", "Gemini 4 Hydrogen (High)")
		if err != nil || res.Enum != "MODEL_TEST_HYDROGEN_HIGH" || note != "" {
			t.Fatalf("offline retry = %+v note=%q err=%v, want preserved MODEL_TEST_HYDROGEN_HIGH", res, note, err)
		}
	})
}
