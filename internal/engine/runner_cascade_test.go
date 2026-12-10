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
		{ModelEnum: "MODEL_GEMINI_FLASH_LITE", Label: "Gemini 3.5 Flash Lite", BucketID: "gemini-2.5-flash-lite", QuotaKnown: true, QuotaPct: 95, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_FLASH_NEXT", Label: "Gemini Flash Next", BucketID: "gemini-flash-next", QuotaKnown: true, QuotaPct: 95, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_HYDROGEN_LOW", Label: "Gemini 4 Hydrogen (Low)", BucketID: "gemini-2.5-flash", QuotaKnown: true, QuotaPct: 85, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_HYDROGEN_MEDIUM", Label: "Gemini 4 Hydrogen (Medium)", BucketID: "gemini-2.5-flash", QuotaKnown: true, QuotaPct: 85, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_HYDROGEN_HIGH", Label: "Gemini 4 Hydrogen (High)", BucketID: "gemini-2.5-flash", QuotaKnown: true, QuotaPct: 85, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_HYDROGEN_XHIGH", Label: "Gemini 4 Hydrogen (XHigh)", BucketID: "gemini-2.5-flash", QuotaKnown: true, QuotaPct: 85, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_NEON_XHIGH", Label: "Gemini 4 Neon (XHigh)", BucketID: "gemini-wtu-v2", QuotaKnown: true, QuotaPct: 70, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_NEON_HIGH", Label: "Gemini 4 Neon (High)", BucketID: "gemini-wtu-v2", QuotaKnown: true, QuotaPct: 70, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_NEON_MEDIUM", Label: "Gemini 4 Neon (Medium)", BucketID: "gemini-wtu-v2", QuotaKnown: true, QuotaPct: 70, ResetTime: future},
		{ModelEnum: "MODEL_GEMINI_4_NEON_LOW", Label: "Gemini 4 Neon (Low)", BucketID: "gemini-wtu-v2", QuotaKnown: true, QuotaPct: 70, ResetTime: future},
		{ModelEnum: "MODEL_CLAUDE_OPUS_5_5_HIGH", Label: "Claude Opus 5.5 (High)", BucketID: "anthropic-wtu", QuotaKnown: true, QuotaPct: threePPct, Disabled: threePDisabled, ResetTime: future},
		{ModelEnum: "MODEL_CLAUDE_OPUS_5_5_MEDIUM", Label: "Claude Opus 5.5 (Medium)", BucketID: "anthropic-wtu", QuotaKnown: true, QuotaPct: threePPct, Disabled: threePDisabled, ResetTime: future},
		{ModelEnum: "MODEL_CLAUDE_OPUS_5_5_LOW", Label: "Claude Opus 5.5 (Low)", BucketID: "anthropic-wtu", QuotaKnown: true, QuotaPct: threePPct, Disabled: threePDisabled, ResetTime: future},
		{ModelEnum: "MODEL_CLAUDE_SONNET_5_5_HIGH", Label: "Claude Sonnet 5.5 (High)", BucketID: "anthropic-wtu", QuotaKnown: true, QuotaPct: threePPct, Disabled: threePDisabled, ResetTime: future},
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
	if cEnum, cLabel, _, _, ok := swarm.CanonicalModelSpec(q); ok && cEnum != "" {
		return lsclient.ResolvedModel{Enum: cEnum, Label: cLabel}, nil
	}
	low := strings.ToLower(q)
	switch {
	case strings.Contains(low, "neon"):
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_4_NEON_XHIGH", Label: "Gemini 4 Neon (XHigh)"}, nil
	case strings.Contains(low, "opus"):
		return lsclient.ResolvedModel{Enum: "MODEL_CLAUDE_OPUS_5_5_HIGH", Label: "Claude Opus 5.5 (High)"}, nil
	case strings.Contains(low, "lite"):
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_FLASH_LITE", Label: "Gemini 3.5 Flash Lite"}, nil
	case strings.Contains(low, "flash"):
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_FLASH_NEXT", Label: "Gemini Flash Next"}, nil
	default:
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_4_HYDROGEN_HIGH", Label: "Gemini 4 Hydrogen (High)"}, nil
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
	if m.failFirstAttempt {
		m.attemptCount["total"]++
		if m.attemptCount["total"] == 1 {
			m.mu.Unlock()
			return errors.New("simulated transient failure on attempt 0")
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
		{"auto:trivial", swarm.RoleWorker, "MODEL_GEMINI_FLASH_LITE"},
		{"auto:standard", swarm.RoleWorker, "MODEL_GEMINI_FLASH_NEXT"},
		{"auto:complex", swarm.RoleWorker, "MODEL_GEMINI_4_HYDROGEN_HIGH"},
		{"auto:critical", swarm.RoleWorker, "MODEL_GEMINI_4_NEON_XHIGH"},
		{"auto", swarm.RoleWorker, "MODEL_GEMINI_4_NEON_XHIGH"},
		{"auto", swarm.RoleVerifier, "MODEL_CLAUDE_OPUS_5_5_HIGH"},
		{"flash-lite", swarm.RoleWorker, "MODEL_GEMINI_FLASH_LITE"},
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

	// Exhaust Flash Lite (<=5%) -> auto:trivial and flash-lite spill over to flash-next (flash-next).
	for i := range catalog {
		if catalog[i].ModelEnum == "MODEL_GEMINI_FLASH_LITE" {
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
		if res.Enum != "MODEL_GEMINI_FLASH_NEXT" {
			t.Fatalf("expected %q to spill over to flash-next (flash-next), got %s (%s)", req, res.Enum, res.Label)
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

	// Coordinator model in persisted plan must cascade away from opus-high to equivalent-rank Google (neon-xhigh/hydrogen-xhigh/neon-xhigh).
	if final.Pipeline.Coordinator.Model == "MODEL_CLAUDE_OPUS_5_5_HIGH" || final.Pipeline.Coordinator.Model == "Claude Opus 5.5 (High)" {
		t.Fatalf("expected coordinator model to cascade from exhausted 3P, got %q", final.Pipeline.Coordinator.Model)
	}
	n := final.Nodes["rev_node"]
	if n.ModelEnum == "" || n.ModelEnum == "MODEL_CLAUDE_OPUS_5_5_HIGH" {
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
	if lastSent.PlanModel == "MODEL_CLAUDE_OPUS_5_5_HIGH" {
		t.Fatalf("expected judgeFallbackGoalGate to cascade coordinator away from exhausted 3P, used %s", lastSent.PlanModel)
	}
}

func TestRunnerCascade_RetryVerticalEscalationSkipsFrozenRung(t *testing.T) {
	t.Setenv(swarm.EnvCongestionPickerPath, filepath.Join(t.TempDir(), "missing-picker.json"))
	// Freeze gemini-flash-next (flash-next) and gemini-2.5-flash (hydrogen-medium/hydrogen-high/hydrogen-xhigh) at 1.0% while Neon (neon-low/neon-high/neon-xhigh) is healthy at 70%
	// and Flash Lite (flash-lite) is healthy at 95%.
	catalog := fullRunnerTestCatalog(60, false)
	for i := range catalog {
		if catalog[i].BucketID == "gemini-flash-next" || catalog[i].BucketID == "gemini-2.5-flash" {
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
	// Attempt 0 used flash-lite (flash-lite). Attempt 1 must escalate vertically skipping frozen flash-next (gemini-flash-next at 1%)
	// and hydrogen-medium (gemini-2.5-flash at 1%), landing on healthy Rank 2 Neon Low (neon-low).
	if n.ModelEnum != "MODEL_GEMINI_4_NEON_LOW" {
		t.Fatalf("expected retry escalation skipping frozen flash-next/hydrogen-medium to neon-low (neon-low), got %s (%s)", n.ModelEnum, n.ModelLabel)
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
	if ls.sentMessages[0].PlanModel != "MODEL_GEMINI_FLASH_LITE" || ls.sentMessages[1].PlanModel != "MODEL_GEMINI_4_NEON_LOW" {
		t.Fatalf("expected attempt 0 flash-lite -> attempt 1 neon-low, got %q -> %q", ls.sentMessages[0].PlanModel, ls.sentMessages[1].PlanModel)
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
	if resAnth.Enum != "MODEL_CLAUDE_OPUS_5_5_HIGH" || noteAnth != "" {
		t.Fatalf("expected unchanged opus-high with empty cascade note, got %+v note=%q", resAnth, noteAnth)
	}

	resNeon, noteNeon, err := mgr.resolveModelWithCascade(ctx, "Gemini 4 Neon (XHigh)", swarm.RoleWorker, 0, "", "")
	if err != nil {
		t.Fatalf("resolveModelWithCascade neon: %v", err)
	}
	if resNeon.Enum != "MODEL_GEMINI_4_NEON_XHIGH" || noteNeon != "" {
		t.Fatalf("expected unchanged neon-xhigh with empty cascade note, got %+v note=%q", resNeon, noteNeon)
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
	if res.Enum != "MODEL_GEMINI_4_NEON_XHIGH" || note != "" {
		t.Fatalf("unexpected offline fallback result: %+v note=%q", res, note)
	}
	ls.mu.Lock()
	calls := append([]string(nil), ls.resolveCalls...)
	ls.mu.Unlock()
	if len(calls) != 1 || calls[0] != "Gemini 4 Neon (XHigh)" {
		t.Fatalf("expected direct ResolveModel fallback call, got %v", calls)
	}

	resAuto, noteAuto, err := mgr.resolveModelWithCascade(context.Background(), "", swarm.RoleWorker, 0, "", "")
	if err != nil {
		t.Fatalf("offline auto worker fallback failed: %v", err)
	}
	if resAuto.Enum != "MODEL_GEMINI_FLASH_NEXT" || noteAuto != "" {
		t.Fatalf("expected offline auto worker fallback to flash-next (flash-next), got %+v note=%q", resAuto, noteAuto)
	}
	ls.mu.Lock()
	callsAfter := append([]string(nil), ls.resolveCalls...)
	ls.mu.Unlock()
	if len(callsAfter) != 2 || callsAfter[1] != "flash-next" {
		t.Fatalf("expected offline auto worker ResolveModel fallback query \"flash-next\", got %v", callsAfter)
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
	if cnt := sm.BucketController().Recent429Count("gemini-flash-next"); cnt != 1 {
		t.Fatalf("expected Recent429Count(gemini-flash-next) == 1, got %d", cnt)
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
				"enum_short": "hydrogen-high",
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

	// Escalating from Rank 2 hydrogen-medium (hydrogen-medium) while hydrogen-high (hydrogen-high) is congested
	// should skip hydrogen-high and pick healthy Rank 3 Neon High (neon-high).
	res, _, err := mgr.resolveModelWithCascade(context.Background(), "hydrogen-medium", swarm.RoleWorker, 1, "MODEL_GEMINI_4_HYDROGEN_MEDIUM", "Gemini 4 Hydrogen (Medium)")
	if err != nil {
		t.Fatalf("resolveModelWithCascade retry: %v", err)
	}
	if res.Enum != "MODEL_GEMINI_4_NEON_HIGH" {
		t.Fatalf("expected retry escalation skipping congested hydrogen-high to neon-high, got %s (%s)", res.Enum, res.Label)
	}
}

func TestRunnerCascade_FlashTrustPeerSpread_CriticalOffloadOffload_And_NextGenLiteAutoPromo(t *testing.T) {
	t.Setenv(swarm.EnvCongestionPickerPath, filepath.Join(t.TempDir(), "missing-picker.json"))
	future := time.Now().Add(8 * time.Hour).UTC().Format(time.RFC3339)

	// 1. Next-gen lite auto-promotion: when a live Gemini 4 Flash Lite model is present,
	//    auto:trivial and flash-lite promote automatically over earlier Flash Lite.
	catNextLite := append(fullRunnerTestCatalog(60, false), lsclient.ModelInfo{
		ModelEnum: "MODEL_GEMINI_4_FLASH_LITE", Label: "Gemini 4 Flash Lite", BucketID: "gemini-4-flash-lite", QuotaKnown: true, QuotaPct: 98, ResetTime: future,
	})
	lsNextLite := newCascadeMockLS(catNextLite)
	mgrNextLite, err := NewManager(lsNextLite, t.TempDir())
	if err != nil {
		t.Fatalf("NewManager next-lite: %v", err)
	}
	for _, req := range []string{"auto:trivial", "flash-lite"} {
		res, _, err := mgrNextLite.resolveModelWithCascade(context.Background(), req, swarm.RoleWorker, 0, "", "")
		if err != nil {
			t.Fatalf("resolveModelWithCascade(%q) next-lite: %v", req, err)
		}
		if res.Enum != "MODEL_GEMINI_4_FLASH_LITE" {
			t.Fatalf("expected %q to auto-promote to Gemini 4 Flash Lite MODEL_GEMINI_4_FLASH_LITE, got %s (%s)", req, res.Enum, res.Label)
		}
	}

	// 2. Critical Flash Trust offload: when critical bucket <= 50% (above hard floor)
	//    and Flash Trust (hydrogen-xhigh / flash-next) is healthy, auto:critical offloads cleanly.
	catOrch := fullRunnerTestCatalog(60, false)
	for i := range catOrch {
		if catOrch[i].BucketID == "gemini-wtu-v2" {
			catOrch[i].QuotaPct = 40.0
		}
	}
	mgrOrch, err := NewManager(newCascadeMockLS(catOrch), t.TempDir())
	if err != nil {
		t.Fatalf("NewManager orchestrator: %v", err)
	}
	resCrit, noteCrit, err := mgrOrch.resolveModelWithCascade(context.Background(), "auto:critical", swarm.RoleWorker, 0, "", "")
	if err != nil {
		t.Fatalf("resolveModelWithCascade(auto:critical) offload: %v", err)
	}
	if resCrit.Enum != "MODEL_GEMINI_4_HYDROGEN_XHIGH" && resCrit.Enum != "MODEL_GEMINI_FLASH_NEXT" {
		t.Fatalf("expected critical <=50%% neon-xhigh to offload to 40k Flash Trust (hydrogen-xhigh/flash-next), got %s (%s) note=%q", resCrit.Enum, resCrit.Label, noteCrit)
	}

	// 3. WTU soft-offload + 40k Flash Trust peer spread: when Neon <= 45% and
	//    gemini-flash-next (flash-next) has stronger headroom than gemini-2.5-flash (hydrogen-xhigh),
	//    auto offloads off WTU into Flash Trust cleanly.
	catWTU := fullRunnerTestCatalog(60, false)
	for i := range catWTU {
		if catWTU[i].BucketID == "gemini-wtu-v2" {
			catWTU[i].QuotaPct = 35.0
		}
		if catWTU[i].BucketID == "gemini-2.5-flash" {
			catWTU[i].QuotaPct = 55.0
		}
		if catWTU[i].BucketID == "gemini-flash-next" {
			catWTU[i].QuotaPct = 96.0
		}
	}
	mgrWTU, err := NewManager(newCascadeMockLS(catWTU), t.TempDir())
	if err != nil {
		t.Fatalf("NewManager wtu offload: %v", err)
	}
	resWTU, _, err := mgrWTU.resolveModelWithCascade(context.Background(), "auto", swarm.RoleWorker, 0, "", "")
	if err != nil {
		t.Fatalf("resolveModelWithCascade(auto) wtu offload: %v", err)
	}
	if resWTU.Enum != "MODEL_GEMINI_4_HYDROGEN_XHIGH" && resWTU.Enum != "MODEL_GEMINI_FLASH_NEXT" {
		t.Fatalf("expected WTU <=45%% auto offload onto Flash Trust (hydrogen-xhigh or flash-next), got %s (%s)", resWTU.Enum, resWTU.Label)
	}
}
