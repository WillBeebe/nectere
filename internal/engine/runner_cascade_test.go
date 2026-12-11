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
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nectere/internal/swarm"
)

func fullRunnerTestCatalog(threePPct float64, threePDisabled bool) []lsclient.ModelInfo {
	future := time.Now().Add(8 * time.Hour).UTC().Format(time.RFC3339)
	mk := func(enum, label, bucket string, pct float64, disabled bool) lsclient.ModelInfo {
		return lsclient.ModelInfo{ModelEnum: enum, Label: label, BucketID: bucket, QuotaKnown: true, QuotaPct: pct, Disabled: disabled, ResetTime: future}
	}
	return []lsclient.ModelInfo{
		mk("MODEL_GEMINI_FLASH_LITE", "Gemini 3.5 Flash Lite", "gemini-2.5-flash-lite", 95, false),
		mk("MODEL_GEMINI_FLASH_NEXT", "Gemini Flash Next", "gemini-flash-next", 95, false),
		mk("MODEL_GEMINI_4_HYDROGEN_LOW", "Gemini 4 Hydrogen (Low)", "gemini-2.5-flash", 85, false),
		mk("MODEL_GEMINI_4_HYDROGEN_MEDIUM", "Gemini 4 Hydrogen (Medium)", "gemini-2.5-flash", 85, false),
		mk("MODEL_GEMINI_4_HYDROGEN_HIGH", "Gemini 4 Hydrogen (High)", "gemini-2.5-flash", 85, false),
		mk("MODEL_GEMINI_4_HYDROGEN_XHIGH", "Gemini 4 Hydrogen (XHigh)", "gemini-2.5-flash", 85, false),
		mk("MODEL_GEMINI_PRO_NEXT", "Gemini Pro Next", "gemini-next-v2", 60, false),
		mk("MODEL_GEMINI_PRO_ORCHESTRATOR", "Gemini Pro Orchestrator", "gemini-next-v2", 60, false),
		mk("MODEL_GEMINI_4_NEON_XHIGH", "Gemini 4 Neon (XHigh)", "gemini-google-teamfood-wtu-v2", 70, false),
		mk("MODEL_GEMINI_4_NEON_HIGH", "Gemini 4 Neon (High)", "gemini-google-teamfood-wtu-v2", 70, false),
		mk("MODEL_GEMINI_4_NEON_MEDIUM", "Gemini 4 Neon (Medium)", "gemini-google-teamfood-wtu-v2", 70, false),
		mk("MODEL_GEMINI_4_NEON_LOW", "Gemini 4 Neon (Low)", "gemini-google-teamfood-wtu-v2", 70, false),
		mk("MODEL_CLAUDE_OPUS_5_5_HIGH", "Claude Opus 5.5 (High)", "3p-wtu-daily", threePPct, threePDisabled),
		mk("MODEL_CLAUDE_OPUS_5_5_MEDIUM", "Claude Opus 5.5 (Medium)", "3p-wtu-daily", threePPct, threePDisabled),
		mk("MODEL_CLAUDE_OPUS_5_5_LOW", "Claude Opus 5.5 (Low)", "3p-wtu-daily", threePPct, threePDisabled),
		mk("MODEL_CLAUDE_FABLE_5_2_HIGH", "Claude Fable 5.2 (High)", "3p-wtu-daily", threePPct, threePDisabled),
	}
}

func setCatalogBucketPct(cat []lsclient.ModelInfo, pctByBucket map[string]float64) []lsclient.ModelInfo {
	for i := range cat {
		if pct, ok := pctByBucket[cat[i].BucketID]; ok {
			cat[i].QuotaPct = pct
		}
	}
	return cat
}

func makeTest429Error(t *testing.T) error {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":"rate limited"}`))
	}))
	defer srv.Close()
	err := lsclient.New(srv.URL, "test-csrf").SendUserCascadeMessage(context.Background(), lsclient.SendMessageParams{CascadeID: "conv-probe", Prompt: "probe"})
	engReq(t, err != nil && lsclient.IsRateLimitErr(err), "expected rate limit err, got %v", err)
	return err
}

func TestRunnerCascade_AutoTiersAndLiteSpillover(t *testing.T) {
	t.Setenv(swarm.EnvCongestionPickerPath, filepath.Join(t.TempDir(), "missing-picker.json"))
	ls := newMockLS(fullRunnerTestCatalog(60, false)...)
	mgr, _ := newTestEngineMgr(t, ls, false)
	ctx := context.Background()

	for _, tc := range []struct{ req, role, want string }{
		{"auto:trivial", swarm.RoleWorker, "MODEL_GEMINI_FLASH_LITE"}, {"auto:standard", swarm.RoleWorker, "MODEL_GEMINI_FLASH_NEXT"},
		{"auto:complex", swarm.RoleWorker, "MODEL_GEMINI_FLASH_NEXT"}, {"auto:critical", swarm.RoleWorker, "MODEL_GEMINI_PRO_NEXT"},
		{"auto", swarm.RoleWorker, "MODEL_GEMINI_PRO_NEXT"}, {"auto", swarm.RoleVerifier, "MODEL_CLAUDE_OPUS_5_5_HIGH"},
		{"flash-lite", swarm.RoleWorker, "MODEL_GEMINI_FLASH_LITE"},
	} {
		res, _, err := mgr.resolveModelWithCascade(ctx, tc.req, tc.role, 0, "", "")
		engReq(t, err == nil && res.Enum == tc.want, "resolve(%q,%q)=%+v err=%v want %s", tc.req, tc.role, res, err, tc.want)
	}

	ls.mu.Lock()
	setCatalogBucketPct(ls.models, map[string]float64{"gemini-2.5-flash-lite": 2.0})
	ls.mu.Unlock()
	for _, req := range []string{"auto:trivial", "flash-lite"} {
		res, note, err := mgr.resolveModelWithCascade(ctx, req, swarm.RoleWorker, 0, "", "")
		engReq(t, err == nil && res.Enum == "MODEL_GEMINI_FLASH_NEXT" && note != "", "exhausted lite(%q)=%+v note=%q err=%v", req, res, note, err)
	}
}

func TestRunnerCascade_3PExhaustedCascadesDAGNodeAndCoordinatorToGoogle(t *testing.T) {
	t.Setenv(swarm.EnvCongestionPickerPath, filepath.Join(t.TempDir(), "missing-picker.json"))
	ls := newMockLS(fullRunnerTestCatalog(1.5, false)...)
	mgr, _ := newTestEngineMgr(t, ls, false)
	final := runTestYAML(t, mgr, `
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
`, nil)
	engReq(t, final.Status == RunStatusCompleted, "status=%s err=%s", final.Status, final.Error)
	engReq(t, final.Pipeline.Coordinator.Model != "MODEL_CLAUDE_OPUS_5_5_HIGH" && final.Pipeline.Coordinator.Model != "Claude Opus 5.5 (High)", "coord=%q", final.Pipeline.Coordinator.Model)
	n := final.Nodes["rev_node"]
	engReq(t, n.ModelEnum != "" && n.ModelEnum != "MODEL_CLAUDE_OPUS_5_5_HIGH" && strings.Contains(strings.ToLower(n.ModelLabel), "gemini") && strings.Contains(strings.ToLower(n.ModelWarning), "3p"), "n=%+v", n)

	plan := &schema.ValidatedPlan{Pipeline: final.Pipeline}
	plan.Pipeline.Coordinator.Model = "Claude Opus 5.5 (High)"
	verdict, err := mgr.judgeFallbackGoalGate(context.Background(), final.RunID, plan, plan.Pipeline.Nodes[0], n.ConversationID, nil, "goal", "acc", "out", "reason", 2, nil)
	ls.mu.Lock()
	defer ls.mu.Unlock()
	engReq(t, err == nil && verdict.Verdict == "ACCEPT" && len(ls.sentMessages) > 0 && ls.sentMessages[len(ls.sentMessages)-1].PlanModel != "MODEL_CLAUDE_OPUS_5_5_HIGH", "verdict=%+v err=%v", verdict, err)
}

func TestRunnerCascade_RetryVerticalEscalationSkipsFrozenRung(t *testing.T) {
	t.Setenv(swarm.EnvCongestionPickerPath, filepath.Join(t.TempDir(), "missing-picker.json"))
	ls := newMockLS(setCatalogBucketPct(fullRunnerTestCatalog(60, false), map[string]float64{"gemini-flash-next": 1.0, "gemini-2.5-flash": 1.0})...)
	ls.failFirstAttempt = true
	mgr, _ := newTestEngineMgr(t, ls, true)
	final := runTestYAML(t, mgr, "version: 1\nname: retry-vertical-skip-frozen\ncoordinator:\n  enabled: false\nnodes:\n  - id: step1\n    agent: nexum-worker\n    model: flash-lite\n    max_retries: 1\n    skip_goal_gate: true\n    prompt: \"Retry escalation test\"\n", nil)

	n := final.Nodes["step1"]
	engReq(t, final.Status == RunStatusCompleted && n.Attempts == 2 && n.ModelEnum == "MODEL_GEMINI_4_NEON_LOW" && n.ModelWarning != "", "status=%s n=%+v", final.Status, n)
	var sawEsc bool
	for _, ev := range final.Events {
		sawEsc = sawEsc || (ev.NodeID == "step1" && ev.Kind == "model_escalated")
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	engReq(t, sawEsc && len(ls.sentMessages) == 2 && ls.sentMessages[0].PlanModel == "MODEL_GEMINI_FLASH_LITE" && ls.sentMessages[1].PlanModel == "MODEL_GEMINI_4_NEON_LOW", "sawEsc=%v msgs=%+v", sawEsc, ls.sentMessages)
}

func TestRunnerCascade_NonExhaustedExplicitPinUnchanged(t *testing.T) {
	t.Setenv(swarm.EnvCongestionPickerPath, filepath.Join(t.TempDir(), "missing-picker.json"))
	mgr, _ := newTestEngineMgr(t, newMockLS(fullRunnerTestCatalog(60, false)...), false)
	for req, want := range map[string]string{"Claude Opus 5.5 (High)": "MODEL_CLAUDE_OPUS_5_5_HIGH", "Gemini 4 Neon (XHigh)": "MODEL_GEMINI_4_NEON_XHIGH"} {
		res, note, err := mgr.resolveModelWithCascade(context.Background(), req, swarm.RoleWorker, 0, "", "")
		engReq(t, err == nil && res.Enum == want && note == "", "%q => %+v note=%q err=%v", req, res, note, err)
	}
}

func TestRunnerCascade_OfflineGetModelsErrorFallsBackToResolveModel(t *testing.T) {
	ls := newMockLS()
	ls.modelsErr = errors.New("language server offline")
	mgr, _ := newTestEngineMgr(t, ls, false)
	for i, tc := range []struct{ req, wantEnum, wantQuery string }{
		{"Gemini 4 Neon (XHigh)", "MODEL_GEMINI_4_NEON_XHIGH", "Gemini 4 Neon (XHigh)"},
		{"", "MODEL_GEMINI_FLASH_NEXT", "flash-next"},
	} {
		res, note, err := mgr.resolveModelWithCascade(context.Background(), tc.req, swarm.RoleWorker, 0, "", "")
		ls.mu.Lock()
		calls := append([]string(nil), ls.resolveCalls...)
		ls.mu.Unlock()
		engReq(t, err == nil && res.Enum == tc.wantEnum && note == "" && len(calls) == i+1 && calls[i] == tc.wantQuery, "tc=%+v res=%+v calls=%v err=%v", tc, res, calls, err)
	}
}

func TestRunnerCascade_429RecordsBucketAndTriggersSpillover(t *testing.T) {
	t.Setenv(swarm.EnvCongestionPickerPath, filepath.Join(t.TempDir(), "missing-picker.json"))
	ls := newMockLS(fullRunnerTestCatalog(60, false)...)
	ls.force429OnSend = makeTest429Error(t)
	mgr, sm := newTestEngineMgr(t, ls, true)
	final := runTestYAML(t, mgr, "version: 1\nname: record-429-bucket\ncoordinator:\n  enabled: false\nnodes:\n  - id: n1\n    agent: nexum-worker\n    model: auto:standard\n    max_retries: 1\n    skip_goal_gate: true\n    prompt: \"Trigger 429 on attempt 0\"\n", nil)
	engReq(t, final.Status == RunStatusCompleted && sm.BucketController().Recent429Count("gemini-flash-next") == 1, "status=%s count=%d", final.Status, sm.BucketController().Recent429Count("gemini-flash-next"))
}

func TestRunnerCascade_SwarmManagerNilCongestionDegradedSkipped(t *testing.T) {
	dir := t.TempDir()
	pickerPath := filepath.Join(dir, "picker.json")
	payload := fmt.Sprintf(`{"generated_at":%d,"pools":{"Gemini 4 Hydrogen (High)":{"name":"Gemini 4 Hydrogen (High)","enum_short":"M483","bucket":"degraded","reroll_mode":"fast"}}}`, time.Now().UTC().Unix())
	engReq(t, os.WriteFile(pickerPath, []byte(payload), 0o600) == nil, "write picker")
	t.Setenv(swarm.EnvCongestionPickerPath, pickerPath)
	mgr, err := NewManager(newMockLS(fullRunnerTestCatalog(60, false)...), dir)
	engReq(t, err == nil, "NewManager: %v", err)
	res, _, err := mgr.resolveModelWithCascade(context.Background(), "hydrogen-medium", swarm.RoleWorker, 1, "MODEL_GEMINI_4_HYDROGEN_MEDIUM", "Gemini 4 Hydrogen (Medium)")
	engReq(t, err == nil && res.Enum == "MODEL_GEMINI_4_NEON_HIGH", "got %+v err=%v", res, err)
}

func TestRunnerCascade_FlashTrustPeerSpread_ProOrchestratorOffload_And_ElectronAutoPromo(t *testing.T) {
	t.Setenv(swarm.EnvCongestionPickerPath, filepath.Join(t.TempDir(), "missing-picker.json"))
	future := time.Now().Add(8 * time.Hour).UTC().Format(time.RFC3339)
	catElec := append(fullRunnerTestCatalog(60, false), lsclient.ModelInfo{ModelEnum: "MODEL_PLACEHOLDER_E400", Label: "Gemini Electron Flash Lite", BucketID: "gemini-4-electron-lite", QuotaKnown: true, QuotaPct: 98, ResetTime: future})
	mgrElec, _ := newTestEngineMgr(t, newMockLS(catElec...), false)
	for _, req := range []string{"auto:trivial", "flash-lite"} {
		res, _, err := mgrElec.resolveModelWithCascade(context.Background(), req, swarm.RoleWorker, 0, "", "")
		engReq(t, err == nil && res.Enum == "MODEL_PLACEHOLDER_E400", "req=%q got %+v err=%v", req, res, err)
	}

	mgrOrch, _ := newTestEngineMgr(t, newMockLS(setCatalogBucketPct(fullRunnerTestCatalog(60, false), map[string]float64{"gemini-next-v2": 8.0})...), false)
	resCrit, noteCrit, err := mgrOrch.resolveModelWithCascade(context.Background(), "auto:critical", swarm.RoleWorker, 0, "", "")
	engReq(t, err == nil && (resCrit.Enum == "MODEL_GEMINI_4_HYDROGEN_XHIGH" || resCrit.Enum == "MODEL_GEMINI_FLASH_NEXT"), "crit=%+v note=%q err=%v", resCrit, noteCrit, err)

	mgrWTU, _ := newTestEngineMgr(t, newMockLS(setCatalogBucketPct(fullRunnerTestCatalog(60, false), map[string]float64{"gemini-google-teamfood-wtu-v2": 35.0, "gemini-2.5-flash": 55.0, "gemini-flash-next": 96.0})...), false)
	resWTU, _, err := mgrWTU.resolveModelWithCascade(context.Background(), "auto", swarm.RoleWorker, 0, "", "")
	engReq(t, err == nil && (resWTU.Enum == "MODEL_GEMINI_PRO_NEXT" || resWTU.Enum == "MODEL_GEMINI_FLASH_NEXT" || resWTU.Enum == "MODEL_GEMINI_4_HYDROGEN_XHIGH"), "wtu=%+v err=%v", resWTU, err)
}
