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

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func resolveCanonicalTestModel(alias string, pct float64, disabled bool, future string) lsclient.ModelInfo {
	enum, label, _, _, ok := swarm.CanonicalModelSpec(alias)
	if !ok {
		return lsclient.ModelInfo{}
	}
	meta := swarm.ResolveVirtualBuckets([]lsclient.ModelInfo{{ModelEnum: enum, Label: label}})[enum]
	return lsclient.ModelInfo{
		ModelEnum:  enum,
		Label:      label,
		BucketID:   meta.BucketID,
		QuotaKnown: true,
		QuotaPct:   pct,
		Disabled:   disabled,
		ResetTime:  future,
	}
}

func fullRunnerTestCatalog(threePPct float64, threePDisabled bool) []lsclient.ModelInfo {
	future := time.Now().Add(8 * time.Hour).UTC().Format(time.RFC3339)
	aliases := []struct {
		alias    string
		pct      float64
		disabled bool
	}{
		{"flash-lite", 95, false},
		{"flash-next", 95, false},
		{swarm.ModelForCostTier(swarm.CostTierComplex), 85, false},
		{"pro-next", 60, false},
		{"opus-high", threePPct, threePDisabled},
		{"opus-medium", threePPct, threePDisabled},
		{"opus-low", threePPct, threePDisabled},
	}
	seen := make(map[string]bool, len(aliases))
	out := make([]lsclient.ModelInfo, 0, len(aliases))
	for _, a := range aliases {
		if strings.TrimSpace(a.alias) == "" {
			continue
		}
		m := resolveCanonicalTestModel(a.alias, a.pct, a.disabled, future)
		if m.ModelEnum == "" || seen[m.ModelEnum] {
			continue
		}
		seen[m.ModelEnum] = true
		out = append(out, m)
	}
	return out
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
	future := time.Now().Add(8 * time.Hour).UTC().Format(time.RFC3339)
	lite := resolveCanonicalTestModel("flash-lite", 95, false, future)
	flash := resolveCanonicalTestModel("flash-next", 95, false, future)
	complexM := resolveCanonicalTestModel(swarm.ModelForCostTier(swarm.CostTierComplex), 85, false, future)
	proMax := resolveCanonicalTestModel("pro-next", 60, false, future)
	opusMedium := resolveCanonicalTestModel("opus-medium", 60, false, future)
	opusHigh := resolveCanonicalTestModel("opus-high", 60, false, future)

	ls := newMockLS(fullRunnerTestCatalog(60, false)...)
	mgr, _ := newTestEngineMgr(t, ls, false)
	ctx := context.Background()

	for _, tc := range []struct {
		req, role string
		wantAny   []string
	}{
		{"auto:trivial", swarm.RoleWorker, []string{lite.ModelEnum}},
		{"auto:standard", swarm.RoleWorker, []string{flash.ModelEnum}},
		{"auto:complex", swarm.RoleWorker, []string{flash.ModelEnum, complexM.ModelEnum}},
		{"auto:critical", swarm.RoleWorker, []string{proMax.ModelEnum}},
		{"auto", swarm.RoleWorker, []string{proMax.ModelEnum, complexM.ModelEnum}},
		{"auto", swarm.RoleVerifier, []string{opusMedium.ModelEnum, opusHigh.ModelEnum}},
		{"flash-lite", swarm.RoleWorker, []string{lite.ModelEnum}},
	} {
		res, _, err := mgr.resolveModelWithCascade(ctx, tc.req, tc.role, 0, "", "")
		matched := false
		for _, w := range tc.wantAny {
			if w != "" && res.Enum == w {
				matched = true
				break
			}
		}
		engReq(t, err == nil && matched, "resolve(%q,%q)=%+v err=%v want one of %v", tc.req, tc.role, res, err, tc.wantAny)
	}

	ls.mu.Lock()
	setCatalogBucketPct(ls.models, map[string]float64{lite.BucketID: 0.0})
	ls.mu.Unlock()
	for _, req := range []string{"auto:trivial", "flash-lite"} {
		res, note, err := mgr.resolveModelWithCascade(ctx, req, swarm.RoleWorker, 0, "", "")
		engReq(t, err == nil && res.Enum == flash.ModelEnum && note != "", "exhausted lite(%q)=%+v note=%q err=%v", req, res, note, err)
	}
}

func TestRunnerCascade_3PExhaustedCascadesDAGNodeAndCoordinatorToGoogle(t *testing.T) {
	t.Setenv(swarm.EnvCongestionPickerPath, filepath.Join(t.TempDir(), "missing-picker.json"))
	future := time.Now().Add(8 * time.Hour).UTC().Format(time.RFC3339)
	opusHigh := resolveCanonicalTestModel("opus-high", 1.5, false, future)

	ls := newMockLS(fullRunnerTestCatalog(1.5, false)...)
	mgr, _ := newTestEngineMgr(t, ls, false)
	final := runTestYAML(t, mgr, `
version: 1
name: exhausted-3p-dag
coordinator:
  model: opus-high
nodes:
  - id: rev_node
    agent: nexum-verifier
    model: opus-high
    skip_goal_gate: true
    prompt: "Verify deliverables"
`, nil)
	engReq(t, final.Status == RunStatusCompleted, "status=%s err=%s", final.Status, final.Error)
	engReq(t, final.Pipeline.Coordinator.Model != opusHigh.ModelEnum && final.Pipeline.Coordinator.Model != "opus-high", "coord=%q", final.Pipeline.Coordinator.Model)
	n := final.Nodes["rev_node"]
	engReq(t, n.ModelEnum != "" && n.ModelEnum != opusHigh.ModelEnum && strings.Contains(strings.ToLower(n.ModelLabel), "gemini") && strings.Contains(strings.ToLower(n.ModelWarning), "3p"), "n=%+v", n)

	plan := &schema.ValidatedPlan{Pipeline: final.Pipeline}
	plan.Pipeline.Coordinator.Model = "opus-high"
	verdict, err := mgr.judgeFallbackGoalGate(context.Background(), final.RunID, plan, plan.Pipeline.Nodes[0], n.ConversationID, nil, "goal", "acc", "out", "reason", 2, nil)
	ls.mu.Lock()
	defer ls.mu.Unlock()
	engReq(t, err == nil && verdict.Verdict == "ACCEPT" && len(ls.sentMessages) > 0 && ls.sentMessages[len(ls.sentMessages)-1].PlanModel != opusHigh.ModelEnum, "verdict=%+v err=%v", verdict, err)
}

func TestRunnerCascade_RetryVerticalEscalationSkipsFrozenRung(t *testing.T) {
	t.Setenv(swarm.EnvCongestionPickerPath, filepath.Join(t.TempDir(), "missing-picker.json"))
	future := time.Now().Add(8 * time.Hour).UTC().Format(time.RFC3339)
	lite := resolveCanonicalTestModel("flash-lite", 95, false, future)
	flash := resolveCanonicalTestModel("flash-next", 95, false, future)
	complexM := resolveCanonicalTestModel(swarm.ModelForCostTier(swarm.CostTierComplex), 85, false, future)
	proMax := resolveCanonicalTestModel("pro-next", 60, false, future)

	frozen := map[string]float64{flash.BucketID: 0.0}
	if complexM.BucketID != "" && complexM.BucketID != proMax.BucketID {
		frozen[complexM.BucketID] = 0.0
	}
	ls := newMockLS(setCatalogBucketPct(fullRunnerTestCatalog(30, false), frozen)...)
	ls.failFirstAttempt = true
	mgr, _ := newTestEngineMgr(t, ls, true)
	final := runTestYAML(t, mgr, "version: 1\nname: retry-vertical-skip-frozen\ncoordinator:\n  enabled: false\nnodes:\n  - id: step1\n    agent: nexum-worker\n    model: flash-lite\n    max_retries: 1\n    skip_goal_gate: true\n    prompt: \"Retry escalation test\"\n", nil)

	n := final.Nodes["step1"]
	engReq(t, final.Status == RunStatusCompleted && n.Attempts == 2 && n.ModelEnum != "" && n.ModelEnum != lite.ModelEnum && n.ModelEnum != flash.ModelEnum && n.ModelWarning != "", "status=%s n=%+v", final.Status, n)
	var sawEsc bool
	for _, ev := range final.Events {
		sawEsc = sawEsc || (ev.NodeID == "step1" && ev.Kind == "model_escalated")
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	engReq(t, sawEsc && len(ls.sentMessages) == 2 && ls.sentMessages[0].PlanModel == lite.ModelEnum && ls.sentMessages[1].PlanModel == n.ModelEnum, "sawEsc=%v msgs=%+v", sawEsc, ls.sentMessages)
}

func TestRunnerCascade_NonExhaustedExplicitPinUnchanged(t *testing.T) {
	t.Setenv(swarm.EnvCongestionPickerPath, filepath.Join(t.TempDir(), "missing-picker.json"))
	future := time.Now().Add(8 * time.Hour).UTC().Format(time.RFC3339)
	opusHigh := resolveCanonicalTestModel("opus-high", 60, false, future)
	proMax := resolveCanonicalTestModel("pro-next", 60, false, future)

	mgr, _ := newTestEngineMgr(t, newMockLS(fullRunnerTestCatalog(60, false)...), false)
	for req, want := range map[string]string{"opus-high": opusHigh.ModelEnum, "pro-next": proMax.ModelEnum} {
		res, note, err := mgr.resolveModelWithCascade(context.Background(), req, swarm.RoleWorker, 0, "", "")
		engReq(t, err == nil && res.Enum == want && note == "", "%q => %+v note=%q err=%v", req, res, note, err)
	}
}

func TestRunnerCascade_OfflineGetModelsErrorFallsBackToResolveModel(t *testing.T) {
	future := time.Now().Add(8 * time.Hour).UTC().Format(time.RFC3339)
	proMax := resolveCanonicalTestModel("pro-next", 60, false, future)

	ls := newMockLS()
	ls.modelsErr = errors.New("language server offline")
	mgr, _ := newTestEngineMgr(t, ls, false)
	for i, tc := range []struct{ req, wantEnum, wantQuery string }{
		{"pro-next", proMax.ModelEnum, "pro-next"},
		{"", "", "flash"},
	} {
		res, note, err := mgr.resolveModelWithCascade(context.Background(), tc.req, swarm.RoleWorker, 0, "", "")
		ls.mu.Lock()
		calls := append([]string(nil), ls.resolveCalls...)
		ls.mu.Unlock()
		enumOK := res.Enum != "" && (tc.wantEnum == "" || res.Enum == tc.wantEnum)
		engReq(t, err == nil && enumOK && note == "" && len(calls) == i+1 && calls[i] == tc.wantQuery, "tc=%+v res=%+v calls=%v err=%v", tc, res, calls, err)
	}
}

func TestRunnerCascade_429RecordsBucketAndTriggersSpillover(t *testing.T) {
	t.Setenv(swarm.EnvCongestionPickerPath, filepath.Join(t.TempDir(), "missing-picker.json"))
	future := time.Now().Add(8 * time.Hour).UTC().Format(time.RFC3339)
	flash := resolveCanonicalTestModel("flash-next", 95, false, future)

	ls := newMockLS(fullRunnerTestCatalog(60, false)...)
	ls.force429OnSend = makeTest429Error(t)
	mgr, sm := newTestEngineMgr(t, ls, true)
	final := runTestYAML(t, mgr, "version: 1\nname: record-429-bucket\ncoordinator:\n  enabled: false\nnodes:\n  - id: n1\n    agent: nexum-worker\n    model: auto:standard\n    max_retries: 1\n    skip_goal_gate: true\n    prompt: \"Trigger 429 on attempt 0\"\n", nil)
	engReq(t, final.Status == RunStatusCompleted && sm.BucketController().Recent429Count(flash.BucketID) == 1, "status=%s count=%d bucket=%s", final.Status, sm.BucketController().Recent429Count(flash.BucketID), flash.BucketID)
}

func TestRunnerCascade_SwarmManagerNilCongestionDegradedSkipped(t *testing.T) {
	dir := t.TempDir()
	pickerPath := filepath.Join(dir, "picker.json")
	future := time.Now().Add(8 * time.Hour).UTC().Format(time.RFC3339)
	lite := resolveCanonicalTestModel("flash-lite", 95, false, future)
	flash := resolveCanonicalTestModel("flash-next", 95, false, future)

	enumShort := flash.ModelEnum
	if idx := strings.LastIndex(enumShort, "_"); idx >= 0 && idx+1 < len(enumShort) {
		enumShort = enumShort[idx+1:]
	}
	payload := fmt.Sprintf(`{"generated_at":%d,"pools":{%q:{"name":%q,"enum_short":%q,"bucket":"degraded","reroll_mode":"fast"}}}`, time.Now().UTC().Unix(), flash.Label, flash.Label, enumShort)
	engReq(t, os.WriteFile(pickerPath, []byte(payload), 0o600) == nil, "write picker")
	t.Setenv(swarm.EnvCongestionPickerPath, pickerPath)
	mgr, err := NewManager(newMockLS(fullRunnerTestCatalog(60, false)...), dir)
	engReq(t, err == nil, "NewManager: %v", err)
	res, note, err := mgr.resolveModelWithCascade(context.Background(), "auto:standard", swarm.RoleWorker, 0, "", "")
	engReq(t, err == nil && res.Enum != "" && res.Enum != flash.ModelEnum && note != "", "op_c got %+v note=%q err=%v", res, note, err)
	resEsc, _, err := mgr.resolveModelWithCascade(context.Background(), "flash-lite", swarm.RoleWorker, 1, lite.ModelEnum, lite.Label)
	engReq(t, err == nil && resEsc.Enum != "" && resEsc.Enum != lite.ModelEnum && resEsc.Enum != flash.ModelEnum, "escalate got %+v err=%v", resEsc, err)
}

func TestRunnerCascade_NextGenLiteAutoPromo_And_CriticalOffload(t *testing.T) {
	t.Setenv(swarm.EnvCongestionPickerPath, filepath.Join(t.TempDir(), "missing-picker.json"))
	future := time.Now().Add(8 * time.Hour).UTC().Format(time.RFC3339)
	proMax := resolveCanonicalTestModel("pro-next", 60, false, future)
	flash := resolveCanonicalTestModel("flash-next", 95, false, future)

	catNextLite := append(fullRunnerTestCatalog(60, false), lsclient.ModelInfo{
		ModelEnum: "MODEL_GEMINI_4_FLASH_LITE", Label: "Gemini 4.0 Flash Lite", BucketID: "google-flash-lite-next",
		QuotaKnown: true, QuotaPct: 98, ResetTime: future,
	})
	mgrNextLite, _ := newTestEngineMgr(t, newMockLS(catNextLite...), false)
	for _, req := range []string{"auto:trivial", "flash-lite"} {
		res, _, err := mgrNextLite.resolveModelWithCascade(context.Background(), req, swarm.RoleWorker, 0, "", "")
		engReq(t, err == nil && res.Enum == "MODEL_GEMINI_4_FLASH_LITE", "req=%q got %+v err=%v", req, res, err)
	}

	currentLite := resolveCanonicalTestModel("flash-lite", 95, false, future)
	for _, req := range []string{"strict:flash-lite", "pin:flash-lite"} {
		res, _, err := mgrNextLite.resolveModelWithCascade(context.Background(), req, swarm.RoleWorker, 0, "", "")
		engReq(t, err == nil && res.Enum == currentLite.ModelEnum, "req=%q got %+v err=%v", req, res, err)
	}

	mgrOffload, _ := newTestEngineMgr(t, newMockLS(setCatalogBucketPct(fullRunnerTestCatalog(60, false), map[string]float64{proMax.BucketID: 8.0})...), false)
	resCrit, noteCrit, err := mgrOffload.resolveModelWithCascade(context.Background(), "auto:critical", swarm.RoleWorker, 0, "", "")
	engReq(t, err == nil && resCrit.Enum != "" && resCrit.Enum != proMax.ModelEnum, "crit=%+v note=%q err=%v", resCrit, noteCrit, err)

	mgrAuto, _ := newTestEngineMgr(t, newMockLS(setCatalogBucketPct(fullRunnerTestCatalog(60, false), map[string]float64{proMax.BucketID: 35.0, flash.BucketID: 96.0})...), false)
	resAuto, _, err := mgrAuto.resolveModelWithCascade(context.Background(), "auto", swarm.RoleWorker, 0, "", "")
	engReq(t, err == nil && resAuto.Enum != "", "auto=%+v err=%v", resAuto, err)
}
