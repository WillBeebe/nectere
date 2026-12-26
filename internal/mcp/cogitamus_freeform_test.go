package mcp_test

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Replace only draft generation in the disposable daemon. Training runs at
// process startup. The daemon never receives forecasts or reference graphs.
func freeformPlugin(t *testing.T) string {
	t.Helper()
	const file = "internal/swarm/cogitamus_learning.go"
	const method = "func (m *Manager) initialPlannerDraft("
	repo, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	src := string(mustReadExt(t, filepath.Join(repo, file)))
	if strings.Count(src, method) != 1 {
		t.Fatal("expected a single initialPlannerDraft method")
	}
	root, scratch := t.TempDir(), t.TempDir()
	overlaySrc := filepath.Join(scratch, "cogitamus_learning.go")
	expSrc := filepath.Join(scratch, "freeform_experiment.go")
	if err := os.WriteFile(overlaySrc, []byte(strings.Replace(src, method, "func (m *Manager) releasePlannerDraft(", 1)), 0o644); err != nil {
		t.Fatal(err)
	}
	expCode := "package swarm\n\nimport (\n\t\"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/lessons/freeform/training\"\n\t\"github.com/WillBeebe/nectere/v2/internal/cogitamus\"\n)\n\nvar student, trainErr = training.Full()\n\nfunc (m *Manager) initialPlannerDraft(req InitSwarmRequest) ([]cogitamus.PlanTask, plannerDraft, error) {\n\tif trainErr != nil {\n\t\treturn nil, plannerDraft{}, trainErr\n\t}\n\ttasks, err := student.Plan(req.GoalPurpose, req.Constraints)\n\treturn tasks, plannerDraft{}, err\n}\n"
	if err := os.WriteFile(expSrc, []byte(expCode), 0o644); err != nil {
		t.Fatal(err)
	}
	overlayJSON, err := json.Marshal(map[string]any{"Replace": map[string]string{
		filepath.Join(repo, file):                                    overlaySrc,
		filepath.Join(repo, "internal/swarm/freeform_experiment.go"): expSrc,
	}})
	if err != nil {
		t.Fatal(err)
	}
	overlayPath := filepath.Join(scratch, "overlay.json")
	if err := os.WriteFile(overlayPath, overlayJSON, 0o644); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(root, "sidecars", "dag_runner", "dag-runner")
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), "go", "build", "-overlay", overlayPath, "-o", dest, "./cmd/dag-runner")
	cmd.Dir = repo
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build dag-runner: %v %s", err, out)
	}
	return root
}

type freeformForecast struct {
	Goal, Constraints string
	Student           []struct {
		ID, Role, Purpose, Acceptance string
		DependsOn                     []string `json:"depends_on"`
	}
}

// TestFreeformSignedLatency follows the free-form experiment's locked protocol.
// The timer covers caller signing through decoding the ready, signed snapshot.
// Check the forecast and independently verify the proof outside that interval.
func TestFreeformSignedLatency(t *testing.T) {
	input, output := os.Getenv("FREEFORM_FORECAST"), os.Getenv("FREEFORM_SIGNED")
	if input == "" || output == "" {
		t.Skip("set FREEFORM_FORECAST and FREEFORM_SIGNED to run the signed free-form trial")
	}
	if !filepath.IsAbs(input) || !filepath.IsAbs(output) || filepath.Clean(input) == filepath.Clean(output) {
		t.Fatal("supply separate absolute forecast and output paths")
	}
	var forecast struct{ Cases []freeformForecast }
	if err := json.Unmarshal(mustReadExt(t, input), &forecast); err != nil {
		t.Fatal(err)
	}
	if len(forecast.Cases) == 0 {
		t.Fatal("empty forecast")
	}
	h, stop := startPackagedDaemon(t, freeformPlugin(t), t.TempDir())
	defer stop()
	const passes, seed = 3, 4819
	rng := rand.New(rand.NewSource(seed))
	var samples []float64
	var order []int
	verified := 0
	for pass := range passes {
		for _, i := range rng.Perm(len(forecast.Cases)) {
			c := forecast.Cases[i]
			actor := fmt.Sprintf("coord-freeform-%d-%d", pass, i)
			args := map[string]any{
				"title": "Local graph trial", "goal_purpose": c.Goal,
				"constraints": c.Constraints, "guided_review": true, "auto_dispatch": false,
			}
			var snap swarm.SwarmSnapshot
			start := time.Now()
			response := h.call(t, actor, "nex_swarm_init", args)
			err := json.Unmarshal(response, &snap)
			elapsed := time.Since(start)
			if err != nil {
				t.Fatal(err)
			}
			checkFreeformGraph(t, actor, c, &snap)
			var proof swarm.SwarmProofReport
			h.request(t, http.MethodPost, "/api/swarms/"+snap.SwarmID+"/verify", map[string]bool{"raw": false}, &proof)
			if !proof.AllVerified || !proof.GoalPlanVerified || proof.SwarmID != snap.SwarmID ||
				proof.GoalID != snap.NexumGoalID || proof.PlanHead != snap.NexumPlanHead {
				t.Fatalf("%s: signed graph proof failed", actor)
			}
			verified++
			samples = append(samples, float64(elapsed)/float64(time.Millisecond))
			order = append(order, i)
		}
	}
	sorted := slices.Clone(samples)
	slices.Sort(sorted)
	rank := func(p int) float64 { return sorted[(p*len(sorted)-1)/100] }
	result, err := json.MarshalIndent(map[string]any{
		"n": len(samples), "unit": "ms", "first": samples[0], "p50": rank(50), "p95": rank(95),
		"passes": passes, "seed": seed, "case_indices": order, "samples": samples,
		"proofs_verified": verified,
	}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(output, append(result, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	t.Logf("%d signed graphs verified, p50 %.3f ms, p95 %.3f ms", verified, rank(50), rank(95))
}

func checkFreeformGraph(t *testing.T, actor string, c freeformForecast, snap *swarm.SwarmSnapshot) {
	t.Helper()
	if snap.Planner != swarm.PlannerCogitamus || !snap.GuidedReview || snap.AutoDispatch || snap.RefinePlan ||
		snap.CoordinatorConvID != actor || len(snap.Members) != 1 || snap.Members[swarm.RoleCoordinator] == nil ||
		snap.GoalPurpose != c.Goal || (c.Constraints != "" && snap.Constraints != c.Constraints) ||
		snap.NexumPlanHead == "" || snap.NexumGoalID == "" || snap.NexumGoalID == snap.NexumPlanHead {
		t.Fatalf("%s: invalid signed root", actor)
	}
	if len(c.Student) == 0 || len(snap.TaskOrder) != len(c.Student) || len(snap.Tasks) != len(c.Student) {
		t.Fatalf("%s: expected %d assignments, got %d", actor, len(c.Student), len(snap.Tasks))
	}
	for i, want := range c.Student {
		got := snap.Tasks[want.ID]
		if got == nil || !got.ReadOnly || !got.PlanRegistered || got.TaskID == "" ||
			snap.TaskOrder[i] != want.ID || got.Name != want.ID || got.Name[strings.LastIndexByte(got.Name, '_')+1:] != want.Role ||
			got.Purpose != want.Purpose || got.AcceptanceCriteria != want.Acceptance {
			t.Fatalf("%s: assignment %d differs from forecast", actor, i)
		}
		if len(got.PendingDeps) != len(want.DependsOn) || len(got.PinnedDeps)+len(got.GateDeps) != 0 {
			t.Fatalf("%s: unexpected dependency count for assignment %d", actor, i)
		}
		for j, dep := range got.PendingDeps {
			if dep.TaskName != want.DependsOn[j] || dep.Outcome != nex.TaskAccepted {
				t.Fatalf("%s: dependency %d of assignment %d differs from forecast", actor, j, i)
			}
		}
	}
}
