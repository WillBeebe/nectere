package mcp_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// Exercise real signed HTTP/MCP calls in an isolated daemon. The timed region
// includes request authentication, initialization, readiness and response decoding.
// Verify each goal independently after stopping its timer.
func TestPackagedCogitamusLatency(t *testing.T) {
	if os.Getenv("NECTERE_TEST_PLAN_LATENCY") != "1" {
		t.Skip("opt in to starting a separate temporary daemon and creating 100 roots")
	}
	h, stop := startPackagedDaemon(t, isolatedWitnessPlugin(t), t.TempDir())
	defer stop()
	goals := []string{
		"Design a low-power acoustic sensor to log bird calls",
		"Inspect API behavior and measure memory usage, then diagnose the regression",
		"Compare SQLite and append-only journals for a train timetable",
		"Document a tenant handover",
		"Audit the inventory, then propose a schedule and validate it",
		"Inspect the service and in parallel review its tests, then summarize findings",
		"図書館の新しい企画を考えてください",
		"Explain why the telescope fogs over at dawn",
		"Check a budget and map staffing gaps, then assess costs, then write a brief",
		"Plan a neighborhood festival",
		"Use ten workers for research on tidal storage for island grids",
	}
	for i := 0; i < 100; i++ {
		goal := i % len(goals)
		args := map[string]any{"title": "Local graph trial", "goal_purpose": goals[goal], "guided_review": true}
		actor := fmt.Sprintf("coord-plan-%03d", i)
		var snap swarm.SwarmSnapshot
		start := time.Now()
		response := h.call(t, actor, "nex_swarm_init", args)
		err := json.Unmarshal(response, &snap)
		elapsed := time.Since(start)
		if err != nil || snap.Planner != "cogitamus" || len(snap.Tasks) < 2 || snap.NexumGoalID == snap.NexumPlanHead {
			t.Fatalf("invalid plan at %d, error %v", i, err)
		}
		var proof swarm.SwarmProofReport
		h.request(t, http.MethodPost, "/api/swarms/"+snap.SwarmID+"/verify", map[string]bool{"raw": false}, &proof)
		if !proof.AllVerified || !proof.GoalPlanVerified || proof.PlanHead != snap.NexumPlanHead {
			t.Fatalf("plan verification failed at %d", i)
		}
		t.Logf("mcp_ready,%d,%d,%d,%d", i, goal, len(snap.Tasks), elapsed.Nanoseconds())
	}
}
