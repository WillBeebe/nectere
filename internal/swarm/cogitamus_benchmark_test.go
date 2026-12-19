package swarm

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"
)

// BenchmarkCogitamusGoalToReady starts with only text and an initialized
// manager. Every iteration has a new root, signing identity and temporary
// stores. Verification and manager lifetime are outside the timed region.
func BenchmarkCogitamusGoalToReady(b *testing.B) {
	goals := []string{
		"Compare two journal formats, then recommend one for archiving recorded interviews",
		"Design an offline inventory system for a mobile library",
		"Measure recording latency and inspect dropout logs, then diagnose missing samples",
		"Investigate database lock contention, then design a remedy and test it",
		"Describe the difference between a comet and an asteroid",
		"Map the ferry routes and in parallel estimate seasonal demand, then compare service options",
		"来月の展覧会を準備してください",
		"Review the eligibility rules, then audit the intake form, then draft a checklist",
		"Plan a school garden on an exposed rooftop",
		"Inspect the client and inspect the server, then compare protocols, then document the gaps",
	}
	b.StopTimer()
	durations := make([]time.Duration, 0, b.N)
	fast := 0
	for i := 0; i < b.N; i++ {
		dir := b.TempDir()
		m, err := NewManager(nil, dir, dir, nil)
		if err != nil {
			b.Fatal(err)
		}
		req := InitSwarmRequest{GoalPurpose: goals[i%len(goals)], Planner: PlannerCogitamus, CoordinatorConvID: "local-bench", GuidedReview: true}
		b.StartTimer()
		start := time.Now()
		s, err := m.InitSwarm(context.Background(), req)
		d := time.Since(start)
		b.StopTimer()
		if err != nil {
			m.Close()
			b.Fatal(err)
		}
		proofs, err := m.VerifySwarmProofs(s.SwarmID, false)
		m.Close()
		if err != nil || !proofs.GoalPlanVerified || !proofs.AllVerified || proofs.PlanHead != s.NexumPlanHead || s.NexumGoalID == s.NexumPlanHead {
			b.Fatalf("unverified plan at iteration %d, error %v", i, err)
		}
		if testing.Verbose() {
			fmt.Printf("goal_ready,%d,%d,%d,%d\n", i, i%len(goals), len(s.Tasks), d.Nanoseconds())
		}
		durations = append(durations, d)
		if d < 100*time.Millisecond {
			fast++
		}
	}
	slices.Sort(durations)
	b.ReportMetric(float64(durations[(b.N-1)/2].Microseconds()), "p50-us")
	b.ReportMetric(float64(durations[(95*b.N-1)/100].Microseconds()), "p95-us")
	b.ReportMetric(100*float64(fast)/float64(b.N), "pct-under-100ms")
}
