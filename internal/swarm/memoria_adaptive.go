package swarm

import (
	"github.com/WillBeebe/nectere/v2/cogitamus/forgetting"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"log"
	"strconv"
)

// Only called after the existing first-claim, tier, host, policy and
// population checks. Both arms log the same prospective decision.
func (m *Manager) adaptiveRepairLocked(ls *liveSwarm, t *TaskRecord, current string, flag bool, meta map[string]string) string {
	lane := "ordinary"
	if flag {
		lane = "guarded"
	}
	grades, err := m.memory.store.RepairGrades(memoryRoot(ls), lane)
	if err != nil {
		log.Printf("cogitamus: repair history unavailable, keeping baseline: %v", err)
		return current
	}
	g := forgetting.Predict(grades)
	prior := t.GraphDifficultyPrior
	delta := memoryPrior(m.taskForecastLocked(ls, t), true, true, prior) - prior
	mode := rework.Pace(flag, g, delta < 0)
	meta["adaptive_mode"] = mode
	meta["adaptive_lane"] = lane
	meta["adaptive_n"] = strconv.Itoa(g.Checks)
	meta["adaptive_risk_ppm"] = strconv.Itoa(g.RiskPPM)
	meta["adaptive_four_bps"] = strconv.Itoa(g.FourBPS)
	meta["adaptive_hazard_bps"] = strconv.Itoa(g.AdaptiveBPS)
	if ls.memoryArm != experience.AssistArm {
		return current
	}
	meta["adaptive_focus"] = "true"
	switch mode {
	case "guard", "review":
		meta["rework_check"] = "true"
		if mode == "guard" {
			delta = 1
		} else {
			delta = max(0, delta)
		}
	case "steady":
		delta = max(0, delta)
	}
	next := memoryEffort(m.recoveryModelsSnapshot(), current, t.CostTier, delta)
	if next != current {
		meta["duration_effort_requested"] = "true"
		if delta < 0 {
			meta["duration_prior_lowered"] = "true"
		} else {
			meta["rework_effort_requested"] = "true"
		}
	}
	return next
}
