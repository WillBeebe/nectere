package swarm

import (
	"log"

	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

func modelGuideWork(role, tier string, readOnly bool, hints ...string) modelguide.Work {
	work := modelguide.Classify(role, tier, readOnly, hints...)
	if work.Role == "implement" && work.Tier == "" {
		work.Tier = CostTierStandard
	}
	return work
}

func modelGuideAdvice(work modelguide.Work, names ...string) modelguide.Advice {
	return modelguide.Evaluate(modelguide.Match(names...), work)
}

func guideForTask(mem *MemberRecord, task *TaskRecord) modelguide.Advice {
	if mem == nil {
		return modelguide.Advice{Reason: "missing member"}
	}
	var work modelguide.Work
	if task == nil {
		work = modelGuideWork(mem.Role, mem.CostTier, false, mem.Agent, mem.Brief)
	} else {
		// This is a worker lease, even for a member who also reviews other work.
		work = modelGuideWork(RoleWorker, task.CostTier, task.ReadOnly, task.RequiredAgent, task.Name, task.Purpose)
	}
	return modelGuideAdvice(work, mem.ModelEnum, mem.ModelLabel, mem.ModelRequested)
}

// Capture assignment facts before releasing the swarm lock. An attested
// substitution or a switch after the claim disqualifies the sample for tuning.
func guideObservation(task *TaskRecord, outcome string) modelguide.Observation {
	a := task.ModelGuide
	// The worker may already be on another task or model. Only claim and
	// report receipts belong to this generation, including on recovery.
	if !a.Allowed || task.ClaimModelSHA256 == "" {
		return modelguide.Observation{}
	}
	return modelguide.Observation{
		Generation: task.Generation, Guide: a.Model, Revision: a.Digest, Work: a.Work, Score: a.Score,
		BriefDigest: policy.Digest(a.Brief), Outcome: outcome, Completed: task.ReportOutcome == nex.WorkCompleted, Mixed: !task.ReportModelStable,
	}
}

func (ls *liveSwarm) recordGuideOutcome(r modelguide.Observation, head string) {
	if r.Guide == "" || head == "" || ls.dir == "" {
		return
	}
	r.Head = head
	pub, ok, err := ls.vault.PublicKey(RoleCoordinator)
	if err == nil && ok {
		err = modelguide.Record(ls.dir, r, pub, memberSigner{ls.vault, RoleCoordinator})
		if err == nil {
			telemetry.Default().Emit(telemetry.Event{
				Component: "guide",
				Action:    "guide_outcome",
				Outcome:   r.Outcome,
				Extra:     map[string]string{"guide": r.Guide, "role": r.Work.Role, "tier": r.Work.Tier},
			})
		}
	}
	if err != nil || !ok {
		// Telemetry failure cannot change an already committed Nexum result.
		log.Printf("[swarm] could not record model guide evidence for %.12s: %v", head, err)
	}
}

func reviewGuide(mem *MemberRecord, task *TaskRecord) modelguide.Advice {
	tier := ""
	if task != nil {
		tier = task.CostTier
	}
	work := modelGuideWork(RoleVerifier, tier, true)
	if mem == nil || mem.Transport == TransportExec {
		return modelGuideAdvice(work)
	}
	return modelGuideAdvice(work, mem.ModelEnum, mem.ModelLabel, mem.ModelRequested)
}

func reviewObservation(a modelguide.Advice, generation uint64, dissent bool) modelguide.Observation {
	if !a.Allowed {
		return modelguide.Observation{}
	}
	outcome := "approve"
	if dissent {
		outcome = "dissent"
	}
	return modelguide.Observation{Generation: generation, Guide: a.Model, Revision: a.Digest, Work: a.Work, Score: a.Score, BriefDigest: policy.Digest(a.Brief), Outcome: outcome}
}
