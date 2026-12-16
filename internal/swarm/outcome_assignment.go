package swarm

import (
	"fmt"
	"strconv"
)

// assignmentGap reports only observable gaps in enrollment. The scheduler
// still owns all permission, quota, scope, availability and independence
// checks. Reading an outcome must never try a claim or attach a verifier.
func assignmentGap(s *SwarmSnapshot) func(*TaskRecord) string {
	if s == nil || s.Status != SwarmStatusActive || s.Paused {
		return nil
	}
	guided := s.GuidedReview || guidedReviewEnabled()
	var indexed bool
	var verifiers int
	profiles := map[string]bool{}
	return func(t *TaskRecord) string {
		if t == nil || t.Status != TaskStatusUnclaimed || t.PendingReclaim != nil {
			return ""
		}
		required := normalizeAgentArchetype(t.RequiredAgent)
		if !guided && required == "" {
			return ""
		}
		if !indexed {
			for _, mem := range s.Members {
				if mem == nil || mem.State == MemberStateKilled {
					continue
				}
				if mem.Role == RoleVerifier {
					verifiers++
				}
				if IsDispatchableWorkerRole(mem.Role) {
					profiles[normalizeAgentArchetype(mem.Agent)] = true
				}
			}
			indexed = true
		}
		if required != "" && !profiles[required] {
			return "needs a worker with the required profile " + strconv.Quote(required) + "."
		}
		if !guided {
			return ""
		}
		for _, name := range t.RequiredWitnesses {
			mem := s.Members[name]
			if mem == nil || mem.State == MemberStateKilled || mem.Role != RoleVerifier {
				return "needs its named verifier @" + name + ". Check the assignment."
			}
		}
		// Children can attach from an inherited verifier pool at claim time.
		if s.Lineage != nil && s.Lineage.VerifierPoolSwarmID != "" && s.Lineage.VerifierPoolSwarmID != s.SwarmID {
			return ""
		}
		requiredCount := max(1, witnessMinimum(s.DefaultWitnessCount, s.DefaultWitnessStrategy, s.RequireStrictCrossFamily))
		if verifiers < requiredCount {
			if requiredCount == 1 {
				return "needs an independent verifier. Enroll one to continue."
			}
			return fmt.Sprintf("needs %d verifiers. Only %d enrolled.", requiredCount, verifiers)
		}
		return ""
	}
}
