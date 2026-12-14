package fides

import (
	"errors"

	"github.com/WillBeebe/nexum/v3/nex"
)

type history struct {
	generations map[uint64]bool
	latest      uint64
	accepted    uint64
}

// A task may have several finalized attempts, but acceptance closes it.
// Check the same invariants even if the handoffs arrive out of order.
func (h *history) record(result nex.TaskResult) error {
	g := result.Lease.Generation
	if h.generations[g] {
		return errors.New("fides: conflicting results for the same task generation")
	}
	h.generations[g] = true
	h.latest = max(h.latest, g)
	if result.Outcome == nex.TaskAccepted {
		if h.accepted != 0 {
			return errors.New("fides: multiple acceptances for one task")
		}
		h.accepted = g
	}
	if h.accepted != 0 && h.accepted != h.latest {
		return errors.New("fides: generation after task acceptance")
	}
	return nil
}

// GoalScoped covers every task in one pinned plan through the provided result
// generations. It cannot establish whether there are newer results or appeals.
func verifyCoverage(pin GoalPin, plan nex.GoalPlan, tasks map[string]*history) error {
	if err := nex.VerifyGoalPlan(plan, pin.GoalID, pin.PlanHead); err != nil {
		return errors.New("fides: invalid goal plan")
	}
	planned := 0
	for _, revision := range plan.Revisions {
		for _, task := range revision.Revision.Tasks {
			planned++
			h := tasks[task.ID()]
			if h == nil {
				return errors.New("fides: missing handoff for a planned task")
			}
			if uint64(len(h.generations)) != h.latest {
				return errors.New("fides: goal coverage requires every generation through each pinned result")
			}
		}
	}
	if len(tasks) != planned {
		return errors.New("fides: handoff outside the pinned plan")
	}
	return nil
}

// An inventory signer cannot fill a visible gap by declaring the
// supplied subset complete, or serve as an interested party in an appeal.
func checkAttestedScope(tasks map[string]*history, pins Pins, attestor nex.Public) error {
	for _, h := range tasks {
		if uint64(len(h.generations)) != h.latest {
			return errors.New("fides: attested history has a generation gap")
		}
	}
	for _, p := range pins.Appeals {
		for _, party := range p.Case.InterestedParties {
			if string(party.Signing) == string(attestor.Signing) {
				return errors.New("fides: interested party cannot attest completeness")
			}
		}
	}
	return nil
}
