package lifecycle

import (
	"errors"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// AccordRecords owns the live projections of signed Accord events. Commands
// run under the swarm lock. Snapshots and command inputs may outlive that lock.
type AccordRecords struct {
	byGate map[string]*model.AccordRecord
	order  []string
}

func (a *AccordRecords) Restore(records map[string]*model.AccordRecord, order []string) {
	a.byGate = cloneAccords(records)
	a.order = slices.Clone(order)
}

func cloneAccords(in map[string]*model.AccordRecord) map[string]*model.AccordRecord {
	if in == nil {
		return nil
	}
	out := make(map[string]*model.AccordRecord, len(in))
	for k, v := range in {
		out[k] = model.CloneAccord(v)
	}
	return out
}

func (a *AccordRecords) Snapshot() map[string]*model.AccordRecord { return cloneAccords(a.byGate) }
func (a *AccordRecords) Order() []string                          { return slices.Clone(a.order) }
func (a *AccordRecords) Has(gate string) bool                     { _, ok := a.byGate[gate]; return ok }
func (a *AccordRecords) Record(gate string) *model.AccordRecord {
	return model.CloneAccord(a.byGate[gate])
}
func (a *AccordRecords) Lookup(gate string) (*model.AccordRecord, bool) {
	rec, ok := a.byGate[gate]
	return model.CloneAccord(rec), ok
}
func (a *AccordRecords) Voters(gate string) []string {
	if rec := a.byGate[gate]; rec != nil {
		return slices.Clone(rec.Voters)
	}
	return nil
}
func (a *AccordRecords) HasOpen() bool {
	for _, r := range a.byGate {
		if r != nil && r.Phase == nex.AccordPhaseOpen {
			return true
		}
	}
	return false
}
func (a *AccordRecords) NeedsBallot(name string) bool {
	for _, id := range a.order {
		r := a.byGate[id]
		if r != nil && r.Phase == nex.AccordPhaseOpen && slices.Contains(r.Voters, name) &&
			!slices.ContainsFunc(r.Ballots, func(b model.AccordBallotRecord) bool { return b.Voter == name }) {
			return true
		}
	}
	return false
}
func (a *AccordRecords) EvaluateTask(task *model.TaskRecord, gate string) GateDecision {
	return EvaluateGateTask(task, a.byGate, gate)
}
func (a *AccordRecords) EvaluateGates(task *model.TaskRecord) (bool, bool) {
	return EvaluateGates(a.byGate, task)
}
func (a *AccordRecords) TaskUsesFallbackWinner(task *model.TaskRecord) bool {
	return TaskUsesFallbackWinner(task, a.byGate)
}
func (a *AccordRecords) BuildNexGateDependencies(rec *model.TaskRecord) []nex.TaskGateDependency {
	return BuildNexGateDependencies(a.byGate, rec)
}
func (a *AccordRecords) Open(rec *model.AccordRecord) error {
	if rec == nil || rec.AccordID == "" || rec.GateID == "" || a.Has(rec.GateID) {
		return errors.New("invalid or duplicate Accord")
	}
	if a.byGate == nil {
		a.byGate = make(map[string]*model.AccordRecord)
	}
	a.byGate[rec.GateID] = model.CloneAccord(rec)
	a.order = append(a.order, rec.GateID)
	return nil
}

// Only a signed projection that the caller resolved under the per-gate
// operation lock may advance the evidence head.
func (a *AccordRecords) RecordEvidence(gate, head string, height uint64, guards []nex.OptionGuardStatus, at time.Time) {
	r := a.byGate[gate]
	r.Head, r.Height, r.UpdatedAt = head, height, at
	r.GuardStatuses = model.CloneGuardStatuses(guards)
}

func (a *AccordRecords) Propose(gate string, option model.AccordOptionSpec, freeze nex.TwoPhaseAccordPhase, head string, height uint64, guards []nex.OptionGuardStatus, at time.Time) {
	r := a.byGate[gate]
	r.Options = append(r.Options, model.CloneAccordOptionSpec(option))
	r.FreezePhase = freeze
	a.RecordEvidence(gate, head, height, guards, at)
}

func (a *AccordRecords) CloseProposals(projection *model.AccordRecord) {
	r := a.byGate[projection.GateID]
	cp := model.CloneAccord(projection)
	r.Options, r.ProposalPolicy = cp.Options, cp.ProposalPolicy
	r.FreezePhase, r.FreezeCommitmentDigest = cp.FreezePhase, cp.FreezeCommitmentDigest
	r.Head, r.Height, r.GuardStatuses, r.UpdatedAt = cp.Head, cp.Height, cp.GuardStatuses, cp.UpdatedAt
}

func (a *AccordRecords) RecordBallots(projection *model.AccordRecord) {
	r := a.byGate[projection.GateID]
	cp := model.CloneAccord(projection)
	r.Ballots, r.Vetoes, r.FinalizedVoters = cp.Ballots, cp.Vetoes, cp.FinalizedVoters
	r.Head, r.Height, r.UpdatedAt = cp.Head, cp.Height, cp.UpdatedAt
}

func (a *AccordRecords) Resolve(cmd AccordResolution) (*model.AccordRecord, error) {
	next, err := ApplyAccordResolution(a.byGate[cmd.GateID], cmd)
	if err != nil {
		return nil, err
	}
	a.byGate[cmd.GateID] = next
	return model.CloneAccord(next), nil
}

func (a *AccordRecords) RecordRationales(projection *model.AccordRecord) {
	r := a.byGate[projection.GateID]
	r.ReleasedRationales = slices.Clone(projection.ReleasedRationales)
	r.TamperedRationales, r.RationaleReleaseSuppressedReason = projection.TamperedRationales, projection.RationaleReleaseSuppressedReason
}

func (a *AccordRecords) Expire(projection *model.AccordRecord) {
	r := a.byGate[projection.GateID]
	cp := model.CloneAccord(projection)
	r.Phase, r.Head, r.Height, r.UpdatedAt = cp.Phase, cp.Head, cp.Height, cp.UpdatedAt
	r.Outcome, r.GateResolution, r.SealedProofOK = cp.Outcome, cp.GateResolution, cp.SealedProofOK
	a.RecordRationales(projection)
}

func (a *AccordRecords) RecordThresholdActivity(gate string, at time.Time) {
	a.byGate[gate].UpdatedAt = at
}

func (a *AccordRecords) RecordActuation(gate string, result model.AccordActuationResult, at time.Time) {
	r := a.byGate[gate]
	r.ActuatedResults = append(r.ActuatedResults, model.CloneActuatedResults([]model.AccordActuationResult{result})[0])
	if !at.IsZero() {
		r.UpdatedAt = at
	}
}

func (a *AccordRecords) SetSuccessors(gate string, specs []nex.ProtocolSpecV3) {
	a.byGate[gate].SuccessorSpecs = model.CloneProtocolSpecs(specs)
}

func (a *Aggregate) Accords() *AccordRecords { return &a.accords }
