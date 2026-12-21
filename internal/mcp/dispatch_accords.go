package mcp

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func (e *Executor) dispatchAccordOpen(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	normalizeAccordOpenRoles(args)
	if strings.EqualFold(strArg(args, "privacy"), "sealed_paillier") {
		return nil, "", errors.New(`ballot privacy "sealed_paillier" is retired in Nexum V3; use "public", "two_phase_sealed", or "threshold_paillier"`)
	}
	var thresholdBundle *swarm.ThresholdPublicBundle
	if rawTB, ok := args["threshold_public_bundle"]; ok && rawTB != nil {
		var err error
		thresholdBundle, err = decodeThresholdPublicBundleIngress(rawTB)
		if err != nil {
			return nil, "", err
		}
		delete(args, "threshold_public_bundle")
	}
	var req swarm.OpenAccordRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	if thresholdBundle != nil {
		req.ThresholdPublicBundle = thresholdBundle
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID
	rec, err := e.Swarms.OpenAccord(req)
	if err != nil {
		return nil, "", err
	}
	txt := fmt.Sprintf("Opened %s Accord `%s` (accord_id=`%.12s`, voters=@%s). Registered AccordGate on GoalPlan and woke voters.",
		rec.Privacy, rec.GateID, rec.AccordID, strings.Join(rec.Voters, ",@"))
	if rec.ThresholdT > 0 {
		txt += fmt.Sprintf(" [threshold=(%d,%d)]", rec.ThresholdT, rec.ThresholdN)
	}
	if rec.FreezePhase != "" {
		txt += fmt.Sprintf(" [freeze=%s]", rec.FreezePhase)
	}
	if rec.AutoActuateBinding {
		txt += " [auto_actuate_binding=true]"
	}
	if gs := formatGuardStatusesBrief(rec.GuardStatuses); gs != "" {
		txt += " " + gs
	}
	return rec, txt, nil
}

func (e *Executor) dispatchAccordPropose(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	gateID := strArg(args, "gate_id")
	if boolArg(args, "close_proposals") || boolArg(args, "freeze_proposals") {
		rec, err := e.Swarms.FreezeSwarmAccordProposals(swarm.CloseProposalsRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			GateID:       gateID,
			Reason:       strArg(args, "reason"),
		})
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Closed/frozen proposal window on Accord `%s` (%d candidate options now open for voting).", rec.GateID, len(rec.Options))
		if rec.FreezeCommitmentDigest != "" {
			txt += fmt.Sprintf(" [freeze_commitment=`%.12s`]", rec.FreezeCommitmentDigest)
		}
		return rec, txt, nil
	}

	normalizeRoleReqField(args, "extra_mandatory_roles")
	var wrap struct {
		Guard               *nex.OptionGuard      `json:"guard,omitempty"`
		Binding             *nex.OptionBinding    `json:"binding,omitempty"`
		ExtraMandatoryRoles []nex.RoleRequirement `json:"extra_mandatory_roles,omitempty"`
	}
	if err := remarshal(args, &wrap); err != nil {
		return nil, "", err
	}
	opt := swarm.AccordOptionSpec{
		ID:                      strArg(args, "id"),
		Title:                   strArg(args, "title"),
		Disposition:             strArg(args, "disposition"),
		RequireEvidenceTasks:    strSliceArg(args, "require_evidence_tasks"),
		RequireAccepted:         boolArg(args, "require_accepted"),
		RequireNoWitnessDissent: boolArg(args, "require_no_witness_dissent"),
	}
	rec, err := e.Swarms.ProposeAccordOption(swarm.ProposeOptionRequest{
		SwarmID:             swarmID,
		CallerConvID:        callerConvID,
		GateID:              gateID,
		Option:              opt,
		Guard:               wrap.Guard,
		Binding:             wrap.Binding,
		ExtraMandatoryRoles: wrap.ExtraMandatoryRoles,
	})
	if err != nil {
		return nil, "", err
	}
	return rec, fmt.Sprintf("Proposed option `%s` on Accord `%s` (head=`%.12s`).", opt.ID, rec.GateID, rec.Head), nil
}

func (e *Executor) dispatchAccordVote(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	inferredNote := ""
	if strArg(args, "gate_id") == "" && swarmID != "" {
		if snap, ok := e.Swarms.GetSwarm(swarmID); ok {
			var openGates []string
			for _, gid := range snap.AccordOrder {
				if ac := snap.Accords[gid]; ac != nil && ac.Phase == nex.AccordPhaseOpen {
					openGates = append(openGates, ac.GateID)
				}
			}
			switch len(openGates) {
			case 1:
				args["gate_id"] = openGates[0]
				inferredNote = fmt.Sprintf(" (inferred sole open Accord `%s`)", openGates[0])
			case 0:
				return nil, "", errors.New("gate_id is required (no open Accords found in swarm)")
			default:
				return nil, "", fmt.Errorf("gate_id is required when multiple Accords are open: %s", strings.Join(openGates, ", "))
			}
		}
	}

	var req swarm.CastBallotRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID
	rec, err := e.Swarms.CastAccordBallot(req)
	if err != nil {
		return nil, "", err
	}
	txt := fmt.Sprintf("Ballot committed on Accord `%s`%s (privacy=%s, phase=%s", rec.GateID, inferredNote, rec.Privacy, rec.Phase)
	if rec.Phase != nex.AccordPhaseOpen && rec.Outcome != nil && rec.Outcome.WinningOptionID != "" {
		txt += fmt.Sprintf(", winner=`%s`", rec.Outcome.WinningOptionID)
	}
	txt += ")."

	if !boolArg(args, "park") {
		return rec, txt, nil
	}
	out := map[string]any{"accord": rec}
	waitRes, wErr := e.Swarms.MarkWaitMulti(callerConvID, strArg(args, "swarm_id"), strArg(args, "wake_mode"))
	if wErr != nil {
		out["wait_error"] = wErr.Error()
		txt += fmt.Sprintf("\nCompound park error: %v", wErr)
	} else {
		out["wait"] = formatWaitStructured(waitRes)
		out["parked"] = waitRes.Parked
		out["has_blocking"] = waitRes.PendingWork.HasBlocking()
		txt += "\n" + formatWaitText(waitRes)
	}
	return out, txt, nil
}

func (e *Executor) dispatchAccordResolve(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	gateID := strArg(args, "gate_id")
	if boolArg(args, "prepare_threshold_snapshot") {
		snap, err := e.Swarms.PrepareAccordThresholdSnapshot(swarm.PrepareThresholdSnapshotRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			GateID:       gateID,
		})
		if err != nil {
			return nil, "", err
		}
		return snap, fmt.Sprintf("Prepared pure-public TwoPhaseThresholdSnapshot for Accord `%s` (votes=%d, head=`%.12s`).",
			gateID, snap.ParticipatingCount, snap.AggregateDigest), nil
	}
	if rawPartial, ok := args["threshold_partial"]; ok && rawPartial != nil {
		partial, pErr := decodeThresholdPartialIngress(rawPartial)
		if pErr != nil {
			return nil, "", pErr
		}
		rec, err := e.Swarms.SubmitAccordThresholdPartial(swarm.SubmitThresholdPartialRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			GateID:       gateID,
			Partial:      partial,
		})
		if err != nil {
			return nil, "", err
		}
		partialCnt := 0
		if v3Rec, vErr := e.Swarms.V3Accords().Record(swarmID, rec.GateID); vErr == nil && v3Rec != nil {
			partialCnt = v3Rec.PartialCount
		}
		txt := fmt.Sprintf("Recorded threshold partial #%d on Accord `%s` (partials=%d/%d, phase=%s).",
			partial.AuthorityIndex, rec.GateID, partialCnt, rec.ThresholdT, rec.Phase)
		if rec.Outcome != nil && rec.Outcome.WinningOptionID != "" {
			txt += fmt.Sprintf(" Winner: `%s`.", rec.Outcome.WinningOptionID)
		}
		return rec, txt, nil
	}
	if boolArg(args, "contribute_partial") {
		rec, partial, err := e.Swarms.ContributeAccordThresholdPartial(swarm.ContributeThresholdPartialRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			GateID:       gateID,
		})
		if err != nil {
			return nil, "", err
		}
		partialCnt := 0
		if v3Rec, vErr := e.Swarms.V3Accords().Record(swarmID, rec.GateID); vErr == nil && v3Rec != nil {
			partialCnt = v3Rec.PartialCount
		}
		txt := fmt.Sprintf("Contributed authority partial #%d on Accord `%s` (partials=%d/%d, phase=%s).",
			partial.AuthorityIndex, rec.GateID, partialCnt, rec.ThresholdT, rec.Phase)
		if rec.Outcome != nil && rec.Outcome.WinningOptionID != "" {
			txt += fmt.Sprintf(" Auto-resolved winner: `%s`.", rec.Outcome.WinningOptionID)
		}
		return map[string]any{"accord": rec, "partial": partial}, txt, nil
	}
	rec, err := e.Swarms.ResolveAccord(swarm.ResolveAccordRequest{
		SwarmID:      swarmID,
		CallerConvID: callerConvID,
		GateID:       gateID,
		Reason:       strArg(args, "reason"),
	})
	if err != nil {
		return nil, "", err
	}
	winner := ""
	if rec.Outcome != nil {
		winner = rec.Outcome.WinningOptionID
	}
	txt := fmt.Sprintf("Resolved Accord `%s` -> **%s** (winner=`%s`, sealed_proof_ok=%t, V3AccordExportBundle verified offline).",
		rec.GateID, rec.Phase, winner, rec.SealedProofOK)
	if rec.ThresholdT > 0 {
		partialCnt := 0
		if v3Rec, vErr := e.Swarms.V3Accords().Record(swarmID, rec.GateID); vErr == nil && v3Rec != nil {
			partialCnt = v3Rec.PartialCount
		}
		txt += fmt.Sprintf(" [threshold=(%d,%d) partials=%d]", rec.ThresholdT, rec.ThresholdN, partialCnt)
	}
	if gs := formatGuardStatusesBrief(rec.GuardStatuses); gs != "" {
		txt += " " + gs
	}
	if len(rec.ActuatedResults) > 0 {
		last := rec.ActuatedResults[len(rec.ActuatedResults)-1]
		txt += fmt.Sprintf(" [actuated=%t kind=%s", last.Actuated, last.BindingKind)
		if last.CreatedTaskName != "" {
			txt += fmt.Sprintf(" task=%s", last.CreatedTaskName)
		}
		if len(last.ProtocolIDs) > 0 {
			txt += fmt.Sprintf(" protocols=%d", len(last.ProtocolIDs))
		}
		if last.AppliedDisposition != "" {
			txt += fmt.Sprintf(" disposition=%s", last.AppliedDisposition)
		}
		txt += "]"
	}
	return rec, txt, nil
}

func (e *Executor) dispatchAccordAttest(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	gateID := strArg(args, "gate_id")
	slotKey := nonEmpty(strArg(args, "task_name"), nonEmpty(strArg(args, "evidence_id"), strArg(args, "protocol_id")))
	rec, err := e.Swarms.AttestAccordEvidence(swarmID, callerConvID, gateID, slotKey)
	if err != nil {
		return nil, "", err
	}
	txt := fmt.Sprintf("Attested verified evidence `%s` onto Accord `%s` (phase=%s, head=`%.12s`",
		slotKey, rec.GateID, rec.Phase, rec.Head)
	if rec.Phase != nex.AccordPhaseOpen && rec.Outcome != nil && rec.Outcome.WinningOptionID != "" {
		txt += fmt.Sprintf(", winner=`%s`", rec.Outcome.WinningOptionID)
	}
	txt += ")."
	if gs := formatGuardStatusesBrief(rec.GuardStatuses); gs != "" {
		txt += " " + gs
	}
	return rec, txt, nil
}

func (e *Executor) dispatchAccordPromote(ctx context.Context, swarmID, callerConvID string, args map[string]any) (any, string, error) {
	if strings.EqualFold(strArg(args, "privacy"), "sealed_paillier") {
		return nil, "", errors.New(`ballot privacy "sealed_paillier" is retired in Nexum V3; use "two_phase_sealed" (default), "threshold_paillier", or "public"`)
	}
	normalizeRoleReqField(args, "mandatory_roles")
	var req swarm.PromoteAccordRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	if strings.TrimSpace(req.Purpose) == "" && strings.TrimSpace(req.Title) != "" {
		req.Purpose = req.Title
	}
	rec, err := e.Swarms.PromoteAccord(ctx, swarmID, callerConvID, req)
	if err != nil {
		return nil, "", err
	}
	optIDs := make([]string, 0, len(rec.Options))
	for _, o := range rec.Options {
		optIDs = append(optIDs, o.ID)
	}
	txt := fmt.Sprintf("Promoted Accord `%s` -> `%s` (accord_id=`%.12s`, privacy=%s, options=[%s], policy_hash=`%.12s`, voters=@%s).",
		req.SourceGateID, rec.GateID, rec.AccordID, rec.Privacy, strings.Join(optIDs, ", "), rec.PolicyHash, strings.Join(rec.Voters, ",@"))
	return rec, txt, nil
}

func formatGuardStatusesBrief(guards []nex.OptionGuardStatus) string {
	if len(guards) == 0 {
		return ""
	}
	passed := 0
	for _, g := range guards {
		if g.Passed {
			passed++
		}
	}
	return fmt.Sprintf("[guards=%d/%d passed]", passed, len(guards))
}

func normalizeAccordOpenRoles(args map[string]any) {
	normalizeRoleReqField(args, "mandatory_roles")
	rawMap, ok := args["option_extra_mandatory_roles"]
	if !ok || rawMap == nil {
		return
	}
	m, ok := rawMap.(map[string]any)
	if !ok {
		return
	}
	cp := make(map[string]any, len(m))
	for k, v := range m {
		cp[k] = normalizeRoleReqSlice(v)
	}
	args["option_extra_mandatory_roles"] = cp
}

func normalizeRoleReqField(args map[string]any, key string) {
	raw, ok := args[key]
	if !ok || raw == nil {
		return
	}
	args[key] = normalizeRoleReqSlice(raw)
}

func normalizeRoleReqSlice(raw any) any {
	switch list := raw.(type) {
	case []string:
		out := make([]map[string]any, 0, len(list))
		for _, s := range list {
			if trimmed := strings.TrimSpace(s); trimmed != "" {
				out = append(out, map[string]any{"role": trimmed, "min_approvals": 1})
			}
		}
		return out
	case []any:
		out := make([]any, 0, len(list))
		for _, el := range list {
			if s, ok := el.(string); ok {
				if trimmed := strings.TrimSpace(s); trimmed != "" {
					out = append(out, map[string]any{"role": trimmed, "min_approvals": 1})
				}
			} else {
				out = append(out, el)
			}
		}
		return out
	default:
		return raw
	}
}
