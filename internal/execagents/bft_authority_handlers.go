package execagents

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

func (rt *bftAuthorityRuntime) recordEquivocationEvidenceLocked(ev nex.EquivocationEvidence) bool {
	if ev.ProofHash == "" {
		return false
	}
	if _, dup := rt.seenEquiv[ev.ProofHash]; dup {
		return false
	}
	rt.seenEquiv[ev.ProofHash] = ev.Clone()
	return true
}

func (rt *bftAuthorityRuntime) allEquivocationsLocked() []nex.EquivocationEvidence {
	seen := make(map[string]bool)
	var out []nex.EquivocationEvidence
	for _, ev := range rt.detector.Evidence() {
		if !seen[ev.ProofHash] {
			seen[ev.ProofHash] = true
			out = append(out, ev.Clone())
		}
	}
	keys := make([]string, 0, len(rt.seenEquiv))
	for k := range rt.seenEquiv {
		if !seen[k] {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	for _, k := range keys {
		out = append(out, rt.seenEquiv[k].Clone())
	}
	return out
}

func (rt *bftAuthorityRuntime) observeProposalDirectLocked(p nex.ConsensusProposal) ([]nex.EquivocationEvidence, error) {
	var found []nex.EquivocationEvidence
	if p.JustifyQC != nil {
		if ev, err := rt.detector.ObserveQC(*p.JustifyQC); err == nil && ev != nil {
			if rt.recordEquivocationEvidenceLocked(*ev) {
				found = append(found, ev.Clone())
			}
		}
	}
	ev, err := rt.detector.ObserveProposal(p)
	if err != nil {
		return found, err
	}
	if ev != nil && rt.recordEquivocationEvidenceLocked(*ev) {
		found = append(found, ev.Clone())
	}
	return found, nil
}

func (rt *bftAuthorityRuntime) observeVoteDirectLocked(v nex.ConsensusVote) ([]nex.EquivocationEvidence, error) {
	ev, err := rt.detector.ObserveVote(v)
	if err != nil {
		return nil, err
	}
	if ev != nil && rt.recordEquivocationEvidenceLocked(*ev) {
		return []nex.EquivocationEvidence{ev.Clone()}, nil
	}
	return nil, nil
}

func (rt *bftAuthorityRuntime) observeQCDirectLocked(qc nex.QuorumCertificate) ([]nex.EquivocationEvidence, error) {
	ev, err := rt.detector.ObserveQC(qc)
	if err != nil {
		return nil, err
	}
	if ev != nil && rt.recordEquivocationEvidenceLocked(*ev) {
		return []nex.EquivocationEvidence{ev.Clone()}, nil
	}
	return nil, nil
}

func (rt *bftAuthorityRuntime) observeCommitDirectLocked(c nex.EpochCommit) ([]nex.EquivocationEvidence, error) {
	var found []nex.EquivocationEvidence
	if ev, err := rt.detector.ObserveQC(c.PrepareQC); err == nil && ev != nil && rt.recordEquivocationEvidenceLocked(*ev) {
		found = append(found, ev.Clone())
	}
	if ev, err := rt.detector.ObserveQC(c.QC()); err == nil && ev != nil && rt.recordEquivocationEvidenceLocked(*ev) {
		found = append(found, ev.Clone())
	}
	for _, prev := range rt.commitsByH[c.Height] {
		if evs, err := nex.DetectConflictingCommits(rt.authorities, prev, c); err == nil {
			for _, ev := range evs {
				if rt.recordEquivocationEvidenceLocked(ev) {
					found = append(found, ev.Clone())
				}
			}
		}
	}
	rt.commitsByH[c.Height] = append(rt.commitsByH[c.Height], c.Clone())
	return found, nil
}

func (e *BFTAuthorityEngine) observeStatusLocked(st *BFTAuthorityStatusResponse, now time.Time) ([]nex.EquivocationEvidence, error) {
	if st == nil {
		return nil, nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	rt := e.rt
	var found []nex.EquivocationEvidence
	if st.PendingProposal != nil {
		evs, _ := rt.observeProposalDirectLocked(*st.PendingProposal)
		found = append(found, evs...)
	}
	if st.LockedQC != nil {
		evs, _ := rt.observeQCDirectLocked(*st.LockedQC)
		found = append(found, evs...)
	}
	if st.PendingPrepareQC != nil {
		evs, _ := rt.observeQCDirectLocked(*st.PendingPrepareQC)
		found = append(found, evs...)
	}
	for _, ev := range st.Equivocations {
		if nex.VerifyEquivocation(rt.authorities, ev) == nil && rt.recordEquivocationEvidenceLocked(ev) {
			found = append(found, ev.Clone())
		}
	}
	for _, ev := range found {
		evCopy := ev.Clone()
		_ = rt.persistRecordLocked(bftWALRecord{Op: "equivocation", Evidence: &evCopy}, now)
	}
	return found, nil
}

func (e *BFTAuthorityEngine) emitNewHazards(ctx context.Context, client SidecarClient, swarmID string, candidates []nex.EquivocationEvidence, mcpCalls *int) (int, error) {
	emitted := 0
	var firstErr error
	for _, ev := range candidates {
		e.mu.Lock()
		already := e.rt != nil && e.rt.emittedHazards[ev.ProofHash]
		clusterID := ""
		if e.rt != nil {
			clusterID = e.rt.clusterID
		}
		e.mu.Unlock()
		if already {
			continue
		}
		args := map[string]any{
			"swarm_id":       swarmID,
			"kind":           "hazard",
			"domain":         "bft-consensus",
			"title":          fmt.Sprintf("BFT Equivocation (%s) by %s at view=%d height=%d", ev.Kind, shortHex(ev.AuthorityID), ev.View, ev.Height),
			"body":           formatEquivocationHazardBody(ev, clusterID),
			"evidence_ref":   ev.ProofHash,
			"notify_channel": "hazards",
		}
		*mcpCalls++
		if _, err := client.CallMCP(ctx, "nex_blackboard_put", args); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		emitted++
		e.mu.Lock()
		if e.rt != nil {
			e.rt.emittedHazards[ev.ProofHash] = true
			evCopy := ev.Clone()
			_ = e.rt.persistRecordLocked(bftWALRecord{Op: "hazard_emitted", Evidence: &evCopy}, e.now())
		}
		e.mu.Unlock()
	}
	return emitted, firstErr
}

func (e *BFTAuthorityEngine) handlePropose(
	ctx context.Context,
	client SidecarClient,
	swarmID string,
	in BFTAuthorityInput,
	status *BFTAuthorityStatusResponse,
	now time.Time,
	hazards []nex.EquivocationEvidence,
) (BFTAuthorityReport, string, []nex.EquivocationEvidence, error) {
	tmpl := in.Proposal
	if tmpl == nil {
		if client == nil || swarmID == "" {
			return e.snapshotReport(swarmID, "error"), "error", hazards, errors.New("proposal template or sidecar client required for propose")
		}
		reqAction := "next"
		e.mu.Lock()
		_, hasLocalLock := e.rt.signer.LockedQC()
		e.mu.Unlock()
		if in.LockedOnly || (hasLocalLock && in.Checkpoint == nil && in.StateRoot == "" && in.PayloadHash == "") {
			reqAction = "next_locked"
		}
		var partialProp *nex.ConsensusProposal
		if reqAction == "next" && (in.StateRoot != "" || in.PayloadHash != "") {
			partialProp = &nex.ConsensusProposal{StateRoot: in.StateRoot, PayloadHash: in.PayloadHash, TimestampUTC: now}
		}
		var propResp BFTAuthorityProposalResponse
		path := "/api/swarms/" + url.PathEscape(swarmID) + "/authority/proposal"
		if err := client.PostJSON(ctx, path, BFTAuthorityProposalRequest{
			Action:     reqAction,
			Proposal:   partialProp,
			Checkpoint: in.Checkpoint,
			View:       in.View,
		}, &propResp); err != nil {
			return e.snapshotReport(swarmID, "proposal_fetch_failed"), "proposal_fetch_failed", hazards, err
		}
		if propResp.Proposal == nil {
			return e.snapshotReport(swarmID, "proposal_fetch_failed"), "proposal_fetch_failed", hazards, errors.New("sidecar returned nil proposal template")
		}
		tmpl = propResp.Proposal
	}

	e.mu.Lock()
	rt := e.rt
	signed, err := rt.signer.SignProposal(*tmpl)
	if err != nil {
		act := classifyRefusalAction(err)
		rep := e.snapshotReportLocked(swarmID, act)
		rep.RefusalReason = err.Error()
		e.mu.Unlock()
		return rep, act, hazards, err
	}
	propCopy := signed.Clone()
	rt.state.SignedProposals = append(rt.state.SignedProposals, signed.Clone())
	evs, _ := rt.observeProposalDirectLocked(signed)
	hazards = append(hazards, evs...)
	if err := rt.persistRecordLocked(bftWALRecord{Op: "sign_proposal", Proposal: &propCopy}, now); err != nil {
		e.mu.Unlock()
		return e.snapshotReport(swarmID, "persist_failed"), "persist_failed", hazards, err
	}
	rep := e.snapshotReportLocked(swarmID, "proposed")
	rep.SignedProposal = &propCopy
	e.mu.Unlock()

	if derefOr(in.SubmitToSidecar, client != nil && swarmID != "") {
		if client == nil || swarmID == "" {
			return rep, "error", hazards, errors.New("sidecar client and swarm_id required to submit proposal")
		}
		var subResp BFTAuthorityProposalResponse
		path := "/api/swarms/" + url.PathEscape(swarmID) + "/authority/proposal"
		if err := client.PostJSON(ctx, path, BFTAuthorityProposalRequest{Action: "submit", Proposal: &propCopy}, &subResp); err != nil {
			return rep, "proposal_submit_failed", hazards, err
		}
		rep.ProposalResp = &subResp
	}
	_ = status
	return rep, "proposed", hazards, nil
}

func (e *BFTAuthorityEngine) handleVotePrepare(
	ctx context.Context,
	client SidecarClient,
	swarmID string,
	in BFTAuthorityInput,
	status *BFTAuthorityStatusResponse,
	now time.Time,
	hazards []nex.EquivocationEvidence,
) (BFTAuthorityReport, string, []nex.EquivocationEvidence, error) {
	prop := in.Proposal
	if prop == nil && status != nil {
		prop = status.PendingProposal
	}
	if prop == nil && client != nil && swarmID != "" {
		if st, err := fetchBFTAuthorityStatus(ctx, client, swarmID); err == nil {
			status = st
			prop = st.PendingProposal
		}
	}
	if prop == nil {
		return e.snapshotReport(swarmID, "no_pending_proposal"), "no_pending_proposal", hazards, errors.New("no proposal provided or pending on authority status")
	}

	e.mu.Lock()
	rt := e.rt
	evs, obsErr := rt.observeProposalDirectLocked(*prop)
	hazards = append(hazards, evs...)
	for _, ev := range evs {
		evCopy := ev.Clone()
		_ = rt.persistRecordLocked(bftWALRecord{Op: "equivocation", Evidence: &evCopy}, now)
	}
	if len(evs) > 0 {
		rep := e.snapshotReportLocked(swarmID, "refused_equivocation")
		rep.RefusalReason = fmt.Sprintf("proposal equivocation detected by %s", evs[0].AuthorityID)
		e.mu.Unlock()
		return rep, "refused_equivocation", hazards, &nex.EquivocationError{Evidence: evs[0]}
	}
	if obsErr != nil {
		rep := e.snapshotReportLocked(swarmID, "refused")
		rep.RefusalReason = obsErr.Error()
		e.mu.Unlock()
		return rep, "refused", hazards, obsErr
	}

	slotKey := fmt.Sprintf("%d:%d", prop.View, prop.Height)
	_, alreadyPrepared := rt.preparedSlots[slotKey]
	vote, err := rt.signer.VotePrepare(*prop)
	if err != nil {
		act := classifyRefusalAction(err)
		rep := e.snapshotReportLocked(swarmID, act)
		rep.RefusalReason = err.Error()
		e.mu.Unlock()
		return rep, act, hazards, err
	}
	propCopy := prop.Clone()
	voteCopy := vote.Clone()
	if !alreadyPrepared {
		rt.recordPreparedVoteLocked(vote)
		if vevs, _ := rt.observeVoteDirectLocked(vote); len(vevs) > 0 {
			hazards = append(hazards, vevs...)
		}
		if err := rt.persistRecordLocked(bftWALRecord{Op: "vote_prepare", Proposal: &propCopy}, now); err != nil {
			e.mu.Unlock()
			return e.snapshotReport(swarmID, "persist_failed"), "persist_failed", hazards, err
		}
	}
	rep := e.snapshotReportLocked(swarmID, "voted_prepare")
	rep.SignedVote = &voteCopy
	e.mu.Unlock()

	if derefOr(in.SubmitToSidecar, client != nil && swarmID != "") {
		if client == nil || swarmID == "" {
			return rep, "error", hazards, errors.New("sidecar client and swarm_id required to submit vote")
		}
		var voteResp BFTAuthorityVoteResponse
		path := "/api/swarms/" + url.PathEscape(swarmID) + "/authority/vote"
		if err := client.PostJSON(ctx, path, BFTAuthorityVoteRequest{Action: "vote", Vote: &voteCopy}, &voteResp); err != nil {
			return rep, "vote_submit_failed", hazards, err
		}
		rep.VoteResp = &voteResp
		hazards = e.ingestVoteResponseLocked(&rep, &voteResp, now, hazards)
	}
	return rep, "voted_prepare", hazards, nil
}

func (e *BFTAuthorityEngine) handleVoteCommit(
	ctx context.Context,
	client SidecarClient,
	swarmID string,
	in BFTAuthorityInput,
	status *BFTAuthorityStatusResponse,
	now time.Time,
	hazards []nex.EquivocationEvidence,
) (BFTAuthorityReport, string, []nex.EquivocationEvidence, error) {
	prepQC := in.PrepareQC
	if prepQC == nil && status != nil {
		prepQC = status.PendingPrepareQC
	}
	if prepQC == nil && client != nil && swarmID != "" {
		if st, err := fetchBFTAuthorityStatus(ctx, client, swarmID); err == nil {
			status = st
			prepQC = st.PendingPrepareQC
		}
	}
	if prepQC == nil {
		return e.snapshotReport(swarmID, "no_prepare_qc"), "no_prepare_qc", hazards, errors.New("no prepare_qc provided or pending on authority status")
	}

	e.mu.Lock()
	rt := e.rt
	evs, obsErr := rt.observeQCDirectLocked(*prepQC)
	hazards = append(hazards, evs...)
	for _, ev := range evs {
		evCopy := ev.Clone()
		_ = rt.persistRecordLocked(bftWALRecord{Op: "equivocation", Evidence: &evCopy}, now)
	}
	if len(evs) > 0 {
		rep := e.snapshotReportLocked(swarmID, "refused_equivocation")
		rep.RefusalReason = fmt.Sprintf("prepare_qc equivocation detected by %s", evs[0].AuthorityID)
		e.mu.Unlock()
		return rep, "refused_equivocation", hazards, &nex.EquivocationError{Evidence: evs[0]}
	}
	if obsErr != nil {
		rep := e.snapshotReportLocked(swarmID, "refused")
		rep.RefusalReason = obsErr.Error()
		e.mu.Unlock()
		return rep, "refused", hazards, obsErr
	}

	slotKey := fmt.Sprintf("%d:%d", prepQC.View, prepQC.Height)
	_, alreadyCommitted := rt.commitSlots[slotKey]
	vote, err := rt.signer.VoteCommit(*prepQC)
	if err != nil {
		act := classifyRefusalAction(err)
		rep := e.snapshotReportLocked(swarmID, act)
		rep.RefusalReason = err.Error()
		e.mu.Unlock()
		return rep, act, hazards, err
	}
	qcCopy := prepQC.Clone()
	voteCopy := vote.Clone()
	if !alreadyCommitted {
		rt.recordCommitVoteLocked(vote)
		if vevs, _ := rt.observeVoteDirectLocked(vote); len(vevs) > 0 {
			hazards = append(hazards, vevs...)
		}
		if err := rt.persistRecordLocked(bftWALRecord{Op: "vote_commit", PrepareQC: &qcCopy}, now); err != nil {
			e.mu.Unlock()
			return e.snapshotReport(swarmID, "persist_failed"), "persist_failed", hazards, err
		}
	}
	rep := e.snapshotReportLocked(swarmID, "voted_commit")
	rep.SignedVote = &voteCopy
	e.mu.Unlock()

	if derefOr(in.SubmitToSidecar, client != nil && swarmID != "") {
		if client == nil || swarmID == "" {
			return rep, "error", hazards, errors.New("sidecar client and swarm_id required to submit commit vote")
		}
		var voteResp BFTAuthorityVoteResponse
		path := "/api/swarms/" + url.PathEscape(swarmID) + "/authority/vote"
		if err := client.PostJSON(ctx, path, BFTAuthorityVoteRequest{Action: "vote", Vote: &voteCopy}, &voteResp); err != nil {
			return rep, "vote_submit_failed", hazards, err
		}
		rep.VoteResp = &voteResp
		hazards = e.ingestVoteResponseLocked(&rep, &voteResp, now, hazards)
		if voteResp.Committed && voteResp.EpochCommit != nil {
			return rep, "committed", hazards, nil
		}
	}
	return rep, "voted_commit", hazards, nil
}

func (e *BFTAuthorityEngine) handleSubmitPrepareQC(
	ctx context.Context,
	client SidecarClient,
	swarmID string,
	in BFTAuthorityInput,
	now time.Time,
	hazards []nex.EquivocationEvidence,
) (BFTAuthorityReport, string, []nex.EquivocationEvidence, error) {
	if in.PrepareQC == nil {
		return e.snapshotReport(swarmID, "error"), "error", hazards, errors.New("prepare_qc is required for submit_prepare_qc")
	}
	e.mu.Lock()
	evs, obsErr := e.rt.observeQCDirectLocked(*in.PrepareQC)
	hazards = append(hazards, evs...)
	qcCopy := in.PrepareQC.Clone()
	if obsErr == nil {
		_ = e.rt.persistRecordLocked(bftWALRecord{Op: "observe_qc", QC: &qcCopy}, now)
	}
	rep := e.snapshotReportLocked(swarmID, "submitted_prepare_qc")
	e.mu.Unlock()
	if obsErr != nil {
		return rep, "refused", hazards, obsErr
	}
	if client == nil || swarmID == "" {
		return rep, "error", hazards, errors.New("sidecar client and swarm_id required for submit_prepare_qc")
	}
	var voteResp BFTAuthorityVoteResponse
	path := "/api/swarms/" + url.PathEscape(swarmID) + "/authority/vote"
	if err := client.PostJSON(ctx, path, BFTAuthorityVoteRequest{Action: "prepare_qc", PrepareQC: &qcCopy}, &voteResp); err != nil {
		return rep, "prepare_qc_submit_failed", hazards, err
	}
	rep.VoteResp = &voteResp
	hazards = e.ingestVoteResponseLocked(&rep, &voteResp, now, hazards)
	return rep, "submitted_prepare_qc", hazards, nil
}

func (e *BFTAuthorityEngine) ingestVoteResponseLocked(rep *BFTAuthorityReport, resp *BFTAuthorityVoteResponse, now time.Time, hazards []nex.EquivocationEvidence) []nex.EquivocationEvidence {
	e.mu.Lock()
	defer e.mu.Unlock()
	rt := e.rt
	if resp.QC != nil {
		qc := resp.QC.Clone()
		rep.FormedQC = &qc
		if evs, err := rt.observeQCDirectLocked(qc); err == nil {
			hazards = append(hazards, evs...)
		}
		_ = rt.persistRecordLocked(bftWALRecord{Op: "observe_qc", QC: &qc}, now)
	}
	if resp.Committed && resp.EpochCommit != nil {
		cm := resp.EpochCommit.Clone()
		rep.EpochCommit = &cm
		if evs, err := rt.observeCommitDirectLocked(cm); err == nil {
			hazards = append(hazards, evs...)
		}
		if rt.signer.ObserveCommit(cm) == nil {
			rt.state.ObservedCommits = append(rt.state.ObservedCommits, cm.Clone())
			_ = rt.persistRecordLocked(bftWALRecord{Op: "observe_commit", Commit: &cm}, now)
		}
	}
	for _, ev := range resp.Equivocations {
		if nex.VerifyEquivocation(rt.authorities, ev) == nil && rt.recordEquivocationEvidenceLocked(ev) {
			evCopy := ev.Clone()
			hazards = append(hazards, evCopy)
			_ = rt.persistRecordLocked(bftWALRecord{Op: "equivocation", Evidence: &evCopy}, now)
		}
	}
	updated := e.snapshotReportLocked(rep.SwarmID, rep.Action)
	updated.SignedProposal, updated.SignedVote, updated.SignedViewChange = rep.SignedProposal, rep.SignedVote, rep.SignedViewChange
	updated.FormedQC, updated.EpochCommit, updated.VoteResp = rep.FormedQC, rep.EpochCommit, rep.VoteResp
	*rep = updated
	return hazards
}

func (e *BFTAuthorityEngine) handleViewChange(
	ctx context.Context,
	client SidecarClient,
	swarmID string,
	in BFTAuthorityInput,
	now time.Time,
	hazards []nex.EquivocationEvidence,
) (BFTAuthorityReport, string, []nex.EquivocationEvidence, error) {
	e.mu.Lock()
	rt := e.rt
	newView := in.NewView
	if newView == 0 {
		newView = rt.signer.HighestView() + 1
	}
	vc, err := rt.signer.SignViewChange(newView)
	if err != nil {
		act := classifyRefusalAction(err)
		rep := e.snapshotReportLocked(swarmID, act)
		rep.RefusalReason = err.Error()
		e.mu.Unlock()
		return rep, act, hazards, err
	}
	vcCopy := vc.Clone()
	rt.state.ViewChangeVotes = append(rt.state.ViewChangeVotes, vcCopy.Clone())
	if err := rt.persistRecordLocked(bftWALRecord{Op: "view_change", NewView: newView, ViewChange: &vcCopy}, now); err != nil {
		e.mu.Unlock()
		return e.snapshotReport(swarmID, "persist_failed"), "persist_failed", hazards, err
	}
	rep := e.snapshotReportLocked(swarmID, "view_change_signed")
	rep.SignedViewChange = &vcCopy
	e.mu.Unlock()

	if derefOr(in.SubmitToSidecar, client != nil && swarmID != "") {
		if client == nil || swarmID == "" {
			return rep, "error", hazards, errors.New("sidecar client and swarm_id required for view-change")
		}
		var vcResp BFTAuthorityViewChangeResponse
		path := "/api/swarms/" + url.PathEscape(swarmID) + "/authority/view-change"
		if err := client.PostJSON(ctx, path, BFTAuthorityViewChangeRequest{Vote: &vcCopy, Advance: in.AdvanceView}, &vcResp); err != nil {
			return rep, "view_change_submit_failed", hazards, err
		}
		rep.ViewChangeResp = &vcResp
		if vcResp.LockedQC != nil {
			e.mu.Lock()
			if evs, obsErr := e.rt.observeQCDirectLocked(*vcResp.LockedQC); obsErr == nil && len(evs) > 0 {
				hazards = append(hazards, evs...)
				for _, ev := range evs {
					evCopy := ev.Clone()
					_ = e.rt.persistRecordLocked(bftWALRecord{Op: "equivocation", Evidence: &evCopy}, now)
				}
			}
			e.mu.Unlock()
		}
		if vcResp.Advanced {
			rep.Action = "view_advanced"
			return rep, "view_advanced", hazards, nil
		}
	}
	return rep, "view_change_signed", hazards, nil
}

func (e *BFTAuthorityEngine) handleObserveCommit(in BFTAuthorityInput, now time.Time, hazards []nex.EquivocationEvidence) (BFTAuthorityReport, string, []nex.EquivocationEvidence, error) {
	commit := in.EpochCommit
	if commit == nil && in.CertifiedCheckpoint != nil {
		c := in.CertifiedCheckpoint.Commit
		commit = &c
	}
	if commit == nil {
		return e.snapshotReport(in.SwarmID, "error"), "error", hazards, errors.New("epoch_commit is required for observe_commit")
	}

	e.mu.Lock()
	rt := e.rt
	evs, _ := rt.observeCommitDirectLocked(*commit)
	hazards = append(hazards, evs...)
	for _, ev := range evs {
		evCopy := ev.Clone()
		_ = rt.persistRecordLocked(bftWALRecord{Op: "equivocation", Evidence: &evCopy}, now)
	}
	if err := rt.signer.ObserveCommit(*commit); err != nil {
		act := classifyRefusalAction(err)
		rep := e.snapshotReportLocked(in.SwarmID, act)
		rep.RefusalReason = err.Error()
		e.mu.Unlock()
		return rep, act, hazards, err
	}
	cmCopy := commit.Clone()
	rt.state.ObservedCommits = append(rt.state.ObservedCommits, cmCopy.Clone())
	if err := rt.persistRecordLocked(bftWALRecord{Op: "observe_commit", Commit: &cmCopy}, now); err != nil {
		e.mu.Unlock()
		return e.snapshotReport(in.SwarmID, "persist_failed"), "persist_failed", hazards, err
	}
	rep := e.snapshotReportLocked(in.SwarmID, "commit_observed")
	rep.EpochCommit = &cmCopy
	e.mu.Unlock()
	return rep, "commit_observed", hazards, nil
}

func (e *BFTAuthorityEngine) handleObserveBatch(swarmID string, in BFTAuthorityInput, now time.Time, hazards []nex.EquivocationEvidence) (BFTAuthorityReport, string, []nex.EquivocationEvidence, error) {
	e.mu.Lock()
	rt := e.rt
	var firstObsErr error
	for i := range in.ObserveProposals {
		p := in.ObserveProposals[i].Clone()
		evs, err := rt.observeProposalDirectLocked(p)
		hazards = append(hazards, evs...)
		if err != nil {
			if firstObsErr == nil {
				firstObsErr = err
			}
			continue
		}
		_ = rt.persistRecordLocked(bftWALRecord{Op: "observe_proposal", Proposal: &p}, now)
	}
	for i := range in.ObserveVotes {
		v := in.ObserveVotes[i].Clone()
		evs, err := rt.observeVoteDirectLocked(v)
		hazards = append(hazards, evs...)
		if err != nil {
			if firstObsErr == nil {
				firstObsErr = err
			}
			continue
		}
		_ = rt.persistRecordLocked(bftWALRecord{Op: "observe_vote", Vote: &v}, now)
	}
	for i := range in.ObserveQCs {
		qc := in.ObserveQCs[i].Clone()
		evs, err := rt.observeQCDirectLocked(qc)
		hazards = append(hazards, evs...)
		if err != nil {
			if firstObsErr == nil {
				firstObsErr = err
			}
			continue
		}
		_ = rt.persistRecordLocked(bftWALRecord{Op: "observe_qc", QC: &qc}, now)
	}
	for i := range in.ObserveCommits {
		cm := in.ObserveCommits[i].Clone()
		if err := nex.VerifyEpochCommit(rt.authorities, cm); err != nil {
			if firstObsErr == nil {
				firstObsErr = err
			}
			continue
		}
		evs, _ := rt.observeCommitDirectLocked(cm)
		hazards = append(hazards, evs...)
		if cm.Height == rt.signer.CommittedHeight()+1 {
			if rt.signer.ObserveCommit(cm) == nil {
				rt.state.ObservedCommits = append(rt.state.ObservedCommits, cm.Clone())
				_ = rt.persistRecordLocked(bftWALRecord{Op: "observe_commit", Commit: &cm}, now)
			}
		}
	}
	for _, ev := range hazards {
		evCopy := ev.Clone()
		_ = rt.persistRecordLocked(bftWALRecord{Op: "equivocation", Evidence: &evCopy}, now)
	}
	act := "observed"
	if len(hazards) > 0 {
		act = "equivocation_detected"
	} else if firstObsErr != nil {
		act = "refused"
	}
	rep := e.snapshotReportLocked(swarmID, act)
	e.mu.Unlock()
	if len(hazards) == 0 && firstObsErr != nil {
		return rep, act, hazards, firstObsErr
	}
	return rep, act, hazards, nil
}

func (e *BFTAuthorityEngine) handleCheckpoint(
	ctx context.Context,
	client SidecarClient,
	swarmID string,
	in BFTAuthorityInput,
	now time.Time,
	hazards []nex.EquivocationEvidence,
) (BFTAuthorityReport, string, []nex.EquivocationEvidence, error) {
	if client == nil || swarmID == "" {
		return e.snapshotReport(swarmID, "error"), "error", hazards, errors.New("sidecar client and swarm_id required for checkpoint")
	}
	kind := firstNonEmpty(strings.ToLower(strings.TrimSpace(in.CheckpointKind)), defaultBFTCheckpointKd)
	if in.CertifiedCheckpoint != nil {
		e.mu.Lock()
		evs, _ := e.rt.observeCommitDirectLocked(in.CertifiedCheckpoint.Commit)
		hazards = append(hazards, evs...)
		err := nex.VerifyEpochCommit(e.rt.authorities, in.CertifiedCheckpoint.Commit)
		e.mu.Unlock()
		if err != nil {
			return e.snapshotReport(swarmID, "refused"), "refused", hazards, fmt.Errorf("invalid certified checkpoint commit: %w", err)
		}
		if _, _, err := nex.ComputeCheckpointPayloadHash(in.CertifiedCheckpoint.Payload); err != nil {
			return e.snapshotReport(swarmID, "refused"), "refused", hazards, fmt.Errorf("invalid checkpoint payload: %w", err)
		}
	}
	reqBody := BFTAuthorityCheckpointRequest{
		Kind:        kind,
		TaskName:    strings.TrimSpace(in.TaskName),
		GateID:      strings.TrimSpace(in.GateID),
		Checkpoint:  in.CertifiedCheckpoint,
		EpochCommit: in.EpochCommit,
	}
	var cpResp BFTAuthorityCheckpointResponse
	path := "/api/swarms/" + url.PathEscape(swarmID) + "/authority/checkpoint"
	if err := client.PostJSON(ctx, path, reqBody, &cpResp); err != nil {
		return e.snapshotReport(swarmID, "checkpoint_failed"), "checkpoint_failed", hazards, err
	}
	if in.CertifiedCheckpoint != nil {
		e.mu.Lock()
		if in.CertifiedCheckpoint.Commit.Height == e.rt.signer.CommittedHeight()+1 {
			if e.rt.signer.ObserveCommit(in.CertifiedCheckpoint.Commit) == nil {
				cmCopy := in.CertifiedCheckpoint.Commit.Clone()
				e.rt.state.ObservedCommits = append(e.rt.state.ObservedCommits, cmCopy.Clone())
				_ = e.rt.persistRecordLocked(bftWALRecord{Op: "observe_commit", Commit: &cmCopy}, now)
			}
		}
		e.mu.Unlock()
	}
	rep := e.snapshotReport(swarmID, "checkpoint_anchored")
	rep.CheckpointResp = &cpResp
	return rep, "checkpoint_anchored", hazards, nil
}

func (e *BFTAuthorityEngine) handleStep(
	ctx context.Context,
	client SidecarClient,
	swarmID string,
	in BFTAuthorityInput,
	status *BFTAuthorityStatusResponse,
	now time.Time,
	hazards []nex.EquivocationEvidence,
) (BFTAuthorityReport, string, []nex.EquivocationEvidence, error) {
	if status == nil {
		return e.snapshotReport(swarmID, "error"), "error", hazards, errors.New("status required for step")
	}
	if in.EpochCommit != nil {
		rep, act, hz, err := e.handleObserveCommit(in, now, hazards)
		hazards = hz
		if err != nil {
			return rep, act, hazards, err
		}
	}
	if status.PendingPrepareQC != nil {
		slotKey := fmt.Sprintf("%d:%d", status.PendingPrepareQC.View, status.PendingPrepareQC.Height)
		e.mu.Lock()
		_, alreadyCommitted := e.rt.commitSlots[slotKey]
		e.mu.Unlock()
		if !alreadyCommitted {
			rep, act, hz, err := e.handleVoteCommit(ctx, client, swarmID, in, status, now, hazards)
			rep.Status = status
			return rep, act, hz, err
		}
		rep := e.snapshotReport(swarmID, "idle")
		rep.Status = status
		return rep, "idle", hazards, nil
	}
	if status.PendingProposal != nil {
		slotKey := fmt.Sprintf("%d:%d", status.PendingProposal.View, status.PendingProposal.Height)
		e.mu.Lock()
		_, alreadyPrepared := e.rt.preparedSlots[slotKey]
		e.mu.Unlock()
		if !alreadyPrepared {
			rep, act, hz, err := e.handleVotePrepare(ctx, client, swarmID, in, status, now, hazards)
			if err == nil && rep.FormedQC != nil {
				in2 := in
				in2.PrepareQC = rep.FormedQC
				return e.handleVoteCommit(ctx, client, swarmID, in2, status, now, hz)
			}
			rep.Status = status
			return rep, act, hz, err
		}
		rep := e.snapshotReport(swarmID, "idle")
		rep.Status = status
		return rep, "idle", hazards, nil
	}
	e.mu.Lock()
	leader, lErr := e.rt.authorities.LeaderForView(status.CurrentView)
	isLeader := lErr == nil && leader.ID == e.rt.authorityID
	_, hasLock := e.rt.signer.LockedQC()
	e.mu.Unlock()

	if isLeader && (hasLock || in.Checkpoint != nil || (in.StateRoot != "" && in.PayloadHash != "")) {
		rep, act, hz, err := e.handlePropose(ctx, client, swarmID, in, status, now, hazards)
		if err != nil || rep.SignedProposal == nil {
			rep.Status = status
			return rep, act, hz, err
		}
		inPrep := in
		inPrep.Proposal = rep.SignedProposal
		vRep, vAct, hz2, vErr := e.handleVotePrepare(ctx, client, swarmID, inPrep, status, now, hz)
		if vErr == nil && vRep.FormedQC != nil {
			inCommit := in
			inCommit.PrepareQC = vRep.FormedQC
			cRep, cAct, hz3, cErr := e.handleVoteCommit(ctx, client, swarmID, inCommit, status, now, hz2)
			cRep.SignedProposal = rep.SignedProposal
			cRep.ProposalResp = rep.ProposalResp
			cRep.Status = status
			return cRep, cAct, hz3, cErr
		}
		vRep.SignedProposal = rep.SignedProposal
		vRep.ProposalResp = rep.ProposalResp
		vRep.Status = status
		return vRep, vAct, hz2, vErr
	}

	rep := e.snapshotReport(swarmID, "idle")
	rep.Status = status
	if len(hazards) > 0 {
		return rep, "equivocation_detected", hazards, nil
	}
	return rep, "idle", hazards, nil
}
