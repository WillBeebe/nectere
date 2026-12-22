package commitment

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/nex"
)

type ResolveProtocols interface {
	View(string) (nex.ProtocolV3DerivedIndex, error)
	ExportSignedBytes(string) ([]byte, []byte, []byte, []byte, error)
	Finalize(string, nex.Public, nex.TaskTerminalBindingV3, *nex.CausalSoDProofBundle, nex.TrustedSoDContextV3) (nex.ProtocolV3DerivedIndex, error)
	ExportBundle(string) (nex.ProtocolV3EvidenceBundle, error)
}

type ResolveCoordination interface {
	Finalize(nex.TaskLease, string, uint64) (nex.TaskResult, error)
	ExportHandoffV3(nex.TaskClaimV3, string, nex.TrustedSoDContextV3) (nex.TaskHandoffV3, error)
}

type ResolveGoals interface {
	Task(goalID, taskID string) (nex.TaskSpec, error)
}

type ResolveArtifacts interface {
	Put([]byte, string) (nex.ArtifactRef, error)
}

type ClaimReader interface {
	Claim(string) (nex.ClaimRequest, []byte, bool)
}

type TaskCompleter interface {
	CompleteTask(string, nex.TaskOutcome, string) ([]string, error)
}

// ResolveAdapter receives already leased stores and operation-scoped signing
// capabilities. The facade owns reservations, locks and store release.
type ResolveAdapter struct {
	Protocols    ResolveProtocols
	Coordination ResolveCoordination
	Goals        ResolveGoals
	Artifacts    ResolveArtifacts
	Claims       ClaimReader
	Complete     TaskCompleter
	// Optional explicit required-method hash & extra EvidenceManifest claims (e.g. verify_receipt).
	MethodHash     string
	ManifestClaims []string
	// Called after the signed settlement and handoff pin check.
	Observe                       func(nex.TaskHandoffV3, string, string)
	Coordinator, Worker, Resolver Signer
}

func findParticipantByID(participants []nex.Public, id string) (nex.Public, bool) {
	for _, p := range participants {
		if p.ID() == id {
			return p, true
		}
	}
	return nex.Public{}, false
}

func (a ResolveAdapter) CommitResolve(req lifecycle.ResolveCommit) (lifecycle.ResolveReceipt, error) {
	var receipt lifecycle.ResolveReceipt
	if a.Protocols == nil || a.Coordination == nil || a.Claims == nil {
		return receipt, fmt.Errorf("resolve adapter requires protocol, coordination and claim stores")
	}

	rawSpec, rawTranscript, _, rawSoD, err := a.Protocols.ExportSignedBytes(req.ProtocolID)
	if err != nil {
		return receipt, fmt.Errorf("export V3 protocol %q: %w", req.ProtocolID, err)
	}
	spec, err := nex.DecodeProtocolSpecV3Strict(rawSpec)
	if err != nil {
		return receipt, fmt.Errorf("decode V3 spec %q: %w", req.ProtocolID, err)
	}
	specDigest, err := spec.Digest()
	if err != nil {
		return receipt, err
	}
	var exec nex.ProtocolV3Transcript
	if len(rawTranscript) > 0 {
		exec, err = nex.DecodeProtocolV3TranscriptStrict(rawTranscript)
		if err != nil {
			return receipt, fmt.Errorf("decode V3 transcript %q: %w", req.ProtocolID, err)
		}
	} else {
		exec = nex.ProtocolV3Transcript{ProtocolID: req.ProtocolID}
	}
	trDigest, err := nex.ComputeProtocolV3TranscriptDigest(spec, exec)
	if err != nil {
		return receipt, err
	}
	var sodProof *nex.CausalSoDProofBundle
	if len(rawSoD) > 0 {
		var dec nex.CausalSoDProofBundle
		if err := nex.DecodeStrictJSON(rawSoD, nex.MaxWireBundleBytes, &dec); err == nil {
			sodProof = &dec
		}
	}

	authID := resolveNonEmpty(req.CoordinatorID, req.ResolverID)
	authorityPub, ok := findParticipantByID(spec.Participants, authID)
	if !ok {
		return receipt, fmt.Errorf("authority %q missing from V3 protocol participants", authID)
	}

	var terminal nex.TaskTerminalBindingV3
	if req.Outcome == "incomplete" || req.CloseIncomplete {
		if a.Coordinator == nil {
			return receipt, fmt.Errorf("coordinator incomplete signer missing")
		}
		coordV3, ok := a.Coordinator.(SignerV3)
		if !ok {
			return receipt, fmt.Errorf("resolve adapter requires V3 coordinator signer capability")
		}
		receipt.FinalizeHeight = req.ReturnByHeight
		var namedArts []nex.NamedArtifact
		var taskArts []nex.TaskArtifact
		slots := make([]string, 0, len(req.Artifacts))
		for slot := range req.Artifacts {
			slots = append(slots, slot)
		}
		sort.Strings(slots)
		for _, slot := range slots {
			ref := req.Artifacts[slot]
			namedArts = append(namedArts, nex.NamedArtifact{Name: slot, Ref: ref})
			taskArts = append(taskArts, nex.TaskArtifact{Slot: slot, Digest: ref.Digest})
		}
		if len(namedArts) == 0 && strings.TrimSpace(req.PartialNote) != "" {
			if a.Artifacts == nil {
				return receipt, fmt.Errorf("incomplete partial note requires artifact store")
			}
			ref, err := a.Artifacts.Put([]byte(req.PartialNote), "text/markdown")
			if err != nil {
				return lifecycle.ResolveReceipt{}, err
			}
			slot := "partial"
			if len(req.FailureOutputs) > 0 {
				slot = req.FailureOutputs[0]
			}
			receipt.AddedPartialSlot, receipt.AddedPartialRef = slot, ref
			namedArts = append(namedArts, nex.NamedArtifact{Name: slot, Ref: ref})
			taskArts = append(taskArts, nex.TaskArtifact{Slot: slot, Digest: ref.Digest})
		}
		terminal, err = coordV3.SignTaskTerminalBindingV3(nex.TaskTerminalBindingV3{
			GoalID:              req.Lease.GoalID,
			TaskID:              req.TaskID,
			AuthorityID:         authorityPub.ID(),
			WorkerID:            req.WorkerID,
			ProtocolID:          req.ProtocolID,
			SpecDigest:          specDigest,
			TranscriptDigest:    trDigest,
			Generation:          req.Expected.Generation,
			FinalizedAtHeight:   receipt.FinalizeHeight,
			WorkOutcome:         nex.WorkUnreported,
			ResolutionOutcome:   "incomplete",
			Outcome:             nex.TaskIncomplete,
			ProtocolPhase:       "incomplete",
			IncompleteArtifacts: namedArts,
			Artifacts:           taskArts,
			ReasonHash:          nex.Hash(resolveNonEmpty(req.Reason, "closed incomplete at deadline")),
		})
		if err != nil {
			return lifecycle.ResolveReceipt{}, fmt.Errorf("sign TaskTerminalBindingV3(incomplete): %w", err)
		}
		receipt.IncompleteObligations = resolveMissingReviewers(spec, exec)
	} else {
		authSigner := a.Coordinator
		if authSigner == nil {
			authSigner = a.Resolver
		}
		if authSigner == nil {
			return receipt, fmt.Errorf("resolve authority signer required")
		}
		authV3, ok := authSigner.(SignerV3)
		if !ok {
			return receipt, fmt.Errorf("resolve adapter requires V3 authority signer capability")
		}
		h := req.AttemptHeight
		if h >= req.ReturnByHeight && req.ReturnByHeight > 1 {
			h = req.ReturnByHeight - 1
		}
		receipt.FinalizeHeight = h
		targetSlots, disposition := req.Outputs, req.Disposition
		taskOut := nex.TaskAccepted
		workOut := nex.WorkCompleted
		if req.Outcome != "accept" {
			targetSlots = req.FailureOutputs
			taskOut = nex.TaskRejected
			workOut = nex.WorkRejected
			if disposition == "" {
				disposition = nex.DispositionRetry
			}
		} else if disposition == "" {
			disposition = nex.DispositionContinue
		}

		outputBySlot := make(map[string]nex.ArtifactRef, len(req.Artifacts)+len(targetSlots))
		for slot, ref := range req.Artifacts {
			if ref.Digest == "" {
				continue
			}
			outputBySlot[slot] = ref
		}
		for _, slot := range targetSlots {
			if _, exists := outputBySlot[slot]; exists {
				continue
			}
			if req.PrimaryDigest != "" {
				outputBySlot[slot] = nex.ArtifactRef{
					Digest:    req.PrimaryDigest,
					Size:      1,
					MediaType: "application/octet-stream",
				}
			}
		}
		sortedSlots := make([]string, 0, len(outputBySlot))
		for slot := range outputBySlot {
			sortedSlots = append(sortedSlots, slot)
		}
		slices.Sort(sortedSlots)
		var manifestOutputs []nex.NamedArtifact
		var taskArts []nex.TaskArtifact
		if len(sortedSlots) > 0 {
			manifestOutputs = make([]nex.NamedArtifact, 0, len(sortedSlots))
			taskArts = make([]nex.TaskArtifact, 0, len(sortedSlots))
			for _, slot := range sortedSlots {
				ref := outputBySlot[slot]
				manifestOutputs = append(manifestOutputs, nex.NamedArtifact{Name: slot, Ref: ref})
				taskArts = append(taskArts, nex.TaskArtifact{Slot: slot, Digest: ref.Digest})
			}
		}

		var inputs []nex.NamedArtifact
		seenInputs := make(map[string]bool)
		appendInput := func(inputName, digest string) {
			if inputName == "" || digest == "" {
				return
			}
			key := inputName + "\x00" + digest
			if seenInputs[key] {
				return
			}
			seenInputs[key] = true
			inputs = append(inputs, nex.NamedArtifact{
				Name: inputName,
				Ref:  nex.ArtifactRef{Digest: digest, Size: 1, MediaType: "text/markdown"},
			})
		}
		if claimReq, _, ok := a.Claims.Claim(req.ProtocolID); ok {
			for _, dep := range claimReq.ResolvedDependencies {
				appendInput(dep.Input, dep.Digest)
			}
		}
		if a.Goals != nil {
			if taskSpec, gErr := a.Goals.Task(req.Lease.GoalID, req.TaskID); gErr == nil {
				for _, dep := range taskSpec.Dependencies {
					appendInput(dep.Input, dep.Digest)
				}
			}
		}

		selectedStageID, selectedReportDigest := "", ""
		if len(exec.Stages) > 0 && exec.Stages[0].Report != nil {
			selectedStageID = exec.Stages[0].StageID
			selectedReportDigest = exec.Stages[0].Report.Digest
		}

		terminal, err = authV3.SignTaskTerminalBindingV3(nex.TaskTerminalBindingV3{
			GoalID:               req.Lease.GoalID,
			TaskID:               req.TaskID,
			AuthorityID:          authorityPub.ID(),
			WorkerID:             req.WorkerID,
			ProtocolID:           req.ProtocolID,
			SpecDigest:           specDigest,
			TranscriptDigest:     trDigest,
			Generation:           req.Expected.Generation,
			FinalizedAtHeight:    h,
			SelectedStageID:      selectedStageID,
			SelectedReportDigest: selectedReportDigest,
			WorkOutcome:          workOut,
			ResolutionOutcome:    req.Outcome,
			Outcome:              taskOut,
			ProtocolPhase:        "complete",
			Disposition:          disposition,
			Manifest: &nex.EvidenceManifest{
				Inputs:     inputs,
				Outputs:    manifestOutputs,
				Claims:     resolveUniqueStrings(a.ManifestClaims),
				MethodHash: resolveNonEmpty(a.MethodHash, nex.Hash("nectere-swarm-resolve")),
			},
			Artifacts:            taskArts,
			SuccessorSpecDigests: resolveUniqueStrings(req.SuccessorSpecs),
			ReasonHash:           nex.Hash(resolveNonEmpty(req.Reason, "coordinator resolution")),
		})
		if err != nil {
			return lifecycle.ResolveReceipt{}, fmt.Errorf("sign TaskTerminalBindingV3: %w", err)
		}
	}

	idx, fErr := a.Protocols.Finalize(req.ProtocolID, authorityPub, terminal, sodProof, nex.TrustedSoDContextV3{})
	if fErr != nil {
		if errors.Is(fErr, nex.ErrOperationConflict) {
			if existing, bErr := a.Protocols.ExportBundle(req.ProtocolID); bErr == nil &&
				existing.Terminal.Outcome == terminal.Outcome &&
				existing.Terminal.ResolutionOutcome == terminal.ResolutionOutcome &&
				existing.Terminal.Disposition == terminal.Disposition {
				if curIdx, vErr := a.Protocols.View(req.ProtocolID); vErr == nil {
					idx = curIdx
					if existing.Terminal.FinalizedAtHeight > receipt.FinalizeHeight {
						receipt.FinalizeHeight = existing.Terminal.FinalizedAtHeight
					}
					fErr = nil
				}
			}
		}
		if fErr != nil {
			return lifecycle.ResolveReceipt{}, fmt.Errorf("nexum ProtocolV3Store.Finalize: %w", fErr)
		}
	}
	receipt.FinalHead = idx.TerminalHead

	result, err := a.Coordination.Finalize(req.Lease, receipt.FinalHead, receipt.FinalizeHeight)
	if err != nil {
		return lifecycle.ResolveReceipt{}, fmt.Errorf("nexum CoordinationStore.Finalize(%q): %w", req.TaskName, err)
	}
	if a.Complete != nil && req.Outcome != "incomplete" && req.TaskID != "" {
		_, _ = a.Complete.CompleteTask(req.TaskID, result.Outcome, nex.Hash(result))
	}
	if v3Claims, ok := a.Claims.(ClaimV3ProofReader); ok {
		if claimV3, found := v3Claims.ClaimV3(req.ProtocolID); found {
			handoff, err := a.Coordination.ExportHandoffV3(claimV3, receipt.FinalHead, nex.TrustedSoDContextV3{})
			if err != nil {
				return lifecycle.ResolveReceipt{}, fmt.Errorf("nexum ExportHandoffV3(%q): %w", req.TaskName, err)
			}
			if handoff.Task.ID() != req.TaskID || nex.Hash(handoff.Result) != nex.Hash(result) {
				return lifecycle.ResolveReceipt{}, fmt.Errorf("nexum ExportHandoffV3(%q) pin mismatch", req.TaskName)
			}
			if a.Observe != nil {
				a.Observe(handoff, req.TaskID, nex.Hash(result))
			}
		}
	}
	receipt.Result = result
	return receipt, nil
}

func resolveMissingReviewers(spec nex.ProtocolSpecV3, exec nex.ProtocolV3Transcript) []string {
	reviewed := make(map[string]bool)
	for _, se := range exec.Stages {
		for _, r := range se.Reviews {
			reviewed[r.ReviewerID] = true
		}
	}
	var missing []string
	seen := make(map[string]bool)
	for _, st := range spec.Stages {
		for _, w := range st.AllowedWitnesses {
			if !reviewed[w] && !seen[w] {
				seen[w] = true
				missing = append(missing, w)
			}
		}
	}
	sort.Strings(missing)
	return missing
}

func resolveNonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) != "" {
		return s
	}
	return fallback
}

func resolveUniqueStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, 0, len(in))
	seen := make(map[string]bool, len(in))
	for _, s := range in {
		s = strings.TrimSpace(s)
		if s != "" && !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}
