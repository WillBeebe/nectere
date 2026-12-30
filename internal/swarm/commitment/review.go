package commitment

import (
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// ReviewAdapter is scoped to the opened V3 protocol store and assigned witness.
// FallbackModelFamily is consulted only when ReviewCommit.Attestation is nil
// or omits ProviderFamily (e.g. non-protected remote OpSwarmRPC reviews),
// without mutating ReviewCommit or fabricating a recorded ExecutionAttestation.
type ReviewAdapter struct {
	Protocols           *nex.ProtocolV3Store
	Witness             Signer
	FallbackModelFamily string
}

func (a ReviewAdapter) CommitReview(in lifecycle.ReviewCommit) (lifecycle.ReviewReceipt, error) {
	if a.Protocols == nil || a.Witness == nil {
		return lifecycle.ReviewReceipt{}, fmt.Errorf("review adapter requires protocols and scoped witness signer")
	}
	signerV3, ok := a.Witness.(SignerV3)
	if !ok {
		return lifecycle.ReviewReceipt{}, fmt.Errorf("review adapter requires V3 witness signer capability")
	}
	rawSpec, rawTranscript, _, rawSoD, err := a.Protocols.ExportSignedBytes(in.ProtocolID)
	if err != nil {
		return lifecycle.ReviewReceipt{}, fmt.Errorf("export V3 spec %q: %w", in.ProtocolID, err)
	}
	spec, err := nex.DecodeProtocolSpecV3Strict(rawSpec)
	if err != nil {
		return lifecycle.ReviewReceipt{}, fmt.Errorf("decode V3 spec %q: %w", in.ProtocolID, err)
	}
	var exec nex.ProtocolV3Transcript
	if len(rawTranscript) > 0 {
		exec, err = nex.DecodeProtocolV3TranscriptStrict(rawTranscript)
		if err != nil {
			return lifecycle.ReviewReceipt{}, fmt.Errorf("decode V3 transcript %q: %w", in.ProtocolID, err)
		}
	} else {
		exec = nex.ProtocolV3Transcript{ProtocolID: in.ProtocolID}
	}
	var sodProof *nex.CausalSoDProofBundle
	if len(rawSoD) > 0 {
		var dec nex.CausalSoDProofBundle
		if err := nex.DecodeStrictJSON(rawSoD, nex.MaxWireBundleBytes, &dec); err == nil {
			sodProof = &dec
		}
	}
	if len(spec.Stages) == 0 {
		return lifecycle.ReviewReceipt{}, fmt.Errorf("V3 protocol %q has no stages", in.ProtocolID)
	}
	stageID := spec.Stages[0].ID
	stageIdx := slices.IndexFunc(exec.Stages, func(se nex.StageExecution) bool { return se.StageID == stageID })
	if stageIdx < 0 {
		exec.Stages = append(exec.Stages, nex.StageExecution{StageID: stageID})
		stageIdx = len(exec.Stages) - 1
	}

	targetDigest := strings.TrimSpace(in.ReportHash)
	if exec.Stages[stageIdx].Report != nil && model.IsHex64(exec.Stages[stageIdx].Report.Digest) {
		targetDigest = exec.Stages[stageIdx].Report.Digest
	}
	challengeDigest, err := nex.ComputeReviewChallengeDigest(spec, stageID, targetDigest)
	if err != nil {
		return lifecycle.ReviewReceipt{}, fmt.Errorf("compute V3 challenge digest: %w", err)
	}

	severity := nex.SeverityAdvisory
	score := 1.0
	if in.Dissent {
		severity = nex.SeverityBlocking
		score = 0.0
	}
	modelFamily := ""
	if in.Attestation != nil {
		modelFamily = strings.ToLower(strings.TrimSpace(in.Attestation.ProviderFamily))
	}
	if modelFamily == "" {
		modelFamily = strings.ToLower(strings.TrimSpace(a.FallbackModelFamily))
	}
	assessment := strings.TrimSpace(in.AssessmentHash)
	if assessment == "" {
		assessment = nex.Hash(in)
	}
	revInput := nex.GradedReview{
		ProtocolID:       in.ProtocolID,
		StageID:          stageID,
		TargetDigest:     targetDigest,
		ReviewerID:       in.ActorID,
		ModelFamily:      modelFamily,
		Severity:         severity,
		Approve:          !in.Dissent,
		Score:            score,
		Assessment:       assessment,
		AssessmentDigest: in.AssessmentHash,
		ChallengeDigest:  challengeDigest,
	}
	signedRev, err := signerV3.SignGradedReview(revInput)
	if err != nil {
		return lifecycle.ReviewReceipt{}, fmt.Errorf("sign GradedReview for @%s: %w", in.Caller, err)
	}

	// Idempotently return existing matching review without duplicating reviewer entry.
	for _, existing := range exec.Stages[stageIdx].Reviews {
		if existing.ReviewerID == signedRev.ReviewerID {
			idx, vErr := a.Protocols.View(in.ProtocolID)
			if vErr != nil {
				return lifecycle.ReviewReceipt{}, vErr
			}
			return lifecycle.ReviewReceipt{
				ProtocolID: in.ProtocolID,
				ReportHash: in.ReportHash,
				Head:       idx.TranscriptDigest,
				CommitHash: nex.Hash(in),
				Generation: in.Generation,
				Height:     in.Height,
				Dissent:    !existing.Approve || existing.Severity == nex.SeverityBlocking,
			}, nil
		}
	}

	exec.Stages[stageIdx].Reviews = append(exec.Stages[stageIdx].Reviews, signedRev)
	status, qErr := EvaluateStageStatus(spec, exec.Stages[stageIdx])
	if qErr != nil {
		return lifecycle.ReviewReceipt{}, fmt.Errorf("evaluate V3 quorum for %q: %w", in.ProtocolID, qErr)
	}
	exec.Stages[stageIdx].Status = status
	idx, err := a.Protocols.RecordTranscript(in.ProtocolID, exec, sodProof, nex.TrustedSoDContextV3{})
	if err != nil {
		return lifecycle.ReviewReceipt{}, fmt.Errorf("nexum ProtocolV3Store.RecordTranscript(review): %w", err)
	}
	return lifecycle.ReviewReceipt{
		ProtocolID: in.ProtocolID,
		ReportHash: in.ReportHash,
		Head:       idx.TranscriptDigest,
		CommitHash: nex.Hash(in),
		Generation: in.Generation,
		Height:     in.Height,
		Dissent:    in.Dissent,
	}, nil
}

// EvaluateStageStatus computes the canonical Nexum V3 QuorumStatus for stage
// using spec's stage-level ReviewPolicy/Quorum (falling back to review count
// when StageSpec.Quorum is nil) and the worker model family from Report or
// winning Speculative attempt. Pre-review stages with zero reviews return ""
// so pre-review report transcripts preserve empty status semantics.
func EvaluateStageStatus(spec nex.ProtocolSpecV3, stage nex.StageExecution) (nex.QuorumStatus, error) {
	if len(spec.Stages) == 0 {
		return "", fmt.Errorf("V3 protocol %q has no stages", spec.ProtocolID)
	}
	if stage.StageID == "" {
		return "", fmt.Errorf("V3 stage_id is required for protocol %q", spec.ProtocolID)
	}
	var (
		stSpec nex.StageSpec
		found  bool
	)
	for _, st := range spec.Stages {
		if st.ID == stage.StageID {
			stSpec = st
			found = true
			break
		}
	}
	if !found {
		return "", fmt.Errorf("stage %q not found in V3 protocol %q", stage.StageID, spec.ProtocolID)
	}
	if len(stage.Reviews) == 0 {
		return "", nil
	}
	policy := spec.ReviewPolicy
	if stSpec.ReviewPolicy != nil {
		policy = *stSpec.ReviewPolicy
	}
	q := nex.WitnessQuorum{
		RequiredM: len(stage.Reviews),
		TotalN:    len(stage.Reviews),
	}
	if stSpec.Quorum != nil {
		q = *stSpec.Quorum
	}
	eval, err := q.EvaluateQuorumWithContext(stage.Reviews, policy, stageWorkerFamily(stage))
	if err != nil {
		return "", err
	}
	return eval.Status, nil
}

func stageWorkerFamily(stage nex.StageExecution) string {
	workerFamily := ""
	if stage.Report != nil {
		workerFamily = stage.Report.ModelFamily
	}
	if stage.Speculative != nil && stage.Speculative.Winner != nil {
		for _, att := range stage.Speculative.Attempts {
			if att.AttemptID == stage.Speculative.Winner.AttemptID {
				workerFamily = att.ModelFamily
				break
			}
		}
	}
	return workerFamily
}
