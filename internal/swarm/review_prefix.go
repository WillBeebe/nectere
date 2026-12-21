package swarm

import (
	"fmt"
	"slices"

	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment"
	"github.com/WillBeebe/nexum/v3/nex"
)

// reconstructStageReportPrefix returns the canonical pre-review V3 transcript
// prefix containing only the signed stage report (and speculative snapshot, if
// any) with an empty stage Status matching CommitPreparedReportV3.
func reconstructStageReportPrefix(protocolID string, stage nex.StageExecution) nex.ProtocolV3Transcript {
	return nex.ProtocolV3Transcript{
		ProtocolID: protocolID,
		Stages: []nex.StageExecution{{
			StageID:     stage.StageID,
			Report:      stage.Report,
			Speculative: stage.Speculative,
		}},
	}
}

// reconstructStageReviewPrefix builds the canonical progressive review prefix
// containing stage.Reviews[:reviewCount], computes the stage's QuorumStatus via
// commitment.EvaluateStageStatus, and returns the transcript prefix and digest.
func reconstructStageReviewPrefix(spec nex.ProtocolSpecV3, protocolID string, stage nex.StageExecution, reviewCount int) (nex.ProtocolV3Transcript, string, error) {
	if protocolID == "" || protocolID != spec.ProtocolID {
		return nex.ProtocolV3Transcript{}, "", fmt.Errorf("V3 review prefix protocol_id %q does not match spec %q", protocolID, spec.ProtocolID)
	}
	if stage.StageID == "" {
		return nex.ProtocolV3Transcript{}, "", fmt.Errorf("V3 review prefix requires non-empty stage_id")
	}
	if reviewCount <= 0 || reviewCount > len(stage.Reviews) {
		return nex.ProtocolV3Transcript{}, "", fmt.Errorf("invalid review prefix count %d for %d reviews", reviewCount, len(stage.Reviews))
	}
	stagePrefix := nex.StageExecution{
		StageID:     stage.StageID,
		Report:      stage.Report,
		Speculative: stage.Speculative,
		Reviews:     slices.Clone(stage.Reviews[:reviewCount]),
	}
	status, err := commitment.EvaluateStageStatus(spec, stagePrefix)
	if err != nil {
		return nex.ProtocolV3Transcript{}, "", err
	}
	stagePrefix.Status = status
	prefix := nex.ProtocolV3Transcript{
		ProtocolID: protocolID,
		Stages:     []nex.StageExecution{stagePrefix},
	}
	head, err := nex.ComputeProtocolV3TranscriptDigest(spec, prefix)
	if err != nil {
		return nex.ProtocolV3Transcript{}, "", err
	}
	return prefix, head, nil
}
