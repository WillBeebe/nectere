package commitment

import (
	"fmt"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/nex"
)

// RecoverReviewReceipt locates and cryptographically verifies the existing
// V3 GradedReview in ProtocolV3Store. It never signs or applies a second review.
func RecoverReviewReceipt(protocols *nex.ProtocolV3Store, command lifecycle.ReviewCommit, _ string) (lifecycle.ReviewReceipt, error) {
	if protocols == nil {
		return lifecycle.ReviewReceipt{}, fmt.Errorf("review recovery requires V3 protocol store")
	}
	rawSpec, rawTranscript, _, _, err := protocols.ExportSignedBytes(command.ProtocolID)
	if err != nil {
		return lifecycle.ReviewReceipt{}, err
	}
	if len(rawTranscript) == 0 {
		return lifecycle.ReviewReceipt{}, fmt.Errorf("review recovery has no verified V3 transcript")
	}
	spec, err := nex.DecodeProtocolSpecV3Strict(rawSpec)
	if err != nil {
		return lifecycle.ReviewReceipt{}, err
	}
	exec, err := nex.DecodeProtocolV3TranscriptStrict(rawTranscript)
	if err != nil {
		return lifecycle.ReviewReceipt{}, err
	}
	if err := nex.VerifyProtocolV3Transcript(spec, exec); err != nil {
		return lifecycle.ReviewReceipt{}, err
	}
	trDigest, err := nex.ComputeProtocolV3TranscriptDigest(spec, exec)
	if err != nil {
		return lifecycle.ReviewReceipt{}, err
	}
	for _, se := range exec.Stages {
		for _, rev := range se.Reviews {
			if rev.ReviewerID != command.ActorID {
				continue
			}
			dissent := !rev.Approve || rev.Severity == nex.SeverityBlocking
			if rev.ProtocolID != command.ProtocolID || rev.AssessmentDigest != command.AssessmentHash || dissent != command.Dissent {
				return lifecycle.ReviewReceipt{}, fmt.Errorf("review recovery signed V3 review binding mismatch")
			}
			return lifecycle.ReviewReceipt{
				ProtocolID: command.ProtocolID,
				ReportHash: command.ReportHash,
				Head:       trDigest,
				CommitHash: nex.Hash(command),
				Generation: command.Generation,
				Height:     command.Height,
				Dissent:    dissent,
			}, nil
		}
	}
	return lifecycle.ReviewReceipt{}, fmt.Errorf("review recovery has no verified matching V3 graded review")
}
