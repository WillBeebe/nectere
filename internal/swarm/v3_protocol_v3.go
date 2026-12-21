package swarm

import (
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/v3"
	"github.com/WillBeebe/nexum/v3/nex"
)

type V3GradedReviewInput = v3.V3GradedReviewInput

func NormalizeV3ReviewSeverity(raw string) (nex.ReviewSeverity, error) {
	return v3.NormalizeV3ReviewSeverity(raw)
}

func ComputeV3ChallengeDigest(spec nex.ProtocolSpecV3, stageID, targetDigest string) (string, error) {
	return v3.ComputeV3ChallengeDigest(spec, stageID, targetDigest)
}

func SignV3GradedReview(spec nex.ProtocolSpecV3, reviewer nex.Identity, in V3GradedReviewInput) (nex.GradedReview, error) {
	return v3.SignV3GradedReview(spec, reviewer, in)
}

func SignV3GradedReviewFromVault(spec nex.ProtocolSpecV3, vault *KeyVault, memberName string, in V3GradedReviewInput) (nex.GradedReview, error) {
	return v3.SignV3GradedReviewFromVault(spec, vault, memberName, in)
}

func V3StageReviewIsBlocking(spec nex.ProtocolSpecV3, stageID string, rev nex.GradedReview) (bool, error) {
	return v3.V3StageReviewIsBlocking(spec, stageID, rev)
}

func EvaluateWitnessQuorum(quorum nex.WitnessQuorum, policy nex.GradedReviewPolicy, reviews []nex.GradedReview, workerModelFamily string) (nex.QuorumEvaluation, error) {
	return v3.EvaluateWitnessQuorum(quorum, policy, reviews, workerModelFamily)
}

func EvaluateV3StageQuorum(spec nex.ProtocolSpecV3, stageID string, reviews []nex.GradedReview, workerModelFamily string) (nex.QuorumEvaluation, error) {
	return v3.EvaluateV3StageQuorum(spec, stageID, reviews, workerModelFamily)
}

func VerifyV3ProtocolTranscript(spec nex.ProtocolSpecV3, exec nex.ProtocolV3Transcript, sodMgr *V3CausalSoDManager) error {
	return v3.VerifyV3ProtocolTranscript(spec, exec, sodMgr)
}

type V3ProtocolSession = v3.V3ProtocolSession

func NewV3ProtocolSession(spec nex.ProtocolSpecV3, sodMgr *V3CausalSoDManager) (*V3ProtocolSession, error) {
	return v3.NewV3ProtocolSession(spec, sodMgr)
}

func findProtocolV3Stage(spec nex.ProtocolSpecV3, stageID string) (nex.StageSpec, bool) {
	return v3.FindProtocolV3Stage(spec, stageID)
}

func effectiveV3ReviewPolicy(spec nex.ProtocolSpecV3, stSpec nex.StageSpec) nex.GradedReviewPolicy {
	return v3.EffectiveV3ReviewPolicy(spec, stSpec)
}

func IsWorkerActorInV3Spec(spec nex.ProtocolSpecV3, stageID, actorID string) bool {
	return v3.IsWorkerActorInV3Spec(spec, stageID, actorID)
}

func BuildV3SingleStageReviewSpec(
	protocolID, nonce, purpose, stageID string,
	participants []nex.Public,
	workers, witnesses, deciders []string,
	quorum nex.WitnessQuorum,
	policy nex.GradedReviewPolicy,
	sodMgr *V3CausalSoDManager,
) (nex.ProtocolSpecV3, error) {
	return v3.BuildV3SingleStageReviewSpec(protocolID, nonce, purpose, stageID, participants, workers, witnesses, deciders, quorum, policy, sodMgr)
}
