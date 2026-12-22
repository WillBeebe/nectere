package swarm

import (
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/proof"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	DefaultProofCacheMaxEntries = proof.DefaultProofCacheMaxEntries
	DefaultProofCacheMaxBytes   = proof.DefaultProofCacheMaxBytes
)

type VerifiedProofCache = proof.VerifiedProofCache

func DefaultProofCache() *VerifiedProofCache { return proof.DefaultProofCache() }

func NewVerifiedProofCache(maxEntries int, maxBytes int64) *VerifiedProofCache {
	return proof.NewVerifiedProofCache(maxEntries, maxBytes)
}

func ProofCacheKey(domain string, parts ...[]byte) string {
	return proof.ProofCacheKey(domain, parts...)
}

func CloneV3AccordVerifiedResult(v nex.V3AccordVerifiedResult) nex.V3AccordVerifiedResult {
	return proof.CloneV3AccordVerifiedResult(v)
}

func CloneVerifiedEvidenceFact(f nex.VerifiedEvidenceFact) nex.VerifiedEvidenceFact {
	return proof.CloneVerifiedEvidenceFact(f)
}

func CloneTaskResult(r nex.TaskResult) nex.TaskResult { return proof.CloneTaskResult(r) }

func VerifyV3AccordBundleCached(cache *VerifiedProofCache, bundle nex.V3AccordExportBundle, expectedAccordID, expectedHead string, sodCtx nex.TrustedSoDContextV3) (nex.V3AccordVerifiedResult, error) {
	return proof.VerifyV3AccordBundleCached(cache, bundle, expectedAccordID, expectedHead, sodCtx)
}

func VerifyTwoPhaseSealedAccordCached(cache *VerifiedProofCache, bundle nex.TwoPhaseSealedAccordBundle) error {
	return proof.VerifyTwoPhaseSealedAccordCached(cache, bundle)
}

func VerifyTwoPhaseThresholdAccordCached(cache *VerifiedProofCache, bundle nex.TwoPhaseThresholdAccordBundle) error {
	return proof.VerifyTwoPhaseThresholdAccordCached(cache, bundle)
}

func VerifyAnchoredTwoPhaseThresholdAccordCached(cache *VerifiedProofCache, authSet nex.AuthoritySet, bundle nex.TwoPhaseThresholdAccordBundle, cp nex.CertifiedCheckpoint) error {
	return proof.VerifyAnchoredTwoPhaseThresholdAccordCached(cache, authSet, bundle, cp)
}

func VerifyTaskHandoffV3Cached(cache *VerifiedProofCache, h nex.TaskHandoffV3, pins nex.TaskHandoffV3Pins) (nex.TaskResult, nex.VerifiedEvidenceFact, error) {
	return proof.VerifyTaskHandoffV3Cached(cache, h, pins)
}

func VerifyTaskHandoffsV3Cached(cache *VerifiedProofCache, handoffs []nex.TaskHandoffV3, pins []nex.TaskHandoffV3Pins, workers int) ([]nex.TaskResult, error) {
	return proof.VerifyTaskHandoffsV3Cached(cache, handoffs, pins, workers)
}

func VerifyTaskHandoffsV3PerItemCached(cache *VerifiedProofCache, handoffs []nex.TaskHandoffV3, pins []nex.TaskHandoffV3Pins, workers int) ([]nex.TaskResult, []error) {
	return proof.VerifyTaskHandoffsV3PerItemCached(cache, handoffs, pins, workers)
}

func VerifyProtocolV3EvidenceBundleCached(cache *VerifiedProofCache, bundle nex.ProtocolV3EvidenceBundle, pins nex.ProtocolV3EvidencePins) (nex.VerifiedEvidenceFact, error) {
	return proof.VerifyProtocolV3EvidenceBundleCached(cache, bundle, pins)
}

func VerifyArtifactStoreCached(cache *VerifiedProofCache, arts *ArtifactStore, digest string) error {
	return proof.VerifyArtifactStoreCached(cache, arts, digest)
}

func VerifyCausalSoDProofCached(cache *VerifiedProofCache, bundle nex.CausalSoDProofBundle) error {
	return proof.VerifyCausalSoDProofCached(cache, bundle)
}

func VerifyStreamingWorkReportCached(
	cache *VerifiedProofCache,
	workerPub nex.Public,
	rep *nex.StreamingWorkReport,
	strict bool,
	anchoredAuthSet *nex.AuthoritySet,
	anchoredCP *nex.CertifiedCheckpoint,
) error {
	return proof.VerifyStreamingWorkReportCached(cache, workerPub, rep, strict, anchoredAuthSet, anchoredCP)
}

func VerifyEpochChainCached(
	cache *VerifiedProofCache,
	authSet nex.AuthoritySet,
	quorumCert *nex.QuorumCertificate,
	anchorPrevHash string,
	startHeight uint64,
	commits []nex.EpochCommit,
	checkpoints []nex.CertifiedCheckpoint,
) error {
	return proof.VerifyEpochChainCached(cache, authSet, quorumCert, anchorPrevHash, startHeight, commits, checkpoints)
}

func VerifyProtocolV3TranscriptCached(
	cache *VerifiedProofCache,
	spec nex.ProtocolSpecV3,
	transcript nex.ProtocolV3Transcript,
	sodBundle *nex.CausalSoDProofBundle,
	anchoredAuthSet *nex.AuthoritySet,
	anchoredCP *nex.CertifiedCheckpoint,
) error {
	return proof.VerifyProtocolV3TranscriptCached(cache, spec, transcript, sodBundle, anchoredAuthSet, anchoredCP)
}
