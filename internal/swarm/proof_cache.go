package swarm

import (
	"github.com/WillBeebe/nectere/internal/swarm/commitment/proof"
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

func CloneAccordView(v nex.AccordView) nex.AccordView { return proof.CloneAccordView(v) }

func CloneTaskResult(r nex.TaskResult) nex.TaskResult { return proof.CloneTaskResult(r) }

func CloneProtocolView(v nex.ProtocolView) nex.ProtocolView { return proof.CloneProtocolView(v) }

func VerifyAccordBundleCached(cache *VerifiedProofCache, bundle nex.AccordBundle, expectedAccordID, expectedHead string) (nex.AccordView, error) {
	return proof.VerifyAccordBundleCached(cache, bundle, expectedAccordID, expectedHead)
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

func VerifyTaskHandoffCached(cache *VerifiedProofCache, h nex.TaskHandoff, expectedTaskID, expectedResultHash string) (nex.TaskResult, error) {
	return proof.VerifyTaskHandoffCached(cache, h, expectedTaskID, expectedResultHash)
}

func VerifyTaskHandoffsCached(cache *VerifiedProofCache, handoffs []nex.TaskHandoff, expectedTaskIDs, expectedResultHashes []string, workers int) ([]nex.TaskResult, error) {
	return proof.VerifyTaskHandoffsCached(cache, handoffs, expectedTaskIDs, expectedResultHashes, workers)
}

func VerifyTaskHandoffsPerItemCached(cache *VerifiedProofCache, handoffs []nex.TaskHandoff, expectedTaskIDs, expectedResultHashes []string, workers int) ([]nex.TaskResult, []error) {
	return proof.VerifyTaskHandoffsPerItemCached(cache, handoffs, expectedTaskIDs, expectedResultHashes, workers)
}

func VerifyProtocolBundleCached(cache *VerifiedProofCache, bundle nex.ProtocolBundle, expectedID, expectedHead string) (nex.ProtocolView, error) {
	return proof.VerifyProtocolBundleCached(cache, bundle, expectedID, expectedHead)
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
