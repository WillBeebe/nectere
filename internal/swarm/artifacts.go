package swarm

import (
	"github.com/WillBeebe/nectere/internal/swarm/commitment/proof"
	"github.com/WillBeebe/nexum/v3/nex"
)

const StreamingReportMediaType = proof.StreamingReportMediaType

type ArtifactStore = proof.ArtifactStore

func OpenArtifactStore(dir string) (*ArtifactStore, error) { return proof.OpenArtifactStore(dir) }

func decodeAndVerifyStreamingReport(raw []byte, workerPub nex.Public, strict bool) (*nex.StreamingWorkReport, error) {
	return proof.DecodeAndVerifyStreamingReport(raw, workerPub, strict)
}

func writeFileAtomic(target string, content []byte, ensureDir bool) error {
	return proof.WriteFileAtomic(target, content, ensureDir)
}

func writeArtifactSidecarAtomic(target string, content []byte) error {
	return proof.WriteArtifactSidecarAtomic(target, content)
}

func isHex64(s string) bool { return proof.IsHex64(s) }

func isLowerHexRange(s string, minLen, maxLen int) bool {
	return proof.IsLowerHexRange(s, minLen, maxLen)
}
