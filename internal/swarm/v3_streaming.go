package swarm

import (
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/proof"
	"github.com/WillBeebe/nexum/v3/nex"
)

type SealedStreamingReport = proof.SealedStreamingReport

type StreamingReportSession = proof.StreamingReportSession

func NewStreamingReportSession(arts *ArtifactStore, worker nex.Identity, taskID string, generation uint64) (*StreamingReportSession, error) {
	return proof.NewStreamingReportSession(arts, worker, taskID, generation)
}

func ResumeStreamingReportSession(arts *ArtifactStore, worker nex.Identity, taskID string, generation uint64) (*StreamingReportSession, error) {
	return proof.ResumeStreamingReportSession(arts, worker, taskID, generation)
}

func PersistSealedStreamingReport(arts *ArtifactStore, workerPub nex.Public, report *nex.StreamingWorkReport) (SealedStreamingReport, error) {
	return proof.PersistSealedStreamingReport(arts, workerPub, report)
}

func LoadSealedStreamingReport(arts *ArtifactStore, taskID string, generation uint64, workerPub nex.Public) (SealedStreamingReport, error) {
	return proof.LoadSealedStreamingReport(arts, taskID, generation, workerPub)
}

func LoadInFlightStreamingReport(arts *ArtifactStore, taskID string, generation uint64, workerPub nex.Public) (*nex.StreamingWorkReport, error) {
	return proof.LoadInFlightStreamingReport(arts, taskID, generation, workerPub)
}

func VerifyStreamingReportStrict(workerPub nex.Public, report *nex.StreamingWorkReport) error {
	return proof.VerifyStreamingReportStrict(workerPub, report)
}

func VerifyStreamingCheckpointsIncremental(workerPub nex.Public, taskID string, generation uint64, checkpoints []nex.WorkCheckpoint, finalSummary, sealedRootDigest string, sealSig []byte) error {
	return proof.VerifyStreamingCheckpointsIncremental(workerPub, taskID, generation, checkpoints, finalSummary, sealedRootDigest, sealSig)
}

func streamingSidecarPath(arts *ArtifactStore, taskID string, generation uint64, suffix string) string {
	return proof.StreamingSidecarPath(arts, taskID, generation, suffix)
}
