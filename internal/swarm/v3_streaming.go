package swarm

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

const streamingIndexDirName = "streaming"

// SealedStreamingReport binds a strictly verified, sealed StreamingWorkReport
// to its content-addressed ArtifactStore reference and Merkle/chain SealedRootDigest.
type SealedStreamingReport struct {
	TaskID           string                   `json:"task_id"`
	Generation       uint64                   `json:"generation"`
	WorkerID         string                   `json:"worker_id"`
	ArtifactRef      nex.ArtifactRef          `json:"artifact_ref"`
	SealedRootDigest string                   `json:"sealed_root_digest"`
	CheckpointCount  uint64                   `json:"checkpoint_count"`
	Report           *nex.StreamingWorkReport `json:"-"`
}

// StreamingReportSession manages incremental worker-signed, hash-chained WorkCheckpoint
// appends, live incremental verification, and SealSigned persistence into ArtifactStore.
type StreamingReportSession struct {
	mu        sync.Mutex
	arts      *ArtifactStore
	worker    nex.Identity
	workerPub nex.Public
	taskID    string
	gen       uint64
	report    *nex.StreamingWorkReport
	verifier  *nex.StreamingReportVerifier
	lastTS    time.Time
	sealed    bool
	sealedRef nex.ArtifactRef
}

// NewStreamingReportSession initializes an incremental StreamingWorkReport session bound
// to worker's Ed25519 identity, taskID, and generation, backed optionally by arts.
func NewStreamingReportSession(arts *ArtifactStore, worker nex.Identity, taskID string, generation uint64) (*StreamingReportSession, error) {
	pub, err := worker.Public()
	if err != nil {
		return nil, fmt.Errorf("%w: invalid worker identity: %v", nex.ErrStreamingSignature, err)
	}
	if err := pub.Validate(); err != nil {
		return nil, fmt.Errorf("%w: invalid worker public key: %v", nex.ErrStreamingSignature, err)
	}
	rep, err := nex.NewStreamingWorkReport(taskID, generation, pub.ID())
	if err != nil {
		return nil, err
	}
	ver, err := nex.NewStreamingReportVerifier(pub, taskID, generation)
	if err != nil {
		return nil, err
	}
	return &StreamingReportSession{
		arts:      arts,
		worker:    worker,
		workerPub: pub,
		taskID:    taskID,
		gen:       generation,
		report:    rep,
		verifier:  ver,
	}, nil
}

// ResumeStreamingReportSession restores an in-progress unsealed StreamingWorkReport from
// arts's staging state (verifying every persisted checkpoint against worker before resuming).
func ResumeStreamingReportSession(arts *ArtifactStore, worker nex.Identity, taskID string, generation uint64) (*StreamingReportSession, error) {
	if arts == nil {
		return nil, errors.New("ResumeStreamingReportSession requires non-nil ArtifactStore")
	}
	pub, err := worker.Public()
	if err != nil {
		return nil, fmt.Errorf("%w: invalid worker identity: %v", nex.ErrStreamingSignature, err)
	}
	rep, err := LoadInFlightStreamingReport(arts, taskID, generation, pub)
	if err != nil {
		return nil, err
	}
	if rep.Sealed {
		return nil, nex.ErrStreamingReportSealed
	}
	ver, err := nex.NewStreamingReportVerifier(pub, taskID, generation)
	if err != nil {
		return nil, err
	}
	var lastTS time.Time
	for _, cp := range rep.Checkpoints {
		if err := ver.VerifyNext(cp); err != nil {
			return nil, err
		}
		if parsed, pErr := time.Parse(time.RFC3339Nano, cp.TimestampUTC); pErr == nil {
			lastTS = parsed.UTC()
		}
	}
	return &StreamingReportSession{
		arts:      arts,
		worker:    worker,
		workerPub: pub,
		taskID:    taskID,
		gen:       generation,
		report:    rep,
		verifier:  ver,
		lastTS:    lastTS,
	}, nil
}

// AppendCheckpoint appends, signs, hash-chains, incrementally verifies, and (when ArtifactStore
// is attached) atomically checkpoints chunkBytes onto disk. Passing a zero time uses monotonic UTC now.
func (s *StreamingReportSession) AppendCheckpoint(chunkBytes []byte, summary string, now time.Time) (nex.WorkCheckpoint, error) {
	if s == nil {
		return nex.WorkCheckpoint{}, nex.ErrStreamingReport
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.sealed {
		return nex.WorkCheckpoint{}, nex.ErrStreamingReportSealed
	}
	ts := now.UTC()
	if now.IsZero() {
		ts = time.Now().UTC()
		if !s.lastTS.IsZero() && ts.Before(s.lastTS) {
			ts = s.lastTS
		}
	}

	// Stage on a shallow working copy of the verifier check: AppendCheckpoint validates
	// monotonic clock, worker identity, and summary first; VerifyNext guards the chain.
	cp, err := s.report.AppendCheckpoint(s.worker, chunkBytes, summary, ts)
	if err != nil {
		return nex.WorkCheckpoint{}, err
	}
	if err := s.verifier.VerifyNext(cp); err != nil {
		// Roll back the unverified tail element fail-closed.
		if n := len(s.report.Checkpoints); n > 0 {
			s.report.Checkpoints = s.report.Checkpoints[:n-1]
		}
		return nex.WorkCheckpoint{}, err
	}
	s.lastTS = ts

	if s.arts != nil {
		if err := writeInFlightStreamingState(s.arts, s.report); err != nil {
			return nex.WorkCheckpoint{}, fmt.Errorf("persist streaming checkpoint state: %w", err)
		}
	}
	return cp, nil
}

// SealSigned signs the Merkle/chain SealedRootDigest with the worker's Ed25519 key,
// runs strict offline verification (nex.VerifyStreamingWorkReportStrict), and persists
// the sealed report in ArtifactStore when configured.
func (s *StreamingReportSession) SealSigned(finalSummary string) (SealedStreamingReport, error) {
	if s == nil {
		return SealedStreamingReport{}, nex.ErrStreamingReport
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.sealed {
		return SealedStreamingReport{}, nex.ErrStreamingReportSealed
	}
	cand := s.report.Clone()
	root, err := cand.SealSigned(s.worker, finalSummary)
	if err != nil {
		return SealedStreamingReport{}, err
	}
	if err := nex.VerifyStreamingWorkReportStrict(s.workerPub, cand); err != nil {
		return SealedStreamingReport{}, err
	}

	var ref nex.ArtifactRef
	if s.arts != nil {
		sealed, pErr := PersistSealedStreamingReport(s.arts, s.workerPub, cand)
		if pErr != nil {
			return SealedStreamingReport{}, pErr
		}
		ref = sealed.ArtifactRef
	}
	if err := s.verifier.VerifySealStrict(cand.FinalSummary, cand.SealedRootDigest, cand.SealSignature); err != nil {
		return SealedStreamingReport{}, err
	}
	s.report = cand
	s.sealed = true
	s.sealedRef = ref

	return SealedStreamingReport{
		TaskID:           s.taskID,
		Generation:       s.gen,
		WorkerID:         s.workerPub.ID(),
		ArtifactRef:      ref,
		SealedRootDigest: root,
		CheckpointCount:  uint64(len(cand.Checkpoints)),
		Report:           cand.Clone(),
	}, nil
}

// Snapshot returns a detached deep clone of the current StreamingWorkReport.
func (s *StreamingReportSession) Snapshot() *nex.StreamingWorkReport {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.report.Clone()
}

// CheckpointCount returns the number of verified checkpoints recorded in this session.
func (s *StreamingReportSession) CheckpointCount() uint64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return uint64(len(s.report.Checkpoints))
}

// SealedRef returns the persisted ArtifactRef and whether the session has been sealed.
func (s *StreamingReportSession) SealedRef() (nex.ArtifactRef, bool) {
	if s == nil {
		return nex.ArtifactRef{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sealedRef, s.sealed
}

// VerifyStrict verifies a detached clone of the session's report using nex.VerifyStreamingWorkReportStrict.
func (s *StreamingReportSession) VerifyStrict() error {
	if s == nil {
		return nex.ErrStreamingReport
	}
	s.mu.Lock()
	cp := s.report.Clone()
	pub := s.workerPub
	s.mu.Unlock()
	return nex.VerifyStreamingWorkReportStrict(pub, cp)
}

// PersistSealedStreamingReport strictly verifies report with workerPub via
// nex.VerifyStreamingWorkReportStrict, persists it in arts, and records an atomic
// task+generation lookup index under arts/streaming/.
func PersistSealedStreamingReport(arts *ArtifactStore, workerPub nex.Public, report *nex.StreamingWorkReport) (SealedStreamingReport, error) {
	if arts == nil {
		return SealedStreamingReport{}, errors.New("nil ArtifactStore")
	}
	if report == nil {
		return SealedStreamingReport{}, nex.ErrStreamingReport
	}
	ref, err := arts.PutStreamingReport(workerPub, report)
	if err != nil {
		return SealedStreamingReport{}, err
	}
	rec := SealedStreamingReport{
		TaskID:           report.TaskID,
		Generation:       report.Generation,
		WorkerID:         report.WorkerID,
		ArtifactRef:      ref,
		SealedRootDigest: report.SealedRootDigest,
		CheckpointCount:  uint64(len(report.Checkpoints)),
	}
	rawIdx, err := json.Marshal(rec)
	if err != nil {
		return SealedStreamingReport{}, err
	}
	if err := writeArtifactSidecarAtomic(streamingSealedIndexPath(arts, report.TaskID, report.Generation), rawIdx); err != nil {
		return SealedStreamingReport{}, fmt.Errorf("write sealed streaming index: %w", err)
	}
	rec.Report = report.Clone()
	return rec, nil
}

// LoadSealedStreamingReport loads and strictly verifies a sealed StreamingWorkReport for
// (taskID, generation) from ArtifactStore against workerPub.
func LoadSealedStreamingReport(arts *ArtifactStore, taskID string, generation uint64, workerPub nex.Public) (SealedStreamingReport, error) {
	if arts == nil {
		return SealedStreamingReport{}, errors.New("nil ArtifactStore")
	}
	if strings.TrimSpace(taskID) == "" {
		return SealedStreamingReport{}, nex.ErrStreamingReport
	}
	rawIdx, err := os.ReadFile(streamingSealedIndexPath(arts, taskID, generation))
	if err != nil {
		return SealedStreamingReport{}, err
	}
	var rec SealedStreamingReport
	if err := json.Unmarshal(rawIdx, &rec); err != nil {
		return SealedStreamingReport{}, fmt.Errorf("%w: corrupt sealed streaming index: %v", nex.ErrStreamingSealIntegrity, err)
	}
	rep, err := arts.GetStreamingReport(rec.ArtifactRef, workerPub)
	if err != nil {
		return SealedStreamingReport{}, err
	}
	if rep.TaskID != taskID || rep.Generation != generation || rep.SealedRootDigest != rec.SealedRootDigest {
		return SealedStreamingReport{}, fmt.Errorf("%w: sealed streaming index binding mismatch", nex.ErrStreamingSealIntegrity)
	}
	rec.Report = rep
	rec.CheckpointCount = uint64(len(rep.Checkpoints))
	return rec, nil
}

// LoadInFlightStreamingReport reads an in-progress staged StreamingWorkReport from
// ArtifactStore and verifies all recorded checkpoints via nex.VerifyStreamingWorkReport.
func LoadInFlightStreamingReport(arts *ArtifactStore, taskID string, generation uint64, workerPub nex.Public) (*nex.StreamingWorkReport, error) {
	if arts == nil {
		return nil, errors.New("nil ArtifactStore")
	}
	if strings.TrimSpace(taskID) == "" {
		return nil, nex.ErrStreamingReport
	}
	raw, err := os.ReadFile(streamingStatePath(arts, taskID, generation))
	if err != nil {
		return nil, err
	}
	return decodeAndVerifyStreamingReport(raw, workerPub, false)
}

// VerifyStreamingReportStrict verifies a sealed StreamingWorkReport strictly offline via
// nex.VerifyStreamingWorkReportStrict (requiring Sealed==true and valid SealSignature).
func VerifyStreamingReportStrict(workerPub nex.Public, report *nex.StreamingWorkReport) error {
	return nex.VerifyStreamingWorkReportStrict(workerPub, report)
}

// VerifyStreamingCheckpointsIncremental verifies an explicit sequence of WorkCheckpoints
// and its sealed root + signature incrementally via nex.StreamingReportVerifier.
func VerifyStreamingCheckpointsIncremental(
	workerPub nex.Public,
	taskID string,
	generation uint64,
	checkpoints []nex.WorkCheckpoint,
	finalSummary, sealedRootDigest string,
	sealSig []byte,
) error {
	ver, err := nex.NewStreamingReportVerifier(workerPub, taskID, generation)
	if err != nil {
		return err
	}
	for _, cp := range checkpoints {
		if err := ver.VerifyNext(cp); err != nil {
			return err
		}
	}
	return ver.VerifySealStrict(finalSummary, sealedRootDigest, sealSig)
}

func streamingKeyHash(taskID string, generation uint64) string {
	return nex.Hash(fmt.Sprintf("streaming-report\x00%s\x00%d", taskID, generation))
}

func streamingSealedIndexPath(arts *ArtifactStore, taskID string, generation uint64) string {
	return filepath.Join(arts.dir, streamingIndexDirName, streamingKeyHash(taskID, generation)+".sealed.json")
}

func streamingStatePath(arts *ArtifactStore, taskID string, generation uint64) string {
	return filepath.Join(arts.dir, streamingIndexDirName, streamingKeyHash(taskID, generation)+".state.json")
}

func writeInFlightStreamingState(arts *ArtifactStore, report *nex.StreamingWorkReport) error {
	if arts == nil || report == nil {
		return nil
	}
	raw, err := json.Marshal(report)
	if err != nil {
		return err
	}
	return writeArtifactSidecarAtomic(streamingStatePath(arts, report.TaskID, report.Generation), raw)
}
