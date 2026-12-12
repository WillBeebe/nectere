package proof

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

type SealedStreamingReport struct {
	TaskID           string                   `json:"task_id"`
	Generation       uint64                   `json:"generation"`
	WorkerID         string                   `json:"worker_id"`
	ArtifactRef      nex.ArtifactRef          `json:"artifact_ref"`
	SealedRootDigest string                   `json:"sealed_root_digest"`
	CheckpointCount  uint64                   `json:"checkpoint_count"`
	Report           *nex.StreamingWorkReport `json:"-"`
}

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

func newStreamingSession(arts *ArtifactStore, worker nex.Identity, taskID string, generation uint64, resume bool) (*StreamingReportSession, error) {
	if resume && arts == nil {
		return nil, errors.New("ResumeStreamingReportSession requires non-nil ArtifactStore")
	}
	pub, err := worker.Public()
	if err != nil {
		return nil, fmt.Errorf("%w: invalid worker identity: %v", nex.ErrStreamingSignature, err)
	}
	var (
		rep    *nex.StreamingWorkReport
		lastTS time.Time
	)
	if resume {
		rep, err = LoadInFlightStreamingReport(arts, taskID, generation, pub)
		if err != nil {
			return nil, err
		}
		if rep.Sealed {
			return nil, nex.ErrStreamingReportSealed
		}
	} else {
		if err := pub.Validate(); err != nil {
			return nil, fmt.Errorf("%w: invalid worker public key: %v", nex.ErrStreamingSignature, err)
		}
		if rep, err = nex.NewStreamingWorkReport(taskID, generation, pub.ID()); err != nil {
			return nil, err
		}
	}
	ver, err := nex.NewStreamingReportVerifier(pub, taskID, generation)
	if err != nil {
		return nil, err
	}
	if resume {
		for _, cp := range rep.Checkpoints {
			if err := ver.VerifyNext(cp); err != nil {
				return nil, err
			}
			if parsed, pErr := time.Parse(time.RFC3339Nano, cp.TimestampUTC); pErr == nil {
				lastTS = parsed.UTC()
			}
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

func NewStreamingReportSession(arts *ArtifactStore, worker nex.Identity, taskID string, generation uint64) (*StreamingReportSession, error) {
	return newStreamingSession(arts, worker, taskID, generation, false)
}

func ResumeStreamingReportSession(arts *ArtifactStore, worker nex.Identity, taskID string, generation uint64) (*StreamingReportSession, error) {
	return newStreamingSession(arts, worker, taskID, generation, true)
}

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
	cp, err := s.report.AppendCheckpoint(s.worker, chunkBytes, summary, ts)
	if err != nil {
		return nex.WorkCheckpoint{}, err
	}
	if err := s.verifier.VerifyNext(cp); err != nil {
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
	s.report, s.sealed, s.sealedRef = cand, true, ref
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

func (s *StreamingReportSession) Snapshot() *nex.StreamingWorkReport {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.report.Clone()
}

func (s *StreamingReportSession) CheckpointCount() uint64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return uint64(len(s.report.Checkpoints))
}

func (s *StreamingReportSession) SealedRef() (nex.ArtifactRef, bool) {
	if s == nil {
		return nex.ArtifactRef{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sealedRef, s.sealed
}

func (s *StreamingReportSession) VerifyStrict() error {
	if s == nil {
		return nex.ErrStreamingReport
	}
	s.mu.Lock()
	cp, pub := s.report.Clone(), s.workerPub
	s.mu.Unlock()
	return nex.VerifyStreamingWorkReportStrict(pub, cp)
}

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
	if err := WriteArtifactSidecarAtomic(StreamingSidecarPath(arts, report.TaskID, report.Generation, ".sealed.json"), rawIdx); err != nil {
		return SealedStreamingReport{}, fmt.Errorf("write sealed streaming index: %w", err)
	}
	rec.Report = report.Clone()
	return rec, nil
}

func validateStreamingReadArgs(arts *ArtifactStore, taskID string) error {
	if arts == nil {
		return errors.New("nil ArtifactStore")
	}
	if strings.TrimSpace(taskID) == "" {
		return nex.ErrStreamingReport
	}
	return nil
}

func LoadSealedStreamingReport(arts *ArtifactStore, taskID string, generation uint64, workerPub nex.Public) (SealedStreamingReport, error) {
	if err := validateStreamingReadArgs(arts, taskID); err != nil {
		return SealedStreamingReport{}, err
	}
	rawIdx, err := os.ReadFile(StreamingSidecarPath(arts, taskID, generation, ".sealed.json"))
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

func LoadInFlightStreamingReport(arts *ArtifactStore, taskID string, generation uint64, workerPub nex.Public) (*nex.StreamingWorkReport, error) {
	if err := validateStreamingReadArgs(arts, taskID); err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(StreamingSidecarPath(arts, taskID, generation, ".state.json"))
	if err != nil {
		return nil, err
	}
	return DecodeAndVerifyStreamingReport(raw, workerPub, false)
}

func VerifyStreamingReportStrict(workerPub nex.Public, report *nex.StreamingWorkReport) error {
	return nex.VerifyStreamingWorkReportStrict(workerPub, report)
}

func VerifyStreamingCheckpointsIncremental(workerPub nex.Public, taskID string, generation uint64, checkpoints []nex.WorkCheckpoint, finalSummary, sealedRootDigest string, sealSig []byte) error {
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

func StreamingSidecarPath(arts *ArtifactStore, taskID string, generation uint64, suffix string) string {
	key := nex.Hash(fmt.Sprintf("streaming-report\x00%s\x00%d", taskID, generation))
	return filepath.Join(arts.dir, streamingIndexDirName, key+suffix)
}

func writeInFlightStreamingState(arts *ArtifactStore, report *nex.StreamingWorkReport) error {
	if arts == nil || report == nil {
		return nil
	}
	raw, err := json.Marshal(report)
	if err != nil {
		return err
	}
	return WriteArtifactSidecarAtomic(StreamingSidecarPath(arts, report.TaskID, report.Generation, ".state.json"), raw)
}
