package swarm

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestStreamingWorkReport_SessionCheckpointSealAndArtifactStore(t *testing.T) {
	worker, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	workerPub, err := worker.Public()
	if err != nil {
		t.Fatal(err)
	}

	arts, err := OpenArtifactStore(filepath.Join(t.TempDir(), "artifacts"))
	if err != nil {
		t.Fatalf("OpenArtifactStore: %v", err)
	}

	taskID := nex.Hash("stream-task-v3-1")
	baseTS := time.Date(2026, 12, 10, 2, 0, 0, 0, time.UTC)

	sess, err := NewStreamingReportSession(arts, worker, taskID, 1)
	if err != nil {
		t.Fatalf("NewStreamingReportSession: %v", err)
	}

	chunks := []struct {
		body    string
		summary string
		offset  time.Duration
	}{
		{"chunk 1: indexed shards", "indexed shards", 0},
		{"chunk 2: ran unit tests", "unit tests ok", 2 * time.Second},
		{"chunk 3: ran race checks", "race checks ok", 5 * time.Second},
	}
	for i, c := range chunks {
		cp, aErr := sess.AppendCheckpoint([]byte(c.body), c.summary, baseTS.Add(c.offset))
		if aErr != nil {
			t.Fatalf("AppendCheckpoint(%d): %v", i+1, aErr)
		}
		if cp.Seq != uint64(i+1) {
			t.Fatalf("Seq = %d, want %d", cp.Seq, i+1)
		}
	}
	if sess.CheckpointCount() != 3 {
		t.Fatalf("CheckpointCount = %d, want 3", sess.CheckpointCount())
	}

	// Verify in-flight staging persistence & session resume before sealing.
	inFlight, err := LoadInFlightStreamingReport(arts, taskID, 1, workerPub)
	if err != nil {
		t.Fatalf("LoadInFlightStreamingReport: %v", err)
	}
	if len(inFlight.Checkpoints) != 3 || inFlight.Sealed {
		t.Fatalf("unexpected inFlight report: len=%d sealed=%v", len(inFlight.Checkpoints), inFlight.Sealed)
	}

	resumed, err := ResumeStreamingReportSession(arts, worker, taskID, 1)
	if err != nil {
		t.Fatalf("ResumeStreamingReportSession: %v", err)
	}
	cp4, err := resumed.AppendCheckpoint([]byte("chunk 4: final deliverable"), "deliverable ready", baseTS.Add(8*time.Second))
	if err != nil {
		t.Fatalf("resumed AppendCheckpoint(4): %v", err)
	}
	if cp4.Seq != 4 || cp4.PrevCheckpointHash != inFlight.Checkpoints[2].CheckpointHash() {
		t.Fatalf("resumed checkpoint hash chain mismatch: seq=%d prev=%s", cp4.Seq, cp4.PrevCheckpointHash)
	}

	sealed, err := resumed.SealSigned("all 4 chunks verified and sealed")
	if err != nil {
		t.Fatalf("SealSigned: %v", err)
	}
	if !sealed.Report.Sealed || sealed.CheckpointCount != 4 || sealed.ArtifactRef.MediaType != StreamingReportMediaType {
		t.Fatalf("unexpected SealedStreamingReport: %+v", sealed)
	}
	if ref, ok := resumed.SealedRef(); !ok || ref.Digest != sealed.ArtifactRef.Digest {
		t.Fatalf("SealedRef = %+v ok=%v, want %s", ref, ok, sealed.ArtifactRef.Digest)
	}

	// Read back from ArtifactStore by ArtifactRef, by 16-char digest prefix, and by (taskID, gen).
	gotByRef, err := arts.GetStreamingReport(sealed.ArtifactRef, workerPub)
	if err != nil {
		t.Fatalf("GetStreamingReport: %v", err)
	}
	if err := VerifyStreamingReportStrict(workerPub, gotByRef); err != nil {
		t.Fatalf("VerifyStreamingReportStrict: %v", err)
	}

	fullDigest, gotByPrefix, err := arts.GetStreamingReportByDigest(sealed.ArtifactRef.Digest[:16], workerPub)
	if err != nil {
		t.Fatalf("GetStreamingReportByDigest: %v", err)
	}
	if fullDigest != sealed.ArtifactRef.Digest || gotByPrefix.SealedRootDigest != sealed.SealedRootDigest {
		t.Fatalf("digest lookup mismatch: full=%s root=%s", fullDigest, gotByPrefix.SealedRootDigest)
	}

	loaded, err := LoadSealedStreamingReport(arts, taskID, 1, workerPub)
	if err != nil {
		t.Fatalf("LoadSealedStreamingReport: %v", err)
	}
	if loaded.SealedRootDigest != sealed.SealedRootDigest || loaded.ArtifactRef.Digest != sealed.ArtifactRef.Digest || len(loaded.Report.Checkpoints) != 4 {
		t.Fatalf("LoadSealedStreamingReport mismatch: %+v", loaded)
	}

	if err := VerifyStreamingCheckpointsIncremental(
		workerPub,
		taskID,
		1,
		loaded.Report.Checkpoints,
		loaded.Report.FinalSummary,
		loaded.Report.SealedRootDigest,
		loaded.Report.SealSignature,
	); err != nil {
		t.Fatalf("VerifyStreamingCheckpointsIncremental: %v", err)
	}
}

func TestStreamingWorkReport_FailClosedAdversarialCases(t *testing.T) {
	worker, _ := nex.NewIdentity()
	other, _ := nex.NewIdentity()
	workerPub, _ := worker.Public()
	otherPub, _ := other.Public()

	arts, err := OpenArtifactStore(filepath.Join(t.TempDir(), "artifacts-adv"))
	if err != nil {
		t.Fatal(err)
	}

	taskID := nex.Hash("adv-streaming-task")
	now := time.Date(2026, 12, 10, 2, 10, 0, 0, time.UTC)

	// 1. Unsealed report must fail closed on PutStreamingReport.
	unsealed, err := nex.NewStreamingWorkReport(taskID, 1, workerPub.ID())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := unsealed.AppendCheckpoint(worker, []byte("c1"), "c1", now); err != nil {
		t.Fatal(err)
	}
	if _, err := arts.PutStreamingReport(workerPub, unsealed); !errors.Is(err, nex.ErrStreamingSealIntegrity) {
		t.Fatalf("PutStreamingReport(unsealed) got %v, want ErrStreamingSealIntegrity", err)
	}

	// 2. Unsigned Seal() without SealSigned() must fail closed on PutStreamingReport.
	unsignedSeal := unsealed.Clone()
	if _, err := unsignedSeal.Seal("unsigned seal"); err != nil {
		t.Fatal(err)
	}
	if _, err := arts.PutStreamingReport(workerPub, unsignedSeal); !errors.Is(err, nex.ErrStreamingSealIntegrity) {
		t.Fatalf("PutStreamingReport(unsigned Seal) got %v, want ErrStreamingSealIntegrity", err)
	}
	// If persisted as raw JSON via Put, GetStreamingReport MUST still reject unsigned Seal fail-closed.
	rawUnsignedRef, err := arts.Put([]byte(func() string {
		// Ensure non-strict PutStreamingReport is bypassed only via raw Put to test Get fail-closed.
		return fmt.Sprintf(`{"task_id":%q,"generation":1,"worker_id":%q,"checkpoints":[{"task_id":%q,"generation":1,"seq":1,"prev_checkpoint_hash":%q,"chunk_sha256":%q,"chunk_bytes":"YzE=","summary":"c1","timestamp_utc":%q,"worker_id":%q,"signature":""}],"sealed":true,"final_summary":"unsigned","sealed_root_digest":%q}`,
			taskID, workerPub.ID(), taskID, unsignedSeal.Checkpoints[0].PrevCheckpointHash,
			unsignedSeal.Checkpoints[0].ChunkSHA256, unsignedSeal.Checkpoints[0].TimestampUTC,
			workerPub.ID(), unsignedSeal.SealedRootDigest)
	}()), StreamingReportMediaType)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := arts.GetStreamingReport(rawUnsignedRef, workerPub); err == nil {
		t.Fatal("expected GetStreamingReport to reject unsigned/tampered raw payload")
	}

	// 3. Valid SealSigned session -> post-seal AppendCheckpoint & double SealSigned fail closed.
	sess, err := NewStreamingReportSession(arts, worker, taskID, 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sess.AppendCheckpoint([]byte("step-1"), "s1", now); err != nil {
		t.Fatal(err)
	}
	// Backdated clock must fail closed.
	if _, err := sess.AppendCheckpoint([]byte("step-back"), "back", now.Add(-1*time.Second)); !errors.Is(err, nex.ErrStreamingReport) {
		t.Fatalf("backdated AppendCheckpoint got %v, want ErrStreamingReport", err)
	}
	if _, err := sess.AppendCheckpoint([]byte("step-2"), "s2", now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	sealed, err := sess.SealSigned("done")
	if err != nil {
		t.Fatalf("SealSigned: %v", err)
	}
	if _, err := sess.AppendCheckpoint([]byte("step-3"), "post-seal", now.Add(2*time.Second)); !errors.Is(err, nex.ErrStreamingReportSealed) {
		t.Fatalf("post-seal AppendCheckpoint got %v, want ErrStreamingReportSealed", err)
	}
	if _, err := sess.SealSigned("double"); !errors.Is(err, nex.ErrStreamingReportSealed) {
		t.Fatalf("double SealSigned got %v, want ErrStreamingReportSealed", err)
	}

	// 4. Wrong worker public key fails closed.
	if _, err := arts.GetStreamingReport(sealed.ArtifactRef, otherPub); !errors.Is(err, nex.ErrStreamingSignature) {
		t.Fatalf("wrong workerPub GetStreamingReport got %v, want ErrStreamingSignature", err)
	}
	if _, err := LoadSealedStreamingReport(arts, taskID, 2, otherPub); !errors.Is(err, nex.ErrStreamingSignature) {
		t.Fatalf("wrong workerPub LoadSealedStreamingReport got %v, want ErrStreamingSignature", err)
	}

	// 5. Tampered PrevCheckpointHash or ChunkBytes or FinalSummary fails strict verification.
	brokenPrev := sealed.Report.Clone()
	brokenPrev.Checkpoints[1].PrevCheckpointHash = nex.Hash("tampered")
	if err := VerifyStreamingReportStrict(workerPub, brokenPrev); !errors.Is(err, nex.ErrStreamingPrevHash) {
		t.Fatalf("tampered PrevCheckpointHash got %v, want ErrStreamingPrevHash", err)
	}

	tamperedChunk := sealed.Report.Clone()
	tamperedChunk.Checkpoints[0].ChunkBytes[0] ^= 0xff
	if err := VerifyStreamingReportStrict(workerPub, tamperedChunk); !errors.Is(err, nex.ErrStreamingChunkDigest) {
		t.Fatalf("tampered ChunkBytes got %v, want ErrStreamingChunkDigest", err)
	}

	tamperedSummary := sealed.Report.Clone()
	tamperedSummary.FinalSummary = "forged"
	if err := VerifyStreamingReportStrict(workerPub, tamperedSummary); !errors.Is(err, nex.ErrStreamingSealIntegrity) {
		t.Fatalf("tampered FinalSummary got %v, want ErrStreamingSealIntegrity", err)
	}

	// 6. On-disk corruption in ArtifactStore fails digest verification on GetStreamingReport.
	artPath := filepath.Join(arts.dir, sealed.ArtifactRef.Digest)
	rawBytes, err := os.ReadFile(artPath)
	if err != nil {
		t.Fatal(err)
	}
	corrupt := append([]byte(nil), rawBytes...)
	corrupt[len(corrupt)-2] ^= 0x01
	if err := os.WriteFile(artPath, corrupt, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := arts.GetStreamingReport(sealed.ArtifactRef, workerPub); err == nil {
		t.Fatal("expected corrupted ArtifactStore file to fail GetStreamingReport")
	}
}

func TestStreamingWorkReport_ConcurrentRace(t *testing.T) {
	worker, _ := nex.NewIdentity()
	arts, err := OpenArtifactStore(filepath.Join(t.TempDir(), "artifacts-race"))
	if err != nil {
		t.Fatal(err)
	}
	sess, err := NewStreamingReportSession(arts, worker, nex.Hash("race-stream"), 1)
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	errCh := make(chan error, 8)
	for r := 0; r < 3; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_ = sess.Snapshot()
					_ = sess.CheckpointCount()
					_, _ = sess.SealedRef()
				}
			}
		}()
	}

	for i := 0; i < 12; i++ {
		if _, aErr := sess.AppendCheckpoint([]byte(fmt.Sprintf("chunk-%d", i)), fmt.Sprintf("summary-%d", i), time.Time{}); aErr != nil {
			close(stop)
			t.Fatalf("AppendCheckpoint(%d): %v", i, aErr)
		}
	}
	sealed, err := sess.SealSigned("concurrent stream sealed")
	if err != nil {
		close(stop)
		t.Fatalf("SealSigned: %v", err)
	}
	close(stop)
	wg.Wait()
	close(errCh)
	for rErr := range errCh {
		if rErr != nil {
			t.Fatal(rErr)
		}
	}

	if err := sess.VerifyStrict(); err != nil {
		t.Fatalf("sess.VerifyStrict: %v", err)
	}
	if sealed.CheckpointCount != 12 {
		t.Fatalf("CheckpointCount = %d, want 12", sealed.CheckpointCount)
	}
}

func TestV3_ShardedStoreAndStreamingEndToEnd(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()

	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	t.Setenv(EnvSQLDriver, "sqlite")
	t.Setenv(EnvGoalStore, GoalStoreSharded)
	t.Setenv(EnvGoalStoreShards, "16")

	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(25*time.Millisecond, 15*time.Millisecond)

	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "V3 Sharded + Streaming E2E",
		GoalPurpose:       "Combine ShardedGoalStore and ArtifactStore StreamingWorkReport",
		CoordinatorConvID: "conv-e2e-coord",
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID

	lsSwarm, err := mgr.getLiveShallow(sid)
	if err != nil {
		t.Fatal(err)
	}
	arts, err := mgr.ensureArtifacts(lsSwarm)
	if err != nil {
		t.Fatal(err)
	}

	worker, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	workerPub, err := worker.Public()
	if err != nil {
		t.Fatal(err)
	}

	spec := nex.TaskSpec{
		GoalID:            snap.NexumGoalID,
		Nonce:             "v3-e2e-task",
		Purpose:           "Stream work checkpoints and seal into ArtifactStore",
		Scope:             "swarm/v3-e2e",
		Authority:         workerPub,
		SpecificationHash: nex.Hash("e2e-spec"),
		AcceptanceHash:    nex.Hash("e2e-acc"),
		FailurePolicyHash: nex.Hash("e2e-fail"),
		Outputs:           []string{"output"},
	}

	sharded, err := mgr.OpenSwarmShardedGoalStore(sid, ShardedGoalStoreOptions{
		Config: nex.ShardedGoalStoreConfig{ShardCount: 16},
	})
	if err != nil {
		t.Fatalf("OpenSwarmShardedGoalStore: %v", err)
	}
	defer func() { _ = sharded.Close() }()

	if err := sharded.PutSpecsBatch([]nex.TaskSpec{spec}); err != nil {
		t.Fatalf("PutSpecsBatch: %v", err)
	}
	dequeued, ok, err := sharded.ReadyDequeue()
	if err != nil || !ok || dequeued.ID != spec.ID() {
		t.Fatalf("ReadyDequeue = %+v ok=%v err=%v", dequeued, ok, err)
	}

	sess, err := NewStreamingReportSession(arts, worker, dequeued.ID, 1)
	if err != nil {
		t.Fatalf("NewStreamingReportSession: %v", err)
	}
	baseTS := time.Date(2026, 12, 10, 2, 15, 0, 0, time.UTC)
	for i := 1; i <= 3; i++ {
		if _, err := sess.AppendCheckpoint([]byte(fmt.Sprintf("e2e-part-%d", i)), fmt.Sprintf("part-%d", i), baseTS.Add(time.Duration(i)*time.Second)); err != nil {
			t.Fatalf("AppendCheckpoint(%d): %v", i, err)
		}
	}
	sealed, err := sess.SealSigned("e2e task complete")
	if err != nil {
		t.Fatalf("SealSigned: %v", err)
	}
	if err := nex.VerifyStreamingWorkReportStrict(workerPub, sealed.Report); err != nil {
		t.Fatalf("VerifyStreamingWorkReportStrict: %v", err)
	}

	if _, err := sharded.CompleteTask(dequeued.ID, nex.TaskAccepted, sealed.ArtifactRef.Digest); err != nil {
		t.Fatalf("CompleteTask: %v", err)
	}

	loaded, err := LoadSealedStreamingReport(arts, dequeued.ID, 1, workerPub)
	if err != nil {
		t.Fatalf("LoadSealedStreamingReport: %v", err)
	}
	if loaded.SealedRootDigest != sealed.SealedRootDigest {
		t.Fatalf("loaded SealedRootDigest mismatch")
	}
	gotTask, err := sharded.GetTask(dequeued.ID)
	if err != nil || gotTask.State != nex.ShardedTaskCompleted || gotTask.ResultDigest != sealed.ArtifactRef.Digest {
		t.Fatalf("unexpected GetTask: %+v err=%v", gotTask, err)
	}
}
