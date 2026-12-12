package swarm

import (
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
	worker, workerPub := v3TestIdentity(t)
	arts, err := OpenArtifactStore(filepath.Join(t.TempDir(), "artifacts"))
	noErr(t, err, "OpenArtifactStore")
	taskID, baseTS := nex.Hash("stream-task-v3-1"), time.Date(2026, 12, 10, 2, 0, 0, 0, time.UTC)

	sess, err := NewStreamingReportSession(arts, worker, taskID, 1)
	noErr(t, err, "NewStreamingReportSession")
	for i, c := range []struct {
		body, summary string
		off           time.Duration
	}{
		{"chunk 1: indexed shards", "indexed shards", 0},
		{"chunk 2: ran unit tests", "unit tests ok", 2 * time.Second},
		{"chunk 3: ran race checks", "race checks ok", 5 * time.Second},
	} {
		cp, err := sess.AppendCheckpoint([]byte(c.body), c.summary, baseTS.Add(c.off))
		wantTrue(t, err == nil && cp.Seq == uint64(i+1), "AppendCheckpoint(%d): cp=%+v err=%v", i+1, cp, err)
	}
	wantEq(t, sess.CheckpointCount(), 3, "CheckpointCount")

	inFlight, err := LoadInFlightStreamingReport(arts, taskID, 1, workerPub)
	wantTrue(t, err == nil && len(inFlight.Checkpoints) == 3 && !inFlight.Sealed, "LoadInFlightStreamingReport: rep=%+v err=%v", inFlight, err)
	resumed, err := ResumeStreamingReportSession(arts, worker, taskID, 1)
	noErr(t, err, "ResumeStreamingReportSession")
	cp4, err := resumed.AppendCheckpoint([]byte("chunk 4: final deliverable"), "deliverable ready", baseTS.Add(8*time.Second))
	wantTrue(t, err == nil && cp4.Seq == 4 && cp4.PrevCheckpointHash == inFlight.Checkpoints[2].CheckpointHash(), "resumed AppendCheckpoint: cp4=%+v err=%v", cp4, err)

	sealed, err := resumed.SealSigned("all 4 chunks verified and sealed")
	wantTrue(t, err == nil && sealed.Report.Sealed && sealed.CheckpointCount == 4 && sealed.ArtifactRef.MediaType == StreamingReportMediaType, "SealSigned: %+v err=%v", sealed, err)
	ref, ok := resumed.SealedRef()
	wantTrue(t, ok && ref.Digest == sealed.ArtifactRef.Digest, "SealedRef: %+v ok=%v", ref, ok)

	gotByRef, err := arts.GetStreamingReport(sealed.ArtifactRef, workerPub)
	noErr(t, err, "GetStreamingReport")
	noErr(t, VerifyStreamingReportStrict(workerPub, gotByRef), "VerifyStreamingReportStrict")
	fullDigest, gotByPrefix, err := arts.GetStreamingReportByDigest(sealed.ArtifactRef.Digest[:16], workerPub)
	wantTrue(t, err == nil && fullDigest == sealed.ArtifactRef.Digest && gotByPrefix.SealedRootDigest == sealed.SealedRootDigest, "GetStreamingReportByDigest: full=%s err=%v", fullDigest, err)
	loaded, err := LoadSealedStreamingReport(arts, taskID, 1, workerPub)
	wantTrue(t, err == nil && loaded.SealedRootDigest == sealed.SealedRootDigest && loaded.ArtifactRef.Digest == sealed.ArtifactRef.Digest && len(loaded.Report.Checkpoints) == 4, "LoadSealedStreamingReport: %+v err=%v", loaded, err)
	noErr(t, VerifyStreamingCheckpointsIncremental(workerPub, taskID, 1, loaded.Report.Checkpoints, loaded.Report.FinalSummary, loaded.Report.SealedRootDigest, loaded.Report.SealSignature), "VerifyStreamingCheckpointsIncremental")
}

func TestStreamingWorkReport_FailClosedAdversarialCases(t *testing.T) {
	worker, workerPub := v3TestIdentity(t)
	_, otherPub := v3TestIdentity(t)
	arts, err := OpenArtifactStore(filepath.Join(t.TempDir(), "artifacts-adv"))
	noErr(t, err, "OpenArtifactStore")
	taskID, now := nex.Hash("adv-streaming-task"), time.Date(2026, 12, 10, 2, 10, 0, 0, time.UTC)

	unsealed, _ := nex.NewStreamingWorkReport(taskID, 1, workerPub.ID())
	noErr(t, drop(unsealed.AppendCheckpoint(worker, []byte("c1"), "c1", now)), "AppendCheckpoint")
	wantTrue(t, errors.Is(drop(arts.PutStreamingReport(workerPub, unsealed)), nex.ErrStreamingSealIntegrity), "PutStreamingReport(unsealed)")
	unsignedSeal := unsealed.Clone()
	_, _ = unsignedSeal.Seal("unsigned seal")
	wantTrue(t, errors.Is(drop(arts.PutStreamingReport(workerPub, unsignedSeal)), nex.ErrStreamingSealIntegrity), "PutStreamingReport(unsigned)")
	rawUnsignedRef, err := arts.Put([]byte(fmt.Sprintf(
		`{"task_id":%q,"generation":1,"worker_id":%q,"checkpoints":[{"task_id":%q,"generation":1,"seq":1,"prev_checkpoint_hash":%q,"chunk_sha256":%q,"chunk_bytes":"YzE=","summary":"c1","timestamp_utc":%q,"worker_id":%q,"signature":""}],"sealed":true,"final_summary":"unsigned","sealed_root_digest":%q}`,
		taskID, workerPub.ID(), taskID, unsignedSeal.Checkpoints[0].PrevCheckpointHash,
		unsignedSeal.Checkpoints[0].ChunkSHA256, unsignedSeal.Checkpoints[0].TimestampUTC,
		workerPub.ID(), unsignedSeal.SealedRootDigest)), StreamingReportMediaType)
	noErr(t, err, "Put raw unsigned")
	wantErr(t, drop(arts.GetStreamingReport(rawUnsignedRef, workerPub)))

	sess, _ := NewStreamingReportSession(arts, worker, taskID, 2)
	noErr(t, drop(sess.AppendCheckpoint([]byte("step-1"), "s1", now)), "step-1")
	wantTrue(t, errors.Is(drop(sess.AppendCheckpoint([]byte("back"), "back", now.Add(-time.Second))), nex.ErrStreamingReport), "backdated checkpoint must fail")
	noErr(t, drop(sess.AppendCheckpoint([]byte("step-2"), "s2", now.Add(time.Second))), "step-2")
	sealed, err := sess.SealSigned("done")
	noErr(t, err, "SealSigned")
	wantTrue(t, errors.Is(drop(sess.AppendCheckpoint([]byte("step-3"), "post", now.Add(2*time.Second))), nex.ErrStreamingReportSealed), "post-seal append must fail")
	wantTrue(t, errors.Is(drop(sess.SealSigned("double")), nex.ErrStreamingReportSealed), "double SealSigned must fail")

	wantTrue(t, errors.Is(drop(arts.GetStreamingReport(sealed.ArtifactRef, otherPub)), nex.ErrStreamingSignature), "wrong pub GetStreamingReport")
	wantTrue(t, errors.Is(drop(LoadSealedStreamingReport(arts, taskID, 2, otherPub)), nex.ErrStreamingSignature), "wrong pub LoadSealedStreamingReport")
	for _, tc := range []struct {
		name   string
		mutate func(*nex.StreamingWorkReport)
		want   error
	}{
		{"prev_hash", func(r *nex.StreamingWorkReport) { r.Checkpoints[1].PrevCheckpointHash = nex.Hash("tampered") }, nex.ErrStreamingPrevHash},
		{"chunk_bytes", func(r *nex.StreamingWorkReport) { r.Checkpoints[0].ChunkBytes[0] ^= 0xff }, nex.ErrStreamingChunkDigest},
		{"final_summary", func(r *nex.StreamingWorkReport) { r.FinalSummary = "forged" }, nex.ErrStreamingSealIntegrity},
	} {
		cl := sealed.Report.Clone()
		tc.mutate(cl)
		wantTrue(t, errors.Is(VerifyStreamingReportStrict(workerPub, cl), tc.want), "tampered %s", tc.name)
	}

	artPath := filepath.Join(arts.Directory(), sealed.ArtifactRef.Digest)
	rawBytes, _ := os.ReadFile(artPath)
	rawBytes[len(rawBytes)-2] ^= 0x01
	noErr(t, os.WriteFile(artPath, rawBytes, 0o600), "corrupt artifact file")
	wantErr(t, drop(arts.GetStreamingReport(sealed.ArtifactRef, workerPub)))
}

func TestStreamingWorkReport_ConcurrentRace(t *testing.T) {
	worker, _ := nex.NewIdentity()
	arts, _ := OpenArtifactStore(filepath.Join(t.TempDir(), "artifacts-race"))
	sess, err := NewStreamingReportSession(arts, worker, nex.Hash("race-stream"), 1)
	noErr(t, err, "NewStreamingReportSession")

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 3 {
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
	for i := range 12 {
		if _, err := sess.AppendCheckpoint([]byte(fmt.Sprintf("chunk-%d", i)), fmt.Sprintf("summary-%d", i), time.Time{}); err != nil {
			close(stop)
			t.Fatal(err)
		}
	}
	sealed, err := sess.SealSigned("concurrent stream sealed")
	close(stop)
	wg.Wait()
	noErr(t, err, "SealSigned")
	noErr(t, sess.VerifyStrict(), "VerifyStrict")
	wantEq(t, sealed.CheckpointCount, 12, "CheckpointCount")
}

func TestV3_ShardedStoreAndStreamingEndToEnd(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	t.Setenv(EnvSQLDriver, "sqlite")
	t.Setenv(EnvGoalStore, GoalStoreSharded)
	t.Setenv(EnvGoalStoreShards, "16")

	f := newTestHarness(t).initSwarm("conv-e2e-coord", "V3 Sharded + Streaming E2E", "Combine ShardedGoalStore and StreamingWorkReport")
	arts, err := f.mgr.ensureArtifacts(f.live())
	noErr(t, err, "ensureArtifacts")
	worker, workerPub := v3TestIdentity(t)
	spec := nex.TaskSpec{
		GoalID: f.state().NexumGoalID, Nonce: "v3-e2e-task", Purpose: "Stream & seal", Scope: "swarm/v3-e2e",
		Authority: workerPub, SpecificationHash: nex.Hash("e2e-spec"), AcceptanceHash: nex.Hash("e2e-acc"), FailurePolicyHash: nex.Hash("e2e-fail"),
		Outputs: []string{"output"},
	}

	sharded, err := f.mgr.OpenSwarmShardedGoalStore(f.id, ShardedGoalStoreOptions{Config: nex.ShardedGoalStoreConfig{ShardCount: 16}})
	noErr(t, err, "OpenSwarmShardedGoalStore")
	defer func() { _ = sharded.Close() }()
	noErr(t, sharded.PutSpecsBatch([]nex.TaskSpec{spec}), "PutSpecsBatch")
	dequeued, ok, err := sharded.ReadyDequeue()
	wantTrue(t, err == nil && ok && dequeued.ID == spec.ID(), "ReadyDequeue: %+v ok=%v err=%v", dequeued, ok, err)

	sess, _ := NewStreamingReportSession(arts, worker, dequeued.ID, 1)
	baseTS := time.Date(2026, 12, 10, 2, 15, 0, 0, time.UTC)
	for i := 1; i <= 3; i++ {
		noErr(t, drop(sess.AppendCheckpoint([]byte(fmt.Sprintf("e2e-part-%d", i)), fmt.Sprintf("part-%d", i), baseTS.Add(time.Duration(i)*time.Second))), "AppendCheckpoint")
	}
	sealed, err := sess.SealSigned("e2e task complete")
	noErr(t, err, "SealSigned")
	noErr(t, nex.VerifyStreamingWorkReportStrict(workerPub, sealed.Report), "VerifyStreamingWorkReportStrict")
	noErr(t, drop(sharded.CompleteTask(dequeued.ID, nex.TaskAccepted, sealed.ArtifactRef.Digest)), "CompleteTask")
	loaded, err := LoadSealedStreamingReport(arts, dequeued.ID, 1, workerPub)
	wantTrue(t, err == nil && loaded.SealedRootDigest == sealed.SealedRootDigest, "LoadSealedStreamingReport: %+v err=%v", loaded, err)
	gotTask, err := sharded.GetTask(dequeued.ID)
	wantTrue(t, err == nil && gotTask.State == nex.ShardedTaskCompleted && gotTask.ResultDigest == sealed.ArtifactRef.Digest, "GetTask: %+v err=%v", gotTask, err)
}
