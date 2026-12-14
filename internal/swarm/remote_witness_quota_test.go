package swarm

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

type reviewDispatchRecordingFed struct {
	modeATaskProfileFed
	mu         sync.Mutex
	dispatched []*model.MemberRecord
}

func (f *reviewDispatchRecordingFed) DispatchRemoteReview(_ context.Context, _ string, mem *model.MemberRecord, _ *model.TaskRecord, _ string, _ []byte) error {
	f.mu.Lock()
	f.dispatched = append(f.dispatched, cloneMember(mem))
	f.mu.Unlock()
	return nil
}

func (f *reviewDispatchRecordingFed) snapshotDispatched() []*model.MemberRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*model.MemberRecord, len(f.dispatched))
	copy(out, f.dispatched)
	return out
}

func TestRemoteWitnessQuotaExhaustion_RecordsBucketAndCascades(t *testing.T) {
	t.Setenv(EnvMeshPlacementPolicy, "")
	withSyntheticMultiBucketProfile(t)
	h := newCascadeHarness(t)
	// Keep synthBucketAlpha healthy (95%) in catalog to simulate a stale model cache.
	h.ls.setModels(makeCatalogWith(time.Now(), map[string]float64{
		synthBucketAlpha:     95,
		synthBucketFlashNext: 50,
		synthBucketProNext:   50,
		synthBucketBetaWTU:   40,
		synthBucket3P:        80,
	}))
	fed := &reviewDispatchRecordingFed{}
	fed.selectFn = func(RemoteHostProfileRequest) (RemoteHostProfileSelection, error) {
		return RemoteHostProfileSelection{Local: false, Peer: "peer-q1"}, nil
	}
	h.mgr.SetFederationDispatcher(fed)

	f := h.initSwarm("conv-coord-q1", "Remote Verifier Quota Cascade", "Verify remote 429 records bucket and cascades without AutoEscalate", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoEscalate = boolPtr(false)
		r.AutoDispatch = boolPtr(false)
	})
	spawnComlink := func(name, role, mdl string) *MemberRecord {
		t.Helper()
		m, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
			SwarmID:        f.id,
			CallerConvID:   f.coordConv,
			Name:           name,
			Role:           role,
			Model:          mdl,
			Transport:      TransportComlink,
			ComlinkPeer:    "auto",
			AllowSpillover: false,
			StartParked:    true,
			Brief:          "member " + name,
		})
		noErr(t, err, "SpawnMember", name)
		return m
	}
	workers := make(map[string]string, 5)
	for _, wn := range []string{"w-0", "w-1", "w-2", "w-3", "w-4"} {
		workers[wn] = spawnComlink(wn, RoleWorker, "flash-next").ConversationID
	}
	v1 := spawnComlink("ver-1", RoleVerifier, "alpha-high")
	v2 := spawnComlink("ver-2", RoleVerifier, "alpha-high")
	wantEq(t, v1.BucketID, synthBucketAlpha, "v1 initial bucket")
	wantEq(t, v2.BucketID, synthBucketAlpha, "v2 initial bucket")

	submitReport := func(task, worker, witness string) {
		t.Helper()
		f.task(task, "task "+task, func(r *CreateTaskRequest) { r.Witnesses = []string{witness} })
		f.claim(task, worker)
		f.report(workers[worker], task, "output "+task)
	}
	const quota429 = `fail-closed dissent: remote verifier execution failed: rpc /exa.language_server_pb.LanguageServerService/WaitForConversationFullyIdle status 500: {"code":"internal","message":"transport error (ResourceExhausted, HTTP 429): Individual quota reached. Resets in 1h3m17s."}`

	// 1. Ordinary code-review prose mentioning HTTP 429 must not increment bucket 429s or cascade.
	submitReport("t-prose", "w-0", "ver-1")
	_, err := h.mgr.SubmitRemoteWitnessReview(f.id, "ver-1", "t-prose", true, "Missing backoff for HTTP 429 ResourceExhausted in handler.", &nex.ExecutionAttestation{ModelID: synthCodeAlphaHigh})
	noErr(t, err, "SubmitRemoteWitnessReview prose")
	wantEq(t, h.mgr.BucketController().Recent429Count(synthBucketAlpha), 0, "prose 429 count")
	wantEq(t, f.state().Members["ver-1"].BucketID, synthBucketAlpha, "v1 stays on alpha after prose dissent")

	// 2. Two remote quota-exhausted dissents hit Recent429Count == 2 and cascade ver-1 off alpha
	// without freezing local quotaCtrl (even with AutoEscalate=false).
	submitReport("t-q1", "w-1", "ver-1")
	_, err = h.mgr.SubmitRemoteWitnessReview(f.id, "ver-1", "t-q1", true, quota429, &nex.ExecutionAttestation{ModelID: synthCodeAlphaHigh})
	noErr(t, err, "SubmitRemoteWitnessReview q1")
	wantEq(t, h.mgr.BucketController().Recent429Count(synthBucketAlpha), 1, "first 429 count")

	submitReport("t-q2", "w-2", "ver-1")
	_, err = h.mgr.SubmitRemoteWitnessReview(f.id, "ver-1", "t-q2", true, quota429, &nex.ExecutionAttestation{ModelID: synthCodeAlphaHigh})
	noErr(t, err, "SubmitRemoteWitnessReview q2")
	wantEq(t, h.mgr.BucketController().Recent429Count(synthBucketAlpha), 2, "second 429 count")
	wantTrue(t, !h.mgr.quotaCtrl.IsFrozen("google"), "remote verifier 429 must not freeze local google quotaCtrl")

	v1After := f.state().Members["ver-1"]
	wantTrue(t, v1After.BucketID != synthBucketAlpha, "expected ver-1 to cascade off %s, still %s", synthBucketAlpha, v1After.BucketID)
	wantEq(t, v1After.ModelFamily, "google", "ver-1 stayed in google family")
	newBucket := v1After.BucketID
	newEnum := v1After.ModelEnum

	// 3. Stale late 429 attested against the old exhausted model charges the old bucket only
	// and does not disturb ver-1's already-switched healthy bucket.
	submitReport("t-q3", "w-3", "ver-1")
	_, err = h.mgr.SubmitRemoteWitnessReview(f.id, "ver-1", "t-q3", true, quota429, &nex.ExecutionAttestation{ModelID: synthCodeAlphaHigh})
	noErr(t, err, "SubmitRemoteWitnessReview q3 stale")
	wantEq(t, h.mgr.BucketController().Recent429Count(synthBucketAlpha), 3, "stale 429 charges old bucket")
	wantEq(t, h.mgr.BucketController().Recent429Count(newBucket), 0, "stale 429 must not charge new bucket")
	wantEq(t, f.state().Members["ver-1"].ModelEnum, newEnum, "stale 429 must not switch ver-1 again")

	// 4. Sibling remote verifier ver-2 still on exhausted alpha proactively cascades on ReportWork
	// before DispatchRemoteReview sends the request.
	submitReport("t-q4", "w-4", "ver-2")
	waitFor(t, 2*time.Second, "ver-2 dispatched after proactive cascade", func() bool {
		for _, dm := range fed.snapshotDispatched() {
			if dm.Name == "ver-2" && dm.BucketID != synthBucketAlpha {
				return true
			}
		}
		return false
	})
	wantTrue(t, f.state().Members["ver-2"].BucketID != synthBucketAlpha, "expected ver-2 persisted off %s", synthBucketAlpha)

	// 5. RequireStrictCrossFamily blocks spilling an exhausted Anthropic verifier onto Google
	// while still recording bucket 429s and leaving local anthropic quotaCtrl unfrozen.
	fs := h.initSwarm("conv-coord-q1-strict", "Strict Cross-Family Remote 429", "Respect strict cross-family on remote 429", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoEscalate = boolPtr(false)
		r.AutoDispatch = boolPtr(false)
		r.RequireStrictCrossFamily = true
	})
	spawnStrict := func(name, role, mdl string) *MemberRecord {
		t.Helper()
		m, sErr := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
			SwarmID: fs.id, CallerConvID: fs.coordConv, Name: name, Role: role, Model: mdl,
			Transport: TransportComlink, ComlinkPeer: "auto", StartParked: true, Brief: "member " + name,
		})
		noErr(t, sErr, "SpawnMember", name)
		return m
	}
	strictWorkers := map[string]string{
		"ws-1": spawnStrict("ws-1", RoleWorker, "flash-next").ConversationID,
		"ws-2": spawnStrict("ws-2", RoleWorker, "flash-next").ConversationID,
	}
	vAnth := spawnStrict("ver-anth", RoleVerifier, "opus-high")
	wantEq(t, vAnth.BucketID, synthBucket3P, "vAnth initial bucket")
	for i, tn := range []string{"ts-1", "ts-2"} {
		wn := []string{"ws-1", "ws-2"}[i]
		fs.task(tn, "strict "+tn, func(r *CreateTaskRequest) { r.Witnesses = []string{"ver-anth"} })
		fs.claim(tn, wn)
		fs.report(strictWorkers[wn], tn, "out "+tn)
		_, sErr := h.mgr.SubmitRemoteWitnessReview(fs.id, "ver-anth", tn, true, quota429, &nex.ExecutionAttestation{ModelID: synthCodeOpusHigh})
		noErr(t, sErr, "SubmitRemoteWitnessReview strict", tn)
	}
	wantEq(t, h.mgr.BucketController().Recent429Count(synthBucket3P), 2, "3p 429 count")
	wantTrue(t, !h.mgr.quotaCtrl.IsFrozen("anthropic"), "remote 3p 429 must not freeze local anthropic quotaCtrl")
	wantEq(t, fs.state().Members["ver-anth"].ModelFamily, "anthropic", "strict cross-family kept ver-anth on anthropic")
}
