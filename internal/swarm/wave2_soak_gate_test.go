package swarm_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/execagents"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/extension"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
	"github.com/WillBeebe/nexum/v3/chargeledger"
	"github.com/WillBeebe/nexum/v3/nex"
)

type soakEnv struct {
	ctx                                             context.Context
	mgr                                             *swarm.Manager
	sqlBackend                                      *swarm.SQLStoreBackend
	srv                                             *server.Server
	mockLS                                          *w2MockLS
	soakToken, pluginRoot, dataDir, brainDir, wsURI string
}

type soakSLO1State struct {
	rootID, rootCoordConv, row1, sampleParentWorkerPub string
	vRoot1, vRoot2, bRoot, opRoot                      *swarm.MemberRecord
	allSwarmIDs, sampleParentWitnessPubs               []string
	verifiedArtifactBytes, rawTranscriptBytes, members int64
	sampleParentLease, sampleChildLease                *nex.TaskLease
}

func soakPercentile(samples []time.Duration, pct float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	cp := slices.Clone(samples)
	slices.Sort(cp)
	return cp[min(max(int(float64(len(cp)-1)*pct), 0), len(cp)-1)]
}

func soakCountProofNodes(rep *swarm.SwarmProofReport) (swarms, maxDepth int) {
	if rep == nil {
		return 0, -1
	}
	swarms = 1
	for _, ch := range rep.Children {
		cs, cd := soakCountProofNodes(ch)
		swarms, maxDepth = swarms+cs, max(maxDepth, cd+1)
	}
	return swarms, maxDepth
}

func soakCollectExportedHandoffs(b *swarm.ProofExportBundle, out *[]swarm.ExportedTaskHandoff) {
	if b == nil {
		return
	}
	*out = append(*out, b.TaskHandoffs...)
	for i := range b.ChildRollups {
		soakCollectExportedHandoffs(b.ChildRollups[i].ChildProofs, out)
	}
}

func soakBuildDeliverable(swarmID, taskName string, depth int) string {
	var sb strings.Builder
	sb.Grow(8600)
	fmt.Fprintf(&sb, "# Verified Deliverable: %s/%s (depth=%d)\n## Summary\nDeterministic soak execution completed with full cryptographic attestation.\n\n## Evidence Log\n", swarmID, taskName, depth)
	for i := 0; i < 64; i++ {
		fmt.Fprintf(&sb, "- [check-%02d] swarm=%s task=%s depth=%d invariant=verified sha_chain=intact status=PASS elapsed_us=%d\n", i, swarmID, taskName, depth, 120+i*7)
	}
	return sb.String()
}

func soakWriteSimulatedTranscript(t *testing.T, brainDir, convID string) int64 {
	t.Helper()
	logDir := filepath.Join(brainDir, convID, ".system_generated", "logs")
	w2NoErr(t, os.MkdirAll(logDir, 0o700), "mkdir transcript")
	raw := strings.Repeat(fmt.Sprintf(`{"conv":%q,"step":1,"event":"tool_call","tool":"nex_work_report","status":"ok","note":"deterministic soak transcript payload"}`+"\n", convID), 32)
	w2NoErr(t, os.WriteFile(filepath.Join(logDir, "transcript.jsonl"), []byte(raw), 0o600), "write transcript")
	return int64(len(raw))
}

func soakDecodeFrame(t testing.TB, raw, label string) execagents.OutgoingMessage {
	t.Helper()
	var msg execagents.OutgoingMessage
	if w2NoErr(t, json.Unmarshal([]byte(raw), &msg), label+" decode"); !msg.OK || !msg.ZeroLLMTokens {
		t.Fatalf("%s frame invalid: %+v", label, msg)
	}
	return msg
}

func soakRunAsync(wg *sync.WaitGroup, fn func()) {
	wg.Add(1)
	go func() { defer wg.Done(); fn() }()
}

func soakSLO1Tree(t *testing.T, env *soakEnv) *soakSLO1State {
	t.Helper()
	mgr, slo1Start, rootCoordConv := env.mgr, time.Now(), "conv-soak-root-coord"
	env.mockLS.setConvState(rootCoordConv, 1500, 400, 5, 1)
	// This workload assigns each task to a specific spawned worker. Keep automatic
	// settlement, but do not let idle delegation leads claim leaves between task
	// creation and the corresponding worker's Spawn(TaskName) claim.
	autoDispatch := false

	rootID := w2Init(t, env.ctx, mgr, swarm.InitSwarmRequest{
		CoordinatorConvID: rootCoordConv, Title: "Wave 2 Soak Gate Depth-8 Root", GoalPurpose: "Blueprint §7.4 250-member / depth-8 recursive soak gate",
		ConstitutionalL0: "NEVER violate witness independence or exfiltrate secrets.", AutoSettle: true, AutoDispatch: &autoDispatch, DefaultWitnessCount: 1,
		WorkspaceURIs: []string{env.wsURI}, Budget: &swarm.TreeBudget{MaxTokens: 1_000_000},
		Recursion: &swarm.RecursionPolicy{MaxDepth: 8, MaxChildrenPerNode: 20, MaxActiveSwarms: 250, MaxTreeMembers: 500, MaxConcurrentActive: 500, AllowParallelBranch: true},
	}).SwarmID

	rootLease, err := env.sqlBackend.AcquireSwarmDB(rootID, 0)
	w2NoErr(t, err, "SLO1 AcquireSwarmDB")
	wDB, rDB := rootLease.WriteDB(), rootLease.ReadDB()
	if _ = rootLease.Release(); wDB == nil || rDB == nil || wDB == rDB {
		t.Fatalf("SLO1 expected distinct lock-free SQLite WAL readDB pool")
	}

	ctrl := w2SpawnMixed(t, env.ctx, mgr, rootID, rootCoordConv, []swarm.SpawnMemberRequest{
		{Name: "v-root-1", Role: swarm.RoleVerifier, Model: "pro-next", StartParked: true, Brief: "Root witness 1"},
		{Name: "v-root-2", Role: swarm.RoleVerifier, Model: "pro-next", StartParked: true, Brief: "Root witness 2"},
		{Name: "b-root", Role: swarm.RoleBroker, Brief: "Root chargeledger broker"},
		{Name: "op-root", Role: swarm.RoleOperator, Brief: "Root operator"},
	})
	st := &soakSLO1State{rootID: rootID, rootCoordConv: rootCoordConv, vRoot1: ctrl[0], vRoot2: ctrl[1], bRoot: ctrl[2], opRoot: ctrl[3], allSwarmIDs: []string{rootID}}

	var totalMembers, totalTasks, totalSwarms, subLeaseChains, deadlocks, totalSchedNs, totalWorkNs, verBytes, rawBytes atomic.Int64
	var maxDepth, peakHandles atomic.Int32
	var mu sync.Mutex
	totalMembers.Add(5)
	totalSwarms.Add(1)

	settleBatch := func(sid string, names []string) error {
		snap, ok := mgr.GetSwarm(sid)
		if !ok || snap == nil {
			return fmt.Errorf("GetSwarm(%s) missing for review", sid)
		}
		byWitness := make(map[string][]swarm.WitnessReviewRequest)
		for _, tn := range names {
			tr := snap.Tasks[tn]
			if tr == nil {
				return fmt.Errorf("task %s/%s missing", sid, tn)
			}
			wConvs := make([]string, 0, len(tr.RequiredWitnesses))
			for _, wn := range tr.RequiredWitnesses {
				if wm := snap.Members[wn]; wm != nil && wm.ConversationID != "" {
					wConvs = append(wConvs, wm.ConversationID)
				}
			}
			if len(wConvs) == 0 {
				wConvs = []string{st.vRoot1.ConversationID}
			}
			for _, wc := range wConvs {
				byWitness[wc] = append(byWitness[wc], swarm.WitnessReviewRequest{TaskName: tn, Assessment: "verified soak deliverable"})
			}
		}
		t0 := time.Now()
		for wConv, revs := range byWitness {
			if res, err := mgr.WitnessReviewBatch(swarm.WitnessReviewBatchRequest{SwarmID: sid, CallerConvID: wConv, Reviews: revs}); err != nil || len(res.Errors) > 0 || len(res.Reviewed) != len(revs) {
				return fmt.Errorf("WitnessReviewBatch(%s): err=%v errs=%v got=%d want=%d", sid, err, res.Errors, len(res.Reviewed), len(revs))
			}
		}
		totalSchedNs.Add(time.Since(t0).Nanoseconds())
		postSnap, _ := mgr.GetSwarm(sid)
		for _, tn := range names {
			if postSnap == nil || postSnap.Tasks[tn] == nil || postSnap.Tasks[tn].Status != swarm.TaskStatusAccepted {
				return fmt.Errorf("SLO1 expected AutoSettle accepted on %s/%s", sid, tn)
			}
		}
		totalTasks.Add(int64(len(names)))
		return nil
	}
	reportAndSettle := func(sid, callerConv, tn, summary string, depth int, children []string) {
		deliv := soakBuildDeliverable(sid, tn, depth)
		w2Report(t, mgr, swarm.ReportWorkRequest{SwarmID: sid, CallerConvID: callerConv, TaskName: tn, Content: deliv, Summary: summary, ChildSwarmIDs: children})
		verBytes.Add(int64(len(deliv)))
		w2NoErr(t, settleBatch(sid, []string{tn}), "SLO1 settle "+tn)
	}

	const leafWorkersPerSwarm, leafMicroBatchSize, simulatedWorkQuantum = 20, 5, 5000 * time.Millisecond
	runLeafWave := func(sid, coordConv, nodeTag, pathPrefix string, depth int) {
		var batchWG sync.WaitGroup
		errCh := make(chan error, leafWorkersPerSwarm*2)
		for batchIdx, base := 0, 0; base < leafWorkersPerSwarm; batchIdx, base = batchIdx+1, base+leafMicroBatchSize {
			bLen := min(leafMicroBatchSize, leafWorkersPerSwarm-base)
			mReqs, tReqs, bNames := make([]swarm.SpawnMemberRequest, bLen), make([]swarm.CreateTaskRequest, bLen), make([]string, bLen)
			for j := 0; j < bLen; j++ {
				i, tn := base+j, fmt.Sprintf("t_%s_leaf_%02d", nodeTag, base+j)
				bNames[j] = tn
				tReqs[j] = swarm.CreateTaskRequest{Name: tn, Purpose: "Soak leaf " + tn, OwnedPaths: []string{fmt.Sprintf("%s/leaf_%02d.go", pathPrefix, i)}}
				if depth == 0 {
					tReqs[j].Witnesses = []string{[]string{"v-root-1", "v-root-2"}[batchIdx%2]}
				}
				mReqs[j] = swarm.SpawnMemberRequest{Name: fmt.Sprintf("w-%s-%02d", nodeTag, i), Role: swarm.RoleWorker, TaskName: tn, Brief: "Soak leaf worker"}
			}
			t0 := time.Now()
			w2TasksBatch(t, mgr, sid, coordConv, tReqs)
			workers := w2SpawnMixed(t, env.ctx, mgr, sid, coordConv, mReqs)
			totalSchedNs.Add(time.Since(t0).Nanoseconds())
			totalMembers.Add(int64(len(workers)))
			w2AtomicMax(&peakHandles, int32(env.sqlBackend.OpenHandleCount()))

			soakRunAsync(&batchWG, func() {
				var wWG sync.WaitGroup
				var errs atomic.Int32
				for j, w := range workers {
					mem, tn := w, bNames[j]
					soakRunAsync(&wWG, func() {
						w0 := time.Now()
						rawBytes.Add(soakWriteSimulatedTranscript(t, env.brainDir, mem.ConversationID))
						deliv := soakBuildDeliverable(sid, tn, depth)
						time.Sleep(simulatedWorkQuantum)
						totalWorkNs.Add(time.Since(w0).Nanoseconds())
						r0 := time.Now()
						if _, err := mgr.ReportWork(swarm.ReportWorkRequest{SwarmID: sid, CallerConvID: mem.ConversationID, TaskName: tn, Content: deliv, Summary: "soak leaf ok"}); err != nil {
							errs.Add(1)
							errCh <- err
							return
						}
						totalSchedNs.Add(time.Since(r0).Nanoseconds())
						verBytes.Add(int64(len(deliv)))
					})
				}
				if wWG.Wait(); errs.Load() == 0 {
					if err := settleBatch(sid, bNames); err != nil {
						errCh <- err
					}
				}
			})
		}
		batchWG.Wait()
		close(errCh)
		for e := range errCh {
			t.Fatalf("SLO1 leaf wave %s failed: %v", sid, e)
		}
		if wf, wfErr := mgr.WaitForGraph(sid, 60*time.Second); wfErr != nil || !wf.Healthy || len(wf.Cycles) != 0 {
			deadlocks.Add(int64(len(wf.Cycles)))
			t.Fatalf("SLO1 WaitForGraph(%s) unhealthy: err=%v rep=%+v", sid, wfErr, wf)
		}
	}

	var runBranchNode func(string, string, string, string, int, int, int, uint64, *swarm.TaskRecord, string, []string) string
	runBranchNode = func(parentSwarm, parentCoord, nodeTag, parentPath string, depth, targetMaxDepth, splitAtDepth int, budgetCap uint64, parentTaskClaim *swarm.TaskRecord, parentWorkerPub string, parentWitnessPubs []string) string {
		lead := w2Spawn(t, env.ctx, mgr, parentSwarm, parentCoord, "lead-"+nodeTag, swarm.RoleWorker, "Delegation lead "+nodeTag)
		totalMembers.Add(1)
		parentTaskName := "t_del_" + nodeTag
		w2Task(t, mgr, parentSwarm, parentCoord, parentTaskName, "Delegate subtree "+nodeTag, []string{parentPath}, nil)
		delClaim := w2Claim(t, mgr, swarm.ClaimTaskRequest{SwarmID: parentSwarm, CallerConvID: lead.ConversationID, TaskName: parentTaskName})

		var delWitnessPubs []string
		if pSnap, ok := mgr.GetSwarm(parentSwarm); ok && pSnap != nil {
			for _, wn := range delClaim.RequiredWitnesses {
				if wm := pSnap.Members[wn]; wm != nil && wm.PublicID != "" {
					delWitnessPubs = append(delWitnessPubs, wm.PublicID)
				}
			}
		}
		if parentTaskClaim != nil && parentTaskClaim.Lease != nil && delClaim.Lease != nil {
			w2NoErr(t, nex.VerifySubLeaseChain(*parentTaskClaim.Lease, *delClaim.Lease, parentWitnessPubs), "SLO1 VerifySubLeaseChain")
			subLeaseChains.Add(1)
			mu.Lock()
			if st.sampleParentLease == nil {
				pCopy, cCopy := *parentTaskClaim.Lease, *delClaim.Lease
				st.sampleParentLease, st.sampleChildLease, st.sampleParentWorkerPub, st.sampleParentWitnessPubs = &pCopy, &cCopy, parentWorkerPub, slices.Clone(parentWitnessPubs)
			}
			mu.Unlock()
		}

		childPath, inherit := fmt.Sprintf("%s/d%d", parentPath, depth), true
		childSnap := w2Init(t, env.ctx, mgr, swarm.InitSwarmRequest{
			CoordinatorConvID: lead.ConversationID, ParentSwarmID: parentSwarm, ParentTaskName: parentTaskName, Title: fmt.Sprintf("Soak %s d%d", nodeTag, depth),
			GoalPurpose: fmt.Sprintf("Depth-%d soak node", depth), AutoSettle: true, AutoDispatch: &autoDispatch, InheritVerifiers: &inherit, DefaultWitnessCount: 1, WorkspaceURIs: []string{env.wsURI}, PathEnvelope: []string{childPath}, Budget: &swarm.TreeBudget{OptionalCapTokens: budgetCap},
		})
		if childSnap.Lineage == nil || childSnap.Lineage.Depth != depth || childSnap.Lineage.ParentLease == nil || childSnap.Lineage.SubLeaseEnvelope == nil || childSnap.Lineage.SubLeaseEnvelope.CurrentDepth != depth {
			t.Fatalf("SLO1 child %s lineage mismatch at depth %d: %+v", childSnap.SwarmID, depth, childSnap.Lineage)
		}
		totalSwarms.Add(1)
		w2AtomicMax(&maxDepth, int32(depth))
		w2AtomicMax(&peakHandles, int32(env.sqlBackend.OpenHandleCount()))
		mu.Lock()
		st.allSwarmIDs = append(st.allSwarmIDs, childSnap.SwarmID)
		mu.Unlock()

		runLeafWave(childSnap.SwarmID, lead.ConversationID, nodeTag, childPath, depth)
		if nodeTag == "b" && depth == 1 {
			txRes := w2BudgetTx(t, mgr, swarm.BudgetTransferRequest{SwarmID: rootID, CallerConvID: st.bRoot.ConversationID, Action: "transfer", FromSwarmID: rootID, ToSwarmID: childSnap.SwarmID, Amount: 25_000, Reason: "soak rebalance"})
			recRes := w2BudgetTx(t, mgr, swarm.BudgetTransferRequest{SwarmID: rootID, CallerConvID: st.opRoot.ConversationID, Action: "reclaim", FromSwarmID: childSnap.SwarmID, ToSwarmID: rootID, Amount: 25_000, Reason: "soak reclaim"})
			if !txRes.ConservationOK || !txRes.ReceiptChainOK || txRes.Receipt == nil || !txRes.Receipt.Signed || !recRes.ConservationOK || !recRes.ReceiptChainOK {
				t.Fatalf("SLO1 live budget tx/reclaim invalid: tx=%+v rec=%+v", txRes, recRes)
			}
		}

		if depth < targetMaxDepth {
			if depth == splitAtDepth {
				half := (budgetCap - 20_000) / 2
				var bwg sync.WaitGroup
				for _, br := range [][2]string{{"l", "/left"}, {"r", "/right"}} {
					suf, sub := br[0], br[1]
					soakRunAsync(&bwg, func() {
						runBranchNode(childSnap.SwarmID, lead.ConversationID, nodeTag+suf, childPath+sub, depth+1, targetMaxDepth, -1, half, delClaim, lead.PublicID, delWitnessPubs)
					})
				}
				bwg.Wait()
			} else {
				runBranchNode(childSnap.SwarmID, lead.ConversationID, nodeTag+"n", childPath, depth+1, targetMaxDepth, splitAtDepth, max(budgetCap-45_000, budgetCap/2), delClaim, lead.PublicID, delWitnessPubs)
			}
		} else if depth == 8 {
			d8Probe := w2Spawn(t, env.ctx, mgr, childSnap.SwarmID, lead.ConversationID, "d8-probe", swarm.RoleWorker, "depth-9 probe")
			totalMembers.Add(1)
			w2Task(t, mgr, childSnap.SwarmID, lead.ConversationID, "t_d8_probe", "Probe depth-9 cap", []string{childPath + "/probe.go"}, nil)
			w2Claim(t, mgr, swarm.ClaimTaskRequest{SwarmID: childSnap.SwarmID, CallerConvID: d8Probe.ConversationID, TaskName: "t_d8_probe"})
			_, overErr := mgr.InitSwarm(env.ctx, swarm.InitSwarmRequest{CoordinatorConvID: d8Probe.ConversationID, ParentSwarmID: childSnap.SwarmID, ParentTaskName: "t_d8_probe", Title: "Depth-9 Overflow", GoalPurpose: "Verify MaxDepth=8", PathEnvelope: []string{childPath + "/probe.go"}})
			w2MustErr(t, overErr, "max_depth", "SLO1 depth-9 overflow")
			reportAndSettle(childSnap.SwarmID, d8Probe.ConversationID, "t_d8_probe", "depth-9 cap verified", depth, nil)
		}

		_, err := mgr.FinishSwarmWithOptions(env.ctx, childSnap.SwarmID, lead.ConversationID, swarm.SwarmStatusCompleted, true)
		w2NoErr(t, err, "SLO1 Finish child")
		rawBytes.Add(soakWriteSimulatedTranscript(t, env.brainDir, lead.ConversationID))
		reportAndSettle(parentSwarm, lead.ConversationID, parentTaskName, "subtree settled", depth-1, []string{childSnap.SwarmID})
		return childSnap.SwarmID
	}

	stopReaders := w2StartReadDBReaders(mgr, rootID, 4, 0, 50*time.Millisecond)
	var treeWG sync.WaitGroup
	soakRunAsync(&treeWG, func() { runLeafWave(rootID, rootCoordConv, "d0", "pkg/root", 0) })
	soakRunAsync(&treeWG, func() { runBranchNode(rootID, rootCoordConv, "a", "pkg/a", 1, 8, -1, 450_000, nil, "", nil) })
	soakRunAsync(&treeWG, func() { runBranchNode(rootID, rootCoordConv, "b", "pkg/b", 1, 2, 1, 260_000, nil, "", nil) })
	treeWG.Wait()
	reads, err := stopReaders()
	w2NoErr(t, err, "SLO1 concurrent readDB")

	if stAfter := w2BudgetTx(t, mgr, swarm.BudgetTransferRequest{SwarmID: rootID, CallerConvID: rootCoordConv, Action: "status"}); !stAfter.ConservationOK || !stAfter.ReceiptChainOK || stAfter.Scopes[rootID].Available+stAfter.ChildGrantsTotal != stAfter.RootMaxTokens {
		t.Fatalf("SLO1 chargeledger conservation mismatch: %+v", stAfter)
	}

	pAct, pWaitPhase, mWork, mWait, nowSnap := int64(0), int64(0), int64(0), int64(0), time.Now().UTC()
	for _, sid := range st.allSwarmIDs {
		if sn, ok := mgr.GetSwarm(sid); ok && sn != nil {
			for _, tr := range sn.Tasks {
				pd := swarm.SnapshotTaskPhaseDurations(tr, nowSnap)
				pAct, pWaitPhase = pAct+pd[swarm.TaskStatusActive], pWaitPhase+pd[swarm.TaskStatusUnclaimed]+pd[swarm.TaskStatusReported]+pd[swarm.TaskStatusReviewed]
			}
			if rm := swarm.SnapshotRuntimeMetrics(sn, nowSnap); rm != nil {
				mWork, mWait = mWork+rm.WorkingMemberMs, mWait+rm.WaitingMemberMs
			}
		}
	}
	var schedIdlePct, memIdle float64
	if tot := pAct + pWaitPhase; tot > 0 {
		schedIdlePct = 100.0 * float64(pWaitPhase) / float64(tot)
	} else if sNs, wNs := totalSchedNs.Load(), totalWorkNs.Load(); sNs+wNs > 0 {
		schedIdlePct = 100.0 * float64(sNs) / float64(sNs+wNs)
	}
	if mWork+mWait > 0 {
		memIdle = 100.0 * float64(mWait) / float64(mWork+mWait)
	}
	el, mems, tks, sws, md, ph, dl := time.Since(slo1Start).Round(time.Millisecond), totalMembers.Load(), totalTasks.Load(), totalSwarms.Load(), maxDepth.Load(), peakHandles.Load(), deadlocks.Load()
	st.members, st.verifiedArtifactBytes, st.rawTranscriptBytes = mems, verBytes.Load(), rawBytes.Load()
	t.Logf("[SLO 1] elapsed=%v members=%d tasks=%d swarms=%d depth=%d handles_peak=%d sublease=%d readDB=%d task_sched=%.2f%% member_idle=%.2f%%",
		el, mems, tks, sws, md, ph, subLeaseChains.Load(), reads, schedIdlePct, memIdle)
	if mems < 250 || tks < 250 || md != 8 || ph != 1 || dl != 0 || schedIdlePct > 35.0 || memIdle > 35.0 {
		t.Fatalf("SLO1 gate failed: members=%d tasks=%d depth=%d handles=%d deadlocks=%d sched=%.2f%% memIdle=%.2f%%", mems, tks, md, ph, dl, schedIdlePct, memIdle)
	}
	st.row1 = fmt.Sprintf("| SLO 1 (250-Member / Depth-8 Tree & Idle) | >=250 members/tasks, depth=8, per_tree+readDB, idle<=35%%, 0 deadlocks | members=%d, tasks=%d, swarms=%d, max_depth=%d, handles_peak=%d, sublease_chains=%d, readDB_queries=%d, task_sched=%.2f%%, member_idle=%.2f%%, deadlocks=%d, elapsed=%v | PASS |",
		mems, tks, sws, md, ph, subLeaseChains.Load(), reads, schedIdlePct, memIdle, dl, el)
	return st
}

func soakPickAccordVotersAndExport(t *testing.T, env *soakEnv, st *soakSLO1State) ([]swarm.ExportedTaskHandoff, swarm.ExportedAccordBundle, swarm.ExportedAccordBundle) {
	t.Helper()
	rootSnap, ok := env.mgr.GetSwarm(st.rootID)
	if !ok || rootSnap == nil {
		t.Fatalf("SLO4/5 root swarm %s not found", st.rootID)
	}
	var voters []*swarm.MemberRecord
	for _, n := range []string{st.vRoot1.Name, st.vRoot2.Name} {
		if m := rootSnap.Members[n]; m != nil && m.Role == swarm.RoleVerifier && m.State != swarm.MemberStateKilled && !m.NeedsRotation {
			voters = append(voters, m)
		}
	}
	for idx := 1; len(voters) < 2; idx++ {
		if cName := fmt.Sprintf("v-accord-%d", idx); rootSnap.Members[cName] == nil {
			voters = append(voters, w2Spawn(t, env.ctx, env.mgr, st.rootID, st.rootCoordConv, cName, swarm.RoleVerifier, "Accord verifier"))
			st.members++
		}
	}
	boundTask := nex.TaskSpec{Nonce: "soak-release-gate", Purpose: "Release readiness gate actuated via Accord", Scope: "swarm/soak-release-gate", Outputs: []string{"output"}}
	w2OpenAndDecideAccord(t, env.mgr, st.rootID, st.rootCoordConv, "g-soak-public", "Wave 2 Soak Gate public vote", nex.BallotPrivacyPublic, voters, "certify", "Certify Wave 2 Soak Gate", &boundTask, false, nil)
	w2OpenAndDecideAccord(t, env.mgr, st.rootID, st.rootCoordConv, "g-soak-sealed", "Wave 2 Soak Gate two_phase_sealed vote", swarm.BallotPrivacyTwoPhaseSealed, voters, "certify", "Certify Wave 2 Soak Gate", &boundTask, false, []string{voters[0].Name + " verified depth-8 soak metrics", voters[1].Name + " verified cryptographic proofs"})
	exportedTree, err := env.mgr.ExportSwarmProofs(swarm.ExportProofsRequest{SwarmID: st.rootID, IncludeChildren: true})
	if w2NoErr(t, err, "SLO5 ExportSwarmProofs"); !exportedTree.AllVerified {
		t.Fatalf("SLO5 ExportSwarmProofs expected AllVerified=true")
	}
	var handoffs []swarm.ExportedTaskHandoff
	soakCollectExportedHandoffs(exportedTree, &handoffs)
	if len(handoffs) < 250 {
		t.Fatalf("SLO5 expected >=250 handoffs, got %d", len(handoffs))
	}
	bundles := map[string]swarm.ExportedAccordBundle{}
	for _, ab := range exportedTree.AccordBundles {
		if !ab.Verified {
			t.Fatalf("SLO5 unverified AccordBundle: %+v", ab)
		}
		bundles[ab.GateID] = ab
	}
	pubB, sealedB := bundles["g-soak-public"], bundles["g-soak-sealed"]
	if pubB.GateID == "" || sealedB.GateID == "" || !sealedB.Sealed {
		t.Fatalf("SLO5 missing AccordBundles pub=%q sealed=%q", pubB.GateID, sealedB.GateID)
	}
	return handoffs, pubB, sealedB
}

func soakSLO3SidecarRPC(t *testing.T, env *soakEnv, rootID, rootCoordConv string, suiteStart time.Time) string {
	t.Helper()
	const rpcIters = 40
	type agentsPayload struct{ Agents []json.RawMessage }
	h := env.srv.Handler()
	_, healthLats := w2ProbeHTTP(t, h, env.soakToken, "/api/health", "SLO3", rpcIters, func(_ int, hb map[string]any, _ time.Duration) {
		if hb["status"] != "ok" || hb["ls_connected"] != true {
			t.Fatalf("SLO3 /api/health invalid: %+v", hb)
		}
	})
	lastAgents, agentsLats := w2ProbeHTTP(t, h, env.soakToken, "/api/agents", "SLO3", rpcIters, func(_ int, ab agentsPayload, _ time.Duration) {
		if len(ab.Agents) != 43 {
			t.Fatalf("SLO3 /api/agents=%d want=43", len(ab.Agents))
		}
	})
	standaloneSrv := server.New(server.Config{PluginRoot: env.pluginRoot, DataDir: t.TempDir(), Token: env.soakToken})
	defer standaloneSrv.Close()
	for _, tc := range []struct {
		path string
		n    int
	}{{"/api/agents", 5}, {"/api/agents?refresh=true", 1}} {
		w2ProbeHTTP(t, standaloneSrv.Handler(), env.soakToken, tc.path, "SLO3 standalone", tc.n, func(i int, ab agentsPayload, d time.Duration) {
			if len(ab.Agents) != 43 || (tc.n > 1 && i >= 1 && d >= 200*time.Millisecond) {
				t.Fatalf("SLO3 standalone %s iter=%d dur=%v agents=%d", tc.path, i, d, len(ab.Agents))
			}
		})
	}

	usagePath := "/api/swarms/" + rootID + "/usage?include_children=true"
	warmRep, _ := w2ProbeHTTP[server.UsageReport](t, h, env.soakToken, usagePath, "SLO3 warm", 1, nil)
	if warmRep.Conversations < 250 || warmRep.Total.InputTokens <= 0 {
		t.Fatalf("SLO3 /usage warm invalid: convs=%d total=%+v", warmRep.Conversations, warmRep.Total)
	}
	rpcsAfterWarm := env.mockLS.totalRPCs.Load()
	_, usageLats := w2ProbeHTTP(t, h, env.soakToken, usagePath, "SLO3 cached", rpcIters, func(_ int, rep server.UsageReport, _ time.Duration) {
		if rep.Conversations != warmRep.Conversations || rep.Total.InputTokens != warmRep.Total.InputTokens {
			t.Fatalf("SLO3 cached /usage mismatch: got=%d/%d want=%d/%d", rep.Conversations, rep.Total.InputTokens, warmRep.Conversations, warmRep.Total.InputTokens)
		}
	})
	if delta := env.mockLS.totalRPCs.Load() - rpcsAfterWarm; delta != 0 {
		t.Fatalf("SLO3 expected 0 upstream RPCs during cached /usage burst, got %d", delta)
	}
	env.mockLS.setConvState(rootCoordConv, 4500, 900, 6, 2)
	if stepRep := env.mgr.UsageTracker().Aggregate(env.ctx, env.mockLS, map[string]string{rootCoordConv: "@coordinator"}); stepRep.Total.InputTokens != 4500 {
		t.Fatalf("SLO3 step invalidation failed: got=%d want=4500", stepRep.Total.InputTokens)
	}

	benchCoord, spawnLats, taskLats := "conv-soak-rpc-bench", make([]time.Duration, 0, 25), make([]time.Duration, 0, 25)
	benchSwarm := w2Init(t, env.ctx, env.mgr, swarm.InitSwarmRequest{CoordinatorConvID: benchCoord, Title: "SLO3 Bench", GoalPurpose: "Measure SpawnMember & CreateTask tail latency"})
	for i := 0; i < 25; i++ {
		t0 := time.Now()
		w2Spawn(t, env.ctx, env.mgr, benchSwarm.SwarmID, benchCoord, fmt.Sprintf("bw-%02d", i), swarm.RoleWorker, "bench")
		spawnLats = append(spawnLats, time.Since(t0))
		t1 := time.Now()
		_, err := env.mgr.CreateTask(swarm.CreateTaskRequest{SwarmID: benchSwarm.SwarmID, CallerConvID: benchCoord, Name: fmt.Sprintf("bt_%02d", i), Purpose: "bench task", ReadOnly: true})
		w2NoErr(t, err, "SLO3 bench CreateTask")
		taskLats = append(taskLats, time.Since(t1))
	}
	_, _ = env.mgr.FinishSwarmWithOptions(env.ctx, benchSwarm.SwarmID, benchCoord, swarm.SwarmStatusCancelled, true)

	p99 := [5]time.Duration{
		soakPercentile(healthLats, 0.99).Round(time.Microsecond), soakPercentile(agentsLats, 0.99).Round(time.Microsecond),
		soakPercentile(usageLats, 0.99).Round(time.Microsecond), soakPercentile(spawnLats, 0.99).Round(time.Microsecond), soakPercentile(taskLats, 0.99).Round(time.Microsecond),
	}
	status := "PASS"
	for _, d := range p99 {
		if d >= 200*time.Millisecond {
			status = "FAIL"
			t.Errorf("SLO3 tail p99 >= 200ms (health=%v agents=%v usage=%v spawn=%v task=%v)", p99[0], p99[1], p99[2], p99[3], p99[4])
			break
		}
	}
	t.Logf("[SLO 3] health_p99=%v agents_p99=%v usage_p99=%v spawn_p99=%v task_p99=%v status=%s (elapsed=%v)", p99[0], p99[1], p99[2], p99[3], p99[4], status, time.Since(suiteStart).Round(time.Millisecond))
	return fmt.Sprintf("| SLO 3 (Sidecar RPC Tail) | /health, /agents=43, /usage p99<200ms, 0 decode errs | health_p99=%v, agents_p99=%v (agents=%d), usage_p99=%v (convs=%d, 0 extra RPCs), spawn_p99=%v, task_p99=%v, decode_errs=0 | %s |",
		p99[0], p99[1], len(lastAgents.Agents), p99[2], warmRep.Conversations, p99[3], p99[4], status)
}

func soakSLO2Storage(t *testing.T, env *soakEnv, st *soakSLO1State) string {
	t.Helper()
	_, err := env.mgr.FinishSwarmWithOptions(env.ctx, st.rootID, st.rootCoordConv, swarm.SwarmStatusCompleted, true)
	w2NoErr(t, err, "SLO2 Finish root")
	rep, err := env.mgr.VerifySwarmTree(st.rootID, false)
	if w2NoErr(t, err, "SLO2 VerifySwarmTree"); !rep.AllVerified || !rep.CrossTreeIndependent || !rep.DelegationVerified {
		t.Fatalf("SLO1/5 VerifySwarmTree(root) failed: %+v", rep)
	}
	if swarms, md := soakCountProofNodes(rep); swarms != 12 || md != 8 || env.sqlBackend.OpenHandleCount() != 0 {
		t.Fatalf("SLO1/2 expected 12/8/0, got %d/%d/%d", swarms, md, env.sqlBackend.OpenHandleCount())
	}
	var walBytes, dirBytes, gzBytes, artBytes int64
	if info, err := os.Stat(filepath.Join(env.dataDir, "swarms", st.rootID, "nexum.db-wal")); err == nil {
		if walBytes = info.Size(); walBytes != 0 {
			t.Fatalf("SLO2 root WAL=%d want=0", walBytes)
		}
	}
	var gzCount int
	var sampleSwarm, sampleMem string
	for _, sid := range st.allSwarmIDs {
		sDir := filepath.Join(env.dataDir, "swarms", sid)
		w2NoErr(t, filepath.WalkDir(sDir, func(p string, d fs.DirEntry, wErr error) error {
			if wErr != nil || d.IsDir() {
				return wErr
			}
			fi, sErr := d.Info()
			if sErr != nil {
				return sErr
			}
			dirBytes += fi.Size()
			if rel, _ := filepath.Rel(sDir, p); strings.HasPrefix(rel, "transcripts"+string(filepath.Separator)) && strings.HasSuffix(rel, ".jsonl.gz") {
				gzCount++
				gzBytes += fi.Size()
				if sampleSwarm == "" {
					sampleSwarm, sampleMem = sid, strings.TrimSuffix(filepath.Base(p), ".jsonl.gz")
				}
			} else if strings.HasPrefix(rel, "artifacts"+string(filepath.Separator)) {
				artBytes += fi.Size()
			}
			return nil
		}), "SLO2 walk "+sid)
	}
	amp := float64(dirBytes) / float64(st.verifiedArtifactBytes)
	if gzCount < 240 || gzBytes <= 0 || gzBytes >= st.rawTranscriptBytes {
		t.Fatalf("SLO2 gzip check: count=%d gz=%d raw=%d", gzCount, gzBytes, st.rawTranscriptBytes)
	} else if gotRaw, _, err := env.mgr.ReadArchivedTranscript(sampleSwarm, sampleMem); err != nil || len(gotRaw) == 0 {
		t.Fatalf("SLO2 ReadArchivedTranscript(%s/%s): err=%v len=%d", sampleSwarm, sampleMem, err, len(gotRaw))
	} else if st.verifiedArtifactBytes <= 0 || artBytes < st.verifiedArtifactBytes || amp > 8.0 {
		t.Fatalf("SLO2 accounting/amp invalid: verified=%d disk=%d amp=%.2fx", st.verifiedArtifactBytes, artBytes, amp)
	}
	return fmt.Sprintf("| SLO 2 (Storage Amplification) | <=8.0x swarm dir / verified artifacts, gzip archive, WAL=0 B | ratio=%.2fx (dir=%d B / artifacts=%d B), gzip_transcripts=%d (%d B vs %d B raw), wal=%d B | PASS |",
		amp, dirBytes, st.verifiedArtifactBytes, gzCount, gzBytes, st.rawTranscriptBytes, walBytes)
}

type soakLockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *soakLockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *soakLockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func soakRunStyle3Binary(t *testing.T, ctx context.Context, helperRoot, rootID, wsRoot, binName, wantAction string, payload, initLine json.RawMessage, iters int) time.Duration {
	t.Helper()
	var cmd *exec.Cmd
	switch binName {
	case "nectere-gate-witness", "nectere-pacer":
		cmd = exec.CommandContext(ctx, filepath.Join(helperRoot, "bin", binName))
	default:
		cmd = exec.CommandContext(ctx, filepath.Join(helperRoot, "bin", "nectere-exec"), "--role", strings.TrimPrefix(binName, "nectere-"))
	}
	stdin, err1 := cmd.StdinPipe()
	stdout, err2 := cmd.StdoutPipe()
	var stderrBuf soakLockedBuffer
	cmd.Stderr = &stderrBuf
	w2NoErr(t, errors.Join(err1, err2, cmd.Start()), "start "+binName)
	reader, binLats := bufio.NewReaderSize(stdout, 1<<20), make([]time.Duration, iters)
	sendRecv := func(line []byte) (execagents.OutgoingMessage, time.Duration) {
		t0 := time.Now()
		_, wErr := stdin.Write(append(line, '\n'))
		if wErr != nil {
			w2NoErr(t, wErr, fmt.Sprintf("SLO4 %s write(stderr=%s)", binName, stderrBuf.String()))
		}
		resp, rErr := reader.ReadString('\n')
		if rErr != nil {
			w2NoErr(t, rErr, fmt.Sprintf("SLO4 read %s(stderr=%s)", binName, stderrBuf.String()))
		}
		return soakDecodeFrame(t, resp, "SLO4 binary "+binName), time.Since(t0)
	}
	if ack, _ := sendRecv(initLine); ack.Type != "init_ack" {
		t.Fatalf("SLO4 %s init_ack=%+v", binName, ack)
	}
	for i := 0; i < iters; i++ {
		msg, dur := sendRecv(w2JSON(map[string]any{"id": fmt.Sprintf("bin-%02d", i), "type": "turn", "swarm_id": rootID, "workspace_root": wsRoot, "payload": payload}))
		if binLats[i] = dur; msg.Type != "turn_result" || (i == 0 && msg.Action != wantAction) {
			t.Fatalf("SLO4 %s turn %d: %+v", binName, i, msg)
		}
	}
	bye, _ := sendRecv([]byte(`{"id":"bye","type":"shutdown"}`))
	_ = stdin.Close()
	if err := errors.Join(cmd.Wait()); err != nil || !bye.OK {
		t.Fatalf("SLO4 %s shutdown: err=%v ack=%+v", binName, err, bye)
	}
	p95 := soakPercentile(binLats, 0.95)
	if p95 >= time.Second {
		t.Fatalf("SLO4 %s p95=%v >= 1s", binName, p95)
	}
	return p95
}

func soakSLO4Style3(t *testing.T, env *soakEnv, rootID string, sampleHO swarm.ExportedTaskHandoff, pubB swarm.ExportedAccordBundle) (row, detail string) {
	t.Helper()
	gateWS, gateContent := t.TempDir(), `{"soak_gate":"wave2","slos":6,"status":"ok"}`
	w2NoErr(t, os.WriteFile(filepath.Join(gateWS, "soak_result.json"), []byte(gateContent), 0o600), "SLO4 write")
	gateSum, submitFalse, lsTrue := sha256.Sum256([]byte(gateContent)), false, true
	saltHex, ratText := strings.Repeat("cd", 32), "All depth-8 invariants verified deterministically."
	ratHash := execagents.ComputeSealedRationaleHash(saltHex, ratText)
	liveTasks := make([]execagents.LivenessTaskNode, 50)
	for i := range liveTasks {
		liveTasks[i] = execagents.LivenessTaskNode{Name: fmt.Sprintf("lt_%02d", i), Status: "claimed", Assignee: "w-live", UpdatedAtUTC: "2026-12-09T18:54:30Z"}
		if i > 0 {
			liveTasks[i].Status, liveTasks[i].PendingDepTasks = "pending", []string{fmt.Sprintf("lt_%02d", i-1)}
		}
	}
	execIssuer, err := execauth.NewIssuer("soak-exec-secret-0123456789abcdef0123456789abcdef")
	w2NoErr(t, err, "SLO4 NewIssuer")
	execTok, _, err := execIssuer.Mint(execauth.MintRequest{SwarmID: rootID, MemberName: "soak-exec", Role: "operator", PublicID: "pub-soak-exec", TTL: 10 * time.Minute})
	w2NoErr(t, err, "SLO4 Mint")

	cases := []struct {
		binName, wantAction, wsRoot string
		newEngine                   func() execagents.Engine
		payload                     json.RawMessage
	}{
		{"nectere-gate-witness", "approve", gateWS, w2Eng(func() *w2FakeHelperEngine {
			return &w2FakeHelperEngine{name: "zero-token-gate-witness", cap: "witness/gate", action: "approve"}
		}), w2JSON(map[string]any{
			"swarm_id": rootID, "task_name": "t_soak_gate", "submit_review": submitFalse,
			"checks": []map[string]any{{"name": "file_sha", "kind": "file_exists", "path": "soak_result.json", "expected_sha256": hex.EncodeToString(gateSum[:])}, {"name": "json_schema", "kind": "json_valid", "path": "soak_result.json", "required_keys": []string{"soak_gate", "slos", "status"}, "max_lines": 5}, {"name": "cmd_ok", "kind": "command", "argv": []string{"sh", "-c", "echo PASS"}, "must_contain": []string{"PASS"}}},
		})},
		{"nectere-proof-verifier", "verified", "", w2Eng(execagents.NewProofVerifierEngine), w2JSON(execagents.ProofVerifierPayload{
			TaskHandoffs:       []execagents.TaskHandoffVerifyInput{{Name: sampleHO.TaskName, Handoff: sampleHO.Handoff, ExpectedTaskID: sampleHO.TaskID, ExpectedResultHash: sampleHO.ResultHash}},
			AccordBundles:      []execagents.AccordBundleVerifyInput{{Name: pubB.GateID, Bundle: pubB.Bundle, ExpectedAccordID: pubB.AccordID, ExpectedHead: pubB.Head}},
			ReleasedRationales: []execagents.ReleasedRationalesVerifyInput{{Name: "soak_rationale", RevealRationaleAuthors: true, ParticipatingCount: 2, CommittedHashes: []string{ratHash}, Rationales: []execagents.ReleasedRationaleRecord{{Author: "v-root-1", Text: ratText, RationaleHash: ratHash, Salt: saltHex, Verified: true}}}},
		})},
		{"nectere-pacer", "increase", "", w2Eng(func() *w2FakeHelperEngine {
			return &w2FakeHelperEngine{name: "throughput-pacer-daemon", cap: "pacer/aimd", action: "increase"}
		}), w2JSON(map[string]any{"now_utc": "2026-12-09T18:55:00Z", "ready_tasks": 18, "active_workers": 6, "quota_buckets": []map[string]any{{"bucket_id": "google-pro", "remaining_pct": 82}}})},
		{"nectere-budget-treasurer", "ok", "", w2Eng(execagents.NewBudgetTreasurerEngine), w2JSON(execagents.BudgetTreasurerInput{NowUTC: "2026-12-09T18:55:00Z", Budget: execagents.TreeBudgetSnapshot{MaxTokens: 1_000_000, UsedTokens: 420_000, MaxWeightedUnits: 1_000_000, UsedWeightedUnits: 420_000}, MemberUsages: []execagents.MemberUsageSample{{MemberName: "w1", Model: "Gemini Pro", CostTier: "standard", Tokens: 45_000}}})},
		{"nectere-liveness-detector", "healthy", "", w2Eng(execagents.NewLivenessDetectorEngine), w2JSON(execagents.LivenessInput{NowUTC: "2026-12-09T18:55:00Z", StallThresholdSeconds: 300, Tasks: liveTasks, Members: []execagents.LivenessMemberNode{{Name: "w-live", Role: "worker", State: "working", LastActiveUTC: "2026-12-09T18:54:45Z"}}})},
		{"nectere-actuator", "verified_dry_run", "", w2Eng(execagents.NewActuatorEngine), w2JSON(execagents.ActuatorPayload{SwarmID: rootID, NowUTC: "2026-12-09T18:55:00Z", Bundle: pubB.Bundle, ExpectedAccordID: pubB.AccordID, ExpectedHead: pubB.Head, ActionKind: "verify_only", DryRun: true})},
		{"nectere-mesh-broker", "select_peer", "", w2Eng(execagents.NewMeshBrokerEngine), w2MeshBrokerPayload("2026-12-09T18:55:00Z", w2FedPeers(64, "peer-soak-", "Soak ", time.Time{}), 12, 75, 85, "2026-12-09T18:54:40Z")},
		{"nectere-event-sentinel", "healthy", "", w2Eng(execagents.NewEventSentinelEngine), w2JSON(execagents.EventSentinelInput{SwarmID: rootID, ScopeKey: "soak-sentinel", NowUTC: "2026-12-09T18:55:00Z", Health: &execagents.SentinelHealthSnapshot{Status: "ok", LSConnected: &lsTrue, ActiveSSESubscribers: 2}})},
	}
	const iters = 20
	// Exercise every engine in the candidate, including the two signed helpers.
	// A developer's installed wrappers cannot stand in for missing roles.
	helperRoot := os.Getenv("NECTERE_SMOKE_PLUGIN_ROOT")
	if helperRoot == "" {
		helperRoot = w2BuildHostHelperRoot(t)
	} else {
		_, err := extension.VerifyPlugin(helperRoot, extension.Target(), extension.Trust())
		w2NoErr(t, err, "SLO4 verify packaged helpers")
	}
	parts, worstIn, worstBin, binsTested := make([]string, 0, len(cases)), time.Duration(0), time.Duration(0), 0
	for _, sc := range cases {
		eng, turnLats := sc.newEngine(), make([]time.Duration, iters)
		authEnv := activeconv.ExecAuthEnvelope{SidecarURL: "http://127.0.0.1:19999", ExecToken: execTok, SwarmID: rootID, MemberName: sc.binName, Role: "operator", PublicID: "pub-soak-exec", WorkspaceRoot: sc.wsRoot}
		for it := 0; it < iters; it++ {
			t0 := time.Now()
			resp, err := eng.HandleTurn(env.ctx, &w2MockSidecarClient{}, authEnv, execagents.TurnRequest{ID: fmt.Sprintf("%s-%02d", sc.binName, it), SwarmID: rootID, WorkspaceRoot: sc.wsRoot, Payload: sc.payload})
			turnLats[it] = time.Since(t0)
			if w2NoErr(t, err, "SLO4 HandleTurn "+sc.binName); it == 0 && resp.Action != sc.wantAction {
				t.Fatalf("SLO4 %s action=%q want=%q", sc.binName, resp.Action, sc.wantAction)
			}
		}
		initLine, turnLine := w2JSON(map[string]any{"id": "init", "type": "init", "exec_auth": authEnv}), w2JSON(map[string]any{"id": "nd-00", "type": "turn", "swarm_id": rootID, "workspace_root": sc.wsRoot, "payload": sc.payload})
		var ndOut bytes.Buffer
		w2NoErr(t, execagents.NewRunner(sc.newEngine()).Serve(env.ctx, strings.NewReader(string(initLine)+"\n"+string(turnLine)+"\n"+`{"id":"bye","type":"shutdown"}`+"\n"), &ndOut), "SLO4 NDJSON "+sc.binName)
		frames := strings.Split(strings.TrimSpace(ndOut.String()), "\n")
		if len(frames) != 3 {
			t.Fatalf("SLO4 NDJSON %s frames=%d want=3", sc.binName, len(frames))
		}
		for _, fl := range frames {
			soakDecodeFrame(t, fl, "SLO4 NDJSON "+sc.binName)
		}
		p95 := soakPercentile(turnLats, 0.95)
		if p95 >= time.Second {
			t.Fatalf("SLO4 %s p95=%v >= 1.0s", sc.binName, p95)
		}
		worstIn = max(worstIn, p95)
		short := strings.TrimPrefix(sc.binName, "nectere-")
		binP95 := soakRunStyle3Binary(t, env.ctx, helperRoot, rootID, sc.wsRoot, sc.binName, sc.wantAction, sc.payload, initLine, iters)
		worstBin, binsTested = max(worstBin, binP95), binsTested+1
		parts = append(parts, fmt.Sprintf("%s(in=%v/bin=%v)", short, p95.Round(time.Microsecond), binP95.Round(time.Microsecond)))
	}
	slices.Sort(parts)
	return fmt.Sprintf("| SLO 4 (Style #3 Zero-Token Latency) | All 8 engines >=20 iters, p95<1.0s, 0 LLM tokens | 8/8 engines (%d/8 compiled binaries) x %d iters, worst_inproc_p95=%v, worst_bin_p95=%v, llm_tokens=0 | PASS |",
		binsTested, iters, worstIn.Round(time.Microsecond), worstBin.Round(time.Microsecond)), strings.Join(parts, ", ")
}

func soakSLO5SoDAndProofs(t *testing.T, ctx context.Context, st *soakSLO1State, allHandoffs []swarm.ExportedTaskHandoff, sealedB swarm.ExportedAccordBundle) string {
	t.Helper()
	var binaryCDS94 int
	sodMgr, sodCoord := w2NewMgr(t, nil, t.TempDir(), nil), "conv-soak-sod-coord"
	sid := w2Init(t, ctx, sodMgr, swarm.InitSwarmRequest{CoordinatorConvID: sodCoord, Title: "SLO5 SoD Audit Swarm", GoalPurpose: "Verify 0 SoD violations fail closed"}).SwarmID
	sw1 := w2Spawn(t, ctx, sodMgr, sid, sodCoord, "w1", swarm.RoleWorker, "root worker")
	_, e1 := sodMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: sid, CallerConvID: sodCoord, Name: "v-fork-1", Role: swarm.RoleVerifier, ForkFrom: "w1", Brief: "bad"})
	_, e2 := sodMgr.SpawnMemberBatch(ctx, swarm.SpawnMemberBatchRequest{SwarmID: sid, CallerConvID: sodCoord, Name: "v-fork-batch", N: 2, Role: swarm.RoleVerifier, ForkFrom: "w1", Brief: "bad"})
	_, e3 := sodMgr.SpawnMembersMixed(ctx, swarm.SpawnMembersMixedRequest{SwarmID: sid, CallerConvID: sodCoord, Members: []swarm.SpawnMemberRequest{{Name: "w-ok", Role: swarm.RoleWorker, ForkFrom: "w1", Brief: "ok"}, {Name: "v-fork-mix", Role: swarm.RoleVerifier, ForkFrom: "w1", Brief: "bad"}}})
	for i, e := range []error{e1, e2, e3} {
		w2MustErr(t, e, "RoleVerifier", fmt.Sprintf("SLO5 fork_from#%d", i))
	}

	sw2, err := sodMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: sid, CallerConvID: sodCoord, Name: "w2", Role: swarm.RoleWorker, ForkFrom: "w1", Brief: "hop1"})
	w2NoErr(t, err, "spawn w2")
	sw3, err := sodMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: sid, CallerConvID: sodCoord, Name: "w3", Role: swarm.RoleWorker, ForkFrom: "w2", Brief: "hop2"})
	if w2NoErr(t, err, "spawn w3"); sw3.ForkSourceConvID != sw2.ConversationID || sw3.ForkRootConvID != sw1.ConversationID {
		t.Fatalf("SLO5 ForkRootConvID mismatch: src=%q root=%q", sw3.ForkSourceConvID, sw3.ForkRootConvID)
	}
	vClean, planner := w2Spawn(t, ctx, sodMgr, sid, sodCoord, "v-clean", swarm.RoleVerifier, "clean"), w2Spawn(t, ctx, sodMgr, sid, sodCoord, "p1", swarm.RolePlanner, "planner")
	_, err = sodMgr.CreateTask(swarm.CreateTaskRequest{SwarmID: sid, CallerConvID: sodCoord, Name: "t_bad_planner", Purpose: "must fail", Witnesses: []string{planner.Name}})
	w2MustErr(t, err, "planner", "SLO5 planner witness")
	w2Task(t, sodMgr, sid, sodCoord, "t_sod", "SoD fork test", nil, nil)
	for _, pair := range [][2]string{{"w1", "w2"}, {"w3", "w1"}} {
		_, e := sodMgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: sid, CallerConvID: sodCoord, TaskName: "t_sod", Assignee: pair[0], Witness: pair[1]})
		w2MustErr(t, e, "independence", "SLO5 forked witness "+pair[0]+"/"+pair[1])
	}
	w2Claim(t, sodMgr, swarm.ClaimTaskRequest{SwarmID: sid, CallerConvID: sodCoord, TaskName: "t_sod", Assignee: "w3", Witness: vClean.Name})
	if sodRep := w2Report(t, sodMgr, swarm.ReportWorkRequest{SwarmID: sid, CallerConvID: sw3.ConversationID, TaskName: "t_sod", Content: "fork attested deliverable", Summary: "ok"}); sodRep.ReportAttestation == nil || sodRep.ReportAttestation.MetadataHash != swarm.ComputeForkProvenanceHash(sw3.ForkSourceConvID, sw3.ForkRootConvID) {
		t.Fatalf("SLO5 ForkRootConvID provenance mismatch: %+v", sodRep.ReportAttestation)
	}

	if st.sampleParentLease == nil || st.sampleChildLease == nil || st.sampleParentWorkerPub == "" || len(st.sampleParentWitnessPubs) == 0 {
		t.Fatalf("SLO5 missing captured SubLease pair")
	}
	w2NoErr(t, nex.VerifySubLeaseChain(*st.sampleParentLease, *st.sampleChildLease, st.sampleParentWitnessPubs), "SLO5 VerifySubLeaseChain")
	badPath, badBud := *st.sampleChildLease, *st.sampleChildLease
	badPathEnv, badBudEnv := *st.sampleChildLease.Envelope, *st.sampleChildLease.Envelope
	badPathEnv.PathPrefixes, badBudEnv.MaxBudgetUnits = []string{"pkg/escaped"}, badBudEnv.ParentMaxBudgetUnits+1
	badPath.Envelope, badBud.Envelope = &badPathEnv, &badBudEnv
	for _, tc := range []struct {
		c    nex.TaskLease
		pubs []string
	}{{*st.sampleChildLease, []string{st.sampleParentWorkerPub}}, {badPath, st.sampleParentWitnessPubs}, {badBud, st.sampleParentWitnessPubs}} {
		if err := nex.VerifySubLeaseChain(*st.sampleParentLease, tc.c, tc.pubs); !errors.Is(err, nex.ErrSubLease) {
			t.Fatalf("SLO5 expected ErrSubLease, got %v", err)
		}
	}

	// 5b. Recursive Pre-Finish Unsettled-Leaf Barrier.
	barCoord := "conv-soak-barrier-root"
	mkLevel := func(parentSID, caller, parentTask, suf, tn string, owned, wits []string, claim bool) (string, *swarm.MemberRecord, *swarm.MemberRecord) {
		req := swarm.InitSwarmRequest{CoordinatorConvID: caller, ParentSwarmID: parentSID, ParentTaskName: parentTask, Title: "B-" + suf, GoalPurpose: suf}
		if parentSID == "" {
			req.Recursion = &swarm.RecursionPolicy{MaxDepth: 4, MaxChildrenPerNode: 5, AllowParallelBranch: true}
		}
		lvID := w2Init(t, ctx, sodMgr, req).SwarmID
		vr, wr := w2Spawn(t, ctx, sodMgr, lvID, caller, "v"+suf, swarm.RoleVerifier, "v"+suf), w2Spawn(t, ctx, sodMgr, lvID, caller, "w"+suf, swarm.RoleWorker, "w"+suf)
		w2Task(t, sodMgr, lvID, caller, tn, "p", owned, wits)
		if claim {
			w2Claim(t, sodMgr, swarm.ClaimTaskRequest{SwarmID: lvID, CallerConvID: wr.ConversationID, TaskName: tn})
		}
		return lvID, wr, vr
	}
	barRootID, wBarR, _ := mkLevel("", barCoord, "", "r", "t_r", []string{"z/**"}, nil, true)
	barChildID, wBarC, _ := mkLevel(barRootID, wBarR.ConversationID, "t_r", "c", "t_c", []string{"z/sub/**"}, nil, true)
	barGrandID, wBarG, vBarG := mkLevel(barChildID, wBarC.ConversationID, "t_c", "g", "t_leaf", []string{"z/sub/leaf.go"}, []string{"vg"}, false)
	for _, rs := range [][3]string{{barChildID, wBarR.ConversationID, "t_c"}, {barRootID, barCoord, "t_r"}} {
		_, err = sodMgr.ResolveTask(swarm.ResolveTaskRequest{SwarmID: rs[0], CallerConvID: rs[1], TaskName: rs[2], Outcome: "incomplete", Reason: "settle"})
		w2NoErr(t, err, "resolve "+rs[2])
	}
	for _, ph := range []string{"unclaimed", "active", "reported"} {
		switch ph {
		case "active":
			w2Claim(t, sodMgr, swarm.ClaimTaskRequest{SwarmID: barGrandID, CallerConvID: wBarG.ConversationID, TaskName: "t_leaf"})
		case "reported":
			w2Report(t, sodMgr, swarm.ReportWorkRequest{SwarmID: barGrandID, CallerConvID: wBarG.ConversationID, TaskName: "t_leaf", Content: "leaf"})
		}
		_, fErr := sodMgr.FinishSwarmWithCascade(ctx, barRootID, barCoord, swarm.SwarmStatusCompleted, true, true)
		w2MustErr(t, fErr, "t_leaf ("+ph+")", "SLO5 barrier "+ph)
	}
	_, eR := sodMgr.WitnessReview(swarm.WitnessReviewRequest{SwarmID: barGrandID, CallerConvID: vBarG.ConversationID, TaskName: "t_leaf", Assessment: "ok"})
	_, eA := sodMgr.ResolveTask(swarm.ResolveTaskRequest{SwarmID: barGrandID, CallerConvID: wBarC.ConversationID, TaskName: "t_leaf", Outcome: "accept", Reason: "ok"})
	w2NoErr(t, errors.Join(eR, eA), "review/accept t_leaf")
	if finBar, fErr := sodMgr.FinishSwarmWithCascade(ctx, barRootID, barCoord, swarm.SwarmStatusCompleted, true, true); fErr != nil || finBar.Status != swarm.SwarmStatusCompleted {
		t.Fatalf("SLO5 FinishSwarmWithCascade: err=%v snap=%+v", fErr, finBar)
	}

	// 5c. Offline VerifyTaskHandoffsV3 (+ tamper check).
	handoffs := make([]nex.TaskHandoffV3, len(allHandoffs))
	pins := make([]nex.TaskHandoffV3Pins, len(allHandoffs))
	for i, eh := range allHandoffs {
		handoffs[i] = eh.Handoff
		pins[i] = nex.TaskHandoffV3Pins{
			ExpectedTaskID:     eh.TaskID,
			ExpectedResultHash: eh.ResultHash,
			SoDContext:         nex.TrustedSoDContextV3{RequireCausalSoD: eh.Handoff.Claim.RequireCausalSoD},
		}
	}
	verified, err := nex.VerifyTaskHandoffsV3(handoffs, pins, 8)
	if w2NoErr(t, err, "SLO5 VerifyTaskHandoffsV3"); len(verified) != len(handoffs) {
		t.Fatalf("SLO5 VerifyTaskHandoffsV3 len=%d want=%d", len(verified), len(handoffs))
	}
	pins[len(pins)/2].ExpectedResultHash = nex.Hash("tampered-result")
	if _, err := nex.VerifyTaskHandoffsV3(handoffs, pins, 8); err == nil {
		t.Fatal("SLO5 VerifyTaskHandoffsV3 accepted tampered ResultHash")
	}

	// 5d. Offline VerifyV3AccordBundle + Binary CDS94 + V3 AccordStore cold reopen.
	if sealedB.Bundle.TwoPhaseSealed != nil {
		for _, sb := range sealedB.Bundle.TwoPhaseSealed.Ballots {
			for _, opt := range sb.Ballot.Options {
				if bytes.HasPrefix(opt.ApproveProof, []byte("NXOR\x01")) {
					binaryCDS94++
				}
			}
		}
	}
	if binaryCDS94 < 2 {
		t.Fatalf("SLO5 binary CDS94=%d want>=2", binaryCDS94)
	}
	s0 := time.Now()
	if accView, err := nex.VerifyV3AccordBundle(sealedB.Bundle, sealedB.AccordID, sealedB.Head, nex.TrustedSoDContextV3{}); err != nil || accView.Phase != nex.AccordPhaseDecided || accView.Decision.WinningOptionID != "certify" {
		t.Fatalf("SLO5 VerifyV3AccordBundle(sealed): err=%v view=%+v", err, accView)
	}
	t.Logf("[SLO 5] offline two_phase_sealed VerifyV3AccordBundle (3072-bit Paillier + binary CDS94 NXOR\\x01 + GMR): %v", time.Since(s0).Round(time.Millisecond))
	tampered := sealedB.Bundle
	if tampered.TwoPhaseSealed != nil {
		tpCopy := *tampered.TwoPhaseSealed
		tpCopy.Spec.Purpose = "TAMPERED"
		tampered.TwoPhaseSealed = &tpCopy
	}
	if _, err := nex.VerifyV3AccordBundle(tampered, sealedB.AccordID, sealedB.Head, nex.TrustedSoDContextV3{}); err == nil {
		t.Fatal("SLO5 VerifyV3AccordBundle accepted tampered Spec")
	}

	snapKey, snapDir := bytes.Repeat([]byte{0x5A}, 32), filepath.Join(t.TempDir(), "accord-v3-store")
	mkID := func() (nex.Identity, nex.Public) { id, _ := nex.NewIdentity(); p, _ := id.Public(); return id, p }
	idTally, pubTally := mkID()
	idV1, pubV1 := mkID()
	paillierKey, err := nex.NewSealedTallyKey(3072)
	w2NoErr(t, err, "SLO5 NewSealedTallyKey")
	snapAccID := nex.Hash("soak-inc-snap")
	snapSpec := nex.TwoPhaseSealedAccordSpec{
		AccordID:               snapAccID,
		Nonce:                  "soak-inc-snap",
		Purpose:                "V3 TwoPhaseSealed store + CDS94",
		Scope:                  "swarm/soak-snap",
		PolicyHash:             nex.Hash("soak-snap-policy"),
		Participants:           []nex.Public{pubTally, pubV1},
		AuthorizedProposers:    []string{pubV1.ID()},
		FreezeAuthority:        pubTally.ID(),
		TallyAuthority:         pubTally.ID(),
		PaillierPublicKey:      paillierKey.PublicKey(),
		Voters:                 []nex.TwoPhaseVoter{{Actor: pubV1.ID(), Weight: 1}},
		GenesisOptions:         []nex.AccordOption{{ID: "yes", Title: "Yes", Priority: 1, Binding: nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: "continue", ActionHash: nex.Hash("yes")}}, {ID: "no", Title: "No", Priority: 2, Binding: nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: "hold", ActionHash: nex.Hash("no")}}},
		MaxOptions:             2,
		BallotMode:             nex.BallotSingleChoice,
		TieBreak:               nex.TieBreakDeadlock,
		MinParticipationCount:  1,
		MinParticipationWeight: 1,
		MinApprovalCount:       1,
		MinApprovalWeight:      1,
	}
	snapAcc, err := nex.NewTwoPhaseSealedAccord(snapSpec)
	w2NoErr(t, err, "SLO5 NewTwoPhaseSealedAccord")
	freeze, err := snapAcc.FreezeProposals(idTally, 1)
	w2NoErr(t, err, "SLO5 FreezeProposals")
	sb, err := nex.EncryptTwoPhaseSealedBallot(snapSpec, freeze, idV1, map[string]nex.BallotPosition{"yes": nex.BallotApprove}, nex.Hash("sv-1"), 2)
	if w2NoErr(t, err, "EncryptTwoPhaseSealedBallot"); len(sb.Ballot.Options) == 0 || !bytes.HasPrefix(sb.Ballot.Options[0].ApproveProof, []byte("NXOR\x01")) {
		t.Fatalf("SLO5 expected NXOR\\x01 header")
	}
	w2NoErr(t, snapAcc.CastSealedBallot(sb), "CastSealedBallot")
	_, err = snapAcc.Tally(idTally, paillierKey, 10)
	w2NoErr(t, err, "Tally")
	rawSealedBundle := snapAcc.Bundle()
	snapHead, err := nex.TwoPhaseSealedAccordHead(rawSealedBundle)
	w2NoErr(t, err, "TwoPhaseSealedAccordHead")
	v3SnapBundle := nex.NewV3TwoPhaseSealedAccordExportBundle(rawSealedBundle)

	accStore, err := nex.OpenAccordV3Store(snapDir, snapKey)
	w2NoErr(t, err, "SLO5 OpenAccordV3Store")
	_, err = accStore.PutVerified(v3SnapBundle, nex.TrustedSoDContextV3{})
	w2NoErr(t, err, "SLO5 PutVerified")

	coldStore, err := nex.OpenAccordV3Store(snapDir, snapKey)
	w2NoErr(t, err, "cold OpenAccordV3Store")
	coldView, err1 := coldStore.View(snapAccID)
	coldBundle, err2 := coldStore.ExportBundle(snapAccID)
	w2NoErr(t, errors.Join(err1, err2), "cold View/ExportBundle")
	replayRes, err := nex.VerifyV3AccordBundle(coldBundle, snapAccID, snapHead, nex.TrustedSoDContextV3{})
	if err != nil || coldView.Head != replayRes.Head || coldView.Phase != replayRes.Phase || coldView.AccordID != replayRes.AccordID {
		t.Fatalf("SLO5 cold reopen mismatch: err=%v view=%+v replay=%+v", err, coldView, replayRes)
	}

	// 5e. chargeledger conservation & receipt chain.
	clPub, clPriv, err := ed25519.GenerateKey(rand.Reader)
	w2NoErr(t, err, "SLO5 ed25519 keygen")
	clResID := chargeledger.ChargeDigest("res", []byte("tokens"))
	sl, err := chargeledger.NewScopeLedger("root", 1_000_000, chargeledger.ChargeDigest("net", []byte("soak")), clResID)
	w2NoErr(t, err, "SLO5 NewScopeLedger")
	for d, prev := 1, "root"; d <= 8; d++ {
		nextScope := fmt.Sprintf("depth-%d", d)
		_, err := sl.Transfer(prev, nextScope, uint64(400_000-(d-1)*40_000), clPriv)
		w2NoErr(t, err, "SLO5 Transfer")
		prev = nextScope
	}
	grants := []chargeledger.BudgetGrant{{ResourceID: clResID, Party: chargeledger.ChargeParty(clPub), Amount: 400_000}}
	_, errR := sl.Reserve("depth-8", "res-d8-1", 10_000, clPriv)
	_, errC := sl.Commit("res-d8-1", 7_500, clPriv)
	_, errRc := sl.Reclaim("depth-8", "depth-7", 10_000, clPriv)
	w2NoErr(t, errors.Join(errR, errC, errRc), "SLO5 Reserve/Commit/Reclaim")
	if err := errors.Join(sl.VerifyConservation(), sl.VerifyReceiptChain(clPub), chargeledger.VerifyBudgetGrantConservation(1_000_000, grants)); err != nil {
		t.Fatalf("SLO5 conservation: %v", err)
	}
	if _, err := sl.Transfer("root", "depth-overdraft", 900_000, clPriv); !errors.Is(err, chargeledger.ErrBudgetCapacity) {
		t.Fatalf("SLO5 expected ErrBudgetCapacity on overdraft, got %v", err)
	}
	return fmt.Sprintf("| SLO 5 (SoD & Settlement Integrity) | 0 SoD leaks, 0 unsettled leaves, 100%% offline proofs + conservation | sod_leaks=0, unsettled_leaves=0, handoffs=%d/%d, binary_cds94_proofs=%d (NXOR\\x01), inc_snap_eq=true, conservation=OK | PASS |",
		len(verified), len(allHandoffs), binaryCDS94)
}

func soakSLO6WorktreeComlink(t *testing.T, env *soakEnv, rootID string) string {
	t.Helper()
	const numWTRepos, wtPerRepo = 28, 2
	const numConcurrentWT = numWTRepos * wtPerRepo
	repoDirs, repoURIs := make([]string, numWTRepos), make([]string, numWTRepos)
	commitFile := func(dir, rel, content string, gitCmds ...[]string) error {
		p := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			return err
		}
		return w2RunGitBatch(env.ctx, dir, gitCmds...)
	}
	for r := 0; r < numWTRepos; r++ {
		rd := filepath.Join(t.TempDir(), fmt.Sprintf("soak-repo-%d", r))
		w2NoErr(t, commitFile(rd, "README.md", fmt.Sprintf("# Wave 2 Soak Repo %d\n", r), []string{"init", "-b", "main"}, []string{"config", "user.email", "soak@nectere.local"}, []string{"config", "user.name", "Nectere Soak"}, []string{"add", "README.md"}, []string{"commit", "--no-verify", "-m", "initial commit"}), "git init repo")
		repoDirs[r], repoURIs[r] = rd, "file://"+rd
	}

	wtBaseDir := filepath.Join(t.TempDir(), "wt-store")
	wtMgr := worktree.NewManager(wtBaseDir)
	defer func() { _ = wtMgr.Close() }()

	wtSwarmMgr, wtCoord := w2NewMgr(t, nil, t.TempDir(), nil), "conv-soak-wt-coord"
	wtSID := w2Init(t, env.ctx, wtSwarmMgr, swarm.InitSwarmRequest{CoordinatorConvID: wtCoord, Title: "SLO6 Worktree Scale Swarm", GoalPurpose: "Verify 56 concurrent worktree ops with 0 conflicts", WorkspaceURIs: repoURIs}).SwarmID

	wtMemReqs, wtTaskReqs := make([]swarm.SpawnMemberRequest, numConcurrentWT+1), make([]swarm.CreateTaskRequest, numConcurrentWT+1)
	for i := 0; i < numConcurrentWT; i++ {
		wtMemReqs[i] = swarm.SpawnMemberRequest{Name: fmt.Sprintf("wt-%02d", i), Role: swarm.RoleWorker, Brief: "wt worker"}
		wtTaskReqs[i] = swarm.CreateTaskRequest{Name: fmt.Sprintf("t_wt_%02d", i), Purpose: "Disjoint worktree edit", OwnedPaths: []string{fmt.Sprintf("pkg/wt/slot_%02d.go", i)}}
	}
	wtMemReqs[numConcurrentWT] = swarm.SpawnMemberRequest{Name: "wt-overlap", Role: swarm.RoleWorker, Brief: "overlap probe"}
	wtTaskReqs[numConcurrentWT] = swarm.CreateTaskRequest{Name: "t_wt_overlap", Purpose: "Must conflict on slot_00.go", OwnedPaths: []string{"pkg/wt/slot_00.go"}}

	wtMembers := w2SpawnMixed(t, env.ctx, wtSwarmMgr, wtSID, wtCoord, wtMemReqs)
	w2TasksBatch(t, wtSwarmMgr, wtSID, wtCoord, wtTaskReqs)
	w2Claim(t, wtSwarmMgr, swarm.ClaimTaskRequest{SwarmID: wtSID, CallerConvID: wtMembers[0].ConversationID, TaskName: "t_wt_00"})
	if _, err := wtSwarmMgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: wtSID, CallerConvID: wtMembers[numConcurrentWT].ConversationID, TaskName: "t_wt_overlap"}); err == nil {
		t.Fatal("SLO6 expected overlapping owned_paths claim to fail closed")
	}

	wtStart := time.Now()
	var wtWG sync.WaitGroup
	var wtConflicts, wtOps atomic.Int64
	wtErrCh := make(chan error, numConcurrentWT)
	doWT := func(idx int, repoDir string) error {
		if idx > 0 {
			if _, err := wtSwarmMgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: wtSID, CallerConvID: wtMembers[idx].ConversationID, TaskName: fmt.Sprintf("t_wt_%02d", idx)}); err != nil {
				wtConflicts.Add(1)
				return err
			}
		}
		info, err := wtMgr.Create(env.ctx, repoDir, wtSID, fmt.Sprintf("wt-%02d", idx))
		if err != nil {
			return err
		}
		relFile := filepath.Join("pkg", "wt", fmt.Sprintf("slot_%02d.go", idx))
		if err := commitFile(info.Path, relFile, fmt.Sprintf("package wt\n\nconst Slot%02d = %d\n", idx, idx), []string{"add", relFile}, []string{"-c", "user.email=soak@nectere.local", "-c", "user.name=Nectere Soak", "commit", "--no-verify", "-m", fmt.Sprintf("slot %02d", idx)}); err != nil {
			return err
		}
		if st, err := wtMgr.Inspect(env.ctx, info.Path, info.BaseCommit); err != nil || st.Dirty || st.CommitsAhead != 1 {
			return fmt.Errorf("inspect err=%v st=%+v", err, st)
		} else if _, ok := wtMgr.GetMetadata(info.Path); !ok {
			return errors.New("missing GetMetadata")
		} else if _, err := wtMgr.MergeChild(env.ctx, repoDir, info); err != nil {
			return err
		} else if _, err := wtMgr.Remove(env.ctx, repoDir, info.Path, info.BaseCommit, false); err != nil {
			return err
		}
		wtOps.Add(1)
		return nil
	}
	for i := 0; i < numConcurrentWT; i++ {
		idx, rd := i, repoDirs[i%numWTRepos]
		soakRunAsync(&wtWG, func() {
			if err := doWT(idx, rd); err != nil {
				wtErrCh <- fmt.Errorf("wt-%02d: %w", idx, err)
			}
		})
	}
	wtWG.Wait()
	close(wtErrCh)
	for e := range wtErrCh {
		t.Fatalf("SLO6 concurrent worktree op failed: %v", e)
	}
	if wtOps.Load() != numConcurrentWT || wtConflicts.Load() != 0 {
		t.Fatalf("SLO6 ops=%d want=%d conflicts=%d", wtOps.Load(), numConcurrentWT, wtConflicts.Load())
	}
	if _, err := os.Stat(filepath.Join(wtBaseDir, "worktrees.db")); err != nil {
		t.Fatalf("SLO6 worktrees.db: %v", err)
	} else if _, err := os.Stat(filepath.Join(wtBaseDir, ".nectere-wt-meta.json")); !os.IsNotExist(err) {
		t.Fatalf("SLO6 expected legacy .nectere-wt-meta.json absent, err=%v", err)
	}
	for i := 0; i < numConcurrentWT; i++ {
		_, err := os.Stat(filepath.Join(repoDirs[i%numWTRepos], "pkg", "wt", fmt.Sprintf("slot_%02d.go", i)))
		w2NoErr(t, err, "SLO6 merged file")
	}

	if comlinkbridge.MaxAllowedCalls != 128 || comlinkbridge.DefaultMaxCalls != 128 {
		t.Fatalf("SLO6 expected Comlink max_calls=128, got %d/%d", comlinkbridge.MaxAllowedCalls, comlinkbridge.DefaultMaxCalls)
	}
	nowUTC := time.Now().UTC()
	fedSnap := w2VerifyFedPeers(t, env.ctx, wtSwarmMgr, env.soakToken, "comlink-hq-001", "soak-host", w2FedPeers(128, "comlink-peer-", "Peer ", nowUTC))

	kinds := []string{swarm.EscalationKindPendingPermission, swarm.EscalationKindPendingQuestion, swarm.EscalationKindEffectQuarantined, swarm.EscalationKindBudgetThreshold, swarm.EscalationKindCustom}
	events, detail := make([]swarm.EscalationEvent, len(kinds)), strings.Repeat("quarantined-effect-diagnostic-detail-", 180)
	for i, k := range kinds {
		events[i] = swarm.EscalationEvent{SwarmID: rootID, Kind: k, TaskName: "t_escalate_" + k, Summary: "Escalation test for " + k, Detail: detail}
	}
	maxCardBytes := w2VerifyEscalationCards(t, events, 15*time.Minute, nowUTC)
	return fmt.Sprintf("| SLO 6 (Worktree & Comlink Scale) | >=50 concurrent wt ops (0 owned_paths conflicts), max_calls=128, card<=3500 B Ed25519 | wt_ops=%d/%d (conflicts=%d, elapsed=%v, sqlite_wal=true), peers=%d (max_calls=%d), cards=%d/%d (max=%d B <= 3500 B, Ed25519 fail-closed=OK) | PASS |",
		wtOps.Load(), numConcurrentWT, wtConflicts.Load(), time.Since(wtStart).Round(time.Millisecond), len(fedSnap.Peers), fedSnap.MaxCalls, len(kinds), len(kinds), maxCardBytes)
}

func TestWave2SoakGate_250Members_Depth8_All6SLOs(t *testing.T) {
	if testing.Short() || strings.TrimSpace(os.Getenv("NECTERE_SKIP_SOAK")) == "1" {
		t.Skip("skipping Blueprint §7.4 250-member/depth-8 Soak Gate under -short / NECTERE_SKIP_SOAK=1")
	}
	suiteStart := time.Now()
	dl := time.Now().Add(10 * time.Minute)
	if tdl, ok := t.Deadline(); ok {
		dl = tdl
		if time.Until(tdl) > 15*time.Second {
			dl = tdl.Add(-5 * time.Second)
		}
	}
	ctx, cancel := context.WithDeadline(context.Background(), dl)
	defer cancel()

	t.Setenv(swarm.EnvStoreBackend, swarm.StoreBackendSQLite)
	t.Setenv(swarm.EnvSQLiteLayout, swarm.SQLiteLayoutPerTree)
	t.Setenv(swarm.EnvMaxLocalActive, "512")

	dataDir, brainDir, wsDir := t.TempDir(), t.TempDir(), t.TempDir()
	pluginRoot, err := filepath.Abs(filepath.Join("..", ".."))
	w2NoErr(t, err, "resolve pluginRoot")
	vaultKey, err1 := nexumledger.LoadOrCreateVaultKey(filepath.Join(dataDir, "vault.key"))
	sqlBackend, err2 := swarm.NewSQLiteFileBackend(filepath.Join(dataDir, "swarms"), "sqlite", "", vaultKey)
	w2NoErr(t, errors.Join(err1, err2), "init sqlite backend")
	defer func() { _ = sqlBackend.Close() }()

	mockLS := newW2MockLS()
	mgr := w2NewMgr(t, mockLS, dataDir, sqlBackend)
	mgr.SetTimingForTests(25*time.Millisecond, 10*time.Millisecond)
	mgr.SetBrainDirForTests(brainDir)

	const soakToken = "soak-gate-token-w2-0123456789abcdef"
	srv := server.New(server.Config{PluginRoot: pluginRoot, DataDir: dataDir, Token: soakToken, LS: mockLS, Swarms: mgr, MCP: &mcp.Executor{Swarms: mgr, Token: soakToken}})
	defer srv.Close()

	env := &soakEnv{ctx: ctx, mgr: mgr, sqlBackend: sqlBackend, srv: srv, mockLS: mockLS, soakToken: soakToken, pluginRoot: pluginRoot, dataDir: dataDir, brainDir: brainDir, wsURI: "file://" + wsDir}
	s1 := soakSLO1Tree(t, env)
	allHandoffs, pubB, sealedB := soakPickAccordVotersAndExport(t, env, s1)
	row3 := soakSLO3SidecarRPC(t, env, s1.rootID, s1.rootCoordConv, suiteStart)
	row2 := soakSLO2Storage(t, env, s1)
	row4, detail4 := soakSLO4Style3(t, env, s1.rootID, allHandoffs[0], pubB)
	row5 := soakSLO5SoDAndProofs(t, ctx, s1, allHandoffs, sealedB)
	row6 := soakSLO6WorktreeComlink(t, env, s1.rootID)

	t.Logf("\n=== WAVE 2 BLUEPRINT §7.4 SOAK GATE SCORECARD (elapsed=%v) ===\n| SLO | Blueprint §7.4 Target | Measured Result | Status |\n|---|---|---|---|\n%s\n%s\n%s\n%s\n%s\n%s\nStyle #3 Per-Engine p95: %s\n",
		time.Since(suiteStart).Round(time.Millisecond), s1.row1, row2, row3, row4, row5, row6, detail4)
}

type w2FakeHelperEngine struct {
	name, cap, action string
}

func (e *w2FakeHelperEngine) Name() string           { return e.name }
func (e *w2FakeHelperEngine) Capabilities() []string { return []string{e.cap} }
func (e *w2FakeHelperEngine) HandleTurn(_ context.Context, _ execagents.SidecarClient, _ activeconv.ExecAuthEnvelope, _ execagents.TurnRequest) (execagents.TurnResponse, error) {
	return execagents.TurnResponse{Action: e.action, Summary: "fake " + e.name}, nil
}

func w2BuildHostHelperRoot(t *testing.T) string {
	t.Helper()
	root, scratch := t.TempDir(), t.TempDir()
	repo, err := filepath.Abs("../..")
	w2NoErr(t, err, "resolve repo")
	build := func(dest, pkg string) {
		t.Helper()
		w2NoErr(t, os.MkdirAll(filepath.Dir(dest), 0o755), "mkdir bin")
		cmd := exec.CommandContext(t.Context(), "go", "build", "-o", dest, pkg)
		cmd.Dir = repo
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v %s", pkg, err, out)
		}
	}
	build(filepath.Join(root, "bin", "nectere-exec"), "./cmd/nectere-exec")
	for _, h := range []struct{ bin, agent, action string }{
		{"nectere-gate-witness", "zero-token-gate-witness", "approve"},
		{"nectere-pacer", "throughput-pacer-daemon", "increase"},
	} {
		dir := filepath.Join(scratch, h.bin)
		w2NoErr(t, os.MkdirAll(dir, 0o755), "mkdir fake helper")
		src := fmt.Sprintf("package main\n\nimport (\n\t\"context\"\n\t\"os\"\n\n\t\"github.com/WillBeebe/nectere/v2/exthelper\"\n)\n\ntype fakeEng struct{}\n\nfunc (fakeEng) Name() string           { return %q }\nfunc (fakeEng) Capabilities() []string { return []string{\"fake\"} }\nfunc (fakeEng) HandleTurn(_ context.Context, _ exthelper.SidecarClient, _ exthelper.ExecAuthEnvelope, _ exthelper.TurnRequest) (exthelper.TurnResponse, error) {\n\treturn exthelper.TurnResponse{Action: %q, Summary: \"fake\"}, nil\n}\n\nfunc main() {\n\tos.Exit(exthelper.RunCLI(%q, fakeEng{}, os.Args[1:], os.Stdin, os.Stdout, os.Stderr))\n}\n", h.agent, h.action, h.bin)
		w2NoErr(t, os.WriteFile(filepath.Join(dir, "main.go"), []byte(src), 0o644), "write fake main")
		build(filepath.Join(root, "bin", h.bin), filepath.Join(dir, "main.go"))
	}
	return root
}
