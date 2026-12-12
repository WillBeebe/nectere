package comlinkbridge

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

type remoteCodingMockLS struct {
	*inboundRunnerMockLS
	onWaitExecute func(ctx context.Context, cascadeID string, start lsclient.StartCascadeParams, send lsclient.SendMessageParams) string
}

func newRemoteCodingMockLS(prefix string, fn func(ctx context.Context, cascadeID string, start lsclient.StartCascadeParams, send lsclient.SendMessageParams) string) *remoteCodingMockLS {
	return &remoteCodingMockLS{inboundRunnerMockLS: newInboundRunnerMockLS(prefix), onWaitExecute: fn}
}

func (m *remoteCodingMockLS) WaitForConversationFullyIdle(ctx context.Context, cascadeID string, returnOnError bool) (bool, error) {
	if m.onWaitExecute != nil {
		m.mu.Lock()
		var start lsclient.StartCascadeParams
		var send lsclient.SendMessageParams
		if st := m.cascades[cascadeID]; st != nil {
			start, send = st.startParams, st.sendParams
		}
		m.mu.Unlock()
		if reply := m.onWaitExecute(ctx, cascadeID, start, send); reply != "" {
			m.mu.Lock()
			if st := m.cascades[cascadeID]; st != nil {
				st.lastReply = reply
			}
			m.mu.Unlock()
		}
	}
	return m.inboundRunnerMockLS.WaitForConversationFullyIdle(ctx, cascadeID, returnOnError)
}

func rcGitEnv() []string {
	return append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "GIT_CONFIG_NOSYSTEM=1",
		"GIT_AUTHOR_NAME=Remote Coding Test", "GIT_AUTHOR_EMAIL=remote-coding@nectere.test",
		"GIT_COMMITTER_NAME=Remote Coding Test", "GIT_COMMITTER_EMAIL=remote-coding@nectere.test")
}

func runRemoteCodingGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir, cmd.Env = dir, rcGitEnv()
	out, err := cmd.CombinedOutput()
	check(t, err == nil, "git %v in %s failed: %v\n%s", args, dir, err, string(out))
	return strings.TrimSpace(string(out))
}

func runRemoteCodingGitAllowErr(dir string, args ...string) (string, error) {
	cmd := exec.Command("git", args...)
	cmd.Dir, cmd.Env = dir, rcGitEnv()
	out, err := cmd.CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func writeFileAndMkdir(t *testing.T, path string, data []byte, mode os.FileMode) {
	t.Helper()
	must(t, os.MkdirAll(filepath.Dir(path), 0o755))
	must(t, os.WriteFile(path, data, mode))
}

func setupRemoteCodingGitRepos(t *testing.T) (bareDir, parentRepo, workerRepo string) {
	t.Helper()
	tmp := t.TempDir()
	bareDir, parentRepo, workerRepo = filepath.Join(tmp, "origin.git"), filepath.Join(tmp, "parent-repo"), filepath.Join(tmp, "worker-repo")
	runRemoteCodingGit(t, tmp, "init", "--bare", "-b", "main", bareDir)
	runRemoteCodingGit(t, tmp, "init", "-b", "main", parentRepo)
	runRemoteCodingGit(t, parentRepo, "config", "user.name", "Parent Test")
	runRemoteCodingGit(t, parentRepo, "config", "user.email", "parent@nectere.test")
	writeFileAndMkdir(t, filepath.Join(parentRepo, "README.md"), []byte("shared repo\n"), 0o644)
	writeFileAndMkdir(t, filepath.Join(parentRepo, "pkg", "a.go"), []byte("package pkg\n"), 0o644)
	writeFileAndMkdir(t, filepath.Join(parentRepo, "pkg", "shared.go"), []byte("package pkg\nconst SharedBase = \"v0\"\n"), 0o644)
	runRemoteCodingGit(t, parentRepo, "add", ".")
	runRemoteCodingGit(t, parentRepo, "commit", "-m", "initial commit")
	runRemoteCodingGit(t, parentRepo, "remote", "add", "origin", bareDir)
	runRemoteCodingGit(t, parentRepo, "push", "origin", "HEAD:refs/heads/main")
	runRemoteCodingGit(t, tmp, "clone", "--origin", "origin", bareDir, workerRepo)
	return bareDir, parentRepo, workerRepo
}

type remoteCodingRig struct {
	parentNum, workerNum, verNum      string
	parentDir, workerDir, verDir      string
	parentMgr, workerMgr, verifierMgr *swarm.Manager
	parentEP, workerEP, verifierEP    *duplexBridgeEndpoint
	parentBridge, workerBridge        *Bridge
	verifierBridge                    *Bridge
	parentHandler, workerHandler      *InboundDaemonHandler
	verifierHandler                   *InboundDaemonHandler
	workerLS, verifierLS              *remoteCodingMockLS
	wireMu                            sync.Mutex
	wireFrames                        []struct{ from, to, text string }
}

func setupRemoteCodingRig(t *testing.T, parentRepo, workerRepo string, workerLS, verifierLS *remoteCodingMockLS) *remoteCodingRig {
	t.Helper()
	rig := &remoteCodingRig{
		parentNum: testPeerNum("parentrc", "a"), workerNum: testPeerNum("workerrc", "b"), verNum: testPeerNum("verifrc0", "c"),
		parentDir: t.TempDir(), workerDir: t.TempDir(), workerLS: workerLS, verifierLS: verifierLS,
	}
	var err error
	_, rig.parentMgr = newDaemonMgr(t, "parent-rc")
	rig.workerMgr, err = swarm.NewManager(workerLS, rig.workerDir, rig.workerDir, nil)
	must(t, err)
	t.Cleanup(rig.workerMgr.Close)

	parentID, parentPub := mustID(t)
	workerID, _ := mustID(t)
	parentContacts := peerContacts("worker-host", rig.workerNum)
	if verifierLS != nil {
		parentContacts = append(parentContacts, peerContacts("verifier-host", rig.verNum)...)
	}
	rig.parentEP = startDuplexEndpoint(t, rig.parentNum, parentContacts)
	rig.workerEP = startDuplexEndpoint(t, rig.workerNum, peerContacts("parent-host", rig.parentNum))
	eps := []*duplexBridgeEndpoint{rig.parentEP, rig.workerEP}
	allowed := fmt.Sprintf("%s=%s", rig.parentNum, parentPub.ID())

	if verifierLS != nil {
		rig.verDir = t.TempDir()
		rig.verifierMgr, err = swarm.NewManager(verifierLS, rig.verDir, rig.verDir, nil)
		must(t, err)
		t.Cleanup(rig.verifierMgr.Close)
		rig.verifierEP = startDuplexEndpoint(t, rig.verNum, peerContacts("parent-host", rig.parentNum))
		eps = append(eps, rig.verifierEP)
	}
	wireDuplexMesh(func(from, to, text string) {
		rig.wireMu.Lock()
		rig.wireFrames = append(rig.wireFrames, struct{ from, to, text string }{from, to, text})
		rig.wireMu.Unlock()
	}, eps...)

	rig.parentBridge = startTestBridge(t, rig.parentEP.client, nil, "", rig.parentMgr, FederationOptions{DataDir: rig.parentDir, SelfNumber: rig.parentNum, DaemonIdentity: &parentID})
	rig.workerBridge = startTestBridge(t, rig.workerEP.client, nil, "", rig.workerMgr, FederationOptions{DataDir: rig.workerDir, SelfNumber: rig.workerNum, DaemonIdentity: &workerID, AllowedParentsRaw: allowed})

	attach := func(br *Bridge, mgr *swarm.Manager, dir, gitDir string, ls lsclient.API, pol string) *InboundDaemonHandler {
		h, err := AttachInboundDaemonHandler(br, mgr, InboundDaemonOptions{DataDir: dir, DefaultGitDir: gitDir, LS: ls, PermissionPolicy: pol, TaskTimeout: 15 * time.Second, WaitPollInterval: 5 * time.Millisecond, CompletionPollInterval: -1})
		must(t, err)
		t.Cleanup(h.Close)
		return h
	}
	rig.parentHandler = attach(rig.parentBridge, rig.parentMgr, rig.parentDir, parentRepo, nil, "")
	rig.workerHandler = attach(rig.workerBridge, rig.workerMgr, rig.workerDir, workerRepo, workerLS, schema.PermissionPolicyYOLO)
	if verifierLS != nil {
		verID, _ := mustID(t)
		rig.verifierBridge = startTestBridge(t, rig.verifierEP.client, nil, "", rig.verifierMgr, FederationOptions{DataDir: rig.verDir, SelfNumber: rig.verNum, DaemonIdentity: &verID, AllowedParentsRaw: allowed})
		rig.verifierHandler = attach(rig.verifierBridge, rig.verifierMgr, rig.verDir, "", verifierLS, schema.PermissionPolicyBoundedResearch)
	}
	return rig
}

func (r *remoteCodingRig) waitPeerOnline(t *testing.T, peerNum string, peerBridge *Bridge) {
	t.Helper()
	waitUntil(t, 5*time.Second, fmt.Sprintf("v2 circuit online for %.12s", peerNum), func() bool {
		p, okP := r.parentBridge.Federation.CircuitInfo(peerNum)
		c, okC := peerBridge.Federation.CircuitInfo(r.parentNum)
		return okP && p.State == CircuitOnline && p.ProtoVersion == ComlinkProtoV2 && p.HelloVerified &&
			okC && c.State == CircuitOnline && c.ProtoVersion == ComlinkProtoV2 && c.HelloVerified
	})
}

func (r *remoteCodingRig) wireOps(from, to, nectereOp string) []remoteOpMessage {
	r.wireMu.Lock()
	defer r.wireMu.Unlock()
	var out []remoteOpMessage
	for _, wf := range r.wireFrames {
		if (from == "" || wf.from == from) && (to == "" || wf.to == to) {
			var op remoteOpMessage
			if json.Unmarshal([]byte(wf.text), &op) == nil && op.NectereOp == nectereOp {
				out = append(out, op)
			}
		}
	}
	return out
}

func (r *remoteCodingRig) initAndClaim(t *testing.T, ctx context.Context, coord, title, purpose string, wsURIs []string, taskName, ac string, owned []string, maxRework int, dissentPolicy string, withVerifier bool) *swarm.SwarmSnapshot {
	t.Helper()
	snap, err := r.parentMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title: title, GoalPurpose: purpose, CoordinatorConvID: coord, AutoSettle: true,
		MaxAutoRework: maxRework, PermissionPolicy: schema.PermissionPolicyYOLO, WorkspaceURIs: wsURIs,
	})
	must(t, err)
	_, err = r.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coord, Name: "rem-worker", Role: swarm.RoleWorker, Transport: swarm.TransportComlink, ComlinkPeer: "worker-host", Model: "neon-high", Brief: purpose})
	must(t, err)
	r.waitPeerOnline(t, r.workerNum, r.workerBridge)
	var witnesses []string
	if withVerifier {
		_, err = r.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coord, Name: "rem-verifier", Role: swarm.RoleVerifier, Transport: swarm.TransportComlink, ComlinkPeer: "verifier-host", Model: "opus-high", Brief: purpose})
		must(t, err)
		r.waitPeerOnline(t, r.verNum, r.verifierBridge)
		witnesses = []string{"rem-verifier"}
	}
	_, err = r.parentMgr.CreateTask(swarm.CreateTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coord, Name: taskName, Purpose: purpose, AcceptanceCriteria: ac, OwnedPaths: owned, Outputs: []string{"output"}, Witnesses: witnesses, DissentPolicy: dissentPolicy})
	must(t, err)
	_, err = r.parentMgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coord, TaskName: taskName, Assignee: "rem-worker", Witnesses: witnesses})
	must(t, err)
	return snap
}

func waitTaskStatus(t *testing.T, mgr *swarm.Manager, swarmID, taskName string, timeout time.Duration, pred func(*swarm.TaskRecord) bool) *swarm.TaskRecord {
	t.Helper()
	var got *swarm.TaskRecord
	waitUntil(t, timeout, taskName+" status", func() bool {
		cur, ok := mgr.GetSwarm(swarmID)
		if !ok || cur.Tasks[taskName] == nil || !pred(cur.Tasks[taskName]) {
			return false
		}
		got = cur.Tasks[taskName]
		return true
	})
	return got
}

func TestRemoteCodingForwardReverseGitSyncAndStagingRef(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, parentRepo, workerRepo := setupRemoteCodingGitRepos(t)
	wantFwd := []byte("parent-forward-commit-v1\n")
	writeFileAndMkdir(t, filepath.Join(parentRepo, "pkg", "forward_committed.txt"), wantFwd, 0o644)
	runRemoteCodingGit(t, parentRepo, "add", "pkg/forward_committed.txt")
	runRemoteCodingGit(t, parentRepo, "commit", "-m", "parent ahead commit")

	wantDirtyScoped := []byte("package pkg\n// parent-dirty-scoped-v1\n")
	wantDirtyUnscoped := []byte("parent-unscoped-dirty\n")
	writeFileAndMkdir(t, filepath.Join(parentRepo, "pkg", "a.go"), wantDirtyScoped, 0o644)
	writeFileAndMkdir(t, filepath.Join(parentRepo, "README.md"), wantDirtyUnscoped, 0o644)

	parentHeadBefore, parentStatusBefore := runRemoteCodingGit(t, parentRepo, "rev-parse", "HEAD"), runRemoteCodingGit(t, parentRepo, "status", "--porcelain")
	workerHeadBefore, workerStatusBefore := runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD"), runRemoteCodingGit(t, workerRepo, "status", "--porcelain")
	workerPkgABefore, err := os.ReadFile(filepath.Join(workerRepo, "pkg", "a.go"))
	must(t, err)

	wantWorkerEditedA := []byte("package pkg\n\nconst RemoteEdited = \"from-isolated-worktree-g1\"\n")
	wantWorkerNewFile := []byte("generated-by-remote-worker-v1\n")

	var wtMu sync.Mutex
	var observedWTDir string
	var workerErr error
	workerLS := newRemoteCodingMockLS("worker-sync", func(_ context.Context, _ string, start lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
		fail := func(err error, msg string) string {
			wtMu.Lock()
			workerErr = err
			wtMu.Unlock()
			return fmt.Sprintf(`{"summary": %q, "outcome": "failed_safely", "content": %q}`, msg, msg)
		}
		if len(start.WorkspaceURIs) != 1 || !strings.HasPrefix(start.WorkspaceURIs[0], "file://") {
			return fail(fmt.Errorf("expected 1 file:// worktree URI, got %+v", start.WorkspaceURIs), "bad ws")
		}
		wtDir := strings.TrimPrefix(start.WorkspaceURIs[0], "file://")
		wtMu.Lock()
		observedWTDir = wtDir
		wtMu.Unlock()
		if filepath.Clean(wtDir) == filepath.Clean(workerRepo) {
			return fail(fmt.Errorf("worker ran directly in base checkout %s", wtDir), "base repo")
		}
		for _, chk := range []struct {
			rel  string
			want []byte
		}{
			{filepath.Join("pkg", "forward_committed.txt"), wantFwd},
			{filepath.Join("pkg", "a.go"), wantDirtyScoped},
			{"README.md", []byte("shared repo\n")},
		} {
			if got, rErr := os.ReadFile(filepath.Join(wtDir, chk.rel)); rErr != nil || string(got) != string(chk.want) {
				return fail(fmt.Errorf("%s mismatch: got=%q err=%v", chk.rel, string(got), rErr), "mismatch")
			}
		}
		writeFileAndMkdir(t, filepath.Join(wtDir, "pkg", "a.go"), wantWorkerEditedA, 0o644)
		writeFileAndMkdir(t, filepath.Join(wtDir, "pkg", "worker_new.txt"), wantWorkerNewFile, 0o644)
		return `{"summary": "Implemented remote changes in isolated worktree", "outcome": "completed", "content": "remote-worktree-sync-ok"}`
	})

	rig := setupRemoteCodingRig(t, parentRepo, workerRepo, workerLS, nil)
	snap := rig.initAndClaim(t, ctx, "conv-rc-sync-coord", "Remote GitSync E2E", "Verify forward/reverse git_sync", []string{"file://" + parentRepo}, "task_sync", "Staging ref contains exact edited bytes", []string{"pkg/a.go", "pkg/worker_new.txt"}, 0, "", false)
	reportedTask := waitTaskStatus(t, rig.parentMgr, snap.SwarmID, "task_sync", 15*time.Second, func(tr *swarm.TaskRecord) bool { return tr.Status == swarm.TaskStatusReported })

	wtMu.Lock()
	gotWT, gotErr := observedWTDir, workerErr
	wtMu.Unlock()
	must(t, gotErr)
	check(t, gotWT != "", "expected non-empty worktree dir")
	waitUntil(t, 5*time.Second, "remote temp worktree removed from disk", func() bool { _, e := os.Stat(gotWT); return os.IsNotExist(e) })
	check(t, strings.Count(runRemoteCodingGit(t, workerRepo, "worktree", "list", "--porcelain"), "worktree ") == 1, "leftover worktree")
	check(t, runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD") == workerHeadBefore && runRemoteCodingGit(t, workerRepo, "status", "--porcelain") == workerStatusBefore, "worker base mutated")
	curA, _ := os.ReadFile(filepath.Join(workerRepo, "pkg", "a.go"))
	check(t, string(curA) == string(workerPkgABefore), "worker base pkg/a.go mutated")
	check(t, runRemoteCodingGit(t, parentRepo, "rev-parse", "HEAD") == parentHeadBefore && runRemoteCodingGit(t, parentRepo, "status", "--porcelain") == parentStatusBefore, "parent base mutated")
	curPA, _ := os.ReadFile(filepath.Join(parentRepo, "pkg", "a.go"))
	curPR, _ := os.ReadFile(filepath.Join(parentRepo, "README.md"))
	check(t, string(curPA) == string(wantDirtyScoped) && string(curPR) == string(wantDirtyUnscoped), "parent working tree mutated")

	stagingRef := fmt.Sprintf("refs/nectere/%s/%s/g1/out", snap.SwarmID, "task_sync")
	outSHA := runRemoteCodingGit(t, parentRepo, "rev-parse", "--verify", stagingRef+"^{commit}")
	workReports := rig.wireOps(rig.workerNum, rig.parentNum, OpWorkReport)
	check(t, len(workReports) == 1 && workReports[0].CodeSync != nil && workReports[0].CodeSync.CommitSHA == outSHA, "wire reverse CodeSync mismatch: %+v", workReports)
	check(t, strings.Contains(reportedTask.ReportSummary, fmt.Sprintf("[code_sync: %s @ %s (git_bundle)]", stagingRef, outSHA[:12])), "summary missing code_sync tag: %q", reportedTask.ReportSummary)

	for _, chk := range []struct {
		rel  string
		want []byte
	}{{"pkg/a.go", wantWorkerEditedA}, {"pkg/worker_new.txt", wantWorkerNewFile}, {"pkg/forward_committed.txt", wantFwd}} {
		blob, bErr := exec.Command("git", "-C", parentRepo, "cat-file", "blob", outSHA+":"+chk.rel).Output()
		check(t, bErr == nil && string(blob) == string(chk.want), "staging ref %s mismatch: %q err=%v", chk.rel, string(blob), bErr)
	}
	if refs, _ := runRemoteCodingGitAllowErr(parentRepo, "for-each-ref", "refs/nectere/in"); refs != "" {
		t.Fatalf("leftover parent in refs: %s", refs)
	}
	if refs, _ := runRemoteCodingGitAllowErr(workerRepo, "for-each-ref", "refs/nectere"); refs != "" {
		t.Fatalf("leftover worker refs: %s", refs)
	}
}

func TestRemoteCodingConcurrentMultiSwarmSameRepoNoCollision(t *testing.T) {
	t.Setenv(swarm.EnvMaxLocalActive, "4")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	bareDir, parentRepoA, workerRepo := setupRemoteCodingGitRepos(t)
	parentRepoB := filepath.Join(filepath.Dir(parentRepoA), "parent-repo-b")
	runRemoteCodingGit(t, filepath.Dir(parentRepoA), "clone", "--origin", "origin", bareDir, parentRepoB)
	runRemoteCodingGit(t, parentRepoB, "config", "user.name", "Parent B Test")
	runRemoteCodingGit(t, parentRepoB, "config", "user.email", "parentb@nectere.test")

	wantBaseA, wantBaseB := []byte("package pkg\nconst SharedBase = \"parentA-v1\"\n"), []byte("package pkg\nconst SharedBase = \"parentB-v1\"\n")
	for _, p := range []struct {
		repo string
		body []byte
		msg  string
	}{{parentRepoA, wantBaseA, "parentA shared v1"}, {parentRepoB, wantBaseB, "parentB shared v1"}} {
		writeFileAndMkdir(t, filepath.Join(p.repo, "pkg", "shared.go"), p.body, 0o644)
		runRemoteCodingGit(t, p.repo, "add", "pkg/shared.go")
		runRemoteCodingGit(t, p.repo, "commit", "-m", p.msg)
	}
	headA0, headB0, headW0 := runRemoteCodingGit(t, parentRepoA, "rev-parse", "HEAD"), runRemoteCodingGit(t, parentRepoB, "rev-parse", "HEAD"), runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD")

	type enteredWT struct{ taskName, wtDir string }
	enteredCh, releaseCh := make(chan enteredWT, 2), make(chan struct{})
	var errMu sync.Mutex
	var execErrs []error
	recErr := func(err error) { errMu.Lock(); execErrs = append(execErrs, err); errMu.Unlock() }

	workerLS := newRemoteCodingMockLS("worker-concurrent", func(wCtx context.Context, _ string, start lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
		if len(start.WorkspaceURIs) != 1 || !strings.HasPrefix(start.WorkspaceURIs[0], "file://") {
			recErr(fmt.Errorf("unexpected workspace URIs: %+v", start.WorkspaceURIs))
			return `{"summary": "bad ws", "outcome": "failed_safely", "content": "bad ws"}`
		}
		wtDir, taskName := strings.TrimPrefix(start.WorkspaceURIs[0], "file://"), "unknown"
		for _, tag := range start.Tags {
			if strings.HasPrefix(tag, "task:") {
				taskName = strings.TrimPrefix(tag, "task:")
				break
			}
		}
		wantBase := wantBaseA
		if taskName == "task_b" {
			wantBase = wantBaseB
		}
		if got, err := os.ReadFile(filepath.Join(wtDir, "pkg", "shared.go")); err != nil || string(got) != string(wantBase) {
			recErr(fmt.Errorf("task %s saw unexpected pkg/shared.go: %q err=%v", taskName, string(got), err))
			return `{"summary": "bad shared", "outcome": "failed_safely", "content": "bad shared"}`
		}
		enteredCh <- enteredWT{taskName, wtDir}
		select {
		case <-releaseCh:
		case <-wCtx.Done():
			recErr(fmt.Errorf("task %s cancelled at barrier: %w", taskName, wCtx.Err()))
			return `{"summary": "cancelled", "outcome": "failed_safely", "content": "cancelled"}`
		}
		writeFileAndMkdir(t, filepath.Join(wtDir, "pkg", "shared.go"), []byte(fmt.Sprintf("package pkg\nconst SwarmEdit = %q\n", taskName)), 0o644)
		return fmt.Sprintf(`{"summary": "edited %s", "outcome": "completed", "content": "ok-%s"}`, taskName, taskName)
	})

	parentANum, parentBNum, workerNum := testPeerNum("parentca", "a"), testPeerNum("parentcb", "b"), testPeerNum("workercs", "c")
	parentADir, parentAMgr := newDaemonMgr(t, "parent-ca")
	parentBDir, parentBMgr := newDaemonMgr(t, "parent-cb")
	workerDir := t.TempDir()
	workerMgr, err := swarm.NewManager(workerLS, workerDir, workerDir, nil)
	must(t, err)
	t.Cleanup(workerMgr.Close)

	parentAID, parentAPub := mustID(t)
	parentBID, parentBPub := mustID(t)
	workerID, _ := mustID(t)
	parentAEP := startDuplexEndpoint(t, parentANum, peerContacts("worker-host", workerNum))
	parentBEP := startDuplexEndpoint(t, parentBNum, peerContacts("worker-host", workerNum))
	workerEP := startDuplexEndpoint(t, workerNum, peerContacts("parent-a", parentANum, "parent-b", parentBNum))
	wireDuplexMesh(nil, parentAEP, parentBEP, workerEP)

	parentABridge := startTestBridge(t, parentAEP.client, nil, "", parentAMgr, FederationOptions{DataDir: parentADir, SelfNumber: parentANum, DaemonIdentity: &parentAID})
	parentBBridge := startTestBridge(t, parentBEP.client, nil, "", parentBMgr, FederationOptions{DataDir: parentBDir, SelfNumber: parentBNum, DaemonIdentity: &parentBID})
	workerBridge := startTestBridge(t, workerEP.client, nil, "", workerMgr, FederationOptions{DataDir: workerDir, SelfNumber: workerNum, DaemonIdentity: &workerID, AllowedParentsRaw: fmt.Sprintf("%s=%s,%s=%s", parentANum, parentAPub.ID(), parentBNum, parentBPub.ID())})
	hA, err := AttachInboundDaemonHandler(parentABridge, parentAMgr, InboundDaemonOptions{DataDir: parentADir, DefaultGitDir: parentRepoA, CompletionPollInterval: -1})
	must(t, err)
	t.Cleanup(hA.Close)
	hB, err := AttachInboundDaemonHandler(parentBBridge, parentBMgr, InboundDaemonOptions{DataDir: parentBDir, DefaultGitDir: parentRepoB, CompletionPollInterval: -1})
	must(t, err)
	t.Cleanup(hB.Close)
	hW, err := AttachInboundDaemonHandler(workerBridge, workerMgr, InboundDaemonOptions{DataDir: workerDir, DefaultGitDir: workerRepo, LS: workerLS, PermissionPolicy: schema.PermissionPolicyYOLO, TaskTimeout: 15 * time.Second, WaitPollInterval: 5 * time.Millisecond, CompletionPollInterval: -1})
	must(t, err)
	t.Cleanup(hW.Close)

	initParent := func(mgr *swarm.Manager, coord, repo, mName, tName string) *swarm.SwarmSnapshot {
		snap, sErr := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{Title: tName, GoalPurpose: tName, CoordinatorConvID: coord, AutoSettle: true, PermissionPolicy: schema.PermissionPolicyYOLO, WorkspaceURIs: []string{"file://" + repo}})
		must(t, sErr)
		_, sErr = mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coord, Name: mName, Role: swarm.RoleWorker, Transport: swarm.TransportComlink, ComlinkPeer: "worker-host", Model: "neon-high", Brief: tName})
		must(t, sErr)
		return snap
	}
	snapA := initParent(parentAMgr, "conv-conc-coord-a", parentRepoA, "rem-worker-a", "task_a")
	snapB := initParent(parentBMgr, "conv-conc-coord-b", parentRepoB, "rem-worker-b", "task_b")
	waitUntil(t, 5*time.Second, "both v2 circuits to shared worker online", func() bool {
		pa, okPA := parentABridge.Federation.CircuitInfo(workerNum)
		wa, okWA := workerBridge.Federation.CircuitInfo(parentANum)
		pb, okPB := parentBBridge.Federation.CircuitInfo(workerNum)
		wb, okWB := workerBridge.Federation.CircuitInfo(parentBNum)
		return okPA && okWA && okPB && okWB && pa.HelloVerified && wa.HelloVerified && pb.HelloVerified && wb.HelloVerified && pa.State == CircuitOnline && pb.State == CircuitOnline
	})
	for _, p := range []struct {
		mgr                *swarm.Manager
		sid, coord, t, mem string
	}{{parentAMgr, snapA.SwarmID, "conv-conc-coord-a", "task_a", "rem-worker-a"}, {parentBMgr, snapB.SwarmID, "conv-conc-coord-b", "task_b", "rem-worker-b"}} {
		_, err = p.mgr.CreateTask(swarm.CreateTaskRequest{SwarmID: p.sid, CallerConvID: p.coord, Name: p.t, Purpose: p.t, OwnedPaths: []string{"pkg/shared.go"}, Outputs: []string{"output"}})
		must(t, err)
		_, err = p.mgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: p.sid, CallerConvID: p.coord, TaskName: p.t, Assignee: p.mem})
		must(t, err)
	}

	entered := make([]enteredWT, 0, 2)
	for len(entered) < 2 {
		entered = append(entered, mustRecv(t, enteredCh, 10*time.Second, "concurrent worktree entry"))
	}
	if filepath.Clean(entered[0].wtDir) == filepath.Clean(entered[1].wtDir) {
		close(releaseCh)
		t.Fatalf("worktree collision: %s", entered[0].wtDir)
	}
	for _, item := range entered {
		if st, sErr := os.Stat(item.wtDir); sErr != nil || !st.IsDir() {
			close(releaseCh)
			t.Fatalf("missing active worktree %s: %v", item.wtDir, sErr)
		}
	}
	close(releaseCh)

	waitTaskStatus(t, parentAMgr, snapA.SwarmID, "task_a", 15*time.Second, func(tr *swarm.TaskRecord) bool { return tr.Status == swarm.TaskStatusReported })
	waitTaskStatus(t, parentBMgr, snapB.SwarmID, "task_b", 15*time.Second, func(tr *swarm.TaskRecord) bool { return tr.Status == swarm.TaskStatusReported })
	errMu.Lock()
	check(t, len(execErrs) == 0, "concurrent errors: %v", execErrs)
	errMu.Unlock()

	for _, chk := range []struct {
		repo, sid, t string
	}{{parentRepoA, snapA.SwarmID, "task_a"}, {parentRepoB, snapB.SwarmID, "task_b"}} {
		sha := runRemoteCodingGit(t, chk.repo, "rev-parse", "--verify", fmt.Sprintf("refs/nectere/%s/%s/g1/out^{commit}", chk.sid, chk.t))
		blob, bErr := exec.Command("git", "-C", chk.repo, "cat-file", "blob", sha+":pkg/shared.go").Output()
		check(t, bErr == nil && string(blob) == fmt.Sprintf("package pkg\nconst SwarmEdit = %q\n", chk.t), "staging ref %s mismatch: %q err=%v", chk.t, string(blob), bErr)
	}
	waitUntil(t, 5*time.Second, "both remote temp worktrees removed", func() bool {
		_, e0 := os.Stat(entered[0].wtDir)
		_, e1 := os.Stat(entered[1].wtDir)
		return os.IsNotExist(e0) && os.IsNotExist(e1)
	})
	check(t, strings.Count(runRemoteCodingGit(t, workerRepo, "worktree", "list", "--porcelain"), "worktree ") == 1, "leftover worktree")
	check(t, runRemoteCodingGit(t, parentRepoA, "rev-parse", "HEAD") == headA0 && runRemoteCodingGit(t, parentRepoB, "rev-parse", "HEAD") == headB0 && runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD") == headW0, "HEAD mutated")
	check(t, runRemoteCodingGit(t, parentRepoA, "status", "--porcelain") == "" && runRemoteCodingGit(t, parentRepoB, "status", "--porcelain") == "" && runRemoteCodingGit(t, workerRepo, "status", "--porcelain") == "", "dirty base repo")
}

func TestRemoteCodingReworkNotesGen2Prompt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var workerAttempts, verifierAttempts atomic.Int32
	const dissentReason = "Missing edge-case validation for empty input"
	workerLS := newRemoteCodingMockLS("worker-rework", func(context.Context, string, lsclient.StartCascadeParams, lsclient.SendMessageParams) string {
		if workerAttempts.Add(1) == 1 {
			return `{"summary": "Gen 1 initial attempt", "outcome": "completed", "content": "deliverable-gen1"}`
		}
		return `{"summary": "Gen 2 addressed rework notes", "outcome": "completed", "content": "deliverable-gen2-validated"}`
	})
	verifierLS := newRemoteCodingMockLS("verifier-rework", func(context.Context, string, lsclient.StartCascadeParams, lsclient.SendMessageParams) string {
		if verifierAttempts.Add(1) == 1 {
			return fmt.Sprintf(`{"dissent": true, "assessment": %q}`, dissentReason)
		}
		return `{"dissent": false, "assessment": "Gen 2 edge-case validation verified."}`
	})

	rig := setupRemoteCodingRig(t, "", "", workerLS, verifierLS)
	snap := rig.initAndClaim(t, ctx, "conv-rc-rework-coord", "Gen-2 ReworkNotes Propagation", "Validate input handling", nil, "rework_task", "Handles empty input cleanly", nil, 2, "block_fast", true)
	accepted := waitTaskStatus(t, rig.parentMgr, snap.SwarmID, "rework_task", 15*time.Second, func(tr *swarm.TaskRecord) bool { return tr.Status == swarm.TaskStatusAccepted })
	check(t, accepted.Generation == 2, "expected Generation=2, got %d", accepted.Generation)

	dispatches := rig.wireOps(rig.parentNum, rig.workerNum, OpTaskDispatch)
	check(t, len(dispatches) == 2 && dispatches[0].Generation == 1 && dispatches[0].ReworkNotes == "" &&
		dispatches[1].Generation == 2 && strings.Contains(dispatches[1].ReworkNotes, dissentReason), "unexpected dispatches: %+v", dispatches)
	workerSends := workerLS.sendParamsList()
	check(t, len(workerSends) == 2 && !strings.Contains(workerSends[0].Prompt, "## Rework Notes") &&
		strings.Contains(workerSends[1].Prompt, "## Rework Notes (IMPORTANT — Address All Feedback)") &&
		strings.Contains(workerSends[1].Prompt, dissentReason), "unexpected worker prompts: %+v", workerSends)
}

func TestRemoteCodingChildSwarmAutoBootLS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	parentID, parentPub := mustID(t)
	parentNum, now := testPeerNum("parentch", "p"), time.Now().UTC()
	signGrant := func(parentSwarm, parentTaskID, childSwarm, delegatePubID string) swarm.DelegationGrant {
		g := swarm.DelegationGrant{
			Version: 1, Nonce: generateRandomHex(16), RootSwarmID: parentSwarm, ParentSwarmID: parentSwarm,
			ParentGoalID: "goal-" + parentSwarm, ParentTaskID: parentTaskID, ParentGeneration: 1,
			ParentAuthority: parentPub.ID(), ParentAuthorityPub: parentPub, DelegatePubID: delegatePubID, ChildSwarmID: childSwarm,
			Depth: 1, RemoteMemberQuota: 3, PathEnvelope: []string{"internal/comlinkbridge/"},
			Policy:      swarm.RecursionPolicy{MaxDepth: 3, MaxChildrenPerNode: 5, MaxActiveSwarms: 10, MaxTreeMembers: 20, MaxConcurrentActive: 20},
			IssuedAtUTC: now.Format(time.RFC3339Nano), ExpiresAtUTC: now.Add(time.Hour).Format(time.RFC3339Nano),
		}
		pre := g
		pre.SignatureHex = ""
		g.SignatureHex = hex.EncodeToString(nex.Sign(parentID, swarm.DelegationGrantDomain, pre))
		return g
	}
	makeHandler := func(t *testing.T, ls lsclient.API, suffix string) (*swarm.Manager, *FederationBridge, *InboundDaemonHandler, string) {
		t.Helper()
		dir, mgr := newDaemonMgr(t, "child-"+suffix)
		selfNum := "child" + suffix + strings.Repeat("c", 128-len("child"+suffix))
		fed := newTestFedBridge(t, nil, mgr, FederationOptions{DataDir: dir, SelfNumber: selfNum, AllowedParentsRaw: fmt.Sprintf("%s=%s", parentNum, parentPub.ID())})
		h, err := NewInboundDaemonHandler(mgr, fed, InboundDaemonOptions{DataDir: dir, LS: ls, PermissionPolicy: schema.PermissionPolicyYOLO, CompletionPollInterval: -1})
		must(t, err)
		t.Cleanup(h.Close)
		return mgr, fed, h, dir
	}
	meta := InboundMessageContext{PeerNumber: parentNum, PeerPubID: parentPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: newMsgID()}

	t.Run("LS_non_nil_autoboot_StartCascade_and_SendUserCascadeMessage", func(t *testing.T) {
		childLS := newRemoteCodingMockLS("child-autoboot", nil)
		mgr, fed, handler, dir := makeHandler(t, childLS, "boot1")
		grant := signGrant("swm-parent-autoboot", "parent_task_boot", "swm-child-autoboot-1", fed.DaemonPublic().ID())
		payloadRaw, _ := json.Marshal(RemoteChildDispatchPayload{
			Grant: &grant, GrantChain: []swarm.DelegationGrant{grant}, RootAuthorityPub: &parentPub, Title: "AutoBoot Child Swarm",
			GoalPurpose: "Execute remote child tasks autonomously", Constraints: "Stay inside internal/comlinkbridge/",
			WorkspaceURIs: []string{"file://" + dir}, AutoSettle: true,
		})
		seedRaw, _ := json.Marshal([]swarm.BlackboardEntry{{ID: "swm-parent-autoboot:contract-1", Author: "coord@swm-parent-autoboot", Kind: swarm.BlackboardKindContract, Domain: "comlink", Title: "Parent API Contract", Body: `Use action="finish" on child completion`}})
		must(t, handler.HandleChildSwarmDispatch(ctx, meta, "swm-parent-autoboot", "parent_task_boot", "swm-child-autoboot-1", payloadRaw, seedRaw, nil))
		check(t, childLS.startCount() == 1, "expected 1 StartCascade")
		bootedCID := mustRecv(t, childLS.startedCh, 2*time.Second, "startedCh")
		check(t, mustRecv(t, childLS.sentCh, 5*time.Second, "sentCh") == bootedCID, "sentCh != startedCh")
		snap, ok := mgr.GetSwarm("swm-child-autoboot-1")
		rec, recOK := handler.getChildRecord("swm-child-autoboot-1")
		check(t, ok && snap.CoordinatorConvID == bootedCID && !strings.HasPrefix(snap.CoordinatorConvID, "comlink-child:") && recOK && rec.CoordinatorConvID == bootedCID, "bad booted convID")
		sends := childLS.sendParamsList()
		check(t, len(sends) == 1, "expected 1 SendUserCascadeMessage")
		for _, want := range []string{"swm-child-autoboot-1", "swm-parent-autoboot", "Execute remote child tasks autonomously", "Stay inside internal/comlinkbridge/", "internal/comlinkbridge/", "Parent API Contract", `action="finish"`} {
			check(t, strings.Contains(sends[0].Prompt, want), "prompt missing %q", want)
		}
	})

	t.Run("LS_nil_keeps_synthetic_comlink_child_convID", func(t *testing.T) {
		mgr, fed, handler, dir := makeHandler(t, nil, "nil01")
		const childSwarm = "swm-child-nil-ls-1"
		grant := signGrant("swm-parent-nil-ls", "parent_task_nil", childSwarm, fed.DaemonPublic().ID())
		payloadRaw, _ := json.Marshal(RemoteChildDispatchPayload{Grant: &grant, GrantChain: []swarm.DelegationGrant{grant}, RootAuthorityPub: &parentPub, Title: "Synthetic", GoalPurpose: "Verify synthetic", WorkspaceURIs: []string{"file://" + dir}})
		must(t, handler.HandleChildSwarmDispatch(ctx, meta, "swm-parent-nil-ls", "parent_task_nil", childSwarm, payloadRaw, nil, nil))
		want := "comlink-child:" + childSwarm + ":coordinator"
		snap, ok := mgr.GetSwarm(childSwarm)
		rec, recOK := handler.getChildRecord(childSwarm)
		check(t, ok && snap.CoordinatorConvID == want && recOK && rec.CoordinatorConvID == want, "expected %q", want)
	})

	t.Run("LS_non_nil_with_explicit_CoordinatorConvID_skips_autoboot", func(t *testing.T) {
		childLS := newRemoteCodingMockLS("child-explicit", nil)
		mgr, fed, handler, dir := makeHandler(t, childLS, "exp01")
		const childSwarm, explicitConv = "swm-child-explicit-1", "conv-explicit-coordinator"
		grant := signGrant("swm-parent-explicit", "parent_task_exp", childSwarm, fed.DaemonPublic().ID())
		payloadRaw, _ := json.Marshal(RemoteChildDispatchPayload{Grant: &grant, GrantChain: []swarm.DelegationGrant{grant}, RootAuthorityPub: &parentPub, Title: "Explicit", GoalPurpose: "Preserve", CoordinatorConvID: explicitConv, WorkspaceURIs: []string{"file://" + dir}})
		must(t, handler.HandleChildSwarmDispatch(ctx, meta, "swm-parent-explicit", "parent_task_exp", childSwarm, payloadRaw, nil, nil))
		snap, ok := mgr.GetSwarm(childSwarm)
		check(t, childLS.startCount() == 0 && len(childLS.sendParamsList()) == 0 && ok && snap.CoordinatorConvID == explicitConv, "unexpected autoboot or convID")
	})
}

func TestPrepareWorkspaceSnapshotFailClosedAndNonMutating(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, parentRepo, workerRepo := setupRemoteCodingGitRepos(t)
	workerHead := runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD")

	for _, rel := range []string{filepath.Join("bin", "built-binary"), filepath.Join("dist", "bundle.js"), filepath.Join("sidecars", "bin.out")} {
		writeFileAndMkdir(t, filepath.Join(parentRepo, rel), []byte("artifact\n"), 0o755)
	}

	t.Run("exclude_default_artifacts_ignores_bin_dist_sidecars", func(t *testing.T) {
		headBefore := runRemoteCodingGit(t, parentRepo, "rev-parse", "HEAD")
		prep, err := PrepareWorkspaceSnapshot(ctx, PrepareWorkspaceSnapshotRequest{
			Mode: CodeSyncModeGitBundle, RepoDir: parentRepo, SwarmID: "swm-ws-snap", TaskName: "task_clean_artifacts",
			Generation: 1, Direction: CodeSyncDirectionIn, PeerTips: []string{workerHead}, ExcludeDefaultArtifacts: true,
		})
		check(t, err == nil && prep.Spec.CommitSHA == headBefore, "unexpected prep=%+v err=%v", prep, err)
	})

	writeFileAndMkdir(t, filepath.Join(parentRepo, "pkg", "a.go"), []byte("package pkg\n// dirty-a\n"), 0o644)
	writeFileAndMkdir(t, filepath.Join(parentRepo, "pkg", "new_src.go"), []byte("package pkg\nconst NewSrc = 1\n"), 0o644)

	t.Run("fail_closed_when_unopted", func(t *testing.T) {
		headBefore, statusBefore := runRemoteCodingGit(t, parentRepo, "rev-parse", "HEAD"), runRemoteCodingGit(t, parentRepo, "status", "--porcelain")
		_, err := PrepareWorkspaceSnapshot(ctx, PrepareWorkspaceSnapshotRequest{
			Mode: CodeSyncModeGitBundle, RepoDir: parentRepo, SwarmID: "swm-ws-snap", TaskName: "task_fail_closed",
			Generation: 1, Direction: CodeSyncDirectionIn, PeerTips: []string{workerHead}, ScopedPaths: []string{"pkg"}, ExcludeDefaultArtifacts: true,
		})
		check(t, errors.Is(err, ErrDirtyWorktree), "expected ErrDirtyWorktree, got %v", err)
		check(t, runRemoteCodingGit(t, parentRepo, "rev-parse", "HEAD") == headBefore && runRemoteCodingGit(t, parentRepo, "status", "--porcelain") == statusBefore, "mutated on fail-closed")
	})

	t.Run("non_mutating_scoped_checkpoint_preserves_head_and_index", func(t *testing.T) {
		writeFileAndMkdir(t, filepath.Join(parentRepo, "README.md"), []byte("staged readme\n"), 0o644)
		runRemoteCodingGit(t, parentRepo, "add", "README.md")
		headBefore, cachedBefore, statusBefore := runRemoteCodingGit(t, parentRepo, "rev-parse", "HEAD"), runRemoteCodingGit(t, parentRepo, "diff", "--cached", "--name-only"), runRemoteCodingGit(t, parentRepo, "status", "--porcelain")

		prep, err := PrepareWorkspaceSnapshot(ctx, PrepareWorkspaceSnapshotRequest{
			Mode: CodeSyncModeGitBundle, RepoDir: parentRepo, SwarmID: "swm-ws-snap", TaskName: "task_scoped_ckpt",
			Generation: 1, Direction: CodeSyncDirectionIn, PeerTips: []string{workerHead}, ScopedPaths: []string{"pkg/a.go"},
			ExcludeDefaultArtifacts: true, AutoCheckpoint: true,
		})
		check(t, err == nil && prep.Spec.CommitSHA != "" && prep.Spec.CommitSHA != headBefore, "bad prep: %+v err=%v", prep, err)
		check(t, runRemoteCodingGit(t, parentRepo, "rev-parse", "HEAD") == headBefore && runRemoteCodingGit(t, parentRepo, "diff", "--cached", "--name-only") == cachedBefore && runRemoteCodingGit(t, parentRepo, "status", "--porcelain") == statusBefore, "parent mutated")

		must(t, ApplyCodeSync(ctx, ApplyCodeSyncRequest{RepoDir: workerRepo, SwarmID: "swm-ws-snap", TaskName: "task_scoped_ckpt", Generation: 1, Spec: prep.Spec, BundleBytes: prep.BundleBytes}))
		runRemoteCodingGit(t, workerRepo, "checkout", "--detach", prep.Spec.CommitSHA, "--")
		gotA, _ := os.ReadFile(filepath.Join(workerRepo, "pkg", "a.go"))
		gotR, _ := os.ReadFile(filepath.Join(workerRepo, "README.md"))
		check(t, string(gotA) == "package pkg\n// dirty-a\n" && string(gotR) == "shared repo\n", "unexpected unpacked files: a=%q r=%q", gotA, gotR)
		for _, excluded := range []string{"pkg/new_src.go", "bin/built-binary", "dist/bundle.js", "sidecars/bin.out"} {
			_, sErr := os.Stat(filepath.Join(workerRepo, excluded))
			check(t, os.IsNotExist(sErr), "%s leaked into snapshot", excluded)
		}
	})
}

type multiRepoGoPair struct{ parentApp, parentDep, workerApp, workerDep string }

func setupMultiRepoGoPair(t *testing.T) multiRepoGoPair {
	t.Helper()
	tmp := t.TempDir()
	parentRoot, workerRoot := filepath.Join(tmp, "parent"), filepath.Join(tmp, "worker")
	must(t, os.MkdirAll(parentRoot, 0o755))
	must(t, os.MkdirAll(workerRoot, 0o755))
	initAndClone := func(name string, files map[string]string) (string, string) {
		bare, pDir, wDir := filepath.Join(tmp, name+"-origin.git"), filepath.Join(parentRoot, name), filepath.Join(workerRoot, name)
		runRemoteCodingGit(t, tmp, "init", "--bare", "-b", "main", bare)
		runRemoteCodingGit(t, tmp, "init", "-b", "main", pDir)
		runRemoteCodingGit(t, pDir, "config", "user.name", "MultiRepo Test")
		runRemoteCodingGit(t, pDir, "config", "user.email", "multirepo@nectere.test")
		for rel, body := range files {
			writeFileAndMkdir(t, filepath.Join(pDir, rel), []byte(body), 0o644)
		}
		runRemoteCodingGit(t, pDir, "add", ".")
		runRemoteCodingGit(t, pDir, "commit", "-m", "init "+name)
		runRemoteCodingGit(t, pDir, "remote", "add", "origin", bare)
		runRemoteCodingGit(t, pDir, "push", "origin", "HEAD:refs/heads/main")
		runRemoteCodingGit(t, tmp, "clone", "--origin", "origin", bare, wDir)
		return pDir, wDir
	}
	pDep, wDep := initAndClone("nexum", map[string]string{
		"go.mod":     "module example.com/nexum/v3\n\ngo 1.21\n",
		"msg/msg.go": "package msg\n\nfunc Greeting() string { return \"base-dep\" }\n",
	})
	pApp, wApp := initAndClone("app", map[string]string{
		"go.mod":       "module example.com/app\n\ngo 1.21\n\nrequire example.com/nexum/v3 v3.0.0\n\nreplace example.com/nexum/v3 => /nonexistent/parent/path/nexum\n",
		"main_test.go": "package app_test\n\nimport (\n\t\"testing\"\n\n\t\"example.com/nexum/v3/msg\"\n)\n\nfunc TestGreeting(t *testing.T) {\n\tif got := msg.Greeting(); got != \"base-dep\" {\n\t\tt.Fatalf(\"got %q want base-dep\", got)\n\t}\n}\n",
	})
	return multiRepoGoPair{pApp, pDep, wApp, wDep}
}

func TestMultiRepoCodeSyncAndTransientGoWork(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	pair := setupMultiRepoGoPair(t)
	appGoModBefore, _ := os.ReadFile(filepath.Join(pair.parentApp, "go.mod"))
	depGoModBefore, _ := os.ReadFile(filepath.Join(pair.parentDep, "go.mod"))
	writeFileAndMkdir(t, filepath.Join(pair.parentDep, "msg", "msg.go"), []byte("package msg\n\nfunc Greeting() string { return \"from-multi-repo-dirty-dep\" }\n"), 0o644)
	writeFileAndMkdir(t, filepath.Join(pair.parentApp, "main_test.go"), []byte("package app_test\n\nimport (\n\t\"testing\"\n\n\t\"example.com/nexum/v3/msg\"\n)\n\nfunc TestGreeting(t *testing.T) {\n\tif got := msg.Greeting(); got != \"from-multi-repo-dirty-dep\" {\n\t\tt.Fatalf(\"got %q want from-multi-repo-dirty-dep\", got)\n\t}\n}\n"), 0o644)

	pAppH, pDepH := runRemoteCodingGit(t, pair.parentApp, "rev-parse", "HEAD"), runRemoteCodingGit(t, pair.parentDep, "rev-parse", "HEAD")
	wAppH, wDepH := runRemoteCodingGit(t, pair.workerApp, "rev-parse", "HEAD"), runRemoteCodingGit(t, pair.workerDep, "rev-parse", "HEAD")
	prep, err := PrepareMultiRepoCodeSync(ctx, PrepareMultiRepoCodeSyncRequest{
		SwarmID: "swm-multirepo", TaskName: "task_mr", Generation: 1, Direction: CodeSyncDirectionIn,
		Entries: []MultiRepoSyncEntry{
			{RelMount: "app", RepoDir: pair.parentApp, PeerTips: []string{wAppH}, ScopedPaths: []string{"main_test.go"}, AutoCheckpoint: true},
			{RelMount: "nexum", RepoDir: pair.parentDep, PeerTips: []string{wDepH}, ScopedPaths: []string{"msg/msg.go"}, AutoCheckpoint: true},
		},
	})
	check(t, err == nil && len(prep.Specs) == 2 && prep.Specs[0].RelMount == "app" && prep.Specs[1].RelMount == "nexum", "PrepareMultiRepoCodeSync: %v", err)
	check(t, runRemoteCodingGit(t, pair.parentApp, "rev-parse", "HEAD") == pAppH && runRemoteCodingGit(t, pair.parentDep, "rev-parse", "HEAD") == pDepH, "parent HEAD mutated")

	wsRoot := filepath.Join(t.TempDir(), "ws")
	applied, err := ApplyMultiRepoCodeSync(ctx, ApplyMultiRepoCodeSyncRequest{
		WorkspaceRoot: wsRoot, SwarmID: "swm-multirepo", TaskName: "task_mr", Generation: 1, WriteGoWork: true,
		Entries: []MultiRepoApplyEntry{
			{RepoDir: pair.workerApp, Spec: prep.Specs[0], BundleBytes: prep.Entries[0].Prepared.BundleBytes},
			{RepoDir: pair.workerDep, Spec: prep.Specs[1], BundleBytes: prep.Entries[1].Prepared.BundleBytes},
		},
	})
	must(t, err)
	t.Cleanup(func() { CleanupAppliedMultiRepoWorktrees(applied) })
	check(t, len(applied.Mounts) == 2 && applied.GoWorkPath == filepath.Join(wsRoot, "go.work"), "unexpected applied: %+v", applied)
	goWorkRaw, _ := os.ReadFile(applied.GoWorkPath)
	check(t, strings.Contains(string(goWorkRaw), "./app") && strings.Contains(string(goWorkRaw), "./nexum"), "bad go.work:\n%s", goWorkRaw)
	for _, dir := range []string{applied.Mounts[0].MountDir, applied.Mounts[1].MountDir} {
		check(t, runRemoteCodingGit(t, dir, "status", "--porcelain") == "", "dirty mounted worktree %s", dir)
	}
	gotAppMod, _ := os.ReadFile(filepath.Join(applied.Mounts[0].MountDir, "go.mod"))
	gotDepMod, _ := os.ReadFile(filepath.Join(applied.Mounts[1].MountDir, "go.mod"))
	check(t, string(gotAppMod) == string(appGoModBefore) && string(gotDepMod) == string(depGoModBefore), "go.mod modified")

	goCmd := exec.Command("go", "test", "-count=1", "./...")
	goCmd.Dir = applied.Mounts[0].MountDir
	// Environ after Dir preserves the logical workspace PWD on symlinked temp
	// roots (macOS /var -> /private/var), matching a worker shell's `cd`.
	goCmd.Env = append(goCmd.Environ(), "GOWORK="+applied.GoWorkPath, "GOCACHE="+t.TempDir())
	out, gErr := goCmd.CombinedOutput()
	check(t, gErr == nil, "go test failed: %v\n%s", gErr, out)

	extDir, scratchApp := filepath.Join(t.TempDir(), "extdep"), filepath.Join(t.TempDir(), "scratch-gw", "app")
	writeFileAndMkdir(t, filepath.Join(extDir, "go.mod"), []byte("module example.com/extdep\n\ngo 1.21\n"), 0o644)
	writeFileAndMkdir(t, filepath.Join(scratchApp, "go.mod"), []byte("module example.com/s\n\ngo 1.21\n\nreplace example.com/extdep => ../broken-ext\n"), 0o644)
	gwRes, err := WriteTransientGoWork(filepath.Dir(scratchApp), []string{scratchApp, applied.Mounts[1].MountDir}, map[string]string{"example.com/extdep": extDir})
	must(t, err)
	gwBytes, _ := os.ReadFile(gwRes.GoWorkPath)
	check(t, strings.Contains(string(gwBytes), "example.com/extdep => "+extDir), "missing extra replace:\n%s", gwBytes)

	badSpec := prep.Specs[1]
	badSpec.RepoFingerprint = "nectere-repo-fp/v1:0000000000000000"
	failWS := filepath.Join(t.TempDir(), "fail-ws")
	_, err = ApplyMultiRepoCodeSync(ctx, ApplyMultiRepoCodeSyncRequest{
		WorkspaceRoot: failWS, SwarmID: "swm-multirepo", TaskName: "task_mr_fail", Generation: 1,
		Entries: []MultiRepoApplyEntry{{RepoDir: pair.workerApp, Spec: prep.Specs[0], BundleBytes: prep.Entries[0].Prepared.BundleBytes}, {RepoDir: pair.workerDep, Spec: badSpec, BundleBytes: prep.Entries[1].Prepared.BundleBytes}},
	})
	check(t, errors.Is(err, ErrInvalidGitSpec), "expected ErrInvalidGitSpec, got %v", err)
	_, sErr := os.Stat(filepath.Join(failWS, "app"))
	check(t, os.IsNotExist(sErr), "expected rolled-back mount removed")

	CleanupAppliedMultiRepoWorktrees(applied)
	_, gwStat := os.Stat(applied.GoWorkPath)
	check(t, os.IsNotExist(gwStat), "expected go.work removed")
	for _, baseDir := range []string{pair.workerApp, pair.workerDep} {
		check(t, strings.Count(runRemoteCodingGit(t, baseDir, "worktree", "list", "--porcelain"), "worktree ") == 1, "leftover worktree in %s", baseDir)
		refs, _ := runRemoteCodingGitAllowErr(baseDir, "for-each-ref", "refs/nectere")
		check(t, refs == "", "leftover refs/nectere in %s: %s", baseDir, refs)
	}
}

func TestInboundReverseSyncScopedPathsAndArtifactExclusion(t *testing.T) {
	t.Run("scoped_paths_and_artifacts_excluded", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, parentRepo, workerRepo := setupRemoteCodingGitRepos(t)
		wantOwnedA := []byte("package pkg\nconst ScopedOnly = true\n")
		var mu sync.Mutex
		var workerErr error
		workerLS := newRemoteCodingMockLS("rev-scoped", func(_ context.Context, _ string, start lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
			if len(start.WorkspaceURIs) != 1 {
				mu.Lock()
				workerErr = fmt.Errorf("expected 1 worktree URI, got %v", start.WorkspaceURIs)
				mu.Unlock()
				return `{"summary": "bad ws", "outcome": "failed_safely", "content": "bad ws"}`
			}
			wtDir := strings.TrimPrefix(start.WorkspaceURIs[0], "file://")
			for rel, body := range map[string][]byte{
				filepath.Join("pkg", "a.go"): wantOwnedA, filepath.Join("pkg", "unowned.go"): []byte("package pkg\nconst Unowned = true\n"),
				"README.md": []byte("unowned readme mutation\n"), filepath.Join("bin", "nectere"): []byte("bin"),
				filepath.Join("dist", "app.tgz"): []byte("dist"), filepath.Join("sidecars", "runner"): []byte("sidecar"),
			} {
				writeFileAndMkdir(t, filepath.Join(wtDir, rel), body, 0o644)
			}
			return `{"summary": "Updated owned file only", "outcome": "completed", "content": "scoped-ok"}`
		})
		rig := setupRemoteCodingRig(t, parentRepo, workerRepo, workerLS, nil)
		snap := rig.initAndClaim(t, ctx, "conv-rev-scoped", "Reverse Scoped Sync", "Only sync pkg/a.go", []string{"file://" + parentRepo}, "task_scoped_rev", "", []string{"pkg/a.go"}, 0, "", false)
		waitTaskStatus(t, rig.parentMgr, snap.SwarmID, "task_scoped_rev", 15*time.Second, func(tr *swarm.TaskRecord) bool {
			return tr.Status == swarm.TaskStatusReported || tr.Status == swarm.TaskStatusAccepted
		})
		mu.Lock()
		must(t, workerErr)
		mu.Unlock()

		outSHA := runRemoteCodingGit(t, parentRepo, "rev-parse", "--verify", fmt.Sprintf("refs/nectere/%s/task_scoped_rev/g1/out^{commit}", snap.SwarmID))
		blobA, _ := exec.Command("git", "-C", parentRepo, "cat-file", "blob", outSHA+":pkg/a.go").Output()
		blobR, _ := exec.Command("git", "-C", parentRepo, "cat-file", "blob", outSHA+":README.md").Output()
		check(t, string(blobA) == string(wantOwnedA) && string(blobR) == "shared repo\n", "blob mismatch: a=%q r=%q", blobA, blobR)
		for _, forbidden := range []string{"pkg/unowned.go", "bin/nectere", "dist/app.tgz", "sidecars/runner"} {
			_, err := runRemoteCodingGitAllowErr(parentRepo, "cat-file", "-e", outSHA+":"+forbidden)
			check(t, err != nil, "forbidden path %s leaked", forbidden)
		}
	})

	t.Run("artifacts_only_dirty_skips_reverse_sync", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, parentRepo, workerRepo := setupRemoteCodingGitRepos(t)
		workerLS := newRemoteCodingMockLS("rev-skip", func(_ context.Context, _ string, start lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
			wtDir := strings.TrimPrefix(start.WorkspaceURIs[0], "file://")
			for rel, body := range map[string]string{filepath.Join("bin", "nectere"): "bin", filepath.Join("dist", "out.tgz"): "dist", filepath.Join("sidecars", "dag-runner"): "sidecar", "README.md": "unowned-edit"} {
				writeFileAndMkdir(t, filepath.Join(wtDir, rel), []byte(body), 0o644)
			}
			return `{"summary": "No owned source edits", "outcome": "completed", "content": "artifacts-only"}`
		})
		rig := setupRemoteCodingRig(t, parentRepo, workerRepo, workerLS, nil)
		snap := rig.initAndClaim(t, ctx, "conv-rev-skip", "Reverse Sync Artifact Skip", "Skip when only artifacts dirty", []string{"file://" + parentRepo}, "task_artifacts_only", "", []string{"pkg/a.go"}, 0, "", false)
		waitTaskStatus(t, rig.parentMgr, snap.SwarmID, "task_artifacts_only", 15*time.Second, func(tr *swarm.TaskRecord) bool {
			return tr.Status == swarm.TaskStatusReported || tr.Status == swarm.TaskStatusAccepted
		})
		reports := rig.wireOps(rig.workerNum, rig.parentNum, OpWorkReport)
		check(t, len(reports) == 1 && reports[0].CodeSync == nil, "expected 1 report with CodeSync=nil: %+v", reports)
		_, err := runRemoteCodingGitAllowErr(parentRepo, "rev-parse", "--verify", fmt.Sprintf("refs/nectere/%s/task_artifacts_only/g1/out^{commit}", snap.SwarmID))
		check(t, err != nil, "expected no staging ref")
	})
}

func TestInboundStickyRemoteGoCacheAndMultiRepoUnpack(t *testing.T) {
	t.Run("resolve_remote_go_cache_dir", func(t *testing.T) {
		t.Setenv(EnvRemoteGoCache, "")
		t.Setenv(EnvRemoteGoCacheRoot, "")
		check(t, strings.HasSuffix(ResolveRemoteGoCacheDir("nectere-repo-fp/v1:0123456789abcdef9999"), filepath.Join(".cache", "nectere-go-build", "0123456789abcdef")), "bad default cache dir")
		root := filepath.Join(t.TempDir(), "custom-root")
		t.Setenv(EnvRemoteGoCacheRoot, root)
		check(t, ResolveRemoteGoCacheDir("nectere-repo-fp/v1:feedfacecafebeef") == filepath.Join(root, "feedfacecafebeef"), "bad custom root")
		override := filepath.Join(t.TempDir(), "override-<repo_fp_short>")
		t.Setenv(EnvRemoteGoCache, override)
		check(t, ResolveRemoteGoCacheDir("nectere-repo-fp/v1:0011223344556677") == strings.ReplaceAll(override, "<repo_fp_short>", "0011223344556677"), "bad override")
	})

	t.Run("inbound_dispatch_populates_sticky_gocache_in_prompt", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		t.Setenv(EnvRemoteGoCache, "")
		t.Setenv(EnvRemoteGoCacheRoot, filepath.Join(t.TempDir(), "sticky-cache-root"))
		_, parentRepo, workerRepo := setupRemoteCodingGitRepos(t)
		workerFP, err := ComputeRepoFingerprint(ctx, workerRepo)
		must(t, err)
		wantCacheDir := ResolveRemoteGoCacheDir(workerFP)

		var mu sync.Mutex
		var observedPrompt string
		workerLS := newRemoteCodingMockLS("gocache-worker", func(_ context.Context, _ string, _ lsclient.StartCascadeParams, send lsclient.SendMessageParams) string {
			mu.Lock()
			observedPrompt = send.Prompt
			mu.Unlock()
			return `{"summary": "checked cache", "outcome": "completed", "content": "ok"}`
		})
		rig := setupRemoteCodingRig(t, parentRepo, workerRepo, workerLS, nil)
		snap := rig.initAndClaim(t, ctx, "conv-sticky-gocache", "Sticky GoCache Dispatch", "Inspect sticky cache path", []string{"file://" + parentRepo}, "task_gocache", "", []string{"pkg/a.go"}, 0, "", false)
		waitTaskStatus(t, rig.parentMgr, snap.SwarmID, "task_gocache", 15*time.Second, func(tr *swarm.TaskRecord) bool {
			return tr.Status == swarm.TaskStatusReported || tr.Status == swarm.TaskStatusAccepted
		})
		mu.Lock()
		gotPrompt := observedPrompt
		mu.Unlock()
		st, err := os.Stat(wantCacheDir)
		check(t, strings.Contains(gotPrompt, "NECTERE_REMOTE_GOCACHE / GOCACHE: `"+wantCacheDir+"`") && err == nil && st.IsDir(), "missing sticky cache dir %q in prompt or disk", wantCacheDir)
	})

	t.Run("unpack_remote_task_worktrees_multi_repo_and_go_work", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		t.Setenv(EnvRemoteGoCache, "")
		t.Setenv(EnvRemoteGoCacheRoot, filepath.Join(t.TempDir(), "mr-unpack-cache"))

		pair := setupMultiRepoGoPair(t)
		writeFileAndMkdir(t, filepath.Join(pair.parentDep, "msg", "msg.go"), []byte("package msg\n\nfunc Greeting() string { return \"from-inbound-unpack\" }\n"), 0o644)
		writeFileAndMkdir(t, filepath.Join(pair.parentApp, "main_test.go"), []byte("package app_test\n\nimport (\n\t\"testing\"\n\n\t\"example.com/nexum/v3/msg\"\n)\n\nfunc TestGreeting(t *testing.T) {\n\tif got := msg.Greeting(); got != \"from-inbound-unpack\" {\n\t\tt.Fatalf(\"got %q want from-inbound-unpack\", got)\n\t}\n}\n"), 0o644)

		prep, err := PrepareMultiRepoCodeSync(ctx, PrepareMultiRepoCodeSyncRequest{
			SwarmID: "swm-inbound-mr", TaskName: "task_inbound_mr", Generation: 1, Direction: CodeSyncDirectionIn,
			Entries: []MultiRepoSyncEntry{
				{RelMount: "app", RepoDir: pair.parentApp, PeerTips: []string{runRemoteCodingGit(t, pair.workerApp, "rev-parse", "HEAD")}, ScopedPaths: []string{"main_test.go"}, AutoCheckpoint: true},
				{RelMount: "nexum", RepoDir: pair.parentDep, PeerTips: []string{runRemoteCodingGit(t, pair.workerDep, "rev-parse", "HEAD")}, ScopedPaths: []string{"msg/msg.go"}, AutoCheckpoint: true},
			},
		})
		must(t, err)
		rig := setupRemoteCodingRig(t, pair.parentApp, pair.workerApp, newRemoteCodingMockLS("mr-unpack", nil), nil)
		op := remoteOpMessage{NectereOp: OpTaskDispatch, SwarmID: "swm-inbound-mr", TaskName: "task_inbound_mr", MemberName: "rem-worker", Generation: 1, WorkspaceURIs: []string{"file://" + pair.workerApp, "file://" + pair.workerDep}, CodeSync: &prep.Specs[0], CodeSyncs: prep.Specs}
		taskWT, err := rig.workerHandler.unpackRemoteTaskWorktrees(ctx, op, []remoteRepoBundle{{Spec: prep.Specs[0], BundleBytes: prep.Entries[0].Prepared.BundleBytes}, {Spec: prep.Specs[1], BundleBytes: prep.Entries[1].Prepared.BundleBytes}})
		check(t, err == nil && taskWT != nil, "unpackRemoteTaskWorktrees: %v", err)
		t.Cleanup(func() { rig.workerHandler.removeTaskWorktrees(taskWT) })
		check(t, taskWT.wsRoot != "" && taskWT.goWorkPath != "" && taskWT.goCacheDir != "" && len(taskWT.mounts) == 2 && len(taskWT.wsURIs) == 2, "incomplete taskWT: %+v", taskWT)
		envJoined := strings.Join(taskWT.envVars(), "\n")
		for _, wantEnv := range []string{EnvRemoteGoCache + "=" + taskWT.goCacheDir, "GOCACHE=" + taskWT.goCacheDir, "GOWORK=" + taskWT.goWorkPath} {
			check(t, strings.Contains(envJoined, wantEnv), "missing %q", wantEnv)
		}
		prompt := buildInboundWorkerPromptWithWorktree(op, schema.PermissionPolicyYOLO, taskWT)
		check(t, strings.Contains(prompt, "GOWORK="+taskWT.goWorkPath) && strings.Contains(prompt, taskWT.mounts[1].MountDir), "prompt missing multi-repo info")

		goCmd := exec.Command("go", "test", "-count=1", "./...")
		goCmd.Dir = taskWT.path
		goCmd.Env = append(goCmd.Environ(), taskWT.envVars()...)
		out, gErr := goCmd.CombinedOutput()
		check(t, gErr == nil, "go test failed: %v\n%s", gErr, out)
		entries, err := os.ReadDir(taskWT.goCacheDir)
		check(t, err == nil && len(entries) > 0, "empty sticky goCacheDir: %v", err)

		rig.workerHandler.removeTaskWorktrees(taskWT)
		_, gwStat := os.Stat(taskWT.goWorkPath)
		check(t, os.IsNotExist(gwStat), "expected go.work removed")
		for _, baseDir := range []string{pair.workerApp, pair.workerDep} {
			check(t, strings.Count(runRemoteCodingGit(t, baseDir, "worktree", "list", "--porcelain"), "worktree ") == 1, "leftover worktree in %s", baseDir)
		}
	})

	t.Run("end_to_end_dispatch_code_syncs_with_transient_go_work", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		t.Setenv(EnvRemoteGoCache, "")
		t.Setenv(EnvRemoteGoCacheRoot, filepath.Join(t.TempDir(), "e2e-mr-cache"))
		pair := setupMultiRepoGoPair(t)
		t.Setenv(EnvComlinkRepoRoots, filepath.Dir(pair.workerApp))

		writeFileAndMkdir(t, filepath.Join(pair.parentDep, "msg", "msg.go"), []byte("package msg\n\nfunc Greeting() string { return \"from-e2e-codesyncs-dep\" }\n"), 0o644)
		runRemoteCodingGit(t, pair.parentDep, "add", "msg/msg.go")
		runRemoteCodingGit(t, pair.parentDep, "commit", "-m", "advance dep on parent")
		dirtyAppTest := "package app_test\n\nimport (\n\t\"testing\"\n\n\t\"example.com/nexum/v3/msg\"\n)\n\nfunc TestGreeting(t *testing.T) {\n\tif got := msg.Greeting(); got != \"from-e2e-codesyncs-dep\" {\n\t\tt.Fatalf(\"got %q want from-e2e-codesyncs-dep\", got)\n\t}\n}\n"
		writeFileAndMkdir(t, filepath.Join(pair.parentApp, "main_test.go"), []byte(dirtyAppTest), 0o644)

		workerAppFP, err := ComputeRepoFingerprint(ctx, pair.workerApp)
		must(t, err)
		wantCacheDir := ResolveRemoteGoCacheDir(workerAppFP)

		var hookMu sync.Mutex
		var hookErr error
		var observedPrompt string
		workerLS := newRemoteCodingMockLS("e2e-mr-worker", func(wCtx context.Context, _ string, start lsclient.StartCascadeParams, send lsclient.SendMessageParams) string {
			hookMu.Lock()
			observedPrompt = send.Prompt
			hookMu.Unlock()
			if len(start.WorkspaceURIs) != 2 {
				hookMu.Lock()
				hookErr = fmt.Errorf("expected 2 mounted workspace URIs, got %v", start.WorkspaceURIs)
				hookMu.Unlock()
				return `{"summary": "bad mounts", "outcome": "failed_safely", "content": "bad mounts"}`
			}
			appWT := strings.TrimPrefix(start.WorkspaceURIs[0], "file://")
			goCmd := exec.CommandContext(wCtx, "go", "test", "-count=1", "./...")
			goCmd.Dir = appWT
			goCmd.Env = append(goCmd.Environ(), "GOWORK="+filepath.Join(filepath.Dir(appWT), "go.work"), "GOCACHE="+wantCacheDir)
			if out, gErr := goCmd.CombinedOutput(); gErr != nil {
				hookMu.Lock()
				hookErr = fmt.Errorf("go test failed: %v\n%s", gErr, out)
				hookMu.Unlock()
				return `{"summary": "go test failed", "outcome": "failed_safely", "content": "go test failed"}`
			}
			writeFileAndMkdir(t, filepath.Join(appWT, "main_test.go"), []byte(dirtyAppTest+"// verified-by-remote-worker\n"), 0o644)
			writeFileAndMkdir(t, filepath.Join(appWT, "bin", "remote-built"), []byte("huge-binary"), 0o755)
			return `{"summary": "Multi-repo test passed", "outcome": "completed", "content": "e2e-mr-ok"}`
		})

		rig := setupRemoteCodingRig(t, pair.parentApp, pair.workerApp, workerLS, nil)
		rig.workerHandler.taskTimeout = 90 * time.Second
		snap := rig.initAndClaim(t, ctx, "conv-e2e-mr", "E2E Multi-Repo CodeSyncs", "Execute multi-repo go test", []string{"file://" + pair.parentApp, "file://" + pair.parentDep}, "task_e2e_mr", "", []string{"main_test.go"}, 0, "", false)
		waitTaskStatus(t, rig.parentMgr, snap.SwarmID, "task_e2e_mr", 90*time.Second, func(tr *swarm.TaskRecord) bool {
			return tr.Status == swarm.TaskStatusReported || tr.Status == swarm.TaskStatusAccepted
		})

		hookMu.Lock()
		gotErr, gotPrompt := hookErr, observedPrompt
		hookMu.Unlock()
		must(t, gotErr)
		check(t, strings.Contains(gotPrompt, "GOWORK=") && strings.Contains(gotPrompt, "NECTERE_REMOTE_GOCACHE / GOCACHE: `"+wantCacheDir+"`"), "prompt missing GOWORK/GOCACHE")
		outSHA := runRemoteCodingGit(t, pair.parentApp, "rev-parse", "--verify", fmt.Sprintf("refs/nectere/%s/task_e2e_mr/g1/out^{commit}", snap.SwarmID))
		blob, bErr := exec.Command("git", "-C", pair.parentApp, "cat-file", "blob", outSHA+":main_test.go").Output()
		check(t, bErr == nil && strings.Contains(string(blob), "// verified-by-remote-worker"), "missing main_test.go update")
		_, binErr := runRemoteCodingGitAllowErr(pair.parentApp, "cat-file", "-e", outSHA+":bin/remote-built")
		check(t, binErr != nil, "bin/remote-built leaked")
	})
}

func TestRemoteReview_CodeSyncUnpacksSubmittedCommitForVerifier(t *testing.T) {
	t.Setenv(swarm.EnvMaxLocalActive, "4")
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	bareDir, parentRepo, workerRepo := setupRemoteCodingGitRepos(t)
	verifierRepo := filepath.Join(filepath.Dir(workerRepo), "verifier-repo")
	runRemoteCodingGit(t, filepath.Dir(workerRepo), "clone", "--origin", "origin", bareDir, verifierRepo)

	verHeadBefore := runRemoteCodingGit(t, verifierRepo, "rev-parse", "HEAD")
	verStatusBefore := runRemoteCodingGit(t, verifierRepo, "status", "--porcelain")

	wantEditedA := []byte("package pkg\n\nconst VerifiedByRemoteWitness = \"bug9-fixed-v1\"\n")
	wantNewFile := []byte("package pkg\n\nfunc WitnessReadable() bool { return true }\n")

	workerLS := newRemoteCodingMockLS("bug9-worker", func(_ context.Context, _ string, start lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
		wtDir := strings.TrimPrefix(start.WorkspaceURIs[0], "file://")
		writeFileAndMkdir(t, filepath.Join(wtDir, "pkg", "a.go"), wantEditedA, 0o644)
		writeFileAndMkdir(t, filepath.Join(wtDir, "pkg", "witness_target.go"), wantNewFile, 0o644)
		return `{"summary": "Implemented Bug #9 deliverable", "outcome": "completed", "content": "Modified pkg/a.go and added pkg/witness_target.go."}`
	})

	var verMu sync.Mutex
	var observedVerWT string
	var observedPrompt string
	var verErr error
	verifierLS := newRemoteCodingMockLS("bug9-verifier", func(_ context.Context, _ string, start lsclient.StartCascadeParams, send lsclient.SendMessageParams) string {
		fail := func(err error) string {
			verMu.Lock()
			verErr = err
			verMu.Unlock()
			return fmt.Sprintf(`{"dissent": true, "assessment": %q}`, err.Error())
		}
		if len(start.WorkspaceURIs) != 1 || !strings.HasPrefix(start.WorkspaceURIs[0], "file://") {
			return fail(fmt.Errorf("expected 1 file:// review worktree URI, got %+v", start.WorkspaceURIs))
		}
		wtDir := strings.TrimPrefix(start.WorkspaceURIs[0], "file://")
		verMu.Lock()
		observedVerWT = wtDir
		observedPrompt = send.Prompt
		verMu.Unlock()
		if filepath.Clean(wtDir) == filepath.Clean(verifierRepo) {
			return fail(fmt.Errorf("verifier ran directly in base checkout %s instead of isolated worktree", wtDir))
		}
		gotA, err := os.ReadFile(filepath.Join(wtDir, "pkg", "a.go"))
		if err != nil || string(gotA) != string(wantEditedA) {
			return fail(fmt.Errorf("verifier pkg/a.go mismatch: got=%q err=%v", string(gotA), err))
		}
		gotNew, err := os.ReadFile(filepath.Join(wtDir, "pkg", "witness_target.go"))
		if err != nil || string(gotNew) != string(wantNewFile) {
			return fail(fmt.Errorf("verifier pkg/witness_target.go mismatch: got=%q err=%v", string(gotNew), err))
		}
		return `{"dissent": false, "assessment": "Verified exact worker commit in isolated read-only worktree."}`
	})

	rig := setupRemoteCodingRig(t, parentRepo, workerRepo, workerLS, verifierLS)
	rig.verifierHandler.opts.DefaultGitDir = verifierRepo

	snap := rig.initAndClaim(
		t, ctx, "conv-bug9-coord", "Bug9 Remote Verifier CodeSync",
		"Verify remote verifier receives exact worker commit in read-only worktree",
		[]string{"file://" + parentRepo},
		"task_bug9_review",
		"pkg/a.go and pkg/witness_target.go match submitted worker commit",
		[]string{"pkg/a.go", "pkg/witness_target.go"},
		0, "block", true,
	)

	waitTaskStatus(t, rig.parentMgr, snap.SwarmID, "task_bug9_review", 30*time.Second, func(tr *swarm.TaskRecord) bool {
		return tr.Status == swarm.TaskStatusAccepted
	})

	verMu.Lock()
	gotVerWT, gotPrompt, gotVerErr := observedVerWT, observedPrompt, verErr
	verMu.Unlock()
	must(t, gotVerErr)
	check(t, gotVerWT != "", "expected non-empty verifier worktree dir")
	check(t, strings.Contains(gotPrompt, "## Deliverable Git Worktree (Read-Only Inspection)"), "review prompt missing worktree section")

	outRef := fmt.Sprintf("refs/nectere/%s/task_bug9_review/g1/out", snap.SwarmID)
	outSHA := runRemoteCodingGit(t, parentRepo, "rev-parse", "--verify", outRef+"^{commit}")
	check(t, strings.Contains(gotPrompt, outSHA), "review prompt missing submitted commit SHA %s", outSHA)

	revOps := rig.wireOps(rig.parentNum, rig.verNum, OpReviewRequest)
	check(t, len(revOps) == 1 && revOps[0].CodeSync != nil && revOps[0].CodeSync.CommitSHA == outSHA, "wire OpReviewRequest missing CodeSync for %s: %+v", outSHA, revOps)

	waitUntil(t, 5*time.Second, "verifier temp worktree removed from disk", func() bool {
		_, e := os.Stat(gotVerWT)
		return os.IsNotExist(e)
	})
	check(t, strings.Count(runRemoteCodingGit(t, verifierRepo, "worktree", "list", "--porcelain"), "worktree ") == 1, "leftover verifier worktree")
	check(t, runRemoteCodingGit(t, verifierRepo, "rev-parse", "HEAD") == verHeadBefore && runRemoteCodingGit(t, verifierRepo, "status", "--porcelain") == verStatusBefore, "verifier base repo mutated")
}

func TestRemoteWorktreesBaseDir_EscapesGeminiProtectionBoundary(t *testing.T) {
	t.Setenv(EnvRemoteWorktreesDir, "")
	hProd := &InboundDaemonHandler{
		opts: InboundDaemonOptions{
			DataDir: "/usr/local/google/home/user/.gemini/antigravity/sidecar_data/nectere/dag_runner/data",
		},
	}
	gotProd := hProd.remoteWorktreesBaseDir()
	check(t, !strings.Contains(filepath.ToSlash(gotProd), "/.gemini/"), "prod remote worktrees must escape /.gemini/ boundary, got %q", gotProd)
	check(t, strings.HasPrefix(gotProd, os.TempDir()), "expected prod remote worktrees under TempDir, got %q", gotProd)

	tmpData := t.TempDir()
	hTest := &InboundDaemonHandler{opts: InboundDaemonOptions{DataDir: tmpData}}
	check(t, hTest.remoteWorktreesBaseDir() == filepath.Join(tmpData, "remote-worktrees"), "non-protected DataDir should stay local: %q", hTest.remoteWorktreesBaseDir())

	override := filepath.Join(tmpData, "custom-wt")
	t.Setenv(EnvRemoteWorktreesDir, override)
	check(t, hProd.remoteWorktreesBaseDir() == override, "env override mismatch: %q", hProd.remoteWorktreesBaseDir())
}

func TestProbeRepoHeadsWithURIs_SingleFlightAndTTLCache(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	_, parentRepo, workerRepo := setupRemoteCodingGitRepos(t)
	rig := setupRemoteCodingRig(t, parentRepo, workerRepo, newRemoteCodingMockLS("probe-sf", nil), nil)
	_, err := rig.parentBridge.Federation.RegisterRemoteMember(ctx, "swm-sf", &swarm.MemberRecord{
		Name: "w-sf", Role: swarm.RoleWorker, Transport: swarm.TransportComlink, ComlinkPeer: "worker-host",
	})
	must(t, err)
	rig.waitPeerOnline(t, rig.workerNum, rig.workerBridge)

	fp, err := ComputeRepoFingerprint(ctx, parentRepo)
	must(t, err)
	wantHead := runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD")

	// Launch 10 concurrent probes for the same (peer, fp) — must coalesce into 1 wire OpRepoSyncProbe.
	const N = 10
	var wg sync.WaitGroup
	errs := make(chan error, N)
	for range N {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tips, pErr := rig.parentBridge.Federation.ProbeRepoHeadsWithURIs(ctx, rig.workerNum, fp, []string{"file://" + parentRepo})
			if pErr != nil {
				errs <- pErr
				return
			}
			if len(tips) == 0 || tips[0] != wantHead {
				errs <- fmt.Errorf("unexpected tips=%v want[0]=%s", tips, wantHead)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for pErr := range errs {
		t.Fatal(pErr)
	}
	probesAfterBurst := len(rig.wireOps(rig.parentNum, rig.workerNum, OpRepoSyncProbe))
	check(t, probesAfterBurst == 1, "expected 1 coalesced repo_sync_probe for %d concurrent callers, got %d", N, probesAfterBurst)

	// Immediate follow-up within TTL must serve directly from cache with 0 additional wire RPCs.
	tips2, err := rig.parentBridge.Federation.ProbeRepoHeadsWithURIs(ctx, rig.workerNum, fp, []string{"file://" + parentRepo})
	must(t, err)
	check(t, len(tips2) > 0 && tips2[0] == wantHead, "cached tips mismatch: %v", tips2)
	check(t, len(rig.wireOps(rig.parentNum, rig.workerNum, OpRepoSyncProbe)) == 1, "expected TTL cache hit without new wire probe")
}
