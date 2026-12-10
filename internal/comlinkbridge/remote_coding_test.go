package comlinkbridge

import (
	"context"
	"encoding/hex"
	"encoding/json"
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

// remoteCodingMockLS wraps inboundRunnerMockLS so WaitForConversationFullyIdle
// executes an optional callback outside m.mu, enabling barrier-synchronized
// concurrent remote tasks without mutex deadlocks.
type remoteCodingMockLS struct {
	*inboundRunnerMockLS
	onWaitExecute func(ctx context.Context, cascadeID string, start lsclient.StartCascadeParams, send lsclient.SendMessageParams) string
}

func newRemoteCodingMockLS(prefix string, fn func(ctx context.Context, cascadeID string, start lsclient.StartCascadeParams, send lsclient.SendMessageParams) string) *remoteCodingMockLS {
	return &remoteCodingMockLS{
		inboundRunnerMockLS: newInboundRunnerMockLS(prefix),
		onWaitExecute:       fn,
	}
}

func (m *remoteCodingMockLS) WaitForConversationFullyIdle(ctx context.Context, cascadeID string, returnOnError bool) (bool, error) {
	if m.onWaitExecute != nil {
		m.mu.Lock()
		st := m.cascades[cascadeID]
		var start lsclient.StartCascadeParams
		var send lsclient.SendMessageParams
		if st != nil {
			start = st.startParams
			send = st.sendParams
		}
		m.mu.Unlock()

		reply := m.onWaitExecute(ctx, cascadeID, start, send)

		m.mu.Lock()
		if st := m.cascades[cascadeID]; st != nil && reply != "" {
			st.lastReply = reply
		}
		m.mu.Unlock()
	}
	return m.inboundRunnerMockLS.WaitForConversationFullyIdle(ctx, cascadeID, returnOnError)
}

func runRemoteCodingGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_TERMINAL_PROMPT=0",
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_AUTHOR_NAME=Remote Coding Test",
		"GIT_AUTHOR_EMAIL=remote-coding@nectere.test",
		"GIT_COMMITTER_NAME=Remote Coding Test",
		"GIT_COMMITTER_EMAIL=remote-coding@nectere.test",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func runRemoteCodingGitAllowErr(dir string, args ...string) (string, error) {
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_TERMINAL_PROMPT=0",
		"GIT_CONFIG_NOSYSTEM=1",
	)
	out, err := cmd.CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func setupRemoteCodingGitRepos(t *testing.T) (bareDir, parentRepo, workerRepo string) {
	t.Helper()
	tmp := t.TempDir()
	bareDir = filepath.Join(tmp, "origin.git")
	parentRepo = filepath.Join(tmp, "parent-repo")
	workerRepo = filepath.Join(tmp, "worker-repo")

	runRemoteCodingGit(t, tmp, "init", "--bare", "-b", "main", bareDir)
	runRemoteCodingGit(t, tmp, "init", "-b", "main", parentRepo)
	runRemoteCodingGit(t, parentRepo, "config", "user.name", "Parent Test")
	runRemoteCodingGit(t, parentRepo, "config", "user.email", "parent@nectere.test")
	if err := os.MkdirAll(filepath.Join(parentRepo, "pkg"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(parentRepo, "README.md"), []byte("shared repo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(parentRepo, "pkg", "a.go"), []byte("package pkg\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(parentRepo, "pkg", "shared.go"), []byte("package pkg\nconst SharedBase = \"v0\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runRemoteCodingGit(t, parentRepo, "add", ".")
	runRemoteCodingGit(t, parentRepo, "commit", "-m", "initial commit")
	runRemoteCodingGit(t, parentRepo, "remote", "add", "origin", bareDir)
	runRemoteCodingGit(t, parentRepo, "push", "origin", "HEAD:refs/heads/main")

	runRemoteCodingGit(t, tmp, "clone", "--origin", "origin", bareDir, workerRepo)
	return bareDir, parentRepo, workerRepo
}

type remoteCodingRig struct {
	parentNum string
	workerNum string
	verNum    string

	parentDir string
	workerDir string
	verDir    string

	parentMgr   *swarm.Manager
	workerMgr   *swarm.Manager
	verifierMgr *swarm.Manager

	parentEP   *duplexBridgeEndpoint
	workerEP   *duplexBridgeEndpoint
	verifierEP *duplexBridgeEndpoint

	parentBridge   *Bridge
	workerBridge   *Bridge
	verifierBridge *Bridge

	parentHandler   *InboundDaemonHandler
	workerHandler   *InboundDaemonHandler
	verifierHandler *InboundDaemonHandler

	workerLS   *remoteCodingMockLS
	verifierLS *remoteCodingMockLS

	wireMu     sync.Mutex
	wireFrames []struct{ from, to, text string }
}

func setupRemoteCodingRig(t *testing.T, parentRepo, workerRepo string, workerLS, verifierLS *remoteCodingMockLS) *remoteCodingRig {
	t.Helper()
	ctx := context.Background()

	rig := &remoteCodingRig{
		parentNum:  "parentrc" + strings.Repeat("a", 120),
		workerNum:  "workerrc" + strings.Repeat("b", 120),
		verNum:     "verifrc0" + strings.Repeat("c", 120),
		parentDir:  t.TempDir(),
		workerDir:  t.TempDir(),
		workerLS:   workerLS,
		verifierLS: verifierLS,
	}

	var err error
	rig.parentMgr, err = swarm.NewManager(newDaemonTestMockLS("parent-rc"), rig.parentDir, rig.parentDir, nil)
	if err != nil {
		t.Fatalf("NewManager(parent): %v", err)
	}
	t.Cleanup(func() { rig.parentMgr.Close() })

	rig.workerMgr, err = swarm.NewManager(workerLS, rig.workerDir, rig.workerDir, nil)
	if err != nil {
		t.Fatalf("NewManager(worker): %v", err)
	}
	t.Cleanup(func() { rig.workerMgr.Close() })

	parentID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	parentPub, err := parentID.Public()
	if err != nil {
		t.Fatal(err)
	}
	workerID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}

	parentContacts := []Contact{{Name: "worker-host", Number: rig.workerNum, CommunicationApproved: true}}
	if verifierLS != nil {
		parentContacts = append(parentContacts, Contact{Name: "verifier-host", Number: rig.verNum, CommunicationApproved: true})
	}
	rig.parentEP = startDuplexEndpoint(t, rig.parentNum, parentContacts)
	rig.workerEP = startDuplexEndpoint(t, rig.workerNum, []Contact{{Name: "parent-host", Number: rig.parentNum, CommunicationApproved: true}})

	eps := []*duplexBridgeEndpoint{rig.parentEP, rig.workerEP}
	allowed := fmt.Sprintf("%s=%s", rig.parentNum, parentPub.ID())

	if verifierLS != nil {
		rig.verDir = t.TempDir()
		rig.verifierMgr, err = swarm.NewManager(verifierLS, rig.verDir, rig.verDir, nil)
		if err != nil {
			t.Fatalf("NewManager(verifier): %v", err)
		}
		t.Cleanup(func() { rig.verifierMgr.Close() })

		rig.verifierEP = startDuplexEndpoint(t, rig.verNum, []Contact{{Name: "parent-host", Number: rig.parentNum, CommunicationApproved: true}})
		eps = append(eps, rig.verifierEP)
	}

	wireDuplexMesh(func(fromPeer, toPeer, text string) {
		rig.wireMu.Lock()
		rig.wireFrames = append(rig.wireFrames, struct{ from, to, text string }{fromPeer, toPeer, text})
		rig.wireMu.Unlock()
	}, eps...)

	rig.parentBridge = StartWithClientOptions(ctx, rig.parentEP.client, nil, "", rig.parentMgr, FederationOptions{
		DataDir:        rig.parentDir,
		SelfNumber:     rig.parentNum,
		DaemonIdentity: &parentID,
	})
	t.Cleanup(func() { rig.parentBridge.Close() })

	rig.workerBridge = StartWithClientOptions(ctx, rig.workerEP.client, nil, "", rig.workerMgr, FederationOptions{
		DataDir:           rig.workerDir,
		SelfNumber:        rig.workerNum,
		DaemonIdentity:    &workerID,
		AllowedParentsRaw: allowed,
	})
	t.Cleanup(func() { rig.workerBridge.Close() })

	rig.parentHandler, err = AttachInboundDaemonHandler(rig.parentBridge, rig.parentMgr, InboundDaemonOptions{
		DataDir:                rig.parentDir,
		DefaultGitDir:          parentRepo,
		CompletionPollInterval: -1,
	})
	if err != nil {
		t.Fatalf("AttachInboundDaemonHandler(parent): %v", err)
	}
	t.Cleanup(func() { rig.parentHandler.Close() })

	rig.workerHandler, err = AttachInboundDaemonHandler(rig.workerBridge, rig.workerMgr, InboundDaemonOptions{
		DataDir:                rig.workerDir,
		DefaultGitDir:          workerRepo,
		LS:                     workerLS,
		PermissionPolicy:       schema.PermissionPolicyYOLO,
		TaskTimeout:            15 * time.Second,
		WaitPollInterval:       5 * time.Millisecond,
		CompletionPollInterval: -1,
	})
	if err != nil {
		t.Fatalf("AttachInboundDaemonHandler(worker): %v", err)
	}
	t.Cleanup(func() { rig.workerHandler.Close() })

	if verifierLS != nil {
		verID, err := nex.NewIdentity()
		if err != nil {
			t.Fatal(err)
		}
		rig.verifierBridge = StartWithClientOptions(ctx, rig.verifierEP.client, nil, "", rig.verifierMgr, FederationOptions{
			DataDir:           rig.verDir,
			SelfNumber:        rig.verNum,
			DaemonIdentity:    &verID,
			AllowedParentsRaw: allowed,
		})
		t.Cleanup(func() { rig.verifierBridge.Close() })

		rig.verifierHandler, err = AttachInboundDaemonHandler(rig.verifierBridge, rig.verifierMgr, InboundDaemonOptions{
			DataDir:                rig.verDir,
			LS:                     verifierLS,
			PermissionPolicy:       schema.PermissionPolicyBoundedResearch,
			TaskTimeout:            15 * time.Second,
			WaitPollInterval:       5 * time.Millisecond,
			CompletionPollInterval: -1,
		})
		if err != nil {
			t.Fatalf("AttachInboundDaemonHandler(verifier): %v", err)
		}
		t.Cleanup(func() { rig.verifierHandler.Close() })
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

func TestRemoteCodingForwardReverseGitSyncAndStagingRef(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, parentRepo, workerRepo := setupRemoteCodingGitRepos(t)

	// Commit forward change on parent ahead of worker base, plus an uncommitted change
	// inside OwnedPaths (packed via BuildScopedSnapshotCommit) and an uncommitted change
	// outside OwnedPaths (must NOT leak to worker or be modified on parent).
	wantForwardCommitted := []byte("parent-forward-commit-v1\n")
	if err := os.WriteFile(filepath.Join(parentRepo, "pkg", "forward_committed.txt"), wantForwardCommitted, 0o644); err != nil {
		t.Fatal(err)
	}
	runRemoteCodingGit(t, parentRepo, "add", "pkg/forward_committed.txt")
	runRemoteCodingGit(t, parentRepo, "commit", "-m", "parent ahead commit")

	wantParentDirtyScoped := []byte("package pkg\n// parent-dirty-scoped-v1\n")
	if err := os.WriteFile(filepath.Join(parentRepo, "pkg", "a.go"), wantParentDirtyScoped, 0o644); err != nil {
		t.Fatal(err)
	}
	wantParentDirtyUnscoped := []byte("parent-unscoped-dirty\n")
	if err := os.WriteFile(filepath.Join(parentRepo, "README.md"), wantParentDirtyUnscoped, 0o644); err != nil {
		t.Fatal(err)
	}

	parentHeadBefore := runRemoteCodingGit(t, parentRepo, "rev-parse", "HEAD")
	parentStatusBefore := runRemoteCodingGit(t, parentRepo, "status", "--porcelain")
	workerHeadBefore := runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD")
	workerStatusBefore := runRemoteCodingGit(t, workerRepo, "status", "--porcelain")
	workerPkgABefore, err := os.ReadFile(filepath.Join(workerRepo, "pkg", "a.go"))
	if err != nil {
		t.Fatal(err)
	}

	wantWorkerEditedA := []byte("package pkg\n\nconst RemoteEdited = \"from-isolated-worktree-g1\"\n")
	wantWorkerNewFile := []byte("generated-by-remote-worker-v1\n")

	var wtObservedMu sync.Mutex
	var observedWTDir string
	var workerErr error

	workerLS := newRemoteCodingMockLS("worker-sync", func(_ context.Context, _ string, start lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
		if len(start.WorkspaceURIs) != 1 || !strings.HasPrefix(start.WorkspaceURIs[0], "file://") {
			wtObservedMu.Lock()
			workerErr = fmt.Errorf("expected 1 file:// worktree URI, got %+v", start.WorkspaceURIs)
			wtObservedMu.Unlock()
			return `{"summary": "bad workspace", "outcome": "failed_safely", "content": "bad workspace"}`
		}
		wtDir := strings.TrimPrefix(start.WorkspaceURIs[0], "file://")
		wtObservedMu.Lock()
		observedWTDir = wtDir
		wtObservedMu.Unlock()

		cleanWorkerRepo := filepath.Clean(workerRepo)
		if filepath.Clean(wtDir) == cleanWorkerRepo {
			wtObservedMu.Lock()
			workerErr = fmt.Errorf("worker ran directly in base checkout %s instead of isolated worktree", wtDir)
			wtObservedMu.Unlock()
			return `{"summary": "ran in base repo", "outcome": "failed_safely", "content": "ran in base repo"}`
		}

		// Verify both forward commit and scoped dirty snapshot arrived in the isolated worktree,
		// while parent's unscoped dirty README.md did NOT leak.
		gotFwd, rErr := os.ReadFile(filepath.Join(wtDir, "pkg", "forward_committed.txt"))
		if rErr != nil || string(gotFwd) != string(wantForwardCommitted) {
			wtObservedMu.Lock()
			workerErr = fmt.Errorf("forward committed file mismatch in worktree: got=%q err=%v", string(gotFwd), rErr)
			wtObservedMu.Unlock()
			return `{"summary": "forward mismatch", "outcome": "failed_safely", "content": "forward mismatch"}`
		}
		gotScopedA, rErr := os.ReadFile(filepath.Join(wtDir, "pkg", "a.go"))
		if rErr != nil || string(gotScopedA) != string(wantParentDirtyScoped) {
			wtObservedMu.Lock()
			workerErr = fmt.Errorf("forward scoped dirty pkg/a.go mismatch: got=%q err=%v", string(gotScopedA), rErr)
			wtObservedMu.Unlock()
			return `{"summary": "scoped mismatch", "outcome": "failed_safely", "content": "scoped mismatch"}`
		}
		gotReadme, rErr := os.ReadFile(filepath.Join(wtDir, "README.md"))
		if rErr != nil || string(gotReadme) != "shared repo\n" {
			wtObservedMu.Lock()
			workerErr = fmt.Errorf("unscoped dirty README leaked into worktree: got=%q err=%v", string(gotReadme), rErr)
			wtObservedMu.Unlock()
			return `{"summary": "readme leaked", "outcome": "failed_safely", "content": "readme leaked"}`
		}

		// Perform worker edits inside the isolated worktree without committing directly
		// so reverse CodeSync auto-checkpoint + staging ref apply is exercised end-to-end.
		if wErr := os.WriteFile(filepath.Join(wtDir, "pkg", "a.go"), wantWorkerEditedA, 0o644); wErr != nil {
			wtObservedMu.Lock()
			workerErr = wErr
			wtObservedMu.Unlock()
			return `{"summary": "write failed", "outcome": "failed_safely", "content": "write failed"}`
		}
		if wErr := os.WriteFile(filepath.Join(wtDir, "pkg", "worker_new.txt"), wantWorkerNewFile, 0o644); wErr != nil {
			wtObservedMu.Lock()
			workerErr = wErr
			wtObservedMu.Unlock()
			return `{"summary": "write new failed", "outcome": "failed_safely", "content": "write new failed"}`
		}
		return `{"summary": "Implemented remote changes in isolated worktree", "outcome": "completed", "content": "remote-worktree-sync-ok"}`
	})

	rig := setupRemoteCodingRig(t, parentRepo, workerRepo, workerLS, nil)

	const coordConv = "conv-rc-sync-coord"
	snap, err := rig.parentMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Remote GitSync E2E",
		GoalPurpose:       "Verify forward/reverse git_sync onto parent staging ref",
		CoordinatorConvID: coordConv,
		AutoSettle:        true,
		PermissionPolicy:  schema.PermissionPolicyYOLO,
		WorkspaceURIs:     []string{"file://" + parentRepo},
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	if _, err := rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "rem-worker",
		Role:         swarm.RoleWorker,
		Transport:    swarm.TransportComlink,
		ComlinkPeer:  "worker-host",
		Model:        "neon-high",
		Brief:        "Edit pkg/a.go in isolated remote worktree",
	}); err != nil {
		t.Fatalf("SpawnMember: %v", err)
	}
	rig.waitPeerOnline(t, rig.workerNum, rig.workerBridge)

	if _, err := rig.parentMgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID:            snap.SwarmID,
		CallerConvID:       coordConv,
		Name:               "task_sync",
		Purpose:            "Apply forward snapshot and return reverse code sync",
		AcceptanceCriteria: "Staging ref contains exact edited bytes",
		OwnedPaths:         []string{"pkg/a.go"},
		Outputs:            []string{"output"},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := rig.parentMgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		TaskName:     "task_sync",
		Assignee:     "rem-worker",
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}

	var reportedTask *swarm.TaskRecord
	waitUntil(t, 15*time.Second, "task_sync reported on parent", func() bool {
		cur, ok := rig.parentMgr.GetSwarm(snap.SwarmID)
		if !ok || cur.Tasks["task_sync"] == nil {
			return false
		}
		if cur.Tasks["task_sync"].Status == swarm.TaskStatusReported {
			reportedTask = cur.Tasks["task_sync"]
			return true
		}
		return false
	})

	wtObservedMu.Lock()
	gotWT := observedWTDir
	gotWorkerErr := workerErr
	wtObservedMu.Unlock()
	if gotWorkerErr != nil {
		t.Fatalf("worker execution check failed: %v", gotWorkerErr)
	}
	if gotWT == "" {
		t.Fatal("expected worker to run inside isolated remote worktree")
	}

	// Verify remote temp worktree was cleaned up (defer removeActiveWorktree happens right after SendWorkReport).
	waitUntil(t, 5*time.Second, "remote temp worktree removed from disk", func() bool {
		_, statErr := os.Stat(gotWT)
		return os.IsNotExist(statErr)
	})
	wtList := runRemoteCodingGit(t, workerRepo, "worktree", "list", "--porcelain")
	if count := strings.Count(wtList, "worktree "); count != 1 {
		t.Fatalf("expected only base workerRepo in git worktree list, got:\n%s", wtList)
	}

	// Verify remote base checkout untouched.
	if head := runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD"); head != workerHeadBefore {
		t.Fatalf("worker base HEAD mutated: got %s want %s", head, workerHeadBefore)
	}
	if st := runRemoteCodingGit(t, workerRepo, "status", "--porcelain"); st != workerStatusBefore {
		t.Fatalf("worker base status mutated: got %q want %q", st, workerStatusBefore)
	}
	if curA, err := os.ReadFile(filepath.Join(workerRepo, "pkg", "a.go")); err != nil || string(curA) != string(workerPkgABefore) {
		t.Fatalf("worker base pkg/a.go mutated: got=%q want=%q err=%v", string(curA), string(workerPkgABefore), err)
	}

	// Verify parent working tree, index, and HEAD untouched.
	if head := runRemoteCodingGit(t, parentRepo, "rev-parse", "HEAD"); head != parentHeadBefore {
		t.Fatalf("parent HEAD mutated: got %s want %s", head, parentHeadBefore)
	}
	if st := runRemoteCodingGit(t, parentRepo, "status", "--porcelain"); st != parentStatusBefore {
		t.Fatalf("parent working tree/index mutated: got %q want %q", st, parentStatusBefore)
	}
	if curA, err := os.ReadFile(filepath.Join(parentRepo, "pkg", "a.go")); err != nil || string(curA) != string(wantParentDirtyScoped) {
		t.Fatalf("parent working tree pkg/a.go mutated: got=%q want=%q err=%v", string(curA), string(wantParentDirtyScoped), err)
	}
	if curReadme, err := os.ReadFile(filepath.Join(parentRepo, "README.md")); err != nil || string(curReadme) != string(wantParentDirtyUnscoped) {
		t.Fatalf("parent working tree README.md mutated: got=%q want=%q err=%v", string(curReadme), string(wantParentDirtyUnscoped), err)
	}

	// Verify parent staging ref exists and commit bytes match exactly.
	stagingRef := fmt.Sprintf("refs/nectere/%s/%s/g1/out", snap.SwarmID, "task_sync")
	outSHA := runRemoteCodingGit(t, parentRepo, "rev-parse", "--verify", stagingRef+"^{commit}")

	workReports := rig.wireOps(rig.workerNum, rig.parentNum, OpWorkReport)
	if len(workReports) != 1 || workReports[0].CodeSync == nil {
		t.Fatalf("expected 1 OpWorkReport with reverse CodeSync, got %+v", workReports)
	}
	if workReports[0].CodeSync.CommitSHA != outSHA {
		t.Fatalf("wire reverse CodeSync CommitSHA=%s != parent staging ref SHA=%s", workReports[0].CodeSync.CommitSHA, outSHA)
	}
	expectedSummaryLine := fmt.Sprintf("[code_sync: %s @ %s (git_bundle)]", stagingRef, outSHA[:12])
	if !strings.Contains(reportedTask.ReportSummary, expectedSummaryLine) {
		t.Fatalf("expected ReportSummary to contain %q, got %q", expectedSummaryLine, reportedTask.ReportSummary)
	}

	blobA, err := exec.Command("git", "-C", parentRepo, "cat-file", "blob", outSHA+":pkg/a.go").Output()
	if err != nil || string(blobA) != string(wantWorkerEditedA) {
		t.Fatalf("staging ref pkg/a.go exact blob mismatch: got=%q want=%q err=%v", string(blobA), string(wantWorkerEditedA), err)
	}
	blobNew, err := exec.Command("git", "-C", parentRepo, "cat-file", "blob", outSHA+":pkg/worker_new.txt").Output()
	if err != nil || string(blobNew) != string(wantWorkerNewFile) {
		t.Fatalf("staging ref pkg/worker_new.txt exact blob mismatch: got=%q want=%q err=%v", string(blobNew), string(wantWorkerNewFile), err)
	}
	blobFwd, err := exec.Command("git", "-C", parentRepo, "cat-file", "blob", outSHA+":pkg/forward_committed.txt").Output()
	if err != nil || string(blobFwd) != string(wantForwardCommitted) {
		t.Fatalf("staging ref pkg/forward_committed.txt exact blob mismatch: got=%q want=%q err=%v", string(blobFwd), string(wantForwardCommitted), err)
	}

	// Verify no leftover isolated fetch refs remain on parent or worker.
	if parentInRefs, _ := runRemoteCodingGitAllowErr(parentRepo, "for-each-ref", "refs/nectere/in"); parentInRefs != "" {
		t.Fatalf("expected no leftover refs/nectere/in on parent, got:\n%s", parentInRefs)
	}
	if workerRefs, _ := runRemoteCodingGitAllowErr(workerRepo, "for-each-ref", "refs/nectere"); workerRefs != "" {
		t.Fatalf("expected no leftover refs/nectere on worker, got:\n%s", workerRefs)
	}
}

func TestRemoteCodingConcurrentMultiSwarmSameRepoNoCollision(t *testing.T) {
	t.Setenv(swarm.EnvMaxLocalActive, "4")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Setup bare repo + two parent checkouts (distinct swarms on two parents) + one shared worker checkout.
	bareDir, parentRepoA, workerRepo := setupRemoteCodingGitRepos(t)
	parentRepoB := filepath.Join(filepath.Dir(parentRepoA), "parent-repo-b")
	runRemoteCodingGit(t, filepath.Dir(parentRepoA), "clone", "--origin", "origin", bareDir, parentRepoB)
	runRemoteCodingGit(t, parentRepoB, "config", "user.name", "Parent B Test")
	runRemoteCodingGit(t, parentRepoB, "config", "user.email", "parentb@nectere.test")

	// Commit distinct forward updates on parentRepoA and parentRepoB to pkg/shared.go
	// so both swarms exercise forward CodeSync + overlapping file edits on the same workerRepo.
	wantBaseA := []byte("package pkg\nconst SharedBase = \"parentA-v1\"\n")
	if err := os.WriteFile(filepath.Join(parentRepoA, "pkg", "shared.go"), wantBaseA, 0o644); err != nil {
		t.Fatal(err)
	}
	runRemoteCodingGit(t, parentRepoA, "add", "pkg/shared.go")
	runRemoteCodingGit(t, parentRepoA, "commit", "-m", "parentA shared v1")

	wantBaseB := []byte("package pkg\nconst SharedBase = \"parentB-v1\"\n")
	if err := os.WriteFile(filepath.Join(parentRepoB, "pkg", "shared.go"), wantBaseB, 0o644); err != nil {
		t.Fatal(err)
	}
	runRemoteCodingGit(t, parentRepoB, "add", "pkg/shared.go")
	runRemoteCodingGit(t, parentRepoB, "commit", "-m", "parentB shared v1")

	parentAHeadBefore := runRemoteCodingGit(t, parentRepoA, "rev-parse", "HEAD")
	parentBHeadBefore := runRemoteCodingGit(t, parentRepoB, "rev-parse", "HEAD")
	workerHeadBefore := runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD")

	type enteredWT struct {
		taskName string
		wtDir    string
	}
	enteredCh := make(chan enteredWT, 2)
	releaseCh := make(chan struct{})
	var errMu sync.Mutex
	var execErrs []error
	recordExecErr := func(err error) {
		errMu.Lock()
		execErrs = append(execErrs, err)
		errMu.Unlock()
	}

	workerLS := newRemoteCodingMockLS("worker-concurrent", func(wCtx context.Context, _ string, start lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
		if len(start.WorkspaceURIs) != 1 || !strings.HasPrefix(start.WorkspaceURIs[0], "file://") {
			recordExecErr(fmt.Errorf("unexpected workspace URIs: %+v", start.WorkspaceURIs))
			return `{"summary": "bad ws", "outcome": "failed_safely", "content": "bad ws"}`
		}
		wtDir := strings.TrimPrefix(start.WorkspaceURIs[0], "file://")
		taskName := "unknown"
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
		gotShared, err := os.ReadFile(filepath.Join(wtDir, "pkg", "shared.go"))
		if err != nil || string(gotShared) != string(wantBase) {
			recordExecErr(fmt.Errorf("task %s saw unexpected pkg/shared.go: got=%q want=%q err=%v", taskName, string(gotShared), string(wantBase), err))
			return `{"summary": "bad shared", "outcome": "failed_safely", "content": "bad shared"}`
		}

		// Synchronize so BOTH tasks hold live isolated worktrees on the same repo simultaneously.
		enteredCh <- enteredWT{taskName: taskName, wtDir: wtDir}
		select {
		case <-releaseCh:
		case <-wCtx.Done():
			recordExecErr(fmt.Errorf("task %s cancelled waiting at concurrency barrier: %w", taskName, wCtx.Err()))
			return `{"summary": "cancelled", "outcome": "failed_safely", "content": "cancelled"}`
		}

		edited := fmt.Sprintf("package pkg\nconst SwarmEdit = %q\n", taskName)
		if err := os.WriteFile(filepath.Join(wtDir, "pkg", "shared.go"), []byte(edited), 0o644); err != nil {
			recordExecErr(fmt.Errorf("task %s write pkg/shared.go: %w", taskName, err))
			return `{"summary": "write err", "outcome": "failed_safely", "content": "write err"}`
		}
		return fmt.Sprintf(`{"summary": "edited overlapping file in %s", "outcome": "completed", "content": "ok-%s"}`, taskName, taskName)
	})

	parentANum := "parentca" + strings.Repeat("a", 120)
	parentBNum := "parentcb" + strings.Repeat("b", 120)
	workerNum := "workercs" + strings.Repeat("c", 120)

	parentADir := t.TempDir()
	parentBDir := t.TempDir()
	workerDir := t.TempDir()

	parentAMgr, err := swarm.NewManager(newDaemonTestMockLS("parent-ca"), parentADir, parentADir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer parentAMgr.Close()
	parentBMgr, err := swarm.NewManager(newDaemonTestMockLS("parent-cb"), parentBDir, parentBDir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer parentBMgr.Close()
	workerMgr, err := swarm.NewManager(workerLS, workerDir, workerDir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer workerMgr.Close()

	parentAID, _ := nex.NewIdentity()
	parentAPub, _ := parentAID.Public()
	parentBID, _ := nex.NewIdentity()
	parentBPub, _ := parentBID.Public()
	workerID, _ := nex.NewIdentity()

	parentAEP := startDuplexEndpoint(t, parentANum, []Contact{{Name: "worker-host", Number: workerNum, CommunicationApproved: true}})
	parentBEP := startDuplexEndpoint(t, parentBNum, []Contact{{Name: "worker-host", Number: workerNum, CommunicationApproved: true}})
	parentBEP.mu.Lock()
	parentBEP.nextCall = 100
	parentBEP.mu.Unlock()
	workerEP := startDuplexEndpoint(t, workerNum, []Contact{
		{Name: "parent-a", Number: parentANum, CommunicationApproved: true},
		{Name: "parent-b", Number: parentBNum, CommunicationApproved: true},
	})
	workerEP.mu.Lock()
	workerEP.nextCall = 200
	workerEP.mu.Unlock()
	wireDuplexMesh(nil, parentAEP, parentBEP, workerEP)

	parentABridge := StartWithClientOptions(ctx, parentAEP.client, nil, "", parentAMgr, FederationOptions{
		DataDir: parentADir, SelfNumber: parentANum, DaemonIdentity: &parentAID,
	})
	defer parentABridge.Close()
	parentBBridge := StartWithClientOptions(ctx, parentBEP.client, nil, "", parentBMgr, FederationOptions{
		DataDir: parentBDir, SelfNumber: parentBNum, DaemonIdentity: &parentBID,
	})
	defer parentBBridge.Close()
	workerBridge := StartWithClientOptions(ctx, workerEP.client, nil, "", workerMgr, FederationOptions{
		DataDir:           workerDir,
		SelfNumber:        workerNum,
		DaemonIdentity:    &workerID,
		AllowedParentsRaw: fmt.Sprintf("%s=%s,%s=%s", parentANum, parentAPub.ID(), parentBNum, parentBPub.ID()),
	})
	defer workerBridge.Close()

	parentAHandler, err := AttachInboundDaemonHandler(parentABridge, parentAMgr, InboundDaemonOptions{
		DataDir: parentADir, DefaultGitDir: parentRepoA, CompletionPollInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer parentAHandler.Close()
	parentBHandler, err := AttachInboundDaemonHandler(parentBBridge, parentBMgr, InboundDaemonOptions{
		DataDir: parentBDir, DefaultGitDir: parentRepoB, CompletionPollInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer parentBHandler.Close()
	workerHandler, err := AttachInboundDaemonHandler(workerBridge, workerMgr, InboundDaemonOptions{
		DataDir:                workerDir,
		DefaultGitDir:          workerRepo,
		LS:                     workerLS,
		PermissionPolicy:       schema.PermissionPolicyYOLO,
		TaskTimeout:            15 * time.Second,
		WaitPollInterval:       5 * time.Millisecond,
		CompletionPollInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer workerHandler.Close()

	const coordA = "conv-conc-coord-a"
	const coordB = "conv-conc-coord-b"
	snapA, err := parentAMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Concurrent Swarm A",
		GoalPurpose:       "Edit overlapping file pkg/shared.go concurrently (A)",
		CoordinatorConvID: coordA,
		AutoSettle:        true,
		PermissionPolicy:  schema.PermissionPolicyYOLO,
		WorkspaceURIs:     []string{"file://" + parentRepoA},
	})
	if err != nil {
		t.Fatalf("InitSwarm A: %v", err)
	}
	snapB, err := parentBMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Concurrent Swarm B",
		GoalPurpose:       "Edit overlapping file pkg/shared.go concurrently (B)",
		CoordinatorConvID: coordB,
		AutoSettle:        true,
		PermissionPolicy:  schema.PermissionPolicyYOLO,
		WorkspaceURIs:     []string{"file://" + parentRepoB},
	})
	if err != nil {
		t.Fatalf("InitSwarm B: %v", err)
	}

	if _, err := parentAMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "rem-worker-a",
		Role: swarm.RoleWorker, Transport: swarm.TransportComlink, ComlinkPeer: "worker-host", Model: "neon-high",
		Brief: "Edit pkg/shared.go for swarm A",
	}); err != nil {
		t.Fatalf("SpawnMember A: %v", err)
	}
	if _, err := parentBMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: snapB.SwarmID, CallerConvID: coordB, Name: "rem-worker-b",
		Role: swarm.RoleWorker, Transport: swarm.TransportComlink, ComlinkPeer: "worker-host", Model: "neon-high",
		Brief: "Edit pkg/shared.go for swarm B",
	}); err != nil {
		t.Fatalf("SpawnMember B: %v", err)
	}

	waitUntil(t, 5*time.Second, "both v2 circuits to shared worker online", func() bool {
		pa, okPA := parentABridge.Federation.CircuitInfo(workerNum)
		wa, okWA := workerBridge.Federation.CircuitInfo(parentANum)
		pb, okPB := parentBBridge.Federation.CircuitInfo(workerNum)
		wb, okWB := workerBridge.Federation.CircuitInfo(parentBNum)
		return okPA && pa.State == CircuitOnline && pa.ProtoVersion == ComlinkProtoV2 && pa.HelloVerified &&
			okWA && wa.State == CircuitOnline && wa.ProtoVersion == ComlinkProtoV2 && wa.HelloVerified &&
			okPB && pb.State == CircuitOnline && pb.ProtoVersion == ComlinkProtoV2 && pb.HelloVerified &&
			okWB && wb.State == CircuitOnline && wb.ProtoVersion == ComlinkProtoV2 && wb.HelloVerified
	})

	if _, err := parentAMgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "task_a",
		Purpose: "Edit shared.go in swarm A", OwnedPaths: []string{"pkg/shared.go"}, Outputs: []string{"output"},
	}); err != nil {
		t.Fatalf("CreateTask A: %v", err)
	}
	if _, err := parentBMgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: snapB.SwarmID, CallerConvID: coordB, Name: "task_b",
		Purpose: "Edit shared.go in swarm B", OwnedPaths: []string{"pkg/shared.go"}, Outputs: []string{"output"},
	}); err != nil {
		t.Fatalf("CreateTask B: %v", err)
	}

	// Claim both writable tasks concurrently so they execute simultaneously on the same remote daemon & repo.
	if _, err := parentAMgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, TaskName: "task_a", Assignee: "rem-worker-a",
	}); err != nil {
		t.Fatalf("ClaimTask A: %v", err)
	}
	if _, err := parentBMgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: snapB.SwarmID, CallerConvID: coordB, TaskName: "task_b", Assignee: "rem-worker-b",
	}); err != nil {
		t.Fatalf("ClaimTask B: %v", err)
	}

	// Wait until BOTH tasks are concurrently inside their isolated worktrees at the same moment.
	entered := make([]enteredWT, 0, 2)
	for len(entered) < 2 {
		select {
		case item := <-enteredCh:
			entered = append(entered, item)
		case <-time.After(10 * time.Second):
			close(releaseCh)
			t.Fatalf("timed out waiting for both concurrent tasks to enter isolated worktrees (got %d)", len(entered))
		}
	}

	if filepath.Clean(entered[0].wtDir) == filepath.Clean(entered[1].wtDir) {
		close(releaseCh)
		t.Fatalf("worktree collision: both swarms got identical worktree path %s", entered[0].wtDir)
	}
	for _, item := range entered {
		if st, err := os.Stat(item.wtDir); err != nil || !st.IsDir() {
			close(releaseCh)
			t.Fatalf("expected active worktree %s for %s to exist simultaneously: err=%v", item.wtDir, item.taskName, err)
		}
	}
	close(releaseCh)

	waitUntil(t, 15*time.Second, "both concurrent swarm tasks reported on parents", func() bool {
		curA, okA := parentAMgr.GetSwarm(snapA.SwarmID)
		curB, okB := parentBMgr.GetSwarm(snapB.SwarmID)
		return okA && curA.Tasks["task_a"] != nil && curA.Tasks["task_a"].Status == swarm.TaskStatusReported &&
			okB && curB.Tasks["task_b"] != nil && curB.Tasks["task_b"].Status == swarm.TaskStatusReported
	})

	errMu.Lock()
	gotExecErrs := append([]error(nil), execErrs...)
	errMu.Unlock()
	if len(gotExecErrs) > 0 {
		t.Fatalf("concurrent execution errors: %v", gotExecErrs)
	}

	// Verify both staging refs exist cleanly and have independent overlapping edits.
	refA := fmt.Sprintf("refs/nectere/%s/task_a/g1/out", snapA.SwarmID)
	refB := fmt.Sprintf("refs/nectere/%s/task_b/g1/out", snapB.SwarmID)
	shaA := runRemoteCodingGit(t, parentRepoA, "rev-parse", "--verify", refA+"^{commit}")
	shaB := runRemoteCodingGit(t, parentRepoB, "rev-parse", "--verify", refB+"^{commit}")

	blobA, err := exec.Command("git", "-C", parentRepoA, "cat-file", "blob", shaA+":pkg/shared.go").Output()
	if err != nil || string(blobA) != "package pkg\nconst SwarmEdit = \"task_a\"\n" {
		t.Fatalf("swarm A staging ref pkg/shared.go mismatch: got=%q err=%v", string(blobA), err)
	}
	blobB, err := exec.Command("git", "-C", parentRepoB, "cat-file", "blob", shaB+":pkg/shared.go").Output()
	if err != nil || string(blobB) != "package pkg\nconst SwarmEdit = \"task_b\"\n" {
		t.Fatalf("swarm B staging ref pkg/shared.go mismatch: got=%q err=%v", string(blobB), err)
	}

	// Verify both temp worktrees cleaned up and neither base checkout was touched.
	waitUntil(t, 5*time.Second, "both remote temp worktrees removed", func() bool {
		_, err0 := os.Stat(entered[0].wtDir)
		_, err1 := os.Stat(entered[1].wtDir)
		return os.IsNotExist(err0) && os.IsNotExist(err1)
	})
	if wtList := runRemoteCodingGit(t, workerRepo, "worktree", "list", "--porcelain"); strings.Count(wtList, "worktree ") != 1 {
		t.Fatalf("expected only base workerRepo in git worktree list, got:\n%s", wtList)
	}
	if head := runRemoteCodingGit(t, parentRepoA, "rev-parse", "HEAD"); head != parentAHeadBefore {
		t.Fatalf("parentRepoA HEAD mutated: got %s want %s", head, parentAHeadBefore)
	}
	if head := runRemoteCodingGit(t, parentRepoB, "rev-parse", "HEAD"); head != parentBHeadBefore {
		t.Fatalf("parentRepoB HEAD mutated: got %s want %s", head, parentBHeadBefore)
	}
	if head := runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD"); head != workerHeadBefore {
		t.Fatalf("worker base HEAD mutated: got %s want %s", head, workerHeadBefore)
	}
	if st := runRemoteCodingGit(t, parentRepoA, "status", "--porcelain"); st != "" {
		t.Fatalf("parentRepoA working tree unexpectedly dirty: %q", st)
	}
	if st := runRemoteCodingGit(t, parentRepoB, "status", "--porcelain"); st != "" {
		t.Fatalf("parentRepoB working tree unexpectedly dirty: %q", st)
	}
	if st := runRemoteCodingGit(t, workerRepo, "status", "--porcelain"); st != "" {
		t.Fatalf("worker base working tree unexpectedly dirty: %q", st)
	}
}

func TestRemoteCodingReworkNotesGen2Prompt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var workerAttempts atomic.Int32
	var verifierAttempts atomic.Int32
	const dissentReason = "Missing edge-case validation for empty input"

	workerLS := newRemoteCodingMockLS("worker-rework", func(_ context.Context, _ string, _ lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
		attempt := workerAttempts.Add(1)
		if attempt == 1 {
			return `{"summary": "Gen 1 initial attempt", "outcome": "completed", "content": "deliverable-gen1"}`
		}
		return `{"summary": "Gen 2 addressed rework notes", "outcome": "completed", "content": "deliverable-gen2-validated"}`
	})
	verifierLS := newRemoteCodingMockLS("verifier-rework", func(_ context.Context, _ string, _ lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
		attempt := verifierAttempts.Add(1)
		if attempt == 1 {
			return fmt.Sprintf(`{"dissent": true, "assessment": %q}`, dissentReason)
		}
		return `{"dissent": false, "assessment": "Gen 2 edge-case validation verified."}`
	})

	rig := setupRemoteCodingRig(t, "", "", workerLS, verifierLS)

	const coordConv = "conv-rc-rework-coord"
	snap, err := rig.parentMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Gen-2 ReworkNotes Propagation",
		GoalPurpose:       "Verify ReworkNotes forwarded on gen-2 task_dispatch and rendered in worker prompt",
		CoordinatorConvID: coordConv,
		AutoSettle:        true,
		MaxAutoRework:     2,
		PermissionPolicy:  schema.PermissionPolicyYOLO,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	if _, err := rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "rem-worker",
		Role: swarm.RoleWorker, Transport: swarm.TransportComlink, ComlinkPeer: "worker-host", Model: "neon-high",
		Brief: "Deliver validated artifact",
	}); err != nil {
		t.Fatalf("SpawnMember(worker): %v", err)
	}
	if _, err := rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "rem-verifier",
		Role: swarm.RoleVerifier, Transport: swarm.TransportComlink, ComlinkPeer: "verifier-host", Model: "opus-high",
		Brief: "Verify edge-case validation",
	}); err != nil {
		t.Fatalf("SpawnMember(verifier): %v", err)
	}
	rig.waitPeerOnline(t, rig.workerNum, rig.workerBridge)
	rig.waitPeerOnline(t, rig.verNum, rig.verifierBridge)

	if _, err := rig.parentMgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID:            snap.SwarmID,
		CallerConvID:       coordConv,
		Name:               "rework_task",
		Purpose:            "Validate input handling",
		AcceptanceCriteria: "Handles empty input cleanly",
		Outputs:            []string{"output"},
		Witnesses:          []string{"rem-verifier"},
		DissentPolicy:      "block_fast",
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := rig.parentMgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "rework_task",
		Assignee: "rem-worker", Witnesses: []string{"rem-verifier"},
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}

	var accepted *swarm.TaskRecord
	waitUntil(t, 15*time.Second, "rework_task auto-reworks to gen 2 and settles as TaskStatusAccepted", func() bool {
		cur, ok := rig.parentMgr.GetSwarm(snap.SwarmID)
		if !ok || cur.Tasks["rework_task"] == nil {
			return false
		}
		if cur.Tasks["rework_task"].Status == swarm.TaskStatusAccepted {
			accepted = cur.Tasks["rework_task"]
			return true
		}
		return false
	})
	if accepted.Generation != 2 {
		t.Fatalf("expected settled Generation=2, got %d", accepted.Generation)
	}

	dispatches := rig.wireOps(rig.parentNum, rig.workerNum, OpTaskDispatch)
	if len(dispatches) != 2 {
		t.Fatalf("expected 2 OpTaskDispatch frames (gen 1 + gen 2), got %d", len(dispatches))
	}
	if dispatches[0].Generation != 1 || dispatches[0].ReworkNotes != "" {
		t.Fatalf("expected gen-1 dispatch with empty ReworkNotes, got gen=%d notes=%q", dispatches[0].Generation, dispatches[0].ReworkNotes)
	}
	if dispatches[1].Generation != 2 || !strings.Contains(dispatches[1].ReworkNotes, dissentReason) {
		t.Fatalf("expected gen-2 dispatch ReworkNotes to contain %q, got gen=%d notes=%q", dissentReason, dispatches[1].Generation, dispatches[1].ReworkNotes)
	}

	workerSends := workerLS.sendParamsList()
	if len(workerSends) != 2 {
		t.Fatalf("expected 2 worker SendUserCascadeMessage calls, got %d", len(workerSends))
	}
	if strings.Contains(workerSends[0].Prompt, "## Rework Notes") {
		t.Fatalf("did not expect ## Rework Notes in gen-1 worker prompt, got:\n%s", workerSends[0].Prompt)
	}
	gen2Prompt := workerSends[1].Prompt
	if !strings.Contains(gen2Prompt, "## Rework Notes (IMPORTANT — Address All Feedback)") {
		t.Fatalf("expected ## Rework Notes header in gen-2 worker prompt, got:\n%s", gen2Prompt)
	}
	if !strings.Contains(gen2Prompt, dissentReason) {
		t.Fatalf("expected witness dissent reason %q in gen-2 worker prompt, got:\n%s", dissentReason, gen2Prompt)
	}
}

func TestRemoteCodingChildSwarmAutoBootLS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	parentID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	parentPub, err := parentID.Public()
	if err != nil {
		t.Fatal(err)
	}
	parentNum := "parentch" + strings.Repeat("p", 120)
	now := time.Now().UTC()

	signGrant := func(parentSwarm, parentTaskID, childSwarm, delegatePubID string) swarm.DelegationGrant {
		g := swarm.DelegationGrant{
			Version:            1,
			Nonce:              generateRandomHex(16),
			RootSwarmID:        parentSwarm,
			ParentSwarmID:      parentSwarm,
			ParentGoalID:       "goal-" + parentSwarm,
			ParentTaskID:       parentTaskID,
			ParentGeneration:   1,
			ParentAuthority:    parentPub.ID(),
			ParentAuthorityPub: parentPub,
			DelegatePubID:      delegatePubID,
			ChildSwarmID:       childSwarm,
			Depth:              1,
			RemoteMemberQuota:  3,
			PathEnvelope:       []string{"internal/comlinkbridge/"},
			Policy:             swarm.RecursionPolicy{MaxDepth: 3, MaxChildrenPerNode: 5, MaxActiveSwarms: 10, MaxTreeMembers: 20, MaxConcurrentActive: 20},
			IssuedAtUTC:        now.Format(time.RFC3339Nano),
			ExpiresAtUTC:       now.Add(time.Hour).Format(time.RFC3339Nano),
		}
		pre := g
		pre.SignatureHex = ""
		g.SignatureHex = hex.EncodeToString(nex.Sign(parentID, swarm.DelegationGrantDomain, pre))
		return g
	}

	makeHandler := func(t *testing.T, ls lsclient.API, selfSuffix string) (*swarm.Manager, *FederationBridge, *InboundDaemonHandler, string) {
		t.Helper()
		dir := t.TempDir()
		selfNum := "child" + selfSuffix + strings.Repeat("c", 128-len("child"+selfSuffix))
		mgr, err := swarm.NewManager(newDaemonTestMockLS("child-"+selfSuffix), dir, dir, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { mgr.Close() })

		fed := NewFederationBridgeWithOptions(nil, mgr, FederationOptions{
			DataDir:           dir,
			SelfNumber:        selfNum,
			AllowedParentsRaw: fmt.Sprintf("%s=%s", parentNum, parentPub.ID()),
		})
		handler, err := NewInboundDaemonHandler(mgr, fed, InboundDaemonOptions{
			DataDir:                dir,
			LS:                     ls,
			PermissionPolicy:       schema.PermissionPolicyYOLO,
			CompletionPollInterval: -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { handler.Close() })
		return mgr, fed, handler, dir
	}

	meta := InboundMessageContext{
		PeerNumber:   parentNum,
		PeerPubID:    parentPub.ID(),
		ProtoVersion: ComlinkProtoV2,
		MsgID:        newMsgID(),
	}

	t.Run("LS_non_nil_autoboot_StartCascade_and_SendUserCascadeMessage", func(t *testing.T) {
		childLS := newRemoteCodingMockLS("child-autoboot", nil)
		mgr, fed, handler, dir := makeHandler(t, childLS, "boot1")

		const parentSwarm = "swm-parent-autoboot"
		const childSwarm = "swm-child-autoboot-1"
		grant := signGrant(parentSwarm, "parent_task_boot", childSwarm, fed.DaemonPublic().ID())
		payloadRaw, err := json.Marshal(RemoteChildDispatchPayload{
			Grant:            &grant,
			GrantChain:       []swarm.DelegationGrant{grant},
			RootAuthorityPub: &parentPub,
			Title:            "AutoBoot Child Swarm",
			GoalPurpose:      "Execute remote child tasks autonomously",
			Constraints:      "Stay inside internal/comlinkbridge/",
			WorkspaceURIs:    []string{"file://" + dir},
			AutoSettle:       true,
		})
		if err != nil {
			t.Fatal(err)
		}
		seedRaw, err := json.Marshal([]swarm.BlackboardEntry{{
			ID:     parentSwarm + ":contract-1",
			Author: "coord@" + parentSwarm,
			Kind:   swarm.BlackboardKindContract,
			Domain: "comlink",
			Title:  "Parent API Contract",
			Body:   "Use action=\"finish\" on child completion",
		}})
		if err != nil {
			t.Fatal(err)
		}

		if err := handler.HandleChildSwarmDispatch(ctx, meta, parentSwarm, "parent_task_boot", childSwarm, payloadRaw, seedRaw, nil); err != nil {
			t.Fatalf("HandleChildSwarmDispatch(LS != nil): %v", err)
		}

		if got := childLS.startCount(); got != 1 {
			t.Fatalf("expected 1 StartCascade call on LS != nil autoboot, got %d", got)
		}
		var bootedCID string
		select {
		case bootedCID = <-childLS.startedCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for startedCh")
		}
		select {
		case sentCID := <-childLS.sentCh:
			if sentCID != bootedCID {
				t.Fatalf("SendUserCascadeMessage cascade=%s != StartCascade=%s", sentCID, bootedCID)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for async SendUserCascadeMessage")
		}

		snap, ok := mgr.GetSwarm(childSwarm)
		if !ok {
			t.Fatalf("expected child swarm %q initialized", childSwarm)
		}
		if snap.CoordinatorConvID != bootedCID || strings.HasPrefix(snap.CoordinatorConvID, "comlink-child:") {
			t.Fatalf("expected real booted CoordinatorConvID=%q, got %q", bootedCID, snap.CoordinatorConvID)
		}
		rec, ok := handler.getChildRecord(childSwarm)
		if !ok || rec.CoordinatorConvID != bootedCID {
			t.Fatalf("expected RemoteChildRecord CoordinatorConvID=%q, got ok=%v rec=%+v", bootedCID, ok, rec)
		}

		sends := childLS.sendParamsList()
		if len(sends) != 1 {
			t.Fatalf("expected 1 SendUserCascadeMessage call, got %d", len(sends))
		}
		prompt := sends[0].Prompt
		for _, want := range []string{
			childSwarm,
			parentSwarm,
			"Execute remote child tasks autonomously",
			"Stay inside internal/comlinkbridge/",
			"internal/comlinkbridge/",
			"Parent API Contract",
			`action="finish"`,
		} {
			if !strings.Contains(prompt, want) {
				t.Fatalf("auto-boot child coordinator prompt missing %q:\n%s", want, prompt)
			}
		}
	})

	t.Run("LS_nil_keeps_synthetic_comlink_child_convID", func(t *testing.T) {
		mgr, fed, handler, dir := makeHandler(t, nil, "nil01")

		const parentSwarm = "swm-parent-nil-ls"
		const childSwarm = "swm-child-nil-ls-1"
		grant := signGrant(parentSwarm, "parent_task_nil", childSwarm, fed.DaemonPublic().ID())
		payloadRaw, err := json.Marshal(RemoteChildDispatchPayload{
			Grant:            &grant,
			GrantChain:       []swarm.DelegationGrant{grant},
			RootAuthorityPub: &parentPub,
			Title:            "Synthetic Child Swarm",
			GoalPurpose:      "Verify synthetic convID when LS == nil",
			WorkspaceURIs:    []string{"file://" + dir},
		})
		if err != nil {
			t.Fatal(err)
		}

		if err := handler.HandleChildSwarmDispatch(ctx, meta, parentSwarm, "parent_task_nil", childSwarm, payloadRaw, nil, nil); err != nil {
			t.Fatalf("HandleChildSwarmDispatch(LS == nil): %v", err)
		}

		wantSynthetic := "comlink-child:" + childSwarm + ":coordinator"
		snap, ok := mgr.GetSwarm(childSwarm)
		if !ok || snap.CoordinatorConvID != wantSynthetic {
			t.Fatalf("expected synthetic CoordinatorConvID=%q, got ok=%v convID=%q", wantSynthetic, ok, snap.CoordinatorConvID)
		}
		rec, ok := handler.getChildRecord(childSwarm)
		if !ok || rec.CoordinatorConvID != wantSynthetic {
			t.Fatalf("expected RemoteChildRecord synthetic convID=%q, got ok=%v rec=%+v", wantSynthetic, ok, rec)
		}
	})

	t.Run("LS_non_nil_with_explicit_CoordinatorConvID_skips_autoboot", func(t *testing.T) {
		childLS := newRemoteCodingMockLS("child-explicit", nil)
		mgr, fed, handler, dir := makeHandler(t, childLS, "exp01")

		const parentSwarm = "swm-parent-explicit"
		const childSwarm = "swm-child-explicit-1"
		const explicitConv = "conv-explicit-coordinator"
		grant := signGrant(parentSwarm, "parent_task_exp", childSwarm, fed.DaemonPublic().ID())
		payloadRaw, err := json.Marshal(RemoteChildDispatchPayload{
			Grant:             &grant,
			GrantChain:        []swarm.DelegationGrant{grant},
			RootAuthorityPub:  &parentPub,
			Title:             "Explicit Conv Child",
			GoalPurpose:       "Preserve explicit coordinator conversation ID",
			CoordinatorConvID: explicitConv,
			WorkspaceURIs:     []string{"file://" + dir},
		})
		if err != nil {
			t.Fatal(err)
		}

		if err := handler.HandleChildSwarmDispatch(ctx, meta, parentSwarm, "parent_task_exp", childSwarm, payloadRaw, nil, nil); err != nil {
			t.Fatalf("HandleChildSwarmDispatch(explicit conv): %v", err)
		}
		if got := childLS.startCount(); got != 0 {
			t.Fatalf("expected 0 StartCascade calls when CoordinatorConvID explicit, got %d", got)
		}
		if got := len(childLS.sendParamsList()); got != 0 {
			t.Fatalf("expected 0 SendUserCascadeMessage calls when CoordinatorConvID explicit, got %d", got)
		}
		snap, ok := mgr.GetSwarm(childSwarm)
		if !ok || snap.CoordinatorConvID != explicitConv {
			t.Fatalf("expected explicit CoordinatorConvID=%q, got ok=%v convID=%q", explicitConv, ok, snap.CoordinatorConvID)
		}
	})
}
