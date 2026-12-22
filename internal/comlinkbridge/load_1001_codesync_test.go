package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestGitRefRemoteCooldown_BackoffAndHealth(t *testing.T) {
	resetGitRefRemoteCooldownForTest()
	defer resetGitRefRemoteCooldownForTest()

	now := time.Date(2026, 12, 15, 15, 0, 0, 0, time.UTC)
	url := "https://internal-staging.example.invalid/mesh"
	scope := "/repo-a/.git\x00mesh\x00" + url

	if !isGitRefRemoteHealthyAt(scope, "mesh", now) || !isGitRefRemoteHealthyAt("", "mesh", now) {
		t.Fatal("expected remote healthy initially")
	}
	entered, d1 := recordGitRefRemoteFailure(scope, "mesh", url, now)
	if !entered || d1 != defaultGitRefFailureCooldown {
		t.Fatalf("first failure = (%v, %v), want (true, %v)", entered, d1, defaultGitRefFailureCooldown)
	}
	if entered2, _ := recordGitRefRemoteFailure(scope, "mesh", url, now.Add(time.Second)); entered2 {
		t.Fatal("second failure inside cooldown should not re-enter")
	}
	if isGitRefRemoteHealthyAt(scope, "mesh", now.Add(time.Minute)) {
		t.Fatal("expected remote unhealthy inside cooldown")
	}
	if isGitRefRemoteHealthyAt("", "mesh", now.Add(time.Minute)) {
		t.Fatal("expected aggregate health unhealthy for non-local remote URL inside cooldown")
	}
	// After cooldown expires, scoped probe becomes eligible before aggregate advertisement grace ends.
	t2 := now.Add(d1 + time.Second)
	if !isGitRefRemoteHealthyAt(scope, "mesh", t2) {
		t.Fatal("expected scoped remote healthy after cooldown expiry")
	}
	if isGitRefRemoteHealthyAt("", "mesh", t2) {
		t.Fatal("expected aggregate health to hold during advertise grace")
	}
	if !isGitRefRemoteHealthyAt("", "mesh", t2.Add(gitRefAdvertiseGrace)) {
		t.Fatal("expected aggregate health healthy after advertise grace")
	}
	entered3, d2 := recordGitRefRemoteFailure(scope, "mesh", url, t2)
	if !entered3 || d2 != 2*defaultGitRefFailureCooldown {
		t.Fatalf("second window = (%v, %v), want (true, %v)", entered3, d2, 2*defaultGitRefFailureCooldown)
	}
	clearGitRefRemoteFailure(scope, "mesh", url)
	if !isGitRefRemoteHealthyAt(scope, "mesh", t2) {
		t.Fatal("expected remote healthy after clear")
	}
	// Local filesystem test remotes must not suppress aggregate non-local health, and separate clones stay isolated.
	localScopeA := "/repo-a/.git\x00staging\x00/tmp/local-test-bare.git"
	localScopeB := "/repo-b/.git\x00staging\x00/tmp/local-test-bare.git"
	recordGitRefRemoteFailure(localScopeA, "staging", "/tmp/local-test-bare.git", now)
	if !isGitRefRemoteHealthyAt("", "staging", now.Add(time.Second)) {
		t.Fatal("local filesystem remote failure should not poison aggregate health")
	}
	if isGitRefRemoteHealthyAt(localScopeA, "staging", now.Add(time.Second)) {
		t.Fatal("exact local scope should still be in cooldown")
	}
	if !isGitRefRemoteHealthyAt(localScopeB, "staging", now.Add(time.Second)) {
		t.Fatal("separate clone scope should not share cooldown")
	}
}

func TestWritableGen1CleanTaskUsesSingleFlightSync(t *testing.T) {
	repo := t.TempDir()
	ctx := context.Background()
	run := func(args ...string) string {
		t.Helper()
		out, err := runHardenedGit(ctx, repo, args...)
		if err != nil {
			t.Fatalf("git %v: %v", args, err)
		}
		return strings.TrimSpace(out)
	}
	run("init")
	run("config", "user.email", "t@example.com")
	run("config", "user.name", "t")
	if err := os.WriteFile(filepath.Join(repo, "a.txt"), []byte("hello\n"), 0644); err != nil {
		t.Fatal(err)
	}
	run("add", "a.txt")
	run("commit", "-m", "init")

	del := &genSeedDelivery{}
	ops := &RemoteOperations{delivery: del}
	task := &swarm.TaskRecord{Name: "s001", Generation: 1, ReadOnly: false}
	_, _, _, _, rel, err := ops.prepareTaskForwardCodeSyncWithRelease(ctx, syntheticPeerNumber(7), "swm-1", "w-1", task, []string{"file://" + repo}, false, true)
	if rel != nil {
		rel(err)
	}
	if err != nil {
		t.Fatalf("prepareTaskForwardCodeSyncWithRelease: %v", err)
	}
	if del.syncCalls != 1 {
		t.Fatalf("syncCalls = %d, want 1 (clean gen-1 writable task should use single-flight)", del.syncCalls)
	}
}

func TestAugmentPeerTipsForCommit_PrependsSyncedAncestor(t *testing.T) {
	repo := t.TempDir()
	ctx := context.Background()
	run := func(args ...string) string {
		t.Helper()
		out, err := runHardenedGit(ctx, repo, args...)
		if err != nil {
			t.Fatalf("git %v: %v", args, err)
		}
		return strings.TrimSpace(out)
	}
	run("init")
	run("config", "user.email", "t@example.com")
	run("config", "user.name", "t")
	if err := os.WriteFile(filepath.Join(repo, "f.txt"), []byte("1\n"), 0644); err != nil {
		t.Fatal(err)
	}
	run("add", "f.txt")
	run("commit", "-m", "c1")
	c1 := run("rev-parse", "HEAD")
	if err := os.WriteFile(filepath.Join(repo, "f.txt"), []byte("2\n"), 0644); err != nil {
		t.Fatal(err)
	}
	run("commit", "-am", "c2")
	c2 := run("rev-parse", "HEAD")
	if err := os.WriteFile(filepath.Join(repo, "f.txt"), []byte("3\n"), 0644); err != nil {
		t.Fatal(err)
	}
	run("commit", "-am", "c3")
	c3 := run("rev-parse", "HEAD")

	fed := &PeerSessions{
		syncedCommits: map[syncedCommitKey]syncedCommitEntry{
			{peerNum: "peer-a", repoFP: "fp-1", commitSHA: c2}: {
				mode:     CodeSyncModeGitBundle,
				baseSHA:  c1,
				syncedAt: time.Now(),
			},
		},
	}
	merged := fed.augmentPeerTipsForCommit(ctx, "peer-a", repo, "fp-1", c3, []string{c1})
	if len(merged) < 2 || merged[0] != c2 || merged[1] != c1 {
		t.Fatalf("merged tips = %v, want [%s %s ...]", merged, c2, c1)
	}
}

type captureWRSwarm struct {
	mu      sync.Mutex
	reports []struct {
		task    string
		outcome nex.WorkOutcome
		summary string
	}
	done chan struct{}
}

func (c *captureWRSwarm) SubmitRemoteWorkReport(_, _, taskName, _, summary, _ string, outcome nex.WorkOutcome, _ *nex.ExecutionAttestation) (*swarm.TaskRecord, error) {
	c.mu.Lock()
	c.reports = append(c.reports, struct {
		task    string
		outcome nex.WorkOutcome
		summary string
	}{taskName, outcome, summary})
	c.mu.Unlock()
	select {
	case c.done <- struct{}{}:
	default:
	}
	return &swarm.TaskRecord{Name: taskName}, nil
}

func (c *captureWRSwarm) SubmitRemoteWitnessReview(string, string, string, bool, string, *nex.ExecutionAttestation) (*swarm.TaskRecord, error) {
	return &swarm.TaskRecord{}, nil
}

func (c *captureWRSwarm) AuthorizeRemoteWorkReportCodeSync(_, _, taskName string, wireGen uint64) (string, uint64, error) {
	return taskName, wireGen, nil
}

func TestHandleWorkReport_CodeSyncFailureSubmitsFailedSafely(t *testing.T) {
	sw := &captureWRSwarm{done: make(chan struct{}, 1)}
	peerNum := syntheticPeerNumber(91)
	fed := newTestFedBridge(t, nil, sw, FederationOptions{
		SelfNumber: syntheticPeerNumber(1),
		Hooks: FederationHooks{
			OnWorkReportCodeSync: func(context.Context, InboundMessageContext, string, string, string, int, *CodeSyncSpec) error {
				return errors.New("git fetch remote ref: expired ticket")
			},
		},
	})
	seedAutoRoutingCircuit(fed, peerNum, "call-cs-fail", HostCapacity{FreeSlots: 4, MaxLocalWorkers: 4, UpdatedAt: time.Now()})
	fed.mu.Lock()
	sk := streamKey{SwarmID: "swm-cs", MemberName: "w-1"}
	fed.circuits[peerNum].streams[sk] = &virtualStream{SwarmID: "swm-cs", MemberName: "w-1", Role: swarm.RoleWorker}
	fed.authorizedStreams[peerNum] = map[streamKey]struct{}{sk: {}}
	fed.mu.Unlock()

	raw, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpWorkReport,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "msg-cs-1",
		SwarmID:      "swm-cs",
		MemberName:   "w-1",
		TaskName:     "s200",
		Generation:   1,
		Outcome:      nex.WorkCompleted,
		Content:      "done",
		CodeSync:     &CodeSyncSpec{Mode: CodeSyncModeGitRef, CommitSHA: strings.Repeat("a", 40), RefName: "refs/nectere/swm-cs/s200/g1/out"},
	})
	if err != nil {
		t.Fatal(err)
	}
	fed.HandleEvent(context.Background(), Event{Type: "say", Call: "call-cs-fail", From: peerNum, Text: string(raw)})
	select {
	case <-sw.done:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for failed_safely submission on code_sync error")
	}
	sw.mu.Lock()
	defer sw.mu.Unlock()
	if len(sw.reports) != 1 || sw.reports[0].outcome != nex.WorkFailedSafely || !strings.Contains(sw.reports[0].summary, "apply reverse work_report code_sync") {
		t.Fatalf("unexpected reports: %+v", sw.reports)
	}
}
