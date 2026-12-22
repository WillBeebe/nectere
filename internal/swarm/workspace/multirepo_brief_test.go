package workspace

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/collaboration"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func initTestGitRepo(t *testing.T, dir, fileName, content string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	runGit("init", "-b", "main")
	runGit("config", "user.name", "Test User")
	runGit("config", "user.email", "test@example.com")
	if err := os.WriteFile(filepath.Join(dir, fileName), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", fileName)
	runGit("commit", "-m", "init")
}

type richTestViews struct {
	swarm map[string]*SwarmView
	bb    map[string][]model.BlackboardEntry
}

func (v richTestViews) Swarm(id string) (*SwarmView, error) {
	if s := v.swarm[id]; s != nil {
		out := *s
		out.State = model.CloneSwarmSnapshot(s.State)
		return &out, nil
	}
	return nil, os.ErrNotExist
}
func (v richTestViews) Swarms() []*SwarmView {
	var out []*SwarmView
	for id := range v.swarm {
		if s, err := v.Swarm(id); err == nil {
			out = append(out, s)
		}
	}
	return out
}
func (richTestViews) MembershipsForConversation(string) []model.ConvMembership { return nil }
func (richTestViews) SwarmIDForConversation(string) (string, bool)             { return "", false }
func (v richTestViews) Blackboard(id string, kinds []string) []model.BlackboardEntry {
	var out []model.BlackboardEntry
	for _, e := range v.bb[id] {
		if len(kinds) == 0 {
			out = append(out, model.CloneBlackboardEntry(e))
			continue
		}
		for _, k := range kinds {
			if e.Kind == k {
				out = append(out, model.CloneBlackboardEntry(e))
				break
			}
		}
	}
	return out
}

type wakeRecorderDelivery struct {
	mu     sync.Mutex
	solos  []WakeIntent
	swarms []WorkspaceEvent
}

func (d *wakeRecorderDelivery) DeliverSwarm(_ string, ev WorkspaceEvent, _ string, _ time.Time) {
	d.mu.Lock()
	d.swarms = append(d.swarms, cloneWorkspaceEvent(ev))
	d.mu.Unlock()
}
func (d *wakeRecorderDelivery) DeliverSolo(w WakeIntent) {
	d.mu.Lock()
	d.solos = append(d.solos, w)
	d.mu.Unlock()
}
func (d *wakeRecorderDelivery) WakeEnabled() bool              { return true }
func (d *wakeRecorderDelivery) WakeLimits() (int, time.Duration) { return 8, time.Minute }
func (d *wakeRecorderDelivery) soloCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.solos)
}

func TestMultiRepoPeersDuringChildDiscovery(t *testing.T) {
	wb := newWorkspaceBus(t.TempDir(), time.Now)
	defer wb.close()
	wb.mu.Lock()
	defer wb.mu.Unlock()
	parent := wb.ensureRoomLocked(t.TempDir())
	child := wb.ensureRoomLocked(filepath.Join(parent.wsKey, "alpha"))
	child.localSwarms["swm-alpha"] = struct{}{}
	commonDir := filepath.Join(child.wsKey, ".git")
	now := time.Now()
	wb.refreshMultiRepoIndicesLocked(parent, repoIdentityInfo{
		isMultiRepo: true,
		subRepos:    []WorkspaceSubRepo{{Name: "alpha", WSKey: child.wsKey, CommonDir: commonDir}},
	}, now)
	check := func() {
		t.Helper()
		snap := wb.snapshotRoomPeersLocked(parent, parent.wsKey, now, false)
		if len(snap.siblingWSKeys) != 1 || len(snap.localSwarmIDs) != 1 ||
			snap.localSwarmIDs[0] != "swm-alpha" || snap.sibMaps[child.wsKey].addPrefix != "alpha" {
			t.Fatalf("unexpected child rooms %v, swarms %v and mappings %v", snap.siblingWSKeys, snap.localSwarmIDs, snap.sibMaps)
		}
	}
	check()
	wb.updateRoomRepoIdentityLocked(child, repoIdentityInfo{commonDir: commonDir}, now)
	check()
	wb.updateRoomRepoIdentityLocked(child, repoIdentityInfo{commonDir: commonDir + "-other"}, now)
	if got := wb.relatedRoomKeysLocked(parent, parent.wsKey); len(got) != 1 {
		t.Fatalf("included a child with a conflicting Git identity: %v", got)
	}
}

func TestMultiRepoStatusBriefAndHooks(t *testing.T) {
	parent := t.TempDir()
	alpha := filepath.Join(parent, "alpha")
	beta := filepath.Join(parent, "beta")
	initTestGitRepo(t, alpha, "a.go", "package alpha\n")
	initTestGitRepo(t, beta, "b.go", "package beta\n")

	if err := os.WriteFile(filepath.Join(alpha, "dirty.go"), []byte("package alpha\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(beta, "sub.go"), []byte("package beta\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	paths := NewPathIndex()
	views := richTestViews{
		swarm: map[string]*SwarmView{
			"swm-alpha": {
				ID: "swm-alpha", Active: true,
				State: &model.SwarmSnapshot{
					SwarmID: "swm-alpha", Title: "Alpha Swarm", Status: model.SwarmStatusActive,
					WorkspaceURIs: []string{alpha},
					Tasks:         map[string]*model.TaskRecord{"t1": {Name: "t1", Status: model.TaskStatusActive, Assignee: "w1", OwnedPaths: []string{"a.go"}, UpdatedAt: now}},
					Members:       map[string]*model.MemberRecord{"w1": {Name: "w1", State: model.MemberStateWorking}},
				},
			},
		},
		bb: map[string][]model.BlackboardEntry{
			"swm-alpha": {
				{ID: "c1", SwarmID: "swm-alpha", Kind: collaboration.BlackboardKindContract, Title: "Alpha v1 API", Status: collaboration.BlackboardStatusOpen, CreatedAt: now},
				{ID: "c1-old", SwarmID: "swm-alpha", Kind: collaboration.BlackboardKindContract, Title: "Superseded API", Status: collaboration.BlackboardStatusOpen, CreatedAt: now.Add(-time.Minute)},
				{ID: "c2", SwarmID: "swm-alpha", Kind: collaboration.BlackboardKindContract, Title: "Alpha v2 API", Status: collaboration.BlackboardStatusConfirmed, SupersedesID: "c1-old", CreatedAt: now},
			},
		},
	}

	c := NewCoordinator(t.TempDir(), func() time.Time { return now }, paths, nil, views, nil, nil, nil, nil)
	defer c.Close()

	c.RegisterSwarmWorkspace("swm-alpha", "Alpha Swarm", "build alpha", []string{alpha})
	if conflict, err := paths.TryAcquire([]string{alpha}, LeaseRequest{SwarmID: "swm-alpha", TaskName: "t1", Assignee: "w1", OwnedPaths: []string{"a.go"}}); err != nil || conflict != nil {
		t.Fatalf("acquire alpha failed: conflict=%+v err=%v", conflict, err)
	}
	if _, err := c.WorkspaceJoin(WorkspaceJoinRequest{WSKey: parent, CallerConvID: "conv-parent", Label: "parent-solo", Paths: []string{"beta/sub.go"}}); err != nil {
		t.Fatal(err)
	}

	// Cross-mount conflict check: parent leasing alpha/a.go must conflict with alpha leasing a.go!
	if conflict, err := paths.TryAcquire([]string{parent}, LeaseRequest{SwarmID: "swm-parent", TaskName: "tp", Assignee: "wp", OwnedPaths: []string{"alpha/a.go"}}); err != nil || conflict == nil || conflict.SwarmID != "swm-alpha" {
		t.Fatalf("expected cross-mount conflict with swm-alpha, got conflict=%+v err=%v", conflict, err)
	}

	st, err := c.WorkspaceStatus(context.Background(), WorkspaceStatusRequest{WSKey: parent, CallerConvID: "conv-parent"})
	if err != nil {
		t.Fatal(err)
	}
	if !st.IsMultiRepo || len(st.SubRepos) != 2 {
		t.Fatalf("expected multi-repo with 2 subrepos, got %+v", st.SubRepos)
	}
	if len(st.DirtyFiles) != 2 {
		t.Fatalf("expected 2 dirty files aggregated across child repos, got %+v", st.DirtyFiles)
	}
	if len(st.Swarms) != 1 || len(st.Swarms[0].Leases) != 1 || st.Swarms[0].Leases[0].Path != "alpha/a.go" {
		t.Fatalf("expected translated sibling lease alpha/a.go, got %+v", st.Swarms)
	}

	brief, err := c.WorkspaceBrief(context.Background(), WorkspaceBriefRequest{WSKey: parent, CallerConvID: "conv-parent"})
	if err != nil {
		t.Fatal(err)
	}
	if !brief.IsMultiRepo || brief.DirtyTotal != 2 || len(brief.ActiveSwarms) != 1 {
		t.Fatalf("unexpected brief: %+v", brief)
	}
	if len(brief.Contracts) != 2 { // c1-old collapsed by c2 SupersedesID
		t.Fatalf("expected 2 collapsed contracts, got %+v", brief.Contracts)
	}
	if formatted := FormatWorkspaceBrief(brief); !strings.Contains(formatted, "Multi-Repo Parent") || !strings.Contains(formatted, "Alpha v2 API") || strings.Contains(formatted, "Superseded API") {
		t.Fatalf("unexpected formatted brief:\n%s", formatted)
	}

	hookOut := c.BuildWorkspaceContextForHook("conv-new-hook", "", []string{parent}, "SessionStart", 1)
	if !strings.Contains(hookOut, "[multi-repo]") || !strings.Contains(hookOut, "Alpha v2 API") || strings.Contains(hookOut, "Superseded API") {
		t.Fatalf("expected compact multi-repo & collapsed contract enrichment in SessionStart hook, got:\n%s", hookOut)
	}
}

func TestCompletedSwarmBriefPersistenceAndPruning(t *testing.T) {
	dataDir := t.TempDir()
	repo := t.TempDir()
	initTestGitRepo(t, repo, "mod.go", "package main\n")
	if err := os.WriteFile(filepath.Join(repo, "mod.go"), []byte("package main\nfunc x() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	views := richTestViews{
		swarm: map[string]*SwarmView{
			"swm-done": {
				ID: "swm-done", Active: true,
				State: &model.SwarmSnapshot{
					SwarmID: "swm-done", Title: "Finished API Work", Status: model.SwarmStatusCompleted,
					WorkspaceURIs: []string{repo}, UpdatedAt: now,
					Tasks: map[string]*model.TaskRecord{"t1": {Name: "t1", Status: model.TaskStatusAccepted, OwnedPaths: []string{"mod.go"}, UpdatedAt: now}},
				},
			},
		},
		bb: map[string][]model.BlackboardEntry{
			"swm-done": {
				{ID: "c-done", SwarmID: "swm-done", Kind: collaboration.BlackboardKindContract, Title: "Keep Mod Signature", Status: collaboration.BlackboardStatusOpen, CreatedAt: now},
			},
		},
	}

	c := NewCoordinator(dataDir, func() time.Time { return now }, NewPathIndex(), nil, views, nil, nil, nil, nil)
	c.RegisterSwarmWorkspace("swm-done", "Finished API Work", "mod", []string{repo})
	c.UnregisterSwarmWorkspace("swm-done")
	c.Close()

	var clockNano atomic.Int64
	clockNano.Store(now.Add(45 * time.Minute).UnixNano())
	c2 := NewCoordinator(dataDir, func() time.Time { return time.Unix(0, clockNano.Load()).UTC() }, NewPathIndex(), nil, richTestViews{}, nil, nil, nil, nil)
	defer c2.Close()

	bb := c2.RecentCompletedBlackboard("swm-other", []string{repo})
	if len(bb) != 1 || bb[0].ID != "c-done" {
		t.Fatalf("expected persisted completed contract across restart, got %+v", bb)
	}
	brief, err := c2.WorkspaceBrief(context.Background(), WorkspaceBriefRequest{WSKey: repo})
	if err != nil {
		t.Fatal(err)
	}
	if len(brief.RecentCompleted) != 1 || brief.RecentCompleted[0].SwarmID != "swm-done" {
		t.Fatalf("expected recent completed swarm in brief, got %+v", brief.RecentCompleted)
	}

	// Commit the dirty file and advance time past grace TTL -> summary should prune cleanly!
	cmd := exec.Command("git", "-C", repo, "commit", "-am", "landed")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git commit: %v\n%s", err, out)
	}
	clockNano.Store(now.Add(2 * time.Hour).UnixNano())
	c2.wsBus.invalidateRoomCachesForTest(repo)
	brief2, err := c2.WorkspaceBrief(context.Background(), WorkspaceBriefRequest{WSKey: repo})
	if err != nil {
		t.Fatal(err)
	}
	if len(brief2.RecentCompleted) != 0 {
		t.Fatalf("expected committed+expired summary to prune, got %+v", brief2.RecentCompleted)
	}
}

func (wb *workspaceBus) invalidateRoomCachesForTest(wsKey string) {
	wb.mu.Lock()
	wb.invalidateLeaseCachesLocked(wsKey)
	delete(wb.repoCache.entries, wsKey)
	wb.mu.Unlock()
}

func TestLeaseRequestSoftWatcherOneShotWakeup(t *testing.T) {
	now := time.Now().UTC()
	del := &wakeRecorderDelivery{}
	c := NewCoordinator(t.TempDir(), func() time.Time { return now }, NewPathIndex(), nil, richTestViews{}, nil, del, nil, nil)
	defer c.Close()

	repo := t.TempDir()
	holder, err := c.WorkspaceJoin(WorkspaceJoinRequest{WSKey: repo, CallerConvID: "conv-holder", Label: "holder", Paths: []string{"pkg/a.go", "pkg/b.go"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.WorkspaceJoin(WorkspaceJoinRequest{WSKey: repo, CallerConvID: "conv-waiter", Label: "waiter"}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.WorkspaceMessage(WorkspaceMessageRequest{
		WSKey:        repo,
		CallerConvID: "conv-waiter",
		To:           holder.SessionID,
		Intent:       "lease_request",
		Paths:        []string{"pkg/a.go"},
		Text:         "Ping me when pkg/a.go is free",
	}); err != nil {
		t.Fatal(err)
	}

	// Releasing unrelated pkg/b.go should NOT wake the watcher!
	if _, err := c.WorkspaceRelease(WorkspaceReleaseRequest{WSKey: repo, CallerConvID: "conv-holder", Paths: []string{"pkg/b.go"}}); err != nil {
		t.Fatal(err)
	}
	initialSolos := del.soloCount() // note: lease_request itself woke conv-holder once (not waiter)

	// Releasing pkg/a.go MUST wake conv-waiter ONCE!
	if _, err := c.WorkspaceRelease(WorkspaceReleaseRequest{WSKey: repo, CallerConvID: "conv-holder", Paths: []string{"pkg/a.go"}}); err != nil {
		t.Fatal(err)
	}
	afterRelease := del.soloCount()
	if afterRelease != initialSolos+1 {
		t.Fatalf("expected exactly 1 watcher wakeup after releasing pkg/a.go (before=%d after=%d)", initialSolos, afterRelease)
	}
	if got := del.solos[len(del.solos)-1]; got.ConvID != "conv-waiter" || got.Reason != "requested workspace lease released" {
		t.Fatalf("unexpected wake intent: %+v", got)
	}

	// Leaving or re-releasing must NOT re-wake the consumed 1-shot watcher.
	if err := c.WorkspaceLeave(WorkspaceLeaveRequest{WSKey: repo, CallerConvID: "conv-holder"}); err != nil {
		t.Fatal(err)
	}
	if del.soloCount() != afterRelease {
		t.Fatalf("expected 1-shot watcher not to re-fire")
	}
}
