package comlinkbridge

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func initTestGitRepo(t *testing.T, dir, marker string) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, string(out))
		}
	}
	runGit("init", "-b", "main")
	runGit("config", "user.name", "Tester")
	runGit("config", "user.email", "tester@example.com")
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte(marker+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "README.md")
	runGit("commit", "-m", "init "+marker)
	_, fp := resolveLocalGitRepoDir(context.Background(), dir)
	if fp == "" {
		t.Fatalf("empty repo fingerprint for %s", dir)
	}
	return fp
}

func TestHostMetricsCollector_NestedContainerDirsAndCollectFast(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary required")
	}
	root := t.TempDir()
	fpTop := initTestGitRepo(t, filepath.Join(root, "repo-top"), "top")
	fpA := initTestGitRepo(t, filepath.Join(root, "suite", "repo-a"), "a")
	fpB := initTestGitRepo(t, filepath.Join(root, "suite", "repo-b"), "b")
	// Hidden and skipped container directories must not be descended.
	_ = initTestGitRepo(t, filepath.Join(root, ".hidden", "repo-h"), "h")
	_ = initTestGitRepo(t, filepath.Join(root, "node_modules", "repo-n"), "n")

	want := []string{fpTop, fpA, fpB}
	slices.Sort(want)

	collector := NewHostMetricsCollector(HostMetricsOptions{
		DiskPath:        root,
		RepoSearchRoots: []string{root},
		StatfsFn:        func(string) (uint64, error) { return 20 << 30, nil },
		GoEnvFn:         func(context.Context) (string, string, string) { return "", "", "" },
	})

	// Cold CollectFast must not claim WarmReposComplete before the repo scan runs.
	fast := collector.CollectFast(nil)
	if fast.WarmReposComplete {
		t.Fatalf("expected cold CollectFast WarmReposComplete=false, got true")
	}

	snap := collector.Collect(context.Background())
	if !slices.Equal(snap.WarmRepoFingerprints, want) {
		t.Fatalf("WarmRepoFingerprints = %v, want %v", snap.WarmRepoFingerprints, want)
	}
	if !snap.WarmReposComplete {
		t.Fatalf("expected WarmReposComplete=true after full scan, got false")
	}

	// Exact boundary: 3 repos with maxCount=3 is complete; maxCount=2 is truncated.
	fps3, complete3 := collectWarmRepoFingerprints(context.Background(), "", nil, []string{root}, 3)
	if len(fps3) != 3 || !complete3 {
		t.Fatalf("maxCount=3: got len=%d complete=%v, want 3/true", len(fps3), complete3)
	}
	fps2, complete2 := collectWarmRepoFingerprints(context.Background(), "", nil, []string{root}, 2)
	if len(fps2) != 2 || complete2 {
		t.Fatalf("maxCount=2: got len=%d complete=%v, want 2/false", len(fps2), complete2)
	}
}

func TestScoreHost_RequiredRepoFPs(t *testing.T) {
	now := time.Date(2026, 12, 30, 16, 40, 0, 0, time.UTC)
	mkPeer := func(id string, fps []string, complete bool, idle int) HostCandidate {
		return HostCandidate{
			PeerID:        id,
			Online:        true,
			ProtoVersion:  ComlinkProtoV2,
			HelloVerified: true,
			Allowed:       true,
			Capacity: HostCapacity{
				HostLabel:            id,
				MaxLocalWorkers:      16,
				FreeSlots:            16,
				CPUCores:             16,
				CPUIdlePct:           idle,
				MemTotalBytes:        32 << 30,
				MemAvailBytes:        24 << 30,
				DiskFreeBytes:        100 << 30,
				WarmRepoFingerprints: fps,
				WarmReposComplete:    complete,
				UpdatedAt:            now,
			},
		}
	}
	local := HostCandidate{
		PeerID:  "local",
		IsLocal: true,
		Online:  true,
		Capacity: HostCapacity{
			HostLabel:         "local",
			MaxLocalWorkers:   8,
			FreeSlots:         8,
			CPUCores:          8,
			CPUIdlePct:        50,
			MemTotalBytes:     32 << 30,
			MemAvailBytes:     24 << 30,
			DiskFreeBytes:     100 << 30,
			WarmReposComplete: true, // local host always remains eligible
			UpdatedAt:         now,
		},
	}

	peerPartial := mkPeer("peer-partial", []string{"fp-a"}, true, 99)
	peerEmpty := mkPeer("peer-empty", nil, true, 99)
	peerLegacy := mkPeer("peer-legacy", []string{"fp-a"}, false, 99)
	peerFull := mkPeer("peer-full", []string{"fp-a", "fp-b", "fp-c"}, true, 99)

	profile := TaskProfile{
		PlacementPolicy: PlacementPolicyPreferMesh,
		RequiredRepoFPs: []string{"fp-a", "fp-b"},
		Now:             now,
	}
	res := ScoreHost(local, []HostCandidate{peerPartial, peerEmpty, peerLegacy, peerFull}, profile)

	if res.Winner.PeerID != "peer-full" {
		t.Fatalf("winner = %q, want peer-full (ranked=%+v rejected=%+v)", res.Winner.PeerID, res.Ranked, res.Rejected)
	}
	rejByPeer := make(map[string]string, len(res.Rejected))
	for _, r := range res.Rejected {
		rejByPeer[r.PeerID] = r.Reason
	}
	if rejByPeer["peer-partial"] != "missing_required_repo" {
		t.Fatalf("peer-partial reject = %q, want missing_required_repo", rejByPeer["peer-partial"])
	}
	if rejByPeer["peer-empty"] != "missing_required_repo" {
		t.Fatalf("peer-empty reject = %q, want missing_required_repo", rejByPeer["peer-empty"])
	}
	if _, wasRej := rejByPeer["peer-legacy"]; wasRej {
		t.Fatalf("legacy/incomplete peer should not be rejected, got %q", rejByPeer["peer-legacy"])
	}
	// Verify peer-full outscores peer-legacy by the +150 warm_repo_match bonus when idle is equal.
	scores := make(map[string]int64, len(res.Ranked))
	for _, r := range res.Ranked {
		scores[r.PeerID] = r.Score
	}
	if diff := scores["peer-full"] - scores["peer-legacy"]; diff != 150 {
		t.Fatalf("score diff peer-full - peer-legacy = %d, want 150", diff)
	}

	// Verify local fallback when all complete remote peers miss a required repo.
	resLocal := ScoreHost(local, []HostCandidate{peerPartial, peerEmpty}, profile)
	if !resLocal.Winner.IsLocal {
		t.Fatalf("expected local fallback, got %+v", resLocal.Winner)
	}

	// Verify mesh_only fails closed when all complete remote peers miss a required repo.
	meshProfile := profile
	meshProfile.PlacementPolicy = PlacementPolicyMeshOnly
	resMesh := ScoreHost(local, []HostCandidate{peerPartial, peerEmpty}, meshProfile)
	if resMesh.FailClosedError == "" {
		t.Fatalf("expected mesh_only fail-closed error, got winner=%+v", resMesh.Winner)
	}
}

type warmRepoTestSwarms struct {
	mockFedSwarms
	snap *swarm.SwarmSnapshot
}

func (s *warmRepoTestSwarms) GetSwarm(swarmID string) (*swarm.SwarmSnapshot, bool) {
	if s.snap == nil || s.snap.SwarmID != swarmID {
		return nil, false
	}
	return s.snap, true
}

func TestSelectHostForTaskProfile_ResolvesOwnedAndReadPaths(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary required")
	}
	ws := t.TempDir()
	fpDocs := initTestGitRepo(t, filepath.Join(ws, "docs"), "docs")
	fpSrc := initTestGitRepo(t, filepath.Join(ws, "source"), "source")

	swarms := &warmRepoTestSwarms{
		snap: &swarm.SwarmSnapshot{
			SwarmID:       "swm-multi-repo",
			WorkspaceURIs: []string{ws},
			Tasks: map[string]*swarm.TaskRecord{
				"site_source": {
					Name:       "site_source",
					Status:     swarm.TaskStatusActive,
					OwnedPaths: []string{"docs/sites/source/**"},
					ReadPaths:  []string{"source/site/**"},
				},
			},
		},
	}
	now := time.Date(2026, 12, 30, 16, 45, 0, 0, time.UTC)
	selfNum := syntheticPeerNumber(401)
	peerDocsOnly := syntheticPeerNumber(402)
	peerBoth := syntheticPeerNumber(403)
	fed := newTestFedBridge(t, nil, swarms, FederationOptions{
		SelfNumber:        selfNum,
		AllowedWorkersRaw: peerDocsOnly + "," + peerBoth,
		HostLabel:         "local",
	})
	baseCap := func(label string, fps []string, idle int) HostCapacity {
		return HostCapacity{
			HostLabel:            label,
			RoleHint:             "worker",
			MaxLocalWorkers:      16,
			FreeSlots:            16,
			CPUCores:             16,
			CPUIdlePct:           idle,
			MemTotalBytes:        32 << 30,
			MemAvailBytes:        24 << 30,
			DiskFreeBytes:        100 << 30,
			WarmRepoFingerprints: fps,
			WarmReposComplete:    true,
			BucketQuotaPct:       map[string]int{"gem-flash": 90},
			FamilyQuotaPct:       map[string]int{"google": 90},
			UpdatedAt:            now,
		}
	}
	seedAutoRoutingCircuit(fed, peerDocsOnly, syntheticPeerNumber(502), baseCap("docs-only", []string{fpDocs}, 99))
	seedAutoRoutingCircuit(fed, peerBoth, syntheticPeerNumber(503), baseCap("both", []string{fpDocs, fpSrc}, 80))

	// By TaskName:
	sel := fed.SelectHostForTaskProfile(swarm.RemoteHostProfileRequest{
		SwarmID:         "swm-multi-repo",
		TaskName:        "site_source",
		PlacementPolicy: PlacementPolicyPreferMesh,
		ModelFamily:     "google",
		ModelBucket:     "gem-flash",
		Now:             now,
	})
	if sel.Local || sel.Peer != peerBoth {
		t.Fatalf("SelectHostForTaskProfile(TaskName) = %+v, want peerBoth (%s)", sel, peerBoth)
	}

	// By TaskPrefix:
	selPfx := fed.SelectHostForTaskProfile(swarm.RemoteHostProfileRequest{
		SwarmID:         "swm-multi-repo",
		TaskPrefix:      "site_",
		PlacementPolicy: PlacementPolicyPreferMesh,
		ModelFamily:     "google",
		ModelBucket:     "gem-flash",
		Now:             now,
	})
	if selPfx.Local || selPfx.Peer != peerBoth {
		t.Fatalf("SelectHostForTaskProfile(TaskPrefix) = %+v, want peerBoth (%s)", selPfx, peerBoth)
	}

	// SelectBestRemotePeer with explicit RequiredRepoFPs:
	got, ok := fed.SelectBestRemotePeer(PeerSelectionRequest{
		RequiredRepoFPs: []string{fpDocs, fpSrc},
		TargetFamily:    "google",
		TargetBucket:    "gem-flash",
		Now:             now,
	})
	if !ok || got != peerBoth {
		t.Fatalf("SelectBestRemotePeer = (%q, %v), want (%q, true)", got, ok, peerBoth)
	}
}
