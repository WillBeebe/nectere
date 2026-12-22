package comlinkbridge

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/nodesched"
)

func nodeTestCandidates(now time.Time) (HostCandidate, HostCandidate, HostCandidate) {
	localCap := HostCapacity{
		MaxLocalWorkers: 16, FreeSlots: 16, CPUCores: 8, CPUIdlePct: 95, MemTotalBytes: 32 << 30, MemAvailBytes: 25 << 30, DiskFreeBytes: 100 << 30,
		HostLabel: "coord", UpdatedAt: now,
	}
	bigCap := HostCapacity{
		MaxLocalWorkers: 32, FreeSlots: 32, CPUCores: 64, CPUIdlePct: 95, MemTotalBytes: 128 << 30, MemAvailBytes: 96 << 30, DiskFreeBytes: 500 << 30,
		RoleHint: "worker", SupportsGitRefRemote: true, HostLabel: "alice-workstation", AcceptsSelf: true, RTTMs: 10, UpdatedAt: now,
		Labels: map[string]string{"owner": "alice", "nectere.io/size": "small"}, // reserved self label must be ignored
	}
	smallCap := HostCapacity{
		MaxLocalWorkers: 4, FreeSlots: 4, CPUCores: 4, CPUIdlePct: 95, MemTotalBytes: 16 << 30, MemAvailBytes: 12 << 30, DiskFreeBytes: 50 << 30,
		RoleHint: "worker", HostLabel: "sandbox", AcceptsSelf: true, RTTMs: 300, UpdatedAt: now,
		Labels: map[string]string{"env": "sandbox"},
		Taints: []NodeTaint{{Key: "ephemeral", Value: "true", Effect: TaintEffectPreferNoSchedule}},
	}
	local := HostCandidate{PeerID: "local", IsLocal: true, Capacity: localCap, Online: true}
	big := HostCandidate{PeerID: syntheticPeerNumber(201), Capacity: bigCap, Online: true, ProtoVersion: ComlinkProtoV2, HelloVerified: true, Allowed: true, AcceptsSelfKnown: true}
	small := HostCandidate{PeerID: syntheticPeerNumber(202), Capacity: smallCap, Online: true, ProtoVersion: ComlinkProtoV2, HelloVerified: true, Allowed: true, AcceptsSelfKnown: true}
	return local, big, small
}

func clearNodeEnv(t *testing.T) {
	t.Helper()
	t.Setenv(EnvNodeLabels, "")
	t.Setenv(EnvNodeTaints, "")
	t.Setenv(EnvNodeLabelsFile, "")
}

func rejectReason(res ScoreHostResult, peer string) string {
	for _, r := range res.Rejected {
		if r.PeerID == peer {
			return r.Reason
		}
	}
	return ""
}

func TestSystemNodeLabelsAndPrecedence(t *testing.T) {
	clearNodeEnv(t)
	now := time.Now().UTC()
	_, big, _ := nodeTestCandidates(now)
	labels, taints := EffectiveNode(big.PeerID, &big.Capacity, false, now)
	want := map[string]string{
		"nectere.io/host":      "alice-workstation",
		"nectere.io/role":      "worker",
		"nectere.io/locality":  "remote",
		"nectere.io/size":      "large",
		"nectere.io/cpu-cores": "64",
		"nectere.io/mem-gib":   "128",
		"nectere.io/git-ref":   "true",
		"owner":                "alice",
	}
	for k, v := range want {
		if labels[k] != v {
			t.Errorf("label %s=%q want %q (all=%v)", k, labels[k], v, labels)
		}
	}
	if len(taints) != 0 {
		t.Errorf("unexpected taints %v", taints)
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "nodes.json")
	body := `{"version":"nectere/node-labels/v1","nodes":{"alice-workstation":{"labels":{"owner":"bob","team":"platform"},"taints":["dedicated=alice:NoSchedule"]}}}`
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(EnvNodeLabelsFile, path)
	labels, taints = EffectiveNode(big.PeerID, &big.Capacity, false, now.Add(10*time.Second))
	if labels["owner"] != "bob" || labels["team"] != "platform" {
		t.Errorf("operator labels must override self labels: %v", labels)
	}
	if labels["nectere.io/size"] != "large" {
		t.Errorf("system labels must win: %v", labels)
	}
	if len(taints) != 1 || taints[0].Key != "dedicated" || taints[0].Effect != TaintEffectNoSchedule {
		t.Errorf("operator taints = %v", taints)
	}
}

func TestScoreHostNodePlacement(t *testing.T) {
	clearNodeEnv(t)
	now := time.Now().UTC()
	local, big, small := nodeTestCandidates(now)
	peers := []HostCandidate{big, small}
	base := TaskProfile{TaskKind: TaskKindLLMWorker, PlacementPolicy: PlacementPolicyPreferMesh, Now: now, SpreadBatch: true}

	t.Run("SelectorFiltersHosts", func(t *testing.T) {
		p := base
		p.NodeSelector = "env=sandbox"
		p.Tolerations = "ephemeral"
		res := ScoreHost(local, peers, p)
		if res.Winner == nil || res.Winner.PeerID != small.PeerID {
			t.Fatalf("winner = %+v", res.Winner)
		}
		if rejectReason(res, big.PeerID) != "node_selector_mismatch" {
			t.Fatalf("big reject = %q (%+v)", rejectReason(res, big.PeerID), res.Rejected)
		}
	})

	t.Run("SystemLabelSelector", func(t *testing.T) {
		p := base
		p.NodeSelector = "nectere.io/git-ref=true,nectere.io/size in (medium,large)"
		res := ScoreHost(local, peers, p)
		if res.Winner == nil || res.Winner.PeerID != big.PeerID || len(res.Ranked) != 1 {
			t.Fatalf("res = %+v", res)
		}
	})

	t.Run("PreferNoSchedulePenaltyAndToleration", func(t *testing.T) {
		score := func(r ScoreHostResult, id string) (int64, bool) {
			i := slices.IndexFunc(r.Ranked, func(s ScoredHostCandidate) bool { return s.PeerID == id })
			if i < 0 {
				return 0, false
			}
			return r.Ranked[i].Score, true
		}
		untol := ScoreHost(local, []HostCandidate{small}, base)
		p := base
		p.Tolerations = "ephemeral=true:PreferNoSchedule"
		tol := ScoreHost(local, []HostCandidate{small}, p)
		a, okA := score(untol, small.PeerID)
		b, okB := score(tol, small.PeerID)
		if !okA || !okB || b-a != ScoreNodePreferNoSchedulePenalty {
			t.Fatalf("penalty mismatch untolerated=%d tolerated=%d", a, b)
		}
	})

	t.Run("NoScheduleTaintRejectsUnlessTolerated", func(t *testing.T) {
		tainted := big
		tainted.Capacity = cloneHostCapacity(big.Capacity)
		tainted.Capacity.Taints = []NodeTaint{{Key: "dedicated", Value: "alice", Effect: TaintEffectNoSchedule}}
		res := ScoreHost(local, []HostCandidate{tainted}, base)
		if rejectReason(res, tainted.PeerID) != "untolerated_taint" {
			t.Fatalf("expected untolerated_taint, got %+v", res.Rejected)
		}
		p := base
		p.Tolerations = "dedicated=alice:NoSchedule"
		res = ScoreHost(local, []HostCandidate{tainted}, p)
		if res.Winner == nil || res.Winner.PeerID != tainted.PeerID {
			t.Fatalf("tolerated winner = %+v", res)
		}
	})

	t.Run("PreferredSelectorBonus", func(t *testing.T) {
		plain := ScoreHost(local, []HostCandidate{big}, base)
		p := base
		p.PreferredNodeSelector = "owner=alice"
		pref := ScoreHost(local, []HostCandidate{big}, p)
		if plain.Winner == nil || pref.Winner == nil || pref.Winner.Score-plain.Winner.Score != ScoreNodePreferredSelectorBonus {
			t.Fatalf("plain=%+v pref=%+v", plain.Winner, pref.Winner)
		}
	})

	t.Run("InvalidPlacementRejectsAll", func(t *testing.T) {
		p := base
		p.NodeSelector = "k in ("
		res := ScoreHost(local, peers, p)
		if res.Winner != nil {
			t.Fatalf("expected no winner: %+v", res.Winner)
		}
		if rejectReason(res, big.PeerID) != "invalid_node_placement" {
			t.Fatalf("rejected = %+v", res.Rejected)
		}
	})

	t.Run("LocalSelfTaintFromEnv", func(t *testing.T) {
		t.Setenv(EnvNodeTaints, "coordinator-only:NoSchedule")
		p := base
		p.PlacementPolicy = PlacementPolicyAutoResource
		res := ScoreHost(local, nil, p)
		if res.Winner != nil || rejectReason(res, "local") != "untolerated_taint" {
			t.Fatalf("expected local rejected by env taint: %+v", res)
		}
	})

	t.Run("OversizedSelfMetadataDropped", func(t *testing.T) {
		c := big
		c.Capacity = cloneHostCapacity(big.Capacity)
		c.Capacity.Labels = make(map[string]string, nodesched.MaxNodeLabels+1)
		for i := 0; i <= nodesched.MaxNodeLabels; i++ {
			c.Capacity.Labels["k"+string(rune('a'+i/26))+string(rune('a'+i%26))] = "v"
		}
		c.Capacity.Taints = make([]NodeTaint, nodesched.MaxNodeTaints+1)
		for i := range c.Capacity.Taints {
			c.Capacity.Taints[i] = NodeTaint{Key: "t" + string(rune('a'+i)), Effect: TaintEffectNoSchedule}
		}
		labels, taints := EffectiveNode(c.PeerID, &c.Capacity, false, now)
		if _, ok := labels["kaa"]; ok {
			t.Fatalf("expected oversized self labels to be dropped: %v", labels)
		}
		if len(taints) != 0 {
			t.Fatalf("expected oversized self taints to be dropped: %v", taints)
		}
		if labels["nectere.io/size"] != "large" {
			t.Fatalf("system labels should remain: %v", labels)
		}
	})
}

func TestNodeLabelsFailClosedAndCacheInvalidation(t *testing.T) {
	clearNodeEnv(t)
	t.Cleanup(InvalidateNodeLabelsCache)

	now := time.Now().UTC()
	local, big, _ := nodeTestCandidates(now)
	base := TaskProfile{TaskKind: TaskKindLLMWorker, PlacementPolicy: PlacementPolicyPreferMesh, Now: now}

	t.Run("InvalidSelfEnvEmitsFailClosedTaintsAndRejects", func(t *testing.T) {
		clearNodeEnv(t)
		t.Setenv(EnvNodeLabels, "bad key=val")
		t.Setenv(EnvNodeTaints, "bad-taint:InvalidEffect")

		labels, taints := localNodeSelfConfig()
		if labels != nil {
			t.Fatalf("expected nil labels on invalid %s, got %v", EnvNodeLabels, labels)
		}
		if len(taints) != 2 || taints[0].Effect != TaintEffectNoSchedule || taints[1].Effect != TaintEffectNoSchedule {
			t.Fatalf("expected 2 fail-closed NoSchedule taints, got %+v", taints)
		}
		res := ScoreHost(local, nil, base)
		if res.Winner != nil || rejectReason(res, "local") != "invalid_node_config" {
			t.Fatalf("expected invalid_node_config rejection, got %+v", res)
		}
	})

	t.Run("InvalidOperatorFileRejectsEmptyPlacementFailClosed", func(t *testing.T) {
		clearNodeEnv(t)
		InvalidateNodeLabelsCache()
		badPath := filepath.Join(t.TempDir(), "corrupt_labels.json")
		if err := os.WriteFile(badPath, []byte(`{"version":"wrong"`), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv(EnvNodeLabelsFile, badPath)

		res := ScoreHost(local, []HostCandidate{big}, base)
		if res.Winner != nil || rejectReason(res, big.PeerID) != "invalid_node_config" {
			t.Fatalf("expected invalid_node_config on corrupt %s, got %+v", EnvNodeLabelsFile, res)
		}
	})

	t.Run("InvalidateNodeLabelsCacheForcesImmediateReloadWithinTTL", func(t *testing.T) {
		clearNodeEnv(t)
		InvalidateNodeLabelsCache()
		path := filepath.Join(t.TempDir(), "node_labels.json")
		v1 := `{"version":"nectere/node-labels/v1","nodes":{"alice-workstation":{"labels":{"tier":"alpha"}}}}`
		v2 := `{"version":"nectere/node-labels/v1","nodes":{"alice-workstation":{"labels":{"tier":"beta"}}}}`
		if err := os.WriteFile(path, []byte(v1), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv(EnvNodeLabelsFile, path)

		labels, _ := EffectiveNode(big.PeerID, &big.Capacity, false, now)
		if labels["tier"] != "alpha" {
			t.Fatalf("initial tier = %q, want alpha", labels["tier"])
		}

		if err := os.WriteFile(path, []byte(v2), 0o600); err != nil {
			t.Fatal(err)
		}
		// Within 5s TTL without invalidation, cache stays at v1.
		labelsCached, _ := EffectiveNode(big.PeerID, &big.Capacity, false, now.Add(100*time.Millisecond))
		if labelsCached["tier"] != "alpha" {
			t.Fatalf("expected cached alpha before SIGHUP invalidation, got %q", labelsCached["tier"])
		}

		InvalidateNodeLabelsCache()
		labelsReloaded, _ := EffectiveNode(big.PeerID, &big.Capacity, false, now.Add(100*time.Millisecond))
		if labelsReloaded["tier"] != "beta" {
			t.Fatalf("after InvalidateNodeLabelsCache tier = %q, want beta", labelsReloaded["tier"])
		}
	})
}
