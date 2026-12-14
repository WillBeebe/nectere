package provenance_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/nexumledger"
	"github.com/WillBeebe/nectere/internal/provenance"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/vestigium"
)

func TestRecordAcceptedHandoffsAndExactDependencyIdempotently(t *testing.T) {
	t.Setenv("NECTERE_EVIDENCE_TTL", "1h")
	dir := t.TempDir()
	key := make([]byte, 32)
	ledger, err := nexumledger.OpenRunLedger(dir, "provenance-test", "purpose", "constraints", "policy", key)
	if err != nil {
		t.Fatal(err)
	}
	upAttempt, err := ledger.RegisterAndClaimTask("upstream", "upstream work", "accepted", nil, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	upstream, err := ledger.CompleteAttempt(upAttempt, nex.TaskAccepted, "upstream artifact", "accepted", nil)
	if err != nil {
		t.Fatal(err)
	}
	upInput, err := nexumledger.VerifyUpstreamInput(*upstream, "upstream", "upstream artifact")
	if err != nil {
		t.Fatal(err)
	}
	dep := nexumledger.PinnedDep{Input: "upstream", TaskID: upstream.TaskID, ProtocolID: upstream.ProtocolID, Head: upstream.Head, Slot: upstream.Slot, Digest: upstream.Digest, Outcome: nex.TaskAccepted}
	downAttempt, err := ledger.RegisterAndClaimTask("downstream", "downstream work", "accepted", []nexumledger.PinnedDep{dep}, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	downstream, err := ledger.CompleteAttempt(downAttempt, nex.TaskAccepted, "downstream artifact", "accepted", []nex.NamedArtifact{upInput})
	if err != nil {
		t.Fatal(err)
	}
	runDir := filepath.Join(dir, "provenance-test")
	g, err := vestigium.Load(filepath.Join(runDir, "vestigium.json"))
	if err != nil || g.Len() != 2 {
		t.Fatalf("expected two automatic claims: %v", err)
	}
	for _, node := range []*nexumledger.FinalizedNode{upstream, downstream} {
		hash := nex.Hash(node.Result)
		raw, err := os.ReadFile(filepath.Join(runDir, "reports", hash+".json"))
		if err != nil {
			t.Fatal(err)
		}
		var r struct{ Project, Status string }
		if err := json.Unmarshal(raw, &r); err != nil || r.Project != "nectere/"+hash || r.Status != "ok" {
			t.Fatalf("Legatus projection: %s (%v)", raw, err)
		}
		if strings.Contains(string(raw), "upstream artifact") || strings.Contains(string(raw), "downstream work") {
			t.Fatal("private task content in Legatus report")
		}
	}
	now := time.Now().UTC()
	expired, err := g.StaleAt(now.Add(61 * time.Minute))
	if err != nil || len(expired) != 2 {
		t.Fatalf("configured TTL was not honored: %v (%v)", expired, err)
	}
	graphPath := filepath.Join(t.TempDir(), "provenance.json")
	if err := recordFinalized(t, graphPath, upstream, now); err != nil {
		t.Fatalf("record upstream: %v", err)
	}
	if err := recordFinalized(t, graphPath, downstream, now, 24*time.Hour); err != nil {
		t.Fatalf("record downstream: %v", err)
	}
	before, err := vestigium.Load(graphPath)
	if err != nil {
		t.Fatal(err)
	}
	if before.Len() != 2 {
		t.Fatalf("graph claims = %d, want 2", before.Len())
	}
	child, ok := before.Get(testClaimID(downstream.TaskID))
	if !ok {
		t.Fatal("missing downstream claim")
	}
	if len(child.Dependencies) != 1 || child.Dependencies[0] != testClaimID(upstream.TaskID) {
		t.Fatalf("dependencies = %v", child.Dependencies)
	}
	if err := recordFinalized(t, graphPath, downstream, now, 24*time.Hour); err != nil {
		t.Fatalf("idempotent record: %v", err)
	}
	after, err := vestigium.Load(graphPath)
	if err != nil {
		t.Fatal(err)
	}
	if after.Len() != before.Len() {
		t.Fatalf("idempotent record changed graph size: %d -> %d", before.Len(), after.Len())
	}
	// A later upstream revision invalidates the accepted downstream claim. A
	// replay of its original handoff must never clear that invalidation.
	if err := vestigium.Update(graphPath, func(g *vestigium.Graph) error {
		digest := vestigium.DigestString("revised upstream evidence")
		_, err := g.Revise(vestigium.ClaimRevision{ID: testClaimID(upstream.TaskID), EvidenceSHA256: &digest}, now.Add(time.Minute))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := recordFinalized(t, graphPath, downstream, now.Add(2*time.Minute), 24*time.Hour); err != nil {
		t.Fatalf("idempotent stale replay: %v", err)
	}
	invalidated, err := vestigium.Load(graphPath)
	if err != nil {
		t.Fatal(err)
	}
	child, _ = invalidated.Get(testClaimID(downstream.TaskID))
	if !child.Stale {
		t.Fatal("replayed handoff cleared upstream invalidation")
	}
}

func TestRecordRejectsUnverifiedAndNonAcceptedHandoff(t *testing.T) {
	path := filepath.Join(t.TempDir(), "graph.json")
	zero := nex.TaskHandoff{}
	if err := provenance.Record(path, zero, "bad", "bad", time.Now(), time.Hour); err == nil {
		t.Fatal("accepted invalid handoff")
	}
	if _, err := vestigium.Load(path); err == nil {
		t.Fatal("invalid handoff wrote graph")
	}
}

func recordFinalized(t *testing.T, path string, fin *nexumledger.FinalizedNode, now time.Time, ttl ...time.Duration) error {
	t.Helper()
	var h nex.TaskHandoff
	if err := json.Unmarshal(fin.HandoffJSON, &h); err != nil {
		t.Fatal(err)
	}
	lease := time.Hour
	if len(ttl) > 0 {
		lease = ttl[0]
	}
	return provenance.Record(path, h, fin.TaskID, nex.Hash(fin.Result), now, lease)
}

func testClaimID(taskID string) string { return "task-" + taskID }
