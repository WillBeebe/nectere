package provenance_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/provenance"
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
	zero := nex.TaskHandoffV3{}
	if err := provenance.Record(path, zero, "bad", "bad", time.Now(), time.Hour); err == nil {
		t.Fatal("accepted invalid handoff")
	}
	if _, err := vestigium.Load(path); err == nil {
		t.Fatal("invalid handoff wrote graph")
	}
}

func TestRecordAllowsGenerationMonotonicDependencyUpdate(t *testing.T) {
	t.Setenv("NECTERE_EVIDENCE_TTL", "1h")
	dir := t.TempDir()
	key := make([]byte, 32)
	ledger, err := nexumledger.OpenRunLedger(dir, "provenance-mono", "purpose", "constraints", "policy", key)
	if err != nil {
		t.Fatal(err)
	}
	mustFinal := func(name, content string, deps []nexumledger.PinnedDep, inputs []nex.NamedArtifact) (*nexumledger.FinalizedNode, nex.NamedArtifact, nexumledger.PinnedDep) {
		t.Helper()
		att, err := ledger.RegisterAndClaimTask(name, name+" work", "accepted", deps, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		fin, err := ledger.CompleteAttempt(att, nex.TaskAccepted, content, "accepted", inputs)
		if err != nil {
			t.Fatal(err)
		}
		art, err := nexumledger.VerifyUpstreamInput(*fin, name, content)
		if err != nil {
			t.Fatal(err)
		}
		pin := nexumledger.PinnedDep{
			Input: name, TaskID: fin.TaskID, ProtocolID: fin.ProtocolID,
			Head: fin.Head, Slot: fin.Slot, Digest: fin.Digest, Outcome: nex.TaskAccepted,
		}
		return fin, art, pin
	}

	upA, artA, pinA := mustFinal("upA", "artifact-A", nil, nil)
	upB, artB, pinB := mustFinal("upB", "artifact-B", nil, nil)

	graphPath := filepath.Join(t.TempDir(), "provenance.json")
	now := time.Now().UTC()
	if err := recordFinalized(t, graphPath, upA, now, 2*time.Hour); err != nil {
		t.Fatalf("record upA: %v", err)
	}
	if err := recordFinalized(t, graphPath, upB, now, 2*time.Hour); err != nil {
		t.Fatalf("record upB: %v", err)
	}

	// Register target at attempt 0 (generation 1) -> rejected so attempt 1 (generation 2)
	// can claim the same TaskID and finalize as TaskAccepted with {upA, upB}.
	gen1, err := ledger.RegisterAndClaimTask("target", "target work", "accepted", []nexumledger.PinnedDep{pinA, pinB}, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.CompleteAttempt(gen1, nex.TaskRejected, "v1-rejected", "retry", []nex.NamedArtifact{artA, artB}); err != nil {
		t.Fatal(err)
	}
	gen2, err := ledger.RegisterAndClaimTask("target", "target work", "accepted", []nexumledger.PinnedDep{pinA, pinB}, nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	fin2, err := ledger.CompleteAttempt(gen2, nex.TaskAccepted, "v2", "accepted", []nex.NamedArtifact{artA, artB})
	if err != nil {
		t.Fatal(err)
	}

	// Seed an existing generation-1 claim for the same TaskID depending only on upA,
	// plus a downstream dependent claim so we can verify invalidation propagation.
	seedGen1Stmt, err := json.Marshal(map[string]any{
		"task_id":       fin2.TaskID,
		"result_hash":   vestigium.DigestString("gen1-result"),
		"protocol_id":   vestigium.DigestString("gen1-proto"),
		"head":          vestigium.DigestString("gen1-head"),
		"generation":    uint64(1),
		"artifact_pins": []string{},
		"inputs_hash":   vestigium.DigestString("gen1-inputs"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := vestigium.Update(graphPath, func(g *vestigium.Graph) error {
		if _, err := g.Add(vestigium.ClaimInput{
			ID:             testClaimID(fin2.TaskID),
			Statement:      string(seedGen1Stmt),
			EvidenceSHA256: vestigium.DigestString("gen1-result"),
			Author:         "nectere/nexum",
			Dependencies:   []string{testClaimID(upA.TaskID)},
			Confidence:     1,
			Expiry:         now.Add(2 * time.Hour),
		}, now); err != nil {
			return err
		}
		_, err := g.Add(vestigium.ClaimInput{
			ID:             "task-downstream-observer",
			Statement:      "downstream",
			EvidenceSHA256: vestigium.DigestString("down-v1"),
			Author:         "nectere/nexum",
			Dependencies:   []string{testClaimID(fin2.TaskID)},
			Confidence:     1,
			Expiry:         now.Add(2 * time.Hour),
		}, now)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	// Generation 2 (> 1) updates dependencies from {upA} -> {upA, upB} cleanly.
	if err := recordFinalized(t, graphPath, fin2, now.Add(time.Minute), 2*time.Hour); err != nil {
		t.Fatalf("record gen2 with updated deps: %v", err)
	}

	g, err := vestigium.Load(graphPath)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := g.Get(testClaimID(fin2.TaskID))
	if !ok {
		t.Fatal("missing revised target claim")
	}
	wantDeps := []string{testClaimID(upA.TaskID), testClaimID(upB.TaskID)}
	slices.Sort(wantDeps)
	gotDeps := slices.Clone(got.Dependencies)
	slices.Sort(gotDeps)
	if !slices.Equal(gotDeps, wantDeps) {
		t.Fatalf("revised dependencies = %v, want %v", gotDeps, wantDeps)
	}
	downClaim, _ := g.Get("task-downstream-observer")
	if !downClaim.Stale {
		t.Fatal("downstream claim was not marked stale after generation-monotonic dependency update")
	}

	// Non-monotonic generation (same generation=2 with different existing deps) must be rejected.
	graphNonMono := filepath.Join(t.TempDir(), "non-mono.json")
	if err := recordFinalized(t, graphNonMono, upA, now, 2*time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := recordFinalized(t, graphNonMono, upB, now, 2*time.Hour); err != nil {
		t.Fatal(err)
	}
	seedGen2Stmt, _ := json.Marshal(map[string]any{
		"task_id":     fin2.TaskID,
		"result_hash": vestigium.DigestString("gen2-other"),
		"generation":  uint64(2),
	})
	if err := vestigium.Update(graphNonMono, func(g *vestigium.Graph) error {
		_, err := g.Add(vestigium.ClaimInput{
			ID:             testClaimID(fin2.TaskID),
			Statement:      string(seedGen2Stmt),
			EvidenceSHA256: vestigium.DigestString("gen2-other"),
			Author:         "nectere/nexum",
			Dependencies:   []string{testClaimID(upA.TaskID)},
			Confidence:     1,
			Expiry:         now.Add(2 * time.Hour),
		}, now)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := recordFinalized(t, graphNonMono, fin2, now.Add(time.Minute), 2*time.Hour); err == nil {
		t.Fatal("expected stale generation refusal when generation <= existing generation")
	}

	// Stale existing claim must still refuse dependency revision even on higher generation.
	graphStale := filepath.Join(t.TempDir(), "stale.json")
	if err := recordFinalized(t, graphStale, upA, now, 2*time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := recordFinalized(t, graphStale, upB, now, 2*time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := vestigium.Update(graphStale, func(g *vestigium.Graph) error {
		if _, err := g.Add(vestigium.ClaimInput{
			ID:             testClaimID(fin2.TaskID),
			Statement:      string(seedGen1Stmt),
			EvidenceSHA256: vestigium.DigestString("gen1-result"),
			Author:         "nectere/nexum",
			Dependencies:   []string{testClaimID(upA.TaskID)},
			Confidence:     1,
			Expiry:         now.Add(2 * time.Hour),
		}, now); err != nil {
			return err
		}
		// Revise upA to mark target stale, then restore upA's original evidence? Wait: revising upA marks target stale!
		d := vestigium.DigestString("upA-changed")
		_, err := g.Revise(vestigium.ClaimRevision{ID: testClaimID(upA.TaskID), EvidenceSHA256: &d}, now.Add(time.Second))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := recordFinalized(t, graphStale, fin2, now.Add(time.Minute), 2*time.Hour); err == nil || !strings.Contains(err.Error(), "stale claim") {
		t.Fatalf("expected stale claim refusal, got %v", err)
	}
}

func recordFinalized(t *testing.T, path string, fin *nexumledger.FinalizedNode, now time.Time, ttl ...time.Duration) error {
	t.Helper()
	var h nex.TaskHandoffV3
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

func TestRecordWithMetaPopulatesNativeClaimFieldsAndUncompacted32PinsBudget(t *testing.T) {
	t.Setenv("NECTERE_EVIDENCE_TTL", "2h")
	dir := t.TempDir()
	key := make([]byte, 32)
	ledger, err := nexumledger.OpenRunLedger(dir, "provenance-meta", "purpose", "constraints", "policy", key)
	if err != nil {
		t.Fatal(err)
	}
	att, err := ledger.RegisterAndClaimTask("build_release", "build work", "accepted", nil, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	fin, err := ledger.CompleteAttempt(att, nex.TaskAccepted, "binary payload", "accepted", nil)
	if err != nil {
		t.Fatal(err)
	}
	var handoff nex.TaskHandoffV3
	if err := json.Unmarshal(fin.HandoffJSON, &handoff); err != nil {
		t.Fatal(err)
	}
	resultHash := nex.Hash(fin.Result)
	now := time.Now().UTC()
	capSHA := vestigium.DigestString("speculum-capsule-v1")
	longTaskName := strings.Repeat("task_name_segment_", 12) // > 128 bytes; must bound cleanly

	graphPath := filepath.Join(t.TempDir(), "vestigium.json")
	if err := provenance.RecordWithMeta(graphPath, handoff, fin.TaskID, resultHash, now, 2*time.Hour, provenance.RecordMeta{
		TaskName:           longTaskName,
		CapsuleSHA256:      strings.ToUpper(capSHA),
		VerificationMethod: "Provenance",
	}); err != nil {
		t.Fatalf("RecordWithMeta: %v", err)
	}

	g, err := vestigium.Load(graphPath)
	if err != nil {
		t.Fatal(err)
	}
	claim, ok := g.Get(provenance.ClaimID(fin.TaskID))
	if !ok {
		t.Fatal("missing recorded claim")
	}
	if claim.CapsuleSHA256 != capSHA {
		t.Fatalf("Claim.CapsuleSHA256 = %q, want %q", claim.CapsuleSHA256, capSHA)
	}
	if claim.VerificationMethod != "provenance" {
		t.Fatalf("Claim.VerificationMethod = %q, want provenance", claim.VerificationMethod)
	}
	// Native fields must consume 0 statement bytes.
	if strings.Contains(claim.Statement, capSHA) || strings.Contains(claim.Statement, "capsule_sha256") || strings.Contains(claim.Statement, "verification_method") {
		t.Fatalf("native claim metadata leaked into Claim.Statement: %s", claim.Statement)
	}
	ev, err := provenance.ParseHandoffEvidence(claim.Statement)
	if err != nil {
		t.Fatalf("ParseHandoffEvidence: %v", err)
	}
	if len(ev.TaskName) == 0 || len(ev.TaskName) > provenance.MaxTaskNameBytes {
		t.Fatalf("TaskName byte len = %d, want (0..%d]", len(ev.TaskName), provenance.MaxTaskNameBytes)
	}
	if len(ev.ArtifactPins) != len(fin.Result.Artifacts) {
		t.Fatalf("ArtifactPins len = %d, want uncompacted %d", len(ev.ArtifactPins), len(fin.Result.Artifacts))
	}

	// Verify statement budget at Nexum maximum 32 output slots + 128B TaskName (< 4096B).
	synthetic := fin.Result
	synthetic.Artifacts = make([]nex.TaskArtifact, 32)
	for i := range synthetic.Artifacts {
		synthetic.Artifacts[i] = nex.TaskArtifact{
			Slot:   fmt.Sprintf("slot_%02d", i),
			Digest: vestigium.DigestString(fmt.Sprintf("artifact-%d", i)),
		}
	}
	stmt32, err := provenance.BuildStatement(handoff, synthetic, fin.TaskID, resultHash, provenance.RecordMeta{
		TaskName:           strings.Repeat("x", 200),
		CapsuleSHA256:      capSHA,
		VerificationMethod: "byte",
	})
	if err != nil {
		t.Fatalf("BuildStatement(32 pins): %v", err)
	}
	if len(stmt32) >= provenance.MaxStatementBytes {
		t.Fatalf("32-pin statement = %d bytes, want < %d", len(stmt32), provenance.MaxStatementBytes)
	}
	ev32, err := provenance.ParseHandoffEvidence(stmt32)
	if err != nil {
		t.Fatalf("ParseHandoffEvidence(32 pins): %v", err)
	}
	if len(ev32.ArtifactPins) != 32 {
		t.Fatalf("32-pin ArtifactPins len = %d, want 32 (uncompacted)", len(ev32.ArtifactPins))
	}
	for _, art := range synthetic.Artifacts {
		if !slices.Contains(ev32.ArtifactPins, nex.Hash(art)) {
			t.Fatalf("missing uncompacted pin for slot %q", art.Slot)
		}
	}
	if len(ev32.TaskName) != provenance.MaxTaskNameBytes {
		t.Fatalf("bounded TaskName len = %d, want %d", len(ev32.TaskName), provenance.MaxTaskNameBytes)
	}

	// Reject invalid CapsuleSHA256 and control chars in VerificationMethod fail-closed.
	badGraph := filepath.Join(t.TempDir(), "bad.json")
	if err := provenance.RecordWithMeta(badGraph, handoff, fin.TaskID, resultHash, now, time.Hour, provenance.RecordMeta{
		CapsuleSHA256: "not-hex",
	}); err == nil {
		t.Fatal("expected invalid capsule_sha256 rejection")
	}
	if err := provenance.RecordWithMeta(badGraph, handoff, fin.TaskID, resultHash, now, time.Hour, provenance.RecordMeta{
		VerificationMethod: "byte\nforged",
	}); err == nil {
		t.Fatal("expected control-char verification_method rejection")
	}
	if _, err := os.Stat(badGraph); !os.IsNotExist(err) {
		t.Fatalf("invalid metadata created graph file: err=%v", err)
	}
}

func TestProjectWithMetaSkipGraphRecordAndArtifactExtraction(t *testing.T) {
	dir := t.TempDir()
	key := make([]byte, 32)
	ledger, err := nexumledger.OpenRunLedger(dir, "provenance-skip", "purpose", "constraints", "policy", key)
	if err != nil {
		t.Fatal(err)
	}
	att, err := ledger.RegisterAndClaimTask("recheck_worker", "recheck work", "accepted", nil, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	fin, err := ledger.CompleteAttempt(att, nex.TaskAccepted, "rechecked artifact", "accepted", nil)
	if err != nil {
		t.Fatal(err)
	}
	var handoff nex.TaskHandoffV3
	if err := json.Unmarshal(fin.HandoffJSON, &handoff); err != nil {
		t.Fatal(err)
	}
	resultHash := nex.Hash(fin.Result)

	// SkipGraphRecord must verify handoff and publish report without creating orphan vestigium.json node.
	projDir := filepath.Join(t.TempDir(), "swarm-recheck")
	if !provenance.ProjectWithMeta(projDir, handoff, fin.TaskID, resultHash, time.Now().UTC(), provenance.RecordMeta{
		TaskName:        "recheck_orig",
		SkipGraphRecord: true,
	}) {
		t.Fatal("ProjectWithMeta(SkipGraphRecord) returned false for valid handoff")
	}
	if _, err := os.Stat(filepath.Join(projDir, "vestigium.json")); !os.IsNotExist(err) {
		t.Fatalf("SkipGraphRecord must not create orphan vestigium.json entry (stat err=%v)", err)
	}
	repRaw, err := os.ReadFile(filepath.Join(projDir, "reports", resultHash+".json"))
	if err != nil {
		t.Fatalf("missing report projection: %v", err)
	}
	if !strings.Contains(string(repRaw), `"deferred_in_place_recheck"`) {
		t.Fatalf("expected deferred_in_place_recheck graphState in report: %s", repRaw)
	}

	// ExtractArtifactMeta prioritizes speculum_quorum -> reproduction -> verify_receipt and rejects tampered payloads.
	capSHA := vestigium.DigestString("quorum-capsule")
	artDir := filepath.Join(t.TempDir(), "artifacts")
	if err := os.MkdirAll(artDir, 0o700); err != nil {
		t.Fatal(err)
	}
	quorumPayload := []byte(fmt.Sprintf(`{"capsule_sha256":%q,"verification_method":"byte"}`, capSHA))
	quorumSum := sha256.Sum256(quorumPayload)
	quorumDigest := hex.EncodeToString(quorumSum[:])
	if err := os.WriteFile(filepath.Join(artDir, quorumDigest), quorumPayload, 0o600); err != nil {
		t.Fatal(err)
	}
	got := provenance.ExtractArtifactMeta(
		[]nex.TaskArtifact{{Slot: "speculum_quorum", Digest: quorumDigest}},
		func(d string) ([]byte, error) {
			raw, err := os.ReadFile(filepath.Join(artDir, d))
			if err != nil {
				return nil, err
			}
			s := sha256.Sum256(raw)
			if hex.EncodeToString(s[:]) != d {
				return nil, os.ErrInvalid
			}
			return raw, nil
		},
	)
	if got.CapsuleSHA256 != capSHA || got.VerificationMethod != "byte" {
		t.Fatalf("ExtractArtifactMeta = %+v, want capsule=%s method=byte", got, capSHA)
	}
}
