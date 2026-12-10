package swarm

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestChildRollupV2Gzip25000WorkerPubIDs(t *testing.T) {
	arts, err := OpenArtifactStore(t.TempDir())
	if err != nil {
		t.Fatalf("OpenArtifactStore: %v", err)
	}
	coordID, err := nex.NewIdentity()
	if err != nil {
		t.Fatalf("nex.NewIdentity: %v", err)
	}
	coordPub, err := coordID.Public()
	if err != nil {
		t.Fatalf("coordID.Public: %v", err)
	}

	signRollup := func(r *ChildSwarmProofRollup) {
		t.Helper()
		sig := nex.Sign(coordID, ChildRollupDomain, rollupPreimage(*r))
		r.SignatureHex = hex.EncodeToString(sig)
	}

	baseRollup := func() *ChildSwarmProofRollup {
		return &ChildSwarmProofRollup{
			ParentSwarmID:       "swm-parent-root",
			ParentTaskName:      "meta_aggregate",
			ParentTaskID:        "task-meta-1",
			ParentGeneration:    1,
			DelegationGrantHash: strings.Repeat("a", 64),
			ChildSwarmID:        "swm-child-scale",
			ChildGoalID:         "goal-child-scale",
			ChildPlanHead:       strings.Repeat("b", 64),
			ChildStatus:         SwarmStatusCompleted,
			SealedAtUTC:         time.Now().UTC().Format(time.RFC3339Nano),
		}
	}

	// 1. Small keyset (<= 64 KiB) remains Version 1 inline for full backward compatibility.
	smallPubs := make([]string, 32)
	for i := range smallPubs {
		sum := sha256.Sum256([]byte(fmt.Sprintf("small-worker-%d", i)))
		smallPubs[i] = hex.EncodeToString(sum[:])
	}
	sort.Strings(smallPubs)
	r1 := baseRollup()
	if err := populateChildRollupDescendantWorkers(r1, smallPubs, arts); err != nil {
		t.Fatalf("populate v1: %v", err)
	}
	if r1.Version != 1 || len(r1.DescendantWorkerPubIDs) != 32 || r1.DescendantWorkersArtifactSHA256 != "" {
		t.Fatalf("expected inline v1 rollup, got v=%d inline=%d art=%q", r1.Version, len(r1.DescendantWorkerPubIDs), r1.DescendantWorkersArtifactSHA256)
	}
	signRollup(r1)
	if err := verifyChildSwarmProofRollup(r1, coordPub); err != nil {
		t.Fatalf("verify v1 failed: %v", err)
	}

	// 2. 25,000 unique 64-hex Ed25519 pubkey IDs (~1.67 MiB raw JSON) promotes to Version 2 gzip+json.
	const totalWorkers = 25000
	bigPubs := make([]string, totalWorkers)
	for i := range bigPubs {
		sum := sha256.Sum256([]byte(fmt.Sprintf("federated-worker-%06d", i)))
		bigPubs[i] = hex.EncodeToString(sum[:])
	}
	sort.Strings(bigPubs)

	r2 := baseRollup()
	start := time.Now()
	if err := populateChildRollupDescendantWorkers(r2, bigPubs, arts); err != nil {
		t.Fatalf("populate v2 (25k keys): %v", err)
	}
	sealDur := time.Since(start)
	if r2.Version != 2 {
		t.Fatalf("expected v2 rollup, got %d", r2.Version)
	}
	if len(r2.DescendantWorkerPubIDs) != 0 {
		t.Fatalf("expected v2 rollup to omit inline slice, got %d", len(r2.DescendantWorkerPubIDs))
	}
	if r2.DescendantWorkersEncoding != childRollupWorkersEncodingGzipJSON || len(r2.DescendantWorkersArtifactSHA256) != 64 {
		t.Fatalf("unexpected v2 descriptor: enc=%q sha=%q", r2.DescendantWorkersEncoding, r2.DescendantWorkersArtifactSHA256)
	}
	signRollup(r2)
	envelopeBytes, err := json.Marshal(r2)
	if err != nil {
		t.Fatalf("marshal v2 envelope: %v", err)
	}
	if len(envelopeBytes) > 4096 {
		t.Fatalf("expected compact v2 rollup envelope (<4 KiB), got %d bytes", len(envelopeBytes))
	}

	// Calling v1 helper without ArtifactStore must fail cleanly.
	if err := verifyChildSwarmProofRollup(r2, coordPub); err == nil {
		t.Fatalf("expected v2 verify without ArtifactStore to fail")
	}

	vStart := time.Now()
	gotPubs, err := verifyChildSwarmProofRollupWithArtifacts(r2, coordPub, arts)
	verifyDur := time.Since(vStart)
	if err != nil {
		t.Fatalf("verify v2 (25k keys) failed: %v", err)
	}
	if len(gotPubs) != totalWorkers || gotPubs[0] != bigPubs[0] || gotPubs[totalWorkers-1] != bigPubs[totalWorkers-1] {
		t.Fatalf("decoded v2 pubkey slice mismatch: len=%d", len(gotPubs))
	}
	// Cross-tree disjointness check must catch an ancestor witness present inside the 25k v2 set.
	if err := checkCrossTreeDisjointnessWithPubs(nil, r2, gotPubs, map[string]bool{bigPubs[12345]: true}, nil); err == nil {
		t.Fatalf("expected cross-tree disjointness violation for pub inside v2 set")
	}
	if err := checkCrossTreeDisjointnessWithPubs(nil, r2, gotPubs, map[string]bool{strings.Repeat("f", 64): true}, nil); err != nil {
		t.Fatalf("unexpected disjointness failure: %v", err)
	}

	// 3. Tampering with DescendantWorkersDigest (even re-signed with wrong pointer) must be rejected.
	tampered := *r2
	tampered.DescendantWorkersDigest = strings.Repeat("0", 64)
	signRollup(&tampered)
	if _, err := verifyChildSwarmProofRollupWithArtifacts(&tampered, coordPub, arts); err == nil {
		t.Fatalf("expected digest mismatch rejection on tampered v2 rollup")
	}

	// 4. Anti-zip-bomb guard rejects payloads decompressing past maxDescendantWorkersDecompressedBytes.
	var bomb bytes.Buffer
	gz := gzip.NewWriter(&bomb)
	chunk := bytes.Repeat([]byte(" "), 64*1024)
	for written := 0; written <= maxDescendantWorkersDecompressedBytes+64*1024; written += len(chunk) {
		if _, err := gz.Write(chunk); err != nil {
			t.Fatalf("write zip bomb: %v", err)
		}
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("close zip bomb: %v", err)
	}
	bombRef, err := arts.Put(bomb.Bytes(), "application/gzip")
	if err != nil {
		t.Fatalf("store zip bomb fixture: %v", err)
	}
	rBomb := baseRollup()
	rBomb.Version = 2
	rBomb.DescendantWorkersEncoding = childRollupWorkersEncodingGzipJSON
	rBomb.DescendantWorkersArtifactSHA256 = bombRef.Digest
	rBomb.DescendantWorkerCount = 1
	rBomb.DescendantWorkersDigest = strings.Repeat("c", 64)
	signRollup(rBomb)
	if _, err := verifyChildSwarmProofRollupWithArtifacts(rBomb, coordPub, arts); err == nil || !strings.Contains(err.Error(), "decompressed cap") {
		t.Fatalf("expected anti-zip-bomb decompressed cap rejection, got: %v", err)
	}

	gzData, _ := arts.GetByDigest(r2.DescendantWorkersArtifactSHA256)
	t.Logf("rollup_v2_25k: envelope_bytes=%d gzip_artifact_bytes=%d seal=%s verify=%s",
		len(envelopeBytes), len(gzData), sealDur.Round(time.Millisecond), verifyDur.Round(time.Millisecond))
}
