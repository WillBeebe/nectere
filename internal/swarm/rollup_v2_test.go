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
	noErr(t, err, "OpenArtifactStore")
	coordID, err := nex.NewIdentity()
	noErr(t, err, "nex.NewIdentity")
	coordPub, err := coordID.Public()
	noErr(t, err, "coordID.Public")

	sign := func(r *ChildSwarmProofRollup) {
		t.Helper()
		r.SignatureHex = hex.EncodeToString(nex.Sign(coordID, ChildRollupDomain, rollupPreimage(*r)))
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
	makePubs := func(prefix string, n int) []string {
		out := make([]string, n)
		for i := range out {
			sum := sha256.Sum256([]byte(fmt.Sprintf("%s-%06d", prefix, i)))
			out[i] = hex.EncodeToString(sum[:])
		}
		sort.Strings(out)
		return out
	}

	// 1. Small keyset (<= 64 KiB) remains Version 1 inline.
	r1 := baseRollup()
	noErr(t, populateChildRollupDescendantWorkers(r1, makePubs("small-worker", 32), arts), "populate v1")
	wantTrue(t, r1.Version == 1 && len(r1.DescendantWorkerPubIDs) == 32 && r1.DescendantWorkersArtifactSHA256 == "",
		"expected inline v1 rollup, got v=%d inline=%d art=%q", r1.Version, len(r1.DescendantWorkerPubIDs), r1.DescendantWorkersArtifactSHA256)
	sign(r1)
	noErr(t, verifyChildSwarmProofRollup(r1, coordPub), "verify v1")

	// 2. 25,000 unique 64-hex Ed25519 pubkey IDs promotes to Version 2 gzip+json.
	const totalWorkers = 25000
	bigPubs := makePubs("federated-worker", totalWorkers)
	r2 := baseRollup()
	start := time.Now()
	noErr(t, populateChildRollupDescendantWorkers(r2, bigPubs, arts), "populate v2")
	sealDur := time.Since(start)
	wantEq(t, r2.Version, 2, "v2 version")
	wantEq(t, len(r2.DescendantWorkerPubIDs), 0, "v2 omits inline slice")
	wantEq(t, r2.DescendantWorkersEncoding, childRollupWorkersEncodingGzipJSON, "v2 encoding")
	wantEq(t, len(r2.DescendantWorkersArtifactSHA256), 64, "v2 digest len")
	sign(r2)
	envelopeBytes, err := json.Marshal(r2)
	noErr(t, err, "marshal v2")
	wantTrue(t, len(envelopeBytes) <= 4096, "expected compact v2 envelope (<4 KiB), got %d", len(envelopeBytes))

	wantErr(t, verifyChildSwarmProofRollup(r2, coordPub))
	vStart := time.Now()
	gotPubs, err := verifyChildSwarmProofRollupWithArtifacts(r2, coordPub, arts)
	noErr(t, err, "verify v2")
	verifyDur := time.Since(vStart)
	wantTrue(t, len(gotPubs) == totalWorkers && gotPubs[0] == bigPubs[0] && gotPubs[totalWorkers-1] == bigPubs[totalWorkers-1],
		"decoded v2 pubkey mismatch: len=%d", len(gotPubs))
	wantErr(t, checkCrossTreeDisjointnessWithPubs(nil, r2, gotPubs, map[string]bool{bigPubs[12345]: true}, nil))
	noErr(t, checkCrossTreeDisjointnessWithPubs(nil, r2, gotPubs, map[string]bool{strings.Repeat("f", 64): true}, nil), "disjointness")

	// 3. Tampering with DescendantWorkersDigest must be rejected even if re-signed.
	tampered := *r2
	tampered.DescendantWorkersDigest = strings.Repeat("0", 64)
	sign(&tampered)
	_, tErr := verifyChildSwarmProofRollupWithArtifacts(&tampered, coordPub, arts)
	wantErr(t, tErr)

	// 4. Anti-zip-bomb guard rejects payloads decompressing past maxDescendantWorkersDecompressedBytes.
	var bomb bytes.Buffer
	gz := gzip.NewWriter(&bomb)
	chunk := bytes.Repeat([]byte(" "), 64*1024)
	for written := 0; written <= maxDescendantWorkersDecompressedBytes+64*1024; written += len(chunk) {
		_, err := gz.Write(chunk)
		noErr(t, err, "write zip bomb")
	}
	noErr(t, gz.Close(), "close zip bomb")
	bombRef, err := arts.Put(bomb.Bytes(), "application/gzip")
	noErr(t, err, "put zip bomb")
	rBomb := baseRollup()
	rBomb.Version = 2
	rBomb.DescendantWorkersEncoding = childRollupWorkersEncodingGzipJSON
	rBomb.DescendantWorkersArtifactSHA256 = bombRef.Digest
	rBomb.DescendantWorkerCount = 1
	rBomb.DescendantWorkersDigest = strings.Repeat("c", 64)
	sign(rBomb)
	_, bErr := verifyChildSwarmProofRollupWithArtifacts(rBomb, coordPub, arts)
	wantErr(t, bErr, "decompressed cap")

	gzData, _ := arts.GetByDigest(r2.DescendantWorkersArtifactSHA256)
	t.Logf("rollup_v2_25k: envelope_bytes=%d gzip_artifact_bytes=%d seal=%s verify=%s",
		len(envelopeBytes), len(gzData), sealDur.Round(time.Millisecond), verifyDur.Round(time.Millisecond))
}
