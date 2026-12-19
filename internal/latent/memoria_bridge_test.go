package latent

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

func testSHA256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func TestMemoriaPriorBridgeSignVerifyTaintAndSoD(t *testing.T) {
	pubID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	pubKey, err := pubID.Public()
	if err != nil {
		t.Fatal(err)
	}
	untrustedID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 12, 19, 6, 0, 0, 0, time.UTC)
	snapDigest := testSHA256Hex("memoria-room-snapshot-v1")
	unsigned := MemoriaPrior{
		SwarmID:        "swm-mem-1",
		Room:           "forecast/go-tests",
		SnapshotDigest: snapDigest,
		ContributorIDs: []string{"worker-contrib-b", "worker-contrib-a"},
		Entries: []MemoriaForecastEntry{
			{
				Key:            "go-race",
				UncertaintyBps: 3000,
				StallBps:       2000,
				DefectRiskBps:  6500,
				SampleCount:    20,
				PrecisionBps:   8000,
			},
		},
		IssuedAt:  now.Add(-time.Minute),
		ExpiresAt: now.Add(24 * time.Hour),
	}

	signed, err := SignMemoriaPrior(pubID, unsigned)
	if err != nil {
		t.Fatalf("SignMemoriaPrior: %v", err)
	}

	trusted := map[string]nex.Public{pubKey.ID(): pubKey}

	// 1. Offline verification succeeds with trusted publisher and fails closed without trust map,
	// with untrusted publisher, on tamper, or after expiry.
	if _, err := VerifyMemoriaPrior(signed, nil, now); !errors.Is(err, ErrMemoriaPriorInvalid) {
		t.Fatalf("nil trusted map err = %v, want ErrMemoriaPriorInvalid", err)
	}
	untrustedSigned, err := SignMemoriaPrior(untrustedID, unsigned)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyMemoriaPrior(untrustedSigned, trusted, now); !errors.Is(err, ErrMemoriaPriorInvalid) {
		t.Fatalf("untrusted publisher err = %v, want ErrMemoriaPriorInvalid", err)
	}
	tampered := signed
	tampered.Entries = []MemoriaForecastEntry{signed.Entries[0]}
	tampered.Entries[0].DefectRiskBps = 9999
	if _, err := VerifyMemoriaPrior(tampered, trusted, now); !errors.Is(err, ErrMemoriaPriorInvalid) {
		t.Fatalf("tampered prior err = %v, want ErrMemoriaPriorInvalid", err)
	}
	if _, err := VerifyMemoriaPrior(signed, trusted, now.Add(25*time.Hour)); !errors.Is(err, ErrMemoriaPriorInvalid) {
		t.Fatalf("expired prior err = %v, want ErrMemoriaPriorInvalid", err)
	}

	// 2. Bridge blocks verifier/coordinator oversight roles fail-closed.
	bridge := NewMemoriaPriorBridge(trusted, nil)
	for _, role := range []string{"verifier", "coordinator", "witness", ""} {
		if _, err := bridge.Ingest(signed, "actor-oversight", role, now); !errors.Is(err, ErrLatentPolicyDenied) {
			t.Fatalf("role %q err = %v, want ErrLatentPolicyDenied", role, err)
		}
	}

	// 3. Worker ingest succeeds, propagates causal SoD taint to publisher AND contributors.
	rec, err := bridge.Ingest(signed, "worker-consumer", "worker", now)
	if err != nil {
		t.Fatalf("Ingest worker: %v", err)
	}
	if rec.TaintID == "" || rec.PriorDigest == "" {
		t.Fatalf("missing taint/digest in bridged record: %+v", rec)
	}
	if !bridge.Taint().AreTainted("worker-consumer", pubKey.ID()) {
		t.Fatal("consumer not tainted with publisher")
	}
	if !bridge.Taint().AreTainted("worker-consumer", "worker-contrib-a") {
		t.Fatal("consumer not tainted with upstream contributor")
	}
	if err := bridge.Taint().CheckOversight("stage-review", "worker-consumer", "verifier", []string{"worker-contrib-a"}); !errors.Is(err, nex.ErrCausalSoDViolation) || !errors.Is(err, ErrLatentTaintViolation) {
		t.Fatalf("expected triple-wrapped SoD taint violation, got %v", err)
	}
	if err := bridge.Taint().CheckOversight("stage-review", "verifier-clean", "verifier", []string{"worker-contrib-a"}); err != nil {
		t.Fatalf("clean verifier rejected: %v", err)
	}

	// 4. Idempotent repeat succeeds; equivocating snapshot (same room+digest, different entries) fails closed.
	if _, err := bridge.Ingest(signed, "worker-consumer-2", "worker", now); err != nil {
		t.Fatalf("idempotent ingest for second worker: %v", err)
	}
	equiv := unsigned
	equiv.Entries = []MemoriaForecastEntry{{Key: "go-race", DefectRiskBps: 1000, SampleCount: 5}}
	equivSigned, err := SignMemoriaPrior(pubID, equiv)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bridge.Ingest(equivSigned, "worker-consumer", "worker", now); !errors.Is(err, ErrMemoriaPriorInvalid) {
		t.Fatalf("equivocation err = %v, want ErrMemoriaPriorInvalid", err)
	}

	// 5. Lookup and BlendProbeScores produce bounded calibrated scores.
	latest, ok := bridge.LatestForRoom("swm-mem-1", "forecast/go-tests")
	if !ok {
		t.Fatal("LatestForRoom missing")
	}
	ent, ok := latest.LookupEntry("go-race")
	if !ok {
		t.Fatal("LookupEntry missing go-race")
	}
	blended := BlendProbeScores(ProbeScores{Uncertainty: 0.1, Stall: 0.1, DefectRisk: 0.2}, 4, ent)
	// priorWeight = 20 * 0.8 = 16, obsWeight = 4 -> defect = (0.2*4 + 0.65*16)/20 = 0.56.
	if blended.DefectRisk < 0.55 || blended.DefectRisk > 0.57 {
		t.Fatalf("unexpected blended DefectRisk = %.4f, want ~0.56", blended.DefectRisk)
	}
}
