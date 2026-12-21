package reproduction

import (
	"bytes"
	"encoding/json"
	"maps"
	"os"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/speculum/farifile"
	"github.com/WillBeebe/vestigium"
)

// The wire bytes come from Fari's writer. Neither reader constructs its own
// expected result. See testdata/fari5/generate.go for the deterministic input.
func TestFari5AggregateReceipt(t *testing.T) {
	raw, err := os.ReadFile("testdata/fari5/aggregate.json")
	if err != nil {
		t.Fatal(err)
	}
	if got := digestBytes(raw); got != "c84558ab3972634b8c2ab45502a2913725e236ed37e1860441a205e357e309f1" {
		t.Fatalf("unexpected Fari fixture digest %s", got)
	}
	var fixture struct {
		Signer             nex.Public
		Report             string
		Embedded, Detached []byte
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	report := []byte(fixture.Report)
	labels := map[string]string{
		"program_sha256":   "2094bde92c8536ca1e3bbdb08e33a99d8cc09b6f7877ca1ac9ef95c44f4f1b25",
		"interface_sha256": "681e0a16dba63486e0b7bc7c02de5c2feb9ae7c837683c2ef657365a9a0c8a1a",
		"report_sha256":    digestBytes(report),
	}
	now := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name  string
		wire  []byte
		flags uint16
		want  []byte
	}{
		{"embedded", fixture.Embedded, FarisFlagEmbedded, report},
		{"detached", fixture.Detached, FarisFlagDetached, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var s farifile.SignedFile
			var n FarisSignedFile
			var serr, nerr error
			if tc.flags == FarisFlagDetached {
				s, serr = farifile.VerifyDetached(tc.wire, report, fixture.Signer, now)
				n, nerr = VerifyDetachedFaris(tc.wire, report, fixture.Signer, now)
			} else {
				s, serr = farifile.VerifySigned(tc.wire, fixture.Signer, now)
				n, nerr = VerifyFaris(tc.wire, fixture.Signer, now)
			}
			if serr != nil || nerr != nil {
				t.Fatalf("Speculum %v, Nectere %v", serr, nerr)
			}
			if s.Flags != tc.flags || n.Flags != tc.flags || s.Header.ContentKind != "attestation" ||
				n.Header.ContentKind != "attestation" || s.Header.ContentSHA256 != labels["report_sha256"] ||
				n.Header.ContentSHA256 != labels["report_sha256"] || !maps.Equal(s.Header.Labels, labels) ||
				!maps.Equal(n.Header.Labels, labels) || !bytes.Equal(s.Payload, tc.want) || !bytes.Equal(n.Payload, tc.want) {
				t.Fatal("aggregate digest, signed labels, payload or wire mode changed")
			}
		})
	}
	changed := bytes.Replace(report, []byte(`"trials":2`), []byte(`"trials":3`), 1)
	if _, err := farifile.VerifyDetached(fixture.Detached, changed, fixture.Signer, now); err == nil {
		t.Fatal("Speculum accepted changed trial count")
	}
	if _, err := VerifyDetachedFaris(fixture.Detached, changed, fixture.Signer, now); err == nil {
		t.Fatal("Nectere accepted changed trial count")
	}

	// The interface may remain stable when an implementation changes. In
	// that case recheck the measurement and its dependent receipt only.
	g := vestigium.New()
	expiry := now.Add(time.Hour)
	result, err := g.IngestSpeculumReceipt(vestigium.SpeculumReceiptInput{
		ClaimPrefix: "timing", ArtifactName: "aggregate.json",
		SourceSHA256: labels["program_sha256"], ArtifactSHA256: labels["report_sha256"],
		Dependencies: []vestigium.SpeculumDependencyInput{{Name: "interface", SHA256: labels["interface_sha256"]}},
		Verdict:      "reproduced", VerificationMethod: "byte", Expiry: expiry,
	}, now)
	if err != nil || result.ReproPlan.AffectedCount != 0 {
		t.Fatalf("initial reproduction plan %v, error %v", result.ReproPlan, err)
	}
	if _, err := g.Add(vestigium.ClaimInput{
		ID: "timing/receipt", Author: fixture.Signer.ID(), EvidenceSHA256: digestBytes(fixture.Embedded),
		Dependencies: []string{result.TargetClaimID}, Confidence: 1, Expiry: expiry,
	}, now); err != nil {
		t.Fatal(err)
	}
	next := now.Add(time.Minute)
	revised := digestBytes([]byte("changed timing implementation"))
	if _, err := g.Revise(vestigium.ClaimRevision{ID: "timing/source", EvidenceSHA256: &revised}, next); err != nil {
		t.Fatal(err)
	}
	plan, err := g.BuildReproPlan(next, vestigium.ReproPlanOptions{})
	if err != nil || len(plan.Queue) != 2 || plan.Queue[0].ClaimID != result.TargetClaimID || plan.Queue[1].ClaimID != "timing/receipt" {
		t.Fatalf("expected only aggregate and receipt after program revision, got %v, error %v", plan.Queue, err)
	}
}
