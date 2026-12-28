package provenance_test

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/provenance"
	"github.com/WillBeebe/vestigium"
)

func buildL03DiamondGraph(t *testing.T, path string, now time.Time, rootPayload string, b1Payload, b2Payload string) {
	t.Helper()
	ttl := 24 * time.Hour
	err := vestigium.Update(path, func(g *vestigium.Graph) error {
		add := func(id, payload string, deps []string) error {
			_, err := g.Add(vestigium.ClaimInput{
				ID:             id,
				Statement:      payload,
				EvidenceSHA256: vestigium.DigestString(payload),
				Author:         "nectere/nexum",
				Dependencies:   deps,
				Confidence:     1.0,
				Expiry:         now.Add(ttl),
			}, now)
			return err
		}
		// Alpha shared diamond feeding two review branches (alpha-b1, alpha-b2).
		if err := add("alpha-root", rootPayload, nil); err != nil {
			return err
		}
		if err := add("alpha-left", "left-from-"+rootPayload, []string{"alpha-root"}); err != nil {
			return err
		}
		if err := add("alpha-right", "right-from-"+rootPayload, []string{"alpha-root"}); err != nil {
			return err
		}
		if err := add("alpha-join", "join-from-"+rootPayload, []string{"alpha-left", "alpha-right"}); err != nil {
			return err
		}
		if err := add("alpha-b1", b1Payload, []string{"alpha-join"}); err != nil {
			return err
		}
		if err := add("alpha-b2", b2Payload, []string{"alpha-join"}); err != nil {
			return err
		}
		// Unrelated beta scope/branch.
		if err := add("beta-root", "beta-source-v1", nil); err != nil {
			return err
		}
		return add("beta-b1", "beta-review-v1", []string{"beta-root"})
	})
	if err != nil {
		t.Fatalf("buildL03DiamondGraph: %v", err)
	}
}

func TestL03ProvenanceDiamondSelectiveCorrectionCleanRebuildAndNegativeControl(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC)
	t1 := t0.Add(5 * time.Minute)
	t2 := t0.Add(10 * time.Minute)

	incPath := filepath.Join(t.TempDir(), "incremental-vestigium.json")
	buildL03DiamondGraph(t, incPath, t0, "alpha-source-v1", "alpha-b1-v1", "alpha-b2-v1")

	beforeSnap, err := provenance.CaptureCorrectionSnapshot(incPath, t0)
	if err != nil {
		t.Fatalf("CaptureCorrectionSnapshot(before): %v", err)
	}
	if len(beforeSnap.StaleClaimIDs) != 0 || len(beforeSnap.RevalidationOrder) != 0 {
		t.Fatalf("expected clean initial graph, got stale=%v reval=%v", beforeSnap.StaleClaimIDs, beforeSnap.RevalidationOrder)
	}

	// Correct alpha-root in place.
	if err := vestigium.Update(incPath, func(g *vestigium.Graph) error {
		stmt := "alpha-source-v2"
		dig := vestigium.DigestString(stmt)
		_, err := g.Revise(vestigium.ClaimRevision{
			ID:             "alpha-root",
			Statement:      &stmt,
			EvidenceSHA256: &dig,
		}, t1)
		return err
	}); err != nil {
		t.Fatalf("Revise(alpha-root): %v", err)
	}

	// Reopen from disk and capture selective invalidation order.
	afterCorrection, err := provenance.CaptureCorrectionSnapshot(incPath, t1)
	if err != nil {
		t.Fatalf("CaptureCorrectionSnapshot(afterCorrection): %v", err)
	}
	wantOrder := []string{"alpha-left", "alpha-right", "alpha-join", "alpha-b1", "alpha-b2"}
	if !slices.Equal(afterCorrection.RevalidationOrder, wantOrder) {
		t.Fatalf("RevalidationOrder = %v, want exact diamond dependency order %v", afterCorrection.RevalidationOrder, wantOrder)
	}

	// Verify alpha-join preserves both independent paths through alpha-left and alpha-right
	// while being scheduled only once.
	var joinState provenance.ClaimCorrectionState
	for _, c := range afterCorrection.Claims {
		if c.ClaimID == "alpha-join" {
			joinState = c
		}
	}
	if !joinState.Stale || len(joinState.StaleReasons) < 2 {
		t.Fatalf("alpha-join must preserve both diamond causes, got %+v", joinState)
	}

	// Beta MUST be completely isolated and never scheduled.
	if err := provenance.CheckBranchIsolation(beforeSnap, afterCorrection, []string{"beta-root", "beta-b1"}); err != nil {
		t.Fatalf("beta isolation violated after alpha correction: %v", err)
	}

	// Rebuild alpha in dependency order.
	rebuildPayloads := map[string]string{
		"alpha-left":  "left-from-alpha-source-v2",
		"alpha-right": "right-from-alpha-source-v2",
		"alpha-join":  "join-from-alpha-source-v2",
		"alpha-b1":    "alpha-b1-v2",
		"alpha-b2":    "alpha-b2-v2",
	}
	for _, cid := range afterCorrection.RevalidationOrder {
		payload := rebuildPayloads[cid]
		if err := vestigium.Update(incPath, func(g *vestigium.Graph) error {
			dig := vestigium.DigestString(payload)
			exp := t0.Add(24 * time.Hour)
			_, err := g.Revise(vestigium.ClaimRevision{
				ID:             cid,
				Statement:      &payload,
				EvidenceSHA256: &dig,
				Expiry:         &exp,
			}, t2)
			return err
		}); err != nil {
			t.Fatalf("rebuild revise(%s): %v", cid, err)
		}
	}

	rebuiltSnap, err := provenance.CaptureCorrectionSnapshot(incPath, t2)
	if err != nil {
		t.Fatalf("CaptureCorrectionSnapshot(rebuilt): %v", err)
	}
	if len(rebuiltSnap.StaleClaimIDs) != 0 || len(rebuiltSnap.RevalidationOrder) != 0 {
		t.Fatalf("rebuilt graph still has stale claims: stale=%v reval=%v", rebuiltSnap.StaleClaimIDs, rebuiltSnap.RevalidationOrder)
	}
	if err := provenance.CheckBranchIsolation(beforeSnap, rebuiltSnap, []string{"beta-root", "beta-b1"}); err != nil {
		t.Fatalf("beta isolation violated after alpha rebuild: %v", err)
	}

	// Clean rebuild in a completely separate directory at the same final evidence head.
	cleanPath := filepath.Join(t.TempDir(), "clean-vestigium.json")
	buildL03DiamondGraph(t, cleanPath, t0, "alpha-source-v2", "alpha-b1-v2", "alpha-b2-v2")
	cleanSnap, err := provenance.CaptureCorrectionSnapshot(cleanPath, t2)
	if err != nil {
		t.Fatalf("CaptureCorrectionSnapshot(clean): %v", err)
	}
	if err := provenance.CompareCorrectionSnapshots(rebuiltSnap, cleanSnap); err != nil {
		t.Fatalf("incremental vs clean rebuild diverged: %v", err)
	}

	// Negative control: tamper one single field (evidence_sha256) and prove comparator fails.
	tampered := cleanSnap
	tampered.Claims = slices.Clone(cleanSnap.Claims)
	for i := range tampered.Claims {
		if tampered.Claims[i].ClaimID == "alpha-b2" {
			tampered.Claims[i].EvidenceSHA256 = strings.Repeat("0", 64)
		}
	}
	if err := provenance.CompareCorrectionSnapshots(rebuiltSnap, tampered); err == nil {
		t.Fatal("negative control: comparator failed to catch tampered alpha-b2 evidence_sha256")
	}
}
