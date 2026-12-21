package context

import (
	"errors"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func TestFariV2PolicyDigestMatchesSource(t *testing.T) {
	targets, err := faribuild.LoadManifest("fari.gen.json")
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	if len(targets) != 1 {
		t.Fatalf("expected 1 manifest target, got %d", len(targets))
	}
	if err := faribuild.VerifyDigest(targets[0]); err != nil {
		t.Fatalf("VerifyDigest failed: %v", err)
	}
	if got := PolicySourceSHA256V2(); len(got) != 64 {
		t.Fatalf("unexpected PolicySourceSHA256V2 %q", got)
	}
}

func TestV2VocabularyParityAndAdversarialInputs(t *testing.T) {
	if len(AllDimensionsV2()) != 9 {
		t.Fatalf("expected 9 dimensions in v2, got %d", len(AllDimensionsV2()))
	}
	if len(AllActionKindsV2()) != 26 {
		t.Fatalf("expected 26 v2 actions (18 v1 + 8 context), got %d", len(AllActionKindsV2()))
	}
	for _, d := range AllDimensionsV2() {
		if !d.Valid() {
			t.Errorf("dimension %q should be valid", d)
		}
	}
	for _, a := range AllActionKindsV2() {
		if !a.Valid() {
			t.Errorf("action %q should be valid", a)
		}
		rank, err := a.PhaseRank()
		if err != nil || rank < 1 || rank > 9 {
			t.Errorf("action %q invalid phase rank: rank=%d err=%v", a, rank, err)
		}
	}
	for _, r := range AllReasonCodesV2() {
		if !r.Valid() {
			t.Errorf("reason %q should be valid", r)
		}
	}
	d1 := VocabularyDigestV2()
	d2 := VocabularyDigestV2()
	if len(d1) != 64 || d1 != d2 {
		t.Fatalf("non-deterministic VocabularyDigestV2: %q vs %q", d1, d2)
	}

	adversarial := []string{
		"", " ", "\t", "CONTEXT", "context_restore ", " expand",
		"unknown_action", "context_restore\x00", "expand\n", "\xff\xfe",
		strings.Repeat("a", contract.MaxFariTextBytes),
		strings.Repeat("a", contract.MaxFariTextBytes+1),
	}
	for _, bad := range adversarial {
		if DimensionV2(bad).Valid() || ActionKindV2(bad).Valid() || ReasonCodeV2(bad).Valid() {
			t.Errorf("adversarial string %q accepted by v2 vocabulary", bad)
		}
		if _, err := ActionKindV2(bad).PhaseRank(); !errors.Is(err, ErrUnknownAction) {
			t.Errorf("adversarial action %q PhaseRank expected ErrUnknownAction, got %v", bad, err)
		}
	}
}
