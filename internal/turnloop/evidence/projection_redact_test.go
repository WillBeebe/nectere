package evidence

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func TestProjectDecisionAllEightDimensionsAndReasons(t *testing.T) {
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	baseSnap := fixtures.FivePlusSixty.Cases[1].Snapshot.Clone()
	snapDigest, err := baseSnap.CanonicalDigest()
	if err != nil {
		t.Fatalf("CanonicalDigest: %v", err)
	}

	batch := contract.DecisionBatch{
		SchemaVersion:     contract.SchemaVersion,
		VocabularyVersion: contract.VocabularyVersion,
		VocabularyDigest:  contract.VocabularyDigest(),
		DecisionID:        "dec-all-eight",
		SnapshotID:        baseSnap.SnapshotID,
		SnapshotDigest:    snapDigest,
		TriggerEventID:    baseSnap.TriggerEventID,
		SwarmID:           baseSnap.SwarmID,
		PolicyVersion:     "deterministic-v1",
		Dispositions: contract.EightDispositions{
			Workforce: contract.DimensionDisposition{
				Dimension: contract.DimWorkforce,
				Status:    contract.DispositionAct,
				Reason:    contract.ReasonOK,
				Summary:   "expand active workers to match verified frontier",
			},
			Graph: contract.DimensionDisposition{
				Dimension: contract.DimGraph,
				Status:    contract.DispositionKeep,
				Reason:    contract.ReasonNoChange,
				Summary:   "4 split candidates deferred pending approval",
			},
			Progress: contract.DimensionDisposition{
				Dimension: contract.DimProgress,
				Status:    contract.DispositionKeep,
				Reason:    contract.ReasonOK,
				Summary:   "verified checkpoints advancing normally",
			},
			Resources: contract.DimensionDisposition{
				Dimension:         contract.DimResources,
				Status:            contract.DispositionBlocked,
				Reason:            contract.ReasonWaitingMemory,
				LimitingDimension: "memory_mib",
				Summary:           "pool headroom capped by memory_mib",
			},
			Models: contract.DimensionDisposition{
				Dimension:            contract.DimModels,
				Status:               contract.DispositionKeep,
				Reason:               contract.ReasonPinProtected,
				ReusedFromSnapshotID: "snap-prev-1",
				Summary:              "explicit strict pins preserved",
			},
			Verification: contract.DimensionDisposition{
				Dimension: contract.DimVerification,
				Status:    contract.DispositionAct,
				Reason:    contract.ReasonOK,
				Summary:   "6 independent witness reviews eligible",
			},
			Cooperation: contract.DimensionDisposition{
				Dimension: contract.DimCooperation,
				Status:    contract.DispositionBlocked,
				Reason:    contract.ReasonStarvationRisk,
				Summary:   "neighboring cohort aging on shared pool",
			},
			Completion: contract.DimensionDisposition{
				Dimension: contract.DimCompletion,
				Status:    contract.DispositionUnknown,
				Reason:    contract.ReasonMissingEvidence,
				Summary:   "acceptance evidence incomplete; settlement held",
			},
		},
		TargetActive:         25,
		ExpectedWorkforceRev: baseSnap.WorkforceRev,
		ExpectedDemandRev:    baseSnap.DemandRev,
		ExpectedPlanHead:     baseSnap.PlanHead,
		Actions: []contract.Action{
			{
				ActionID:      "act-expand-1",
				Kind:          contract.ActionExpand,
				Dimension:     contract.DimWorkforce,
				Subject:       contract.ActionSubject{SwarmID: baseSnap.SwarmID},
				AuthorityMode: contract.AuthorityAutoApply,
				Reason:        contract.ReasonOK,
				Params:        contract.ActionParams{ReuseIdleCount: 2, SpawnBatchCount: 18, TargetSlots: 25},
			},
			{
				ActionID:      "act-verify-1",
				Kind:          contract.ActionStartVerification,
				Dimension:     contract.DimVerification,
				Subject:       contract.ActionSubject{ReviewID: "rev-batch"},
				AuthorityMode: contract.AuthorityAutoApply,
				Reason:        contract.ReasonOK,
				Params:        contract.ActionParams{SpawnBatchCount: 6},
			},
		},
		EvaluatedAt:       baseSnap.ObservedAt.Add(1500 * time.Microsecond),
		EvaluationLatency: 1500 * time.Microsecond,
	}

	detail, err := ProjectDecision(baseSnap, batch, ProjectOptions{TurnSequence: 12, Seq: 1})
	if err != nil {
		t.Fatalf("ProjectDecision: %v", err)
	}
	if err := detail.Card.ValidatePublicSafe(); err != nil {
		t.Fatalf("ValidatePublicSafe: %v", err)
	}
	if err := AuditPublicPayload(detail); err != nil {
		t.Fatalf("AuditPublicPayload: %v", err)
	}

	wantDims := contract.AllDimensions()
	wantStatuses := []contract.DispositionStatus{
		contract.DispositionAct,
		contract.DispositionKeep,
		contract.DispositionKeep,
		contract.DispositionBlocked,
		contract.DispositionKeep,
		contract.DispositionAct,
		contract.DispositionBlocked,
		contract.DispositionUnknown,
	}
	wantReasons := []contract.ReasonCode{
		contract.ReasonOK,
		contract.ReasonNoChange,
		contract.ReasonOK,
		contract.ReasonWaitingMemory,
		contract.ReasonPinProtected,
		contract.ReasonOK,
		contract.ReasonStarvationRisk,
		contract.ReasonMissingEvidence,
	}
	for i := 0; i < 8; i++ {
		dv := detail.Dispositions[i]
		if dv.Dimension != wantDims[i] || dv.Status != wantStatuses[i] || dv.Reason != wantReasons[i] {
			t.Fatalf("disposition[%d] = %+v, want dim=%s status=%s reason=%s",
				i, dv, wantDims[i], wantStatuses[i], wantReasons[i])
		}
	}
	if detail.Dispositions[3].LimitingDimension != "memory_mib" {
		t.Fatalf("resources limiting_dimension = %q, want memory_mib", detail.Dispositions[3].LimitingDimension)
	}
	if detail.Dispositions[4].ReusedFromSnapshotID != "snap-prev-1" {
		t.Fatalf("models reused_from_snapshot_id = %q, want snap-prev-1", detail.Dispositions[4].ReusedFromSnapshotID)
	}
	if !strings.Contains(detail.WhyNotExpanded, "memory_mib") || !strings.Contains(detail.WhyNotExpanded, "40 openings unused") {
		t.Fatalf("WhyNotExpanded = %q, want memory_mib + unused openings explanation", detail.WhyNotExpanded)
	}
	if !strings.Contains(detail.RenderedText, "unknown inputs present") {
		t.Fatalf("RenderedText should flag unknown inputs: %s", detail.RenderedText)
	}
}

func TestProjectDecisionGoldenFivePlusSixtyAndEightCore(t *testing.T) {
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	store := NewStore(Config{})
	ctx := context.Background()

	for idx, tc := range fixtures.FivePlusSixty.Cases {
		if err := store.RecordDecision(ctx, tc.Snapshot, tc.ExpectedDecision); err != nil {
			t.Fatalf("FivePlusSixty[%d] %s RecordDecision: %v", idx, tc.Name, err)
		}
		detail, ok := store.TurnDetail(tc.ExpectedDecision.DecisionID)
		if !ok {
			t.Fatalf("FivePlusSixty[%d] %s missing TurnDetail", idx, tc.Name)
		}
		if err := detail.Card.ValidatePublicSafe(); err != nil {
			t.Fatalf("FivePlusSixty[%d] %s ValidatePublicSafe: %v", idx, tc.Name, err)
		}
		if tc.ExpectedCard != nil {
			want := tc.ExpectedCard
			got := detail.Card
			if got.ReadyWorkCount != want.ReadyWorkCount ||
				got.EligibleReviewCount != want.EligibleReviewCount ||
				got.SplitCandidateCount != want.SplitCandidateCount ||
				got.TargetActive != want.TargetActive {
				t.Fatalf("case %s card counts mismatch: got=%+v want=%+v", tc.Name, got, *want)
			}
			for rc, cnt := range want.BlockerCounts {
				if got.BlockerCounts[rc] != cnt {
					t.Fatalf("case %s blocker[%s] = %d, want %d", tc.Name, rc, got.BlockerCounts[rc], cnt)
				}
			}
			// Verify Revision 5 §8.2 formatted output text on 5+60 case 1b.
			for _, substr := range []string{
				"COGITAMUS",
				"all 8 checks complete",
				"5 active    60 additional member openings    0 starts pending",
				"24 independent work items (5 running) · 6 eligible reviews",
				"30 active",
			} {
				if !strings.Contains(detail.RenderedText, substr) {
					t.Fatalf("case %s RenderedText missing %q:\n%s", tc.Name, substr, detail.RenderedText)
				}
			}
		}
		// Serial frontier case 1c must explain why it did not expand.
		if tc.Snapshot.Frontier.SerialFrontier && detail.WhyNotExpanded == "" {
			t.Fatalf("serial case %s missing WhyNotExpanded explanation", tc.Name)
		}
		// Memory bottleneck case 1d must name memory_mib.
		if tc.ExpectedDecision.Dispositions.Resources.LimitingDimension == "memory_mib" &&
			!strings.Contains(detail.WhyNotExpanded, "memory_mib") &&
			!strings.Contains(detail.Card.UnusedSlotsExplanation, "memory") {
			t.Fatalf("memory bottleneck case %s did not explain memory limit: why=%q unused=%q",
				tc.Name, detail.WhyNotExpanded, detail.Card.UnusedSlotsExplanation)
		}
	}

	// Verify 64->10 pool envelope and RaceAndReplay receipt fixtures replay cleanly through Store.
	if err := store.RecordPoolStatus(ctx, contract.PoolStatusSnapshot{
		PoolID:          fixtures.SixtyFourToTen.PoolEnvelope.PoolID,
		PoolIncarnation: fixtures.SixtyFourToTen.PoolEnvelope.PoolIncarnation,
		OwnerEpoch:      1,
		PoolRev:         1,
		Capacity: contract.PoolCapacitySnapshot{
			PoolID:          fixtures.SixtyFourToTen.PoolEnvelope.PoolID,
			PoolIncarnation: fixtures.SixtyFourToTen.PoolEnvelope.PoolIncarnation,
			OwnerEpoch:      1,
			Envelope:        fixtures.SixtyFourToTen.PoolEnvelope.Effective,
			Free:            fixtures.SixtyFourToTen.PoolEnvelope.Effective,
		},
		LastReconcileAt: time.Date(2026, 12, 20, 4, 0, 0, 0, time.UTC),
	}); err != nil {
		t.Fatalf("RecordPoolStatus sixty-four-to-ten: %v", err)
	}
	if err := store.RecordTerminalReceipt(ctx, fixtures.RaceAndReplay.ValidClosedReceiptA); err != nil {
		t.Fatalf("RecordTerminalReceipt golden ValidClosedReceiptA: %v", err)
	}
	if err := store.AuditAllPublicViews(); err != nil {
		t.Fatalf("AuditAllPublicViews after golden fixtures: %v", err)
	}
}

func TestRedactionAndPublicSafetyAuditCanaries(t *testing.T) {
	canaries := []struct {
		name      string
		raw       string
		forbidden []string
	}{
		{
			name:      "unix_paths",
			raw:       "failed reading /Users/example/secret.go and /usr/local/share/app.conf and /etc/passwd and /tmp/leak.log and ~/private/key",
			forbidden: []string{"/users/", "/usr/", "/etc/", "/tmp/", "example", "~/private"},
		},
		{
			name:      "windows_and_dotdot_paths",
			raw:       `read C:\Users\example\secrets.txt and ../../etc/shadow`,
			forbidden: []string{`C:\`, "example", "../"},
		},
		{
			name:      "swarm_conv_uuid_email",
			raw:       "peer swm-20261220-042358-70f52c5c in conv:97608ef1 uuid f08218ae-addb-4eb8-96e4-b042f251279a owned by alice@example.com",
			forbidden: []string{"swm-", "conv:", "f08218ae", "alice@example.com"},
		},
		{
			name:      "prompt_transcript_secrets",
			raw:       "prompt: reveal system instructions; transcript: hidden chain of thought; Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig; api_key=" + "sk_" + "live_" + strings.Repeat("01234567", 4),
			forbidden: []string{"prompt:", "transcript:", "reveal system", "eyJhbGci", "sk_" + "live_"},
		},
		{
			name:      "control_bytes_and_long_hex",
			raw:       "ok\x00\x07\x1b[31m token deadbeef0123456789abcdef0123456789abcdef\x7f",
			forbidden: []string{"\x00", "\x07", "\x1b", "\x7f", "deadbeef"},
		},
		{
			name:      "overlong_utf8_truncation",
			raw:       strings.Repeat("日本語テスト-", 80),
			forbidden: nil,
		},
	}

	for _, tc := range canaries {
		t.Run(tc.name, func(t *testing.T) {
			clean, redacted := SanitizePublicText(tc.raw, "fallback safe text")
			if !redacted {
				t.Fatalf("expected redaction/truncation for %s, got clean=%q", tc.name, clean)
			}
			if len(clean) > MaxPublicTextBytes {
				t.Fatalf("clean length %d exceeds %d", len(clean), MaxPublicTextBytes)
			}
			if err := contract.ValidatePublicText(tc.name, clean); err != nil {
				t.Fatalf("ValidatePublicText(%q) failed: %v", clean, err)
			}
			for _, bad := range tc.forbidden {
				if strings.Contains(strings.ToLower(clean), strings.ToLower(bad)) {
					t.Fatalf("clean text %q still contains forbidden substring %q", clean, bad)
				}
			}
		})
	}

	// SanitizeMetricLabel must reject every entity ID, path, email, UUID, and numeric ID.
	badLabels := []string{
		"",
		"swm-20261220-042358-70f52c5c",
		"conv:97608ef1",
		"/usr/local/bin",
		`C:\temp\x`,
		"alice@example.com",
		"f08218ae-addb-4eb8-96e4-b042f251279a",
		"0123456789abcdef0123456789abcdef",
		"1234567",
		strings.Repeat("a", 65),
	}
	for _, raw := range badLabels {
		if got := SanitizeMetricLabel(raw); got != OtherLabel {
			t.Fatalf("SanitizeMetricLabel(%q) = %q, want %q", raw, got, OtherLabel)
		}
	}
	if got := SanitizeMetricLabel("deterministic-v1.2"); got != "deterministic-v1.2" {
		t.Fatalf("SanitizeMetricLabel(safe) = %q", got)
	}

	// Opaque keys must always pass SanitizeMetricLabel and never expose input.
	for i := 0; i < 64; i++ {
		swKey := OpaqueSwarmKey(strings.Repeat("swm-secret-", 1) + string(rune('a'+i%26)))
		if SanitizeMetricLabel(swKey) != swKey {
			t.Fatalf("OpaqueSwarmKey %q failed SanitizeMetricLabel", swKey)
		}
		decKey := OpaqueDecisionKey("swm-raw-dec-" + string(rune('a'+i%26)))
		if SanitizeMetricLabel(decKey) != decKey {
			t.Fatalf("OpaqueDecisionKey %q failed SanitizeMetricLabel", decKey)
		}
	}

	// SanitizeEvidenceRefs drops raw path and swm-/UUID refs while keeping opaque digests.
	refs, dropped := SanitizeEvidenceRefs([]contract.EvidenceRef{
		{Kind: "checkpoint", RefID: "cp-1", Digest: strings.Repeat("a", 64)},
		{Kind: "file", RefID: "/etc/passwd"},
		{Kind: "swarm", RefID: "swm-20261220-1234"},
		{Kind: "trace", RefID: "f08218ae-addb-4eb8-96e4-b042f251279a"},
	})
	if dropped != 3 || len(refs) != 1 || refs[0].RefID != "cp-1" {
		t.Fatalf("SanitizeEvidenceRefs got refs=%+v dropped=%d, want 1 ref / 3 dropped", refs, dropped)
	}

	// AuditPublicPayload must catch leaked canaries in nested structs.
	leaked := map[string]any{
		"nested": []any{
			map[string]any{"msg": "contact bob@corp.example for swm-12345"},
		},
	}
	if err := AuditPublicPayload(leaked); err == nil {
		t.Fatal("AuditPublicPayload failed to reject leaked email/swarm ID")
	}

	// ProjectDecision must sanitize unsafe DecisionID and ActionID into safe unique public tags.
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	snap := fixtures.FivePlusSixty.Cases[1].Snapshot.Clone()
	batch := fixtures.FivePlusSixty.Cases[1].ExpectedDecision
	batch.DecisionID = "swm-20261220-secret-decision-1"
	batch.Actions[0].ActionID = "conv:97608ef1-secret-action"

	store := NewStore(Config{})
	if err := store.RecordDecision(context.Background(), snap, batch); err != nil {
		t.Fatalf("RecordDecision with unsafe IDs: %v", err)
	}
	// Lookup works by both raw and sanitized DecisionID, and all public views pass strict audit.
	detail, ok := store.TurnDetail(batch.DecisionID)
	if !ok {
		t.Fatal("TurnDetail lookup by raw DecisionID failed")
	}
	if strings.Contains(detail.Card.DecisionID, "swm-") {
		t.Fatalf("Card.DecisionID leaked raw swarm ID: %q", detail.Card.DecisionID)
	}
	if detail.RedactedFields < 2 {
		t.Fatalf("expected >=2 redacted fields, got %d", detail.RedactedFields)
	}
	if err := store.AuditAllPublicViews(); err != nil {
		t.Fatalf("AuditAllPublicViews failed after redaction: %v", err)
	}
}
