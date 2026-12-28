package evidence

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func makeDistinctAggregateRecords(n int) []MemoriaAggregateRecord {
	classes := []contract.WorkClass{
		contract.WorkClassBuild,
		contract.WorkClassTest,
		contract.WorkClassVerification,
		contract.WorkClassExecWorker,
	}
	recs := make([]MemoriaAggregateRecord, 0, n)
	for i := 0; i < n; i++ {
		recs = append(recs, MemoriaAggregateRecord{
			WorkloadClass:         classes[i%len(classes)],
			PolicyVersion:         fmt.Sprintf("pol-v%03d", i/4),
			ProfileID:             fmt.Sprintf("prof-%03d", i),
			ObservedCount:         2,
			VerifiedProgressCount: 2,
			AcceptedOutputsTotal:  2,
		})
	}
	return recs
}

func TestL03SeparateOutcomeSnapshotLimits4MiBAnd256Records(t *testing.T) {
	// Guard against silent weakening or merging of Nectere's separate bounds.
	if MaxMemoriaSnapshotBytes != 4<<20 {
		t.Fatalf("MaxMemoriaSnapshotBytes = %d, want exact 4 MiB (%d)", MaxMemoriaSnapshotBytes, 4<<20)
	}
	if MaxMemoriaAggregateRecords != 256 {
		t.Fatalf("MaxMemoriaAggregateRecords = %d, want exact 256", MaxMemoriaAggregateRecords)
	}

	now := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	room := "turnloop-outcomes"
	dir := t.TempDir()
	policy := approvedPolicy(room)

	// 1. Exact 256 records (well under 4 MiB) MUST succeed across Validate,
	// PublishVerifiedSnapshot, and OpenPinnedOutcomeSnapshot.
	recs256 := makeDistinctAggregateRecords(MaxMemoriaAggregateRecords)
	exp256, err := PublishVerifiedSnapshot(dir, room, "", recs256, now, policy, nil)
	if err != nil {
		t.Fatalf("PublishVerifiedSnapshot(256 records) failed: %v", err)
	}
	if !exp256.Published || exp256.RecordCount != 256 {
		t.Fatalf("unexpected 256-record export: %+v", exp256)
	}
	if exp256.SnapshotBytes >= MaxMemoriaSnapshotBytes {
		t.Fatalf("256-record test snapshot unexpectedly hit byte cap: %d", exp256.SnapshotBytes)
	}
	pin256 := &contract.MemoriaPin{
		Room:          room,
		VersionSHA256: exp256.VersionSHA256,
		ObservedAt:    now,
		MaxAge:        time.Hour,
		Trusted:       true,
	}
	got256, res256 := OpenPinnedOutcomeSnapshot(fstest.MapFS{
		room + "/" + exp256.VersionSHA256 + ".json": {Data: mustReadFile(t, filepath.Join(dir, room, exp256.VersionSHA256+".json"))},
		room + "/current": {Data: []byte("corrupt-never-followed\n")},
	}, pin256, now)
	if res256.Abstained || !res256.Usable || res256.Reason != contract.ReasonOK || len(got256.Records) != 256 {
		t.Fatalf("OpenPinnedOutcomeSnapshot(256 records) failed: res=%+v records=%d", res256, len(got256.Records))
	}

	// 2. 257 records (well under 4 MiB) MUST fail independently of the 4 MiB cap.
	recs257 := makeDistinctAggregateRecords(MaxMemoriaAggregateRecords + 1)
	snap257 := MemoriaOutcomeSnapshot{
		Schema:            MemoriaExportSchema,
		Room:              room,
		GeneratedAtUTC:    now,
		ContainsForecasts: false,
		ContainsHeldOut:   false,
		Records:           recs257,
	}
	raw257, err := json.Marshal(snap257)
	if err != nil {
		t.Fatalf("marshal snap257: %v", err)
	}
	if len(raw257) >= MaxMemoriaSnapshotBytes {
		t.Fatalf("257-record payload unexpectedly exceeded 4 MiB (%d bytes); must test record cap independently", len(raw257))
	}
	if err := snap257.Validate(); !errors.Is(err, ErrTamperedSnapshot) {
		t.Fatalf("snap257.Validate() err = %v, want ErrTamperedSnapshot", err)
	}
	if _, err := PublishVerifiedSnapshot(dir, room, exp256.VersionSHA256, recs257, now, policy, nil); !errors.Is(err, ErrTamperedSnapshot) {
		t.Fatalf("PublishVerifiedSnapshot(257 records) err = %v, want ErrTamperedSnapshot", err)
	}
	sum257 := sha256.Sum256(raw257)
	hex257 := hex.EncodeToString(sum257[:])
	_, res257 := OpenPinnedOutcomeSnapshot(fstest.MapFS{
		room + "/" + hex257 + ".json": {Data: raw257},
	}, &contract.MemoriaPin{
		Room:          room,
		VersionSHA256: hex257,
		ObservedAt:    now,
		MaxAge:        time.Hour,
		Trusted:       true,
	}, now)
	if !res257.Abstained || res257.Usable || !res257.Tampered || res257.Reason != contract.ReasonMissingEvidence {
		t.Fatalf("OpenPinnedOutcomeSnapshot(257 records) = %+v, want abstained+tampered", res257)
	}
	if strings.Contains(res257.Detail, "exceeds size limit") {
		t.Fatalf("257-record failure must trip record validation, not byte limit: %+v", res257)
	}

	// 3. <= 256 records at exact 4 MiB (4<<20 bytes) vs 4 MiB + 1 bytes MUST prove
	// the byte cap fails independently of record count at exact boundary 4<<20.
	oneRecSnap := MemoriaOutcomeSnapshot{
		Schema:            MemoriaExportSchema,
		Room:              room,
		GeneratedAtUTC:    now,
		ContainsForecasts: false,
		ContainsHeldOut:   false,
		Records:           makeDistinctAggregateRecords(1),
	}
	baseRaw, err := json.Marshal(oneRecSnap)
	if err != nil {
		t.Fatalf("marshal oneRecSnap: %v", err)
	}

	// Exact 4 MiB payload (1 record, padded with spaces inside JSON): passes the
	// byte-size gate (4<<20) and reaches canonical check rather than size error.
	exact4MiB := make([]byte, MaxMemoriaSnapshotBytes)
	copy(exact4MiB, baseRaw[:len(baseRaw)-1])
	for i := len(baseRaw) - 1; i < len(exact4MiB)-1; i++ {
		exact4MiB[i] = ' '
	}
	exact4MiB[len(exact4MiB)-1] = '}'
	sumExact := sha256.Sum256(exact4MiB)
	hexExact := hex.EncodeToString(sumExact[:])
	_, resExact := OpenPinnedOutcomeSnapshot(fstest.MapFS{
		room + "/" + hexExact + ".json": {Data: exact4MiB},
	}, &contract.MemoriaPin{
		Room:          room,
		VersionSHA256: hexExact,
		ObservedAt:    now,
		MaxAge:        time.Hour,
		Trusted:       true,
	}, now)
	if !resExact.Abstained || !resExact.Tampered || resExact.Detail == "pinned memoria snapshot exceeds size limit" {
		t.Fatalf("exact 4 MiB payload should pass size gate and fail canonical check, got %+v", resExact)
	}

	// 4 MiB + 1 bytes (only 1 record): MUST fail specifically at the 4 MiB byte cap.
	over4MiB := append(bytes.Clone(exact4MiB[:len(exact4MiB)-1]), ' ', '}')
	if len(over4MiB) != MaxMemoriaSnapshotBytes+1 {
		t.Fatalf("over4MiB len = %d, want %d", len(over4MiB), MaxMemoriaSnapshotBytes+1)
	}
	sumOver := sha256.Sum256(over4MiB)
	hexOver := hex.EncodeToString(sumOver[:])
	_, resOver := OpenPinnedOutcomeSnapshot(fstest.MapFS{
		room + "/" + hexOver + ".json": {Data: over4MiB},
	}, &contract.MemoriaPin{
		Room:          room,
		VersionSHA256: hexOver,
		ObservedAt:    now,
		MaxAge:        time.Hour,
		Trusted:       true,
	}, now)
	if !resOver.Abstained || resOver.Usable || !resOver.Tampered || resOver.Detail != "pinned memoria snapshot exceeds size limit" {
		t.Fatalf("4 MiB + 1 byte payload = %+v, want exact size limit rejection", resOver)
	}
}

func TestL03TrustPurposeExpiryBoundaryAndMutableCurrentRefusal(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	room := "turnloop-outcomes"

	// 1. Purpose / CallerMemoria authority matrix.
	if err := contract.CheckCallerAuthority(contract.CallerMemoria, contract.OpAdvise); err != nil {
		t.Fatalf("CallerMemoria OpAdvise denied: %v", err)
	}
	for _, op := range []contract.AuthorityOperation{
		contract.OpAdmit,
		contract.OpCommitGrant,
		contract.OpConsumeStart,
		contract.OpSubmit,
	} {
		if err := contract.CheckCallerAuthority(contract.CallerMemoria, op); err == nil {
			t.Fatalf("CallerMemoria must be denied %s", op)
		}
	}

	// Policy purpose / room approval checks.
	pol := approvedPolicy(room)
	if err := pol.CheckPublishAllowed(room, MemoriaExportSchema); err != nil {
		t.Fatalf("approved room/schema failed: %v", err)
	}
	if err := pol.CheckPublishAllowed(room, "wrong/schema/v1"); !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("wrong schema err = %v, want ErrPermissionDenied", err)
	}
	if err := pol.CheckPublishAllowed("unapproved-room", MemoriaExportSchema); !errors.Is(err, ErrRoomNotApproved) {
		t.Fatalf("unapproved room err = %v, want ErrRoomNotApproved", err)
	}
	disabledPol := MemoriaPolicy{
		ApprovedRooms: map[string]RoomPermission{
			room: {AllowExport: false, AllowedSchemas: []string{MemoriaExportSchema}},
		},
	}
	if err := disabledPol.CheckPublishAllowed(room, MemoriaExportSchema); !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("disabled export err = %v, want ErrPermissionDenied", err)
	}

	// Build one valid canonical snapshot + deliberately hostile <room>/current.
	snap := MemoriaOutcomeSnapshot{
		Schema:            MemoriaExportSchema,
		Room:              room,
		GeneratedAtUTC:    now.Add(-time.Minute),
		ContainsForecasts: false,
		ContainsHeldOut:   false,
		Records:           makeDistinctAggregateRecords(2),
	}
	raw, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("marshal snap: %v", err)
	}
	sum := sha256.Sum256(raw)
	pinHex := hex.EncodeToString(sum[:])

	root := fstest.MapFS{
		room + "/" + pinHex + ".json": {Data: raw},
		room + "/current":             {Data: []byte("0000000000000000000000000000000000000000000000000000000000000000\n")},
	}

	// 2. Exact expiry boundary: age == MaxAge is usable; age == MaxAge + 1ns expires.
	maxAge := 10 * time.Minute
	atBoundary := &contract.MemoriaPin{
		Room:          room,
		VersionSHA256: pinHex,
		ObservedAt:    now.Add(-maxAge),
		MaxAge:        maxAge,
		Trusted:       true,
	}
	if _, res := OpenPinnedOutcomeSnapshot(root, atBoundary, now); res.Abstained || !res.Usable || res.Reason != contract.ReasonOK {
		t.Fatalf("pin at exact age==MaxAge should be usable, got %+v", res)
	}
	pastBoundary := &contract.MemoriaPin{
		Room:          room,
		VersionSHA256: pinHex,
		ObservedAt:    now.Add(-maxAge - time.Nanosecond),
		MaxAge:        maxAge,
		Trusted:       true,
	}
	if _, res := OpenPinnedOutcomeSnapshot(root, pastBoundary, now); !res.Abstained || res.Usable || res.Reason != contract.ReasonStaleAuthority {
		t.Fatalf("pin at age==MaxAge+1ns must expire with stale_authority, got %+v", res)
	}

	// 3. Complete fail-closed negative matrix (untrusted, zero/negative maxAge,
	// zero/future observedAt, mutable "current" pin, uppercase/non-64-hex pin,
	// blank/traversal room, missing pin, tied pin, forecast/held-out flags).
	cases := []struct {
		name       string
		pin        *contract.MemoriaPin
		wantReason contract.ReasonCode
	}{
		{name: "nil_missing", pin: nil, wantReason: contract.ReasonMissingEvidence},
		{name: "untrusted", pin: &contract.MemoriaPin{Room: room, VersionSHA256: pinHex, ObservedAt: now, MaxAge: time.Minute, Trusted: false}, wantReason: contract.ReasonMissingEvidence},
		{name: "zero_observed_at", pin: &contract.MemoriaPin{Room: room, VersionSHA256: pinHex, ObservedAt: time.Time{}, MaxAge: time.Minute, Trusted: true}, wantReason: contract.ReasonMissingEvidence},
		{name: "zero_max_age", pin: &contract.MemoriaPin{Room: room, VersionSHA256: pinHex, ObservedAt: now, MaxAge: 0, Trusted: true}, wantReason: contract.ReasonMissingEvidence},
		{name: "negative_max_age", pin: &contract.MemoriaPin{Room: room, VersionSHA256: pinHex, ObservedAt: now, MaxAge: -time.Second, Trusted: true}, wantReason: contract.ReasonMissingEvidence},
		{name: "future_observed_at", pin: &contract.MemoriaPin{Room: room, VersionSHA256: pinHex, ObservedAt: now.Add(time.Nanosecond), MaxAge: time.Minute, Trusted: true}, wantReason: contract.ReasonStaleAuthority},
		{name: "mutable_current_pin_refused", pin: &contract.MemoriaPin{Room: room, VersionSHA256: "current", ObservedAt: now, MaxAge: time.Minute, Trusted: true}, wantReason: contract.ReasonMissingEvidence},
		{name: "uppercase_hex_pin_refused", pin: &contract.MemoriaPin{Room: room, VersionSHA256: strings.ToUpper(pinHex), ObservedAt: now, MaxAge: time.Minute, Trusted: true}, wantReason: contract.ReasonMissingEvidence},
		{name: "short_hex_pin_refused", pin: &contract.MemoriaPin{Room: room, VersionSHA256: pinHex[:63], ObservedAt: now, MaxAge: time.Minute, Trusted: true}, wantReason: contract.ReasonMissingEvidence},
		{name: "blank_room", pin: &contract.MemoriaPin{Room: "", VersionSHA256: pinHex, ObservedAt: now, MaxAge: time.Minute, Trusted: true}, wantReason: contract.ReasonMissingEvidence},
		{name: "traversal_room", pin: &contract.MemoriaPin{Room: "../escape", VersionSHA256: pinHex, ObservedAt: now, MaxAge: time.Minute, Trusted: true}, wantReason: contract.ReasonMissingEvidence},
		{name: "tied_abstains_no_change", pin: &contract.MemoriaPin{Room: room, VersionSHA256: pinHex, ObservedAt: now, MaxAge: time.Minute, Trusted: true, Tied: true}, wantReason: contract.ReasonNoChange},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, res := OpenPinnedOutcomeSnapshot(root, tc.pin, now)
			if !res.Abstained || res.Usable || res.Reason != tc.wantReason {
				t.Fatalf("case %s: got %+v, want Abstained=true Reason=%s", tc.name, res, tc.wantReason)
			}
		})
	}

	// Held-out flag inside a snapshot MUST also be rejected fail-closed.
	heldOutSnap := snap
	heldOutSnap.ContainsHeldOut = true
	hoRaw, _ := json.Marshal(heldOutSnap)
	hoSum := sha256.Sum256(hoRaw)
	hoHex := hex.EncodeToString(hoSum[:])
	_, hoRes := OpenPinnedOutcomeSnapshot(fstest.MapFS{
		room + "/" + hoHex + ".json": {Data: hoRaw},
	}, &contract.MemoriaPin{Room: room, VersionSHA256: hoHex, ObservedAt: now, MaxAge: time.Hour, Trusted: true}, now)
	if !hoRes.Abstained || !hoRes.Tampered {
		t.Fatalf("held-out snapshot must be rejected as tampered, got %+v", hoRes)
	}
}

func TestL03AdviceFenceStoreCommitPartitionAuditAndRestart(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 30, 0, 0, time.UTC)
	storePath := filepath.Join(t.TempDir(), "advice_fence.json")
	store, err := OpenAdviceFenceStore(storePath)
	if err != nil {
		t.Fatalf("OpenAdviceFenceStore: %v", err)
	}

	pinA1 := strings.Repeat("a", 64)
	pinA2 := strings.Repeat("b", 64)
	pinB1 := strings.Repeat("c", 64)
	pinA1Rebuild := strings.Repeat("d", 64)
	evDigest := strings.Repeat("e", 64)
	remoteDigest := strings.Repeat("f", 64)

	keyA1 := BranchAdviceKey{Tenant: "tenant-1", Scope: "alpha", BranchID: "alpha-b1"}
	keyA2 := BranchAdviceKey{Tenant: "tenant-1", Scope: "alpha", BranchID: "alpha-b2"}
	keyB1 := BranchAdviceKey{Tenant: "tenant-1", Scope: "beta", BranchID: "beta-b1"}

	for _, b := range []BranchAdviceBinding{
		{
			Key:                keyA1,
			Room:               "alpha-advice",
			ObservedGeneration: 1,
			AdvisoryGeneration: 1,
			PolicyVersion:      "policy-v1",
			DecisionID:         "dec-alpha-b1-g1",
			AdvicePinSHA256:    pinA1,
			ClaimRevisions:     map[string]uint64{"alpha-root": 1, "alpha-join": 1, "alpha-b1": 1},
		},
		{
			Key:                keyA2,
			Room:               "alpha-advice",
			ObservedGeneration: 1,
			AdvisoryGeneration: 1,
			PolicyVersion:      "policy-v1",
			DecisionID:         "dec-alpha-b2-g1",
			AdvicePinSHA256:    pinA2,
			ClaimRevisions:     map[string]uint64{"alpha-root": 1, "alpha-join": 1, "alpha-b2": 1},
		},
		{
			Key:                keyB1,
			Room:               "beta-advice",
			ObservedGeneration: 1,
			AdvisoryGeneration: 1,
			PolicyVersion:      "policy-v1",
			DecisionID:         "dec-beta-b1-g1",
			AdvicePinSHA256:    pinB1,
			ClaimRevisions:     map[string]uint64{"beta-root": 1, "beta-b1": 1},
		},
	} {
		if err := store.RegisterBranch(b); err != nil {
			t.Fatalf("RegisterBranch(%+v): %v", b.Key, err)
		}
		if err := store.RecordDecisionAudit(DecisionAuditRecord{
			AuditID:            "audit-" + b.DecisionID,
			Key:                b.Key,
			DecisionID:         b.DecisionID,
			SlotID:             "slot-" + b.Key.BranchID + "-1",
			ObservedGeneration: b.ObservedGeneration,
			AdvisoryGeneration: b.AdvisoryGeneration,
			PolicyVersion:      b.PolicyVersion,
			AdvicePinSHA256:    b.AdvicePinSHA256,
			ClaimRevisions:     b.ClaimRevisions,
			RecordedAtUTC:      now,
		}); err != nil {
			t.Fatalf("RecordDecisionAudit(%s): %v", b.DecisionID, err)
		}
	}

	// Host commit: correct alpha-root under a remote partition.
	commitRes, err := store.ApplyCorrectionCommit(CorrectionCommitRequest{
		IntentID:                "intent-alpha-1",
		Tenant:                  "tenant-1",
		Scope:                   "alpha",
		SourceClaimID:           "alpha-root",
		AffectedClaims:          []string{"alpha-left", "alpha-right", "alpha-join", "alpha-b1", "alpha-b2"},
		PriorRevision:           1,
		CurrentRevision:         2,
		EvidenceDigest:          evDigest,
		EventumEventID:          "prov.0001",
		Reason:                  "alpha_source_corrected",
		RemoteSourceUnavailable: true,
		PartitionReason:         "remote_peer_partitioned",
		OccurredAtUTC:           now.Add(time.Minute),
	})
	if err != nil {
		t.Fatalf("ApplyCorrectionCommit: %v", err)
	}
	if commitRes.ClaimedInstantCrossHostInvalidation {
		t.Fatal("partitioned host commit must NEVER claim instantaneous cross-host invalidation")
	}
	if !commitRes.PartitionUncertainty {
		t.Fatal("expected PartitionUncertainty=true on remote unavailable source")
	}
	if len(commitRes.FencedBranches) != 2 || len(commitRes.UntouchedBranches) != 1 || commitRes.UntouchedBranches[0] != keyB1 {
		t.Fatalf("unexpected fence isolation: fenced=%+v untouched=%+v", commitRes.FencedBranches, commitRes.UntouchedBranches)
	}

	// Discard in-memory store and reopen from disk to prove durable restart recovery.
	reopened, err := OpenAdviceFenceStore(storePath)
	if err != nil {
		t.Fatalf("reopen AdviceFenceStore: %v", err)
	}
	if pending := reopened.PendingIntents(); len(pending) != 1 || pending[0].IntentID != "intent-alpha-1" {
		t.Fatalf("expected 1 pending durable notify intent after restart, got %+v", pending)
	}

	// Fenced/partitioned alpha-b1 MUST abstain fail-closed (no silent last-known-good).
	checkA1 := reopened.CheckBranchAdvice(keyA1, &contract.MemoriaPin{
		Room: "alpha-advice", VersionSHA256: pinA1, ObservedAt: now, MaxAge: time.Hour, Trusted: true,
	}, now.Add(2*time.Minute))
	if !checkA1.Abstained || checkA1.Usable {
		t.Fatalf("fenced/partitioned alpha-b1 must abstain fail-closed, got %+v", checkA1)
	}

	// Unrelated beta-b1 MUST remain usable with zero refreshes.
	checkB1 := reopened.CheckBranchAdvice(keyB1, &contract.MemoriaPin{
		Room: "beta-advice", VersionSHA256: pinB1, ObservedAt: now, MaxAge: time.Hour, Trusted: true,
	}, now.Add(2*time.Minute))
	if checkB1.Abstained || !checkB1.Usable || checkB1.Reason != contract.ReasonOK {
		t.Fatalf("unrelated beta-b1 must stay usable, got %+v", checkB1)
	}
	betaBinding, _ := reopened.Branch(keyB1)
	if betaBinding.RefreshCount != 0 || betaBinding.Fenced {
		t.Fatalf("beta-b1 must have 0 refreshes and remain unfenced: %+v", betaBinding)
	}

	// Reapproval without verified remote version MUST fail closed while partitioned.
	a1Branch, ok := reopened.Branch(keyA1)
	if !ok || a1Branch.CorrectionHeadSHA256 == "" {
		t.Fatalf("expected correction head recorded for alpha-b1 after restart, got ok=%v branch=%+v", ok, a1Branch)
	}
	headA1 := a1Branch.CorrectionHeadSHA256
	err = reopened.ReapproveBranch(BranchReapprovalRequest{
		Key:                    keyA1,
		ObservedGeneration:     2,
		AdvisoryGeneration:     2,
		PolicyVersion:          "policy-v1",
		DecisionID:             "dec-alpha-b1-g2",
		AdvicePinSHA256:        pinA1Rebuild,
		ClaimRevisions:         map[string]uint64{"alpha-root": 2, "alpha-join": 2, "alpha-b1": 2},
		ExpectedCorrectionHead: headA1,
		RemoteSourceVerified:   false,
		RequiredInputsVerified: true,
	})
	if !errors.Is(err, ErrRemoteSourcePartitioned) {
		t.Fatalf("reapproval without remote verification err = %v, want ErrRemoteSourcePartitioned", err)
	}

	// Reapproval with an arbitrary 64-hex digest not matching the bound correction digest MUST fail closed.
	err = reopened.ReapproveBranch(BranchReapprovalRequest{
		Key:                    keyA1,
		ObservedGeneration:     2,
		AdvisoryGeneration:     2,
		PolicyVersion:          "policy-v1",
		DecisionID:             "dec-alpha-b1-wrongdig",
		AdvicePinSHA256:        pinA1Rebuild,
		ClaimRevisions:         map[string]uint64{"alpha-root": 2, "alpha-join": 2, "alpha-b1": 2},
		ExpectedCorrectionHead: headA1,
		RemoteSourceVerified:   true,
		RemoteVersionDigest:    remoteDigest,
		RequiredInputsVerified: true,
	})
	if !errors.Is(err, ErrRemoteSourcePartitioned) {
		t.Fatalf("reapproval with mismatched remote digest err = %v, want ErrRemoteSourcePartitioned", err)
	}

	// Reapproval with verified remote version at gen 1 (rollback) MUST fail.
	err = reopened.ReapproveBranch(BranchReapprovalRequest{
		Key:                    keyA1,
		ObservedGeneration:     2,
		AdvisoryGeneration:     1,
		PolicyVersion:          "policy-v1",
		DecisionID:             "dec-alpha-b1-rollback",
		AdvicePinSHA256:        pinA1Rebuild,
		ClaimRevisions:         map[string]uint64{"alpha-root": 2, "alpha-join": 2, "alpha-b1": 2},
		ExpectedCorrectionHead: headA1,
		RemoteSourceVerified:   true,
		RemoteVersionDigest:    evDigest,
		RequiredInputsVerified: true,
	})
	if !errors.Is(err, ErrFenceRollback) {
		t.Fatalf("rollback reapproval err = %v, want ErrFenceRollback", err)
	}

	// Reapproval with verified remote version bound to current head and gen 2 succeeds; old audit preserved.
	if err := reopened.ReapproveBranch(BranchReapprovalRequest{
		Key:                    keyA1,
		ObservedGeneration:     2,
		AdvisoryGeneration:     2,
		PolicyVersion:          "policy-v1",
		DecisionID:             "dec-alpha-b1-g2",
		AdvicePinSHA256:        pinA1Rebuild,
		ClaimRevisions:         map[string]uint64{"alpha-root": 2, "alpha-join": 2, "alpha-b1": 2},
		ExpectedCorrectionHead: headA1,
		RemoteSourceVerified:   true,
		RemoteVersionDigest:    evDigest,
		RequiredInputsVerified: true,
	}); err != nil {
		t.Fatalf("verified reapproval failed: %v", err)
	}
	if err := reopened.MarkIntentDelivered("intent-alpha-1"); err != nil {
		t.Fatalf("MarkIntentDelivered: %v", err)
	}
	if err := reopened.MarkIntentAcknowledged("intent-alpha-1"); err != nil {
		t.Fatalf("MarkIntentAcknowledged: %v", err)
	}
	if pending := reopened.PendingIntents(); len(pending) != 0 {
		t.Fatalf("expected 0 pending intents after ack, got %+v", pending)
	}

	// Old decision and old support remain intact and marked historical for audit.
	audits := reopened.HistoricalDecisions()
	if len(audits) != 3 {
		t.Fatalf("expected 3 preserved audits, got %d", len(audits))
	}
	foundA1 := false
	for _, a := range audits {
		if a.DecisionID == "dec-alpha-b1-g1" {
			foundA1 = true
			if !a.Historical || a.AdvicePinSHA256 != pinA1 || a.ClaimRevisions["alpha-root"] != 1 {
				t.Fatalf("original alpha-b1 audit was mutated: %+v", a)
			}
		}
		if a.DecisionID == "dec-beta-b1-g1" && a.Historical {
			t.Fatalf("unrelated beta audit should not be marked historical: %+v", a)
		}
	}
	if !foundA1 {
		t.Fatal("original alpha-b1 audit record missing")
	}
}

func TestL03AdviceFenceStoreClaimFloorsEnforcedAcrossReopen(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 45, 0, 0, time.UTC)
	key := BranchAdviceKey{Tenant: "tenant-1", Scope: "alpha", BranchID: "alpha-b1"}
	pinG1 := strings.Repeat("1", 64)
	pinG2 := strings.Repeat("2", 64)
	digA2 := strings.Repeat("a", 64)

	cases := []struct {
		name      string
		initFloor map[string]uint64
		stripDisk bool
	}{
		{name: "nil_min_claim_revisions", initFloor: nil},
		{name: "nonnil_empty_min_claim_revisions", initFloor: map[string]uint64{}},
		{name: "partial_lower_min_claim_revisions", initFloor: map[string]uint64{"A": 1, "B": 2}},
		{name: "persisted_empty_min_claim_revisions_on_disk", initFloor: nil, stripDisk: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			storePath := filepath.Join(t.TempDir(), "advice_fence.json")
			store, err := OpenAdviceFenceStore(storePath)
			if err != nil {
				t.Fatalf("OpenAdviceFenceStore: %v", err)
			}
			if err := store.RegisterBranch(BranchAdviceBinding{
				Key:                key,
				Room:               "alpha-advice",
				ObservedGeneration: 1,
				AdvisoryGeneration: 1,
				PolicyVersion:      "policy-v1",
				DecisionID:         "dec-alpha-g1",
				AdvicePinSHA256:    pinG1,
				ClaimRevisions:     map[string]uint64{"A": 1, "B": 9},
				MinClaimRevisions:  tc.initFloor,
			}); err != nil {
				t.Fatalf("RegisterBranch: %v", err)
			}

			gotInit, ok := store.Branch(key)
			if !ok || gotInit.MinClaimRevisions["A"] != 1 || gotInit.MinClaimRevisions["B"] != 9 {
				t.Fatalf("normalized initial floors = %+v, want {A:1, B:9}", gotInit.MinClaimRevisions)
			}

			commitRes, err := store.ApplyCorrectionCommit(CorrectionCommitRequest{
				IntentID:        "intent-a-2",
				Tenant:          "tenant-1",
				Scope:           "alpha",
				SourceClaimID:   "A",
				PriorRevision:   1,
				CurrentRevision: 2,
				EvidenceDigest:  digA2,
				EventumEventID:  "ev.a.2",
				Reason:          "source_a_corrected",
				OccurredAtUTC:   now.Add(time.Minute),
			})
			if err != nil {
				t.Fatalf("ApplyCorrectionCommit: %v", err)
			}
			if len(commitRes.BranchHeads) != 1 {
				t.Fatalf("expected 1 branch head, got %+v", commitRes.BranchHeads)
			}
			head := commitRes.BranchHeads[0].CorrectionHeadSHA256

			if tc.stripDisk {
				// Simulate a legacy/corrupted persisted file missing min_claim_revisions
				// to verify reopen normalizes floors directly from claim_revisions + source_heads.
				raw := mustReadFile(t, storePath)
				var st persistedAdviceFenceState
				if err := json.Unmarshal(raw, &st); err != nil {
					t.Fatalf("unmarshal persisted state: %v", err)
				}
				b := st.Branches[key.canonical()]
				b.MinClaimRevisions = map[string]uint64{}
				st.Branches[key.canonical()] = b
				rewritten, err := json.Marshal(st)
				if err != nil {
					t.Fatalf("marshal rewritten state: %v", err)
				}
				if err := os.WriteFile(storePath, rewritten, 0o640); err != nil {
					t.Fatalf("rewrite persisted state: %v", err)
				}
			}

			// Reopen from disk and verify regressing B, omitted B, and stale A all fail closed.
			reopened, err := OpenAdviceFenceStore(storePath)
			if err != nil {
				t.Fatalf("reopen AdviceFenceStore: %v", err)
			}

			for _, bad := range []struct {
				label  string
				claims map[string]uint64
			}{
				{label: "regressing_B", claims: map[string]uint64{"A": 2, "B": 1}},
				{label: "omitted_B", claims: map[string]uint64{"A": 2}},
				{label: "stale_A", claims: map[string]uint64{"A": 1, "B": 9}},
			} {
				err := reopened.ReapproveBranch(BranchReapprovalRequest{
					Key:                    key,
					ObservedGeneration:     2,
					AdvisoryGeneration:     2,
					PolicyVersion:          "policy-v1",
					DecisionID:             "dec-alpha-" + bad.label,
					AdvicePinSHA256:        pinG2,
					ClaimRevisions:         bad.claims,
					ExpectedCorrectionHead: head,
					RequiredInputsVerified: true,
				})
				if !errors.Is(err, ErrFenceRollback) {
					t.Fatalf("%s reapproval err = %v, want ErrFenceRollback", bad.label, err)
				}
			}

			// Branch MUST remain fenced and abstain fail-closed after rejected attempts.
			chk := reopened.CheckBranchAdvice(key, &contract.MemoriaPin{
				Room: "alpha-advice", VersionSHA256: pinG1, ObservedAt: now, MaxAge: time.Hour, Trusted: true,
			}, now.Add(2*time.Minute))
			if !chk.Abstained || chk.Usable {
				t.Fatalf("branch should remain fenced after rejected rollbacks, got %+v", chk)
			}

			// Reopen again and reapprove with complete non-regressing revisions {A:2, B:9}.
			reopened2, err := OpenAdviceFenceStore(storePath)
			if err != nil {
				t.Fatalf("second reopen AdviceFenceStore: %v", err)
			}
			if err := reopened2.ReapproveBranch(BranchReapprovalRequest{
				Key:                    key,
				ObservedGeneration:     2,
				AdvisoryGeneration:     2,
				PolicyVersion:          "policy-v1",
				DecisionID:             "dec-alpha-g2",
				AdvicePinSHA256:        pinG2,
				ClaimRevisions:         map[string]uint64{"A": 2, "B": 9},
				ExpectedCorrectionHead: head,
				RequiredInputsVerified: true,
			}); err != nil {
				t.Fatalf("valid reapproval failed: %v", err)
			}

			reopened3, err := OpenAdviceFenceStore(storePath)
			if err != nil {
				t.Fatalf("third reopen AdviceFenceStore: %v", err)
			}
			finalB, ok := reopened3.Branch(key)
			if !ok || finalB.Fenced || finalB.ClaimRevisions["A"] != 2 || finalB.ClaimRevisions["B"] != 9 ||
				finalB.MinClaimRevisions["A"] != 2 || finalB.MinClaimRevisions["B"] != 9 {
				t.Fatalf("unexpected persisted branch after valid reapproval: ok=%v branch=%+v", ok, finalB)
			}
		})
	}
}

func TestL03AdviceFenceStoreStaleProofAfterTwoCorrectionsAcrossReopen(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 50, 0, 0, time.UTC)
	key := BranchAdviceKey{Tenant: "tenant-1", Scope: "alpha", BranchID: "alpha-b1"}
	pinG1 := strings.Repeat("1", 64)
	pinG2 := strings.Repeat("2", 64)
	dig1 := strings.Repeat("a", 64)
	dig2 := strings.Repeat("b", 64)
	bogusDig := strings.Repeat("f", 64)

	runTwoCorrectionFlow := func(t *testing.T, secondRemoteUnavailable bool) {
		t.Helper()
		storePath := filepath.Join(t.TempDir(), "advice_fence.json")
		store, err := OpenAdviceFenceStore(storePath)
		if err != nil {
			t.Fatalf("OpenAdviceFenceStore: %v", err)
		}
		if err := store.RegisterBranch(BranchAdviceBinding{
			Key:                key,
			Room:               "alpha-advice",
			ObservedGeneration: 1,
			AdvisoryGeneration: 1,
			PolicyVersion:      "policy-v1",
			DecisionID:         "dec-alpha-g1",
			AdvicePinSHA256:    pinG1,
			ClaimRevisions:     map[string]uint64{"A": 1, "B": 9},
			MinClaimRevisions:  map[string]uint64{},
		}); err != nil {
			t.Fatalf("RegisterBranch: %v", err)
		}

		// Correction #1 for source A under remote partition (rev 1 -> 2, dig1).
		c1, err := store.ApplyCorrectionCommit(CorrectionCommitRequest{
			IntentID:                "intent-a-corr-1",
			Tenant:                  "tenant-1",
			Scope:                   "alpha",
			SourceClaimID:           "A",
			PriorRevision:           1,
			CurrentRevision:         2,
			EvidenceDigest:          dig1,
			EventumEventID:          "ev.a.2",
			Reason:                  "source_a_corr_1",
			RemoteSourceUnavailable: true,
			PartitionReason:         "remote_peer_partitioned",
			OccurredAtUTC:           now.Add(time.Minute),
		})
		if err != nil {
			t.Fatalf("ApplyCorrectionCommit #1: %v", err)
		}
		head1 := c1.BranchHeads[0].CorrectionHeadSHA256

		// Reopen from disk before correction #2 arrives.
		store2, err := OpenAdviceFenceStore(storePath)
		if err != nil {
			t.Fatalf("reopen #1: %v", err)
		}

		// Correction #2 for the SAME source A (rev 2 -> 3, dig2).
		c2, err := store2.ApplyCorrectionCommit(CorrectionCommitRequest{
			IntentID:                "intent-a-corr-2",
			Tenant:                  "tenant-1",
			Scope:                   "alpha",
			SourceClaimID:           "A",
			PriorRevision:           2,
			CurrentRevision:         3,
			EvidenceDigest:          dig2,
			EventumEventID:          "ev.a.3",
			Reason:                  "source_a_corr_2",
			RemoteSourceUnavailable: secondRemoteUnavailable,
			PartitionReason:         "remote_peer_partitioned_2",
			OccurredAtUTC:           now.Add(2 * time.Minute),
		})
		if err != nil {
			t.Fatalf("ApplyCorrectionCommit #2: %v", err)
		}
		head2 := c2.BranchHeads[0].CorrectionHeadSHA256
		if head2 == head1 {
			t.Fatalf("expected distinct correction head after second correction, got identical %s", head2)
		}

		// Out-of-order stale correction for A (rev 1 -> 2) MUST be rejected and never downgrade head.
		if _, err := store2.ApplyCorrectionCommit(CorrectionCommitRequest{
			IntentID:                "intent-a-late-downgrade",
			Tenant:                  "tenant-1",
			Scope:                   "alpha",
			SourceClaimID:           "A",
			PriorRevision:           1,
			CurrentRevision:         2,
			EvidenceDigest:          dig1,
			EventumEventID:          "ev.a.late",
			Reason:                  "late_out_of_order",
			RemoteSourceUnavailable: true,
			OccurredAtUTC:           now.Add(3 * time.Minute),
		}); !errors.Is(err, ErrFenceRollback) {
			t.Fatalf("out-of-order regressing correction err = %v, want ErrFenceRollback", err)
		}

		// Reopen from disk again before attempting reapprovals.
		reopened, err := OpenAdviceFenceStore(storePath)
		if err != nil {
			t.Fatalf("reopen #2: %v", err)
		}

		// Replaying initial g1 RegisterBranch after partition/reopen MUST fail closed
		// without clearing fence, partition, correction head, floors, or pending intents.
		if err := reopened.RegisterBranch(BranchAdviceBinding{
			Key:                key,
			Room:               "alpha-advice",
			ObservedGeneration: 1,
			AdvisoryGeneration: 1,
			PolicyVersion:      "policy-v1",
			DecisionID:         "dec-alpha-g1",
			AdvicePinSHA256:    pinG1,
			ClaimRevisions:     map[string]uint64{"A": 1, "B": 9},
			MinClaimRevisions:  map[string]uint64{},
		}); !errors.Is(err, ErrInvalidFenceInput) {
			t.Fatalf("stale g1 RegisterBranch after partition/reopen err = %v, want ErrInvalidFenceInput", err)
		}
		if bAfterDup, ok := reopened.Branch(key); !ok || !bAfterDup.Fenced || !bAfterDup.Partitioned ||
			bAfterDup.CorrectionHeadSHA256 != head2 || bAfterDup.MinClaimRevisions["A"] != 3 || bAfterDup.MinClaimRevisions["B"] != 9 ||
			len(reopened.PendingIntents()) != 2 {
			t.Fatalf("stale RegisterBranch mutated fenced/partitioned state: ok=%v branch=%+v intents=%d", ok, bAfterDup, len(reopened.PendingIntents()))
		}

		// Every stale or unbound remote proof MUST be rejected fail-closed.
		staleProofs := []struct {
			name   string
			head   string
			digest string
		}{
			{name: "stale_head1_and_stale_dig1", head: head1, digest: dig1},
			{name: "current_head2_with_stale_dig1", head: head2, digest: dig1},
			{name: "stale_head1_with_current_dig2", head: head1, digest: dig2},
			{name: "omitted_head_with_current_dig2", head: "", digest: dig2},
			{name: "current_head2_with_arbitrary_hex", head: head2, digest: bogusDig},
		}
		for _, sp := range staleProofs {
			err := reopened.ReapproveBranch(BranchReapprovalRequest{
				Key:                    key,
				ObservedGeneration:     2,
				AdvisoryGeneration:     2,
				PolicyVersion:          "policy-v1",
				DecisionID:             "dec-stale-" + sp.name,
				AdvicePinSHA256:        pinG2,
				ClaimRevisions:         map[string]uint64{"A": 3, "B": 9},
				ExpectedCorrectionHead: sp.head,
				RemoteSourceVerified:   true,
				RemoteVersionDigest:    sp.digest,
				RequiredInputsVerified: true,
			})
			if !errors.Is(err, ErrRemoteSourcePartitioned) {
				t.Fatalf("stale proof %s err = %v, want ErrRemoteSourcePartitioned", sp.name, err)
			}
		}

		// Even with current proof (head2, dig2), stale A, regressing B, or omitted B MUST fail.
		for _, badClaims := range []struct {
			name   string
			claims map[string]uint64
		}{
			{name: "stale_A_rev2", claims: map[string]uint64{"A": 2, "B": 9}},
			{name: "regressing_B_rev1", claims: map[string]uint64{"A": 3, "B": 1}},
			{name: "omitted_B", claims: map[string]uint64{"A": 3}},
		} {
			err := reopened.ReapproveBranch(BranchReapprovalRequest{
				Key:                    key,
				ObservedGeneration:     2,
				AdvisoryGeneration:     2,
				PolicyVersion:          "policy-v1",
				DecisionID:             "dec-bad-" + badClaims.name,
				AdvicePinSHA256:        pinG2,
				ClaimRevisions:         badClaims.claims,
				ExpectedCorrectionHead: head2,
				RemoteSourceVerified:   true,
				RemoteVersionDigest:    dig2,
				RequiredInputsVerified: true,
			})
			if !errors.Is(err, ErrFenceRollback) {
				t.Fatalf("bad claims %s err = %v, want ErrFenceRollback", badClaims.name, err)
			}
		}

		// Branch MUST still abstain while partitioned/fenced.
		if chk := reopened.CheckBranchAdvice(key, &contract.MemoriaPin{
			Room: "alpha-advice", VersionSHA256: pinG1, ObservedAt: now, MaxAge: time.Hour, Trusted: true,
		}, now.Add(4*time.Minute)); !chk.Abstained || chk.Usable {
			t.Fatalf("expected abstention while partitioned/fenced, got %+v", chk)
		}

		// Valid proof bound to current correction head2 + dig2 + {A:3, B:9} succeeds!
		if err := reopened.ReapproveBranch(BranchReapprovalRequest{
			Key:                    key,
			ObservedGeneration:     2,
			AdvisoryGeneration:     2,
			PolicyVersion:          "policy-v1",
			DecisionID:             "dec-alpha-g2-valid",
			AdvicePinSHA256:        pinG2,
			ClaimRevisions:         map[string]uint64{"A": 3, "B": 9},
			ExpectedCorrectionHead: head2,
			RemoteSourceVerified:   true,
			RemoteVersionDigest:    dig2,
			RequiredInputsVerified: true,
		}); err != nil {
			t.Fatalf("valid current-head reapproval failed: %v", err)
		}

		// Reopen after reapproval and verify durable cleared state bound to head2 + dig2.
		reopenedFinal, err := OpenAdviceFenceStore(storePath)
		if err != nil {
			t.Fatalf("reopen final: %v", err)
		}
		bFinal, ok := reopenedFinal.Branch(key)
		if !ok || bFinal.Fenced || bFinal.Partitioned || !bFinal.RemoteVerified ||
			bFinal.RemoteVersionDigest != dig2 || bFinal.VerifiedCorrectionHeadSHA256 != head2 ||
			bFinal.ClaimRevisions["A"] != 3 || bFinal.ClaimRevisions["B"] != 9 {
			t.Fatalf("unexpected final branch binding: ok=%v branch=%+v", ok, bFinal)
		}
		if chk := reopenedFinal.CheckBranchAdvice(key, &contract.MemoriaPin{
			Room: "alpha-advice", VersionSHA256: pinG2, ObservedAt: now.Add(4 * time.Minute), MaxAge: time.Hour, Trusted: true,
		}, now.Add(5*time.Minute)); chk.Abstained || !chk.Usable {
			t.Fatalf("expected usable advice after verified reapproval, got %+v", chk)
		}
	}

	t.Run("two_partitioned_corrections_same_source", func(t *testing.T) {
		runTwoCorrectionFlow(t, true)
	})
	t.Run("partitioned_then_local_second_correction_same_source", func(t *testing.T) {
		runTwoCorrectionFlow(t, false)
	})

	t.Run("concurrent_second_correction_invalidates_inflight_proof", func(t *testing.T) {
		store, err := OpenAdviceFenceStore("")
		if err != nil {
			t.Fatalf("OpenAdviceFenceStore: %v", err)
		}
		if err := store.RegisterBranch(BranchAdviceBinding{
			Key:                key,
			Room:               "alpha-advice",
			ObservedGeneration: 1,
			AdvisoryGeneration: 1,
			PolicyVersion:      "policy-v1",
			DecisionID:         "dec-conc-g1",
			AdvicePinSHA256:    pinG1,
			ClaimRevisions:     map[string]uint64{"A": 1, "B": 9},
			MinClaimRevisions:  map[string]uint64{},
		}); err != nil {
			t.Fatalf("RegisterBranch: %v", err)
		}
		c1, err := store.ApplyCorrectionCommit(CorrectionCommitRequest{
			IntentID:                "conc-intent-1",
			Tenant:                  "tenant-1",
			Scope:                   "alpha",
			SourceClaimID:           "A",
			PriorRevision:           1,
			CurrentRevision:         2,
			EvidenceDigest:          dig1,
			EventumEventID:          "conc.ev.2",
			RemoteSourceUnavailable: true,
			OccurredAtUTC:           now,
		})
		if err != nil {
			t.Fatalf("ApplyCorrectionCommit #1: %v", err)
		}
		head1 := c1.BranchHeads[0].CorrectionHeadSHA256

		start := make(chan struct{})
		var wg sync.WaitGroup
		var reappErr, corr2Err error
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			reappErr = store.ReapproveBranch(BranchReapprovalRequest{
				Key:                    key,
				ObservedGeneration:     2,
				AdvisoryGeneration:     2,
				PolicyVersion:          "policy-v1",
				DecisionID:             "dec-conc-g2",
				AdvicePinSHA256:        pinG2,
				ClaimRevisions:         map[string]uint64{"A": 2, "B": 9},
				ExpectedCorrectionHead: head1,
				RemoteSourceVerified:   true,
				RemoteVersionDigest:    dig1,
				RequiredInputsVerified: true,
			})
		}()
		go func() {
			defer wg.Done()
			<-start
			_, corr2Err = store.ApplyCorrectionCommit(CorrectionCommitRequest{
				IntentID:                "conc-intent-2",
				Tenant:                  "tenant-1",
				Scope:                   "alpha",
				SourceClaimID:           "A",
				PriorRevision:           2,
				CurrentRevision:         3,
				EvidenceDigest:          dig2,
				EventumEventID:          "conc.ev.3",
				RemoteSourceUnavailable: true,
				OccurredAtUTC:           now.Add(time.Second),
			})
		}()
		close(start)
		wg.Wait()

		if corr2Err != nil {
			t.Fatalf("concurrent correction #2 failed: %v", corr2Err)
		}
		// Regardless of lock acquisition order:
		// - If correction #2 won the lock first, reapproval #1 MUST fail with ErrRemoteSourcePartitioned.
		// - If reapproval #1 won first, correction #2 immediately re-fenced & re-partitioned the branch.
		// In BOTH linearizations the branch MUST end fenced, partitioned, and unverified at rev 3!
		if reappErr != nil && !errors.Is(reappErr, ErrRemoteSourcePartitioned) {
			t.Fatalf("unexpected concurrent reapproval error: %v", reappErr)
		}
		b, ok := store.Branch(key)
		if !ok || !b.Fenced || !b.Partitioned || b.RemoteVerified || b.MinClaimRevisions["A"] != 3 || b.MinClaimRevisions["B"] != 9 {
			t.Fatalf("branch must end fenced/partitioned at {A:3,B:9} regardless of interleaving, got ok=%v branch=%+v", ok, b)
		}
	})
}

func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return b
}
