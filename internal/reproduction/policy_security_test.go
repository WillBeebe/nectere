package reproduction

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/speculum"
)

func buildCustomCapsuleZIP(t *testing.T, sealer testIdentity, files map[string][]byte, manifest CapsuleManifest, now time.Time) []byte {
	t.Helper()
	// Recompute entries metadata and tree_sha256 deterministically.
	for i := range manifest.Entries {
		e := &manifest.Entries[i]
		if !e.Redacted && !e.Encrypted {
			if raw, ok := files[e.Path]; ok {
				e.SHA256 = digestBytes(raw)
				e.Size = int64(len(raw))
			}
		}
	}
	slices.SortFunc(manifest.Entries, func(a, b CapsuleEntry) int {
		return strings.Compare(a.Path, b.Path)
	})
	var lines []string
	for _, e := range manifest.Entries {
		state := "present"
		if e.Redacted {
			state = "redacted"
		} else if e.Encrypted {
			state = "encrypted:" + e.EncryptedSHA256
		}
		lines = append(lines, fmt.Sprintf("%s:%s:%d:%s", e.Path, e.SHA256, e.Size, state))
	}
	treeSum := sha256.Sum256([]byte(capsuleTreeDomain + strings.Join(lines, "\n")))
	manifest.TreeSHA256 = hex.EncodeToString(treeSum[:])
	mBytes, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	files["manifest.json"] = mBytes

	sealBytes, err := SignFaris(sealer.id, mBytes, FarisSignOptions{
		ContentKind:  "speculum-capsule",
		CreatedAtUTC: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	files["seal.faris"] = sealBytes

	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for path, content := range files {
		hdr := &zip.FileHeader{
			Name:     path,
			Method:   zip.Store,
			Modified: time.Date(1980, 1, 1, 0, 0, 0, 0, time.UTC),
		}
		hdr.SetMode(0o644)
		w, err := zw.CreateHeader(hdr)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(content); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestCapsuleOnlyPolicyRejectsUnpinnedRogueBuildersAndEmptyComparisonBuilders(t *testing.T) {
	now := time.Date(2026, 12, 20, 4, 0, 0, 0, time.UTC)
	sealer := newTestIdentity(t)
	b1 := newTestIdentity(t)
	b2 := newTestIdentity(t)
	rogue1 := newTestIdentity(t)
	rogue2 := newTestIdentity(t)
	recipe := strings.Repeat("c", 64)
	const srcRev = "git:feedface01234567"

	spec := ReproductionSpec{
		Schema:         ReproductionSpecSchema,
		Method:         MethodByte,
		SourceRevision: srcRev,
		RecipeDigest:   recipe,
		SealerKeys:     []nex.Public{sealer.pub},
		Builders: []BuilderSpec{
			{BuilderID: "b1", Role: "owner", Key: b1.pub, OperatorID: "op-a", HostID: "host-a"},
			{BuilderID: "b2", Role: "reproducer", Key: b2.pub, OperatorID: "op-b", HostID: "host-b"},
		},
		Quorum: QuorumSpec{K: 2, N: 2},
		Independence: IndependenceSpec{
			DistinctIdentities: true,
			DistinctOperators:  true,
			DistinctHosts:      true,
		},
		OnDisagreement: DisagreementFail,
	}

	// 1a. Sealed capsule citing unpinned rogue builders must be rejected.
	rogueCap := buildTestCapsule(t, capsuleBuildOpts{
		sealer:       sealer,
		sourceRev:    srcRev,
		recipeDigest: recipe,
		createdAt:    now,
		builders: []BuilderSpec{
			{BuilderID: "rogue-1", Role: "owner", Key: rogue1.pub, OperatorID: "op-r1", HostID: "host-r1"},
			{BuilderID: "rogue-2", Role: "reproducer", Key: rogue2.pub, OperatorID: "op-r2", HostID: "host-r2"},
		},
	})
	evalRogue := EvaluateCapsulePolicy(spec, CapsulePolicyInput{CapsuleBytes: rogueCap, Now: now.Add(time.Minute)})
	if evalRogue.Verdict != VerdictUnverifiable || evalRogue.Allowed || evalRogue.Action != ActionFail {
		t.Fatalf("rogue unpinned builders accepted: verdict=%s allowed=%v issues=%+v", evalRogue.Verdict, evalRogue.Allowed, evalRogue.Issues)
	}

	// 1b. Sealed capsule citing pinned builder IDs but wrong signer keys must be rejected.
	spoofKeyCap := buildTestCapsule(t, capsuleBuildOpts{
		sealer:       sealer,
		sourceRev:    srcRev,
		recipeDigest: recipe,
		createdAt:    now,
		builders: []BuilderSpec{
			{BuilderID: "b1", Role: "owner", Key: rogue1.pub, OperatorID: "op-a", HostID: "host-a"},
			{BuilderID: "b2", Role: "reproducer", Key: rogue2.pub, OperatorID: "op-b", HostID: "host-b"},
		},
	})
	evalSpoof := EvaluateCapsulePolicy(spec, CapsulePolicyInput{CapsuleBytes: spoofKeyCap, Now: now.Add(time.Minute)})
	if evalSpoof.Verdict != VerdictUnverifiable || evalSpoof.Allowed {
		t.Fatalf("mismatched builder signer keys accepted: verdict=%s allowed=%v issues=%+v", evalSpoof.Verdict, evalSpoof.Allowed, evalSpoof.Issues)
	}

	// 1c. Sealed capsule with empty verdict/comparison.json builders (relying only
	// on self-reported agreeing_count/distinct_operators/distinct_hosts) must fail closed.
	mpRaw := []byte(`{"method":"byte","schema":"speculum/method-policy/v1"}`)
	qp, err := spec.ToQuorumPolicy()
	if err != nil {
		t.Fatal(err)
	}
	qpRaw, _ := json.Marshal(qp)
	qpDigest, _ := qp.Digest()
	emptyBuildersComp, _ := json.Marshal(map[string]any{
		"schema":               QuorumReportSchema,
		"verdict":              VerdictReproduced,
		"method":               MethodByte,
		"method_policy_sha256": digestBytes(mpRaw),
		"source_revision":      srcRev,
		"recipe_digest":        recipe,
		"k":                    2,
		"n":                    2,
		"valid_count":          2,
		"agreeing_count":       2,
		"distinct_operators":   2,
		"distinct_hosts":       2,
		"builders":             []any{},
	})
	emptyCap := buildCustomCapsuleZIP(t, sealer, map[string][]byte{
		"policy/method.json":      mpRaw,
		"policy/quorum.json":      qpRaw,
		"verdict/comparison.json": emptyBuildersComp,
	}, CapsuleManifest{
		Schema:             CapsuleManifestSchema,
		CapsuleID:          "cap-empty-builders",
		CreatedAtUTC:       now.Format(time.RFC3339Nano),
		DisclosureMode:     "full",
		SourceRevision:     srcRev,
		RecipeDigest:       recipe,
		Method:             MethodByte,
		MethodPolicySHA256: digestBytes(mpRaw),
		QuorumPolicySHA256: qpDigest,
		Verdict:            VerdictReproduced,
		ReportSchema:       QuorumReportSchema,
		Entries: []CapsuleEntry{
			{Path: "policy/method.json", MediaType: "application/json", Classification: "public"},
			{Path: "policy/quorum.json", MediaType: "application/json", Classification: "public"},
			{Path: "verdict/comparison.json", MediaType: "application/json", Classification: "public"},
		},
	}, now)
	evalEmpty := EvaluateCapsulePolicy(spec, CapsulePolicyInput{CapsuleBytes: emptyCap, Now: now.Add(time.Minute)})
	if evalEmpty.Verdict != VerdictUnverifiable || evalEmpty.Allowed {
		t.Fatalf("capsule with empty comparison builders accepted: verdict=%s allowed=%v issues=%+v", evalEmpty.Verdict, evalEmpty.Allowed, evalEmpty.Issues)
	}

	// 1d. Sealed capsule contradicting pinned spec operator_id must be rejected.
	badOpCap := buildTestCapsule(t, capsuleBuildOpts{
		sealer:       sealer,
		sourceRev:    srcRev,
		recipeDigest: recipe,
		createdAt:    now,
		builders: []BuilderSpec{
			{BuilderID: "b1", Role: "owner", Key: b1.pub, OperatorID: "op-different", HostID: "host-a"},
			{BuilderID: "b2", Role: "reproducer", Key: b2.pub, OperatorID: "op-b", HostID: "host-b"},
		},
	})
	evalBadOp := EvaluateCapsulePolicy(spec, CapsulePolicyInput{CapsuleBytes: badOpCap, Now: now.Add(time.Minute)})
	if evalBadOp.Verdict != VerdictUnverifiable || evalBadOp.Allowed {
		t.Fatalf("capsule with contradicting operator_id accepted: verdict=%s allowed=%v", evalBadOp.Verdict, evalBadOp.Allowed)
	}

	// 1e. Control: sealed capsule matching pinned spec builders passes.
	goodCap := buildTestCapsule(t, capsuleBuildOpts{
		sealer:       sealer,
		sourceRev:    srcRev,
		recipeDigest: recipe,
		createdAt:    now,
		builders:     spec.Builders,
	})
	evalGood := EvaluateCapsulePolicy(spec, CapsulePolicyInput{CapsuleBytes: goodCap, Now: now.Add(time.Minute)})
	if evalGood.Verdict != VerdictReproduced || !evalGood.Allowed || evalGood.DistinctIdentities != 2 || evalGood.DistinctOperators != 2 || evalGood.DistinctHosts != 2 {
		t.Fatalf("valid pinned capsule failed: %+v", evalGood)
	}
}

func TestCapsuleBuilderEd25519RevocationAndQuorumTolerance(t *testing.T) {
	now := time.Date(2026, 12, 20, 4, 0, 0, 0, time.UTC)
	sealer := newTestIdentity(t)
	revoker := newTestIdentity(t)
	b1 := newTestIdentity(t)
	b2 := newTestIdentity(t)
	b3 := newTestIdentity(t)
	recipe := strings.Repeat("d", 64)
	const srcRev = "git:0102030405060708"

	// 2-of-3 spec with owner b1 and two witnesses b2, b3.
	spec := ReproductionSpec{
		Schema:         ReproductionSpecSchema,
		Method:         MethodByte,
		SourceRevision: srcRev,
		RecipeDigest:   recipe,
		SealerKeys:     []nex.Public{sealer.pub},
		RevocationKeys: []nex.Public{revoker.pub},
		Builders: []BuilderSpec{
			{BuilderID: "b1", Role: "owner", Key: b1.pub, OperatorID: "op-1", HostID: "host-1"},
			{BuilderID: "b2", Role: "witness", Key: b2.pub, OperatorID: "op-2", HostID: "host-2"},
			{BuilderID: "b3", Role: "witness", Key: b3.pub, OperatorID: "op-3", HostID: "host-3"},
		},
		Quorum: QuorumSpec{K: 2, N: 3},
		Independence: IndependenceSpec{
			DistinctIdentities: true,
			DistinctOperators:  true,
			DistinctHosts:      true,
		},
		OnDisagreement: DisagreementFail,
	}

	// Build a K=2, N=3 capsule with all 3 builders verified.
	mpRaw := []byte(`{"method":"byte","schema":"speculum/method-policy/v1"}`)
	qp, err := spec.ToQuorumPolicy()
	if err != nil {
		t.Fatal(err)
	}
	qpRaw, _ := json.Marshal(qp)
	qpDigest, _ := qp.Digest()
	compRaw, _ := json.Marshal(map[string]any{
		"schema":               QuorumReportSchema,
		"verdict":              VerdictReproduced,
		"method":               MethodByte,
		"method_policy_sha256": digestBytes(mpRaw),
		"source_revision":      srcRev,
		"recipe_digest":        recipe,
		"k":                    2,
		"n":                    3,
		"valid_count":          3,
		"agreeing_count":       3,
		"distinct_operators":   3,
		"distinct_hosts":       3,
		"builders": []map[string]any{
			{"builder_id": "b1", "role": "owner", "operator_id": "op-1", "host_id": "host-1", "verified": true, "attestation": map[string]any{"signer_id": b1.pub.ID()}},
			{"builder_id": "b2", "role": "witness", "operator_id": "op-2", "host_id": "host-2", "verified": true, "attestation": map[string]any{"signer_id": b2.pub.ID()}},
			{"builder_id": "b3", "role": "witness", "operator_id": "op-3", "host_id": "host-3", "verified": true, "attestation": map[string]any{"signer_id": b3.pub.ID()}},
		},
	})
	capBytes := buildCustomCapsuleZIP(t, sealer, map[string][]byte{
		"policy/method.json":      mpRaw,
		"policy/quorum.json":      qpRaw,
		"verdict/comparison.json": compRaw,
	}, CapsuleManifest{
		Schema:             CapsuleManifestSchema,
		CapsuleID:          "cap-k2n3",
		CreatedAtUTC:       now.Format(time.RFC3339Nano),
		ExpiresAtUTC:       now.Add(time.Hour).Format(time.RFC3339Nano),
		DisclosureMode:     "full",
		SourceRevision:     srcRev,
		RecipeDigest:       recipe,
		Method:             MethodByte,
		MethodPolicySHA256: digestBytes(mpRaw),
		QuorumPolicySHA256: qpDigest,
		Verdict:            VerdictReproduced,
		ReportSchema:       QuorumReportSchema,
		Entries: []CapsuleEntry{
			{Path: "policy/method.json", MediaType: "application/json", Classification: "public"},
			{Path: "policy/quorum.json", MediaType: "application/json", Classification: "public"},
			{Path: "verdict/comparison.json", MediaType: "application/json", Classification: "public"},
		},
	}, now)

	// 2a. Owner b1 revoked by ed25519_sha256 -> VerdictRevoked, Allowed=false.
	revOwnerEd, err := SignRevocation(revoker.id, "ed25519_sha256", speculum.Ed25519Fingerprint(b1.pub.Signing), "owner Ed25519 key compromised", now, now)
	if err != nil {
		t.Fatal(err)
	}
	evalOwnerRev := EvaluateCapsulePolicy(spec, CapsulePolicyInput{
		CapsuleBytes: capBytes,
		Revocations:  []RevocationRecord{revOwnerEd},
		Now:          now.Add(time.Minute),
	})
	if evalOwnerRev.Verdict != VerdictRevoked || evalOwnerRev.Allowed || evalOwnerRev.Action != ActionFail {
		t.Fatalf("owner ed25519_sha256 revocation ignored: verdict=%s allowed=%v issues=%+v", evalOwnerRev.Verdict, evalOwnerRev.Allowed, evalOwnerRev.Issues)
	}

	// 2b. Owner ed25519_sha256 revocation still overrides expiry (revoked > expired).
	evalRevOverExp := EvaluateCapsulePolicy(spec, CapsulePolicyInput{
		CapsuleBytes: capBytes,
		Revocations:  []RevocationRecord{revOwnerEd},
		Now:          now.Add(2 * time.Hour),
	})
	if evalRevOverExp.Verdict != VerdictRevoked || evalRevOverExp.Allowed {
		t.Fatalf("expected revoked > expired for owner ed25519_sha256 revocation, got verdict=%s", evalRevOverExp.Verdict)
	}

	// 2c. Non-owner witness b3 revoked (by signer_id or ed25519_sha256) on K=2, N=3
	// leaves healthy owner b1 + witness b2 -> still VerdictReproduced!
	for _, tc := range []struct {
		name, kind, val string
	}{
		{"signer_id", "signer_id", b3.pub.ID()},
		{"ed25519_sha256", "ed25519_sha256", speculum.Ed25519Fingerprint(b3.pub.Signing)},
	} {
		revB3, err := SignRevocation(revoker.id, tc.kind, tc.val, "non-quorum witness rotated", now, now)
		if err != nil {
			t.Fatal(err)
		}
		evalTol := EvaluateCapsulePolicy(spec, CapsulePolicyInput{
			CapsuleBytes: capBytes,
			Revocations:  []RevocationRecord{revB3},
			Now:          now.Add(time.Minute),
		})
		if evalTol.Verdict != VerdictReproduced || !evalTol.Allowed || evalTol.AgreeingCount != 2 {
			t.Fatalf("K=2,N=3 non-owner revocation (%s) should keep quorum: %+v", tc.name, evalTol)
		}
	}

	// 2d. Revoking BOTH non-owner witnesses b2 & b3 drops capacity N-2=1 < K=2 -> VerdictRevoked.
	revB2, _ := SignRevocation(revoker.id, "ed25519_sha256", speculum.Ed25519Fingerprint(b2.pub.Signing), "witness b2 compromised", now, now)
	revB3, _ := SignRevocation(revoker.id, "ed25519_sha256", speculum.Ed25519Fingerprint(b3.pub.Signing), "witness b3 compromised", now, now)
	evalDropped := EvaluateCapsulePolicy(spec, CapsulePolicyInput{
		CapsuleBytes: capBytes,
		Revocations:  []RevocationRecord{revB2, revB3},
		Now:          now.Add(time.Minute),
	})
	if evalDropped.Verdict != VerdictRevoked || evalDropped.Allowed {
		t.Fatalf("revoking b2+b3 in K=2,N=3 must revoke capsule: %+v", evalDropped)
	}
}

func TestNumericalStatisticalDuplicatesOverflowAndMaximalCliqueClustering(t *testing.T) {
	now := time.Date(2026, 12, 20, 4, 0, 0, 0, time.UTC)
	recipe := strings.Repeat("e", 64)
	const srcRev = "git:1122334455667788"

	// 3a. Duplicate metric names rejected by VerifyCapsuleReceipt (numerical and statistical).
	bDup := newTestIdentity(t)
	for _, tc := range []struct {
		name    string
		payload CapsuleReceiptPayload
	}{
		{
			name: "duplicate_numeric",
			payload: CapsuleReceiptPayload{
				Schema:         CapsuleReceiptSchema,
				BuilderID:      "b1",
				OperatorID:     "op-1",
				HostID:         "host-1",
				SourceRevision: srcRev,
				RecipeDigest:   recipe,
				Method:         MethodNumerical,
				NumericMetrics: []MetricEntry{{Name: "loss", Value: 999.0}, {Name: "loss", Value: 1.0}},
				CreatedAtUTC:   now.Format(time.RFC3339Nano),
			},
		},
		{
			name: "duplicate_stat",
			payload: CapsuleReceiptPayload{
				Schema:          CapsuleReceiptSchema,
				BuilderID:       "b1",
				OperatorID:      "op-1",
				HostID:          "host-1",
				SourceRevision:  srcRev,
				RecipeDigest:    recipe,
				Method:          MethodStatistical,
				StatSampleCount: 100,
				StatMetrics:     []MetricEntry{{Name: "mean", Value: 999.0}, {Name: "mean", Value: 1.0}},
				CreatedAtUTC:    now.Format(time.RFC3339Nano),
			},
		},
	} {
		raw, _ := json.Marshal(tc.payload)
		sig, err := SignFaris(bDup.id, raw, FarisSignOptions{
			ContentKind:  "attestation",
			CreatedAtUTC: now,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := VerifyCapsuleReceipt(sig, bDup.pub, CapsuleReceiptOptions{Now: now.Add(time.Minute)}); err == nil {
			t.Fatalf("%s: expected duplicate metric names to fail verification", tc.name)
		}
	}

	makeNumReceipt := func(t *testing.T, id testIdentity, bid, op, host, mpHash string, val float64) []byte {
		t.Helper()
		raw, _ := json.Marshal(CapsuleReceiptPayload{
			Schema:             CapsuleReceiptSchema,
			BuilderID:          bid,
			OperatorID:         op,
			HostID:             host,
			SourceRevision:     srcRev,
			RecipeDigest:       recipe,
			Method:             MethodNumerical,
			MethodPolicySHA256: mpHash,
			NumericMetrics:     []MetricEntry{{Name: "metric", Value: val}},
			CreatedAtUTC:       now.Format(time.RFC3339Nano),
		})
		sig, err := SignFaris(id.id, raw, FarisSignOptions{
			ContentKind:  "attestation",
			CreatedAtUTC: now,
		})
		if err != nil {
			t.Fatal(err)
		}
		return sig
	}

	// 3b. Finite 1e308 vs -1e308 with max_rel_error=2.0 must NOT bypass via +Inf > +Inf == false.
	b1 := newTestIdentity(t)
	b2 := newTestIdentity(t)
	overflowSpec := ReproductionSpec{
		Schema:         ReproductionSpecSchema,
		Method:         MethodNumerical,
		MethodPolicy:   json.RawMessage(`{"schema":"speculum/method-policy/v1","method":"numerical","numerical":{"max_rel_error":2.0}}`),
		SourceRevision: srcRev,
		RecipeDigest:   recipe,
		Builders: []BuilderSpec{
			{BuilderID: "b1", Role: "owner", Key: b1.pub, OperatorID: "op-1", HostID: "host-1"},
			{BuilderID: "b2", Role: "reproducer", Key: b2.pub, OperatorID: "op-2", HostID: "host-2"},
		},
		Quorum: QuorumSpec{K: 2, N: 2},
		Independence: IndependenceSpec{
			DistinctIdentities: true,
			DistinctOperators:  true,
			DistinctHosts:      true,
		},
		OnDisagreement: DisagreementFail,
	}
	overflowMPHash, err := overflowSpec.EffectiveMethodPolicySHA256()
	if err != nil {
		t.Fatal(err)
	}
	evalOverflow := EvaluateCapsulePolicy(overflowSpec, CapsulePolicyInput{
		Receipts: []BuilderReceiptInput{
			{BuilderID: "b1", ReceiptBytes: makeNumReceipt(t, b1, "b1", "op-1", "host-1", overflowMPHash, 1e308)},
			{BuilderID: "b2", ReceiptBytes: makeNumReceipt(t, b2, "b2", "op-2", "host-2", overflowMPHash, -1e308)},
		},
		Now: now.Add(time.Minute),
	})
	if evalOverflow.Verdict != VerdictSignedMismatch || evalOverflow.Allowed {
		t.Fatalf("1e308 vs -1e308 overflow bypassed tolerance check: verdict=%s allowed=%v", evalOverflow.Verdict, evalOverflow.Allowed)
	}

	// 3c. Greedy first-member shadowing regression:
	// MethodNumerical (MaxAbsError=0.05, K=3, N=4) with [b1=1.00, b2=1.04, b3=1.07, b4=1.08]
	// must select maximal clique {b2, b3, b4} (size 3, max delta 0.04 <= 0.05).
	b3 := newTestIdentity(t)
	b4 := newTestIdentity(t)
	cliqueSpec := ReproductionSpec{
		Schema:         ReproductionSpecSchema,
		Method:         MethodNumerical,
		MethodPolicy:   json.RawMessage(`{"schema":"speculum/method-policy/v1","method":"numerical","numerical":{"max_abs_error":0.05}}`),
		SourceRevision: srcRev,
		RecipeDigest:   recipe,
		Builders: []BuilderSpec{
			{BuilderID: "b1", Role: "owner", Key: b1.pub, OperatorID: "op-1", HostID: "host-1"},
			{BuilderID: "b2", Role: "reproducer", Key: b2.pub, OperatorID: "op-2", HostID: "host-2"},
			{BuilderID: "b3", Role: "witness", Key: b3.pub, OperatorID: "op-3", HostID: "host-3"},
			{BuilderID: "b4", Role: "witness", Key: b4.pub, OperatorID: "op-4", HostID: "host-4"},
		},
		Quorum: QuorumSpec{K: 3, N: 4},
		Independence: IndependenceSpec{
			DistinctIdentities: true,
			DistinctOperators:  true,
			DistinctHosts:      true,
		},
		OnDisagreement: DisagreementFail,
	}
	cliqueMPHash, err := cliqueSpec.EffectiveMethodPolicySHA256()
	if err != nil {
		t.Fatal(err)
	}
	evalClique := EvaluateCapsulePolicy(cliqueSpec, CapsulePolicyInput{
		Receipts: []BuilderReceiptInput{
			{BuilderID: "b1", ReceiptBytes: makeNumReceipt(t, b1, "b1", "op-1", "host-1", cliqueMPHash, 1.00)},
			{BuilderID: "b2", ReceiptBytes: makeNumReceipt(t, b2, "b2", "op-2", "host-2", cliqueMPHash, 1.04)},
			{BuilderID: "b3", ReceiptBytes: makeNumReceipt(t, b3, "b3", "op-3", "host-3", cliqueMPHash, 1.07)},
			{BuilderID: "b4", ReceiptBytes: makeNumReceipt(t, b4, "b4", "op-4", "host-4", cliqueMPHash, 1.08)},
		},
		Now: now.Add(time.Minute),
	})
	if evalClique.Verdict != VerdictReproduced || !evalClique.Allowed || evalClique.AgreeingCount != 3 {
		t.Fatalf("maximal clique {b2,b3,b4} was shadowed: %+v", evalClique)
	}

	// 3d. Independence-aware maximal clique selection:
	// K=2, N=3 with [b1=1.00(op1,host1), b2=1.03(op1,host2), b3=1.07(op2,host3)].
	// Clique {b1, b2} fails DistinctOperators, so {b2, b3} MUST be selected.
	indCliqueSpec := ReproductionSpec{
		Schema:         ReproductionSpecSchema,
		Method:         MethodNumerical,
		MethodPolicy:   json.RawMessage(`{"schema":"speculum/method-policy/v1","method":"numerical","numerical":{"max_abs_error":0.05}}`),
		SourceRevision: srcRev,
		RecipeDigest:   recipe,
		Builders: []BuilderSpec{
			{BuilderID: "b1", Role: "owner", Key: b1.pub, OperatorID: "op-1", HostID: "host-1"},
			{BuilderID: "b2", Role: "reproducer", Key: b2.pub, OperatorID: "op-1", HostID: "host-2"},
			{BuilderID: "b3", Role: "witness", Key: b3.pub, OperatorID: "op-2", HostID: "host-3"},
		},
		Quorum: QuorumSpec{K: 2, N: 3},
		Independence: IndependenceSpec{
			DistinctIdentities: true,
			DistinctOperators:  true,
			DistinctHosts:      true,
		},
		OnDisagreement: DisagreementFail,
	}
	indMPHash, err := indCliqueSpec.EffectiveMethodPolicySHA256()
	if err != nil {
		t.Fatal(err)
	}
	evalIndClique := EvaluateCapsulePolicy(indCliqueSpec, CapsulePolicyInput{
		Receipts: []BuilderReceiptInput{
			{BuilderID: "b1", ReceiptBytes: makeNumReceipt(t, b1, "b1", "op-1", "host-1", indMPHash, 1.00)},
			{BuilderID: "b2", ReceiptBytes: makeNumReceipt(t, b2, "b2", "op-1", "host-2", indMPHash, 1.03)},
			{BuilderID: "b3", ReceiptBytes: makeNumReceipt(t, b3, "b3", "op-2", "host-3", indMPHash, 1.07)},
		},
		Now: now.Add(time.Minute),
	})
	if evalIndClique.Verdict != VerdictReproduced || !evalIndClique.Allowed || evalIndClique.DistinctOperators != 2 {
		t.Fatalf("independent clique {b2,b3} was shadowed by same-operator {b1,b2}: %+v", evalIndClique)
	}

	// 3e. Statistical 2-of-3 quorum succeeds when {b1, b2} cleanly agree even if
	// outlier b3 falls inside indeterminate_margin.
	statSpec := ReproductionSpec{
		Schema:         ReproductionSpecSchema,
		Method:         MethodStatistical,
		MethodPolicy:   json.RawMessage(`{"schema":"speculum/method-policy/v1","method":"statistical","statistical":{"min_samples":50,"max_delta":0.05,"indeterminate_margin":0.05}}`),
		SourceRevision: srcRev,
		RecipeDigest:   recipe,
		Builders: []BuilderSpec{
			{BuilderID: "b1", Role: "owner", Key: b1.pub, OperatorID: "op-1", HostID: "host-1"},
			{BuilderID: "b2", Role: "reproducer", Key: b2.pub, OperatorID: "op-2", HostID: "host-2"},
			{BuilderID: "b3", Role: "witness", Key: b3.pub, OperatorID: "op-3", HostID: "host-3"},
		},
		Quorum: QuorumSpec{K: 2, N: 3},
		Independence: IndependenceSpec{
			DistinctIdentities: true,
			DistinctOperators:  true,
			DistinctHosts:      true,
		},
		OnDisagreement: DisagreementFail,
	}
	statMPHash, err := statSpec.EffectiveMethodPolicySHA256()
	if err != nil {
		t.Fatal(err)
	}
	makeStatReceipt := func(id testIdentity, bid, op, host string, val float64, samples int) []byte {
		raw, _ := json.Marshal(CapsuleReceiptPayload{
			Schema:             CapsuleReceiptSchema,
			BuilderID:          bid,
			OperatorID:         op,
			HostID:             host,
			SourceRevision:     srcRev,
			RecipeDigest:       recipe,
			Method:             MethodStatistical,
			MethodPolicySHA256: statMPHash,
			StatSampleCount:    samples,
			StatMetrics:        []MetricEntry{{Name: "mean", Value: val}},
			CreatedAtUTC:       now.Format(time.RFC3339Nano),
		})
		sig, err := SignFaris(id.id, raw, FarisSignOptions{
			ContentKind:  "attestation",
			CreatedAtUTC: now,
		})
		if err != nil {
			t.Fatal(err)
		}
		return sig
	}
	evalStatQ := EvaluateCapsulePolicy(statSpec, CapsulePolicyInput{
		Receipts: []BuilderReceiptInput{
			{BuilderID: "b1", ReceiptBytes: makeStatReceipt(b1, "b1", "op-1", "host-1", 1.00, 100)},
			{BuilderID: "b2", ReceiptBytes: makeStatReceipt(b2, "b2", "op-2", "host-2", 1.02, 100)},
			{BuilderID: "b3", ReceiptBytes: makeStatReceipt(b3, "b3", "op-3", "host-3", 1.08, 100)},
		},
		Now: now.Add(time.Minute),
	})
	if evalStatQ.Verdict != VerdictReproduced || !evalStatQ.Allowed || evalStatQ.AgreeingCount != 2 {
		t.Fatalf("statistical 2-of-3 quorum with indeterminate outlier failed: %+v", evalStatQ)
	}
}

func TestCapsuleRedactionsRejectsUnmatchedExtraEntries(t *testing.T) {
	now := time.Date(2026, 12, 20, 4, 0, 0, 0, time.UTC)
	sealer := newTestIdentity(t)
	b1 := newTestIdentity(t)
	b2 := newTestIdentity(t)
	recipe := strings.Repeat("f", 64)
	const srcRev = "git:9988776655443322"

	mpRaw := []byte(`{"method":"byte","schema":"speculum/method-policy/v1"}`)
	qp := QuorumPolicy{
		Schema:               QuorumPolicySchema,
		K:                    2,
		N:                    2,
		MinDistinctOperators: 2,
		MinDistinctHosts:     2,
		RequireDistinctKeys:  true,
		Builders: []QuorumMemberPin{
			{BuilderID: "b1", Role: "owner", Key: b1.pub, OperatorID: "op-1", HostID: "host-1"},
			{BuilderID: "b2", Role: "reproducer", Key: b2.pub, OperatorID: "op-2", HostID: "host-2"},
		},
	}
	qpRaw, _ := json.Marshal(qp)
	qpDigest, _ := qp.Digest()
	compRaw, _ := json.Marshal(map[string]any{
		"schema":               QuorumReportSchema,
		"verdict":              VerdictReproduced,
		"method":               MethodByte,
		"method_policy_sha256": digestBytes(mpRaw),
		"source_revision":      srcRev,
		"recipe_digest":        recipe,
		"k":                    2,
		"n":                    2,
		"valid_count":          2,
		"agreeing_count":       2,
		"distinct_operators":   2,
		"distinct_hosts":       2,
		"builders": []map[string]any{
			{"builder_id": "b1", "role": "owner", "operator_id": "op-1", "host_id": "host-1", "verified": true, "attestation": map[string]any{"signer_id": b1.pub.ID()}},
			{"builder_id": "b2", "role": "reproducer", "operator_id": "op-2", "host_id": "host-2", "verified": true, "attestation": map[string]any{"signer_id": b2.pub.ID()}},
		},
	})
	artHash := digestBytes([]byte("secret-binary"))
	redRaw, _ := json.Marshal(RedactionsFile{
		Schema: RedactionsSchema,
		Mode:   "public_metadata",
		Entries: []RedactionEntry{
			{Path: "artifacts/app.bin", OriginalSize: 13, CommitmentSHA256: artHash, Mode: "redacted", Reason: "public"},
			{Path: "artifacts/ghost.bin", OriginalSize: 9, CommitmentSHA256: digestBytes([]byte("ghost-bin")), Mode: "redacted", Reason: "unmatched extra"},
		},
	})
	capBytes := buildCustomCapsuleZIP(t, sealer, map[string][]byte{
		"policy/method.json":         mpRaw,
		"policy/quorum.json":         qpRaw,
		"verdict/comparison.json":    compRaw,
		"disclosure/redactions.json": redRaw,
	}, CapsuleManifest{
		Schema:             CapsuleManifestSchema,
		CapsuleID:          "cap-extra-redaction",
		CreatedAtUTC:       now.Format(time.RFC3339Nano),
		DisclosureMode:     "redacted",
		SourceRevision:     srcRev,
		RecipeDigest:       recipe,
		Method:             MethodByte,
		MethodPolicySHA256: digestBytes(mpRaw),
		QuorumPolicySHA256: qpDigest,
		Verdict:            VerdictReproduced,
		ReportSchema:       QuorumReportSchema,
		Entries: []CapsuleEntry{
			{Path: "artifacts/app.bin", SHA256: artHash, Size: 13, MediaType: "application/octet-stream", Classification: "redacted", Redacted: true},
			{Path: "disclosure/redactions.json", MediaType: "application/json", Classification: "public"},
			{Path: "policy/method.json", MediaType: "application/json", Classification: "public"},
			{Path: "policy/quorum.json", MediaType: "application/json", Classification: "public"},
			{Path: "verdict/comparison.json", MediaType: "application/json", Classification: "public"},
		},
	}, now)

	vr, err := VerifyCapsule(CapsuleVerifyOptions{
		CapsuleBytes: capBytes,
		SealerKeys:   []nex.Public{sealer.pub},
		Now:          now.Add(time.Minute),
	})
	if err == nil || !errors.Is(err, ErrInvalidFormat) || vr.Verdict != VerdictUnverifiable {
		t.Fatalf("expected unmatched extra redaction entry to fail with ErrInvalidFormat, got verdict=%s err=%v", vr.Verdict, err)
	}
}
