package reproduction

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/portus"
	"github.com/WillBeebe/speculum"
)

type testIdentity struct {
	id  nex.Identity
	pub nex.Public
}

func newTestIdentity(t *testing.T) testIdentity {
	t.Helper()
	id, err := nex.NewIdentity()
	if err != nil {
		t.Fatalf("nex.NewIdentity: %v", err)
	}
	pub, err := id.Public()
	if err != nil {
		t.Fatalf("id.Public: %v", err)
	}
	return testIdentity{id: id, pub: pub}
}

func makeTestFarix(t *testing.T, sender testIdentity, recipient nex.Public, created time.Time) []byte {
	t.Helper()
	hdr := farixEncryptedHeader{
		Schema:              FarixSchema,
		FileID:              strings.Repeat("a", 32),
		SenderID:            sender.pub.ID(),
		SenderEd25519SHA256: speculum.Ed25519Fingerprint(sender.pub.Signing),
		SenderPublic:        sender.pub,
		CipherSuite:         FarixCipherSuite,
		InnerKind:           "faris",
		CreatedAtUTC:        created.UTC().Format(time.RFC3339Nano),
		Recipients: []farixRecipientSlot{
			{
				RecipientID:     recipient.ID(),
				EphemeralX25519: base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x11}, 32)),
				WrapNonce:       base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x22}, 12)),
				WrappedCEK:      base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x33}, 48)),
			},
		},
	}
	headerBytes, err := json.Marshal(hdr)
	if err != nil {
		t.Fatal(err)
	}
	nonce := bytes.Repeat([]byte{0x44}, farixNonceLen)
	ciphertext := bytes.Repeat([]byte{0x55}, 48)
	ctSum := sha256.Sum256(ciphertext)
	domain := "fari/file/encrypted/v1\x00"
	sigInput := make([]byte, 0, len(domain)+2+4+len(headerBytes)+farixNonceLen+8+sha256.Size)
	sigInput = append(sigInput, domain...)
	sigInput = binary.BigEndian.AppendUint16(sigInput, 0)
	sigInput = binary.BigEndian.AppendUint32(sigInput, uint32(len(headerBytes)))
	sigInput = append(sigInput, headerBytes...)
	sigInput = append(sigInput, nonce...)
	sigInput = binary.BigEndian.AppendUint64(sigInput, uint64(len(ciphertext)))
	sigInput = append(sigInput, ctSum[:]...)
	outerSig := ed25519.Sign(ed25519.PrivateKey(sender.id.Signing), sigInput)

	var buf bytes.Buffer
	buf.WriteString(MagicFarix)
	_ = binary.Write(&buf, binary.BigEndian, uint16(0))
	_ = binary.Write(&buf, binary.BigEndian, uint16(0))
	_ = binary.Write(&buf, binary.BigEndian, uint32(len(headerBytes)))
	buf.Write(headerBytes)
	buf.Write(nonce)
	_ = binary.Write(&buf, binary.BigEndian, uint64(len(ciphertext)))
	buf.Write(ciphertext)
	buf.Write(outerSig)
	footer := sha256.Sum256(buf.Bytes())
	buf.Write(footer[:])
	return buf.Bytes()
}

type capsuleBuildOpts struct {
	sealer         testIdentity
	builders       []BuilderSpec
	method         string
	methodPolicy   json.RawMessage
	sourceRev      string
	recipeDigest   string
	verdict        string
	disclosureMode string
	artifactBytes  []byte
	farixRecipient *nex.Public
	revocations    []RevocationRecord
	createdAt      time.Time
	expiresAt      time.Time
	retention      *FarisRetentionPolicy
	detachedSeal   bool
	extraZipFiles  map[string][]byte
	omitRedactions bool
	overrideOps    int
	overrideHosts  int
	tamperTree     bool
	leakRedacted   bool
}

func buildTestCapsule(t *testing.T, opts capsuleBuildOpts) []byte {
	t.Helper()
	if opts.method == "" {
		opts.method = MethodByte
	}
	if opts.sourceRev == "" {
		opts.sourceRev = "git:deadbeef"
	}
	if opts.recipeDigest == "" {
		opts.recipeDigest = strings.Repeat("b", 64)
	}
	if opts.verdict == "" {
		opts.verdict = VerdictReproduced
	}
	if opts.disclosureMode == "" {
		opts.disclosureMode = "full"
	}
	if opts.createdAt.IsZero() {
		opts.createdAt = time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	}
	if opts.artifactBytes == nil {
		opts.artifactBytes = []byte("reproduced-binary-v1")
	}

	mpRaw := opts.methodPolicy
	if len(mpRaw) == 0 {
		mpRaw = []byte(fmt.Sprintf(`{"method":%q,"schema":%q}`, opts.method, MethodPolicySchema))
	}
	mpHash := digestBytes(mpRaw)

	pins := make([]QuorumMemberPin, len(opts.builders))
	compBuilders := make([]map[string]any, len(opts.builders))
	opsSet := map[string]struct{}{}
	hostsSet := map[string]struct{}{}
	for i, b := range opts.builders {
		role := firstNonEmptyStr(b.Role, "witness")
		pins[i] = QuorumMemberPin{
			BuilderID:       b.BuilderID,
			Role:            role,
			Key:             b.Key,
			OperatorID:      b.OperatorID,
			HostID:          b.HostID,
			IsolationDomain: b.IsolationDomain,
		}
		if b.OperatorID != "" {
			opsSet[b.OperatorID] = struct{}{}
		}
		if b.HostID != "" {
			hostsSet[b.HostID] = struct{}{}
		}
		compBuilders[i] = map[string]any{
			"builder_id":  b.BuilderID,
			"role":        role,
			"operator_id": b.OperatorID,
			"host_id":     b.HostID,
			"verified":    true,
			"attestation": map[string]any{
				"signer_id": b.Key.ID(),
			},
		}
	}
	distOps := len(opsSet)
	distHosts := len(hostsSet)
	if opts.overrideOps > 0 {
		distOps = opts.overrideOps
	}
	if opts.overrideHosts > 0 {
		distHosts = opts.overrideHosts
	}
	qp := QuorumPolicy{
		Schema:               QuorumPolicySchema,
		K:                    len(opts.builders),
		N:                    len(opts.builders),
		MinDistinctOperators: min(len(opsSet), len(opts.builders)),
		MinDistinctHosts:     min(len(hostsSet), len(opts.builders)),
		RequireDistinctKeys:  len(opts.builders) >= 2,
		RequireOperatorProof: false,
		Builders:             pins,
	}
	qpRaw, err := json.Marshal(qp)
	if err != nil {
		t.Fatal(err)
	}
	qpHash := digestBytes(qpRaw)

	artSHA := digestBytes(opts.artifactBytes)
	compObj := map[string]any{
		"schema":                 QuorumReportSchema,
		"verdict":                opts.verdict,
		"method":                 opts.method,
		"method_policy_sha256":   mpHash,
		"k":                      len(opts.builders),
		"n":                      len(opts.builders),
		"valid_count":            len(opts.builders),
		"agreeing_count":         len(opts.builders),
		"distinct_operators":     distOps,
		"distinct_hosts":         distHosts,
		"source_revision":        opts.sourceRev,
		"recipe_digest":          opts.recipeDigest,
		"agreed_artifact_sha256": artSHA,
		"builders":               compBuilders,
	}
	compRaw, err := json.Marshal(compObj)
	if err != nil {
		t.Fatal(err)
	}

	zipFiles := map[string][]byte{
		"policy/method.json":      mpRaw,
		"policy/quorum.json":      qpRaw,
		"verdict/comparison.json": compRaw,
	}
	manifestEntries := []CapsuleEntry{
		{Path: "policy/method.json", SHA256: mpHash, Size: int64(len(mpRaw)), MediaType: "application/json", Classification: "public"},
		{Path: "policy/quorum.json", SHA256: qpHash, Size: int64(len(qpRaw)), MediaType: "application/json", Classification: "public"},
		{Path: "verdict/comparison.json", SHA256: digestBytes(compRaw), Size: int64(len(compRaw)), MediaType: "application/json", Classification: "public"},
	}

	switch opts.disclosureMode {
	case "full":
		zipFiles["artifacts/app.bin"] = opts.artifactBytes
		manifestEntries = append(manifestEntries, CapsuleEntry{
			Path: "artifacts/app.bin", SHA256: artSHA, Size: int64(len(opts.artifactBytes)),
			MediaType: "application/octet-stream", Classification: "public",
		})
	case "redacted":
		if opts.leakRedacted {
			zipFiles["artifacts/app.bin"] = opts.artifactBytes
		}
		manifestEntries = append(manifestEntries, CapsuleEntry{
			Path: "artifacts/app.bin", SHA256: artSHA, Size: int64(len(opts.artifactBytes)),
			MediaType: "application/octet-stream", Classification: "redacted", Redacted: true,
		})
		if !opts.omitRedactions {
			rf := RedactionsFile{
				Schema: RedactionsSchema,
				Mode:   "public_metadata",
				Entries: []RedactionEntry{{
					Path: "artifacts/app.bin", OriginalSize: int64(len(opts.artifactBytes)),
					CommitmentSHA256: artSHA, Mode: "redacted", Reason: "confidential binary",
				}},
			}
			rfRaw, _ := json.Marshal(rf)
			zipFiles["disclosure/redactions.json"] = rfRaw
			manifestEntries = append(manifestEntries, CapsuleEntry{
				Path: "disclosure/redactions.json", SHA256: digestBytes(rfRaw), Size: int64(len(rfRaw)),
				MediaType: "application/json", Classification: "public",
			})
		}
	case "encrypted":
		recPub := opts.sealer.pub
		if opts.farixRecipient != nil {
			recPub = *opts.farixRecipient
		}
		farixBytes := makeTestFarix(t, opts.sealer, recPub, opts.createdAt)
		farixSHA := digestBytes(farixBytes)
		zipFiles["artifacts/app.bin.farix"] = farixBytes
		manifestEntries = append(manifestEntries, CapsuleEntry{
			Path: "artifacts/app.bin", SHA256: artSHA, Size: int64(len(opts.artifactBytes)),
			MediaType: "application/octet-stream", Classification: "restricted",
			Encrypted: true, EncryptedPath: "artifacts/app.bin.farix", EncryptedSHA256: farixSHA,
		})
		if !opts.omitRedactions {
			rf := RedactionsFile{
				Schema: RedactionsSchema,
				Mode:   "encrypted_recipients",
				Entries: []RedactionEntry{{
					Path: "artifacts/app.bin", OriginalSize: int64(len(opts.artifactBytes)),
					CommitmentSHA256: artSHA, Mode: "encrypted",
					EncryptedPath: "artifacts/app.bin.farix", EncryptedSHA256: farixSHA,
					Reason: "restricted recipient artifact",
				}},
			}
			rfRaw, _ := json.Marshal(rf)
			zipFiles["disclosure/redactions.json"] = rfRaw
			manifestEntries = append(manifestEntries, CapsuleEntry{
				Path: "disclosure/redactions.json", SHA256: digestBytes(rfRaw), Size: int64(len(rfRaw)),
				MediaType: "application/json", Classification: "public",
			})
		}
	}

	for i, rev := range opts.revocations {
		raw, err := json.Marshal(rev)
		if err != nil {
			t.Fatal(err)
		}
		p := fmt.Sprintf("revocations/rev_%02d.json", i)
		zipFiles[p] = raw
		manifestEntries = append(manifestEntries, CapsuleEntry{
			Path: p, SHA256: digestBytes(raw), Size: int64(len(raw)),
			MediaType: "application/json", Classification: "public",
		})
	}

	slices.SortFunc(manifestEntries, func(a, b CapsuleEntry) int {
		return strings.Compare(a.Path, b.Path)
	})
	var lines []string
	for _, e := range manifestEntries {
		state := "present"
		if e.Redacted {
			state = "redacted"
		} else if e.Encrypted {
			state = "encrypted:" + e.EncryptedSHA256
		}
		lines = append(lines, fmt.Sprintf("%s:%s:%d:%s", e.Path, e.SHA256, e.Size, state))
	}
	treeSum := sha256.Sum256([]byte(capsuleTreeDomain + strings.Join(lines, "\n")))
	treeHex := hex.EncodeToString(treeSum[:])
	if opts.tamperTree {
		treeHex = strings.Repeat("f", 64)
	}

	manifest := CapsuleManifest{
		Schema:             CapsuleManifestSchema,
		CapsuleID:          "cap-test-001",
		CreatedAtUTC:       opts.createdAt.UTC().Format(time.RFC3339Nano),
		Retention:          opts.retention,
		DisclosureMode:     opts.disclosureMode,
		SourceRevision:     opts.sourceRev,
		RecipeDigest:       opts.recipeDigest,
		Method:             opts.method,
		MethodPolicySHA256: mpHash,
		QuorumPolicySHA256: qpHash,
		Verdict:            opts.verdict,
		ReportSchema:       QuorumReportSchema,
		TreeSHA256:         treeHex,
		Entries:            manifestEntries,
	}
	if !opts.expiresAt.IsZero() {
		manifest.ExpiresAtUTC = opts.expiresAt.UTC().Format(time.RFC3339Nano)
	}
	manifestRaw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	sealRaw, err := SignFaris(opts.sealer.id, manifestRaw, FarisSignOptions{
		ContentKind:  "speculum-capsule",
		Detached:     opts.detachedSeal,
		CreatedAtUTC: opts.createdAt,
		ExpiresAtUTC: opts.expiresAt,
		Retention:    opts.retention,
	})
	if err != nil {
		t.Fatal(err)
	}
	zipFiles["manifest.json"] = manifestRaw
	zipFiles["seal.faris"] = sealRaw
	for k, v := range opts.extraZipFiles {
		zipFiles[k] = v
	}

	names := make([]string, 0, len(zipFiles))
	for k := range zipFiles {
		names = append(names, k)
	}
	slices.Sort(names)

	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, name := range names {
		h := &zip.FileHeader{
			Name:     name,
			Method:   zip.Store,
			Modified: time.Date(1980, 1, 1, 0, 0, 0, 0, time.UTC),
		}
		h.SetMode(0o644)
		w, err := zw.CreateHeader(h)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(zipFiles[name]); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestReproductionSpecYAMLAndJSONParsing(t *testing.T) {
	b1 := newTestIdentity(t)
	b2 := newTestIdentity(t)
	b3 := newTestIdentity(t)

	yamlSpec := fmt.Sprintf(`
schema: nectere/reproduction-spec/v1
method: numerical
method_policy:
  schema: speculum/method-policy/v1
  method: numerical
  numerical:
    max_abs_error: 0.01
    max_rel_error: 0.001
source_revision: git:abc123
recipe_digest: %s
builders:
  - builder_id: builder-a
    role: owner
    key:
      signing_key: %s
      encryption_key: %s
    operator_id: op-alpha
    host_id: host-us-east-1
  - builder_id: builder-b
    role: witness
    key:
      signing_key: %s
      encryption_key: %s
    operator_id: op-beta
    host_id: host-eu-west-1
  - builder_id: builder-c
    role: reproducer
    key:
      signing_key: %s
      encryption_key: %s
    operator_id: op-gamma
    host_id: host-ap-south-1
quorum:
  k: 2
  n: 3
independence:
  distinct_identities: true
  distinct_hosts: true
  distinct_operators: true
evidence:
  encrypted: true
  retain_receipts: true
  max_age_seconds: 3600
on_disagreement: escalate
`,
		strings.Repeat("b", 64),
		base64.StdEncoding.EncodeToString(b1.pub.Signing), base64.StdEncoding.EncodeToString(b1.pub.Encryption),
		base64.StdEncoding.EncodeToString(b2.pub.Signing), base64.StdEncoding.EncodeToString(b2.pub.Encryption),
		base64.StdEncoding.EncodeToString(b3.pub.Signing), base64.StdEncoding.EncodeToString(b3.pub.Encryption),
	)

	spec, err := ParseReproductionSpec([]byte(yamlSpec))
	if err != nil {
		t.Fatalf("ParseReproductionSpec(YAML): %v", err)
	}
	if spec.Method != MethodNumerical || spec.Quorum.K != 2 || spec.Quorum.N != 3 ||
		!spec.Independence.DistinctIdentities || !spec.Independence.DistinctHosts || !spec.Independence.DistinctOperators ||
		!spec.Evidence.Encrypted || !spec.Evidence.RetainReceipts || spec.OnDisagreement != DisagreementEscalate {
		t.Fatalf("unexpected parsed spec: %+v", spec)
	}

	// JSON round-trip and canonical digest invariance across builder reordering.
	jsonBytes, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	specFromJSON, err := ParseReproductionSpec(jsonBytes)
	if err != nil {
		t.Fatalf("ParseReproductionSpec(JSON): %v", err)
	}
	d1, err := spec.Digest()
	if err != nil {
		t.Fatal(err)
	}
	reordered := specFromJSON
	reordered.Builders = []BuilderSpec{specFromJSON.Builders[2], specFromJSON.Builders[0], specFromJSON.Builders[1]}
	d2, err := reordered.Digest()
	if err != nil || d1 != d2 {
		t.Fatalf("digest mismatch across builder order: %s vs %s (%v)", d1, d2, err)
	}

	// YAML marshal round-trip.
	yamlOut, err := MarshalReproductionSpecYAML(spec)
	if err != nil {
		t.Fatal(err)
	}
	specRoundTrip, err := ParseReproductionSpecYAML(yamlOut)
	if err != nil {
		t.Fatalf("YAML round-trip: %v", err)
	}
	d3, err := specRoundTrip.Digest()
	if err != nil || d3 != d1 {
		t.Fatalf("YAML round-trip digest mismatch: %s vs %s (%v)", d3, d1, err)
	}

	// Convert to QuorumPolicy.
	qp, err := spec.ToQuorumPolicy()
	if err != nil {
		t.Fatalf("ToQuorumPolicy: %v", err)
	}
	if qp.Schema != QuorumPolicySchema || qp.K != 2 || qp.N != 3 || qp.MinDistinctOperators != 2 || qp.MinDistinctHosts != 2 {
		t.Fatalf("unexpected quorum policy: %+v", qp)
	}

	// Bare integer quorum shorthand in YAML ("quorum: 2").
	shortYAML := strings.Replace(yamlSpec, "quorum:\n  k: 2\n  n: 3", "quorum: 2", 1)
	shortSpec, err := ParseReproductionSpecYAML([]byte(shortYAML))
	if err != nil || shortSpec.Quorum.K != 2 || shortSpec.Quorum.N != 3 {
		t.Fatalf("shorthand quorum failed: %+v %v", shortSpec.Quorum, err)
	}

	// Negative parser & validation checks.
	negCases := []struct {
		name string
		raw  string
	}{
		{"duplicate_json_key", `{"method":"byte","Method":"byte","builders":[],"quorum":1,"on_disagreement":"fail"}`},
		{"unknown_json_field", `{"method":"byte","unknown":true,"builders":[],"quorum":1,"on_disagreement":"fail"}`},
		{"duplicate_yaml_key", yamlSpec + "\nmethod: byte\n"},
		{"yaml_alias_bomb", "anchor: &a [1, 2]\nmethod: *a\n"},
		{"multi_doc_yaml", yamlSpec + "\n---\nmethod: byte\n"},
		{"invalid_method", strings.Replace(yamlSpec, "method: numerical", "method: magic", 2)},
		{"invalid_on_disagreement", strings.Replace(yamlSpec, "on_disagreement: escalate", "on_disagreement: ignore", 1)},
		{"quorum_exceeds_n", strings.Replace(yamlSpec, "k: 2", "k: 4", 1)},
		{"weakened_distinct_operators", yamlSpec + "\n"}, // tested via struct below
	}
	for _, tc := range negCases[:len(negCases)-1] {
		if _, err := ParseReproductionSpec([]byte(tc.raw)); err == nil {
			t.Fatalf("%s: expected parse/validation error", tc.name)
		}
	}

	weak := spec
	weak.Independence.MinDistinctOperators = 1
	if err := weak.Validate(); !errors.Is(err, ErrInsufficientIndependence) {
		t.Fatalf("weakened distinct_operators: got %v, want ErrInsufficientIndependence", err)
	}
	dupKey := spec
	dupKey.Builders = []BuilderSpec{spec.Builders[0], {BuilderID: "clone", Key: spec.Builders[0].Key, OperatorID: "op-2", HostID: "host-2"}}
	dupKey.Quorum = QuorumSpec{K: 2, N: 2}
	if err := dupKey.Validate(); err == nil {
		t.Fatal("accepted duplicate builder key under distinct_identities=true")
	}
}

func TestVerifyCapsuleReceiptFarisAndNegativeSecurity(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	created := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	expires := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	signer := newTestIdentity(t)
	other := newTestIdentity(t)

	payload := CapsuleReceiptPayload{
		Schema:         CapsuleReceiptSchema,
		BuilderID:      "builder-1",
		Role:           "owner",
		OperatorID:     "op-1",
		HostID:         "host-1",
		SourceRevision: "git:1234",
		RecipeDigest:   strings.Repeat("b", 64),
		Method:         MethodByte,
		ArtifactName:   "release.bin",
		ArtifactSHA256: strings.Repeat("a", 64),
		ArtifactSize:   1024,
	}

	// Embedded .faris receipt.
	emb, err := SignCapsuleReceipt(signer.id, payload, FarisSignOptions{
		ContentKind:  "attestation",
		CreatedAtUTC: created,
		ExpiresAtUTC: expires,
		Retention:    &FarisRetentionPolicy{Mode: "standard", DeleteAfterExpiry: true},
		Labels:       map[string]string{"operator_id": "op-1", "host_id": "host-1"},
	})
	if err != nil {
		t.Fatalf("SignCapsuleReceipt: %v", err)
	}
	vr, err := VerifyCapsuleReceipt(emb, signer.pub, CapsuleReceiptOptions{
		Now:               now,
		ExpectedMethod:    MethodByte,
		RequireRetainable: true,
	})
	if err != nil || vr.Verdict != VerdictReproduced || vr.OperatorID != "op-1" || vr.HostID != "host-1" {
		t.Fatalf("VerifyCapsuleReceipt embedded: %+v %v", vr, err)
	}

	// Exact expiry boundary fails closed with ErrExpired and VerdictExpired.
	expVR, err := VerifyCapsuleReceipt(emb, signer.pub, CapsuleReceiptOptions{Now: expires})
	if !errors.Is(err, ErrExpired) || expVR.Verdict != VerdictExpired || !expVR.Expired {
		t.Fatalf("exact expiry boundary: %+v %v", expVR, err)
	}
	// 1ns before expiry succeeds.
	if _, err := VerifyCapsuleReceipt(emb, signer.pub, CapsuleReceiptOptions{Now: expires.Add(-time.Nanosecond)}); err != nil {
		t.Fatalf("1ns before expiry failed: %v", err)
	}

	// Detached .faris receipt.
	rawPayload, _ := json.Marshal(payload)
	det, err := SignFaris(signer.id, rawPayload, FarisSignOptions{
		ContentKind:  "attestation",
		Detached:     true,
		CreatedAtUTC: created,
		ExpiresAtUTC: expires,
	})
	if err != nil {
		t.Fatal(err)
	}
	if vrDet, err := VerifyCapsuleReceipt(det, signer.pub, CapsuleReceiptOptions{
		DetachedPayload: rawPayload,
		Now:             now,
	}); err != nil || vrDet.Verdict != VerdictReproduced {
		t.Fatalf("VerifyCapsuleReceipt detached: %+v %v", vrDet, err)
	}

	// Negative tests: wrong key, bit flip in payload/sig/footer, label conflict, ephemeral retention.
	if _, err := VerifyCapsuleReceipt(emb, other.pub, CapsuleReceiptOptions{Now: now}); !errors.Is(err, ErrSignatureInvalid) {
		t.Fatalf("wrong pinned key: got %v", err)
	}
	tamperedFooter := append([]byte(nil), emb...)
	tamperedFooter[len(tamperedFooter)-1] ^= 0x01
	if _, err := VerifyCapsuleReceipt(tamperedFooter, signer.pub, CapsuleReceiptOptions{Now: now}); !errors.Is(err, ErrTampered) {
		t.Fatalf("tampered footer: got %v", err)
	}
	tamperedSig := append([]byte(nil), emb...)
	tamperedSig[len(tamperedSig)-33] ^= 0x80
	// Recompute footer so signature check is isolated.
	newFoot := sha256.Sum256(tamperedSig[:len(tamperedSig)-32])
	copy(tamperedSig[len(tamperedSig)-32:], newFoot[:])
	if _, err := VerifyCapsuleReceipt(tamperedSig, signer.pub, CapsuleReceiptOptions{Now: now}); !errors.Is(err, ErrSignatureInvalid) {
		t.Fatalf("tampered signature: got %v", err)
	}

	conflict, err := SignCapsuleReceipt(signer.id, payload, FarisSignOptions{
		CreatedAtUTC: created,
		Labels:       map[string]string{"operator_id": "op-different"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyCapsuleReceipt(conflict, signer.pub, CapsuleReceiptOptions{Now: now}); !errors.Is(err, ErrTampered) {
		t.Fatalf("label/payload operator conflict: got %v", err)
	}

	ephemeral, err := SignCapsuleReceipt(signer.id, payload, FarisSignOptions{
		CreatedAtUTC: created,
		Retention:    &FarisRetentionPolicy{Mode: "ephemeral"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyCapsuleReceipt(ephemeral, signer.pub, CapsuleReceiptOptions{
		Now:               now,
		RequireRetainable: true,
	}); !errors.Is(err, ErrRetentionViolation) {
		t.Fatalf("ephemeral retention under retain_receipts: got %v", err)
	}

	// testis/witness-payload/v1 wrapped inside .faris.
	witnessPayload, _ := json.Marshal(map[string]any{
		"schema":               WitnessPayloadSchema,
		"request_id":           strings.Repeat("1", 32),
		"role":                 "witness",
		"builder_id":           signer.pub.ID(),
		"operator_id":          "op-witness",
		"host_id":              "host-witness",
		"source_revision":      strings.Repeat("a", 64),
		"recipe_digest":        strings.Repeat("b", 64),
		"method":               MethodByte,
		"method_policy_sha256": strings.Repeat("c", 64),
		"artifact_name":        "app.bin",
		"artifact_sha256":      strings.Repeat("d", 64),
		"artifact_size":        42,
		"signer_id":            signer.pub.ID(),
		"created_at_utc":       created.Format(time.RFC3339Nano),
		"expires_at_utc":       expires.Format(time.RFC3339Nano),
	})
	witnessFaris, err := SignFaris(signer.id, witnessPayload, FarisSignOptions{
		ContentKind:  "attestation",
		CreatedAtUTC: created,
		ExpiresAtUTC: expires,
	})
	if err != nil {
		t.Fatal(err)
	}
	if vrW, err := VerifyCapsuleReceipt(witnessFaris, signer.pub, CapsuleReceiptOptions{Now: now}); err != nil || vrW.OperatorID != "op-witness" || vrW.HostID != "host-witness" {
		t.Fatalf("testis witness payload in .faris: %+v %v", vrW, err)
	}
}

func TestEvaluateCapsulePolicyAntiSybilIndependence(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	created := now.Add(-time.Hour)
	b1 := newTestIdentity(t)
	b2 := newTestIdentity(t)
	artSHA := strings.Repeat("e", 64)
	recipe := strings.Repeat("b", 64)

	signFor := func(id testIdentity, bid, op, host string) []byte {
		t.Helper()
		raw, err := SignCapsuleReceipt(id.id, CapsuleReceiptPayload{
			BuilderID:      bid,
			OperatorID:     op,
			HostID:         host,
			SourceRevision: "git:sha1",
			RecipeDigest:   recipe,
			Method:         MethodByte,
			ArtifactSHA256: artSHA,
			ArtifactSize:   100,
		}, FarisSignOptions{CreatedAtUTC: created})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}

	baseSpec := ReproductionSpec{
		Method: MethodByte,
		Builders: []BuilderSpec{
			{BuilderID: "b1", Role: "owner", Key: b1.pub},
			{BuilderID: "b2", Role: "witness", Key: b2.pub},
		},
		Quorum: QuorumSpec{K: 2, N: 2},
		Independence: IndependenceSpec{
			DistinctIdentities: true,
			DistinctHosts:      true,
			DistinctOperators:  true,
		},
		OnDisagreement: DisagreementRecord,
	}

	// 1. Distinct keys ONLY (no operator_id / host_id anywhere) MUST fail closed!
	evMissing := EvaluateCapsulePolicy(baseSpec, CapsulePolicyInput{
		Receipts: []BuilderReceiptInput{
			{BuilderID: "b1", ReceiptBytes: signFor(b1, "b1", "", "")},
			{BuilderID: "b2", ReceiptBytes: signFor(b2, "b2", "", "")},
		},
		Now: now,
	})
	if evMissing.Verdict != VerdictUnverifiable || evMissing.Allowed || evMissing.Action != ActionFail || evMissing.DistinctOperators != 0 || evMissing.DistinctHosts != 0 {
		t.Fatalf("distinct keys without explicit operator/host must fail closed: %+v", evMissing)
	}

	// 2. Distinct keys + distinct hosts, SAME operator -> unverifiable (same_operator).
	evSameOp := EvaluateCapsulePolicy(baseSpec, CapsulePolicyInput{
		Receipts: []BuilderReceiptInput{
			{BuilderID: "b1", ReceiptBytes: signFor(b1, "b1", "op-shared", "host-1")},
			{BuilderID: "b2", ReceiptBytes: signFor(b2, "b2", "op-shared", "host-2")},
		},
		Now: now,
	})
	if evSameOp.Verdict != VerdictUnverifiable || evSameOp.Allowed || evSameOp.DistinctOperators != 1 || evSameOp.DistinctHosts != 2 {
		t.Fatalf("same operator must fail closed: %+v", evSameOp)
	}
	hasSameOp := false
	for _, iss := range evSameOp.Issues {
		if iss.Code == ReasonSameOperator {
			hasSameOp = true
		}
	}
	if !hasSameOp {
		t.Fatalf("expected same_operator issue code, got %+v", evSameOp.Issues)
	}

	// 3. Distinct keys + distinct operators, SAME host -> unverifiable (same_host).
	evSameHost := EvaluateCapsulePolicy(baseSpec, CapsulePolicyInput{
		Receipts: []BuilderReceiptInput{
			{BuilderID: "b1", ReceiptBytes: signFor(b1, "b1", "op-1", "host-shared")},
			{BuilderID: "b2", ReceiptBytes: signFor(b2, "b2", "op-2", "host-shared")},
		},
		Now: now,
	})
	if evSameHost.Verdict != VerdictUnverifiable || evSameHost.Allowed || evSameHost.DistinctHosts != 1 {
		t.Fatalf("same host must fail closed: %+v", evSameHost)
	}

	// 4. Signed receipt operator contradicts pinned BuilderSpec.OperatorID -> unverifiable.
	pinnedSpec := baseSpec
	pinnedSpec.Builders = []BuilderSpec{
		{BuilderID: "b1", Role: "owner", Key: b1.pub, OperatorID: "op-pinned-1", HostID: "host-1"},
		{BuilderID: "b2", Role: "witness", Key: b2.pub, OperatorID: "op-pinned-2", HostID: "host-2"},
	}
	evConflict := EvaluateCapsulePolicy(pinnedSpec, CapsulePolicyInput{
		Receipts: []BuilderReceiptInput{
			{BuilderID: "b1", ReceiptBytes: signFor(b1, "b1", "op-spoofed", "host-1")},
			{BuilderID: "b2", ReceiptBytes: signFor(b2, "b2", "op-pinned-2", "host-2")},
		},
		Now: now,
	})
	if evConflict.Verdict != VerdictUnverifiable || evConflict.Allowed {
		t.Fatalf("operator contradiction must fail closed: %+v", evConflict)
	}

	// 5. Same local artifact file aliased by two builders -> unverifiable.
	tmp := t.TempDir()
	sharedFile := filepath.Join(tmp, "shared.bin")
	if err := os.WriteFile(sharedFile, []byte("same"), 0o600); err != nil {
		t.Fatal(err)
	}
	sharedSHA := digestBytes([]byte("same"))
	signShared := func(id testIdentity, bid, op, host string) []byte {
		r, err := SignCapsuleReceipt(id.id, CapsuleReceiptPayload{
			BuilderID: bid, OperatorID: op, HostID: host,
			SourceRevision: "git:sha1", RecipeDigest: recipe,
			Method: MethodByte, ArtifactSHA256: sharedSHA, ArtifactSize: 4,
		}, FarisSignOptions{CreatedAtUTC: created})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	evAlias := EvaluateCapsulePolicy(baseSpec, CapsulePolicyInput{
		Receipts: []BuilderReceiptInput{
			{BuilderID: "b1", ReceiptBytes: signShared(b1, "b1", "op-1", "host-1"), ArtifactPath: sharedFile},
			{BuilderID: "b2", ReceiptBytes: signShared(b2, "b2", "op-2", "host-2"), ArtifactPath: sharedFile},
		},
		Now: now,
	})
	if evAlias.Verdict != VerdictUnverifiable {
		t.Fatalf("aliased artifact file must fail closed: %+v", evAlias)
	}

	// 6. Distinct keys + explicit distinct operators + explicit distinct hosts -> reproduced!
	evOK := EvaluateCapsulePolicy(baseSpec, CapsulePolicyInput{
		Receipts: []BuilderReceiptInput{
			{BuilderID: "b1", ReceiptBytes: signFor(b1, "b1", "op-1", "host-1")},
			{BuilderID: "b2", ReceiptBytes: signFor(b2, "b2", "op-2", "host-2")},
		},
		Now: now,
	})
	if evOK.Verdict != VerdictReproduced || !evOK.Allowed || evOK.Action != ActionAllow ||
		evOK.DistinctIdentities != 2 || evOK.DistinctOperators != 2 || evOK.DistinctHosts != 2 {
		t.Fatalf("valid independent quorum failed: %+v", evOK)
	}
}

func TestEvaluateCapsulePolicyAllEightLifecycleStatesAndOnDisagreement(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	created := now.Add(-time.Hour)
	expires := now.Add(time.Hour)
	b1 := newTestIdentity(t)
	b2 := newTestIdentity(t)
	b3 := newTestIdentity(t)
	revoker := newTestIdentity(t)

	recipe := strings.Repeat("b", 64)
	artA := strings.Repeat("a", 64)
	artB := strings.Repeat("c", 64)
	artC := strings.Repeat("d", 64)

	spec := ReproductionSpec{
		Method: MethodByte,
		Builders: []BuilderSpec{
			{BuilderID: "b1", Role: "owner", Key: b1.pub, OperatorID: "op-1", HostID: "host-1"},
			{BuilderID: "b2", Role: "witness", Key: b2.pub, OperatorID: "op-2", HostID: "host-2"},
			{BuilderID: "b3", Role: "reproducer", Key: b3.pub, OperatorID: "op-3", HostID: "host-3"},
		},
		Quorum: QuorumSpec{K: 2, N: 3},
		Independence: IndependenceSpec{
			DistinctIdentities: true,
			DistinctHosts:      true,
			DistinctOperators:  true,
		},
		Evidence:       EvidenceSpec{RetainReceipts: true, MaxAgeSeconds: 7200},
		OnDisagreement: DisagreementFail,
		RevocationKeys: []nex.Public{revoker.pub},
	}

	mkReceipt := func(id testIdentity, bid, art string, exp time.Time) []byte {
		t.Helper()
		raw, err := SignCapsuleReceipt(id.id, CapsuleReceiptPayload{
			BuilderID: bid, SourceRevision: "git:v1", RecipeDigest: recipe,
			Method: MethodByte, ArtifactSHA256: art, ArtifactSize: 64,
		}, FarisSignOptions{CreatedAtUTC: created, ExpiresAtUTC: exp})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}

	r1A := mkReceipt(b1, "b1", artA, expires)
	r2A := mkReceipt(b2, "b2", artA, expires)
	r2B := mkReceipt(b2, "b2", artB, expires)
	r3C := mkReceipt(b3, "b3", artC, expires)

	// 1. reproduced (2-of-3 quorum)
	ev := EvaluateCapsulePolicy(spec, CapsulePolicyInput{
		Receipts: []BuilderReceiptInput{{BuilderID: "b1", ReceiptBytes: r1A}, {BuilderID: "b2", ReceiptBytes: r2A}},
		Now:      now,
	})
	if ev.Verdict != VerdictReproduced || !ev.Allowed || ev.Action != ActionAllow || len(ev.RetainedReceiptHashes) != 2 {
		t.Fatalf("1. reproduced failed: %+v", ev)
	}

	// 2. signed_mismatch + OnDisagreement = fail | escalate | record
	spec2of2 := spec
	spec2of2.Builders = spec.Builders[:2]
	spec2of2.Quorum = QuorumSpec{K: 2, N: 2}
	for _, policy := range []struct {
		mode    string
		wantAct string
		wantEsc bool
		wantRec bool
	}{
		{DisagreementFail, ActionFail, false, false},
		{DisagreementEscalate, ActionEscalate, true, false},
		{DisagreementRecord, ActionRecord, false, true},
	} {
		s := spec2of2
		s.OnDisagreement = policy.mode
		evM := EvaluateCapsulePolicy(s, CapsulePolicyInput{
			Receipts: []BuilderReceiptInput{{BuilderID: "b1", ReceiptBytes: r1A}, {BuilderID: "b2", ReceiptBytes: r2B}},
			Now:      now,
		})
		if evM.Verdict != VerdictSignedMismatch || evM.Allowed || evM.Action != policy.wantAct ||
			evM.EscalationRequired != policy.wantEsc || evM.Recorded != policy.wantRec {
			t.Fatalf("2. signed_mismatch (%s): %+v", policy.mode, evM)
		}
	}

	// 3. unverifiable (tampered receipt) — ALWAYS ActionFail even with OnDisagreement=record.
	recSpec := spec
	recSpec.OnDisagreement = DisagreementRecord
	badR2 := append([]byte(nil), r2A...)
	badR2[len(badR2)-1] ^= 0xff
	evU := EvaluateCapsulePolicy(recSpec, CapsulePolicyInput{
		Receipts: []BuilderReceiptInput{{BuilderID: "b1", ReceiptBytes: r1A}, {BuilderID: "b2", ReceiptBytes: badR2}},
		Now:      now,
	})
	if evU.Verdict != VerdictUnverifiable || evU.Allowed || evU.Action != ActionFail {
		t.Fatalf("3. unverifiable must fail closed: %+v", evU)
	}

	// 4. unavailable (only 1 of 3 submitted; remaining 2 could still satisfy K=2)
	evUnavail := EvaluateCapsulePolicy(spec, CapsulePolicyInput{
		Receipts: []BuilderReceiptInput{{BuilderID: "b1", ReceiptBytes: r1A}},
		Now:      now,
	})
	if evUnavail.Verdict != VerdictUnavailable || evUnavail.Allowed || len(evUnavail.UnavailableBuilders) != 2 {
		t.Fatalf("4. unavailable: %+v", evUnavail)
	}

	// 5. inconclusive (3-way tie with K=2, N=3: A vs B vs C)
	evInc := EvaluateCapsulePolicy(spec, CapsulePolicyInput{
		Receipts: []BuilderReceiptInput{
			{BuilderID: "b1", ReceiptBytes: r1A},
			{BuilderID: "b2", ReceiptBytes: r2B},
			{BuilderID: "b3", ReceiptBytes: r3C},
		},
		Now: now,
	})
	if evInc.Verdict != VerdictInconclusive || evInc.Allowed {
		t.Fatalf("5. inconclusive (3-way tie): %+v", evInc)
	}

	// 6. stale (explicit upstream staleness marker)
	evStale := EvaluateCapsulePolicy(spec, CapsulePolicyInput{
		Receipts:    []BuilderReceiptInput{{BuilderID: "b1", ReceiptBytes: r1A}, {BuilderID: "b2", ReceiptBytes: r2A}},
		StaleReason: "toolchain digest rotated",
		Now:         now,
	})
	if evStale.Verdict != VerdictStale || evStale.Allowed {
		t.Fatalf("6. stale: %+v", evStale)
	}

	// 7. expired (at exact ExpiresAtUTC boundary AND via MaxAgeSeconds) — ALWAYS ActionFail.
	evExp := EvaluateCapsulePolicy(recSpec, CapsulePolicyInput{
		Receipts: []BuilderReceiptInput{{BuilderID: "b1", ReceiptBytes: r1A}, {BuilderID: "b2", ReceiptBytes: r2A}},
		Now:      expires,
	})
	if evExp.Verdict != VerdictExpired || evExp.Allowed || evExp.Action != ActionFail {
		t.Fatalf("7. expired: %+v", evExp)
	}
	// MaxAgeSeconds check (non-expiring receipt exceeding max_age_seconds).
	shortAgeSpec := recSpec
	shortAgeSpec.Evidence.MaxAgeSeconds = 60
	r1NoExp := mkReceipt(b1, "b1", artA, time.Time{})
	r2NoExp := mkReceipt(b2, "b2", artA, time.Time{})
	evMaxAge := EvaluateCapsulePolicy(shortAgeSpec, CapsulePolicyInput{
		Receipts: []BuilderReceiptInput{{BuilderID: "b1", ReceiptBytes: r1NoExp}, {BuilderID: "b2", ReceiptBytes: r2NoExp}},
		Now:      now,
	})
	if evMaxAge.Verdict != VerdictExpired || evMaxAge.Action != ActionFail {
		t.Fatalf("7b. max_age_seconds expired: %+v", evMaxAge)
	}

	// 8. revoked (verified revocation takes precedence over expired & stale; unpinned revocation fails closed as unverifiable).
	rev, err := SignRevocation(revoker.id, "signer_id", b1.pub.ID(), "compromised key", created, created)
	if err != nil {
		t.Fatal(err)
	}
	evRev := EvaluateCapsulePolicy(recSpec, CapsulePolicyInput{
		Receipts:    []BuilderReceiptInput{{BuilderID: "b1", ReceiptBytes: r1A}, {BuilderID: "b2", ReceiptBytes: r2A}},
		Revocations: []RevocationRecord{rev},
		StaleReason: "also stale",
		Now:         expires, // also expired -> revoked MUST take precedence!
	})
	if evRev.Verdict != VerdictRevoked || evRev.Allowed || evRev.Action != ActionFail {
		t.Fatalf("8. revoked precedence: %+v", evRev)
	}
	// Unpinned revoker must NOT be trusted -> unverifiable.
	rogueRev, err := SignRevocation(b3.id, "signer_id", b1.pub.ID(), "forged revocation", created, created)
	if err != nil {
		t.Fatal(err)
	}
	evRogue := EvaluateCapsulePolicy(recSpec, CapsulePolicyInput{
		Receipts:    []BuilderReceiptInput{{BuilderID: "b1", ReceiptBytes: r1A}, {BuilderID: "b2", ReceiptBytes: r2A}},
		Revocations: []RevocationRecord{rogueRev},
		Now:         now,
	})
	if evRogue.Verdict != VerdictUnverifiable {
		t.Fatalf("unpinned revocation must yield unverifiable, got %+v", evRogue)
	}
}

func TestEvaluateCapsulePolicyAllSevenMethods(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	created := now.Add(-time.Minute)
	b1 := newTestIdentity(t)
	b2 := newTestIdentity(t)
	recipe := strings.Repeat("b", 64)
	digest := strings.Repeat("f", 64)

	base := func(method string, mp json.RawMessage) ReproductionSpec {
		return ReproductionSpec{
			Method:       method,
			MethodPolicy: mp,
			Builders: []BuilderSpec{
				{BuilderID: "b1", Role: "owner", Key: b1.pub, OperatorID: "op-1", HostID: "host-1"},
				{BuilderID: "b2", Role: "witness", Key: b2.pub, OperatorID: "op-2", HostID: "host-2"},
			},
			Quorum:         QuorumSpec{K: 2, N: 2},
			Independence:   IndependenceSpec{DistinctIdentities: true, DistinctHosts: true, DistinctOperators: true},
			OnDisagreement: DisagreementFail,
		}
	}

	// Non-byte digest-based modes: structural, behavioral, environment, provenance.
	for _, m := range []string{MethodStructural, MethodBehavioral, MethodEnvironment, MethodProvenance} {
		spec := base(m, nil)
		r1, _ := SignCapsuleReceipt(b1.id, CapsuleReceiptPayload{
			BuilderID: "b1", SourceRevision: "git:1", RecipeDigest: recipe, Method: m, MethodDigest: digest,
		}, FarisSignOptions{CreatedAtUTC: created})
		r2, _ := SignCapsuleReceipt(b2.id, CapsuleReceiptPayload{
			BuilderID: "b2", SourceRevision: "git:1", RecipeDigest: recipe, Method: m, MethodDigest: digest,
		}, FarisSignOptions{CreatedAtUTC: created})
		ev := EvaluateCapsulePolicy(spec, CapsulePolicyInput{
			Receipts: []BuilderReceiptInput{{BuilderID: "b1", ReceiptBytes: r1}, {BuilderID: "b2", ReceiptBytes: r2}},
			Now:      now,
		})
		if ev.Verdict != VerdictReproduced {
			t.Fatalf("method %s failed: %+v", m, ev)
		}
	}

	// Numerical tolerance: within tolerance -> reproduced; outside -> signed_mismatch.
	numSpec := base(MethodNumerical, json.RawMessage(`{"schema":"speculum/method-policy/v1","method":"numerical","numerical":{"max_abs_error":0.01,"max_rel_error":0.0}}`))
	mpHash, _ := numSpec.EffectiveMethodPolicySHA256()
	n1, _ := SignCapsuleReceipt(b1.id, CapsuleReceiptPayload{
		BuilderID: "b1", SourceRevision: "git:1", RecipeDigest: recipe, Method: MethodNumerical, MethodPolicySHA256: mpHash,
		NumericMetrics: []MetricEntry{{Name: "loss", Value: 1.000}},
	}, FarisSignOptions{CreatedAtUTC: created})
	n2OK, _ := SignCapsuleReceipt(b2.id, CapsuleReceiptPayload{
		BuilderID: "b2", SourceRevision: "git:1", RecipeDigest: recipe, Method: MethodNumerical, MethodPolicySHA256: mpHash,
		NumericMetrics: []MetricEntry{{Name: "loss", Value: 1.005}},
	}, FarisSignOptions{CreatedAtUTC: created})
	n2Bad, _ := SignCapsuleReceipt(b2.id, CapsuleReceiptPayload{
		BuilderID: "b2", SourceRevision: "git:1", RecipeDigest: recipe, Method: MethodNumerical, MethodPolicySHA256: mpHash,
		NumericMetrics: []MetricEntry{{Name: "loss", Value: 1.500}},
	}, FarisSignOptions{CreatedAtUTC: created})

	if ev := EvaluateCapsulePolicy(numSpec, CapsulePolicyInput{
		Receipts: []BuilderReceiptInput{{BuilderID: "b1", ReceiptBytes: n1}, {BuilderID: "b2", ReceiptBytes: n2OK}},
		Now:      now,
	}); ev.Verdict != VerdictReproduced {
		t.Fatalf("numerical within tolerance: %+v", ev)
	}
	if ev := EvaluateCapsulePolicy(numSpec, CapsulePolicyInput{
		Receipts: []BuilderReceiptInput{{BuilderID: "b1", ReceiptBytes: n1}, {BuilderID: "b2", ReceiptBytes: n2Bad}},
		Now:      now,
	}); ev.Verdict != VerdictSignedMismatch {
		t.Fatalf("numerical outside tolerance: %+v", ev)
	}

	// Statistical tolerance: indeterminate band & insufficient samples -> inconclusive.
	statSpec := base(MethodStatistical, json.RawMessage(`{"schema":"speculum/method-policy/v1","method":"statistical","statistical":{"min_samples":30,"max_delta":0.02,"indeterminate_margin":0.03}}`))
	statHash, _ := statSpec.EffectiveMethodPolicySHA256()
	s1, _ := SignCapsuleReceipt(b1.id, CapsuleReceiptPayload{
		BuilderID: "b1", SourceRevision: "git:1", RecipeDigest: recipe, Method: MethodStatistical, MethodPolicySHA256: statHash,
		StatSampleCount: 50, StatMetrics: []MetricEntry{{Name: "pass_rate", Value: 0.90}},
	}, FarisSignOptions{CreatedAtUTC: created})
	s2Indet, _ := SignCapsuleReceipt(b2.id, CapsuleReceiptPayload{
		BuilderID: "b2", SourceRevision: "git:1", RecipeDigest: recipe, Method: MethodStatistical, MethodPolicySHA256: statHash,
		StatSampleCount: 50, StatMetrics: []MetricEntry{{Name: "pass_rate", Value: 0.94}}, // delta=0.04 in (0.02, 0.05]
	}, FarisSignOptions{CreatedAtUTC: created})
	if ev := EvaluateCapsulePolicy(statSpec, CapsulePolicyInput{
		Receipts: []BuilderReceiptInput{{BuilderID: "b1", ReceiptBytes: s1}, {BuilderID: "b2", ReceiptBytes: s2Indet}},
		Now:      now,
	}); ev.Verdict != VerdictInconclusive {
		t.Fatalf("statistical indeterminate margin: %+v", ev)
	}
	s2LowN, _ := SignCapsuleReceipt(b2.id, CapsuleReceiptPayload{
		BuilderID: "b2", SourceRevision: "git:1", RecipeDigest: recipe, Method: MethodStatistical, MethodPolicySHA256: statHash,
		StatSampleCount: 10, StatMetrics: []MetricEntry{{Name: "pass_rate", Value: 0.90}},
	}, FarisSignOptions{CreatedAtUTC: created})
	if ev := EvaluateCapsulePolicy(statSpec, CapsulePolicyInput{
		Receipts: []BuilderReceiptInput{{BuilderID: "b1", ReceiptBytes: s1}, {BuilderID: "b2", ReceiptBytes: s2LowN}},
		Now:      now,
	}); ev.Verdict != VerdictInconclusive {
		t.Fatalf("statistical below min_samples: %+v", ev)
	}
}

func TestVerifyCapsuleFullRedactedEncryptedAndTamper(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	created := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	expires := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	sealer := newTestIdentity(t)
	b1 := newTestIdentity(t)
	b2 := newTestIdentity(t)
	revoker := newTestIdentity(t)

	builders := []BuilderSpec{
		{BuilderID: "b1", Role: "owner", Key: b1.pub, OperatorID: "op-1", HostID: "host-1"},
		{BuilderID: "b2", Role: "witness", Key: b2.pub, OperatorID: "op-2", HostID: "host-2"},
	}
	spec := ReproductionSpec{
		Method:         MethodByte,
		Builders:       builders,
		Quorum:         QuorumSpec{K: 2, N: 2},
		Independence:   IndependenceSpec{DistinctIdentities: true, DistinctHosts: true, DistinctOperators: true},
		Evidence:       EvidenceSpec{RetainReceipts: true},
		OnDisagreement: DisagreementFail,
		SealerKeys:     []nex.Public{sealer.pub},
		RevocationKeys: []nex.Public{revoker.pub},
	}

	// Full capsule.
	fullCap := buildTestCapsule(t, capsuleBuildOpts{
		sealer: sealer, builders: builders, disclosureMode: "full", createdAt: created, expiresAt: expires,
	})
	if ev := EvaluateCapsulePolicy(spec, CapsulePolicyInput{CapsuleBytes: fullCap, Now: now}); ev.Verdict != VerdictReproduced || !ev.Allowed {
		t.Fatalf("full capsule evaluation failed: %+v", ev)
	}
	// VerifyCapsuleReceipt accepts direct .speculum ZIP too.
	if vr, err := VerifyCapsuleReceipt(fullCap, sealer.pub, CapsuleReceiptOptions{Now: now}); err != nil || vr.Verdict != VerdictReproduced {
		t.Fatalf("VerifyCapsuleReceipt on .speculum ZIP: %+v %v", vr, err)
	}

	// Redacted capsule with detached seal.faris.
	redCap := buildTestCapsule(t, capsuleBuildOpts{
		sealer: sealer, builders: builders, disclosureMode: "redacted", detachedSeal: true, createdAt: created, expiresAt: expires,
	})
	if res, err := VerifyCapsule(CapsuleVerifyOptions{CapsuleBytes: redCap, SealerKeys: []nex.Public{sealer.pub}, Now: now}); err != nil || res.RedactedCount != 1 || res.Verdict != VerdictReproduced {
		t.Fatalf("redacted capsule failed: %+v %v", res, err)
	}

	// Encrypted capsule (.farix entry + outer Ed25519 verification) satisfies evidence.encrypted=true.
	encSpec := spec
	encSpec.Evidence.Encrypted = true
	encCap := buildTestCapsule(t, capsuleBuildOpts{
		sealer: sealer, builders: builders, disclosureMode: "encrypted", farixRecipient: &b2.pub, createdAt: created, expiresAt: expires,
	})
	if ev := EvaluateCapsulePolicy(encSpec, CapsulePolicyInput{CapsuleBytes: encCap, Now: now}); ev.Verdict != VerdictReproduced || !ev.Allowed {
		t.Fatalf("encrypted capsule failed: %+v", ev)
	}
	// Full (plaintext) capsule MUST be rejected when evidence.encrypted=true!
	if ev := EvaluateCapsulePolicy(encSpec, CapsulePolicyInput{CapsuleBytes: fullCap, Now: now}); ev.Verdict != VerdictUnverifiable || ev.Allowed {
		t.Fatalf("plaintext capsule allowed under evidence.encrypted=true: %+v", ev)
	}

	// Capsule claiming "reproduced" with same_operator MUST be rejected by EvaluateCapsulePolicy!
	sybilBuilders := []BuilderSpec{
		{BuilderID: "b1", Role: "owner", Key: b1.pub, OperatorID: "op-same", HostID: "host-1"},
		{BuilderID: "b2", Role: "witness", Key: b2.pub, OperatorID: "op-same", HostID: "host-2"},
	}
	sybilCap := buildTestCapsule(t, capsuleBuildOpts{
		sealer: sealer, builders: sybilBuilders, disclosureMode: "full", createdAt: created, expiresAt: expires,
	})
	if ev := EvaluateCapsulePolicy(spec, CapsulePolicyInput{CapsuleBytes: sybilCap, Now: now}); ev.Verdict != VerdictUnverifiable || ev.Allowed {
		t.Fatalf("sybil capsule accepted: %+v", ev)
	}

	// Embedded revocation inside capsule -> VerdictRevoked.
	rev, err := SignRevocation(revoker.id, "recipe_digest", strings.Repeat("b", 64), "bad recipe", created, created)
	if err != nil {
		t.Fatal(err)
	}
	revCap := buildTestCapsule(t, capsuleBuildOpts{
		sealer: sealer, builders: builders, revocations: []RevocationRecord{rev}, createdAt: created, expiresAt: expires,
	})
	if ev := EvaluateCapsulePolicy(spec, CapsulePolicyInput{CapsuleBytes: revCap, Now: now}); ev.Verdict != VerdictRevoked || ev.Allowed {
		t.Fatalf("embedded revocation capsule: %+v", ev)
	}

	// Negative tamper tests: tree_sha256 tamper, undeclared file, leaked redacted file, wrong sealer.
	tamperCases := []struct {
		name string
		raw  []byte
		key  nex.Public
	}{
		{"tampered_tree", buildTestCapsule(t, capsuleBuildOpts{sealer: sealer, builders: builders, tamperTree: true, createdAt: created}), sealer.pub},
		{"undeclared_zip_entry", buildTestCapsule(t, capsuleBuildOpts{sealer: sealer, builders: builders, extraZipFiles: map[string][]byte{"sneaky.txt": []byte("x")}, createdAt: created}), sealer.pub},
		{"leaked_redacted_plaintext", buildTestCapsule(t, capsuleBuildOpts{sealer: sealer, builders: builders, disclosureMode: "redacted", leakRedacted: true, createdAt: created}), sealer.pub},
		{"missing_redactions_json", buildTestCapsule(t, capsuleBuildOpts{sealer: sealer, builders: builders, disclosureMode: "redacted", omitRedactions: true, createdAt: created}), sealer.pub},
		{"wrong_sealer_key", fullCap, b1.pub},
	}
	for _, tc := range tamperCases {
		if res, err := VerifyCapsule(CapsuleVerifyOptions{CapsuleBytes: tc.raw, SealerKeys: []nex.Public{tc.key}, Now: now}); err == nil || res.Verdict != VerdictUnverifiable {
			t.Fatalf("%s: expected unverifiable error, got %+v %v", tc.name, res, err)
		}
	}
}

func TestStageCapsuleVisibilityInterruptionRecoveryAndTamper(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	created := now.Add(-time.Hour)
	expires := now.Add(2 * time.Hour)
	b1 := newTestIdentity(t)
	b2 := newTestIdentity(t)
	recipe := strings.Repeat("b", 64)

	dir := t.TempDir()
	artPath := filepath.Join(dir, "release.bin")
	artBytes := []byte("deterministic-release-artifact")
	if err := os.WriteFile(artPath, artBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	artSHA := digestBytes(artBytes)

	spec := ReproductionSpec{
		Method:         MethodByte,
		SourceRevision: "git:release-1",
		RecipeDigest:   recipe,
		Builders: []BuilderSpec{
			{BuilderID: "b1", Role: "owner", Key: b1.pub, OperatorID: "op-1", HostID: "host-1"},
			{BuilderID: "b2", Role: "witness", Key: b2.pub, OperatorID: "op-2", HostID: "host-2"},
		},
		Quorum:         QuorumSpec{K: 2, N: 2},
		Independence:   IndependenceSpec{DistinctIdentities: true, DistinctHosts: true, DistinctOperators: true},
		Evidence:       EvidenceSpec{RetainReceipts: true, MaxAgeSeconds: 7200},
		OnDisagreement: DisagreementEscalate,
	}

	r1, err := SignCapsuleReceipt(b1.id, CapsuleReceiptPayload{
		BuilderID: "b1", SourceRevision: "git:release-1", RecipeDigest: recipe,
		Method: MethodByte, ArtifactName: "release.bin", ArtifactSHA256: artSHA, ArtifactSize: int64(len(artBytes)),
	}, FarisSignOptions{CreatedAtUTC: created, ExpiresAtUTC: expires})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := SignCapsuleReceipt(b2.id, CapsuleReceiptPayload{
		BuilderID: "b2", SourceRevision: "git:release-1", RecipeDigest: recipe,
		Method: MethodByte, ArtifactName: "release.bin", ArtifactSHA256: artSHA, ArtifactSize: int64(len(artBytes)),
	}, FarisSignOptions{CreatedAtUTC: created, ExpiresAtUTC: expires})
	if err != nil {
		t.Fatal(err)
	}
	r2Mismatch, err := SignCapsuleReceipt(b2.id, CapsuleReceiptPayload{
		BuilderID: "b2", SourceRevision: "git:release-1", RecipeDigest: recipe,
		Method: MethodByte, ArtifactName: "release.bin", ArtifactSHA256: strings.Repeat("9", 64), ArtifactSize: 10,
	}, FarisSignOptions{CreatedAtUTC: created, ExpiresAtUTC: expires})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	staging := filepath.Join(dir, "stage")

	// 1. Policy-only staging: CheckPolicy succeeds, Proof fails (before visibility point).
	polStage, err := StageCapsule(ctx, staging, StageCapsuleOptions{Spec: spec, Now: now})
	if err != nil {
		t.Fatalf("policy-only StageCapsule: %v", err)
	}
	if err := CheckPolicy(staging, polStage.ReproductionSHA256, now); err != nil {
		t.Fatalf("CheckPolicy: %v", err)
	}
	if _, err := Proof(staging, polStage.ReproductionSHA256, now); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Proof before visibility commit: got %v, want os.ErrNotExist", err)
	}

	// 2. Unavailable witness stage: ErrNotReproduced, Proof still absent; recovery with full quorum succeeds.
	unavailRes, err := StageCapsule(ctx, staging, StageCapsuleOptions{
		Spec:  spec,
		Input: &CapsulePolicyInput{Receipts: []BuilderReceiptInput{{BuilderID: "b1", ReceiptBytes: r1}}},
		Now:   now,
	})
	if !errors.Is(err, ErrNotReproduced) || unavailRes.Verdict != VerdictUnavailable {
		t.Fatalf("unavailable StageCapsule: %+v %v", unavailRes, err)
	}
	if _, err := Proof(staging, polStage.ReproductionSHA256, now); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Proof after unavailable stage: got %v, want os.ErrNotExist", err)
	}

	// 3. Disagreement staging preserves Action=escalate and never makes Proof visible.
	mismatchStaging := filepath.Join(dir, "mismatch-stage")
	misRes, err := StageCapsule(ctx, mismatchStaging, StageCapsuleOptions{
		Spec: spec,
		Input: &CapsulePolicyInput{
			Receipts: []BuilderReceiptInput{
				{BuilderID: "b1", ReceiptBytes: r1},
				{BuilderID: "b2", ReceiptBytes: r2Mismatch},
			},
		},
		Now: now,
	})
	if !errors.Is(err, ErrNotReproduced) || !errors.Is(err, ErrDisagreement) || misRes.Action != ActionEscalate || !misRes.Evaluation.EscalationRequired {
		t.Fatalf("mismatch StageCapsule: %+v %v", misRes, err)
	}
	if _, err := Proof(mismatchStaging, misRes.ReproductionSHA256, now); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Proof after mismatch stage: got %v, want os.ErrNotExist", err)
	}

	// 4. Interruption BEFORE visibility point (portus MaxBytes=5): Proof MUST NOT be visible!
	fullInput := &CapsulePolicyInput{
		Receipts: []BuilderReceiptInput{
			{BuilderID: "b1", ReceiptBytes: r1},
			{BuilderID: "b2", ReceiptBytes: r2},
		},
	}
	_, err = StageCapsule(ctx, staging, StageCapsuleOptions{
		Spec:         spec,
		Input:        fullInput,
		ArtifactPath: artPath,
		Now:          now,
		TransferOpts: portus.Options{MaxBytes: 5},
	})
	if !errors.Is(err, portus.ErrInterrupted) {
		t.Fatalf("interrupted StageCapsule: got %v, want portus.ErrInterrupted", err)
	}
	if _, err := Proof(staging, polStage.ReproductionSHA256, now); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Proof after interrupted transfer must not be visible: got %v", err)
	}

	// 5. Recovery after interruption yields one consistent visible state; retry is idempotent.
	okStage, err := StageCapsule(ctx, staging, StageCapsuleOptions{
		Spec:         spec,
		Input:        fullInput,
		ArtifactPath: artPath,
		Now:          now,
	})
	if err != nil || okStage.Verdict != VerdictReproduced || okStage.DistinctOperators != 2 || okStage.DistinctHosts != 2 {
		t.Fatalf("recovered StageCapsule: %+v %v", okStage, err)
	}
	if _, err := StageCapsule(ctx, staging, StageCapsuleOptions{
		Spec:         spec,
		Input:        fullInput,
		ArtifactPath: artPath,
		Now:          now,
	}); err != nil {
		t.Fatalf("idempotent retry StageCapsule: %v", err)
	}

	// 6. After visibility point: deterministic Proof, VerifiedOutput, and PublishOutput!
	proof1, err := Proof(staging, okStage.ReproductionSHA256, now)
	if err != nil {
		t.Fatalf("Proof: %v", err)
	}
	proof2, err := Proof(staging, okStage.ReproductionSHA256, now.Add(time.Second))
	if err != nil || !bytes.Equal(proof1, proof2) {
		t.Fatalf("Proof must be deterministic across clock ticks: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(proof1, &parsed); err != nil || parsed["schema"] != ReproductionReceiptSchema || parsed["verdict"] != VerdictReproduced {
		t.Fatalf("unexpected receipt schema/verdict: %s", proof1)
	}
	fd, err := VerifiedOutput(proof1)
	if err != nil || fd.SHA256 != artSHA || fd.Size != int64(len(artBytes)) {
		t.Fatalf("VerifiedOutput: %+v %v", fd, err)
	}
	storeDir := filepath.Join(dir, "store")
	if err := os.MkdirAll(storeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	artRef, err := PublishOutput(ctx, staging, okStage.ReproductionSHA256, storeDir, proof1, "sha256:"+artSHA)
	if err != nil || artRef.Digest != artSHA || artRef.Size != uint64(len(artBytes)) {
		t.Fatalf("PublishOutput: %+v %v", artRef, err)
	}

	// 7. Post-commit expiry and disk tamper fail closed!
	if _, err := Proof(staging, okStage.ReproductionSHA256, expires); err == nil {
		t.Fatal("Proof accepted expired staged receipts")
	}
	// Tampering a staged .faris receipt file fails Proof before restoring it.
	receiptsDir := filepath.Join(staging, okStage.ReproductionSHA256, "receipts")
	dirEntries, err := os.ReadDir(receiptsDir)
	if err != nil || len(dirEntries) == 0 {
		t.Fatalf("expected staged receipts: %v", err)
	}
	firstReceiptPath := filepath.Join(receiptsDir, dirEntries[0].Name())
	origReceipt, err := os.ReadFile(firstReceiptPath)
	if err != nil {
		t.Fatal(err)
	}
	corruptReceipt := append([]byte(nil), origReceipt...)
	corruptReceipt[len(corruptReceipt)-1] ^= 0xff
	if err := os.WriteFile(firstReceiptPath, corruptReceipt, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Proof(staging, okStage.ReproductionSHA256, now); err == nil {
		t.Fatal("Proof accepted tampered staged .faris receipt")
	}
	if err := os.WriteFile(firstReceiptPath, origReceipt, 0o600); err != nil {
		t.Fatal(err)
	}

	stagedOwner := filepath.Join(staging, okStage.ReproductionSHA256, "owner")
	if err := os.WriteFile(stagedOwner, []byte("tampered"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Proof(staging, okStage.ReproductionSHA256, now); err == nil {
		t.Fatal("Proof accepted tampered staged owner artifact")
	}
}

func TestFarisVectorV3AndCapsuleOnlyStage(t *testing.T) {
	// Vector V3 deterministic wire compatibility check (bb-2-d26251e1 §1.6).
	var seed [32]byte
	var enc [32]byte
	for i := range 32 {
		seed[i] = byte(i + 1)
		enc[i] = byte(0x41 + i)
	}
	edPriv := ed25519.NewKeyFromSeed(seed[:])
	sender := nex.Identity{Signing: edPriv, Encryption: enc[:]}
	senderPub, err := sender.Public()
	if err != nil {
		t.Fatal(err)
	}
	v1Payload := []byte("fari 1\na <say> \"hello\"\n")
	if got := digestBytes(v1Payload); got != "0436d91aa10a7bb9471e6b06dce098f05792546fade227aea0745cdf007cd53d" {
		t.Fatalf("unexpected V1 SHA-256: %s", got)
	}
	created := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	expires := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	farisBytes, err := SignFaris(sender, v1Payload, FarisSignOptions{
		ContentKind:  "fari",
		CreatedAtUTC: created,
		ExpiresAtUTC: expires,
		Retention:    &FarisRetentionPolicy{Mode: "standard", DeleteAfterExpiry: true},
	})
	if err != nil {
		t.Fatalf("SignFaris V3: %v", err)
	}
	sf, err := VerifyFaris(farisBytes, senderPub, time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC))
	if err != nil || !bytes.Equal(sf.Payload, v1Payload) || sf.Header.ContentSHA256 != "0436d91aa10a7bb9471e6b06dce098f05792546fade227aea0745cdf007cd53d" {
		t.Fatalf("VerifyFaris V3: %+v %v", sf, err)
	}
	if _, err := VerifyFaris(farisBytes, senderPub, expires); !errors.Is(err, ErrExpired) {
		t.Fatalf("VerifyFaris V3 boundary expiry: got %v, want ErrExpired", err)
	}

	// Capsule-only StageCapsule -> Proof -> VerifiedOutput -> PublishOutput.
	sealer := newTestIdentity(t)
	b1 := newTestIdentity(t)
	b2 := newTestIdentity(t)
	builders := []BuilderSpec{
		{BuilderID: "b1", Role: "owner", Key: b1.pub, OperatorID: "op-1", HostID: "host-1"},
		{BuilderID: "b2", Role: "witness", Key: b2.pub, OperatorID: "op-2", HostID: "host-2"},
	}
	encCap := buildTestCapsule(t, capsuleBuildOpts{
		sealer: sealer, builders: builders, disclosureMode: "encrypted", farixRecipient: &b2.pub,
		createdAt: created, expiresAt: expires,
	})
	spec := ReproductionSpec{
		Method:         MethodByte,
		Builders:       builders,
		Quorum:         QuorumSpec{K: 2, N: 2},
		Independence:   IndependenceSpec{DistinctIdentities: true, DistinctHosts: true, DistinctOperators: true},
		Evidence:       EvidenceSpec{Encrypted: true, RetainReceipts: true},
		OnDisagreement: DisagreementFail,
		SealerKeys:     []nex.Public{sealer.pub},
	}
	dir := t.TempDir()
	staging := filepath.Join(dir, "cap-stage")
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	res, err := StageCapsule(context.Background(), staging, StageCapsuleOptions{
		Spec:  spec,
		Input: &CapsulePolicyInput{CapsuleBytes: encCap},
		Now:   now,
	})
	if err != nil || res.Verdict != VerdictReproduced || res.CapsuleSHA256 != digestBytes(encCap) {
		t.Fatalf("capsule-only StageCapsule: %+v %v", res, err)
	}
	proof, err := Proof(staging, res.ReproductionSHA256, now)
	if err != nil {
		t.Fatalf("capsule-only Proof: %v", err)
	}
	fd, err := VerifiedOutput(proof)
	if err != nil || fd.SHA256 != digestBytes(encCap) || fd.Size != int64(len(encCap)) {
		t.Fatalf("capsule-only VerifiedOutput: %+v %v", fd, err)
	}
	store := filepath.Join(dir, "store")
	if err := os.MkdirAll(store, 0o700); err != nil {
		t.Fatal(err)
	}
	ref, err := PublishOutput(context.Background(), staging, res.ReproductionSHA256, store, proof, "sha256:"+fd.SHA256)
	if err != nil || ref.Digest != fd.SHA256 {
		t.Fatalf("capsule-only PublishOutput: %+v %v", ref, err)
	}
}
