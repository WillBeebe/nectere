package htmlexport

import (
	"archive/zip"
	"bytes"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"html"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"
)

// --- Test Helpers for Spec-Compliant .speculum Capsules & .faris Seals ---

type testIdentity struct {
	signingPriv ed25519.PrivateKey
	pub         farisPublic
}

func makeTestIdentity(t *testing.T, seedByte byte) testIdentity {
	t.Helper()
	var edSeed [32]byte
	var xSeed [32]byte
	for i := range edSeed {
		edSeed[i] = seedByte + byte(i)
		xSeed[i] = seedByte + 0x40 + byte(i)
	}
	edPriv := ed25519.NewKeyFromSeed(edSeed[:])
	edPub := edPriv.Public().(ed25519.PublicKey)
	xPriv, err := ecdh.X25519().NewPrivateKey(xSeed[:])
	if err != nil {
		t.Fatalf("new x25519 key: %v", err)
	}
	return testIdentity{
		signingPriv: edPriv,
		pub: farisPublic{
			Signing:    append([]byte(nil), edPub...),
			Encryption: append([]byte(nil), xPriv.PublicKey().Bytes()...),
		},
	}
}

func signTestFaris(t *testing.T, id testIdentity, payload []byte, detached bool, createdAt, expiresAt string) []byte {
	t.Helper()
	flags := farisFlagEmbedded
	if detached {
		flags = farisFlagDetached
	}
	contentSHA := sha256HexBytes(payload)
	hdr := farisSignedHeader{
		Schema:              farisSignedSchema,
		SignerID:            id.pub.id(),
		SignerEd25519SHA256: sha256HexBytes(id.pub.Signing),
		SignerPublic:        id.pub,
		ContentKind:         "speculum-capsule",
		ContentSHA256:       contentSHA,
		ContentSize:         int64(len(payload)),
		CreatedAtUTC:        createdAt,
		ExpiresAtUTC:        expiresAt,
		Retention:           &farisRetentionPolicy{Mode: "standard"},
	}
	hdrBytes, err := json.Marshal(hdr)
	if err != nil {
		t.Fatalf("marshal faris header: %v", err)
	}

	rawContentSHA, err := hex.DecodeString(contentSHA)
	if err != nil {
		t.Fatalf("decode content sha: %v", err)
	}
	var sigInput bytes.Buffer
	sigInput.WriteString(farisSigningDomain)
	var b2 [2]byte
	binary.BigEndian.PutUint16(b2[:], flags)
	sigInput.Write(b2[:])
	var b4 [4]byte
	binary.BigEndian.PutUint32(b4[:], uint32(len(hdrBytes)))
	sigInput.Write(b4[:])
	sigInput.Write(hdrBytes)
	var b8 [8]byte
	binary.BigEndian.PutUint64(b8[:], uint64(len(payload)))
	sigInput.Write(b8[:])
	sigInput.Write(rawContentSHA)
	sig := ed25519.Sign(id.signingPriv, sigInput.Bytes())

	var out bytes.Buffer
	out.WriteString(farisMagic)
	out.Write(b2[:])
	out.Write([]byte{0, 0}) // reserved
	out.Write(b4[:])
	out.Write(hdrBytes)
	if detached {
		binary.BigEndian.PutUint64(b8[:], 0)
		out.Write(b8[:])
	} else {
		binary.BigEndian.PutUint64(b8[:], uint64(len(payload)))
		out.Write(b8[:])
		out.Write(payload)
	}
	out.Write(sig)
	footer := sha256.Sum256(out.Bytes())
	out.Write(footer[:])
	return out.Bytes()
}

type testCapsuleOpts struct {
	capsuleID      string
	parentSHA      string
	createdAt      string
	expiresAt      string
	disclosureMode string
	redactionMode  string
	verdict        string
	innerVerdict   string
	method         string
	sourceRev      string
	recipeDigest   string
	artifactName   string
	artifactBytes  []byte
	redactArtifact bool
	encryptSlot    bool
	sealID         *testIdentity
	detachedSeal   bool
	extraFiles     map[string][]byte
	tamperTree     bool
	tamperSealSig  bool
	tamperSealFtr  bool
	leakRedacted   bool
	badFarixMagic  bool
	quorumK        int
	quorumN        int
	distinctOps    int
	distinctHosts  int
	envGOOS        string
	envGOARCH      string
}

func buildTestCapsuleZIP(t *testing.T, opts testCapsuleOpts) []byte {
	t.Helper()
	if opts.capsuleID == "" {
		opts.capsuleID = "cap-001"
	}
	if opts.createdAt == "" {
		opts.createdAt = "2026-12-20T00:00:00Z"
	}
	if opts.disclosureMode == "" {
		opts.disclosureMode = "full"
	}
	if opts.verdict == "" {
		opts.verdict = VerdictReproduced
	}
	if opts.innerVerdict == "" {
		opts.innerVerdict = opts.verdict
	}
	if opts.method == "" {
		opts.method = "byte"
	}
	if opts.sourceRev == "" {
		opts.sourceRev = "git:deadbeef"
	}
	if opts.recipeDigest == "" {
		opts.recipeDigest = strings.Repeat("a", 64)
	}
	if opts.artifactName == "" {
		opts.artifactName = "catena-cli"
	}
	if opts.artifactBytes == nil {
		opts.artifactBytes = []byte("deterministic-binary-v1")
	}
	if opts.quorumK == 0 {
		opts.quorumK = 2
	}
	if opts.quorumN == 0 {
		opts.quorumN = 3
	}
	if opts.distinctOps == 0 {
		opts.distinctOps = 2
	}
	if opts.distinctHosts == 0 {
		opts.distinctHosts = 2
	}
	if opts.envGOOS == "" {
		opts.envGOOS = "linux"
	}
	if opts.envGOARCH == "" {
		opts.envGOARCH = "amd64"
	}

	artSHA := sha256HexBytes(opts.artifactBytes)
	methodPolicyBytes, _ := json.Marshal(map[string]any{
		"schema": SchemaSpeculumMethodPol,
		"method": opts.method,
		"environment": map[string]any{
			"goos":             opts.envGOOS,
			"goarch":           opts.envGOARCH,
			"toolchain_digest": strings.Repeat("e", 64),
		},
	})
	quorumPolicyBytes, _ := json.Marshal(map[string]any{
		"schema":                 SchemaSpeculumQuorumPol,
		"k":                      opts.quorumK,
		"n":                      opts.quorumN,
		"min_distinct_operators": 2,
		"min_distinct_hosts":     2,
		"require_distinct_keys":  true,
		"require_operator_proof": true,
	})
	verdictBytes, _ := json.Marshal(map[string]any{
		"schema":                 SchemaSpeculumQuorum,
		"verdict":                opts.innerVerdict,
		"status":                 "ok",
		"summary":                "Quorum evaluation for " + opts.artifactName,
		"method":                 opts.method,
		"method_policy_sha256":   sha256HexBytes(methodPolicyBytes),
		"k":                      opts.quorumK,
		"n":                      opts.quorumN,
		"valid_count":            opts.quorumN,
		"agreeing_count":         opts.quorumK,
		"distinct_operators":     opts.distinctOps,
		"distinct_hosts":         opts.distinctHosts,
		"source_revision":        opts.sourceRev,
		"recipe_digest":          opts.recipeDigest,
		"agreed_artifact_sha256": artSHA,
		"evaluated_at_utc":       opts.createdAt,
		"builders": []map[string]any{
			{
				"builder_id":  "builder-alpha",
				"role":        "owner",
				"operator_id": "op-a",
				"host_id":     "host-a",
				"verified":    true,
				"attestation": map[string]any{
					"artifact_name":   opts.artifactName,
					"artifact_sha256": artSHA,
					"signer_id":       strings.Repeat("1", 64),
				},
			},
			{
				"builder_id":  "builder-beta",
				"role":        "witness",
				"operator_id": "op-b",
				"host_id":     "host-b",
				"verified":    true,
				"attestation": map[string]any{
					"artifact_name":   opts.artifactName,
					"artifact_sha256": artSHA,
					"signer_id":       strings.Repeat("2", 64),
				},
			},
		},
	})

	zipFiles := map[string][]byte{
		"policy/method.json":      methodPolicyBytes,
		"policy/quorum.json":      quorumPolicyBytes,
		"verdict/comparison.json": verdictBytes,
	}
	entries := []capsuleEntry{
		{Path: "policy/method.json", SHA256: sha256HexBytes(methodPolicyBytes), Size: int64(len(methodPolicyBytes)), MediaType: "application/json", Classification: "public"},
		{Path: "policy/quorum.json", SHA256: sha256HexBytes(quorumPolicyBytes), Size: int64(len(quorumPolicyBytes)), MediaType: "application/json", Classification: "public"},
		{Path: "verdict/comparison.json", SHA256: sha256HexBytes(verdictBytes), Size: int64(len(verdictBytes)), MediaType: "application/json", Classification: "public"},
	}

	artPath := "artifacts/" + opts.artifactName
	var redEntries []redactionEntry
	switch {
	case opts.redactArtifact:
		commit := sha256HexBytes([]byte("salt:" + artSHA))
		entries = append(entries, capsuleEntry{
			Path:           artPath,
			SHA256:         commit,
			Size:           int64(len(opts.artifactBytes)),
			MediaType:      "application/octet-stream",
			Classification: "redacted",
			Redacted:       true,
		})
		redEntries = append(redEntries, redactionEntry{
			Path:             artPath,
			OriginalSize:     int64(len(opts.artifactBytes)),
			CommitmentSHA256: commit,
			Salted:           true,
			SaltHex:          "01020304",
			Mode:             "redacted",
			Reason:           "public_metadata disclosure",
		})
		if opts.leakRedacted {
			zipFiles[artPath] = opts.artifactBytes
		}
	case opts.encryptSlot:
		encPath := artPath + ".farix"
		farixPayload := append([]byte(farixMagic), []byte("encrypted-envelope-bytes")...)
		if opts.badFarixMagic {
			farixPayload = []byte("NOTFARIX00000000")
		}
		encSHA := sha256HexBytes(farixPayload)
		zipFiles[encPath] = farixPayload
		entries = append(entries, capsuleEntry{
			Path:            artPath,
			SHA256:          artSHA,
			Size:            int64(len(opts.artifactBytes)),
			MediaType:       "application/octet-stream",
			Classification:  "restricted",
			Encrypted:       true,
			EncryptedPath:   encPath,
			EncryptedSHA256: encSHA,
		})
		redEntries = append(redEntries, redactionEntry{
			Path:             artPath,
			OriginalSize:     int64(len(opts.artifactBytes)),
			CommitmentSHA256: artSHA,
			Mode:             "encrypted",
			EncryptedPath:    encPath,
			EncryptedSHA256:  encSHA,
			Reason:           "recipient-encrypted slot",
		})
	default:
		zipFiles[artPath] = opts.artifactBytes
		entries = append(entries, capsuleEntry{
			Path:           artPath,
			SHA256:         artSHA,
			Size:           int64(len(opts.artifactBytes)),
			MediaType:      "application/octet-stream",
			Classification: "public",
		})
	}

	if len(redEntries) > 0 {
		mode := opts.redactionMode
		if mode == "" {
			if opts.encryptSlot {
				mode = "encrypted_recipients"
			} else {
				mode = "public_metadata"
			}
		}
		rfBytes, _ := json.Marshal(redactionsFile{
			Schema:  SchemaSpeculumRedactions,
			Mode:    mode,
			Entries: redEntries,
		})
		zipFiles["disclosure/redactions.json"] = rfBytes
		entries = append(entries, capsuleEntry{
			Path:           "disclosure/redactions.json",
			SHA256:         sha256HexBytes(rfBytes),
			Size:           int64(len(rfBytes)),
			MediaType:      "application/json",
			Classification: "public",
		})
	}

	sort.Slice(entries, func(i, j int) bool { return entries[i].Path < entries[j].Path })
	lines := make([]string, 0, len(entries))
	for _, e := range entries {
		tok := "present"
		if e.Redacted {
			tok = "redacted"
		} else if e.Encrypted {
			tok = "encrypted:" + e.EncryptedSHA256
		}
		lines = append(lines, e.Path+":"+e.SHA256+":"+strconvItoa64(e.Size)+":"+tok)
	}
	treeSHA := sha256HexBytes([]byte(capsuleTreeDomain + strings.Join(lines, "\n")))
	if opts.tamperTree {
		if treeSHA[0] == '0' {
			treeSHA = "1" + treeSHA[1:]
		} else {
			treeSHA = "0" + treeSHA[1:]
		}
	}

	manifest := capsuleManifest{
		Schema:              SchemaSpeculumCapsule,
		CapsuleID:           opts.capsuleID,
		ParentCapsuleSHA256: opts.parentSHA,
		CreatedAtUTC:        opts.createdAt,
		ExpiresAtUTC:        opts.expiresAt,
		DisclosureMode:      opts.disclosureMode,
		SourceRevision:      opts.sourceRev,
		RecipeDigest:        opts.recipeDigest,
		Method:              opts.method,
		MethodPolicySHA256:  sha256HexBytes(methodPolicyBytes),
		QuorumPolicySHA256:  sha256HexBytes(quorumPolicyBytes),
		Verdict:             opts.verdict,
		ReportSchema:        SchemaSpeculumQuorum,
		TreeSHA256:          treeSHA,
		Entries:             entries,
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	zipFiles["manifest.json"] = manifestBytes

	if opts.sealID != nil {
		sealBytes := signTestFaris(t, *opts.sealID, manifestBytes, opts.detachedSeal, opts.createdAt, opts.expiresAt)
		if opts.tamperSealSig {
			// Flip a bit in the 64-byte Ed25519 signature and recompute footer so signature check specifically triggers.
			sigOffset := len(sealBytes) - 32 - 64
			sealBytes[sigOffset] ^= 0x01
			ftr := sha256.Sum256(sealBytes[:len(sealBytes)-32])
			copy(sealBytes[len(sealBytes)-32:], ftr[:])
		}
		if opts.tamperSealFtr {
			sealBytes[len(sealBytes)-1] ^= 0x01
		}
		zipFiles["seal.faris"] = sealBytes
	}

	for k, v := range opts.extraFiles {
		zipFiles[k] = v
	}

	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	names := make([]string, 0, len(zipFiles))
	for k := range zipFiles {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, name := range names {
		h := &zip.FileHeader{
			Name:     name,
			Method:   zip.Store,
			Modified: time.Date(1980, 1, 1, 0, 0, 0, 0, time.UTC),
		}
		h.SetMode(0o644)
		w, err := zw.CreateHeader(h)
		if err != nil {
			t.Fatalf("create zip header %s: %v", name, err)
		}
		if _, err := w.Write(zipFiles[name]); err != nil {
			t.Fatalf("write zip entry %s: %v", name, err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("close zip: %v", err)
	}
	return buf.Bytes()
}

func strconvItoa64(n int64) string {
	return json.Number(strings.TrimSpace(string(mustMarshal(n)))).String()
}

func mustMarshal(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

// --- Tests ---

func TestSpeculumAllEightLifecycleStatesAndBadges(t *testing.T) {
	now := func() time.Time { return time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC) }
	inputs := make([]Input, 0, len(AllReproductionVerdicts))

	for i, verdict := range AllReproductionVerdicts {
		status := StatusOK
		switch verdict {
		case VerdictSignedMismatch, VerdictUnavailable, VerdictInconclusive, VerdictStale:
			status = StatusAttention
		case VerdictUnverifiable, VerdictExpired, VerdictRevoked:
			status = StatusError
		}
		payload := map[string]any{
			"schema":  SchemaVersion,
			"project": "speculum",
			"status":  string(status),
			"summary": "Speculum evaluation in state " + verdict,
			"result": map[string]any{
				"schema":                 SchemaSpeculumQuorum,
				"verdict":                verdict,
				"status":                 string(status),
				"method":                 "byte",
				"k":                      2,
				"n":                      3,
				"valid_count":            3,
				"agreeing_count":         2,
				"distinct_operators":     2,
				"distinct_hosts":         2,
				"artifact_name":          "artifact-" + verdict,
				"agreed_artifact_sha256": strings.Repeat(hex.EncodeToString([]byte{byte(i + 1)})[:2], 32),
				"source_revision":        "rev-all-8",
				"evaluated_at_utc":       "2026-12-20T10:00:00Z",
			},
		}
		raw, _ := json.Marshal(payload)
		inputs = append(inputs, Input{Source: "run-" + verdict + ".json", Data: raw})
	}

	data := Ingest(inputs, Options{Title: "8-State Explorer", Now: now})
	if data.ReproductionSummary == nil {
		t.Fatalf("expected non-nil ReproductionSummary")
	}
	s := data.ReproductionSummary
	if s.Total != 8 || s.Reproduced != 1 || s.SignedMismatch != 1 || s.Unverifiable != 1 ||
		s.Unavailable != 1 || s.Inconclusive != 1 || s.Stale != 1 || s.Expired != 1 || s.Revoked != 1 {
		t.Fatalf("unexpected 8-state summary: %+v", *s)
	}
	if s.QuorumMet != 1 {
		t.Fatalf("expected QuorumMet=1 (only reproduced record satisfies quorum), got %d", s.QuorumMet)
	}

	htmlBytes, err := RenderHTMLBytes(data)
	if err != nil {
		t.Fatalf("RenderHTMLBytes: %v", err)
	}
	doc := string(htmlBytes)

	for _, want := range []string{
		`id="reproduction-explorer"`,
		`id="historical-comparison"`,
		`repro-reproduced`, `REPRODUCED`,
		`repro-signed_mismatch`, `SIGNED MISMATCH`,
		`repro-unverifiable`, `UNVERIFIABLE`,
		`repro-unavailable`, `UNAVAILABLE`,
		`repro-inconclusive`, `INCONCLUSIVE`,
		`repro-stale`, `STALE`,
		`repro-expired`, `EXPIRED`,
		`repro-revoked`, `REVOKED`,
		`Mode: byte`,
		`Quorum 2/3 (2 agreeing)`,
		`Independent (2 ops · 2 hosts)`,
	} {
		if !strings.Contains(doc, want) {
			t.Errorf("rendered dashboard missing %q", want)
		}
	}

	// Verify strict CSP hashes still match byte-for-byte with Explorer & History rendered.
	reCSP := regexp.MustCompile(`<meta http-equiv="Content-Security-Policy" content="([^"]+)">`)
	m := reCSP.FindStringSubmatch(doc)
	if len(m) != 2 {
		t.Fatalf("missing CSP meta tag")
	}
	csp := html.UnescapeString(m[1])
	for _, pair := range []struct{ dir, open, close string }{
		{"style-src", "<style>", "</style>"},
		{"script-src", "<script>", "</script>"},
	} {
		st := strings.Index(doc, pair.open)
		en := strings.Index(doc, pair.close)
		sum := sha256.Sum256([]byte(doc[st+len(pair.open) : en]))
		tok := pair.dir + " 'sha256-" + base64.StdEncoding.EncodeToString(sum[:]) + "'"
		if !strings.Contains(csp, tok) {
			t.Errorf("CSP mismatch for %s: want %s in %s", pair.dir, tok, csp)
		}
	}
}

func TestSpeculumFormatsIndependenceAndNoFalsePositives(t *testing.T) {
	now := func() time.Time { return time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC) }

	// 1. Non-Speculum fixture (01-nexum-ok.json has `"quorum": "2/2"`) must NOT produce any ReproductionRecord.
	f01, err := os.ReadFile(filepath.Join("fixtures", "01-nexum-ok.json"))
	if err != nil {
		t.Fatalf("read 01-nexum-ok.json: %v", err)
	}
	nonSpec := Ingest([]Input{{Source: "01-nexum-ok.json", Data: f01}}, Options{Now: now})
	if len(nonSpec.Reproductions) != 0 || nonSpec.ReproductionSummary != nil || len(nonSpec.HistoricalComparisons) != 0 {
		t.Fatalf("non-speculum nexum fixture falsely triggered reproduction extraction: %+v", nonSpec.Reproductions)
	}
	marshaled, _ := json.Marshal(nonSpec)
	for _, omitted := range []string{`"reproductions"`, `"reproduction_summary"`, `"historical_comparisons"`} {
		if bytes.Contains(marshaled, []byte(omitted)) {
			t.Errorf("empty reproduction field %s should be omitted via omitempty", omitted)
		}
	}

	// 2. Diverse Speculum / Testis / Nectere / Anti-Sybil / Capsule Inspect inputs.
	inputs := []Input{
		{
			// Classic comparison with distinct keys only (no operator/host metadata -> anti-Sybil honest badge)
			Source: "classic-compare.json",
			Data: []byte(`{
				"schema":"agent-report/v1","project":"speculum","status":"ok","summary":"Classic 2-party byte comparison reproduced.",
				"result":{
					"schema":"speculum/comparison-report/v1","verdict":"reproduced","distinct_signers":true,
					"source_revision":"git:111","recipe_digest":"` + strings.Repeat("a", 64) + `",
					"attestation_a":{"artifact_name":"tool-a","artifact_sha256":"` + strings.Repeat("b", 64) + `","signer_id":"signer-a","timestamp_utc":"2026-12-20T08:00:00Z"},
					"attestation_b":{"artifact_name":"tool-a","artifact_sha256":"` + strings.Repeat("b", 64) + `","signer_id":"signer-b","timestamp_utc":"2026-12-20T08:01:00Z"}
				}
			}`),
		},
		{
			// Anti-Sybil failure: 2 keys under same operator
			Source: "sybil-quorum.json",
			Data: []byte(`{
				"schema":"agent-report/v1","project":"speculum","status":"error","summary":"Sybil quorum rejected: single operator.",
				"result":{
					"schema":"speculum/quorum-report/v1","verdict":"unverifiable","method":"structural",
					"k":2,"n":3,"valid_count":2,"agreeing_count":2,"distinct_operators":1,"distinct_hosts":2,
					"artifact_name":"sybil-bin","source_revision":"git:222",
					"issues":[{"code":"same_operator","message":"all agreeing builders share operator op-1"}]
				}
			}`),
		},
		{
			// Testis QuorumResult
			Source: "testis-quorum.json",
			Data: []byte(`{
				"schema":"agent-report/v1","project":"testis","status":"ok","summary":"Testis 2-of-3 quorum reproduced.",
				"result":{
					"request_id":"req-99","verdict":"reproduced","method":"behavioral",
					"k":2,"n":3,"valid_count":3,"agreeing_count":2,"distinct_operators":2,"distinct_hosts":2,
					"agreed_artifact_sha256":"` + strings.Repeat("c", 64) + `",
					"agreeing_builders":["b1","b2"]
				}
			}`),
		},
		{
			// Nectere reproduction receipt
			Source: "nectere-receipt.json",
			Data: []byte(`{
				"schema":"agent-report/v1","project":"nectere","status":"ok","summary":"Nectere reproduction receipt verified.",
				"result":{
					"schema":"nectere/reproduction-receipt/v1","verdict":"reproduced","method":"numerical",
					"artifact_name":"model-eval","artifact_sha256":"` + strings.Repeat("d", 64) + `",
					"distinct_operators":2,"distinct_hosts":2,"agreeing_count":2,
					"capsule_sha256":"` + strings.Repeat("f", 64) + `",
					"policy":{"method":"numerical","quorum":{"k":2,"n":3,"min_distinct_operators":2,"min_distinct_hosts":2}}
				}
			}`),
		},
		{
			// Speculum capsule disclose CLI output wrapped in agent-report/v1
			Source: "capsule-disclose.json",
			Data: []byte(`{
				"schema":"agent-report/v1","project":"speculum","status":"ok","summary":"Disclosed encrypted capsule.",
				"result":{
					"capsule_sha256":"` + strings.Repeat("9", 64) + `",
					"seal":{"verified":true,"signer_id":"` + strings.Repeat("7", 64) + `"},
					"manifest":{
						"schema":"speculum/capsule/v1","capsule_id":"cap-enc-1","disclosure_mode":"encrypted",
						"source_revision":"git:333","recipe_digest":"` + strings.Repeat("8", 64) + `",
						"method":"provenance","verdict":"reproduced","tree_sha256":"` + strings.Repeat("6", 64) + `",
						"created_at_utc":"2026-12-20T09:00:00Z",
						"entries":[{"path":"artifacts/pkg.tar","sha256":"` + strings.Repeat("5", 64) + `","size":128,"encrypted":true}]
					},
					"redactions":{"schema":"speculum/redactions/v1","mode":"encrypted_recipients","entries":[{"path":"artifacts/pkg.tar","mode":"encrypted"}]}
				}
			}`),
		},
		{
			// Speculum demo dual-case report
			Source: "speculum-demo.json",
			Data: []byte(`{
				"schema":"agent-report/v1","project":"speculum","status":"ok","summary":"Demo ran reproduced and mismatch.",
				"result":{
					"reproduced_case":{"schema":"speculum/comparison-report/v1","verdict":"reproduced","distinct_signers":true,"attestation_a":{"artifact_name":"demo.bin","artifact_sha256":"` + strings.Repeat("a", 64) + `","signer_id":"s1"},"attestation_b":{"artifact_name":"demo.bin","artifact_sha256":"` + strings.Repeat("a", 64) + `","signer_id":"s2"}},
					"mismatch_case":{"schema":"speculum/comparison-report/v1","verdict":"signed_mismatch","distinct_signers":true,"attestation_a":{"artifact_name":"demo.bin","artifact_sha256":"` + strings.Repeat("a", 64) + `","signer_id":"s1"},"attestation_b":{"artifact_name":"demo.bin","artifact_sha256":"` + strings.Repeat("b", 64) + `","signer_id":"s2"}}
				}
			}`),
		},
	}

	data := Ingest(inputs, Options{Now: now})
	if data.ReproductionSummary == nil || data.ReproductionSummary.Total != 7 {
		t.Fatalf("expected 7 reproduction records (including 2 from demo), got %+v", data.ReproductionSummary)
	}

	bySource := make(map[string][]ReproductionRecord)
	for _, r := range data.Reproductions {
		bySource[r.Source] = append(bySource[r.Source], r)
	}
	if got := bySource["classic-compare.json"][0].IndependenceStatus; got != IndependenceDistinctKeysOnly {
		t.Errorf("classic comparison without op/host should be distinct_keys_only, got %q", got)
	}
	if got := bySource["sybil-quorum.json"][0].IndependenceStatus; got != IndependenceSameOperator {
		t.Errorf("sybil quorum should be same_operator, got %q", got)
	}
	if got := bySource["testis-quorum.json"][0].IndependenceStatus; got != IndependenceIndependent {
		t.Errorf("testis quorum should be independent, got %q", got)
	}
	if got := bySource["nectere-receipt.json"][0].QuorumBadge(); got != "Quorum 2/3 (2 agreeing)" {
		t.Errorf("nectere receipt unexpected quorum badge: %q", got)
	}
	capRec := bySource["capsule-disclose.json"][0]
	if capRec.DisclosureMode != "encrypted" || capRec.EncryptedCount != 1 || !capRec.SealVerified || capRec.Method != "provenance" {
		t.Errorf("unexpected capsule disclose record: %+v", capRec)
	}
	if len(bySource["speculum-demo.json"]) != 2 {
		t.Errorf("expected 2 records from speculum demo, got %d", len(bySource["speculum-demo.json"]))
	}
}

func TestSpeculumCapsuleFullRedactedEncryptedAndLifecycle(t *testing.T) {
	signer := makeTestIdentity(t, 0x11)
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

	t.Run("full sealed capsule (embedded faris)", func(t *testing.T) {
		raw := buildTestCapsuleZIP(t, testCapsuleOpts{
			capsuleID:      "cap-full",
			disclosureMode: "full",
			verdict:        VerdictReproduced,
			method:         "environment",
			sealID:         &signer,
			expiresAt:      "2026-12-21T00:00:00Z",
		})
		rec, err := ParseSpeculumCapsule("full.speculum", raw, DefaultMaxJSONDepth, now)
		if err != nil {
			t.Fatalf("ParseSpeculumCapsule(full): %v", err)
		}
		if rec.Verdict != VerdictReproduced || !rec.SealVerified || rec.SealSignerID != signer.pub.id() {
			t.Fatalf("unexpected full capsule record: %+v", rec)
		}
		if rec.DisclosureMode != "full" || rec.Method != "environment" || rec.IndependenceStatus != IndependenceIndependent {
			t.Fatalf("unexpected mode/disclosure/independence: %+v", rec)
		}
		if !strings.Contains(rec.EnvironmentSummary, "linux/amd64") {
			t.Errorf("expected linux/amd64 in EnvironmentSummary, got %q", rec.EnvironmentSummary)
		}
	})

	t.Run("redacted capsule (public_metadata, detached faris)", func(t *testing.T) {
		raw := buildTestCapsuleZIP(t, testCapsuleOpts{
			capsuleID:      "cap-redacted",
			parentSHA:      strings.Repeat("a", 64),
			disclosureMode: "redacted",
			redactArtifact: true,
			sealID:         &signer,
			detachedSeal:   true,
		})
		rec, err := ParseSpeculumCapsule("redacted.speculum", raw, DefaultMaxJSONDepth, now)
		if err != nil {
			t.Fatalf("ParseSpeculumCapsule(redacted): %v", err)
		}
		if rec.DisclosureMode != "redacted" || rec.DisclosurePolicyMode != "public_metadata" || rec.RedactedCount != 1 || !rec.SealVerified {
			t.Fatalf("unexpected redacted capsule record: %+v", rec)
		}
		if rec.DisclosureBadge() != "Disclosure: Redacted (1 redacted)" {
			t.Errorf("unexpected disclosure badge: %q", rec.DisclosureBadge())
		}
	})

	t.Run("encrypted capsule (.farix recipient slot)", func(t *testing.T) {
		raw := buildTestCapsuleZIP(t, testCapsuleOpts{
			capsuleID:      "cap-encrypted",
			disclosureMode: "encrypted",
			encryptSlot:    true,
			sealID:         &signer,
		})
		rec, err := ParseSpeculumCapsule("enc.speculum", raw, DefaultMaxJSONDepth, now)
		if err != nil {
			t.Fatalf("ParseSpeculumCapsule(encrypted): %v", err)
		}
		if rec.DisclosureMode != "encrypted" || rec.EncryptedCount != 1 || !rec.SealVerified {
			t.Fatalf("unexpected encrypted capsule record: %+v", rec)
		}
		if rec.DisclosureBadge() != "Disclosure: Encrypted (1 .farix)" {
			t.Errorf("unexpected disclosure badge: %q", rec.DisclosureBadge())
		}
	})

	t.Run("expired capsule fails closed to VerdictExpired", func(t *testing.T) {
		raw := buildTestCapsuleZIP(t, testCapsuleOpts{
			capsuleID: "cap-expired",
			verdict:   VerdictReproduced,
			createdAt: "2026-12-18T00:00:00Z",
			expiresAt: "2026-12-20T12:00:00Z", // exact boundary -> expired!
			sealID:    &signer,
		})
		rec, err := ParseSpeculumCapsule("expired.speculum", raw, DefaultMaxJSONDepth, now)
		if err != nil {
			t.Fatalf("ParseSpeculumCapsule(expired): %v", err)
		}
		if rec.Verdict != VerdictExpired {
			t.Fatalf("expected fail-closed verdict %q at exact expiry boundary, got %q", VerdictExpired, rec.Verdict)
		}
	})

	t.Run("revoked precedence over expired", func(t *testing.T) {
		raw := buildTestCapsuleZIP(t, testCapsuleOpts{
			capsuleID: "cap-revoked",
			verdict:   VerdictRevoked,
			createdAt: "2026-12-18T00:00:00Z",
			expiresAt: "2026-12-19T00:00:00Z",
			sealID:    &signer,
		})
		rec, err := ParseSpeculumCapsule("revoked.speculum", raw, DefaultMaxJSONDepth, now)
		if err != nil {
			t.Fatalf("ParseSpeculumCapsule(revoked): %v", err)
		}
		if rec.Verdict != VerdictRevoked {
			t.Fatalf("revoked must take precedence over expired, got %q", rec.Verdict)
		}
	})
}

func TestSpeculumCapsuleTamperAndNegativeSecurity(t *testing.T) {
	signer := makeTestIdentity(t, 0x22)
	now := func() time.Time { return time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC) }

	cases := []struct {
		name     string
		source   string
		data     []byte
		wantCode InvalidCode
	}{
		{
			name:     "tampered tree_sha256",
			source:   "tampered-tree.speculum",
			data:     buildTestCapsuleZIP(t, testCapsuleOpts{tamperTree: true, sealID: &signer}),
			wantCode: InvalidCodeInvalidCapsule,
		},
		{
			name:     "tampered seal.faris Ed25519 signature",
			source:   "tampered-sig.speculum",
			data:     buildTestCapsuleZIP(t, testCapsuleOpts{tamperSealSig: true, sealID: &signer}),
			wantCode: InvalidCodeInvalidCapsule,
		},
		{
			name:     "tampered seal.faris footer SHA-256",
			source:   "tampered-footer.speculum",
			data:     buildTestCapsuleZIP(t, testCapsuleOpts{tamperSealFtr: true, sealID: &signer}),
			wantCode: InvalidCodeInvalidCapsule,
		},
		{
			name:     "undeclared extra ZIP file",
			source:   "undeclared.speculum",
			data:     buildTestCapsuleZIP(t, testCapsuleOpts{extraFiles: map[string][]byte{"smuggled.txt": []byte("evil")}, sealID: &signer}),
			wantCode: InvalidCodeInvalidCapsule,
		},
		{
			name:     "path traversal ZIP entry",
			source:   "traversal.speculum",
			data:     buildTestCapsuleZIP(t, testCapsuleOpts{extraFiles: map[string][]byte{"../escape.txt": []byte("evil")}}),
			wantCode: InvalidCodeInvalidCapsule,
		},
		{
			name:     "redacted plaintext leaked in ZIP",
			source:   "leaked-redacted.speculum",
			data:     buildTestCapsuleZIP(t, testCapsuleOpts{disclosureMode: "redacted", redactArtifact: true, leakRedacted: true}),
			wantCode: InvalidCodeInvalidCapsule,
		},
		{
			name:     "encrypted slot missing FARIX magic",
			source:   "bad-farix.speculum",
			data:     buildTestCapsuleZIP(t, testCapsuleOpts{disclosureMode: "encrypted", encryptSlot: true, badFarixMagic: true}),
			wantCode: InvalidCodeInvalidCapsule,
		},
		{
			name:     "manifest verdict disagrees with verdict/comparison.json",
			source:   "verdict-conflict.speculum",
			data:     buildTestCapsuleZIP(t, testCapsuleOpts{verdict: VerdictReproduced, innerVerdict: VerdictSignedMismatch}),
			wantCode: InvalidCodeInvalidCapsule,
		},
		{
			name:     "duplicate JSON key masks revoked verdict",
			source:   "dup-verdict.json",
			data:     []byte(`{"schema":"speculum/quorum-report/v1","verdict":"revoked","verdict":"reproduced","k":2,"n":3}`),
			wantCode: InvalidCodeDuplicateKey,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := Ingest(nil, Options{
				SpeculumInputs: []Input{{Source: tc.source, Data: tc.data}},
				Now:            now,
			})
			if len(data.Reproductions) != 0 {
				t.Fatalf("tampered/invalid input must never emit visible ReproductionRecord, got %+v", data.Reproductions)
			}
			if data.Counts.Invalid != 1 || data.Invalid[0].Code != tc.wantCode {
				t.Fatalf("expected invalid code %q, got %+v", tc.wantCode, data.Invalid)
			}
		})
	}

	t.Run("oversized standalone capsule rejected by MaxInputBytes", func(t *testing.T) {
		raw := buildTestCapsuleZIP(t, testCapsuleOpts{sealID: &signer})
		d := Ingest(nil, Options{
			SpeculumInputs: []Input{{Source: "too-big.speculum", Data: raw}},
			MaxInputBytes:  64,
			Now:            now,
		})
		if d.Counts.Invalid != 1 || d.Invalid[0].Code != InvalidCodeTooLarge {
			t.Fatalf("expected too_large invalid code, got %+v", d.Invalid)
		}
	})

	// Duplicate ZIP entry & symlink ZIP entry tests.
	t.Run("duplicate ZIP entry rejected", func(t *testing.T) {
		var buf bytes.Buffer
		zw := zip.NewWriter(&buf)
		for i := 0; i < 2; i++ {
			w, _ := zw.Create("manifest.json")
			_, _ = w.Write([]byte(`{}`))
		}
		_ = zw.Close()
		if _, err := ParseSpeculumCapsule("dup.speculum", buf.Bytes(), DefaultMaxJSONDepth, now()); err == nil {
			t.Fatalf("expected duplicate ZIP entry rejection")
		}
	})

	t.Run("symlink ZIP entry rejected", func(t *testing.T) {
		var buf bytes.Buffer
		zw := zip.NewWriter(&buf)
		h := &zip.FileHeader{Name: "link.txt", Method: zip.Store}
		h.SetMode(os.ModeSymlink | 0o777)
		w, _ := zw.CreateHeader(h)
		_, _ = w.Write([]byte("/etc/passwd"))
		_ = zw.Close()
		if _, err := ParseSpeculumCapsule("symlink.speculum", buf.Bytes(), DefaultMaxJSONDepth, now()); err == nil {
			t.Fatalf("expected symlink ZIP entry rejection")
		}
	})

	// Symlink and idle FIFO in ReadSpeculumDirInputs & ReadSpeculumFileInput.
	if runtime.GOOS != "windows" {
		t.Run("symlink and FIFO rejected in speculum dir scan", func(t *testing.T) {
			dir := t.TempDir()
			outside := filepath.Join(t.TempDir(), "secret.speculum")
			_ = os.WriteFile(outside, []byte("SECRET_CAPSULE_DATA"), 0o600)
			_ = os.Symlink(outside, filepath.Join(dir, "01-link.speculum"))
			if err := syscall.Mkfifo(filepath.Join(dir, "02-pipe.speculum"), 0o600); err != nil {
				t.Fatalf("mkfifo: %v", err)
			}
			ins, err := ReadSpeculumDirInputs(dir, DefaultMaxCapsuleBytes)
			if err != nil {
				t.Fatalf("ReadSpeculumDirInputs: %v", err)
			}
			d := Ingest(nil, Options{SpeculumInputs: ins, Now: now})
			if d.Counts.Invalid != 2 {
				t.Fatalf("expected 2 invalid unsafe entries, got %+v", d.Invalid)
			}
			for _, inv := range d.Invalid {
				if inv.Code != InvalidCodeUnsafeFile {
					t.Errorf("expected unsafe_file for %s, got %s", inv.Provenance.Source, inv.Code)
				}
			}
		})
	}

	// XSS payloads across Speculum fields must be strictly escaped in rendered HTML.
	t.Run("XSS escaping across Speculum explorer and history", func(t *testing.T) {
		xss := `<script>alert("speculum")</script>`
		raw := []byte(`{
			"schema":"speculum/quorum-report/v1",
			"verdict":"signed_mismatch",
			"method":"byte",
			"k":2,"n":3,"distinct_operators":1,"distinct_hosts":1,
			"artifact_name":"pkg-` + strings.ReplaceAll(xss, `"`, `\"`) + `",
			"source_revision":"rev-<img src=x onerror=alert(1)>",
			"environment_summary":"os=<svg onload=alert(2)>",
			"summary":"Mismatch ` + strings.ReplaceAll(xss, `"`, `\"`) + `",
			"issues":[{"code":"same_operator"}]
		}`)
		d := Ingest(nil, Options{
			SpeculumInputs: []Input{{Source: "evil-" + xss + ".json", Data: raw}},
			Now:            now,
		})
		htmlBytes, err := RenderHTMLBytes(d)
		if err != nil {
			t.Fatalf("RenderHTMLBytes: %v", err)
		}
		doc := string(htmlBytes)
		if strings.Count(doc, "<script>") != 1 || strings.Count(doc, "</script>") != 1 {
			t.Fatalf("expected exactly 1 static <script> tag, got open=%d close=%d", strings.Count(doc, "<script>"), strings.Count(doc, "</script>"))
		}
		for _, bad := range []string{xss, `<img src=x onerror=alert(1)>`, `<svg onload=alert(2)>`} {
			if strings.Contains(doc, bad) {
				t.Errorf("unescaped untrusted Speculum content leaked into HTML: %q", bad)
			}
		}
	})
}

func TestHistoricalComparisonDigestFlipRegressionAndDrift(t *testing.T) {
	now := func() time.Time { return time.Date(2026, 12, 20, 15, 0, 0, 0, time.UTC) }

	// Deliberately provide runs OUT OF CHRONOLOGICAL ORDER to verify deterministic timestamp sorting!
	run3 := []byte(`{
		"schema":"speculum/quorum-report/v1","verdict":"reproduced","method":"structural",
		"k":2,"n":3,"valid_count":3,"agreeing_count":2,"distinct_operators":2,"distinct_hosts":2,
		"artifact_name":"catena-cli","source_revision":"git:v1.0.0",
		"agreed_artifact_sha256":"` + strings.Repeat("c", 64) + `",
		"environment":{"goos":"linux","goarch":"arm64","toolchain":"go1.26.1"},
		"evaluated_at_utc":"2026-12-20T12:00:00Z"
	}`)
	run1 := []byte(`{
		"schema":"speculum/quorum-report/v1","verdict":"reproduced","method":"byte",
		"k":2,"n":3,"valid_count":3,"agreeing_count":3,"distinct_operators":3,"distinct_hosts":3,
		"artifact_name":"catena-cli","source_revision":"git:v1.0.0",
		"agreed_artifact_sha256":"` + strings.Repeat("a", 64) + `",
		"environment":{"goos":"linux","goarch":"amd64","toolchain":"go1.26.0"},
		"evaluated_at_utc":"2026-12-20T10:00:00Z"
	}`)
	run2 := []byte(`{
		"schema":"speculum/quorum-report/v1","verdict":"signed_mismatch","method":"byte",
		"k":2,"n":3,"valid_count":3,"agreeing_count":1,"distinct_operators":2,"distinct_hosts":2,
		"artifact_name":"catena-cli","source_revision":"git:v1.0.0",
		"agreed_artifact_sha256":"` + strings.Repeat("b", 64) + `",
		"environment":{"goos":"linux","goarch":"amd64","toolchain":"go1.26.0"},
		"evaluated_at_utc":"2026-12-20T11:00:00Z"
	}`)

	// Second target: state regression from reproduced -> revoked.
	reg1 := []byte(`{
		"schema":"speculum/quorum-report/v1","verdict":"reproduced","method":"byte",
		"k":2,"n":2,"valid_count":2,"agreeing_count":2,"distinct_operators":2,"distinct_hosts":2,
		"artifact_name":"widget-lib","source_revision":"git:v2.0.0",
		"agreed_artifact_sha256":"` + strings.Repeat("1", 64) + `",
		"evaluated_at_utc":"2026-12-20T09:00:00Z"
	}`)
	reg2 := []byte(`{
		"schema":"speculum/quorum-report/v1","verdict":"revoked","method":"byte",
		"k":2,"n":2,"valid_count":0,"agreeing_count":0,"distinct_operators":2,"distinct_hosts":2,
		"artifact_name":"widget-lib","source_revision":"git:v2.0.0",
		"agreed_artifact_sha256":"` + strings.Repeat("1", 64) + `",
		"evaluated_at_utc":"2026-12-20T10:30:00Z"
	}`)

	data := Ingest(nil, Options{
		SpeculumInputs: []Input{
			{Source: "run3.json", Data: run3},
			{Source: "reg2.json", Data: reg2},
			{Source: "run1.json", Data: run1},
			{Source: "run2.json", Data: run2},
			{Source: "reg1.json", Data: reg1},
		},
		Now: now,
	})

	if len(data.HistoricalComparisons) != 2 {
		t.Fatalf("expected 2 historical target groups, got %d", len(data.HistoricalComparisons))
	}

	// Deterministic alphabetical order: catena-cli first, widget-lib second.
	catena := data.HistoricalComparisons[0]
	if catena.ArtifactName != "catena-cli" || catena.RunCount != 3 {
		t.Fatalf("unexpected catena group: %+v", catena)
	}
	if catena.Records[0].Source != "run1.json" || catena.Records[1].Source != "run2.json" || catena.Records[2].Source != "run3.json" {
		t.Fatalf("chronological sorting failed: got %s, %s, %s", catena.Records[0].Source, catena.Records[1].Source, catena.Records[2].Source)
	}
	if !catena.DigestFlip || catena.DigestFlipCount != 2 {
		t.Errorf("expected DigestFlip=true count=2, got %v count=%d", catena.DigestFlip, catena.DigestFlipCount)
	}
	if !catena.MethodChanged || catena.PreviousMethod != "byte" || catena.LatestMethod != "structural" {
		t.Errorf("expected MethodChanged byte->structural, got %+v", catena)
	}
	if !catena.EnvironmentChanged {
		t.Errorf("expected EnvironmentChanged=true for linux/amd64 -> linux/arm64")
	}
	if catena.RegressionCount != 1 || catena.Transition != TransitionImproved {
		t.Errorf("expected RegressionCount=1 and final Transition=improved, got count=%d transition=%q", catena.RegressionCount, catena.Transition)
	}

	widget := data.HistoricalComparisons[1]
	if widget.ArtifactName != "widget-lib" || widget.Transition != TransitionRegressed || !widget.StateRegression {
		t.Fatalf("expected widget-lib regressed, got %+v", widget)
	}
	if widget.PreviousVerdict != VerdictReproduced || widget.LatestVerdict != VerdictRevoked {
		t.Errorf("expected reproduced->revoked, got %s->%s", widget.PreviousVerdict, widget.LatestVerdict)
	}

	htmlBytes, err := RenderHTMLBytes(data)
	if err != nil {
		t.Fatalf("RenderHTMLBytes: %v", err)
	}
	doc := string(htmlBytes)
	for _, needle := range []string{
		"Digest Flip (2×)",
		"Method Changed (byte → structural)",
		"Environment Changed",
		"State Regression (REPRODUCED → REVOKED)",
		"catena-cli",
		"widget-lib",
	} {
		if !strings.Contains(doc, needle) {
			t.Errorf("historical comparison HTML missing %q", needle)
		}
	}
	if strings.Contains(doc, "No reports ingested") {
		t.Errorf("standalone Speculum dashboard should not display empty-state banner")
	}
}
