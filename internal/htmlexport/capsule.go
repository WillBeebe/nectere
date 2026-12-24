package htmlexport

import (
	"archive/zip"
	"bytes"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	// DefaultMaxCapsuleBytes caps standalone .speculum capsule file reads (64 MiB).
	DefaultMaxCapsuleBytes int64 = 64 << 20

	maxCapsuleEntries    = 1024
	maxCapsuleEntryBytes = 64 << 20
	maxCapsuleTotalBytes = 128 << 20
	maxFarisHeaderBytes  = 65536
	farisMagic           = "FARIS1\x00\x01"
	farixMagic           = "FARIX1\x00\x01"
	farisSignedSchema    = "fari/file/signed/v1"
	farisFlagEmbedded    = uint16(0x0000)
	farisFlagDetached    = uint16(0x0001)
	capsuleTreeDomain    = "speculum/capsule-tree/v1\x00"
	farisSigningDomain   = "fari/file/signed/v1\x00"
	nexPublicIDPrefix    = "nex/message/v1/identity\x00{\"signing_key\":"
	nexPublicIDMiddle    = ",\"encryption_key\":"
)

type farisPublic struct {
	Signing    []byte `json:"signing_key"`
	Encryption []byte `json:"encryption_key"`
}

func (p farisPublic) validate() error {
	if len(p.Signing) != ed25519.PublicKeySize {
		return fmt.Errorf("invalid Ed25519 signing key length %d", len(p.Signing))
	}
	if len(p.Encryption) != 32 {
		return fmt.Errorf("invalid X25519 encryption key length %d", len(p.Encryption))
	}
	pub, err := ecdh.X25519().NewPublicKey(p.Encryption)
	if err != nil {
		return fmt.Errorf("invalid X25519 public key: %w", err)
	}
	var probeSeed [32]byte
	probeSeed[0] = 1
	probePriv, err := ecdh.X25519().NewPrivateKey(probeSeed[:])
	if err != nil {
		return err
	}
	ss, err := probePriv.ECDH(pub)
	if err != nil {
		return fmt.Errorf("low-order X25519 public key: %w", err)
	}
	var allZero byte
	for _, b := range ss {
		allZero |= b
	}
	if allZero == 0 {
		return errors.New("low-order X25519 public key")
	}
	return nil
}

// id computes the exact nex.Public.ID() self-certifying identity digest using stdlib only.
func (p farisPublic) id() string {
	var b bytes.Buffer
	b.WriteString(nexPublicIDPrefix)
	if p.Signing == nil {
		b.WriteString("null")
	} else {
		b.WriteByte('"')
		b.WriteString(base64.StdEncoding.EncodeToString(p.Signing))
		b.WriteByte('"')
	}
	b.WriteString(nexPublicIDMiddle)
	if p.Encryption == nil {
		b.WriteString("null")
	} else {
		b.WriteByte('"')
		b.WriteString(base64.StdEncoding.EncodeToString(p.Encryption))
		b.WriteByte('"')
	}
	b.WriteByte('}')
	sum := sha256.Sum256(b.Bytes())
	return hex.EncodeToString(sum[:])
}

type farisRetentionPolicy struct {
	Mode              string `json:"mode"`
	MinRetainUntilUTC string `json:"min_retain_until_utc,omitempty"`
	MaxRetainUntilUTC string `json:"max_retain_until_utc,omitempty"`
	DeleteAfterExpiry bool   `json:"delete_after_expiry,omitempty"`
}

type farisSignedHeader struct {
	Schema              string                `json:"schema"`
	SignerID            string                `json:"signer_id"`
	SignerEd25519SHA256 string                `json:"signer_ed25519_sha256"`
	SignerPublic        farisPublic           `json:"signer_public"`
	ContentKind         string                `json:"content_kind"`
	ContentSHA256       string                `json:"content_sha256"`
	ContentSize         int64                 `json:"content_size"`
	CreatedAtUTC        string                `json:"created_at_utc"`
	ExpiresAtUTC        string                `json:"expires_at_utc,omitempty"`
	Retention           *farisRetentionPolicy `json:"retention,omitempty"`
	Labels              map[string]string     `json:"labels,omitempty"`
}

type capsuleEntry struct {
	Path            string `json:"path"`
	SHA256          string `json:"sha256"`
	Size            int64  `json:"size"`
	MediaType       string `json:"media_type"`
	Classification  string `json:"classification"`
	Encrypted       bool   `json:"encrypted,omitempty"`
	EncryptedPath   string `json:"encrypted_path,omitempty"`
	EncryptedSHA256 string `json:"encrypted_sha256,omitempty"`
	Redacted        bool   `json:"redacted,omitempty"`
}

type capsuleManifest struct {
	Schema              string                `json:"schema"`
	CapsuleID           string                `json:"capsule_id"`
	ParentCapsuleSHA256 string                `json:"parent_capsule_sha256,omitempty"`
	CreatedAtUTC        string                `json:"created_at_utc"`
	ExpiresAtUTC        string                `json:"expires_at_utc,omitempty"`
	Retention           *farisRetentionPolicy `json:"retention,omitempty"`
	DisclosureMode      string                `json:"disclosure_mode"`
	SourceRevision      string                `json:"source_revision"`
	RecipeDigest        string                `json:"recipe_digest"`
	Method              string                `json:"method"`
	MethodPolicySHA256  string                `json:"method_policy_sha256"`
	QuorumPolicySHA256  string                `json:"quorum_policy_sha256"`
	Verdict             string                `json:"verdict"`
	ReportSchema        string                `json:"report_schema"`
	TreeSHA256          string                `json:"tree_sha256"`
	Entries             []capsuleEntry        `json:"entries"`
}

type redactionEntry struct {
	Path             string `json:"path"`
	OriginalSize     int64  `json:"original_size"`
	CommitmentSHA256 string `json:"commitment_sha256"`
	Salted           bool   `json:"salted,omitempty"`
	SaltHex          string `json:"salt_hex,omitempty"`
	Mode             string `json:"mode"`
	EncryptedPath    string `json:"encrypted_path,omitempty"`
	EncryptedSHA256  string `json:"encrypted_sha256,omitempty"`
	Reason           string `json:"reason"`
}

type redactionsFile struct {
	Schema  string           `json:"schema"`
	Mode    string           `json:"mode"`
	Entries []redactionEntry `json:"entries"`
}

// ReadSpeculumFileInput reads a single regular .speculum capsule or standalone Speculum
// JSON report without following symlinks or opening special files (FIFOs/devices).
func ReadSpeculumFileInput(path string, maxBytes int64) Input {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxCapsuleBytes
	}
	cleanPath := filepath.Clean(path)
	data, err := openRegularFile(path, maxBytes)
	if err != nil {
		return Input{Source: cleanPath, Err: err}
	}
	return Input{Source: cleanPath, Data: data}
}

// ReadSpeculumDirInputs scans dir using os.OpenRoot confinement, reading regular
// *.speculum and *.json files sorted lexically while rejecting symlinks and special files.
func ReadSpeculumDirInputs(dir string, maxBytes int64) ([]Input, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxCapsuleBytes
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fmt.Errorf("open directory %q: %w", dir, err)
	}
	defer root.Close()

	dirFile, err := root.Open(".")
	if err != nil {
		return nil, fmt.Errorf("open directory handle %q: %w", dir, err)
	}
	entries, err := dirFile.ReadDir(-1)
	_ = dirFile.Close()
	if err != nil {
		return nil, fmt.Errorf("read directory %q: %w", dir, err)
	}

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name() < entries[j].Name()
	})

	cleanDir := filepath.Clean(dir)
	inputs := make([]Input, 0, len(entries))
	for _, e := range entries {
		if e.Type().IsDir() {
			continue
		}
		name := e.Name()
		ext := strings.ToLower(filepath.Ext(name))
		if ext != ".speculum" && ext != ".json" {
			continue
		}
		source := filepath.Join(cleanDir, name)
		if e.Type() != 0 && !e.Type().IsRegular() {
			inputs = append(inputs, Input{
				Source: source,
				Err:    validateRegularMode(e.Type()),
			})
			continue
		}
		data, err := openRegularInRoot(root, name, maxBytes)
		if err != nil {
			inputs = append(inputs, Input{Source: source, Err: err})
			continue
		}
		inputs = append(inputs, Input{Source: source, Data: data})
	}
	return inputs, nil
}

// isZIPPayload reports whether data begins with a ZIP local header or EOCD signature.
func isZIPPayload(data []byte) bool {
	if len(data) < 4 {
		return false
	}
	return (data[0] == 'P' && data[1] == 'K' && data[2] == 0x03 && data[3] == 0x04) ||
		(data[0] == 'P' && data[1] == 'K' && data[2] == 0x05 && data[3] == 0x06)
}

// ParseSpeculumInput parses a standalone .speculum ZIP capsule, a standalone Speculum
// JSON report (comparison, quorum, capsule inspect/verify/disclose, testis quorum,
// nectere receipt), or an agent-report/v1 JSON report carrying Speculum evidence.
func ParseSpeculumInput(source string, data []byte, maxDepth int, now time.Time) ([]ReproductionRecord, InvalidCode, error) {
	if maxDepth <= 0 {
		maxDepth = DefaultMaxJSONDepth
	}
	if len(data) == 0 {
		return nil, InvalidCodeEmpty, errors.New("speculum input is empty")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	ingestedAt := now.UTC().Format(time.RFC3339)

	if isZIPPayload(data) || strings.EqualFold(filepath.Ext(source), ".speculum") {
		rec, err := ParseSpeculumCapsule(source, data, maxDepth, now)
		if err != nil {
			return nil, InvalidCodeInvalidCapsule, err
		}
		return []ReproductionRecord{rec}, "", nil
	}

	if !utf8.Valid(data) {
		return nil, InvalidCodeInvalidUTF8, errors.New("input contains invalid UTF-8 bytes")
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil, InvalidCodeEmpty, errors.New("input is empty")
	}
	if hasUnpairedSurrogateEscape(trimmed) {
		return nil, InvalidCodeInvalidUTF8, errors.New("input contains unpaired UTF-16 surrogate escape")
	}
	if code, err := validateStrictJSON(trimmed, maxDepth); err != nil {
		return nil, code, err
	}

	var obj map[string]any
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	if err := dec.Decode(&obj); err != nil {
		return nil, InvalidCodeInvalidJSON, fmt.Errorf("decode JSON object: %w", err)
	}
	if obj == nil {
		return nil, InvalidCodeInvalidJSON, errors.New("top-level JSON value must be an object")
	}

	// If wrapped in agent-report/v1, validate strictly via ParseReportWithDepth first.
	if asString(obj["schema"]) == SchemaVersion {
		rep, resultMap, _, code, err := ParseReportWithDepth(trimmed, maxDepth)
		if err != nil {
			return nil, code, err
		}
		ing := IngestedReport{
			Report: rep,
			Provenance: Provenance{
				Source:     source,
				IngestedAt: ingestedAt,
			},
		}
		recs := ExtractReproductionsFromReport(ing, resultMap, now)
		if len(recs) == 0 {
			return nil, InvalidCodeInvalidSchema, fmt.Errorf("agent-report/v1 from %q contains no recognized Speculum reproduction payload", rep.Project)
		}
		return recs, "", nil
	}

	base := ReproductionRecord{
		Source:     source,
		Project:    "speculum",
		IngestedAt: ingestedAt,
	}
	// Handle speculum demo object directly as standalone JSON.
	var demoRecs []ReproductionRecord
	for _, key := range []string{"reproduced_case", "mismatch_case"} {
		if sub, ok := asMap(obj[key]); ok {
			if rec, ok := extractFromObject(sub, base, now); ok {
				demoRecs = append(demoRecs, rec)
			}
		}
	}
	if len(demoRecs) > 0 {
		return demoRecs, "", nil
	}

	if rec, ok := extractFromObject(obj, base, now); ok {
		return []ReproductionRecord{rec}, "", nil
	}
	return nil, InvalidCodeInvalidSchema, errors.New("JSON object is not a recognized Speculum, Testis, Nectere, or capsule schema")
}

// ParseSpeculumCapsule strictly validates and inspects a .speculum ZIP capsule using
// pure Go stdlib: ZIP path/size/entry safety, manifest.json schema, tree_sha256 digest,
// zero undeclared files, disclosure/redactions.json commitments, .farix magic checks,
// optional seal.faris Ed25519 + footer SHA-256 verification, and inner verdict/policy metadata.
func ParseSpeculumCapsule(source string, data []byte, maxDepth int, now time.Time) (ReproductionRecord, error) {
	if maxDepth <= 0 {
		maxDepth = DefaultMaxJSONDepth
	}
	if len(data) == 0 {
		return ReproductionRecord{}, errors.New("capsule is empty")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return ReproductionRecord{}, fmt.Errorf("invalid .speculum ZIP archive: %w", err)
	}
	if len(zr.File) == 0 {
		return ReproductionRecord{}, errors.New("capsule ZIP archive contains no entries")
	}
	if len(zr.File) > maxCapsuleEntries {
		return ReproductionRecord{}, fmt.Errorf("capsule ZIP entry count %d exceeds limit %d", len(zr.File), maxCapsuleEntries)
	}

	files := make(map[string][]byte, len(zr.File))
	var totalBytes int64
	for _, f := range zr.File {
		if err := validateCapsuleRelPath(f.Name); err != nil {
			return ReproductionRecord{}, fmt.Errorf("unsafe capsule entry path %q: %w", f.Name, err)
		}
		if f.Mode()&fs.ModeSymlink != 0 {
			return ReproductionRecord{}, fmt.Errorf("capsule entry %q is a symlink (forbidden)", f.Name)
		}
		if f.FileInfo().IsDir() {
			return ReproductionRecord{}, fmt.Errorf("capsule entry %q is a directory (forbidden)", f.Name)
		}
		if _, dup := files[f.Name]; dup {
			return ReproductionRecord{}, fmt.Errorf("duplicate capsule ZIP entry %q", f.Name)
		}
		rc, err := f.Open()
		if err != nil {
			return ReproductionRecord{}, fmt.Errorf("open capsule entry %q: %w", f.Name, err)
		}
		b, readErr := io.ReadAll(io.LimitReader(rc, maxCapsuleEntryBytes+1))
		closeErr := rc.Close()
		if readErr != nil {
			return ReproductionRecord{}, fmt.Errorf("read capsule entry %q: %w", f.Name, readErr)
		}
		if closeErr != nil {
			return ReproductionRecord{}, fmt.Errorf("close capsule entry %q: %w", f.Name, closeErr)
		}
		if int64(len(b)) > maxCapsuleEntryBytes {
			return ReproductionRecord{}, fmt.Errorf("capsule entry %q exceeds %d byte limit", f.Name, maxCapsuleEntryBytes)
		}
		totalBytes += int64(len(b))
		if totalBytes > maxCapsuleTotalBytes {
			return ReproductionRecord{}, fmt.Errorf("capsule total uncompressed size exceeds %d byte limit", maxCapsuleTotalBytes)
		}
		files[f.Name] = b
	}

	manifestBytes, ok := files["manifest.json"]
	if !ok {
		return ReproductionRecord{}, errors.New("capsule missing required manifest.json")
	}
	var manifest capsuleManifest
	if err := decodeStrictJSONStruct(manifestBytes, maxDepth, &manifest); err != nil {
		return ReproductionRecord{}, fmt.Errorf("invalid manifest.json: %w", err)
	}
	if manifest.Schema != SchemaSpeculumCapsule {
		return ReproductionRecord{}, fmt.Errorf("invalid manifest schema %q (expected %q)", manifest.Schema, SchemaSpeculumCapsule)
	}
	if strings.TrimSpace(manifest.CapsuleID) == "" {
		return ReproductionRecord{}, errors.New("manifest missing capsule_id")
	}
	if !isLowerHex64(manifest.TreeSHA256) {
		return ReproductionRecord{}, fmt.Errorf("manifest has invalid tree_sha256 %q", manifest.TreeSHA256)
	}
	verdict := normalizeVerdict(manifest.Verdict)
	if verdict == "" {
		return ReproductionRecord{}, fmt.Errorf("manifest has invalid verdict %q", manifest.Verdict)
	}
	switch manifest.DisclosureMode {
	case "full", "redacted", "encrypted":
	default:
		return ReproductionRecord{}, fmt.Errorf("manifest has invalid disclosure_mode %q", manifest.DisclosureMode)
	}

	// Verify tree_sha256 and strict ZIP presence with zero undeclared files.
	sortedEntries := append([]capsuleEntry(nil), manifest.Entries...)
	sort.Slice(sortedEntries, func(i, j int) bool {
		return sortedEntries[i].Path < sortedEntries[j].Path
	})

	seenManifestPaths := make(map[string]struct{}, len(sortedEntries))
	allowedZIPPaths := map[string]struct{}{
		"manifest.json": {},
	}
	if _, hasSeal := files["seal.faris"]; hasSeal {
		allowedZIPPaths["seal.faris"] = struct{}{}
	}

	treeLines := make([]string, 0, len(sortedEntries))
	var redactedEntries, encryptedEntries []capsuleEntry
	for _, e := range sortedEntries {
		if err := validateCapsuleRelPath(e.Path); err != nil {
			return ReproductionRecord{}, fmt.Errorf("manifest entry path %q invalid: %w", e.Path, err)
		}
		if e.Path == "manifest.json" || e.Path == "seal.faris" {
			return ReproductionRecord{}, fmt.Errorf("manifest entries must not include %q", e.Path)
		}
		if _, dup := seenManifestPaths[e.Path]; dup {
			return ReproductionRecord{}, fmt.Errorf("duplicate manifest entry %q", e.Path)
		}
		seenManifestPaths[e.Path] = struct{}{}
		if e.Redacted && e.Encrypted {
			return ReproductionRecord{}, fmt.Errorf("manifest entry %q cannot be both redacted and encrypted", e.Path)
		}
		if !isLowerHex64(e.SHA256) {
			return ReproductionRecord{}, fmt.Errorf("manifest entry %q has invalid sha256", e.Path)
		}
		if e.Size < 0 {
			return ReproductionRecord{}, fmt.Errorf("manifest entry %q has negative size", e.Path)
		}

		var stateToken string
		switch {
		case e.Redacted:
			stateToken = "redacted"
			if _, exists := files[e.Path]; exists {
				return ReproductionRecord{}, fmt.Errorf("redacted entry %q must not be present in ZIP", e.Path)
			}
			redactedEntries = append(redactedEntries, e)
		case e.Encrypted:
			if e.EncryptedPath != e.Path+".farix" {
				return ReproductionRecord{}, fmt.Errorf("encrypted entry %q has invalid encrypted_path %q", e.Path, e.EncryptedPath)
			}
			if !isLowerHex64(e.EncryptedSHA256) {
				return ReproductionRecord{}, fmt.Errorf("encrypted entry %q has invalid encrypted_sha256", e.Path)
			}
			if _, exists := files[e.Path]; exists {
				return ReproductionRecord{}, fmt.Errorf("encrypted entry %q must not expose plaintext in ZIP", e.Path)
			}
			encBytes, exists := files[e.EncryptedPath]
			if !exists {
				return ReproductionRecord{}, fmt.Errorf("encrypted entry %q missing ZIP file %q", e.Path, e.EncryptedPath)
			}
			if len(encBytes) < len(farixMagic) || string(encBytes[:len(farixMagic)]) != farixMagic {
				return ReproductionRecord{}, fmt.Errorf("encrypted entry %q does not start with FARIX magic", e.EncryptedPath)
			}
			gotEncSHA := sha256HexBytes(encBytes)
			if subtle.ConstantTimeCompare([]byte(gotEncSHA), []byte(e.EncryptedSHA256)) != 1 {
				return ReproductionRecord{}, fmt.Errorf("encrypted entry %q SHA-256 mismatch", e.EncryptedPath)
			}
			allowedZIPPaths[e.EncryptedPath] = struct{}{}
			stateToken = "encrypted:" + e.EncryptedSHA256
			encryptedEntries = append(encryptedEntries, e)
		default:
			stateToken = "present"
			b, exists := files[e.Path]
			if !exists {
				return ReproductionRecord{}, fmt.Errorf("manifest entry %q missing from ZIP", e.Path)
			}
			if int64(len(b)) != e.Size {
				return ReproductionRecord{}, fmt.Errorf("manifest entry %q size mismatch (got %d, want %d)", e.Path, len(b), e.Size)
			}
			gotSHA := sha256HexBytes(b)
			if subtle.ConstantTimeCompare([]byte(gotSHA), []byte(e.SHA256)) != 1 {
				return ReproductionRecord{}, fmt.Errorf("manifest entry %q SHA-256 mismatch", e.Path)
			}
			allowedZIPPaths[e.Path] = struct{}{}
		}
		treeLines = append(treeLines, fmt.Sprintf("%s:%s:%d:%s", e.Path, e.SHA256, e.Size, stateToken))
	}

	// Reject any undeclared ZIP files.
	for zipPath := range files {
		if _, ok := allowedZIPPaths[zipPath]; !ok {
			return ReproductionRecord{}, fmt.Errorf("undeclared file %q present in capsule ZIP", zipPath)
		}
	}

	// Verify tree_sha256 matches manifest.TreeSHA256.
	wantTree := sha256HexBytes([]byte(capsuleTreeDomain + strings.Join(treeLines, "\n")))
	if subtle.ConstantTimeCompare([]byte(wantTree), []byte(manifest.TreeSHA256)) != 1 {
		return ReproductionRecord{}, fmt.Errorf("capsule tree_sha256 mismatch (computed %s, manifest %s)", wantTree, manifest.TreeSHA256)
	}

	// Verify disclosure/redactions.json when selective disclosure is active.
	if manifest.DisclosureMode == "full" && (len(redactedEntries) > 0 || len(encryptedEntries) > 0) {
		return ReproductionRecord{}, errors.New("full disclosure capsule must not contain redacted or encrypted entries")
	}
	var disclosurePolicyMode string
	if manifest.DisclosureMode != "full" || len(redactedEntries) > 0 || len(encryptedEntries) > 0 {
		redBytes, exists := files["disclosure/redactions.json"]
		if !exists {
			return ReproductionRecord{}, errors.New("redacted/encrypted capsule missing disclosure/redactions.json")
		}
		var rf redactionsFile
		if err := decodeStrictJSONStruct(redBytes, maxDepth, &rf); err != nil {
			return ReproductionRecord{}, fmt.Errorf("invalid disclosure/redactions.json: %w", err)
		}
		if rf.Schema != SchemaSpeculumRedactions {
			return ReproductionRecord{}, fmt.Errorf("invalid redactions schema %q", rf.Schema)
		}
		disclosurePolicyMode = rf.Mode
		byPath := make(map[string]redactionEntry, len(rf.Entries))
		for _, re := range rf.Entries {
			if _, dup := byPath[re.Path]; dup {
				return ReproductionRecord{}, fmt.Errorf("duplicate redaction entry for %q", re.Path)
			}
			byPath[re.Path] = re
		}
		for _, e := range redactedEntries {
			re, ok := byPath[e.Path]
			if !ok || re.Mode != "redacted" || re.CommitmentSHA256 != e.SHA256 || re.OriginalSize != e.Size {
				return ReproductionRecord{}, fmt.Errorf("redacted entry %q does not match disclosure/redactions.json", e.Path)
			}
		}
		for _, e := range encryptedEntries {
			re, ok := byPath[e.Path]
			if !ok || re.Mode != "encrypted" || re.CommitmentSHA256 != e.SHA256 ||
				re.EncryptedPath != e.EncryptedPath || re.EncryptedSHA256 != e.EncryptedSHA256 {
				return ReproductionRecord{}, fmt.Errorf("encrypted entry %q does not match disclosure/redactions.json", e.Path)
			}
		}
	}

	// Verify seal.faris cryptographic signature if present.
	var sealSignerID string
	var sealVerified bool
	var sealExpiresAt string
	if sealBytes, hasSeal := files["seal.faris"]; hasSeal {
		hdr, err := verifyFarisSeal(sealBytes, manifestBytes, maxDepth)
		if err != nil {
			return ReproductionRecord{}, fmt.Errorf("invalid seal.faris: %w", err)
		}
		sealSignerID = hdr.SignerID
		sealVerified = true
		sealExpiresAt = hdr.ExpiresAtUTC
	}

	rec := ReproductionRecord{
		Source:               source,
		Project:              "speculum",
		IngestedAt:           now.UTC().Format(time.RFC3339),
		SourceRevision:       manifest.SourceRevision,
		RecipeDigest:         manifest.RecipeDigest,
		Method:               firstNonEmpty(manifest.Method, "byte"),
		MethodPolicySHA256:   manifest.MethodPolicySHA256,
		Verdict:              verdict,
		CapsuleID:            manifest.CapsuleID,
		CapsuleSHA256:        sha256HexBytes(data),
		ParentCapsuleSHA256:  manifest.ParentCapsuleSHA256,
		TreeSHA256:           manifest.TreeSHA256,
		DisclosureMode:       manifest.DisclosureMode,
		DisclosurePolicyMode: disclosurePolicyMode,
		RedactedCount:        len(redactedEntries),
		EncryptedCount:       len(encryptedEntries),
		EntryCount:           len(sortedEntries),
		SealSignerID:         sealSignerID,
		SealVerified:         sealVerified,
		TimestampUTC:         manifest.CreatedAtUTC,
		ExpiresAtUTC:         firstNonEmpty(manifest.ExpiresAtUTC, sealExpiresAt),
		ReportKind:           SchemaSpeculumCapsule,
	}

	// Extract artifact name & digest from manifest entries if present.
	for _, e := range sortedEntries {
		if strings.HasPrefix(e.Path, "artifacts/") {
			if rec.ArtifactName == "" {
				rec.ArtifactName = strings.TrimPrefix(e.Path, "artifacts/")
			}
			if rec.ArtifactSHA256 == "" {
				rec.ArtifactSHA256 = e.SHA256
			}
		}
	}

	// Parse inner verdict/comparison.json and enforce verdict agreement with manifest.
	if verdictBytes, ok := files["verdict/comparison.json"]; ok {
		vm, err := decodeStrictJSONMap(verdictBytes, maxDepth)
		if err != nil {
			return ReproductionRecord{}, fmt.Errorf("invalid verdict/comparison.json: %w", err)
		}
		if innerV := normalizeVerdict(asString(vm["verdict"])); innerV != "" && innerV != verdict {
			return ReproductionRecord{}, fmt.Errorf("capsule verdict mismatch: manifest=%q vs verdict/comparison.json=%q", verdict, innerV)
		}
		if innerRec, ok := extractFromObject(vm, ReproductionRecord{Project: "speculum"}, now); ok {
			mergeRecordMissing(&rec, innerRec)
		}
	}

	// Enrich from policy/quorum.json and policy/method.json when present.
	if qpBytes, ok := files["policy/quorum.json"]; ok {
		qm, err := decodeStrictJSONMap(qpBytes, maxDepth)
		if err != nil {
			return ReproductionRecord{}, fmt.Errorf("invalid policy/quorum.json: %w", err)
		}
		applyQuorumPolicyMap(qm, &rec)
	}
	if mpBytes, ok := files["policy/method.json"]; ok {
		mm, err := decodeStrictJSONMap(mpBytes, maxDepth)
		if err != nil {
			return ReproductionRecord{}, fmt.Errorf("invalid policy/method.json: %w", err)
		}
		applyMethodPolicyMap(mm, &rec)
	}

	// Enrich from attestations/*.json when present.
	attPaths := make([]string, 0)
	for p := range files {
		if strings.HasPrefix(p, "attestations/") && strings.HasSuffix(p, ".json") {
			attPaths = append(attPaths, p)
		}
	}
	sort.Strings(attPaths)
	for _, p := range attPaths {
		am, err := decodeStrictJSONMap(files[p], maxDepth)
		if err != nil {
			return ReproductionRecord{}, fmt.Errorf("invalid %s: %w", p, err)
		}
		if sub, ok := parseAttestationEnvelopeMap(am, ReproductionRecord{Project: "speculum"}); ok {
			mergeRecordMissing(&rec, sub)
		}
	}

	// Fail closed if seal.faris itself is expired at now (unless already revoked).
	if sealExpiresAt != "" && rec.Verdict != VerdictRevoked {
		if exp, ok := parseRFC3339Time(sealExpiresAt); ok && !now.UTC().Before(exp.UTC()) {
			rec.Verdict = VerdictExpired
			rec.ReasonCodes = mergeStrings(rec.ReasonCodes, []string{"expired"})
		}
	}

	if rec.Summary == "" {
		rec.Summary = fmt.Sprintf("Speculum capsule %s (%s · %s disclosure)", rec.CapsuleID, rec.Verdict, rec.DisclosureMode)
	}
	finalizeReproductionRecord(&rec, now)
	return rec, nil
}

// verifyFarisSeal verifies a .faris Ed25519 signature file over manifestBytes per
// fari/file/signed/v1 wire layout using pure Go stdlib.
func verifyFarisSeal(raw, manifestBytes []byte, maxDepth int) (farisSignedHeader, error) {
	// Minimum size: 8(magic) + 2(flags) + 2(reserved) + 4(hdrLen) + 1(hdr) + 8(payLen) + 64(sig) + 32(footer) = 121
	if len(raw) < 121 {
		return farisSignedHeader{}, errors.New("faris file truncated")
	}
	if string(raw[:8]) != farisMagic {
		return farisSignedHeader{}, errors.New("invalid FARIS magic")
	}
	// Constant-time footer SHA-256 check over raw[:len-32].
	wantFooter := sha256.Sum256(raw[:len(raw)-32])
	gotFooter := raw[len(raw)-32:]
	if subtle.ConstantTimeCompare(wantFooter[:], gotFooter) != 1 {
		return farisSignedHeader{}, errors.New("faris footer SHA-256 mismatch")
	}

	flags := binary.BigEndian.Uint16(raw[8:10])
	if flags != farisFlagEmbedded && flags != farisFlagDetached {
		return farisSignedHeader{}, fmt.Errorf("unsupported faris flags 0x%04x", flags)
	}
	reserved := binary.BigEndian.Uint16(raw[10:12])
	if reserved != 0 {
		return farisSignedHeader{}, fmt.Errorf("non-zero faris reserved field 0x%04x", reserved)
	}
	headerLen := binary.BigEndian.Uint32(raw[12:16])
	if headerLen == 0 || headerLen > maxFarisHeaderBytes {
		return farisSignedHeader{}, fmt.Errorf("invalid faris header length %d", headerLen)
	}
	pos := 16
	if uint64(pos)+uint64(headerLen)+8+64+32 > uint64(len(raw)) {
		return farisSignedHeader{}, errors.New("faris header exceeds file bounds")
	}
	headerBytes := raw[pos : pos+int(headerLen)]
	pos += int(headerLen)

	payloadLen := binary.BigEndian.Uint64(raw[pos : pos+8])
	pos += 8
	if flags == farisFlagDetached && payloadLen != 0 {
		return farisSignedHeader{}, errors.New("detached faris file must have payload_len == 0")
	}
	if payloadLen > maxCapsuleEntryBytes {
		return farisSignedHeader{}, fmt.Errorf("faris payload length %d exceeds limit", payloadLen)
	}
	if uint64(pos)+payloadLen+64+32 != uint64(len(raw)) {
		return farisSignedHeader{}, errors.New("faris payload length does not match exact file EOF")
	}
	payload := raw[pos : pos+int(payloadLen)]
	pos += int(payloadLen)
	signature := raw[pos : pos+64]

	var hdr farisSignedHeader
	if err := decodeStrictJSONStruct(headerBytes, maxDepth, &hdr); err != nil {
		return farisSignedHeader{}, fmt.Errorf("invalid faris signed header: %w", err)
	}
	if hdr.Schema != farisSignedSchema {
		return farisSignedHeader{}, fmt.Errorf("invalid faris header schema %q", hdr.Schema)
	}
	switch hdr.ContentKind {
	case "fari", "farib", "raw", "speculum-capsule", "attestation":
	default:
		return farisSignedHeader{}, fmt.Errorf("invalid faris content_kind %q", hdr.ContentKind)
	}
	if err := hdr.SignerPublic.validate(); err != nil {
		return farisSignedHeader{}, fmt.Errorf("invalid faris signer_public: %w", err)
	}
	derivedID := hdr.SignerPublic.id()
	if subtle.ConstantTimeCompare([]byte(derivedID), []byte(hdr.SignerID)) != 1 {
		return farisSignedHeader{}, errors.New("faris signer_id does not match signer_public")
	}
	derivedEdSHA := sha256HexBytes(hdr.SignerPublic.Signing)
	if subtle.ConstantTimeCompare([]byte(derivedEdSHA), []byte(hdr.SignerEd25519SHA256)) != 1 {
		return farisSignedHeader{}, errors.New("faris signer_ed25519_sha256 does not match signer_public")
	}
	if !isLowerHex64(hdr.ContentSHA256) {
		return farisSignedHeader{}, errors.New("invalid faris content_sha256")
	}
	manifestSHA := sha256HexBytes(manifestBytes)
	if subtle.ConstantTimeCompare([]byte(manifestSHA), []byte(hdr.ContentSHA256)) != 1 {
		return farisSignedHeader{}, errors.New("faris content_sha256 does not match manifest.json")
	}
	if hdr.ContentSize != int64(len(manifestBytes)) {
		return farisSignedHeader{}, fmt.Errorf("faris content_size %d does not match manifest.json (%d)", hdr.ContentSize, len(manifestBytes))
	}
	if flags == farisFlagEmbedded && !bytes.Equal(payload, manifestBytes) {
		return farisSignedHeader{}, errors.New("embedded faris payload does not match manifest.json")
	}

	// Validate timestamps and optional retention window invariants.
	createdAt, ok := parseRFC3339Time(hdr.CreatedAtUTC)
	if !ok {
		return farisSignedHeader{}, errors.New("faris header has invalid created_at_utc")
	}
	if hdr.ExpiresAtUTC != "" {
		exp, ok := parseRFC3339Time(hdr.ExpiresAtUTC)
		if !ok || !exp.After(createdAt) {
			return farisSignedHeader{}, errors.New("faris header has invalid expires_at_utc")
		}
	}
	if hdr.Retention != nil {
		switch hdr.Retention.Mode {
		case "ephemeral", "standard", "archival", "pinned":
		default:
			return farisSignedHeader{}, fmt.Errorf("invalid faris retention mode %q", hdr.Retention.Mode)
		}
		var minT, maxT time.Time
		var hasMin, hasMax bool
		if hdr.Retention.MinRetainUntilUTC != "" {
			minT, hasMin = parseRFC3339Time(hdr.Retention.MinRetainUntilUTC)
			if !hasMin {
				return farisSignedHeader{}, errors.New("invalid retention min_retain_until_utc")
			}
		}
		if hdr.Retention.MaxRetainUntilUTC != "" {
			maxT, hasMax = parseRFC3339Time(hdr.Retention.MaxRetainUntilUTC)
			if !hasMax || maxT.Before(createdAt) {
				return farisSignedHeader{}, errors.New("invalid retention max_retain_until_utc")
			}
		}
		if hasMin && hasMax && minT.After(maxT) {
			return farisSignedHeader{}, errors.New("retention min_retain_until_utc exceeds max_retain_until_utc")
		}
	}

	// Build exact Ed25519 signing input per fari/file/signed/v1 spec.
	contentDigestRaw, err := hex.DecodeString(hdr.ContentSHA256)
	if err != nil || len(contentDigestRaw) != 32 {
		return farisSignedHeader{}, errors.New("invalid faris content_sha256 hex")
	}
	var sigInput bytes.Buffer
	sigInput.WriteString(farisSigningDomain)
	var buf2 [2]byte
	binary.BigEndian.PutUint16(buf2[:], flags)
	sigInput.Write(buf2[:])
	var buf4 [4]byte
	binary.BigEndian.PutUint32(buf4[:], headerLen)
	sigInput.Write(buf4[:])
	sigInput.Write(headerBytes)
	var buf8 [8]byte
	binary.BigEndian.PutUint64(buf8[:], uint64(hdr.ContentSize))
	sigInput.Write(buf8[:])
	sigInput.Write(contentDigestRaw)

	if !ed25519.Verify(ed25519.PublicKey(hdr.SignerPublic.Signing), sigInput.Bytes(), signature) {
		return farisSignedHeader{}, errors.New("faris Ed25519 signature verification failed")
	}
	return hdr, nil
}

func validateCapsuleRelPath(p string) error {
	if p == "" {
		return errors.New("empty path")
	}
	if strings.HasPrefix(p, "/") || strings.HasSuffix(p, "/") {
		return errors.New("absolute or directory path not allowed")
	}
	if strings.ContainsAny(p, "\\\x00") {
		return errors.New("backslash or NUL byte not allowed")
	}
	if path.Clean(p) != p {
		return errors.New("non-canonical path")
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return errors.New("path traversal segment not allowed")
		}
	}
	return nil
}

func decodeStrictJSONStruct(raw []byte, maxDepth int, dst any) error {
	if !utf8.Valid(raw) {
		return errors.New("invalid UTF-8")
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return errors.New("empty JSON")
	}
	if hasUnpairedSurrogateEscape(trimmed) {
		return errors.New("unpaired UTF-16 surrogate escape")
	}
	if _, err := validateStrictJSON(trimmed, maxDepth); err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	return nil
}

func decodeStrictJSONMap(raw []byte, maxDepth int) (map[string]any, error) {
	if !utf8.Valid(raw) {
		return nil, errors.New("invalid UTF-8")
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, errors.New("empty JSON")
	}
	if hasUnpairedSurrogateEscape(trimmed) {
		return nil, errors.New("unpaired UTF-16 surrogate escape")
	}
	if _, err := validateStrictJSON(trimmed, maxDepth); err != nil {
		return nil, err
	}
	var m map[string]any
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	if err := dec.Decode(&m); err != nil {
		return nil, err
	}
	if m == nil {
		return nil, errors.New("expected JSON object")
	}
	return m, nil
}

func isLowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func sha256HexBytes(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
