package compute

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/speculum"
	"github.com/WillBeebe/vestigium"
	"golang.org/x/sys/unix"
)

const (
	// MaxEvidenceBytes caps the total encoded wire size of evidence for small
	// paired-host compute jobs (12 KiB).
	MaxEvidenceBytes = 12 << 10

	// DetachedEvidenceSchema identifies a signed compute evidence manifest
	// whose output file bytes are omitted from the 12 KiB wire payload and
	// staged content-addressed for chunked Portus transfer.
	DetachedEvidenceSchema = "nectere-compute/evidence-detached/v1"

	// DefaultArtifactChunkBytes is the default and maximum chunk size (24 KiB)
	// for ReadArtifactChunk so base64 + JSON stays safely within 36 KiB
	// ComputeRPC payloads.
	DefaultArtifactChunkBytes = 24 << 10

	// DefaultMaxArtifactBytes caps total detached output bytes per job (64 MiB)
	// when maxArtifactBytes is omitted (0).
	DefaultMaxArtifactBytes = 64 << 20

	evidenceSchema  = "nectere-compute/evidence/v1"
	receiptSchema   = "nectere-compute/build-receipt/v1"
	legatusProject  = "nectere-compute"
	receiptFileName = "receipt.json"
	jobClaimID      = "j"
	deliveryClaimID = "d"

	maxOutputPathBytes = 512
	maxJSONDepth       = 32
)

var (
	// ErrEvidenceTooLarge indicates that an output file or the encoded evidence
	// wire payload exceeds MaxEvidenceBytes.
	ErrEvidenceTooLarge = errors.New("compute: evidence exceeds 12 KiB limit")

	// ErrInvalidEvidence indicates malformed, tampered, or mismatched evidence.
	ErrInvalidEvidence = errors.New("compute: invalid evidence")

	// ErrUntrustedBuilder indicates a missing, malformed, or mismatched builder
	// signing identity.
	ErrUntrustedBuilder = errors.New("compute: untrusted builder identity")

	// ErrUnsafeOutputPath indicates an output path that escapes confinement,
	// traverses a symlink, or references a non-regular/special file.
	ErrUnsafeOutputPath = errors.New("compute: unsafe output path")
)

// EvidenceFile carries one approved output file along with its Speculum
// signed attestation envelope. For inline evidence (evidenceSchema), Content
// holds the raw file bytes; for detached evidence (DetachedEvidenceSchema),
// Content is omitted and Detached, Size, SHA256, and ChunkSize describe the
// content-addressed artifact.
type EvidenceFile struct {
	Path        string                       `json:"path"`
	Content     []byte                       `json:"content"`
	Attestation speculum.AttestationEnvelope `json:"attestation"`
	Detached    bool                         `json:"detached,omitempty"`
	Size        int64                        `json:"size,omitempty"`
	SHA256      string                       `json:"sha256,omitempty"`
	ChunkSize   int                          `json:"chunk_size,omitempty"`
}

// ReceiptFile binds an approved output file and its signed Speculum packet
// into the signed build receipt.
type ReceiptFile struct {
	Path       string `json:"path"`
	SHA256     string `json:"sha256"`
	Size       int64  `json:"size"`
	PacketHash string `json:"packet_hash"`
}

// BuildReceipt commits to the exact job specification, approved result files,
// and Vestigium dependency graph digest. It is signed via Speculum.
type BuildReceipt struct {
	Schema             string        `json:"schema"`
	JobDigest          string        `json:"job_digest"`
	TaskID             string        `json:"task_id"`
	Generation         uint64        `json:"generation"`
	RequestID          string        `json:"request_id,omitempty"`
	Provider           string        `json:"provider"`
	Profile            string        `json:"profile"`
	Isolation          string        `json:"isolation,omitempty"`
	ProfileDigest      string        `json:"profile_digest,omitempty"`
	Files              []ReceiptFile `json:"files"`
	DependenciesSHA256 string        `json:"dependencies_sha256"`
}

// Evidence is the wire payload produced by BuildEvidence and verified by
// VerifyEvidence. Its total JSON encoding is bounded to MaxEvidenceBytes.
type Evidence struct {
	Schema             string                       `json:"schema"`
	Receipt            BuildReceipt                 `json:"receipt"`
	ReceiptAttestation speculum.AttestationEnvelope `json:"receipt_attestation"`
	Files              []EvidenceFile               `json:"files"`
	Dependencies       json.RawMessage              `json:"dependencies"`
}

type legatusReport struct {
	Schema  string                `json:"schema"`
	Project string                `json:"project"`
	Status  speculum.ReportStatus `json:"status"`
	Summary string                `json:"summary"`
	Result  evidenceReportResult  `json:"result"`
}

type verifiedFileSummary struct {
	Path       string `json:"path"`
	SHA256     string `json:"sha256"`
	Size       int64  `json:"size"`
	PacketHash string `json:"packet_hash"`
}

type evidenceReportResult struct {
	Schema             string                `json:"schema"`
	JobDigest          string                `json:"job_digest"`
	TaskID             string                `json:"task_id"`
	Generation         uint64                `json:"generation"`
	RequestID          string                `json:"request_id,omitempty"`
	Provider           string                `json:"provider"`
	Profile            string                `json:"profile"`
	Isolation          string                `json:"isolation,omitempty"`
	ProfileDigest      string                `json:"profile_digest,omitempty"`
	BuilderID          string                `json:"builder_id"`
	BuilderEd25519Hash string                `json:"builder_ed25519_sha256"`
	ReceiptSHA256      string                `json:"receipt_sha256"`
	ReceiptPacketHash  string                `json:"receipt_packet_hash"`
	DependenciesSHA256 string                `json:"dependencies_sha256"`
	ProvenanceClaims   int                   `json:"provenance_claims"`
	ProvenanceEdges    int                   `json:"provenance_edges"`
	ProvenanceStale    bool                  `json:"provenance_stale"`
	WireBytes          int                   `json:"wire_bytes"`
	Files              []verifiedFileSummary `json:"files"`
}

// BuildEvidence collects approved small output files from workspace under strict
// path confinement (rejecting symlinks and special files), signs each file and a
// build receipt using Speculum, records job-to-output lineage in Vestigium, and
// returns compact JSON evidence bounded to MaxEvidenceBytes (12 KiB).
func BuildEvidence(j Job, workspace string, builder *nex.Identity) ([]byte, error) {
	if builder == nil {
		return nil, fmt.Errorf("%w: builder identity is nil", ErrUntrustedBuilder)
	}
	builderPub, err := speculum.ValidatePrivateKey(*builder)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUntrustedBuilder, err)
	}
	if err := validateJobOutputs(j.Outputs); err != nil {
		return nil, err
	}
	if err := validateJobTimestamps(j); err != nil {
		return nil, err
	}

	jobDigest := JobDigest(j)

	tmpDir, err := os.MkdirTemp("", "nectere-evidence-*")
	if err != nil {
		return nil, fmt.Errorf("compute: create staging dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	workspaceFD := -1
	if len(j.Outputs) > 0 {
		workspaceFD, err = openWorkspaceDirFD(workspace)
		if err != nil {
			return nil, err
		}
		defer unix.Close(workspaceFD)
	}

	now := time.Now().UTC().Truncate(time.Second)
	claimExpiry := now.Add(time.Hour)
	if !j.Deadline.IsZero() && j.Deadline.After(now) {
		claimExpiry = j.Deadline.UTC()
		if claimExpiry.Nanosecond() != 0 {
			claimExpiry = claimExpiry.Truncate(time.Second).Add(time.Second)
		}
	}

	g := vestigium.New()
	if _, err := g.Add(vestigium.ClaimInput{
		ID:             jobClaimID,
		EvidenceSHA256: jobDigest,
		Author:         builderPub.ID(),
		Confidence:     1.0,
		Expiry:         claimExpiry,
	}, now); err != nil {
		return nil, fmt.Errorf("compute: record job claim: %w", err)
	}

	evidenceFiles := make([]EvidenceFile, 0, len(j.Outputs))
	receiptFiles := make([]ReceiptFile, 0, len(j.Outputs))
	deliveryDeps := make([]string, 0, max(1, len(j.Outputs)))

	var totalRawBytes int64
	sourceRev := jobSourceRevision(jobDigest)

	for i, rel := range j.Outputs {
		remaining := int64(MaxEvidenceBytes) - totalRawBytes
		if remaining < 0 {
			return nil, fmt.Errorf("%w: output files exceed %d bytes", ErrEvidenceTooLarge, MaxEvidenceBytes)
		}
		data, err := readConfinedRegularFile(workspaceFD, rel, remaining)
		if err != nil {
			return nil, err
		}
		totalRawBytes += int64(len(data))
		if totalRawBytes > MaxEvidenceBytes {
			return nil, fmt.Errorf("%w: output files exceed %d bytes", ErrEvidenceTooLarge, MaxEvidenceBytes)
		}

		fileSubDir := filepath.Join(tmpDir, fmt.Sprintf("f%d", i))
		if err := os.Mkdir(fileSubDir, 0o700); err != nil {
			return nil, fmt.Errorf("compute: create file staging dir: %w", err)
		}
		base := path.Base(rel)
		stagePath := filepath.Join(fileSubDir, base)
		if err := os.WriteFile(stagePath, data, 0o600); err != nil {
			return nil, fmt.Errorf("compute: stage output file %q: %w", rel, err)
		}

		fileAtt, err := speculum.AttestFile(speculum.AttestOptions{
			Identity:       *builder,
			ArtifactPath:   stagePath,
			ArtifactName:   base,
			SourceRevision: sourceRev,
			RecipeDigest:   fileRecipeDigest(jobDigest, rel),
			BuilderLabel:   j.Provider,
			Now:            now,
		})
		if err != nil {
			return nil, fmt.Errorf("compute: attest output %q: %w", rel, err)
		}
		pktHash, err := fileAtt.Proof.TryPacketHash()
		if err != nil {
			return nil, fmt.Errorf("compute: hash output attestation %q: %w", rel, err)
		}

		fileSHA := sha256Hex(data)
		fileSize := int64(len(data))
		evidenceFiles = append(evidenceFiles, EvidenceFile{
			Path:        rel,
			Content:     data,
			Attestation: fileAtt,
		})
		receiptFiles = append(receiptFiles, ReceiptFile{
			Path:       rel,
			SHA256:     fileSHA,
			Size:       fileSize,
			PacketHash: pktHash,
		})

		cid := fileClaimID(i)
		if _, err := g.Add(vestigium.ClaimInput{
			ID:             cid,
			Statement:      rel,
			EvidenceSHA256: fileSHA,
			Author:         builderPub.ID(),
			Dependencies:   []string{jobClaimID},
			Confidence:     1.0,
			Expiry:         claimExpiry,
		}, now); err != nil {
			return nil, fmt.Errorf("compute: record output claim %q: %w", rel, err)
		}
		deliveryDeps = append(deliveryDeps, cid)
	}

	wire, err := finalizeEvidenceEnvelope(
		j,
		builder,
		builderPub,
		jobDigest,
		g,
		now,
		claimExpiry,
		tmpDir,
		evidenceSchema,
		evidenceFiles,
		receiptFiles,
		deliveryDeps,
	)
	if err == nil {
		telemetry.RecordUsage("compute_inline_ok", 1)
	}
	return wire, err
}

func finalizeEvidenceEnvelope(
	j Job,
	builder *nex.Identity,
	builderPub nex.Public,
	jobDigest string,
	g *vestigium.Graph,
	now, claimExpiry time.Time,
	tmpDir, schema string,
	evidenceFiles []EvidenceFile,
	receiptFiles []ReceiptFile,
	deliveryDeps []string,
) ([]byte, error) {
	if len(deliveryDeps) == 0 {
		deliveryDeps = append(deliveryDeps, jobClaimID)
	}
	manifestDigest, err := computeOutputsManifestDigest(receiptFiles)
	if err != nil {
		return nil, fmt.Errorf("compute: hash output manifest: %w", err)
	}
	if _, err := g.Add(vestigium.ClaimInput{
		ID:             deliveryClaimID,
		EvidenceSHA256: manifestDigest,
		Author:         builderPub.ID(),
		Dependencies:   deliveryDeps,
		Confidence:     1.0,
		Expiry:         claimExpiry,
	}, now); err != nil {
		return nil, fmt.Errorf("compute: record delivery claim: %w", err)
	}

	rawGraph, err := vestigium.MarshalJSONGraph(g)
	if err != nil {
		return nil, fmt.Errorf("compute: marshal vestigium graph: %w", err)
	}
	depsJSON, err := compactJSON(rawGraph)
	if err != nil {
		return nil, fmt.Errorf("compute: compact vestigium graph: %w", err)
	}
	depsSHA := sha256Hex(depsJSON)

	receipt := BuildReceipt{
		Schema:             receiptSchema,
		JobDigest:          jobDigest,
		TaskID:             j.TaskID,
		Generation:         j.Generation,
		RequestID:          j.Request.RequestID,
		Provider:           j.Provider,
		Profile:            j.Profile,
		Isolation:          j.Isolation,
		ProfileDigest:      j.ProfileDigest,
		Files:              receiptFiles,
		DependenciesSHA256: depsSHA,
	}
	receiptBytes, err := json.Marshal(receipt)
	if err != nil {
		return nil, fmt.Errorf("compute: marshal build receipt: %w", err)
	}
	receiptStagePath := filepath.Join(tmpDir, receiptFileName)
	if err := os.WriteFile(receiptStagePath, receiptBytes, 0o600); err != nil {
		return nil, fmt.Errorf("compute: stage build receipt: %w", err)
	}

	receiptAtt, err := speculum.AttestFile(speculum.AttestOptions{
		Identity:       *builder,
		ArtifactPath:   receiptStagePath,
		ArtifactName:   receiptFileName,
		SourceRevision: jobSourceRevision(jobDigest),
		RecipeDigest:   receiptRecipeDigest(jobDigest, depsSHA),
		BuilderLabel:   j.Provider,
		Now:            now,
	})
	if err != nil {
		return nil, fmt.Errorf("compute: attest build receipt: %w", err)
	}

	ev := Evidence{
		Schema:             schema,
		Receipt:            receipt,
		ReceiptAttestation: receiptAtt,
		Files:              evidenceFiles,
		Dependencies:       json.RawMessage(depsJSON),
	}
	wire, err := json.Marshal(ev)
	if err != nil {
		return nil, fmt.Errorf("compute: marshal evidence: %w", err)
	}
	if len(wire) > MaxEvidenceBytes {
		return nil, fmt.Errorf("%w: encoded wire size %d bytes exceeds %d bytes", ErrEvidenceTooLarge, len(wire), MaxEvidenceBytes)
	}
	telemetry.RecordUsage("speculum_outputs", uint64(len(evidenceFiles)))
	telemetry.RecordUsage("speculum_receipts", 1)
	return wire, nil
}

type verifiedEvidenceEnvelope struct {
	ev            Evidence
	jobDigest     string
	receiptSHA    string
	receiptPkt    string
	depsSHA       string
	claims        int
	edges         int
	stale         bool
	fileSummaries []verifiedFileSummary
}

// VerifyEvidence validates the bounded wire evidence against j and the pinned
// trusted builder public key using Speculum and Vestigium, returning a
// Legatus-compatible agent-report/v1 JSON document on success.
func VerifyEvidence(j Job, evidence []byte, builder nex.Public) ([]byte, error) {
	v, err := verifyEvidenceEnvelope(j, evidence, builder, evidenceSchema)
	if err != nil {
		return nil, err
	}
	report, err := buildLegatusReport(j, builder, v, len(evidence), fmt.Sprintf(
		"Verified compute evidence for task %q gen %d (%d output file(s), %d wire bytes) signed by %s.",
		j.TaskID, j.Generation, len(v.fileSummaries), len(evidence), builder.ID()))
	if err == nil {
		telemetry.RecordUsage("speculum_verified", 1)
	}
	return report, err
}

func verifyEvidenceEnvelope(j Job, evidence []byte, builder nex.Public, wantSchema string) (verifiedEvidenceEnvelope, error) {
	var zero verifiedEvidenceEnvelope
	if err := speculum.ValidatePublicKey(builder); err != nil {
		return zero, fmt.Errorf("%w: %v", ErrUntrustedBuilder, err)
	}
	if err := validateJobOutputs(j.Outputs); err != nil {
		return zero, err
	}
	if err := validateJobTimestamps(j); err != nil {
		return zero, err
	}
	if len(evidence) == 0 {
		return zero, fmt.Errorf("%w: evidence payload is empty", ErrInvalidEvidence)
	}
	if len(evidence) > MaxEvidenceBytes {
		return zero, fmt.Errorf("%w: wire size %d bytes exceeds %d bytes", ErrEvidenceTooLarge, len(evidence), MaxEvidenceBytes)
	}

	var ev Evidence
	if err := decodeStrictJSON(evidence, &ev); err != nil {
		return zero, fmt.Errorf("%w: %v", ErrInvalidEvidence, err)
	}
	if ev.Schema != wantSchema {
		return zero, fmt.Errorf("%w: unexpected evidence schema %q", ErrInvalidEvidence, ev.Schema)
	}

	jobDigest := JobDigest(j)

	r := ev.Receipt
	if r.Schema != receiptSchema {
		return zero, fmt.Errorf("%w: unexpected receipt schema %q", ErrInvalidEvidence, r.Schema)
	}
	if !digestEqual(r.JobDigest, jobDigest) {
		return zero, fmt.Errorf("%w: receipt job_digest does not match job", ErrInvalidEvidence)
	}
	if r.TaskID != j.TaskID || r.Generation != j.Generation || r.RequestID != j.Request.RequestID ||
		r.Provider != j.Provider || r.Profile != j.Profile || r.Isolation != j.Isolation ||
		r.ProfileDigest != j.ProfileDigest {
		return zero, fmt.Errorf("%w: receipt job metadata does not match job", ErrInvalidEvidence)
	}
	if r.Files == nil || ev.Files == nil {
		return zero, fmt.Errorf("%w: files list must not be null", ErrInvalidEvidence)
	}
	if len(r.Files) != len(j.Outputs) || len(ev.Files) != len(j.Outputs) {
		return zero, fmt.Errorf("%w: output file count mismatch (want %d, receipt %d, evidence %d)",
			ErrInvalidEvidence, len(j.Outputs), len(r.Files), len(ev.Files))
	}

	if len(bytes.TrimSpace(ev.Dependencies)) == 0 {
		return zero, fmt.Errorf("%w: missing vestigium dependency graph", ErrInvalidEvidence)
	}
	compactDeps, err := compactJSON(ev.Dependencies)
	if err != nil {
		return zero, fmt.Errorf("%w: invalid vestigium JSON: %v", ErrInvalidEvidence, err)
	}
	depsSHA := sha256Hex(compactDeps)
	if !digestEqual(r.DependenciesSHA256, depsSHA) {
		return zero, fmt.Errorf("%w: vestigium dependency digest mismatch", ErrInvalidEvidence)
	}
	g, err := vestigium.UnmarshalJSONGraph(ev.Dependencies)
	if err != nil {
		return zero, fmt.Errorf("%w: invalid vestigium graph: %v", ErrInvalidEvidence, err)
	}

	receiptBytes, err := json.Marshal(r)
	if err != nil {
		return zero, fmt.Errorf("%w: encode receipt: %v", ErrInvalidEvidence, err)
	}
	receiptSHA := sha256Hex(receiptBytes)

	receiptAtt, receiptPktHash, err := speculum.VerifyAttestation(&ev.ReceiptAttestation, builder)
	if err != nil {
		return zero, classifyAttestationError("receipt", err)
	}
	sourceRev := jobSourceRevision(jobDigest)
	if receiptAtt.ArtifactName != receiptFileName ||
		!digestEqual(receiptAtt.ArtifactSHA256, receiptSHA) ||
		receiptAtt.ArtifactSize != int64(len(receiptBytes)) ||
		receiptAtt.SourceRevision != sourceRev ||
		!digestEqual(receiptAtt.RecipeDigest, receiptRecipeDigest(jobDigest, depsSHA)) ||
		receiptAtt.BuilderLabel != j.Provider {
		return zero, fmt.Errorf("%w: signed build receipt attestation mismatch", ErrInvalidEvidence)
	}

	attestedAt, err := time.Parse(time.RFC3339Nano, receiptAtt.CreatedAtUTC)
	if err != nil {
		return zero, fmt.Errorf("%w: invalid receipt timestamp: %v", ErrInvalidEvidence, err)
	}

	fileSummaries := make([]verifiedFileSummary, 0, len(j.Outputs))
	expectedDeliveryDeps := make([]string, 0, max(1, len(j.Outputs)))
	wantDetached := wantSchema == DetachedEvidenceSchema

	for i, wantPath := range j.Outputs {
		ef := ev.Files[i]
		rf := r.Files[i]
		if err := validateOutputPath(ef.Path); err != nil {
			return zero, err
		}
		if ef.Path != wantPath || rf.Path != wantPath {
			return zero, fmt.Errorf("%w: output path mismatch at index %d (want %q, receipt %q, file %q)",
				ErrInvalidEvidence, i, wantPath, rf.Path, ef.Path)
		}

		var actualSHA string
		var actualSize int64
		if wantDetached {
			if !ef.Detached {
				return zero, fmt.Errorf("%w: detached output file %q must set detached=true", ErrInvalidEvidence, wantPath)
			}
			if len(ef.Content) != 0 {
				return zero, fmt.Errorf("%w: detached output file %q must omit inline content", ErrInvalidEvidence, wantPath)
			}
			if !isStrictLowerHexSHA256(ef.SHA256) || ef.Size < 0 {
				return zero, fmt.Errorf("%w: detached output file %q has invalid digest or size", ErrInvalidEvidence, wantPath)
			}
			if ef.ChunkSize <= 0 || ef.ChunkSize > DefaultArtifactChunkBytes {
				return zero, fmt.Errorf("%w: detached output file %q has invalid chunk_size %d", ErrInvalidEvidence, wantPath, ef.ChunkSize)
			}
			actualSHA = ef.SHA256
			actualSize = ef.Size
		} else {
			if ef.Detached || ef.Size != 0 || ef.SHA256 != "" || ef.ChunkSize != 0 {
				return zero, fmt.Errorf("%w: inline output file %q must not carry detached metadata", ErrInvalidEvidence, wantPath)
			}
			if ef.Content == nil {
				return zero, fmt.Errorf("%w: output file %q content must not be null", ErrInvalidEvidence, wantPath)
			}
			actualSHA = sha256Hex(ef.Content)
			actualSize = int64(len(ef.Content))
		}
		if !digestEqual(rf.SHA256, actualSHA) || rf.Size != actualSize {
			return zero, fmt.Errorf("%w: receipt entry for %q does not match file metadata", ErrInvalidEvidence, wantPath)
		}

		fileAtt, filePktHash, err := speculum.VerifyAttestation(&ef.Attestation, builder)
		if err != nil {
			return zero, classifyAttestationError(wantPath, err)
		}
		if !digestEqual(rf.PacketHash, filePktHash) {
			return zero, fmt.Errorf("%w: receipt packet hash for %q does not match signed attestation", ErrInvalidEvidence, wantPath)
		}
		if fileAtt.ArtifactName != path.Base(wantPath) ||
			!digestEqual(fileAtt.ArtifactSHA256, actualSHA) ||
			fileAtt.ArtifactSize != actualSize ||
			fileAtt.SourceRevision != sourceRev ||
			!digestEqual(fileAtt.RecipeDigest, fileRecipeDigest(jobDigest, wantPath)) ||
			fileAtt.BuilderLabel != j.Provider {
			return zero, fmt.Errorf("%w: output file %q attestation metadata mismatch", ErrInvalidEvidence, wantPath)
		}

		fileSummaries = append(fileSummaries, verifiedFileSummary{
			Path:       wantPath,
			SHA256:     actualSHA,
			Size:       actualSize,
			PacketHash: filePktHash,
		})
		expectedDeliveryDeps = append(expectedDeliveryDeps, fileClaimID(i))
	}

	if len(expectedDeliveryDeps) == 0 {
		expectedDeliveryDeps = append(expectedDeliveryDeps, jobClaimID)
	}
	slices.Sort(expectedDeliveryDeps)

	expectedClaims := len(j.Outputs) + 2
	if g.Len() != expectedClaims {
		return zero, fmt.Errorf("%w: vestigium claim count mismatch (want %d, got %d)", ErrInvalidEvidence, expectedClaims, g.Len())
	}

	jobClaim, ok := g.Get(jobClaimID)
	if !ok || !digestEqual(jobClaim.EvidenceSHA256, jobDigest) || jobClaim.Author != builder.ID() || len(jobClaim.Dependencies) != 0 {
		return zero, fmt.Errorf("%w: vestigium job claim invalid or mismatched", ErrInvalidEvidence)
	}

	for i, wantPath := range j.Outputs {
		cid := fileClaimID(i)
		fc, ok := g.Get(cid)
		if !ok {
			return zero, fmt.Errorf("%w: vestigium missing output claim for %q", ErrInvalidEvidence, wantPath)
		}
		if !digestEqual(fc.EvidenceSHA256, r.Files[i].SHA256) || fc.Author != builder.ID() || fc.Statement != wantPath {
			return zero, fmt.Errorf("%w: vestigium output claim mismatch for %q", ErrInvalidEvidence, wantPath)
		}
		if !slices.Equal(fc.Dependencies, []string{jobClaimID}) {
			return zero, fmt.Errorf("%w: vestigium output claim %q has unexpected dependencies", ErrInvalidEvidence, wantPath)
		}
		snap, ok := fc.DependencySnapshots[jobClaimID]
		if !ok || !digestEqual(snap.EvidenceSHA256, jobDigest) {
			return zero, fmt.Errorf("%w: vestigium output claim %q has mismatched job snapshot", ErrInvalidEvidence, wantPath)
		}
	}

	wantManifestDigest, err := computeOutputsManifestDigest(r.Files)
	if err != nil {
		return zero, fmt.Errorf("%w: hash output manifest: %v", ErrInvalidEvidence, err)
	}
	dc, ok := g.Get(deliveryClaimID)
	if !ok || !digestEqual(dc.EvidenceSHA256, wantManifestDigest) || dc.Author != builder.ID() || !slices.Equal(dc.Dependencies, expectedDeliveryDeps) {
		return zero, fmt.Errorf("%w: vestigium delivery claim invalid or mismatched", ErrInvalidEvidence)
	}

	prov, err := g.Provenance(deliveryClaimID, attestedAt)
	if err != nil {
		return zero, fmt.Errorf("%w: evaluate vestigium provenance: %v", ErrInvalidEvidence, err)
	}
	if prov.Stale || prov.Expired {
		return zero, fmt.Errorf("%w: vestigium provenance is stale or expired at attestation time", ErrInvalidEvidence)
	}
	if len(prov.Ancestors) != len(j.Outputs)+1 {
		return zero, fmt.Errorf("%w: unexpected vestigium ancestor count %d", ErrInvalidEvidence, len(prov.Ancestors))
	}

	return verifiedEvidenceEnvelope{
		ev:            ev,
		jobDigest:     jobDigest,
		receiptSHA:    receiptSHA,
		receiptPkt:    receiptPktHash,
		depsSHA:       depsSHA,
		claims:        g.Len(),
		edges:         len(prov.Edges),
		stale:         prov.Stale,
		fileSummaries: fileSummaries,
	}, nil
}

func buildLegatusReport(j Job, builder nex.Public, v verifiedEvidenceEnvelope, wireBytes int, summary string) ([]byte, error) {
	rep := legatusReport{
		Schema: speculum.AgentReportSchema,
		// Legatus groups reports by project. Keep each provider visible in a fleet render.
		Project: legatusProject + "-" + j.Provider,
		Status:  speculum.StatusOK,
		Summary: summary,
		Result: evidenceReportResult{
			Schema:             v.ev.Schema,
			JobDigest:          v.jobDigest,
			TaskID:             j.TaskID,
			Generation:         j.Generation,
			RequestID:          j.Request.RequestID,
			Provider:           j.Provider,
			Profile:            j.Profile,
			Isolation:          j.Isolation,
			ProfileDigest:      j.ProfileDigest,
			BuilderID:          builder.ID(),
			BuilderEd25519Hash: speculum.Ed25519Fingerprint(builder.Signing),
			ReceiptSHA256:      v.receiptSHA,
			ReceiptPacketHash:  v.receiptPkt,
			DependenciesSHA256: v.depsSHA,
			ProvenanceClaims:   v.claims,
			ProvenanceEdges:    v.edges,
			ProvenanceStale:    v.stale,
			WireBytes:          wireBytes,
			Files:              v.fileSummaries,
		},
	}
	out, err := json.Marshal(rep)
	if err != nil {
		return nil, fmt.Errorf("compute: marshal legatus report: %w", err)
	}
	return out, nil
}

// openWorkspaceDirFD opens workspace by walking every path component from a
// trusted root directory descriptor ("/" for absolute paths, "." for relative
// paths) using openat(2) with O_DIRECTORY|O_NOFOLLOW|O_NONBLOCK|O_CLOEXEC at
// every step. This prevents symlink traversal or replacement at any ancestor
// directory as well as at the workspace leaf itself.
func openWorkspaceDirFD(workspace string) (int, error) {
	if strings.TrimSpace(workspace) == "" {
		return -1, fmt.Errorf("%w: workspace directory is required", ErrUnsafeOutputPath)
	}
	if !utf8.ValidString(workspace) {
		return -1, fmt.Errorf("%w: workspace contains invalid UTF-8", ErrUnsafeOutputPath)
	}
	for _, r := range workspace {
		if r == 0 || unicode.IsControl(r) {
			return -1, fmt.Errorf("%w: workspace contains control characters", ErrUnsafeOutputPath)
		}
	}
	if strings.ContainsRune(workspace, '\\') {
		return -1, fmt.Errorf("%w: workspace %q must use forward slashes", ErrUnsafeOutputPath, workspace)
	}
	// Reject explicit ".." segments before cleaning so lexical Clean cannot mask
	// parent traversal through a symlink ancestor.
	for _, seg := range strings.Split(workspace, "/") {
		if seg == ".." {
			return -1, fmt.Errorf("%w: workspace %q must not contain '..' segments", ErrUnsafeOutputPath, workspace)
		}
	}

	// Strip trailing slashes and "/." so O_NOFOLLOW applies to the workspace
	// entry itself rather than an implicit "." after a trailing slash.
	cleanWS := filepath.Clean(workspace)
	if cleanWS == "/" {
		return -1, fmt.Errorf("%w: workspace must not be filesystem root '/'", ErrUnsafeOutputPath)
	}

	// On macOS, /var -> /private/var and /tmp -> /private/tmp are SIP-sealed
	// read-only system volume symlinks returned by os.TempDir() / t.TempDir().
	// Translate only those two OS-sealed root aliases before walking every
	// component from "/" with O_DIRECTORY|O_NOFOLLOW so user-controlled
	// ancestors are never followed while t.TempDir() workspaces remain usable.
	if runtime.GOOS == "darwin" {
		if cleanWS == "/var" || strings.HasPrefix(cleanWS, "/var/") ||
			cleanWS == "/tmp" || strings.HasPrefix(cleanWS, "/tmp/") {
			cleanWS = "/private" + cleanWS
		}
	}

	const dirFlags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_NONBLOCK | unix.O_CLOEXEC

	var curFD int
	var parts []string
	if strings.HasPrefix(cleanWS, "/") {
		fd, err := unix.Open("/", dirFlags, 0)
		if err != nil {
			return -1, fmt.Errorf("%w: open root directory: %v", ErrUnsafeOutputPath, err)
		}
		curFD = fd
		parts = strings.Split(cleanWS[1:], "/")
	} else {
		fd, err := unix.Open(".", dirFlags, 0)
		if err != nil {
			return -1, fmt.Errorf("%w: open current directory: %v", ErrUnsafeOutputPath, err)
		}
		curFD = fd
		if cleanWS != "." {
			parts = strings.Split(cleanWS, "/")
		}
	}

	for _, part := range parts {
		if part == "" || part == "." || part == ".." {
			_ = unix.Close(curFD)
			return -1, fmt.Errorf("%w: invalid workspace component %q in %q", ErrUnsafeOutputPath, part, workspace)
		}
		nextFD, err := unix.Openat(curFD, part, dirFlags, 0)
		_ = unix.Close(curFD)
		if err != nil {
			return -1, fmt.Errorf("%w: open workspace component %q in %q: %v", ErrUnsafeOutputPath, part, workspace, err)
		}
		var st unix.Stat_t
		if err := unix.Fstat(nextFD, &st); err != nil {
			_ = unix.Close(nextFD)
			return -1, fmt.Errorf("%w: fstat workspace component %q in %q: %v", ErrUnsafeOutputPath, part, workspace, err)
		}
		if (st.Mode & unix.S_IFMT) != unix.S_IFDIR {
			_ = unix.Close(nextFD)
			return -1, fmt.Errorf("%w: workspace component %q in %q is not a directory", ErrUnsafeOutputPath, part, workspace)
		}
		curFD = nextFD
	}

	var st unix.Stat_t
	if err := unix.Fstat(curFD, &st); err != nil {
		_ = unix.Close(curFD)
		return -1, fmt.Errorf("%w: fstat workspace %q: %v", ErrUnsafeOutputPath, workspace, err)
	}
	if (st.Mode & unix.S_IFMT) != unix.S_IFDIR {
		_ = unix.Close(curFD)
		return -1, fmt.Errorf("%w: workspace %q is not a directory", ErrUnsafeOutputPath, workspace)
	}
	return curFD, nil
}

// readConfinedRegularFile walks each validated path segment from the already-open
// workspaceFD using openat(2) with O_NOFOLLOW|O_DIRECTORY for every parent
// directory and O_NOFOLLOW|O_NONBLOCK + fstat(2) for the leaf regular file.
// Every step is anchored to the previously opened directory fd, eliminating
// Lstat-to-Open and parent-check-to-lookup TOCTOU windows.
func readConfinedRegularFile(workspaceFD int, rel string, maxBytes int64) ([]byte, error) {
	parts := strings.Split(rel, "/")
	curFD := workspaceFD
	closeCur := false
	defer func() {
		if closeCur {
			_ = unix.Close(curFD)
		}
	}()

	for _, dirPart := range parts[:len(parts)-1] {
		nextFD, err := unix.Openat(curFD, dirPart, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
		if err != nil {
			return nil, fmt.Errorf("%w: open parent %q in %q: %v", ErrUnsafeOutputPath, dirPart, rel, err)
		}
		var dst unix.Stat_t
		if err := unix.Fstat(nextFD, &dst); err != nil {
			_ = unix.Close(nextFD)
			return nil, fmt.Errorf("%w: fstat parent %q in %q: %v", ErrUnsafeOutputPath, dirPart, rel, err)
		}
		if (dst.Mode & unix.S_IFMT) != unix.S_IFDIR {
			_ = unix.Close(nextFD)
			return nil, fmt.Errorf("%w: parent %q in %q is not a directory", ErrUnsafeOutputPath, dirPart, rel)
		}
		if closeCur {
			_ = unix.Close(curFD)
		}
		curFD = nextFD
		closeCur = true
	}

	leaf := parts[len(parts)-1]
	leafFD, err := unix.Openat(curFD, leaf, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("%w: open output %q: %v", ErrUnsafeOutputPath, rel, err)
	}

	var st unix.Stat_t
	if err := unix.Fstat(leafFD, &st); err != nil {
		_ = unix.Close(leafFD)
		return nil, fmt.Errorf("%w: fstat output %q: %v", ErrUnsafeOutputPath, rel, err)
	}
	if (st.Mode & unix.S_IFMT) != unix.S_IFREG {
		_ = unix.Close(leafFD)
		return nil, fmt.Errorf("%w: output %q is not a regular file", ErrUnsafeOutputPath, rel)
	}
	if st.Size < 0 || st.Size > maxBytes {
		_ = unix.Close(leafFD)
		return nil, fmt.Errorf("%w: output %q is %d bytes (remaining budget %d)", ErrEvidenceTooLarge, rel, st.Size, maxBytes)
	}

	f := os.NewFile(uintptr(leafFD), rel)
	defer f.Close()

	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("compute: read output %q: %w", rel, err)
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%w: output %q exceeds %d byte budget", ErrEvidenceTooLarge, rel, maxBytes)
	}
	finfo, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("%w: stat output %q after read: %v", ErrUnsafeOutputPath, rel, err)
	}
	if !finfo.Mode().IsRegular() || int64(len(data)) != st.Size || finfo.Size() != st.Size {
		return nil, fmt.Errorf("%w: output %q changed while reading", ErrUnsafeOutputPath, rel)
	}
	if data == nil {
		data = []byte{}
	}
	return data, nil
}

func validateJobTimestamps(j Job) error {
	if !j.Deadline.IsZero() {
		if y := j.Deadline.UTC().Year(); y < 0 || y > 9999 {
			return fmt.Errorf("%w: job deadline year %d outside RFC3339 range [0, 9999]", ErrInvalidEvidence, y)
		}
	}
	if j.Paid != nil && !j.Paid.Reset.IsZero() {
		if y := j.Paid.Reset.UTC().Year(); y < 0 || y > 9999 {
			return fmt.Errorf("%w: job paid reset year %d outside RFC3339 range [0, 9999]", ErrInvalidEvidence, y)
		}
	}
	return nil
}

func validateJobOutputs(outputs []string) error {
	seen := make(map[string]struct{}, len(outputs))
	for _, rel := range outputs {
		if err := validateOutputPath(rel); err != nil {
			return err
		}
		if _, dup := seen[rel]; dup {
			return fmt.Errorf("%w: duplicate approved output %q", ErrUnsafeOutputPath, rel)
		}
		seen[rel] = struct{}{}
	}
	return nil
}

func validateOutputPath(rel string) error {
	if rel == "" {
		return fmt.Errorf("%w: output path must not be empty", ErrUnsafeOutputPath)
	}
	if !utf8.ValidString(rel) {
		return fmt.Errorf("%w: output path contains invalid UTF-8", ErrUnsafeOutputPath)
	}
	if len(rel) > maxOutputPathBytes {
		return fmt.Errorf("%w: output path exceeds %d bytes", ErrUnsafeOutputPath, maxOutputPathBytes)
	}
	if strings.TrimSpace(rel) != rel {
		return fmt.Errorf("%w: output path %q has leading or trailing whitespace", ErrUnsafeOutputPath, rel)
	}
	if strings.ContainsRune(rel, '\\') {
		return fmt.Errorf("%w: output path %q must use forward slashes", ErrUnsafeOutputPath, rel)
	}
	for _, r := range rel {
		if r == 0 || unicode.IsControl(r) {
			return fmt.Errorf("%w: output path %q contains control characters", ErrUnsafeOutputPath, rel)
		}
	}
	if filepath.IsAbs(rel) || filepath.VolumeName(rel) != "" || strings.HasPrefix(rel, "/") {
		return fmt.Errorf("%w: output path %q must be relative", ErrUnsafeOutputPath, rel)
	}
	if rel == "." || !fs.ValidPath(rel) || path.Clean(rel) != rel {
		return fmt.Errorf("%w: output path %q is not a clean confined relative path", ErrUnsafeOutputPath, rel)
	}
	base := path.Base(rel)
	if base == "" || base == "." || base == ".." || len(base) > speculum.MaxLabelBytes || strings.TrimSpace(base) != base {
		return fmt.Errorf("%w: output path %q has invalid filename", ErrUnsafeOutputPath, rel)
	}
	return nil
}

func computeOutputsManifestDigest(files []ReceiptFile) (string, error) {
	if files == nil {
		files = []ReceiptFile{}
	}
	b, err := json.Marshal(files)
	if err != nil {
		return "", err
	}
	return sha256Hex(b), nil
}

func jobSourceRevision(jobDigest string) string {
	return "j/" + jobDigest[:16]
}

func fileRecipeDigest(jobDigest, rel string) string {
	h := sha256.New()
	h.Write([]byte("nectere-compute/output/v1\x00"))
	h.Write([]byte(jobDigest))
	h.Write([]byte{0})
	h.Write([]byte(rel))
	return hex.EncodeToString(h.Sum(nil))
}

func receiptRecipeDigest(jobDigest, depsSHA string) string {
	h := sha256.New()
	h.Write([]byte("nectere-compute/receipt/v1\x00"))
	h.Write([]byte(jobDigest))
	h.Write([]byte{0})
	h.Write([]byte(depsSHA))
	return hex.EncodeToString(h.Sum(nil))
}

func fileClaimID(index int) string {
	return fmt.Sprintf("f%d", index)
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func digestEqual(got, want string) bool {
	if len(got) != 64 || len(want) != 64 {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1
}

func compactJSON(data []byte) ([]byte, error) {
	var buf bytes.Buffer
	if err := json.Compact(&buf, data); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func classifyAttestationError(label string, err error) error {
	if errors.Is(err, speculum.ErrSignatureInvalid) || errors.Is(err, speculum.ErrInvalidKey) {
		return fmt.Errorf("%w: %s attestation: %v", ErrUntrustedBuilder, label, err)
	}
	return fmt.Errorf("%w: %s attestation: %v", ErrInvalidEvidence, label, err)
}

func decodeStrictJSON(data []byte, dst any) error {
	if !utf8.Valid(data) {
		return errors.New("invalid UTF-8")
	}
	if err := validateStrictJSONTokens(data, maxJSONDepth); err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return errors.New("trailing data after JSON object")
	}
	return nil
}

func validateStrictJSONTokens(data []byte, maxDepth int) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := walkJSONTokens(dec, 0, maxDepth); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return errors.New("trailing JSON token")
	}
	return nil
}

func walkJSONTokens(dec *json.Decoder, depth, maxDepth int) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	if depth+1 > maxDepth {
		return fmt.Errorf("JSON nesting exceeds maximum depth %d", maxDepth)
	}
	switch delim {
	case '{':
		seen := make(map[string]string)
		for dec.More() {
			kTok, err := dec.Token()
			if err != nil {
				return err
			}
			key, ok := kTok.(string)
			if !ok {
				return errors.New("non-string JSON key")
			}
			lower := strings.ToLower(key)
			if prev, exists := seen[lower]; exists {
				return fmt.Errorf("duplicate or case-variant JSON key %q (conflicts with %q)", key, prev)
			}
			seen[lower] = key
			if err := walkJSONTokens(dec, depth+1, maxDepth); err != nil {
				return err
			}
		}
		if _, err := dec.Token(); err != nil {
			return err
		}
	case '[':
		for dec.More() {
			if err := walkJSONTokens(dec, depth+1, maxDepth); err != nil {
				return err
			}
		}
		if _, err := dec.Token(); err != nil {
			return err
		}
	}
	return nil
}
