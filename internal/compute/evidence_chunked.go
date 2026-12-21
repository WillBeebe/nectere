package compute

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/portus"
	"github.com/WillBeebe/speculum"
	"github.com/WillBeebe/vestigium"
	"golang.org/x/sys/unix"
)

// DetachedFileRef describes one verified detached output file from a
// DetachedEvidenceSchema manifest, ready for bounded chunk retrieval and
// resumable Portus assembly.
type DetachedFileRef struct {
	Path       string `json:"path"`
	SHA256     string `json:"sha256"`
	Size       int64  `json:"size"`
	ChunkSize  int    `json:"chunk_size"`
	PacketHash string `json:"packet_hash"`
}

// BuildEvidenceManifest stages approved output files content-addressed under
// artifactDir (<artifactDir>/<sha256>) using Portus, signs each file and a
// build receipt with Speculum, records job-to-output lineage in Vestigium, and
// returns a compact DetachedEvidenceSchema JSON manifest bounded to
// MaxEvidenceBytes (12 KiB) with raw file Content omitted.
//
// If maxArtifactBytes is 0, DefaultMaxArtifactBytes (64 MiB) is used.
func BuildEvidenceManifest(j Job, workspace string, builder *nex.Identity, artifactDir string, maxArtifactBytes int64) ([]byte, error) {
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
	if maxArtifactBytes < 0 {
		return nil, fmt.Errorf("%w: max artifact bytes must not be negative", ErrInvalidEvidence)
	}
	if maxArtifactBytes == 0 {
		maxArtifactBytes = DefaultMaxArtifactBytes
	}

	artifactFD, absArtifactDir, err := openArtifactDirFD(artifactDir, true)
	if err != nil {
		return nil, err
	}
	defer unix.Close(artifactFD)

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

	jobDigest := JobDigest(j)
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
		remaining := maxArtifactBytes - totalRawBytes
		if remaining < 0 {
			return nil, fmt.Errorf("%w: output files exceed %d bytes", ErrEvidenceTooLarge, maxArtifactBytes)
		}

		srcFile, fileSize, fileSHA, err := openAndHashConfinedFile(workspaceFD, rel, remaining)
		if err != nil {
			return nil, err
		}
		totalRawBytes += fileSize
		if totalRawBytes > maxArtifactBytes {
			_ = srcFile.Close()
			return nil, fmt.Errorf("%w: output files exceed %d bytes", ErrEvidenceTooLarge, maxArtifactBytes)
		}

		destPath := filepath.Join(absArtifactDir, fileSHA)
		stageErr := stageContentAddressedArtifact(artifactFD, destPath, srcFile, fileSHA, fileSize)
		_ = srcFile.Close()
		if stageErr != nil {
			return nil, stageErr
		}

		base := path.Base(rel)
		fileAtt, err := speculum.AttestFile(speculum.AttestOptions{
			Identity:       *builder,
			ArtifactPath:   destPath,
			ArtifactName:   base,
			SourceRevision: sourceRev,
			RecipeDigest:   fileRecipeDigest(jobDigest, rel),
			BuilderLabel:   j.Provider,
			Now:            now,
		})
		if err != nil {
			return nil, fmt.Errorf("compute: attest output %q: %w", rel, err)
		}
		if !digestEqual(fileAtt.Payload.ArtifactSHA256, fileSHA) || fileAtt.Payload.ArtifactSize != fileSize {
			return nil, fmt.Errorf("%w: staged artifact %q changed during attestation", ErrInvalidEvidence, rel)
		}
		pktHash, err := fileAtt.Proof.TryPacketHash()
		if err != nil {
			return nil, fmt.Errorf("compute: hash output attestation %q: %w", rel, err)
		}

		evidenceFiles = append(evidenceFiles, EvidenceFile{
			Path:        rel,
			Content:     nil,
			Attestation: fileAtt,
			Detached:    true,
			Size:        fileSize,
			SHA256:      fileSHA,
			ChunkSize:   DefaultArtifactChunkBytes,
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
		DetachedEvidenceSchema,
		evidenceFiles,
		receiptFiles,
		deliveryDeps,
	)
	if err == nil {
		telemetry.RecordUsage("compute_detached_ok", 1)
	}
	return wire, err
}

// BuildEvidenceAuto uses inline BuildEvidence when the encoded evidence fits
// within MaxEvidenceBytes (12 KiB), and falls back to BuildEvidenceManifest
// when inline evidence exceeds MaxEvidenceBytes and artifactDir is non-empty.
func BuildEvidenceAuto(j Job, workspace string, builder *nex.Identity, artifactDir string, maxArtifactBytes int64) ([]byte, error) {
	if maxArtifactBytes < 0 {
		return nil, fmt.Errorf("%w: max artifact bytes must not be negative", ErrInvalidEvidence)
	}
	wire, err := BuildEvidence(j, workspace, builder)
	if err == nil {
		return wire, nil
	}
	if errors.Is(err, ErrEvidenceTooLarge) && strings.TrimSpace(artifactDir) != "" {
		return BuildEvidenceManifest(j, workspace, builder, artifactDir, maxArtifactBytes)
	}
	return nil, err
}

// ReadArtifactChunk reads a bounded slice [offset, offset+length) from the
// content-addressed artifact <artifactDir>/<sha256Hex>. sha256Hex must be 64
// lowercase hex digits, and artifactDir is opened with O_NOFOLLOW confinement.
// When length is 0, DefaultArtifactChunkBytes (24 KiB) is used; length < 0 or
// length > DefaultArtifactChunkBytes is rejected.
func ReadArtifactChunk(artifactDir, sha256Hex string, offset int64, length int) (data []byte, eof bool, totalSize int64, err error) {
	if !isStrictLowerHexSHA256(sha256Hex) {
		return nil, false, 0, fmt.Errorf("%w: invalid artifact sha256 %q", ErrUnsafeOutputPath, sha256Hex)
	}
	if offset < 0 {
		return nil, false, 0, fmt.Errorf("%w: negative chunk offset %d", ErrInvalidEvidence, offset)
	}
	if length == 0 {
		length = DefaultArtifactChunkBytes
	}
	if length < 0 || length > DefaultArtifactChunkBytes {
		return nil, false, 0, fmt.Errorf("%w: chunk length %d exceeds limit %d", ErrEvidenceTooLarge, length, DefaultArtifactChunkBytes)
	}

	artifactFD, _, err := openArtifactDirFD(artifactDir, false)
	if err != nil {
		return nil, false, 0, err
	}
	defer unix.Close(artifactFD)

	fd, err := unix.Openat(artifactFD, sha256Hex, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, false, 0, fmt.Errorf("%w: open artifact %s: %v", ErrUnsafeOutputPath, sha256Hex, err)
	}
	f := os.NewFile(uintptr(fd), sha256Hex)
	defer f.Close()

	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return nil, false, 0, fmt.Errorf("%w: fstat artifact %s: %v", ErrUnsafeOutputPath, sha256Hex, err)
	}
	if (st.Mode&unix.S_IFMT) != unix.S_IFREG || st.Size < 0 {
		return nil, false, 0, fmt.Errorf("%w: artifact %s is not a regular file", ErrUnsafeOutputPath, sha256Hex)
	}

	totalSize = st.Size
	if offset > totalSize {
		return nil, false, totalSize, fmt.Errorf("%w: chunk offset %d exceeds artifact size %d", ErrInvalidEvidence, offset, totalSize)
	}
	if offset == totalSize {
		return []byte{}, true, totalSize, nil
	}

	want := int(min(int64(length), totalSize-offset))
	buf := make([]byte, want)
	readTotal := 0
	for readTotal < want {
		n, rerr := f.ReadAt(buf[readTotal:], offset+int64(readTotal))
		readTotal += n
		if rerr != nil {
			if errors.Is(rerr, io.EOF) && readTotal == want {
				break
			}
			return nil, false, totalSize, fmt.Errorf("compute: read artifact %s chunk: %w", sha256Hex, rerr)
		}
		if n == 0 {
			return nil, false, totalSize, fmt.Errorf("%w: artifact %s returned zero bytes", ErrInvalidEvidence, sha256Hex)
		}
	}

	finfo, err := f.Stat()
	if err != nil {
		return nil, false, totalSize, fmt.Errorf("%w: stat artifact %s after read: %v", ErrUnsafeOutputPath, sha256Hex, err)
	}
	if !finfo.Mode().IsRegular() || finfo.Size() != totalSize {
		return nil, false, totalSize, fmt.Errorf("%w: artifact %s changed while reading", ErrUnsafeOutputPath, sha256Hex)
	}

	eof = offset+int64(readTotal) >= totalSize
	return buf[:readTotal], eof, totalSize, nil
}

// AssembleArtifactWithPortus transfers an approved artifact from src into
// destPath using Portus resumable staging and SHA-256 verification before
// atomic publication. Symlink destination directories and invalid digests are
// rejected.
func AssembleArtifactWithPortus(ctx context.Context, src io.ReaderAt, destPath, sha256Hex string, size int64, opts portus.Options) (portus.Result, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if src == nil {
		return portus.Result{}, fmt.Errorf("%w: artifact reader is nil", ErrInvalidEvidence)
	}
	if !isStrictLowerHexSHA256(sha256Hex) {
		return portus.Result{}, fmt.Errorf("%w: invalid artifact sha256 %q", ErrInvalidEvidence, sha256Hex)
	}
	if size < 0 {
		return portus.Result{}, fmt.Errorf("%w: negative artifact size %d", ErrInvalidEvidence, size)
	}
	if err := validateDestFilePath(destPath); err != nil {
		return portus.Result{}, err
	}
	parentDir := filepath.Dir(destPath)
	parentFD, _, err := openArtifactDirFD(parentDir, false)
	if err != nil {
		return portus.Result{}, err
	}
	_ = unix.Close(parentFD)

	return portus.Transfer(ctx, src, destPath, portus.Approval{
		SHA256: sha256Hex,
		Size:   size,
	}, opts)
}

// ParseDetachedFiles cryptographically verifies rawEvidence against j and the
// trusted builder key, returning the verified detached output descriptors when
// rawEvidence uses DetachedEvidenceSchema. For valid inline evidence
// (evidenceSchema), ParseDetachedFiles returns an empty slice and nil error.
func ParseDetachedFiles(j Job, rawEvidence []byte, builder nex.Public) ([]DetachedFileRef, error) {
	if err := speculum.ValidatePublicKey(builder); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUntrustedBuilder, err)
	}
	if len(rawEvidence) == 0 {
		return nil, fmt.Errorf("%w: evidence payload is empty", ErrInvalidEvidence)
	}
	if len(rawEvidence) > MaxEvidenceBytes {
		return nil, fmt.Errorf("%w: wire size %d bytes exceeds %d bytes", ErrEvidenceTooLarge, len(rawEvidence), MaxEvidenceBytes)
	}

	var ev Evidence
	if err := decodeStrictJSON(rawEvidence, &ev); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidEvidence, err)
	}

	switch ev.Schema {
	case evidenceSchema:
		if _, err := verifyEvidenceEnvelope(j, rawEvidence, builder, evidenceSchema); err != nil {
			return nil, err
		}
		return []DetachedFileRef{}, nil
	case DetachedEvidenceSchema:
		v, err := verifyEvidenceEnvelope(j, rawEvidence, builder, DetachedEvidenceSchema)
		if err != nil {
			return nil, err
		}
		refs := make([]DetachedFileRef, 0, len(v.ev.Files))
		for i, ef := range v.ev.Files {
			refs = append(refs, DetachedFileRef{
				Path:       ef.Path,
				SHA256:     ef.SHA256,
				Size:       ef.Size,
				ChunkSize:  ef.ChunkSize,
				PacketHash: v.fileSummaries[i].PacketHash,
			})
		}
		return refs, nil
	default:
		return nil, fmt.Errorf("%w: unexpected evidence schema %q", ErrInvalidEvidence, ev.Schema)
	}
}

// VerifyDetachedEvidence validates a DetachedEvidenceSchema manifest against j
// and builder (Speculum build receipt, file attestations, and Vestigium lineage),
// verifies every content-addressed file on disk under <artifactDir>/<sha256>
// against its signed SHA-256 digest and byte length, and returns a
// Legatus-compatible agent-report/v1 JSON document on success.
func VerifyDetachedEvidence(j Job, rawEvidence []byte, builder nex.Public, artifactDir string) ([]byte, error) {
	v, err := verifyEvidenceEnvelope(j, rawEvidence, builder, DetachedEvidenceSchema)
	if err != nil {
		return nil, err
	}
	artifactFD, _, err := openArtifactDirFD(artifactDir, false)
	if err != nil {
		return nil, err
	}
	defer unix.Close(artifactFD)

	for _, ef := range v.ev.Files {
		if err := verifyStagedArtifactFD(artifactFD, ef.SHA256, ef.Size); err != nil {
			return nil, err
		}
	}

	report, err := buildLegatusReport(j, builder, v, len(rawEvidence), fmt.Sprintf(
		"Verified detached compute evidence for task %q gen %d (%d output file(s), %d wire bytes) signed by %s.",
		j.TaskID, j.Generation, len(v.fileSummaries), len(rawEvidence), builder.ID()))
	if err == nil {
		telemetry.RecordUsage("speculum_verified", 1)
	}
	return report, err
}

func openArtifactDirFD(artifactDir string, createLeaf bool) (int, string, error) {
	if strings.TrimSpace(artifactDir) == "" {
		return -1, "", fmt.Errorf("%w: artifact directory is required", ErrUnsafeOutputPath)
	}
	if !utf8.ValidString(artifactDir) {
		return -1, "", fmt.Errorf("%w: artifact directory contains invalid UTF-8", ErrUnsafeOutputPath)
	}
	for _, r := range artifactDir {
		if r == 0 || unicode.IsControl(r) {
			return -1, "", fmt.Errorf("%w: artifact directory contains control characters", ErrUnsafeOutputPath)
		}
	}
	if strings.ContainsRune(artifactDir, '\\') {
		return -1, "", fmt.Errorf("%w: artifact directory %q must use forward slashes", ErrUnsafeOutputPath, artifactDir)
	}
	for _, seg := range strings.Split(artifactDir, "/") {
		if seg == ".." {
			return -1, "", fmt.Errorf("%w: artifact directory %q must not contain '..' segments", ErrUnsafeOutputPath, artifactDir)
		}
	}
	cleanDir := filepath.Clean(artifactDir)
	if cleanDir == "/" {
		return -1, "", fmt.Errorf("%w: artifact directory must not be filesystem root '/'", ErrUnsafeOutputPath)
	}

	fd, err := openWorkspaceDirFD(cleanDir)
	if err != nil && createLeaf {
		if _, lerr := os.Lstat(cleanDir); errors.Is(lerr, os.ErrNotExist) {
			parent := filepath.Dir(cleanDir)
			leaf := filepath.Base(cleanDir)
			if leaf != "" && leaf != "." && leaf != ".." {
				parentFD, pErr := openWorkspaceDirFD(parent)
				if pErr == nil {
					mkErr := unix.Mkdirat(parentFD, leaf, 0o700)
					_ = unix.Close(parentFD)
					if mkErr == nil || errors.Is(mkErr, unix.EEXIST) {
						fd, err = openWorkspaceDirFD(cleanDir)
					}
				}
			}
		}
	}
	if err != nil {
		return -1, "", err
	}

	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return -1, "", fmt.Errorf("%w: fstat artifact directory %q: %v", ErrUnsafeOutputPath, artifactDir, err)
	}
	if (st.Mode & unix.S_IFMT) != unix.S_IFDIR {
		_ = unix.Close(fd)
		return -1, "", fmt.Errorf("%w: artifact path %q is not a directory", ErrUnsafeOutputPath, artifactDir)
	}
	if st.Mode&0o002 != 0 && st.Mode&unix.S_ISVTX == 0 {
		_ = unix.Close(fd)
		return -1, "", fmt.Errorf("%w: artifact directory %q is world-writable without sticky bit", ErrUnsafeOutputPath, artifactDir)
	}

	absDir, absErr := filepath.Abs(cleanDir)
	if absErr != nil {
		_ = unix.Close(fd)
		return -1, "", fmt.Errorf("%w: resolve artifact directory %q: %v", ErrUnsafeOutputPath, artifactDir, absErr)
	}
	return fd, absDir, nil
}

func openAndHashConfinedFile(workspaceFD int, rel string, maxBytes int64) (*os.File, int64, string, error) {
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
			return nil, 0, "", fmt.Errorf("%w: open parent %q in %q: %v", ErrUnsafeOutputPath, dirPart, rel, err)
		}
		var dst unix.Stat_t
		if err := unix.Fstat(nextFD, &dst); err != nil {
			_ = unix.Close(nextFD)
			return nil, 0, "", fmt.Errorf("%w: fstat parent %q in %q: %v", ErrUnsafeOutputPath, dirPart, rel, err)
		}
		if (dst.Mode & unix.S_IFMT) != unix.S_IFDIR {
			_ = unix.Close(nextFD)
			return nil, 0, "", fmt.Errorf("%w: parent %q in %q is not a directory", ErrUnsafeOutputPath, dirPart, rel)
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
		return nil, 0, "", fmt.Errorf("%w: open output %q: %v", ErrUnsafeOutputPath, rel, err)
	}

	var st unix.Stat_t
	if err := unix.Fstat(leafFD, &st); err != nil {
		_ = unix.Close(leafFD)
		return nil, 0, "", fmt.Errorf("%w: fstat output %q: %v", ErrUnsafeOutputPath, rel, err)
	}
	if (st.Mode & unix.S_IFMT) != unix.S_IFREG {
		_ = unix.Close(leafFD)
		return nil, 0, "", fmt.Errorf("%w: output %q is not a regular file", ErrUnsafeOutputPath, rel)
	}
	if st.Size < 0 || st.Size > maxBytes {
		_ = unix.Close(leafFD)
		return nil, 0, "", fmt.Errorf("%w: output %q is %d bytes (remaining budget %d)", ErrEvidenceTooLarge, rel, st.Size, maxBytes)
	}

	f := os.NewFile(uintptr(leafFD), rel)
	h := sha256.New()
	buf := make([]byte, 32<<10)
	n, err := io.CopyBuffer(h, io.LimitReader(f, maxBytes+1), buf)
	if err != nil {
		_ = f.Close()
		return nil, 0, "", fmt.Errorf("compute: hash output %q: %w", rel, err)
	}
	if n > maxBytes {
		_ = f.Close()
		return nil, 0, "", fmt.Errorf("%w: output %q exceeds %d byte budget", ErrEvidenceTooLarge, rel, maxBytes)
	}
	finfo, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, 0, "", fmt.Errorf("%w: stat output %q after hash: %v", ErrUnsafeOutputPath, rel, err)
	}
	if !finfo.Mode().IsRegular() || n != st.Size || finfo.Size() != st.Size {
		_ = f.Close()
		return nil, 0, "", fmt.Errorf("%w: output %q changed while hashing", ErrUnsafeOutputPath, rel)
	}
	return f, st.Size, hex.EncodeToString(h.Sum(nil)), nil
}

// Coalesce local publishers before they race to reopen an already unlinked
// Portus partial. Fixed stripes keep memory bounded across job generations.
// Independent processes still rely on Portus locks and digest verification.
var stagingLocks [256]sync.Mutex

func stageContentAddressedArtifact(artifactFD int, destPath string, src *os.File, fileSHA string, fileSize int64) error {
	lock := &stagingLocks[sha256.Sum256([]byte(destPath))[0]]
	lock.Lock()
	defer lock.Unlock()

	const maxBusyRetries = 200
	for attempt := 0; attempt <= maxBusyRetries; attempt++ {
		var st unix.Stat_t
		err := unix.Fstatat(artifactFD, fileSHA, &st, unix.AT_SYMLINK_NOFOLLOW)
		if err == nil {
			return verifyStagedArtifactFD(artifactFD, fileSHA, fileSize)
		}
		if !errors.Is(err, unix.ENOENT) {
			return fmt.Errorf("%w: stat staged artifact %s: %v", ErrUnsafeOutputPath, fileSHA, err)
		}

		_, err = portus.Transfer(context.Background(), src, destPath, portus.Approval{
			SHA256: fileSHA,
			Size:   fileSize,
		}, portus.Options{})
		if err == nil {
			return nil
		}
		if errors.Is(err, os.ErrExist) {
			return verifyStagedArtifactFD(artifactFD, fileSHA, fileSize)
		}
		// Another writer may unlink the partial file between our stat and
		// Portus opening it. Recheck the winner through the pinned directory
		// on the next iteration and still verify its complete size and digest.
		if (errors.Is(err, portus.ErrBusy) || errors.Is(err, os.ErrNotExist)) && attempt < maxBusyRetries {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		if errors.Is(err, portus.ErrIntegrity) {
			return fmt.Errorf("%w: staging artifact %s failed integrity check: %v", ErrInvalidEvidence, fileSHA, err)
		}
		return fmt.Errorf("compute: stage artifact %s via portus: %w", fileSHA, err)
	}
	return fmt.Errorf("compute: stage artifact %s timed out waiting for concurrent transfer", fileSHA)
}

func verifyStagedArtifactFD(artifactFD int, wantSHA string, wantSize int64) error {
	if !isStrictLowerHexSHA256(wantSHA) || wantSize < 0 {
		return fmt.Errorf("%w: invalid artifact reference %q (%d bytes)", ErrInvalidEvidence, wantSHA, wantSize)
	}
	fd, err := unix.Openat(artifactFD, wantSHA, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOTDIR) {
			return fmt.Errorf("%w: open staged artifact %s: %v", ErrUnsafeOutputPath, wantSHA, err)
		}
		return fmt.Errorf("%w: open staged artifact %s: %v", ErrInvalidEvidence, wantSHA, err)
	}
	f := os.NewFile(uintptr(fd), wantSHA)
	defer f.Close()

	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return fmt.Errorf("%w: fstat staged artifact %s: %v", ErrInvalidEvidence, wantSHA, err)
	}
	if (st.Mode & unix.S_IFMT) != unix.S_IFREG {
		return fmt.Errorf("%w: staged artifact %s is not a regular file", ErrUnsafeOutputPath, wantSHA)
	}
	if st.Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("%w: staged artifact %s has unexpected owner uid %d", ErrUnsafeOutputPath, wantSHA, st.Uid)
	}
	if st.Size != wantSize {
		return fmt.Errorf("%w: staged artifact %s size %d != expected %d", ErrInvalidEvidence, wantSHA, st.Size, wantSize)
	}

	h := sha256.New()
	buf := make([]byte, 32<<10)
	n, err := io.CopyBuffer(h, io.LimitReader(f, wantSize+1), buf)
	if err != nil {
		return fmt.Errorf("%w: read staged artifact %s: %v", ErrInvalidEvidence, wantSHA, err)
	}
	if n != wantSize {
		return fmt.Errorf("%w: staged artifact %s read %d bytes, expected %d", ErrInvalidEvidence, wantSHA, n, wantSize)
	}
	finfo, err := f.Stat()
	if err != nil {
		return fmt.Errorf("%w: stat staged artifact %s after read: %v", ErrInvalidEvidence, wantSHA, err)
	}
	if !finfo.Mode().IsRegular() || finfo.Size() != wantSize {
		return fmt.Errorf("%w: staged artifact %s changed during verification", ErrInvalidEvidence, wantSHA)
	}
	gotSHA := hex.EncodeToString(h.Sum(nil))
	if !digestEqual(gotSHA, wantSHA) {
		return fmt.Errorf("%w: staged artifact %s digest mismatch (got %s)", ErrInvalidEvidence, wantSHA, gotSHA)
	}
	return nil
}

func validateDestFilePath(destPath string) error {
	if strings.TrimSpace(destPath) == "" {
		return fmt.Errorf("%w: destination path is required", ErrUnsafeOutputPath)
	}
	if !utf8.ValidString(destPath) {
		return fmt.Errorf("%w: destination path contains invalid UTF-8", ErrUnsafeOutputPath)
	}
	for _, r := range destPath {
		if r == 0 || unicode.IsControl(r) {
			return fmt.Errorf("%w: destination path contains control characters", ErrUnsafeOutputPath)
		}
	}
	if strings.ContainsRune(destPath, '\\') {
		return fmt.Errorf("%w: destination path %q must use forward slashes", ErrUnsafeOutputPath, destPath)
	}
	if strings.HasSuffix(destPath, "/") {
		return fmt.Errorf("%w: destination path %q must name a file", ErrUnsafeOutputPath, destPath)
	}
	for _, seg := range strings.Split(destPath, "/") {
		if seg == ".." {
			return fmt.Errorf("%w: destination path %q must not contain '..' segments", ErrUnsafeOutputPath, destPath)
		}
	}
	clean := filepath.Clean(destPath)
	if clean != destPath || clean == "/" || clean == "." {
		return fmt.Errorf("%w: destination path %q must be clean", ErrUnsafeOutputPath, destPath)
	}
	base := filepath.Base(clean)
	if base == "" || base == "." || base == ".." || strings.HasPrefix(strings.ToLower(base), ".portus-") {
		return fmt.Errorf("%w: destination filename %q is invalid", ErrUnsafeOutputPath, base)
	}
	return nil
}

func isStrictLowerHexSHA256(s string) bool {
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
