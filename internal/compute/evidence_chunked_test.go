package compute

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nexum/v3/portus"
)

func deterministicPayload(size int, seed byte) []byte {
	b := make([]byte, size)
	for i := range b {
		b[i] = byte((i*31 + int(seed)*17 + i/251) & 0xff)
	}
	return b
}

type chunkReaderAt struct {
	artifactDir string
	sha256Hex   string
	size        int64
	chunkSize   int
	reads       int
	corruptAt   int64
}

func (r *chunkReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("negative offset")
	}
	if off >= r.size {
		return 0, io.EOF
	}
	total := 0
	for total < len(p) && off+int64(total) < r.size {
		reqLen := min(len(p)-total, r.chunkSize)
		if reqLen <= 0 || reqLen > DefaultArtifactChunkBytes {
			reqLen = DefaultArtifactChunkBytes
		}
		chunk, _, _, err := ReadArtifactChunk(r.artifactDir, r.sha256Hex, off+int64(total), reqLen)
		if err != nil {
			return total, err
		}
		if len(chunk) == 0 {
			break
		}
		n := copy(p[total:], chunk)
		if r.corruptAt >= 0 {
			start := off + int64(total)
			end := start + int64(n)
			if r.corruptAt >= start && r.corruptAt < end {
				p[total+int(r.corruptAt-start)] ^= 0xff
			}
		}
		total += n
		r.reads++
	}
	if off+int64(total) >= r.size && total < len(p) {
		return total, io.EOF
	}
	return total, nil
}

func TestBuildEvidenceManifestAndVerifyDetachedAbove12KiBAnd100KiB(t *testing.T) {
	ws := t.TempDir()
	artifactDir := filepath.Join(t.TempDir(), "artifacts")

	payloadLarge := deterministicPayload(120<<10+777, 1) // >100 KiB
	payloadMed := deterministicPayload(24<<10+123, 2)    // >12 KiB
	payloadEmpty := []byte{}

	writeTestFile(t, ws, "out/model.bin", payloadLarge)
	writeTestFile(t, ws, "out/metrics.bin", payloadMed)
	writeTestFile(t, ws, "out/empty.bin", payloadEmpty)

	id, pub := testBuilderIdentity(t)
	j := testJob("out/model.bin", "out/metrics.bin", "out/empty.bin")

	// Inline BuildEvidence must reject outputs exceeding 12 KiB.
	if _, err := BuildEvidence(j, ws, &id); !errors.Is(err, ErrEvidenceTooLarge) {
		t.Fatalf("BuildEvidence(>12KiB): got %v, want ErrEvidenceTooLarge", err)
	}

	manifest, err := BuildEvidenceManifest(j, ws, &id, artifactDir, 0)
	if err != nil {
		t.Fatalf("BuildEvidenceManifest: %v", err)
	}
	if len(manifest) > MaxEvidenceBytes {
		t.Fatalf("manifest size %d exceeds MaxEvidenceBytes %d", len(manifest), MaxEvidenceBytes)
	}
	t.Logf("detached evidence manifest wire size: %d / %d bytes", len(manifest), MaxEvidenceBytes)

	var ev Evidence
	if err := decodeStrictJSON(manifest, &ev); err != nil {
		t.Fatalf("decodeStrictJSON(manifest): %v", err)
	}
	if ev.Schema != DetachedEvidenceSchema {
		t.Fatalf("ev.Schema = %q, want %q", ev.Schema, DetachedEvidenceSchema)
	}
	if len(ev.Files) != 3 {
		t.Fatalf("len(ev.Files) = %d, want 3", len(ev.Files))
	}

	wantPayloads := [][]byte{payloadLarge, payloadMed, payloadEmpty}
	for i, ef := range ev.Files {
		if !ef.Detached {
			t.Fatalf("file %d Detached = false, want true", i)
		}
		if len(ef.Content) != 0 {
			t.Fatalf("file %d Content len = %d, want 0", i, len(ef.Content))
		}
		if ef.ChunkSize != DefaultArtifactChunkBytes {
			t.Fatalf("file %d ChunkSize = %d, want %d", i, ef.ChunkSize, DefaultArtifactChunkBytes)
		}
		wantSum := sha256.Sum256(wantPayloads[i])
		wantHex := hex.EncodeToString(wantSum[:])
		if ef.SHA256 != wantHex || ef.Size != int64(len(wantPayloads[i])) {
			t.Fatalf("file %d metadata = (%s, %d), want (%s, %d)", i, ef.SHA256, ef.Size, wantHex, len(wantPayloads[i]))
		}
		stagedPath := filepath.Join(artifactDir, ef.SHA256)
		info, err := os.Lstat(stagedPath)
		if err != nil {
			t.Fatalf("lstat staged artifact %s: %v", stagedPath, err)
		}
		if !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
			t.Fatalf("staged artifact %s mode = %v, want regular 0600", stagedPath, info.Mode())
		}
		onDisk, err := os.ReadFile(stagedPath)
		if err != nil || !bytes.Equal(onDisk, wantPayloads[i]) {
			t.Fatalf("staged artifact %s bytes mismatch (err=%v)", stagedPath, err)
		}
	}

	refs, err := ParseDetachedFiles(j, manifest, pub)
	if err != nil {
		t.Fatalf("ParseDetachedFiles: %v", err)
	}
	if len(refs) != 3 {
		t.Fatalf("len(refs) = %d, want 3", len(refs))
	}
	if refs[0].Path != "out/model.bin" || refs[0].Size != int64(len(payloadLarge)) || refs[0].PacketHash == "" {
		t.Fatalf("unexpected ref[0]: %+v", refs[0])
	}
	if refs[2].Path != "out/empty.bin" || refs[2].Size != 0 {
		t.Fatalf("unexpected empty ref[2]: %+v", refs[2])
	}

	reportBytes, err := VerifyDetachedEvidence(j, manifest, pub, artifactDir)
	if err != nil {
		t.Fatalf("VerifyDetachedEvidence: %v", err)
	}
	if err := validateStrictJSONTokens(reportBytes, maxJSONDepth); err != nil {
		t.Fatalf("legatus report invalid strict JSON: %v", err)
	}
	rep := decodeLegatus(t, reportBytes)
	if rep.Result["schema"] != DetachedEvidenceSchema {
		t.Fatalf("report result.schema = %v, want %q", rep.Result["schema"], DetachedEvidenceSchema)
	}
	if files, ok := rep.Result["files"].([]any); !ok || len(files) != 3 {
		t.Fatalf("report result.files = %#v, want 3 entries", rep.Result["files"])
	}
}

func TestBuildEvidenceAutoInlineFallbackAndDetached(t *testing.T) {
	id, pub := testBuilderIdentity(t)

	t.Run("small output uses inline BuildEvidence even when artifactDir is set", func(t *testing.T) {
		ws := t.TempDir()
		artifactDir := t.TempDir()
		writeTestFile(t, ws, "small.txt", []byte("fits inline cleanly\n"))
		j := testJob("small.txt")

		wire, err := BuildEvidenceAuto(j, ws, &id, artifactDir, 0)
		if err != nil {
			t.Fatalf("BuildEvidenceAuto(small): %v", err)
		}
		var ev Evidence
		if err := decodeStrictJSON(wire, &ev); err != nil {
			t.Fatalf("decodeStrictJSON: %v", err)
		}
		if ev.Schema != evidenceSchema {
			t.Fatalf("Schema = %q, want %q", ev.Schema, evidenceSchema)
		}
		entries, err := os.ReadDir(artifactDir)
		if err != nil || len(entries) != 0 {
			t.Fatalf("expected artifactDir to stay empty on inline path, got %v, %v", entries, err)
		}
		if _, err := VerifyEvidence(j, wire, pub); err != nil {
			t.Fatalf("VerifyEvidence: %v", err)
		}
		refs, err := ParseDetachedFiles(j, wire, pub)
		if err != nil {
			t.Fatalf("ParseDetachedFiles(inline): %v", err)
		}
		if len(refs) != 0 {
			t.Fatalf("ParseDetachedFiles(inline) returned %d refs, want 0", len(refs))
		}
		if _, err := VerifyDetachedEvidence(j, wire, pub, artifactDir); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("VerifyDetachedEvidence(inline): got %v, want ErrInvalidEvidence", err)
		}
	})

	t.Run("large output requires artifactDir", func(t *testing.T) {
		ws := t.TempDir()
		writeTestFile(t, ws, "big.bin", deterministicPayload(20<<10, 3))
		j := testJob("big.bin")

		if _, err := BuildEvidenceAuto(j, ws, &id, "", 0); !errors.Is(err, ErrEvidenceTooLarge) {
			t.Fatalf("BuildEvidenceAuto(empty artifactDir): got %v, want ErrEvidenceTooLarge", err)
		}
	})

	t.Run("large output falls back to detached manifest and rejects inline VerifyEvidence", func(t *testing.T) {
		ws := t.TempDir()
		artifactDir := t.TempDir()
		data := deterministicPayload(18<<10, 4)
		// Duplicate content across two distinct output paths tests content-addressed reuse.
		writeTestFile(t, ws, "a/blob.bin", data)
		writeTestFile(t, ws, "b/blob.bin", data)
		j := testJob("a/blob.bin", "b/blob.bin")

		wire, err := BuildEvidenceAuto(j, ws, &id, artifactDir, 0)
		if err != nil {
			t.Fatalf("BuildEvidenceAuto(detached): %v", err)
		}
		if _, err := VerifyEvidence(j, wire, pub); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("VerifyEvidence(detached): got %v, want ErrInvalidEvidence", err)
		}
		if _, err := VerifyDetachedEvidence(j, wire, pub, artifactDir); err != nil {
			t.Fatalf("VerifyDetachedEvidence: %v", err)
		}
		entries, err := os.ReadDir(artifactDir)
		if err != nil || len(entries) != 1 {
			t.Fatalf("expected 1 deduplicated content-addressed file, got %d (err=%v)", len(entries), err)
		}
	})
}

func TestReadArtifactChunkAndResumablePortusAssembly(t *testing.T) {
	ws := t.TempDir()
	artifactDir := t.TempDir()
	data := deterministicPayload(130<<10+321, 7)
	writeTestFile(t, ws, "bundle.tar", data)

	id, pub := testBuilderIdentity(t)
	j := testJob("bundle.tar")
	manifest, err := BuildEvidenceManifest(j, ws, &id, artifactDir, 0)
	if err != nil {
		t.Fatalf("BuildEvidenceManifest: %v", err)
	}
	refs, err := ParseDetachedFiles(j, manifest, pub)
	if err != nil || len(refs) != 1 {
		t.Fatalf("ParseDetachedFiles: %+v, err=%v", refs, err)
	}
	ref := refs[0]

	// Read full artifact chunk-by-chunk with DefaultArtifactChunkBytes (0 defaults to 24 KiB).
	var reassembled []byte
	var offset int64
	chunkCount := 0
	for {
		chunk, eof, totalSize, err := ReadArtifactChunk(artifactDir, ref.SHA256, offset, 0)
		if err != nil {
			t.Fatalf("ReadArtifactChunk(offset=%d): %v", offset, err)
		}
		if totalSize != ref.Size {
			t.Fatalf("totalSize = %d, want %d", totalSize, ref.Size)
		}
		if len(chunk) > DefaultArtifactChunkBytes {
			t.Fatalf("chunk len %d exceeds DefaultArtifactChunkBytes %d", len(chunk), DefaultArtifactChunkBytes)
		}
		reassembled = append(reassembled, chunk...)
		offset += int64(len(chunk))
		chunkCount++
		if eof {
			break
		}
		if len(chunk) == 0 {
			t.Fatal("ReadArtifactChunk returned empty non-EOF chunk")
		}
	}
	if chunkCount < 5 {
		t.Fatalf("expected >=5 chunks for 130 KiB payload, got %d", chunkCount)
	}
	if !bytes.Equal(reassembled, data) {
		t.Fatalf("chunked read bytes mismatch (got %d bytes, want %d)", len(reassembled), len(data))
	}

	// Reading at exact EOF returns empty slice with eof=true.
	tail, eof, totalSize, err := ReadArtifactChunk(artifactDir, ref.SHA256, ref.Size, 1024)
	if err != nil || !eof || len(tail) != 0 || totalSize != ref.Size {
		t.Fatalf("ReadArtifactChunk(at EOF) = (%d, %v, %d, %v), want (0, true, %d, nil)", len(tail), eof, totalSize, err, ref.Size)
	}

	t.Run("chunk validation and confinement rejections", func(t *testing.T) {
		badDigests := []string{
			"",
			"short",
			strings.ToUpper(ref.SHA256),
			"../" + ref.SHA256[3:],
			strings.Repeat("g", 64),
			ref.SHA256 + "0",
		}
		for _, bad := range badDigests {
			if _, _, _, err := ReadArtifactChunk(artifactDir, bad, 0, 1024); !errors.Is(err, ErrUnsafeOutputPath) {
				t.Fatalf("ReadArtifactChunk(%q): got %v, want ErrUnsafeOutputPath", bad, err)
			}
		}
		if _, _, _, err := ReadArtifactChunk(artifactDir, ref.SHA256, -1, 1024); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("negative offset: got %v, want ErrInvalidEvidence", err)
		}
		if _, _, _, err := ReadArtifactChunk(artifactDir, ref.SHA256, ref.Size+1, 1024); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("offset > size: got %v, want ErrInvalidEvidence", err)
		}
		if _, _, _, err := ReadArtifactChunk(artifactDir, ref.SHA256, 0, -1); !errors.Is(err, ErrEvidenceTooLarge) {
			t.Fatalf("negative length: got %v, want ErrEvidenceTooLarge", err)
		}
		if _, _, _, err := ReadArtifactChunk(artifactDir, ref.SHA256, 0, DefaultArtifactChunkBytes+1); !errors.Is(err, ErrEvidenceTooLarge) {
			t.Fatalf("length > DefaultArtifactChunkBytes: got %v, want ErrEvidenceTooLarge", err)
		}

		// Symlinked artifactDir and symlinked artifact file must both be rejected.
		linkDir := filepath.Join(t.TempDir(), "link-artifacts")
		if err := os.Symlink(artifactDir, linkDir); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := ReadArtifactChunk(linkDir, ref.SHA256, 0, 1024); !errors.Is(err, ErrUnsafeOutputPath) {
			t.Fatalf("symlink artifactDir: got %v, want ErrUnsafeOutputPath", err)
		}

		symStore := t.TempDir()
		if err := os.Symlink(filepath.Join(artifactDir, ref.SHA256), filepath.Join(symStore, ref.SHA256)); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := ReadArtifactChunk(symStore, ref.SHA256, 0, 1024); !errors.Is(err, ErrUnsafeOutputPath) {
			t.Fatalf("symlink artifact leaf: got %v, want ErrUnsafeOutputPath", err)
		}
	})

	t.Run("resumable Portus assembly with interruption and corruption rejection", func(t *testing.T) {
		destDir := t.TempDir()
		destPath := filepath.Join(destDir, "bundle.tar")
		src := &chunkReaderAt{
			artifactDir: artifactDir,
			sha256Hex:   ref.SHA256,
			size:        ref.Size,
			chunkSize:   DefaultArtifactChunkBytes,
			corruptAt:   -1,
		}

		const firstBudget = 30 << 10
		res1, err := AssembleArtifactWithPortus(context.Background(), src, destPath, ref.SHA256, ref.Size, portus.Options{MaxBytes: firstBudget})
		if !errors.Is(err, portus.ErrInterrupted) {
			t.Fatalf("first AssembleArtifactWithPortus: got %+v, err=%v, want portus.ErrInterrupted", res1, err)
		}
		if res1.ResumedBytes != 0 || res1.WrittenBytes != firstBudget || res1.SHA256 != "" {
			t.Fatalf("unexpected first result: %+v", res1)
		}
		if _, lerr := os.Lstat(destPath); !errors.Is(lerr, os.ErrNotExist) {
			t.Fatalf("destination must not exist before verification completes, got %v", lerr)
		}

		// Resume remaining bytes with the same destPath and approval.
		res2, err := AssembleArtifactWithPortus(context.Background(), src, destPath, ref.SHA256, ref.Size, portus.Options{})
		if err != nil {
			t.Fatalf("resume AssembleArtifactWithPortus: %v", err)
		}
		if res2.ResumedBytes != firstBudget || res2.WrittenBytes != ref.Size-firstBudget || res2.SHA256 != ref.SHA256 {
			t.Fatalf("unexpected resumed result: %+v", res2)
		}
		gotBytes, err := os.ReadFile(destPath)
		if err != nil || !bytes.Equal(gotBytes, data) {
			t.Fatalf("assembled artifact bytes mismatch (err=%v)", err)
		}
		if src.reads < 6 {
			t.Fatalf("expected multiple bounded chunk reads, got %d", src.reads)
		}

		// Identical re-publication is idempotent; conflicting existing destination must never be overwritten.
		if res3, err := AssembleArtifactWithPortus(context.Background(), src, destPath, ref.SHA256, ref.Size, portus.Options{}); err != nil || !res3.AlreadyPublished {
			t.Fatalf("idempotent existing dest: got %+v err=%v", res3, err)
		}
		conflictDest := filepath.Join(t.TempDir(), "existing.tar")
		if err := os.WriteFile(conflictDest, []byte("keep-existing"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := AssembleArtifactWithPortus(context.Background(), src, conflictDest, ref.SHA256, ref.Size, portus.Options{}); !errors.Is(err, os.ErrExist) {
			t.Fatalf("overwrite conflicting dest: got %v, want os.ErrExist", err)
		}

		// Corrupted chunk byte must fail with portus.ErrIntegrity and never publish dest.
		badDest := filepath.Join(t.TempDir(), "corrupt.tar")
		corruptSrc := &chunkReaderAt{
			artifactDir: artifactDir,
			sha256Hex:   ref.SHA256,
			size:        ref.Size,
			chunkSize:   DefaultArtifactChunkBytes,
			corruptAt:   ref.Size / 2,
		}
		if _, err := AssembleArtifactWithPortus(context.Background(), corruptSrc, badDest, ref.SHA256, ref.Size, portus.Options{}); !errors.Is(err, portus.ErrIntegrity) {
			t.Fatalf("corrupted chunk assembly: got %v, want portus.ErrIntegrity", err)
		}
		if _, lerr := os.Lstat(badDest); !errors.Is(lerr, os.ErrNotExist) {
			t.Fatalf("corrupted artifact should not be published, got %v", lerr)
		}

		// Symlink destination parent directory must be rejected.
		linkDestDir := filepath.Join(t.TempDir(), "link-dest")
		if err := os.Symlink(t.TempDir(), linkDestDir); err != nil {
			t.Fatal(err)
		}
		if _, err := AssembleArtifactWithPortus(context.Background(), src, filepath.Join(linkDestDir, "out.tar"), ref.SHA256, ref.Size, portus.Options{}); !errors.Is(err, ErrUnsafeOutputPath) {
			t.Fatalf("symlink dest dir: got %v, want ErrUnsafeOutputPath", err)
		}
	})
}

func TestDetachedEvidenceSecurityAndLimits(t *testing.T) {
	id, pub := testBuilderIdentity(t)
	_, otherPub := testBuilderIdentity(t)

	t.Run("maxArtifactBytes enforcement", func(t *testing.T) {
		ws := t.TempDir()
		artifactDir := t.TempDir()
		writeTestFile(t, ws, "a.bin", deterministicPayload(20<<10, 1))
		writeTestFile(t, ws, "b.bin", deterministicPayload(20<<10, 2))

		if _, err := BuildEvidenceManifest(testJob("a.bin"), ws, &id, artifactDir, 10<<10); !errors.Is(err, ErrEvidenceTooLarge) {
			t.Fatalf("single file > maxArtifactBytes: got %v, want ErrEvidenceTooLarge", err)
		}
		if _, err := BuildEvidenceManifest(testJob("a.bin", "b.bin"), ws, &id, artifactDir, 30<<10); !errors.Is(err, ErrEvidenceTooLarge) {
			t.Fatalf("combined files > maxArtifactBytes: got %v, want ErrEvidenceTooLarge", err)
		}
		if _, err := BuildEvidenceManifest(testJob("a.bin"), ws, &id, artifactDir, -1); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("negative maxArtifactBytes: got %v, want ErrInvalidEvidence", err)
		}
		if _, err := BuildEvidenceAuto(testJob("a.bin"), ws, &id, artifactDir, -1); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("BuildEvidenceAuto negative maxArtifactBytes: got %v, want ErrInvalidEvidence", err)
		}
	})

	t.Run("workspace and artifactDir symlink confinement", func(t *testing.T) {
		ws := t.TempDir()
		outside := t.TempDir()
		writeTestFile(t, outside, "secret.bin", deterministicPayload(16<<10, 9))
		if err := os.Symlink(filepath.Join(outside, "secret.bin"), filepath.Join(ws, "escape.bin")); err != nil {
			t.Fatal(err)
		}
		if _, err := BuildEvidenceManifest(testJob("escape.bin"), ws, &id, t.TempDir(), 0); !errors.Is(err, ErrUnsafeOutputPath) {
			t.Fatalf("workspace symlink: got %v, want ErrUnsafeOutputPath", err)
		}

		realWS := t.TempDir()
		writeTestFile(t, realWS, "ok.bin", deterministicPayload(16<<10, 10))
		linkArtifactDir := filepath.Join(t.TempDir(), "art-link")
		if err := os.Symlink(t.TempDir(), linkArtifactDir); err != nil {
			t.Fatal(err)
		}
		if _, err := BuildEvidenceManifest(testJob("ok.bin"), realWS, &id, linkArtifactDir, 0); !errors.Is(err, ErrUnsafeOutputPath) {
			t.Fatalf("symlink artifactDir: got %v, want ErrUnsafeOutputPath", err)
		}
		if _, err := BuildEvidenceManifest(testJob("ok.bin"), realWS, &id, filepath.Join(linkArtifactDir, "nested"), 0); !errors.Is(err, ErrUnsafeOutputPath) {
			t.Fatalf("symlink ancestor artifactDir: got %v, want ErrUnsafeOutputPath", err)
		}
	})

	t.Run("on-disk corruption, missing file, wrong key, and tampered manifest rejected", func(t *testing.T) {
		ws := t.TempDir()
		artifactDir := t.TempDir()
		data := deterministicPayload(20<<10, 11)
		writeTestFile(t, ws, "out/data.bin", data)
		j := testJob("out/data.bin")

		manifest, err := BuildEvidenceManifest(j, ws, &id, artifactDir, 0)
		if err != nil {
			t.Fatalf("BuildEvidenceManifest: %v", err)
		}
		refs, err := ParseDetachedFiles(j, manifest, pub)
		if err != nil {
			t.Fatalf("ParseDetachedFiles: %v", err)
		}

		// Wrong trusted builder key rejected.
		if _, err := ParseDetachedFiles(j, manifest, otherPub); !errors.Is(err, ErrUntrustedBuilder) {
			t.Fatalf("wrong builder in ParseDetachedFiles: got %v, want ErrUntrustedBuilder", err)
		}
		if _, err := VerifyDetachedEvidence(j, manifest, otherPub, artifactDir); !errors.Is(err, ErrUntrustedBuilder) {
			t.Fatalf("wrong builder in VerifyDetachedEvidence: got %v, want ErrUntrustedBuilder", err)
		}

		// Mismatched job rejected.
		otherJob := j
		otherJob.TaskID += "-tamper"
		if _, err := ParseDetachedFiles(otherJob, manifest, pub); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("mismatched job in ParseDetachedFiles: got %v, want ErrInvalidEvidence", err)
		}
		if _, err := VerifyDetachedEvidence(otherJob, manifest, pub, artifactDir); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("mismatched job in VerifyDetachedEvidence: got %v, want ErrInvalidEvidence", err)
		}

		// Tampered manifest fields (sha256, chunk_size, injected inline content) rejected.
		var ev Evidence
		if err := json.Unmarshal(manifest, &ev); err != nil {
			t.Fatal(err)
		}
		evBadChunk := ev
		evBadChunk.Files = append([]EvidenceFile(nil), ev.Files...)
		evBadChunk.Files[0].ChunkSize = DefaultArtifactChunkBytes + 1
		badChunkJSON, _ := json.Marshal(evBadChunk)
		if _, err := ParseDetachedFiles(j, badChunkJSON, pub); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("oversize chunk_size: got %v, want ErrInvalidEvidence", err)
		}

		evBadContent := ev
		evBadContent.Files = append([]EvidenceFile(nil), ev.Files...)
		evBadContent.Files[0].Content = []byte("sneaky")
		badContentJSON, _ := json.Marshal(evBadContent)
		if _, err := ParseDetachedFiles(j, badContentJSON, pub); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("injected inline content: got %v, want ErrInvalidEvidence", err)
		}

		evBadHash := ev
		evBadHash.Files = append([]EvidenceFile(nil), ev.Files...)
		evBadHash.Files[0].SHA256 = strings.Repeat("0", 64)
		badHashJSON, _ := json.Marshal(evBadHash)
		if _, err := VerifyDetachedEvidence(j, badHashJSON, pub, artifactDir); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("tampered sha256: got %v, want ErrInvalidEvidence", err)
		}

		// Corrupt on-disk staged artifact rejected.
		stagedPath := filepath.Join(artifactDir, refs[0].SHA256)
		corrupted := bytes.Clone(data)
		corrupted[0] ^= 0xff
		if err := os.WriteFile(stagedPath, corrupted, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := VerifyDetachedEvidence(j, manifest, pub, artifactDir); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("corrupted on-disk artifact: got %v, want ErrInvalidEvidence", err)
		}

		// Symlink replacing staged artifact rejected.
		if err := os.Remove(stagedPath); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join(ws, "out/data.bin"), stagedPath); err != nil {
			t.Fatal(err)
		}
		if _, err := VerifyDetachedEvidence(j, manifest, pub, artifactDir); !errors.Is(err, ErrUnsafeOutputPath) {
			t.Fatalf("symlink staged artifact: got %v, want ErrUnsafeOutputPath", err)
		}

		// Missing staged artifact rejected.
		if err := os.Remove(stagedPath); err != nil {
			t.Fatal(err)
		}
		if _, err := VerifyDetachedEvidence(j, manifest, pub, artifactDir); !errors.Is(err, ErrInvalidEvidence) {
			t.Fatalf("missing staged artifact: got %v, want ErrInvalidEvidence", err)
		}
	})
}

func TestBuildEvidenceManifestConcurrentSameContent(t *testing.T) {
	artifactDir := t.TempDir()
	data := deterministicPayload(25<<10, 42)
	id, pub := testBuilderIdentity(t)

	const workers = 6
	var wg sync.WaitGroup
	errs := make(chan error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ws := t.TempDir()
			writeTestFile(t, ws, "out/result.bin", data)
			j := testJob("out/result.bin")
			j.Request.RequestID = fmt.Sprintf("req-concurrent-%d", idx)
			manifest, err := BuildEvidenceManifest(j, ws, &id, artifactDir, 0)
			if err != nil {
				errs <- fmt.Errorf("worker %d BuildEvidenceManifest: %w", idx, err)
				return
			}
			if _, err := VerifyDetachedEvidence(j, manifest, pub, artifactDir); err != nil {
				errs <- fmt.Errorf("worker %d VerifyDetachedEvidence: %w", idx, err)
				return
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
}
