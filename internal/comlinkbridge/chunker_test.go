package comlinkbridge

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestChunkReassembler_LazyTempDirZeroLeak(t *testing.T) {
	t.Run("new_and_close_creates_zero_dirs", func(t *testing.T) {
		tmp := t.TempDir()
		t.Setenv("TMPDIR", tmp)

		r, err := NewChunkReassembler("", 32<<20, DefaultTransferTTL)
		must(t, err)
		check(t, r.TempDir() == "", "expected empty TempDir before ReceiveScoped, got %q", r.TempDir())

		entries, err := os.ReadDir(tmp)
		must(t, err)
		check(t, len(entries) == 0, "expected 0 dirs on NewChunkReassembler, got %d", len(entries))

		r.Close()
		r.Close() // idempotent

		entries, err = os.ReadDir(tmp)
		must(t, err)
		check(t, len(entries) == 0, "expected 0 dirs after Close, got %d", len(entries))

		// ReceiveScoped after Close must fail closed without creating any temp dir.
		frames, _, err := SplitIntoChunks("xfer-after-close", ChunkKindArtifact, make([]byte, ChunkInRAMThresholdBytes+4096), 32<<20)
		must(t, err)
		_, _, _, recvErr := r.ReceiveScoped("peer-closed", frames[0])
		check(t, errors.Is(recvErr, ErrInvalidChunk), "expected ErrInvalidChunk after Close, got %v", recvErr)
		entries, err = os.ReadDir(tmp)
		must(t, err)
		check(t, len(entries) == 0, "expected 0 dirs after post-Close ReceiveScoped, got %d", len(entries))
	})

	t.Run("nonexistent_base_and_explicit_tempdir_stay_lazy_on_new_close", func(t *testing.T) {
		parent := t.TempDir()
		uncreatedBase := filepath.Join(parent, "data", "chunks-base")
		rBase, err := NewChunkReassemblerWithBase(uncreatedBase, "", 32<<20, DefaultTransferTTL)
		must(t, err)
		rBase.Close()
		_, err = os.Stat(uncreatedBase)
		check(t, os.IsNotExist(err), "expected baseDir %q not created on New+Close, stat err=%v", uncreatedBase, err)

		uncreatedExplicit := filepath.Join(parent, "explicit-chunks")
		rExp, err := NewChunkReassembler(uncreatedExplicit, 32<<20, DefaultTransferTTL)
		must(t, err)
		rExp.Close()
		_, err = os.Stat(uncreatedExplicit)
		check(t, os.IsNotExist(err), "expected explicit tempDir %q not created on New+Close, stat err=%v", uncreatedExplicit, err)
	})

	t.Run("federation_bridge_new_and_close_creates_zero_chunk_dirs", func(t *testing.T) {
		tmp := t.TempDir()
		t.Setenv("TMPDIR", tmp)
		fed := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: syntheticPeerNumber(701)})
		entries, err := os.ReadDir(tmp)
		must(t, err)
		check(t, len(entries) == 0, "expected FederationBridge construction not to create chunk dirs, got %d", len(entries))
		fed.Close()
		entries, err = os.ReadDir(tmp)
		must(t, err)
		check(t, len(entries) == 0, "expected 0 chunk dirs after FederationBridge.Close, got %d", len(entries))
	})

	t.Run("ram_slab_receive_creates_zero_chunk_dirs", func(t *testing.T) {
		base := t.TempDir()
		r, err := NewChunkReassemblerWithBase(base, "", 32<<20, DefaultTransferTTL)
		must(t, err)
		defer r.Close()

		payload := bytes.Repeat([]byte("ram-only-"), 8192)
		frames, wantSHA, err := SplitIntoChunks("xfer-ram-lazy", ChunkKindArtifact, payload, 32<<20)
		must(t, err)

		var out []byte
		var done bool
		for i := range frames {
			_, data, d, rErr := r.ReceiveScoped("peer-ram", frames[i])
			must(t, rErr)
			out, done = data, d
		}
		check(t, done && bytes.Equal(out, payload), "RAM reassembly mismatch")
		sum := sha256.Sum256(out)
		check(t, hex.EncodeToString(sum[:]) == wantSHA, "SHA mismatch")
		check(t, r.TempDir() == "", "expected empty TempDir for <=4MiB RAM transfer, got %q", r.TempDir())

		entries, err := os.ReadDir(base)
		must(t, err)
		check(t, len(entries) == 0, "expected 0 dirs in base for RAM transfer, got %d", len(entries))
	})

	t.Run("disk_receive_creates_dir_under_base_and_close_removes_it", func(t *testing.T) {
		base := t.TempDir()
		r, err := NewChunkReassemblerWithBase(base, "", 32<<20, DefaultTransferTTL)
		must(t, err)

		payload := make([]byte, ChunkInRAMThresholdBytes+8192)
		for i := range payload {
			payload[i] = byte((i*17 + 5) & 0xff)
		}
		frames, wantSHA, err := SplitIntoChunks("xfer-disk-1", ChunkKindGitBundle, payload, 32<<20)
		must(t, err)

		// First chunk triggers lazy chunk temp dir creation inside ReceiveScoped.
		_, _, done, err := r.ReceiveScoped("peer-a", frames[0])
		must(t, err)
		check(t, !done, "unexpected completion on frame 0")

		createdDir := r.TempDir()
		check(t, createdDir != "" && strings.HasPrefix(filepath.Base(createdDir), chunkTempDirPrefix), "unexpected lazy chunk dir %q", createdDir)
		check(t, filepath.Dir(createdDir) == base, "expected lazy chunk dir under %q, got %q", base, createdDir)
		di, err := os.Stat(createdDir)
		must(t, err)
		check(t, di.IsDir() && di.Mode().Perm() == 0o700, "unexpected dir perms %v", di.Mode().Perm())

		midFiles, err := os.ReadDir(createdDir)
		must(t, err)
		check(t, len(midFiles) == 1 && strings.HasPrefix(midFiles[0].Name(), "xfer-"), "expected 1 xfer temp file, got %+v", midFiles)

		var got []byte
		for i := 1; i < len(frames); i++ {
			_, d, ok, rErr := r.ReceiveScoped("peer-a", frames[i])
			must(t, rErr)
			got, done = d, ok
		}
		check(t, done && bytes.Equal(got, payload), "disk reassembly mismatch")
		sum := sha256.Sum256(got)
		check(t, hex.EncodeToString(sum[:]) == wantSHA, "disk SHA mismatch")

		// Start a second partial transfer and verify Close() cleans both the xfer file and owned chunk dir.
		partialFrames, _, err := SplitIntoChunks("xfer-disk-partial", ChunkKindArtifact, payload, 32<<20)
		must(t, err)
		_, _, _, err = r.ReceiveScoped("peer-b", partialFrames[0])
		must(t, err)

		r.Close()
		check(t, r.TempDir() == "", "expected empty TempDir after Close")
		_, statErr := os.Stat(createdDir)
		check(t, os.IsNotExist(statErr), "expected created chunk dir %q removed on Close, stat err=%v", createdDir, statErr)

		baseEntries, err := os.ReadDir(base)
		must(t, err)
		check(t, len(baseEntries) == 0, "expected base dir %q empty after Close, got %d entries", base, len(baseEntries))
	})

	t.Run("explicit_tempDir_created_lazily_and_preserved_on_Close", func(t *testing.T) {
		explicit := filepath.Join(t.TempDir(), "custom-explicit")
		r, err := NewChunkReassembler(explicit, 32<<20, DefaultTransferTTL)
		must(t, err)

		payload := bytes.Repeat([]byte("E"), ChunkInRAMThresholdBytes+4096)
		frames, _, err := SplitIntoChunks("xfer-explicit", ChunkKindArtifact, payload, 32<<20)
		must(t, err)

		_, _, _, err = r.ReceiveScoped("peer-exp", frames[0])
		must(t, err)
		files, err := os.ReadDir(explicit)
		must(t, err)
		check(t, len(files) == 1, "expected 1 xfer file in explicit dir, got %d", len(files))

		r.Close()
		files, err = os.ReadDir(explicit)
		must(t, err)
		check(t, len(files) == 0, "expected 0 xfer files in explicit dir after Close, got %d", len(files))
	})

	t.Run("concurrent_ReceiveScoped_and_Close_under_race", func(t *testing.T) {
		base := t.TempDir()
		r, err := NewChunkReassemblerWithBase(base, "", 32<<20, DefaultTransferTTL)
		must(t, err)
		defer r.Close()

		payload := make([]byte, ChunkInRAMThresholdBytes+4096)
		framesA, wantSHA, err := SplitIntoChunks("same-id", ChunkKindArtifact, payload, 32<<20)
		must(t, err)
		framesB, _, err := SplitIntoChunks("same-id", ChunkKindArtifact, payload, 32<<20)
		must(t, err)

		// Deliver all but final frame across two scopes concurrently to verify scopedTransferKey isolation + lazy dir creation.
		var wg sync.WaitGroup
		errCh := make(chan error, len(framesA)+len(framesB))
		for _, tc := range []struct {
			scope  string
			frames []ChunkFrame
		}{{"scope-a", framesA[:len(framesA)-1]}, {"scope-b", framesB[:len(framesB)-1]}} {
			for i := range tc.frames {
				wg.Go(func() {
					_, _, done, rErr := r.ReceiveScoped(tc.scope, tc.frames[i])
					if rErr != nil {
						errCh <- rErr
						return
					}
					if done {
						errCh <- errors.New("unexpected early completion")
					}
				})
			}
		}
		wg.Wait()
		close(errCh)
		for rErr := range errCh {
			t.Fatal(rErr)
		}

		baseEntries, err := os.ReadDir(base)
		must(t, err)
		check(t, len(baseEntries) == 1, "expected exactly 1 lazy chunk dir, got %d", len(baseEntries))

		_, dataA, doneA, err := r.ReceiveScoped("scope-a", framesA[len(framesA)-1])
		must(t, err)
		_, dataB, doneB, err := r.ReceiveScoped("scope-b", framesB[len(framesB)-1])
		must(t, err)
		check(t, doneA && doneB && bytes.Equal(dataA, payload) && bytes.Equal(dataB, payload), "scoped concurrent completion mismatch")
		sum := sha256.Sum256(dataA)
		check(t, hex.EncodeToString(sum[:]) == wantSHA, "sha mismatch")

		created := r.TempDir()
		r.Close()
		_, err = os.Stat(created)
		check(t, os.IsNotExist(err), "expected chunk dir removed on Close")
	})
}

func TestSweepStaleChunkDirs(t *testing.T) {
	t.Run("missing_base_dir_is_noop", func(t *testing.T) {
		n, err := SweepStaleChunkDirs(filepath.Join(t.TempDir(), "does-not-exist"), time.Hour)
		must(t, err)
		check(t, n == 0, "expected 0 removed for missing dir, got %d", n)
	})

	t.Run("sweeps_only_stale_matching_dirs_defaulting_empty_base_to_TMPDIR", func(t *testing.T) {
		tmp := t.TempDir()
		t.Setenv("TMPDIR", tmp)

		now := time.Now()
		staleTime := now.Add(-2 * time.Hour)
		freshTime := now.Add(-5 * time.Minute)

		staleEmpty := filepath.Join(tmp, chunkTempDirPrefix+"stale-empty")
		staleWithFile := filepath.Join(tmp, chunkTempDirPrefix+"stale-with-file")
		freshDir := filepath.Join(tmp, chunkTempDirPrefix+"fresh")
		unrelatedDir := filepath.Join(tmp, "other-temp-dir")
		matchingFile := filepath.Join(tmp, chunkTempDirPrefix+"regular-file")
		symlinkTarget := filepath.Join(tmp, "symlink-target")
		matchingSymlink := filepath.Join(tmp, chunkTempDirPrefix+"symlink")

		for _, d := range []string{staleEmpty, staleWithFile, freshDir, unrelatedDir, symlinkTarget} {
			must(t, os.MkdirAll(d, 0o700))
		}
		must(t, os.WriteFile(filepath.Join(staleWithFile, "xfer-1.bin"), []byte("abandoned"), 0o600))
		must(t, os.WriteFile(filepath.Join(symlinkTarget, "keep.txt"), []byte("keep"), 0o600))
		must(t, os.WriteFile(matchingFile, []byte("file"), 0o600))
		if err := os.Symlink(symlinkTarget, matchingSymlink); err != nil {
			t.Skipf("symlinks unsupported: %v", err)
		}

		// Set stale mtimes AFTER writing children so parent directory mtimes reflect stale age.
		for _, p := range []string{staleEmpty, staleWithFile, unrelatedDir, matchingFile} {
			must(t, os.Chtimes(p, staleTime, staleTime))
		}
		must(t, os.Chtimes(freshDir, freshTime, freshTime))

		removed, err := SweepStaleChunkDirs("", time.Hour)
		must(t, err)
		check(t, removed == 2, "expected 2 stale chunk dirs removed, got %d", removed)

		for _, gone := range []string{staleEmpty, staleWithFile} {
			_, statErr := os.Stat(gone)
			check(t, os.IsNotExist(statErr), "expected stale dir %q removed, stat err=%v", gone, statErr)
		}
		for _, kept := range []string{freshDir, unrelatedDir, matchingFile, symlinkTarget, matchingSymlink} {
			_, statErr := os.Lstat(kept)
			check(t, statErr == nil, "expected non-stale/non-matching entry %q preserved, err=%v", kept, statErr)
		}
		data, err := os.ReadFile(filepath.Join(symlinkTarget, "keep.txt"))
		check(t, err == nil && string(data) == "keep", "symlink target disturbed: %q err=%v", data, err)
	})

	t.Run("non_positive_maxAge_defaults_to_24h", func(t *testing.T) {
		base := t.TempDir()
		twoHour := filepath.Join(base, chunkTempDirPrefix+"2h")
		old25h := filepath.Join(base, chunkTempDirPrefix+"25h")
		must(t, os.MkdirAll(twoHour, 0o700))
		must(t, os.MkdirAll(old25h, 0o700))

		now := time.Now()
		must(t, os.Chtimes(twoHour, now.Add(-2*time.Hour), now.Add(-2*time.Hour)))
		must(t, os.Chtimes(old25h, now.Add(-25*time.Hour), now.Add(-25*time.Hour)))

		removed, err := SweepStaleChunkDirs(base, 0)
		must(t, err)
		check(t, removed == 1, "expected 1 dir >24h removed on maxAge=0, got %d", removed)
		_, err2h := os.Stat(twoHour)
		_, err25h := os.Stat(old25h)
		check(t, err2h == nil && os.IsNotExist(err25h), "2h err=%v, 25h err=%v", err2h, err25h)
	})
}
