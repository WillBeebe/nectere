package portusfetch

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nexum/v3/portus"
)

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func evalTempDir(t *testing.T) string {
	t.Helper()
	real, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks(TempDir): %v", err)
	}
	return real
}

func makePayload(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return b
}

func sliceFetcher(data []byte, record func(off int64, length int)) FetchFunc {
	return func(_ context.Context, offset int64, length int) ([]byte, bool, int64, error) {
		if record != nil {
			record(offset, length)
		}
		total := int64(len(data))
		if offset < 0 || offset > total {
			return nil, false, total, errors.New("offset out of range")
		}
		end := min(offset+int64(length), total)
		chunk := append([]byte(nil), data[offset:end]...)
		return chunk, end == total, total, nil
	}
}

func TestReaderAt_BoundsAndErrors(t *testing.T) {
	ctx := context.Background()
	data := makePayload(t, 100)

	if _, err := NewReaderAt(ctx, nil, 10, 8); err == nil {
		t.Fatal("expected error for nil fetch")
	}
	if _, err := NewReaderAt(ctx, sliceFetcher(data, nil), -1, 8); err == nil {
		t.Fatal("expected error for negative totalSize")
	}
	if _, err := NewReaderAt(ctx, sliceFetcher(data, nil), 100, -1); err == nil {
		t.Fatal("expected error for negative chunkSize")
	}
	if _, err := NewReaderAt(ctx, sliceFetcher(data, nil), 100, MaxChunkBytes+1); err == nil {
		t.Fatal("expected error for chunkSize > MaxChunkBytes")
	}

	var zero ReaderAt
	if _, err := zero.ReadAt(make([]byte, 4), 0); err == nil {
		t.Fatal("expected error on uninitialized ReaderAt")
	}

	var calls []int
	r, err := NewReaderAt(nil, sliceFetcher(data, func(_ int64, length int) {
		calls = append(calls, length)
	}), int64(len(data)), 16)
	if err != nil {
		t.Fatalf("NewReaderAt: %v", err)
	}
	if r.Size() != 100 {
		t.Fatalf("Size() = %d, want 100", r.Size())
	}
	if _, err := r.ReadAt(make([]byte, 4), -1); err == nil {
		t.Fatal("expected error for negative offset")
	}
	if n, err := r.ReadAt(make([]byte, 4), 100); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("ReadAt(at EOF) = (%d, %v), want (0, io.EOF)", n, err)
	}
	if n, err := r.ReadAt(make([]byte, 4), 150); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("ReadAt(past EOF) = (%d, %v), want (0, io.EOF)", n, err)
	}
	if n, err := r.ReadAt(nil, 0); n != 0 || err != nil {
		t.Fatalf("ReadAt(empty) = (%d, %v), want (0, nil)", n, err)
	}

	buf := make([]byte, 40)
	n, err := r.ReadAt(buf, 10)
	if err != nil || n != 40 || !bytes.Equal(buf, data[10:50]) {
		t.Fatalf("ReadAt(mid) = (%d, %v), match=%v", n, err, bytes.Equal(buf, data[10:50]))
	}
	for _, length := range calls {
		if length <= 0 || length > 16 {
			t.Fatalf("observed out-of-bound request length %d", length)
		}
	}

	tail := make([]byte, 20)
	n, err = r.ReadAt(tail, 90)
	if n != 10 || !errors.Is(err, io.EOF) || !bytes.Equal(tail[:10], data[90:100]) {
		t.Fatalf("ReadAt(tail) = (%d, %v)", n, err)
	}

	// Short non-empty reads make progress and finish cleanly.
	shortReader, err := NewReaderAt(ctx, func(_ context.Context, offset int64, length int) ([]byte, bool, int64, error) {
		end := min(offset+min(int64(length), 3), int64(len(data)))
		return append([]byte(nil), data[offset:end]...), end == int64(len(data)), int64(len(data)), nil
	}, int64(len(data)), 16)
	if err != nil {
		t.Fatal(err)
	}
	gotShort := make([]byte, 10)
	if n, err := shortReader.ReadAt(gotShort, 5); err != nil || n != 10 || !bytes.Equal(gotShort, data[5:15]) {
		t.Fatalf("short chunk ReadAt = (%d, %v)", n, err)
	}

	// Zero-byte chunk without EOF must error instead of stalling.
	stallReader, _ := NewReaderAt(ctx, func(context.Context, int64, int) ([]byte, bool, int64, error) {
		return nil, false, 10, nil
	}, 10, 8)
	if _, err := stallReader.ReadAt(make([]byte, 4), 0); err == nil {
		t.Fatal("expected error for empty non-EOF chunk")
	}

	// Zero-byte chunk with EOF returns io.ErrUnexpectedEOF.
	eofZeroReader, _ := NewReaderAt(ctx, func(context.Context, int64, int) ([]byte, bool, int64, error) {
		return nil, true, 10, nil
	}, 10, 8)
	if _, err := eofZeroReader.ReadAt(make([]byte, 4), 0); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("got %v, want io.ErrUnexpectedEOF", err)
	}

	// Premature EOF before totalSize returns io.ErrUnexpectedEOF.
	prematureReader, _ := NewReaderAt(ctx, func(context.Context, int64, int) ([]byte, bool, int64, error) {
		return []byte("ab"), true, 10, nil
	}, 10, 8)
	if _, err := prematureReader.ReadAt(make([]byte, 4), 0); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("premature EOF = %v, want io.ErrUnexpectedEOF", err)
	}

	// Oversized chunk rejected.
	overReader, _ := NewReaderAt(ctx, func(_ context.Context, _ int64, length int) ([]byte, bool, int64, error) {
		return make([]byte, length+1), false, 20, nil
	}, 20, 4)
	if _, err := overReader.ReadAt(make([]byte, 4), 0); err == nil {
		t.Fatal("expected error for oversized chunk")
	}

	// TotalSize drift rejected.
	driftReader, _ := NewReaderAt(ctx, func(context.Context, int64, int) ([]byte, bool, int64, error) {
		return []byte("abcd"), false, 99, nil
	}, 20, 4)
	if _, err := driftReader.ReadAt(make([]byte, 4), 0); err == nil {
		t.Fatal("expected error for totalSize mismatch")
	}

	// Canceled context stops reads.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	cancelReader, _ := NewReaderAt(cctx, sliceFetcher(data, nil), int64(len(data)), 8)
	if _, err := cancelReader.ReadAt(make([]byte, 4), 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ReadAt = %v, want context.Canceled", err)
	}
}

func TestReaderAt_ConcurrentRace(t *testing.T) {
	data := makePayload(t, 4096)
	r, err := NewReaderAt(context.Background(), sliceFetcher(data, nil), int64(len(data)), 64)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			off := int64(id * 256)
			buf := make([]byte, 512)
			n, rErr := r.ReadAt(buf, off)
			if rErr != nil || n != len(buf) || !bytes.Equal(buf, data[off:off+int64(len(buf))]) {
				t.Errorf("goroutine %d ReadAt = (%d, %v)", id, n, rErr)
			}
		}(g)
	}
	wg.Wait()
}

func TestReceive_FullZeroAndResume(t *testing.T) {
	ctx := context.Background()
	root := evalTempDir(t)

	// Full transfer with default chunkSize (0 -> DefaultChunkBytes).
	payload := makePayload(t, 70<<10)
	digest := sha256Hex(payload)
	dest := filepath.Join(root, "sub", "artifact.bin")
	res, err := Receive(ctx, sliceFetcher(payload, nil), dest, digest, int64(len(payload)), 0, portus.Options{})
	if err != nil {
		t.Fatalf("Receive(full): %v", err)
	}
	if res.ResumedBytes != 0 {
		t.Fatalf("ResumedBytes = %d, want 0", res.ResumedBytes)
	}
	got, err := os.ReadFile(dest)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("full readback mismatch: err=%v len=%d", err, len(got))
	}
	dirInfo, err := os.Stat(filepath.Dir(dest))
	if err != nil || dirInfo.Mode().Perm() != 0o700 {
		t.Fatalf("parent mode = %v err=%v, want 0700", dirInfo.Mode().Perm(), err)
	}

	// Zero-byte artifact.
	emptyDest := filepath.Join(root, "empty.bin")
	emptyDigest := sha256Hex(nil)
	if _, err := Receive(ctx, sliceFetcher(nil, nil), emptyDest, emptyDigest, 0, DefaultChunkBytes, portus.Options{}); err != nil {
		t.Fatalf("Receive(empty): %v", err)
	}

	// Resume via portus.Options{MaxBytes} without re-fetching earlier bytes.
	resumeDest := filepath.Join(root, "resume-maxbytes.bin")
	const splitAt = 40 << 10
	if _, err := Receive(ctx, sliceFetcher(payload, nil), resumeDest, digest, int64(len(payload)), 16<<10, portus.Options{MaxBytes: splitAt}); !errors.Is(err, portus.ErrInterrupted) {
		t.Fatalf("first Receive(MaxBytes) = %v, want portus.ErrInterrupted", err)
	}
	var resumedOffsets []int64
	res2, err := Receive(ctx, sliceFetcher(payload, func(off int64, _ int) {
		resumedOffsets = append(resumedOffsets, off)
	}), resumeDest, digest, int64(len(payload)), 16<<10, portus.Options{})
	if err != nil {
		t.Fatalf("second Receive(resume): %v", err)
	}
	if res2.ResumedBytes != splitAt {
		t.Fatalf("ResumedBytes = %d, want %d", res2.ResumedBytes, splitAt)
	}
	for _, off := range resumedOffsets {
		if off < splitAt {
			t.Fatalf("re-fetched earlier byte offset %d (< %d)", off, splitAt)
		}
	}
	got2, err := os.ReadFile(resumeDest)
	if err != nil || !bytes.Equal(got2, payload) {
		t.Fatalf("resumed readback mismatch: err=%v", err)
	}

	// Resume after mid-stream FetchFunc failure in the 2nd 256 KiB portus block.
	big := makePayload(t, 320<<10)
	bigDigest := sha256Hex(big)
	bigDest := filepath.Join(root, "resume-big.bin")
	var failOnce atomic.Bool
	flaky := func(fCtx context.Context, off int64, length int) ([]byte, bool, int64, error) {
		if off >= 256<<10 && failOnce.CompareAndSwap(false, true) {
			return nil, false, int64(len(big)), errors.New("simulated drop")
		}
		return sliceFetcher(big, nil)(fCtx, off, length)
	}
	if _, err := Receive(ctx, flaky, bigDest, bigDigest, int64(len(big)), 24<<10, portus.Options{}); err == nil {
		t.Fatal("expected first big Receive to fail on simulated drop")
	}
	var bigResumeOffsets []int64
	resBig, err := Receive(ctx, sliceFetcher(big, func(off int64, _ int) {
		bigResumeOffsets = append(bigResumeOffsets, off)
	}), bigDest, bigDigest, int64(len(big)), 24<<10, portus.Options{})
	if err != nil {
		t.Fatalf("second big Receive: %v", err)
	}
	if resBig.ResumedBytes != 256<<10 {
		t.Fatalf("ResumedBytes = %d, want %d", resBig.ResumedBytes, 256<<10)
	}
	for _, off := range bigResumeOffsets {
		if off < 256<<10 {
			t.Fatalf("re-fetched offset %d from already-persisted first block", off)
		}
	}
}

func TestReceive_SecurityAndPreexisting(t *testing.T) {
	ctx := context.Background()
	root := evalTempDir(t)
	payload := makePayload(t, 32<<10)
	digest := sha256Hex(payload)

	// Corrupted byte rejected with ErrIntegrity and destination not created.
	corruptDest := filepath.Join(root, "corrupt.bin")
	corruptFetch := func(fCtx context.Context, off int64, length int) ([]byte, bool, int64, error) {
		chunk, eof, total, err := sliceFetcher(payload, nil)(fCtx, off, length)
		if err == nil && off == 0 && len(chunk) > 0 {
			chunk[0] ^= 0xff
		}
		return chunk, eof, total, err
	}
	if _, err := Receive(ctx, corruptFetch, corruptDest, digest, int64(len(payload)), 8<<10, portus.Options{}); !errors.Is(err, portus.ErrIntegrity) {
		t.Fatalf("corrupt Receive = %v, want ErrIntegrity", err)
	}
	if _, err := os.Lstat(corruptDest); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("corrupt dest unexpectedly exists: %v", err)
	}

	// Pre-existing destination untouched and returns os.ErrExist.
	existing := filepath.Join(root, "existing.bin")
	sentinel := []byte("keep-me-intact")
	if err := os.WriteFile(existing, sentinel, 0o600); err != nil {
		t.Fatal(err)
	}
	var fetchCalled atomic.Bool
	if _, err := Receive(ctx, sliceFetcher(payload, func(int64, int) { fetchCalled.Store(true) }), existing, digest, int64(len(payload)), 8<<10, portus.Options{}); !errors.Is(err, os.ErrExist) {
		t.Fatalf("pre-existing Receive = %v, want os.ErrExist", err)
	}
	if fetchCalled.Load() {
		t.Fatal("fetch should not be called when destination already exists")
	}
	if after, err := os.ReadFile(existing); err != nil || !bytes.Equal(after, sentinel) {
		t.Fatalf("pre-existing file altered: %q err=%v", after, err)
	}

	// Invalid digests.
	for _, bad := range []string{"", "abc", strings.ToUpper(digest), strings.Repeat("g", 64)} {
		if _, err := Receive(ctx, sliceFetcher(payload, nil), filepath.Join(root, "bad-sha"), bad, int64(len(payload)), 8<<10, portus.Options{}); err == nil {
			t.Fatalf("accepted invalid sha256 %q", bad)
		}
	}

	// Unsafe destination paths.
	for _, badPath := range []string{
		"",
		filepath.Join(root, ".portus-reserved"),
		root + "/../escape",
		filepath.Join(root, "has\x00nul"),
		root + "/",
	} {
		if _, err := Receive(ctx, sliceFetcher(payload, nil), badPath, digest, int64(len(payload)), 8<<10, portus.Options{}); err == nil {
			t.Fatalf("accepted unsafe destPath %q", badPath)
		}
	}

	// Symlink parent directory rejected.
	realDir := filepath.Join(root, "real")
	if err := os.Mkdir(realDir, 0o700); err != nil {
		t.Fatal(err)
	}
	linkDir := filepath.Join(root, "link")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatal(err)
	}
	if _, err := Receive(ctx, sliceFetcher(payload, nil), filepath.Join(linkDir, "out.bin"), digest, int64(len(payload)), 8<<10, portus.Options{}); err == nil {
		t.Fatal("accepted symlink parent directory")
	}

	// Symlink destination leaf rejected without modifying target.
	target := filepath.Join(realDir, "target.bin")
	if err := os.WriteFile(target, sentinel, 0o600); err != nil {
		t.Fatal(err)
	}
	linkLeaf := filepath.Join(realDir, "leaf-link.bin")
	if err := os.Symlink(target, linkLeaf); err != nil {
		t.Fatal(err)
	}
	if _, err := Receive(ctx, sliceFetcher(payload, nil), linkLeaf, digest, int64(len(payload)), 8<<10, portus.Options{}); err == nil {
		t.Fatal("accepted symlink destination leaf")
	}
	if after, err := os.ReadFile(target); err != nil || !bytes.Equal(after, sentinel) {
		t.Fatalf("symlink target altered: %q err=%v", after, err)
	}

	// EnsureRelSubdirNoSymlink rejects symlink component and creates private subdir.
	if err := EnsureRelSubdirNoSymlink(root, "a/b"); err != nil {
		t.Fatalf("EnsureRelSubdirNoSymlink: %v", err)
	}
	if err := EnsureRelSubdirNoSymlink(root, "link/sub"); err == nil {
		t.Fatal("EnsureRelSubdirNoSymlink accepted symlink component")
	}

	// CanonicalizeDarwinAliasForOS.
	if got := CanonicalizeDarwinAliasForOS("darwin", "/var/folders/x"); got != "/private/var/folders/x" {
		t.Fatalf("darwin /var = %q", got)
	}
	if got := CanonicalizeDarwinAliasForOS("darwin", "/tmp/x"); got != "/private/tmp/x" {
		t.Fatalf("darwin /tmp = %q", got)
	}
	if got := CanonicalizeDarwinAliasForOS("linux", "/tmp/x"); got != "/tmp/x" {
		t.Fatalf("linux /tmp = %q", got)
	}
}
