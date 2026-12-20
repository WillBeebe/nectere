// Package portusfetch provides bounded, symlink-safe, resumable artifact
// retrieval backed by github.com/WillBeebe/nexum/v3/portus for both compute exchange
// and Comlink swarm federation transfers.
package portusfetch

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/nexum/v3/portus"
	"golang.org/x/sys/unix"
)

const (
	// DefaultChunkBytes is the default per-request fetch size when callers omit chunkSize (0).
	DefaultChunkBytes = 24 << 10
	// MaxChunkBytes is the upper bound on chunkSize enforced by ReaderAt (matching portus's 256 KiB buffer).
	MaxChunkBytes = 256 << 10
)

// FetchFunc retrieves a contiguous artifact byte range starting at offset of at
// most length bytes. Implementations must report the artifact's full totalSize
// on every successful response so ReaderAt can detect size drift fail-closed.
type FetchFunc func(ctx context.Context, offset int64, length int) (data []byte, eof bool, totalSize int64, err error)

// ReaderAt adapts a FetchFunc into a bounded io.ReaderAt that also implements
// Size() int64 so portus.Transfer performs exact-length verification before
// touching disk.
type ReaderAt struct {
	ctx       context.Context
	fetch     FetchFunc
	totalSize int64
	chunkSize int
}

// NewReaderAt validates invariants and constructs a bounded ReaderAt over fetch.
// When chunkSize is 0, DefaultChunkBytes is used. Negative chunkSize values or
// values exceeding MaxChunkBytes are rejected.
func NewReaderAt(ctx context.Context, fetch FetchFunc, totalSize int64, chunkSize int) (*ReaderAt, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if fetch == nil {
		return nil, errors.New("portusfetch: fetch function is required")
	}
	if totalSize < 0 {
		return nil, fmt.Errorf("portusfetch: negative total size %d", totalSize)
	}
	if chunkSize == 0 {
		chunkSize = DefaultChunkBytes
	}
	if chunkSize < 0 || chunkSize > MaxChunkBytes {
		return nil, fmt.Errorf("portusfetch: chunk size %d out of range [1, %d]", chunkSize, MaxChunkBytes)
	}
	return &ReaderAt{
		ctx:       ctx,
		fetch:     fetch,
		totalSize: totalSize,
		chunkSize: chunkSize,
	}, nil
}

// Size returns the expected exact artifact size in bytes for portus.Transfer.
func (r *ReaderAt) Size() int64 {
	if r == nil {
		return 0
	}
	return r.totalSize
}

// ReadAt fills p starting at off by issuing bounded FetchFunc calls. It rejects
// negative offsets, returns io.EOF when off >= totalSize, rejects totalSize
// mismatches, oversized chunks, premature EOFs, and zero-byte responses without
// error (preventing short-read stalls).
func (r *ReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if r == nil || r.fetch == nil {
		return 0, errors.New("portusfetch: reader is not initialized")
	}
	if r.totalSize < 0 {
		return 0, fmt.Errorf("portusfetch: negative total size %d", r.totalSize)
	}
	if r.chunkSize <= 0 || r.chunkSize > MaxChunkBytes {
		return 0, fmt.Errorf("portusfetch: chunk size %d out of range [1, %d]", r.chunkSize, MaxChunkBytes)
	}
	if off < 0 {
		return 0, errors.New("portusfetch: negative read offset")
	}
	if off >= r.totalSize {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	ctx := r.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	filled := 0
	for filled < len(p) && off+int64(filled) < r.totalSize {
		if err := ctx.Err(); err != nil {
			return filled, err
		}
		curOff := off + int64(filled)
		want := int(min(int64(len(p)-filled), int64(r.chunkSize), r.totalSize-curOff))
		data, eof, respTotal, err := r.fetch(ctx, curOff, want)
		if err != nil {
			return filled, err
		}
		if respTotal != r.totalSize {
			return filled, fmt.Errorf("portusfetch: artifact size mismatch: got %d, want %d", respTotal, r.totalSize)
		}
		if len(data) > want {
			return filled, fmt.Errorf("portusfetch: chunk exceeded requested length %d (got %d)", want, len(data))
		}
		if len(data) == 0 {
			if eof {
				return filled, io.ErrUnexpectedEOF
			}
			return filled, fmt.Errorf("portusfetch: empty chunk without EOF at offset %d", curOff)
		}
		copy(p[filled:], data)
		filled += len(data)
		if eof && off+int64(filled) < r.totalSize {
			return filled, io.ErrUnexpectedEOF
		}
	}
	if filled < len(p) {
		return filled, io.EOF
	}
	return filled, nil
}

// Receive downloads, verifies, and atomically publishes an artifact to destPath
// via portus.Transfer. It validates sha256Hex as strict lowercase 64-char hex,
// validates destPath, enforces a private (0700) symlink-free parent directory
// using O_NOFOLLOW, rejects an existing symlink at destPath, and leaves any
// pre-existing regular destination file untouched (returning os.ErrExist).
func Receive(ctx context.Context, fetch FetchFunc, destPath, sha256Hex string, totalSize int64, chunkSize int, opts portus.Options) (portus.Result, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if !IsStrictLowerHex64(sha256Hex) {
		return portus.Result{}, fmt.Errorf("portusfetch: invalid sha256 %q (want 64 lowercase hex)", sha256Hex)
	}
	if err := ValidateDestFilePath(destPath); err != nil {
		return portus.Result{}, err
	}
	reader, err := NewReaderAt(ctx, fetch, totalSize, chunkSize)
	if err != nil {
		return portus.Result{}, err
	}
	realParent, err := EnsurePrivateDirNoSymlink(filepath.Dir(destPath))
	if err != nil {
		return portus.Result{}, err
	}
	base := filepath.Base(destPath)
	parentFD, err := unix.Open(realParent, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return portus.Result{}, fmt.Errorf("portusfetch: open destination parent: %w", err)
	}
	var st unix.Stat_t
	statErr := unix.Fstatat(parentFD, base, &st, unix.AT_SYMLINK_NOFOLLOW)
	_ = unix.Close(parentFD)
	if statErr == nil {
		if st.Mode&unix.S_IFMT == unix.S_IFLNK {
			return portus.Result{}, fmt.Errorf("portusfetch: destination %q must not be a symlink", destPath)
		}
	} else if !errors.Is(statErr, unix.ENOENT) {
		return portus.Result{}, fmt.Errorf("portusfetch: stat destination %q: %w", destPath, statErr)
	}

	finalDest := filepath.Join(realParent, base)
	return portus.Transfer(ctx, reader, finalDest, portus.Approval{
		SHA256: sha256Hex,
		Size:   totalSize,
	}, opts)
}

// IsStrictLowerHex64 reports whether s is exactly 64 lowercase hexadecimal ASCII characters.
func IsStrictLowerHex64(s string) bool {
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

// DigestEqual performs a constant-time equality check on two digest strings.
func DigestEqual(a, b string) bool {
	return len(a) == len(b) && subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

// ValidateDestFilePath checks that destPath is a clean, UTF-8, forward-slash
// file path with no control characters, NUL bytes, '..' segments, or reserved
// '.portus-' filename prefix.
func ValidateDestFilePath(destPath string) error {
	if strings.TrimSpace(destPath) == "" {
		return errors.New("portusfetch: destination path is required")
	}
	if !utf8.ValidString(destPath) {
		return errors.New("portusfetch: destination path contains invalid UTF-8")
	}
	for _, r := range destPath {
		if r == 0 || unicode.IsControl(r) {
			return errors.New("portusfetch: destination path contains control characters")
		}
	}
	if strings.ContainsRune(destPath, '\\') {
		return fmt.Errorf("portusfetch: destination path %q must use forward slashes", destPath)
	}
	if strings.HasSuffix(destPath, "/") {
		return fmt.Errorf("portusfetch: destination path %q must name a file", destPath)
	}
	for _, seg := range strings.Split(destPath, "/") {
		if seg == ".." {
			return fmt.Errorf("portusfetch: destination path %q must not contain '..' segments", destPath)
		}
	}
	clean := filepath.Clean(destPath)
	if clean != destPath || clean == "/" || clean == "." {
		return fmt.Errorf("portusfetch: destination path %q must be clean", destPath)
	}
	base := filepath.Base(clean)
	if base == "" || base == "." || base == ".." || strings.HasPrefix(strings.ToLower(base), ".portus-") {
		return fmt.Errorf("portusfetch: destination filename %q is invalid", base)
	}
	return nil
}

// CanonicalizeDarwinAlias translates only the two SIP-sealed macOS root aliases
// (/var -> /private/var and /tmp -> /private/tmp) returned by os.TempDir() and
// t.TempDir() so user-controlled symlinks remain strictly rejected.
func CanonicalizeDarwinAlias(p string) string {
	return CanonicalizeDarwinAliasForOS(runtime.GOOS, p)
}

// CanonicalizeDarwinAliasForOS applies CanonicalizeDarwinAlias for the specified GOOS.
func CanonicalizeDarwinAliasForOS(goos, p string) string {
	if goos == "darwin" {
		if p == "/var" || strings.HasPrefix(p, "/var/") ||
			p == "/tmp" || strings.HasPrefix(p, "/tmp/") {
			return "/private" + p
		}
	}
	return p
}

// EnsurePrivateDirNoSymlink ensures dir exists as a private (0700) directory
// without traversing any symlinks (aside from SIP-sealed Darwin /tmp and /var
// aliases), creating missing directories with 0700 permissions and tightening
// permissions via O_NOFOLLOW + Fchmod.
func EnsurePrivateDirNoSymlink(dir string) (string, error) {
	if strings.TrimSpace(dir) == "" {
		return "", errors.New("directory path is required")
	}
	if strings.IndexByte(dir, 0) >= 0 {
		return "", errors.New("directory path contains NUL")
	}
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	absDir = CanonicalizeDarwinAlias(filepath.Clean(absDir))
	if absDir == "/" {
		return "", errors.New("directory path cannot be /")
	}
	if st, err := os.Lstat(absDir); err == nil {
		if st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
			return "", fmt.Errorf("path %q must be a non-symlink directory", absDir)
		}
	} else if errors.Is(err, os.ErrNotExist) {
		// Reject any symlinked existing ancestor before creating the leaf.
		probe := absDir
		for {
			parent := filepath.Dir(probe)
			if parent == probe {
				break
			}
			if pst, perr := os.Lstat(parent); perr == nil {
				if pst.Mode()&os.ModeSymlink != 0 || !pst.IsDir() {
					return "", fmt.Errorf("ancestor %q must be a non-symlink directory", parent)
				}
			}
			probe = parent
		}
		if err := os.MkdirAll(absDir, 0o700); err != nil {
			return "", err
		}
	} else {
		return "", err
	}
	fd, err := unix.Open(absDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return "", fmt.Errorf("open directory %q without following symlinks: %w", absDir, err)
	}
	var st unix.Stat_t
	fstatErr := unix.Fstat(fd, &st)
	var chmodErr error
	if fstatErr == nil {
		if st.Mode&unix.S_IFMT != unix.S_IFDIR {
			_ = unix.Close(fd)
			return "", fmt.Errorf("path %q must be a non-symlink directory", absDir)
		}
		chmodErr = unix.Fchmod(fd, 0o700)
	}
	_ = unix.Close(fd)
	if fstatErr != nil {
		return "", fstatErr
	}
	if chmodErr != nil {
		return "", chmodErr
	}
	realDir, err := filepath.EvalSymlinks(absDir)
	if err != nil {
		return "", err
	}
	if realDir != absDir {
		return "", fmt.Errorf("directory %q traverses a symlink", absDir)
	}
	return realDir, nil
}

// EnsureRelSubdirNoSymlink walks and creates relDir beneath rootDir strictly via
// O_DIRECTORY|O_NOFOLLOW descriptors, setting each component to 0700.
func EnsureRelSubdirNoSymlink(rootDir, relDir string) error {
	rootFD, err := unix.Open(rootDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	curFD := rootFD
	defer func() { _ = unix.Close(curFD) }()
	for _, part := range strings.Split(filepath.ToSlash(relDir), "/") {
		if part == "" || part == "." || part == ".." {
			return fmt.Errorf("invalid subdirectory component in %q", relDir)
		}
		var st unix.Stat_t
		err := unix.Fstatat(curFD, part, &st, unix.AT_SYMLINK_NOFOLLOW)
		switch {
		case errors.Is(err, unix.ENOENT):
			if err := unix.Mkdirat(curFD, part, 0o700); err != nil {
				return err
			}
		case err != nil:
			return err
		case st.Mode&unix.S_IFMT != unix.S_IFDIR:
			return fmt.Errorf("output directory component %q is not a directory", part)
		}
		nextFD, err := unix.Openat(curFD, part, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			return err
		}
		_ = unix.Fchmod(nextFD, 0o700)
		_ = unix.Close(curFD)
		curFD = nextFD
	}
	return nil
}

// ReadVerifiedRegularFile opens name inside a private symlink-free directory
// with O_NOFOLLOW|O_NONBLOCK, verifies it is a regular file of exact wantSize
// whose SHA-256 equals wantSHA256, and returns its bytes.
func ReadVerifiedRegularFile(dir, name, wantSHA256 string, wantSize int64) ([]byte, error) {
	if !IsStrictLowerHex64(wantSHA256) || wantSize < 0 {
		return nil, fmt.Errorf("portusfetch: invalid artifact digest/size (%q, %d)", wantSHA256, wantSize)
	}
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, `/\`+"\x00") {
		return nil, fmt.Errorf("portusfetch: invalid artifact filename %q", name)
	}
	realDir, err := EnsurePrivateDirNoSymlink(dir)
	if err != nil {
		return nil, err
	}
	dirFD, err := unix.Open(realDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	fileFD, err := unix.Openat(dirFD, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	_ = unix.Close(dirFD)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fileFD), name)
	defer f.Close()

	var st unix.Stat_t
	if err := unix.Fstat(fileFD, &st); err != nil {
		return nil, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, fmt.Errorf("portusfetch: %q is not a regular file", name)
	}
	if st.Size != wantSize {
		return nil, fmt.Errorf("portusfetch: %q size %d != expected %d", name, st.Size, wantSize)
	}
	buf := make([]byte, wantSize)
	if wantSize > 0 {
		if _, err := io.ReadFull(f, buf); err != nil {
			return nil, fmt.Errorf("portusfetch: read %q: %w", name, err)
		}
	}
	var extra [1]byte
	if n, err := f.Read(extra[:]); n > 0 || (err != nil && !errors.Is(err, io.EOF)) {
		return nil, fmt.Errorf("portusfetch: %q changed during read", name)
	}
	var post unix.Stat_t
	if err := unix.Fstat(fileFD, &post); err != nil || post.Mode&unix.S_IFMT != unix.S_IFREG || post.Size != wantSize {
		return nil, fmt.Errorf("portusfetch: %q changed during read", name)
	}
	sum := sha256.Sum256(buf)
	if got := hex.EncodeToString(sum[:]); !DigestEqual(got, wantSHA256) {
		return nil, fmt.Errorf("%w: %q sha256 mismatch (got %s, want %s)", portus.ErrIntegrity, name, got, wantSHA256)
	}
	return buf, nil
}
