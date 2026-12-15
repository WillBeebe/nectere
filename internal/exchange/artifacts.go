package exchange

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/WillBeebe/nectere/internal/compute"
	"github.com/WillBeebe/portus"
	"golang.org/x/sys/unix"
)

type localCallFunc func(ctx context.Context, dir string, cmd Command) (Response, error)

func (e *endpoint) provideFetchChunk(ctx context.Context, pc PeerConfig, m message) (Response, error) {
	if e.config.ArtifactDir == "" {
		return Response{}, errors.New("detached artifacts are not configured")
	}
	if m.Fence != 0 || m.Job != nil || m.Request != nil || len(m.Proof) != 0 || m.Profile != "" {
		return Response{}, errors.New("unexpected fetch_chunk parameters")
	}
	if m.ID == "" || !isStrictLowerHex64(m.SHA256) {
		return Response{}, errors.New("invalid fetch_chunk request")
	}
	if m.Offset < 0 || m.Length < 0 || m.Length > compute.DefaultArtifactChunkBytes {
		return Response{}, errors.New("invalid fetch_chunk range")
	}
	d, err := e.ledger.Status(ctx, m.ID)
	if err != nil {
		return Response{}, err
	}
	if d.Request.Job.Request.Owner != pc.Pins.Party.PartyID {
		return Response{}, errors.New("request does not belong to caller")
	}
	if d.State != compute.Released || d.Reason != "" || len(d.Result) == 0 {
		return Response{}, errors.New("job has no settled verified artifacts")
	}
	pub, err := e.keys.public()
	if err != nil {
		return Response{}, err
	}
	refs, err := compute.ParseDetachedFiles(d.Request.Job, d.Result, pub.Builder)
	if err != nil {
		return Response{}, err
	}
	authorized := false
	for _, ref := range refs {
		if ref.SHA256 == m.SHA256 {
			authorized = true
			break
		}
	}
	if !authorized {
		return Response{}, errors.New("requested artifact digest is not referenced by job evidence")
	}
	data, eof, totalSize, err := compute.ReadArtifactChunk(e.config.ArtifactDir, m.SHA256, m.Offset, m.Length)
	if err != nil {
		return Response{}, err
	}
	return Response{
		Data:      data,
		EOF:       eof,
		TotalSize: totalSize,
	}, nil
}

func (e *endpoint) requestFetchChunk(ctx context.Context, pc PeerConfig, cmd Command) (Response, error) {
	if cmd.ID == "" || !isStrictLowerHex64(cmd.SHA256) || cmd.Job != nil || cmd.Fence != 0 || cmd.Profile != "" {
		return Response{}, errors.New("invalid fetch_chunk parameters")
	}
	if cmd.Offset < 0 || cmd.Length < 0 || cmd.Length > compute.DefaultArtifactChunkBytes {
		return Response{}, errors.New("invalid fetch_chunk range")
	}
	resp, err := e.rpc(ctx, pc, message{Command: cmd})
	if err != nil {
		return Response{}, err
	}
	if resp.Offer != nil || resp.Decision != nil || resp.Approval != nil || resp.Quote != nil || len(resp.Proof) != 0 ||
		len(resp.Peers) != 0 || len(resp.Balances) != 0 || len(resp.Profiles) != 0 || resp.Receipt != nil || resp.SelectedPeer != "" ||
		resp.TotalSize < 0 || len(resp.Data) > compute.DefaultArtifactChunkBytes || (cmd.Length > 0 && len(resp.Data) > cmd.Length) {
		return Response{}, errors.New("invalid fetch_chunk response")
	}
	return resp, nil
}

// FetchJobArtifacts downloads and cryptographically verifies all detached output
// artifacts referenced by a settled job over the local compute.sock using
// bounded fetch_chunk calls and resumable Portus assembly. Inline-only jobs
// return an empty slice and nil error.
func FetchJobArtifacts(ctx context.Context, c Config, peer, requestID, destDir string) ([]string, error) {
	return fetchJobArtifactsWithCall(ctx, c, peer, requestID, destDir, portus.Options{}, Call)
}

func fetchJobArtifactsWithCall(ctx context.Context, c Config, peer, requestID, destDir string, opts portus.Options, callFn localCallFunc) ([]string, error) {
	if strings.TrimSpace(requestID) == "" {
		return nil, errors.New("request ID is required")
	}
	if strings.TrimSpace(destDir) == "" || strings.IndexByte(destDir, 0) >= 0 {
		return nil, errors.New("destination directory is required")
	}
	pc, err := c.ResolvePeer(peer)
	if err != nil {
		return nil, err
	}
	realDest, err := ensurePrivateDirNoSymlink(destDir)
	if err != nil {
		return nil, err
	}
	cmdPeer := pc.Pins.Party.PartyID
	if strings.TrimSpace(peer) == "" && len(c.AllPeers()) == 1 {
		cmdPeer = ""
	}
	stResp, err := callFn(ctx, c.Dir, Command{Op: "status", Peer: cmdPeer, ID: requestID})
	if err != nil {
		return nil, err
	}
	if stResp.Decision == nil {
		return nil, errors.New("missing job status decision")
	}
	d := *stResp.Decision
	if d.Request.Job.Request.RequestID != requestID || d.Request.Job.Provider != pc.Pins.Party.PartyID {
		return nil, errors.New("wrong provider decision")
	}
	if err := compute.VerifyDecision(d, pc.Pins.Grant); err != nil {
		return nil, err
	}
	if d.State != compute.Released {
		return nil, fmt.Errorf("job %s is %s, not released", requestID, d.State)
	}
	if d.Reason != "" {
		return nil, fmt.Errorf("job %s did not succeed: %s", requestID, d.Reason)
	}
	refs, err := compute.ParseDetachedFiles(d.Request.Job, d.Result, pc.Pins.Builder)
	if err != nil {
		return nil, err
	}
	if len(refs) == 0 {
		return nil, nil
	}

	written := make([]string, 0, len(refs))
	for _, ref := range refs {
		relSlash := filepath.ToSlash(filepath.Clean(filepath.FromSlash(ref.Path)))
		if !filepath.IsLocal(filepath.FromSlash(ref.Path)) || relSlash == "." || strings.ContainsRune(relSlash, 0) {
			return nil, fmt.Errorf("unsafe detached output path %q", ref.Path)
		}
		relDir := filepath.Dir(filepath.FromSlash(relSlash))
		if relDir != "." {
			if err := ensureRelSubdirNoSymlink(realDest, relDir); err != nil {
				return nil, err
			}
		}
		destPath := filepath.Join(realDest, filepath.FromSlash(relSlash))
		chunkSize := ref.ChunkSize
		if chunkSize <= 0 || chunkSize > compute.DefaultArtifactChunkBytes {
			chunkSize = compute.DefaultArtifactChunkBytes
		}
		reader := &chunkReaderAt{
			ctx:       ctx,
			dir:       c.Dir,
			cmdPeer:   cmdPeer,
			requestID: requestID,
			sha256:    ref.SHA256,
			totalSize: ref.Size,
			chunkSize: chunkSize,
			call:      callFn,
		}
		if _, err := compute.AssembleArtifactWithPortus(ctx, reader, destPath, ref.SHA256, ref.Size, opts); err != nil {
			return nil, fmt.Errorf("assemble artifact %q: %w", ref.Path, err)
		}
		written = append(written, destPath)
	}
	return written, nil
}

type chunkReaderAt struct {
	ctx       context.Context
	dir       string
	cmdPeer   string
	requestID string
	sha256    string
	totalSize int64
	chunkSize int
	call      localCallFunc
}

func (r *chunkReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("negative read offset")
	}
	if off >= r.totalSize {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	filled := 0
	for filled < len(p) && off+int64(filled) < r.totalSize {
		if err := r.ctx.Err(); err != nil {
			return filled, err
		}
		curOff := off + int64(filled)
		want := int(min(int64(len(p)-filled), int64(r.chunkSize), r.totalSize-curOff))
		resp, err := r.call(r.ctx, r.dir, Command{
			Op:     "fetch_chunk",
			Peer:   r.cmdPeer,
			ID:     r.requestID,
			SHA256: r.sha256,
			Offset: curOff,
			Length: want,
		})
		if err != nil {
			return filled, err
		}
		if resp.TotalSize != r.totalSize {
			return filled, fmt.Errorf("artifact %s size mismatch: got %d, want %d", r.sha256, resp.TotalSize, r.totalSize)
		}
		if len(resp.Data) > want {
			return filled, fmt.Errorf("artifact %s chunk exceeded requested length %d", r.sha256, want)
		}
		if len(resp.Data) == 0 {
			if resp.EOF {
				return filled, io.ErrUnexpectedEOF
			}
			return filled, fmt.Errorf("artifact %s returned empty chunk at offset %d", r.sha256, curOff)
		}
		copy(p[filled:], resp.Data)
		filled += len(resp.Data)
		if resp.EOF && off+int64(filled) < r.totalSize && filled < len(p) {
			return filled, io.ErrUnexpectedEOF
		}
	}
	if filled < len(p) {
		return filled, io.EOF
	}
	return filled, nil
}

func isStrictLowerHex64(s string) bool {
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

// canonicalizeDarwinAlias translates only the two SIP-sealed macOS root aliases
// (/var -> /private/var and /tmp -> /private/tmp) returned by os.TempDir() and
// t.TempDir() so user-controlled symlinks remain strictly rejected.
func canonicalizeDarwinAlias(p string) string {
	return canonicalizeDarwinAliasForOS(runtime.GOOS, p)
}

func canonicalizeDarwinAliasForOS(goos, p string) string {
	if goos == "darwin" {
		if p == "/var" || strings.HasPrefix(p, "/var/") ||
			p == "/tmp" || strings.HasPrefix(p, "/tmp/") {
			return "/private" + p
		}
	}
	return p
}

func ensurePrivateDirNoSymlink(dir string) (string, error) {
	if strings.IndexByte(dir, 0) >= 0 {
		return "", errors.New("directory path contains NUL")
	}
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	absDir = canonicalizeDarwinAlias(filepath.Clean(absDir))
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
	if err := os.Chmod(absDir, 0o700); err != nil {
		return "", err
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

func ensureRelSubdirNoSymlink(rootDir, relDir string) error {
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
