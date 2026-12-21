package exchange

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/portusfetch"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/portus"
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
		fetchFn := func(fCtx context.Context, off int64, length int) ([]byte, bool, int64, error) {
			resp, err := callFn(fCtx, c.Dir, Command{
				Op:     "fetch_chunk",
				Peer:   cmdPeer,
				ID:     requestID,
				SHA256: ref.SHA256,
				Offset: off,
				Length: length,
			})
			if err != nil {
				return nil, false, 0, err
			}
			return resp.Data, resp.EOF, resp.TotalSize, nil
		}
		result, err := portusfetch.Receive(ctx, fetchFn, destPath, ref.SHA256, ref.Size, chunkSize, opts)
		if err != nil {
			telemetry.RecordUsage("portus_compute_error", 1)
			return nil, fmt.Errorf("assemble artifact %q: %w", ref.Path, err)
		}
		telemetry.RecordUsage("portus_compute_ok", 1)
		if result.ResumedBytes > 0 {
			telemetry.RecordUsage("portus_resumed_ok", 1)
			telemetry.RecordUsage("portus_resumed_bytes", uint64(result.ResumedBytes))
		}
		written = append(written, destPath)
	}
	telemetry.RecordUsage("speculum_verified", 1)
	return written, nil
}

func isStrictLowerHex64(s string) bool {
	return portusfetch.IsStrictLowerHex64(s)
}

func canonicalizeDarwinAlias(p string) string {
	return portusfetch.CanonicalizeDarwinAlias(p)
}

func canonicalizeDarwinAliasForOS(goos, p string) string {
	return portusfetch.CanonicalizeDarwinAliasForOS(goos, p)
}

func ensurePrivateDirNoSymlink(dir string) (string, error) {
	return portusfetch.EnsurePrivateDirNoSymlink(dir)
}

func ensureRelSubdirNoSymlink(rootDir, relDir string) error {
	return portusfetch.EnsureRelSubdirNoSymlink(rootDir, relDir)
}
