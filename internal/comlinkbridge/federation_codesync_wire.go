package comlinkbridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/worktree"
	"github.com/WillBeebe/nexum/v3/nex"
)

type completedTransferEntry struct {
	kind       string
	sha256Hex  string
	memberName string
	data       []byte
	receivedAt time.Time
	pinned     int
}

type pendingTransferOp struct {
	peerNumber string
	callID     string
	op         remoteOpMessage
	receivedAt time.Time
}

func resolveLocalGitRepoFromURIs(ctx context.Context, wsURIs []string) (repoDir, repoFP string) {
	for _, raw := range wsURIs {
		localPath := workspaceURIToLocalPath(raw)
		if localPath == "" {
			continue
		}
		st, err := os.Stat(localPath)
		if err != nil || !st.IsDir() {
			continue
		}
		fp, err := ComputeRepoFingerprint(ctx, localPath)
		if err != nil || strings.TrimSpace(fp) == "" {
			continue
		}
		resolvedDir := filepath.Clean(localPath)
		if topOut, topErr := runHardenedGit(ctx, localPath, "rev-parse", "--path-format=absolute", "--show-toplevel", "--"); topErr == nil {
			lines := strings.Split(topOut, "\n")
			if len(lines) > 0 && strings.TrimSpace(lines[0]) != "" {
				resolvedDir = filepath.Clean(strings.TrimSpace(lines[0]))
			}
		}
		return resolvedDir, strings.TrimSpace(fp)
	}
	return "", ""
}

func verifyCompletedCodeSyncTransfer(xfer *completedTransferEntry, expectedSHA256 string) error {
	if xfer == nil {
		return fmt.Errorf("%w: missing completed code_sync transfer", ErrInvalidChunk)
	}
	if xfer.kind != "" && xfer.kind != ChunkKindGitBundle {
		return fmt.Errorf("%w: unexpected code_sync transfer kind %q (want %q)", ErrInvalidChunk, xfer.kind, ChunkKindGitBundle)
	}
	sum := sha256.Sum256(xfer.data)
	actualHex := hex.EncodeToString(sum[:])
	if xfer.sha256Hex != "" && !strings.EqualFold(xfer.sha256Hex, actualHex) {
		return fmt.Errorf("%w: reassembled code_sync bytes sha256=%s != transfer=%s", ErrTransferChecksumMismatch, actualHex, xfer.sha256Hex)
	}
	if expected := strings.TrimSpace(expectedSHA256); expected != "" && !strings.EqualFold(actualHex, expected) {
		return fmt.Errorf("%w: code_sync sha256=%s != expected=%s", ErrTransferChecksumMismatch, actualHex, expected)
	}
	return nil
}

func isValidRemoteWorkOutcome(o nex.WorkOutcome) bool {
	switch o {
	case "", nex.WorkCompleted, nex.WorkAttempted, nex.WorkFailedSafely, nex.WorkSpecDefect:
		return true
	default:
		return false
	}
}

type resolvedGitRepo struct {
	dir                 string
	fp                  string
	scopedPaths         []string
	fromMultiRepoParent bool
	childPrefix         string
}

func sanitizeChildRepoPrefix(raw string) string {
	s := strings.TrimSpace(strings.ReplaceAll(raw, `\`, "/"))
	s = strings.Trim(s, "/")
	if s == "" || s == "." || s == ".." || strings.Contains(s, "/") || strings.ContainsAny(s, "*?[{\x00") {
		return ""
	}
	return s
}

func stripChildRepoScopedPaths(ownedPaths []string, childPrefix string) []string {
	prefix := sanitizeChildRepoPrefix(childPrefix)
	if prefix == "" || len(ownedPaths) == 0 {
		return nil
	}
	var stripped []string
	for _, rawP := range ownedPaths {
		clean, err := sanitizeSyncScopedPattern(rawP)
		if err != nil {
			continue
		}
		if clean == "." {
			stripped = append(stripped, ".")
			continue
		}
		head, rest, hasSlash := strings.Cut(clean, "/")
		if head != prefix {
			continue
		}
		if !hasSlash || rest == "" {
			stripped = append(stripped, ".")
		} else {
			stripped = append(stripped, rest)
		}
	}
	return dedupScopedPaths(stripped)
}

func resolveChildRepoPrefixFromURIs(ctx context.Context, wsURIs []string, wantFP string) (string, bool) {
	wantFP = strings.TrimSpace(wantFP)
	if wantFP == "" || len(wsURIs) == 0 {
		return "", false
	}
	for _, raw := range wsURIs {
		localPath := workspaceURIToLocalPath(raw)
		if localPath == "" {
			continue
		}
		st, statErr := os.Stat(localPath)
		if statErr != nil || !st.IsDir() {
			continue
		}
		if pathHasGitAncestor(localPath) {
			continue
		}
		if dir, fp := resolveLocalGitRepoDir(ctx, localPath); dir != "" && fp != "" {
			continue
		}
		children, cErr := worktree.DiscoverChildGitRepos(localPath)
		if cErr != nil || len(children) == 0 {
			continue
		}
		for _, child := range children {
			if ctx != nil && ctx.Err() != nil {
				return "", false
			}
			if cDir, cFP := resolveLocalGitRepoDir(ctx, filepath.Join(localPath, child)); cDir != "" && cFP == wantFP {
				return child, true
			}
		}
	}
	return "", false
}

func dedupScopedPaths(paths []string) []string {
	if len(paths) == 0 {
		return nil
	}
	cp := slices.Clone(paths)
	slices.Sort(cp)
	cp = slices.Compact(cp)
	if slices.Contains(cp, ".") {
		return []string{"."}
	}
	return cp
}

func pathHasGitAncestor(dir string) bool {
	cur := filepath.Clean(dir)
	for cur != "" {
		if _, err := os.Stat(filepath.Join(cur, ".git")); err == nil {
			return true
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	return false
}

func resolveAllLocalGitReposFromURIs(ctx context.Context, wsURIs []string) ([]resolvedGitRepo, error) {
	return resolveTaskLocalGitReposFromURIs(ctx, wsURIs, nil, nil)
}

func resolveTaskLocalGitReposFromURIs(ctx context.Context, wsURIs, ownedPaths, readPaths []string) ([]resolvedGitRepo, error) {
	if len(wsURIs) == 0 {
		return nil, nil
	}
	seenFP := make(map[string]int, len(wsURIs))
	out := make([]resolvedGitRepo, 0, len(wsURIs))
	addRepo := func(r resolvedGitRepo) {
		if idx, dup := seenFP[r.fp]; dup {
			if out[idx].fromMultiRepoParent && len(r.scopedPaths) > 0 {
				out[idx].scopedPaths = dedupScopedPaths(append(out[idx].scopedPaths, r.scopedPaths...))
			}
			if out[idx].childPrefix == "" && r.childPrefix != "" {
				out[idx].childPrefix = r.childPrefix
			}
			return
		}
		seenFP[r.fp] = len(out)
		out = append(out, r)
	}
	for _, raw := range wsURIs {
		localPath := workspaceURIToLocalPath(raw)
		if localPath == "" {
			continue
		}
		st, statErr := os.Stat(localPath)
		if statErr != nil || !st.IsDir() {
			continue
		}
		hasGit := pathHasGitAncestor(localPath)
		if ctx != nil && ctx.Err() != nil {
			if hasGit {
				return nil, fmt.Errorf("comlinkbridge: cannot resolve git repo %q: %w", localPath, ctx.Err())
			}
			continue
		}
		dir, fp := resolveLocalGitRepoDir(ctx, localPath)
		if dir == "" || fp == "" {
			if hasGit || (ctx != nil && ctx.Err() != nil) {
				if ctx != nil && ctx.Err() != nil {
					return nil, fmt.Errorf("comlinkbridge: cannot resolve git repo %q: %w", localPath, ctx.Err())
				}
				return nil, fmt.Errorf("comlinkbridge: fail-closed resolving git repo %q", localPath)
			}
			if len(ownedPaths) == 0 && len(readPaths) == 0 {
				continue
			}
			children, cErr := worktree.DiscoverChildGitRepos(localPath)
			if cErr != nil || len(children) == 0 {
				continue
			}
			childSet := make(map[string]bool, len(children))
			for _, c := range children {
				childSet[c] = true
			}
			referenced := make(map[string]bool)
			ownedByChild := make(map[string][]string)
			for _, rawP := range ownedPaths {
				clean, sErr := sanitizeSyncScopedPattern(rawP)
				if sErr != nil {
					continue
				}
				head, rest, hasSlash := strings.Cut(clean, "/")
				if !childSet[head] {
					continue
				}
				referenced[head] = true
				if !hasSlash || rest == "" {
					ownedByChild[head] = append(ownedByChild[head], ".")
				} else {
					ownedByChild[head] = append(ownedByChild[head], rest)
				}
			}
			for _, rawP := range readPaths {
				clean, sErr := sanitizeSyncScopedPattern(rawP)
				if sErr != nil {
					continue
				}
				head, _, _ := strings.Cut(clean, "/")
				if childSet[head] {
					referenced[head] = true
				}
			}
			if len(referenced) == 0 {
				continue
			}
			matched := make([]string, 0, len(referenced))
			for c := range referenced {
				matched = append(matched, c)
			}
			slices.Sort(matched)
			for _, child := range matched {
				childDir := filepath.Join(localPath, child)
				if ctx != nil && ctx.Err() != nil {
					return nil, fmt.Errorf("comlinkbridge: cannot resolve child git repo %q: %w", childDir, ctx.Err())
				}
				cDir, cFP := resolveLocalGitRepoDir(ctx, childDir)
				if cDir == "" || cFP == "" {
					if ctx != nil && ctx.Err() != nil {
						return nil, fmt.Errorf("comlinkbridge: cannot resolve child git repo %q: %w", childDir, ctx.Err())
					}
					return nil, fmt.Errorf("comlinkbridge: fail-closed resolving child git repo %q", childDir)
				}
				addRepo(resolvedGitRepo{
					dir:                 cDir,
					fp:                  cFP,
					scopedPaths:         dedupScopedPaths(ownedByChild[child]),
					fromMultiRepoParent: true,
					childPrefix:         child,
				})
			}
			continue
		}
		addRepo(resolvedGitRepo{dir: dir, fp: fp})
	}
	return out, nil
}

func repoHasOwnedPathCandidate(repoDir string, ownedPaths []string) bool {
	for _, raw := range ownedPaths {
		clean, err := sanitizeSyncScopedPattern(raw)
		if err != nil {
			continue
		}
		if clean == "." {
			return true
		}
		if _, statErr := os.Stat(filepath.Join(repoDir, clean)); statErr == nil {
			return true
		}
		parent := filepath.Dir(clean)
		if parent != "." {
			if _, statErr := os.Stat(filepath.Join(repoDir, parent)); statErr == nil {
				return true
			}
		}
	}
	return false
}

const (
	defaultRepoProbeCacheTTL         = 10 * time.Second
	defaultRepoProbeStaleFallbackTTL = 10 * time.Minute
	defaultRepoSyncProbeTimeout      = 15 * time.Second
)

// RepoSyncProbeResult is the outcome of a single repo_sync_probe round-trip.
// RepoMissing is true only when the authenticated peer explicitly reports that
// it lacks the repository, has cold bootstrap enabled, and authorizes this
// sender to transmit a full seed for the requested fingerprint.
type RepoSyncProbeResult struct {
	Tips        []string
	RepoMissing bool
}

type repoProbeWaiter struct {
	peerNum string
	repoFP  string
	ch      chan RepoSyncProbeResult
}

type repoProbeCacheEntry struct {
	tips      []string
	fetchedAt time.Time
}

type repoProbeFlightEntry struct {
	done chan struct{}
	res  RepoSyncProbeResult
	err  error
}

type inboundCodeSyncTransfer struct {
	transferID string
	wantSHA    string
}

func collectInboundCodeSyncTransfers(op remoteOpMessage) []inboundCodeSyncTransfer {
	seen := make(map[string]struct{}, len(op.CodeSyncs)+1)
	var out []inboundCodeSyncTransfer
	addSpec := func(spec CodeSyncSpec, fallbackSHA string) {
		tid := strings.TrimSpace(spec.TransferID)
		if tid == "" {
			return
		}
		if _, dup := seen[tid]; dup {
			return
		}
		seen[tid] = struct{}{}
		wantSHA := fallbackSHA
		if op.CodeSyncSHA256s != nil {
			if s := strings.TrimSpace(op.CodeSyncSHA256s[tid]); s != "" {
				wantSHA = s
			}
		}
		out = append(out, inboundCodeSyncTransfer{transferID: tid, wantSHA: wantSHA})
	}
	if op.CodeSync != nil {
		addSpec(*op.CodeSync, strings.TrimSpace(op.CodeSyncSHA256))
	}
	for _, spec := range op.CodeSyncs {
		addSpec(spec, strings.TrimSpace(op.CodeSyncSHA256))
	}
	return out
}
