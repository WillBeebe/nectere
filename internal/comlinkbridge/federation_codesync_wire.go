package comlinkbridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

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
	dir string
	fp  string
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
	if len(wsURIs) == 0 {
		return nil, nil
	}
	seenFP := make(map[string]struct{}, len(wsURIs))
	out := make([]resolvedGitRepo, 0, len(wsURIs))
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
			continue
		}
		if _, dup := seenFP[fp]; dup {
			continue
		}
		seenFP[fp] = struct{}{}
		out = append(out, resolvedGitRepo{dir: dir, fp: fp})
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

type repoProbeCacheEntry struct {
	tips      []string
	fetchedAt time.Time
}

type repoProbeFlightEntry struct {
	done chan struct{}
	tips []string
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
