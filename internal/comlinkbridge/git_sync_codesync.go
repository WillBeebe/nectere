package comlinkbridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

// shortSeedSHA abbreviates a validated commit SHA for log lines and prompt notes.
func shortSeedSHA(sha string) string {
	sha = strings.TrimSpace(sha)
	if len(sha) > seedShortSHALen {
		return sha[:seedShortSHALen]
	}
	return sha
}

// resolveTrueBaseSHA resolves the repository's true base commit SHA relative to
// local HEAD (never a remote peer's stale refs/heads/main). When targetCommitSHA
// is empty or equals HEAD, it returns HEAD; otherwise it returns
// merge-base(HEAD, targetCommitSHA), falling back to "" if unavailable.
func resolveTrueBaseSHA(ctx context.Context, repoDir, targetCommitSHA string) string {
	if strings.TrimSpace(repoDir) == "" {
		return ""
	}
	headSHA, err := resolveCommitSHA(ctx, repoDir, "HEAD")
	if err != nil || headSHA == "" {
		return ""
	}
	target := strings.TrimSpace(targetCommitSHA)
	if target == "" || target == headSHA {
		return headSHA
	}
	if ValidateGitSHA(target) != nil {
		return ""
	}
	out, err := runHardenedGit(ctx, repoDir, "merge-base", "--", headSHA, target)
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(out, "\n") {
		cand := strings.TrimSpace(line)
		if ValidateGitSHA(cand) == nil {
			return cand
		}
	}
	return ""
}

// ValidateCodeSyncSeed verifies the optional gen+1 seed provenance carried on a forward
// CodeSyncSpec. SeedRef and SeedGeneration must be set together, SeedGeneration must be a
// strictly prior generation (1 <= SeedGeneration < generation), and SeedRef must be exactly
// refs/nectere/<swarmID>/<taskName>/g<SeedGeneration>/out. Because the validated ref is
// rebuilt from regex-constrained components, it is safe to render into a worker prompt.
// Unseeded specs (both fields empty/zero) are always valid.
func ValidateCodeSyncSeed(spec CodeSyncSpec, swarmID, taskName string, generation int) error {
	seedRef := strings.TrimSpace(spec.SeedRef)
	if seedRef == "" && spec.SeedGeneration == 0 {
		return nil
	}
	if seedRef == "" || spec.SeedGeneration < 1 {
		return fmt.Errorf("%w: code_sync seed requires both seed_ref and seed_generation (ref=%q gen=%d)", ErrInvalidGitSpec, spec.SeedRef, spec.SeedGeneration)
	}
	if spec.SeedGeneration >= generation {
		return fmt.Errorf("%w: code_sync seed generation %d is not prior to dispatch generation %d", ErrInvalidGitSpec, spec.SeedGeneration, generation)
	}
	wantRef, err := BuildDisjointRefName(swarmID, taskName, spec.SeedGeneration, CodeSyncDirectionOut)
	if err != nil {
		return err
	}
	if spec.SeedRef != wantRef {
		return fmt.Errorf("%w: code_sync seed_ref %q does not match expected %q", ErrInvalidGitSpec, spec.SeedRef, wantRef)
	}
	return nil
}

func resolveTreeSHA(ctx context.Context, repoDir, rev string) (string, error) {
	out, err := runHardenedGit(ctx, repoDir, "rev-parse", "--verify", "--end-of-options", rev+"^{tree}", "--")
	if err != nil {
		return "", err
	}
	lines := strings.Split(out, "\n")
	if len(lines) == 0 {
		return "", fmt.Errorf("%w: empty tree resolution for %q", ErrInvalidGitSpec, rev)
	}
	sha := strings.TrimSpace(lines[0])
	if err := ValidateGitSHA(sha); err != nil {
		return "", err
	}
	return sha, nil
}

// ResolvePriorCleanOutRef returns the newest prior clean deliverable ref
// refs/nectere/<swarmID>/<taskName>/g<prev>/out for prev = generation-1 down to 1, or
// (nil, nil) when generation <= 1 or no usable prior deliverable exists (the caller then
// seeds from base HEAD exactly as a gen=1 dispatch does).
//
// A prior generation is skipped when:
//   - its out ref is absent or does not `git rev-parse --verify` to a commit. Remote
//     workers only return reverse code_sync on completed/attempted outcomes, so prior
//     failed_safely and timed-out attempts never leave an out ref behind;
//   - its out commit shares no history with HEAD (not a deliverable of this checkout);
//   - its out commit is already contained in HEAD, or its tree is identical to the tree
//     of its merge-base with HEAD (an empty-diff attempt): seeding from it would add
//     nothing over base HEAD and could roll the worker back to a stale base.
//
// It never mutates the repository (read-only rev-parse / merge-base probes).
func ResolvePriorCleanOutRef(ctx context.Context, repoDir, swarmID, taskName string, generation int) (*PriorOutSeed, error) {
	if generation <= 1 || strings.TrimSpace(repoDir) == "" {
		return nil, nil
	}
	if err := validateGitRefComponents(swarmID, taskName, generation); err != nil {
		return nil, nil
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	headSHA, err := resolveCommitSHA(ctx, repoDir, "HEAD")
	if err != nil {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, nil
	}
	probes := 0
	for prev := generation - 1; prev >= 1 && probes < maxPriorOutSeedScan; prev-- {
		probes++
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		prevRef, rErr := BuildDisjointRefName(swarmID, taskName, prev, CodeSyncDirectionOut)
		if rErr != nil || prevRef == "" {
			continue
		}
		outSHA, shaErr := resolveCommitSHA(ctx, repoDir, prevRef)
		if shaErr != nil || outSHA == "" {
			continue // absent ref: prior failed_safely / timed-out attempt (or never dispatched remotely)
		}
		if outSHA == headSHA {
			continue // nothing beyond base HEAD
		}
		baseOut, mbErr := runHardenedGit(ctx, repoDir, "merge-base", "--", headSHA, outSHA)
		if mbErr != nil {
			continue // unrelated history
		}
		mergeBase := ""
		for _, line := range strings.Split(baseOut, "\n") {
			if cand := strings.TrimSpace(line); ValidateGitSHA(cand) == nil {
				mergeBase = cand
				break
			}
		}
		if mergeBase == "" || mergeBase == outSHA {
			continue // already contained in HEAD (landed or empty attempt)
		}
		outTree, tErr := resolveTreeSHA(ctx, repoDir, outSHA)
		if tErr != nil {
			continue
		}
		baseTree, tErr := resolveTreeSHA(ctx, repoDir, mergeBase)
		if tErr != nil {
			continue
		}
		if outTree == baseTree {
			continue // empty-diff attempt
		}
		return &PriorOutSeed{RefName: prevRef, CommitSHA: outSHA, Generation: prev}, nil
	}
	return nil, nil
}

// PrepareCodeSync executes sender-side hybrid Option E2 code synchronization:
//   - "none": no-op.
//   - "git_bundle" (default): checks dirty tree (fail closed unless AutoCheckpoint),
//     uses zero-commit fast-path when commonBase == CommitSHA (TransferID=""),
//     materializes temporary ref refs/nectere/tmp/<id> (handling detached HEAD),
//     packs incremental <commonBase>..refs/nectere/tmp/<id>, enforces MaxBundleBytes,
//     and falls back to "git_ref" ONLY when BOTH hosts explicitly configured NECTERE_COMLINK_GIT_REMOTE.
//     When that size-based git_ref promotion push is declined by the remote (e.g. GH007
//     email-privacy rejection, read-only/offline remote, server hook error) and the bundle
//     still fits MaxBundleBytes, it logs and returns the already-built git_bundle instead of
//     aborting, so the transfer stays on E2EE Comlink.
//   - "git_ref": explicit opt-in push to disjoint leaf ref refs/nectere/<swarm>/<task>/g<gen>/(in|out).
func PrepareCodeSync(ctx context.Context, req PrepareCodeSyncRequest) (*PreparedCodeSync, error) {
	mode := strings.TrimSpace(req.Mode)
	if mode == "" {
		mode = CodeSyncModeGitBundle
	}
	switch mode {
	case CodeSyncModeNone:
		return &PreparedCodeSync{
			Spec: CodeSyncSpec{Mode: CodeSyncModeNone},
		}, nil
	case CodeSyncModeGitBundle, CodeSyncModeGitRef, CodeSyncModePacketMesh:
	default:
		return nil, fmt.Errorf("%w: unsupported code sync mode %q", ErrInvalidGitSpec, mode)
	}

	if strings.TrimSpace(req.RepoDir) == "" {
		return nil, fmt.Errorf("%w: repo_dir is required", ErrInvalidGitSpec)
	}
	if req.Direction == "" {
		req.Direction = CodeSyncDirectionIn
	}
	if err := validateGitRefComponents(req.SwarmID, req.TaskName, req.Generation); err != nil {
		return nil, err
	}
	maxBytes := req.MaxBundleBytes
	if maxBytes <= 0 {
		maxBytes = MaxTransferBytesFromEnv()
	}
	localRemote := strings.TrimSpace(req.LocalGitRemote)
	if localRemote == "" {
		localRemote = strings.TrimSpace(os.Getenv(EnvComlinkGitRemote))
	}

	unlock, err := lockGitCommonDir(ctx, req.RepoDir)
	if err != nil {
		return nil, err
	}
	var unlockOnce sync.Once
	releaseLock := func() { unlockOnce.Do(unlock) }
	defer releaseLock()

	var headSHA string
	var explicitBaseSHA string
	if trimmedBase := strings.TrimSpace(req.BaseSHA); trimmedBase != "" {
		if err := ValidateGitSHA(trimmedBase); err != nil {
			return nil, err
		}
		explicitBaseSHA = trimmedBase
	}
	cleanExcluded, exErr := sanitizeSyncExcludePaths(req.ExcludePaths)
	if exErr != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidGitSpec, exErr)
	}
	if targetRev := strings.TrimSpace(req.TargetRev); targetRev != "" {
		headSHA, err = resolveCommitSHA(ctx, req.RepoDir, targetRev)
		if err != nil {
			return nil, fmt.Errorf("resolve target_rev %q: %w", targetRev, err)
		}
	} else if len(req.ScopedPaths) > 0 || req.NonMutatingCheckpoint {
		isExplicitScope := len(req.ScopedPaths) > 0
		cleanScoped := []string{"."}
		if isExplicitScope {
			var sErr error
			cleanScoped, sErr = sanitizeSyncScopedPaths(req.ScopedPaths)
			if sErr != nil {
				return nil, fmt.Errorf("%w: %v", ErrInvalidGitSpec, sErr)
			}
		}
		dirtyPaths, hasUnmerged, dErr := worktree.DirtyPaths(ctx, req.RepoDir)
		if dErr != nil {
			return nil, dErr
		}
		if hasUnmerged {
			return nil, fmt.Errorf("%w: repository has unmerged index entries or in-progress git operation", ErrDirtyWorktree)
		}
		matchedDirty := filterDirtyByScopedPaths(dirtyPaths, cleanScoped)
		if len(cleanExcluded) > 0 {
			matchedDirty = filterOutExcludedSyncPaths(matchedDirty, cleanExcluded)
		}
		if len(matchedDirty) > 0 {
			if !req.AutoCheckpoint {
				if isExplicitScope {
					return nil, fmt.Errorf("%w: scoped paths dirty: %s", ErrDirtyWorktree, strings.Join(matchedDirty, ", "))
				}
				return nil, fmt.Errorf("%w: workspace dirty: %s", ErrDirtyWorktree, strings.Join(matchedDirty, ", "))
			}
			msg := strings.TrimSpace(req.CheckpointMessage)
			if msg == "" {
				msg = fmt.Sprintf("nectere: auto-checkpoint %s/%s/g%d", req.SwarmID, req.TaskName, req.Generation)
			}
			snapshotScope := snapshotScopeForFilteredDirty(cleanScoped, matchedDirty, cleanExcluded)
			snapSHA, _, snapErr := worktree.BuildScopedSnapshotCommit(ctx, req.RepoDir, "HEAD", snapshotScope, msg, worktree.UntrustedGitFlags)
			if snapErr != nil {
				return nil, fmt.Errorf("auto-checkpoint scoped snapshot: %w", snapErr)
			}
			headSHA = snapSHA
		} else {
			headSHA, err = resolveCommitSHA(ctx, req.RepoDir, "HEAD")
			if err != nil {
				return nil, err
			}
		}
	} else {
		// Fail closed on dirty working tree unless caller explicitly opted into auto-checkpoint.
		dirty, err := IsWorktreeDirty(ctx, req.RepoDir)
		if err != nil {
			return nil, err
		}
		if dirty {
			if !req.AutoCheckpoint {
				return nil, ErrDirtyWorktree
			}
			msg := strings.TrimSpace(req.CheckpointMessage)
			if msg == "" {
				msg = fmt.Sprintf("nectere: auto-checkpoint %s/%s/g%d", req.SwarmID, req.TaskName, req.Generation)
			}
			if _, err := runHardenedGit(ctx, req.RepoDir, "add", "-A", "--", "."); err != nil {
				return nil, fmt.Errorf("auto-checkpoint stage: %w", err)
			}
			if _, err := runHardenedGit(ctx, req.RepoDir, "commit", "--no-verify", "-m", msg, "--"); err != nil {
				return nil, fmt.Errorf("auto-checkpoint commit: %w", err)
			}
		}
		headSHA, err = resolveCommitSHA(ctx, req.RepoDir, "HEAD")
		if err != nil {
			return nil, err
		}
	}
	fp, err := ComputeRepoFingerprint(ctx, req.RepoDir)
	if err != nil {
		return nil, err
	}

	resolveSpecBaseSHA := func(commonBase string) string {
		if explicitBaseSHA != "" {
			return explicitBaseSHA
		}
		if req.Direction == CodeSyncDirectionIn {
			if tb := resolveTrueBaseSHA(ctx, req.RepoDir, headSHA); tb != "" {
				return tb
			}
		}
		return commonBase
	}

	canUseGitRef := localRemote != "" && req.PeerSupportsGitRefRemote

	if mode == CodeSyncModeGitRef {
		if !canUseGitRef {
			return nil, ErrGitRefRemoteDisabled
		}
		commonBase, _ := findCommonBaseForRev(ctx, req.RepoDir, headSHA, req.PeerTips)
		specBaseSHA := resolveSpecBaseSHA(commonBase)
		releaseLock()
		return pushDisjointGitRef(ctx, req.RepoDir, localRemote, req.SwarmID, req.TaskName, req.Generation, req.Direction, fp, specBaseSHA, headSHA)
	}

	// Default mode: "git_bundle" (or explicit "packet_mesh" bundle transport)
	isPacketMesh := mode == CodeSyncModePacketMesh
	fullSeed := req.AllowFullSeed && req.Direction == CodeSyncDirectionIn && len(req.PeerTips) == 0 && (mode == CodeSyncModeGitBundle || isPacketMesh)
	canFallbackGitRef := !isPacketMesh && !fullSeed && canUseGitRef && ValidateGitRefPushRemote(ctx, req.RepoDir, localRemote) == nil
	var commonBase string
	if !fullSeed {
		var baseErr error
		commonBase, baseErr = findCommonBaseForRev(ctx, req.RepoDir, headSHA, req.PeerTips)
		if baseErr != nil {
			if !isPacketMesh && errors.Is(baseErr, ErrNoCommonGitBase) && !req.DisableGitRefFallback && canFallbackGitRef {
				specBaseSHA := resolveSpecBaseSHA("")
				releaseLock()
				return pushDisjointGitRef(ctx, req.RepoDir, localRemote, req.SwarmID, req.TaskName, req.Generation, req.Direction, fp, specBaseSHA, headSHA)
			}
			return nil, baseErr
		}
	}
	specBaseSHA := resolveSpecBaseSHA(commonBase)

	// Zero-commit fast-path: skip git bundle create (which exits 128 on empty ranges)
	// and return TransferID="" so receiver branches directly at verified CommitSHA.
	if !fullSeed && commonBase == headSHA {
		return &PreparedCodeSync{
			Spec: CodeSyncSpec{
				Mode:            mode,
				RepoFingerprint: fp,
				BaseSHA:         specBaseSHA,
				CommitSHA:       headSHA,
				TransferID:      "",
			},
		}, nil
	}

	// Materialize temporary ref refs/nectere/tmp/<id> (handles detached HEAD cleanly).
	tmpRef := "refs/nectere/tmp/" + generateRandomHex(8)
	if _, err := runHardenedGit(ctx, req.RepoDir, "update-ref", "--", tmpRef, headSHA); err != nil {
		return nil, fmt.Errorf("materialize temp ref: %w", err)
	}
	deleteTmpRef := func() {
		_, _ = runHardenedGit(ctx, req.RepoDir, "update-ref", "-d", "--", tmpRef)
	}

	tmpDir, err := os.MkdirTemp("", "nectere-git-bundle-*")
	if err != nil {
		deleteTmpRef()
		return nil, fmt.Errorf("create bundle temp dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)
	bundlePath := filepath.Join(tmpDir, "delta.bundle")

	revRange := fmt.Sprintf("%s..%s", commonBase, tmpRef)
	if fullSeed {
		// Bundle history reachable from the selected commit only (never --all).
		revRange = tmpRef
	}
	_, bundleErr := runHardenedGit(ctx, req.RepoDir, "bundle", "create", bundlePath, revRange, "--")
	deleteTmpRef()
	if bundleErr != nil {
		return nil, fmt.Errorf("git bundle create: %w", bundleErr)
	}
	info, err := os.Stat(bundlePath)
	if err != nil {
		return nil, err
	}
	gitRefThreshold := GitRefThresholdBytesFromEnv()
	preferBundle := isInteractiveAuthGitRemote(ctx, req.RepoDir, localRemote)
	cooldownKey, localRemoteURL := resolveGitRemoteCooldownKey(ctx, req.RepoDir, localRemote)
	remoteHealthy := isGitRefRemoteHealthyAt(cooldownKey, localRemote, time.Now())
	promoteToGitRef := info.Size() > maxBytes || (!preferBundle && info.Size() > gitRefThreshold && remoteHealthy)
	if !isPacketMesh && !req.DisableGitRefFallback && canFallbackGitRef && promoteToGitRef {
		releaseLock()
		pushed, pushErr := pushDisjointGitRef(ctx, req.RepoDir, localRemote, req.SwarmID, req.TaskName, req.Generation, req.Direction, fp, specBaseSHA, headSHA)
		if pushErr == nil {
			clearGitRefRemoteFailure(cooldownKey, localRemote, localRemoteURL)
			return pushed, nil
		}
		// The git_ref promotion is only an optimization while the bundle still fits the Comlink
		// transfer cap. A declined push (GH007 email-privacy rejection, read-only or offline
		// remote, server-side hook error) must not abort the sync: fall back to the bundle that
		// was already built above. Oversized bundles have no Comlink fallback and stay fail-closed.
		if info.Size() > maxBytes || (ctx != nil && ctx.Err() != nil) {
			return nil, pushErr
		}
		if entered, cd := recordGitRefRemoteFailure(cooldownKey, localRemote, localRemoteURL, time.Now()); entered {
			log.Printf("[comlinkbridge/git_sync] git_ref promotion push declined (swarm=%s task=%s gen=%d dir=%s remote=%s): %v; entering cooldown=%s and falling back to git_bundle over Comlink (%d bytes <= %d)",
				req.SwarmID, req.TaskName, req.Generation, req.Direction, localRemote, pushErr, cd.Round(time.Second), info.Size(), maxBytes)
		}
	}
	if info.Size() > maxBytes {
		if fullSeed {
			return nil, fmt.Errorf("%w: cold-bootstrap seed %d > %d (raise NECTERE_COMLINK_MAX_TRANSFER_MB or pre-clone repo on worker)", ErrBundleTooLarge, info.Size(), maxBytes)
		}
		return nil, fmt.Errorf("%w: %d > %d", ErrBundleTooLarge, info.Size(), maxBytes)
	}
	bundleBytes, err := os.ReadFile(bundlePath)
	if err != nil {
		return nil, err
	}
	if isPacketMesh {
		bundleSum := sha256.Sum256(bundleBytes)
		return &PreparedCodeSync{
			Spec: CodeSyncSpec{
				Mode:            CodeSyncModePacketMesh,
				RepoFingerprint: fp,
				BaseSHA:         specBaseSHA,
				CommitSHA:       headSHA,
				BundleSHA256:    hex.EncodeToString(bundleSum[:]),
			},
			BundleBytes: bundleBytes,
		}, nil
	}
	transferID := "gitb-" + generateRandomHex(12)
	return &PreparedCodeSync{
		Spec: CodeSyncSpec{
			Mode:            CodeSyncModeGitBundle,
			RepoFingerprint: fp,
			BaseSHA:         specBaseSHA,
			CommitSHA:       headSHA,
			TransferID:      transferID,
		},
		BundleBytes: bundleBytes,
	}, nil
}

func pushDisjointGitRef(ctx context.Context, repoDir, localRemote, swarmID, taskName string, generation int, direction, fp, commonBase, headSHA string) (*PreparedCodeSync, error) {
	if err := ValidateGitRefPushRemote(ctx, repoDir, localRemote); err != nil {
		return nil, err
	}
	refName, err := BuildDisjointRefName(swarmID, taskName, generation, direction)
	if err != nil {
		return nil, err
	}
	tmpRef := "refs/nectere/tmp/" + generateRandomHex(8)
	unlockCreate, err := lockGitCommonDir(ctx, repoDir)
	if err != nil {
		return nil, err
	}
	_, createErr := runHardenedGit(ctx, repoDir, "update-ref", "--", tmpRef, headSHA)
	unlockCreate()
	if createErr != nil {
		return nil, fmt.Errorf("materialize temp ref for push: %w", createErr)
	}
	defer func() {
		cleanupBase := context.Background()
		if ctx != nil {
			cleanupBase = context.WithoutCancel(ctx)
		}
		cleanupCtx, cleanupCancel := context.WithTimeout(cleanupBase, 5*time.Second)
		defer cleanupCancel()
		if unlockDel, lErr := lockGitCommonDir(cleanupCtx, repoDir); lErr == nil {
			_, _ = runHardenedGit(cleanupCtx, repoDir, "update-ref", "-d", "--", tmpRef)
			unlockDel()
		}
	}()

	refspec := fmt.Sprintf("+%s:%s", tmpRef, refName)
	if _, err := runHardenedGit(ctx, repoDir, "push", "--", localRemote, refspec); err != nil {
		return nil, fmt.Errorf("git push disjoint ref %s: %w", refName, err)
	}
	return &PreparedCodeSync{
		Spec: CodeSyncSpec{
			Mode:            CodeSyncModeGitRef,
			RepoFingerprint: fp,
			BaseSHA:         commonBase,
			CommitSHA:       headSHA,
			RefName:         refName,
		},
	}, nil
}

// ApplyCodeSync verifies and unpacks a CodeSyncSpec into repoDir under a per-commonDir mutex,
// verifying commit SHAs via isolated refs (NEVER reading .git/FETCH_HEAD).
func ApplyCodeSync(ctx context.Context, req ApplyCodeSyncRequest) error {
	mode := strings.TrimSpace(req.Spec.Mode)
	if mode == "" || mode == CodeSyncModeNone {
		return nil
	}
	if strings.TrimSpace(req.RepoDir) == "" {
		return fmt.Errorf("%w: repo_dir is required", ErrInvalidGitSpec)
	}
	if err := ValidateGitSHA(req.Spec.CommitSHA); err != nil {
		return err
	}
	if req.Spec.BaseSHA != "" {
		if err := ValidateGitSHA(req.Spec.BaseSHA); err != nil {
			return err
		}
	}
	if req.TargetBranch != "" {
		if err := ValidateGitBranchName(req.TargetBranch); err != nil {
			return err
		}
	}
	// Gen+1 seed provenance is rendered into the remote worker prompt, so reject any spec
	// whose seed_ref is not exactly this task's strictly-prior g<prev>/out ref.
	if err := ValidateCodeSyncSeed(req.Spec, req.SwarmID, req.TaskName, req.Generation); err != nil {
		return err
	}
	isolatedRef, err := buildIsolatedBundleFetchRef(req.SwarmID, req.TaskName, req.Generation)
	if err != nil {
		return err
	}
	maxBytes := req.MaxBundleBytes
	if maxBytes <= 0 {
		maxBytes = MaxTransferBytesFromEnv()
	}

	var (
		packetMeshBundle []byte
		packetMeshZero   bool
	)
	if mode == CodeSyncModePacketMesh {
		packetMeshZero = req.Spec.PacketStreamID == "" && req.Spec.TransferID == "" && len(req.BundleBytes) == 0
		if !packetMeshZero {
			if len(req.BundleBytes) > 0 {
				var verErr error
				packetMeshBundle, verErr = verifyPreFetchedPacketMeshBundle(req.Spec, req.BundleBytes, req.BundleSHA256, req.PacketAuthorPub, maxBytes)
				if verErr != nil {
					return verErr
				}
			} else {
				var fetchErr error
				packetMeshBundle, fetchErr = FetchBundleFromPacketMesh(ctx, FetchBundleFromPacketMeshRequest{
					Fetcher:              req.PacketMesh,
					SwarmID:              req.SwarmID,
					Spec:                 req.Spec,
					ExpectedAuthorPub:    req.PacketAuthorPub,
					ExpectedBundleSHA256: req.BundleSHA256,
					MaxBundleBytes:       maxBytes,
				})
				if fetchErr != nil {
					return fetchErr
				}
			}
		}
	}

	if mode == CodeSyncModeGitRef {
		if err := ValidateGitRefName(req.Spec.RefName); err != nil {
			return err
		}
		localRemote := strings.TrimSpace(req.LocalGitRemote)
		if localRemote == "" {
			localRemote = strings.TrimSpace(os.Getenv(EnvComlinkGitRemote))
		}
		if localRemote == "" {
			return ErrGitRefRemoteDisabled
		}
		if err := ValidateConfiguredGitRemote(ctx, req.RepoDir, localRemote); err != nil {
			return err
		}
		fetchRef := "refs/nectere/tmp/fetch-" + generateRandomHex(8)
		fetchRefDeleted := false
		defer func() {
			if fetchRefDeleted {
				return
			}
			cleanupBase := context.Background()
			if ctx != nil {
				cleanupBase = context.WithoutCancel(ctx)
			}
			cleanupCtx, cleanupCancel := context.WithTimeout(cleanupBase, 5*time.Second)
			defer cleanupCancel()
			if unlockDel, lErr := lockGitCommonDir(cleanupCtx, req.RepoDir); lErr == nil {
				_, _ = runHardenedGit(cleanupCtx, req.RepoDir, "update-ref", "-d", "--", fetchRef)
				unlockDel()
			}
		}()
		cooldownKey, localRemoteURL := resolveGitRemoteCooldownKey(ctx, req.RepoDir, localRemote)
		refspec := fmt.Sprintf("+%s:%s", req.Spec.RefName, fetchRef)
		if _, err := runHardenedGit(ctx, req.RepoDir, "fetch", "--no-tags", "--no-write-fetch-head", "--", localRemote, refspec); err != nil {
			if ctx == nil || ctx.Err() == nil {
				recordGitRefRemoteFailure(cooldownKey, localRemote, localRemoteURL, time.Now())
			}
			return fmt.Errorf("git fetch remote ref %s: %w", req.Spec.RefName, err)
		}
		clearGitRefRemoteFailure(cooldownKey, localRemote, localRemoteURL)
		verifiedSHA, err := resolveCommitSHA(ctx, req.RepoDir, fetchRef)
		if err != nil {
			return fmt.Errorf("verify fetched ref %s: %w", fetchRef, err)
		}
		if verifiedSHA != req.Spec.CommitSHA {
			return fmt.Errorf("%w: remote ref %s resolved to %s != expected %s", ErrInvalidGitSpec, req.Spec.RefName, verifiedSHA, req.Spec.CommitSHA)
		}
		unlockApply, err := lockGitCommonDir(ctx, req.RepoDir)
		if err != nil {
			return err
		}
		defer unlockApply()
		if _, err := runHardenedGit(ctx, req.RepoDir, "update-ref", "--", isolatedRef, verifiedSHA); err != nil {
			return fmt.Errorf("update isolated ref %s: %w", isolatedRef, err)
		}
		_, _ = runHardenedGit(ctx, req.RepoDir, "update-ref", "-d", "--", fetchRef)
		fetchRefDeleted = true
		if req.TargetBranch != "" {
			if _, err := runHardenedGit(ctx, req.RepoDir, "checkout", "-B", req.TargetBranch, verifiedSHA, "--"); err != nil {
				return fmt.Errorf("checkout %s: %w", req.TargetBranch, err)
			}
		}
		return nil
	}

	unlock, err := lockGitCommonDir(ctx, req.RepoDir)
	if err != nil {
		return err
	}
	defer unlock()

	switch mode {
	case CodeSyncModeGitBundle:
		// Zero-commit fast-path: verify CommitSHA exists locally and branch directly.
		if req.Spec.TransferID == "" && len(req.BundleBytes) == 0 {
			return verifyAndCheckoutCommitLocked(ctx, req.RepoDir, req.Spec.CommitSHA, req.TargetBranch)
		}
		return applyGitBundleBytesLocked(ctx, req.RepoDir, isolatedRef, req.Spec.CommitSHA, req.TargetBranch, req.BundleBytes, maxBytes)

	case CodeSyncModePacketMesh:
		if packetMeshZero {
			return verifyAndCheckoutCommitLocked(ctx, req.RepoDir, req.Spec.CommitSHA, req.TargetBranch)
		}
		return applyGitBundleBytesLocked(ctx, req.RepoDir, isolatedRef, req.Spec.CommitSHA, req.TargetBranch, packetMeshBundle, maxBytes)

	default:
		return fmt.Errorf("%w: unsupported code sync mode %q", ErrInvalidGitSpec, mode)
	}
}

func verifyAndCheckoutCommitLocked(ctx context.Context, repoDir, expectedSHA, targetBranch string) error {
	resolved, err := resolveCommitSHA(ctx, repoDir, expectedSHA)
	if err != nil {
		return fmt.Errorf("zero-commit fast-path verify %s: %w", expectedSHA, err)
	}
	if resolved != expectedSHA {
		return fmt.Errorf("%w: resolved commit %s != expected %s", ErrInvalidGitSpec, resolved, expectedSHA)
	}
	if targetBranch != "" {
		if _, err := runHardenedGit(ctx, repoDir, "checkout", "-B", targetBranch, resolved, "--"); err != nil {
			return fmt.Errorf("checkout %s: %w", targetBranch, err)
		}
	}
	return nil
}

func applyGitBundleBytesLocked(ctx context.Context, repoDir, isolatedRef, expectedSHA, targetBranch string, bundleBytes []byte, maxBytes int64) error {
	if len(bundleBytes) == 0 {
		return fmt.Errorf("%w: empty git bundle payload", ErrInvalidGitSpec)
	}
	if int64(len(bundleBytes)) > maxBytes {
		return fmt.Errorf("%w: %d > %d", ErrBundleTooLarge, len(bundleBytes), maxBytes)
	}

	tmpDir, err := os.MkdirTemp("", "nectere-git-unpack-*")
	if err != nil {
		return fmt.Errorf("create unpack temp dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)
	bundlePath := filepath.Join(tmpDir, "in.bundle")
	if err := os.WriteFile(bundlePath, bundleBytes, 0o600); err != nil {
		return err
	}

	// Inspect bundle heads BEFORE fetching!
	headsOut, err := runHardenedGit(ctx, repoDir, "bundle", "list-heads", "--", bundlePath)
	if err != nil {
		return fmt.Errorf("git bundle list-heads: %w", err)
	}
	var matchedRef string
	for _, line := range strings.Split(headsOut, "\n") {
		fields := strings.Fields(strings.TrimSpace(line))
		if len(fields) != 2 {
			continue
		}
		headSHA, headRef := fields[0], fields[1]
		if headSHA == expectedSHA && gitBundleRefSafe.MatchString(headRef) {
			matchedRef = headRef
			break
		}
	}
	if matchedRef == "" {
		return fmt.Errorf("%w: git bundle does not advertise expected commit %s on a safe ref", ErrInvalidGitSpec, expectedSHA)
	}

	refspec := fmt.Sprintf("+%s:%s", matchedRef, isolatedRef)
	if _, err := runHardenedGit(ctx, repoDir, "fetch", "--no-tags", "--", bundlePath, refspec); err != nil {
		return fmt.Errorf("git fetch bundle: %w", err)
	}
	verifiedSHA, err := resolveCommitSHA(ctx, repoDir, isolatedRef)
	if err != nil {
		return fmt.Errorf("verify isolated ref %s: %w", isolatedRef, err)
	}
	if verifiedSHA != expectedSHA {
		_, _ = runHardenedGit(ctx, repoDir, "update-ref", "-d", "--", isolatedRef)
		return fmt.Errorf("%w: isolated ref %s resolved to %s != expected %s", ErrInvalidGitSpec, isolatedRef, verifiedSHA, expectedSHA)
	}
	if targetBranch != "" {
		if _, err := runHardenedGit(ctx, repoDir, "checkout", "-B", targetBranch, isolatedRef, "--"); err != nil {
			return fmt.Errorf("checkout %s: %w", targetBranch, err)
		}
	}
	return nil
}
