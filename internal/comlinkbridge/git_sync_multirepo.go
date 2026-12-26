package comlinkbridge

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

func sanitizeMultiRepoRelMount(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", errors.New("empty rel_mount")
	}
	if strings.ContainsRune(s, '\x00') {
		return "", fmt.Errorf("invalid rel_mount %q: contains NUL byte", raw)
	}
	low := strings.ToLower(s)
	if strings.HasPrefix(low, "file://") || strings.HasPrefix(s, "/") || strings.HasPrefix(s, `\`) {
		return "", fmt.Errorf("invalid rel_mount %q: absolute or URI paths are forbidden", raw)
	}
	if len(s) >= 2 && ((s[0] >= 'a' && s[0] <= 'z') || (s[0] >= 'A' && s[0] <= 'Z')) && s[1] == ':' {
		return "", fmt.Errorf("invalid rel_mount %q: drive-qualified paths are forbidden", raw)
	}
	slash := strings.ReplaceAll(s, `\`, "/")
	segs := strings.Split(slash, "/")
	cleanSegs := make([]string, 0, len(segs))
	for _, seg := range segs {
		if seg == "" || seg == "." {
			continue
		}
		if seg == ".." || seg == ".git" || strings.ContainsAny(seg, "*?[{") {
			return "", fmt.Errorf("invalid rel_mount %q: forbidden path segment %q", raw, seg)
		}
		cleanSegs = append(cleanSegs, seg)
	}
	if len(cleanSegs) == 0 {
		return "", fmt.Errorf("invalid rel_mount %q: resolves to workspace root", raw)
	}
	return strings.Join(cleanSegs, "/"), nil
}

// MultiRepoSyncEntry configures one repository packaged in PrepareMultiRepoCodeSync.
type MultiRepoSyncEntry struct {
	RelMount                 string // relative mount dir under remote ws/ (defaults to filepath.Base(RepoDir))
	Mode                     string
	RepoDir                  string
	PeerTips                 []string
	ScopedPaths              []string
	ExcludePaths             []string
	ExcludeDefaultArtifacts  bool
	AutoCheckpoint           bool
	AutoCheckpointWorkspace  bool
	CheckpointMessage        string
	MaxBundleBytes           int64
	LocalGitRemote           string
	PeerSupportsGitRefRemote bool
	DisableGitRefFallback    bool
}

// PrepareMultiRepoCodeSyncRequest configures sender-side multi-repository packaging.
type PrepareMultiRepoCodeSyncRequest struct {
	SwarmID    string
	TaskName   string
	Generation int
	Direction  string // "in" (default) | "out"
	Entries    []MultiRepoSyncEntry
}

// PreparedMultiRepoSyncEntry pairs a normalized mount path with its PreparedCodeSync.
type PreparedMultiRepoSyncEntry struct {
	RelMount string
	RepoDir  string
	Prepared *PreparedCodeSync
}

// PreparedMultiRepoCodeSync holds ordered per-repo CodeSyncSpecs and bundle payloads.
type PreparedMultiRepoCodeSync struct {
	Specs   []CodeSyncSpec
	Entries []PreparedMultiRepoSyncEntry
}

// PrepareMultiRepoCodeSync packages one or more git repositories (e.g. nectere
// plus sibling ../nexum) without mutating any repository HEAD or .git/index.
func PrepareMultiRepoCodeSync(ctx context.Context, req PrepareMultiRepoCodeSyncRequest) (*PreparedMultiRepoCodeSync, error) {
	if len(req.Entries) == 0 {
		return nil, fmt.Errorf("%w: multi-repo code sync requires at least one entry", ErrInvalidGitSpec)
	}
	dir := strings.TrimSpace(req.Direction)
	if dir == "" {
		dir = CodeSyncDirectionIn
	}
	if _, err := BuildDisjointRefName(req.SwarmID, req.TaskName, req.Generation, dir); err != nil {
		return nil, err
	}

	normMounts := make([]string, len(req.Entries))
	for i, entry := range req.Entries {
		if strings.TrimSpace(entry.RepoDir) == "" {
			return nil, fmt.Errorf("%w: entry[%d] repo_dir is required", ErrInvalidGitSpec, i)
		}
		rawMount := strings.TrimSpace(entry.RelMount)
		if rawMount == "" {
			rawMount = filepath.Base(filepath.Clean(entry.RepoDir))
		}
		cleanMount, err := sanitizeMultiRepoRelMount(rawMount)
		if err != nil {
			return nil, fmt.Errorf("%w: entry[%d]: %v", ErrInvalidGitSpec, i, err)
		}
		for j := 0; j < i; j++ {
			if syncPathsOverlap(normMounts[j], cleanMount) {
				return nil, fmt.Errorf("%w: overlapping rel_mount paths %q and %q", ErrInvalidGitSpec, normMounts[j], cleanMount)
			}
		}
		normMounts[i] = cleanMount
	}

	out := &PreparedMultiRepoCodeSync{
		Specs:   make([]CodeSyncSpec, 0, len(req.Entries)),
		Entries: make([]PreparedMultiRepoSyncEntry, 0, len(req.Entries)),
	}
	for i, entry := range req.Entries {
		prep, err := PrepareWorkspaceSnapshot(ctx, PrepareWorkspaceSnapshotRequest{
			Mode:                     entry.Mode,
			RepoDir:                  entry.RepoDir,
			SwarmID:                  req.SwarmID,
			TaskName:                 req.TaskName,
			Generation:               req.Generation,
			Direction:                dir,
			PeerTips:                 entry.PeerTips,
			ScopedPaths:              entry.ScopedPaths,
			ExcludePaths:             entry.ExcludePaths,
			ExcludeDefaultArtifacts:  entry.ExcludeDefaultArtifacts,
			AutoCheckpoint:           entry.AutoCheckpoint,
			AutoCheckpointWorkspace:  entry.AutoCheckpointWorkspace,
			CheckpointMessage:        entry.CheckpointMessage,
			MaxBundleBytes:           entry.MaxBundleBytes,
			LocalGitRemote:           entry.LocalGitRemote,
			PeerSupportsGitRefRemote: entry.PeerSupportsGitRefRemote,
			DisableGitRefFallback:    entry.DisableGitRefFallback,
		})
		if err != nil {
			return nil, fmt.Errorf("prepare multi-repo entry %q: %w", normMounts[i], err)
		}
		prep.Spec.RelMount = normMounts[i]
		out.Specs = append(out.Specs, prep.Spec)
		out.Entries = append(out.Entries, PreparedMultiRepoSyncEntry{
			RelMount: normMounts[i],
			RepoDir:  entry.RepoDir,
			Prepared: prep,
		})
	}
	return out, nil
}

// MultiRepoApplyEntry configures one repository mount in ApplyMultiRepoCodeSync.
type MultiRepoApplyEntry struct {
	RelMount       string // relative mount under WorkspaceRoot (defaults to Spec.RelMount or filepath.Base(RepoDir))
	RepoDir        string // base local git repository checkout
	Spec           CodeSyncSpec
	BundleBytes    []byte
	TargetBranch   string
	MaxBundleBytes int64
	LocalGitRemote string
}

// ApplyMultiRepoCodeSyncRequest configures receiver-side multi-repo unpack and optional
// transient go.work generation under WorkspaceRoot.
type ApplyMultiRepoCodeSyncRequest struct {
	WorkspaceRoot    string // parent workspace dir holding <RelMount>/ detached worktrees + go.work
	SwarmID          string
	TaskName         string
	Generation       int
	Entries          []MultiRepoApplyEntry
	WriteGoWork      bool                       // explicitly write transient <WorkspaceRoot>/go.work
	SkipGoWork       bool                       // disable go.work generation even with >=2 Go modules
	ExtraReplaces    map[string]string          // optional module -> path replaces for non-workspace modules
	OverlayBaseCache *worktree.OverlayBaseCache // optional shared immutable lowerdir cache for fuse-overlayfs mounts
	BackendMode      string                     // optional worktree backend override: auto | overlay | worktree
}

// AppliedMultiRepoMount describes one materialized repository directory.
type AppliedMultiRepoMount struct {
	RelMount            string
	BaseRepoDir         string
	MountDir            string
	RepoFP              string
	CommitSHA           string
	ChildRepoPrefix     string
	FromMultiRepoParent bool
	Worktree            bool
	Backend             string
	OverlaySlotDir      string
	ReleaseBase         func()
}

// AppliedMultiRepoCodeSync describes the materialized multi-repo workspace and optional go.work.
type AppliedMultiRepoCodeSync struct {
	WorkspaceRoot string
	GoWorkPath    string
	Mounts        []AppliedMultiRepoMount
}

// ApplyMultiRepoCodeSync unpacks one or more CodeSyncSpecs into isolated detached worktrees
// under WorkspaceRoot/<RelMount> (or directly into RepoDir when WorkspaceRoot is empty),
// verifies fingerprints and commit SHAs fail-closed (rolling back all created worktrees
// on any error), and materializes a transient go.work overriding local replace directives
// without dirtying any tracked go.mod.
func ApplyMultiRepoCodeSync(ctx context.Context, req ApplyMultiRepoCodeSyncRequest) (*AppliedMultiRepoCodeSync, error) {
	if len(req.Entries) == 0 {
		return nil, fmt.Errorf("%w: multi-repo apply requires at least one entry", ErrInvalidGitSpec)
	}
	if err := validateGitRefComponents(req.SwarmID, req.TaskName, req.Generation); err != nil {
		return nil, err
	}

	wsRoot := strings.TrimSpace(req.WorkspaceRoot)
	if wsRoot != "" {
		if abs, err := filepath.Abs(wsRoot); err == nil {
			wsRoot = filepath.Clean(abs)
		} else {
			wsRoot = filepath.Clean(wsRoot)
		}
	}

	normMounts := make([]string, len(req.Entries))
	for i, entry := range req.Entries {
		if strings.TrimSpace(entry.RepoDir) == "" {
			return nil, fmt.Errorf("%w: entry[%d] repo_dir is required", ErrInvalidGitSpec, i)
		}
		if wsRoot != "" {
			rawMount := strings.TrimSpace(entry.RelMount)
			if rawMount == "" {
				rawMount = strings.TrimSpace(entry.Spec.RelMount)
			}
			if rawMount == "" {
				rawMount = filepath.Base(filepath.Clean(entry.RepoDir))
			}
			cleanMount, err := sanitizeMultiRepoRelMount(rawMount)
			if err != nil {
				return nil, fmt.Errorf("%w: entry[%d]: %v", ErrInvalidGitSpec, i, err)
			}
			for j := 0; j < i; j++ {
				if syncPathsOverlap(normMounts[j], cleanMount) {
					return nil, fmt.Errorf("%w: overlapping rel_mount paths %q and %q", ErrInvalidGitSpec, normMounts[j], cleanMount)
				}
			}
			normMounts[i] = cleanMount
		}
	}

	applied := &AppliedMultiRepoCodeSync{
		WorkspaceRoot: wsRoot,
		Mounts:        make([]AppliedMultiRepoMount, 0, len(req.Entries)),
	}
	rollback := func() {
		CleanupAppliedMultiRepoWorktrees(applied)
	}

	for i, entry := range req.Entries {
		baseRepoDir := filepath.Clean(strings.TrimSpace(entry.RepoDir))
		if abs, err := filepath.Abs(baseRepoDir); err == nil {
			baseRepoDir = filepath.Clean(abs)
		}
		localFP, fpErr := ComputeRepoFingerprint(ctx, baseRepoDir)
		if fpErr != nil {
			rollback()
			return nil, fmt.Errorf("compute repo fingerprint for %s: %w", baseRepoDir, fpErr)
		}
		if wantFP := strings.TrimSpace(entry.Spec.RepoFingerprint); wantFP != "" && localFP != wantFP {
			rollback()
			return nil, fmt.Errorf("%w: repo fingerprint mismatch for %s: local=%s incoming=%s", ErrInvalidGitSpec, baseRepoDir, localFP, wantFP)
		}

		mountDir := baseRepoDir
		isWT := false
		backendUsed := worktree.BackendWorktree
		overlaySlotDir := ""
		var releaseBase func()
		specMode := strings.TrimSpace(entry.Spec.Mode)
		hasSync := specMode != "" && specMode != CodeSyncModeNone
		overlayApplied := false

		if wsRoot != "" {
			mountDir = filepath.Join(wsRoot, filepath.FromSlash(normMounts[i]))
			isWT = true
			effBackend := worktree.ResolveBackendMode()
			if strings.TrimSpace(req.BackendMode) != "" {
				effBackend = worktree.NormalizeBackendMode(req.BackendMode)
			}
			if req.OverlayBaseCache != nil && effBackend != worktree.BackendWorktree && strings.TrimSpace(entry.TargetBranch) == "" {
				targetSHA := ""
				isoRefToClean := ""
				if hasSync {
					if err := ApplyCodeSync(ctx, ApplyCodeSyncRequest{
						RepoDir:        baseRepoDir,
						SwarmID:        req.SwarmID,
						TaskName:       req.TaskName,
						Generation:     req.Generation,
						Spec:           entry.Spec,
						BundleBytes:    entry.BundleBytes,
						TargetBranch:   "",
						MaxBundleBytes: entry.MaxBundleBytes,
						LocalGitRemote: entry.LocalGitRemote,
					}); err != nil {
						rollback()
						return nil, fmt.Errorf("apply code_sync for mount %q: %w", normMounts[i], err)
					}
					targetSHA = entry.Spec.CommitSHA
					if isoRef, rErr := buildIsolatedBundleFetchRef(req.SwarmID, req.TaskName, req.Generation); rErr == nil {
						isoRefToClean = isoRef
					}
				} else {
					var err error
					targetSHA, err = resolveCommitSHA(ctx, baseRepoDir, "HEAD")
					if err != nil {
						rollback()
						return nil, fmt.Errorf("resolve base HEAD for mount %q: %w", normMounts[i], err)
					}
				}
				slotDir := filepath.Join(filepath.Dir(wsRoot), "overlay-slots", fmt.Sprintf("m-%02d-%s", i, sanitizeIDToken(normMounts[i])))
				ovRes, ovErr := worktree.ProvisionOverlayGitWorktree(ctx, worktree.ProvisionOverlayWorktreeRequest{
					BaseRepoDir:   baseRepoDir,
					RepoFP:        localFP,
					CommitSHA:     targetSHA,
					SlotDir:       slotDir,
					MergedDir:     mountDir,
					GitFlags:      worktree.UntrustedGitFlags,
					AllowSymlinks: false,
					LockCommonGitDir: func(lctx context.Context) (func(), error) {
						return lockGitCommonDir(lctx, baseRepoDir)
					},
					BaseCache: req.OverlayBaseCache,
				})
				if isoRefToClean != "" {
					if uLock, lErr := lockGitCommonDir(ctx, baseRepoDir); lErr == nil {
						_, _ = runHardenedGit(ctx, baseRepoDir, "update-ref", "-d", "--", isoRefToClean)
						uLock()
					}
				}
				if ovErr == nil {
					backendUsed = worktree.BackendOverlay
					overlaySlotDir = ovRes.SlotDir
					releaseBase = ovRes.ReleaseBase
					overlayApplied = true
				} else if effBackend == worktree.BackendOverlay {
					rollback()
					return nil, fmt.Errorf("provision fuse-overlayfs mount %q: %w", normMounts[i], ovErr)
				}
			}
			if !overlayApplied {
				unlock, err := lockGitCommonDir(ctx, baseRepoDir)
				if err != nil {
					rollback()
					return nil, fmt.Errorf("lock base repo %s: %w", baseRepoDir, err)
				}
				baseHeadSHA, err := resolveCommitSHA(ctx, baseRepoDir, "HEAD")
				if err == nil {
					err = os.MkdirAll(filepath.Dir(mountDir), 0o700)
				}
				if err == nil {
					_, err = runHardenedGit(ctx, baseRepoDir, "worktree", "add", "--detach", "--", mountDir, baseHeadSHA)
				}
				unlock()
				if err != nil {
					_ = os.RemoveAll(mountDir)
					rollback()
					return nil, fmt.Errorf("create detached worktree %s: %w", mountDir, err)
				}
			}
		}

		mountRec := AppliedMultiRepoMount{
			RelMount:            normMounts[i],
			BaseRepoDir:         baseRepoDir,
			MountDir:            mountDir,
			RepoFP:              localFP,
			ChildRepoPrefix:     sanitizeChildRepoPrefix(entry.Spec.ChildRepoPrefix),
			FromMultiRepoParent: entry.Spec.FromMultiRepoParent,
			Worktree:            isWT,
			Backend:             backendUsed,
			OverlaySlotDir:      overlaySlotDir,
			ReleaseBase:         releaseBase,
		}
		applied.Mounts = append(applied.Mounts, mountRec)

		if hasSync && !overlayApplied {
			if err := ApplyCodeSync(ctx, ApplyCodeSyncRequest{
				RepoDir:        mountDir,
				SwarmID:        req.SwarmID,
				TaskName:       req.TaskName,
				Generation:     req.Generation,
				Spec:           entry.Spec,
				BundleBytes:    entry.BundleBytes,
				TargetBranch:   entry.TargetBranch,
				MaxBundleBytes: entry.MaxBundleBytes,
				LocalGitRemote: entry.LocalGitRemote,
			}); err != nil {
				rollback()
				return nil, fmt.Errorf("apply code_sync for mount %q: %w", normMounts[i], err)
			}
			if isWT && strings.TrimSpace(entry.TargetBranch) == "" {
				if _, err := runHardenedGit(ctx, mountDir, "checkout", "--detach", entry.Spec.CommitSHA, "--"); err != nil {
					rollback()
					return nil, fmt.Errorf("checkout synced commit %s in mount %q: %w", entry.Spec.CommitSHA, normMounts[i], err)
				}
				resolvedHead, err := resolveCommitSHA(ctx, mountDir, "HEAD")
				if err != nil || resolvedHead != entry.Spec.CommitSHA {
					rollback()
					return nil, fmt.Errorf("verify mount %q HEAD=%s (want %s): %v", normMounts[i], resolvedHead, entry.Spec.CommitSHA, err)
				}
				if isoRef, rErr := buildIsolatedBundleFetchRef(req.SwarmID, req.TaskName, req.Generation); rErr == nil && isoRef != "" {
					if uLock, lErr := lockGitCommonDir(ctx, mountDir); lErr == nil {
						_, _ = runHardenedGit(ctx, mountDir, "update-ref", "-d", "--", isoRef)
						uLock()
					}
				}
			}
		}
		headSHA, err := resolveCommitSHA(ctx, mountDir, "HEAD")
		if err != nil {
			rollback()
			return nil, fmt.Errorf("resolve final HEAD for mount %q: %w", normMounts[i], err)
		}
		applied.Mounts[len(applied.Mounts)-1].CommitSHA = headSHA
	}

	if wsRoot != "" && !req.SkipGoWork {
		var goModDirs []string
		hasLocalReplace := false
		for _, m := range applied.Mounts {
			goModPath := filepath.Join(m.MountDir, "go.mod")
			if st, err := os.Stat(goModPath); err == nil && !st.IsDir() {
				goModDirs = append(goModDirs, m.MountDir)
				if parsed, pErr := parseGoModInfo(goModPath); pErr == nil && len(parsed.localReplaces) > 0 {
					hasLocalReplace = true
				}
			}
		}
		if len(goModDirs) > 0 && (req.WriteGoWork || len(goModDirs) >= 2 || len(req.ExtraReplaces) > 0 || hasLocalReplace) {
			res, err := WriteTransientGoWork(wsRoot, goModDirs, req.ExtraReplaces)
			if err != nil {
				rollback()
				return nil, fmt.Errorf("write transient go.work: %w", err)
			}
			applied.GoWorkPath = res.GoWorkPath
		}
	}
	return applied, nil
}

// CleanupAppliedMultiRepoWorktrees removes detached git worktrees and transient go.work
// artifacts materialized by ApplyMultiRepoCodeSync without mutating base checkouts.
func CleanupAppliedMultiRepoWorktrees(applied *AppliedMultiRepoCodeSync) {
	if applied == nil {
		return
	}
	cleanCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	for _, m := range applied.Mounts {
		if !m.Worktree || strings.TrimSpace(m.MountDir) == "" {
			continue
		}
		wtPath := filepath.Clean(m.MountDir)
		baseRepo := strings.TrimSpace(m.BaseRepoDir)
		if m.Backend == worktree.BackendOverlay {
			var lockFn func(context.Context) (func(), error)
			if baseRepo != "" {
				lockFn = func(lctx context.Context) (func(), error) {
					return lockGitCommonDir(lctx, baseRepo)
				}
			}
			_ = worktree.TeardownOverlayGitWorktree(cleanCtx, worktree.TeardownOverlayWorktreeRequest{
				BaseRepoDir:      baseRepo,
				SlotDir:          m.OverlaySlotDir,
				MergedDir:        wtPath,
				GitFlags:         worktree.UntrustedGitFlags,
				LockCommonGitDir: lockFn,
				ReleaseBase:      m.ReleaseBase,
			})
			continue
		}
		if baseRepo != "" {
			if unlock, err := lockGitCommonDir(cleanCtx, baseRepo); err == nil {
				if _, rErr := runHardenedGit(cleanCtx, baseRepo, "worktree", "remove", "--force", "--", wtPath); rErr != nil {
					_ = os.RemoveAll(wtPath)
					_, _ = runHardenedGit(cleanCtx, baseRepo, "worktree", "prune")
				}
				unlock()
			} else {
				_ = os.RemoveAll(wtPath)
			}
		} else {
			_ = os.RemoveAll(wtPath)
		}
	}
	if strings.TrimSpace(applied.WorkspaceRoot) != "" {
		_ = os.Remove(filepath.Join(filepath.Dir(filepath.Clean(applied.WorkspaceRoot)), "overlay-slots"))
	}
	if strings.TrimSpace(applied.GoWorkPath) != "" {
		_ = os.Remove(applied.GoWorkPath)
		_ = os.Remove(applied.GoWorkPath + ".sum")
	}
	if wsRoot := strings.TrimSpace(applied.WorkspaceRoot); wsRoot != "" {
		_ = os.Remove(filepath.Join(wsRoot, "go.work"))
		_ = os.Remove(filepath.Join(wsRoot, "go.work.sum"))
		_ = os.Remove(wsRoot)
		_ = os.Remove(filepath.Dir(wsRoot))
	}
}
