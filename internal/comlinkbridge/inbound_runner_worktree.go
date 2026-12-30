package comlinkbridge

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

type remoteTaskWorktree struct {
	repoDir             string
	repoFP              string
	path                string
	wsRoot              string
	uri                 string
	wsURIs              []string
	baseSHA             string
	gen                 int
	goCacheDir          string
	goWorkPath          string
	backend             string
	overlaySlotDir      string
	releaseBase         func()
	readOnly            bool
	releaseRO           func()
	mounts              []AppliedMultiRepoMount
	childRepoPrefix     string
	fromMultiRepoParent bool
	scopedPaths         []string
	diffBundle          *swarm.ReviewDiffBundle
	// seedRef / seedGen are set when this writable worktree was pre-seeded at baseSHA from the
	// prior deliverable refs/nectere/<swarm>/<task>/g<seedGen>/out (gen+1 rework dispatch).
	seedRef string
	seedGen int
}

func resolveInboundMultiRepoScope(ctx context.Context, op remoteOpMessage, spec *CodeSyncSpec, baseRepoDir, baseRepoFP string) (childPrefix string, fromMultiRepo bool, strippedScoped []string) {
	if spec != nil && (spec.FromMultiRepoParent || strings.TrimSpace(spec.ChildRepoPrefix) != "") {
		fromMultiRepo = true
		childPrefix = sanitizeChildRepoPrefix(spec.ChildRepoPrefix)
		if childPrefix == "" && strings.TrimSpace(spec.RelMount) != "" {
			childPrefix = sanitizeChildRepoPrefix(spec.RelMount)
		}
		if childPrefix == "" && strings.TrimSpace(baseRepoDir) != "" {
			childPrefix = sanitizeChildRepoPrefix(filepath.Base(filepath.Clean(baseRepoDir)))
		}
	} else if len(op.OwnedPaths) > 0 && len(op.WorkspaceURIs) > 0 && strings.TrimSpace(baseRepoFP) != "" {
		if pfx, ok := resolveChildRepoPrefixFromURIs(ctx, op.WorkspaceURIs, baseRepoFP); ok {
			fromMultiRepo = true
			childPrefix = pfx
		}
	}
	if fromMultiRepo && len(op.OwnedPaths) > 0 && childPrefix != "" {
		strippedScoped = stripChildRepoScopedPaths(op.OwnedPaths, childPrefix)
	} else if len(op.OwnedPaths) > 0 {
		strippedScoped, _ = sanitizeSyncScopedPaths(op.OwnedPaths)
	}
	return childPrefix, fromMultiRepo, strippedScoped
}

func formatZeroMatchDirtyWarning(dirtyFiles, scopedPaths []string, childPrefix string) string {
	const maxListed = 5
	shownDirty := dirtyFiles
	dirtySuffix := ""
	if len(shownDirty) > maxListed {
		dirtySuffix = fmt.Sprintf(", +%d more", len(shownDirty)-maxListed)
		shownDirty = shownDirty[:maxListed]
	}
	scopeDesc := "(none for this repo)"
	if len(scopedPaths) > 0 {
		scopeDesc = strings.Join(scopedPaths, ", ")
	}
	if childPrefix != "" {
		return fmt.Sprintf("reverse code_sync skipped: worktree has %d dirty non-excluded file(s) [%s%s] matching 0 of scoped_paths [%s] (child_repo_prefix=%q)",
			len(dirtyFiles), strings.Join(shownDirty, ", "), dirtySuffix, scopeDesc, childPrefix)
	}
	return fmt.Sprintf("reverse code_sync skipped: worktree has %d dirty non-excluded file(s) [%s%s] matching 0 of scoped_paths [%s]",
		len(dirtyFiles), strings.Join(shownDirty, ", "), dirtySuffix, scopeDesc)
}

// inboundTaskSeed extracts validated gen+1 seed provenance from an incoming task_dispatch
// CodeSyncSpec. It returns ("", 0) for read-only tasks, unseeded specs, and any spec whose
// seed_ref is not exactly this task's strictly-prior g<prev>/out ref, so only regex-constrained
// components ever reach the worker prompt.
func inboundTaskSeed(op remoteOpMessage, spec *CodeSyncSpec, gen int) (seedRef string, seedGen int) {
	if op.ReadOnly || spec == nil || strings.TrimSpace(spec.SeedRef) == "" || spec.SeedGeneration < 1 {
		return "", 0
	}
	if spec.Mode == "" || spec.Mode == CodeSyncModeNone || ValidateGitSHA(spec.CommitSHA) != nil {
		return "", 0
	}
	if err := ValidateCodeSyncSeed(*spec, op.SwarmID, op.TaskName, gen); err != nil {
		return "", 0
	}
	return spec.SeedRef, spec.SeedGeneration
}

func (w *remoteTaskWorktree) envVars() []string {
	if w == nil {
		return nil
	}
	var env []string
	if strings.TrimSpace(w.goCacheDir) != "" {
		env = append(env, EnvRemoteGoCache+"="+w.goCacheDir, "GOCACHE="+w.goCacheDir)
	}
	if strings.TrimSpace(w.goWorkPath) != "" {
		env = append(env, "GOWORK="+w.goWorkPath)
	}
	return env
}

// remoteRepoBundle couples one incoming CodeSyncSpec with optional preloaded git_bundle bytes.
type remoteRepoBundle struct {
	Spec        CodeSyncSpec
	BundleBytes []byte
	PreloadErr  error
}

func resolveLocalGitRepoDir(ctx context.Context, rawDir string) (topLevel, repoFP string) {
	localPath := workspaceURIToLocalPath(rawDir)
	if localPath == "" {
		return "", ""
	}
	st, err := os.Stat(localPath)
	if err != nil || !st.IsDir() {
		return "", ""
	}
	top, _, _, _, fp, err := worktree.RepoIdentity(ctx, localPath)
	if err != nil || strings.TrimSpace(top) == "" || strings.TrimSpace(fp) == "" {
		return "", ""
	}
	return filepath.Clean(top), strings.TrimSpace(fp)
}

func resolveLocalGitRepoFromURIsMatchingFP(ctx context.Context, wsURIs []string, wantFP string) (repoDir, repoFP string) {
	wantFP = strings.TrimSpace(wantFP)
	var firstDir, firstFP string
	for _, raw := range wsURIs {
		dir, fp := resolveLocalGitRepoDir(ctx, raw)
		if dir == "" {
			if wantFP == "" {
				continue
			}
			localPath := workspaceURIToLocalPath(raw)
			if localPath == "" {
				continue
			}
			children, cErr := worktree.DiscoverChildGitRepos(localPath)
			if cErr != nil || len(children) == 0 {
				continue
			}
			for _, child := range children {
				if ctx != nil && ctx.Err() != nil {
					return "", ""
				}
				if cDir, cFP := resolveLocalGitRepoDir(ctx, filepath.Join(localPath, child)); cDir != "" && cFP == wantFP {
					return cDir, cFP
				}
			}
			continue
		}
		if wantFP != "" && fp == wantFP {
			return dir, fp
		}
		if firstDir == "" {
			firstDir, firstFP = dir, fp
		}
	}
	if wantFP != "" {
		return "", ""
	}
	return firstDir, firstFP
}

func (h *InboundDaemonHandler) resolveInboundRepoForSpec(ctx context.Context, swarmID, taskName string, cs *CodeSyncSpec, workspaceURIs []string, allowFallback bool) (repoDir, repoFP string) {
	wantFP := ""
	if cs != nil {
		wantFP = strings.TrimSpace(cs.RepoFingerprint)
	}
	configured := h.resolveRepoDir(swarmID, taskName, "", "", cs)
	var cfgDir, cfgFP string
	if configured != "" {
		cfgDir, cfgFP = resolveLocalGitRepoDir(ctx, configured)
	}
	if wantFP != "" {
		if cfgDir != "" && cfgFP == wantFP {
			return cfgDir, cfgFP
		}
		if dir, fp := resolveLocalGitRepoFromURIsMatchingFP(ctx, workspaceURIs, wantFP); dir != "" {
			return dir, fp
		}
		if swarmDir := h.resolveRepoDirForSwarm(ctx, swarmID, taskName, "", "", cs); swarmDir != "" {
			if dir, fp := resolveLocalGitRepoDir(ctx, swarmDir); dir != "" && fp == wantFP {
				return dir, fp
			}
		}
		if probedDir := h.resolveRepoDirForProbe(ctx, wantFP, workspaceURIs); probedDir != "" {
			if dir, fp := resolveLocalGitRepoDir(ctx, probedDir); dir != "" && fp == wantFP {
				return dir, fp
			}
		}
		if !allowFallback {
			return "", ""
		}
		if cfgDir != "" {
			return cfgDir, cfgFP
		}
		return resolveLocalGitRepoFromURIsMatchingFP(ctx, workspaceURIs, "")
	}
	if cfgDir != "" {
		return cfgDir, cfgFP
	}
	return resolveLocalGitRepoFromURIsMatchingFP(ctx, workspaceURIs, "")
}

func (h *InboundDaemonHandler) resolveInboundTaskGitRepo(ctx context.Context, op remoteOpMessage) (repoDir, repoFP string) {
	return h.resolveInboundRepoForSpec(ctx, op.SwarmID, op.TaskName, op.CodeSync, op.WorkspaceURIs, true)
}

func collectSiblingGoReplacesFromURIs(wtPath string, wsURIs []string) map[string]string {
	goModPath := filepath.Join(wtPath, "go.mod")
	parsed, err := parseGoModInfo(goModPath)
	if err != nil || len(parsed.localReplaces) == 0 {
		return nil
	}
	needMods := make(map[string]struct{}, len(parsed.localReplaces))
	for _, rep := range parsed.localReplaces {
		if rep.oldMod != "" && rep.oldMod != parsed.modulePath {
			needMods[rep.oldMod] = struct{}{}
		}
	}
	if len(needMods) == 0 {
		return nil
	}
	replaces := make(map[string]string)
	for _, rawURI := range wsURIs {
		localDir := workspaceURIToLocalPath(rawURI)
		if localDir == "" {
			continue
		}
		absDir, aErr := filepath.Abs(localDir)
		if aErr != nil {
			continue
		}
		absDir = filepath.Clean(absDir)
		if absDir == filepath.Clean(wtPath) {
			continue
		}
		sibMod, sErr := parseGoModInfo(filepath.Join(absDir, "go.mod"))
		if sErr != nil || sibMod.modulePath == "" {
			continue
		}
		if _, wanted := needMods[sibMod.modulePath]; wanted {
			replaces[sibMod.modulePath] = absDir
		}
	}
	if len(replaces) == 0 {
		return nil
	}
	return replaces
}

func (h *InboundDaemonHandler) acquireSharedROWorktrees(
	ctx context.Context,
	meta InboundMessageContext,
	op remoteOpMessage,
	bundles []remoteRepoBundle,
) (*remoteTaskWorktree, error) {
	gen := int(op.Generation)
	if gen <= 0 {
		gen = 1
	}
	roCache := h.getROWorktreeCache()
	if roCache == nil {
		return nil, errors.New("comlinkbridge: ro-cache unavailable")
	}

	// Normalize bundle list (include op.CodeSync if bundles was not populated).
	workBundles := bundles
	if len(workBundles) == 0 && op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone {
		workBundles = []remoteRepoBundle{{Spec: *op.CodeSync}}
	}
	if len(workBundles) == 0 {
		return nil, nil
	}

	var (
		releases []func()
		mounts   []AppliedMultiRepoMount
		wsURIs   []string
	)
	releaseAll := func() {
		for _, fn := range releases {
			if fn != nil {
				fn()
			}
		}
	}

	multi := len(workBundles) > 1 || (len(workBundles) == 1 && strings.TrimSpace(workBundles[0].Spec.RelMount) != "")
	for i, b := range workBundles {
		if b.PreloadErr != nil {
			releaseAll()
			return nil, fmt.Errorf("remote read-only code_sync transfer failed: %w", b.PreloadErr)
		}
		if b.Spec.Mode == "" || b.Spec.Mode == CodeSyncModeNone {
			continue
		}
		baseRepoDir, baseRepoFP, alreadyImported, rErr := h.resolveOrBootstrapInboundRepo(ctx, meta, op, gen, b.Spec, b.BundleBytes, false, !multi)
		if rErr != nil {
			releaseAll()
			return nil, fmt.Errorf("remote read-only code_sync entry[%d] (fp=%q): %w", i, b.Spec.RepoFingerprint, rErr)
		}
		if baseRepoDir == "" {
			releaseAll()
			return nil, fmt.Errorf("remote read-only code_sync entry[%d] (fp=%q): no matching local git repository found on worker host", i, b.Spec.RepoFingerprint)
		}
		if wantFP := strings.TrimSpace(b.Spec.RepoFingerprint); wantFP != "" && baseRepoFP != "" && baseRepoFP != wantFP {
			releaseAll()
			return nil, fmt.Errorf("remote read-only code_sync repo fingerprint mismatch: local=%s incoming=%s", baseRepoFP, wantFP)
		}
		if !alreadyImported {
			if err := h.ensureInboundCommitReady(ctx, baseRepoDir, baseRepoFP, op, gen, b.Spec, b.BundleBytes); err != nil {
				releaseAll()
				return nil, err
			}
		}
		roDir, rel, err := roCache.Acquire(ctx, baseRepoDir, baseRepoFP, b.Spec.CommitSHA)
		if err != nil {
			releaseAll()
			return nil, err
		}
		releases = append(releases, rel)
		absRO := roDir
		if abs, aErr := filepath.Abs(roDir); aErr == nil {
			absRO = filepath.Clean(abs)
		}
		wsURIs = append(wsURIs, "file://"+absRO)
		relMount := strings.TrimSpace(b.Spec.RelMount)
		if relMount == "" {
			relMount = filepath.Base(baseRepoDir)
		}
		mounts = append(mounts, AppliedMultiRepoMount{
			RelMount:            relMount,
			BaseRepoDir:         baseRepoDir,
			MountDir:            absRO,
			RepoFP:              baseRepoFP,
			CommitSHA:           b.Spec.CommitSHA,
			ChildRepoPrefix:     sanitizeChildRepoPrefix(b.Spec.ChildRepoPrefix),
			FromMultiRepoParent: b.Spec.FromMultiRepoParent,
			Worktree:            true,
			Backend:             "ro-cache",
		})
	}
	if len(mounts) == 0 {
		releaseAll()
		return nil, nil
	}

	primary := mounts[0]
	if op.CodeSync != nil && strings.TrimSpace(op.CodeSync.RepoFingerprint) != "" {
		for _, m := range mounts {
			if m.RepoFP == strings.TrimSpace(op.CodeSync.RepoFingerprint) {
				primary = m
				break
			}
		}
	}
	goCacheDir := ensureRemoteGoCacheDir(primary.RepoFP)

	var goWorkPath string
	var goModDirs []string
	for _, m := range mounts {
		if st, err := os.Stat(filepath.Join(m.MountDir, "go.mod")); err == nil && !st.IsDir() {
			goModDirs = append(goModDirs, m.MountDir)
		}
	}
	extraReplaces := collectSiblingGoReplacesFromURIs(primary.MountDir, op.WorkspaceURIs)
	if len(goModDirs) >= 2 || len(extraReplaces) > 0 {
		safeSwarm := sanitizeIDToken(op.SwarmID)
		safeTask := sanitizeIDToken(op.TaskName)
		goWorkDir := filepath.Join(h.remoteWorktreesBaseDir(), safeSwarm, fmt.Sprintf("%s-g%d-%s-ro-gowork", safeTask, gen, generateRandomHex(6)))
		if res, gwErr := WriteTransientGoWork(goWorkDir, goModDirs, extraReplaces); gwErr == nil {
			goWorkPath = res.GoWorkPath
			_ = h.registerActiveWorktree("", res.GoWorkPath)
			_ = h.registerActiveWorktree("", res.GoWorkPath+".sum")
		}
	}

	var combinedOnce sync.Once
	combinedRelease := func() {
		combinedOnce.Do(releaseAll)
	}
	var primarySpec *CodeSyncSpec
	for i := range workBundles {
		if workBundles[i].Spec.RepoFingerprint == primary.RepoFP || primarySpec == nil {
			primarySpec = &workBundles[i].Spec
			if workBundles[i].Spec.RepoFingerprint == primary.RepoFP {
				break
			}
		}
	}
	if primarySpec == nil {
		primarySpec = op.CodeSync
	}
	childPrefix, fromMultiRepo, strippedScoped := resolveInboundMultiRepoScope(ctx, op, primarySpec, primary.BaseRepoDir, primary.RepoFP)
	wt := &remoteTaskWorktree{
		repoDir:             primary.BaseRepoDir,
		repoFP:              primary.RepoFP,
		path:                primary.MountDir,
		uri:                 "file://" + primary.MountDir,
		wsURIs:              wsURIs,
		baseSHA:             primary.CommitSHA,
		gen:                 gen,
		goCacheDir:          goCacheDir,
		goWorkPath:          goWorkPath,
		backend:             "ro-cache",
		readOnly:            true,
		releaseRO:           combinedRelease,
		childRepoPrefix:     childPrefix,
		fromMultiRepoParent: fromMultiRepo,
		scopedPaths:         strippedScoped,
	}
	if multi {
		wt.mounts = mounts
	}
	return wt, nil
}

func (h *InboundDaemonHandler) unpackRemoteTaskWorktrees(
	ctx context.Context,
	op remoteOpMessage,
	bundles []remoteRepoBundle,
) (*remoteTaskWorktree, error) {
	return h.unpackRemoteTaskWorktreesForPeer(ctx, InboundMessageContext{}, op, bundles)
}

func (h *InboundDaemonHandler) unpackRemoteTaskWorktreesForPeer(
	ctx context.Context,
	meta InboundMessageContext,
	op remoteOpMessage,
	bundles []remoteRepoBundle,
) (*remoteTaskWorktree, error) {
	hasIncoming := len(bundles) > 0 || (op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone)
	if op.ReadOnly && hasIncoming {
		return h.acquireSharedROWorktrees(ctx, meta, op, bundles)
	}
	if len(bundles) > 1 || (len(bundles) == 1 && strings.TrimSpace(bundles[0].Spec.RelMount) != "") {
		return h.createRemoteMultiRepoWorktree(ctx, meta, op, bundles)
	}
	var bundleBytes []byte
	if len(bundles) == 1 {
		if bundles[0].PreloadErr != nil {
			return nil, fmt.Errorf("remote worker code_sync transfer failed: %w", bundles[0].PreloadErr)
		}
		bundleBytes = bundles[0].BundleBytes
		if op.CodeSync == nil {
			specCopy := bundles[0].Spec
			op.CodeSync = &specCopy
		}
	}
	hasIncomingCS := op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone
	gen := int(op.Generation)
	if gen <= 0 {
		gen = 1
	}
	var (
		baseRepoDir     string
		baseRepoFP      string
		alreadyImported bool
		rErr            error
	)
	if hasIncomingCS {
		baseRepoDir, baseRepoFP, alreadyImported, rErr = h.resolveOrBootstrapInboundRepo(ctx, meta, op, gen, *op.CodeSync, bundleBytes, false, true)
		if rErr != nil {
			return nil, fmt.Errorf("remote worker task code_sync: %w", rErr)
		}
	} else {
		baseRepoDir, baseRepoFP = h.resolveInboundTaskGitRepo(ctx, op)
	}
	if baseRepoDir == "" {
		if hasIncomingCS {
			return nil, errors.New("remote worker task carried code_sync but no matching local git repository was found on worker host")
		}
		return nil, nil
	}
	if hasIncomingCS && strings.TrimSpace(op.CodeSync.RepoFingerprint) != "" && baseRepoFP != "" && strings.TrimSpace(op.CodeSync.RepoFingerprint) != baseRepoFP {
		return nil, fmt.Errorf("remote worker code_sync repo fingerprint mismatch: local=%s incoming=%s", baseRepoFP, op.CodeSync.RepoFingerprint)
	}
	if alreadyImported && op.CodeSync != nil && strings.TrimSpace(op.CodeSync.Mode) == CodeSyncModeGitBundle {
		specCopy := *op.CodeSync
		specCopy.TransferID = ""
		op.CodeSync = &specCopy
		bundleBytes = nil
	}
	return h.createRemoteTaskWorktree(ctx, baseRepoDir, baseRepoFP, op, bundleBytes)
}

func (h *InboundDaemonHandler) createRemoteMultiRepoWorktree(
	ctx context.Context,
	meta InboundMessageContext,
	op remoteOpMessage,
	bundles []remoteRepoBundle,
) (*remoteTaskWorktree, error) {
	if len(bundles) == 0 {
		return nil, nil
	}
	gen := int(op.Generation)
	if gen <= 0 {
		gen = 1
	}
	entries := make([]MultiRepoApplyEntry, 0, len(bundles))
	for i, b := range bundles {
		if b.PreloadErr != nil {
			return nil, fmt.Errorf("multi-repo entry[%d] code_sync transfer failed: %w", i, b.PreloadErr)
		}
		baseRepoDir, baseRepoFP, alreadyImported, rErr := h.resolveOrBootstrapInboundRepo(ctx, meta, op, gen, b.Spec, b.BundleBytes, false, false)
		if rErr != nil {
			return nil, fmt.Errorf("multi-repo entry[%d] (fp=%q mount=%q): %w", i, b.Spec.RepoFingerprint, b.Spec.RelMount, rErr)
		}
		if baseRepoDir == "" {
			return nil, fmt.Errorf("multi-repo entry[%d] (fp=%q mount=%q): no matching local git repository found on worker host",
				i, b.Spec.RepoFingerprint, b.Spec.RelMount)
		}
		if wantFP := strings.TrimSpace(b.Spec.RepoFingerprint); wantFP != "" && baseRepoFP != wantFP {
			return nil, fmt.Errorf("multi-repo entry[%d] repo fingerprint mismatch: local=%s incoming=%s", i, baseRepoFP, wantFP)
		}
		specCopy := b.Spec
		bundleCopy := b.BundleBytes
		if !alreadyImported && h.isManagedBootstrapRepo(baseRepoDir) && ValidateGitSHA(specCopy.CommitSHA) == nil {
			if got, cErr := resolveCommitSHA(ctx, baseRepoDir, specCopy.CommitSHA); cErr == nil && got == specCopy.CommitSHA {
				alreadyImported = true
			}
		}
		if alreadyImported && strings.TrimSpace(specCopy.Mode) == CodeSyncModeGitBundle {
			specCopy.TransferID = ""
			bundleCopy = nil
		}
		entries = append(entries, MultiRepoApplyEntry{
			RelMount:       specCopy.RelMount,
			RepoDir:        baseRepoDir,
			Spec:           specCopy,
			BundleBytes:    bundleCopy,
			MaxBundleBytes: h.maxTransferBytes,
			LocalGitRemote: h.gitRemote,
		})
	}

	safeSwarm := sanitizeIDToken(op.SwarmID)
	safeTask := sanitizeIDToken(op.TaskName)
	nonce := generateRandomHex(6)
	wsRoot := filepath.Join(h.remoteWorktreesBaseDir(), safeSwarm, fmt.Sprintf("%s-g%d-%s", safeTask, gen, nonce), "ws")

	applied, err := ApplyMultiRepoCodeSync(ctx, ApplyMultiRepoCodeSyncRequest{
		WorkspaceRoot:    wsRoot,
		SwarmID:          op.SwarmID,
		TaskName:         op.TaskName,
		Generation:       gen,
		Entries:          entries,
		WriteGoWork:      true,
		OverlayBaseCache: h.getOverlayBaseCache(),
		BackendMode:      worktree.ResolveBackendMode(),
	})
	if err != nil {
		return nil, err
	}
	for _, m := range applied.Mounts {
		h.advanceManagedBootstrapTip(ctx, m.BaseRepoDir, m.RepoFP, m.CommitSHA)
	}
	for i, m := range applied.Mounts {
		if !h.registerActiveWorktreeEntry(activeRemoteWorktree{
			repoDir:     m.BaseRepoDir,
			wtPath:      m.MountDir,
			backend:     m.Backend,
			slotDir:     m.OverlaySlotDir,
			releaseBase: m.ReleaseBase,
		}) {
			for j := 0; j < i; j++ {
				h.mu.Lock()
				delete(h.activeWorktrees, applied.Mounts[j].MountDir)
				h.mu.Unlock()
			}
			CleanupAppliedMultiRepoWorktrees(applied)
			return nil, context.Canceled
		}
	}
	if applied.GoWorkPath != "" {
		_ = h.registerActiveWorktree("", applied.GoWorkPath)
		_ = h.registerActiveWorktree("", applied.GoWorkPath+".sum")
	}

	primary := applied.Mounts[0]
	if op.CodeSync != nil && strings.TrimSpace(op.CodeSync.RepoFingerprint) != "" {
		for _, m := range applied.Mounts {
			if m.RepoFP == strings.TrimSpace(op.CodeSync.RepoFingerprint) {
				primary = m
				break
			}
		}
	}
	wsURIs := make([]string, 0, len(applied.Mounts))
	for _, m := range applied.Mounts {
		wsURIs = append(wsURIs, "file://"+m.MountDir)
	}
	goCacheDir := ensureRemoteGoCacheDir(primary.RepoFP)
	var seedRef string
	var seedGen int
	var primarySpec *CodeSyncSpec
	for i := range bundles {
		spec := &bundles[i].Spec
		if spec.CommitSHA == primary.CommitSHA && (spec.RepoFingerprint == "" || spec.RepoFingerprint == primary.RepoFP) {
			seedRef, seedGen = inboundTaskSeed(op, spec, gen)
			primarySpec = spec
			break
		}
	}
	if primarySpec == nil {
		primarySpec = op.CodeSync
	}
	childPrefix, fromMultiRepo, strippedScoped := resolveInboundMultiRepoScope(ctx, op, primarySpec, primary.BaseRepoDir, primary.RepoFP)
	return &remoteTaskWorktree{
		repoDir:             primary.BaseRepoDir,
		repoFP:              primary.RepoFP,
		path:                primary.MountDir,
		wsRoot:              wsRoot,
		uri:                 "file://" + primary.MountDir,
		wsURIs:              wsURIs,
		baseSHA:             primary.CommitSHA,
		gen:                 gen,
		goCacheDir:          goCacheDir,
		goWorkPath:          applied.GoWorkPath,
		mounts:              applied.Mounts,
		childRepoPrefix:     childPrefix,
		fromMultiRepoParent: fromMultiRepo,
		scopedPaths:         strippedScoped,
		seedRef:             seedRef,
		seedGen:             seedGen,
	}, nil
}

func (h *InboundDaemonHandler) createRemoteTaskWorktree(
	ctx context.Context,
	baseRepoDir, baseRepoFP string,
	op remoteOpMessage,
	codeSyncBundle []byte,
) (*remoteTaskWorktree, error) {
	gen := int(op.Generation)
	if gen <= 0 {
		gen = 1
	}
	safeSwarm := sanitizeIDToken(op.SwarmID)
	safeTask := sanitizeIDToken(op.TaskName)
	nonce := generateRandomHex(6)
	wtRoot := filepath.Join(h.remoteWorktreesBaseDir(), safeSwarm, fmt.Sprintf("%s-g%d-%s", safeTask, gen, nonce))

	hasIncomingCS := op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone
	targetSHA := ""
	var isoRefToClean string
	if hasIncomingCS {
		if err := h.ensureInboundCommitReady(ctx, baseRepoDir, baseRepoFP, op, gen, *op.CodeSync, codeSyncBundle); err != nil {
			return nil, err
		}
		targetSHA = op.CodeSync.CommitSHA
		if isoRef, rErr := buildIsolatedBundleFetchRef(op.SwarmID, op.TaskName, gen); rErr == nil {
			isoRefToClean = isoRef
		}
	} else {
		var err error
		targetSHA, err = resolveCommitSHA(ctx, baseRepoDir, "HEAD")
		if err != nil {
			return nil, fmt.Errorf("resolve base repo HEAD: %w", err)
		}
	}
	cleanupIsoRef := func() {
		if isoRefToClean == "" {
			return
		}
		if uLock, lErr := lockGitCommonDir(ctx, baseRepoDir); lErr == nil {
			_, _ = runHardenedGit(ctx, baseRepoDir, "update-ref", "-d", "--", isoRefToClean)
			uLock()
		}
	}

	var (
		workPath       string
		backendUsed    = worktree.BackendWorktree
		overlaySlotDir string
		releaseBase    func()
	)
	backendMode := worktree.ResolveBackendMode()
	if backendMode != worktree.BackendWorktree {
		ovRes, ovErr := worktree.ProvisionOverlayGitWorktree(ctx, worktree.ProvisionOverlayWorktreeRequest{
			BaseRepoDir:   baseRepoDir,
			RepoFP:        baseRepoFP,
			CommitSHA:     targetSHA,
			SlotDir:       wtRoot,
			GitFlags:      worktree.UntrustedGitFlags,
			AllowSymlinks: false,
			LockCommonGitDir: func(lctx context.Context) (func(), error) {
				return lockGitCommonDir(lctx, baseRepoDir)
			},
			BaseCache: h.getOverlayBaseCache(),
		})
		if ovErr == nil {
			cleanupIsoRef()
			if !h.registerActiveWorktreeEntry(activeRemoteWorktree{
				repoDir:     baseRepoDir,
				wtPath:      ovRes.MergedDir,
				backend:     worktree.BackendOverlay,
				slotDir:     ovRes.SlotDir,
				releaseBase: ovRes.ReleaseBase,
			}) {
				cleanupRemoteWorktreeRecord(activeRemoteWorktree{
					repoDir:     baseRepoDir,
					wtPath:      ovRes.MergedDir,
					backend:     worktree.BackendOverlay,
					slotDir:     ovRes.SlotDir,
					releaseBase: ovRes.ReleaseBase,
				})
				return nil, context.Canceled
			}
			workPath = ovRes.MergedDir
			backendUsed = worktree.BackendOverlay
			overlaySlotDir = ovRes.SlotDir
			releaseBase = ovRes.ReleaseBase
		} else if backendMode == worktree.BackendOverlay {
			cleanupIsoRef()
			return nil, fmt.Errorf("provision fuse-overlayfs worktree (mode=overlay): %w", ovErr)
		} else {
			log.Printf("[comlinkbridge/overlay] falling back to git worktree (swarm=%s task=%s): %v", op.SwarmID, op.TaskName, ovErr)
		}
	}

	if workPath == "" {
		unlock, err := lockGitCommonDir(ctx, baseRepoDir)
		if err != nil {
			cleanupIsoRef()
			return nil, fmt.Errorf("lock remote repo git dir: %w", err)
		}
		if err = os.MkdirAll(filepath.Dir(wtRoot), 0o700); err == nil {
			_, err = runHardenedGit(ctx, baseRepoDir, "worktree", "add", "--detach", "--", wtRoot, targetSHA)
		}
		unlock()
		cleanupIsoRef()
		if err != nil {
			_ = os.RemoveAll(wtRoot)
			return nil, fmt.Errorf("create isolated detached worktree: %w", err)
		}
		if !h.registerActiveWorktree(baseRepoDir, wtRoot) {
			cleanupRemoteWorktree(baseRepoDir, wtRoot)
			return nil, context.Canceled
		}
		resolvedHead, err := resolveCommitSHA(ctx, wtRoot, "HEAD")
		if err != nil || resolvedHead != targetSHA {
			h.removeActiveWorktree(wtRoot)
			return nil, fmt.Errorf("verify isolated worktree HEAD=%s (want %s): %v", resolvedHead, targetSHA, err)
		}
		workPath = wtRoot
	}

	absWT := workPath
	if abs, aErr := filepath.Abs(workPath); aErr == nil {
		absWT = filepath.Clean(abs)
	}
	goCacheDir := ensureRemoteGoCacheDir(baseRepoFP)

	var goWorkPath string
	if extraReplaces := collectSiblingGoReplacesFromURIs(absWT, op.WorkspaceURIs); len(extraReplaces) > 0 {
		goWorkDir := wtRoot + "-gowork"
		if res, gwErr := WriteTransientGoWork(goWorkDir, []string{absWT}, extraReplaces); gwErr == nil {
			goWorkPath = res.GoWorkPath
			_ = h.registerActiveWorktree("", res.GoWorkPath)
			_ = h.registerActiveWorktree("", res.GoWorkPath+".sum")
		}
	}

	// A gen+1 dispatch seeded from the prior deliverable (TargetRev = g<prev>/out) lands here with
	// targetSHA == that deliverable commit: the detached worktree (or overlay upper layer) is a
	// normal writable checkout, so the worker can patch incrementally and `git commit` on top;
	// reverse code_sync then bundles only <seed>..HEAD back to the parent.
	var seedRef string
	var seedGen int
	if hasIncomingCS {
		if seedRef, seedGen = inboundTaskSeed(op, op.CodeSync, gen); seedRef != "" {
			log.Printf("[comlinkbridge/inbound_runner] worktree pre-seeded from g%d/out (%s) (swarm=%s task=%s gen=%d backend=%s)",
				seedGen, shortSeedSHA(targetSHA), op.SwarmID, op.TaskName, gen, backendUsed)
		}
	}

	childPrefix, fromMultiRepo, strippedScoped := resolveInboundMultiRepoScope(ctx, op, op.CodeSync, baseRepoDir, baseRepoFP)
	return &remoteTaskWorktree{
		repoDir:             baseRepoDir,
		repoFP:              baseRepoFP,
		path:                workPath,
		uri:                 "file://" + absWT,
		wsURIs:              []string{"file://" + absWT},
		baseSHA:             targetSHA,
		gen:                 gen,
		goCacheDir:          goCacheDir,
		goWorkPath:          goWorkPath,
		backend:             backendUsed,
		overlaySlotDir:      overlaySlotDir,
		releaseBase:         releaseBase,
		childRepoPrefix:     childPrefix,
		fromMultiRepoParent: fromMultiRepo,
		scopedPaths:         strippedScoped,
		seedRef:             seedRef,
		seedGen:             seedGen,
	}, nil
}

func (h *InboundDaemonHandler) captureRemoteTaskReverseCodeSync(
	ctx context.Context,
	meta InboundMessageContext,
	op remoteOpMessage,
	wt *remoteTaskWorktree,
) (*PreparedCodeSync, string, error) {
	if wt == nil || strings.TrimSpace(wt.path) == "" {
		return nil, "", nil
	}
	dirty, err := IsWorktreeDirty(ctx, wt.path)
	if err != nil {
		return nil, "", fmt.Errorf("inspect isolated worktree dirty state: %w", err)
	}
	headSHA, err := resolveCommitSHA(ctx, wt.path, "HEAD")
	if err != nil {
		return nil, "", fmt.Errorf("resolve isolated worktree HEAD: %w", err)
	}
	if !dirty && headSHA == wt.baseSHA {
		return nil, "", nil
	}

	maxTips := MaxRepoSyncTipsFromEnv()
	seenTips := make(map[string]struct{}, maxTips)
	peerTips := make([]string, 0, maxTips)
	addTip := func(sha string) {
		sha = strings.TrimSpace(sha)
		if sha == "" || len(peerTips) >= maxTips || ValidateGitSHA(sha) != nil {
			return
		}
		if _, dup := seenTips[sha]; dup {
			return
		}
		seenTips[sha] = struct{}{}
		peerTips = append(peerTips, sha)
	}
	if h.fed != nil && wt.repoFP != "" && strings.TrimSpace(meta.PeerNumber) != "" {
		probeCtx, probeCancel := context.WithTimeout(ctx, defaultRepoSyncProbeTimeout)
		probedTips, probeErr := h.fed.ProbeRepoHeadsWithURIs(probeCtx, meta.PeerNumber, wt.repoFP, op.WorkspaceURIs)
		probeCancel()
		if probeErr == nil {
			for _, tip := range probedTips {
				addTip(tip)
			}
		}
	}
	if op.CodeSync != nil {
		addTip(op.CodeSync.CommitSHA)
		addTip(op.CodeSync.BaseSHA)
	}
	addTip(wt.baseSHA)

	peerSupportsGitRef := false
	if h.fed != nil && strings.TrimSpace(meta.PeerNumber) != "" {
		if capInfo, ok := h.fed.PeerCapacity(meta.PeerNumber); ok {
			peerSupportsGitRef = capInfo.SupportsGitRefRemote && isPeerGitRefHealthyAt(meta.PeerNumber, time.Now())
		}
	}

	hasExplicitOwnedScope := len(op.OwnedPaths) > 0
	var scopedPaths []string
	childPrefix := wt.childRepoPrefix
	fromMultiRepo := wt.fromMultiRepoParent
	switch {
	case fromMultiRepo || childPrefix != "":
		if len(wt.scopedPaths) > 0 {
			scopedPaths = slices.Clone(wt.scopedPaths)
		} else if hasExplicitOwnedScope {
			pfx := nonEmptyString(childPrefix, sanitizeChildRepoPrefix(filepath.Base(filepath.Clean(wt.repoDir))))
			scopedPaths = stripChildRepoScopedPaths(op.OwnedPaths, pfx)
			childPrefix = pfx
		}
	case len(wt.scopedPaths) > 0:
		scopedPaths = slices.Clone(wt.scopedPaths)
	case hasExplicitOwnedScope:
		pfx, multi, stripped := resolveInboundMultiRepoScope(ctx, op, op.CodeSync, wt.repoDir, wt.repoFP)
		fromMultiRepo = multi
		childPrefix = pfx
		if multi {
			scopedPaths = stripped
		} else {
			scopedPaths = append([]string(nil), op.OwnedPaths...)
		}
	}

	excludePaths := append(append([]string(nil), DefaultArtifactExcludePaths...), "go.work", "go.work.sum")
	var dirtyWarn string
	if hasExplicitOwnedScope && dirty {
		dirtyPaths, hasUnmerged, dErr := worktree.DirtyPaths(ctx, wt.path)
		if dErr == nil && !hasUnmerged {
			cleanExcluded, exErr := sanitizeSyncExcludePaths(excludePaths)
			nonExcludedDirty := dirtyPaths
			if exErr == nil && len(cleanExcluded) > 0 {
				nonExcludedDirty = filterOutExcludedSyncPaths(nonExcludedDirty, cleanExcluded)
			}
			if len(nonExcludedDirty) > 0 {
				var matchedDirty []string
				if len(scopedPaths) > 0 {
					if cleanScoped, sErr := sanitizeSyncScopedPaths(scopedPaths); sErr == nil {
						matchedDirty = filterDirtyByScopedPaths(nonExcludedDirty, cleanScoped)
					}
				}
				if len(matchedDirty) == 0 {
					warnScope := scopedPaths
					if len(warnScope) == 0 && fromMultiRepo {
						warnScope = op.OwnedPaths
					}
					dirtyWarn = formatZeroMatchDirtyWarning(nonExcludedDirty, warnScope, childPrefix)
				}
			}
		}
	}

	checkpointMsg := fmt.Sprintf("nectere: remote worker %s/%s/g%d", op.SwarmID, op.TaskName, wt.gen)
	// Never fall back to AutoCheckpointWorkspace when explicit OwnedPaths exist
	// (including when stripping left 0 owned paths for this child repo).
	if hasExplicitOwnedScope && len(scopedPaths) == 0 {
		if headSHA == wt.baseSHA {
			return nil, dirtyWarn, nil
		}
		prepared, cErr := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
			Mode:                     CodeSyncModeGitBundle,
			RepoDir:                  wt.path,
			SwarmID:                  op.SwarmID,
			TaskName:                 op.TaskName,
			Generation:               wt.gen,
			Direction:                CodeSyncDirectionOut,
			PeerTips:                 peerTips,
			TargetRev:                headSHA,
			AutoCheckpoint:           false,
			MaxBundleBytes:           h.maxTransferBytes,
			LocalGitRemote:           h.gitRemote,
			PeerSupportsGitRefRemote: peerSupportsGitRef,
		})
		if cErr != nil {
			return nil, dirtyWarn, cErr
		}
		if prepared != nil && prepared.Spec.Mode == CodeSyncModeGitBundle &&
			prepared.Spec.CommitSHA == wt.baseSHA && prepared.Spec.TransferID == "" && len(prepared.BundleBytes) == 0 {
			return nil, dirtyWarn, nil
		}
		return prepared, dirtyWarn, nil
	}

	prepared, err := PrepareWorkspaceSnapshot(ctx, PrepareWorkspaceSnapshotRequest{
		Mode:                     CodeSyncModeGitBundle,
		RepoDir:                  wt.path,
		SwarmID:                  op.SwarmID,
		TaskName:                 op.TaskName,
		Generation:               wt.gen,
		Direction:                CodeSyncDirectionOut,
		PeerTips:                 peerTips,
		ScopedPaths:              scopedPaths,
		ExcludePaths:             excludePaths,
		AutoCheckpoint:           true,
		AutoCheckpointWorkspace:  !hasExplicitOwnedScope && len(scopedPaths) == 0,
		CheckpointMessage:        checkpointMsg,
		MaxBundleBytes:           h.maxTransferBytes,
		LocalGitRemote:           h.gitRemote,
		PeerSupportsGitRefRemote: peerSupportsGitRef,
	})
	if err != nil {
		return nil, dirtyWarn, err
	}
	// If only excluded artifacts (bin/, dist/, sidecars/) or out-of-scope files were dirty
	// and HEAD never moved past baseSHA, skip reverse sync cleanly.
	if prepared != nil && prepared.Spec.Mode == CodeSyncModeGitBundle &&
		prepared.Spec.CommitSHA == wt.baseSHA && prepared.Spec.TransferID == "" && len(prepared.BundleBytes) == 0 {
		return nil, dirtyWarn, nil
	}
	return prepared, dirtyWarn, nil
}

func buildRemoteReviewDiffBundle(ctx context.Context, op remoteOpMessage, reviewWT *remoteTaskWorktree) *swarm.ReviewDiffBundle {
	if reviewWT == nil || strings.TrimSpace(reviewWT.path) == "" {
		return nil
	}
	baseSHAForSpec := func(spec *CodeSyncSpec, fallback string) string {
		if spec != nil {
			if b := strings.TrimSpace(spec.BaseSHA); ValidateGitSHA(b) == nil {
				return b
			}
		}
		if fb := strings.TrimSpace(fallback); ValidateGitSHA(fb) == nil {
			return fb
		}
		return ""
	}
	findSpecForMount := func(m AppliedMultiRepoMount) *CodeSyncSpec {
		for i := range op.CodeSyncs {
			sp := &op.CodeSyncs[i]
			if m.RepoFP != "" && sp.RepoFingerprint == m.RepoFP {
				return sp
			}
			if m.RelMount != "" && sp.RelMount == m.RelMount {
				return sp
			}
		}
		if op.CodeSync != nil {
			if (m.RepoFP != "" && op.CodeSync.RepoFingerprint == m.RepoFP) ||
				(m.RelMount != "" && op.CodeSync.RelMount == m.RelMount) {
				return op.CodeSync
			}
		}
		return nil
	}

	if len(reviewWT.mounts) > 1 {
		targets := make([]swarm.ReviewDiffTarget, 0, len(reviewWT.mounts))
		for _, m := range reviewWT.mounts {
			spec := findSpecForMount(m)
			var scoped []string
			if len(op.OwnedPaths) == 0 {
				scoped = []string{"."}
			} else if m.FromMultiRepoParent || m.ChildRepoPrefix != "" {
				pfx := nonEmptyString(m.ChildRepoPrefix, sanitizeChildRepoPrefix(m.RelMount))
				scoped = stripChildRepoScopedPaths(op.OwnedPaths, pfx)
				if len(scoped) == 0 {
					continue
				}
			} else {
				scoped = append([]string(nil), op.OwnedPaths...)
			}
			targets = append(targets, swarm.ReviewDiffTarget{
				Prefix:      nonEmptyString(m.ChildRepoPrefix, m.RelMount),
				RepoDir:     m.MountDir,
				BaseRef:     baseSHAForSpec(spec, m.CommitSHA),
				HeadRef:     "HEAD",
				ScopedPaths: scoped,
			})
		}
		if len(targets) > 0 {
			bundle, err := swarm.BuildReviewDiffBundle(ctx, swarm.ReviewDiffBundleRequest{
				Targets: targets,
			})
			if err == nil {
				return bundle
			}
		}
		return nil
	}

	var spec *CodeSyncSpec
	if len(reviewWT.mounts) == 1 {
		spec = findSpecForMount(reviewWT.mounts[0])
	}
	if spec == nil {
		spec = op.CodeSync
	}
	scoped := slices.Clone(reviewWT.scopedPaths)
	if len(op.OwnedPaths) > 0 && len(scoped) == 0 {
		if reviewWT.fromMultiRepoParent || reviewWT.childRepoPrefix != "" {
			scoped = stripChildRepoScopedPaths(op.OwnedPaths, reviewWT.childRepoPrefix)
		} else {
			scoped = append([]string(nil), op.OwnedPaths...)
		}
	}
	bundle, err := swarm.BuildReviewDiffBundle(ctx, swarm.ReviewDiffBundleRequest{
		WorkspaceRoot: reviewWT.path,
		BaseRef:       baseSHAForSpec(spec, reviewWT.baseSHA),
		HeadRef:       "HEAD",
		OwnedPaths:    scoped,
	})
	if err != nil {
		return nil
	}
	return bundle
}

func appendCodeSyncSummaryLine(summary, swarmID, taskName string, gen int, spec CodeSyncSpec) string {
	stagingRef := strings.TrimSpace(spec.RefName)
	if stagingRef == "" {
		if ref, err := BuildDisjointRefName(swarmID, taskName, gen, CodeSyncDirectionOut); err == nil {
			stagingRef = ref
		}
	}
	if stagingRef == "" {
		return summary
	}
	shortSHA := strings.TrimSpace(spec.CommitSHA)
	if len(shortSHA) > 12 {
		shortSHA = shortSHA[:12]
	}
	refLine := fmt.Sprintf("[code_sync: %s @ %s (%s)]", stagingRef, shortSHA, spec.Mode)
	trimmed := strings.TrimSpace(summary)
	if trimmed == "" {
		return refLine
	}
	return trimmed + "\n" + refLine
}

func collectInboundTaskCodeSyncSpecs(op remoteOpMessage) []CodeSyncSpec {
	if op.CodeSync == nil && len(op.CodeSyncs) == 0 {
		return nil
	}
	specs := make([]CodeSyncSpec, 0, len(op.CodeSyncs)+1)
	addSpec := func(cand CodeSyncSpec) {
		for i := range specs {
			prev := &specs[i]
			if cand == *prev {
				return
			}
			sameTID := cand.TransferID != "" && cand.TransferID == prev.TransferID
			sameRepo := cand.RepoFingerprint != "" &&
				cand.RepoFingerprint == prev.RepoFingerprint &&
				cand.CommitSHA == prev.CommitSHA &&
				cand.Mode == prev.Mode
			compatibleMount := cand.RelMount == prev.RelMount || cand.RelMount == "" || prev.RelMount == ""
			if (sameTID || sameRepo) && compatibleMount {
				if prev.RelMount == "" && cand.RelMount != "" {
					prev.RelMount = cand.RelMount
				}
				if prev.TransferID == "" && cand.TransferID != "" {
					prev.TransferID = cand.TransferID
				}
				if prev.ChildRepoPrefix == "" && cand.ChildRepoPrefix != "" {
					prev.ChildRepoPrefix = cand.ChildRepoPrefix
				}
				if cand.FromMultiRepoParent {
					prev.FromMultiRepoParent = true
				}
				return
			}
		}
		specs = append(specs, cand)
	}
	if op.CodeSync != nil {
		addSpec(*op.CodeSync)
	}
	for _, spec := range op.CodeSyncs {
		addSpec(spec)
	}
	return specs
}

func preloadInboundTaskBundles(fed *FederationBridge, peerNumber string, op remoteOpMessage, drainOnly bool) []remoteRepoBundle {
	specs := collectInboundTaskCodeSyncSpecs(op)
	if len(specs) == 0 {
		return nil
	}
	type cachedTransfer struct {
		data []byte
		err  error
	}
	taken := make(map[string]cachedTransfer, len(specs))
	takeTransfer := func(tid string) ([]byte, error) {
		if c, ok := taken[tid]; ok {
			return c.data, c.err
		}
		kind, _, data, ok := fed.TakeCompletedTransfer(peerNumber, tid)
		var err error
		if !ok {
			err = fmt.Errorf("missing completed git_bundle transfer %q from peer %.16s", tid, peerNumber)
		} else if kind != "" && kind != ChunkKindGitBundle {
			err = fmt.Errorf("transfer %q has kind %q, want %q", tid, kind, ChunkKindGitBundle)
		}
		taken[tid] = cachedTransfer{data: data, err: err}
		return data, err
	}

	if drainOnly {
		if fed != nil {
			for _, spec := range specs {
				if tid := strings.TrimSpace(spec.TransferID); tid != "" {
					if _, seen := taken[tid]; !seen {
						_, _, _, _ = fed.TakeCompletedTransfer(peerNumber, tid)
						taken[tid] = cachedTransfer{}
					}
				}
			}
		}
		return nil
	}

	bundles := make([]remoteRepoBundle, 0, len(specs))
	for _, spec := range specs {
		var data []byte
		var preloadErr error
		if tid := strings.TrimSpace(spec.TransferID); tid != "" && fed != nil {
			if spec.Mode == "" || spec.Mode == CodeSyncModeNone {
				if _, seen := taken[tid]; !seen {
					_, _, _, _ = fed.TakeCompletedTransfer(peerNumber, tid)
					taken[tid] = cachedTransfer{}
				}
			} else {
				data, preloadErr = takeTransfer(tid)
			}
		}
		bundles = append(bundles, remoteRepoBundle{
			Spec:        spec,
			BundleBytes: data,
			PreloadErr:  preloadErr,
		})
	}
	return bundles
}
