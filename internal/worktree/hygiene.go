package worktree

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
)

const (
	defaultHygieneCleanMaxAge    = 10 * time.Minute
	defaultHygieneDirtyMaxAge    = time.Hour
	defaultHygieneMaxRepos       = 64
	defaultHygienePerRepoTimeout = 500 * time.Millisecond
)

var (
	offlineHygieneGitEnv = []string{
		"GIT_NO_LAZY_FETCH=1",
		"GIT_ALLOW_PROTOCOL=",
		"GIT_TERMINAL_PROMPT=0",
	}

	partialCloneCacheMu sync.Mutex
	partialCloneCache   = make(map[string]cachedPartialClone)
)

type cachedPartialClone struct {
	stamp   fileStatStamp
	partial bool
}

// HygieneOptions configures AuditHygiene scanning, skip-lists, and optional safe cleanup.
type HygieneOptions struct {
	CleanMaxAge    time.Duration
	DirtyMaxAge    time.Duration
	MaxRepos       int
	PerRepoTimeout time.Duration
	RepoRoots      []string
	ActiveSwarms   map[string]bool
	ActivePaths    map[string]bool
	AutoPruneClean bool
	Now            time.Time
}

// RepoHygieneSummary summarizes leftover worktree findings for one Git repository.
type RepoHygieneSummary struct {
	CommonGitDir    string `json:"common_git_dir"`
	RepoName        string `json:"repo_name"`
	RepoRoot        string `json:"repo_root,omitempty"`
	ManagedClean    int    `json:"managed_clean,omitempty"`
	UnmanagedClean  int    `json:"unmanaged_clean,omitempty"`
	PrunableMeta    int    `json:"prunable_meta,omitempty"`
	Dirty           int    `json:"dirty,omitempty"`
	Unmerged        int    `json:"unmerged,omitempty"`
	StaleMeta       int    `json:"stale_meta,omitempty"`
	EmptyDirs       int    `json:"empty_dirs,omitempty"`
	PrunedManaged   int    `json:"pruned_managed,omitempty"`
	PrunedAdminMeta int    `json:"pruned_admin_meta,omitempty"`
	Fingerprint     string `json:"fingerprint,omitempty"`
}

// ActionableTotal returns the remaining actionable item count for this repository.
func (s *RepoHygieneSummary) ActionableTotal() int {
	if s == nil {
		return 0
	}
	return s.ManagedClean + s.UnmanagedClean + s.PrunableMeta + s.Dirty + s.Unmerged + s.StaleMeta + s.EmptyDirs
}

// HygieneReport aggregates per-repository findings, skip counters, and prune totals.
type HygieneReport struct {
	Repos               map[string]*RepoHygieneSummary `json:"repos"`
	ManagedClean        int                            `json:"managed_clean,omitempty"`
	UnmanagedClean      int                            `json:"unmanaged_clean,omitempty"`
	PrunableMeta        int                            `json:"prunable_meta,omitempty"`
	Dirty               int                            `json:"dirty,omitempty"`
	Unmerged            int                            `json:"unmerged,omitempty"`
	StaleMeta           int                            `json:"stale_meta,omitempty"`
	EmptyDirs           int                            `json:"empty_dirs,omitempty"`
	PrunedManaged       int                            `json:"pruned_managed,omitempty"`
	PrunedAdminMeta     int                            `json:"pruned_admin_meta,omitempty"`
	SkippedActive       int                            `json:"skipped_active,omitempty"`
	SkippedLocked       int                            `json:"skipped_locked,omitempty"`
	SkippedRecent       int                            `json:"skipped_recent,omitempty"`
	SkippedDirty        int                            `json:"skipped_dirty,omitempty"`
	SkippedUnmerged     int                            `json:"skipped_unmerged,omitempty"`
	SkippedPartialClone int                            `json:"skipped_partial_clone,omitempty"`
	SkippedSymlink      int                            `json:"skipped_symlink,omitempty"`
	SkippedErrors       int                            `json:"skipped_errors,omitempty"`
	BudgetExhausted     bool                           `json:"budget_exhausted,omitempty"`
	Elapsed             time.Duration                  `json:"elapsed,omitempty"`
}

// ActionableTotal returns the total remaining actionable items across the report.
func (r *HygieneReport) ActionableTotal() int {
	if r == nil {
		return 0
	}
	return r.ManagedClean + r.UnmanagedClean + r.PrunableMeta + r.Dirty + r.Unmerged + r.StaleMeta + r.EmptyDirs
}

type worktreeStanza struct {
	path     string
	head     string
	branch   string
	detached bool
	bare     bool
	locked   bool
	prunable bool
}

type managedActionableRef struct {
	repoKey string
	bucket  string
	path    string
}

func hygieneGitRaw(ctx context.Context, dir string, args ...string) ([]byte, error) {
	return gitRawOutWithFlags(ctx, dir, LocalSafeGitFlags, offlineHygieneGitEnv, nil, false, args...)
}

func parseWorktreePorcelainZ(raw []byte) []worktreeStanza {
	var stanzas []worktreeStanza
	var cur worktreeStanza
	flush := func() {
		if cur.path != "" {
			stanzas = append(stanzas, cur)
		}
		cur = worktreeStanza{}
	}
	for _, recBytes := range bytes.Split(raw, []byte{0}) {
		if len(recBytes) == 0 {
			flush()
			continue
		}
		rec := string(recBytes)
		switch {
		case strings.HasPrefix(rec, "worktree "):
			cur.path = rec[len("worktree "):]
		case strings.HasPrefix(rec, "HEAD "):
			cur.head = strings.TrimSpace(rec[len("HEAD "):])
		case strings.HasPrefix(rec, "branch "):
			cur.branch = rec[len("branch "):]
		case rec == "detached":
			cur.detached = true
		case rec == "bare":
			cur.bare = true
		case rec == "locked" || strings.HasPrefix(rec, "locked "):
			cur.locked = true
		case rec == "prunable" || strings.HasPrefix(rec, "prunable "):
			cur.prunable = true
		}
	}
	flush()
	return stanzas
}

func isPartialCloneRepo(ctx context.Context, repoRoot, commonDir string) (bool, error) {
	key := activeconv.NormalizeWorkspaceKey(commonDir)
	stamp := statStamp(filepath.Join(commonDir, "config"))

	if key != "" {
		partialCloneCacheMu.Lock()
		if cached, ok := partialCloneCache[key]; ok && cached.stamp == stamp {
			partialCloneCacheMu.Unlock()
			return cached.partial, nil
		}
		partialCloneCacheMu.Unlock()
	}

	out, err := hygieneGitRaw(ctx, repoRoot, "config", "--get-regexp", `^(extensions\.partialclone|remote\..*\.promisor)$`)
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		// git config --get-regexp exits 1 when no keys match.
		if !strings.HasSuffix(err.Error(), "exit status 1") {
			// Fail closed on unexpected config errors without poisoning the cache.
			return true, nil
		}
		storePartialCloneCache(key, stamp, false)
		return false, nil
	}
	partial := len(bytes.TrimSpace(out)) > 0
	storePartialCloneCache(key, stamp, partial)
	return partial, nil
}

func storePartialCloneCache(key string, stamp fileStatStamp, partial bool) {
	if key == "" {
		return
	}
	partialCloneCacheMu.Lock()
	if len(partialCloneCache) >= 256 {
		clear(partialCloneCache)
	}
	partialCloneCache[key] = cachedPartialClone{stamp: stamp, partial: partial}
	partialCloneCacheMu.Unlock()
}

func repoDisplayName(repoRoot, commonDir string) string {
	if r := strings.TrimSpace(repoRoot); r != "" {
		if b := filepath.Base(filepath.Clean(r)); b != "" && b != "." && b != "/" {
			return b
		}
	}
	if cd := strings.TrimSpace(commonDir); cd != "" {
		clean := filepath.Clean(cd)
		if filepath.Base(clean) == ".git" {
			return filepath.Base(filepath.Dir(clean))
		}
		return filepath.Base(clean)
	}
	return "repo"
}

func isUnbornOrInvalidHEAD(head string) bool {
	h := strings.TrimSpace(head)
	return h == "" || h == "(null)" || strings.HasPrefix(h, "-") || strings.Trim(h, "0") == ""
}

// AuditHygiene audits managed and unmanaged linked Git worktrees and prunable
// admin metadata without mutating repositories unless opts.AutoPruneClean is true.
// Even when AutoPruneClean is true, dirty, unmerged, locked, active, and unmanaged
// linked worktree directories are never deleted.
func AuditHygiene(ctx context.Context, m *Manager, opts HygieneOptions) (*HygieneReport, error) {
	start := time.Now()
	if ctx == nil {
		ctx = context.Background()
	}
	now := opts.Now
	if now.IsZero() {
		now = time.Now()
	}
	if opts.CleanMaxAge <= 0 {
		opts.CleanMaxAge = defaultHygieneCleanMaxAge
	}
	if opts.DirtyMaxAge <= 0 {
		opts.DirtyMaxAge = defaultHygieneDirtyMaxAge
	}
	if opts.MaxRepos <= 0 {
		opts.MaxRepos = defaultHygieneMaxRepos
	}
	if opts.PerRepoTimeout <= 0 {
		opts.PerRepoTimeout = defaultHygienePerRepoTimeout
	}

	report := &HygieneReport{
		Repos: make(map[string]*RepoHygieneSummary),
	}
	defer func() {
		report.Elapsed = time.Since(start)
	}()

	activeSwarmSet := make(map[string]bool, len(opts.ActiveSwarms)*2)
	for sid, active := range opts.ActiveSwarms {
		if active && strings.TrimSpace(sid) != "" {
			activeSwarmSet[sid] = true
			activeSwarmSet[sanitizeSegment(sid)] = true
		}
	}
	activePathSet := make(map[string]bool, len(opts.ActivePaths)*2)
	for p, active := range opts.ActivePaths {
		if !active {
			continue
		}
		if norm := activeconv.NormalizeWorkspaceKey(p); norm != "" {
			activePathSet[norm] = true
		}
		if cleaned := activeconv.NormalizeWorkspaceKey(cleanAbsPath(p)); cleaned != "" {
			activePathSet[cleaned] = true
		}
	}
	isPathActive := func(p string) bool {
		if norm := activeconv.NormalizeWorkspaceKey(p); norm != "" && activePathSet[norm] {
			return true
		}
		if cleaned := activeconv.NormalizeWorkspaceKey(cleanAbsPath(p)); cleaned != "" && activePathSet[cleaned] {
			return true
		}
		return false
	}

	actionableByRepo := make(map[string]map[string]struct{})
	ensureSummary := func(commonDir, repoRoot string) (string, *RepoHygieneSummary) {
		repoKey := activeconv.NormalizeWorkspaceKey(commonDir)
		if repoKey == "" {
			return "", nil
		}
		sum, ok := report.Repos[repoKey]
		if !ok {
			sum = &RepoHygieneSummary{
				CommonGitDir: repoKey,
				RepoName:     repoDisplayName(repoRoot, commonDir),
				RepoRoot:     strings.TrimSpace(repoRoot),
			}
			report.Repos[repoKey] = sum
		} else if sum.RepoRoot == "" && strings.TrimSpace(repoRoot) != "" {
			sum.RepoRoot = strings.TrimSpace(repoRoot)
			sum.RepoName = repoDisplayName(repoRoot, commonDir)
		}
		return repoKey, sum
	}
	addActionable := func(repoKey, bucket, path string) {
		if repoKey == "" {
			return
		}
		set := actionableByRepo[repoKey]
		if set == nil {
			set = make(map[string]struct{})
			actionableByRepo[repoKey] = set
		}
		set[bucket+":"+path] = struct{}{}
	}
	removeActionable := func(repoKey, bucket, path string) {
		if set := actionableByRepo[repoKey]; set != nil {
			delete(set, bucket+":"+path)
		}
	}

	managedSet := make(map[string]bool)
	lockedSwarms := make(map[string]bool)
	activePathSwarms := make(map[string]bool)
	managedRefs := make(map[string]managedActionableRef)
	var candidateRoots []string
	seenCandidate := make(map[string]struct{})
	addCandidateRoot := func(r string) {
		trimmed := strings.TrimSpace(r)
		if trimmed == "" {
			return
		}
		if _, dup := seenCandidate[trimmed]; dup {
			return
		}
		seenCandidate[trimmed] = struct{}{}
		candidateRoots = append(candidateRoots, trimmed)
	}
	for _, r := range opts.RepoRoots {
		addCandidateRoot(r)
	}

	// Pass 1: managed worktrees.
	if m != nil {
		if ctx.Err() != nil {
			report.BudgetExhausted = true
			return report, nil
		}
		entries, err := m.ListWorktrees(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				report.BudgetExhausted = true
				return report, nil
			}
			return nil, err
		}
		for _, e := range entries {
			wtClean := cleanAbsPath(e.Info.Path)
			if wtClean != "" {
				managedSet[wtClean] = true
			}
			commonDir := strings.TrimSpace(e.Info.CommonGitDir)
			repoRoot := strings.TrimSpace(e.Info.RepoRoot)
			if commonDir == "" && e.Exists && wtClean != "" {
				commonDir = activeconv.ResolveCommonGitDir(wtClean)
			}
			if repoRoot == "" && commonDir != "" && filepath.Base(commonDir) == ".git" {
				repoRoot = filepath.Dir(commonDir)
			}
			if commonDir == "" && repoRoot != "" {
				commonDir = activeconv.ResolveCommonGitDir(repoRoot)
			}
			if repoRoot != "" {
				addCandidateRoot(repoRoot)
			}

			if e.SwarmID != "" && (activeSwarmSet[e.SwarmID] || activeSwarmSet[sanitizeSegment(e.SwarmID)]) {
				report.SkippedActive++
				continue
			}
			if isPathActive(e.Info.Path) {
				report.SkippedActive++
				if e.SwarmID != "" {
					activePathSwarms[e.SwarmID] = true
					activePathSwarms[sanitizeSegment(e.SwarmID)] = true
				}
				continue
			}
			if fi, lerr := os.Lstat(e.Info.Path); lerr == nil && fi.Mode()&os.ModeSymlink != 0 {
				report.SkippedSymlink++
				if e.SwarmID != "" {
					lockedSwarms[e.SwarmID] = true
					lockedSwarms[sanitizeSegment(e.SwarmID)] = true
				}
				continue
			}
			if e.Exists {
				if dg, dgErr := os.Lstat(filepath.Join(e.Info.Path, ".git")); dgErr == nil && dg.Mode()&os.ModeSymlink != 0 {
					report.SkippedSymlink++
					if e.SwarmID != "" {
						lockedSwarms[e.SwarmID] = true
						lockedSwarms[sanitizeSegment(e.SwarmID)] = true
					}
					continue
				}
				if gd := resolveGitDirFast(e.Info.Path); gd != "" && pathExists(filepath.Join(gd, "locked")) {
					report.SkippedLocked++
					if e.SwarmID != "" {
						lockedSwarms[e.SwarmID] = true
						lockedSwarms[sanitizeSegment(e.SwarmID)] = true
					}
					continue
				}
			}

			repoKey, sum := ensureSummary(commonDir, repoRoot)
			itemPath := cmp.Or(wtClean, e.Info.Path)

			if !e.Exists {
				if !e.ModTime.IsZero() && now.Sub(e.ModTime) < opts.CleanMaxAge {
					report.SkippedRecent++
					continue
				}
				if sum != nil {
					sum.StaleMeta++
				}
				report.StaleMeta++
				addActionable(repoKey, "stale_meta", itemPath)
				managedRefs[itemPath] = managedActionableRef{repoKey: repoKey, bucket: "stale_meta", path: itemPath}
				continue
			}
			if e.InspectErr != "" {
				report.SkippedErrors++
				continue
			}
			if e.Dirty {
				report.SkippedDirty++
				if e.ModTime.IsZero() || now.Sub(e.ModTime) >= opts.DirtyMaxAge {
					if sum != nil {
						sum.Dirty++
					}
					report.Dirty++
					addActionable(repoKey, "dirty", itemPath)
				}
				continue
			}
			if !e.Merged {
				report.SkippedUnmerged++
				if e.ModTime.IsZero() || now.Sub(e.ModTime) >= opts.DirtyMaxAge {
					if sum != nil {
						sum.Unmerged++
					}
					report.Unmerged++
					addActionable(repoKey, "unmerged", itemPath)
				}
				continue
			}
			if !e.ModTime.IsZero() && now.Sub(e.ModTime) < opts.CleanMaxAge {
				report.SkippedRecent++
				continue
			}
			if sum != nil {
				sum.ManagedClean++
			}
			report.ManagedClean++
			addActionable(repoKey, "managed_clean", itemPath)
			managedRefs[itemPath] = managedActionableRef{repoKey: repoKey, bucket: "managed_clean", path: itemPath}
		}

		// Count aged empty swarm directories directly under m.baseDir (mirrors prune.go).
		if absBase := cleanAbsPath(m.baseDir); absBase != "" {
			if baseEnts, rdErr := os.ReadDir(absBase); rdErr == nil {
				for _, swEnt := range baseEnts {
					if !swEnt.IsDir() || swEnt.Type()&os.ModeSymlink != 0 || strings.HasPrefix(swEnt.Name(), ".") {
						continue
					}
					if activeSwarmSet[swEnt.Name()] {
						continue
					}
					if fi, fErr := swEnt.Info(); fErr == nil && !fi.ModTime().IsZero() && now.Sub(fi.ModTime()) < opts.CleanMaxAge {
						continue
					}
					if subEnts, sErr := os.ReadDir(filepath.Join(absBase, swEnt.Name())); sErr == nil && len(subEnts) == 0 {
						report.EmptyDirs++
					}
				}
			}
		}
	}

	// Pass 2: unmanaged linked worktrees and prunable admin metadata.
	seenRepos := make(map[string]struct{})
	scannedRepos := 0
	for _, rawRoot := range candidateRoots {
		if ctx.Err() != nil {
			report.BudgetExhausted = true
			break
		}
		absRoot, err := filepath.Abs(rawRoot)
		if err != nil {
			report.SkippedErrors++
			continue
		}
		absRoot = filepath.Clean(absRoot)
		dotGitPath := filepath.Join(absRoot, ".git")
		dotGitInfo, lerr := os.Lstat(dotGitPath)
		if lerr != nil {
			if !errors.Is(lerr, os.ErrNotExist) {
				report.SkippedErrors++
			}
			continue
		}
		if dotGitInfo.Mode()&os.ModeSymlink != 0 {
			report.SkippedSymlink++
			continue
		}
		if !dotGitInfo.IsDir() {
			continue
		}
		cleanRoot := cleanAbsPath(absRoot)
		commonDir := filepath.Join(cleanRoot, ".git")
		repoKey := activeconv.NormalizeWorkspaceKey(commonDir)
		if _, dup := seenRepos[repoKey]; dup {
			continue
		}
		if scannedRepos >= opts.MaxRepos {
			report.BudgetExhausted = true
			break
		}
		seenRepos[repoKey] = struct{}{}
		scannedRepos++

		repoCtx, repoCancel := context.WithTimeout(ctx, opts.PerRepoTimeout)
		rawWT, wtErr := hygieneGitRaw(repoCtx, cleanRoot, "worktree", "list", "--porcelain", "-z")
		if wtErr != nil {
			repoCancel()
			if ctx.Err() != nil {
				report.BudgetExhausted = true
				break
			}
			report.SkippedErrors++
			if repoCtx.Err() != nil {
				report.BudgetExhausted = true
			}
			continue
		}

		_, sum := ensureSummary(commonDir, cleanRoot)
		stanzas := parseWorktreePorcelainZ(rawWT)
		partialChecked := false
		isPartial := false
		parentCancelled := false

		for idx, st := range stanzas {
			if ctx.Err() != nil {
				report.BudgetExhausted = true
				parentCancelled = true
				break
			}
			if idx == 0 || st.bare || st.path == "" {
				continue
			}
			wtClean := cleanAbsPath(st.path)
			if managedSet[wtClean] {
				continue
			}
			if isPathActive(st.path) {
				report.SkippedActive++
				continue
			}
			if st.locked {
				report.SkippedLocked++
				continue
			}
			fi, sErr := os.Lstat(st.path)
			if st.prunable || errors.Is(sErr, os.ErrNotExist) {
				sum.PrunableMeta++
				report.PrunableMeta++
				addActionable(repoKey, "prunable_meta", cmp.Or(wtClean, st.path))
				continue
			}
			if sErr != nil {
				report.SkippedErrors++
				continue
			}
			if fi.Mode()&os.ModeSymlink != 0 {
				report.SkippedSymlink++
				continue
			}
			if dg, dgErr := os.Lstat(filepath.Join(st.path, ".git")); dgErr == nil && dg.Mode()&os.ModeSymlink != 0 {
				report.SkippedSymlink++
				continue
			}

			if !partialChecked {
				partialChecked = true
				var pcErr error
				isPartial, pcErr = isPartialCloneRepo(repoCtx, cleanRoot, commonDir)
				if pcErr != nil {
					if ctx.Err() != nil {
						report.BudgetExhausted = true
						parentCancelled = true
						break
					}
					report.BudgetExhausted = true
					report.SkippedErrors++
					break
				}
			}
			if isPartial {
				report.SkippedPartialClone++
				continue
			}

			age := now.Sub(fi.ModTime())
			statusOut, stErr := hygieneGitRaw(repoCtx, st.path, "status", "--porcelain", "-z")
			if stErr != nil {
				if ctx.Err() != nil {
					report.BudgetExhausted = true
					parentCancelled = true
					break
				}
				report.SkippedErrors++
				if repoCtx.Err() != nil {
					report.BudgetExhausted = true
					break
				}
				continue
			}
			if len(statusOut) > 0 {
				report.SkippedDirty++
				if age >= opts.DirtyMaxAge {
					sum.Dirty++
					report.Dirty++
					addActionable(repoKey, "dirty", cmp.Or(wtClean, st.path))
				}
				continue
			}

			if isUnbornOrInvalidHEAD(st.head) {
				report.SkippedErrors++
				continue
			}
			if _, mbErr := hygieneGitRaw(repoCtx, cleanRoot, "merge-base", "--is-ancestor", "--", st.head, "HEAD"); mbErr != nil {
				if ctx.Err() != nil {
					report.BudgetExhausted = true
					parentCancelled = true
					break
				}
				if repoCtx.Err() != nil {
					report.BudgetExhausted = true
					report.SkippedErrors++
					break
				}
				report.SkippedUnmerged++
				if age >= opts.DirtyMaxAge {
					sum.Unmerged++
					report.Unmerged++
					addActionable(repoKey, "unmerged", cmp.Or(wtClean, st.path))
				}
				continue
			}

			if age < opts.CleanMaxAge {
				report.SkippedRecent++
				continue
			}
			sum.UnmanagedClean++
			report.UnmanagedClean++
			addActionable(repoKey, "unmanaged_clean", cmp.Or(wtClean, st.path))
		}
		repoCancel()
		if parentCancelled {
			break
		}
	}

	// Pass 3: optional safe auto-prune of eligible managed clean orphans and prunable admin metadata.
	if opts.AutoPruneClean && ctx.Err() == nil {
		if m != nil && report.ManagedClean+report.StaleMeta+report.EmptyDirs > 0 {
			skipSwarms := make(map[string]bool, len(activeSwarmSet)+len(lockedSwarms)+len(activePathSwarms))
			for sid, ok := range activeSwarmSet {
				if ok {
					skipSwarms[sid] = true
				}
			}
			for sid, ok := range lockedSwarms {
				if ok {
					skipSwarms[sid] = true
				}
			}
			for sid, ok := range activePathSwarms {
				if ok {
					skipSwarms[sid] = true
				}
			}
			if res, pErr := m.PruneOrphanWorktreesWithOptions(ctx, skipSwarms, opts.CleanMaxAge, PruneOptions{Force: false}); res != nil {
				for _, p := range res.Pruned {
					key := cmp.Or(cleanAbsPath(p), p)
					report.PrunedManaged++
					if ref, ok := managedRefs[key]; ok {
						if sum := report.Repos[ref.repoKey]; sum != nil {
							sum.PrunedManaged++
							if sum.ManagedClean > 0 {
								sum.ManagedClean--
							}
						}
						if report.ManagedClean > 0 {
							report.ManagedClean--
						}
						removeActionable(ref.repoKey, ref.bucket, ref.path)
					}
				}
				for _, p := range res.StaleMetaRemoved {
					key := cmp.Or(cleanAbsPath(p), p)
					report.PrunedManaged++
					if ref, ok := managedRefs[key]; ok {
						if sum := report.Repos[ref.repoKey]; sum != nil {
							sum.PrunedManaged++
							if sum.StaleMeta > 0 {
								sum.StaleMeta--
							}
						}
						if report.StaleMeta > 0 {
							report.StaleMeta--
						}
						removeActionable(ref.repoKey, ref.bucket, ref.path)
					}
				}
				if removed := len(res.EmptyDirsRemoved); removed > 0 {
					report.EmptyDirs = max(0, report.EmptyDirs-removed)
				}
				if pErr != nil {
					if ctx.Err() != nil {
						report.BudgetExhausted = true
					} else {
						report.SkippedErrors++
					}
				}
			} else if pErr != nil {
				if ctx.Err() != nil {
					report.BudgetExhausted = true
				} else {
					report.SkippedErrors++
				}
			}
		}

		for repoKey, sum := range report.Repos {
			if sum == nil || sum.PrunableMeta <= 0 || sum.RepoRoot == "" {
				continue
			}
			if ctx.Err() != nil {
				report.BudgetExhausted = true
				break
			}
			pruneCtx, pruneCancel := context.WithTimeout(ctx, opts.PerRepoTimeout)
			_, pErr := hygieneGitRaw(pruneCtx, sum.RepoRoot, "worktree", "prune", "--expire=now")
			pruneCancel()
			if pErr != nil {
				if ctx.Err() != nil {
					report.BudgetExhausted = true
					break
				}
				report.SkippedErrors++
				continue
			}
			pruned := sum.PrunableMeta
			sum.PrunedAdminMeta += pruned
			report.PrunedAdminMeta += pruned
			report.PrunableMeta = max(0, report.PrunableMeta-pruned)
			sum.PrunableMeta = 0
			if set := actionableByRepo[repoKey]; set != nil {
				for entry := range set {
					if strings.HasPrefix(entry, "prunable_meta:") {
						delete(set, entry)
					}
				}
			}
		}
	}

	// Populate deterministic fingerprints from remaining actionable items.
	for repoKey, sum := range report.Repos {
		if sum == nil {
			continue
		}
		set := actionableByRepo[repoKey]
		if len(set) == 0 {
			sum.Fingerprint = ""
			continue
		}
		items := make([]string, 0, len(set))
		for entry := range set {
			items = append(items, entry)
		}
		slices.Sort(items)
		sum.Fingerprint = activeconv.ShortKeyHash(strings.Join(items, "\n"))
	}

	return report, nil
}
