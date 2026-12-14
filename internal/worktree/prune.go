package worktree

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// WorktreeEntry describes a worktree discovered under Manager.baseDir and/or
// tracked in Manager's metadata registry.
type WorktreeEntry struct {
	Info       Info      `json:"info"`
	SwarmID    string    `json:"swarm_id,omitempty"`
	MemberName string    `json:"member_name,omitempty"`
	Exists     bool      `json:"exists"`
	Tracked    bool      `json:"tracked"`
	Dirty      bool      `json:"dirty"`
	Merged     bool      `json:"merged"`
	Orphan     bool      `json:"orphan"`
	ModTime    time.Time `json:"mod_time,omitempty"`
	Status     *Status   `json:"status,omitempty"`
	InspectErr string    `json:"inspect_err,omitempty"`
}

// PruneOptions configures dry-run and force behavior for PruneOrphanWorktreesWithOptions.
type PruneOptions struct {
	DryRun bool `json:"dry_run,omitempty"`
	Force  bool `json:"force,omitempty"`
}

// PruneResult summarizes an orphan worktree GC pass.
type PruneResult struct {
	Pruned             []string `json:"pruned,omitempty"`
	SkippedActive      []string `json:"skipped_active,omitempty"`
	SkippedRecent      []string `json:"skipped_recent,omitempty"`
	SkippedDirty       []string `json:"skipped_dirty,omitempty"`
	SkippedUnmerged    []string `json:"skipped_unmerged,omitempty"`
	SkippedHasChildren []string `json:"skipped_has_children,omitempty"`
	SkippedErrors      []string `json:"skipped_errors,omitempty"`
	EmptyDirsRemoved   []string `json:"empty_dirs_removed,omitempty"`
	StaleMetaRemoved   []string `json:"stale_meta_removed,omitempty"`
}

func resolveGitExecDirForInfo(info Info) string {
	if r := strings.TrimSpace(info.RepoRoot); r != "" {
		return r
	}
	if cd := strings.TrimSpace(info.CommonGitDir); cd != "" {
		if filepath.Base(cd) == ".git" {
			return filepath.Dir(cd)
		}
		return cd
	}
	return ""
}

func deriveSwarmMemberFromRel(absBase, wtPath, branch string) (swarmID, memberName string) {
	if absBase != "" && wtPath != "" {
		if rel, err := filepath.Rel(absBase, wtPath); err == nil && rel != "." && !strings.HasPrefix(rel, "..") {
			parts := strings.Split(filepath.ToSlash(rel), "/")
			if len(parts) == 2 && parts[0] != "" && parts[1] != "" {
				return parts[0], parts[1]
			}
		}
	}
	if rest, ok := strings.CutPrefix(branch, "nectere/"); ok {
		if idx := strings.IndexByte(rest, '/'); idx > 0 && idx+1 < len(rest) {
			return rest[:idx], rest[idx+1:]
		}
	}
	return "", ""
}

func (m *Manager) inspectEntry(ctx context.Context, absBase, swarmID, memberName, wtPath string, modTime time.Time, meta *worktreeMetaEntry) WorktreeEntry {
	entry := WorktreeEntry{
		SwarmID:    swarmID,
		MemberName: memberName,
		Exists:     true,
		ModTime:    modTime,
	}
	if meta != nil {
		entry.Tracked = true
		entry.Info = meta.info
	} else {
		entry.Orphan = true
		entry.Info = Info{
			Path:   wtPath,
			URI:    "file://" + wtPath,
			Branch: readWorktreeBranch(ctx, wtPath),
		}
		if cd := resolveCommonGitDirFast(wtPath); cd != "" {
			entry.Info.CommonGitDir = cleanAbsPath(cd)
			if filepath.Base(entry.Info.CommonGitDir) == ".git" {
				entry.Info.RepoRoot = filepath.Dir(entry.Info.CommonGitDir)
			}
		}
	}
	if entry.SwarmID == "" || entry.MemberName == "" {
		s, mem := deriveSwarmMemberFromRel(absBase, wtPath, entry.Info.Branch)
		entry.SwarmID = cmp.Or(entry.SwarmID, s)
		entry.MemberName = cmp.Or(entry.MemberName, mem)
	}

	gitExecDir := resolveGitExecDirForInfo(entry.Info)
	if !pathExists(filepath.Join(wtPath, ".git")) {
		entry.Orphan = true
		if ents, rErr := os.ReadDir(wtPath); rErr == nil && len(ents) == 0 {
			entry.Merged = true
		} else {
			entry.InspectErr = "not a git worktree"
		}
		return entry
	}
	if gitExecDir == "" || !pathExists(gitExecDir) {
		entry.Orphan = true
	}

	st, iErr := m.inspect(ctx, wtPath, entry.Info.BaseCommit, false)
	if iErr != nil {
		entry.InspectErr = iErr.Error()
		return entry
	}
	entry.Status = st
	entry.Dirty = st.Dirty
	if entry.Info.BaseCommit != "" && st.CommitsAhead == 0 {
		entry.Merged = true
	} else if gitExecDir != "" && pathExists(gitExecDir) {
		if wtHead, hErr := gitOut(ctx, wtPath, "rev-parse", "HEAD"); hErr == nil && wtHead != "" {
			entry.Merged = isWorktreeMerged(ctx, gitExecDir, wtHead, entry.Info.BaseCommit, entry.Info, entry.Tracked)
		}
	}
	return entry
}

// ListWorktrees discovers all worktrees under Manager.baseDir and/or tracked in
// Manager's metadata registry, returning their dirty, merged, and orphan status.
func (m *Manager) ListWorktrees(ctx context.Context) ([]WorktreeEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if m == nil || strings.TrimSpace(m.baseDir) == "" {
		return nil, nil
	}
	absBase := cleanAbsPath(m.baseDir)
	metaMap, err := m.listAllMeta(ctx)
	if err != nil {
		return nil, err
	}

	diskSeen := make(map[string]bool)
	var entries []WorktreeEntry

	if baseEnts, rdErr := os.ReadDir(absBase); rdErr == nil {
		for _, swEnt := range baseEnts {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if !swEnt.IsDir() || swEnt.Type()&os.ModeSymlink != 0 || strings.HasPrefix(swEnt.Name(), ".") {
				continue
			}
			swarmDir := filepath.Join(absBase, swEnt.Name())
			subEnts, subErr := os.ReadDir(swarmDir)
			if subErr != nil {
				continue
			}
			for _, memEnt := range subEnts {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				if !memEnt.IsDir() || memEnt.Type()&os.ModeSymlink != 0 || strings.HasPrefix(memEnt.Name(), ".") {
					continue
				}
				wtPath := cleanAbsPath(filepath.Join(swarmDir, memEnt.Name()))
				diskSeen[wtPath] = true
				var modTime time.Time
				if fi, fErr := memEnt.Info(); fErr == nil {
					modTime = fi.ModTime()
				}
				var metaPtr *worktreeMetaEntry
				if me, ok := metaMap[wtPath]; ok {
					cp := me
					metaPtr = &cp
				}
				entries = append(entries, m.inspectEntry(ctx, absBase, swEnt.Name(), memEnt.Name(), wtPath, modTime, metaPtr))
			}
		}
	} else if !os.IsNotExist(rdErr) {
		return nil, fmt.Errorf("worktree: read baseDir %q: %w", absBase, rdErr)
	}

	for wtPath, me := range metaMap {
		if diskSeen[wtPath] {
			continue
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if fi, sErr := os.Stat(wtPath); sErr == nil && fi.IsDir() {
			cp := me
			entries = append(entries, m.inspectEntry(ctx, absBase, "", "", wtPath, fi.ModTime(), &cp))
			continue
		}
		swID, memName := deriveSwarmMemberFromRel(absBase, wtPath, me.info.Branch)
		entries = append(entries, WorktreeEntry{
			Info:       me.info,
			SwarmID:    swID,
			MemberName: memName,
			Exists:     false,
			Tracked:    true,
			Orphan:     true,
			ModTime:    me.updatedAt,
		})
	}

	slices.SortFunc(entries, func(a, b WorktreeEntry) int {
		return cmp.Compare(a.Info.Path, b.Info.Path)
	})
	return entries, nil
}

// PruneOrphanWorktrees garbage-collects clean, merged worktrees (and stale metadata
// or empty swarm directories) whose swarm ID is not in activeSwarmIDs and whose
// modification time is at least maxAge old. Dirty and unmerged worktrees are
// always preserved.
func (m *Manager) PruneOrphanWorktrees(ctx context.Context, activeSwarmIDs map[string]bool, maxAge time.Duration) (*PruneResult, error) {
	return m.PruneOrphanWorktreesWithOptions(ctx, activeSwarmIDs, maxAge, PruneOptions{})
}

// PruneOrphanWorktreesWithOptions extends PruneOrphanWorktrees with DryRun and Force options.
func (m *Manager) PruneOrphanWorktreesWithOptions(ctx context.Context, activeSwarmIDs map[string]bool, maxAge time.Duration, opts PruneOptions) (*PruneResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	res := &PruneResult{}
	if m == nil || strings.TrimSpace(m.baseDir) == "" {
		return res, nil
	}
	absBase := cleanAbsPath(m.baseDir)
	entries, err := m.ListWorktrees(ctx)
	if err != nil {
		return res, err
	}

	activeSet := make(map[string]bool, len(activeSwarmIDs)*2)
	for sid, active := range activeSwarmIDs {
		if active && strings.TrimSpace(sid) != "" {
			activeSet[sid] = true
			activeSet[sanitizeSegment(sid)] = true
		}
	}

	now := time.Now()
	var candidates []WorktreeEntry
	for _, entry := range entries {
		if entry.SwarmID != "" && activeSet[entry.SwarmID] {
			res.SkippedActive = append(res.SkippedActive, entry.Info.Path)
			continue
		}
		if maxAge > 0 && !entry.ModTime.IsZero() && now.Sub(entry.ModTime) < maxAge {
			res.SkippedRecent = append(res.SkippedRecent, entry.Info.Path)
			continue
		}
		if entry.Exists && !opts.Force {
			if entry.InspectErr != "" {
				res.SkippedErrors = append(res.SkippedErrors, entry.Info.Path)
				continue
			}
			if entry.Dirty {
				res.SkippedDirty = append(res.SkippedDirty, entry.Info.Path)
				continue
			}
			if !entry.Merged {
				res.SkippedUnmerged = append(res.SkippedUnmerged, entry.Info.Path)
				continue
			}
		}
		candidates = append(candidates, entry)
	}

	dryRemoved := make(map[string]bool)
	var errs []error
	for len(candidates) > 0 {
		var deferred []WorktreeEntry
		progressed := false
		for _, entry := range candidates {
			hasChildren, childPaths := m.hasChildrenInMeta(entry.Info.Path)
			if opts.DryRun && hasChildren {
				hasChildren = slices.ContainsFunc(childPaths, func(cp string) bool {
					return !dryRemoved[cleanAbsPath(cp)]
				})
			}
			if hasChildren {
				deferred = append(deferred, entry)
				continue
			}
			if !entry.Exists {
				if opts.DryRun {
					dryRemoved[cleanAbsPath(entry.Info.Path)] = true
				} else {
					if delErr := m.deleteMeta(entry.Info.Path); delErr != nil {
						errs = append(errs, delErr)
						res.SkippedErrors = append(res.SkippedErrors, entry.Info.Path)
						continue
					}
					if gitExecDir := resolveGitExecDirForInfo(entry.Info); gitExecDir != "" && pathExists(gitExecDir) {
						_, _ = gitOut(ctx, gitExecDir, "worktree", "prune")
					}
					m.pruneEmptyParentDir(entry.Info.Path)
				}
				res.StaleMetaRemoved = append(res.StaleMetaRemoved, entry.Info.Path)
				progressed = true
				continue
			}

			if opts.DryRun {
				dryRemoved[cleanAbsPath(entry.Info.Path)] = true
				res.Pruned = append(res.Pruned, entry.Info.Path)
				progressed = true
				continue
			}

			gitExecDir := resolveGitExecDirForInfo(entry.Info)
			if !pathExists(filepath.Join(entry.Info.Path, ".git")) || gitExecDir == "" || !pathExists(gitExecDir) {
				emptyDir := false
				if ents, rErr := os.ReadDir(entry.Info.Path); rErr == nil && len(ents) == 0 {
					emptyDir = true
				}
				if !opts.Force && !emptyDir {
					res.SkippedErrors = append(res.SkippedErrors, entry.Info.Path)
					continue
				}
				if rmErr := os.RemoveAll(entry.Info.Path); rmErr != nil {
					errs = append(errs, rmErr)
					res.SkippedErrors = append(res.SkippedErrors, entry.Info.Path)
					continue
				}
				_ = m.deleteMeta(entry.Info.Path)
				m.pruneEmptyParentDir(entry.Info.Path)
				res.Pruned = append(res.Pruned, entry.Info.Path)
				progressed = true
				continue
			}

			_, rmErr := m.Remove(ctx, gitExecDir, entry.Info.Path, entry.Info.BaseCommit, opts.Force)
			if rmErr != nil {
				if errors.Is(rmErr, ErrHasActiveChildren) {
					deferred = append(deferred, entry)
					continue
				}
				errs = append(errs, rmErr)
				res.SkippedErrors = append(res.SkippedErrors, entry.Info.Path)
				continue
			}
			res.Pruned = append(res.Pruned, entry.Info.Path)
			progressed = true
		}
		if !progressed {
			for _, entry := range deferred {
				res.SkippedHasChildren = append(res.SkippedHasChildren, entry.Info.Path)
			}
			break
		}
		candidates = deferred
	}

	if baseEnts, rdErr := os.ReadDir(absBase); rdErr == nil {
		for _, swEnt := range baseEnts {
			if !swEnt.IsDir() || swEnt.Type()&os.ModeSymlink != 0 || strings.HasPrefix(swEnt.Name(), ".") {
				continue
			}
			if activeSet[swEnt.Name()] {
				continue
			}
			swarmDir := filepath.Join(absBase, swEnt.Name())
			if maxAge > 0 {
				if fi, fErr := swEnt.Info(); fErr == nil && now.Sub(fi.ModTime()) < maxAge {
					continue
				}
			}
			if subEnts, sErr := os.ReadDir(swarmDir); sErr == nil {
				wouldBeEmpty := len(subEnts) == 0
				if !wouldBeEmpty && opts.DryRun {
					wouldBeEmpty = !slices.ContainsFunc(subEnts, func(se os.DirEntry) bool {
						return !dryRemoved[cleanAbsPath(filepath.Join(swarmDir, se.Name()))]
					})
				}
				if wouldBeEmpty {
					if opts.DryRun {
						res.EmptyDirsRemoved = append(res.EmptyDirsRemoved, swarmDir)
					} else if cErr := m.CleanupSwarmDir(swEnt.Name()); cErr != nil {
						errs = append(errs, cErr)
					} else if !pathExists(swarmDir) {
						res.EmptyDirsRemoved = append(res.EmptyDirsRemoved, swarmDir)
					}
				}
			}
		}
	}
	return res, errors.Join(errs...)
}

func (m *Manager) pruneEmptyParentDir(wtPath string) {
	absBase, absParent := cleanAbsPath(m.baseDir), cleanAbsPath(filepath.Dir(wtPath))
	if absBase != "" && absParent != "" && filepath.Dir(absParent) == absBase {
		_ = removeDirIfEmpty(absParent)
	}
}
