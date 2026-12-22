package main

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

const worktreeHygieneRule = "worktree_cleanup"

func readNonSymlinkJSONFiles[T any](dir string, onItem func(T)) {
	if strings.TrimSpace(dir) == "" {
		return
	}
	dInfo, err := os.Lstat(dir)
	if err != nil || dInfo.Mode()&os.ModeSymlink != 0 || !dInfo.IsDir() {
		return
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, ent := range entries {
		name := ent.Name()
		if ent.IsDir() || ent.Type()&os.ModeSymlink != 0 || !strings.HasSuffix(name, ".json") {
			continue
		}
		f, oErr := os.OpenFile(filepath.Join(dir, name), os.O_RDONLY|syscall.O_NOFOLLOW, 0)
		if oErr != nil {
			continue
		}
		fi, sErr := f.Stat()
		if sErr != nil || !fi.Mode().IsRegular() {
			_ = f.Close()
			continue
		}
		raw, rErr := io.ReadAll(io.LimitReader(f, 1<<20))
		_ = f.Close()
		if rErr != nil {
			continue
		}
		var item T
		if json.Unmarshal(raw, &item) == nil {
			onItem(item)
		}
	}
}

func hygieneBaseDirs(pluginDataDir string) []string {
	dirs := activeconv.ActiveConvsBaseDirs()
	if p := strings.TrimSpace(pluginDataDir); p != "" {
		clean := filepath.Clean(p)
		if !slices.Contains(dirs, clean) {
			dirs = append(dirs, clean)
		}
	}
	return dirs
}

func runWorktreeHygienePass(ctx context.Context, pluginDataDir string, wtMgr *worktree.Manager, swarmMgr *swarm.Manager, surface string) *worktree.HygieneReport {
	mode := activeconv.ParseAdvisoryMode(activeconv.EnvAdvWorktree, activeconv.DefaultWorktreeCleanupMode)
	if mode == activeconv.AdvisoryOff {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	passCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	baseDirs := hygieneBaseDirs(pluginDataDir)
	activeSwarms := collectActiveSwarmIDs(swarmMgr)
	activePaths := make(map[string]bool)
	var repoRoots []string
	seenRoots := make(map[string]struct{})
	addRepoRoot := func(p string) {
		norm := activeconv.NormalizeWorkspaceKey(p)
		if norm == "" {
			return
		}
		if _, dup := seenRoots[norm]; dup {
			return
		}
		seenRoots[norm] = struct{}{}
		repoRoots = append(repoRoots, filepath.FromSlash(norm))
	}

	for _, baseDir := range baseDirs {
		readNonSymlinkJSONFiles[activeconv.Meta](activeconv.ShardsDir(baseDir), func(meta activeconv.Meta) {
			if sid := strings.TrimSpace(meta.SwarmID); sid != "" && activeconv.IsActiveMemberStatus(meta.Status) {
				activeSwarms[sid] = true
			}
			for _, se := range meta.Swarms {
				if sid := strings.TrimSpace(se.SwarmID); sid != "" && activeconv.IsActiveMemberStatus(se.Status) {
					activeSwarms[sid] = true
				}
			}
		})
		readNonSymlinkJSONFiles[activeconv.WorkspaceMarker](activeconv.WorkspaceMarkersDir(baseDir), func(m activeconv.WorkspaceMarker) {
			if m.ActiveSwarms <= 0 && m.ActiveSolos <= 0 {
				return
			}
			if ws := activeconv.NormalizeWorkspaceKey(m.WSKey); ws != "" {
				activePaths[ws] = true
				addRepoRoot(ws)
			}
			if cd := activeconv.NormalizeWorkspaceKey(m.GitCommonDir); cd != "" && filepath.Base(filepath.FromSlash(cd)) == ".git" {
				addRepoRoot(filepath.Dir(filepath.FromSlash(cd)))
			}
		})
	}

	if swarmMgr != nil {
		if reports, err := swarmMgr.ListActiveWorkspaces(passCtx); err == nil {
			for _, rep := range reports {
				if rep == nil {
					continue
				}
				if ws := activeconv.NormalizeWorkspaceKey(rep.WSKey); ws != "" {
					activePaths[ws] = true
					addRepoRoot(ws)
				}
				if cd := activeconv.NormalizeWorkspaceKey(rep.GitCommonDir); cd != "" && filepath.Base(filepath.FromSlash(cd)) == ".git" {
					addRepoRoot(filepath.Dir(filepath.FromSlash(cd)))
				}
			}
		}
	}

	for _, root := range comlinkbridge.RepoSearchRootsFromEnv() {
		entries, err := os.ReadDir(root)
		if err != nil {
			continue
		}
		for _, ent := range entries {
			if !ent.IsDir() || ent.Type()&os.ModeSymlink != 0 {
				continue
			}
			repoDir := filepath.Join(root, ent.Name())
			gitInfo, statErr := os.Lstat(filepath.Join(repoDir, ".git"))
			if statErr != nil || gitInfo.Mode()&os.ModeSymlink != 0 || !gitInfo.IsDir() {
				continue
			}
			addRepoRoot(repoDir)
		}
	}

	report, err := worktree.AuditHygiene(passCtx, wtMgr, worktree.HygieneOptions{
		RepoRoots:      repoRoots,
		ActiveSwarms:   activeSwarms,
		ActivePaths:    activePaths,
		AutoPruneClean: mode.AllowsAuto(),
	})
	if err != nil {
		log.Printf("[dag-runner] warning: worktree_hygiene surface=%s err=%v", surface, err)
		if report == nil {
			return nil
		}
	}

	if strings.TrimSpace(pluginDataDir) != "" {
		now := time.Now().UTC()
		keep := make(map[string]struct{}, len(report.Repos))
		for commonDir, sum := range report.Repos {
			if sum == nil {
				continue
			}
			normCD := activeconv.NormalizeWorkspaceKey(commonDir)
			if normCD == "" {
				continue
			}
			shard := activeconv.WorktreeHygieneShard{
				CommonGitDir:   normCD,
				RepoName:       sum.RepoName,
				UpdatedAt:      now,
				Fingerprint:    sum.Fingerprint,
				ManagedClean:   sum.ManagedClean,
				UnmanagedClean: sum.UnmanagedClean,
				PrunableMeta:   sum.PrunableMeta,
				Dirty:          sum.Dirty,
				Unmerged:       sum.Unmerged,
				StaleMeta:      sum.StaleMeta,
				EmptyDirs:      sum.EmptyDirs,
			}
			if shard.ActionableTotal() > 0 {
				keep[normCD] = struct{}{}
				if wErr := activeconv.WriteWorktreeHygieneShard(pluginDataDir, shard); wErr != nil {
					log.Printf("[dag-runner] warning: write worktree hygiene shard repo=%q err=%v", sum.RepoName, wErr)
				}
			} else if rErr := activeconv.RemoveWorktreeHygieneShard(pluginDataDir, normCD); rErr != nil {
				log.Printf("[dag-runner] warning: remove worktree hygiene shard repo=%q err=%v", sum.RepoName, rErr)
			}
		}
		if !report.BudgetExhausted {
			if pErr := activeconv.PruneWorktreeHygieneShards(pluginDataDir, keep); pErr != nil {
				log.Printf("[dag-runner] warning: prune worktree hygiene shards err=%v", pErr)
			}
		}
	}

	counts := make(map[string]int)
	for _, b := range []struct {
		name string
		n    int
	}{
		{"managed_clean", report.ManagedClean},
		{"unmanaged_clean", report.UnmanagedClean},
		{"prunable_meta", report.PrunableMeta},
		{"dirty", report.Dirty},
		{"unmerged", report.Unmerged},
		{"stale_meta", report.StaleMeta},
		{"empty_dirs", report.EmptyDirs},
		{"pruned_managed", report.PrunedManaged},
		{"pruned_admin_meta", report.PrunedAdminMeta},
		{"skipped_active", report.SkippedActive},
		{"skipped_locked", report.SkippedLocked},
		{"skipped_recent", report.SkippedRecent},
		{"skipped_dirty", report.SkippedDirty},
		{"skipped_unmerged", report.SkippedUnmerged},
		{"skipped_partial_clone", report.SkippedPartialClone},
		{"skipped_symlink", report.SkippedSymlink},
		{"skipped_errors", report.SkippedErrors},
	} {
		if b.n > 0 {
			counts[b.name] = b.n
			telemetry.Default().Wake.ObserveWorkspaceDecision(string(mode) + "." + worktreeHygieneRule + "." + b.name)
		}
	}
	if len(counts) == 0 {
		counts = nil
	}

	pruned := report.PrunedManaged + report.PrunedAdminMeta
	actionable := report.ActionableTotal()
	_ = activeconv.AppendShadowEvent(pluginDataDir, worktreeHygieneRule, "", activeconv.ShadowEvent{
		Rule:            worktreeHygieneRule,
		Surface:         surface,
		Mode:            mode,
		Emitted:         false,
		Acted:           pruned > 0,
		Counts:          counts,
		ElapsedUS:       report.Elapsed.Microseconds(),
		BudgetExhausted: report.BudgetExhausted,
	})

	if actionable > 0 || pruned > 0 || report.BudgetExhausted {
		log.Printf("[dag-runner] worktree_hygiene surface=%s mode=%s repos=%d actionable=%d managed_clean=%d unmanaged_clean=%d prunable=%d dirty=%d unmerged=%d stale_meta=%d pruned_managed=%d pruned_admin=%d budget_exhausted=%v elapsed_ms=%d",
			surface, mode, len(report.Repos), actionable, report.ManagedClean, report.UnmanagedClean, report.PrunableMeta,
			report.Dirty, report.Unmerged, report.StaleMeta, report.PrunedManaged, report.PrunedAdminMeta, report.BudgetExhausted, report.Elapsed.Milliseconds())
	}
	return report
}

func startPeriodicWorktreeHygiene(ctx context.Context, pluginDataDir string, wtMgr *worktree.Manager, swarmMgr *swarm.Manager, interval time.Duration) {
	if interval <= 0 {
		return
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				runWorktreeHygienePass(ctx, pluginDataDir, wtMgr, swarmMgr, "daemon_periodic")
			}
		}
	}()
}
