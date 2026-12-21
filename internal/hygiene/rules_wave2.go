package hygiene

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

const (
	EnvSwarmStateRetention     = "NECTERE_SWARM_STATE_RETENTION"
	defaultSwarmStateRetention = 14 * 24 * time.Hour

	gitLooseObjectsThreshold = 1000
	gitLooseBytesThreshold   = int64(64) << 20
	gitMultiPackThreshold    = 5
	gitPackBytesThreshold    = int64(512) << 20
	gitTempPackMinAge        = 24 * time.Hour
	orphanSwarmMinAge        = 24 * time.Hour
)

func init() {
	RegisterRule(Rule{
		Name:    activeconv.HygieneClassRemoteGoCache,
		Order:   40,
		ModeOf:  func(p Policy) Mode { return p.RemoteGoCacheMode },
		Ceiling: activeconv.AdvisoryAuto,
		Scan: func(ctx context.Context, rc *RuleContext) (activeconv.HygieneClass, error) {
			return scanOrReclaimRemoteGoCache(ctx, rc, true)
		},
		Reclaim: func(ctx context.Context, rc *RuleContext, dryRun bool) (ReclaimResult, error) {
			return reclaimRemoteGoCache(ctx, rc, dryRun)
		},
	})
	RegisterRule(Rule{
		Name:    activeconv.HygieneClassGitObjects,
		Order:   50,
		ModeOf:  func(p Policy) Mode { return p.GitObjectsMode },
		Ceiling: activeconv.AdvisoryWarn,
		Scan:    scanGitObjects,
	})
	RegisterRule(Rule{
		Name:    activeconv.HygieneClassSwarmState,
		Order:   60,
		ModeOf:  func(p Policy) Mode { return p.SwarmStateMode },
		Ceiling: activeconv.AdvisoryAuto,
		Scan: func(ctx context.Context, rc *RuleContext) (activeconv.HygieneClass, error) {
			cls, _, err := processSwarmState(ctx, rc, true)
			return cls, err
		},
		Reclaim: func(ctx context.Context, rc *RuleContext, dryRun bool) (ReclaimResult, error) {
			_, res, err := processSwarmState(ctx, rc, dryRun)
			return res, err
		},
	})
	RegisterRule(Rule{
		Name:    activeconv.HygieneClassDetectors,
		Order:   70,
		ModeOf:  func(p Policy) Mode { return p.DetectorsMode },
		Ceiling: activeconv.AdvisoryShadow,
		Scan:    scanDetectors,
	})
}

func scanOrReclaimRemoteGoCache(ctx context.Context, rc *RuleContext, dry bool) (activeconv.HygieneClass, error) {
	cls, _, err := runRemoteGoCache(ctx, rc, dry)
	return cls, err
}

func reclaimRemoteGoCache(ctx context.Context, rc *RuleContext, dry bool) (ReclaimResult, error) {
	_, res, err := runRemoteGoCache(ctx, rc, dry)
	return res, err
}

func runRemoteGoCache(ctx context.Context, rc *RuleContext, dry bool) (activeconv.HygieneClass, ReclaimResult, error) {
	root := filepath.Clean(rc.Env.RemoteGoCache)
	cls := activeconv.HygieneClass{BudgetBytes: rc.Policy.RemoteGoCacheMaxBytes}
	res := ReclaimResult{Root: root}
	if root == "" || root == "." {
		return cls, res, nil
	}
	fiRoot, err := os.Lstat(root)
	if err != nil {
		if os.IsNotExist(err) {
			return cls, res, nil
		}
		return cls, res, err
	}
	if !fiRoot.IsDir() || fiRoot.Mode()&fs.ModeSymlink != 0 {
		return cls, res, ErrUnsafePath
	}
	ents, err := os.ReadDir(root)
	if err != nil {
		return cls, res, err
	}
	now := rc.Env.Now()
	unusedFloor := rc.Policy.RemoteGoCacheUnused
	if unusedFloor <= 0 {
		unusedFloor = defaultRemoteGoCacheUnused
	}
	maxPerRepo := rc.Policy.RemoteGoCacheMaxBytes
	if maxPerRepo <= 0 {
		maxPerRepo = defaultRemoteGoCacheMaxBytes
	}
	senv := SafetyEnv{Home: rc.Env.Home, UID: rc.Env.UID, AllowedRoots: []string{root}, ProcRoot: rc.Env.ProcRoot}

	for _, e := range ents {
		if ctx.Err() != nil {
			cls.Partial, res.Partial = true, true
			break
		}
		if !e.IsDir() || e.Type()&fs.ModeSymlink != 0 {
			continue
		}
		p := filepath.Join(root, e.Name())
		if heldBy(rc.Held, p) {
			cls.Skipped++
			res.Skipped++
			continue
		}
		fi, err := e.Info()
		if err != nil {
			continue
		}
		stale, staleErr := isDirStale(ctx, p, fi, unusedFloor, now)
		if staleErr != nil {
			if ctx.Err() != nil {
				cls.Partial, res.Partial = true, true
				break
			}
			cls.Skipped++
			res.Skipped++
			continue
		}
		if stale {
			if err := CheckDeletable(p, senv); err != nil {
				cls.Skipped++
				res.Skipped++
				continue
			}
			dirSize, _ := dirBytes(ctx, p)
			cls.Bytes += dirSize
			cls.Items++
			if dry {
				cls.ReclaimableBytes += dirSize
				cls.ReclaimableItems++
				res.Items++
				res.Bytes += dirSize
				continue
			}
			removed, rErr := RemoveTreeSafely(p, senv, false)
			if rErr != nil {
				cls.Skipped++
				res.Skipped++
				continue
			}
			res.Items++
			res.Bytes += removed
			continue
		}

		trimOpts := TrimOptions{
			MaxBytes: maxPerRepo,
			MinAge:   rc.Policy.GoCacheMinAge,
			DryRun:   dry,
			Now:      now,
		}
		tr, tErr := TrimGoCache(ctx, p, trimOpts)
		if tErr != nil {
			cls.Skipped++
			res.Skipped++
			continue
		}
		cls.Bytes += tr.TotalBefore
		cls.Items++
		cls.Skipped += tr.Skipped
		res.Skipped += tr.Skipped
		if tr.Partial {
			cls.Partial, res.Partial = true, true
		}
		if tr.Files > 0 {
			cls.ReclaimableBytes += tr.Bytes
			cls.ReclaimableItems += tr.Files
			res.Items += tr.Files
			res.Bytes += tr.Bytes
			if !tr.Cutoff.IsZero() && (res.Cutoff.IsZero() || tr.Cutoff.After(res.Cutoff)) {
				res.Cutoff = tr.Cutoff
			}
		}
	}
	return cls, res, nil
}

func scanGitObjects(ctx context.Context, rc *RuleContext) (activeconv.HygieneClass, error) {
	var cls activeconv.HygieneClass
	seen := make(map[string]bool)
	var objDirs []string

	addRepo := func(repoDir string) {
		objDir := resolveGitObjectsDir(repoDir)
		if objDir == "" || seen[objDir] {
			return
		}
		seen[objDir] = true
		objDirs = append(objDirs, objDir)
	}

	for _, h := range rc.Held {
		if h.Path != "" {
			addRepo(h.Path)
		}
	}
	if rc.Env.ScratchRoot != "" {
		if ents, err := os.ReadDir(rc.Env.ScratchRoot); err == nil {
			for _, e := range ents {
				if e.IsDir() {
					addRepo(filepath.Join(rc.Env.ScratchRoot, e.Name()))
				}
			}
		}
	}
	if rc.Env.Home != "" {
		reposDir := filepath.Join(rc.Env.Home, "repos")
		if ents, err := os.ReadDir(reposDir); err == nil {
			for _, e := range ents {
				if e.IsDir() {
					addRepo(filepath.Join(reposDir, e.Name()))
				}
			}
		}
	}

	now := rc.Env.Now()
	for _, objDir := range objDirs {
		if ctx.Err() != nil {
			cls.Partial = true
			break
		}
		var looseFiles, packFiles int
		var looseBytes, packBytes, tmpBytes int64
		for i := range 256 {
			if ctx.Err() != nil {
				cls.Partial = true
				break
			}
			sub := filepath.Join(objDir, hex2(i))
			ents, err := os.ReadDir(sub)
			if err != nil {
				continue
			}
			for _, e := range ents {
				if !e.Type().IsRegular() {
					continue
				}
				if fi, err := e.Info(); err == nil {
					looseFiles++
					looseBytes += fi.Size()
				}
			}
		}
		if ents, err := os.ReadDir(filepath.Join(objDir, "pack")); err == nil {
			for _, e := range ents {
				if !e.Type().IsRegular() {
					continue
				}
				fi, err := e.Info()
				if err != nil {
					continue
				}
				name := e.Name()
				if strings.HasPrefix(name, "tmp_") && now.Sub(fi.ModTime()) >= gitTempPackMinAge {
					tmpBytes += fi.Size()
					continue
				}
				if strings.HasSuffix(name, ".pack") {
					packFiles++
					packBytes += fi.Size()
				}
			}
		}
		cls.Items++
		cls.Bytes += looseBytes + packBytes + tmpBytes
		bloated := looseFiles >= gitLooseObjectsThreshold ||
			looseBytes >= gitLooseBytesThreshold ||
			tmpBytes > 0 ||
			(packFiles > gitMultiPackThreshold && packBytes >= gitPackBytesThreshold)
		if bloated {
			cls.ReclaimableItems++
			reclaim := looseBytes + tmpBytes
			if reclaim == 0 && packFiles > gitMultiPackThreshold {
				reclaim = packBytes / 4
			}
			cls.ReclaimableBytes += reclaim
		}
	}
	if cls.ReclaimableItems > 0 {
		cls.Note = fmt.Sprintf("%d repo(s) can benefit from git gc --auto", cls.ReclaimableItems)
	}
	return cls, nil
}

func resolveGitObjectsDir(repoDir string) string {
	dotGit := filepath.Join(repoDir, ".git")
	fi, err := os.Lstat(dotGit)
	if err != nil {
		return ""
	}
	gitDir := dotGit
	if fi.Mode().IsRegular() && fi.Size() <= 4096 {
		raw, err := os.ReadFile(dotGit)
		if err != nil {
			return ""
		}
		for _, line := range strings.Split(string(raw), "\n") {
			if rest, ok := strings.CutPrefix(strings.TrimSpace(line), "gitdir:"); ok {
				gitDir = strings.TrimSpace(rest)
				if !filepath.IsAbs(gitDir) {
					gitDir = filepath.Join(repoDir, gitDir)
				}
				break
			}
		}
	}
	gitDir = filepath.Clean(gitDir)
	if commonRaw, err := os.ReadFile(filepath.Join(gitDir, "commondir")); err == nil {
		if common := strings.TrimSpace(string(commonRaw)); common != "" {
			if !filepath.IsAbs(common) {
				common = filepath.Join(gitDir, common)
			}
			gitDir = filepath.Clean(common)
		}
	}
	objDir := filepath.Join(gitDir, "objects")
	if ofi, err := os.Lstat(objDir); err == nil && ofi.IsDir() {
		return objDir
	}
	return ""
}

func isTerminalSwarmStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "completed", "cancelled", "pruned":
		return true
	default:
		return false
	}
}

func processSwarmState(ctx context.Context, rc *RuleContext, dry bool) (activeconv.HygieneClass, ReclaimResult, error) {
	var cls activeconv.HygieneClass
	var res ReclaimResult
	if strings.TrimSpace(rc.DataDir) == "" {
		return cls, res, nil
	}
	swarmsRoot := filepath.Clean(filepath.Join(rc.DataDir, "swarms"))
	res.Root = swarmsRoot
	fiRoot, err := os.Lstat(swarmsRoot)
	if err != nil {
		if os.IsNotExist(err) {
			return cls, res, nil
		}
		return cls, res, err
	}
	if !fiRoot.IsDir() || fiRoot.Mode()&fs.ModeSymlink != 0 {
		return cls, res, ErrUnsafePath
	}

	retention := envDuration(EnvSwarmStateRetention, defaultSwarmStateRetention)
	now := rc.Env.Now()
	senv := SafetyEnv{Home: rc.Env.Home, UID: rc.Env.UID, AllowedRoots: []string{swarmsRoot}, ProcRoot: rc.Env.ProcRoot}

	byID := make(map[string]SwarmActivity, len(rc.Swarms))
	for _, sw := range rc.Swarms {
		if sw.SwarmID != "" {
			byID[sw.SwarmID] = sw
		}
	}

	ents, err := os.ReadDir(swarmsRoot)
	if err != nil {
		return cls, res, err
	}
	for _, e := range ents {
		if ctx.Err() != nil {
			cls.Partial, res.Partial = true, true
			break
		}
		if !e.IsDir() || e.Type()&fs.ModeSymlink != 0 {
			continue
		}
		p := filepath.Join(swarmsRoot, e.Name())
		sz, _ := dirBytes(ctx, p)
		cls.Items++
		cls.Bytes += sz

		sw, known := byID[e.Name()]
		if !known || !isTerminalSwarmStatus(sw.Status) || heldBy(rc.Held, p) {
			continue
		}
		if !sw.UpdatedAt.IsZero() && now.Sub(sw.UpdatedAt) < retention {
			continue
		}
		fi, err := e.Info()
		if err != nil {
			continue
		}
		stale, staleErr := isDirStale(ctx, p, fi, retention, now)
		if staleErr != nil {
			if ctx.Err() != nil {
				cls.Partial, res.Partial = true, true
				break
			}
			cls.Skipped++
			res.Skipped++
			continue
		}
		if !stale {
			continue
		}
		if err := CheckDeletable(p, senv); err != nil {
			cls.Skipped++
			res.Skipped++
			continue
		}
		if dry {
			cls.ReclaimableItems++
			cls.ReclaimableBytes += sz
			res.Items++
			res.Bytes += sz
			continue
		}
		removed, rErr := RemoveTreeSafely(p, senv, false)
		if rErr != nil {
			cls.Skipped++
			res.Skipped++
			continue
		}
		res.Items++
		res.Bytes += removed
	}
	return cls, res, nil
}

func scanDetectors(ctx context.Context, rc *RuleContext) (activeconv.HygieneClass, error) {
	var cls activeconv.HygieneClass
	now := rc.Env.Now()
	var notes []string

	// 1. Orphaned swarm state dirs not present in rc.Swarms and older than 24h.
	orphanCount := 0
	if strings.TrimSpace(rc.DataDir) != "" {
		swarmsRoot := filepath.Clean(filepath.Join(rc.DataDir, "swarms"))
		known := make(map[string]bool, len(rc.Swarms))
		for _, sw := range rc.Swarms {
			if sw.SwarmID != "" {
				known[sw.SwarmID] = true
			}
		}
		if ents, err := os.ReadDir(swarmsRoot); err == nil {
			for _, e := range ents {
				if ctx.Err() != nil {
					cls.Partial = true
					break
				}
				if !e.IsDir() || e.Type()&fs.ModeSymlink != 0 || known[e.Name()] {
					continue
				}
				p := filepath.Join(swarmsRoot, e.Name())
				if heldBy(rc.Held, p) {
					continue
				}
				fi, err := e.Info()
				if err != nil {
					continue
				}
				if stale, sErr := isDirStale(ctx, p, fi, orphanSwarmMinAge, now); sErr == nil && stale {
					sz, _ := dirBytes(ctx, p)
					orphanCount++
					cls.Items++
					cls.Bytes += sz
					cls.ReclaimableItems++
					cls.ReclaimableBytes += sz
				}
			}
		}
	}
	if orphanCount > 0 {
		notes = append(notes, fmt.Sprintf("orphan_swarms=%d", orphanCount))
	}

	// 2. Stale held paths pointing to missing directories.
	staleHeld := 0
	for _, h := range rc.Held {
		if h.Path == "" {
			continue
		}
		if _, err := os.Lstat(h.Path); errors.Is(err, os.ErrNotExist) {
			staleHeld++
			cls.Items++
		}
	}
	if staleHeld > 0 {
		notes = append(notes, fmt.Sprintf("stale_held=%d", staleHeld))
	}

	// 3. Low disk pressure (<15% free).
	diskPath := rc.Env.Home
	if diskPath == "" {
		diskPath = rc.Env.TempDir
	}
	if free, total, ok := diskUsage(diskPath); ok && total > 0 && free*100/total < 15 {
		cls.Items++
		notes = append(notes, fmt.Sprintf("low_disk_free=%s", activeconv.FormatBytes(int64(free))))
	}

	cls.Note = strings.Join(notes, " ")
	return cls, nil
}
