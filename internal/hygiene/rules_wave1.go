package hygiene

import (
	"context"
	"os"
	"path/filepath"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

const memberTmpMinAge = 6 * time.Hour

func init() {
	RegisterRule(Rule{
		Name:    activeconv.HygieneClassGoCache,
		Order:   10,
		ModeOf:  func(p Policy) Mode { return p.GoCacheMode },
		Ceiling: activeconv.AdvisoryAuto,
		Scan: func(ctx context.Context, rc *RuleContext) (activeconv.HygieneClass, error) {
			st, err := ScanGoCache(ctx, rc.Env.GoCache, goCacheTrim(rc, true))
			return activeconv.HygieneClass{
				Bytes: st.Bytes, Items: st.Files, ReclaimableBytes: st.ReclaimForBytes,
				BudgetBytes: rc.Policy.GoCacheMaxBytes,
			}, err
		},
		Reclaim: func(ctx context.Context, rc *RuleContext, dryRun bool) (ReclaimResult, error) {
			res, err := TrimGoCache(ctx, rc.Env.GoCache, goCacheTrim(rc, dryRun))
			return ReclaimResult{Items: res.Files, Bytes: res.Bytes, Skipped: res.Skipped, Cutoff: res.Cutoff, Root: rc.Env.GoCache, Partial: res.Partial}, err
		},
	})
	RegisterRule(Rule{
		Name:    activeconv.HygieneClassGoTmp,
		Order:   20,
		ModeOf:  func(p Policy) Mode { return p.GoTmpMode },
		Ceiling: activeconv.AdvisoryAuto,
		Scan: func(ctx context.Context, rc *RuleContext) (activeconv.HygieneClass, error) {
			res, err := ScanGoTemp(ctx, rc.Env.TempDir, goTmpReap(rc, true))
			return activeconv.HygieneClass{Bytes: res.Bytes, Items: res.Dirs, ReclaimableBytes: res.Bytes, ReclaimableItems: res.Dirs, Skipped: res.Skipped, Partial: res.Partial}, err
		},
		Reclaim: func(ctx context.Context, rc *RuleContext, dryRun bool) (ReclaimResult, error) {
			res, err := ReapGoTemp(ctx, rc.Env.TempDir, goTmpReap(rc, dryRun))
			return ReclaimResult{Items: res.Dirs, Bytes: res.Bytes, Skipped: res.Skipped, Root: rc.Env.TempDir, Partial: res.Partial}, err
		},
	})
	RegisterRule(Rule{
		Name:    activeconv.HygieneClassMemberTmp,
		Order:   30,
		ModeOf:  func(p Policy) Mode { return p.MemberTmpMode },
		Ceiling: activeconv.AdvisoryAuto,
		Scan: func(ctx context.Context, rc *RuleContext) (activeconv.HygieneClass, error) {
			res := reapScratch(ctx, rc, true)
			return activeconv.HygieneClass{Items: res.Items, Bytes: res.Bytes, ReclaimableItems: res.Items, ReclaimableBytes: res.Bytes, Skipped: res.Skipped}, nil
		},
		Reclaim: func(ctx context.Context, rc *RuleContext, dryRun bool) (ReclaimResult, error) {
			return reapScratch(ctx, rc, dryRun), nil
		},
	})
}

func goCacheTrim(rc *RuleContext, dry bool) TrimOptions {
	return TrimOptions{MaxBytes: rc.Policy.GoCacheMaxBytes, MinAge: rc.Policy.GoCacheMinAge, DryRun: dry, Now: rc.Env.Now()}
}

func goTmpReap(rc *RuleContext, dry bool) ReapOptions {
	return ReapOptions{MinAge: rc.Policy.GoTmpMinAge, DryRun: dry, Now: rc.Env.Now(), ProcRoot: rc.Env.ProcRoot, UID: rc.Env.UID}
}

// reapScratch removes leftover broker run and member temp roots under the
// scratch root (for example after a daemon crash). Held paths are skipped.
func reapScratch(ctx context.Context, rc *RuleContext, dry bool) ReclaimResult {
	root := rc.Env.ScratchRoot
	res := ReclaimResult{Root: root}
	ents, err := os.ReadDir(root)
	if err != nil {
		return res
	}
	senv := SafetyEnv{Home: rc.Env.Home, UID: rc.Env.UID, AllowedRoots: []string{root}, ProcRoot: rc.Env.ProcRoot}
	now := rc.Env.Now()
	for _, e := range ents {
		if ctx.Err() != nil {
			res.Partial = true
			break
		}
		p := filepath.Join(root, e.Name())
		fi, err := e.Info()
		if err != nil || !e.IsDir() || heldBy(rc.Held, p) {
			continue
		}
		stale, err := isDirStale(ctx, p, fi, memberTmpMinAge, now)
		if err != nil {
			if ctx.Err() != nil {
				res.Partial = true
				break
			}
			res.Skipped++
			continue
		}
		if !stale {
			continue
		}
		if err := CheckDeletable(p, senv); err != nil {
			res.Skipped++
			continue
		}
		var n int64
		if dry {
			n, _ = dirBytes(ctx, p)
		} else if n, err = RemoveTreeSafely(p, senv, false); err != nil {
			res.Skipped++
			continue
		}
		res.Items++
		res.Bytes += n
	}
	return res
}
