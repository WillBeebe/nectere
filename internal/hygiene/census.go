package hygiene

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

var (
	registryMu sync.Mutex
	registry   []Rule
)

func registerRule(r Rule) {
	if r.Name == "" || r.Scan == nil {
		return
	}
	registryMu.Lock()
	defer registryMu.Unlock()
	for i, cur := range registry {
		if cur.Name == r.Name {
			registry[i] = r
			return
		}
	}
	registry = append(registry, r)
}

func defaultRules() []Rule {
	registryMu.Lock()
	out := append([]Rule(nil), registry...)
	registryMu.Unlock()
	slices.SortFunc(out, func(a, b Rule) int {
		if a.Order != b.Order {
			return a.Order - b.Order
		}
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

const defaultRunBudget = 30 * time.Second

func run(ctx context.Context, opts RunOptions) (RunReport, error) {
	env := resolveEnv(opts.Env)
	policy := PolicyFromEnv()
	if opts.Policy != nil {
		policy = *opts.Policy
	}
	rules := opts.Rules
	if rules == nil {
		rules = defaultRules()
	}
	budget := opts.Budget
	if budget <= 0 {
		budget = defaultRunBudget
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()

	now := env.Now()
	host, _ := os.Hostname()
	rep := RunReport{Shard: activeconv.HostHygieneShard{
		Schema:    activeconv.HostHygieneSchema,
		Host:      host,
		UpdatedAt: now.UTC(),
		Surface:   opts.Surface,
	}}

	if env.PluginDataDir != "" {
		unlock, err := lockHygieneDir(env.PluginDataDir)
		if err != nil {
			return rep, err
		}
		defer unlock()
	}

	diskPath := env.Home
	if diskPath == "" {
		diskPath = env.TempDir
	}
	if free, total, ok := diskUsage(diskPath); ok {
		rep.Shard.DiskPath, rep.Shard.DiskFreeBytes, rep.Shard.DiskTotalBytes = diskPath, free, total
	}

	rc := &RuleContext{Env: env, Policy: policy, Surface: opts.Surface, Actor: opts.Actor, Busy: opts.Busy, Held: opts.Held, Swarms: opts.Swarms, DataDir: opts.DataDir}
	for _, r := range rules {
		explicit := slices.Contains(opts.Classes, r.Name)
		if len(opts.Classes) > 0 && !explicit {
			continue
		}
		mode := activeconv.AdvisoryShadow
		if r.ModeOf != nil {
			mode = r.ModeOf(policy)
		}
		if opts.Force && explicit {
			mode = activeconv.AdvisoryAuto
		}
		mode = capMode(mode, r.Ceiling)
		if mode == activeconv.AdvisoryOff {
			continue
		}
		start := time.Now()
		class, err := r.Scan(ctx, rc)
		class.Name, class.Mode = r.Name, mode
		if err != nil {
			rep.Errors = append(rep.Errors, fmt.Sprintf("%s scan: %v", r.Name, err))
		}
		if opts.Reclaim && r.Reclaim != nil && ctx.Err() == nil {
			dry := opts.DryRun || !mode.AllowsAuto()
			if !dry && rc.Busy != nil && rc.Busy() {
				class.Note = strings.TrimSpace(class.Note + " skipped: busy")
			} else {
				res, rErr := r.Reclaim(ctx, rc, dry)
				if rErr != nil {
					rep.Errors = append(rep.Errors, fmt.Sprintf("%s reclaim: %v", r.Name, rErr))
				}
				rec := activeconv.ReclaimRecord{
					Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
					Class:     r.Name, Mode: mode, DryRun: dry, Actor: opts.Actor, Surface: opts.Surface,
					Items: res.Items, Bytes: res.Bytes, Skipped: res.Skipped, Root: res.Root,
				}
				if !res.Cutoff.IsZero() {
					rec.Cutoff = res.Cutoff.UTC().Format(time.RFC3339)
				}
				if res.Items > 0 || res.Skipped > 0 {
					if opts.Signer != nil {
						if sErr := opts.Signer(&rec); sErr != nil {
							rep.Errors = append(rep.Errors, fmt.Sprintf("%s sign: %v", r.Name, sErr))
						}
					}
					if env.PluginDataDir != "" {
						if aErr := activeconv.AppendReclaimRecord(env.PluginDataDir, rec); aErr != nil {
							rep.Errors = append(rep.Errors, fmt.Sprintf("%s audit: %v", r.Name, aErr))
						}
					}
					rep.Reclaimed = append(rep.Reclaimed, rec)
				}
				if !dry {
					class.Bytes -= res.Bytes
					class.Items -= res.Items
					class.ReclaimableBytes, class.ReclaimableItems = 0, 0
				}
				class.Skipped += res.Skipped
				class.Partial = class.Partial || res.Partial
			}
		}
		rep.Shard.Classes = append(rep.Shard.Classes, class)
		if env.PluginDataDir != "" && mode == activeconv.AdvisoryShadow {
			_ = activeconv.AppendShadowEvent(env.PluginDataDir, "hygiene_"+r.Name, "", activeconv.ShadowEvent{
				Rule: "hygiene_" + r.Name, Surface: opts.Surface, Mode: mode, Host: host,
				Counts:          map[string]int{"items": class.Items, "reclaimable_items": class.ReclaimableItems, "reclaimable_mib": int(class.ReclaimableBytes >> 20)},
				ElapsedUS:       time.Since(start).Microseconds(),
				BudgetExhausted: ctx.Err() != nil,
			})
		}
	}
	rep.Shard.Fingerprint = rep.Shard.ComputeFingerprint()
	if env.PluginDataDir != "" {
		if err := activeconv.WriteHostHygieneShard(env.PluginDataDir, rep.Shard); err != nil {
			rep.Errors = append(rep.Errors, "write shard: "+err.Error())
		}
	}
	return rep, nil
}

func lockHygieneDir(base string) (func(), error) {
	dir := activeconv.HygieneDir(base)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, ".lock"), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("hygiene: another pass is running: %w", err)
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		f.Close()
	}, nil
}

func diskUsage(path string) (free, total uint64, ok bool) {
	var st syscall.Statfs_t
	if path == "" || syscall.Statfs(path, &st) != nil {
		return 0, 0, false
	}
	return st.Bavail * uint64(st.Bsize), st.Blocks * uint64(st.Bsize), true
}

// heldBy reports whether p is a held path or inside one.
func heldBy(held []activeconv.HeldPath, p string) bool {
	for _, h := range held {
		if h.Path != "" && (h.Path == p || strictlyInside(p, h.Path) || strictlyInside(h.Path, p)) {
			return true
		}
	}
	return false
}
