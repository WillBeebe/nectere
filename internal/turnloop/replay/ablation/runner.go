package ablation

import (
	"context"
	"fmt"
	"time"
)

// RunSuite executes all four preregistered offline paired ablations (A: depth vs
// width, B: starter Memoria + negative controls, C: Rework v2 + Evidence Critic
// conditional panel & 5,000-resample root-clustered bootstrap, D: zero-interference,
// authority boundary, redaction audit, and idempotent outbox/index invariants).
func RunSuite(ctx context.Context, cfg Config) (Report, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg = cfg.normalized()

	rep := Report{
		GeneratedAtUTC: time.Now().UTC(),
		Config:         cfg,
		Digests:        CollectPinnedDigests(),
	}

	depth, err := runDepthVsWidth(ctx)
	if err != nil {
		return rep, fmt.Errorf("ablation A (depth vs width): %w", err)
	}
	rep.DepthVsWidth = depth

	starter, err := runStarterMemoriaAblation(cfg)
	if err != nil {
		return rep, fmt.Errorf("ablation B (starter memoria): %w", err)
	}
	rep.StarterMemoria = starter

	cog, err := runTargetedCogitosAblation(ctx, cfg)
	if err != nil {
		return rep, fmt.Errorf("ablation C (targeted cogitos): %w", err)
	}
	rep.TargetedCogitos = cog

	inv, err := runInvariantAudit(ctx, cfg, depth, starter, cog)
	if err != nil {
		return rep, fmt.Errorf("ablation D (invariants): %w", err)
	}
	rep.Invariants = inv

	rep.AllPassed = depth.Passed && starter.Passed && cog.Passed && inv.Passed
	return rep, nil
}
