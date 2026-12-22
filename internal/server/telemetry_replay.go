package server

import (
	"context"
	"errors"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
)

// runIsolatedJevReplay executes ReplayHistoricalSwarms on a fresh ephemeral
// ShadowRunner derived from liveRunner so HTTP replay traffic never consumes
// the live runner's queue, QPS limiter, execution stats, or circuit-breaker
// capacity. Dry runs execute without allocating or touching any runner.
//
// The ephemeral replay runner is closed unconditionally before returning,
// whether replay completes, fails, or is canceled.
func runIsolatedJevReplay(
	ctx context.Context,
	liveRunner *decisions.ShadowRunner,
	swarmsDir string,
	opts ReplayOptions,
) (*ReplayResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if opts.DryRun {
		return ReplayHistoricalSwarms(ctx, swarmsDir, nil, opts)
	}
	if liveRunner == nil {
		return nil, errors.New("jev replay: ShadowRunner is required when dry_run is false")
	}

	replayRunner, err := liveRunner.NewIsolatedRunner()
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = replayRunner.Close()
	}()

	return ReplayHistoricalSwarms(ctx, swarmsDir, replayRunner, opts)
}
