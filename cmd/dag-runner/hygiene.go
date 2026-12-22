package main

import (
	"context"
	"log"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/hygiene"
)

// startHostHygiene runs a host hygiene census at boot and then every interval.
// Rules reclaim only in auto mode (NECTERE_ADV_*=auto); otherwise they log
// what auto would remove. Destructive passes wait while the build broker has
// work in flight.
func startHostHygiene(ctx context.Context, pluginDataDir, dataDir string, broker *buildbroker.Broker, interval time.Duration) {
	busy := func() bool {
		if broker == nil {
			return false
		}
		st := broker.Stats()
		return st.InFlightSem > 0 || st.ActiveFlights > 0
	}
	pass := func(surface string) {
		passCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		rep, err := hygiene.Run(passCtx, hygiene.RunOptions{
			Env:     hygiene.Env{PluginDataDir: pluginDataDir},
			Surface: surface,
			Actor:   "dag-runner",
			Reclaim: true,
			Busy:    busy,
			DataDir: dataDir,
		})
		if err != nil {
			log.Printf("[dag-runner] host hygiene %s: %v", surface, err)
			return
		}
		var reclaimed int64
		for _, r := range rep.Reclaimed {
			if !r.DryRun {
				reclaimed += r.Bytes
			}
		}
		log.Printf("[dag-runner] host hygiene %s: classes=%d reclaimable=%d reclaimed=%d errors=%d",
			surface, len(rep.Shard.Classes), rep.Shard.ReclaimableTotal(), reclaimed, len(rep.Errors))
	}
	go func() {
		pass("daemon_boot")
		if interval <= 0 {
			return
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				pass("daemon_periodic")
			}
		}
	}()
}
