package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/engine"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func clearSwarmAndEngineRunners(swarmMgr *swarm.Manager, engineMgr *engine.Manager) {
	if swarmMgr != nil {
		swarmMgr.SetRemoteControlBridge(nil)
		swarmMgr.SetRemoteDecisionEvaluator(nil)
		swarmMgr.SetRemoteMidTaskTaperFunc(nil)
		swarmMgr.SetDecisionsRunner(nil)
		swarmMgr.SetJevRunner(nil)
	}
	if engineMgr != nil {
		engineMgr.SetJevRunner(nil)
	}
}

func wireJevShadowRunner(dataDir string, swarmMgr *swarm.Manager, engineMgr *engine.Manager) *decisions.ShadowRunner {
	jevRunner := decisions.NewShadowRunnerFromEnv(dataDir)
	if swarmMgr != nil {
		swarmMgr.SetJevRunner(jevRunner)
		swarmMgr.SetDecisionsRunner(jevRunner)
	}
	if jevRunner != nil && jevRunner.Store() != nil {
		syncCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if _, err := jevRunner.Store().SyncExperimentScheduleFromFari(syncCtx, time.Now().UTC(), false); err != nil {
			log.Printf("[dag-runner] warning: fari experiment schedule sync failed: %v", err)
		} else if swarmMgr != nil {
			switch r := any(swarmMgr).(type) {
			case interface{ RefreshExperimentCache(context.Context) }:
				r.RefreshExperimentCache(syncCtx)
			case interface{ RefreshExperimentCache(context.Context) error }:
				_ = r.RefreshExperimentCache(syncCtx)
			}
		}
		cancel()
	}
	if engineMgr != nil {
		engineMgr.SetJevRunner(jevRunner)
	}
	return jevRunner
}

func wireDynamicModelPolicy(swarmMgr *swarm.Manager) swarm.DynamicModelPolicy {
	pol := swarm.DynamicModelPolicyFromEnv()
	if swarmMgr != nil {
		swarmMgr.SetDynamicModelPolicy(&pol)
	}
	return pol
}

func wireRuntimePolicies(swarmMgr *swarm.Manager, dataDir string) (swarm.DynamicModelPolicy, swarm.ContextCompactPolicy) {
	if swarmMgr != nil {
		swarmMgr.SetResidentTaperDefault(true)
	}
	taper, compact, ov, exists, err := swarm.ApplyRuntimePolicyOverride(swarmMgr, dataDir)
	if err != nil {
		log.Printf("[dag-runner] warning: load runtime policy override %q failed (using env defaults): %v", swarm.RuntimePolicyOverridePath(dataDir), err)
		return taper, compact
	}
	if exists && ov != nil {
		log.Printf("[dag-runner] loaded runtime policy override from %s (taper=%s/%d%% compact=%s/%d%%)",
			swarm.RuntimePolicyOverridePath(dataDir), taper.Mode, taper.TreatmentPct, compact.Mode, compact.TreatmentPct)
	}
	return taper, compact
}

func closeJevShadowRunner(jevRunner *decisions.ShadowRunner) {
	if jevRunner == nil {
		return
	}
	flushCtx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	_ = jevRunner.Flush(flushCtx)
	cancel()
	if err := jevRunner.Close(); err != nil {
		log.Printf("[dag-runner] warning: jev shadow runner close failed: %v", err)
	}
}

func runOfflineJevCLI(ctx context.Context, opts runnerOptions, exePath string, stdout io.Writer) error {
	if stdout == nil {
		stdout = os.Stdout
	}
	_, dataDir, pluginDataDir, _ := resolveRunnerPaths(opts.Host, exePath)
	if explicitDir := strings.TrimSpace(opts.DataDir); explicitDir != "" {
		if abs, err := filepath.Abs(explicitDir); err == nil {
			explicitDir = abs
		}
		dataDir = explicitDir
		pluginDataDir = explicitDir
	}
	loadNectereEnvFiles(nectereEnvCandidatePaths(pluginDataDir, dataDir))

	switch {
	case opts.SwarmGraphs:
		return runOfflineSwarmGraphs(opts, dataDir, stdout)
	case opts.JevReport:
		return runOfflineJevReport(ctx, opts, dataDir, stdout)
	case opts.JevReplay:
		return runOfflineJevReplay(ctx, opts, dataDir, stdout)
	case opts.JevExperiments:
		return runOfflineJevExperiments(ctx, opts, dataDir, stdout)
	default:
		return errors.New("no offline Jev command specified")
	}
}

func runOfflineSwarmGraphs(opts runnerOptions, dataDir string, stdout io.Writer) error {
	swarmsDir := strings.TrimSpace(opts.SwarmsDir)
	if swarmsDir == "" {
		swarmsDir = filepath.Join(dataDir, "swarms")
	}
	var lb *swarm.GraphMetricsLeaderboard
	if fi, err := os.Stat(swarmsDir); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("swarm-graphs: stat %q: %w", swarmsDir, err)
		}
		lb = swarm.AggregateGraphMetrics(nil, opts.Top)
		lb.SwarmsDir = swarmsDir
	} else if !fi.IsDir() {
		return fmt.Errorf("swarm-graphs: %q is not a directory", swarmsDir)
	} else {
		lb, err = swarm.ScanSwarmsGraphLeaderboard(swarmsDir, opts.Top)
		if err != nil {
			return err
		}
	}

	if opts.MutationsSet && !opts.Mutations {
		lb.TopMostMutated = []swarm.SwarmGraphRecord{}
	}
	if lb.TopLargest == nil {
		lb.TopLargest = []swarm.SwarmGraphRecord{}
	}
	if lb.TopDeepest == nil {
		lb.TopDeepest = []swarm.SwarmGraphRecord{}
	}
	if lb.TopMostMutated == nil {
		lb.TopMostMutated = []swarm.SwarmGraphRecord{}
	}
	return writeIndentedJSON(stdout, lb)
}

func runOfflineJevReport(ctx context.Context, opts runnerOptions, dataDir string, stdout io.Writer) error {
	target := dataDir
	if strings.TrimSpace(opts.DataDir) == "" {
		if envDB := strings.TrimSpace(decisions.ConfigFromEnv(dataDir).DBPath); envDB != "" {
			target = envDB
		}
	}
	rep, err := server.BuildTelemetryJevReport(ctx, nil, target, server.JevReportFilter{
		Source:            opts.Source,
		Experiment:        strings.TrimSpace(opts.Experiment),
		DisagreementLimit: opts.Disagreements,
		HideDisagreements: opts.DisagreementsSet && opts.Disagreements == 0,
	})
	if err != nil {
		return err
	}
	return writeIndentedJSON(stdout, rep)
}

func runOfflineJevExperiments(ctx context.Context, opts runnerOptions, dataDir string, stdout io.Writer) error {
	target := dataDir
	if strings.TrimSpace(opts.DataDir) == "" {
		if envDB := strings.TrimSpace(decisions.ConfigFromEnv(dataDir).DBPath); envDB != "" {
			target = envDB
		}
	}
	rep, err := server.BuildTelemetryJevExperimentsReport(ctx, nil, target, decisions.TaperExperimentFilter{
		ExperimentID:    strings.TrimSpace(opts.Experiment),
		Category:        opts.Category,
		CheckpointGroup: opts.CheckpointGroup,
		Since:           opts.SinceTime,
		Limit:           opts.Limit,
	})
	if err != nil {
		return err
	}
	return writeIndentedJSON(stdout, rep)
}

func runOfflineJevReplay(ctx context.Context, opts runnerOptions, dataDir string, stdout io.Writer) error {
	var exps []string
	for _, part := range strings.Split(opts.Experiments, ",") {
		if h := strings.ToLower(strings.TrimSpace(part)); h != "" {
			if !slices.Contains(server.DefaultReplayHooks, h) {
				return fmt.Errorf("unsupported --experiments hook %q (want one of %s)", part, strings.Join(server.DefaultReplayHooks, ", "))
			}
			if !slices.Contains(exps, h) {
				exps = append(exps, h)
			}
		}
	}

	explicitDir := strings.TrimSpace(opts.SwarmsDir)
	swarmsDir := explicitDir
	if swarmsDir == "" {
		swarmsDir = filepath.Join(dataDir, "swarms")
		if _, err := os.Stat(swarmsDir); errors.Is(err, os.ErrNotExist) {
			if len(exps) == 0 {
				exps = slices.Clone(server.DefaultReplayHooks)
			}
			model := strings.TrimSpace(opts.Model)
			if model == "" {
				model = decisions.DefaultModel
			}
			abModel := strings.TrimSpace(opts.ABModel)
			if abModel == "" {
				abModel = decisions.DefaultABModel
			}
			emptySC := decisions.ComputeScorecardFromEvaluations(nil, decisions.ScorecardFilter{}, decisions.DefaultScorecardThresholds())
			emptyExps := make([]decisions.Scorecard, 0, len(exps))
			for _, h := range exps {
				emptyExps = append(emptyExps, decisions.ComputeScorecardFromEvaluations(nil, decisions.ScorecardFilter{Hook: h}, decisions.DefaultScorecardThresholds()))
			}
			return writeIndentedJSON(stdout, &server.ReplayResult{
				Model:         model,
				ABModel:       abModel,
				Scorecard:     emptySC,
				Experiments:   emptyExps,
				Disagreements: []decisions.DisagreementRecord{},
				DryRun:        opts.DryRun,
			})
		}
	}

	var runner *decisions.ShadowRunner
	if !opts.DryRun {
		cfg := decisions.ConfigFromEnv(dataDir)
		cfg.Mode = decisions.ModeShadow
		if m := strings.TrimSpace(opts.Model); m != "" {
			cfg.Model = m
		}
		if ab := strings.TrimSpace(opts.ABModel); ab != "" {
			cfg.ABModel = ab
		}
		var err error
		runner, err = decisions.NewShadowRunner(cfg)
		if err != nil {
			return fmt.Errorf("init jev shadow runner for replay: %w", err)
		}
		defer closeJevShadowRunner(runner)
	}

	res, err := server.ReplayHistoricalSwarms(ctx, swarmsDir, runner, server.ReplayOptions{
		Experiments:       exps,
		Model:             opts.Model,
		ABModel:           opts.ABModel,
		Limit:             opts.Limit,
		DisagreementLimit: opts.Disagreements,
		DryRun:            opts.DryRun,
	})
	if err != nil {
		return err
	}
	return writeIndentedJSON(stdout, res)
}

func writeIndentedJSON(w io.Writer, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(w, string(raw))
	return err
}
