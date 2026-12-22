package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/daemon"
	"github.com/WillBeebe/nectere/v2/internal/release"
	"github.com/WillBeebe/nectere/v2/internal/supervisor"
)

// FleetSupervisor coordinates the two-tier OTP supervision tree (RootSup -> ChildSup +
// ReleasePuller + RolloutCoordinator), uniform probation HealthGate, and atomic LKG rollback.
type FleetSupervisor struct {
	cfg          Config
	resolvedHost string
	rollbackMgr  *supervisor.RollbackManager
	pgidStore    *supervisor.PGIDStore
	procChild    *supervisor.ProcChild
	puller       *release.Puller
	rolloutCtrl  *release.RolloutController
	rootTree     *supervisor.Tree
	childTreeRef atomic.Pointer[supervisor.Tree]

	resolvedMu      sync.Mutex
	lastResolvedVer string

	pendingMu     sync.Mutex
	pendingTarget *release.StagedRelease
	rolloutWakeCh chan struct{}

	inProbation                  atomic.Bool
	childEscalatedSinceProbation atomic.Bool
	probationExitCh              chan error

	closeOnce sync.Once
}

var httpLoopbackClient = &http.Client{
	Transport: &http.Transport{
		Proxy:               nil,
		MaxIdleConns:        4,
		MaxIdleConnsPerHost: 2,
		IdleConnTimeout:     30 * time.Second,
	},
}

// NewFleetSupervisor constructs and initializes all wave-1 supervision and release components.
func NewFleetSupervisor(cfg Config) (*FleetSupervisor, error) {
	if strings.TrimSpace(cfg.DataDir) == "" {
		return nil, errors.New("DataDir is required")
	}
	absData, err := filepath.Abs(filepath.Clean(cfg.DataDir))
	if err != nil {
		return nil, err
	}
	cfg.DataDir = absData

	if strings.TrimSpace(cfg.ReleasesDir) == "" {
		cfg.ReleasesDir = filepath.Join(cfg.DataDir, "releases")
	}
	absRel, err := filepath.Abs(filepath.Clean(cfg.ReleasesDir))
	if err != nil {
		return nil, err
	}
	cfg.ReleasesDir = absRel

	if cfg.Platform == "" {
		cfg.Platform = runtime.GOOS + "/" + runtime.GOARCH
	}
	if cfg.Channel == "" {
		cfg.Channel = release.DefaultChannel
	}
	if cfg.RolloutMode == "" {
		cfg.RolloutMode = release.RolloutModeGracefulThenRequeue
	}
	if cfg.StartupTimeout <= 0 {
		cfg.StartupTimeout = supervisor.DefaultStartupTimeout
	}
	if cfg.MinStable <= 0 {
		cfg.MinStable = supervisor.DefaultMinStableWindow
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = release.DefaultPollInterval
	}
	if cfg.RestartWindow <= 0 {
		cfg.RestartWindow = supervisor.DefaultRestartWindow
	}
	if cfg.ShutdownGrace <= 0 {
		cfg.ShutdownGrace = supervisor.DefaultProcShutdownGrace
	}
	if cfg.HealthTimeout <= 0 {
		cfg.HealthTimeout = supervisor.DefaultHealthProbeTimeout
	}
	if cfg.Backoff.Initial <= 0 {
		cfg.Backoff = supervisor.BackoffPolicy{
			Initial: 200 * time.Millisecond,
			Max:     5 * time.Second,
			Factor:  2.0,
		}
	}
	if cfg.HostLabel == "" {
		if hn, hErr := os.Hostname(); hErr == nil && strings.TrimSpace(hn) != "" {
			cfg.HostLabel = strings.TrimSpace(hn)
		} else {
			cfg.HostLabel = "localhost"
		}
	}
	if cfg.HostRole == "" {
		cfg.HostRole = "worker"
	}

	if err := supervisor.VerifyNoDataDirSymlinks(cfg.DataDir, cfg.ReleasesDir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.DataDir, 0o700); err != nil {
		return nil, fmt.Errorf("create data dir %q: %w", cfg.DataDir, err)
	}

	rm, err := supervisor.NewRollbackManager(supervisor.RollbackConfig{
		ReleasesDir: cfg.ReleasesDir,
		DataDir:     cfg.DataDir,
	})
	if err != nil {
		return nil, err
	}

	pgidStore, err := supervisor.OpenPGIDStore(filepath.Join(cfg.DataDir, "child_procs.db"))
	if err != nil {
		return nil, err
	}
	reapCtx, reapCancel := context.WithTimeout(context.Background(), 10*time.Second)
	reapRep, reapErr := pgidStore.ReapOrphanPGIDs(reapCtx, supervisor.ReapOptions{})
	reapCancel()
	if reapErr != nil {
		_ = pgidStore.Close()
		return nil, fmt.Errorf("reap orphan pgids: %w", reapErr)
	}

	resolvedHost := daemon.ResolveHost(cfg.Host)
	if resolvedHost == "" {
		resolvedHost = daemon.HostAntigravity
	}

	sup := &FleetSupervisor{
		cfg:             cfg,
		resolvedHost:    resolvedHost,
		rollbackMgr:     rm,
		pgidStore:       pgidStore,
		rolloutWakeCh:   make(chan struct{}, 1),
		probationExitCh: make(chan error, 16),
	}
	if len(reapRep.Reaped) > 0 || len(reapRep.PrunedDead) > 0 {
		sup.logf("[nectere-sup] boot PGID hygiene: reaped=%d pruned_dead=%d skipped_live=%d",
			len(reapRep.Reaped), len(reapRep.PrunedDead), len(reapRep.SkippedLiveOwner))
	}

	if len(cfg.Sources) > 0 {
		trustedKeys, err := parseTrustedPublicKeys(cfg.RootPubSpecs)
		if err != nil {
			_ = pgidStore.Close()
			return nil, fmt.Errorf("release source configured without valid --root-pub: %w", err)
		}
		src, err := release.NewChainSourceFromURIs(cfg.Sources)
		if err != nil {
			_ = pgidStore.Close()
			return nil, err
		}
		drainSec := int(cfg.DrainTimeout.Round(time.Second).Seconds())
		if cfg.DrainTimeout > 0 && drainSec <= 0 {
			drainSec = 1
		}
		policy := release.RolloutPolicy{
			Waves:           append([]int(nil), release.DefaultRolloutWaves...),
			SoakSeconds:     release.DefaultSoakSeconds,
			Mode:            cfg.RolloutMode,
			DrainTimeoutSec: drainSec,
		}
		if cfg.DrainTimeout == 0 {
			// Preserve explicit zero drain timeout only via RolloutController when requested,
			// otherwise default is 180s.
			policy.Mode = cfg.RolloutMode
		}
		rc, err := release.NewRolloutController(release.RolloutControllerConfig{
			Policy:          policy,
			DefaultWaves:    release.DefaultRolloutWaves,
			AllowStandalone: cfg.AllowStandalone,
		})
		if err != nil {
			_ = pgidStore.Close()
			return nil, err
		}
		sup.rolloutCtrl = rc

		rmState := rm.State()
		puller, err := release.NewPuller(release.PullerConfig{
			Source:              src,
			TrustedKeys:         trustedKeys,
			Channel:             cfg.Channel,
			Platform:            cfg.Platform,
			ReleasesDir:         cfg.ReleasesDir,
			CurrentVersion:      rmState.Current,
			PollInterval:        cfg.PollInterval,
			DisableJitter:       cfg.DisableJitter,
			SupervisorStatePath: rm.StatePath(),
			IsBadVersion:        rm.IsBadVersion,
			OnVersionStaged:     sup.onVersionStaged,
			OnPollError: func(err error) {
				sup.logf("[nectere-sup] release poll error: %v", err)
			},
		})
		if err != nil {
			_ = pgidStore.Close()
			return nil, err
		}
		sup.puller = puller
	}

	childEnv := sup.buildChildEnv()
	var logFile string
	if cfg.ChildStdout == nil && cfg.ChildStderr == nil {
		logFile = filepath.Join(cfg.DataDir, "dag-runner.log")
	}

	procChild, err := supervisor.NewProcChild(supervisor.ProcConfig{
		ID:               "dag-runner",
		Kind:             "dag-runner",
		ResolveBinary:    sup.resolveBinary,
		Args:             []string{"--host=" + resolvedHost},
		Dir:              cfg.DataDir,
		BaseEnv:          sanitizedBaseEnv(os.Environ()),
		Env:              childEnv,
		RuntimeFile:      sup.runtimeFilePath(),
		LogFile:          logFile,
		Stdout:           cfg.ChildStdout,
		Stderr:           cfg.ChildStderr,
		Port:             cfg.Port,
		PortEnvVar:       supervisor.DefaultPortEnvVar,
		ReadyMode:        supervisor.ReadyRuntimeHTTPHealth,
		HealthPath:       supervisor.DefaultHealthPath,
		DrainPath:        supervisor.DefaultDrainPath,
		StartupTimeout:   cfg.StartupTimeout,
		DrainTimeout:     cfg.DrainTimeout,
		ShutdownGrace:    cfg.ShutdownGrace,
		HealthTimeout:    cfg.HealthTimeout,
		HeartbeatTimeout: cfg.HeartbeatTimeout,
		PGIDStore:        pgidStore,
		Restart:          supervisor.RestartPermanent,
		Backoff:          cfg.Backoff,
	})
	if err != nil {
		_ = pgidStore.Close()
		return nil, err
	}
	sup.procChild = procChild

	return sup, nil
}

// Close releases supervisor resources such as the SQLite PGID store.
func (s *FleetSupervisor) Close() {
	s.closeOnce.Do(func() {
		if s.pgidStore != nil {
			_ = s.pgidStore.Close()
		}
	})
}

// RollbackManager exposes the supervisor's RollbackManager.
func (s *FleetSupervisor) RollbackManager() *supervisor.RollbackManager { return s.rollbackMgr }

// Puller exposes the configured ReleasePuller (nil if no sources were configured).
func (s *FleetSupervisor) Puller() *release.Puller { return s.puller }

// PinnedPort returns the loopback port pinned for dag-runner across restarts.
func (s *FleetSupervisor) PinnedPort() int { return s.procChild.PinnedPort() }

// TriggerPull wakes the ReleasePuller immediately (used on SIGHUP).
func (s *FleetSupervisor) TriggerPull() {
	if s.puller != nil {
		s.puller.TriggerPoll()
	}
}

// Run executes the two-tier OTP supervision tree until ctx is canceled or root escalates.
func (s *FleetSupervisor) Run(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	// If neither fallback runner nor a staged release exists yet, perform one bounded
	// initial pull so a fresh host with only nectere-sup installed can bootstrap dag-runner.
	if s.puller != nil {
		if _, rerr := s.resolveBinary(ctx); rerr != nil {
			initCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			staged, perr := s.puller.PollOnce(initCtx)
			cancel()
			if perr == nil && staged != nil {
				_ = s.rollbackMgr.Activate(staged.Manifest.Version, s.cfg.MinStable)
				s.clearPendingTarget(staged.Manifest.Version)
			}
		}
	}

	if _, ok := s.rollbackMgr.PendingProbation(); ok {
		s.inProbation.Store(true)
	}

	childTreeCfg := supervisor.TreeConfig{
		Name:          "child-sup",
		Strategy:      supervisor.StrategyOneForOne,
		MaxRestarts:   s.cfg.MaxRestarts,
		ZeroRestarts:  s.cfg.MaxRestarts == 0,
		MaxWindow:     s.cfg.RestartWindow,
		ShutdownGrace: s.cfg.DrainTimeout + s.cfg.ShutdownGrace + 2*time.Second,
		OnEvent:       s.onChildTreeEvent,
	}

	childSupSpec := supervisor.ChildSpec{
		ID:            "child-sup",
		Type:          supervisor.ChildTypeSupervisor,
		Restart:       supervisor.RestartPermanent,
		ShutdownGrace: s.cfg.DrainTimeout + s.cfg.ShutdownGrace + 3*time.Second,
		Start: func(startCtx context.Context) (supervisor.ChildInstance, error) {
			// If ChildSup previously escalated while a candidate was in probation,
			// automatically roll back to LKG before booting the fresh ChildSup.
			if s.childEscalatedSinceProbation.Swap(false) {
				if prob, ok := s.rollbackMgr.PendingProbation(); ok {
					s.performRollback(prob.Version, "child supervisor exceeded restart intensity during probation")
				}
			}

			sub, err := supervisor.NewTree(childTreeCfg, s.procChild.ChildSpec())
			if err != nil {
				return nil, err
			}
			if err := sub.Start(startCtx); err != nil {
				// If a resumed probation candidate fails immediately on initial boot,
				// roll back to LKG/fallback and retry starting ChildSup once.
				if startCtx.Err() == nil {
					if prob, ok := s.rollbackMgr.PendingProbation(); ok {
						s.performRollback(prob.Version, "startup failed during probation: "+err.Error())
						subRetry, rerr := supervisor.NewTree(childTreeCfg, s.procChild.ChildSpec())
						if rerr != nil {
							return nil, rerr
						}
						if serr := subRetry.Start(startCtx); serr != nil {
							return nil, serr
						}
						s.childTreeRef.Store(subRetry)
						return subRetry, nil
					}
				}
				return nil, err
			}
			s.childTreeRef.Store(sub)
			return sub, nil
		},
	}

	specs := []supervisor.ChildSpec{childSupSpec}
	if s.puller != nil || s.hasPendingProbation() {
		specs = append(specs, supervisor.ChildSpec{
			ID:            "rollout-coordinator",
			Type:          supervisor.ChildTypeWorker,
			Restart:       supervisor.RestartPermanent,
			ShutdownGrace: 5 * time.Second,
			Run:           s.runRolloutCoordinator,
		})
	}
	if s.puller != nil {
		specs = append(specs, supervisor.ChildSpec{
			ID:            "release-puller",
			Type:          supervisor.ChildTypeWorker,
			Restart:       supervisor.RestartPermanent,
			ShutdownGrace: 5 * time.Second,
			Run: func(runCtx context.Context) error {
				err := s.puller.Run(runCtx)
				if errors.Is(err, context.Canceled) && runCtx.Err() != nil {
					return nil
				}
				return err
			},
		})
	}

	rootMaxRestarts := s.cfg.MaxRestarts * 2
	if rootMaxRestarts < 8 {
		rootMaxRestarts = 8
	}
	rootTree, err := supervisor.NewTree(supervisor.TreeConfig{
		Name:          "root-sup",
		Strategy:      supervisor.StrategyOneForOne,
		MaxRestarts:   rootMaxRestarts,
		MaxWindow:     s.cfg.RestartWindow,
		ShutdownGrace: s.cfg.DrainTimeout + s.cfg.ShutdownGrace + 10*time.Second,
		OnEvent: func(ev supervisor.TreeEvent) {
			if ev.Err != nil {
				s.logf("[nectere-sup] root tree event child=%s action=%s err=%v", ev.ChildID, ev.Action, ev.Err)
			}
		},
	}, specs...)
	if err != nil {
		return err
	}
	s.rootTree = rootTree

	return rootTree.Run(ctx)
}

func (s *FleetSupervisor) onChildTreeEvent(ev supervisor.TreeEvent) {
	if ev.Err != nil {
		s.logf("[nectere-sup] child-sup event child=%s action=%s err=%v", ev.ChildID, ev.Action, ev.Err)
	}
	if ev.Action == "escalate" {
		s.childEscalatedSinceProbation.Store(true)
	}
	if ev.ChildID == "dag-runner" && (ev.Action == "exit" || ev.Action == "panic" || ev.Action == "escalate") {
		if s.inProbation.Load() {
			err := ev.Err
			if err == nil {
				err = errors.New("child exited during probation")
			}
			select {
			case s.probationExitCh <- err:
			default:
			}
		}
	}
}

func (s *FleetSupervisor) onVersionStaged(_ context.Context, staged release.StagedRelease) error {
	s.pendingMu.Lock()
	s.pendingTarget = &staged
	s.pendingMu.Unlock()
	s.logf("[nectere-sup] staged verified release %s (%s)", staged.Manifest.Version, staged.Platform)
	select {
	case s.rolloutWakeCh <- struct{}{}:
	default:
	}
	return nil
}

func (s *FleetSupervisor) peekPendingTarget() (*release.StagedRelease, bool) {
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	if s.pendingTarget == nil {
		return nil, false
	}
	cp := *s.pendingTarget
	return &cp, true
}

func (s *FleetSupervisor) clearPendingTarget(version string) {
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	if s.pendingTarget != nil && s.pendingTarget.Manifest.Version == version {
		s.pendingTarget = nil
	}
}

func (s *FleetSupervisor) hasPendingProbation() bool {
	_, ok := s.rollbackMgr.PendingProbation()
	return ok
}

func (s *FleetSupervisor) runRolloutCoordinator(ctx context.Context) error {
	if prob, ok := s.rollbackMgr.PendingProbation(); ok {
		if err := s.runProbation(ctx, prob.Version); err != nil && ctx.Err() != nil {
			return nil
		}
	}

	for {
		if ctx.Err() != nil {
			return nil
		}
		target, ok := s.peekPendingTarget()
		if !ok {
			select {
			case <-ctx.Done():
				return nil
			case <-s.rolloutWakeCh:
				continue
			}
		}

		ver := target.Manifest.Version
		if s.rollbackMgr.IsBadVersion(ver) || s.rollbackMgr.State().Current == ver {
			s.clearPendingTarget(ver)
			continue
		}

		if s.rolloutCtrl != nil {
			policy := target.Manifest.Rollout.Clone()
			policy.ApplyDefaults()
			if s.cfg.RolloutMode != "" && (s.cfg.RolloutModeExplicit || s.cfg.RolloutMode != release.RolloutModeGracefulThenRequeue) {
				policy.Mode = s.cfg.RolloutMode
			}
			if s.cfg.DrainTimeout > 0 {
				sec := int(s.cfg.DrainTimeout.Round(time.Second).Seconds())
				if sec <= 0 {
					sec = 1
				}
				policy.DrainTimeoutSec = sec
			}
			if err := s.rolloutCtrl.SetTarget(ver, policy); err != nil {
				s.logf("[nectere-sup] invalid rollout target %s: %v", ver, err)
				s.clearPendingTarget(ver)
				continue
			}
		}

		baselineRollbacks := s.rollbackMgr.State().RollbackCount
		if err := s.driveRolloutForTarget(ctx, ver, baselineRollbacks); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			s.logf("[nectere-sup] rollout target %s ended: %v", ver, err)
		}
		s.clearPendingTarget(ver)
	}
}

func (s *FleetSupervisor) driveRolloutForTarget(ctx context.Context, targetVer string, baselineRollbacks int) error {
	var drainingSince time.Time
	var drainSent bool

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Abort if a newer staged target superseded this one.
		if latest, ok := s.peekPendingTarget(); ok && latest.Manifest.Version != targetVer {
			return nil
		}
		if s.rollbackMgr.IsBadVersion(targetVer) || s.rollbackMgr.State().Current == targetVer {
			return nil
		}

		if s.rolloutCtrl == nil {
			return s.activateAndVerify(ctx, targetVer)
		}

		rmState := s.rollbackMgr.State()
		activeTasks, idleDur := s.queryLocalWorkload(ctx)
		var tags []string
		if s.cfg.CanaryTag {
			tags = append(tags, "canary")
		}
		deltaRollbacks := rmState.RollbackCount - baselineRollbacks
		if deltaRollbacks < 0 {
			deltaRollbacks = 0
		}
		local := release.LocalWorkState{
			HostLabel:      s.cfg.HostLabel,
			Role:           s.cfg.HostRole,
			Tags:           tags,
			CurrentVersion: rmState.Current,
			RollbackCount:  deltaRollbacks,
			ActiveTasks:    activeTasks,
			IdleDuration:   idleDur,
			DrainingSince:  drainingSince,
		}
		var fleet []release.PeerStatus
		if s.cfg.FleetPeersFunc != nil {
			if peers, perr := s.cfg.FleetPeersFunc(ctx); perr == nil {
				fleet = peers
			}
		}

		decision := s.rolloutCtrl.Evaluate(local, fleet)
		switch decision.Action {
		case release.ActionNoop:
			return nil
		case release.ActionFreeze:
			s.logf("[nectere-sup] rollout frozen for %s: %s", targetVer, decision.Reason)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-s.rolloutWakeCh:
				return nil
			}
		case release.ActionWaitQuorum, release.ActionWaitCohort, release.ActionDeferBusy:
			waitDur := defaultRolloutTickWait
			if decision.SoakRemaining > 0 && decision.SoakRemaining < waitDur {
				waitDur = decision.SoakRemaining
			}
			if waitDur < 25*time.Millisecond {
				waitDur = 25 * time.Millisecond
			}
			if err := sleepOrWake(ctx, waitDur, s.rolloutWakeCh); err != nil {
				return err
			}
		case release.ActionDrain:
			if drainingSince.IsZero() {
				drainingSince = time.Now().UTC()
			}
			if !drainSent {
				s.sendDrainHook(ctx)
				drainSent = true
			}
			if err := sleepOrWake(ctx, defaultRolloutTickWait, nil); err != nil {
				return err
			}
		case release.ActionWaitDrain:
			waitDur := defaultRolloutTickWait
			if decision.DrainRemaining > 0 && decision.DrainRemaining < waitDur {
				waitDur = decision.DrainRemaining
			}
			if waitDur < 25*time.Millisecond {
				waitDur = 25 * time.Millisecond
			}
			if err := sleepOrWake(ctx, waitDur, nil); err != nil {
				return err
			}
		case release.ActionRequeueAndSwap, release.ActionSwapNow:
			return s.activateAndVerify(ctx, targetVer)
		}
	}
}

func (s *FleetSupervisor) activateAndVerify(ctx context.Context, targetVer string) error {
	if s.rollbackMgr.IsBadVersion(targetVer) {
		return fmt.Errorf("version %s is quarantined", targetVer)
	}
	if err := s.rollbackMgr.Activate(targetVer, s.cfg.MinStable); err != nil {
		return err
	}

	s.drainProbationExitCh()
	s.inProbation.Store(true)

	s.logf("[nectere-sup] activated %s in probation (%s); restarting dag-runner", targetVer, s.cfg.MinStable)
	if err := s.restartChildSafe(ctx); err != nil {
		if ctx.Err() != nil {
			s.inProbation.Store(false)
			return ctx.Err()
		}
		reason := fmt.Sprintf("startup failed for %s: %v", targetVer, err)
		s.inProbation.Store(false)
		rolledTo := s.performRollback(targetVer, reason)
		_ = s.ensureRunningAfterRollback(ctx, rolledTo)
		return errors.New(reason)
	}

	return s.runProbation(ctx, targetVer)
}

func (s *FleetSupervisor) runProbation(ctx context.Context, ver string) error {
	defer s.inProbation.Store(false)

	gate := supervisor.NewHealthGate(supervisor.HealthGateConfig{
		StartupTimeout:  s.cfg.StartupTimeout,
		MinStableWindow: s.cfg.MinStable,
		ProbeTimeout:    s.cfg.HealthTimeout,
		RuntimeFile:     s.runtimeFilePath(),
		HealthPath:      supervisor.DefaultHealthPath,
	})
	res := gate.Evaluate(ctx, s.probationExitCh)
	if ctx.Err() != nil {
		// Supervisor shutting down: do not falsely quarantine candidate on SIGTERM/SIGINT.
		return ctx.Err()
	}
	if res.Passed {
		if err := s.rollbackMgr.PromoteCurrent(ver); err != nil {
			return err
		}
		if s.puller != nil {
			_ = s.puller.SetCurrentVersion(ver)
		}
		s.logf("[nectere-sup] promoted %s to LKG after stable probation (%d probes)", ver, res.ProbeSuccesses)
		return nil
	}

	reason := res.Reason
	if reason == "" && res.Err != nil {
		reason = res.Err.Error()
	}
	rolledTo := s.performRollback(ver, reason)
	_ = s.ensureRunningAfterRollback(ctx, rolledTo)
	return fmt.Errorf("probation failed for %s: %s", ver, reason)
}

func (s *FleetSupervisor) performRollback(badVer, reason string) string {
	rolledTo, err := s.rollbackMgr.Rollback(reason)
	if err != nil && !errors.Is(err, supervisor.ErrNoLKG) {
		s.logf("[nectere-sup] rollback error for %s: %v", badVer, err)
	} else if rolledTo != "" {
		s.logf("[nectere-sup] rolled back %s -> LKG %s (reason: %s)", badVer, rolledTo, reason)
	} else {
		s.logf("[nectere-sup] quarantined %s and reverted to fallback runner (reason: %s)", badVer, reason)
	}
	if s.puller != nil {
		_ = s.puller.MarkBadVersion(badVer, reason)
		if rolledTo != "" {
			_ = s.puller.SetCurrentVersion(rolledTo)
		}
	}
	return rolledTo
}

func (s *FleetSupervisor) ensureRunningAfterRollback(ctx context.Context, expectedVer string) error {
	want := expectedVer
	if want == "" {
		want = fallbackVersionMarker
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		ct := s.waitForChildTree(ctx, 500*time.Millisecond)
		if ct != nil {
			snap := ct.Snapshot()
			if snap.Status == supervisor.TreeRunning && len(snap.Children) > 0 &&
				snap.Children[0].Status == supervisor.ChildRunning &&
				s.currentResolvedVersion() == want {
				return nil
			}
			err := ct.RestartChild(ctx, "dag-runner")
			if err == nil {
				return nil
			}
			if !errors.Is(err, supervisor.ErrTreeNotRunning) {
				return err
			}
		}
		if time.Now().After(deadline) {
			return errors.New("timed out restoring child-sup after rollback")
		}
		if err := sleepOrWake(ctx, 50*time.Millisecond, nil); err != nil {
			return err
		}
	}
}

func (s *FleetSupervisor) restartChildSafe(ctx context.Context) error {
	deadline := time.Now().Add(3 * time.Second)
	for {
		ct := s.waitForChildTree(ctx, 500*time.Millisecond)
		if ct != nil {
			err := ct.RestartChild(ctx, "dag-runner")
			if err == nil || !errors.Is(err, supervisor.ErrTreeNotRunning) {
				return err
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if time.Now().After(deadline) {
			return errors.New("child-sup unavailable for restart")
		}
		if err := sleepOrWake(ctx, 50*time.Millisecond, nil); err != nil {
			return err
		}
	}
}

func (s *FleetSupervisor) waitForChildTree(ctx context.Context, timeout time.Duration) *supervisor.Tree {
	deadline := time.Now().Add(timeout)
	for {
		if ct := s.childTreeRef.Load(); ct != nil {
			return ct
		}
		if ctx.Err() != nil || time.Now().After(deadline) {
			return nil
		}
		timer := time.NewTimer(20 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}

func (s *FleetSupervisor) drainProbationExitCh() {
	for {
		select {
		case <-s.probationExitCh:
		default:
			return
		}
	}
}

func (s *FleetSupervisor) resolveBinary(_ context.Context) (string, error) {
	fallback := s.discoverFallbackRunner()
	// Try canonical bin/dag-runner layout inside staged releases first, then root dag-runner,
	// and finally fallback runner.
	if p, err := s.rollbackMgr.ResolveBinary("bin/dag-runner", ""); err == nil {
		s.recordResolvedVersionFromPath(p)
		return p, nil
	}
	p, err := s.rollbackMgr.ResolveBinary("dag-runner", fallback)
	if err != nil {
		return "", err
	}
	s.recordResolvedVersionFromPath(p)
	return p, nil
}

func (s *FleetSupervisor) recordResolvedVersionFromPath(binPath string) {
	ver := fallbackVersionMarker
	versionsDir := s.rollbackMgr.VersionsDir() + string(filepath.Separator)
	if strings.HasPrefix(binPath, versionsDir) {
		rest := strings.TrimPrefix(binPath, versionsDir)
		if idx := strings.IndexByte(rest, filepath.Separator); idx > 0 {
			ver = rest[:idx]
		}
	}
	s.resolvedMu.Lock()
	s.lastResolvedVer = ver
	s.resolvedMu.Unlock()
}

func (s *FleetSupervisor) currentResolvedVersion() string {
	s.resolvedMu.Lock()
	defer s.resolvedMu.Unlock()
	return s.lastResolvedVer
}

func (s *FleetSupervisor) discoverFallbackRunner() string {
	var cands []string
	add := func(p string) {
		p = strings.TrimSpace(p)
		if p != "" {
			cands = append(cands, filepath.Clean(p))
		}
	}
	add(s.cfg.FallbackRunner)
	add(os.Getenv("NECTERE_DAG_RUNNER"))
	if s.cfg.PluginRoot != "" {
		add(filepath.Join(s.cfg.PluginRoot, "sidecars", "dag_runner", "dag-runner"))
		add(filepath.Join(s.cfg.PluginRoot, "bin", "dag-runner"))
	}
	if exe, err := os.Executable(); err == nil && strings.TrimSpace(exe) != "" {
		exeDir := filepath.Dir(filepath.Clean(exe))
		add(filepath.Join(exeDir, "dag-runner"))
		add(filepath.Join(exeDir, "..", "sidecars", "dag_runner", "dag-runner"))
	}
	if binDir := strings.TrimSpace(os.Getenv("NECTERE_BIN_DIR")); binDir != "" {
		add(filepath.Join(binDir, "dag-runner"))
	}
	for _, c := range cands {
		if isRegularExecutable(c) {
			return c
		}
	}
	if found, err := exec.LookPath("dag-runner"); err == nil && isRegularExecutable(found) {
		return found
	}
	return ""
}

func (s *FleetSupervisor) runtimeFilePath() string {
	return filepath.Join(s.cfg.DataDir, "runtime.json")
}

func (s *FleetSupervisor) queryLocalWorkload(ctx context.Context) (activeTasks int, idleDuration time.Duration) {
	rt, err := supervisor.ReadRuntimeInfo(s.runtimeFilePath())
	if err != nil || rt.Port <= 0 {
		return 0, 0
	}
	probeCtx, cancel := context.WithTimeout(ctx, s.cfg.HealthTimeout)
	defer cancel()

	url := fmt.Sprintf("http://127.0.0.1:%d%s", rt.Port, supervisor.DefaultHealthPath)
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, url, nil)
	if err != nil {
		return 0, 0
	}
	if rt.Token != "" {
		req.Header.Set("X-Sidecar-Token", rt.Token)
		req.Header.Set("Authorization", "Bearer "+rt.Token)
	}
	resp, err := httpLoopbackClient.Do(req)
	if err != nil {
		return 0, 0
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return 0, 0
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if err != nil {
		return 0, 0
	}
	var payload struct {
		ActiveTasks  *int `json:"active_tasks"`
		ActiveRuns   int  `json:"active_runs"`
		ActiveSwarms int  `json:"active_swarms"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(body), &payload); err != nil {
		return 0, 0
	}
	if payload.ActiveTasks != nil {
		return *payload.ActiveTasks, 0
	}
	return payload.ActiveRuns + payload.ActiveSwarms, 0
}

func (s *FleetSupervisor) sendDrainHook(ctx context.Context) {
	rt, err := supervisor.ReadRuntimeInfo(s.runtimeFilePath())
	if err != nil || rt.Port <= 0 {
		return
	}
	timeout := s.cfg.DrainTimeout
	if timeout <= 0 {
		timeout = supervisor.DefaultProcDrainTimeout
	}
	drainCtx, cancel := context.WithTimeout(ctx, min(timeout, 5*time.Second))
	defer cancel()

	endpoint := fmt.Sprintf("http://127.0.0.1:%d%s", rt.Port, supervisor.DefaultDrainPath)
	req, err := http.NewRequestWithContext(drainCtx, http.MethodPost, endpoint, nil)
	if err != nil {
		return
	}
	if rt.Token != "" {
		req.Header.Set("X-Sidecar-Token", rt.Token)
		req.Header.Set("Authorization", "Bearer "+rt.Token)
	}
	resp, err := httpLoopbackClient.Do(req)
	if err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 16<<10))
	_ = resp.Body.Close()
}

func (s *FleetSupervisor) buildChildEnv() []string {
	drainSec := int(s.cfg.DrainTimeout.Round(time.Second).Seconds())
	env := []string{
		"NECTERE_HOST=" + s.resolvedHost,
		"NECTERE_DATA_DIR=" + s.cfg.DataDir,
		"PLUGIN_DATA=" + s.cfg.DataDir,
		"ANTIGRAVITY_EXECUTABLE_DATA_DIR=" + s.cfg.DataDir,
		"NECTERE_RELEASES_DIR=" + s.cfg.ReleasesDir,
		"NECTERE_HOST_LABEL=" + s.cfg.HostLabel,
		"NECTERE_HOST_ROLE=" + s.cfg.HostRole,
		"NECTERE_ROLLOUT_MODE=" + s.cfg.RolloutMode,
		"NECTERE_DRAIN_TIMEOUT=" + s.cfg.DrainTimeout.String(),
		"NECTERE_DRAIN_TIMEOUT_SEC=" + strconv.Itoa(drainSec),
	}
	if s.cfg.PluginRoot != "" {
		env = append(env, "PLUGIN_ROOT="+s.cfg.PluginRoot)
	}
	env = append(env, s.cfg.ExtraChildEnv...)
	return env
}

func (s *FleetSupervisor) logf(format string, args ...any) {
	if s.cfg.Logger != nil {
		s.cfg.Logger(format, args...)
	}
}
