package supervisor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	// DefaultStartupTimeout matches NECTERE_SUP_STARTUP_TIMEOUT default (15s).
	DefaultStartupTimeout = 15 * time.Second
	// DefaultMinStableWindow matches NECTERE_SUP_MIN_STABLE default (30s).
	DefaultMinStableWindow = 30 * time.Second
	// DefaultProbeInterval is the default polling cadence during startup and probation.
	DefaultProbeInterval = 500 * time.Millisecond
	// DefaultMaxConsecutiveProbeFailures is the default consecutive failed probes allowed before failing probation.
	DefaultMaxConsecutiveProbeFailures = 3
)

// ProbationPhase identifies the stage reached during a HealthGate evaluation.
type ProbationPhase string

const (
	PhaseStartup   ProbationPhase = "startup"
	PhaseProbation ProbationPhase = "probation"
	PhasePromoted  ProbationPhase = "promoted"
	PhaseFailed    ProbationPhase = "failed"
)

var (
	// ErrHealthGateStartupTimeout indicates startup probes failed to pass within StartupTimeout.
	ErrHealthGateStartupTimeout = errors.New("supervisor: healthgate startup timeout")
	// ErrHealthGateProbationFailed indicates the candidate failed health probes or crashed during MinStableWindow.
	ErrHealthGateProbationFailed = errors.New("supervisor: healthgate probation failed")
)

// HealthGateConfig configures startup and probation stability verification.
type HealthGateConfig struct {
	StartupTimeout         time.Duration // Default 15s
	MinStableWindow        time.Duration // Default 30s
	ProbeInterval          time.Duration // Default 500ms (clamped for short windows)
	ProbeTimeout           time.Duration // Default 1s
	MaxConsecutiveFailures int           // Default 3

	// Probe is invoked repeatedly during startup and probation.
	// If nil, HealthGate falls back to RuntimeFile / HealthURL probing when set,
	// or treats liveness (no childExit) as healthy.
	Probe func(ctx context.Context) error

	// Optional built-in HTTP /api/health probe inputs used when Probe is nil.
	RuntimeFile string
	HealthURL   string
	HealthPath  string
	AuthToken   string

	Now func() time.Time
}

// ProbationResult summarizes the outcome of a HealthGate evaluation.
type ProbationResult struct {
	Passed         bool           `json:"passed"`
	Phase          ProbationPhase `json:"phase"`
	HealthyAt      time.Time      `json:"healthy_at,omitempty"`
	FinishedAt     time.Time      `json:"finished_at"`
	ProbeSuccesses int            `json:"probe_successes"`
	ProbeFailures  int            `json:"probe_failures"`
	Reason         string         `json:"reason,omitempty"`
	Err            error          `json:"-"`
}

// HealthGate verifies that a newly activated release passes startup readiness
// within StartupTimeout and remains healthy without crashing across MinStableWindow.
type HealthGate struct {
	cfg            HealthGateConfig
	startupTimeout time.Duration
	minStable      time.Duration
	probeInterval  time.Duration
	probeTimeout   time.Duration
	maxFailures    int
	now            func() time.Time
}

// NewHealthGate constructs a HealthGate with canonical defaults applied.
func NewHealthGate(cfg HealthGateConfig) *HealthGate {
	startup := cfg.StartupTimeout
	if startup <= 0 {
		startup = DefaultStartupTimeout
	}
	minStable := cfg.MinStableWindow
	if minStable <= 0 {
		minStable = DefaultMinStableWindow
	}
	interval := cfg.ProbeInterval
	if interval <= 0 {
		interval = DefaultProbeInterval
		if minStable/4 > 0 && minStable/4 < interval {
			interval = minStable / 4
		}
		if startup/4 > 0 && startup/4 < interval {
			interval = startup / 4
		}
		if interval < 10*time.Millisecond {
			interval = 10 * time.Millisecond
		}
	}
	probeTimeout := cfg.ProbeTimeout
	if probeTimeout <= 0 {
		probeTimeout = DefaultHealthProbeTimeout
	}
	maxFail := cfg.MaxConsecutiveFailures
	if maxFail <= 0 {
		maxFail = DefaultMaxConsecutiveProbeFailures
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &HealthGate{
		cfg:            cfg,
		startupTimeout: startup,
		minStable:      minStable,
		probeInterval:  interval,
		probeTimeout:   probeTimeout,
		maxFailures:    maxFail,
		now:            nowFn,
	}
}

// StartupTimeout returns the configured StartupTimeout (default 15s).
func (g *HealthGate) StartupTimeout() time.Duration { return g.startupTimeout }

// MinStableWindow returns the configured MinStableWindow (default 30s).
func (g *HealthGate) MinStableWindow() time.Duration { return g.minStable }

// WaitStartup polls the candidate probe until healthy, childExit fires, or StartupTimeout expires.
func (g *HealthGate) WaitStartup(ctx context.Context, childExit <-chan error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	deadline := g.now().Add(g.startupTimeout)
	var lastErr error

	for {
		select {
		case err, ok := <-childExit:
			if !ok {
				return fmt.Errorf("%w: child exited during startup", ErrHealthGateProbationFailed)
			}
			return fmt.Errorf("%w: child exited during startup: %v", ErrHealthGateProbationFailed, err)
		default:
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}

		if err := g.runProbe(ctx); err == nil {
			return nil
		} else {
			lastErr = err
		}

		if !g.now().Before(deadline) {
			if lastErr != nil {
				return fmt.Errorf("%w (%s): %v", ErrHealthGateStartupTimeout, g.startupTimeout, lastErr)
			}
			return fmt.Errorf("%w (%s)", ErrHealthGateStartupTimeout, g.startupTimeout)
		}

		sleep := g.probeInterval
		if rem := deadline.Sub(g.now()); rem < sleep && rem > 0 {
			sleep = rem
		}
		timer := time.NewTimer(sleep)
		select {
		case err, ok := <-childExit:
			timer.Stop()
			if !ok {
				return fmt.Errorf("%w: child exited during startup", ErrHealthGateProbationFailed)
			}
			return fmt.Errorf("%w: child exited during startup: %v", ErrHealthGateProbationFailed, err)
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// WatchStability monitors an already-started candidate across MinStableWindow.
// Returns Passed=true once MinStableWindow elapses without a child exit or
// MaxConsecutiveFailures probe failures.
func (g *HealthGate) WatchStability(ctx context.Context, childExit <-chan error) ProbationResult {
	if ctx == nil {
		ctx = context.Background()
	}
	healthyAt := g.now()
	stableDeadline := healthyAt.Add(g.minStable)
	consecFail := 0
	successes := 0
	failures := 0

	for {
		select {
		case err, ok := <-childExit:
			reason := "child exited during probation"
			if ok && err != nil {
				reason = fmt.Sprintf("child exited during probation: %v", err)
			}
			return ProbationResult{
				Passed:         false,
				Phase:          PhaseProbation,
				HealthyAt:      healthyAt,
				FinishedAt:     g.now(),
				ProbeSuccesses: successes,
				ProbeFailures:  failures,
				Reason:         reason,
				Err:            fmt.Errorf("%w: %s", ErrHealthGateProbationFailed, reason),
			}
		default:
		}

		if ctx.Err() != nil {
			return ProbationResult{
				Passed:         false,
				Phase:          PhaseProbation,
				HealthyAt:      healthyAt,
				FinishedAt:     g.now(),
				ProbeSuccesses: successes,
				ProbeFailures:  failures,
				Reason:         ctx.Err().Error(),
				Err:            ctx.Err(),
			}
		}

		if err := g.runProbe(ctx); err != nil {
			consecFail++
			failures++
			if consecFail >= g.maxFailures {
				reason := fmt.Sprintf("health probe failed %d consecutive times during probation: %v", consecFail, err)
				return ProbationResult{
					Passed:         false,
					Phase:          PhaseProbation,
					HealthyAt:      healthyAt,
					FinishedAt:     g.now(),
					ProbeSuccesses: successes,
					ProbeFailures:  failures,
					Reason:         reason,
					Err:            fmt.Errorf("%w: %s", ErrHealthGateProbationFailed, reason),
				}
			}
		} else {
			consecFail = 0
			successes++
		}

		if !g.now().Before(stableDeadline) {
			return ProbationResult{
				Passed:         true,
				Phase:          PhasePromoted,
				HealthyAt:      healthyAt,
				FinishedAt:     g.now(),
				ProbeSuccesses: successes,
				ProbeFailures:  failures,
			}
		}

		sleep := g.probeInterval
		if rem := stableDeadline.Sub(g.now()); rem < sleep && rem > 0 {
			sleep = rem
		}
		timer := time.NewTimer(sleep)
		select {
		case err, ok := <-childExit:
			timer.Stop()
			reason := "child exited during probation"
			if ok && err != nil {
				reason = fmt.Sprintf("child exited during probation: %v", err)
			}
			return ProbationResult{
				Passed:         false,
				Phase:          PhaseProbation,
				HealthyAt:      healthyAt,
				FinishedAt:     g.now(),
				ProbeSuccesses: successes,
				ProbeFailures:  failures,
				Reason:         reason,
				Err:            fmt.Errorf("%w: %s", ErrHealthGateProbationFailed, reason),
			}
		case <-ctx.Done():
			timer.Stop()
			return ProbationResult{
				Passed:         false,
				Phase:          PhaseProbation,
				HealthyAt:      healthyAt,
				FinishedAt:     g.now(),
				ProbeSuccesses: successes,
				ProbeFailures:  failures,
				Reason:         ctx.Err().Error(),
				Err:            ctx.Err(),
			}
		case <-timer.C:
		}
	}
}

// Evaluate runs WaitStartup (up to StartupTimeout) followed by WatchStability (MinStableWindow).
func (g *HealthGate) Evaluate(ctx context.Context, childExit <-chan error) ProbationResult {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := g.WaitStartup(ctx, childExit); err != nil {
		return ProbationResult{
			Passed:     false,
			Phase:      PhaseStartup,
			FinishedAt: g.now(),
			Reason:     err.Error(),
			Err:        err,
		}
	}
	return g.WatchStability(ctx, childExit)
}

func (g *HealthGate) runProbe(ctx context.Context) error {
	probeCtx, cancel := context.WithTimeout(ctx, g.probeTimeout)
	defer cancel()

	if g.cfg.Probe != nil {
		return g.cfg.Probe(probeCtx)
	}
	if strings.TrimSpace(g.cfg.RuntimeFile) != "" {
		rt, err := ReadRuntimeInfo(g.cfg.RuntimeFile)
		if err != nil {
			return err
		}
		healthPath := g.cfg.HealthPath
		if healthPath == "" {
			healthPath = DefaultHealthPath
		}
		return probeLoopbackHTTPHealth(probeCtx, rt.Port, rt.Token, healthPath, g.probeTimeout)
	}
	if strings.TrimSpace(g.cfg.HealthURL) != "" {
		return probeURLHealth(probeCtx, g.cfg.HealthURL, g.cfg.AuthToken)
	}
	return nil
}

func probeURLHealth(ctx context.Context, endpoint, token string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	if token != "" {
		req.Header.Set("X-Sidecar-Token", token)
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := procLoopbackClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("health HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}
