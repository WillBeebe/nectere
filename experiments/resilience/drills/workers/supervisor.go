package workers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/bridge"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/fari"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/modeldir"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	defaultScope      = "org/resilience/memoria"
	defaultAgent      = "agent-alpha"
	defaultModelID    = "deterministic-drill-v1"
	defaultCardDigest = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
)

// SupervisorEventKind identifies lifecycle transitions emitted by DrillSupervisor.
type SupervisorEventKind string

const (
	EventAttemptDispatched SupervisorEventKind = "attempt_dispatched"
	EventChildSpawned      SupervisorEventKind = "child_spawned"
	EventAttemptBound      SupervisorEventKind = "attempt_bound"
	EventAttemptInFlight   SupervisorEventKind = "attempt_in_flight"
	EventHedgeTriggered    SupervisorEventKind = "hedge_triggered"
	EventWinnerCommitted   SupervisorEventKind = "winner_committed"
	EventSurvivorFenced    SupervisorEventKind = "survivor_fenced"
	EventChildReaped       SupervisorEventKind = "child_reaped"
)

// SupervisorEvent provides deterministic observability for tests without polling.
type SupervisorEvent struct {
	Kind        SupervisorEventKind `json:"kind"`
	AttemptID   string              `json:"attempt_id"`
	Generation  uint64              `json:"generation"`
	ChildPID    int                 `json:"child_pid,omitempty"`
	FailureMode FailureMode         `json:"failure_mode,omitempty"`
	Timestamp   time.Time           `json:"timestamp"`
	Detail      string              `json:"detail,omitempty"`
}

// AttemptFence combines fari.GenerationFence with monotonic attempt/commit
// fencing so slow survivors or replayed generations cannot commit or ack after
// being superseded.
type AttemptFence struct {
	fariFence *fari.GenerationFence

	mu            sync.Mutex
	minAllowedGen uint64
	committed     bool
	committedGen  uint64
}

// NewAttemptFence initializes an AttemptFence backed by a fresh fari.GenerationFence.
func NewAttemptFence() *AttemptFence {
	return &AttemptFence{
		fariFence:     fari.NewGenerationFence(),
		minAllowedGen: 1,
	}
}

// FariFence exposes the underlying fari.GenerationFence for cross-verification.
func (f *AttemptFence) FariFence() *fari.GenerationFence {
	if f == nil {
		return nil
	}
	return f.fariFence
}

// AdmitSession verifies b is not superseded locally or retired in fari.GenerationFence.
func (f *AttemptFence) AdmitSession(b fari.ControlBinding) error {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	minGen := f.minAllowedGen
	committed := f.committed
	cGen := f.committedGen
	f.mu.Unlock()

	if committed {
		return fmt.Errorf("%w: generation %d arrived after winner generation %d committed: %w",
			ErrGenerationFenced, b.Generation, cGen, fari.ErrGenerationFenced)
	}
	if b.Generation < minGen {
		return fmt.Errorf("%w: generation %d < min allowed %d: %w",
			ErrGenerationFenced, b.Generation, minGen, fari.ErrGenerationFenced)
	}
	if err := f.fariFence.Admit(b); err != nil {
		return fmt.Errorf("%w: %w", ErrGenerationFenced, err)
	}
	return nil
}

// CheckReply validates that an inbound OpReply binding has not been fenced.
func (f *AttemptFence) CheckReply(b fari.ControlBinding) error {
	return f.AdmitSession(b)
}

// Supersede fences all generations <= staleGen before dispatching a successor.
func (f *AttemptFence) Supersede(staleGen uint64, staleBinding fari.ControlBinding) {
	if f == nil {
		return
	}
	f.mu.Lock()
	if staleGen+1 > f.minAllowedGen {
		f.minAllowedGen = staleGen + 1
	}
	f.mu.Unlock()

	if staleBinding.Generation >= 1 && staleBinding.Protocol != "" {
		f.fariFence.Retire(staleBinding)
	}
}

// TryCommit atomically commits generation gen iff it has not been fenced or beaten.
func (f *AttemptFence) TryCommit(b fari.ControlBinding) error {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.committed {
		return fmt.Errorf("%w: generation %d fenced by committed generation %d: %w",
			ErrGenerationFenced, b.Generation, f.committedGen, fari.ErrGenerationFenced)
	}
	if b.Generation < f.minAllowedGen {
		return fmt.Errorf("%w: generation %d < min allowed %d: %w",
			ErrGenerationFenced, b.Generation, f.minAllowedGen, fari.ErrGenerationFenced)
	}
	if err := f.fariFence.Admit(b); err != nil {
		return fmt.Errorf("%w: %w", ErrGenerationFenced, err)
	}
	f.committed = true
	f.committedGen = b.Generation
	if b.Generation+1 > f.minAllowedGen {
		f.minAllowedGen = b.Generation + 1
	}
	f.fariFence.Retire(b)
	return nil
}

// CommittedGeneration returns the committed winning generation and true if committed.
func (f *AttemptFence) CommittedGeneration() (uint64, bool) {
	if f == nil {
		return 0, false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.committedGen, f.committed
}

// SupervisorConfig configures a DrillSupervisor.
type SupervisorConfig struct {
	HostID         string
	Clock          Clock
	Helper         HelperConfig
	Scope          string
	Grant          memread.Grant
	Agent          string
	AllowedRooms   []string
	ModelID        string
	CardDigest     string
	ModelPin       bridge.ModelPin
	Parent         fari.ParentRef
	SessionPrefix  string
	BindingLimits  fari.Limits
	Budget         BudgetBounds
	OnEvent        func(SupervisorEvent)
	OnChildSpawned func(gen uint64, child *ManagedChild)
}

func grantRoomNames(g memread.Grant) []string {
	names := make([]string, 0, len(g.Rooms))
	for _, rm := range g.Rooms {
		names = append(names, rm.Name)
	}
	slices.Sort(names)
	return names
}

func defaultDrillGrant(scope string) memread.Grant {
	return memread.Grant{
		Scope:   scope,
		Version: 1,
		Rooms: []memread.Room{
			{Name: "alpha", IDs: []string{"note-a1", "note-a2"}},
			{Name: "beta", IDs: []string{"note-b1", "note-b2"}},
		},
	}
}

func (c SupervisorConfig) normalized() (SupervisorConfig, error) {
	if err := c.Helper.Validate(); err != nil {
		return c, err
	}
	c.Helper = c.Helper.normalized()

	if err := c.Budget.Validate(); err != nil {
		return c, err
	}
	if c.Clock == nil {
		c.Clock = RealClock{}
	}
	if strings.TrimSpace(c.HostID) == "" {
		c.HostID = "drill-host"
	}
	if strings.TrimSpace(c.Scope) == "" {
		c.Scope = defaultScope
	}
	if !memread.ValidScope(c.Scope) {
		return c, fmt.Errorf("%w: invalid scope %q", ErrInvalidConfig, c.Scope)
	}
	if len(c.Grant.Rooms) == 0 {
		c.Grant = defaultDrillGrant(c.Scope)
	}
	if strings.TrimSpace(c.Agent) == "" {
		c.Agent = defaultAgent
	}
	if len(c.AllowedRooms) == 0 {
		c.AllowedRooms = []string{"alpha"}
	}
	if strings.TrimSpace(c.ModelID) == "" {
		c.ModelID = defaultModelID
	}
	if strings.TrimSpace(c.CardDigest) == "" {
		c.CardDigest = defaultCardDigest
	}
	if !c.ModelPin.Active() {
		c.ModelPin = bridge.ModelPin{
			ModelID:    c.ModelID,
			CardDigest: c.CardDigest,
		}
	}
	if c.Parent == (fari.ParentRef{}) {
		c.Parent = fari.ParentRef{
			ParentSwarmID:   "swm-drill",
			ParentTaskName:  "n09-drill-workers",
			ParentSessionID: "sess-parent",
		}
	}
	if err := c.Parent.Validate(); err != nil {
		return c, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	if strings.TrimSpace(c.SessionPrefix) == "" {
		c.SessionPrefix = "sess-drill"
	}
	if c.BindingLimits.MaxCalls == 0 {
		c.BindingLimits = fari.Limits{
			MaxCalls:      16,
			MaxFrames:     256,
			MaxBytes:      1 << 20,
			MaxTokens:     64 << 10,
			AllowedScopes: []string{c.Scope},
		}
	}
	if err := c.BindingLimits.Validate(); err != nil {
		return c, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	if !c.BindingLimits.AllowsScope(c.Scope) {
		return c, fmt.Errorf("%w: binding limits exclude scope %q", ErrInvalidConfig, c.Scope)
	}
	return c, nil
}

// AttemptRequest describes one isolated worker execution attempt.
type AttemptRequest struct {
	AttemptID      string
	Generation     uint64
	Query          memread.Query
	Fault          WorkerFaultSpec
	AttemptTimeout time.Duration
	CommitWinner   bool
}

// AttemptResult captures the verified outcome, ledger record, and diagnostics
// for one worker drill attempt.
type AttemptResult struct {
	Record          AttemptRecord
	Response        *bridge.RecallResponse
	HostAuditEvents []bridge.AuditEvent
	Err             error
}

// FailoverPlan configures a multi-attempt failover or hedged survivor drill.
type FailoverPlan struct {
	Query            memread.Query
	Attempts         []WorkerFaultSpec
	HedgeAfter       time.Duration
	AttemptTimeout   time.Duration
	WaitForSurvivors bool
}

// FailoverResult summarizes a failover/hedged drill execution across attempts.
type FailoverResult struct {
	Winner        *AttemptResult
	Attempts      []AttemptResult
	Summary       LedgerSummary
	RegistryStats RegistryStats
	Err           error
}

// DrillSupervisor executes isolated ephemeral worker attempts under strict
// deadlines, generation/attempt fencing, budget bounds, and hash-chained accounting.
type DrillSupervisor struct {
	cfg      SupervisorConfig
	clock    Clock
	host     *bridge.Host
	fence    *AttemptFence
	ledger   *AttemptLedger
	registry *ProcessRegistry

	mu      sync.Mutex
	nextGen uint64
	callSeq uint64
}

// NewDrillSupervisor creates a DrillSupervisor ready to execute worker drills.
func NewDrillSupervisor(cfg SupervisorConfig) (*DrillSupervisor, error) {
	norm, err := cfg.normalized()
	if err != nil {
		return nil, err
	}
	host, err := bridge.NewHost(norm.HostID, norm.Clock.Now, nil)
	if err != nil {
		return nil, err
	}
	ledger, err := NewAttemptLedger(norm.Budget)
	if err != nil {
		return nil, err
	}
	return &DrillSupervisor{
		cfg:      norm,
		clock:    norm.Clock,
		host:     host,
		fence:    NewAttemptFence(),
		ledger:   ledger,
		registry: NewProcessRegistry(),
	}, nil
}

// Ledger returns the hash-chained AttemptLedger recording all attempts.
func (s *DrillSupervisor) Ledger() *AttemptLedger { return s.ledger }

// Registry returns the ProcessRegistry tracking only directly spawned children.
func (s *DrillSupervisor) Registry() *ProcessRegistry { return s.registry }

// Fence returns the AttemptFence enforcing generation and commit exclusivity.
func (s *DrillSupervisor) Fence() *AttemptFence { return s.fence }

// Host returns the underlying bridge.Host used for Memoria grant and audit checks.
func (s *DrillSupervisor) Host() *bridge.Host { return s.host }

// Close kills and reaps any remaining directly spawned child processes.
func (s *DrillSupervisor) Close() error {
	if s == nil || s.registry == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return s.registry.CloseAll(ctx)
}

func (s *DrillSupervisor) emit(ev SupervisorEvent) {
	if s.cfg.OnEvent != nil {
		ev.Timestamp = s.clock.Now().UTC()
		s.cfg.OnEvent(ev)
	}
}

func (s *DrillSupervisor) allocateGeneration(explicit uint64) (uint64, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if explicit > s.nextGen {
		s.nextGen = explicit
	} else if explicit == 0 {
		s.nextGen++
		explicit = s.nextGen
	}
	s.callSeq++
	callID := fmt.Sprintf("drill-call-%d-g%d", s.callSeq, explicit)
	return explicit, callID
}

func (s *DrillSupervisor) bindingFor(gen uint64, sessionID string, now time.Time) fari.ControlBinding {
	return fari.ControlBinding{
		Protocol:      fari.Protocol,
		Principal:     "drill-supervisor",
		PeerPrincipal: "ephemeral-worker",
		SessionID:     sessionID,
		Generation:    gen,
		Parent:        s.cfg.Parent,
		Expiry:        now.UTC().Add(10 * time.Minute),
		Limits:        s.cfg.BindingLimits.Clone(),
	}
}

func (s *DrillSupervisor) checkPreDispatchBudget() error {
	b := s.cfg.Budget
	sum := s.ledger.Summary()
	if b.MaxAttempts > 0 && sum.TotalAttempts >= b.MaxAttempts {
		return fmt.Errorf("%w: attempts %d >= max_attempts %d", ErrBudgetExceeded, sum.TotalAttempts, b.MaxAttempts)
	}
	if b.MaxTotalLatency > 0 && sum.TotalLatency >= b.MaxTotalLatency {
		return fmt.Errorf("%w: total latency %s >= max_total_latency %s", ErrBudgetExceeded, sum.TotalLatency, b.MaxTotalLatency)
	}
	if b.MaxTokens > 0 && sum.TotalTokens >= b.MaxTokens {
		return fmt.Errorf("%w: total tokens %d >= max_tokens %d", ErrBudgetExceeded, sum.TotalTokens, b.MaxTokens)
	}
	if b.MaxBytes > 0 && (sum.TotalBytesSent+sum.TotalBytesRecv) >= b.MaxBytes {
		return fmt.Errorf("%w: total bytes %d >= max_bytes %d", ErrBudgetExceeded, sum.TotalBytesSent+sum.TotalBytesRecv, b.MaxBytes)
	}
	return nil
}

// ExecuteAttempt spawns one isolated ephemeral worker child, runs one bounded
// Fari + Bridge Memoria recall attempt, enforces the attempt deadline and fence,
// guarantees child reaping, and appends an immutable entry to AttemptLedger.
func (s *DrillSupervisor) ExecuteAttempt(ctx context.Context, req AttemptRequest) AttemptResult {
	if err := s.checkPreDispatchBudget(); err != nil {
		return AttemptResult{Err: err}
	}

	gen, callID := s.allocateGeneration(req.Generation)
	attemptID := req.AttemptID
	if strings.TrimSpace(attemptID) == "" {
		attemptID = fmt.Sprintf("att-g%d", gen)
	}
	timeout := req.AttemptTimeout
	if timeout <= 0 {
		timeout = s.cfg.Budget.AttemptTimeout
	}
	startedAt := s.clock.Now().UTC()
	sessionID := fmt.Sprintf("%s-g%d", s.cfg.SessionPrefix, gen)
	binding := s.bindingFor(gen, sessionID, startedAt)

	recordFailure := func(
		child *ManagedChild,
		wire *fariWireBridge,
		outcome AttemptOutcome,
		mode FailureMode,
		err error,
	) AttemptResult {
		var pid, exitCode int
		var sig string
		var reaped bool
		var sent, recv uint64
		if wire != nil {
			sent = wire.BytesSent()
			recv = wire.BytesRecv()
		}
		if child != nil {
			pid = child.PID()
			reaped = child.Reaped()
			exitCode = child.exitCode
			sig = child.signal
		}
		finishedAt := s.clock.Now().UTC()
		rec := s.ledger.Record(AttemptRecord{
			AttemptID:     attemptID,
			Generation:    gen,
			CallID:        callID,
			Scope:         s.cfg.Scope,
			FaultInjected: string(req.Fault.Mode),
			ChildPID:      pid,
			StartedAt:     startedAt,
			FinishedAt:    finishedAt,
			BudgetTimeout: timeout,
			Outcome:       outcome,
			FailureMode:   mode,
			Signal:        sig,
			ExitCode:      exitCode,
			Reaped:        reaped,
			BytesSent:     sent,
			BytesRecv:     recv,
			Error:         err.Error(),
		})
		s.emit(SupervisorEvent{
			Kind:        EventChildReaped,
			AttemptID:   attemptID,
			Generation:  gen,
			ChildPID:    pid,
			FailureMode: mode,
			Detail:      fmt.Sprintf("reaped=%v exit=%d signal=%s", reaped, exitCode, sig),
		})
		return AttemptResult{
			Record:          rec,
			HostAuditEvents: s.host.AuditEvents(),
			Err:             err,
		}
	}

	if err := s.fence.AdmitSession(binding); err != nil {
		return recordFailure(nil, nil, OutcomeFenced, FailureFencedStale, err)
	}

	initKey, err := nex.NewIdentity()
	if err != nil {
		return recordFailure(nil, nil, OutcomeFailed, FailureProtocol, err)
	}

	attemptCtx, attemptCancel := context.WithCancel(ctx)
	defer attemptCancel()

	var timer Timer
	var timerCh <-chan time.Time
	if timeout > 0 {
		timer = s.clock.NewTimer(timeout)
		defer timer.Stop()
		timerCh = timer.C()
	}

	s.emit(SupervisorEvent{
		Kind:       EventAttemptDispatched,
		AttemptID:  attemptID,
		Generation: gen,
	})

	type execOutcome struct {
		child    *ManagedChild
		wire     *fariWireBridge
		resp     *bridge.RecallResponse
		run      *bridge.MemoriaRun
		sess     *fari.Session
		inFlight bool
		err      error
	}

	// Track spawned child atomically so timeout/abort path always knows the child handle.
	var childMu sync.Mutex
	var spawnedChild *ManagedChild
	var spawnedWire *fariWireBridge

	doneCh := make(chan execOutcome, 1)
	go func() {
		child, wire, respPub, err := spawnEphemeralWorker(attemptCtx, s.registry, spawnRequest{
			Helper:      s.cfg.Helper,
			CallID:      callID,
			InitKey:     initKey,
			PeerBinding: binding.PeerBinding(),
			Now:         startedAt,
			Scope:       s.cfg.Scope,
			Grant:       s.cfg.Grant,
			ModelID:     s.cfg.ModelID,
			CardDigest:  s.cfg.CardDigest,
			Fault:       req.Fault,
			OnStarted: func(ch *ManagedChild) {
				childMu.Lock()
				spawnedChild = ch
				childMu.Unlock()
				if s.cfg.OnChildSpawned != nil {
					s.cfg.OnChildSpawned(gen, ch)
				}
				s.emit(SupervisorEvent{
					Kind:       EventChildSpawned,
					AttemptID:  attemptID,
					Generation: gen,
					ChildPID:   ch.PID(),
				})
			},
		})
		childMu.Lock()
		spawnedChild = child
		spawnedWire = wire
		childMu.Unlock()
		if err != nil {
			doneCh <- execOutcome{child: child, wire: wire, err: err}
			return
		}

		sess, err := fari.NewSession(wire.Endpoint(), fari.RoleInitiator, fari.Config{
			Binding:            binding,
			Clock:              s.clock.Now,
			Identity:           &initKey,
			ExpectedPeerAuthor: &respPub,
			GenerationFence:    s.fence.FariFence(),
		})
		if err != nil {
			doneCh <- execOutcome{child: child, wire: wire, err: err}
			return
		}
		if err := sess.Bind(attemptCtx); err != nil {
			_ = sess.Close()
			doneCh <- execOutcome{child: child, wire: wire, sess: sess, err: err}
			return
		}
		s.emit(SupervisorEvent{
			Kind:       EventAttemptBound,
			AttemptID:  attemptID,
			Generation: gen,
			ChildPID:   child.PID(),
		})

		backend := &fencedLiveBackend{
			sess:    sess,
			scope:   s.cfg.Scope,
			rooms:   grantRoomNames(s.cfg.Grant),
			pin:     s.cfg.ModelPin,
			fence:   s.fence,
			callSeq: &atomic.Uint64{},
			onInFlight: func() {
				s.emit(SupervisorEvent{
					Kind:       EventAttemptInFlight,
					AttemptID:  attemptID,
					Generation: gen,
					ChildPID:   child.PID(),
				})
			},
		}
		grants := []bridge.MemoriaGrant{{Agent: s.cfg.Agent, Rooms: slices.Clone(s.cfg.AllowedRooms)}}
		run, err := s.host.OpenMemoria(backend, grants, bridge.RunConfig{
			Scope:    s.cfg.Scope,
			Binding:  binding,
			ModelPin: s.cfg.ModelPin,
		})
		if err != nil {
			_ = sess.Close()
			doneCh <- execOutcome{child: child, wire: wire, sess: sess, err: err}
			return
		}
		reader, err := run.Reader(s.cfg.Agent)
		if err != nil {
			_ = run.Close()
			doneCh <- execOutcome{child: child, wire: wire, run: run, sess: sess, err: err}
			return
		}
		resp, err := reader.Recall(attemptCtx, req.Query)
		if err != nil {
			_ = run.Close()
			doneCh <- execOutcome{child: child, wire: wire, run: run, sess: sess, inFlight: true, err: err}
			return
		}
		doneCh <- execOutcome{child: child, wire: wire, resp: &resp, run: run, sess: sess, inFlight: true}
	}()

	var res execOutcome
	var timedOut bool
	select {
	case res = <-doneCh:
	case <-timerCh:
		timedOut = true
		attemptCancel()
		childMu.Lock()
		ch := spawnedChild
		childMu.Unlock()
		if ch != nil {
			_, _, _ = ch.KillAndReap(context.Background())
		}
		res = <-doneCh
	}

	// Ensure child is always reaped and session/run closed cleanly before classifying.
	if res.err != nil || timedOut {
		if res.run != nil {
			_ = res.run.Close()
		} else if res.sess != nil {
			_ = res.sess.Close()
		}
		if res.child != nil && !res.child.Reaped() {
			if timedOut || errors.Is(res.err, ErrGenerationFenced) || errors.Is(res.err, fari.ErrGenerationFenced) {
				_, _, _ = res.child.KillAndReap(context.Background())
			} else {
				reapCtx, reapCancel := context.WithTimeout(context.Background(), 2*time.Second)
				_, _, _ = res.child.ReapClean(reapCtx)
				reapCancel()
			}
		}
		childMu.Lock()
		if res.child == nil {
			res.child = spawnedChild
		}
		if res.wire == nil {
			res.wire = spawnedWire
		}
		childMu.Unlock()

		if timedOut {
			err := fmt.Errorf("%w: attempt %s (gen=%d) exceeded %s deadline", ErrAttemptTimeout, attemptID, gen, timeout)
			return recordFailure(res.child, res.wire, OutcomeAborted, FailureTimeoutHang, err)
		}
		outcome, mode, finalErr := classifyAttemptError(res.child, res.wire, res.err)
		if mode == FailureFencedStale {
			s.emit(SupervisorEvent{
				Kind:        EventSurvivorFenced,
				AttemptID:   attemptID,
				Generation:  gen,
				ChildPID:    res.child.PID(),
				FailureMode: mode,
			})
		}
		return recordFailure(res.child, res.wire, outcome, mode, finalErr)
	}

	// Attempt received a valid verified RecallResponse; check fence / commit if requested.
	if req.CommitWinner {
		if err := s.fence.TryCommit(binding); err != nil {
			_ = res.run.Close()
			_, _, _ = res.child.KillAndReap(context.Background())
			s.emit(SupervisorEvent{
				Kind:        EventSurvivorFenced,
				AttemptID:   attemptID,
				Generation:  gen,
				ChildPID:    res.child.PID(),
				FailureMode: FailureFencedStale,
			})
			return recordFailure(res.child, res.wire, OutcomeFenced, FailureFencedStale, err)
		}
	} else {
		if err := s.fence.CheckReply(binding); err != nil {
			_ = res.run.Close()
			_, _, _ = res.child.KillAndReap(context.Background())
			s.emit(SupervisorEvent{
				Kind:        EventSurvivorFenced,
				AttemptID:   attemptID,
				Generation:  gen,
				ChildPID:    res.child.PID(),
				FailureMode: FailureFencedStale,
			})
			return recordFailure(res.child, res.wire, OutcomeFenced, FailureFencedStale, err)
		}
	}

	// Cleanly Finish (OpFinish -> OpFinished) and reap child process.
	if err := res.run.Finish(attemptCtx); err != nil {
		_ = res.run.Close()
		_, _, _ = res.child.KillAndReap(context.Background())
		outcome, mode, finalErr := classifyAttemptError(res.child, res.wire, err)
		return recordFailure(res.child, res.wire, outcome, mode, finalErr)
	}
	_ = res.run.Close()
	reapCtx, reapCancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, _, reapErr := res.child.ReapClean(reapCtx)
	reapCancel()
	if reapErr != nil && (res.child.signal != "" || res.child.exitCode != 0) {
		err := fmt.Errorf("%w: child exited abnormally after finish (%v)", ErrWorkerCrash, reapErr)
		return recordFailure(res.child, res.wire, OutcomeFailed, classifyCrashMode(res.child), err)
	}

	finishedAt := s.clock.Now().UTC()
	var sent, recv uint64
	if res.wire != nil {
		sent = res.wire.BytesSent()
		recv = res.wire.BytesRecv()
	}
	rec := s.ledger.Record(AttemptRecord{
		AttemptID:     attemptID,
		Generation:    gen,
		CallID:        callID,
		Scope:         s.cfg.Scope,
		FaultInjected: string(req.Fault.Mode),
		ChildPID:      res.child.PID(),
		StartedAt:     startedAt,
		FinishedAt:    finishedAt,
		BudgetTimeout: timeout,
		Outcome:       OutcomeSucceeded,
		FailureMode:   FailureNone,
		ExitCode:      res.child.exitCode,
		Signal:        res.child.signal,
		Reaped:        res.child.Reaped(),
		BytesSent:     sent,
		BytesRecv:     recv,
		TokensCharged: res.resp.TokensCharged,
		ReceiptDigest: res.resp.ReceiptDigest,
	})
	if req.CommitWinner {
		s.emit(SupervisorEvent{
			Kind:       EventWinnerCommitted,
			AttemptID:  attemptID,
			Generation: gen,
			ChildPID:   res.child.PID(),
		})
	}
	s.emit(SupervisorEvent{
		Kind:       EventChildReaped,
		AttemptID:  attemptID,
		Generation: gen,
		ChildPID:   res.child.PID(),
	})
	return AttemptResult{
		Record:          rec,
		Response:        res.resp,
		HostAuditEvents: s.host.AuditEvents(),
	}
}

// ExecuteWithFailover executes attempts in plan sequentially on failure or
// concurrently when HedgeAfter triggers over a slow survivor, guaranteeing
// generation fencing, ledger accounting, and zero zombies.
func (s *DrillSupervisor) ExecuteWithFailover(ctx context.Context, plan FailoverPlan) FailoverResult {
	if len(plan.Attempts) == 0 {
		return FailoverResult{Err: fmt.Errorf("%w: FailoverPlan requires at least 1 attempt", ErrInvalidConfig)}
	}

	var results []AttemptResult
	var winner *AttemptResult

	// Hedged slow-survivor path when HedgeAfter > 0 and at least 2 attempts exist.
	if plan.HedgeAfter > 0 && len(plan.Attempts) >= 2 {
		gen1, _ := s.allocateGeneration(0)
		att1Ctx, att1Cancel := context.WithCancel(ctx)
		defer att1Cancel()

		att1Done := make(chan AttemptResult, 1)
		go func() {
			att1Done <- s.ExecuteAttempt(att1Ctx, AttemptRequest{
				AttemptID:      fmt.Sprintf("att-g%d", gen1),
				Generation:     gen1,
				Query:          plan.Query,
				Fault:          plan.Attempts[0],
				AttemptTimeout: plan.AttemptTimeout,
				CommitWinner:   true,
			})
		}()

		hedgeTimer := s.clock.NewTimer(plan.HedgeAfter)
		var hedged bool
		select {
		case res1 := <-att1Done:
			hedgeTimer.Stop()
			results = append(results, res1)
			if res1.Err == nil {
				cp := res1
				winner = &cp
				return FailoverResult{
					Winner:        winner,
					Attempts:      results,
					Summary:       s.ledger.Summary(),
					RegistryStats: s.registry.Stats(),
				}
			}
		case <-hedgeTimer.C():
			hedged = true
			// Fence Generation 1 immediately so any late reply from slow survivor is rejected.
			s.fence.Supersede(gen1, s.bindingFor(gen1, fmt.Sprintf("%s-g%d", s.cfg.SessionPrefix, gen1), s.clock.Now()))
			s.emit(SupervisorEvent{
				Kind:       EventHedgeTriggered,
				AttemptID:  fmt.Sprintf("att-g%d", gen1),
				Generation: gen1,
				Detail:     fmt.Sprintf("hedged after %s", plan.HedgeAfter),
			})
		}

		// Run remaining attempts (starting at index 1) sequentially while hedged Gen 1 may still be alive.
		for i := 1; i < len(plan.Attempts); i++ {
			res := s.ExecuteAttempt(ctx, AttemptRequest{
				Query:          plan.Query,
				Fault:          plan.Attempts[i],
				AttemptTimeout: plan.AttemptTimeout,
				CommitWinner:   true,
			})
			results = append(results, res)
			if res.Err == nil {
				cp := res
				winner = &cp
				break
			}
		}

		if hedged {
			if !plan.WaitForSurvivors {
				att1Cancel()
			}
			var res1 AttemptResult
			select {
			case res1 = <-att1Done:
			case <-ctx.Done():
				att1Cancel()
				res1 = <-att1Done
			}
			results = append([]AttemptResult{res1}, results...)
		}

		var finalErr error
		if winner == nil {
			finalErr = results[len(results)-1].Err
		}
		if err := s.registry.VerifyZeroZombies(); err != nil && finalErr == nil {
			finalErr = err
		}
		return FailoverResult{
			Winner:        winner,
			Attempts:      results,
			Summary:       s.ledger.Summary(),
			RegistryStats: s.registry.Stats(),
			Err:           finalErr,
		}
	}

	// Sequential failover path across attempts.
	for i, fault := range plan.Attempts {
		if i > 0 && len(results) > 0 {
			prev := results[len(results)-1]
			s.fence.Supersede(prev.Record.Generation, s.bindingFor(prev.Record.Generation, fmt.Sprintf("%s-g%d", s.cfg.SessionPrefix, prev.Record.Generation), s.clock.Now()))
		}
		res := s.ExecuteAttempt(ctx, AttemptRequest{
			Query:          plan.Query,
			Fault:          fault,
			AttemptTimeout: plan.AttemptTimeout,
			CommitWinner:   true,
		})
		results = append(results, res)
		if res.Err == nil {
			cp := res
			winner = &cp
			break
		}
		if errors.Is(res.Err, ErrBudgetExceeded) {
			break
		}
	}

	var finalErr error
	if winner == nil && len(results) > 0 {
		finalErr = results[len(results)-1].Err
	}
	if err := s.registry.VerifyZeroZombies(); err != nil && finalErr == nil {
		finalErr = err
	}
	return FailoverResult{
		Winner:        winner,
		Attempts:      results,
		Summary:       s.ledger.Summary(),
		RegistryStats: s.registry.Stats(),
		Err:           finalErr,
	}
}

func classifyCrashMode(child *ManagedChild) FailureMode {
	if child != nil && child.signal != "" {
		return FailureCrashSIGKILL
	}
	return FailureCrashNonZeroExit
}

func classifyAttemptError(child *ManagedChild, wire *fariWireBridge, err error) (AttemptOutcome, FailureMode, error) {
	if errors.Is(err, ErrGenerationFenced) || errors.Is(err, fari.ErrGenerationFenced) || errors.Is(err, fari.ErrStaleGeneration) {
		return OutcomeFenced, FailureFencedStale, fmt.Errorf("%w: %v", ErrGenerationFenced, err)
	}
	if errors.Is(err, ErrAttemptTimeout) || errors.Is(err, context.DeadlineExceeded) {
		return OutcomeAborted, FailureTimeoutHang, fmt.Errorf("%w: %v", ErrAttemptTimeout, err)
	}
	var pumpErr error
	if wire != nil {
		pumpErr = wire.PumpErr()
	}
	if errors.Is(err, ErrPartialReply) || errors.Is(pumpErr, ErrPartialReply) ||
		errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(pumpErr, io.ErrUnexpectedEOF) ||
		errors.Is(err, fari.ErrInvalidFrame) || errors.Is(err, fari.ErrInvalidMessage) {
		return OutcomeFailed, FailurePartialReply, fmt.Errorf("%w: %v", ErrPartialReply, err)
	}
	// If child crashed after transmitting an incomplete/corrupted reply frame, classify cleanly.
	if child != nil && child.Reaped() && (child.signal != "" || child.exitCode != 0) {
		mode := classifyCrashMode(child)
		return OutcomeFailed, mode, fmt.Errorf("%w: pid=%d signal=%q exit=%d: %v",
			ErrWorkerCrash, child.pid, child.signal, child.exitCode, err)
	}
	if errors.Is(err, fari.ErrTransportDisconnected) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) {
		if child != nil && child.Reaped() && child.signal != "" {
			return OutcomeFailed, FailureCrashSIGKILL, fmt.Errorf("%w: %v", ErrWorkerCrash, err)
		}
		return OutcomeFailed, FailureCrashNonZeroExit, fmt.Errorf("%w: %v", ErrWorkerCrash, err)
	}
	if errors.Is(err, ErrBudgetExceeded) || errors.Is(err, bridge.ErrCallBudget) || errors.Is(err, bridge.ErrTokenBudget) {
		return OutcomeFailed, FailureBudgetExceeded, fmt.Errorf("%w: %v", ErrBudgetExceeded, err)
	}
	return OutcomeFailed, FailureProtocol, err
}

// fencedLiveBackend implements bridge.Backend over a fari.Session while
// enforcing AttemptFence on inbound OpReply BEFORE sending signed OpAck.
type fencedLiveBackend struct {
	sess       *fari.Session
	scope      string
	rooms      []string
	pin        bridge.ModelPin
	fence      *AttemptFence
	callSeq    *atomic.Uint64
	onInFlight func()
	mu         sync.Mutex
}

func (b *fencedLiveBackend) Scope() string   { return b.scope }
func (b *fencedLiveBackend) Rooms() []string { return slices.Clone(b.rooms) }

func (b *fencedLiveBackend) Recall(ctx context.Context, scope, agent string, q memread.Query) (bridge.RecallResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	req := bridge.RecallRequest{
		Schema: bridge.WireSchemaV1,
		Scope:  scope,
		Agent:  agent,
		Query:  q,
	}
	payload, err := json.Marshal(req)
	if err != nil {
		return bridge.RecallResponse{}, err
	}
	callID := fmt.Sprintf("recall-%d", b.callSeq.Add(1))
	qMsg, err := b.sess.SendQuery(ctx, scope, callID, payload)
	if err != nil {
		return bridge.RecallResponse{}, err
	}
	if b.onInFlight != nil {
		b.onInFlight()
	}

	replyMsg, err := b.sess.Receive(ctx)
	if err != nil {
		if !errors.Is(err, io.EOF) &&
			!errors.Is(err, io.ErrClosedPipe) &&
			!errors.Is(err, fari.ErrTransportDisconnected) &&
			!errors.Is(err, context.Canceled) &&
			!errors.Is(err, context.DeadlineExceeded) &&
			!errors.Is(err, ErrGenerationFenced) &&
			!errors.Is(err, fari.ErrGenerationFenced) {
			return bridge.RecallResponse{}, fmt.Errorf("%w: %w", ErrPartialReply, err)
		}
		return bridge.RecallResponse{}, err
	}
	if replyMsg.Op != fari.OpReply || replyMsg.RefSeq != qMsg.Binding.Seq ||
		replyMsg.CallID != qMsg.CallID || replyMsg.Scope != qMsg.Scope {
		return bridge.RecallResponse{}, fari.ErrUnexpectedReply
	}

	// Enforce generation/attempt fence BEFORE sending explicit signed OpAck.
	if b.fence != nil {
		if err := b.fence.CheckReply(replyMsg.Binding); err != nil {
			return bridge.RecallResponse{}, err
		}
	}

	if _, err := b.sess.Ack(ctx, replyMsg); err != nil {
		return bridge.RecallResponse{}, err
	}

	var resp bridge.RecallResponse
	if err := json.Unmarshal(replyMsg.Payload, &resp); err != nil {
		return bridge.RecallResponse{}, fmt.Errorf("%w: decode reply: %v", ErrPartialReply, err)
	}
	if resp.Schema != bridge.WireSchemaV1 || resp.Scope != scope {
		return bridge.RecallResponse{}, bridge.ErrScopeMismatch
	}
	if resp.ErrorCode != "" {
		return bridge.RecallResponse{}, fmt.Errorf("%w: peer rejected (%s)", bridge.ErrDenied, resp.ErrorCode)
	}
	if err := b.pin.VerifyReply(resp.ModelReply); err != nil {
		return bridge.RecallResponse{}, err
	}
	if resp.ModelReply != nil {
		inv := bridge.BuildModelInvocation(scope, q, resp.Result.Hits, resp.ModelReply.ModelID)
		if err := modeldir.VerifyReplyDigests(inv, *resp.ModelReply); err != nil {
			return bridge.RecallResponse{}, fmt.Errorf("%w: model reply digest mismatch: %v", bridge.ErrModelPinMismatch, err)
		}
	}
	reqDig := bridge.CanonicalRequestDigest(scope, agent, q)
	wantRec := bridge.ComputeResponseReceipt(scope, reqDig, resp.Result, resp.ModelReply, resp.TokensCharged, resp.ErrorCode)
	if resp.ReceiptDigest != wantRec {
		return bridge.RecallResponse{}, fmt.Errorf("%w: response receipt mismatch", bridge.ErrDenied)
	}
	return resp, nil
}

func (b *fencedLiveBackend) Finish(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sess.Finish(ctx)
}

func (b *fencedLiveBackend) Close() error {
	return b.sess.Close()
}
