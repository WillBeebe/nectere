package supervisor

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Strategy defines the OTP supervision restart strategy when a child terminates.
type Strategy string

const (
	// StrategyOneForOne restarts only the terminated child.
	StrategyOneForOne Strategy = "one_for_one"
	// StrategyRestForOne stops all running children declared after the terminated
	// child in reverse order, restarts the terminated child, and restarts the
	// stopped downstream children in declaration order.
	StrategyRestForOne Strategy = "rest_for_one"
)

// TreeStatus describes the overall lifecycle state of a supervision Tree.
type TreeStatus string

const (
	TreePending   TreeStatus = "pending"
	TreeRunning   TreeStatus = "running"
	TreeStopping  TreeStatus = "stopping"
	TreeStopped   TreeStatus = "stopped"
	TreeEscalated TreeStatus = "escalated"
)

const (
	// DefaultMaxRestarts matches NECTERE_SUP_MAX_RESTARTS default (4).
	DefaultMaxRestarts = 4
	// DefaultRestartWindow matches NECTERE_SUP_RESTART_WINDOW default (120s).
	DefaultRestartWindow = 120 * time.Second
)

var (
	// ErrIntensityExceeded is returned when restarts exceed MaxRestarts within MaxWindow.
	ErrIntensityExceeded = errors.New("supervisor: restart intensity exceeded")
	// ErrTreeAlreadyStarted indicates Start was called more than once on the same Tree.
	ErrTreeAlreadyStarted = errors.New("supervisor: tree already started")
	// ErrTreeNotRunning indicates an operation requires a running Tree.
	ErrTreeNotRunning = errors.New("supervisor: tree is not running")
	// ErrDuplicateChildID indicates a ChildSpec ID already exists in the Tree.
	ErrDuplicateChildID = errors.New("supervisor: duplicate child ID")
	// ErrChildNotFound indicates no child with the given ID exists in the Tree.
	ErrChildNotFound = errors.New("supervisor: child not found")
)

// TreeEvent records notable supervision lifecycle transitions.
type TreeEvent struct {
	Timestamp time.Time
	TreeName  string
	ChildID   string
	Action    string // start, exit, restart, stop, panic, escalate, add
	Strategy  Strategy
	Err       error
}

// TreeConfig configures an OTP supervision Tree.
type TreeConfig struct {
	Name          string
	Strategy      Strategy
	MaxRestarts   int           // Defaults to DefaultMaxRestarts (4) when 0 and !ZeroRestarts; <0 means 0 restarts.
	MaxWindow     time.Duration // Defaults to DefaultRestartWindow (120s) when <= 0.
	ZeroRestarts  bool          // Explicitly allow 0 restarts (escalate on first restart trigger).
	ShutdownGrace time.Duration // Optional total Tree.Run shutdown budget; <=0 computes sum of child ShutdownGrace values.
	Now           func() time.Time
	OnEvent       func(TreeEvent)
}

// TreeSnapshot captures the state of the Tree and all children in declaration order.
type TreeSnapshot struct {
	Name          string          `json:"name,omitempty"`
	Strategy      Strategy        `json:"strategy"`
	Status        TreeStatus      `json:"status"`
	MaxRestarts   int             `json:"max_restarts"`
	MaxWindow     time.Duration   `json:"max_window"`
	TotalRestarts uint64          `json:"total_restarts"`
	Error         string          `json:"error,omitempty"`
	Children      []ChildSnapshot `json:"children"`
}

type childSlot struct {
	spec                ChildSpec
	status              ChildStatus
	inst                ChildInstance
	gen                 uint64
	starts              uint64
	restarts            uint64
	consecutiveFailures uint64
	lastStartedAt       time.Time
	lastExitedAt        time.Time
	lastError           string
}

type childExitMsg struct {
	id  string
	gen uint64
	err error
}

type treeOpKind int

const (
	opAddChild treeOpKind = iota + 1
	opTerminateChild
	opRestartChild
	opStopTree
)

type treeOp struct {
	kind  treeOpKind
	ctx   context.Context
	spec  ChildSpec
	id    string
	reply chan error
}

// Tree implements an Erlang/OTP-style supervision tree supporting one_for_one
// and rest_for_one strategies, MaxR/MaxT intensity window escalation, panic
// recovery, two-tier nested trees, and ordered reverse shutdown.
type Tree struct {
	cfg      TreeConfig
	maxR     int
	maxT     time.Duration
	now      func() time.Time
	genSeq   atomic.Uint64
	lifeCtx  context.Context
	lifeStop context.CancelFunc

	mu            sync.Mutex
	started       bool
	stopping      bool
	status        TreeStatus
	slots         []*childSlot
	slotIndex     map[string]int
	restartTimes  []time.Time
	totalRestarts uint64
	termErr       error

	exitCh   chan childExitMsg
	opCh     chan treeOp
	loopDone chan struct{}
	doneCh   chan struct{}

	watchWG  sync.WaitGroup
	stopOnce sync.Once
	stopCtx  atomic.Pointer[context.Context]
	stopErr  error
}

// NewTree constructs a new supervision Tree with the given config and child specs.
func NewTree(cfg TreeConfig, specs ...ChildSpec) (*Tree, error) {
	if cfg.Strategy == "" {
		cfg.Strategy = StrategyOneForOne
	}
	switch cfg.Strategy {
	case StrategyOneForOne, StrategyRestForOne:
	default:
		return nil, fmt.Errorf("supervisor: invalid strategy %q", cfg.Strategy)
	}
	maxR := cfg.MaxRestarts
	if cfg.ZeroRestarts || maxR < 0 {
		maxR = 0
	} else if maxR == 0 {
		maxR = DefaultMaxRestarts
	}
	maxT := cfg.MaxWindow
	if maxT <= 0 {
		maxT = DefaultRestartWindow
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	lifeCtx, lifeStop := context.WithCancel(context.Background())

	t := &Tree{
		cfg:       cfg,
		maxR:      maxR,
		maxT:      maxT,
		now:       nowFn,
		lifeCtx:   lifeCtx,
		lifeStop:  lifeStop,
		status:    TreePending,
		slotIndex: make(map[string]int, len(specs)),
		exitCh:    make(chan childExitMsg, 16),
		opCh:      make(chan treeOp),
		loopDone:  make(chan struct{}),
		doneCh:    make(chan struct{}),
	}
	for _, raw := range specs {
		norm, err := raw.normalized()
		if err != nil {
			lifeStop()
			return nil, err
		}
		if _, dup := t.slotIndex[norm.ID]; dup {
			lifeStop()
			return nil, fmt.Errorf("%w: %q", ErrDuplicateChildID, norm.ID)
		}
		t.slotIndex[norm.ID] = len(t.slots)
		t.slots = append(t.slots, &childSlot{
			spec:   norm,
			status: ChildPending,
		})
	}
	return t, nil
}

// Start starts all configured children in declaration order and begins supervising them.
// If any child fails to start, previously started children are stopped in reverse order.
func (t *Tree) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	t.mu.Lock()
	if t.started {
		t.mu.Unlock()
		return ErrTreeAlreadyStarted
	}
	t.started = true
	t.status = TreeRunning
	slots := slices.Clone(t.slots)
	t.mu.Unlock()

	for idx, slot := range slots {
		if err := t.startSlot(ctx, slot, false); err != nil {
			t.stopStartedStartupRollback(ctx, slots[:idx])
			t.lifeStop()
			close(t.loopDone)
			t.watchWG.Wait()
			t.mu.Lock()
			t.status = TreeEscalated
			t.termErr = err
			t.mu.Unlock()
			close(t.doneCh)
			return err
		}
	}

	go t.runLoop()
	return nil
}

// Run starts the Tree and blocks until ctx is canceled or the Tree terminates/escalates.
// Canceling ctx initiates an ordered reverse shutdown preserving each child's full ShutdownGrace.
func (t *Tree) Run(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := t.Start(ctx); err != nil {
		return err
	}
	select {
	case <-t.doneCh:
		return t.Err()
	case <-ctx.Done():
		stopCtx, cancel := context.WithTimeout(context.Background(), t.shutdownBudget())
		defer cancel()
		stopErr := t.Stop(stopCtx)
		if err := t.Err(); err != nil {
			return err
		}
		return stopErr
	}
}

// AsChildSpec wraps this single Tree instance as a two-tier ChildSpec with ChildTypeSupervisor.
// Use NewTreeChildSpec when the parent supervisor should be able to restart the child Tree
// multiple times after escalation.
func (t *Tree) AsChildSpec(id string, restart RestartPolicy, shutdownGrace time.Duration) ChildSpec {
	if shutdownGrace <= 0 {
		shutdownGrace = t.shutdownBudget()
	}
	return ChildSpec{
		ID:            id,
		Type:          ChildTypeSupervisor,
		Restart:       restart,
		ShutdownGrace: shutdownGrace,
		Start: func(ctx context.Context) (ChildInstance, error) {
			if err := t.Start(ctx); err != nil {
				return nil, err
			}
			return t, nil
		},
	}
}

// NewTreeChildSpec returns a restartable two-tier ChildSpec that constructs and starts
// a fresh supervision Tree on each start/restart attempt.
func NewTreeChildSpec(id string, restart RestartPolicy, shutdownGrace time.Duration, cfg TreeConfig, specs ...ChildSpec) ChildSpec {
	clonedSpecs := slices.Clone(specs)
	if shutdownGrace <= 0 {
		if cfg.ShutdownGrace > 0 {
			shutdownGrace = cfg.ShutdownGrace
		} else {
			shutdownGrace = computeSpecsShutdownBudget(clonedSpecs)
		}
	}
	return ChildSpec{
		ID:            id,
		Type:          ChildTypeSupervisor,
		Restart:       restart,
		ShutdownGrace: shutdownGrace,
		Start: func(ctx context.Context) (ChildInstance, error) {
			sub, err := NewTree(cfg, clonedSpecs...)
			if err != nil {
				return nil, err
			}
			if err := sub.Start(ctx); err != nil {
				return nil, err
			}
			return sub, nil
		},
	}
}

// Wait blocks until the supervision Tree stops or escalates and returns any terminal error.
// Implements ChildInstance.Wait so a *Tree can be nested inside a parent *Tree.
func (t *Tree) Wait() error {
	<-t.doneCh
	return t.Err()
}

// Done returns a channel that closes when the Tree has completely shut down.
func (t *Tree) Done() <-chan struct{} {
	return t.doneCh
}

// Err returns the Tree's terminal error (nil if stopped cleanly).
func (t *Tree) Err() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.termErr
}

// Stop initiates an ordered reverse shutdown of all running children and waits
// until the supervision loop and all child watchers exit. Safe to call concurrently.
func (t *Tree) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	t.stopOnce.Do(func() {
		t.stopCtx.Store(&ctx)
		t.mu.Lock()
		wasStarted := t.started
		t.stopping = true
		if t.status == TreePending || t.status == TreeRunning {
			t.status = TreeStopping
		}
		t.mu.Unlock()

		t.lifeStop()
		if !wasStarted {
			close(t.loopDone)
			t.mu.Lock()
			t.started = true
			t.status = TreeStopped
			t.mu.Unlock()
			close(t.doneCh)
			return
		}

		reply := make(chan error, 1)
		select {
		case t.opCh <- treeOp{kind: opStopTree, ctx: ctx, reply: reply}:
			t.stopErr = <-reply
		case <-t.loopDone:
			// runLoop already exited (e.g. escalated); wait for doneCh below.
		}
		<-t.doneCh
	})
	<-t.doneCh
	return t.stopErr
}

// AddChild appends and starts a new child spec on a running (or pending) Tree.
func (t *Tree) AddChild(ctx context.Context, spec ChildSpec) error {
	if ctx == nil {
		ctx = context.Background()
	}
	norm, err := spec.normalized()
	if err != nil {
		return err
	}
	t.mu.Lock()
	if !t.started {
		if _, dup := t.slotIndex[norm.ID]; dup {
			t.mu.Unlock()
			return fmt.Errorf("%w: %q", ErrDuplicateChildID, norm.ID)
		}
		t.slotIndex[norm.ID] = len(t.slots)
		t.slots = append(t.slots, &childSlot{spec: norm, status: ChildPending})
		t.mu.Unlock()
		return nil
	}
	if t.stopping || t.status != TreeRunning {
		t.mu.Unlock()
		return ErrTreeNotRunning
	}
	t.mu.Unlock()

	reply := make(chan error, 1)
	select {
	case t.opCh <- treeOp{kind: opAddChild, ctx: ctx, spec: norm, reply: reply}:
		return <-reply
	case <-t.loopDone:
		return ErrTreeNotRunning
	case <-ctx.Done():
		return ctx.Err()
	}
}

// TerminateChild intentionally stops a child by ID without triggering restart.
func (t *Tree) TerminateChild(ctx context.Context, id string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return t.sendIDOp(ctx, opTerminateChild, id)
}

// RestartChild stops and restarts a child by ID (and downstream children under StrategyRestForOne).
func (t *Tree) RestartChild(ctx context.Context, id string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return t.sendIDOp(ctx, opRestartChild, id)
}

func (t *Tree) sendIDOp(ctx context.Context, kind treeOpKind, id string) error {
	if id == "" {
		return fmt.Errorf("%w: empty id", ErrChildNotFound)
	}
	reply := make(chan error, 1)
	select {
	case t.opCh <- treeOp{kind: kind, ctx: ctx, id: id, reply: reply}:
		return <-reply
	case <-t.loopDone:
		return ErrTreeNotRunning
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Snapshot returns a thread-safe snapshot of the supervision Tree and all children.
func (t *Tree) Snapshot() TreeSnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()

	children := make([]ChildSnapshot, 0, len(t.slots))
	for _, slot := range t.slots {
		snap := ChildSnapshot{
			ID:                  slot.spec.ID,
			Type:                slot.spec.Type,
			Restart:             slot.spec.Restart,
			Status:              slot.status,
			Starts:              slot.starts,
			Restarts:            slot.restarts,
			ConsecutiveFailures: slot.consecutiveFailures,
			LastStartedAt:       slot.lastStartedAt,
			LastExitedAt:        slot.lastExitedAt,
			LastError:           slot.lastError,
		}
		if mp, ok := slot.inst.(ChildMetadataProvider); ok {
			meta := mp.ChildMetadata()
			snap.PID = meta.PID
			snap.PGID = meta.PGID
			snap.Port = meta.Port
			snap.BootGen = meta.BootGen
		}
		children = append(children, snap)
	}
	errStr := ""
	if t.termErr != nil {
		errStr = t.termErr.Error()
	}
	return TreeSnapshot{
		Name:          t.cfg.Name,
		Strategy:      t.cfg.Strategy,
		Status:        t.status,
		MaxRestarts:   t.maxR,
		MaxWindow:     t.maxT,
		TotalRestarts: t.totalRestarts,
		Error:         errStr,
		Children:      children,
	}
}

func (t *Tree) emit(ev TreeEvent) {
	if t.cfg.OnEvent == nil {
		return
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = t.now()
	}
	ev.TreeName = t.cfg.Name
	ev.Strategy = t.cfg.Strategy
	defer func() { _ = recover() }()
	t.cfg.OnEvent(ev)
}

func (t *Tree) runLoop() {
	defer close(t.doneCh)
	defer func() {
		close(t.loopDone)
		waitDone := make(chan struct{})
		go func() {
			t.watchWG.Wait()
			close(waitDone)
		}()
		select {
		case <-waitDone:
		case <-time.After(250 * time.Millisecond):
		}
	}()

	for {
		select {
		case msg := <-t.exitCh:
			escalateErr := t.handleChildExit(msg)
			if escalateErr != nil {
				stopCtx := context.Background()
				if p := t.stopCtx.Load(); p != nil && *p != nil {
					stopCtx = *p
				}
				_ = t.stopAllReverse(stopCtx)
				t.mu.Lock()
				t.status = TreeEscalated
				t.termErr = escalateErr
				t.mu.Unlock()
				t.emit(TreeEvent{Action: "escalate", Err: escalateErr})
				return
			}
		case op := <-t.opCh:
			switch op.kind {
			case opStopTree:
				err := t.stopAllReverse(op.ctx)
				t.mu.Lock()
				t.status = TreeStopped
				t.mu.Unlock()
				op.reply <- err
				return
			case opAddChild:
				op.reply <- t.handleAddChild(op.ctx, op.spec)
			case opTerminateChild:
				op.reply <- t.handleTerminateChild(op.ctx, op.id)
			case opRestartChild:
				err, escalateErr := t.handleManualRestart(op.ctx, op.id)
				op.reply <- err
				if escalateErr != nil {
					_ = t.stopAllReverse(context.Background())
					t.mu.Lock()
					t.status = TreeEscalated
					t.termErr = escalateErr
					t.mu.Unlock()
					t.emit(TreeEvent{Action: "escalate", Err: escalateErr})
					return
				}
			}
		}
	}
}

func (t *Tree) slotByID(id string) (int, *childSlot) {
	t.mu.Lock()
	defer t.mu.Unlock()
	idx, ok := t.slotIndex[id]
	if !ok || idx < 0 || idx >= len(t.slots) {
		return -1, nil
	}
	return idx, t.slots[idx]
}

func (t *Tree) slotsSnapshot() []*childSlot {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Clone(t.slots)
}

func (t *Tree) handleAddChild(ctx context.Context, spec ChildSpec) error {
	t.mu.Lock()
	if _, dup := t.slotIndex[spec.ID]; dup {
		t.mu.Unlock()
		return fmt.Errorf("%w: %q", ErrDuplicateChildID, spec.ID)
	}
	slot := &childSlot{spec: spec, status: ChildPending}
	t.slotIndex[spec.ID] = len(t.slots)
	t.slots = append(t.slots, slot)
	t.mu.Unlock()

	t.emit(TreeEvent{ChildID: spec.ID, Action: "add"})
	if err := t.startSlot(ctx, slot, false); err != nil {
		t.mu.Lock()
		delete(t.slotIndex, spec.ID)
		t.slots = t.slots[:len(t.slots)-1]
		t.mu.Unlock()
		return err
	}
	return nil
}

func (t *Tree) handleTerminateChild(ctx context.Context, id string) error {
	_, slot := t.slotByID(id)
	if slot == nil {
		return fmt.Errorf("%w: %q", ErrChildNotFound, id)
	}
	return t.stopSlot(ctx, slot)
}

func (t *Tree) handleManualRestart(ctx context.Context, id string) (opErr error, escalateErr error) {
	idx, slot := t.slotByID(id)
	if slot == nil {
		return fmt.Errorf("%w: %q", ErrChildNotFound, id), nil
	}
	slots := t.slotsSnapshot()

	var downstream []*childSlot
	var wasRunning []bool
	if t.cfg.Strategy == StrategyRestForOne && idx+1 < len(slots) {
		downstream = slots[idx+1:]
		wasRunning = make([]bool, len(downstream))
		t.mu.Lock()
		for k, ds := range downstream {
			wasRunning[k] = ds.inst != nil
		}
		t.mu.Unlock()
		for k := len(downstream) - 1; k >= 0; k-- {
			if wasRunning[k] {
				_ = t.stopSlot(ctx, downstream[k])
			}
		}
	}

	if err := t.stopSlot(ctx, slot); err != nil {
		return err, nil
	}
	if err := t.startSlot(ctx, slot, true); err != nil {
		return err, nil
	}
	for k, ds := range downstream {
		if wasRunning[k] && ds.spec.Restart != RestartTemporary {
			if err := t.startSlot(ctx, ds, true); err != nil {
				return err, nil
			}
		}
	}
	return nil, nil
}

func (t *Tree) handleChildExit(msg childExitMsg) error {
	idx, slot := t.slotByID(msg.id)
	if slot == nil {
		return nil
	}

	t.mu.Lock()
	if slot.gen != msg.gen {
		// Stale exit from an instance already stopped/restarted by the supervisor.
		t.mu.Unlock()
		return nil
	}
	slot.inst = nil
	slot.lastExitedAt = t.now()
	if msg.err != nil {
		slot.lastError = msg.err.Error()
		slot.consecutiveFailures++
		slot.status = ChildFailed
	} else {
		slot.lastError = ""
		slot.consecutiveFailures = 0
		slot.status = ChildStopped
	}
	shouldStop := t.stopping || t.lifeCtx.Err() != nil
	restartPolicy := slot.spec.Restart
	t.mu.Unlock()

	action := "exit"
	if errors.Is(msg.err, ErrChildPanic) {
		action = "panic"
	}
	t.emit(TreeEvent{ChildID: msg.id, Action: action, Err: msg.err})

	if shouldStop {
		return nil
	}

	switch restartPolicy {
	case RestartTemporary:
		return nil
	case RestartTransient:
		if msg.err == nil {
			return nil
		}
	case RestartPermanent:
		// Permanent children always restart unless supervisor is stopping.
	}

	if t.cfg.Strategy == StrategyRestForOne {
		return t.restartRestForOne(idx, slot)
	}
	return t.restartOneSlot(slot)
}

func (t *Tree) recordRestartAttemptLocked(now time.Time) bool {
	if t.maxR <= 0 {
		return false
	}
	cutoff := now.Add(-t.maxT)
	kept := t.restartTimes[:0]
	for _, ts := range t.restartTimes {
		if !ts.Before(cutoff) {
			kept = append(kept, ts)
		}
	}
	t.restartTimes = kept
	if len(t.restartTimes) >= t.maxR {
		return false
	}
	t.restartTimes = append(t.restartTimes, now)
	t.totalRestarts++
	return true
}

func (t *Tree) checkAndReserveRestart(slot *childSlot) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.recordRestartAttemptLocked(t.now()) {
		return fmt.Errorf("%w: exceeded %d restarts in %s (trigger child %q)", ErrIntensityExceeded, t.maxR, t.maxT, slot.spec.ID)
	}
	slot.status = ChildRestarting
	return nil
}

func (t *Tree) waitBackoff(slot *childSlot) bool {
	t.mu.Lock()
	failures := slot.consecutiveFailures
	if failures == 0 {
		// Even on clean exit of a permanent child, avoid zero-delay tight spin if backoff configured.
		failures = 1
	}
	delay := slot.spec.Backoff.delayForFailure(failures)
	t.mu.Unlock()
	if delay <= 0 {
		return t.lifeCtx.Err() == nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return t.lifeCtx.Err() == nil
	case <-t.lifeCtx.Done():
		return false
	}
}

func (t *Tree) restartOneSlot(slot *childSlot) error {
	for {
		if t.lifeCtx.Err() != nil {
			return nil
		}
		if err := t.checkAndReserveRestart(slot); err != nil {
			return err
		}
		if !t.waitBackoff(slot) {
			return nil
		}
		if t.lifeCtx.Err() != nil {
			return nil
		}
		if err := t.startSlot(t.lifeCtx, slot, true); err != nil {
			if t.lifeCtx.Err() != nil {
				return nil
			}
			t.mu.Lock()
			slot.consecutiveFailures++
			slot.lastError = err.Error()
			slot.status = ChildFailed
			t.mu.Unlock()
			t.emit(TreeEvent{ChildID: slot.spec.ID, Action: "exit", Err: err})
			continue
		}
		return nil
	}
}

func (t *Tree) restartRestForOne(idx int, triggerSlot *childSlot) error {
	if t.lifeCtx.Err() != nil {
		return nil
	}
	if err := t.checkAndReserveRestart(triggerSlot); err != nil {
		return err
	}

	slots := t.slotsSnapshot()
	var downstream []*childSlot
	var wasRunning []bool
	if idx+1 < len(slots) {
		downstream = slots[idx+1:]
		wasRunning = make([]bool, len(downstream))
		t.mu.Lock()
		for k, ds := range downstream {
			wasRunning[k] = ds.inst != nil
		}
		t.mu.Unlock()
		stopCtx := context.Background()
		if p := t.stopCtx.Load(); p != nil && *p != nil {
			stopCtx = *p
		}
		for k := len(downstream) - 1; k >= 0; k-- {
			if wasRunning[k] {
				_ = t.stopSlot(stopCtx, downstream[k])
			}
		}
	}

	// Start triggerSlot (retrying against MaxR/MaxT if Start fails).
	for firstAttempt := true; ; firstAttempt = false {
		if t.lifeCtx.Err() != nil {
			return nil
		}
		if !firstAttempt {
			if err := t.checkAndReserveRestart(triggerSlot); err != nil {
				return err
			}
		}
		if !t.waitBackoff(triggerSlot) {
			return nil
		}
		if t.lifeCtx.Err() != nil {
			return nil
		}
		if err := t.startSlot(t.lifeCtx, triggerSlot, true); err != nil {
			if t.lifeCtx.Err() != nil {
				return nil
			}
			t.mu.Lock()
			triggerSlot.consecutiveFailures++
			triggerSlot.lastError = err.Error()
			triggerSlot.status = ChildFailed
			t.mu.Unlock()
			t.emit(TreeEvent{ChildID: triggerSlot.spec.ID, Action: "exit", Err: err})
			continue
		}
		break
	}

	// Restart downstream slots that were running and are not Temporary.
	for k, ds := range downstream {
		if !wasRunning[k] || ds.spec.Restart == RestartTemporary {
			continue
		}
		for {
			if t.lifeCtx.Err() != nil {
				return nil
			}
			if err := t.startSlot(t.lifeCtx, ds, true); err != nil {
				if t.lifeCtx.Err() != nil {
					return nil
				}
				t.mu.Lock()
				ds.consecutiveFailures++
				ds.lastError = err.Error()
				ds.status = ChildFailed
				t.mu.Unlock()
				t.emit(TreeEvent{ChildID: ds.spec.ID, Action: "exit", Err: err})
				if err := t.checkAndReserveRestart(ds); err != nil {
					return err
				}
				if !t.waitBackoff(ds) {
					return nil
				}
				continue
			}
			break
		}
	}
	return nil
}

func (t *Tree) startSlot(callerCtx context.Context, slot *childSlot, isRestart bool) error {
	if callerCtx == nil {
		callerCtx = context.Background()
	}
	t.mu.Lock()
	slot.status = ChildStarting
	t.mu.Unlock()

	attemptCtx, cancelAttempt := context.WithCancel(t.lifeCtx)
	var stopLink func() bool
	if callerCtx != t.lifeCtx {
		stopLink = context.AfterFunc(callerCtx, cancelAttempt)
	}

	inst, err := safeStartChild(slot.spec.ID, attemptCtx, slot.spec.Start)
	if stopLink != nil {
		if !stopLink() && err == nil {
			// callerCtx canceled concurrently while Start was returning.
			err = callerCtx.Err()
			if inst != nil {
				stopCtx, cancel := context.WithTimeout(context.Background(), slot.spec.ShutdownGrace)
				_ = safeStopChild(slot.spec.ID, stopCtx, inst)
				cancel()
				inst = nil
			}
		}
	}
	if err != nil {
		cancelAttempt()
		t.mu.Lock()
		slot.status = ChildFailed
		slot.lastError = err.Error()
		t.mu.Unlock()
		return err
	}
	if inst == nil {
		cancelAttempt()
		err := fmt.Errorf("supervisor: child %q Start returned nil instance", slot.spec.ID)
		t.mu.Lock()
		slot.status = ChildFailed
		slot.lastError = err.Error()
		t.mu.Unlock()
		return err
	}

	gen := t.genSeq.Add(1)
	now := t.now()
	t.mu.Lock()
	slot.inst = inst
	slot.gen = gen
	slot.starts++
	if isRestart {
		slot.restarts++
	}
	slot.status = ChildRunning
	slot.lastStartedAt = now
	slot.lastError = ""
	t.mu.Unlock()

	action := "start"
	if isRestart {
		action = "restart"
	}
	t.emit(TreeEvent{ChildID: slot.spec.ID, Action: action})

	t.watchWG.Add(1)
	go func(id string, instanceGen uint64, ci ChildInstance) {
		defer t.watchWG.Done()
		defer cancelAttempt()
		waitErr := safeWaitChild(id, ci)
		select {
		case t.exitCh <- childExitMsg{id: id, gen: instanceGen, err: waitErr}:
		case <-t.loopDone:
		}
	}(slot.spec.ID, gen, inst)

	return nil
}

func (t *Tree) stopSlot(callerCtx context.Context, slot *childSlot) error {
	if callerCtx == nil {
		callerCtx = context.Background()
	}
	t.mu.Lock()
	inst := slot.inst
	if inst == nil {
		if slot.status == ChildRunning || slot.status == ChildStarting || slot.status == ChildRestarting {
			slot.status = ChildStopped
		}
		t.mu.Unlock()
		return nil
	}
	// Advance gen and clear slot.inst BEFORE calling Stop so any concurrent exit
	// message emitted during shutdown is ignored as stale.
	slot.gen = t.genSeq.Add(1)
	slot.inst = nil
	slot.status = ChildStopping
	grace := slot.spec.ShutdownGrace
	id := slot.spec.ID
	t.mu.Unlock()

	childCtx, cancel := context.WithTimeout(callerCtx, grace)
	defer cancel()
	err := safeStopChild(id, childCtx, inst)

	t.mu.Lock()
	slot.lastExitedAt = t.now()
	if err != nil {
		slot.lastError = err.Error()
	}
	slot.status = ChildStopped
	t.mu.Unlock()

	t.emit(TreeEvent{ChildID: id, Action: "stop", Err: err})
	return err
}

func (t *Tree) stopStartedStartupRollback(callerCtx context.Context, started []*childSlot) {
	var stopCtx context.Context
	var cancel context.CancelFunc
	if callerCtx != nil && callerCtx.Err() == nil {
		stopCtx, cancel = context.WithTimeout(context.Background(), computeSlotsShutdownBudget(started))
		defer cancel()
	} else {
		stopCtx = callerCtx
	}
	for i := len(started) - 1; i >= 0; i-- {
		_ = t.stopSlot(stopCtx, started[i])
	}
}

func (t *Tree) shutdownBudget() time.Duration {
	if t.cfg.ShutdownGrace > 0 {
		return t.cfg.ShutdownGrace
	}
	t.mu.Lock()
	budget := computeSlotsShutdownBudget(t.slots)
	t.mu.Unlock()
	return budget
}

func computeSlotsShutdownBudget(slots []*childSlot) time.Duration {
	var total time.Duration
	for _, slot := range slots {
		if slot != nil && slot.spec.ShutdownGrace > 0 {
			total += slot.spec.ShutdownGrace
		}
	}
	if total > 0 {
		total += time.Second
	}
	if total < DefaultSupervisorShutdownGrace {
		return DefaultSupervisorShutdownGrace
	}
	return total
}

func computeSpecsShutdownBudget(specs []ChildSpec) time.Duration {
	var total time.Duration
	for _, sp := range specs {
		grace := sp.ShutdownGrace
		if grace <= 0 {
			if sp.Type == ChildTypeSupervisor {
				grace = DefaultSupervisorShutdownGrace
			} else {
				grace = DefaultWorkerShutdownGrace
			}
		}
		total += grace
	}
	if total > 0 {
		total += time.Second
	}
	if total < DefaultSupervisorShutdownGrace {
		return DefaultSupervisorShutdownGrace
	}
	return total
}

func (t *Tree) stopAllReverse(callerCtx context.Context) error {
	slots := t.slotsSnapshot()
	var errs []error
	for i := len(slots) - 1; i >= 0; i-- {
		if err := t.stopSlot(callerCtx, slots[i]); err != nil {
			errs = append(errs, fmt.Errorf("stop %s: %w", slots[i].spec.ID, err))
		}
	}
	return errors.Join(errs...)
}
