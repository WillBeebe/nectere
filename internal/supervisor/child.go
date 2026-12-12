// Package supervisor provides Erlang/OTP-style two-tier supervision trees,
// OS process-group child management with pinned loopback ports and heartbeat
// pipes, probation health gating, atomic LKG release rollbacks, and SQLite WAL
// orphan PGID reaping.
package supervisor

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"time"
)

// RestartPolicy controls when a terminated child is restarted by its supervisor.
type RestartPolicy string

const (
	// RestartPermanent always restarts the child upon termination (normal or abnormal)
	// unless the supervisor itself is shutting down.
	RestartPermanent RestartPolicy = "permanent"
	// RestartTransient restarts the child only when it terminates with a non-nil error
	// or panic. Clean exits (nil error) are not restarted.
	RestartTransient RestartPolicy = "transient"
	// RestartTemporary never restarts the child after termination.
	RestartTemporary RestartPolicy = "temporary"
)

// ChildType identifies whether a supervised child is a leaf worker or a nested supervisor.
type ChildType string

const (
	ChildTypeWorker     ChildType = "worker"
	ChildTypeSupervisor ChildType = "supervisor"
)

// ChildStatus describes the current lifecycle state of a supervised child.
type ChildStatus string

const (
	ChildPending    ChildStatus = "pending"
	ChildStarting   ChildStatus = "starting"
	ChildRunning    ChildStatus = "running"
	ChildRestarting ChildStatus = "restarting"
	ChildStopping   ChildStatus = "stopping"
	ChildStopped    ChildStatus = "stopped"
	ChildFailed     ChildStatus = "failed"
)

const (
	// DefaultWorkerShutdownGrace is the default graceful stop budget for worker children.
	DefaultWorkerShutdownGrace = 5 * time.Second
	// DefaultSupervisorShutdownGrace is the default graceful stop budget for nested supervisors.
	DefaultSupervisorShutdownGrace = 15 * time.Second
)

var (
	// ErrChildPanic wraps panics recovered from child Start/Run/Wait/Stop functions.
	ErrChildPanic = errors.New("supervisor: child panicked")
	// ErrChildStopped indicates a child was intentionally stopped by its supervisor.
	ErrChildStopped = errors.New("supervisor: child stopped")
)

// ChildPanicError records a recovered panic value and stack trace from a child.
type ChildPanicError struct {
	ChildID string
	Phase   string
	Value   any
	Stack   []byte
}

func (e *ChildPanicError) Error() string {
	return fmt.Sprintf("%s (%s %s): %v", ErrChildPanic, e.ChildID, e.Phase, e.Value)
}

func (e *ChildPanicError) Unwrap() error { return ErrChildPanic }

// ChildRuntimeMeta exposes optional runtime attributes from a running ChildInstance.
type ChildRuntimeMeta struct {
	PID     int
	PGID    int
	Port    int
	BootGen uint64
}

// ChildInstance represents one live supervised child execution.
type ChildInstance interface {
	// Wait blocks until the child terminates and returns its exit error (nil on clean exit).
	Wait() error
	// Stop requests graceful shutdown and waits until the child exits or ctx expires.
	Stop(ctx context.Context) error
}

// ChildMetadataProvider may be implemented by a ChildInstance to expose live PID/PGID/Port state.
type ChildMetadataProvider interface {
	ChildMetadata() ChildRuntimeMeta
}

// BackoffPolicy configures exponential restart delays after child failures.
type BackoffPolicy struct {
	Initial time.Duration
	Max     time.Duration
	Factor  float64
}

func (b BackoffPolicy) delayForFailure(consecutiveFailures uint64) time.Duration {
	if b.Initial <= 0 || consecutiveFailures == 0 {
		return 0
	}
	factor := b.Factor
	if factor < 1.0 {
		factor = 2.0
	}
	delay := float64(b.Initial)
	for i := uint64(1); i < consecutiveFailures; i++ {
		delay *= factor
		if b.Max > 0 && time.Duration(delay) >= b.Max {
			return b.Max
		}
	}
	out := time.Duration(delay)
	if b.Max > 0 && out > b.Max {
		return b.Max
	}
	return out
}

// ChildSpec defines a child managed by a supervision Tree.
type ChildSpec struct {
	ID            string
	Type          ChildType
	Restart       RestartPolicy
	ShutdownGrace time.Duration
	Backoff       BackoffPolicy
	// Start launches the child and returns after startup readiness succeeds.
	// The provided ctx bounds startup readiness and supervisor shutdown, NOT
	// the lifetime of Start's caller after Start returns.
	Start func(ctx context.Context) (ChildInstance, error)
	// Run is an optional blocking alternative when Start is nil. Run is executed in
	// a goroutine with a lifecycle context that is canceled on Stop.
	Run func(ctx context.Context) error
}

func (s ChildSpec) normalized() (ChildSpec, error) {
	if s.ID == "" {
		return s, errors.New("supervisor: child spec requires non-empty ID")
	}
	if s.Type == "" {
		s.Type = ChildTypeWorker
	}
	switch s.Type {
	case ChildTypeWorker, ChildTypeSupervisor:
	default:
		return s, fmt.Errorf("supervisor: child %q invalid type %q", s.ID, s.Type)
	}
	if s.Restart == "" {
		s.Restart = RestartPermanent
	}
	switch s.Restart {
	case RestartPermanent, RestartTransient, RestartTemporary:
	default:
		return s, fmt.Errorf("supervisor: child %q invalid restart policy %q", s.ID, s.Restart)
	}
	if s.ShutdownGrace <= 0 {
		if s.Type == ChildTypeSupervisor {
			s.ShutdownGrace = DefaultSupervisorShutdownGrace
		} else {
			s.ShutdownGrace = DefaultWorkerShutdownGrace
		}
	}
	if s.Start == nil && s.Run == nil {
		return s, fmt.Errorf("supervisor: child %q requires Start or Run", s.ID)
	}
	if s.Start == nil && s.Run != nil {
		runFn := s.Run
		id := s.ID
		s.Start = func(ctx context.Context) (ChildInstance, error) {
			return startFuncChild(id, ctx, runFn), nil
		}
	}
	return s, nil
}

// ChildSnapshot provides a point-in-time view of a supervised child.
type ChildSnapshot struct {
	ID                  string        `json:"id"`
	Type                ChildType     `json:"type"`
	Restart             RestartPolicy `json:"restart"`
	Status              ChildStatus   `json:"status"`
	Starts              uint64        `json:"starts"`
	Restarts            uint64        `json:"restarts"`
	ConsecutiveFailures uint64        `json:"consecutive_failures"`
	PID                 int           `json:"pid,omitempty"`
	PGID                int           `json:"pgid,omitempty"`
	Port                int           `json:"port,omitempty"`
	BootGen             uint64        `json:"boot_gen,omitempty"`
	LastStartedAt       time.Time     `json:"last_started_at,omitempty"`
	LastExitedAt        time.Time     `json:"last_exited_at,omitempty"`
	LastError           string        `json:"last_error,omitempty"`
}

// funcChild wraps a blocking Run(ctx) function as a ChildInstance.
type funcChild struct {
	id     string
	cancel context.CancelFunc
	done   chan struct{}

	mu  sync.Mutex
	err error
}

func startFuncChild(id string, lifeCtx context.Context, fn func(context.Context) error) *funcChild {
	if lifeCtx == nil {
		lifeCtx = context.Background()
	}
	runCtx, cancel := context.WithCancel(lifeCtx)
	fc := &funcChild{
		id:     id,
		cancel: cancel,
		done:   make(chan struct{}),
	}
	go func() {
		defer close(fc.done)
		defer cancel()
		err := callWithPanicRecovery(id, "run", func() error {
			return fn(runCtx)
		})
		fc.mu.Lock()
		fc.err = err
		fc.mu.Unlock()
	}()
	return fc
}

func (f *funcChild) Wait() error {
	<-f.done
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.err
}

func (f *funcChild) Stop(ctx context.Context) error {
	f.cancel()
	if ctx == nil {
		<-f.done
		return nil
	}
	select {
	case <-f.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func callWithPanicRecovery(childID, phase string, fn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &ChildPanicError{
				ChildID: childID,
				Phase:   phase,
				Value:   r,
				Stack:   debug.Stack(),
			}
		}
	}()
	return fn()
}

func safeStartChild(childID string, ctx context.Context, fn func(context.Context) (ChildInstance, error)) (inst ChildInstance, err error) {
	defer func() {
		if r := recover(); r != nil {
			inst = nil
			err = &ChildPanicError{
				ChildID: childID,
				Phase:   "start",
				Value:   r,
				Stack:   debug.Stack(),
			}
		}
	}()
	return fn(ctx)
}

func safeWaitChild(childID string, inst ChildInstance) error {
	return callWithPanicRecovery(childID, "wait", inst.Wait)
}

func safeStopChild(childID string, ctx context.Context, inst ChildInstance) error {
	return callWithPanicRecovery(childID, "stop", func() error {
		return inst.Stop(ctx)
	})
}
