package compute

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/leaseworker"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Profile describes a single allowed recipe. The command, workspace and
// limits come exclusively from the local operator, never from the caller.
type Profile struct {
	Name      string           `json:"name"`
	Isolation string           `json:"isolation"`
	Outputs   []string         `json:"outputs"`
	Spec      leaseworker.Spec `json:"spec"`
	MaxCharge int64            `json:"max_charge"`
}

func (p Profile) Permits(j Job) error {
	s := p.Spec
	if j.Profile != p.Name || j.ProfileDigest != s.Digest(s.Workspace) || j.Isolation != p.Isolation || !slices.Equal(j.Outputs, p.Outputs) || j.MaxCharge < 0 || j.MaxCharge > p.MaxCharge {
		return errors.New("job outside approved profile")
	}
	r := j.Request
	if int64(s.CPUPercent) > 1<<50 || r.CPUMilli != int64(s.CPUPercent)*10 || s.MemoryBytes%(1<<20) != 0 || r.MemoryMiB != s.MemoryBytes>>20 || r.DurationSeconds <= 0 || r.DurationSeconds > int64(s.TimeoutSeconds) || len(r.Accelerators) != 0 {
		return errors.New("requested resources differ from worker limits")
	}
	return nil
}

// Authority serializes the gap between the durable start fence and the
// worker's lifetime. A canceled RPC never cancels an already granted start.
type Authority struct {
	store   Store
	runner  Runner
	public  ed25519.PublicKey
	profile Profile
	builder *nex.Identity
	now     func() time.Time
	mu      sync.Mutex
	workers map[string]context.CancelFunc
	closed  bool
	wg      sync.WaitGroup
}

func NewAuthority(ctx context.Context, s Store, r Runner, key ed25519.PublicKey, p Profile, builder *nex.Identity, now func() time.Time) (*Authority, error) {
	if now == nil {
		now = time.Now
	}
	if len(key) != ed25519.PublicKeySize || r == nil || builder == nil {
		return nil, errors.New("invalid authority configuration")
	}
	if _, err := builder.Public(); err != nil {
		return nil, err
	}
	a := &Authority{store: s, runner: r, public: key, profile: p, builder: builder, now: now, workers: make(map[string]context.CancelFunc)}
	// Never re-run a unit whose start might have been delivered. Even expired
	// leases retain their hold until Stop can establish that the unit is gone.
	if err := a.Reconcile(ctx); err != nil {
		return nil, fmt.Errorf("reconciling compute units: %w", err)
	}
	if err := s.Ready(ctx); err != nil {
		return nil, err
	}
	return a, nil
}

func (a *Authority) Reconcile(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	active, err := a.store.Active(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, d := range active {
		id := d.Request.Job.Request.RequestID
		expired := !a.now().Before(d.Expires)
		if cancel, ok := a.workers[id]; ok {
			if expired {
				cancel()
			}
			continue
		}
		// A service restart leaves an unexpired, unstarted grant intact.
		// The next authority can resume it with exactly the same fence.
		if d.State == Running || expired {
			reason := "interrupted"
			if expired {
				reason = "expired"
			}
			if _, err := a.settle(ctx, d, reason); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func (a *Authority) settle(ctx context.Context, d Decision, reason string) (Decision, error) {
	if d.State == Running {
		if err := a.runner.Stop(ctx, d.Unit); err != nil {
			return Decision{}, fmt.Errorf("cannot confirm worker exit: %w", err)
		}
	}
	// Files may still be changing while a descendant is alive. Only sign
	// them after the runner has confirmed exit of the entire unit.
	var result []byte
	if reason == "" {
		var err error
		result, err = BuildEvidence(d.Request.Job, a.profile.Spec.Workspace, a.builder)
		if err != nil || !a.now().Before(d.Expires) {
			result, reason = nil, "output verification failed or expired"
		}
	}
	return a.store.Finish(ctx, d.Request.Job.Request.RequestID, d.Fence, result, reason)
}

func (a *Authority) Start(ctx context.Context, id string, fence int64) (Decision, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return Decision{}, errors.New("authority shutting down")
	}
	d, err := a.store.Status(ctx, id)
	if err != nil {
		return Decision{}, err
	}
	if err := VerifyDecision(d, a.public); err != nil {
		return Decision{}, err
	}
	if d.State != Granted || d.Fence != fence || !a.now().Before(d.Expires) {
		return Decision{}, errors.New("inactive or stale grant")
	}
	if err := a.profile.Permits(d.Request.Job); err != nil {
		return Decision{}, err
	}
	d, err = a.store.Begin(ctx, id, fence)
	if err != nil {
		return Decision{}, err
	}
	run, cancel := context.WithTimeout(context.Background(), d.Expires.Sub(a.now()))
	a.workers[id] = cancel
	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		defer cancel()
		reason := a.execute(run, d)
		a.mu.Lock()
		defer a.mu.Unlock()
		delete(a.workers, id)
		finish, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		// A failed stop or commit leaves a durable running hold. Reconcile retries
		// the stop and records a failure instead of inferring successful work.
		if reason == "" && run.Err() != nil {
			reason = "worker canceled"
		}
		_, _ = a.settle(finish, d, reason)
	}()
	return d, nil
}

func (a *Authority) execute(ctx context.Context, d Decision) string {
	// Re-read the persisted fence immediately before dispatch. Release cannot
	// reclaim this hold while the worker is registered in the live set.
	current, err := a.store.Status(ctx, d.Request.Job.Request.RequestID)
	if err != nil || VerifyDecision(current, a.public) != nil || current.State != Running || current.Fence != d.Fence || current.Unit != d.Unit || !a.now().Before(d.Expires) || ctx.Err() != nil {
		return "launch fence rejected"
	}
	if _, err := a.runner.Run(ctx, current); err != nil || ctx.Err() != nil {
		return "worker failed or canceled"
	}
	return ""
}

func (a *Authority) Release(ctx context.Context, id string) (Decision, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	d, err := a.store.Status(ctx, id)
	if err != nil {
		return Decision{}, err
	}
	if cancel := a.workers[id]; cancel != nil {
		cancel()
		// Status remains running until the actual process tree is gone.
		return d, nil
	}
	if d.State == Released || d.State == Denied {
		return d, nil
	}
	return a.settle(ctx, d, "released by requester")
}

func (a *Authority) Shutdown(ctx context.Context) error {
	a.mu.Lock()
	a.closed = true
	for _, cancel := range a.workers {
		cancel()
	}
	a.mu.Unlock()
	done := make(chan struct{})
	go func() { a.wg.Wait(); close(done) }()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return a.Reconcile(ctx)
	}
}
