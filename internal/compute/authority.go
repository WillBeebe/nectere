package compute

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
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
	if int64(s.CPUPercent) > 1<<50 || r.CPUMilli != int64(s.CPUPercent)*10 || s.MemoryBytes%(1<<20) != 0 || r.MemoryMiB != s.MemoryBytes>>20 || r.DurationSeconds <= 0 || r.DurationSeconds > int64(s.TimeoutSeconds) || !acceleratorsMatch(s.Accelerators, r.Accelerators) {
		return errors.New("requested resources differ from worker limits")
	}
	_, err := jobSpec(s, j)
	return err
}

type activeJob struct {
	cancel    context.CancelFunc
	runner    Runner
	workspace string
	unit      string
	profile   Profile
}

// Authority serializes the gap between the durable start fence and the
// worker's lifetime. A canceled RPC never cancels an already granted start.
type Authority struct {
	store           Store
	runner          Runner
	public          ed25519.PublicKey
	profile         Profile
	profiles        []Profile
	profileByName   map[string]Profile
	maxConcurrent   int
	workspaceRoot   string
	runnerFactory   func(leaseworker.Spec) (Runner, error)
	evidenceBuilder func(Job, string, *nex.Identity) ([]byte, error)
	onSettle        func(context.Context, Decision)
	builder         *nex.Identity
	now             func() time.Time
	mu              sync.Mutex
	workers         map[string]context.CancelFunc
	inFlight        map[string]chan struct{}
	jobs            map[string]activeJob
	settled         map[string]bool
	closed          bool
	wg              sync.WaitGroup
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
	if err := validateScopedProfile(p.Spec, p.Isolation, p.Outputs); err != nil {
		return nil, err
	}
	cloned := cloneProfile(p)
	a := &Authority{
		store:         s,
		runner:        r,
		public:        key,
		profile:       cloned,
		profiles:      []Profile{cloned},
		profileByName: map[string]Profile{cloned.Name: cloned},
		maxConcurrent: 1,
		builder:       builder,
		now:           now,
		workers:       make(map[string]context.CancelFunc),
		inFlight:      make(map[string]chan struct{}),
		jobs:          make(map[string]activeJob),
		settled:       make(map[string]bool),
	}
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
	active, err := a.store.Active(ctx)
	if err != nil {
		a.mu.Unlock()
		return err
	}
	var errs []error
	var settled []Decision
	onSettle := a.onSettle
	for _, d := range active {
		id := d.Request.Job.Request.RequestID
		expired := !a.now().Before(d.Expires)
		if cancel, ok := a.workers[id]; ok {
			if expired {
				cancel()
			}
			continue
		}
		if a.inFlight[id] != nil {
			continue
		}
		// A service restart leaves an unexpired, unstarted grant intact.
		// The next authority can resume it with exactly the same fence.
		if d.State == Running || expired {
			reason := "interrupted"
			if expired {
				reason = "expired"
			}
			res, notify, err := a.settleLocked(ctx, d, reason)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if notify {
				settled = append(settled, res)
			}
		}
	}
	a.mu.Unlock()

	if onSettle != nil {
		for _, res := range settled {
			onSettle(ctx, res)
		}
	}
	return errors.Join(errs...)
}

func (a *Authority) settleLocked(ctx context.Context, d Decision, reason string) (Decision, bool, error) {
	id := d.Request.Job.Request.RequestID
	job, haveJob := a.jobs[id]
	prof := job.profile
	needProfile := d.State == Running || reason == ""
	if !haveJob && needProfile {
		var err error
		prof, err = a.resolveProfileLocked(d.Request.Job.Profile, d.Request.Job.ProfileDigest)
		if err != nil {
			if len(a.profiles) == 1 && a.runner != nil {
				prof = a.profile
			} else {
				return Decision{}, false, err
			}
		}
	}

	jobWS := job.workspace
	if jobWS == "" {
		if a.workspaceRoot != "" && leaseworker.ValidateUnit(d.Unit) == nil {
			var err error
			jobWS, err = a.jobWorkspacePath(d.Unit)
			if err != nil {
				return Decision{}, false, err
			}
		} else {
			jobWS = prof.Spec.Workspace
		}
	}

	if d.State == Running {
		stopRunner := job.runner
		if stopRunner == nil {
			stopRunner = a.runner
		}
		if stopRunner == nil && a.runnerFactory != nil {
			stopSpec := prof.Spec.Clone()
			var err error
			if info, statErr := os.Stat(jobWS); statErr == nil && info.IsDir() {
				stopSpec, err = jobSpec(prof.Spec, d.Request.Job)
				if err != nil {
					return Decision{}, false, err
				}
				stopSpec, err = stopSpec.RebaseWorkspace(jobWS)
				if err != nil {
					return Decision{}, false, err
				}
			}
			stopRunner, err = a.runnerFactory(stopSpec)
			if err != nil {
				return Decision{}, false, fmt.Errorf("construct stop runner: %w", err)
			}
		}
		if stopRunner == nil {
			return Decision{}, false, errors.New("cannot confirm worker exit: no runner available")
		}
		if err := stopRunner.Stop(ctx, d.Unit); err != nil {
			return Decision{}, false, fmt.Errorf("cannot confirm worker exit: %w", err)
		}
	}
	// Files may still be changing while a descendant is alive. Only sign
	// them after the runner has confirmed exit of the entire unit.
	var result []byte
	if reason == "" {
		build := a.evidenceBuilder
		if build == nil {
			build = BuildEvidence
		}
		var err error
		result, err = build(d.Request.Job, jobWS, a.builder)
		if err != nil || !a.now().Before(d.Expires) {
			result, reason = nil, "output verification failed or expired"
		}
	}
	res, err := a.store.Finish(ctx, id, d.Fence, result, reason)
	if err != nil {
		return Decision{}, false, err
	}
	delete(a.jobs, id)
	if a.workspaceRoot != "" && jobWS != "" && pathWithin(a.workspaceRoot, jobWS) && jobWS != a.workspaceRoot {
		_ = os.RemoveAll(jobWS)
	}
	key := id + "\x00" + strconv.FormatInt(d.Fence, 10)
	if !a.settled[key] && res.State == Released {
		a.settled[key] = true
		return res, true, nil
	}
	return res, false, nil
}

func (a *Authority) Start(ctx context.Context, id string, fence int64) (Decision, error) {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return Decision{}, errors.New("authority shutting down")
	}
	_, jobActive := a.jobs[id]
	if a.inFlight[id] != nil || a.workers[id] != nil || jobActive {
		a.mu.Unlock()
		return Decision{}, fmt.Errorf("job %q is already starting or running", id)
	}
	// Count a.jobs (not a.workers) so a unit whose Stop/Finish failed continues
	// to occupy its concurrency slot until Reconcile/Release confirms exit.
	activeCount := len(a.inFlight) + len(a.jobs)
	if activeCount >= a.maxConcurrent {
		a.mu.Unlock()
		return Decision{}, fmt.Errorf("compute slots exhausted (%d/%d active)", activeCount, a.maxConcurrent)
	}
	ready := make(chan struct{})
	a.inFlight[id] = ready
	a.wg.Add(1)
	a.mu.Unlock()

	launched := false
	jobWSCreated := ""
	defer func() {
		if !launched {
			if jobWSCreated != "" {
				_ = os.RemoveAll(jobWSCreated)
			}
			a.mu.Lock()
			delete(a.inFlight, id)
			close(ready)
			a.mu.Unlock()
			a.wg.Done()
		}
	}()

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
	prof, err := a.ResolveProfile(d.Request.Job.Profile, d.Request.Job.ProfileDigest)
	if err != nil {
		return Decision{}, err
	}
	if err := prof.Permits(d.Request.Job); err != nil {
		return Decision{}, err
	}

	jobWS := prof.Spec.Workspace
	launchSpec := prof.Spec
	if a.workspaceRoot != "" {
		launchSpec, err = jobSpec(prof.Spec, d.Request.Job)
		if err != nil {
			return Decision{}, err
		}
		ws, err := a.jobWorkspacePath(d.Unit)
		if err != nil {
			return Decision{}, err
		}
		if err := seedJobWorkspace(launchSpec, ws); err != nil {
			return Decision{}, err
		}
		jobWS = ws
		jobWSCreated = ws
	}

	jobRunner := a.runner
	if a.runnerFactory != nil {
		spec, err := launchSpec.RebaseWorkspace(jobWS)
		if err != nil {
			return Decision{}, err
		}
		jobRunner, err = a.runnerFactory(spec)
		if err != nil {
			return Decision{}, err
		}
	}

	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return Decision{}, errors.New("authority shutting down")
	}
	a.mu.Unlock()

	d, err = a.store.Begin(ctx, id, fence)
	if err != nil {
		return Decision{}, err
	}

	a.mu.Lock()
	delete(a.inFlight, id)
	run, cancel := context.WithTimeout(context.Background(), d.Expires.Sub(a.now()))
	if a.closed {
		cancel()
	}
	job := activeJob{
		cancel:    cancel,
		runner:    jobRunner,
		workspace: jobWS,
		unit:      d.Unit,
		profile:   prof,
	}
	a.workers[id] = cancel
	a.jobs[id] = job
	launched = true
	close(ready)
	a.mu.Unlock()

	go func() {
		defer a.wg.Done()
		defer cancel()
		reason := a.execute(run, d, job)
		finish, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		// A failed stop or commit leaves a durable running hold. Reconcile retries
		// the stop and records a failure instead of inferring successful work.
		if reason == "" && run.Err() != nil {
			reason = "worker canceled"
		}
		a.mu.Lock()
		delete(a.workers, id)
		res, notify, _ := a.settleLocked(finish, d, reason)
		onSettle := a.onSettle
		a.mu.Unlock()
		if notify && onSettle != nil {
			onSettle(finish, res)
		}
	}()
	return d, nil
}

func (a *Authority) execute(ctx context.Context, d Decision, job activeJob) string {
	// Re-read the persisted fence immediately before dispatch. Release cannot
	// reclaim this hold while the worker is registered in the live set.
	current, err := a.store.Status(ctx, d.Request.Job.Request.RequestID)
	if err != nil || VerifyDecision(current, a.public) != nil || current.State != Running || current.Fence != d.Fence || current.Unit != d.Unit || !a.now().Before(d.Expires) || ctx.Err() != nil {
		return "launch fence rejected"
	}
	runCtx := ctx
	if job.profile.Spec.Workspace != "" && job.workspace != job.profile.Spec.Workspace {
		runCtx = contextWithTemplateWorkspace(ctx, job.profile.Spec)
	}
	if _, err := job.runner.Run(runCtx, current); err != nil || ctx.Err() != nil {
		return "worker failed or canceled"
	}
	return ""
}

func (a *Authority) Release(ctx context.Context, id string) (Decision, error) {
	for {
		a.mu.Lock()
		if ch := a.inFlight[id]; ch != nil {
			a.mu.Unlock()
			select {
			case <-ch:
				continue
			case <-ctx.Done():
				return Decision{}, ctx.Err()
			}
		}
		break
	}
	d, err := a.store.Status(ctx, id)
	if err != nil {
		a.mu.Unlock()
		return Decision{}, err
	}
	if cancel := a.workers[id]; cancel != nil {
		cancel()
		a.mu.Unlock()
		// Status remains running until the actual process tree is gone.
		return d, nil
	}
	if d.State == Released || d.State == Denied {
		a.mu.Unlock()
		return d, nil
	}
	res, notify, err := a.settleLocked(ctx, d, "released by requester")
	onSettle := a.onSettle
	a.mu.Unlock()
	if err != nil {
		return Decision{}, err
	}
	if notify && onSettle != nil {
		onSettle(ctx, res)
	}
	return res, nil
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
