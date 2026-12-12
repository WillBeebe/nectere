package supervisor

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct {
	mu  sync.Mutex
	cur time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{cur: start}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cur
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.cur = c.cur.Add(d)
	c.mu.Unlock()
}

type mockChildInstance struct {
	id      string
	onStop  func(ctx context.Context) error
	stopCh  chan struct{}
	exitCh  chan error
	doneCh  chan struct{}
	once    sync.Once
	exitErr error
}

func newMockChild(id string, onStop func(context.Context) error) *mockChildInstance {
	return &mockChildInstance{
		id:     id,
		onStop: onStop,
		stopCh: make(chan struct{}),
		exitCh: make(chan error, 1),
		doneCh: make(chan struct{}),
	}
}

func (m *mockChildInstance) crash(err error) {
	m.once.Do(func() {
		m.exitErr = err
		close(m.doneCh)
	})
}

func (m *mockChildInstance) Wait() error {
	<-m.doneCh
	return m.exitErr
}

func (m *mockChildInstance) Stop(ctx context.Context) error {
	defer m.crash(nil)
	if m.onStop != nil {
		return m.onStop(ctx)
	}
	return nil
}

func waitCondition(t *testing.T, timeout time.Duration, desc string, pred func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if pred() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", desc)
}

func TestTree_OneForOne_RestartPolicies(t *testing.T) {
	var permStarts, transStarts, tempStarts atomic.Int32
	var mu sync.Mutex
	instances := make(map[string]*mockChildInstance)

	mkSpec := func(id string, policy RestartPolicy, counter *atomic.Int32) ChildSpec {
		return ChildSpec{
			ID:      id,
			Restart: policy,
			Start: func(ctx context.Context) (ChildInstance, error) {
				counter.Add(1)
				inst := newMockChild(id, nil)
				mu.Lock()
				instances[id] = inst
				mu.Unlock()
				return inst, nil
			},
		}
	}

	tree, err := NewTree(TreeConfig{
		Strategy:    StrategyOneForOne,
		MaxRestarts: 10,
		MaxWindow:   time.Minute,
	},
		mkSpec("perm", RestartPermanent, &permStarts),
		mkSpec("trans", RestartTransient, &transStarts),
		mkSpec("temp", RestartTemporary, &tempStarts),
	)
	if err != nil {
		t.Fatalf("NewTree: %v", err)
	}
	if err := tree.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		_ = tree.Stop(context.Background())
	}()

	get := func(id string) *mockChildInstance {
		mu.Lock()
		defer mu.Unlock()
		return instances[id]
	}

	// 1. Permanent child restarts even on nil exit; sibling instances stay untouched.
	perm1 := get("perm")
	trans1 := get("trans")
	temp1 := get("temp")
	perm1.crash(nil)
	waitCondition(t, 2*time.Second, "perm restarted after nil exit", func() bool {
		return permStarts.Load() == 2 && get("perm") != perm1
	})
	if transStarts.Load() != 1 || tempStarts.Load() != 1 || get("trans") != trans1 || get("temp") != temp1 {
		t.Fatalf("one_for_one disturbed sibling children")
	}

	// 2. Transient child restarts on abnormal error, but NOT on nil exit.
	trans1.crash(errors.New("boom"))
	waitCondition(t, 2*time.Second, "trans restarted after error", func() bool {
		return transStarts.Load() == 2 && get("trans") != trans1
	})
	trans2 := get("trans")
	trans2.crash(nil)
	waitCondition(t, 2*time.Second, "trans stopped cleanly", func() bool {
		snap := tree.Snapshot()
		return snap.Children[1].Status == ChildStopped
	})
	if transStarts.Load() != 2 {
		t.Fatalf("expected transient child not to restart on nil exit, got starts=%d", transStarts.Load())
	}

	// 3. Temporary child never restarts even on error.
	temp1.crash(errors.New("fatal"))
	waitCondition(t, 2*time.Second, "temp marked failed", func() bool {
		snap := tree.Snapshot()
		return snap.Children[2].Status == ChildFailed
	})
	if tempStarts.Load() != 1 {
		t.Fatalf("expected temporary child not to restart, got starts=%d", tempStarts.Load())
	}
}

func TestTree_RestForOne_And_OrderedReverseShutdown(t *testing.T) {
	var orderMu sync.Mutex
	var events []string
	record := func(s string) {
		orderMu.Lock()
		events = append(events, s)
		orderMu.Unlock()
	}

	var instMu sync.Mutex
	insts := make(map[string]*mockChildInstance)

	mkSpec := func(id string) ChildSpec {
		return ChildSpec{
			ID:      id,
			Restart: RestartPermanent,
			Start: func(ctx context.Context) (ChildInstance, error) {
				record("start:" + id)
				ci := newMockChild(id, func(context.Context) error {
					record("stop:" + id)
					return nil
				})
				instMu.Lock()
				insts[id] = ci
				instMu.Unlock()
				return ci, nil
			},
		}
	}

	tree, err := NewTree(TreeConfig{
		Strategy:    StrategyRestForOne,
		MaxRestarts: 5,
		MaxWindow:   time.Minute,
	}, mkSpec("a"), mkSpec("b"), mkSpec("c"))
	if err != nil {
		t.Fatalf("NewTree: %v", err)
	}
	if err := tree.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	waitCondition(t, 2*time.Second, "initial starts", func() bool {
		orderMu.Lock()
		defer orderMu.Unlock()
		return len(events) == 3
	})

	// Crash "a" -> must stop c, then b (reverse), then start a, b, c (forward).
	orderMu.Lock()
	events = nil
	orderMu.Unlock()

	instMu.Lock()
	aInst := insts["a"]
	instMu.Unlock()
	aInst.crash(errors.New("crash-a"))

	wantCascade := []string{"stop:c", "stop:b", "start:a", "start:b", "start:c"}
	waitCondition(t, 2*time.Second, "rest_for_one cascade", func() bool {
		orderMu.Lock()
		defer orderMu.Unlock()
		return len(events) >= len(wantCascade)
	})
	orderMu.Lock()
	gotCascade := slices.Clone(events)
	events = nil
	orderMu.Unlock()
	if !slices.Equal(gotCascade, wantCascade) {
		t.Fatalf("rest_for_one order = %v, want %v", gotCascade, wantCascade)
	}

	// Stop tree -> must stop c, b, a in strict reverse order.
	if err := tree.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	orderMu.Lock()
	gotStop := slices.Clone(events)
	orderMu.Unlock()
	wantStop := []string{"stop:c", "stop:b", "stop:a"}
	if !slices.Equal(gotStop, wantStop) {
		t.Fatalf("reverse shutdown order = %v, want %v", gotStop, wantStop)
	}
}

func TestTree_IntensityWindowEscalationAndExpiry(t *testing.T) {
	t.Run("escalate_when_exceeding_maxR_in_maxT", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1000, 0))
		var starts atomic.Int32
		var stopOrder []string
		var stopMu sync.Mutex

		tree, err := NewTree(TreeConfig{
			Strategy:    StrategyOneForOne,
			MaxRestarts: 2,
			MaxWindow:   5 * time.Second,
			Now:         clk.Now,
		},
			ChildSpec{
				ID:      "steady",
				Restart: RestartPermanent,
				Start: func(ctx context.Context) (ChildInstance, error) {
					return newMockChild("steady", func(context.Context) error {
						stopMu.Lock()
						stopOrder = append(stopOrder, "steady")
						stopMu.Unlock()
						return nil
					}), nil
				},
			},
			ChildSpec{
				ID:      "flaky",
				Restart: RestartPermanent,
				Run: func(ctx context.Context) error {
					n := starts.Add(1)
					if n <= 3 {
						clk.Advance(time.Second)
						return fmt.Errorf("fail #%d", n)
					}
					<-ctx.Done()
					return nil
				},
			},
		)
		if err != nil {
			t.Fatalf("NewTree: %v", err)
		}
		if err := tree.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}

		waitErr := tree.Wait()
		if !errors.Is(waitErr, ErrIntensityExceeded) {
			t.Fatalf("expected ErrIntensityExceeded, got %v", waitErr)
		}
		if starts.Load() != 3 {
			t.Fatalf("expected 1 initial + 2 restarts = 3 starts before escalating, got %d", starts.Load())
		}
		stopMu.Lock()
		stopped := slices.Clone(stopOrder)
		stopMu.Unlock()
		if !slices.Equal(stopped, []string{"steady"}) {
			t.Fatalf("expected steady sibling stopped on escalation, got %v", stopped)
		}
	})

	t.Run("window_expiry_resets_intensity", func(t *testing.T) {
		clk := newFakeClock(time.Unix(2000, 0))
		var starts atomic.Int32

		tree, err := NewTree(TreeConfig{
			Strategy:    StrategyOneForOne,
			MaxRestarts: 2,
			MaxWindow:   5 * time.Second,
			Now:         clk.Now,
		}, ChildSpec{
			ID:      "worker",
			Restart: RestartPermanent,
			Run: func(ctx context.Context) error {
				n := starts.Add(1)
				switch n {
				case 1:
					clk.Advance(1 * time.Second)
					return errors.New("crash 1")
				case 2:
					// Jump past MaxWindow so crash 1 expires before crash 3!
					clk.Advance(10 * time.Second)
					return errors.New("crash 2")
				case 3:
					clk.Advance(1 * time.Second)
					return errors.New("crash 3")
				default:
					<-ctx.Done()
					return nil
				}
			},
		})
		if err != nil {
			t.Fatalf("NewTree: %v", err)
		}
		if err := tree.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		waitCondition(t, 2*time.Second, "worker reached 4th start after window expiry", func() bool {
			return starts.Load() >= 4
		})
		if err := tree.Stop(context.Background()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
	})

	t.Run("zero_restarts_escalates_immediately", func(t *testing.T) {
		tree, err := NewTree(TreeConfig{
			ZeroRestarts: true,
			MaxWindow:    time.Second,
		}, ChildSpec{
			ID:      "once",
			Restart: RestartPermanent,
			Run: func(ctx context.Context) error {
				return errors.New("instant crash")
			},
		})
		if err != nil {
			t.Fatalf("NewTree: %v", err)
		}
		if err := tree.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		if err := tree.Wait(); !errors.Is(err, ErrIntensityExceeded) {
			t.Fatalf("expected ErrIntensityExceeded, got %v", err)
		}
	})
}

func TestTree_PanicRecovery_StartupRollback_And_TwoTier(t *testing.T) {
	t.Run("panic_recovery_in_run_and_stop", func(t *testing.T) {
		var runs atomic.Int32
		var panickedEvents atomic.Int32

		tree, err := NewTree(TreeConfig{
			MaxRestarts: 3,
			MaxWindow:   time.Minute,
			OnEvent: func(ev TreeEvent) {
				if ev.Action == "panic" {
					panickedEvents.Add(1)
				}
			},
		},
			ChildSpec{
				ID:      "panic-run",
				Restart: RestartTransient,
				Run: func(ctx context.Context) error {
					if runs.Add(1) == 1 {
						panic("kaboom in run")
					}
					<-ctx.Done()
					return nil
				},
			},
			ChildSpec{
				ID:      "panic-stop",
				Restart: RestartPermanent,
				Start: func(ctx context.Context) (ChildInstance, error) {
					return newMockChild("panic-stop", func(context.Context) error {
						panic("kaboom in stop")
					}), nil
				},
			},
		)
		if err != nil {
			t.Fatalf("NewTree: %v", err)
		}
		if err := tree.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		waitCondition(t, 2*time.Second, "panic-run recovered and restarted", func() bool {
			return runs.Load() == 2 && panickedEvents.Load() == 1
		})
		stopErr := tree.Stop(context.Background())
		if !errors.Is(stopErr, ErrChildPanic) {
			t.Fatalf("expected ErrChildPanic surfaced from Stop, got %v", stopErr)
		}
	})

	t.Run("startup_failure_rolls_back_reverse", func(t *testing.T) {
		var stopped []string
		var mu sync.Mutex
		mkOK := func(id string) ChildSpec {
			return ChildSpec{
				ID: id,
				Start: func(ctx context.Context) (ChildInstance, error) {
					return newMockChild(id, func(context.Context) error {
						mu.Lock()
						stopped = append(stopped, id)
						mu.Unlock()
						return nil
					}), nil
				},
			}
		}
		tree, err := NewTree(TreeConfig{},
			mkOK("first"),
			mkOK("second"),
			ChildSpec{
				ID: "third-bad",
				Start: func(ctx context.Context) (ChildInstance, error) {
					return nil, errors.New("start failed")
				},
			},
		)
		if err != nil {
			t.Fatalf("NewTree: %v", err)
		}
		if err := tree.Start(context.Background()); err == nil {
			t.Fatal("expected Start error")
		}
		mu.Lock()
		got := slices.Clone(stopped)
		mu.Unlock()
		if !slices.Equal(got, []string{"second", "first"}) {
			t.Fatalf("startup rollback order = %v, want [second first]", got)
		}
	})

	t.Run("two_tier_subtree_escalation_and_restart", func(t *testing.T) {
		var subBoots atomic.Int32
		var leafBoots atomic.Int32

		subSpec := NewTreeChildSpec(
			"sub-tree",
			RestartPermanent,
			2*time.Second,
			TreeConfig{Name: "sub", MaxRestarts: 1, MaxWindow: time.Minute},
			ChildSpec{
				ID:      "leaf",
				Restart: RestartPermanent,
				Run: func(ctx context.Context) error {
					boot := subBoots.Load()
					n := leafBoots.Add(1)
					if boot <= 1 && n <= 3 {
						return errors.New("leaf crash")
					}
					<-ctx.Done()
					return nil
				},
			},
		)
		wrappedSub := ChildSpec{
			ID:      subSpec.ID,
			Type:    subSpec.Type,
			Restart: subSpec.Restart,
			Start: func(ctx context.Context) (ChildInstance, error) {
				subBoots.Add(1)
				return subSpec.Start(ctx)
			},
		}

		root, err := NewTree(TreeConfig{
			Name:        "root",
			MaxRestarts: 2,
			MaxWindow:   time.Minute,
		}, wrappedSub)
		if err != nil {
			t.Fatalf("NewTree: %v", err)
		}
		if err := root.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() {
			_ = root.Stop(context.Background())
		}()

		waitCondition(t, 3*time.Second, "parent restarted escalated subtree", func() bool {
			return subBoots.Load() >= 2 && root.Snapshot().TotalRestarts >= 1
		})
	})
}

func TestTree_DynamicOps_And_ConcurrentRace(t *testing.T) {
	tree, err := NewTree(TreeConfig{
		Strategy:    StrategyOneForOne,
		MaxRestarts: 20,
		MaxWindow:   time.Minute,
	}, ChildSpec{
		ID:      "base",
		Restart: RestartPermanent,
		Run: func(ctx context.Context) error {
			<-ctx.Done()
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewTree: %v", err)
	}
	if err := tree.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	var dynStarts atomic.Int32
	if err := tree.AddChild(context.Background(), ChildSpec{
		ID:      "dyn",
		Restart: RestartPermanent,
		Run: func(ctx context.Context) error {
			dynStarts.Add(1)
			<-ctx.Done()
			return nil
		},
	}); err != nil {
		t.Fatalf("AddChild: %v", err)
	}
	waitCondition(t, time.Second, "dyn started", func() bool { return dynStarts.Load() == 1 })

	if err := tree.RestartChild(context.Background(), "dyn"); err != nil {
		t.Fatalf("RestartChild: %v", err)
	}
	waitCondition(t, time.Second, "dyn restarted", func() bool { return dynStarts.Load() == 2 })

	if err := tree.TerminateChild(context.Background(), "dyn"); err != nil {
		t.Fatalf("TerminateChild: %v", err)
	}
	if snap := tree.Snapshot(); len(snap.Children) != 2 || snap.Children[1].Status != ChildStopped {
		t.Fatalf("unexpected snapshot after TerminateChild: %+v", snap)
	}

	// Concurrent Snapshot + Stop calls under -race.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = tree.Snapshot()
		}()
	}
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = tree.Stop(context.Background())
		}()
	}
	wg.Wait()
}

func TestTree_Run_PreservesFleetDrainShutdownGrace(t *testing.T) {
	newTreeAndStartedCh := func(t *testing.T, expectedStartChildID string, spec ChildSpec) (*Tree, <-chan struct{}) {
		t.Helper()
		startedCh := make(chan struct{})
		var startedOnce sync.Once
		tr, err := NewTree(TreeConfig{
			Strategy: StrategyOneForOne,
			OnEvent: func(ev TreeEvent) {
				if ev.ChildID == expectedStartChildID && ev.Action == "start" {
					startedOnce.Do(func() { close(startedCh) })
				}
			},
		}, spec)
		if err != nil {
			t.Fatalf("NewTree: %v", err)
		}
		return tr, startedCh
	}

	runAndCancelAfterStart := func(t *testing.T, tr *Tree, startedCh <-chan struct{}) {
		t.Helper()
		runCtx, cancelRun := context.WithCancel(context.Background())
		defer cancelRun()
		runErrCh := make(chan error, 1)
		go func() {
			runErrCh <- tr.Run(runCtx)
		}()

		select {
		case <-startedCh:
			cancelRun()
			if err := <-runErrCh; err != nil {
				t.Fatalf("Tree.Run returned error: %v", err)
			}
		case err := <-runErrCh:
			t.Fatalf("Tree.Run exited before start event: %v", err)
		}
	}

	t.Run("run_cancel_preserves_186s_proc_child_drain_grace", func(t *testing.T) {
		proc, err := NewProcChild(ProcConfig{
			ID:            "sidecar",
			Command:       "/bin/true",
			DrainTimeout:  DefaultFleetDrainTimeout, // 180s
			ShutdownGrace: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewProcChild: %v", err)
		}
		baseSpec := proc.ChildSpec()
		if baseSpec.ShutdownGrace != 186*time.Second {
			t.Fatalf("ProcChild.ChildSpec().ShutdownGrace = %v, want 186s", baseSpec.ShutdownGrace)
		}

		var gotRemaining atomic.Int64
		spec := ChildSpec{
			ID:            baseSpec.ID,
			Type:          baseSpec.Type,
			Restart:       baseSpec.Restart,
			ShutdownGrace: baseSpec.ShutdownGrace,
			Start: func(ctx context.Context) (ChildInstance, error) {
				return newMockChild(baseSpec.ID, func(stopCtx context.Context) error {
					dl, ok := stopCtx.Deadline()
					if !ok {
						return errors.New("expected deadline on child stopCtx")
					}
					gotRemaining.Store(int64(time.Until(dl)))
					return nil
				}), nil
			},
		}

		tree, startedCh := newTreeAndStartedCh(t, baseSpec.ID, spec)
		runAndCancelAfterStart(t, tree, startedCh)

		rem := time.Duration(gotRemaining.Load())
		if rem < 180*time.Second {
			t.Fatalf("Tree.Run truncated child ShutdownGrace to %v, want >= 180s", rem)
		}
	})

	t.Run("two_tier_subtree_preserves_large_child_shutdown_grace", func(t *testing.T) {
		var gotRemaining atomic.Int64
		innerSpec := ChildSpec{
			ID:            "inner-sidecar",
			Type:          ChildTypeWorker,
			Restart:       RestartPermanent,
			ShutdownGrace: 186 * time.Second,
			Start: func(ctx context.Context) (ChildInstance, error) {
				return newMockChild("inner-sidecar", func(stopCtx context.Context) error {
					dl, ok := stopCtx.Deadline()
					if !ok {
						return errors.New("expected deadline on inner child stopCtx")
					}
					gotRemaining.Store(int64(time.Until(dl)))
					return nil
				}), nil
			},
		}

		subSpec := NewTreeChildSpec("sub", RestartPermanent, 0, TreeConfig{Strategy: StrategyOneForOne}, innerSpec)
		if subSpec.ShutdownGrace < 186*time.Second {
			t.Fatalf("NewTreeChildSpec ShutdownGrace = %v, want >= 186s", subSpec.ShutdownGrace)
		}

		root, startedCh := newTreeAndStartedCh(t, "sub", subSpec)
		runAndCancelAfterStart(t, root, startedCh)

		rem := time.Duration(gotRemaining.Load())
		if rem < 180*time.Second {
			t.Fatalf("two-tier Tree.Run truncated inner child ShutdownGrace to %v, want >= 180s", rem)
		}
	})
}
