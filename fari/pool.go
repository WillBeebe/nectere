package fari

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

const (
	// MaxPoolWorkers caps the number of worker goroutines in one Pool.
	MaxPoolWorkers = 64
	// MaxPoolQueue caps the number of queued (not yet running) tasks in one Pool.
	MaxPoolQueue = 4096
)

var (
	// ErrPoolClosed reports a submission to a closed or canceled Pool.
	ErrPoolClosed = errors.New("fari: thread pool closed")
	// ErrPoolFull reports a submission rejected because the bounded queue is full.
	ErrPoolFull = errors.New("fari: thread pool queue full")
	// ErrTaskPanicked replaces panic values from a pool task without leaking payloads.
	ErrTaskPanicked = errors.New("fari: pool task panicked")
)

type poolTask struct {
	ctx    context.Context
	cancel context.CancelFunc
	fn     func(context.Context) error
	taken  atomic.Bool
	ready  chan struct{}
	err    error
}

type poolLane struct {
	key      string
	limit    int
	active   int
	enqueued bool
	queue    []*poolTask
}

// Future represents one submitted task. Its single-consumption right is shared
// across value copies. Canceling or timing out Await cancels the task's context
// and skips it if it has not started running.
type Future struct {
	task *poolTask
}

// Await waits once for the task to complete or for ctx to end.
func (f *Future) Await(ctx context.Context) error {
	if f == nil || f.task == nil || !f.task.taken.CompareAndSwap(false, true) {
		return errors.New("fari: missing or consumed pool future")
	}
	t := f.task
	defer t.cancel()
	if ctx == nil {
		return errors.New("fari: missing await context")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.ready:
		return t.err
	case <-t.ctx.Done():
		select {
		case <-t.ready:
			return t.err
		default:
			return t.ctx.Err()
		}
	}
}

func (t *poolTask) run() {
	defer func() {
		if recover() != nil {
			t.err = ErrTaskPanicked
		}
		close(t.ready)
		t.cancel()
	}()
	if t.err = t.ctx.Err(); t.err != nil {
		return
	}
	t.err = t.fn(t.ctx)
}

// Pool is a bounded fixed-size worker pool. Unkeyed tasks submitted via Submit
// run concurrently up to the worker count. Tasks submitted via SubmitKey with
// the same nonempty key run strictly FIFO, one at a time, preserving per-stream
// turn ordering while distinct streams execute in parallel across workers.
//
// Pool uses only the standard library and is available in both standard and
// google3 builds. It is safe for concurrent use.
type Pool struct {
	ctx       context.Context
	cancel    context.CancelFunc
	stopAfter func() bool
	stopOnce  sync.Once
	workers   int
	maxQueue  int

	mu     sync.Mutex
	cond   *sync.Cond
	closed bool
	queued int
	shared *poolLane
	lanes  map[string]*poolLane
	ready  []*poolLane
	wg     sync.WaitGroup
}

// NewPool starts a Pool with workers goroutines (1..MaxPoolWorkers) and a
// bounded waiting queue of queueSize tasks (1..MaxPoolQueue). Canceling ctx or
// calling Close stops admission, cancels running tasks and drains queued futures.
func NewPool(ctx context.Context, workers, queueSize int) (*Pool, error) {
	if ctx == nil {
		return nil, errors.New("fari: missing pool context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if workers < 1 || workers > MaxPoolWorkers {
		return nil, fmt.Errorf("fari: expected 1 to %d pool workers", MaxPoolWorkers)
	}
	if queueSize < 1 || queueSize > MaxPoolQueue {
		return nil, fmt.Errorf("fari: expected pool queue size from 1 to %d", MaxPoolQueue)
	}
	run, cancel := context.WithCancel(ctx)
	p := &Pool{
		ctx:      run,
		cancel:   cancel,
		workers:  workers,
		maxQueue: queueSize,
		shared:   &poolLane{limit: workers},
		lanes:    make(map[string]*poolLane),
	}
	p.cond = sync.NewCond(&p.mu)
	p.stopAfter = context.AfterFunc(run, p.stop)
	for range workers {
		p.wg.Go(p.serve)
	}
	return p, nil
}

// Workers returns the fixed worker count configured for this Pool.
func (p *Pool) Workers() int {
	return p.workers
}

// Submit enqueues an independent task that may run concurrently with other
// submitted tasks. It never blocks waiting for queue space.
func (p *Pool) Submit(fn func(context.Context) error) (*Future, error) {
	return p.SubmitKey("", fn)
}

// SubmitKey enqueues fn in the FIFO lane named by key, guaranteeing at most one
// active execution per nonempty key. An empty key uses the shared concurrent
// lane. It never blocks waiting for queue space.
func (p *Pool) SubmitKey(key string, fn func(context.Context) error) (*Future, error) {
	if fn == nil {
		return nil, errors.New("fari: nil pool task")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.ctx.Err() != nil {
		return nil, ErrPoolClosed
	}
	if p.queued >= p.maxQueue {
		return nil, ErrPoolFull
	}
	lane := p.shared
	if key != "" {
		lane = p.lanes[key]
		if lane == nil {
			lane = &poolLane{key: key, limit: 1}
			p.lanes[key] = lane
		}
	}
	tctx, cancel := context.WithCancel(p.ctx)
	t := &poolTask{ctx: tctx, cancel: cancel, fn: fn, ready: make(chan struct{})}
	lane.queue = append(lane.queue, t)
	p.queued++
	p.scheduleLocked(lane)
	return &Future{task: t}, nil
}

func (p *Pool) scheduleLocked(lane *poolLane) {
	if p.closed || lane.enqueued || len(lane.queue) == 0 || lane.active >= lane.limit {
		return
	}
	lane.enqueued = true
	p.ready = append(p.ready, lane)
	p.cond.Signal()
}

func (p *Pool) serve() {
	for {
		p.mu.Lock()
		for len(p.ready) == 0 && !p.closed {
			p.cond.Wait()
		}
		if len(p.ready) == 0 && p.closed {
			p.mu.Unlock()
			return
		}
		lane := p.ready[0]
		p.ready[0] = nil
		p.ready = p.ready[1:]
		if len(p.ready) == 0 {
			p.ready = p.ready[:0]
		}
		lane.enqueued = false
		if len(lane.queue) == 0 || lane.active >= lane.limit {
			p.mu.Unlock()
			continue
		}
		t := lane.queue[0]
		lane.queue[0] = nil
		lane.queue = lane.queue[1:]
		if len(lane.queue) == 0 {
			lane.queue = lane.queue[:0]
		}
		p.queued--
		lane.active++
		p.scheduleLocked(lane)
		p.mu.Unlock()

		t.run()

		p.mu.Lock()
		lane.active--
		if lane.key != "" && lane.active == 0 && len(lane.queue) == 0 && !lane.enqueued {
			delete(p.lanes, lane.key)
		} else {
			p.scheduleLocked(lane)
		}
		p.mu.Unlock()
	}
}

func (p *Pool) stop() {
	p.stopOnce.Do(func() {
		p.mu.Lock()
		p.cancel()
		p.closed = true
		var drained []*poolTask
		drained = append(drained, p.shared.queue...)
		p.shared.queue = nil
		p.shared.enqueued = false
		for _, lane := range p.lanes {
			drained = append(drained, lane.queue...)
			lane.queue = nil
			lane.enqueued = false
		}
		p.lanes = nil
		p.ready = nil
		p.queued = 0
		p.cond.Broadcast()
		err := p.ctx.Err()
		p.mu.Unlock()
		for _, t := range drained {
			t.err = err
			close(t.ready)
			t.cancel()
		}
	})
}

// Close cancels running tasks, drains all queued futures and waits for every
// worker goroutine to exit. It is idempotent.
func (p *Pool) Close() {
	p.stop()
	p.stopAfter()
	p.wg.Wait()
}
