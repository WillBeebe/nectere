package comlinkbridge

import (
	"context"
	"sync"
	"time"
)

const maxTaskProgressWorkers = 8

type pendingTaskProgress struct {
	meta InboundMessageContext
	prog RemoteTaskProgress
	hook func(context.Context, InboundMessageContext, RemoteTaskProgress)
}

type taskProgressQueue struct {
	mu      sync.Mutex
	closed  bool
	workers int
	latest  map[streamKey]pendingTaskProgress
	queued  map[streamKey]bool
	order   []streamKey
	cancel  context.CancelFunc
	baseCtx context.Context
}

// enqueueTaskProgress records the latest progress snapshot for (swarmID, memberName)
// and drains pending entries on a bounded worker pool isolated from inboundControlSem.
// Older unread updates for the same member are superseded in place so bursts never
// starve control RPCs or spawn unbounded goroutines.
func (f *PeerSessions) enqueueTaskProgress(
	parent context.Context,
	meta InboundMessageContext,
	prog RemoteTaskProgress,
	hook func(context.Context, InboundMessageContext, RemoteTaskProgress),
) {
	if f == nil || hook == nil {
		return
	}
	sk := streamKey{SwarmID: prog.SwarmID, MemberName: prog.MemberName}
	q := &f.taskProgress
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	if q.baseCtx == nil {
		p := context.Background()
		if parent != nil {
			p = context.WithoutCancel(parent)
		}
		q.baseCtx, q.cancel = context.WithCancel(p)
	}
	if q.latest == nil {
		q.latest = make(map[streamKey]pendingTaskProgress)
		q.queued = make(map[streamKey]bool)
	}
	q.latest[sk] = pendingTaskProgress{meta: meta, prog: prog, hook: hook}
	if !q.queued[sk] {
		q.queued[sk] = true
		q.order = append(q.order, sk)
	}
	spawn := q.workers < maxTaskProgressWorkers && len(q.order) > q.workers
	var baseCtx context.Context
	if spawn {
		q.workers++
		baseCtx = q.baseCtx
	}
	q.mu.Unlock()

	if !spawn {
		return
	}
	f.mu.lockInternal()
	if f.closed {
		f.mu.unlockInternal()
		q.mu.Lock()
		q.workers--
		q.mu.Unlock()
		return
	}
	f.redialWG.Add(1)
	f.mu.unlockInternal()

	go f.runTaskProgressWorker(baseCtx)
}

func (f *PeerSessions) runTaskProgressWorker(baseCtx context.Context) {
	defer f.redialWG.Done()
	q := &f.taskProgress
	for {
		q.mu.Lock()
		if q.closed || len(q.order) == 0 {
			q.workers--
			q.mu.Unlock()
			return
		}
		sk := q.order[0]
		q.order[0] = streamKey{}
		q.order = q.order[1:]
		if len(q.order) == 0 {
			q.order = nil
		}
		delete(q.queued, sk)
		item, ok := q.latest[sk]
		delete(q.latest, sk)
		q.mu.Unlock()
		if !ok || item.hook == nil {
			continue
		}
		runCtx, cancel := context.WithTimeout(baseCtx, defaultMidTaskTaperRPCTimeout+3*time.Second)
		item.hook(runCtx, item.meta, item.prog)
		cancel()
	}
}

func (f *PeerSessions) closeTaskProgress() {
	if f == nil {
		return
	}
	q := &f.taskProgress
	q.mu.Lock()
	q.closed = true
	q.latest = nil
	q.queued = nil
	q.order = nil
	cancel := q.cancel
	q.cancel = nil
	q.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}
