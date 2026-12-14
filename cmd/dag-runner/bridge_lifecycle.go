package main

import (
	"context"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/internal/swarm"
)

type comlinkLifecycle struct {
	ctx         context.Context
	cancel      context.CancelFunc
	mu          sync.Mutex
	bridge      *comlinkbridge.Bridge
	started     bool
	closed      bool
	bootOnce    sync.Once
	bootDone    chan struct{}
	computeDone chan struct{}
	retryDelay  time.Duration
	maxRetries  int
}

const (
	defaultComlinkHandsetRetryDelay = 2 * time.Second
	defaultComlinkHandsetMaxRetries = 15
)

func isLiveHandsetConflict(err error) bool {
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "already has a live handset")
}

func newComlinkLifecycle() *comlinkLifecycle {
	ctx, cancel := context.WithCancel(context.Background())
	return &comlinkLifecycle{
		ctx:      ctx,
		cancel:   cancel,
		bootDone: make(chan struct{}),
	}
}

func (l *comlinkLifecycle) finishBoot() {
	l.bootOnce.Do(func() {
		close(l.bootDone)
	})
}

func (l *comlinkLifecycle) markClosedBeforeStart() {
	if l == nil {
		return
	}
	l.mu.Lock()
	l.closed = true
	started := l.started
	l.mu.Unlock()
	if !started {
		l.finishBoot()
	}
}

func (l *comlinkLifecycle) startAsync(
	enabled bool,
	cfg comlinkbridge.Config,
	swarmMgr *swarm.Manager,
	starter func(context.Context, comlinkbridge.Config, *swarm.Manager) (*comlinkbridge.Bridge, error),
	onStarted ...func(*comlinkbridge.Bridge),
) {
	if !enabled || starter == nil {
		l.finishBoot()
		return
	}
	l.mu.Lock()
	if l.closed || l.ctx.Err() != nil {
		l.mu.Unlock()
		l.finishBoot()
		return
	}
	l.started = true
	l.mu.Unlock()

	go func() {
		defer l.finishBoot()
		retryDelay := l.retryDelay
		if retryDelay <= 0 {
			retryDelay = defaultComlinkHandsetRetryDelay
		}
		maxRetries := l.maxRetries
		if maxRetries <= 0 {
			maxRetries = defaultComlinkHandsetMaxRetries
		}
		var (
			cb    *comlinkbridge.Bridge
			cbErr error
		)
		for attempt := 0; ; attempt++ {
			cb, cbErr = starter(l.ctx, cfg, swarmMgr)
			if cbErr == nil || l.ctx.Err() != nil || !isLiveHandsetConflict(cbErr) || attempt >= maxRetries {
				break
			}
			if attempt == 0 {
				log.Printf("[dag-runner] comlink handset still held by exiting process (%v); retrying up to %d times every %s", cbErr, maxRetries, retryDelay)
			}
			timer := time.NewTimer(retryDelay)
			select {
			case <-l.ctx.Done():
				timer.Stop()
				cbErr = l.ctx.Err()
			case <-timer.C:
			}
			if l.ctx.Err() != nil {
				break
			}
		}
		if cbErr != nil {
			if l.ctx.Err() == nil {
				log.Printf("[dag-runner] warning: comlink bridge unavailable (%v); continuing without Comlink federation/escalation", cbErr)
			}
			return
		}
		l.mu.Lock()
		if l.closed || l.ctx.Err() != nil {
			l.mu.Unlock()
			if cb != nil {
				cb.Close()
			}
			return
		}
		l.bridge = cb
		l.mu.Unlock()
		if cb != nil {
			for _, hook := range onStarted {
				if hook != nil {
					hook(cb)
				}
			}
			gitRefRemote := strings.TrimSpace(os.Getenv(comlinkbridge.EnvComlinkGitRemote))
			log.Printf("[dag-runner] comlink_bridge connected number=%.16s... max_calls=%d owner_escalation=%v git_ref_remote=%q",
				cb.Number, cb.MaxCalls, cfg.OwnerContact != "", gitRefRemote)
		}
	}()
}

func (l *comlinkLifecycle) localCapacity() (comlinkbridge.HostCapacity, bool) {
	if l == nil {
		return comlinkbridge.HostCapacity{}, false
	}
	l.mu.Lock()
	var dh *comlinkbridge.InboundDaemonHandler
	if !l.closed && l.bridge != nil {
		dh = l.bridge.DaemonHandler
	}
	l.mu.Unlock()
	if dh == nil {
		return comlinkbridge.HostCapacity{}, false
	}
	return dh.LocalCapacity(), true
}

func (l *comlinkLifecycle) closeBridge() {
	l.cancel()
	<-l.bootDone
	if l.computeDone != nil {
		<-l.computeDone
	}
	l.mu.Lock()
	l.closed = true
	cb := l.bridge
	l.bridge = nil
	l.mu.Unlock()
	if cb != nil {
		cb.SetSwarmRPCHandler(nil)
		cb.SetOperatorReadHandler(nil)
		cb.SetDecisionsRunner(nil)
		cb.SetFabricaAdmitter(nil)
		cb.Close()
	}
}

func (l *comlinkLifecycle) shutdownWith(swarmFlushAndClose func()) {
	l.cancel()
	shutdownParallel(l.closeBridge, swarmFlushAndClose)
}

func shutdownParallel(fns ...func()) {
	var wg sync.WaitGroup
	for _, fn := range fns {
		if fn == nil {
			continue
		}
		wg.Add(1)
		go func(run func()) {
			defer wg.Done()
			run()
		}(fn)
	}
	wg.Wait()
}
