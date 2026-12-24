package main

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type comlinkLifecycle struct {
	ctx                context.Context
	cancel             context.CancelFunc
	mu                 sync.Mutex
	bridge             *comlinkbridge.Bridge
	started            bool
	closed             bool
	enabled            bool
	state              string
	attempt            int
	lastErr            string
	nextRetryAt        time.Time
	wakeCh             chan struct{}
	bootOnce           sync.Once
	bootDone           chan struct{}
	computeDone        chan struct{}
	retryDelay         time.Duration
	maxRetries         int
	reconnectBaseDelay time.Duration
	reconnectMaxDelay  time.Duration
}

const (
	defaultComlinkHandsetRetryDelay  = 2 * time.Second
	defaultComlinkHandsetMaxRetries  = 15
	defaultComlinkReconnectBaseDelay = 2 * time.Second
	defaultComlinkReconnectMaxDelay  = 60 * time.Second
)

func isLiveHandsetConflict(err error) bool {
	if err == nil {
		return false
	}
	var he *comlinkbridge.HandsetError
	if errors.As(err, &he) {
		return he.IsLiveHandsetConflict()
	}
	return strings.Contains(strings.ToLower(err.Error()), "already has a live handset")
}

func isPermanentComlinkStartError(err error) bool {
	if err == nil {
		return false
	}
	var he *comlinkbridge.HandsetError
	if errors.As(err, &he) {
		return he.IsPermanent()
	}
	if errors.Is(err, exec.ErrNotFound) || errors.Is(err, os.ErrNotExist) || errors.Is(err, os.ErrPermission) {
		return true
	}
	msg := strings.ToLower(err.Error())
	for _, marker := range []string{
		"handset binary missing",
		"no such file or directory",
		"permission denied",
		"absolute handset binary",
		"absolute local pairing config",
		"events channel must be buffered",
		"invalid ",
		"unauthorized",
		"forbidden",
		"revoked",
	} {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}

func isTransientComlinkStartError(err error) bool {
	if err == nil || isPermanentComlinkStartError(err) {
		return false
	}
	var he *comlinkbridge.HandsetError
	if errors.As(err, &he) {
		return he.IsTransient()
	}
	if errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EHOSTUNREACH) ||
		errors.Is(err, syscall.ENETUNREACH) ||
		errors.Is(err, syscall.EPIPE) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	msg := strings.ToLower(strings.TrimSpace(err.Error()))
	for _, marker := range []string{
		"connection refused",
		"connection failed",
		"connection reset",
		"dial tcp",
		"i/o timeout",
		"deadline exceeded",
		"tls handshake timeout",
		"broken pipe",
		"unexpected eof",
		"temporarily unavailable",
		"service unavailable",
		"network is unreachable",
		"no route to host",
		"no such host",
		"bad gateway",
		"gateway timeout",
		"try again",
	} {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return msg == "eof" || strings.HasSuffix(msg, " eof") || strings.HasSuffix(msg, ": eof")
}

func nextComlinkBackoff(current, maxDelay time.Duration) time.Duration {
	if current <= 0 {
		return maxDelay
	}
	next := current * 2
	if next <= 0 || (maxDelay > 0 && next > maxDelay) {
		return maxDelay
	}
	return next
}

func newComlinkLifecycle() *comlinkLifecycle {
	ctx, cancel := context.WithCancel(context.Background())
	return &comlinkLifecycle{
		ctx:      ctx,
		cancel:   cancel,
		wakeCh:   make(chan struct{}, 1),
		bootDone: make(chan struct{}),
	}
}

func (l *comlinkLifecycle) status() swarm.FederationLifecycleStatus {
	if l == nil {
		return swarm.FederationLifecycleStatus{Configured: false, State: "unconfigured"}
	}
	l.mu.Lock()
	enabled := l.enabled
	state := l.state
	attempt := l.attempt
	lastErr := l.lastErr
	nextRetry := l.nextRetryAt
	cb := l.bridge
	l.mu.Unlock()

	if !enabled {
		return swarm.FederationLifecycleStatus{Configured: false, State: "unconfigured"}
	}
	if cb != nil {
		st := cb.ReconnectStatus()
		st.Configured = true
		return st
	}
	var nextRetryStr string
	if !nextRetry.IsZero() {
		nextRetryStr = nextRetry.UTC().Format(time.RFC3339)
	}
	return swarm.FederationLifecycleStatus{
		Configured:  true,
		State:       state,
		Attempt:     attempt,
		LastError:   lastErr,
		NextRetryAt: nextRetryStr,
	}
}

func (l *comlinkLifecycle) triggerReconnect() swarm.FederationLifecycleStatus {
	if l == nil {
		return swarm.FederationLifecycleStatus{Configured: false, State: "unconfigured"}
	}
	l.mu.Lock()
	closed := l.closed
	enabled := l.enabled
	cb := l.bridge
	l.mu.Unlock()

	if !closed && enabled {
		if l.wakeCh != nil {
			select {
			case l.wakeCh <- struct{}{}:
			default:
			}
		}
		if cb != nil {
			cb.WakeReconnect()
		}
	}
	return l.status()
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
	l.enabled = true
	l.state = "connecting"
	l.attempt = 0
	l.lastErr = ""
	l.nextRetryAt = time.Time{}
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
		reconnectBase := l.reconnectBaseDelay
		if reconnectBase <= 0 {
			reconnectBase = defaultComlinkReconnectBaseDelay
		}
		reconnectMax := l.reconnectMaxDelay
		if reconnectMax <= 0 {
			reconnectMax = defaultComlinkReconnectMaxDelay
		}
		if reconnectMax < reconnectBase {
			reconnectMax = reconnectBase
		}
		var (
			cb                *comlinkbridge.Bridge
			cbErr             error
			handsetAttempts   int
			transientAttempts int
			transientDelay    = reconnectBase
		)
		for {
			cb, cbErr = starter(l.ctx, cfg, swarmMgr)
			if cbErr == nil || l.ctx.Err() != nil {
				break
			}
			var wait time.Duration
			switch {
			case isLiveHandsetConflict(cbErr):
				if handsetAttempts >= maxRetries {
					break
				}
				if handsetAttempts == 0 {
					log.Printf("[dag-runner] comlink handset still held by exiting process (%v); retrying up to %d times every %s", cbErr, maxRetries, retryDelay)
				}
				wait = retryDelay
				handsetAttempts++
			case isTransientComlinkStartError(cbErr):
				rawWait := transientDelay
				wait = comlinkbridge.JitterDurationCapped(rawWait, reconnectMax)
				if transientAttempts == 0 || (transientDelay >= reconnectMax && transientAttempts%10 == 0) {
					log.Printf("[dag-runner] comlink bridge endpoint unavailable (%v); retrying in background in %s (max %s)", cbErr, wait, reconnectMax)
				}
				transientDelay = nextComlinkBackoff(transientDelay, reconnectMax)
				transientAttempts++
			}
			if wait <= 0 {
				break
			}
			totalAttempts := handsetAttempts + transientAttempts
			sanitizedErr := comlinkbridge.SanitizeStatusError(cbErr)
			nextRetry := time.Now().UTC().Add(wait)
			l.mu.Lock()
			l.state = "reconnecting"
			l.attempt = totalAttempts
			l.lastErr = sanitizedErr
			l.nextRetryAt = nextRetry
			l.mu.Unlock()

			timer := time.NewTimer(wait)
			select {
			case <-l.ctx.Done():
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				cbErr = l.ctx.Err()
			case <-l.wakeCh:
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				transientDelay = reconnectBase
				l.mu.Lock()
				l.nextRetryAt = time.Time{}
				l.mu.Unlock()
			case <-timer.C:
			}
			if l.ctx.Err() != nil {
				cbErr = l.ctx.Err()
				break
			}
		}
		if cbErr != nil {
			if l.ctx.Err() == nil {
				log.Printf("[dag-runner] warning: comlink bridge unavailable (%v); continuing without Comlink federation/escalation", cbErr)
			}
			l.mu.Lock()
			l.state = "unavailable"
			l.lastErr = comlinkbridge.SanitizeStatusError(cbErr)
			l.nextRetryAt = time.Time{}
			l.mu.Unlock()
			return
		}
		l.mu.Lock()
		if l.closed || l.ctx.Err() != nil {
			if l.enabled {
				l.state = "unavailable"
				l.nextRetryAt = time.Time{}
			}
			l.mu.Unlock()
			if cb != nil {
				cb.Close()
			}
			return
		}
		l.bridge = cb
		l.state = "connected"
		l.attempt = 0
		l.lastErr = ""
		l.nextRetryAt = time.Time{}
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
	if l.enabled {
		l.state = "unavailable"
		l.nextRetryAt = time.Time{}
	}
	l.mu.Unlock()
	if cb != nil {
		cb.SetSwarmRPCHandler(nil)
		cb.SetOperatorReadHandler(nil)
		cb.SetDecisionsRunner(nil)
		cb.SetFabricaComputeOwner(nil)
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
