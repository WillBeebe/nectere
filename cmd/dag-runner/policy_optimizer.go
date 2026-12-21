package main

import (
	"context"
	"log"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/codevents"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/policyopt"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

type policyRuntime struct {
	store    *codevents.Store
	sink     *codevents.Sink
	opt      *policyopt.Optimizer
	bridge   atomic.Pointer[comlinkbridge.Bridge]
	txCh     chan codevents.Envelope
	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

func wirePolicyRuntime(ctx context.Context, dataDir string, swarmMgr *swarm.Manager, jevRunner *decisions.ShadowRunner) *policyRuntime {
	pr := &policyRuntime{
		txCh:   make(chan codevents.Envelope, 128),
		stopCh: make(chan struct{}),
	}
	store, err := codevents.OpenStore(dataDir, nil)
	if err != nil {
		log.Printf("[dag-runner] warning: codifiable event store unavailable: %v", err)
	} else {
		sink := codevents.NewSink(store, 1024)
		telemetry.Default().SetSink(sink)
		if swarmMgr != nil {
			swarmMgr.SetCodifiableSink(sink)
		}
		store.SetOnEmit(func(env codevents.Envelope) {
			if env.Record.Origin != "local" {
				return
			}
			// Broadcast actionable codifiable events without echoing low-level transport noise.
			if env.Record.CodifyTarget == codevents.TargetProtocolPolicy && env.Record.Outcome == "ok" {
				return
			}
			select {
			case pr.txCh <- env:
			default:
			}
		})
		pr.store = store
		pr.sink = sink
		pr.wg.Add(1)
		go pr.broadcastLoop(ctx)
	}

	cfg := policyopt.ConfigFromEnv(dataDir)
	cfg.Events = pr.store
	if jevRunner != nil {
		cfg.Decisions = jevRunner.Store()
	}
	if rawURL := strings.TrimSpace(os.Getenv("NECTERE_POLICY_OPT_LLM_URL")); rawURL != "" {
		model := strings.TrimSpace(os.Getenv("NECTERE_POLICY_OPT_LLM_MODEL"))
		if tr, tErr := policyopt.NewLoopbackHTTPTrigger(rawURL, model); tErr != nil {
			log.Printf("[dag-runner] warning: ignoring NECTERE_POLICY_OPT_LLM_URL: %v", tErr)
		} else {
			cfg.Trigger = tr
		}
	}
	pr.opt = policyopt.New(cfg)
	if swarmMgr != nil {
		swarmMgr.SetPostRetrainHook(func(runCtx context.Context, reason string) {
			_, _ = pr.opt.RunOnce(runCtx, reason)
		})
	}
	pr.opt.Start(ctx)
	return pr
}

func (pr *policyRuntime) attachBridge(cb *comlinkbridge.Bridge) {
	if pr == nil {
		return
	}
	prev := pr.bridge.Swap(cb)
	if prev != nil && prev != cb {
		prev.SetCodifiableEventHandler(nil)
	}
	if cb != nil && pr.store != nil {
		cb.SetCodifiableEventHandler(func(_ string, env codevents.Envelope) {
			_ = pr.store.AppendRemote(env)
		})
	}
}

func (pr *policyRuntime) broadcastLoop(ctx context.Context) {
	defer pr.wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case <-pr.stopCh:
			return
		case env := <-pr.txCh:
			if cb := pr.bridge.Load(); cb != nil {
				sendCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				_ = cb.BroadcastCodifiableEvent(sendCtx, env)
				cancel()
			}
		}
	}
}

func (pr *policyRuntime) close() {
	if pr == nil {
		return
	}
	pr.stopOnce.Do(func() {
		close(pr.stopCh)
	})
	pr.attachBridge(nil)
	if pr.opt != nil {
		pr.opt.Stop()
	}
	pr.wg.Wait()
	if pr.sink != nil {
		telemetry.Default().SetSink(nil)
		flushCtx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		_ = pr.sink.Flush(flushCtx)
		cancel()
		pr.sink.Close()
	}
}
