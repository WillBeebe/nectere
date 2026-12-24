package continuity

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"

	"github.com/WillBeebe/nectere/v2/experiments/resilience/bridge"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

type coordCtrlLink struct {
	id       string
	linkGen  uint64
	epA      *fari.StreamEndpoint
	epB      *fari.StreamEndpoint
	hostSess *fari.Session
	peerSess *fari.Session
	cancel   context.CancelFunc
	done     chan error
	opMu     sync.Mutex
	factSeqs map[string]uint64
	cpSeqs   map[uint64]uint64
}

type coordRecallLink struct {
	id       string
	epA      *fari.StreamEndpoint
	epB      *fari.StreamEndpoint
	hostSess *fari.Session
	peerSess *fari.Session
	peer     *bridge.MemoriaPeer
	run      *bridge.MemoriaRun
	cancel   context.CancelFunc
	done     chan error
	wg       sync.WaitGroup
}

type boundFariPair struct {
	epA      *fari.StreamEndpoint
	epB      *fari.StreamEndpoint
	hostSess *fari.Session
	peerSess *fari.Session
}

// openBoundFariPair creates a paired virtual Fari v1 transport, mints a signed
// ControlGrant bound to hostPub, and runs Bind / AcceptBind concurrently.
func (c *Cluster) openBoundFariPair(
	ctx context.Context,
	b fari.ControlBinding,
	hostID nex.Identity,
	hostPub nex.Public,
	peerID nex.Identity,
	peerPub nex.Public,
	fence *fari.GenerationFence,
) (boundFariPair, error) {
	grant, err := fari.MintGrant(c.authority, b, hostPub)
	if err != nil {
		return boundFariPair{}, err
	}
	epA, epB, err := fari.NewVirtualPair("call-"+b.SessionID, fari.WithVirtualIdentities(hostID, peerID))
	if err != nil {
		return boundFariPair{}, err
	}
	hostSess, err := fari.NewSession(epA, fari.RoleInitiator, fari.Config{
		Binding:            b,
		Clock:              c.clock,
		Identity:           &hostID,
		ExpectedPeerAuthor: &peerPub,
		Grant:              &grant,
		GenerationFence:    fence,
	})
	if err != nil {
		_ = epA.Close()
		_ = epB.Close()
		return boundFariPair{}, err
	}
	peerSess, err := fari.NewSession(epB, fari.RoleResponder, fari.Config{
		Binding:            b.PeerBinding(),
		Clock:              c.clock,
		Identity:           &peerID,
		ExpectedPeerAuthor: &hostPub,
		IssuerKey:          &c.authorityPub,
		GenerationFence:    fence,
	})
	if err != nil {
		_ = epA.Close()
		_ = epB.Close()
		return boundFariPair{}, err
	}
	bindCh := make(chan error, 1)
	go func() { bindCh <- peerSess.AcceptBind(ctx) }()
	if err := hostSess.Bind(ctx); err != nil {
		_ = epA.Close()
		_ = epB.Close()
		<-bindCh
		return boundFariPair{}, err
	}
	if err := <-bindCh; err != nil {
		_ = epA.Close()
		_ = epB.Close()
		return boundFariPair{}, err
	}
	return boundFariPair{
		epA:      epA,
		epB:      epB,
		hostSess: hostSess,
		peerSess: peerSess,
	}, nil
}

func (c *Cluster) newControlBinding(principal, peerPrincipal, sessionID, taskName string, gen uint64) fari.ControlBinding {
	return fari.ControlBinding{
		Protocol:      fari.Protocol,
		Principal:     principal,
		PeerPrincipal: peerPrincipal,
		SessionID:     sessionID,
		Generation:    gen,
		Parent: fari.ParentRef{
			ParentSwarmID:   c.clusterID,
			ParentTaskName:  taskName,
			ParentSessionID: sessionID,
		},
		Expiry: c.now().Add(c.cfg.BindingTTL),
		Limits: fari.Limits{
			MaxCalls:      10000,
			MaxFrames:     100000,
			MaxBytes:      64 << 20,
			MaxTokens:     10_000_000,
			AllowedScopes: []string{c.scope},
		},
	}
}

func (c *Cluster) openCtrlLink(ctx context.Context, nc *NectereCoordinatorHandle, mc *MemoriaCoordinatorHandle, linkGen uint64) (*coordCtrlLink, error) {
	c.linkSeq++
	linkID := fmt.Sprintf("ctrl-link-%d-g%d", c.linkSeq, linkGen)
	b := c.newControlBinding(nc.id, mc.id, linkID, "continuity-ctrl", linkGen)
	pair, err := c.openBoundFariPair(ctx, b, nc.identity, nc.pub, mc.identity, mc.pub, c.fence)
	if err != nil {
		return nil, err
	}

	serveCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serveControlSession(serveCtx, pair.peerSess)
	}()

	return &coordCtrlLink{
		id:       linkID,
		linkGen:  linkGen,
		epA:      pair.epA,
		epB:      pair.epB,
		hostSess: pair.hostSess,
		peerSess: pair.peerSess,
		cancel:   cancel,
		done:     done,
		factSeqs: make(map[string]uint64),
		cpSeqs:   make(map[uint64]uint64),
	}, nil
}

func serveControlSession(ctx context.Context, sess *fari.Session) error {
	for {
		msg, err := sess.Receive(ctx)
		if err != nil {
			return err
		}
		switch msg.Op {
		case fari.OpQuery:
			var env controlEnvelope
			_ = json.Unmarshal(msg.Payload, &env)
			reply := encodeControlEnvelope(controlEnvelope{
				Kind:      "ack-" + env.Kind,
				FactID:    env.FactID,
				Room:      env.Room,
				TargetSeq: env.TargetSeq,
				LogSeq:    env.LogSeq,
			})
			if err := sess.ReplyAndWaitAck(ctx, msg, reply); err != nil {
				return err
			}
		case fari.OpRetract, fari.OpRollback, fari.OpHeartbeat:
			if _, err := sess.Ack(ctx, msg); err != nil {
				return err
			}
		case fari.OpFinish:
			return sess.RespondFinished(ctx, msg)
		default:
			return fmt.Errorf("%w: unexpected control op %v", fari.ErrInvalidOpcode, msg.Op)
		}
	}
}

func closeCtrlLink(ctx context.Context, link *coordCtrlLink) {
	if link == nil {
		return
	}
	link.opMu.Lock()
	_ = link.hostSess.Finish(ctx)
	link.opMu.Unlock()
	link.cancel()
	_ = link.epA.Close()
	_ = link.epB.Close()
	<-link.done
}

func (c *Cluster) refreshRecallLink(ctx context.Context) error {
	c.recallMu.Lock()
	defer c.recallMu.Unlock()
	return c.refreshRecallLinkUnlocked(ctx)
}

// refreshRecallLinkUnlocked assumes c.recallMu is already held by the caller.
func (c *Cluster) refreshRecallLinkUnlocked(ctx context.Context) error {
	return c.refreshRecallLinkWithSwapUnlocked(ctx, nil, nil)
}

// refreshRecallLinkWithSwapUnlocked rotates the active recall link under
// c.recallMu and, when oldW/newW are non-nil, binds newW.reader atomically
// before exposing newW in c.workers and retiring oldW.
func (c *Cluster) refreshRecallLinkWithSwapUnlocked(ctx context.Context, oldW, newW *WorkerHandle) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrClusterClosed
	}
	if oldW != nil {
		curOld, ok := c.workers[oldW.id]
		if !ok || curOld != oldW || oldW.State() != StateActive {
			c.mu.Unlock()
			return fmt.Errorf("%w: worker %s not active", ErrStaleOwner, oldW.id)
		}
	}
	nc := c.activeNC
	mc := c.activeMC
	oldLink := c.recallLink
	var activeWorkers []*WorkerHandle
	for _, w := range c.workers {
		if oldW != nil && w == oldW {
			continue
		}
		if w.State() == StateActive {
			activeWorkers = append(activeWorkers, w)
		}
	}
	if newW != nil {
		activeWorkers = append(activeWorkers, newW)
	}
	grant, hasGrant := c.store.BuildGrant(c.scope, maxU64(c.store.LogSeq(), 1))
	c.mu.Unlock()

	if !hasGrant || nc == nil || mc == nil {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return ErrClusterClosed
		}
		if oldW != nil && newW != nil {
			if err := c.commitWorkerSwapLocked(oldW, newW); err != nil {
				c.mu.Unlock()
				return err
			}
		}
		oldLink = c.recallLink
		c.recallLink = nil
		for _, w := range c.workers {
			w.mu.Lock()
			w.reader = nil
			w.mu.Unlock()
		}
		c.mu.Unlock()
		closeRecallLink(ctx, oldLink)
		return nil
	}

	c.mu.Lock()
	c.linkSeq++
	linkID := fmt.Sprintf("recall-link-%d", c.linkSeq)
	linkGen := maxU64(nc.gen, mc.gen)
	c.mu.Unlock()

	mCfg := c.modelCfg(linkGen)
	pin := mCfg.pin()
	b := c.newControlBinding(nc.id, mc.id, linkID, "continuity-recall", linkGen)
	pair, err := c.openBoundFariPair(ctx, b, nc.identity, nc.pub, mc.identity, mc.pub, c.fence)
	if err != nil {
		return err
	}

	peerModel, err := c.newPeerModel(mCfg)
	if err != nil {
		_ = pair.epA.Close()
		_ = pair.epB.Close()
		return err
	}
	if mCfg.enabled && mCfg.custom == nil && nc.auditor != nil {
		peerModel = nc.auditor
	}
	peer, err := bridge.NewMemoriaPeer(bridge.PeerConfig{
		Scope:    c.scope,
		Grant:    grant,
		Search:   c.store.SearchFunc(),
		Model:    peerModel,
		ModelPin: pin,
	})
	if err != nil {
		_ = pair.epA.Close()
		_ = pair.epB.Close()
		return err
	}

	serveCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- peer.Serve(serveCtx, pair.peerSess)
	}()

	availableRooms := peer.Rooms()
	grants := make([]bridge.MemoriaGrant, 0, len(activeWorkers)+1)
	grants = append(grants, bridge.MemoriaGrant{Agent: "__coordinator__", Rooms: availableRooms})
	workerEligible := make(map[string]bool)
	for _, w := range activeWorkers {
		var wRooms []string
		if w.allRooms {
			wRooms = availableRooms
		} else {
			for _, rm := range w.allowedRooms {
				if slices.Contains(availableRooms, rm) {
					wRooms = append(wRooms, rm)
				}
			}
		}
		if len(wRooms) > 0 {
			grants = append(grants, bridge.MemoriaGrant{Agent: w.id, Rooms: wRooms})
			workerEligible[w.id] = true
		}
	}

	run, err := nc.host.OpenMemoriaLive(pair.hostSess, grants, bridge.RunConfig{
		Scope:      c.scope,
		Binding:    b,
		ModelPin:   pin,
		GrantRooms: availableRooms,
	})
	if err != nil {
		cancel()
		_ = pair.epA.Close()
		_ = pair.epB.Close()
		<-done
		return err
	}

	newLink := &coordRecallLink{
		id:       linkID,
		epA:      pair.epA,
		epB:      pair.epB,
		hostSess: pair.hostSess,
		peerSess: pair.peerSess,
		peer:     peer,
		run:      run,
		cancel:   cancel,
		done:     done,
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		closeRecallLink(ctx, newLink)
		return ErrClusterClosed
	}
	if oldW != nil && newW != nil {
		if err := c.commitWorkerSwapLocked(oldW, newW); err != nil {
			c.mu.Unlock()
			closeRecallLink(ctx, newLink)
			return err
		}
	}
	oldLink = c.recallLink
	c.recallLink = newLink
	mc.mu.Lock()
	mc.lastPeerSess = pair.peerSess
	mc.mu.Unlock()
	for _, w := range c.workers {
		if w.State() == StateActive && workerEligible[w.id] {
			mr, err := run.Reader(w.id)
			w.mu.Lock()
			if err == nil {
				w.reader = mr
			} else {
				w.reader = nil
			}
			w.mu.Unlock()
		} else {
			w.mu.Lock()
			w.reader = nil
			w.mu.Unlock()
		}
	}
	c.mu.Unlock()

	closeRecallLink(ctx, oldLink)
	return nil
}

func closeRecallLink(ctx context.Context, link *coordRecallLink) {
	if link == nil {
		return
	}
	link.wg.Wait()
	if link.run != nil {
		_ = link.run.Finish(ctx)
		_ = link.run.Close()
	}
	link.cancel()
	if link.epA != nil {
		_ = link.epA.Close()
	}
	if link.epB != nil {
		_ = link.epB.Close()
	}
	<-link.done
}
