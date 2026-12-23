package partitions

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/bridge"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/fari"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/modeldir"
	"github.com/WillBeebe/nexum/v3/nex"
)

// ErrQueueCongested indicates the bounded in-process virtual bridge queue is full.
var ErrQueueCongested = errors.New("partitions: virtual bridge queue congested")

// FaultPolicy configures deterministic in-process fault injection on a virtual Fari pair.
type FaultPolicy struct {
	DropForward bool
	DropReverse bool
	// DropReverseAfter drops responder->initiator frames once this many reverse
	// frames have already passed (0 disables threshold dropping).
	DropReverseAfter int
	// DropForwardAfter drops initiator->responder frames once this many forward
	// frames have already passed (0 disables threshold dropping).
	DropForwardAfter int
	// MaxFramesInWindow bounds total frames forwarded before returning ErrQueueCongested
	// (0 disables congestion cap).
	MaxFramesInWindow int
	// CaptureRaw records copies of raw signed envelopes passing through the hook.
	CaptureRaw bool
}

// FaultController installs a mutable, thread-safe fari.PacketHook onto a virtual pair.
type FaultController struct {
	mu           sync.Mutex
	policy       FaultPolicy
	forwardSeen  int
	reverseSeen  int
	windowFrames int
	droppedFwd   int
	droppedRev   int
	capturedFwd  [][]byte
	capturedRev  [][]byte
}

// NewFaultController creates a FaultController with the initial policy.
func NewFaultController(policy FaultPolicy) *FaultController {
	return &FaultController{policy: policy}
}

// SetPolicy atomically replaces the active FaultPolicy.
func (fc *FaultController) SetPolicy(policy FaultPolicy) {
	fc.mu.Lock()
	fc.policy = policy
	fc.mu.Unlock()
}

// ResetWindow resets the congestion window counter.
func (fc *FaultController) ResetWindow() {
	fc.mu.Lock()
	fc.windowFrames = 0
	fc.mu.Unlock()
}

// Stats returns (forwardSeen, reverseSeen, droppedForward, droppedReverse).
func (fc *FaultController) Stats() (fwd, rev, dropFwd, dropRev int) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return fc.forwardSeen, fc.reverseSeen, fc.droppedFwd, fc.droppedRev
}

// CapturedForward returns deep copies of captured initiator->responder raw frames.
func (fc *FaultController) CapturedForward() [][]byte {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	out := make([][]byte, len(fc.capturedFwd))
	for i, b := range fc.capturedFwd {
		out[i] = slices.Clone(b)
	}
	return out
}

// CapturedReverse returns deep copies of captured responder->initiator raw frames.
func (fc *FaultController) CapturedReverse() [][]byte {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	out := make([][]byte, len(fc.capturedRev))
	for i, b := range fc.capturedRev {
		out[i] = slices.Clone(b)
	}
	return out
}

// Hook returns the fari.PacketHook backed by fc.
func (fc *FaultController) Hook() fari.PacketHook {
	return func(ctx context.Context, dir fari.Direction, raw []byte) ([]byte, error) {
		fc.mu.Lock()
		defer fc.mu.Unlock()

		if fc.policy.CaptureRaw {
			if dir == fari.DirInitiatorToResponder {
				fc.capturedFwd = append(fc.capturedFwd, slices.Clone(raw))
			} else {
				fc.capturedRev = append(fc.capturedRev, slices.Clone(raw))
			}
		}

		if fc.policy.MaxFramesInWindow > 0 && fc.windowFrames >= fc.policy.MaxFramesInWindow {
			return nil, ErrQueueCongested
		}

		switch dir {
		case fari.DirInitiatorToResponder:
			fc.forwardSeen++
			if fc.policy.DropForward || (fc.policy.DropForwardAfter > 0 && fc.forwardSeen > fc.policy.DropForwardAfter) {
				fc.droppedFwd++
				return nil, nil
			}
		case fari.DirResponderToInitiator:
			fc.reverseSeen++
			if fc.policy.DropReverse || (fc.policy.DropReverseAfter > 0 && fc.reverseSeen > fc.policy.DropReverseAfter) {
				fc.droppedRev++
				return nil, nil
			}
		}

		fc.windowFrames++
		return raw, nil
	}
}

// DrillCluster holds deterministic identities, clock, generation fence, and
// fixture notes for in-process partition and outage drills.
type DrillCluster struct {
	Clock   *FakeClock
	Issuer  nex.Identity
	HostKey nex.Identity
	PeerKey nex.Identity
	Fence   *fari.GenerationFence
	Scope   string
	Rooms   []string
	Notes   map[string][]memread.Hit
	Model   modeldir.ModelInvoker
	Pin     bridge.ModelPin
}

// NewDrillCluster builds a deterministic in-process cluster with fixed notes
// and a deterministic modeldir adapter.
func NewDrillCluster(scope string) (*DrillCluster, error) {
	issuer, err := nex.NewIdentity()
	if err != nil {
		return nil, err
	}
	hostKey, err := nex.NewIdentity()
	if err != nil {
		return nil, err
	}
	peerKey, err := nex.NewIdentity()
	if err != nil {
		return nil, err
	}
	clock := NewFakeClock(time.Date(2026, 12, 23, 19, 0, 0, 0, time.UTC))
	rooms := []string{"ops", "security"}
	notes := map[string][]memread.Hit{
		"ops": {
			{ID: "ops-1", Text: "Quorum requires at least two active witnesses."},
			{ID: "ops-2", Text: "Failover bumps generation monotonically."},
		},
		"security": {
			{ID: "sec-1", Text: "Retracted facts must be fenced immediately."},
		},
	}
	det, err := modeldir.NewDeterministicAdapter(modeldir.DeterministicConfig{
		ModelID:    "drill-model-v1",
		Provider:   "deterministic",
		CardDigest: "drill-card-sha256-v1",
		Clock:      clock.Now,
		FallbackRule: &modeldir.ScriptedRule{
			Name:      "default",
			ReplyText: "verified-drill-answer",
		},
	})
	if err != nil {
		return nil, err
	}
	return &DrillCluster{
		Clock:   clock,
		Issuer:  issuer,
		HostKey: hostKey,
		PeerKey: peerKey,
		Fence:   fari.NewGenerationFence(),
		Scope:   scope,
		Rooms:   rooms,
		Notes:   notes,
		Model:   det,
		Pin: bridge.ModelPin{
			ModelID:    "drill-model-v1",
			CardDigest: "drill-card-sha256-v1",
		},
	}, nil
}

// NewBinding constructs a valid fari.ControlBinding for the given session and generation.
func (c *DrillCluster) NewBinding(sessionID string, generation uint64, limits fari.Limits) fari.ControlBinding {
	if len(limits.AllowedScopes) == 0 {
		limits = fari.Limits{
			MaxCalls:      16,
			MaxFrames:     128,
			MaxBytes:      1 << 20,
			MaxTokens:     1 << 20,
			AllowedScopes: []string{c.Scope},
		}
	}
	return fari.ControlBinding{
		Protocol:      fari.Protocol,
		Principal:     "nectere-host",
		PeerPrincipal: "memoria-peer",
		SessionID:     sessionID,
		Generation:    generation,
		Parent: fari.ParentRef{
			ParentSwarmID:   "swm-drill-partitions",
			ParentTaskName:  "n09_drill_partitions",
			ParentSessionID: "parent-sess-1",
		},
		Expiry: c.Clock.Now().Add(10 * time.Minute),
		Limits: limits,
	}
}

// NewPeer constructs a bridge.MemoriaPeer backed by c.Notes and c.Model.
func (c *DrillCluster) NewPeer() (*bridge.MemoriaPeer, error) {
	rooms := make([]memread.Room, 0, len(c.Rooms))
	corpus := make(map[string]string)
	for _, rm := range c.Rooms {
		hits := c.Notes[rm]
		ids := make([]string, 0, len(hits))
		for _, h := range hits {
			ids = append(ids, h.ID)
			corpus[h.ID] = h.Text
		}
		rooms = append(rooms, memread.Room{Name: rm, IDs: ids})
	}
	return bridge.NewMemoriaPeer(bridge.PeerConfig{
		Scope: c.Scope,
		Grant: memread.Grant{
			Scope:   c.Scope,
			Version: 1,
			Rooms:   rooms,
		},
		Search: func(ctx context.Context, req memread.Request) ([]memread.Hit, error) {
			var out []memread.Hit
			qLower := strings.ToLower(req.Question)
			for _, id := range req.IDs {
				txt, ok := corpus[id]
				if !ok {
					continue
				}
				if strings.Contains(strings.ToLower(txt), qLower) || strings.Contains(strings.ToLower(id), qLower) || qLower == "all" {
					out = append(out, memread.Hit{ID: id, Text: txt})
				}
			}
			if len(out) == 0 && len(req.IDs) > 0 {
				if txt, ok := corpus[req.IDs[0]]; ok {
					out = append(out, memread.Hit{ID: req.IDs[0], Text: txt})
				}
			}
			if len(out) > req.Limit {
				out = out[:req.Limit]
			}
			return out, nil
		},
		Model:    c.Model,
		ModelPin: c.Pin,
	})
}

// LivePair groups an in-process virtual pair, bound Fari sessions, bridge Host,
// MemoriaPeer, and MemoriaRun.
type LivePair struct {
	EpHost   *fari.StreamEndpoint
	EpPeer   *fari.StreamEndpoint
	SessHost *fari.Session
	SessPeer *fari.Session
	Host     *bridge.Host
	Peer     *bridge.MemoriaPeer
	Run      *bridge.MemoriaRun
	ServeErr chan error
	cancel   context.CancelFunc
}

// Close cancels the peer serve loop and closes the run and endpoints.
func (lp *LivePair) Close() {
	if lp == nil {
		return
	}
	if lp.cancel != nil {
		lp.cancel()
	}
	if lp.Run != nil {
		_ = lp.Run.Close()
	}
	if lp.EpHost != nil {
		_ = lp.EpHost.Close()
	}
	if lp.EpPeer != nil {
		_ = lp.EpPeer.Close()
	}
}

// OpenLivePair creates a bound in-process virtual Fari session pair, starts
// MemoriaPeer.Serve in a goroutine, and opens a bridge.MemoriaRun on a fresh Host.
func (c *DrillCluster) OpenLivePair(
	ctx context.Context,
	sessionID string,
	generation uint64,
	limits fari.Limits,
	fc *FaultController,
	bufSize int,
	maxCalls uint64,
	maxTokens uint64,
) (*LivePair, error) {
	opts := []fari.VirtualOption{
		fari.WithVirtualIdentities(c.HostKey, c.PeerKey),
	}
	if fc != nil {
		opts = append(opts, fari.WithVirtualHook(fc.Hook()))
	}
	if bufSize > 0 {
		opts = append(opts, fari.WithVirtualBuffer(bufSize))
	}
	epHost, epPeer, err := fari.NewVirtualPair(sessionID, opts...)
	if err != nil {
		return nil, err
	}

	binding := c.NewBinding(sessionID, generation, limits)
	hostPub, err := c.HostKey.Public()
	if err != nil {
		_ = epHost.Close()
		return nil, err
	}
	issuerPub, err := c.Issuer.Public()
	if err != nil {
		_ = epHost.Close()
		return nil, err
	}
	grant, err := fari.MintGrant(c.Issuer, binding, hostPub)
	if err != nil {
		_ = epHost.Close()
		return nil, err
	}

	sessHost, err := fari.NewSession(epHost, fari.RoleInitiator, fari.Config{
		Binding:         binding,
		Clock:           c.Clock.Now,
		Grant:           &grant,
		IssuerKey:       &issuerPub,
		GenerationFence: c.Fence,
	})
	if err != nil {
		_ = epHost.Close()
		return nil, err
	}
	sessPeer, err := fari.NewSession(epPeer, fari.RoleResponder, fari.Config{
		Binding:         binding.PeerBinding(),
		Clock:           c.Clock.Now,
		IssuerKey:       &issuerPub,
		GenerationFence: c.Fence,
	})
	if err != nil {
		_ = epHost.Close()
		return nil, err
	}

	acceptErr := make(chan error, 1)
	go func() {
		acceptErr <- sessPeer.AcceptBind(ctx)
	}()
	if err := sessHost.Bind(ctx); err != nil {
		_ = epHost.Close()
		<-acceptErr
		return nil, err
	}
	if err := <-acceptErr; err != nil {
		_ = epHost.Close()
		return nil, err
	}

	peer, err := c.NewPeer()
	if err != nil {
		_ = epHost.Close()
		return nil, err
	}
	host, err := bridge.NewHost("host-"+sessionID, c.Clock.Now, nil)
	if err != nil {
		_ = epHost.Close()
		return nil, err
	}
	run, err := host.OpenMemoriaLive(sessHost, []bridge.MemoriaGrant{
		{Agent: "worker-1", Rooms: c.Rooms},
	}, bridge.RunConfig{
		Scope:      c.Scope,
		Binding:    binding,
		ModelPin:   c.Pin,
		MaxCalls:   maxCalls,
		MaxTokens:  maxTokens,
		GrantRooms: c.Rooms,
	})
	if err != nil {
		_ = epHost.Close()
		return nil, err
	}

	serveCtx, cancel := context.WithCancel(context.Background())
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- peer.Serve(serveCtx, sessPeer)
	}()

	return &LivePair{
		EpHost:   epHost,
		EpPeer:   epPeer,
		SessHost: sessHost,
		SessPeer: sessPeer,
		Host:     host,
		Peer:     peer,
		Run:      run,
		ServeErr: serveErr,
		cancel:   cancel,
	}, nil
}
