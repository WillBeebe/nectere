package comlinkbridge

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

const (
	// DefaultDispatchWorkers bounds the ev.Call-striped event dispatch worker pool.
	DefaultDispatchWorkers = 32
	// DefaultEventHandlerTimeout gives chunked writes and protocol handlers 30s per event.
	DefaultEventHandlerTimeout = 30 * time.Second
	// DefaultBridgeReconnectBaseDelay sets the initial exponential backoff (2s)
	// for Bridge handset reconnects in production.
	DefaultBridgeReconnectBaseDelay = 2 * time.Second
	// DefaultBridgeReconnectMaxDelay caps exponential backoff (60s) for Bridge
	// handset reconnects in production.
	DefaultBridgeReconnectMaxDelay = 60 * time.Second
)

// RestartClientFunc reconnects a Comlink handset Carrier after subprocess/transport disconnect.
type RestartClientFunc func(ctx context.Context) (Carrier, string, int, error)

// Bridge coordinates a persistent Comlink handset session (max_calls up to 128)
// backing both optional mobile HITL escalation and host-multiplexed federated
// transport="comlink" remote swarm execution with automatic reconnect and redial.
type Bridge struct {
	Client        Carrier
	Escalation    *EscalationBridge
	Federation    *FederationBridge
	DaemonHandler *InboundDaemonHandler
	Number        string
	MaxCalls      int
	packetSwarm   *PacketSwarm

	ctx                context.Context
	cancel             context.CancelFunc
	events             chan Event
	mu                 sync.Mutex
	restartFn          RestartClientFunc
	restartBaseDelay   time.Duration
	restartMaxDelay    time.Duration
	restartJitterFn    func(delay, maxDelay time.Duration) time.Duration
	handlerTimeout     time.Duration
	shardChans         []chan Event
	workersWG          sync.WaitGroup
	closeOnce          sync.Once
	done               chan struct{}
	wakeCh             chan struct{}
	reconnectState     string
	reconnectAttempt   int
	reconnectLastErr   string
	reconnectNextRetry time.Time
}

// Start launches the configured Comlink handset subprocess, registers with
// max_calls (default 128), attaches Escalation and Federation hooks onto swarms,
// persists daemon-wide circuit state, and runs the ev.Call-striped worker pool
// with automatic reconnect/redial on disconnect.
func Start(parent context.Context, cfg Config, swarms *swarm.Manager) (*Bridge, error) {
	dataDir := strings.TrimSpace(cfg.DataDir)
	if dataDir == "" {
		dataDir = strings.TrimSpace(cfg.StateDir)
	}
	allowedParents := strings.TrimSpace(cfg.AllowedParents)
	if allowedParents == "" {
		allowedParents = strings.TrimSpace(os.Getenv(EnvAllowedParents))
	}
	allowedWorkers := strings.TrimSpace(cfg.AllowedWorkers)
	if allowedWorkers == "" {
		allowedWorkers = strings.TrimSpace(os.Getenv(EnvAllowedWorkers))
	}
	workspacePeers := strings.TrimSpace(cfg.WorkspacePeers)
	if workspacePeers == "" {
		workspacePeers = strings.TrimSpace(os.Getenv(EnvWorkspacePeers))
	}
	if _, _, _, err := parseFederationAllowlists(allowedParents, allowedWorkers, workspacePeers); err != nil {
		return nil, err
	}
	allowedRootPubsRaw := strings.TrimSpace(cfg.AllowedRootPubs)
	if allowedRootPubsRaw == "" {
		allowedRootPubsRaw = strings.TrimSpace(os.Getenv(EnvAllowedRootPubs))
	}
	allowedRootPubs, err := ParseAllowedRootPubs(allowedRootPubsRaw)
	if err != nil {
		return nil, fmt.Errorf("invalid %s: %w", EnvAllowedRootPubs, err)
	}
	peerPolicies, err := LoadPeerPoliciesFromEnv()
	if err != nil {
		return nil, fmt.Errorf("invalid %s: %w", EnvPeerPolicies, err)
	}
	if cfgErrs := NodeConfigErrors(); len(cfgErrs) > 0 {
		return nil, fmt.Errorf("invalid node scheduling config: %w", errors.Join(cfgErrs...))
	}
	hostLabel := strings.TrimSpace(cfg.HostLabel)
	if hostLabel == "" {
		hostLabel = DefaultHostLabel()
	}

	ctx, cancel := context.WithCancel(parent)

	var bridgePtr atomic.Pointer[Bridge]
	makeClient := func(cCtx context.Context) (Carrier, string, int, error) {
		cl, err := Connect(cCtx, cfg, ClientOptions{
			OnTerminal: func(ev Event) {
				if cur := bridgePtr.Load(); cur != nil && ev.Type == "disconnected" {
					cur.Escalation.ClearCallState()
					cur.Federation.MarkAllReconnecting()
				}
			},
		})
		if err != nil {
			return nil, "", 0, err
		}
		regCtx, regCancel := context.WithTimeout(cCtx, 25*time.Second)
		num, mc, err := cl.Register(regCtx, cfg.MaxCalls)
		regCancel()
		if err != nil {
			cl.Close()
			return nil, "", 0, fmt.Errorf("comlink handset register: %w", err)
		}
		return cl, num, mc, nil
	}

	client, num, mc, err := makeClient(ctx)
	if err != nil {
		cancel()
		return nil, err
	}

	fed := NewFederationBridgeWithOptions(client, swarms, FederationOptions{
		DataDir:                 dataDir,
		SelfNumber:              num,
		AllowedParentsRaw:       allowedParents,
		AllowedWorkersRaw:       allowedWorkers,
		WorkspacePeersRaw:       workspacePeers,
		HostLabel:               hostLabel,
		MaxCalls:                mc,
		MaxTransferBytes:        int64(cfg.MaxTransferMB) << 20,
		DataLaneCount:           DataLanesFromEnv(),
		TaskBatchWindow:         TaskBatchWindowFromEnv(),
		AutoCheckpointWorkspace: cfg.AutoCheckpointWorkspace || parseEnvTruthy(os.Getenv(EnvAutoCheckpointWorkspace)),
	})
	if initErr := fed.InitializationError(); initErr != nil {
		fed.Close()
		client.Close()
		cancel()
		return nil, initErr
	}

	esc := NewEscalationBridge(client, swarms, cfg.OwnerContact)
	if rawPub := strings.TrimSpace(cfg.OwnerPubKey); rawPub != "" {
		ownerPub, pubErr := ParseEd25519PublicKey(rawPub)
		if pubErr != nil {
			client.Close()
			cancel()
			return nil, fmt.Errorf("invalid %s: %w", EnvOwnerPubKey, pubErr)
		}
		if err := esc.SetOwnerPublicKey(ownerPub); err != nil {
			client.Close()
			cancel()
			return nil, err
		}
	}

	b := &Bridge{
		Client:           client,
		Escalation:       esc,
		Federation:       fed,
		Number:           num,
		MaxCalls:         mc,
		ctx:              ctx,
		cancel:           cancel,
		restartFn:        makeClient,
		restartBaseDelay: DefaultBridgeReconnectBaseDelay,
		restartMaxDelay:  DefaultBridgeReconnectMaxDelay,
		handlerTimeout:   DefaultEventHandlerTimeout,
		done:             make(chan struct{}),
		wakeCh:           make(chan struct{}, 1),
		reconnectState:   "connected",
	}
	bridgePtr.Store(b)
	if swarms != nil {
		if cfg.OwnerContact != "" {
			swarms.SetEscalationNotifier(b.Escalation)
		}
		swarms.SetFederationDispatcher(b.Federation)
		swarms.SetWorkspaceMeshDispatcher(b.Federation)
		swarms.SetRemoteControlBridge(b.Federation)
		swarms.SetRemoteDecisionEvaluator(b.Federation)
		swarms.SetRemoteMidTaskTaperFunc(NewRemoteMidTaskTaperFunc(b.Federation))
		if decRunner := swarms.DecisionsRunner(); decRunner != nil && b.Federation != nil && b.Federation.DecisionsRunner() == nil {
			b.Federation.SetDecisionsRunner(decRunner)
		}
		WireExternalCustodian(swarms, b)
		if dh, dhErr := AttachInboundDaemonHandler(b, swarms, InboundDaemonOptions{
			DataDir:                  dataDir,
			DefaultGitDir:            strings.TrimSpace(os.Getenv(EnvComlinkDefaultGitDir)),
			GitRemote:                cfg.GitRemote,
			LS:                       swarms.LS(),
			PermissionPolicy:         strings.TrimSpace(os.Getenv(EnvInboundPolicy)),
			AllowedRootAuthorityPubs: allowedRootPubs,
			PeerPolicies:             peerPolicies,
		}); dhErr == nil {
			b.DaemonHandler = dh
		}
	}
	publishStartupProfile(ctx, b.Federation, b.DaemonHandler, hostLabel)
	b.initDefaultPacketMesh()
	b.Federation.StartBackground(ctx)
	b.Federation.TriggerRedialAll()
	b.startWorkerPool()
	go b.dispatchLoop()
	return b, nil
}

func publishStartupProfile(ctx context.Context, fed *FederationBridge, dh *InboundDaemonHandler, hostLabel string) {
	if fed == nil {
		return
	}
	roleHint := strings.TrimSpace(os.Getenv(EnvHostRoleHint))
	if roleHint == "" {
		roleHint = "general"
	}
	cores := maxInt(runtime.NumCPU(), 1)
	goCacheWarm := false
	if dh != nil {
		capInfo := dh.LocalCapacity()
		if capInfo.CPUCores > 0 {
			cores = capInfo.CPUCores
		}
		if strings.TrimSpace(capInfo.RoleHint) != "" {
			roleHint = strings.TrimSpace(capInfo.RoleHint)
		}
		goCacheWarm = capInfo.GoCacheWarm
	}
	tagList := fmt.Sprintf("nexum-%s,cores:%d", NexumProtocolVersion, cores)
	if goCacheWarm {
		tagList += ",gocache"
	}
	if fed.dualLane {
		tagList += ",duallane"
	}
	profile := IntroductionProfile{
		Name: hostLabel,
		Bio:  fmt.Sprintf("role=%s;tags=%s", roleHint, tagList),
	}
	if !profile.Valid() {
		profile = IntroductionProfile{Name: hostLabel, Bio: fmt.Sprintf("role=%s", roleHint)}
	}
	profCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if _, err := fed.PublishLocalProfile(profCtx, profile); err != nil {
		log.Printf("[comlinkbridge] warning: PublishLocalProfile failed (non-fatal): %v", err)
	}
}

// StartWithClient wires an already-connected Carrier (e.g. from ConnectPipes in tests).
// When events is nil, Bridge reads directly from client.NextEvent.
func StartWithClient(parent context.Context, client Carrier, events chan Event, ownerContact string, swarms *swarm.Manager) *Bridge {
	return StartWithClientOptions(parent, client, events, ownerContact, swarms, FederationOptions{
		AllowedParentsRaw:       strings.TrimSpace(os.Getenv(EnvAllowedParents)),
		AllowedWorkersRaw:       strings.TrimSpace(os.Getenv(EnvAllowedWorkers)),
		WorkspacePeersRaw:       strings.TrimSpace(os.Getenv(EnvWorkspacePeers)),
		HostLabel:               DefaultHostLabel(),
		AutoCheckpointWorkspace: parseEnvTruthy(os.Getenv(EnvAutoCheckpointWorkspace)),
	})
}

// StartWithClientOptions wires an already-connected Carrier with explicit FederationOptions.
func StartWithClientOptions(parent context.Context, client Carrier, events chan Event, ownerContact string, swarms *swarm.Manager, fedOpts FederationOptions) *Bridge {
	client = normalizeCarrier(client)
	ctx, cancel := context.WithCancel(parent)
	fed := NewFederationBridgeWithOptions(client, swarms, fedOpts)
	initialReconnectState := "connected"
	if client == nil {
		initialReconnectState = "connecting"
	}
	b := &Bridge{
		Client:           client,
		Escalation:       NewEscalationBridge(client, swarms, ownerContact),
		Federation:       fed,
		ctx:              ctx,
		cancel:           cancel,
		events:           events,
		restartBaseDelay: DefaultBridgeReconnectBaseDelay,
		restartMaxDelay:  DefaultBridgeReconnectMaxDelay,
		handlerTimeout:   DefaultEventHandlerTimeout,
		done:             make(chan struct{}),
		wakeCh:           make(chan struct{}, 1),
		reconnectState:   initialReconnectState,
	}
	if swarms != nil {
		if ownerContact != "" {
			swarms.SetEscalationNotifier(b.Escalation)
		}
		swarms.SetFederationDispatcher(b.Federation)
		swarms.SetWorkspaceMeshDispatcher(b.Federation)
		swarms.SetRemoteControlBridge(b.Federation)
		swarms.SetRemoteDecisionEvaluator(b.Federation)
		swarms.SetRemoteMidTaskTaperFunc(NewRemoteMidTaskTaperFunc(b.Federation))
		if decRunner := swarms.DecisionsRunner(); decRunner != nil && b.Federation != nil && b.Federation.DecisionsRunner() == nil {
			b.Federation.SetDecisionsRunner(decRunner)
		}
		WireExternalCustodian(swarms, b)
	}
	if swarms == nil {
		// Default PacketMeshFetcher/PacketRouter for swarms == nil is wired in Start()
		// and lazily on SetOperatorReadHandler/CallRemoteOperatorRead so low-level
		// unit tests using StartWithClientOptions without PacketSwarm stay isolated.
	}
	b.Federation.StartBackground(ctx)
	b.startWorkerPool()
	go b.dispatchLoop()
	return b
}

// AttachDaemonHandler wires an InboundDaemonHandler onto b.Federation and starts
// its terminal remote child completion watcher. Safe to call multiple times.
func (b *Bridge) AttachDaemonHandler(swarms *swarm.Manager, opts InboundDaemonOptions) (*InboundDaemonHandler, error) {
	return AttachInboundDaemonHandler(b, swarms, opts)
}

// SetDecisionsRunner attaches (or clears when r == nil) the ShadowRunner used
// for inbound OpDecisionEval frames and advertises CapabilityDecisionsAPI when healthy.
func (b *Bridge) SetDecisionsRunner(r *decisions.ShadowRunner) {
	if b == nil || b.Federation == nil {
		return
	}
	b.Federation.SetDecisionsRunner(r)
}

// DecisionsRunner returns the ShadowRunner currently attached to b.Federation, or nil.
func (b *Bridge) DecisionsRunner() *decisions.ShadowRunner {
	if b == nil || b.Federation == nil {
		return nil
	}
	return b.Federation.DecisionsRunner()
}

// SetFabricaComputeOwner attaches (or clears when owner == nil) the unified
// local Fabrica Commons compute owner (*commons.Service) used to serve inbound
// Comlink compute RPCs and advertise fabrica_compute.
func (b *Bridge) SetFabricaComputeOwner(owner FabricaComputeOwner) {
	if b == nil || b.Federation == nil {
		return
	}
	b.Federation.SetFabricaComputeOwner(owner)
}

// FabricaComputeOwner returns the unified Fabrica compute owner attached to
// b.Federation, or nil.
func (b *Bridge) FabricaComputeOwner() FabricaComputeOwner {
	if b == nil || b.Federation == nil {
		return nil
	}
	return b.Federation.FabricaComputeOwner()
}

// HasFabricaComputeOwner reports whether a unified Fabrica compute owner is
// attached to b.Federation.
func (b *Bridge) HasFabricaComputeOwner() bool {
	if b == nil || b.Federation == nil {
		return false
	}
	return b.Federation.HasFabricaComputeOwner()
}

// SetPacketMeshFetcher attaches (or clears when fetcher == nil) the PacketMeshFetcher
// used for Track 2 RPC spills and Track 3 packet_mesh artifact transfers.
func (b *Bridge) SetPacketMeshFetcher(fetcher PacketMeshFetcher) {
	if b == nil || b.Federation == nil {
		return
	}
	b.Federation.SetPacketMeshFetcher(fetcher)
}

// SetPacketRouter attaches (or clears when router == nil) the PacketRouter used
// for inbound OpPacket* frames.
func (b *Bridge) SetPacketRouter(router *PacketRouter) {
	if b == nil || b.Federation == nil {
		return
	}
	b.Federation.SetPacketRouter(router)
}

// SetRemoteControlHandler configures the optional InboundDaemonHandler callback
// seam for OpSwarmList/Init/Join/RPC and OpMemberWake.
func (b *Bridge) SetRemoteControlHandler(rc *RemoteControlHandler) {
	if b == nil {
		return
	}
	b.mu.Lock()
	dh := b.DaemonHandler
	b.mu.Unlock()
	if dh != nil {
		dh.SetRemoteControlHandler(rc)
	}
}

// SetSwarmRPCHandler configures the OpSwarmRPC callback handler across b's
// DaemonHandler and FederationBridge.
func (b *Bridge) SetSwarmRPCHandler(fn SwarmRPCHandler) {
	if b == nil {
		return
	}
	b.mu.Lock()
	dh := b.DaemonHandler
	b.mu.Unlock()
	if dh != nil {
		dh.SetSwarmRPCHandler(fn)
		return
	}
	if b.Federation != nil {
		b.Federation.SetRemoteControlRPCHandler(fn)
	}
}

// SetOperatorReadHandler configures the OpOperatorRead callback handler across b's
// DaemonHandler and FederationBridge (working even when swarms == nil).
func (b *Bridge) SetOperatorReadHandler(fn OperatorReadHandler) {
	if b == nil {
		return
	}
	if fn != nil && b.Federation != nil && b.Federation.PacketMeshFetcher() == nil {
		b.initDefaultPacketMesh()
	}
	b.mu.Lock()
	dh := b.DaemonHandler
	b.mu.Unlock()
	if dh != nil {
		dh.SetOperatorReadHandler(fn)
		return
	}
	if b.Federation != nil {
		b.Federation.SetOperatorReadHandler(fn)
	}
}

// CallRemoteOperatorRead issues an allowlisted read-only OpOperatorRead RPC over Comlink.
func (b *Bridge) CallRemoteOperatorRead(ctx context.Context, peer string, req OperatorReadRequest) (OperatorReadResult, error) {
	if b == nil || b.Federation == nil {
		return OperatorReadResult{}, errors.New("comlinkbridge: federation bridge unavailable")
	}
	if b.Federation.PacketMeshFetcher() == nil {
		b.initDefaultPacketMesh()
	}
	return b.Federation.CallRemoteOperatorRead(ctx, peer, req)
}

// SetCompute binds (or clears when quote and handle are both nil) the fresh
// expiring compute.Quote provider and verified compute RPC handler for peer,
// and gates non-compute inbound ops for that peer to host_hello, heartbeat/capacity,
// and compute RPC frames.
func (b *Bridge) SetCompute(peer string, quote func() compute.Quote, handle func(ctx context.Context, peer, call string, payload []byte) ([]byte, error)) error {
	if b == nil || b.Federation == nil {
		return errors.New("comlinkbridge: federation bridge unavailable")
	}
	return b.Federation.SetCompute(peer, quote, handle)
}

// ComputeRPC sends a bounded compute request payload over peer's verified answered
// Comlink circuit and returns the correlated response from that exact peer and call.
func (b *Bridge) ComputeRPC(ctx context.Context, peer string, payload []byte) ([]byte, error) {
	if b == nil || b.Federation == nil {
		return nil, errors.New("comlinkbridge: federation bridge unavailable")
	}
	return b.Federation.ComputeRPC(ctx, peer, payload)
}

// ComputeCall returns the current connected Comlink Carrier and answered callID
// bound to peer's verified online circuit for use with Comlink agreement tools.
func (b *Bridge) ComputeCall(peer string) (Carrier, string, error) {
	if b == nil || b.Federation == nil {
		return nil, "", errors.New("comlinkbridge: federation bridge unavailable")
	}
	return b.Federation.ComputeCall(peer)
}

// ComputeQuote returns the latest fresh, non-expired compute.Quote advertised by
// peer over HostCapacity, excluding offline, unverified, expired, or stale peers.
func (b *Bridge) ComputeQuote(peer string) (compute.Quote, bool) {
	if b == nil || b.Federation == nil {
		return compute.Quote{}, false
	}
	return b.Federation.ComputeQuote(peer)
}

func (b *Bridge) initDefaultPacketMesh() {
	if b == nil || b.Federation == nil || b.Federation.PeerSessions == nil {
		return
	}
	if b.Federation.PacketMeshFetcher() != nil {
		return
	}
	b.Federation.mu.Lock()
	fedSelfNum := strings.TrimSpace(b.Federation.selfNumber)
	b.Federation.mu.Unlock()
	selfID := cmp.Or(fedSelfNum, strings.TrimSpace(b.Number), strings.TrimSpace(b.Federation.DaemonPublic().ID()), "local")
	if !validPacketToken(selfID, false) {
		selfID = cmp.Or(strings.TrimSpace(b.Federation.DaemonPublic().ID()), "local")
	}
	tr := &bridgePacketTransport{selfPeer: selfID, fed: b.Federation}
	id := b.Federation.daemonIdentity()
	ps, err := NewPacketSwarm(PacketSwarmConfig{
		NodeID:     selfID,
		Transport:  tr,
		SigningKey: id.Signing,
		CacheConfig: PacketCacheConfig{
			DisableDiskSpill: true,
			EnforceSwarmACL:  false,
		},
		RouterConfig: PacketRouterConfig{
			RequirePinnedAuthor: false,
		},
		DefaultHopTTL: DefaultMeshHopTTL,
	})
	if err != nil {
		log.Printf("[comlinkbridge] warning: initDefaultPacketMesh failed (non-fatal): %v", err)
		return
	}
	b.mu.Lock()
	if b.packetSwarm != nil || b.Federation.PacketMeshFetcher() != nil {
		b.mu.Unlock()
		_ = ps.Close()
		return
	}
	b.packetSwarm = ps
	b.mu.Unlock()
	b.SetPacketRouter(ps.Router())
	b.SetPacketMeshFetcher(ps)
}

type bridgePacketTransport struct {
	selfPeer string
	fed      *FederationBridge
}

func (t *bridgePacketTransport) LocalPeerID() string {
	if t == nil {
		return "local"
	}
	if t.fed != nil {
		t.fed.mu.Lock()
		n := strings.TrimSpace(t.fed.selfNumber)
		t.fed.mu.Unlock()
		if n != "" && validPacketToken(n, false) {
			return n
		}
	}
	return t.selfPeer
}

func (t *bridgePacketTransport) Peers() []string {
	if t == nil || t.fed == nil || t.fed.PeerSessions == nil {
		return nil
	}
	t.fed.mu.Lock()
	peers := make([]string, 0, len(t.fed.circuits))
	for p, c := range t.fed.circuits {
		if c != nil && c.helloVerified && c.state == CircuitOnline {
			peers = append(peers, p)
		}
	}
	t.fed.mu.Unlock()
	slices.Sort(peers)
	return peers
}

func (t *bridgePacketTransport) Send(ctx context.Context, peerID string, lane int, frame MeshPacketFrame) error {
	if t == nil || t.fed == nil || t.fed.PeerSessions == nil {
		return errors.New("comlinkbridge: packet transport unavailable")
	}
	peerNum, _, err := t.fed.ensureRemoteControlCircuit(ctx, peerID)
	if err != nil {
		return err
	}
	t.fed.mu.Lock()
	cl := t.fed.client
	c := t.fed.circuits[peerNum]
	var callID string
	if c != nil {
		callID = c.callID
		if lane > 0 && len(c.dataLanes) > 0 {
			var active []string
			for _, dl := range c.dataLanes {
				if dl != nil && dl.answered && dl.confirmed && dl.callID != "" {
					active = append(active, dl.callID)
				}
			}
			if len(active) > 0 {
				callID = active[(lane-1)%len(active)]
			}
		}
	}
	t.fed.mu.Unlock()
	if cl == nil {
		return errors.New("comlinkbridge: nil Comlink client")
	}
	if callID == "" {
		return fmt.Errorf("comlinkbridge: no active circuit call for peer %q", peerID)
	}
	raw, err := MarshalPacketEnvelope(frame.Envelope)
	if err != nil {
		return err
	}
	return cl.Say(ctx, callID, string(raw))
}

func (t *bridgePacketTransport) Subscribe(func(context.Context, MeshPacketDelivery)) func() {
	return func() {}
}

// SelectBestRemotePeer delegates to b.Federation.SelectBestRemotePeer safely.
func (b *Bridge) SelectBestRemotePeer(req PeerSelectionRequest) (string, bool) {
	if b == nil || b.Federation == nil {
		return "", false
	}
	return b.Federation.SelectBestRemotePeer(req)
}

// SelectHostForProfile delegates to b.Federation.SelectHostForProfile safely.
func (b *Bridge) SelectHostForProfile(profile TaskProfile) ScoreHostResult {
	if b == nil || b.Federation == nil {
		return ScoreHost(HostCandidate{PeerID: "local", IsLocal: true}, nil, profile)
	}
	return b.Federation.SelectHostForProfile(profile)
}

// SelectBestRemotePeerForTask implements swarm.RemotePeerSelector safely.
func (b *Bridge) SelectBestRemotePeerForTask(req swarm.RemotePeerSelectionRequest) (string, bool) {
	if b == nil || b.Federation == nil {
		return "", false
	}
	return b.Federation.SelectBestRemotePeerForTask(req)
}

// PickHostForTask delegates to b.Federation.PickHostForTask safely.
func (b *Bridge) PickHostForTask(modelFamily string) (string, HostCapacity, bool) {
	if b == nil || b.Federation == nil {
		return "", HostCapacity{}, false
	}
	return b.Federation.PickHostForTask(modelFamily)
}

// PickHostForTaskFamily implements swarm.RemoteHostPicker safely.
func (b *Bridge) PickHostForTaskFamily(modelFamily string) (string, int, bool) {
	if b == nil || b.Federation == nil {
		return "", 0, false
	}
	return b.Federation.PickHostForTaskFamily(modelFamily)
}

// BindBulkCall delegates to b.Federation.BindBulkCall safely.
func (b *Bridge) BindBulkCall(peerNumber, bulkCallID string) error {
	if b == nil || b.Federation == nil {
		return fmt.Errorf("comlinkbridge: federation bridge unavailable")
	}
	return b.Federation.BindBulkCall(peerNumber, bulkCallID)
}

// EnsureDualLaneBulkCall delegates to b.Federation.EnsureDualLaneBulkCall safely.
func (b *Bridge) EnsureDualLaneBulkCall(ctx context.Context, peerNumber string) (string, error) {
	if b == nil || b.Federation == nil {
		return "", fmt.Errorf("comlinkbridge: federation bridge unavailable")
	}
	return b.Federation.EnsureDualLaneBulkCall(ctx, peerNumber)
}

// DualLaneEnabled reports whether secondary bulk-lane routing is enabled on b.Federation.
func (b *Bridge) DualLaneEnabled() bool {
	if b == nil || b.Federation == nil {
		return false
	}
	return b.Federation.DualLaneEnabled()
}

// ListFederationPeers delegates to b.Federation.ListFederationPeers safely.
func (b *Bridge) ListFederationPeers(ctx context.Context, req swarm.FederationPeerQuery) ([]swarm.FederationPeerInfo, error) {
	if b == nil || b.Federation == nil {
		return []swarm.FederationPeerInfo{}, nil
	}
	return b.Federation.ListFederationPeers(ctx, req)
}

// FederationStatus delegates to b.Federation.FederationStatus safely.
func (b *Bridge) FederationStatus() swarm.FederationStatusSnapshot {
	if b == nil || b.Federation == nil {
		return swarm.FederationStatusSnapshot{Configured: false}
	}
	return b.Federation.FederationStatus()
}

// SetRestartFunc installs a reconnect callback invoked with exponential backoff
// whenever the active Comlink Client disconnects.
func (b *Bridge) SetRestartFunc(fn RestartClientFunc, baseDelay, maxDelay time.Duration) {
	b.mu.Lock()
	b.restartFn = fn
	if baseDelay > 0 {
		b.restartBaseDelay = baseDelay
	}
	if maxDelay > 0 {
		b.restartMaxDelay = maxDelay
	}
	b.mu.Unlock()
}

// ReconnectStatus returns a snapshot of the Bridge handset reconnect lifecycle state.
func (b *Bridge) ReconnectStatus() swarm.FederationLifecycleStatus {
	if b == nil {
		return swarm.FederationLifecycleStatus{}
	}
	b.mu.Lock()
	state := b.reconnectState
	attempt := b.reconnectAttempt
	lastErr := b.reconnectLastErr
	nextRetry := b.reconnectNextRetry
	hasClient := b.Client != nil
	b.mu.Unlock()

	if state == "" && hasClient {
		state = "connected"
	}
	var nextRetryAt string
	if !nextRetry.IsZero() {
		nextRetryAt = nextRetry.UTC().Format(time.RFC3339)
	}
	return swarm.FederationLifecycleStatus{
		Configured:  true,
		State:       state,
		Attempt:     attempt,
		LastError:   lastErr,
		NextRetryAt: nextRetryAt,
	}
}

// WakeReconnect sends a lock-free non-blocking wake signal to the handset reconnect
// loop and immediately wakes any eligible reconnecting circuits on b.Federation.
func (b *Bridge) WakeReconnect() bool {
	if b == nil {
		return false
	}
	if b.ctx != nil && b.ctx.Err() != nil {
		return false
	}
	if b.wakeCh == nil {
		if b.Federation != nil {
			b.Federation.WakeRedialAll()
		}
		return false
	}
	select {
	case b.wakeCh <- struct{}{}:
	default:
	}
	if b.Federation != nil {
		b.Federation.WakeRedialAll()
	}
	return true
}

func (b *Bridge) startWorkerPool() {
	if b.Federation != nil {
		b.Federation.EnableAsyncInbound()
	}
	b.shardChans = make([]chan Event, DefaultDispatchWorkers)
	for i := 0; i < DefaultDispatchWorkers; i++ {
		ch := make(chan Event, 512)
		b.shardChans[i] = ch
		b.workersWG.Add(1)
		go func(shard chan Event) {
			defer b.workersWG.Done()
			for ev := range shard {
				timeout := b.handlerTimeout
				if timeout <= 0 {
					timeout = DefaultEventHandlerTimeout
				}
				callCtx, cancel := context.WithTimeout(b.ctx, timeout)
				if !b.Escalation.HandleEvent(callCtx, ev) {
					b.Federation.HandleEvent(callCtx, ev)
				}
				cancel()
			}
		}(ch)
	}
}

func (b *Bridge) stopWorkerPool() {
	for _, ch := range b.shardChans {
		close(ch)
	}
	b.workersWG.Wait()
}

func shardForCall(callID string, numShards int) int {
	if callID == "" || numShards <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(callID))
	return int(h.Sum32() % uint32(numShards))
}

func (b *Bridge) enqueueToShard(ev Event) {
	idx := shardForCall(ev.Call, len(b.shardChans))
	select {
	case b.shardChans[idx] <- ev:
	case <-b.ctx.Done():
	}
}

func (b *Bridge) dispatchLoop() {
	defer func() {
		b.stopWorkerPool()
		close(b.done)
	}()

	for {
		b.mu.Lock()
		curClient := b.Client
		evChan := b.events
		b.mu.Unlock()

		if curClient == nil {
			if !b.reconnectClient() {
				return
			}
			continue
		}

		// Pump events from current client until disconnect or Bridge context cancellation.
		if evChan != nil {
			disconnected := b.pumpFromChan(curClient, evChan)
			if !disconnected {
				return
			}
		} else {
			disconnected := b.pumpFromRing(curClient)
			if !disconnected {
				return
			}
		}

		// Handset disconnected: transition circuits to reconnecting (NEVER ClearAll!).
		b.Escalation.ClearCallState()
		b.Federation.MarkAllReconnecting()

		if b.ctx.Err() != nil {
			return
		}
		if !b.reconnectClient() {
			return
		}
	}
}

func (b *Bridge) pumpFromChan(cl Carrier, evChan chan Event) (disconnected bool) {
	for {
		select {
		case <-b.ctx.Done():
			return false
		case <-cl.Done():
			// Drain any already-buffered events before transitioning to reconnect.
			for {
				select {
				case ev := <-evChan:
					b.enqueueToShard(ev)
				default:
					return true
				}
			}
		case ev := <-evChan:
			b.enqueueToShard(ev)
		}
	}
}

func (b *Bridge) pumpFromRing(cl Carrier) (disconnected bool) {
	for {
		ev, ok := cl.NextEvent(b.ctx)
		if !ok {
			if b.ctx.Err() != nil {
				return false
			}
			return true
		}
		b.enqueueToShard(ev)
	}
}

func resolveReconnectDelays(baseDelay, maxDelay time.Duration) (time.Duration, time.Duration) {
	if baseDelay <= 0 {
		baseDelay = DefaultBridgeReconnectBaseDelay
	}
	if maxDelay <= 0 {
		maxDelay = DefaultBridgeReconnectMaxDelay
	}
	if maxDelay < baseDelay {
		maxDelay = baseDelay
	}
	return baseDelay, maxDelay
}

func clampReconnectWait(wait, baseDelay, maxDelay time.Duration) time.Duration {
	if baseDelay > 0 && wait < baseDelay {
		wait = baseDelay
	}
	if maxDelay > 0 && wait > maxDelay {
		wait = maxDelay
	}
	return wait
}

func nextReconnectDelay(delay, baseDelay, maxDelay time.Duration) time.Duration {
	if delay <= 0 {
		delay = baseDelay
	}
	next := delay * 2
	if next <= 0 || next > maxDelay {
		return maxDelay
	}
	if next < baseDelay {
		return baseDelay
	}
	return next
}

func computeReconnectWait(delay, baseDelay, maxDelay time.Duration, jitterFn func(delay, maxDelay time.Duration) time.Duration) time.Duration {
	var wait time.Duration
	if jitterFn != nil {
		wait = jitterFn(delay, maxDelay)
	} else {
		wait = JitterDurationCapped(delay, maxDelay)
	}
	return clampReconnectWait(wait, baseDelay, maxDelay)
}

func isPermanentAuthConfigCode(code string) bool {
	switch code {
	case HandsetErrUnauthorized, HandsetErrForbidden, HandsetErrRevoked, HandsetErrInvalidConfig:
		return true
	default:
		return false
	}
}

func normalizeReconnectScanText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	prevSpace := true
	for _, r := range s {
		switch r {
		case ' ', '\r', '\n', '\t', '\u2028', '\u2029':
			if !prevSpace {
				b.WriteByte(' ')
				prevSpace = true
			}
		default:
			b.WriteRune(r)
			prevSpace = false
		}
	}
	return faritext.FoldASCII(strings.TrimSpace(b.String()))
}

func scanReconnectErrorText(s string, enrollConn, permMarker bool) (bool, bool) {
	if s == "" || (enrollConn && permMarker) {
		return enrollConn, permMarker
	}
	norm := normalizeReconnectScanText(s)
	if norm == "" {
		return enrollConn, permMarker
	}
	fariVisitASCIIChunks(norm, 64, func(chunk string) bool {
		res, err := DecideBridgeEnrollmentRetryScanText(DecideBridgeEnrollmentRetryScanTextInput{
			Text:            chunk,
			PriorEnrollConn: enrollConn,
			PriorPermMarker: permMarker,
		})
		if err == nil {
			enrollConn = res.EnrollConn
			permMarker = res.PermMarker
		}
		return enrollConn && permMarker
	})
	return enrollConn, permMarker
}

type reconnectErrorFacts struct {
	hasHandsetError bool
	hasPermCode     bool
	primaryCode     string
	enrollConn      bool
	permMarker      bool
	permSentinel    bool
}

func inspectReconnectError(err error) reconnectErrorFacts {
	facts := reconnectErrorFacts{
		permSentinel: errors.Is(err, exec.ErrNotFound) ||
			errors.Is(err, os.ErrNotExist) ||
			errors.Is(err, os.ErrPermission),
	}
	if err == nil {
		return facts
	}
	var firstHE *HandsetError
	if errors.As(err, &firstHE) && firstHE != nil {
		facts.hasHandsetError = true
		facts.primaryCode = strings.ToLower(strings.TrimSpace(firstHE.Code))
	}
	stack := []error{err}
	for visited := 0; len(stack) > 0 && visited < 64; visited++ {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if cur == nil {
			continue
		}
		if he, ok := cur.(*HandsetError); ok && he != nil {
			code := strings.ToLower(strings.TrimSpace(he.Code))
			if isPermanentAuthConfigCode(code) {
				facts.hasPermCode = true
			}
			if he.Message != "" {
				facts.enrollConn, facts.permMarker = scanReconnectErrorText(he.Message, facts.enrollConn, facts.permMarker)
			}
		}
		facts.enrollConn, facts.permMarker = scanReconnectErrorText(cur.Error(), facts.enrollConn, facts.permMarker)

		if multi, ok := cur.(interface{ Unwrap() []error }); ok {
			errs := multi.Unwrap()
			for i := len(errs) - 1; i >= 0; i-- {
				if errs[i] != nil {
					stack = append(stack, errs[i])
				}
			}
		} else if next := errors.Unwrap(cur); next != nil {
			stack = append(stack, next)
		}
	}
	return facts
}

func classifyReconnectError(ctx context.Context, err error) string {
	if ctx != nil && ctx.Err() != nil {
		res, decErr := DecideBridgeEnrollmentRetryClassify(DecideBridgeEnrollmentRetryClassifyInput{
			CtxCanceled: true,
		})
		if decErr == nil && res.Disposition != "" {
			return res.Disposition
		}
		return "cancel"
	}
	if err == nil {
		return "retry"
	}
	facts := inspectReconnectError(err)
	res, decErr := DecideBridgeEnrollmentRetryClassify(DecideBridgeEnrollmentRetryClassifyInput{
		CtxCanceled:     false,
		HasPermCode:     facts.hasPermCode,
		HasHandsetError: facts.hasHandsetError,
		Code:            fariExactASCII(facts.primaryCode),
		EnrollConn:      facts.enrollConn,
		PermMarker:      facts.permMarker,
		PermSentinel:    facts.permSentinel,
	})
	if decErr != nil || res.Disposition == "" {
		if facts.hasPermCode || facts.permMarker || facts.permSentinel {
			return "unavailable"
		}
		if facts.hasHandsetError && facts.primaryCode == HandsetErrInvalidRequest && !facts.enrollConn {
			return "unavailable"
		}
		return "retry"
	}
	return res.Disposition
}

func (b *Bridge) reconnectClient() bool {
	b.mu.Lock()
	restartFn := b.restartFn
	baseDelay := b.restartBaseDelay
	maxDelay := b.restartMaxDelay
	jitterFn := b.restartJitterFn
	b.mu.Unlock()
	if restartFn == nil {
		return false
	}
	baseDelay, maxDelay = resolveReconnectDelays(baseDelay, maxDelay)

	// Discard any stale wake signal queued before entering reconnect mode.
	if b.wakeCh != nil {
		select {
		case <-b.wakeCh:
		default:
		}
	}

	b.mu.Lock()
	b.reconnectState = "reconnecting"
	b.reconnectAttempt = 0
	b.reconnectLastErr = ""
	b.reconnectNextRetry = time.Time{}
	b.mu.Unlock()

	delay := baseDelay
	attempt := 0
	for {
		if b.ctx.Err() != nil {
			return false
		}
		attempt++
		attemptStart := time.Now()
		telemetry.Default().Comlink.ObserveReconnect()
		newClient, num, mc, err := restartFn(b.ctx)
		newClient = normalizeCarrier(newClient)
		if err == nil && newClient != nil {
			b.mu.Lock()
			b.Client = newClient
			if cl, ok := newClient.(*Client); ok {
				b.events = cl.eventsChan
			} else {
				b.events = nil
			}
			if num != "" {
				b.Number = num
			}
			if mc > 0 {
				b.MaxCalls = mc
			}
			b.reconnectState = "connected"
			b.reconnectAttempt = 0
			b.reconnectLastErr = ""
			b.reconnectNextRetry = time.Time{}
			b.mu.Unlock()
			if num != "" {
				b.Federation.SetSelfNumber(num)
			}
			if mc > 0 {
				b.Federation.SetMaxCalls(mc)
			}
			b.Federation.SwapClient(newClient)
			b.Federation.TriggerRedialAll()
			telemetry.Default().Emit(telemetry.Event{
				Component:  "comlinkbridge",
				Action:     "subprocess_reconnect",
				Outcome:    "ok",
				DurationMs: time.Since(attemptStart).Milliseconds(),
			})
			log.Printf("[comlinkbridge] reconnected handset client; triggering circuit redial")
			return true
		}
		if b.ctx.Err() != nil {
			telemetry.Default().Emit(telemetry.Event{
				Component:  "comlinkbridge",
				Action:     "subprocess_reconnect",
				Outcome:    "canceled",
				DurationMs: time.Since(attemptStart).Milliseconds(),
			})
			return false
		}
		telemetry.Default().Emit(telemetry.Event{
			Component:  "comlinkbridge",
			Action:     "subprocess_reconnect",
			Outcome:    "error",
			DurationMs: time.Since(attemptStart).Milliseconds(),
		})

		sanitizedErr := SanitizeStatusError(err)
		switch classifyReconnectError(b.ctx, err) {
		case "cancel":
			return false
		case "unavailable":
			b.mu.Lock()
			wasUnavailable := b.reconnectState == "unavailable"
			b.reconnectState = "unavailable"
			b.reconnectAttempt = attempt
			b.reconnectLastErr = sanitizedErr
			b.reconnectNextRetry = time.Time{}
			b.mu.Unlock()
			if !wasUnavailable {
				log.Printf("[comlinkbridge] handset reconnect permanently unavailable (%s); waiting for wake signal", sanitizedErr)
			}
			select {
			case <-b.ctx.Done():
				return false
			case <-b.wakeCh:
				delay = baseDelay
				b.mu.Lock()
				b.reconnectState = "reconnecting"
				b.reconnectNextRetry = time.Time{}
				b.mu.Unlock()
				continue
			}
		}

		wait := computeReconnectWait(delay, baseDelay, maxDelay, jitterFn)
		nextRetry := time.Now().UTC().Add(wait)
		b.mu.Lock()
		b.reconnectState = "reconnecting"
		b.reconnectAttempt = attempt
		b.reconnectLastErr = sanitizedErr
		b.reconnectNextRetry = nextRetry
		b.mu.Unlock()
		log.Printf("[comlinkbridge] handset reconnect failed (%s); retrying in %s (attempt %d)", sanitizedErr, wait, attempt)
		timer := time.NewTimer(wait)
		select {
		case <-b.ctx.Done():
			stopAndDrainTimer(timer)
			return false
		case <-b.wakeCh:
			stopAndDrainTimer(timer)
			delay = baseDelay
			b.mu.Lock()
			b.reconnectNextRetry = time.Time{}
			b.mu.Unlock()
			continue
		case <-timer.C:
		}
		delay = nextReconnectDelay(delay, baseDelay, maxDelay)
	}
}

// Close stops the worker pool, background loops, clears RAM call state, and shuts down the handset.
func (b *Bridge) Close() {
	if b == nil {
		return
	}
	b.closeOnce.Do(func() {
		b.cancel()
		b.mu.Lock()
		cl := b.Client
		dh := b.DaemonHandler
		ps := b.packetSwarm
		b.DaemonHandler = nil
		b.packetSwarm = nil
		b.mu.Unlock()
		if ps != nil {
			b.SetPacketMeshFetcher(nil)
			b.SetPacketRouter(nil)
			_ = ps.Close()
		}
		if cl != nil {
			cl.Close()
		}
		<-b.done
		if b.Federation != nil {
			b.Federation.cancelAsyncInbound()
		}
		if dh != nil {
			dh.Close()
		}
		b.Escalation.ClearCallState()
		b.Federation.Close()
		b.Federation.ClearAll()
		log.Printf("[comlinkbridge] stopped cleanly")
	})
}
