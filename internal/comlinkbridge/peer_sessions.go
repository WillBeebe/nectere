package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nectere/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
	"log"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// PeerSessions owns authenticated peer identity, circuits, virtual streams,
// delivery queues, transfer caches and the reconnect/background lifetime. Remote
// task/child/nonce state is owned by RemoteOperations through narrow ports.
type PeerSessions struct {
	daemonID  nex.Identity
	daemonPub nex.Public

	dualLane                  bool
	dataLaneCount             int
	taskBatchWindow           time.Duration
	dataLaneRR                atomic.Uint64
	taskBatchMu               sync.Mutex
	taskBatches               map[string]*peerTaskBatch
	helloTimeout              time.Duration
	heartbeatInterval         time.Duration
	workspaceAnnounceInterval time.Duration
	remoteLeaseTimeout        time.Duration
	redialBaseDelay           time.Duration
	redialMaxDelay            time.Duration
	maxTransferBytes          int64
	hostLabel                 string
	explicitHostLabel         bool

	reassembler       *ChunkReassembler
	outboundTransfers *outboundTransferCache
	msgDedup          *msgIDCache

	mu                 trackingMutex
	peerDirSnap        atomic.Pointer[peerDirectorySnapshot]
	authBreaker        atomic.Pointer[PeerAuthBreaker]
	stickyCount        atomic.Int64
	client             *Client
	selfNumber         string
	maxCalls           int
	allowedParents     map[string]string // peerBase36 -> optional 64-hex Ed25519 rootPubID pin (inbound authority)
	allowedWorkers     map[string]string // peerBase36 -> optional 64-hex Ed25519 pubID pin (outbound compute workers)
	workspacePeers     map[string]string // peerBase36 -> optional 64-hex Ed25519 pubID pin (strictly disjoint from allowedParents)
	computePeers       map[string]struct{}
	hasAllowedParents  atomic.Bool
	localCapacityFn    func() HostCapacity
	hooks              FederationHooks
	circuits           map[string]*hostCircuit           // peerNumber -> hostCircuit
	peerProfiles       map[string]*peerProfileRecord     // peerNumber -> verified introduction.Profile directory entry
	callToPeer         map[string]string                 // callID -> peerNumber
	memberToPeer       map[string]string                 // memberKey(swarmID, memberName) -> peerNumber
	authorizedStreams  map[string]map[streamKey]struct{} // peerNumber -> authorized (swarmID, memberName)
	completedXfers     map[string]*completedTransferEntry
	pendingXferOps     map[string][]pendingTransferOp
	repoProbes         map[string]chan []string         // probeID -> tips channel
	repoProbeCache     map[string]repoProbeCacheEntry   // peerNumber+"\x00"+repoFP -> cached tips
	repoProbeFlight    map[string]*repoProbeFlightEntry // peerNumber+"\x00"+repoFP -> active single-flight probe
	repoProbeCacheTTL  time.Duration                    // default 10s; <=0 disables TTL cache (single-flight still active)
	syncCommitMu       sync.Mutex
	syncedCommits      map[syncedCommitKey]syncedCommitEntry
	syncCommitFlight   map[syncedCommitKey]*syncedCommitFlight
	syncedCommitTTL    time.Duration
	bundleCreateMu     sync.Mutex
	bundleCache        map[bundleCreateKey]bundleCacheEntry
	bundleFlight       map[bundleCreateKey]*bundleCreateFlight
	lastSentWSDigest   map[string]map[string]string                 // peerNumber -> repoFP -> sha256
	lastPeerWSDigest   map[string]map[string]string                 // peerNumber -> repoFP -> sha256
	localWSAnnounces   map[string]swarm.RemoteWorkspaceAnnounce     // repoFP -> latest summarized announce
	stickyHosts        map[stickyAffinityKey]stickyHostRecord       // (swarmID, repoFP, heavyCompute, preferredRole) -> hysteresis state
	slotReservations   map[string]map[string]virtualSlotReservation // peerNumber -> reservationKey -> 30s expiry
	slotResSeq         uint64
	bgCancel           context.CancelFunc
	bgDone             chan struct{}
	asyncInboundSem    chan struct{}
	asyncReviewSem     chan struct{}
	asyncProbeSem      chan struct{}
	asyncInboundCtx    context.Context
	asyncInboundCancel context.CancelFunc
	redialWG           sync.WaitGroup
	closed             bool

	wsSendMu       sync.Mutex
	midTaskMu      sync.Mutex
	midTaskPending map[string]pendingMidTaskTaper
	operations     *RemoteOperations
	persistence    *federationPersistence
}

const defaultMidTaskTaperRPCTimeout = 12 * time.Second

type pendingMidTaskTaper struct {
	ch      chan MidTaskTaperAck
	peerNum string
}

// DaemonPublic returns this daemon's Ed25519/X25519 Nexum public identity used in host_hello.
func (f *PeerSessions) DaemonPublic() nex.Public { return f.daemonPub }

// SetMaxCalls records the active handset's negotiated max_calls capacity (1..128).
func (f *PeerSessions) SetMaxCalls(maxCalls int) {
	if f == nil || maxCalls <= 0 {
		return
	}
	if maxCalls > MaxAllowedCalls {
		maxCalls = MaxAllowedCalls
	}
	f.mu.lockInternal()
	f.maxCalls = maxCalls
	f.publishPeerDirSnapshotLocked()
	f.mu.unlockInternal()
}

func (f *PeerSessions) daemonIdentity() nex.Identity { return f.daemonID }

// IsAllowedParent verifies fail-closed that peerNumber is in NECTERE_COMLINK_ALLOWED_PARENTS
// and satisfies any configured Ed25519 key pin on its active verified circuit.
func (f *PeerSessions) IsAllowedParent(peerNumber, peerPubID string) bool {
	if f == nil || f.InitializationError() != nil || !numberBase36Regex.MatchString(peerNumber) {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.allowedParents) == 0 {
		return false
	}
	pin, allowed := f.allowedParents[peerNumber]
	if !allowed {
		return false
	}
	if pin != "" {
		if c := f.circuits[peerNumber]; c != nil {
			if !c.helloVerified || c.peerPubID != pin {
				return false
			}
		} else if peerPubID != pin {
			return false
		}
		if peerPubID != "" && peerPubID != pin {
			return false
		}
	}
	return true
}

// PeekCircuitStreams returns the active virtual (swarmID, memberName) streams for peerNumber.
func (f *PeerSessions) PeekCircuitStreams(peerNumber string) []streamKey {
	if f == nil || peerNumber == "" {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.circuits[peerNumber]
	if c == nil || len(c.streams) == 0 {
		return nil
	}
	out := make([]streamKey, 0, len(c.streams))
	for sk := range c.streams {
		out = append(out, sk)
	}
	return out
}

// SetSelfNumber records the registered 128-char Comlink number of this local handset.
func (f *PeerSessions) SetSelfNumber(num string) {
	f.mu.lockInternal()
	f.selfNumber = strings.TrimSpace(num)
	f.publishPeerDirSnapshotLocked()
	f.mu.unlockInternal()
}

// SetAllowedParents updates the inbound parent allowlist from a comma-separated spec string.
func (f *PeerSessions) SetAllowedParents(raw string) error {
	parsed, err := ParseAllowedParents(raw)
	if err != nil {
		return err
	}
	f.mu.lockInternal()
	defer f.mu.unlockInternal()
	for peerNum, aPin := range parsed {
		if wPin, ok := f.workspacePeers[peerNum]; ok && aPin != "" && wPin != "" && aPin != wPin {
			return fmt.Errorf("%w: conflicting key pins for peer %.16s across %s and %s",
				ErrPeerKeyPinMismatch, peerNum, EnvAllowedParents, EnvWorkspacePeers)
		}
		if wkPin, ok := f.allowedWorkers[peerNum]; ok && aPin != "" && wkPin != "" && aPin != wkPin {
			return fmt.Errorf("%w: conflicting key pins for peer %.16s across %s and %s",
				ErrPeerKeyPinMismatch, peerNum, EnvAllowedParents, EnvAllowedWorkers)
		}
	}
	f.allowedParents = parsed
	f.hasAllowedParents.Store(len(parsed) > 0)
	f.failRevokedComputeRPCsLocked()
	f.publishPeerDirSnapshotLocked()
	return nil
}

// SetAllowedWorkers updates the outbound worker delegation allowlist from a comma-separated spec string.
func (f *PeerSessions) SetAllowedWorkers(raw string) error {
	parsed, err := ParseAllowedWorkers(raw)
	if err != nil {
		return err
	}
	f.mu.lockInternal()
	defer f.mu.unlockInternal()
	for peerNum, wkPin := range parsed {
		if aPin, ok := f.allowedParents[peerNum]; ok && aPin != "" && wkPin != "" && aPin != wkPin {
			return fmt.Errorf("%w: conflicting key pins for peer %.16s across %s and %s",
				ErrPeerKeyPinMismatch, peerNum, EnvAllowedWorkers, EnvAllowedParents)
		}
		if wPin, ok := f.workspacePeers[peerNum]; ok && wPin != "" && wkPin != "" && wPin != wkPin {
			return fmt.Errorf("%w: conflicting key pins for peer %.16s across %s and %s",
				ErrPeerKeyPinMismatch, peerNum, EnvAllowedWorkers, EnvWorkspacePeers)
		}
	}
	f.allowedWorkers = parsed
	f.failRevokedComputeRPCsLocked()
	f.publishPeerDirSnapshotLocked()
	return nil
}

// IsAllowedWorker verifies fail-closed that peerNumber is in NECTERE_COMLINK_ALLOWED_WORKERS
// (or NECTERE_COMLINK_ALLOWED_PARENTS when mutually peered) and satisfies any key pin.
func (f *PeerSessions) IsAllowedWorker(peerNumber, peerPubID string) bool {
	if f == nil || !numberBase36Regex.MatchString(peerNumber) {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	wkPin, inWorkers := f.allowedWorkers[peerNumber]
	pPin, inParents := f.allowedParents[peerNumber]
	if !inWorkers && !inParents {
		return false
	}
	for _, pin := range []string{wkPin, pPin} {
		if pin == "" {
			continue
		}
		if c := f.circuits[peerNumber]; c != nil {
			if !c.helloVerified || c.peerPubID != pin {
				return false
			}
		} else if peerPubID != pin {
			return false
		}
		if peerPubID != "" && peerPubID != pin {
			return false
		}
	}
	return true
}

// SetInboundHooks installs Wave-3 InboundDaemonHandler callbacks.
func (f *PeerSessions) SetInboundHooks(h FederationHooks) {
	f.mu.Lock()
	f.hooks = h
	f.mu.Unlock()
}

// SetOnTaskProgress installs or clears the OpTaskProgress callback without
// replacing other installed FederationHooks.
func (f *PeerSessions) SetOnTaskProgress(fn func(ctx context.Context, meta InboundMessageContext, progress RemoteTaskProgress)) {
	if f == nil {
		return
	}
	f.mu.Lock()
	f.hooks.OnTaskProgress = fn
	f.mu.Unlock()
}

// SetLocalCapacityProvider configures the callback supplying live local HostCapacity.
func (f *PeerSessions) SetLocalCapacityProvider(fn func() HostCapacity) {
	f.mu.lockInternal()
	f.localCapacityFn = fn
	f.publishPeerDirSnapshotLocked()
	f.mu.unlockInternal()
}

// StatePath returns the configured federation state path safely.
func (f *PeerSessions) StatePath() string {
	if f == nil || f.persistence == nil {
		return ""
	}
	return f.persistence.statePath()
}

// SwapClient atomically replaces the underlying handset Client after reconnect,
// invalidating any circuits, verified calls, quotes, and pending compute RPCs
// bound to the previous client so ComputeCall/ComputeQuote/ComputeRPC never pair
// the replacement client with an old client's call ID.
func (f *PeerSessions) SwapClient(client *Client) {
	f.mu.lockInternal()
	if f.client != nil && f.client != client {
		f.callToPeer = make(map[string]string)
		now := time.Now().UTC()
		for peerNum, c := range f.circuits {
			if c.state == CircuitClosed {
				continue
			}
			if c.helloTimer != nil {
				c.helloTimer.Stop()
				c.helloTimer = nil
			}
			if c.redialCancel != nil {
				c.redialCancel()
				c.redialCancel = nil
			}
			c.redialing = false
			c.callID = ""
			c.bulkCallID = ""
			c.bulkInbound = false
			c.bulkConfirmed = false
			_ = f.clearAllDataLanesLocked(c)
			resetHandshakeStateLocked(c)
			f.invalidateSyncedCommitsForPeer(peerNum)
			c.state = CircuitReconnecting
			if c.disconnectedAt.IsZero() {
				c.disconnectedAt = now
			}
			c.lastDropReason = disconnectReasonDisconnected
		}
		f.failPendingComputeRPCsLocked("", "", ErrComputeCircuitClosed)
		f.failPendingMidTaskTapers("", "circuit_closed")
	}
	f.client = client
	f.publishPeerDirSnapshotLocked()
	f.mu.unlockInternal()
}

// StartBackground launches the periodic 15s host_heartbeat, remoteLeaseTimeout reaper,
// and chunk TTL sweeper goroutine.
func (f *PeerSessions) StartBackground(parent context.Context) {
	if f.InitializationError() != nil {
		return
	}
	f.mu.Lock()
	if f.bgCancel != nil {
		f.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	f.bgCancel = cancel
	f.bgDone = done
	hbInterval := f.heartbeatInterval
	wsInterval := f.workspaceAnnounceInterval
	if wsInterval <= 0 {
		wsInterval = DefaultWorkspaceAnnounceInterval
	}
	f.mu.Unlock()

	go func() {
		defer close(done)
		hbTicker := time.NewTicker(hbInterval)
		reapTicker := time.NewTicker(min(hbInterval, 30*time.Second))
		wsTicker := time.NewTicker(wsInterval)
		defer hbTicker.Stop()
		defer reapTicker.Stop()
		defer wsTicker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-hbTicker.C:
				f.SendHeartbeats(ctx)
			case <-wsTicker.C:
				f.RefreshWorkspaceAnnounces(ctx)
			case <-reapTicker.C:
				f.ReapExpiredRemoteLeases(time.Now())
				if f.reassembler != nil {
					f.reassembler.EvictExpired()
				}
				f.evictStaleTransfers()
			}
		}
	}()
}

// Close stops background goroutines, redialers, timers, and cleans up temp reassembly files.
func (f *PeerSessions) Close() {
	if f == nil {
		return
	}
	f.mu.lockInternal()
	f.closed = true
	cancel := f.bgCancel
	done := f.bgDone
	f.bgCancel = nil
	f.bgDone = nil
	asyncCancel := f.asyncInboundCancel
	f.asyncInboundCancel = nil
	var dialDoneChans []chan struct{}
	for _, c := range f.circuits {
		f.clearAllDataLanesLocked(c)
		if c.helloTimer != nil {
			c.helloTimer.Stop()
			c.helloTimer = nil
		}
		if c.redialCancel != nil {
			c.redialCancel()
			c.redialCancel = nil
		}
		c.redialing = false
		c.dialing = false
		if c.dialDone != nil {
			dialDoneChans = append(dialDoneChans, c.dialDone)
			c.dialDone = nil
		}
	}
	f.failPendingComputeRPCsLocked("", "", ErrComputeCircuitClosed)
	f.failPendingMidTaskTapers("", "circuit_closed")
	f.publishPeerDirSnapshotLocked()
	f.mu.unlockInternal()
	f.closeTaskBatches()
	for _, ch := range dialDoneChans {
		close(ch)
	}
	if cancel != nil {
		cancel()
	}
	if asyncCancel != nil {
		asyncCancel()
	}
	if done != nil {
		<-done
	}
	f.redialWG.Wait()
	if f.reassembler != nil {
		f.reassembler.Close()
	}
	f.persistence.Close()
}

func (f *PeerSessions) localCapacityLocked() HostCapacity {
	return buildLocalCapacitySnapshot(f.localCapacityFn, f.hostLabel, f.isDualLaneEnabledLocked())
}

// PeerSupportsAgreementV3 reports whether peerNumber is online and advertised comlink-agreement-v3 / v3.0.0.
func (f *PeerSessions) PeerSupportsAgreementV3(peerNumber string) bool {
	snap, ok := f.CircuitInfo(peerNumber)
	if !ok {
		return false
	}
	return snap.State == CircuitOnline && snap.HelloVerified && snap.SupportsAgreementV3()
}

// CircuitInfo returns a point-in-time snapshot of the circuit for peerNumber.
func (f *PeerSessions) CircuitInfo(peerNumber string) (CircuitSnapshot, bool) {
	if f == nil {
		return CircuitSnapshot{}, false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.circuits[peerNumber]
	if c == nil {
		return CircuitSnapshot{}, false
	}
	streams := make([]string, 0, len(c.streams))
	for k := range c.streams {
		streams = append(streams, k.SwarmID+":"+k.MemberName)
	}
	sort.Strings(streams)
	nexVer := strings.TrimSpace(c.peerNexumVersion)
	if nexVer == "" {
		nexVer = strings.TrimSpace(c.capacity.NexumVersion)
	}
	agreeProto := strings.TrimSpace(c.peerAgreementProtocol)
	if agreeProto == "" {
		agreeProto = strings.TrimSpace(c.capacity.AgreementProtocol)
	}
	caps := mergeCapabilities(c.peerCapabilities, c.capacity.Capabilities)
	dataLaneCnt := 0
	for _, dl := range c.dataLanes {
		if dl != nil && dl.answered && dl.confirmed {
			dataLaneCnt++
		}
	}
	return CircuitSnapshot{
		PeerNumber:        c.peerNumber,
		CallID:            c.callID,
		BulkCallID:        c.bulkCallID,
		DataLaneCount:     dataLaneCnt,
		State:             c.state,
		ProtoVersion:      c.protoVersion,
		PeerPubID:         c.peerPubID,
		HelloVerified:     c.helloVerified,
		Inbound:           c.inbound,
		StreamCount:       len(c.streams),
		QueuedCount:       len(c.queuedOutbound),
		NexumVersion:      nexVer,
		AgreementProtocol: agreeProto,
		Capabilities:      caps,
		Capacity:          f.sanitizedHostCapacityLocked(c, f.computeNow()),
		ActiveStreams:     streams,
	}, true
}

// RegisterRemoteMember resolves the peer number and attaches a virtual (swarmID, memberName)
// stream onto the multiplexed hostCircuit for that peer (reusing a single E2EE callID across
// arbitrary concurrent workers/verifiers on v2 peers, while refusing >1 stream on v1 peers).
func (f *PeerSessions) RegisterRemoteMember(ctx context.Context, swarmID string, mem *swarm.MemberRecord) (string, error) {
	if f == nil {
		return "", errors.New("comlink federation bridge unavailable")
	}
	if err := f.InitializationError(); err != nil {
		return "", err
	}
	f.mu.Lock()
	client := f.client
	f.mu.Unlock()
	if client == nil {
		return "", errors.New("comlink federation bridge unavailable")
	}
	if mem == nil || strings.TrimSpace(mem.ComlinkPeer) == "" {
		return "", errors.New("comlink_peer is required")
	}
	peerNum, err := client.ResolvePeerNumber(ctx, mem.ComlinkPeer)
	if err != nil {
		return "", err
	}

	normMem := normalizeMember(mem.Name)
	sk := streamKey{SwarmID: swarmID, MemberName: normMem}
	mk := memberKey(swarmID, mem.Name)

	// Fast-path: reuse existing live hostCircuit for peerNum!
	f.mu.Lock()
	for {
		if f.closed {
			f.mu.Unlock()
			return "", errors.New("comlink federation bridge closed")
		}
		existing := f.circuits[peerNum]
		if existing == nil || existing.state == CircuitClosed {
			break
		}
		if existing.dialing && existing.dialDone != nil && existing.callID == "" {
			waitCh := existing.dialDone
			f.mu.Unlock()
			select {
			case <-waitCh:
				f.mu.Lock()
				continue
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		_, alreadyStream := existing.streams[sk]
		if existing.protoVersion == ComlinkProtoV1 && !alreadyStream && len(existing.streams) >= 1 {
			f.mu.Unlock()
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrV1MultiplexUnsupported)
			return "", fmt.Errorf("%w: peer %.16s already hosts %d v1 stream", ErrV1MultiplexUnsupported, peerNum, len(existing.streams))
		}
		existing.streams[sk] = &virtualStream{
			SwarmID:      swarmID,
			MemberName:   normMem,
			Role:         mem.Role,
			RegisteredAt: time.Now().UTC(),
		}
		if !alreadyStream {
			f.reserveVirtualSlotLocked(peerNum, swarmID+":"+normMem, time.Now().UTC())
		}
		if f.authorizedStreams[peerNum] == nil {
			f.authorizedStreams[peerNum] = make(map[streamKey]struct{})
		}
		f.authorizedStreams[peerNum][sk] = struct{}{}
		f.memberToPeer[mk] = peerNum
		callID := existing.callID
		snap, seq := f.buildPersistSnapshotLocked()
		f.mu.Unlock()
		f.persistSnapshot(snap, seq)
		return callID, nil
	}
	f.mu.Unlock()

	// No existing circuit for peerNum: verify presence and dial a single host circuit.
	online, err := client.Whois(ctx, peerNum)
	if err != nil {
		return "", fmt.Errorf("whois %q: %w", mem.ComlinkPeer, err)
	}
	if !online {
		return "", fmt.Errorf("remote comlink peer %q is offline", mem.ComlinkPeer)
	}

	now := time.Now().UTC()
	var dialDone chan struct{}
	var c *hostCircuit
	f.mu.Lock()
	for {
		if f.closed {
			f.mu.Unlock()
			return "", errors.New("comlink federation bridge closed")
		}
		existing := f.circuits[peerNum]
		if existing == nil || existing.state == CircuitClosed {
			dialDone = make(chan struct{})
			c = &hostCircuit{
				peerNumber:   peerNum,
				peerSpec:     strings.TrimSpace(mem.ComlinkPeer),
				state:        CircuitDialing,
				dialing:      true,
				dialDone:     dialDone,
				streams:      map[streamKey]*virtualStream{sk: {SwarmID: swarmID, MemberName: normMem, Role: mem.Role, RegisteredAt: now}},
				protocols:    make(map[string]string),
				lastActivity: now,
			}
			f.circuits[peerNum] = c
			f.memberToPeer[mk] = peerNum
			if f.authorizedStreams[peerNum] == nil {
				f.authorizedStreams[peerNum] = make(map[streamKey]struct{})
			}
			f.authorizedStreams[peerNum][sk] = struct{}{}
			f.reserveVirtualSlotLocked(peerNum, swarmID+":"+normMem, now)
			f.mu.Unlock()
			break
		}
		if existing.dialing && existing.dialDone != nil && existing.callID == "" {
			waitCh := existing.dialDone
			f.mu.Unlock()
			select {
			case <-waitCh:
				f.mu.Lock()
				continue
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		_, alreadyStream := existing.streams[sk]
		if existing.protoVersion == ComlinkProtoV1 && !alreadyStream && len(existing.streams) >= 1 {
			f.mu.Unlock()
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrV1MultiplexUnsupported)
			return "", fmt.Errorf("%w: peer %.16s already hosts %d v1 stream", ErrV1MultiplexUnsupported, peerNum, len(existing.streams))
		}
		existing.streams[sk] = &virtualStream{SwarmID: swarmID, MemberName: normMem, Role: mem.Role, RegisteredAt: now}
		if !alreadyStream {
			f.reserveVirtualSlotLocked(peerNum, swarmID+":"+normMem, now)
		}
		if f.authorizedStreams[peerNum] == nil {
			f.authorizedStreams[peerNum] = make(map[streamKey]struct{})
		}
		f.authorizedStreams[peerNum][sk] = struct{}{}
		f.memberToPeer[mk] = peerNum
		existingCall := existing.callID
		snap, seq := f.buildPersistSnapshotLocked()
		f.mu.Unlock()
		f.persistSnapshot(snap, seq)
		return existingCall, nil
	}

	callID, err := client.Dial(ctx, peerNum)
	f.mu.Lock()
	c.dialing = false
	var closeDialDone chan struct{}
	if c.dialDone == dialDone {
		c.dialDone = nil
		closeDialDone = dialDone
	}
	if err != nil {
		if cur := f.circuits[peerNum]; cur == c && cur.callID == "" {
			delete(cur.streams, sk)
			if authSet := f.authorizedStreams[peerNum]; authSet != nil {
				delete(authSet, sk)
				if len(authSet) == 0 {
					delete(f.authorizedStreams, peerNum)
				}
			}
			if f.memberToPeer[mk] == peerNum {
				delete(f.memberToPeer, mk)
			}
			if len(cur.streams) == 0 && !cur.inbound && !f.isWorkspacePeerLocked(peerNum) {
				cur.state = CircuitClosed
				delete(f.circuits, peerNum)
			}
		}
		f.mu.Unlock()
		if closeDialDone != nil {
			close(closeDialDone)
		}
		return "", fmt.Errorf("dial remote comlink peer %q: %w", mem.ComlinkPeer, err)
	}

	// If an inbound glare/ring replaced c on f.circuits[peerNum] while Dial was in flight, attach sk there.
	if cur := f.circuits[peerNum]; cur != c {
		if cur != nil && cur.state != CircuitClosed {
			_, alreadyStream := cur.streams[sk]
			if cur.protoVersion == ComlinkProtoV1 && !alreadyStream && len(cur.streams) >= 1 {
				f.mu.Unlock()
				if closeDialDone != nil {
					close(closeDialDone)
				}
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrV1MultiplexUnsupported)
				_ = client.Hangup(ctx, callID)
				return "", fmt.Errorf("%w: peer %.16s already hosts %d v1 stream", ErrV1MultiplexUnsupported, peerNum, len(cur.streams))
			}
			cur.streams[sk] = &virtualStream{SwarmID: swarmID, MemberName: normMem, Role: mem.Role, RegisteredAt: now}
			if f.authorizedStreams[peerNum] == nil {
				f.authorizedStreams[peerNum] = make(map[streamKey]struct{})
			}
			f.authorizedStreams[peerNum][sk] = struct{}{}
			f.memberToPeer[mk] = peerNum
			existingCall := cur.callID
			snap, seq := f.buildPersistSnapshotLocked()
			f.mu.Unlock()
			if closeDialDone != nil {
				close(closeDialDone)
			}
			f.persistSnapshot(snap, seq)
			if existingCall != callID {
				_ = client.Hangup(ctx, callID)
			}
			return existingCall, nil
		}
		f.mu.Unlock()
		if closeDialDone != nil {
			close(closeDialDone)
		}
		_ = client.Hangup(ctx, callID)
		return "", fmt.Errorf("comlinkbridge: circuit closed during dial for %q", mem.ComlinkPeer)
	}

	var duplicateCallToHangup string
	if c.callID == "" {
		c.callID = callID
		f.callToPeer[callID] = peerNum
	} else if c.callID != callID {
		duplicateCallToHangup = callID
		callID = c.callID
	}
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	if closeDialDone != nil {
		close(closeDialDone)
	}
	if duplicateCallToHangup != "" {
		_ = client.Hangup(ctx, duplicateCallToHangup)
	}
	f.persistSnapshot(snap, seq)
	return callID, nil
}

// PeerCapacity returns the latest advertised HostCapacity for peerNumber, if known.
func (f *PeerSessions) PeerCapacity(peerNumber string) (HostCapacity, bool) {
	if f == nil || strings.TrimSpace(peerNumber) == "" {
		return HostCapacity{}, false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.circuits[strings.TrimSpace(peerNumber)]
	if c == nil {
		return HostCapacity{}, false
	}
	return f.sanitizedHostCapacityLocked(c, f.computeNow()), true
}

func (f *PeerSessions) lookupRemoteCancelPeerLocked(swarmID, normMem, taskName string, gen uint64) string {
	if swarmID != "" && normMem != "" {
		if p := strings.TrimSpace(f.memberToPeer[memberKey(swarmID, normMem)]); p != "" {
			return p
		}
	}
	if peer := f.operations.dispatchPeer(swarmID, normMem, taskName, gen); peer != "" {
		return peer
	}

	if swarmID != "" && normMem != "" {
		sk := streamKey{SwarmID: swarmID, MemberName: normMem}
		for peerNum, c := range f.circuits {
			if c != nil && c.streams[sk] != nil {
				return peerNum
			}
		}
	}
	return ""
}

// CancelRemoteTask implements swarm.RemoteTaskCanceler by transmitting OpTaskCancel
// over the resolved remote peer's active control call (returning nil as a clean no-op
// when the peer, circuit, or control call is unavailable).
func (f *PeerSessions) CancelRemoteTask(ctx context.Context, req swarm.RemoteTaskCancelRequest) (retErr error) {
	if f == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	swarmID := strings.TrimSpace(req.SwarmID)
	normMem := normalizeMember(req.MemberName)
	taskName := strings.TrimSpace(req.TaskName)
	convID := strings.TrimSpace(req.ConvID)
	if (swarmID == "" || normMem == "") && strings.HasPrefix(convID, "comlink:") {
		parts := strings.SplitN(strings.TrimPrefix(convID, "comlink:"), ":", 2)
		if len(parts) == 2 {
			if swarmID == "" {
				swarmID = strings.TrimSpace(parts[0])
			}
			if normMem == "" {
				normMem = normalizeMember(parts[1])
			}
		}
	}

	if f.HasUnresolvedRemoteOperation(swarmID, normMem, taskName, req.Generation) {
		defer func() {
			retErr = unknownRemote(swarmID+"/"+taskName, errors.Join(retErr, errors.New("cancellation is not verified remote completion")))
		}()
	}
	rawPeer := strings.TrimSpace(req.Peer)
	var peerNum string

	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	client := f.client
	if rawPeer != "" {
		if c := f.circuits[rawPeer]; c != nil {
			peerNum = rawPeer
		}
	}
	f.mu.Unlock()

	if peerNum == "" && rawPeer != "" && client != nil && !numberBase36Regex.MatchString(rawPeer) {
		if resolved, err := client.ResolvePeerNumber(ctx, rawPeer); err == nil && strings.TrimSpace(resolved) != "" {
			peerNum = strings.TrimSpace(resolved)
		}
	}

	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	client = f.client
	if peerNum == "" && (rawPeer == "" || !numberBase36Regex.MatchString(rawPeer)) {
		peerNum = f.lookupRemoteCancelPeerLocked(swarmID, normMem, taskName, req.Generation)
	}
	if peerNum == "" || client == nil {
		f.mu.Unlock()
		return nil
	}
	c := f.circuits[peerNum]
	if c == nil || !c.answered || c.state != CircuitOnline || c.callID == "" {
		f.mu.Unlock()
		return nil
	}
	callID := c.callID
	protoVer := c.protoVersion
	if protoVer == 0 {
		protoVer = ComlinkProtoV2
	}
	f.mu.Unlock()

	op := remoteOpMessage{
		NectereOp:    OpTaskCancel,
		ProtoVersion: protoVer,
		MsgID:        newMsgID(),
		SwarmID:      swarmID,
		MemberName:   normMem,
		TaskName:     taskName,
		Generation:   req.Generation,
		ConvID:       convID,
		Dissenter:    strings.TrimSpace(req.Dissenter),
		Reason:       strings.TrimSpace(req.Reason),
	}
	op, payload, err := f.prepareDurableOutbound(peerNum, op)
	if err != nil {
		return err
	}
	return f.sendFrameOrQueue(ctx, peerNum, callID, op, payload)
}

// CloseRemoteMember detaches a single virtual (swarmID, memberName) stream from its hostCircuit,
// hanging up the underlying E2EE call only when the last stream on that peer closes.
func (f *PeerSessions) CloseRemoteMember(ctx context.Context, swarmID string, mem *swarm.MemberRecord) error {
	if f == nil || mem == nil {
		return nil
	}
	normMem := normalizeMember(mem.Name)
	if f.HasUnresolvedRemoteOperation(swarmID, normMem, "", 0) {
		return unknownRemote(swarmID+"/"+normMem, errors.New("remote member has unreconciled operations"))
	}
	sk := streamKey{SwarmID: swarmID, MemberName: normMem}
	mk := memberKey(swarmID, mem.Name)

	f.mu.Lock()
	client := f.client
	peerNum := f.memberToPeer[mk]
	delete(f.memberToPeer, mk)

	var hangupCallID string
	var hangupBulkCallID string
	var hangupDataCalls []string
	if peerNum != "" {
		if authSet := f.authorizedStreams[peerNum]; authSet != nil {
			delete(authSet, sk)
			if len(authSet) == 0 {
				delete(f.authorizedStreams, peerNum)
			}
		}
		f.operations.removeMemberDispatches(swarmID, normMem)
		if c := f.circuits[peerNum]; c != nil {
			delete(c.streams, sk)
			if len(c.streams) == 0 && !c.inbound && !f.isWorkspacePeerLocked(peerNum) {
				c.state = CircuitClosed
				if c.helloTimer != nil {
					c.helloTimer.Stop()
					c.helloTimer = nil
				}
				if c.redialCancel != nil {
					c.redialCancel()
					c.redialCancel = nil
				}
				c.redialing = false
				hangupCallID = c.callID
				if c.callID != "" {
					delete(f.callToPeer, c.callID)
				}
				hangupBulkCallID = c.bulkCallID
				if c.bulkCallID != "" {
					delete(f.callToPeer, c.bulkCallID)
					c.bulkCallID = ""
					c.bulkInbound = false
					c.bulkAnswered = false
					c.bulkConfirmed = false
					closeBulkAnswerChLocked(c)
				}
				hangupDataCalls = f.clearAllDataLanesLocked(c)
				delete(f.circuits, peerNum)
			}
		}
	}
	if hangupCallID != "" {
		f.failPendingComputeRPCsLocked(peerNum, hangupCallID, ErrComputeCircuitClosed)
	}
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	f.persistSnapshot(snap, seq)

	if hangupCallID != "" && client != nil {
		_ = client.Hangup(ctx, hangupCallID)
	}
	if hangupBulkCallID != "" && client != nil {
		_ = client.Hangup(ctx, hangupBulkCallID)
	}
	if client != nil {
		for _, dc := range hangupDataCalls {
			_ = client.Hangup(ctx, dc)
		}
	}
	return nil
}

// shouldKeepOutboundOnGlareLocked reports whether an active outbound circuit to peerNum
// wins simultaneous-dial glare over inboundCallID (deterministic tie-break: selfNumber < peerNum).
func (f *PeerSessions) shouldKeepOutboundOnGlareLocked(existing *hostCircuit, peerNum, inboundCallID string) bool {
	return existing != nil &&
		!existing.inbound &&
		existing.callID != "" &&
		existing.callID != inboundCallID &&
		(existing.state == CircuitDialing || existing.state == CircuitHandshaking || existing.state == CircuitOnline) &&
		f.selfNumber != "" &&
		f.selfNumber < peerNum
}

// canAcceptInboundBulkLaneLocked reports whether an inbound ring from an already
// online, Ed25519-verified v2 peer should be bound as the secondary DualLane bulk
// lane without disturbing the primary control circuit.
func (f *PeerSessions) canAcceptInboundBulkLaneLocked(c *hostCircuit, inboundCallID string) bool {
	if !(f.isDualLaneEnabledLocked() &&
		c != nil &&
		c.state == CircuitOnline &&
		c.protoVersion == ComlinkProtoV2 &&
		c.helloVerified &&
		c.callID != "" &&
		c.callID != inboundCallID) {
		return false
	}
	if c.bulkCallID != "" && c.bulkCallID != inboundCallID && capabilitySliceContains(c.peerCapabilities, ComlinkCapDataLanes) {
		if c.bulkInbound || c.bulkConfirmed || f.desiredDataLaneCountLocked() > 0 {
			return false
		}
	}
	return true
}

// shouldKeepOutboundBulkOnGlareLocked resolves simultaneous DualLane bulk dials:
// lower selfNumber keeps its outbound bulk lane and rejects the duplicate inbound bulk ring.
func (f *PeerSessions) shouldKeepOutboundBulkOnGlareLocked(c *hostCircuit, peerNum, inboundCallID string) bool {
	return c != nil &&
		(c.bulkDialing || (c.bulkCallID != "" && !c.bulkInbound && c.bulkCallID != inboundCallID)) &&
		f.selfNumber != "" &&
		f.selfNumber < peerNum
}

func (f *PeerSessions) startHelloTimerLocked(c *hostCircuit, expectedCallID string) {
	peerNum := c.peerNumber
	timeout := f.helloTimeout
	c.helloTimer = time.AfterFunc(timeout, func() {
		f.onHelloTimeout(peerNum, expectedCallID)
	})
}

func (f *PeerSessions) onHelloTimeout(peerNum, expectedCallID string) {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return
	}
	c := f.circuits[peerNum]
	if c == nil || c.callID != expectedCallID || c.protoVersion != 0 || !c.answered {
		f.mu.Unlock()
		return
	}
	client := f.client

	// On inbound circuits, refuse v1 fallback if peer is not in allowedParents
	// (workspace-only peers strictly require v2) OR has an Ed25519 key pin in either allowlist
	// (legacy v1 cannot prove Ed25519 ownership).
	if c.inbound {
		pin, allowed := f.allowedParents[peerNum]
		wkPin := f.allowedWorkers[peerNum]
		wsPin := f.workspacePeers[peerNum]
		if !allowed || pin != "" || wsPin != "" || wkPin != "" {
			if c.bulkCallID != "" {
				delete(f.callToPeer, c.bulkCallID)
				c.bulkCallID = ""
				c.bulkInbound = false
				c.bulkConfirmed = false
			}
			_ = f.clearAllDataLanesLocked(c)
			c.state = CircuitClosed
			delete(f.callToPeer, expectedCallID)
			delete(f.circuits, peerNum)
			f.failPendingComputeRPCsLocked(peerNum, expectedCallID, ErrComputeCircuitClosed)
			snap, seq := f.buildPersistSnapshotLocked()
			f.mu.Unlock()
			if !allowed {
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
			} else {
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
			}
			telemetry.Default().Comlink.ObserveDisconnect(disconnectReasonHelloTimeout)
			f.persistSnapshot(snap, seq)
			log.Printf("[comlinkbridge/federation] rejected v1 fallback for inbound peer %.16s (allowed=%v pinned=%v)", peerNum, allowed, pin != "" || wsPin != "")
			if client != nil {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = client.Hangup(ctx, expectedCallID)
				cancel()
			}
			return
		}
	}

	if c.bulkCallID != "" {
		delete(f.callToPeer, c.bulkCallID)
		c.bulkCallID = ""
		c.bulkInbound = false
		c.bulkAnswered = false
		c.bulkConfirmed = false
		closeBulkAnswerChLocked(c)
	}
	_ = f.clearAllDataLanesLocked(c)
	c.protoVersion = ComlinkProtoV1
	c.state = CircuitOnline
	c.disconnectedAt = time.Time{}
	c.helloTimer = nil

	// If >1 streams registered optimistically during the 2s handshake window, keep ONLY the
	// earliest stream by RegisteredAt, evict all others (refusing v1 multiplexing per Plan L727),
	// drop their queued frames & active dispatches, and notify hooks.OnLeaseExpired.
	evictedStreams := make(map[streamKey]struct{})
	var expiredLeases []RemoteDispatchRecord
	if len(c.streams) > 1 {
		ordered := make([]*virtualStream, 0, len(c.streams))
		for _, st := range c.streams {
			ordered = append(ordered, st)
		}
		sort.Slice(ordered, func(i, j int) bool {
			if !ordered[i].RegisteredAt.Equal(ordered[j].RegisteredAt) {
				return ordered[i].RegisteredAt.Before(ordered[j].RegisteredAt)
			}
			if ordered[i].SwarmID != ordered[j].SwarmID {
				return ordered[i].SwarmID < ordered[j].SwarmID
			}
			return ordered[i].MemberName < ordered[j].MemberName
		})
		for _, st := range ordered[1:] {
			ek := streamKey{SwarmID: st.SwarmID, MemberName: st.MemberName}
			evictedStreams[ek] = struct{}{}
			delete(c.streams, ek)
			if authSet := f.authorizedStreams[peerNum]; authSet != nil {
				delete(authSet, ek)
			}
			delete(f.memberToPeer, memberKey(ek.SwarmID, ek.MemberName))
			log.Printf("[comlinkbridge/federation] %v: evicted extra stream (%s, %s) on v1 fallback peer %.16s",
				ErrV1MultiplexUnsupported, ek.SwarmID, ek.MemberName, peerNum)
		}
		expiredLeases = append(expiredLeases, f.operations.removeStreamDispatches(peerNum, evictedStreams)...)
	}

	var flushNow []queuedOutbound
	for _, q := range c.queuedOutbound {
		// Drop v2-only ops and frames targeting evicted streams on v1 circuits.
		switch q.Op {
		case OpChildSwarmDispatch, OpChildSwarmPrune, OpChildRollupReturn, OpBlackboardPromote,
			OpTaskProgress, OpMidTaskTaper, OpMidTaskTaperAck,
			OpWorkspaceAnnounce, OpWorkspaceLeaseDelta, OpWorkspaceMessage, OpWorkspaceBlackboard,
			OpWorkspaceDigest, OpWorkspaceDigestReq:
			continue
		}
		if len(evictedStreams) > 0 && (q.SwarmID != "" || q.MemberName != "") {
			if _, dropped := evictedStreams[streamKey{SwarmID: q.SwarmID, MemberName: normalizeMember(q.MemberName)}]; dropped {
				continue
			}
		}
		flushNow = append(flushNow, q)
	}
	c.queuedOutbound = nil
	onLeaseExpired := f.hooks.OnLeaseExpired
	snap, seq := f.buildPersistSnapshotLocked()
	evictedCount := len(evictedStreams)
	f.mu.Unlock()

	for i := 0; i < evictedCount; i++ {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrV1MultiplexUnsupported)
	}
	f.persistSnapshot(snap, seq)
	log.Printf("[comlinkbridge/federation] host_hello timeout (%s) for peer %.16s; pinned protoVersion=1 (no multiplexing)", f.helloTimeout, peerNum)
	for _, rec := range expiredLeases {
		if onLeaseExpired != nil {
			onLeaseExpired(rec)
		}
	}
	if client != nil && len(flushNow) > 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		f.flushQueuedItems(ctx, client, peerNum, expectedCallID, flushNow)
		cancel()
	}
}

func (f *PeerSessions) snapshotLocalCapacityOutsideLock() HostCapacity {
	if f == nil {
		return HostCapacity{}
	}
	snap := f.loadPeerDirSnapshot()
	if snap == nil {
		return HostCapacity{}
	}
	return buildLocalCapacitySnapshot(snap.localCapFn, snap.hostLabel, snap.dualLane)
}

func (f *PeerSessions) buildSignedHelloLocked(peerNum, nonce, echoNonce string) []byte {
	return f.buildSignedHelloWithCapLocked(peerNum, nonce, echoNonce, f.localCapacityLocked())
}

func (f *PeerSessions) buildSignedHelloWithCapLocked(peerNum, nonce, echoNonce string, baseCap HostCapacity) []byte {
	capInfo := cloneHostCapacity(baseCap)
	capInfo.ComputeQuote = nil
	_, acceptsSelf := f.allowedParents[peerNum]
	capInfo.AcceptsSelf = acceptsSelf
	signPayload := signedHelloPayload{
		SenderNumber: f.selfNumber,
		PeerNumber:   peerNum,
		Nonce:        nonce,
		EchoNonce:    echoNonce,
		ProtoVersion: ComlinkProtoV2,
	}
	var sig []byte
	if len(f.daemonID.Signing) > 0 {
		sig = nex.Sign(f.daemonID, helloSignDomain, signPayload)
	}
	pubCopy := f.daemonPub
	msg := remoteOpMessage{
		NectereOp:         OpHostHello,
		ProtoVersion:      ComlinkProtoV2,
		MsgID:             newMsgID(),
		DaemonPub:         &pubCopy,
		HelloNonce:        nonce,
		EchoNonce:         echoNonce,
		HelloSig:          sig,
		TargetNumber:      peerNum,
		Capacity:          &capInfo,
		NexumVersion:      NexumProtocolVersion,
		AgreementProtocol: ComlinkAgreementV3,
		Capabilities:      DefaultFederationCapabilities(),
		DualLane:          f.isDualLaneEnabledLocked(),
		AcceptsSelf:       &acceptsSelf,
	}
	raw, _ := json.Marshal(msg)
	return raw
}

// MarkAllReconnecting transitions all active circuits to CircuitReconnecting on
// handset disconnect instead of wiping persisted circuit metadata.
func (f *PeerSessions) MarkAllReconnecting() {
	if f == nil {
		return
	}
	var offlineWSPeers []string
	var onWSOffline func(string)
	f.mu.Lock()
	f.callToPeer = make(map[string]string)
	onWSOffline = f.hooks.OnWorkspacePeerOffline
	for peerNum, c := range f.circuits {
		if c.state == CircuitClosed {
			continue
		}
		if f.isWorkspacePeerLocked(peerNum) {
			offlineWSPeers = append(offlineWSPeers, peerNum)
		}
		if c.helloTimer != nil {
			c.helloTimer.Stop()
			c.helloTimer = nil
		}
		if c.redialCancel != nil {
			c.redialCancel()
			c.redialCancel = nil
		}
		c.redialing = false
		c.callID = ""
		c.bulkCallID = ""
		c.bulkInbound = false
		c.bulkConfirmed = false
		_ = f.clearAllDataLanesLocked(c)
		resetHandshakeStateLocked(c)
		f.invalidateSyncedCommitsForPeer(peerNum)
		c.state = CircuitReconnecting
		if c.disconnectedAt.IsZero() {
			c.disconnectedAt = time.Now().UTC()
		}
		c.lastDropReason = disconnectReasonDisconnected
	}
	f.failPendingComputeRPCsLocked("", "", ErrComputeCircuitClosed)
	f.failPendingMidTaskTapers("", "circuit_closed")
	f.publishPeerDirSnapshotLocked()
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	if onWSOffline != nil {
		for _, p := range offlineWSPeers {
			onWSOffline(p)
		}
	}
	if f.reassembler != nil {
		f.reassembler.MarkAllResumed()
	}
	f.outboundTransfers.MarkAllResumed()
	f.persistSnapshot(snap, seq)
}

// TriggerRedialAll launches exponential-backoff redial loops for every outbound
// circuit currently in CircuitReconnecting state (e.g. after daemon restart or client swap)
// and auto-dials all configured NECTERE_COMLINK_WORKSPACE_PEERS.
func (f *PeerSessions) TriggerRedialAll() {
	if f == nil {
		return
	}
	f.mu.Lock()
	if f.closed || f.client == nil {
		f.mu.Unlock()
		return
	}
	now := time.Now().UTC()
	for _, peerMap := range []map[string]string{f.workspacePeers, f.allowedWorkers} {
		for peerNum := range peerMap {
			if peerNum == "" || (f.selfNumber != "" && peerNum == f.selfNumber) {
				continue
			}
			if _, exists := f.circuits[peerNum]; !exists {
				f.circuits[peerNum] = &hostCircuit{
					peerNumber:     peerNum,
					peerSpec:       peerNum,
					state:          CircuitReconnecting,
					streams:        make(map[streamKey]*virtualStream),
					protocols:      make(map[string]string),
					lastActivity:   now,
					disconnectedAt: now,
					lastDropReason: redialReasonRestored,
				}
			}
		}
	}
	for peerNum, c := range f.circuits {
		if c.state == CircuitReconnecting && (!c.inbound || f.isWorkspacePeerLocked(peerNum) || f.hasAllowedWorkerLocked(peerNum)) && !c.redialing {
			f.startRedialLocked(c)
		}
	}
	f.mu.Unlock()
}

func (f *PeerSessions) startRedialLocked(c *hostCircuit) {
	if c.redialCancel != nil {
		c.redialCancel()
	}
	rCtx, cancel := context.WithCancel(context.Background())
	c.redialCancel = cancel
	c.redialing = true
	peerNum := c.peerNumber
	dropReason := normalizeRedialReason(c.lastDropReason)
	baseDelay := f.redialBaseDelay
	maxDelay := f.redialMaxDelay
	// Both compute endpoints redial a lost circuit. Give the peer that
	// wins the existing simultaneous-dial tie-break the first attempt.
	// Otherwise both handsets can answer before either outbound call is
	// recorded, leaving the peers on different control calls.
	if f.isComputePeerLocked(peerNum) && f.selfNumber > peerNum && baseDelay <= maxDelay/2 {
		baseDelay *= 2
	}

	f.redialWG.Add(1)
	go func() {
		defer f.redialWG.Done()
		delay := baseDelay
		for {
			wait := jitterDuration(delay)
			timer := time.NewTimer(wait)
			select {
			case <-rCtx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}

			f.mu.Lock()
			if f.closed {
				f.mu.Unlock()
				return
			}
			cur := f.circuits[peerNum]
			client := f.client
			if cur == nil || cur.state != CircuitReconnecting {
				if cur != nil {
					cur.redialing = false
				}
				f.mu.Unlock()
				return
			}
			f.mu.Unlock()

			attemptStart := time.Now()
			telemetry.Default().Comlink.ObserveRedial("")
			if client != nil {
				dialCtx, dCancel := context.WithTimeout(rCtx, 10*time.Second)
				online, wErr := client.Whois(dialCtx, peerNum)
				if wErr == nil && online {
					newCallID, dErr := client.Dial(dialCtx, peerNum)
					dCancel()
					if dErr == nil && newCallID != "" {
						f.mu.Lock()
						if cur := f.circuits[peerNum]; cur != nil && cur.state == CircuitReconnecting {
							resetHandshakeStateLocked(cur)
							cur.inbound = false
							cur.callID = newCallID
							cur.state = CircuitDialing
							cur.lastActivity = time.Now().UTC()
							cur.lastDropReason = ""
							cur.redialing = false
							cur.redialCancel = nil
							f.callToPeer[newCallID] = peerNum
							snap, seq := f.buildPersistSnapshotLocked()
							f.mu.Unlock()
							f.persistSnapshot(snap, seq)
							emitCircuitRedial("ok", dropReason, time.Since(attemptStart))
							return
						} else if cur != nil && !f.closed && cur.state != CircuitClosed && cur.callID == newCallID {
							// Early "answer" notification already adopted newCallID while Dial was in flight.
							cur.lastDropReason = ""
							cur.redialing = false
							cur.redialCancel = nil
							f.mu.Unlock()
							emitCircuitRedial("ok", dropReason, time.Since(attemptStart))
							return
						} else if cur != nil {
							cur.redialing = false
							cur.redialCancel = nil
						}
						f.mu.Unlock()
						huCtx, huCancel := context.WithTimeout(context.Background(), 5*time.Second)
						_ = client.Hangup(huCtx, newCallID)
						huCancel()
						emitCircuitRedial("ok", dropReason, time.Since(attemptStart))
						return
					}
					outcome := "dial_error"
					if rCtx.Err() != nil {
						outcome = "canceled"
					}
					emitCircuitRedial(outcome, dropReason, time.Since(attemptStart))
				} else {
					dCancel()
					outcome := "offline"
					if wErr != nil {
						outcome = "whois_error"
						if rCtx.Err() != nil {
							outcome = "canceled"
						}
					}
					emitCircuitRedial(outcome, dropReason, time.Since(attemptStart))
				}
			} else {
				emitCircuitRedial("no_client", dropReason, time.Since(attemptStart))
			}

			delay *= 2
			if delay > maxDelay {
				delay = maxDelay
			}
		}
	}()
}

// ReapExpiredRemoteLeases reaps active remote task dispatches that exceeded
// remoteLeaseTimeout on unrecovered/disconnected/stale circuits.
func (f *PeerSessions) ReapExpiredRemoteLeases(now time.Time) []RemoteDispatchRecord {
	if f == nil {
		return nil
	}
	if now.IsZero() {
		now = time.Now()
	}
	// Do not infer domain failure from a disconnected transport once an operation
	// has crossed the durable attempt boundary. Its allocation remains reserved.
	held := make(map[string]bool)
	if f.persistence.journalEnabled() {
		for _, r := range f.RemoteOperationsSnapshot() {
			if r.Direction == "outbound" && remoteOperationUnresolved(r) {
				held[dispatchKey(r.SwarmID, r.TaskName, r.MemberName)] = true
			}
		}
	}
	f.mu.Lock()
	circuits := make(map[string]remoteCircuitLiveness, len(f.circuits))
	for peer, c := range f.circuits {
		if c != nil {
			circuits[peer] = remoteCircuitLiveness{c.state, c.disconnectedAt, c.lastActivity}
		}
	}
	expired := f.operations.expireDispatches(now, f.remoteLeaseTimeout, circuits, held)
	hook := f.hooks.OnLeaseExpired
	var snap persistedFederationState
	var seq uint64
	if len(expired) > 0 {
		snap, seq = f.buildPersistSnapshotLocked()
	}
	f.mu.Unlock()

	if len(expired) > 0 {
		f.persistSnapshot(snap, seq)
		for _, rec := range expired {
			log.Printf("[comlinkbridge/federation] reaped unrecovered remote lease swarm=%s task=%s member=%s peer=%.16s",
				rec.SwarmID, rec.TaskName, rec.MemberName, rec.PeerNumber)
			if hook != nil {
				hook(rec)
			}
		}
	}
	return expired
}

// ClearAll wipes all in-memory circuit bindings and cancels active redial loops
// (used on explicit Bridge.Close(), NOT on transient handset disconnects).
func (f *PeerSessions) ClearAll() {
	if f == nil {
		return
	}
	f.mu.Lock()
	var dialDoneChans []chan struct{}
	for _, c := range f.circuits {
		f.clearAllDataLanesLocked(c)
		if c.helloTimer != nil {
			c.helloTimer.Stop()
			c.helloTimer = nil
		}
		if c.redialCancel != nil {
			c.redialCancel()
			c.redialCancel = nil
		}
		c.redialing = false
		c.dialing = false
		if c.dialDone != nil {
			dialDoneChans = append(dialDoneChans, c.dialDone)
			c.dialDone = nil
		}
	}
	f.circuits = make(map[string]*hostCircuit)
	f.callToPeer = make(map[string]string)
	f.memberToPeer = make(map[string]string)
	f.authorizedStreams = make(map[string]map[streamKey]struct{})
	f.failPendingComputeRPCsLocked("", "", ErrComputeCircuitClosed)
	f.failPendingMidTaskTapers("", "circuit_closed")
	f.publishPeerDirSnapshotLocked()
	f.mu.Unlock()
	for _, ch := range dialDoneChans {
		close(ch)
	}
}

func (f *PeerSessions) hasAllowedWorkerLocked(peerNumber string) bool {
	_, ok := f.allowedWorkers[peerNumber]
	return ok
}

func (f *PeerSessions) hasAllowedParentLocked(peerNumber string) bool {
	_, ok := f.allowedParents[peerNumber]
	return ok
}

func (f *PeerSessions) isPeerAllowedForOutboundLocked(peerNum string, c *hostCircuit) bool {
	if c == nil {
		return false
	}
	allowedParent := f.hasAllowedParentLocked(peerNum)
	allowedWorker := f.hasAllowedWorkerLocked(peerNum)
	if c.inbound {
		return allowedParent || allowedWorker
	}
	if f.isWorkspacePeerLocked(peerNum) {
		return allowedParent || allowedWorker || len(c.streams) > 0
	}
	// If ALLOWED_WORKERS is explicitly populated, restrict un-streamed non-workspace
	// outbound circuits to configured workers/parents; otherwise preserve legacy
	// explicit dial/test circuits.
	if len(f.allowedWorkers) > 0 && !allowedParent && !allowedWorker && len(c.streams) == 0 {
		return false
	}
	return true
}

func (f *PeerSessions) failPendingMidTaskTapers(peerNum, reason string) {
	if f == nil {
		return
	}
	f.midTaskMu.Lock()
	defer f.midTaskMu.Unlock()
	for reqID, ent := range f.midTaskPending {
		if peerNum != "" && ent.peerNum != peerNum {
			continue
		}
		delete(f.midTaskPending, reqID)
		select {
		case ent.ch <- MidTaskTaperAck{
			RequestID: reqID,
			Switched:  false,
			Skipped:   true,
			Reason:    reason,
		}:
		default:
		}
	}
}

// SendTaskProgress transmits a best-effort OpTaskProgress frame from a remote
// worker daemon to its parent swarm host over the active v2/v3 control lane.
// Stale progress frames are never durably queued when the circuit is offline.
func (f *PeerSessions) SendTaskProgress(ctx context.Context, peer string, progress RemoteTaskProgress) error {
	if f == nil || f.InitializationError() != nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	peer = strings.TrimSpace(peer)
	if peer == "" {
		return nil
	}
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	client := f.client
	c := f.circuits[peer]
	peerNum := peer
	f.mu.Unlock()

	if c == nil && client != nil && !numberBase36Regex.MatchString(peer) {
		if resolved, err := client.ResolvePeerNumber(ctx, peer); err == nil && strings.TrimSpace(resolved) != "" {
			peerNum = strings.TrimSpace(resolved)
		}
	}

	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	client = f.client
	c = f.circuits[peerNum]
	if client == nil || c == nil || c.state != CircuitOnline || !c.answered || c.callID == "" || c.protoVersion == ComlinkProtoV1 {
		f.mu.Unlock()
		return nil
	}
	callID := c.callID
	protoVer := c.protoVersion
	if protoVer == 0 {
		protoVer = ComlinkProtoV2
	}
	f.mu.Unlock()

	progCopy := cloneRemoteTaskProgress(progress)
	progCopy.SwarmID = strings.TrimSpace(progCopy.SwarmID)
	progCopy.MemberName = normalizeMember(progCopy.MemberName)
	progCopy.TaskName = strings.TrimSpace(progCopy.TaskName)

	op := remoteOpMessage{
		NectereOp:    OpTaskProgress,
		ProtoVersion: protoVer,
		MsgID:        newMsgID(),
		SwarmID:      progCopy.SwarmID,
		MemberName:   progCopy.MemberName,
		TaskName:     progCopy.TaskName,
		Generation:   progCopy.Generation,
		TaskProgress: &progCopy,
	}
	raw, err := json.Marshal(op)
	if err != nil {
		return err
	}
	if ShouldChunkFrame(raw) {
		progCopy.RecentSteps = nil
		progCopy.LastReplyExcerpt = ""
		raw, err = json.Marshal(op)
		if err != nil || ShouldChunkFrame(raw) {
			return nil
		}
	}
	return client.SayFrame(ctx, callID, string(raw))
}

// SendMidTaskTaperAck transmits a correlated OpMidTaskTaperAck frame back to
// the requesting parent peer over the active control lane.
func (f *PeerSessions) SendMidTaskTaperAck(ctx context.Context, peer string, ack MidTaskTaperAck) error {
	if f == nil || f.InitializationError() != nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	peer = strings.TrimSpace(peer)
	if peer == "" {
		return nil
	}
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	client := f.client
	c := f.circuits[peer]
	peerNum := peer
	f.mu.Unlock()

	if c == nil && client != nil && !numberBase36Regex.MatchString(peer) {
		if resolved, err := client.ResolvePeerNumber(ctx, peer); err == nil && strings.TrimSpace(resolved) != "" {
			peerNum = strings.TrimSpace(resolved)
		}
	}

	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	client = f.client
	c = f.circuits[peerNum]
	if client == nil || c == nil || c.state != CircuitOnline || !c.answered || c.callID == "" || c.protoVersion == ComlinkProtoV1 {
		f.mu.Unlock()
		return nil
	}
	callID := c.callID
	protoVer := c.protoVersion
	if protoVer == 0 {
		protoVer = ComlinkProtoV2
	}
	f.mu.Unlock()

	ackCopy := cloneMidTaskTaperAck(ack)
	ackCopy.RequestID = strings.TrimSpace(ackCopy.RequestID)
	ackCopy.SwarmID = strings.TrimSpace(ackCopy.SwarmID)
	ackCopy.MemberName = normalizeMember(ackCopy.MemberName)
	ackCopy.TaskName = strings.TrimSpace(ackCopy.TaskName)

	op := remoteOpMessage{
		NectereOp:       OpMidTaskTaperAck,
		ProtoVersion:    protoVer,
		MsgID:           newMsgID(),
		SwarmID:         ackCopy.SwarmID,
		MemberName:      ackCopy.MemberName,
		TaskName:        ackCopy.TaskName,
		Generation:      ackCopy.Generation,
		MidTaskTaperAck: &ackCopy,
	}
	raw, err := json.Marshal(op)
	if err != nil {
		return err
	}
	if ShouldChunkFrame(raw) {
		ackCopy.Error = truncateRunes(ackCopy.Error, 256)
		ackCopy.Reason = truncateRunes(ackCopy.Reason, 128)
		raw, err = json.Marshal(op)
		if err != nil || ShouldChunkFrame(raw) {
			return ErrFrameTooLarge
		}
	}
	return client.SayFrame(ctx, callID, string(raw))
}

// SendMidTaskTaper sends a correlated OpMidTaskTaper command to peerNum and
// awaits its OpMidTaskTaperAck with a bounded fail-open timeout. Input
// validation errors return a non-nil error; offline, unverified, unsupported,
// or timed-out peers fail open with Switched=false, Skipped=true, and err=nil.
func (f *PeerSessions) SendMidTaskTaper(ctx context.Context, peerNum string, req MidTaskTaperRequest) (MidTaskTaperAck, error) {
	req.RequestID = strings.TrimSpace(req.RequestID)
	if req.RequestID == "" {
		req.RequestID = "taper-" + generateRandomHex(12)
	}
	req.SwarmID = strings.TrimSpace(req.SwarmID)
	req.MemberName = normalizeMember(req.MemberName)
	req.TaskName = strings.TrimSpace(req.TaskName)
	req.TargetModelEnum = strings.TrimSpace(req.TargetModelEnum)

	failOpen := func(reason, errText string) (MidTaskTaperAck, error) {
		return MidTaskTaperAck{
			RequestID:  req.RequestID,
			SwarmID:    req.SwarmID,
			MemberName: req.MemberName,
			TaskName:   req.TaskName,
			Generation: req.Generation,
			Switched:   false,
			Skipped:    true,
			Reason:     reason,
			Error:      errText,
		}, nil
	}

	if req.SwarmID == "" || req.MemberName == "" || req.TaskName == "" || req.Generation == 0 || req.TargetModelEnum == "" {
		valErr := errors.New("comlinkbridge: mid_task_taper requires swarm_id, member_name, task_name, generation, and target_model_enum")
		return MidTaskTaperAck{
			RequestID:  req.RequestID,
			SwarmID:    req.SwarmID,
			MemberName: req.MemberName,
			TaskName:   req.TaskName,
			Generation: req.Generation,
			Switched:   false,
			Skipped:    true,
			Reason:     "invalid_request",
			Error:      valErr.Error(),
		}, valErr
	}
	if f == nil {
		return failOpen("transport_unavailable", "comlink federation bridge unavailable")
	}
	if err := f.InitializationError(); err != nil {
		return failOpen("transport_unavailable", err.Error())
	}

	if ctx == nil {
		ctx = context.Background()
	}
	callCtx := ctx
	var cancel context.CancelFunc
	if dl, ok := ctx.Deadline(); !ok || time.Until(dl) > defaultMidTaskTaperRPCTimeout {
		callCtx, cancel = context.WithTimeout(ctx, defaultMidTaskTaperRPCTimeout)
		defer cancel()
	}

	rawPeer := strings.TrimSpace(peerNum)
	var resolvedPeer string

	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return failOpen("circuit_closed", "comlink federation bridge closed")
	}
	client := f.client
	if rawPeer != "" {
		if f.circuits[rawPeer] != nil {
			resolvedPeer = rawPeer
		}
	}
	f.mu.Unlock()

	if resolvedPeer == "" && rawPeer != "" && client != nil && !numberBase36Regex.MatchString(rawPeer) {
		if rPeer, err := client.ResolvePeerNumber(callCtx, rawPeer); err == nil && strings.TrimSpace(rPeer) != "" {
			resolvedPeer = strings.TrimSpace(rPeer)
		}
	}

	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return failOpen("circuit_closed", "comlink federation bridge closed")
	}
	client = f.client
	if resolvedPeer == "" {
		if rawPeer == "" {
			resolvedPeer = f.lookupRemoteCancelPeerLocked(req.SwarmID, req.MemberName, req.TaskName, req.Generation)
		} else if numberBase36Regex.MatchString(rawPeer) {
			resolvedPeer = rawPeer
		}
	}
	if resolvedPeer == "" || client == nil {
		f.mu.Unlock()
		return failOpen("peer_offline", "no comlink circuit for peer")
	}
	c := f.circuits[resolvedPeer]
	if c == nil || c.state != CircuitOnline || !c.answered || c.callID == "" {
		f.mu.Unlock()
		return failOpen("peer_offline", "peer circuit not online")
	}
	if c.protoVersion == ComlinkProtoV1 || (c.protoVersion != ComlinkProtoV2 && c.protoVersion != ComlinkProtoV3) {
		f.mu.Unlock()
		return failOpen("unsupported_peer", ErrRemoteParentUnsupported.Error())
	}
	if !c.helloVerified {
		f.mu.Unlock()
		return failOpen("peer_unverified", "peer circuit handshake unverified")
	}
	if len(c.peerCapabilities) > 0 &&
		!capabilitySliceContains(c.peerCapabilities, ComlinkCapMidTaskTaper) &&
		!capabilitySliceContains(c.capacity.Capabilities, ComlinkCapMidTaskTaper) {
		f.mu.Unlock()
		return failOpen("unsupported_peer", "peer does not advertise "+ComlinkCapMidTaskTaper)
	}
	callID := c.callID
	protoVer := c.protoVersion
	f.mu.Unlock()

	reqCopy := req
	op := remoteOpMessage{
		NectereOp:    OpMidTaskTaper,
		ProtoVersion: protoVer,
		MsgID:        newMsgID(),
		SwarmID:      req.SwarmID,
		MemberName:   req.MemberName,
		TaskName:     req.TaskName,
		Generation:   req.Generation,
		MidTaskTaper: &reqCopy,
	}
	raw, err := json.Marshal(op)
	if err != nil {
		return failOpen("marshal_failed", err.Error())
	}
	if ShouldChunkFrame(raw) {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		return failOpen("frame_too_large", ErrFrameTooLarge.Error())
	}

	ch := make(chan MidTaskTaperAck, 1)
	f.midTaskMu.Lock()
	if f.midTaskPending == nil {
		f.midTaskPending = make(map[string]pendingMidTaskTaper)
	}
	f.midTaskPending[req.RequestID] = pendingMidTaskTaper{ch: ch, peerNum: resolvedPeer}
	f.midTaskMu.Unlock()
	defer func() {
		f.midTaskMu.Lock()
		delete(f.midTaskPending, req.RequestID)
		f.midTaskMu.Unlock()
	}()

	if err := client.SayFrame(callCtx, callID, string(raw)); err != nil {
		return failOpen("send_failed", err.Error())
	}

	select {
	case ack := <-ch:
		return ack, nil
	case <-callCtx.Done():
		if errors.Is(callCtx.Err(), context.DeadlineExceeded) {
			return failOpen("timeout", callCtx.Err().Error())
		}
		return failOpen("canceled", callCtx.Err().Error())
	}
}
