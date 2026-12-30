package comlinkbridge

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/farirecord"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

// PeerSessions owns authenticated peer identity, circuits, virtual streams,
// delivery queues, transfer caches and the reconnect/background lifetime. Remote
// task/child/nonce state is owned by RemoteOperations through narrow ports.
type PeerSessions struct {
	recording   atomic.Pointer[farirecord.Recorder]
	eventStream atomic.Pointer[eventStreamState]
	daemonID    nex.Identity
	daemonPub   nex.Public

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

	mu                          trackingMutex
	peerDirSnap                 atomic.Pointer[peerDirectorySnapshot]
	authBreaker                 atomic.Pointer[PeerAuthBreaker]
	stickyCount                 atomic.Int64
	client                      Carrier
	clientSupportsDataChannelV2 atomic.Bool
	selfNumber                  string
	maxCalls                    int
	allowedParents              map[string]string // peerBase36 -> optional 64-hex Ed25519 rootPubID pin (inbound authority)
	allowedWorkers              map[string]string // peerBase36 -> optional 64-hex Ed25519 pubID pin (outbound compute workers)
	workspacePeers              map[string]string // peerBase36 -> optional 64-hex Ed25519 pubID pin (strictly disjoint from allowedParents)
	computePeers                map[string]struct{}
	hasAllowedParents           atomic.Bool
	allowColdBootstrapSend      *bool
	localCapacityFn             func() HostCapacity
	peerCapacityFn              func(string, HostCapacity) HostCapacity
	hooks                       FederationHooks
	circuits                    map[string]*hostCircuit           // peerNumber -> hostCircuit
	peerProfiles                map[string]*peerProfileRecord     // peerNumber -> verified introduction.Profile directory entry
	callToPeer                  map[string]string                 // callID -> peerNumber
	memberToPeer                map[string]string                 // memberKey(swarmID, memberName) -> peerNumber
	authorizedStreams           map[string]map[streamKey]struct{} // peerNumber -> authorized (swarmID, memberName)
	completedXfers              map[string]*completedTransferEntry
	pendingXferOps              map[string][]pendingTransferOp
	repoProbes                  map[string]repoProbeWaiter       // probeID -> correlated probe waiter
	repoProbeCache              map[string]repoProbeCacheEntry   // peerNumber+"\x00"+repoFP -> cached tips
	repoProbeFlight             map[string]*repoProbeFlightEntry // peerNumber+"\x00"+repoFP -> active single-flight probe
	repoProbeCacheTTL           time.Duration                    // default 10s; <=0 disables TTL cache (single-flight still active)
	syncCommitMu                sync.Mutex
	syncedCommits               map[syncedCommitKey]syncedCommitEntry
	syncCommitFlight            map[syncedCommitKey]*syncedCommitFlight
	syncedCommitTTL             time.Duration
	bundleCreateMu              sync.Mutex
	bundleCache                 map[bundleCreateKey]bundleCacheEntry
	bundleFlight                map[bundleCreateKey]*bundleCreateFlight
	lastSentWSDigest            map[string]map[string]string                 // peerNumber -> repoFP -> sha256
	lastPeerWSDigest            map[string]map[string]string                 // peerNumber -> repoFP -> sha256
	localWSAnnounces            map[string]swarm.RemoteWorkspaceAnnounce     // repoFP -> latest summarized announce
	stickyHosts                 map[stickyAffinityKey]stickyHostRecord       // (swarmID, repoFP, heavyCompute, preferredRole) -> hysteresis state
	slotReservations            map[string]map[string]virtualSlotReservation // peerNumber -> reservationKey -> 30s expiry
	slotResSeq                  uint64
	bgCancel                    context.CancelFunc
	bgDone                      chan struct{}
	asyncInboundSem             chan struct{}
	asyncReviewSem              chan struct{}
	asyncProbeSem               chan struct{}
	asyncInboundCtx             context.Context
	asyncInboundCancel          context.CancelFunc
	redialWG                    sync.WaitGroup
	closed                      bool

	wsSendMu       sync.Mutex
	taskProgress   taskProgressQueue
	midTaskMu      sync.Mutex
	midTaskPending map[string]pendingMidTaskTaper
	operations     *RemoteOperations
	persistence    *federationPersistence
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

// SetLocalCapacityProvider configures the callback supplying live local HostCapacity.
func (f *PeerSessions) SetLocalCapacityProvider(fn func() HostCapacity) {
	f.mu.lockInternal()
	f.localCapacityFn = fn
	f.publishPeerDirSnapshotLocked()
	f.mu.unlockInternal()
}

// SetPeerCapacityFn installs an optional callback projecting local HostCapacity for
// a specific peer (used for per-peer slot caps and cross-owner headroom).
func (f *PeerSessions) SetPeerCapacityFn(fn func(string, HostCapacity) HostCapacity) {
	if f == nil {
		return
	}
	f.mu.lockInternal()
	f.peerCapacityFn = fn
	f.mu.unlockInternal()
}

// CapacityForPeer returns baseCap projected for peerNumber via the installed
// peerCapacityFn, or a clone of baseCap when unset.
func (f *PeerSessions) CapacityForPeer(peerNumber string, baseCap HostCapacity) HostCapacity {
	if f == nil {
		return cloneHostCapacity(baseCap)
	}
	f.mu.Lock()
	fn := f.peerCapacityFn
	f.mu.Unlock()
	if fn == nil {
		return cloneHostCapacity(baseCap)
	}
	return fn(peerNumber, baseCap)
}

func (f *PeerSessions) capacityForPeerLocked(peerNumber string, baseCap HostCapacity) HostCapacity {
	if f == nil || f.peerCapacityFn == nil {
		return cloneHostCapacity(baseCap)
	}
	return f.peerCapacityFn(peerNumber, baseCap)
}

// StatePath returns the configured federation state path safely.
func (f *PeerSessions) StatePath() string {
	if f == nil || f.persistence == nil {
		return ""
	}
	return f.persistence.statePath()
}

// SwapClient atomically replaces the underlying handset Carrier after reconnect,
// invalidating any circuits, verified calls, quotes, and pending compute RPCs
// bound to the previous client so ComputeCall/ComputeQuote/ComputeRPC never pair
// the replacement client with an old client's call ID.
func (f *PeerSessions) SwapClient(client Carrier) {
	client = normalizeCarrier(client)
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
			stopRedialLocked(c)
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
		f.failPendingArtifactRangeRPCsLocked("", "", ErrArtifactRangeCircuitClosed)
		f.failPendingMidTaskTapers("", "circuit_closed")
	}
	f.client = client
	f.clientSupportsDataChannelV2.Store(client != nil && client.SupportsBinaryDataChannel())
	f.publishPeerDirSnapshotLocked()
	f.mu.unlockInternal()
	f.registerDataChannelHandlers(client)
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
				f.evictExpiredPortusArtifacts()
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
		stopRedialLocked(c)
		c.dialing = false
		if c.dialDone != nil {
			dialDoneChans = append(dialDoneChans, c.dialDone)
			c.dialDone = nil
		}
	}
	f.failPendingComputeRPCsLocked("", "", ErrComputeCircuitClosed)
	f.failPendingArtifactRangeRPCsLocked("", "", ErrArtifactRangeCircuitClosed)
	f.failPendingMidTaskTapers("", "circuit_closed")
	f.publishPeerDirSnapshotLocked()
	clear(f.completedXfers)
	f.mu.unlockInternal()
	f.closeTaskProgress()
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
	f.closePortusState()
	f.persistence.Close()
}

func (f *PeerSessions) localCapacityLocked() HostCapacity {
	capInfo := buildLocalCapacitySnapshot(f.localCapacityFn, f.hostLabel, f.isDualLaneEnabledLocked())
	capInfo.Capabilities = f.carrierCapabilities(capInfo.Capabilities)
	return capInfo
}

// SupportsBinaryDataChannel reports whether the active Carrier supports
// capability-gated binary data-channel v2 framing and flow control.
func (f *PeerSessions) SupportsBinaryDataChannel() bool {
	return f != nil && f.clientSupportsDataChannelV2.Load()
}

func (f *PeerSessions) carrierCapabilities(caps []string) []string {
	if f == nil {
		return caps
	}
	if f.clientSupportsDataChannelV2.Load() {
		caps = mergeCapabilities(caps, []string{ComlinkCapDataChannelV2})
	}
	return f.appendHistoryCapabilities(caps)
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
		DataChannelV2:     c.dataChannelV2,
		State:             c.state,
		ProtoVersion:      c.protoVersion,
		PeerPubID:         c.peerPubID,
		HelloVerified:     c.helloVerified,
		FariActive:        activeFariLink(c) != nil,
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
		if f.persistence.config.Load().hasSQL {
			pc, seq := persistedCircuitLocked(existing), f.persistence.nextRevision()
			f.mu.Unlock()
			f.persistCircuitPointOrSnapshot(pc, false, persistedFederationState{}, seq)
			return callID, nil
		}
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
		if f.persistence.config.Load().hasSQL {
			pc, seq := persistedCircuitLocked(existing), f.persistence.nextRevision()
			f.mu.Unlock()
			f.persistCircuitPointOrSnapshot(pc, false, persistedFederationState{}, seq)
			return existingCall, nil
		}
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
	removedDispatches := f.operations.removeMemberDispatches(swarmID, normMem)
	if peerNum != "" {
		if authSet := f.authorizedStreams[peerNum]; authSet != nil {
			delete(authSet, sk)
			if len(authSet) == 0 {
				delete(f.authorizedStreams, peerNum)
			}
		}
		if c := f.circuits[peerNum]; c != nil {
			delete(c.streams, sk)
			delete(c.fariMembers, sk)
			if l := c.fariLink; l != nil {
				l.removeTaskMember(sk)
			}
			if len(c.streams) == 0 && !c.inbound && !f.isWorkspacePeerLocked(peerNum) {
				c.state = CircuitClosed
				if c.helloTimer != nil {
					c.helloTimer.Stop()
					c.helloTimer = nil
				}
				stopRedialLocked(c)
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
		f.failPendingArtifactRangeRPCsLocked(peerNum, hangupCallID, ErrArtifactRangeCircuitClosed)
	}
	if peerNum == "" && removedDispatches == 0 {
		f.mu.Unlock()
		return nil
	}
	if peerNum != "" && removedDispatches == 0 && f.persistence.config.Load().hasSQL {
		var pc persistedCircuit
		deleted := false
		if c := f.circuits[peerNum]; c != nil && c.state != CircuitClosed {
			pc = persistedCircuitLocked(c)
		} else {
			pc = persistedCircuit{PeerNumber: peerNum}
			deleted = true
		}
		seq := f.persistence.nextRevision()
		f.mu.Unlock()
		f.persistCircuitPointOrSnapshot(pc, deleted, persistedFederationState{}, seq)
	} else {
		snap, seq := f.buildPersistSnapshotLocked()
		f.mu.Unlock()
		f.persistSnapshot(snap, seq)
	}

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
		stopRedialLocked(c)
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
	f.failPendingArtifactRangeRPCsLocked("", "", ErrArtifactRangeCircuitClosed)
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
