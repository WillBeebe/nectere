package comlinkbridge

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"runtime"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nectere/internal/telemetry"
)

// Compile-time check that PeerSessions and FederationBridge satisfy swarm.RemoteControlBridge.
var (
	_ swarm.RemoteControlBridge = (*PeerSessions)(nil)
	_ swarm.RemoteControlBridge = (*FederationBridge)(nil)
)

// RemoteControlSwarmAPI abstracts local swarm control-plane mutations needed when
// serving inbound remote control requests. *swarm.Manager satisfies this directly.
type RemoteControlSwarmAPI interface {
	ListSwarmsSummary(req swarm.RemoteSwarmListRequest) []swarm.SwarmSummary
	InitSwarm(ctx context.Context, req swarm.InitSwarmRequest) (*swarm.SwarmSnapshot, error)
	JoinExternalMember(ctx context.Context, req swarm.JoinExternalMemberRequest) (*swarm.JoinExternalMemberResult, error)
	WakeExternalMember(wake swarm.MemberWakeNotification) error
}

// RemoteControlRPCHandler handles verified OpSwarmRPC invocations on the host daemon.
type RemoteControlRPCHandler func(ctx context.Context, meta InboundMessageContext, req swarm.RemoteSwarmRPCRequest) (swarm.RemoteSwarmRPCResult, error)

// RemoteControlWakeHandler overrides default local wake delivery when OpMemberWake arrives.
type RemoteControlWakeHandler func(ctx context.Context, meta InboundMessageContext, wake swarm.MemberWakeNotification) error

// OperatorReadHandler executes allowlisted read-only OpOperatorRead invocations on the host daemon.
type OperatorReadHandler func(ctx context.Context, meta InboundMessageContext, req OperatorReadRequest) (OperatorReadResult, error)

type pendingRemoteControlCall struct {
	peerNum        string
	expectedRespOp string
	ch             chan remoteOpMessage
}

type peerRemoteControlState struct {
	mu                  sync.Mutex
	envLoaded           bool
	envErr              error
	allowedOperators    map[string]string
	explicitOperators   bool
	inheritParents      bool
	explicitInherit     bool
	sessionSecret       []byte
	fetcher             PacketMeshFetcher
	swarmAPI            RemoteControlSwarmAPI
	rpcHandler          RemoteControlRPCHandler
	operatorReadHandler OperatorReadHandler
	wakeHandler         RemoteControlWakeHandler
	localHostKind       string
	rpcTimeout          time.Duration
	pending             map[string]pendingRemoteControlCall
	mintedSessions      map[string]mintedRemoteSession
}

var (
	remoteControlStatesMu sync.Mutex
	remoteControlStates   = make(map[weak.Pointer[PeerSessions]]*peerRemoteControlState)
)

type mintedRemoteSession struct {
	token     string
	expiresAt time.Time
}

func getPeerRemoteControlState(f *PeerSessions, create bool) *peerRemoteControlState {
	if f == nil {
		return nil
	}
	defer runtime.KeepAlive(f)
	wp := weak.Make(f)
	remoteControlStatesMu.Lock()
	defer remoteControlStatesMu.Unlock()
	if st, ok := remoteControlStates[wp]; ok {
		return st
	}
	if !create {
		return nil
	}
	st := &peerRemoteControlState{
		allowedOperators: make(map[string]string),
		pending:          make(map[string]pendingRemoteControlCall),
		mintedSessions:   make(map[string]mintedRemoteSession),
		rpcTimeout:       DefaultRemoteRPCTimeout,
	}
	remoteControlStates[wp] = st
	runtime.AddCleanup(f, func(key weak.Pointer[PeerSessions]) {
		remoteControlStatesMu.Lock()
		delete(remoteControlStates, key)
		remoteControlStatesMu.Unlock()
	}, wp)
	return st
}

func (st *peerRemoteControlState) ensureEnvLoadedLocked() {
	if st.envLoaded {
		return
	}
	st.envLoaded = true
	ops, inherit, err := ParseAllowedOperatorsFromEnv()
	if err != nil {
		st.envErr = err
		return
	}
	if !st.explicitOperators {
		st.allowedOperators = ops
	}
	if !st.explicitInherit {
		st.inheritParents = inherit
	}
}

func (st *peerRemoteControlState) ensureSecretLocked() ([]byte, error) {
	if len(st.sessionSecret) > 0 {
		out := make([]byte, len(st.sessionSecret))
		copy(out, st.sessionSecret)
		return out, nil
	}
	sec, err := GenerateRemoteSessionSecret()
	if err != nil {
		return nil, err
	}
	st.sessionSecret = sec
	out := make([]byte, len(sec))
	copy(out, sec)
	return out, nil
}

// SetAllowedOperators configures NECTERE_COMLINK_ALLOWED_OPERATORS on f, overriding env defaults.
func (f *PeerSessions) SetAllowedOperators(raw string) error {
	if f == nil {
		return nil
	}
	parsed, err := ParseAllowedOperators(raw)
	if err != nil {
		return err
	}
	st := getPeerRemoteControlState(f, true)
	f.mu.Lock()
	allowedParents := maps.Clone(f.allowedParents)
	f.mu.Unlock()

	st.mu.Lock()
	defer st.mu.Unlock()
	st.ensureEnvLoadedLocked()
	if st.inheritParents {
		if _, err := MergeOperatorAllowlists(parsed, allowedParents, true); err != nil {
			return err
		}
	}
	st.allowedOperators = parsed
	st.explicitOperators = true
	st.envErr = nil
	return nil
}

// SetOperatorsInheritParents toggles NECTERE_COMLINK_OPERATORS_INHERIT_PARENTS dynamically.
func (f *PeerSessions) SetOperatorsInheritParents(inherit bool) error {
	if f == nil {
		return nil
	}
	st := getPeerRemoteControlState(f, true)
	f.mu.Lock()
	allowedParents := maps.Clone(f.allowedParents)
	f.mu.Unlock()

	st.mu.Lock()
	defer st.mu.Unlock()
	st.ensureEnvLoadedLocked()
	if inherit {
		if _, err := MergeOperatorAllowlists(st.allowedOperators, allowedParents, true); err != nil {
			return err
		}
	}
	st.inheritParents = inherit
	st.explicitInherit = true
	return nil
}

func (f *PeerSessions) operatorAllowSnapshot(peerNumber string) (pin string, allowed, hasCircuit, circuitV2Verified bool, circuitPubID string) {
	if f == nil || !numberBase36Regex.MatchString(peerNumber) {
		return "", false, false, false, ""
	}
	st := getPeerRemoteControlState(f, true)

	f.mu.Lock()
	allowedParents := maps.Clone(f.allowedParents)
	c := f.circuits[peerNumber]
	hasCircuit = c != nil
	if c != nil {
		circuitV2Verified = c.protoVersion == ComlinkProtoV2 && c.helloVerified
		circuitPubID = c.peerPubID
	}
	f.mu.Unlock()

	st.mu.Lock()
	st.ensureEnvLoadedLocked()
	envErr := st.envErr
	inherit := st.inheritParents
	explicitOps := maps.Clone(st.allowedOperators)
	st.mu.Unlock()

	if envErr != nil {
		return "", false, hasCircuit, circuitV2Verified, circuitPubID
	}
	merged, err := MergeOperatorAllowlists(explicitOps, allowedParents, inherit)
	if err != nil || len(merged) == 0 {
		return "", false, hasCircuit, circuitV2Verified, circuitPubID
	}
	pin, allowed = merged[peerNumber]
	return pin, allowed, hasCircuit, circuitV2Verified, circuitPubID
}

func (f *PeerSessions) operatorAllowEntry(peerNumber string) (string, bool) {
	pin, allowed, _, _, _ := f.operatorAllowSnapshot(peerNumber)
	return pin, allowed
}

// IsAllowedOperator verifies fail-closed that peerNumber is authorized via NECTERE_COMLINK_ALLOWED_OPERATORS
// (or NECTERE_COMLINK_ALLOWED_PARENTS when NECTERE_COMLINK_OPERATORS_INHERIT_PARENTS=1), with Ed25519 key
// pin checking on an active hello-verified Comlink v2 circuit.
func (f *PeerSessions) IsAllowedOperator(peerNumber, peerPubID string) bool {
	pin, allowed, hasCircuit, circuitV2Verified, circuitPubID := f.operatorAllowSnapshot(peerNumber)
	if !allowed {
		return false
	}
	if hasCircuit {
		if !circuitV2Verified {
			return false
		}
		if pin != "" && circuitPubID != pin {
			return false
		}
	} else if pin != "" && peerPubID != pin {
		return false
	}
	if pin != "" && peerPubID != "" && peerPubID != pin {
		return false
	}
	return true
}

// SetRemoteSessionSecret installs an explicit HMAC secret for minting and verifying RemoteSessionTokens.
func (f *PeerSessions) SetRemoteSessionSecret(secret []byte) error {
	if f == nil {
		return nil
	}
	if len(secret) == 0 {
		return errors.New("comlinkbridge: remote session secret cannot be empty")
	}
	st := getPeerRemoteControlState(f, true)
	cp := make([]byte, len(secret))
	copy(cp, secret)
	st.mu.Lock()
	st.sessionSecret = cp
	st.mu.Unlock()
	return nil
}

// MintRemoteSessionToken issues a signed scoped RemoteSessionToken using f's secret.
func (f *PeerSessions) MintRemoteSessionToken(claims RemoteSessionClaims, ttl time.Duration) (string, error) {
	if f == nil {
		return "", errors.New("comlinkbridge: nil PeerSessions")
	}
	st := getPeerRemoteControlState(f, true)
	st.mu.Lock()
	sec, err := st.ensureSecretLocked()
	st.mu.Unlock()
	if err != nil {
		return "", err
	}
	return MintRemoteSessionToken(sec, claims, ttl, time.Now().UTC())
}

// VerifyRemoteSessionToken verifies a RemoteSessionToken in constant time against f's secret and scope.
func (f *PeerSessions) VerifyRemoteSessionToken(token string, scope RemoteSessionScope) (RemoteSessionClaims, error) {
	if f == nil {
		return RemoteSessionClaims{}, ErrRemoteSessionInvalid
	}
	st := getPeerRemoteControlState(f, true)
	st.mu.Lock()
	sec, err := st.ensureSecretLocked()
	st.mu.Unlock()
	if err != nil {
		return RemoteSessionClaims{}, ErrRemoteSessionInvalid
	}
	return VerifyRemoteSessionToken(sec, token, scope, time.Now().UTC())
}

// SetPacketMeshFetcher attaches the PacketMeshFetcher used for automatic oversized RPC payload spill.
func (f *PeerSessions) SetPacketMeshFetcher(fetcher PacketMeshFetcher) {
	if f == nil {
		return
	}
	st := getPeerRemoteControlState(f, fetcher != nil)
	if st == nil {
		return
	}
	st.mu.Lock()
	st.fetcher = fetcher
	st.mu.Unlock()
}

// PacketMeshFetcher returns the attached PacketMeshFetcher, if any.
func (f *PeerSessions) PacketMeshFetcher() PacketMeshFetcher {
	st := getPeerRemoteControlState(f, false)
	if st == nil {
		return nil
	}
	st.mu.Lock()
	fetcher := st.fetcher
	st.mu.Unlock()
	return fetcher
}

// SetRemoteControlSwarmAPI sets an explicit local swarm backend for handling inbound control ops.
func (f *PeerSessions) SetRemoteControlSwarmAPI(api RemoteControlSwarmAPI) {
	if f == nil {
		return
	}
	st := getPeerRemoteControlState(f, api != nil)
	if st == nil {
		return
	}
	st.mu.Lock()
	st.swarmAPI = api
	st.mu.Unlock()
}

// SetRemoteControlRPCHandler registers a handler for inbound OpSwarmRPC requests.
func (f *PeerSessions) SetRemoteControlRPCHandler(fn RemoteControlRPCHandler) {
	if f == nil {
		return
	}
	st := getPeerRemoteControlState(f, fn != nil)
	if st == nil {
		return
	}
	st.mu.Lock()
	st.rpcHandler = fn
	st.mu.Unlock()
}

// SetOperatorReadHandler registers a handler for inbound OpOperatorRead requests.
func (f *PeerSessions) SetOperatorReadHandler(fn OperatorReadHandler) {
	if f == nil {
		return
	}
	st := getPeerRemoteControlState(f, fn != nil)
	if st == nil {
		return
	}
	st.mu.Lock()
	st.operatorReadHandler = fn
	st.mu.Unlock()
}

// SetRemoteControlWakeHandler registers a custom handler for inbound OpMemberWake notifications.
func (f *PeerSessions) SetRemoteControlWakeHandler(fn RemoteControlWakeHandler) {
	if f == nil {
		return
	}
	st := getPeerRemoteControlState(f, fn != nil)
	if st == nil {
		return
	}
	st.mu.Lock()
	st.wakeHandler = fn
	st.mu.Unlock()
}

// SetRemoteControlHostKind sets the advertised HostKind reported in swarm_list / swarm_init responses.
func (f *PeerSessions) SetRemoteControlHostKind(kind string) {
	if f == nil {
		return
	}
	st := getPeerRemoteControlState(f, true)
	st.mu.Lock()
	st.localHostKind = strings.ToLower(strings.TrimSpace(kind))
	st.mu.Unlock()
}

// SetRemoteControlTimeout configures the request/response correlation timeout for outbound RPC calls.
func (f *PeerSessions) SetRemoteControlTimeout(d time.Duration) {
	if f == nil || d <= 0 {
		return
	}
	st := getPeerRemoteControlState(f, true)
	st.mu.Lock()
	st.rpcTimeout = d
	st.mu.Unlock()
}

func (f *PeerSessions) resolvedHostKind() string {
	st := getPeerRemoteControlState(f, false)
	if st != nil {
		st.mu.Lock()
		hk := st.localHostKind
		st.mu.Unlock()
		if hk != "" {
			return hk
		}
	}
	f.mu.Lock()
	fn := f.localCapacityFn
	f.mu.Unlock()
	if fn != nil {
		capInfo := fn()
		if len(capInfo.HostKinds) > 0 && strings.TrimSpace(capInfo.HostKinds[0]) != "" {
			return strings.ToLower(strings.TrimSpace(capInfo.HostKinds[0]))
		}
	}
	return "unknown"
}

func (f *PeerSessions) resolvedSwarmAPI() RemoteControlSwarmAPI {
	if st := getPeerRemoteControlState(f, false); st != nil {
		st.mu.Lock()
		api := st.swarmAPI
		st.mu.Unlock()
		if api != nil {
			return api
		}
	}
	if f.operations != nil && f.operations.swarms != nil {
		if api, ok := f.operations.swarms.(RemoteControlSwarmAPI); ok {
			return api
		}
	}
	return nil
}

func (f *PeerSessions) resolvedRPCTimeout() time.Duration {
	if st := getPeerRemoteControlState(f, false); st != nil {
		st.mu.Lock()
		d := st.rpcTimeout
		st.mu.Unlock()
		if d > 0 {
			return d
		}
	}
	return DefaultRemoteRPCTimeout
}

func (f *PeerSessions) registerPendingCall(reqID, peerNum, expectedRespOp string) (chan remoteOpMessage, func()) {
	st := getPeerRemoteControlState(f, true)
	ch := make(chan remoteOpMessage, 1)
	st.mu.Lock()
	st.pending[reqID] = pendingRemoteControlCall{
		peerNum:        peerNum,
		expectedRespOp: expectedRespOp,
		ch:             ch,
	}
	st.mu.Unlock()
	return ch, func() {
		st.mu.Lock()
		delete(st.pending, reqID)
		st.mu.Unlock()
	}
}

func (f *PeerSessions) deliverPendingCall(reqID, peerNum string, op remoteOpMessage) error {
	if reqID == "" {
		return fmt.Errorf("%w: missing request_id on %s", ErrRemoteControlCorrelation, op.NectereOp)
	}
	st := getPeerRemoteControlState(f, false)
	if st == nil {
		return fmt.Errorf("%w: no pending calls for %s", ErrRemoteControlCorrelation, op.NectereOp)
	}
	st.mu.Lock()
	entry, ok := st.pending[reqID]
	if ok && entry.peerNum == peerNum && entry.expectedRespOp == op.NectereOp {
		delete(st.pending, reqID)
	} else {
		ok = false
	}
	st.mu.Unlock()
	if !ok {
		return fmt.Errorf("%w: unexpected response %s req_id=%q from peer %.16s", ErrRemoteControlCorrelation, op.NectereOp, reqID, peerNum)
	}
	select {
	case entry.ch <- op:
	default:
	}
	return nil
}

func (f *PeerSessions) ensureRemoteControlCircuit(ctx context.Context, peer string) (string, int, error) {
	if f == nil {
		return "", 0, errors.New("comlinkbridge: nil PeerSessions")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := f.InitializationError(); err != nil {
		return "", 0, err
	}
	if peerNum, pv, err := f.resolvePeerCircuit(ctx, peer); err == nil {
		return f.awaitControlCircuitHello(ctx, peerNum, pv)
	}

	f.mu.Lock()
	client := f.client
	f.mu.Unlock()
	if client == nil {
		return "", 0, errors.New("comlink federation bridge unavailable")
	}
	peerNum, err := client.ResolvePeerNumber(ctx, peer)
	if err != nil {
		return "", 0, err
	}

	now := time.Now().UTC()
	var c *hostCircuit
	var dialDone chan struct{}
	needDial := false

	f.mu.Lock()
	for {
		existing := f.circuits[peerNum]
		if existing == nil || existing.state == CircuitClosed {
			dialDone = make(chan struct{})
			c = &hostCircuit{
				peerNumber:   peerNum,
				peerSpec:     strings.TrimSpace(peer),
				state:        CircuitDialing,
				dialing:      true,
				dialDone:     dialDone,
				streams:      make(map[streamKey]*virtualStream),
				protocols:    make(map[string]string),
				lastActivity: now,
			}
			f.circuits[peerNum] = c
			needDial = true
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
				return "", 0, ctx.Err()
			}
		}
		pv := existing.protoVersion
		f.mu.Unlock()
		return f.awaitControlCircuitHello(ctx, peerNum, pv)
	}
	f.mu.Unlock()

	if needDial {
		callID, dialErr := client.Dial(ctx, peerNum)
		f.mu.Lock()
		c.dialing = false
		var closeDialDone chan struct{}
		if c.dialDone == dialDone {
			c.dialDone = nil
			closeDialDone = dialDone
		}
		if dialErr != nil {
			if cur := f.circuits[peerNum]; cur == c && cur.callID == "" && len(cur.streams) == 0 && !cur.inbound && !f.isWorkspacePeerLocked(peerNum) {
				cur.state = CircuitClosed
				delete(f.circuits, peerNum)
			}
			f.mu.Unlock()
			if closeDialDone != nil {
				close(closeDialDone)
			}
			return "", 0, fmt.Errorf("dial remote control peer %q: %w", peer, dialErr)
		}
		var dupCall string
		if cur := f.circuits[peerNum]; cur != c {
			if cur != nil && cur.state != CircuitClosed && cur.callID != callID {
				dupCall = callID
			}
		} else {
			c.callID = callID
			f.callToPeer[callID] = peerNum
		}
		f.mu.Unlock()
		if closeDialDone != nil {
			close(closeDialDone)
		}
		if dupCall != "" {
			_ = client.Hangup(ctx, dupCall)
		}
	}
	return f.awaitControlCircuitHello(ctx, peerNum, 0)
}

func (f *PeerSessions) awaitControlCircuitHello(ctx context.Context, peerNum string, cachedProto int) (string, int, error) {
	if cachedProto == ComlinkProtoV1 {
		return peerNum, ComlinkProtoV1, nil
	}
	f.mu.Lock()
	helloTO := f.helloTimeout
	c := f.circuits[peerNum]
	if c != nil && c.state == CircuitOnline && c.helloVerified {
		pv := c.protoVersion
		f.mu.Unlock()
		return peerNum, pv, nil
	}
	f.mu.Unlock()
	if helloTO <= 0 {
		helloTO = 2 * time.Second
	}
	deadline := time.Now().Add(helloTO + time.Second)
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		f.mu.Lock()
		cur := f.circuits[peerNum]
		if cur != nil && ((cur.state == CircuitOnline && cur.helloVerified) || cur.protoVersion == ComlinkProtoV1) {
			pv := cur.protoVersion
			f.mu.Unlock()
			return peerNum, pv, nil
		}
		f.mu.Unlock()
		if time.Now().After(deadline) {
			return peerNum, 0, fmt.Errorf("timed out waiting for v2 hello with peer %.16s", peerNum)
		}
		select {
		case <-ctx.Done():
			return "", 0, ctx.Err()
		case <-ticker.C:
		}
	}
}

func (f *PeerSessions) sendAndAwaitRemoteControl(ctx context.Context, peer, reqID, expectedRespOp string, op remoteOpMessage) (remoteOpMessage, error) {
	if f == nil {
		return remoteOpMessage{}, errors.New("comlinkbridge: nil PeerSessions")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	peerNum, protoVer, err := f.ensureRemoteControlCircuit(ctx, peer)
	if err != nil {
		return remoteOpMessage{}, err
	}
	if protoVer != ComlinkProtoV2 {
		return remoteOpMessage{}, fmt.Errorf("%w: peer %.16s uses protocol v%d (require v2)", ErrRemoteParentUnsupported, peerNum, protoVer)
	}

	ch, cleanup := f.registerPendingCall(reqID, peerNum, expectedRespOp)
	defer cleanup()

	if err := f.sendV2RawOp(ctx, peerNum, op, true); err != nil {
		return remoteOpMessage{}, err
	}

	timeout := f.resolvedRPCTimeout()
	waitCtx := ctx
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		waitCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	select {
	case resp := <-ch:
		return resp, nil
	case <-waitCtx.Done():
		return remoteOpMessage{}, fmt.Errorf("remote control %s timed out waiting for %s: %w", op.NectereOp, expectedRespOp, waitCtx.Err())
	}
}

func (f *PeerSessions) spillPayloadIfOversized(
	ctx context.Context,
	peerNum, reqID, swarmID string,
	raw json.RawMessage,
	buildProbe func(inline json.RawMessage, spill *RemotePayloadSpillRef) (remoteOpMessage, error),
) (json.RawMessage, *RemotePayloadSpillRef, error) {
	if len(raw) == 0 {
		return raw, nil, nil
	}
	needsSpill := len(raw) > RemoteControlSpillThreshold
	if !needsSpill && buildProbe != nil {
		probeMsg, err := buildProbe(raw, nil)
		if err != nil {
			return nil, nil, err
		}
		frameBytes, err := json.Marshal(probeMsg)
		if err != nil {
			return nil, nil, err
		}
		needsSpill = ShouldChunkFrame(frameBytes)
	}
	if !needsSpill {
		return raw, nil, nil
	}

	fetcher := f.PacketMeshFetcher()
	if fetcher == nil {
		return nil, nil, fmt.Errorf("%w (%d bytes)", ErrPacketSpillUnavailable, len(raw))
	}

	f.mu.Lock()
	authorID := f.daemonPub.ID()
	var priv ed25519.PrivateKey
	var pubHex string
	if len(f.daemonID.Signing) == ed25519.PrivateKeySize {
		priv = append(ed25519.PrivateKey(nil), f.daemonID.Signing...)
	}
	if len(f.daemonPub.Signing) == ed25519.PublicKeySize {
		pubHex = hex.EncodeToString(f.daemonPub.Signing)
	}
	f.mu.Unlock()

	if len(priv) != ed25519.PrivateKeySize {
		var genErr error
		pub, genPriv, genErr := ed25519.GenerateKey(nil)
		if genErr != nil {
			return nil, nil, genErr
		}
		priv = genPriv
		pubHex = hex.EncodeToString(pub)
		if authorID == "" {
			authorID = "rc-ephem-" + pubHex[:16]
		}
	}

	spillSwarm := rcNonEmpty(strings.TrimSpace(swarmID), "remote_control")
	streamID := "rc-spill-" + generateRandomHex(12)
	var peers []string
	if peerNum != "" {
		peers = []string{peerNum}
	}
	pubRes, err := fetcher.PublishStream(ctx, PublishStreamRequest{
		StreamID:   streamID,
		SwarmID:    spillSwarm,
		TaskID:     rcNonEmpty(reqID, "rpc"),
		Generation: 1,
		Kind:       PacketKindArtifact,
		AuthorID:   authorID,
		AuthorPriv: priv,
		Payload:    raw,
		Peers:      peers,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("publish remote control spill stream: %w", err)
	}
	sum := sha256.Sum256(raw)
	return nil, &RemotePayloadSpillRef{
		StreamID:     rcNonEmpty(pubRes.StreamID, streamID),
		SwarmID:      spillSwarm,
		TotalSHA256:  hex.EncodeToString(sum[:]),
		TotalBytes:   int64(len(raw)),
		MerkleRoot:   pubRes.Manifest.MerkleRoot,
		AuthorPubHex: pubHex,
	}, nil
}

func (f *PeerSessions) reassembleSpilledPayload(ctx context.Context, peerNum, fallbackSwarm string, inline json.RawMessage, spill *RemotePayloadSpillRef) (json.RawMessage, string, error) {
	if spill == nil {
		return inline, "", nil
	}
	if spill.StreamID == "" || !sha256HexRegex.MatchString(spill.TotalSHA256) || spill.TotalBytes <= 0 {
		return nil, "", fmt.Errorf("%w: invalid payload spill ref", ErrRemoteControlCorrupt)
	}
	fetcher := f.PacketMeshFetcher()
	if fetcher == nil {
		return nil, "", ErrPacketSpillUnavailable
	}

	var expPub ed25519.PublicKey
	f.mu.Lock()
	c := f.circuits[peerNum]
	if c != nil && c.peerPub != nil && len(c.peerPub.Signing) == ed25519.PublicKeySize {
		expPub = append(ed25519.PublicKey(nil), c.peerPub.Signing...)
	}
	f.mu.Unlock()

	if spill.AuthorPubHex != "" {
		rawPub, err := hex.DecodeString(spill.AuthorPubHex)
		if err != nil || len(rawPub) != ed25519.PublicKeySize {
			return nil, "", fmt.Errorf("%w: invalid spill author_pub_hex", ErrRemoteControlCorrupt)
		}
		if len(expPub) == ed25519.PublicKeySize && !ed25519.PublicKey(expPub).Equal(ed25519.PublicKey(rawPub)) {
			// Ephemeral key is allowed only if circuit didn't pin a signing key for this packet stream;
			// wait: prefer pinned peer pubkey if stream was signed by peer daemon, else explicit key when no mismatch.
			// Fail closed if peer has a known daemon pubkey and stream claims another daemon key.
			return nil, "", fmt.Errorf("%w: spill author_pub_hex mismatches verified peer key", ErrRemoteSessionInvalid)
		}
		if len(expPub) == 0 {
			expPub = ed25519.PublicKey(rawPub)
		}
	}

	fetchRes, err := fetcher.FetchStream(ctx, FetchStreamRequest{
		SwarmID:           rcNonEmpty(strings.TrimSpace(spill.SwarmID), fallbackSwarm, "remote_control"),
		StreamID:          spill.StreamID,
		ExpectedAuthorPub: expPub,
		ExpectedRoot:      spill.MerkleRoot,
		WaitForSeal:       true,
	})
	if err != nil {
		return nil, "", fmt.Errorf("fetch spilled RPC payload %s: %w", spill.StreamID, err)
	}
	if int64(len(fetchRes.Payload)) != spill.TotalBytes {
		return nil, "", fmt.Errorf("%w: spilled payload length %d != %d", ErrTransferChecksumMismatch, len(fetchRes.Payload), spill.TotalBytes)
	}
	gotSum := sha256.Sum256(fetchRes.Payload)
	if hex.EncodeToString(gotSum[:]) != spill.TotalSHA256 {
		return nil, "", fmt.Errorf("%w: spilled payload sha256 mismatch", ErrTransferChecksumMismatch)
	}
	return json.RawMessage(fetchRes.Payload), spill.StreamID, nil
}

// ListRemoteSwarms sends OpSwarmList to peer and correlates OpSwarmListResp.
func (f *PeerSessions) ListRemoteSwarms(ctx context.Context, peer string, req swarm.RemoteSwarmListRequest) (swarm.RemoteSwarmListResult, error) {
	reqID := "rc-list-" + generateRandomHex(12)
	msg, err := encodeRemoteControlOp(OpSwarmList, reqID, reqID, "", "", "", SwarmListOpPayload{
		RequestID: reqID,
		Request:   req,
	})
	if err != nil {
		return swarm.RemoteSwarmListResult{}, err
	}
	respMsg, err := f.sendAndAwaitRemoteControl(ctx, peer, reqID, OpSwarmListResp, msg)
	if err != nil {
		return swarm.RemoteSwarmListResult{}, err
	}
	resp, err := decodeRemoteControlPayload[SwarmListRespPayload](respMsg)
	if err != nil {
		return swarm.RemoteSwarmListResult{}, err
	}
	if !resp.OK {
		return swarm.RemoteSwarmListResult{}, errors.New(rcNonEmpty(resp.Error, "remote swarm_list failed"))
	}
	return resp.Result, nil
}

// InitRemoteSwarm sends OpSwarmInit to peer and correlates OpSwarmInitResp.
func (f *PeerSessions) InitRemoteSwarm(ctx context.Context, peer string, req swarm.RemoteSwarmInitRequest) (swarm.RemoteSwarmInitResult, error) {
	reqID := "rc-init-" + generateRandomHex(12)
	msg, err := encodeRemoteControlOp(OpSwarmInit, reqID, reqID, "", "", req.LocalConvID, SwarmInitOpPayload{
		RequestID: reqID,
		Request:   req,
	})
	if err != nil {
		return swarm.RemoteSwarmInitResult{}, err
	}
	respMsg, err := f.sendAndAwaitRemoteControl(ctx, peer, reqID, OpSwarmInitResp, msg)
	if err != nil {
		return swarm.RemoteSwarmInitResult{}, err
	}
	resp, err := decodeRemoteControlPayload[SwarmInitRespPayload](respMsg)
	if err != nil {
		return swarm.RemoteSwarmInitResult{}, err
	}
	if !resp.OK {
		return swarm.RemoteSwarmInitResult{}, errors.New(rcNonEmpty(resp.Error, "remote swarm_init failed"))
	}
	return resp.Result, nil
}

// JoinRemoteSwarm sends OpSwarmJoin to peer and correlates OpSwarmJoinResp.
func (f *PeerSessions) JoinRemoteSwarm(ctx context.Context, peer string, req swarm.JoinExternalMemberRequest) (swarm.JoinExternalMemberResult, error) {
	reqID := "rc-join-" + generateRandomHex(12)
	msg, err := encodeRemoteControlOp(OpSwarmJoin, reqID, reqID, req.SwarmID, req.MemberName, req.RemoteConvID, SwarmJoinOpPayload{
		RequestID: reqID,
		Request:   req,
	})
	if err != nil {
		return swarm.JoinExternalMemberResult{}, err
	}
	respMsg, err := f.sendAndAwaitRemoteControl(ctx, peer, reqID, OpSwarmJoinResp, msg)
	if err != nil {
		return swarm.JoinExternalMemberResult{}, err
	}
	resp, err := decodeRemoteControlPayload[SwarmJoinRespPayload](respMsg)
	if err != nil {
		return swarm.JoinExternalMemberResult{}, err
	}
	if !resp.OK {
		return swarm.JoinExternalMemberResult{}, errors.New(rcNonEmpty(resp.Error, "remote swarm_join failed"))
	}
	return resp.Result, nil
}

// CallRemoteSwarmRPC sends OpSwarmRPC (automatically spilling large params to PacketMeshFetcher)
// and correlates/reassembles OpSwarmRPCResp.
func (f *PeerSessions) CallRemoteSwarmRPC(ctx context.Context, peer string, req swarm.RemoteSwarmRPCRequest) (swarm.RemoteSwarmRPCResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	peerNum, protoVer, err := f.ensureRemoteControlCircuit(ctx, peer)
	if err != nil {
		return swarm.RemoteSwarmRPCResult{}, err
	}
	if protoVer != ComlinkProtoV2 {
		return swarm.RemoteSwarmRPCResult{}, fmt.Errorf("%w: peer %.16s uses protocol v%d (require v2)", ErrRemoteParentUnsupported, peerNum, protoVer)
	}

	reqID := "rc-rpc-" + generateRandomHex(12)
	inlineParams, spillRef, err := f.spillPayloadIfOversized(ctx, peerNum, reqID, req.SwarmID, req.Params, func(inline json.RawMessage, spill *RemotePayloadSpillRef) (remoteOpMessage, error) {
		return encodeRemoteControlOp(OpSwarmRPC, reqID, reqID, req.SwarmID, req.MemberName, req.ConvID, SwarmRPCOpPayload{
			RequestID:    reqID,
			SwarmID:      req.SwarmID,
			Method:       req.Method,
			MemberName:   req.MemberName,
			ConvID:       req.ConvID,
			SessionToken: req.SessionToken,
			Params:       inline,
			Spill:        spill,
		})
	})
	if err != nil {
		return swarm.RemoteSwarmRPCResult{}, err
	}

	msg, err := encodeRemoteControlOp(OpSwarmRPC, reqID, reqID, req.SwarmID, req.MemberName, req.ConvID, SwarmRPCOpPayload{
		RequestID:    reqID,
		SwarmID:      req.SwarmID,
		Method:       req.Method,
		MemberName:   req.MemberName,
		ConvID:       req.ConvID,
		SessionToken: req.SessionToken,
		Params:       inlineParams,
		Spill:        spillRef,
	})
	if err != nil {
		return swarm.RemoteSwarmRPCResult{}, err
	}

	ch, cleanup := f.registerPendingCall(reqID, peerNum, OpSwarmRPCResp)
	defer cleanup()

	if err := f.sendV2RawOp(ctx, peerNum, msg, true); err != nil {
		return swarm.RemoteSwarmRPCResult{}, err
	}

	waitCtx := ctx
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		waitCtx, cancel = context.WithTimeout(ctx, f.resolvedRPCTimeout())
		defer cancel()
	}
	var respMsg remoteOpMessage
	select {
	case respMsg = <-ch:
	case <-waitCtx.Done():
		return swarm.RemoteSwarmRPCResult{}, fmt.Errorf("remote swarm_rpc %q timed out: %w", req.Method, waitCtx.Err())
	}

	resp, err := decodeRemoteControlPayload[SwarmRPCRespPayload](respMsg)
	if err != nil {
		return swarm.RemoteSwarmRPCResult{}, err
	}
	rawResult, fetchedStreamID, err := f.reassembleSpilledPayload(ctx, peerNum, rcNonEmpty(resp.SwarmID, req.SwarmID), resp.Result, resp.Spill)
	if err != nil {
		return swarm.RemoteSwarmRPCResult{}, err
	}
	if !resp.OK {
		return swarm.RemoteSwarmRPCResult{
			SwarmID:  rcNonEmpty(resp.SwarmID, req.SwarmID),
			Method:   rcNonEmpty(resp.Method, req.Method),
			OK:       false,
			Error:    resp.Error,
			Spilled:  resp.Spill != nil,
			StreamID: fetchedStreamID,
		}, errors.New(rcNonEmpty(resp.Error, "remote swarm_rpc failed"))
	}
	return swarm.RemoteSwarmRPCResult{
		SwarmID:  rcNonEmpty(resp.SwarmID, req.SwarmID),
		Method:   rcNonEmpty(resp.Method, req.Method),
		OK:       true,
		Result:   rawResult,
		Spilled:  resp.Spill != nil,
		StreamID: fetchedStreamID,
	}, nil
}

// CallRemoteOperatorRead sends OpOperatorRead (strictly gated by IsAllowedOperatorRead,
// automatically spilling payloads >44 KiB over PacketMeshFetcher) and waits for OpOperatorReadResp.
func (f *PeerSessions) CallRemoteOperatorRead(ctx context.Context, peer string, req OperatorReadRequest) (OperatorReadResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if !IsAllowedOperatorRead(req.Method, req.Params) {
		return OperatorReadResult{}, fmt.Errorf("%w: method %q is not allowlisted", ErrOperatorReadDenied, req.Method)
	}
	peerNum, protoVer, err := f.ensureRemoteControlCircuit(ctx, peer)
	if err != nil {
		return OperatorReadResult{}, err
	}
	if protoVer != ComlinkProtoV2 {
		return OperatorReadResult{}, fmt.Errorf("%w: peer %.16s uses protocol v%d (require v2)", ErrRemoteParentUnsupported, peerNum, protoVer)
	}

	reqID := "rc-opread-" + generateRandomHex(12)
	inlineParams, spillRef, err := f.spillPayloadIfOversized(ctx, peerNum, reqID, req.SwarmID, req.Params, func(inline json.RawMessage, spill *RemotePayloadSpillRef) (remoteOpMessage, error) {
		return encodeRemoteControlOp(OpOperatorRead, reqID, reqID, req.SwarmID, "", "", OperatorReadOpPayload{
			RequestID: reqID,
			SwarmID:   req.SwarmID,
			Method:    req.Method,
			Params:    inline,
			Spill:     spill,
		})
	})
	if err != nil {
		return OperatorReadResult{}, err
	}

	msg, err := encodeRemoteControlOp(OpOperatorRead, reqID, reqID, req.SwarmID, "", "", OperatorReadOpPayload{
		RequestID: reqID,
		SwarmID:   req.SwarmID,
		Method:    req.Method,
		Params:    inlineParams,
		Spill:     spillRef,
	})
	if err != nil {
		return OperatorReadResult{}, err
	}

	ch, cleanup := f.registerPendingCall(reqID, peerNum, OpOperatorReadResp)
	defer cleanup()

	if err := f.sendV2RawOp(ctx, peerNum, msg, true); err != nil {
		return OperatorReadResult{}, err
	}

	waitCtx := ctx
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		waitCtx, cancel = context.WithTimeout(ctx, f.resolvedRPCTimeout())
		defer cancel()
	}
	var respMsg remoteOpMessage
	select {
	case respMsg = <-ch:
	case <-waitCtx.Done():
		return OperatorReadResult{}, fmt.Errorf("remote operator_read %q timed out: %w", req.Method, waitCtx.Err())
	}

	resp, err := decodeRemoteControlPayload[OperatorReadRespPayload](respMsg)
	if err != nil {
		return OperatorReadResult{}, err
	}
	rawResult, fetchedStreamID, err := f.reassembleSpilledPayload(ctx, peerNum, rcNonEmpty(resp.SwarmID, req.SwarmID), resp.Result, resp.Spill)
	if err != nil {
		return OperatorReadResult{}, err
	}
	if !resp.OK {
		return OperatorReadResult{
			SwarmID:  rcNonEmpty(resp.SwarmID, req.SwarmID),
			Method:   rcNonEmpty(resp.Method, req.Method),
			OK:       false,
			Error:    resp.Error,
			Spilled:  resp.Spill != nil,
			StreamID: fetchedStreamID,
		}, errors.New(rcNonEmpty(resp.Error, "remote operator_read failed"))
	}
	return OperatorReadResult{
		SwarmID:  rcNonEmpty(resp.SwarmID, req.SwarmID),
		Method:   rcNonEmpty(resp.Method, req.Method),
		OK:       true,
		Result:   rawResult,
		Spilled:  resp.Spill != nil,
		StreamID: fetchedStreamID,
	}, nil
}

func normalizeRCMemberName(name string) string {
	return strings.ToLower(strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(name), "@")))
}

func rcMintedMemberKey(peerNum, swarmID, normMember string) string {
	return "m:" + strings.TrimSpace(peerNum) + "\x00" + strings.TrimSpace(swarmID) + "\x00" + normMember
}

func rcMintedConvKey(peerNum, swarmID, convID string) string {
	return "c:" + strings.TrimSpace(peerNum) + "\x00" + strings.TrimSpace(swarmID) + "\x00" + strings.TrimSpace(convID)
}

func (f *PeerSessions) recordMintedRemoteSession(peerNum, swarmID, memberName, convID, token string, expiresAt time.Time) {
	st := getPeerRemoteControlState(f, true)
	if st == nil {
		return
	}
	peerNum = strings.TrimSpace(peerNum)
	swarmID = strings.TrimSpace(swarmID)
	normMember := normalizeRCMemberName(memberName)
	convID = strings.TrimSpace(convID)
	token = strings.TrimSpace(token)
	if peerNum == "" || swarmID == "" || token == "" || (normMember == "" && convID == "") {
		return
	}
	now := time.Now().UTC()
	if expiresAt.IsZero() {
		expiresAt = now.Add(DefaultRemoteSessionTTL)
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.mintedSessions == nil {
		st.mintedSessions = make(map[string]mintedRemoteSession)
	}
	for k, v := range st.mintedSessions {
		if !v.expiresAt.After(now) {
			delete(st.mintedSessions, k)
		}
	}
	if !expiresAt.After(now) {
		return
	}
	entry := mintedRemoteSession{token: token, expiresAt: expiresAt}
	if normMember != "" {
		st.mintedSessions[rcMintedMemberKey(peerNum, swarmID, normMember)] = entry
	}
	if convID != "" {
		st.mintedSessions[rcMintedConvKey(peerNum, swarmID, convID)] = entry
	}
}

func (f *PeerSessions) lookupMintedRemoteSession(peerNum, swarmID, memberName, convID string) string {
	st := getPeerRemoteControlState(f, false)
	if st == nil {
		return ""
	}
	peerNum = strings.TrimSpace(peerNum)
	swarmID = strings.TrimSpace(swarmID)
	normMember := normalizeRCMemberName(memberName)
	convID = strings.TrimSpace(convID)
	if peerNum == "" || swarmID == "" {
		return ""
	}
	now := time.Now().UTC()
	st.mu.Lock()
	defer st.mu.Unlock()
	if len(st.mintedSessions) == 0 {
		return ""
	}
	lookup := func(key string) string {
		entry, ok := st.mintedSessions[key]
		if !ok {
			return ""
		}
		if !entry.expiresAt.After(now) {
			delete(st.mintedSessions, key)
			return ""
		}
		return entry.token
	}
	if normMember != "" {
		if tok := lookup(rcMintedMemberKey(peerNum, swarmID, normMember)); tok != "" {
			return tok
		}
	}
	if convID != "" {
		if tok := lookup(rcMintedConvKey(peerNum, swarmID, convID)); tok != "" {
			return tok
		}
	}
	return ""
}

// WakeRemoteMember delivers OpMemberWake over Comlink v2 to peer.
func (f *PeerSessions) WakeRemoteMember(ctx context.Context, peer string, wake swarm.MemberWakeNotification) error {
	if f == nil {
		return errors.New("comlinkbridge: nil PeerSessions")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	peerNum, protoVer, err := f.ensureRemoteControlCircuit(ctx, peer)
	if err != nil {
		return err
	}
	if protoVer != ComlinkProtoV2 {
		return fmt.Errorf("%w: peer %q uses protocol v%d (require v2)", ErrRemoteParentUnsupported, peer, protoVer)
	}
	if strings.TrimSpace(wake.SessionToken) == "" {
		if tok := f.lookupMintedRemoteSession(peerNum, wake.SwarmID, wake.MemberName, wake.ConvID); tok != "" {
			wake.SessionToken = tok
		}
	}
	msgID := "rc-wake-" + generateRandomHex(12)
	msg, err := encodeRemoteControlOp(OpMemberWake, msgID, msgID, wake.SwarmID, wake.MemberName, wake.ConvID, MemberWakeOpPayload{
		Notification: wake,
	})
	if err != nil {
		return err
	}
	return f.sendV2RawOp(ctx, peerNum, msg, true)
}

// HandleRemoteControlOp processes an inbound Comlink v2 remote control-plane op.
// Ready for direct routing from PeerSessions inbound frame dispatch (T5 wiring).
func (f *PeerSessions) HandleRemoteControlOp(ctx context.Context, peerNum, callID string, rawFrameLen int, op remoteOpMessage) error {
	if f == nil {
		return errors.New("comlinkbridge: nil PeerSessions")
	}
	if !IsRemoteControlOp(op.NectereOp) {
		return fmt.Errorf("%w: unsupported remote control op %q", ErrRemoteControlCorrupt, op.NectereOp)
	}
	if rawFrameLen > MaxEventTextBytes {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		return fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, rawFrameLen, MaxEventTextBytes)
	}

	f.mu.Lock()
	c := f.circuits[peerNum]
	if c == nil || c.callID != callID || c.protoVersion != ComlinkProtoV2 || !c.helloVerified {
		wasV1 := c != nil && c.protoVersion == ComlinkProtoV1
		f.mu.Unlock()
		if wasV1 {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
			return fmt.Errorf("%w: peer %.16s uses non-v2 circuit", ErrRemoteParentUnsupported, peerNum)
		}
		return fmt.Errorf("%w: unverified/mismatched circuit for peer %.16s", ErrOperatorNotAllowed, peerNum)
	}
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	f.mu.Unlock()

	if op.MsgID != "" && f.isDuplicateMsg(peerNum, op.MsgID) {
		return nil
	}

	if ctx == nil {
		ctx = context.Background()
	}

	// Response ops correlate strictly to active outbound calls on the same peer circuit.
	switch op.NectereOp {
	case OpSwarmListResp:
		p, err := decodeRemoteControlPayload[SwarmListRespPayload](op)
		if err != nil {
			return err
		}
		return f.deliverPendingCall(rcNonEmpty(p.RequestID, op.OperationID), peerNum, op)
	case OpSwarmInitResp:
		p, err := decodeRemoteControlPayload[SwarmInitRespPayload](op)
		if err != nil {
			return err
		}
		return f.deliverPendingCall(rcNonEmpty(p.RequestID, op.OperationID), peerNum, op)
	case OpSwarmJoinResp:
		p, err := decodeRemoteControlPayload[SwarmJoinRespPayload](op)
		if err != nil {
			return err
		}
		return f.deliverPendingCall(rcNonEmpty(p.RequestID, op.OperationID), peerNum, op)
	case OpSwarmRPCResp:
		p, err := decodeRemoteControlPayload[SwarmRPCRespPayload](op)
		if err != nil {
			return err
		}
		return f.deliverPendingCall(rcNonEmpty(p.RequestID, op.OperationID), peerNum, op)
	case OpOperatorReadResp:
		p, err := decodeRemoteControlPayload[OperatorReadRespPayload](op)
		if err != nil {
			return err
		}
		return f.deliverPendingCall(rcNonEmpty(p.RequestID, op.OperationID), peerNum, op)
	}

	// OpMemberWake may originate from an allowlisted operator OR an allowlisted parent.
	if op.NectereOp == OpMemberWake {
		if !f.IsAllowedOperator(peerNum, meta.PeerPubID) && !f.IsAllowedParent(peerNum, meta.PeerPubID) {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
			return fmt.Errorf("%w (%w): peer %.16s rejected for %s", ErrOperatorNotAllowed, ErrPeerNotAllowed, peerNum, op.NectereOp)
		}
		return f.handleInboundMemberWake(ctx, meta, op)
	}

	// Control-plane request ops enforce fail-closed NECTERE_COMLINK_ALLOWED_OPERATORS.
	if !f.IsAllowedOperator(peerNum, meta.PeerPubID) {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		log.Printf("[comlinkbridge/remote_control] rejected unauthorized %s from peer %.16s", op.NectereOp, peerNum)
		return fmt.Errorf("%w (%w): peer %.16s rejected for %s", ErrOperatorNotAllowed, ErrPeerNotAllowed, peerNum, op.NectereOp)
	}

	switch op.NectereOp {
	case OpSwarmList:
		return f.handleInboundSwarmList(ctx, meta, op)
	case OpSwarmInit:
		return f.handleInboundSwarmInit(ctx, meta, op)
	case OpSwarmJoin:
		return f.handleInboundSwarmJoin(ctx, meta, op)
	case OpSwarmRPC:
		return f.handleInboundSwarmRPC(ctx, meta, op)
	case OpOperatorRead:
		return f.handleInboundOperatorRead(ctx, meta, op)
	default:
		return fmt.Errorf("%w: unexpected op %q", ErrRemoteControlCorrupt, op.NectereOp)
	}
}

func (f *PeerSessions) sendControlResp(ctx context.Context, peerNum, opName, reqID, swarmID, memberName, convID string, payload any) error {
	msg, err := encodeRemoteControlOp(opName, "rc-resp-"+generateRandomHex(8), reqID, swarmID, memberName, convID, payload)
	if err != nil {
		return err
	}
	return f.sendV2RawOp(ctx, peerNum, msg, true)
}

func (f *PeerSessions) handleInboundSwarmList(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error {
	p, err := decodeRemoteControlPayload[SwarmListOpPayload](op)
	if err != nil {
		return err
	}
	reqID := rcNonEmpty(p.RequestID, op.OperationID)
	swarms := f.resolvedSwarmAPI()
	if swarms == nil {
		_ = f.sendControlResp(ctx, meta.PeerNumber, OpSwarmListResp, reqID, "", "", "", SwarmListRespPayload{
			RequestID: reqID,
			OK:        false,
			Error:     "swarm manager unavailable",
		})
		return errors.New("comlinkbridge: swarm manager unavailable for OpSwarmList")
	}
	res := swarm.RemoteSwarmListResult{
		Swarms:   swarms.ListSwarmsSummary(p.Request),
		HostKind: f.resolvedHostKind(),
		Peer:     meta.PeerNumber,
		ListedAt: time.Now().UTC(),
	}
	return f.sendControlResp(ctx, meta.PeerNumber, OpSwarmListResp, reqID, "", "", "", SwarmListRespPayload{
		RequestID: reqID,
		OK:        true,
		Result:    res,
	})
}

func (f *PeerSessions) handleInboundSwarmInit(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error {
	p, err := decodeRemoteControlPayload[SwarmInitOpPayload](op)
	if err != nil {
		return err
	}
	reqID := rcNonEmpty(p.RequestID, op.OperationID)
	swarms := f.resolvedSwarmAPI()
	if swarms == nil {
		_ = f.sendControlResp(ctx, meta.PeerNumber, OpSwarmInitResp, reqID, "", "", "", SwarmInitRespPayload{
			RequestID: reqID,
			OK:        false,
			Error:     "swarm manager unavailable",
		})
		return errors.New("comlinkbridge: swarm manager unavailable for OpSwarmInit")
	}

	snap, initErr := swarms.InitSwarm(ctx, p.Request.InitRequest)
	if initErr != nil {
		_ = f.sendControlResp(ctx, meta.PeerNumber, OpSwarmInitResp, reqID, "", "", p.Request.LocalConvID, SwarmInitRespPayload{
			RequestID: reqID,
			OK:        false,
			Error:     initErr.Error(),
		})
		return initErr
	}

	initConvID := rcNonEmpty(p.Request.LocalConvID, snap.CoordinatorConvID)
	hostKind := f.resolvedHostKind()
	tok, tokErr := f.MintRemoteSessionToken(RemoteSessionClaims{
		SwarmID:  snap.SwarmID,
		Peer:     meta.PeerNumber,
		Member:   swarm.RoleCoordinator,
		Role:     swarm.RoleCoordinator,
		ConvID:   initConvID,
		HostKind: rcNonEmpty(p.Request.HostKind, hostKind),
	}, DefaultRemoteSessionTTL)
	if tokErr != nil {
		_ = f.sendControlResp(ctx, meta.PeerNumber, OpSwarmInitResp, reqID, snap.SwarmID, "", "", SwarmInitRespPayload{
			RequestID: reqID,
			OK:        false,
			Error:     tokErr.Error(),
		})
		return tokErr
	}
	f.recordMintedRemoteSession(meta.PeerNumber, snap.SwarmID, swarm.RoleCoordinator, initConvID, tok, time.Now().UTC().Add(DefaultRemoteSessionTTL))

	var summaryPtr *swarm.SwarmSummary
	for _, s := range swarms.ListSwarmsSummary(swarm.RemoteSwarmListRequest{}) {
		if s.SwarmID == snap.SwarmID {
			cp := s
			summaryPtr = &cp
			break
		}
	}
	return f.sendControlResp(ctx, meta.PeerNumber, OpSwarmInitResp, reqID, snap.SwarmID, swarm.RoleCoordinator, snap.CoordinatorConvID, SwarmInitRespPayload{
		RequestID: reqID,
		OK:        true,
		Result: swarm.RemoteSwarmInitResult{
			SwarmID:       snap.SwarmID,
			CoordinatorID: snap.CoordinatorConvID,
			SessionToken:  tok,
			Summary:       summaryPtr,
			HostKind:      hostKind,
		},
	})
}

func (f *PeerSessions) handleInboundSwarmJoin(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error {
	p, err := decodeRemoteControlPayload[SwarmJoinOpPayload](op)
	if err != nil {
		return err
	}
	reqID := rcNonEmpty(p.RequestID, op.OperationID)
	swarms := f.resolvedSwarmAPI()
	if swarms == nil {
		_ = f.sendControlResp(ctx, meta.PeerNumber, OpSwarmJoinResp, reqID, p.Request.SwarmID, p.Request.MemberName, "", SwarmJoinRespPayload{
			RequestID: reqID,
			OK:        false,
			Error:     "swarm manager unavailable",
		})
		return errors.New("comlinkbridge: swarm manager unavailable for OpSwarmJoin")
	}

	// Bind peer identity from the authenticated Comlink circuit so callers cannot spoof Peer.
	joinReq := p.Request
	joinReq.Peer = meta.PeerNumber
	joinRes, joinErr := swarms.JoinExternalMember(ctx, joinReq)
	if joinErr != nil {
		_ = f.sendControlResp(ctx, meta.PeerNumber, OpSwarmJoinResp, reqID, joinReq.SwarmID, joinReq.MemberName, joinReq.RemoteConvID, SwarmJoinRespPayload{
			RequestID: reqID,
			OK:        false,
			Error:     joinErr.Error(),
		})
		return joinErr
	}

	hostKind := rcNonEmpty(joinRes.HostKind, joinReq.HostKind, f.resolvedHostKind())
	tok, tokErr := f.MintRemoteSessionToken(RemoteSessionClaims{
		SwarmID:  joinRes.SwarmID,
		Peer:     meta.PeerNumber,
		Member:   joinRes.Member.Name,
		Role:     joinRes.Member.Role,
		ConvID:   joinRes.ConvID,
		HostKind: hostKind,
	}, DefaultRemoteSessionTTL)
	if tokErr != nil {
		_ = f.sendControlResp(ctx, meta.PeerNumber, OpSwarmJoinResp, reqID, joinRes.SwarmID, joinRes.Member.Name, joinRes.ConvID, SwarmJoinRespPayload{
			RequestID: reqID,
			OK:        false,
			Error:     tokErr.Error(),
		})
		return tokErr
	}
	joinRes.SessionToken = tok
	joinRes.HostKind = hostKind
	f.recordMintedRemoteSession(meta.PeerNumber, joinRes.SwarmID, joinRes.Member.Name, joinRes.ConvID, tok, time.Now().UTC().Add(DefaultRemoteSessionTTL))
	return f.sendControlResp(ctx, meta.PeerNumber, OpSwarmJoinResp, reqID, joinRes.SwarmID, joinRes.Member.Name, joinRes.ConvID, SwarmJoinRespPayload{
		RequestID: reqID,
		OK:        true,
		Result:    *joinRes,
	})
}

func (f *PeerSessions) handleInboundSwarmRPC(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error {
	p, err := decodeRemoteControlPayload[SwarmRPCOpPayload](op)
	if err != nil {
		return err
	}
	reqID := rcNonEmpty(p.RequestID, op.OperationID)
	sendErr := func(rpcErr error) error {
		_ = f.sendControlResp(ctx, meta.PeerNumber, OpSwarmRPCResp, reqID, p.SwarmID, p.MemberName, p.ConvID, SwarmRPCRespPayload{
			RequestID: reqID,
			SwarmID:   p.SwarmID,
			Method:    p.Method,
			OK:        false,
			Error:     rpcErr.Error(),
		})
		return rpcErr
	}

	if strings.TrimSpace(p.SwarmID) == "" || strings.TrimSpace(p.Method) == "" {
		return sendErr(fmt.Errorf("%w: swarm_id and method are required", ErrRemoteControlCorrupt))
	}
	claims, err := f.VerifyRemoteSessionToken(p.SessionToken, RemoteSessionScope{
		SwarmID:    p.SwarmID,
		Peer:       meta.PeerNumber,
		MemberName: p.MemberName,
		ConvID:     p.ConvID,
	})
	if err != nil {
		return sendErr(err)
	}
	f.recordMintedRemoteSession(
		meta.PeerNumber,
		rcNonEmpty(p.SwarmID, claims.SwarmID),
		rcNonEmpty(claims.Member, p.MemberName),
		rcNonEmpty(claims.ConvID, p.ConvID),
		p.SessionToken,
		time.Unix(claims.ExpiresAt, 0).UTC(),
	)

	rawParams, _, err := f.reassembleSpilledPayload(ctx, meta.PeerNumber, p.SwarmID, p.Params, p.Spill)
	if err != nil {
		return sendErr(err)
	}

	rpcReq := swarm.RemoteSwarmRPCRequest{
		SwarmID:      p.SwarmID,
		Method:       p.Method,
		MemberName:   rcNonEmpty(p.MemberName, claims.Member),
		ConvID:       rcNonEmpty(p.ConvID, claims.ConvID),
		SessionToken: p.SessionToken,
		Params:       rawParams,
	}

	var rpcRes swarm.RemoteSwarmRPCResult
	var rpcErr error
	var handler RemoteControlRPCHandler
	if st := getPeerRemoteControlState(f, false); st != nil {
		st.mu.Lock()
		handler = st.rpcHandler
		st.mu.Unlock()
	}
	if handler != nil {
		rpcRes, rpcErr = handler(ctx, meta, rpcReq)
	} else {
		rpcRes, rpcErr = f.handleDefaultSwarmRPC(rpcReq)
	}
	if rpcErr != nil {
		return sendErr(rpcErr)
	}
	if !rpcRes.OK && rpcRes.Error != "" {
		return sendErr(errors.New(rpcRes.Error))
	}

	inlineResp, respSpill, spillErr := f.spillPayloadIfOversized(ctx, meta.PeerNumber, reqID, p.SwarmID, rpcRes.Result, func(inline json.RawMessage, spill *RemotePayloadSpillRef) (remoteOpMessage, error) {
		return encodeRemoteControlOp(OpSwarmRPCResp, "rc-resp-probe", reqID, p.SwarmID, p.MemberName, p.ConvID, SwarmRPCRespPayload{
			RequestID: reqID,
			SwarmID:   p.SwarmID,
			Method:    p.Method,
			OK:        true,
			Result:    inline,
			Spill:     spill,
		})
	})
	if spillErr != nil {
		return sendErr(spillErr)
	}

	return f.sendControlResp(ctx, meta.PeerNumber, OpSwarmRPCResp, reqID, p.SwarmID, p.MemberName, p.ConvID, SwarmRPCRespPayload{
		RequestID: reqID,
		SwarmID:   rcNonEmpty(rpcRes.SwarmID, p.SwarmID),
		Method:    rcNonEmpty(rpcRes.Method, p.Method),
		OK:        true,
		Result:    inlineResp,
		Spill:     respSpill,
	})
}

func (f *PeerSessions) handleInboundOperatorRead(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error {
	p, err := decodeRemoteControlPayload[OperatorReadOpPayload](op)
	if err != nil {
		return err
	}
	reqID := rcNonEmpty(p.RequestID, op.OperationID)
	sendErr := func(opErr error) error {
		_ = f.sendControlResp(ctx, meta.PeerNumber, OpOperatorReadResp, reqID, p.SwarmID, "", "", OperatorReadRespPayload{
			RequestID: reqID,
			SwarmID:   p.SwarmID,
			Method:    p.Method,
			OK:        false,
			Error:     opErr.Error(),
		})
		return opErr
	}

	if strings.TrimSpace(p.Method) == "" {
		return sendErr(fmt.Errorf("%w: method is required", ErrRemoteControlCorrupt))
	}

	rawParams, _, err := f.reassembleSpilledPayload(ctx, meta.PeerNumber, p.SwarmID, p.Params, p.Spill)
	if err != nil {
		return sendErr(err)
	}

	if !IsAllowedOperatorRead(p.Method, rawParams) {
		return sendErr(fmt.Errorf("%w: method %q is not allowlisted for OpOperatorRead", ErrOperatorReadDenied, p.Method))
	}

	var handler OperatorReadHandler
	if st := getPeerRemoteControlState(f, false); st != nil {
		st.mu.Lock()
		handler = st.operatorReadHandler
		st.mu.Unlock()
	}
	if handler == nil {
		return sendErr(errors.New("comlinkbridge: operator read handler unavailable"))
	}

	opReq := OperatorReadRequest{
		SwarmID: p.SwarmID,
		Method:  p.Method,
		Params:  rawParams,
	}
	res, err := handler(ctx, meta, opReq)
	if err != nil {
		return sendErr(err)
	}
	if !res.OK && res.Error != "" {
		return sendErr(errors.New(res.Error))
	}

	inlineResp, respSpill, spillErr := f.spillPayloadIfOversized(ctx, meta.PeerNumber, reqID, rcNonEmpty(res.SwarmID, p.SwarmID), res.Result, func(inline json.RawMessage, spill *RemotePayloadSpillRef) (remoteOpMessage, error) {
		return encodeRemoteControlOp(OpOperatorReadResp, "rc-opread-resp-probe", reqID, rcNonEmpty(res.SwarmID, p.SwarmID), "", "", OperatorReadRespPayload{
			RequestID: reqID,
			SwarmID:   rcNonEmpty(res.SwarmID, p.SwarmID),
			Method:    rcNonEmpty(res.Method, p.Method),
			OK:        true,
			Result:    inline,
			Spill:     spill,
		})
	})
	if spillErr != nil {
		return sendErr(spillErr)
	}

	return f.sendControlResp(ctx, meta.PeerNumber, OpOperatorReadResp, reqID, rcNonEmpty(res.SwarmID, p.SwarmID), "", "", OperatorReadRespPayload{
		RequestID: reqID,
		SwarmID:   rcNonEmpty(res.SwarmID, p.SwarmID),
		Method:    rcNonEmpty(res.Method, p.Method),
		OK:        true,
		Result:    inlineResp,
		Spill:     respSpill,
	})
}

func (f *PeerSessions) handleDefaultSwarmRPC(req swarm.RemoteSwarmRPCRequest) (swarm.RemoteSwarmRPCResult, error) {
	swarms := f.resolvedSwarmAPI()
	if swarms == nil {
		return swarm.RemoteSwarmRPCResult{}, errors.New("comlinkbridge: swarm manager unavailable for OpSwarmRPC")
	}
	switch req.Method {
	case "swarm.list", "list_swarms":
		list := swarms.ListSwarmsSummary(swarm.RemoteSwarmListRequest{})
		raw, err := json.Marshal(list)
		if err != nil {
			return swarm.RemoteSwarmRPCResult{}, err
		}
		return swarm.RemoteSwarmRPCResult{SwarmID: req.SwarmID, Method: req.Method, OK: true, Result: raw}, nil
	case "swarm.status", "swarm.summary":
		for _, s := range swarms.ListSwarmsSummary(swarm.RemoteSwarmListRequest{}) {
			if s.SwarmID == req.SwarmID {
				raw, err := json.Marshal(s)
				if err != nil {
					return swarm.RemoteSwarmRPCResult{}, err
				}
				return swarm.RemoteSwarmRPCResult{SwarmID: req.SwarmID, Method: req.Method, OK: true, Result: raw}, nil
			}
		}
		return swarm.RemoteSwarmRPCResult{}, fmt.Errorf("swarm %q not found", req.SwarmID)
	default:
		return swarm.RemoteSwarmRPCResult{}, fmt.Errorf("unsupported remote control RPC method %q", req.Method)
	}
}

type remoteAttachmentStoreProvider interface {
	RemoteAttachmentStore() (*swarm.RemoteAttachmentStore, error)
}

func (f *PeerSessions) handleInboundMemberWake(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error {
	p, err := decodeRemoteControlPayload[MemberWakeOpPayload](op)
	if err != nil {
		return err
	}
	wake := p.Notification
	wake.Peer = meta.PeerNumber

	swarms := f.resolvedSwarmAPI()
	var matchedAttachment *swarm.RemoteAttachment
	if provider, ok := swarms.(remoteAttachmentStoreProvider); ok {
		if store, sErr := provider.RemoteAttachmentStore(); sErr == nil && store != nil {
			if att, found := store.FindByRemote(meta.PeerNumber, wake.SwarmID, wake.MemberName); found {
				matchedAttachment = &att
			} else if wake.ConvID != "" && wake.SwarmID != "" {
				if att, found := store.Get(wake.ConvID, wake.SwarmID); found &&
					(att.Peer == "" || att.Peer == meta.PeerNumber) &&
					(att.RemoteSwarmID == "" || att.RemoteSwarmID == wake.SwarmID) {
					matchedAttachment = &att
				}
			}
		}
	}

	if matchedAttachment != nil && matchedAttachment.SessionToken != "" {
		if wake.SessionToken == "" || !equalConstantTimeStr(wake.SessionToken, matchedAttachment.SessionToken) {
			return ErrRemoteSessionInvalid
		}
	} else if wake.SessionToken != "" {
		if _, err := f.VerifyRemoteSessionToken(wake.SessionToken, RemoteSessionScope{
			SwarmID:    wake.SwarmID,
			Peer:       meta.PeerNumber,
			MemberName: wake.MemberName,
			ConvID:     wake.ConvID,
		}); err != nil {
			return err
		}
	}
	if matchedAttachment != nil {
		if wake.ConvID == "" {
			wake.ConvID = matchedAttachment.LocalConvID
		}
		if matchedAttachment.SwarmID != "" {
			wake.SwarmID = matchedAttachment.SwarmID
		}
	}

	var wakeFn RemoteControlWakeHandler
	if st := getPeerRemoteControlState(f, false); st != nil {
		st.mu.Lock()
		wakeFn = st.wakeHandler
		st.mu.Unlock()
	}
	if wakeFn != nil {
		return wakeFn(ctx, meta, wake)
	}
	if swarms == nil {
		return errors.New("comlinkbridge: swarm manager unavailable for OpMemberWake")
	}
	return swarms.WakeExternalMember(wake)
}
