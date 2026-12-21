package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"runtime"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

const (
	// OpComputeReq carries a verified request-response compute exchange payload.
	OpComputeReq = "compute_req"
	// OpComputeResp carries the correlated response for an OpComputeReq frame.
	OpComputeResp = "compute_resp"

	defaultComputeRPCTimeout = 30 * time.Second
	maxComputeRPCTimeout     = 5 * time.Minute
	// maxComputePayloadBytes bounds raw compute request/response bytes so that
	// base64 + JSON envelope stays strictly within FrameChunkTriggerBytes (56000).
	maxComputePayloadBytes = 36 * 1024
	// maxComputeWirePayloadBytes bounds the JSON-encoded compute wire envelope
	// inside remoteOpMessage.Payload.
	maxComputeWirePayloadBytes = 52 * 1024
	maxComputeWireErrorBytes   = 2048
	defaultComputeQuoteMaxAge  = 90 * time.Second
	maxComputeQuoteFutureSkew  = 2 * time.Second
	maxComputeQuoteExpiryAhead = 15 * time.Minute
)

var (
	// ErrComputeDisabled is returned when a remote peer has no registered compute
	// handler for the calling peer.
	ErrComputeDisabled = errors.New("comlinkbridge: compute handler not enabled for peer")
	// ErrComputeCircuitClosed is returned when a verified compute circuit closes or
	// disconnects while an RPC is in flight or before a call is answered.
	ErrComputeCircuitClosed = errors.New("comlinkbridge: compute circuit closed or disconnected")
	// ErrComputePeerRequired is returned when a compute call omits a valid peer identity.
	ErrComputePeerRequired = errors.New("comlinkbridge: compute peer is required")
)

// IsComputeOp reports whether op is one of the paired-host compute exchange wire ops
// (OpComputeReq / OpComputeResp).
func IsComputeOp(op string) bool {
	if !bridgeAPrintableASCII(op) {
		return false
	}
	out, err := DecideBridgeAComputeOpsCompute(DecideBridgeAComputeOpsComputeInput{Op: op})
	return err == nil && out.Allowed
}

func isComputeScopedAllowedOp(op string) bool {
	if !bridgeAPrintableASCII(op) {
		return false
	}
	out, err := DecideBridgeAComputeOpsScoped(DecideBridgeAComputeOpsScopedInput{Op: op})
	return err == nil && out.Allowed
}

func (f *PeerSessions) isComputeScopedPeer(peerNum string) bool {
	if f == nil || peerNum == "" {
		return false
	}
	st := f.loadComputeState()
	if st == nil {
		return false
	}
	st.mu.Lock()
	_, ok := st.peers[peerNum]
	st.mu.Unlock()
	return ok
}

type computeWireRequest struct {
	RequestID      string `json:"request_id"`
	Payload        []byte `json:"payload,omitempty"`
	TimeoutMs      int64  `json:"timeout_ms,omitempty"`
	DeadlineUnixMs int64  `json:"deadline_unix_ms,omitempty"`
}

type computeWireResponse struct {
	RequestID string `json:"request_id"`
	Payload   []byte `json:"payload,omitempty"`
	Error     string `json:"error,omitempty"`
}

// ComputeQuoteFunc produces a fresh, expiring compute.Quote for a bound peer.
type ComputeQuoteFunc = func() compute.Quote

// ComputeHandlerFunc serves an authenticated compute request bound to exact (peer, call).
type ComputeHandlerFunc = func(ctx context.Context, peer, call string, payload []byte) ([]byte, error)

type computePeerBinding struct {
	quote  ComputeQuoteFunc
	handle ComputeHandlerFunc
}

type pendingComputeRPC struct {
	ch      chan computeWireResponse
	peerNum string
	callID  string
	cancel  context.CancelCauseFunc
}

type peerComputeState struct {
	mu                sync.Mutex
	peers             map[string]computePeerBinding // canonical 128-char peerNum -> binding
	peerGen           map[string]uint64             // canonical peerNum -> monotonic SetCompute binding generation
	latestPublishedAt map[string]time.Time          // canonical peerNum -> latest sampleAt already completed/withdrawn
	bindingSeq        uint64                        // monotonic counter incremented on every SetCompute bind/clear
	lastAdvertised    time.Time                     // strictly monotonic timestamp floor for outbound HostCapacity.UpdatedAt
	aliases           map[string]string             // lower(peerSpec) -> canonical peerNum
	pending           map[string]pendingComputeRPC  // reqID -> waiter bound to exact (peerNum, callID)
	nowFn             func() time.Time              // optional test clock; defaults to time.Now().UTC()
	beforeSendHook    func(peerNum, callID string)  // test-only hook between registration and SayFrame
}

var (
	computeStateMu sync.RWMutex
	computeStates  = make(map[weak.Pointer[PeerSessions]]*peerComputeState)
)

func cleanupPeerComputeState(wp weak.Pointer[PeerSessions]) {
	computeStateMu.Lock()
	delete(computeStates, wp)
	computeStateMu.Unlock()
}

func (f *PeerSessions) getOrCreateComputeState() *peerComputeState {
	wp := weak.Make(f)
	computeStateMu.RLock()
	st := computeStates[wp]
	computeStateMu.RUnlock()
	if st != nil {
		return st
	}
	computeStateMu.Lock()
	st = computeStates[wp]
	existed := st != nil
	if !existed {
		st = &peerComputeState{
			peers:             make(map[string]computePeerBinding),
			peerGen:           make(map[string]uint64),
			latestPublishedAt: make(map[string]time.Time),
			aliases:           make(map[string]string),
			pending:           make(map[string]pendingComputeRPC),
		}
		computeStates[wp] = st
	}
	computeStateMu.Unlock()
	if !existed {
		runtime.AddCleanup(f, cleanupPeerComputeState, wp)
	}
	return st
}

func (f *PeerSessions) loadComputeState() *peerComputeState {
	if f == nil {
		return nil
	}
	wp := weak.Make(f)
	computeStateMu.RLock()
	st := computeStates[wp]
	computeStateMu.RUnlock()
	return st
}

func (f *PeerSessions) computeNow() time.Time {
	if st := f.loadComputeState(); st != nil {
		st.mu.Lock()
		fn := st.nowFn
		st.mu.Unlock()
		if fn != nil {
			return fn().UTC()
		}
	}
	return time.Now().UTC()
}

func (st *peerComputeState) nextMonotonicComputeTimeLocked() time.Time {
	var now time.Time
	if st.nowFn != nil {
		now = st.nowFn().UTC()
	} else {
		now = time.Now().UTC()
	}
	if !st.lastAdvertised.IsZero() && !now.After(st.lastAdvertised) {
		now = st.lastAdvertised.Add(time.Nanosecond)
	}
	st.lastAdvertised = now
	return now
}

// nextMonotonicComputeTime returns a UTC timestamp that strictly increases across
// consecutive outbound HostCapacity / quote publications on this PeerSessions so
// receivers can deterministically reject older/reordered samples (including after
// quote withdrawal via SetCompute(peer, nil, nil)).
func (f *PeerSessions) nextMonotonicComputeTime() time.Time {
	st := f.getOrCreateComputeState()
	st.mu.Lock()
	now := st.nextMonotonicComputeTimeLocked()
	st.mu.Unlock()
	return now
}

// liveComputeQuoteLocked returns a cloned copy of c.capacity.ComputeQuote iff
// the circuit is currently compute-authorized, both sample freshness timestamps
// are present and within defaultComputeQuoteMaxAge, and the quote is non-expired
// and valid at now. Pure read-only check: never mutates c.
func (f *PeerSessions) liveComputeQuoteLocked(c *hostCircuit, peerNum, callID string, now time.Time) *compute.Quote {
	if c == nil || c.capacity.ComputeQuote == nil {
		return nil
	}
	if _, _, _, err := f.checkComputeCircuitLocked(peerNum, callID, nil, false); err != nil {
		return nil
	}
	if c.capacity.UpdatedAt.IsZero() || now.Sub(c.capacity.UpdatedAt) > defaultComputeQuoteMaxAge {
		return nil
	}
	if c.computeQuoteUpdatedAt.IsZero() || now.Sub(c.computeQuoteUpdatedAt) > defaultComputeQuoteMaxAge {
		return nil
	}
	q := *c.capacity.ComputeQuote
	if !isFreshComputeQuote(q, now) {
		return nil
	}
	return &q
}

// applyIncomingComputeQuoteLocked is the single central helper that applies
// incoming HostCapacity.ComputeQuote updates with monotonic sample ordering and
// preserved freshness timestamps. Callers must invoke this ONLY when committing
// incoming onto c.capacity (never before deciding whether to discard an update).
func (f *PeerSessions) applyIncomingComputeQuoteLocked(c *hostCircuit, peerNum, callID string, incoming *HostCapacity, now time.Time, allowIncomingQuote bool) {
	if c == nil || incoming == nil {
		return
	}
	if !allowIncomingQuote {
		live := f.liveComputeQuoteLocked(c, peerNum, callID, now)
		incoming.ComputeQuote = live
		if live == nil {
			c.computeQuoteUpdatedAt = time.Time{}
		}
		return
	}
	// Reject excessive future clock skew without poisoning lastComputeCapAdvertisedAt.
	if !incoming.UpdatedAt.IsZero() && incoming.UpdatedAt.After(now.Add(maxComputeQuoteFutureSkew)) {
		incoming.ComputeQuote = nil
		c.computeQuoteUpdatedAt = time.Time{}
		return
	}
	// Strict monotonic sample ordering: equal or older UpdatedAt (including replays)
	// never refresh receipt age or restore stale/expired quotes.
	superseded := !incoming.UpdatedAt.IsZero() && !c.lastComputeCapAdvertisedAt.IsZero() && !incoming.UpdatedAt.After(c.lastComputeCapAdvertisedAt)
	if superseded {
		live := f.liveComputeQuoteLocked(c, peerNum, callID, now)
		incoming.ComputeQuote = live
		if live == nil {
			c.computeQuoteUpdatedAt = time.Time{}
		}
		return
	}
	_, _, _, authErr := f.checkComputeCircuitLocked(peerNum, callID, nil, false)
	if authErr != nil || !isFreshAdvertisedComputeQuote(incoming, now) {
		incoming.ComputeQuote = nil
		c.computeQuoteUpdatedAt = time.Time{}
	} else {
		c.computeQuoteUpdatedAt = clampedQuoteUpdatedAt(incoming.UpdatedAt, now)
	}
	if !incoming.UpdatedAt.IsZero() {
		c.lastComputeCapAdvertisedAt = incoming.UpdatedAt
	}
}

// sanitizedHostCapacityLocked clones c.capacity while filtering ComputeQuote at
// read time for current authorization, expiry, and freshness while preserving all
// ordinary non-compute HostCapacity fields.
func (f *PeerSessions) sanitizedHostCapacityLocked(c *hostCircuit, now time.Time) HostCapacity {
	if c == nil {
		return HostCapacity{}
	}
	capInfo := cloneHostCapacity(c.capacity)
	if capInfo.ComputeQuote != nil {
		if now.IsZero() {
			now = f.computeNow()
		}
		capInfo.ComputeQuote = f.liveComputeQuoteLocked(c, c.peerNumber, "", now)
	}
	return capInfo
}

func (f *PeerSessions) filterComputeQuoteLocked(peerNum string, capInfo *HostCapacity, now time.Time) {
	if f == nil || capInfo == nil || capInfo.ComputeQuote == nil {
		return
	}
	if now.IsZero() {
		now = f.computeNow()
	}
	capInfo.ComputeQuote = f.liveComputeQuoteLocked(f.circuits[peerNum], peerNum, "", now)
}

func (f *PeerSessions) filterComputeQuote(peerNum string, capInfo *HostCapacity, now time.Time) {
	if f == nil || capInfo == nil || capInfo.ComputeQuote == nil {
		return
	}
	f.mu.Lock()
	f.filterComputeQuoteLocked(peerNum, capInfo, now)
	f.mu.Unlock()
}

func (f *PeerSessions) isComputePeerLocked(peerNum string) bool {
	if f == nil || peerNum == "" || len(f.computePeers) == 0 {
		return false
	}
	_, ok := f.computePeers[peerNum]
	return ok
}

func isFreshComputeQuote(q compute.Quote, now time.Time) bool {
	if q.Expires.IsZero() || !q.Expires.After(now) {
		return false
	}
	if q.Expires.After(now.Add(maxComputeQuoteExpiryAhead)) {
		return false
	}
	if q.FreeCPU < 0 || q.FreeMemory < 0 {
		return false
	}
	return true
}

func isFreshAdvertisedComputeQuote(capInfo *HostCapacity, now time.Time) bool {
	if capInfo == nil || capInfo.ComputeQuote == nil {
		return false
	}
	if !isFreshComputeQuote(*capInfo.ComputeQuote, now) {
		return false
	}
	if capInfo.UpdatedAt.IsZero() {
		return false
	}
	if capInfo.UpdatedAt.After(now.Add(maxComputeQuoteFutureSkew)) {
		return false
	}
	if now.Sub(capInfo.UpdatedAt) > defaultComputeQuoteMaxAge {
		return false
	}
	return true
}

func clampedQuoteUpdatedAt(advertised, now time.Time) time.Time {
	if advertised.IsZero() || advertised.After(now) {
		return now
	}
	return advertised
}

func isClientConnected(client Carrier) bool {
	if client == nil || client.Closed() {
		return false
	}
	select {
	case <-client.Done():
		return false
	default:
		return true
	}
}

func (f *PeerSessions) resolveComputePeerNoIO(peer string) (string, bool) {
	peer = strings.TrimSpace(peer)
	if peer == "" {
		return "", false
	}
	if numberBase36Regex.MatchString(peer) {
		return peer, true
	}
	if st := f.loadComputeState(); st != nil {
		st.mu.Lock()
		mapped := st.aliases[strings.ToLower(peer)]
		st.mu.Unlock()
		if numberBase36Regex.MatchString(mapped) {
			return mapped, true
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var matched string
	for num, c := range f.circuits {
		if c == nil {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(c.peerSpec), peer) {
			if matched != "" && matched != num {
				return "", false
			}
			matched = num
		}
	}
	if numberBase36Regex.MatchString(matched) {
		return matched, true
	}
	return "", false
}

func (f *PeerSessions) resolveComputePeer(ctx context.Context, peer string) (string, error) {
	peer = strings.TrimSpace(peer)
	if peer == "" {
		return "", ErrComputePeerRequired
	}
	if num, ok := f.resolveComputePeerNoIO(peer); ok {
		return num, nil
	}
	f.mu.Lock()
	client := f.client
	f.mu.Unlock()
	if !isClientConnected(client) {
		return "", fmt.Errorf("comlinkbridge: invalid or unresolved compute peer %q", peer)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	resolveCtx := ctx
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		resolveCtx, cancel = context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
	}
	num, err := client.ResolvePeerNumber(resolveCtx, peer)
	if err != nil {
		return "", err
	}
	if !numberBase36Regex.MatchString(num) {
		return "", fmt.Errorf("comlinkbridge: invalid resolved compute peer %q", num)
	}
	return num, nil
}

// authorizeComputeCircuitLocked verifies fail-closed that peerNum has an allowlisted,
// key-pin-verified, hello-verified, answered, online v2/v3 circuit on an active connected
// Client. When requiredCallID is non-empty, it enforces exact callID binding as well.
func (f *PeerSessions) authorizeComputeCircuitLocked(peerNum, requiredCallID string) (callID string, protoVer int, client Carrier, err error) {
	return f.checkComputeCircuitLocked(peerNum, requiredCallID, nil, true)
}

// checkComputeCircuitLocked validates exact live (expectedClient, peerNum, requiredCallID)
// authorization against current allowlists, key pins, circuit state, and connected client.
// When observeMetrics is false, sentinel telemetry counters are not incremented (suitable for
// background heartbeat/capacity probes).
func (f *PeerSessions) checkComputeCircuitLocked(peerNum, requiredCallID string, expectedClient Carrier, observeMetrics bool) (callID string, protoVer int, client Carrier, err error) {
	if !numberBase36Regex.MatchString(peerNum) {
		if observeMetrics {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		}
		return "", 0, nil, ErrPeerNotAllowed
	}
	if f.closed {
		return "", 0, nil, ErrComputeCircuitClosed
	}
	if !isClientConnected(f.client) || (expectedClient != nil && f.client != expectedClient) {
		return "", 0, nil, ErrComputeCircuitClosed
	}
	pPin, inParents := f.allowedParents[peerNum]
	wPin, inWorkers := f.allowedWorkers[peerNum]
	wsPin, inWorkspace := f.workspacePeers[peerNum]
	if !inParents && !inWorkers && !inWorkspace {
		if observeMetrics {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		}
		return "", 0, nil, ErrPeerNotAllowed
	}
	c := f.circuits[peerNum]
	if c == nil || c.state != CircuitOnline || !c.answered || c.callID == "" {
		return "", 0, nil, fmt.Errorf("%w: peer %.16s has no answered online circuit", ErrComputeCircuitClosed, peerNum)
	}
	if c.boundClient != nil && c.boundClient != f.client {
		return "", 0, nil, ErrComputeCircuitClosed
	}
	if c.protoVersion != ComlinkProtoV2 && c.protoVersion != ComlinkProtoV3 {
		if observeMetrics {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		}
		return "", 0, nil, ErrRemoteParentUnsupported
	}
	if !c.helloVerified {
		if observeMetrics {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		}
		return "", 0, nil, fmt.Errorf("comlinkbridge: peer %.16s circuit handshake unverified", peerNum)
	}
	for _, pin := range []string{pPin, wPin, wsPin} {
		if pin != "" && c.peerPubID != pin {
			if observeMetrics {
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
			}
			return "", 0, nil, ErrPeerKeyPinMismatch
		}
	}
	if f.callToPeer[c.callID] != peerNum {
		if observeMetrics {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		}
		return "", 0, nil, ErrUnauthorizedStream
	}
	if requiredCallID != "" && c.callID != requiredCallID {
		if observeMetrics {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		}
		return "", 0, nil, ErrUnauthorizedStream
	}
	return c.callID, c.protoVersion, f.client, nil
}

// SetCompute binds (or clears when both quote and handle are nil) the fresh quote
// provider and authenticated compute RPC handler for the exact target peer.
func (f *PeerSessions) SetCompute(peer string, quote ComputeQuoteFunc, handle ComputeHandlerFunc) error {
	if f == nil {
		return errors.New("comlinkbridge: federation bridge unavailable")
	}
	defer runtime.KeepAlive(f)
	if err := f.InitializationError(); err != nil {
		return err
	}
	peer = strings.TrimSpace(peer)
	if peer == "" {
		return ErrComputePeerRequired
	}
	peerNum, err := f.resolveComputePeer(context.Background(), peer)
	if err != nil {
		return err
	}

	f.mu.Lock()
	closed := f.closed
	selfNum := f.selfNumber
	f.mu.Unlock()
	if closed {
		return ErrComputeCircuitClosed
	}
	if selfNum != "" && peerNum == selfNum {
		return errors.New("comlinkbridge: cannot bind local self number as remote compute peer")
	}

	st := f.getOrCreateComputeState()
	st.mu.Lock()
	if st.peerGen == nil {
		st.peerGen = make(map[string]uint64)
	}
	if st.latestPublishedAt == nil {
		st.latestPublishedAt = make(map[string]time.Time)
	}
	st.bindingSeq++
	gen := st.bindingSeq
	st.peerGen[peerNum] = gen
	clearing := quote == nil && handle == nil
	if clearing {
		st.latestPublishedAt[peerNum] = st.nextMonotonicComputeTimeLocked()
		delete(st.peers, peerNum)
		for alias, mapped := range st.aliases {
			if mapped == peerNum {
				delete(st.aliases, alias)
			}
		}
	} else {
		st.peers[peerNum] = computePeerBinding{
			quote:  quote,
			handle: handle,
		}
		if peer != peerNum {
			st.aliases[strings.ToLower(peer)] = peerNum
		}
	}
	st.mu.Unlock()

	f.mu.Lock()
	if clearing {
		delete(f.computePeers, peerNum)
	} else {
		if f.computePeers == nil {
			f.computePeers = make(map[string]struct{})
		}
		f.computePeers[peerNum] = struct{}{}
	}
	f.mu.Unlock()

	f.publishComputeCapacityAsync(peerNum, gen)
	return nil
}

func (f *PeerSessions) computeQuoteFuncForPeer(peerNum string) ComputeQuoteFunc {
	if f == nil || peerNum == "" {
		return nil
	}
	st := f.loadComputeState()
	if st == nil {
		return nil
	}
	st.mu.Lock()
	fn := st.peers[peerNum].quote
	st.mu.Unlock()
	return fn
}

func (f *PeerSessions) computeHandlerForPeer(peerNum string) ComputeHandlerFunc {
	if f == nil || peerNum == "" {
		return nil
	}
	st := f.loadComputeState()
	if st == nil {
		return nil
	}
	st.mu.Lock()
	fn := st.peers[peerNum].handle
	st.mu.Unlock()
	return fn
}

func (f *PeerSessions) computeQuoteBindingForPeer(peerNum string) (ComputeQuoteFunc, uint64) {
	if f == nil || peerNum == "" {
		return nil, 0
	}
	st := f.loadComputeState()
	if st == nil {
		return nil, 0
	}
	st.mu.Lock()
	fn := st.peers[peerNum].quote
	gen := st.peerGen[peerNum]
	st.mu.Unlock()
	return fn, gen
}

func (f *PeerSessions) computeBindingGenForPeer(peerNum string) uint64 {
	if f == nil || peerNum == "" {
		return 0
	}
	st := f.loadComputeState()
	if st == nil {
		return 0
	}
	st.mu.Lock()
	gen := st.peerGen[peerNum]
	st.mu.Unlock()
	return gen
}

// attachAuthorizedComputeQuoteOutsideLock revalidates the exact live
// (expectedClient, peerNum, callID) authorization AND SetCompute binding
// generation BEFORE invoking the peer's quote callback, captures a monotonic
// pre-callback sampleAt timestamp to order overlapping callbacks on the same
// binding, invokes the callback outside locks, evaluates quote expiry using the
// post-callback clock, and rejects superseded or expired samples before
// attaching ComputeQuote onto capInfo.
func (f *PeerSessions) attachAuthorizedComputeQuoteOutsideLock(peerNum, callID string, expectedClient Carrier, expectedGen uint64, capInfo *HostCapacity) (protoVer int, liveClient Carrier, bindingGen uint64, quoteAttached bool, stillAuthorized bool) {
	if f == nil || capInfo == nil || peerNum == "" || callID == "" {
		return 0, nil, 0, false, false
	}
	capInfo.ComputeQuote = nil
	if expectedGen != 0 && f.computeBindingGenForPeer(peerNum) != expectedGen {
		return 0, nil, 0, false, false
	}

	f.mu.Lock()
	boundCallID, curProtoVer, curClient, err := f.checkComputeCircuitLocked(peerNum, callID, expectedClient, false)
	f.mu.Unlock()
	if err != nil || curClient == nil || boundCallID != callID {
		return 0, nil, 0, false, false
	}

	st := f.getOrCreateComputeState()
	st.mu.Lock()
	if st.latestPublishedAt == nil {
		st.latestPublishedAt = make(map[string]time.Time)
	}
	startGen := st.peerGen[peerNum]
	if expectedGen != 0 && startGen != expectedGen {
		st.mu.Unlock()
		return 0, nil, 0, false, false
	}
	quoteFn := st.peers[peerNum].quote
	sampleAt := st.nextMonotonicComputeTimeLocked()
	if quoteFn == nil {
		if sampleAt.After(st.latestPublishedAt[peerNum]) {
			st.latestPublishedAt[peerNum] = sampleAt
		}
		st.mu.Unlock()
		capInfo.UpdatedAt = sampleAt
		return curProtoVer, curClient, startGen, false, true
	}
	st.mu.Unlock()

	q := quoteFn()
	postNow := f.computeNow()
	fresh := isFreshComputeQuote(q, postNow) && postNow.Sub(sampleAt) <= defaultComputeQuoteMaxAge

	st.mu.Lock()
	superseded := st.peerGen[peerNum] != startGen || (expectedGen != 0 && st.peerGen[peerNum] != expectedGen) || sampleAt.Before(st.latestPublishedAt[peerNum])
	st.mu.Unlock()
	if superseded {
		capInfo.ComputeQuote = nil
		return 0, nil, 0, false, false
	}

	f.mu.Lock()
	reboundCallID, reProtoVer, reClient, reErr := f.checkComputeCircuitLocked(peerNum, callID, curClient, false)
	f.mu.Unlock()
	if reErr != nil || reClient == nil || reboundCallID != callID || reClient != curClient {
		capInfo.ComputeQuote = nil
		return 0, nil, 0, false, false
	}

	st.mu.Lock()
	if st.peerGen[peerNum] != startGen || (expectedGen != 0 && st.peerGen[peerNum] != expectedGen) || sampleAt.Before(st.latestPublishedAt[peerNum]) {
		st.mu.Unlock()
		capInfo.ComputeQuote = nil
		return 0, nil, 0, false, false
	}
	st.latestPublishedAt[peerNum] = sampleAt
	st.mu.Unlock()

	capInfo.UpdatedAt = sampleAt
	if !fresh {
		capInfo.ComputeQuote = nil
		return reProtoVer, reClient, startGen, false, true
	}
	qCopy := q
	capInfo.ComputeQuote = &qCopy
	return reProtoVer, reClient, startGen, true, true
}

// publishComputeCapacityAsync pushes a fresh OpHostCapacity frame to peerNum when
// a verified answered circuit is already online, revalidating exact live client,
// peer, call, authorization, and SetCompute binding generation both before
// invoking the quote callback and before publishing on the wire.
func (f *PeerSessions) publishComputeCapacityAsync(peerNum string, expectedGen uint64) {
	if f == nil || peerNum == "" {
		return
	}
	f.mu.Lock()
	callID, protoVer, client, err := f.checkComputeCircuitLocked(peerNum, "", nil, false)
	_, acceptsSelf := f.allowedParents[peerNum]
	f.mu.Unlock()
	if err != nil || client == nil || callID == "" {
		return
	}
	go func() {
		defer runtime.KeepAlive(f)
		if expectedGen != 0 && f.computeBindingGenForPeer(peerNum) != expectedGen {
			return
		}
		localCap := f.snapshotLocalCapacityOutsideLock()
		localCap.AcceptsSelf = acceptsSelf
		localCap = f.CapacityForPeer(peerNum, localCap)

		curProtoVer, curClient, usedGen, _, stillAuth := f.attachAuthorizedComputeQuoteOutsideLock(peerNum, callID, client, expectedGen, &localCap)
		if !stillAuth || curClient == nil {
			return
		}
		if expectedGen != 0 && usedGen != expectedGen {
			return
		}
		accepts := localCap.AcceptsSelf
		msg := remoteOpMessage{
			NectereOp:    OpHostCapacity,
			ProtoVersion: curProtoVer,
			MsgID:        newMsgID(),
			Capacity:     &localCap,
			AcceptsSelf:  &accepts,
		}
		if msg.ProtoVersion == 0 {
			msg.ProtoVersion = protoVer
		}
		raw, mErr := json.Marshal(msg)
		if mErr != nil || ShouldChunkFrame(raw) {
			return
		}
		if f.computeBindingGenForPeer(peerNum) != usedGen {
			return
		}
		f.mu.Lock()
		finalCallID, _, finalClient, finalErr := f.checkComputeCircuitLocked(peerNum, callID, curClient, false)
		f.mu.Unlock()
		if finalErr != nil || finalClient == nil || finalCallID != callID || finalClient != curClient {
			return
		}
		if f.computeBindingGenForPeer(peerNum) != usedGen {
			return
		}
		pushCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = finalClient.SayFrame(pushCtx, callID, string(raw))
	}()
}

// ComputeCall returns the current connected Comlink Carrier and answered callID
// bound to peer's verified online circuit for use with Comlink agreement tools.
func (f *PeerSessions) ComputeCall(peer string) (Carrier, string, error) {
	if f == nil {
		return nil, "", errors.New("comlinkbridge: federation bridge unavailable")
	}
	defer runtime.KeepAlive(f)
	if err := f.InitializationError(); err != nil {
		return nil, "", err
	}
	peer = strings.TrimSpace(peer)
	if peer == "" {
		return nil, "", ErrComputePeerRequired
	}
	peerNum, ok := f.resolveComputePeerNoIO(peer)
	if !ok {
		return nil, "", fmt.Errorf("comlinkbridge: unknown compute peer %q", peer)
	}
	f.mu.Lock()
	callID, _, client, err := f.authorizeComputeCircuitLocked(peerNum, "")
	f.mu.Unlock()
	if err != nil {
		return nil, "", err
	}
	return client, callID, nil
}

// ComputeQuote returns the latest fresh, non-expired compute.Quote advertised by
// peer over HostCapacity, excluding offline, unverified, unallowlisted, expired,
// or stale peers.
func (f *PeerSessions) ComputeQuote(peer string) (compute.Quote, bool) {
	if f == nil || f.InitializationError() != nil {
		return compute.Quote{}, false
	}
	defer runtime.KeepAlive(f)
	peerNum, ok := f.resolveComputePeerNoIO(peer)
	if !ok {
		return compute.Quote{}, false
	}
	now := f.computeNow()
	f.mu.Lock()
	defer f.mu.Unlock()
	q := f.liveComputeQuoteLocked(f.circuits[peerNum], peerNum, "", now)
	if q == nil {
		return compute.Quote{}, false
	}
	return *q, true
}

// ComputeRPC sends a bounded compute request payload over peer's verified answered
// Comlink circuit and awaits the correlated response from that exact peer and call.
func (f *PeerSessions) ComputeRPC(ctx context.Context, peer string, payload []byte) ([]byte, error) {
	if f == nil {
		return nil, errors.New("comlinkbridge: federation bridge unavailable")
	}
	defer runtime.KeepAlive(f)
	if err := f.InitializationError(); err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultComputeRPCTimeout)
		defer cancel()
	}
	if len(payload) > maxComputePayloadBytes {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		return nil, fmt.Errorf("%w: %s payload %d exceeds %d bytes", ErrFrameTooLarge, OpComputeReq, len(payload), maxComputePayloadBytes)
	}

	peerNum, err := f.resolveComputePeer(ctx, peer)
	if err != nil {
		return nil, err
	}

	var timeoutMs int64
	var deadlineUnixMs int64
	if dl, ok := ctx.Deadline(); ok {
		now := time.Now().UTC()
		rem := dl.UTC().Sub(now)
		if rem <= 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return nil, context.DeadlineExceeded
		}
		effectiveDL := dl.UTC()
		if rem > maxComputeRPCTimeout {
			rem = maxComputeRPCTimeout
			effectiveDL = now.Add(rem)
		}
		timeoutMs = rem.Milliseconds()
		if rem%time.Millisecond != 0 {
			timeoutMs++
		}
		deadlineUnixMs = effectiveDL.UnixMilli()
	}

	reqID := "cmp-" + generateRandomHex(12)
	wirePayload, err := json.Marshal(computeWireRequest{
		RequestID:      reqID,
		Payload:        payload,
		TimeoutMs:      timeoutMs,
		DeadlineUnixMs: deadlineUnixMs,
	})
	if err != nil {
		return nil, err
	}
	if len(wirePayload) > maxComputeWirePayloadBytes {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		return nil, fmt.Errorf("%w: %s envelope %d exceeds %d bytes", ErrFrameTooLarge, OpComputeReq, len(wirePayload), maxComputeWirePayloadBytes)
	}

	sendCtx, cancelSend := context.WithCancelCause(ctx)
	defer cancelSend(nil)
	ch := make(chan computeWireResponse, 1)
	st := f.getOrCreateComputeState()

	// Lock order invariant: f.mu -> st.mu (st.mu never acquires f.mu).
	// Validate the live authorized circuit and register the pending waiter atomically
	// under f.mu so no call drop/replacement/rejection/close can run
	// failPendingComputeRPCsLocked between validation and registration.
	f.mu.Lock()
	callID, protoVer, client, err := f.authorizeComputeCircuitLocked(peerNum, "")
	if err != nil {
		f.mu.Unlock()
		return nil, err
	}
	st.mu.Lock()
	if st.pending == nil {
		st.pending = make(map[string]pendingComputeRPC)
	}
	st.pending[reqID] = pendingComputeRPC{
		ch:      ch,
		peerNum: peerNum,
		callID:  callID,
		cancel:  cancelSend,
	}
	beforeSend := st.beforeSendHook
	st.mu.Unlock()
	f.mu.Unlock()
	defer func() {
		st.mu.Lock()
		delete(st.pending, reqID)
		st.mu.Unlock()
	}()

	msg := remoteOpMessage{
		NectereOp:    OpComputeReq,
		ProtoVersion: protoVer,
		MsgID:        newMsgID(),
		Payload:      wirePayload,
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return nil, err
	}
	if ShouldChunkFrame(raw) {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		return nil, fmt.Errorf("%w: frame %s size %d exceeds %d bytes", ErrFrameTooLarge, OpComputeReq, len(raw), FrameChunkTriggerBytes)
	}

	if beforeSend != nil {
		beforeSend(peerNum, callID)
	}
	if sendCtx.Err() != nil {
		if cause := context.Cause(sendCtx); cause != nil && ctx.Err() == nil {
			return nil, cause
		}
		return nil, ctx.Err()
	}

	if err := f.sendCoordination(sendCtx, client, callID, raw); err != nil {
		if cause := context.Cause(sendCtx); cause != nil && ctx.Err() == nil {
			return nil, cause
		}
		if !isClientConnected(client) {
			return nil, ErrComputeCircuitClosed
		}
		return nil, err
	}

	select {
	case resp := <-ch:
		if resp.Error != "" {
			return nil, decodeComputeWireError(resp.Error)
		}
		return resp.Payload, nil
	case <-sendCtx.Done():
		if cause := context.Cause(sendCtx); cause != nil && ctx.Err() == nil {
			return nil, cause
		}
		return nil, ctx.Err()
	case <-client.Done():
		return nil, ErrComputeCircuitClosed
	}
}

func decodeComputeWireError(errText string) error {
	switch {
	case errText == context.DeadlineExceeded.Error():
		return context.DeadlineExceeded
	case strings.Contains(errText, context.DeadlineExceeded.Error()):
		return fmt.Errorf("%w: %s", context.DeadlineExceeded, errText)
	case errText == context.Canceled.Error():
		return context.Canceled
	case strings.Contains(errText, context.Canceled.Error()):
		return fmt.Errorf("%w: %s", context.Canceled, errText)
	case errText == ErrFrameTooLarge.Error():
		return ErrFrameTooLarge
	case strings.Contains(errText, ErrFrameTooLarge.Error()):
		return fmt.Errorf("%w: %s", ErrFrameTooLarge, errText)
	case errText == ErrComputeDisabled.Error():
		return ErrComputeDisabled
	case strings.Contains(errText, ErrComputeDisabled.Error()):
		return fmt.Errorf("%w: %s", ErrComputeDisabled, errText)
	case errText == ErrComputeCircuitClosed.Error():
		return ErrComputeCircuitClosed
	case strings.Contains(errText, ErrComputeCircuitClosed.Error()):
		return fmt.Errorf("%w: %s", ErrComputeCircuitClosed, errText)
	default:
		return errors.New(errText)
	}
}

// failPendingComputeRPCsLocked drains and cancels all matching pending compute
// RPC waiters while the caller holds f.mu (respecting lock order f.mu -> st.mu).
// Because cancelSend and buffered channel delivery are non-blocking, closure is
// observable immediately upon f.mu.Unlock() both before SayFrame and while
// SayFrame awaits a delayed handset reply.
func (f *PeerSessions) failPendingComputeRPCsLocked(peerNum, callID string, reason error) {
	st := f.loadComputeState()
	if st == nil {
		return
	}
	if reason == nil {
		reason = ErrComputeCircuitClosed
	}
	errText := reason.Error()
	st.mu.Lock()
	var targets []pendingComputeRPC
	for reqID, ent := range st.pending {
		if peerNum != "" && ent.peerNum != peerNum {
			continue
		}
		if callID != "" && ent.callID != callID {
			continue
		}
		targets = append(targets, ent)
		delete(st.pending, reqID)
	}
	st.mu.Unlock()
	for _, ent := range targets {
		if ent.cancel != nil {
			ent.cancel(reason)
		}
		select {
		case ent.ch <- computeWireResponse{Error: errText}:
		default:
		}
	}
}

// failRevokedComputeRPCsLocked cancels any in-flight compute RPCs whose peer or
// call is no longer authorized after an allowlist or key-pin update.
func (f *PeerSessions) failRevokedComputeRPCsLocked() {
	st := f.loadComputeState()
	if st == nil {
		return
	}
	st.mu.Lock()
	type revokedTarget struct {
		ent    pendingComputeRPC
		reason error
	}
	var targets []revokedTarget
	for reqID, ent := range st.pending {
		if _, _, _, err := f.checkComputeCircuitLocked(ent.peerNum, ent.callID, nil, false); err != nil {
			targets = append(targets, revokedTarget{ent: ent, reason: err})
			delete(st.pending, reqID)
		}
	}
	st.mu.Unlock()
	for _, item := range targets {
		if item.ent.cancel != nil {
			item.ent.cancel(item.reason)
		}
		select {
		case item.ent.ch <- computeWireResponse{Error: item.reason.Error()}:
		default:
		}
	}
}

// authorizeInboundComputeSync performs synchronous fail-closed authorization on
// the per-call dispatch shard BEFORE spawning any asynchronous compute handler
// goroutine, preventing requests received during handshaking from executing if a
// subsequent hello completes before the goroutine starts.
func (f *PeerSessions) authorizeInboundComputeSync(peerNum, callID string) error {
	if f == nil {
		return errors.New("comlinkbridge: federation bridge unavailable")
	}
	if err := f.InitializationError(); err != nil {
		return err
	}
	if strings.TrimSpace(callID) == "" {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		return ErrUnauthorizedStream
	}
	f.mu.Lock()
	boundCallID, _, _, err := f.authorizeComputeCircuitLocked(peerNum, callID)
	f.mu.Unlock()
	if err != nil {
		return err
	}
	if boundCallID != callID {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		return ErrUnauthorizedStream
	}
	return nil
}

// HandleComputeOp handles inbound OpComputeReq and OpComputeResp frames strictly
// fail-closed: the sender must have an allowlisted, key-pin-verified, hello-verified,
// answered, online v2/v3 circuit bound to exact (peerNum, callID) before any callback
// or waiter dispatch.
func (f *PeerSessions) HandleComputeOp(ctx context.Context, peerNum, callID string, op remoteOpMessage) error {
	if f == nil {
		return errors.New("comlinkbridge: federation bridge unavailable")
	}
	defer runtime.KeepAlive(f)
	if err := f.InitializationError(); err != nil {
		return err
	}
	if strings.TrimSpace(callID) == "" {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		return ErrUnauthorizedStream
	}

	f.mu.Lock()
	boundCallID, protoVer, client, err := f.authorizeComputeCircuitLocked(peerNum, callID)
	f.mu.Unlock()
	if err != nil {
		log.Printf("[comlinkbridge/federation] rejected inbound %s from peer %.16s call=%s: %v", op.NectereOp, peerNum, callID, err)
		return err
	}
	if boundCallID != callID {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		return ErrUnauthorizedStream
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		return nil
	}
	if len(op.Payload) == 0 {
		return fmt.Errorf("comlinkbridge: empty payload for %s", op.NectereOp)
	}
	if len(op.Payload) > maxComputeWirePayloadBytes {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		return fmt.Errorf("%w: inbound %s payload %d exceeds %d bytes", ErrFrameTooLarge, op.NectereOp, len(op.Payload), maxComputeWirePayloadBytes)
	}

	switch op.NectereOp {
	case OpComputeResp:
		return f.handleComputeResp(peerNum, callID, op.Payload)
	case OpComputeReq:
		return f.handleComputeReq(ctx, peerNum, callID, protoVer, client, op.Payload)
	default:
		return fmt.Errorf("comlinkbridge: unsupported compute op %q", op.NectereOp)
	}
}

func (f *PeerSessions) handleComputeResp(peerNum, callID string, payload json.RawMessage) error {
	var wireResp computeWireResponse
	if err := json.Unmarshal(payload, &wireResp); err != nil {
		return fmt.Errorf("comlinkbridge: invalid %s payload: %w", OpComputeResp, err)
	}
	reqID := strings.TrimSpace(wireResp.RequestID)
	if reqID == "" {
		return fmt.Errorf("comlinkbridge: %s missing request_id", OpComputeResp)
	}
	if len(wireResp.Payload) > maxComputePayloadBytes {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		return fmt.Errorf("%w: inbound %s response payload %d exceeds %d bytes", ErrFrameTooLarge, OpComputeResp, len(wireResp.Payload), maxComputePayloadBytes)
	}
	st := f.loadComputeState()
	if st == nil {
		return nil
	}
	st.mu.Lock()
	entry, ok := st.pending[reqID]
	st.mu.Unlock()
	if !ok {
		return nil
	}
	if entry.peerNum != peerNum || entry.callID != callID {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		return ErrUnauthorizedStream
	}
	select {
	case entry.ch <- wireResp:
	default:
	}
	return nil
}

func (f *PeerSessions) handleComputeReq(ctx context.Context, peerNum, callID string, protoVer int, client Carrier, payload json.RawMessage) error {
	var wireReq computeWireRequest
	if err := json.Unmarshal(payload, &wireReq); err != nil {
		return fmt.Errorf("comlinkbridge: invalid %s payload: %w", OpComputeReq, err)
	}
	reqID := strings.TrimSpace(wireReq.RequestID)
	if reqID == "" {
		return fmt.Errorf("comlinkbridge: %s missing request_id", OpComputeReq)
	}
	if client == nil || callID == "" {
		return errors.New("comlinkbridge: comlink client unavailable for compute reply")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	sendReply := func(resp computeWireResponse) error {
		resp.RequestID = reqID
		if len(resp.Error) > maxComputeWireErrorBytes {
			resp.Error = resp.Error[:maxComputeWireErrorBytes]
		}
		if len(resp.Payload) > maxComputePayloadBytes {
			resp = computeWireResponse{
				RequestID: reqID,
				Error:     ErrFrameTooLarge.Error(),
			}
		}
		respPayload, err := json.Marshal(resp)
		if err != nil {
			return err
		}
		if len(respPayload) > maxComputeWirePayloadBytes {
			respPayload, err = json.Marshal(computeWireResponse{
				RequestID: reqID,
				Error:     ErrFrameTooLarge.Error(),
			})
			if err != nil {
				return err
			}
		}
		frame := remoteOpMessage{
			NectereOp:    OpComputeResp,
			ProtoVersion: protoVer,
			MsgID:        newMsgID(),
			Payload:      respPayload,
		}
		raw, err := json.Marshal(frame)
		if err != nil {
			return err
		}
		if ShouldChunkFrame(raw) {
			fallbackPayload, mErr := json.Marshal(computeWireResponse{
				RequestID: reqID,
				Error:     ErrFrameTooLarge.Error(),
			})
			if mErr != nil {
				return mErr
			}
			frame.Payload = fallbackPayload
			raw, err = json.Marshal(frame)
			if err != nil {
				return err
			}
		}
		// Re-verify exact (peerNum, callID) binding immediately before replying.
		f.mu.Lock()
		curCallID, _, curClient, authErr := f.authorizeComputeCircuitLocked(peerNum, callID)
		f.mu.Unlock()
		if authErr != nil || curClient == nil || curCallID != callID {
			return authErr
		}
		replyCtx := ctx
		if replyCtx.Err() != nil {
			var cancel context.CancelFunc
			replyCtx, cancel = context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
		}
		return f.sendCoordination(replyCtx, curClient, callID, raw)
	}

	if len(wireReq.Payload) > maxComputePayloadBytes {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		_ = sendReply(computeWireResponse{Error: ErrFrameTooLarge.Error()})
		return fmt.Errorf("%w: inbound %s payload %d exceeds %d bytes", ErrFrameTooLarge, OpComputeReq, len(wireReq.Payload), maxComputePayloadBytes)
	}

	handle := f.computeHandlerForPeer(peerNum)
	if handle == nil {
		_ = sendReply(computeWireResponse{Error: ErrComputeDisabled.Error()})
		return ErrComputeDisabled
	}

	// Re-verify exact (peerNum, callID) binding strictly before invoking callback.
	f.mu.Lock()
	boundCallID, _, _, authErr := f.authorizeComputeCircuitLocked(peerNum, callID)
	f.mu.Unlock()
	if authErr != nil || boundCallID != callID {
		return authErr
	}

	timeout := defaultComputeRPCTimeout
	if wireReq.TimeoutMs > 0 {
		timeout = min(time.Duration(wireReq.TimeoutMs)*time.Millisecond, maxComputeRPCTimeout)
	}
	if wireReq.DeadlineUnixMs > 0 {
		absRem := time.UnixMilli(wireReq.DeadlineUnixMs).UTC().Sub(f.computeNow())
		if absRem <= 0 {
			_ = sendReply(computeWireResponse{Error: context.DeadlineExceeded.Error()})
			return context.DeadlineExceeded
		}
		timeout = min(timeout, min(absRem, maxComputeRPCTimeout))
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	reqCopy := append([]byte(nil), wireReq.Payload...)
	resBytes, handleErr := handle(reqCtx, peerNum, callID, reqCopy)
	cancel()

	wireResp := computeWireResponse{Payload: resBytes}
	if handleErr != nil {
		wireResp.Payload = nil
		wireResp.Error = handleErr.Error()
	}
	return sendReply(wireResp)
}

// SetCompute forwards to PeerSessions while preserving nil-receiver safety.
func (f *FederationBridge) SetCompute(peer string, quote ComputeQuoteFunc, handle ComputeHandlerFunc) error {
	return f.sessionOwner().SetCompute(peer, quote, handle)
}

// ComputeRPC forwards to PeerSessions while preserving nil-receiver safety.
func (f *FederationBridge) ComputeRPC(ctx context.Context, peer string, payload []byte) ([]byte, error) {
	return f.sessionOwner().ComputeRPC(ctx, peer, payload)
}

// ComputeCall forwards to PeerSessions while preserving nil-receiver safety.
func (f *FederationBridge) ComputeCall(peer string) (Carrier, string, error) {
	return f.sessionOwner().ComputeCall(peer)
}

// ComputeQuote forwards to PeerSessions while preserving nil-receiver safety.
func (f *FederationBridge) ComputeQuote(peer string) (compute.Quote, bool) {
	return f.sessionOwner().ComputeQuote(peer)
}

// HandleComputeOp forwards to PeerSessions while preserving nil-receiver safety.
func (f *FederationBridge) HandleComputeOp(ctx context.Context, peerNum, callID string, op remoteOpMessage) error {
	return f.sessionOwner().HandleComputeOp(ctx, peerNum, callID, op)
}
