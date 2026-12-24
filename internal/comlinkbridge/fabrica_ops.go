package comlinkbridge

import (
	"bytes"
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

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/portusfetch"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// CapabilityFabricaCompute advertises that a Comlink peer exposes durable
	// Fabrica compute admission gated by signed Nexum claims/agreements.
	CapabilityFabricaCompute = "fabrica_compute"

	OpFabricaReserve  = "fabrica_reserve"
	OpFabricaExtend   = "fabrica_extend"
	OpFabricaRelease  = "fabrica_release"
	OpFabricaCapacity = "fabrica_capacity"
	OpFabricaResp     = "fabrica_resp"

	fabricaRequestIDDomain = "nectere/fabrica/request/v1"

	defaultFabricaRPCTimeout = 10 * time.Second
	maxFabricaRPCTimeout     = 30 * time.Second
	maxFabricaPayloadBytes   = 48 * 1024
)

var (
	ErrNoFabricaPeer          = errors.New("comlinkbridge: no eligible peer advertising fabrica_compute capability")
	ErrFabricaDisabled        = errors.New("comlinkbridge: remote fabrica admission disabled on peer")
	ErrFabricaAuthInvalid     = errors.New("comlinkbridge: invalid Nexum authorization for fabrica request")
	ErrFabricaOwnerMismatch   = errors.New("comlinkbridge: fabrica request owner must match verified peer")
	ErrFabricaBindingMismatch = errors.New("comlinkbridge: fabrica reservation does not match Nexum lease binding")
)

// FabricaLeaseRef identifies the signed Nexum task lease (and optional Comlink
// agreement protocol ID) bound to a remote Fabrica reservation.
type FabricaLeaseRef struct {
	GoalID      string `json:"goal_id"`
	TaskID      string `json:"task_id"`
	ProtocolID  string `json:"protocol_id"`
	Generation  uint64 `json:"generation"`
	WorkerID    string `json:"worker_id"`
	GrantDigest string `json:"grant_digest"`
	AgreementID string `json:"agreement_id,omitempty"`
}

func fabricaRequestIDForLease(ref FabricaLeaseRef) string {
	return nex.Hash(struct {
		Domain string          `json:"domain"`
		Ref    FabricaLeaseRef `json:"ref"`
	}{fabricaRequestIDDomain, ref})
}

// FabricaLeaseBinding persists the link between a Fabrica reservation, its
// monotonic fence token, the Nexum lease, and physical visible devices.
type FabricaLeaseBinding struct {
	ReservationID  string                    `json:"reservation_id"`
	FenceToken     uint64                    `json:"fence_token"`
	RequestID      string                    `json:"request_id"`
	GrantsSHA256   string                    `json:"grants_sha256,omitempty"`
	Lease          FabricaLeaseRef           `json:"lease"`
	Profile        string                    `json:"profile,omitempty"`
	RunID          string                    `json:"run_id,omitempty"`
	NodeID         string                    `json:"node_id,omitempty"`
	Unit           string                    `json:"unit,omitempty"`
	VisibleDevices []int64                   `json:"visible_devices,omitempty"`
	Before         fabrica.MachineStatus     `json:"before"`
	During         fabrica.MachineStatus     `json:"during"`
	Status         fabrica.ReservationStatus `json:"status"`
}

// FabricaGrant is returned when a remote Fabrica reservation or extension commits.
type FabricaGrant struct {
	Reservation fabrica.Reservation   `json:"reservation"`
	Binding     FabricaLeaseBinding   `json:"binding"`
	Preempted   []fabrica.Reservation `json:"preempted,omitempty"`
}

// FabricaTranscript captures verifiable capacity state for a released reservation.
type FabricaTranscript struct {
	Reservation fabrica.Reservation   `json:"reservation"`
	Binding     FabricaLeaseBinding   `json:"binding"`
	After       fabrica.MachineStatus `json:"after"`
	Digest      string                `json:"digest"`
}

// FabricaComputeOwner is the single local compute pool owner interface backing
// inbound Comlink Fabrica compute RPCs (implemented directly by
// *commons.Service without introducing SQLite driver imports into comlinkbridge).
type FabricaComputeOwner interface {
	FabricaSnapshot(ctx context.Context) (fabrica.Snapshot, error)
	FabricaGet(ctx context.Context, reservationID string) (fabrica.Reservation, bool, error)
	FabricaReserve(ctx context.Context, owner, leaseBindingDigest string, req fabrica.ReserveRequest, allowPreemption bool) (fabrica.Reservation, []int64, fabrica.MachineStatus, fabrica.MachineStatus, []fabrica.Reservation, error)
	FabricaExtend(ctx context.Context, reservationID string, fenceToken uint64, leaseBindingDigest string, extra time.Duration) (fabrica.Reservation, []int64, error)
	FabricaRelease(ctx context.Context, reservationID string, fenceToken uint64, leaseBindingDigest string) (fabrica.Reservation, fabrica.MachineStatus, error)
}

func fabricaLeaseBindingDigest(ref FabricaLeaseRef) string {
	return nex.Hash(struct {
		Domain string          `json:"domain"`
		Lease  FabricaLeaseRef `json:"lease"`
	}{"nectere/comlink/fabrica-lease-binding/v1", ref})
}

// IsFabricaOp reports whether op is a cross-host Fabrica compute wire op.
func IsFabricaOp(op string) bool {
	if !bridgeAPrintableASCII(op) {
		return false
	}
	out, err := DecideBridgeAFabricaOp(DecideBridgeAFabricaOpInput{Op: op})
	return err == nil && out == "yes"
}

// FabricaNexumAuth carries a signed Nexum V3 claim binding a remote
// compute reservation request to the caller's verified Comlink daemon identity.
type FabricaNexumAuth struct {
	Authority   nex.Public         `json:"authority"`
	Task        nex.TaskSpec       `json:"task"`
	Spec        nex.ProtocolSpecV3 `json:"spec"`
	Claim       nex.TaskClaimV3    `json:"claim"`
	GrantDigest string             `json:"grant_digest"`
	Deadline    time.Time          `json:"deadline"`
	AgreementID string             `json:"agreement_id,omitempty"`
}

func fabricaClaimGoalID(goalID string) string {
	if portusfetch.IsStrictLowerHex64(goalID) {
		return goalID
	}
	return nex.Hash(goalID)
}

// SignFabricaNexumAuth constructs a self-contained, signed Nexum V3
// claim for a remote Fabrica reservation request.
func SignFabricaNexumAuth(authority nex.Identity, goalID, taskNonce, scope, grantDigest, agreementID string, generation uint64, deadline time.Time, workerPub nex.Public) (FabricaNexumAuth, error) {
	if strings.TrimSpace(goalID) == "" {
		return FabricaNexumAuth{}, fmt.Errorf("%w: goal_id is required", ErrFabricaAuthInvalid)
	}
	if generation == 0 {
		return FabricaNexumAuth{}, fmt.Errorf("%w: generation must be positive", ErrFabricaAuthInvalid)
	}
	if deadline.IsZero() {
		return FabricaNexumAuth{}, fmt.Errorf("%w: deadline is required", ErrFabricaAuthInvalid)
	}
	authPub, err := authority.Public()
	if err != nil {
		return FabricaNexumAuth{}, err
	}
	if err := workerPub.Validate(); err != nil {
		return FabricaNexumAuth{}, err
	}
	witnessID, err := nex.NewIdentity()
	if err != nil {
		return FabricaNexumAuth{}, err
	}
	witnessPub, err := witnessID.Public()
	if err != nil {
		return FabricaNexumAuth{}, err
	}
	deadline = deadline.UTC()
	taskSpec := nex.TaskSpec{
		GoalID:            goalID,
		Nonce:             taskNonce,
		Purpose:           "Fabrica remote compute reservation",
		Scope:             scope,
		Authority:         authPub,
		SpecificationHash: grantDigest,
		AcceptanceHash:    nex.Hash(scope + ":" + grantDigest),
		FailurePolicyHash: nex.Hash("Release reservation cleanly on failure or expiry"),
		Outputs:           []string{"output"},
		FailureOutputs:    []string{"partial"},
	}
	stageName := nexumledger.WorkerLimitsHash(grantDigest, deadline)
	nonce := fmt.Sprintf("%s-g%d", taskNonce, generation)
	protocolID := nex.Hash(struct {
		GoalID     string `json:"goal_id"`
		TaskID     string `json:"task_id"`
		Generation uint64 `json:"generation"`
		Nonce      string `json:"nonce"`
		WorkerID   string `json:"worker_id"`
		StageName  string `json:"stage_name"`
	}{goalID, taskSpec.ID(), generation, nonce, workerPub.ID(), stageName})
	pSpec := nex.ProtocolSpecV3{
		Version:      nex.ProtocolVersionV3,
		ProtocolID:   protocolID,
		Nonce:        nonce,
		Purpose:      taskSpec.Purpose,
		Participants: []nex.Public{authPub, workerPub, witnessPub},
		Stages: []nex.StageSpec{
			{
				ID:               "reserve",
				Name:             stageName,
				Kind:             nex.StageKindWork,
				Entry:            true,
				Terminal:         true,
				AllowedWorkers:   []string{workerPub.ID()},
				AllowedWitnesses: []string{witnessPub.ID()},
				AllowedDeciders:  []string{authPub.ID()},
				Quorum:           &nex.WitnessQuorum{RequiredM: 1, TotalN: 1, RequiredFamilies: 1},
			},
		},
		ReviewPolicy: nex.GradedReviewPolicy{BlockOnCritical: true, MinAverageScore: 0.75},
	}
	if err := pSpec.Validate(); err != nil {
		return FabricaNexumAuth{}, err
	}
	specDigest, err := pSpec.Digest()
	if err != nil {
		return FabricaNexumAuth{}, err
	}
	claim, err := nex.SignTaskClaimV3(authority, nex.TaskClaimV3{
		GoalID:             fabricaClaimGoalID(goalID),
		TaskID:             taskSpec.ID(),
		AuthorityID:        authPub.ID(),
		WorkerID:           workerPub.ID(),
		RequestID:          fmt.Sprintf("fabrica-%s-g%d", taskNonce, generation),
		ProtocolID:         protocolID,
		SpecDigest:         specDigest,
		ExpectedGeneration: generation - 1,
		Generation:         generation,
		LeaseUntilHeight:   90,
	})
	if err != nil {
		return FabricaNexumAuth{}, err
	}
	return FabricaNexumAuth{
		Authority:   authPub,
		Task:        taskSpec,
		Spec:        pSpec,
		Claim:       claim,
		GrantDigest: grantDigest,
		Deadline:    deadline,
		AgreementID: agreementID,
	}, nil
}

type fabricaWireRequest struct {
	RequestID       string                  `json:"request_id"`
	Auth            *FabricaNexumAuth       `json:"auth,omitempty"`
	Reserve         *fabrica.ReserveRequest `json:"reserve,omitempty"`
	AllowPreemption bool                    `json:"allow_preemption,omitempty"`
	ReservationID   string                  `json:"reservation_id,omitempty"`
	FenceToken      uint64                  `json:"fence_token,omitempty"`
	ExtendSeconds   int64                   `json:"extend_seconds,omitempty"`
	TimeoutMs       int64                   `json:"timeout_ms,omitempty"`
}

type fabricaWireResponse struct {
	RequestID  string             `json:"request_id"`
	Grant      *FabricaGrant      `json:"grant,omitempty"`
	Transcript *FabricaTranscript `json:"transcript,omitempty"`
	Snapshot   *fabrica.Snapshot  `json:"snapshot,omitempty"`
	ErrorCode  string             `json:"error_code,omitempty"`
	Error      string             `json:"error,omitempty"`
}

// RemoteFabricaMember describes one peer slot in a cross-host gang reservation.
type RemoteFabricaMember struct {
	Peer            string
	Auth            FabricaNexumAuth
	Request         fabrica.ReserveRequest
	AllowPreemption bool
}

// RemoteFabricaGrant pairs a remote peer identifier with its admitted FabricaGrant.
type RemoteFabricaGrant struct {
	Peer  string       `json:"peer"`
	Grant FabricaGrant `json:"grant"`
}

type pendingFabricaRPC struct {
	ch      chan fabricaWireResponse
	peerNum string
}

type peerFabricaState struct {
	mu      sync.Mutex
	owner   FabricaComputeOwner
	pending map[string]pendingFabricaRPC
}

var (
	fabricaStateMu sync.RWMutex
	fabricaStates  = make(map[weak.Pointer[PeerSessions]]*peerFabricaState)
)

func cleanupPeerFabricaState(wp weak.Pointer[PeerSessions]) {
	fabricaStateMu.Lock()
	delete(fabricaStates, wp)
	fabricaStateMu.Unlock()
}

func (f *PeerSessions) getOrCreateFabricaState() *peerFabricaState {
	wp := weak.Make(f)
	fabricaStateMu.RLock()
	st := fabricaStates[wp]
	fabricaStateMu.RUnlock()
	if st != nil {
		return st
	}
	fabricaStateMu.Lock()
	st = fabricaStates[wp]
	existed := st != nil
	if !existed {
		st = &peerFabricaState{pending: make(map[string]pendingFabricaRPC)}
		fabricaStates[wp] = st
	}
	fabricaStateMu.Unlock()
	if !existed {
		runtime.AddCleanup(f, cleanupPeerFabricaState, wp)
	}
	return st
}

func (f *PeerSessions) loadFabricaState() *peerFabricaState {
	if f == nil {
		return nil
	}
	wp := weak.Make(f)
	fabricaStateMu.RLock()
	st := fabricaStates[wp]
	fabricaStateMu.RUnlock()
	return st
}

// SetFabricaComputeOwner attaches (or clears when owner == nil) the unified
// local Fabrica Commons compute pool owner (*commons.Service) serving inbound
// Comlink compute RPCs.
func (f *PeerSessions) SetFabricaComputeOwner(owner FabricaComputeOwner) {
	if f == nil {
		return
	}
	defer runtime.KeepAlive(f)
	if owner == nil {
		if st := f.loadFabricaState(); st != nil {
			st.mu.Lock()
			st.owner = nil
			st.mu.Unlock()
		}
		return
	}
	st := f.getOrCreateFabricaState()
	st.mu.Lock()
	st.owner = owner
	st.mu.Unlock()
}

// FabricaComputeOwner returns the unified local Fabrica compute owner, or nil.
func (f *PeerSessions) FabricaComputeOwner() FabricaComputeOwner {
	if f == nil {
		return nil
	}
	defer runtime.KeepAlive(f)
	st := f.loadFabricaState()
	if st == nil {
		return nil
	}
	st.mu.Lock()
	owner := st.owner
	st.mu.Unlock()
	return owner
}

// HasFabricaComputeOwner reports whether a unified FabricaComputeOwner is
// attached for serving inbound compute RPCs.
func (f *PeerSessions) HasFabricaComputeOwner() bool {
	if f == nil {
		return false
	}
	defer runtime.KeepAlive(f)
	st := f.loadFabricaState()
	if st == nil {
		return false
	}
	st.mu.Lock()
	ok := st.owner != nil
	st.mu.Unlock()
	return ok
}

func (f *PeerSessions) RequestFabricaReserve(ctx context.Context, peer string, auth FabricaNexumAuth, req fabrica.ReserveRequest, allowPreemption bool) (FabricaGrant, string, error) {
	resp, peerNum, err := f.callFabricaRPC(ctx, peer, nil, OpFabricaReserve, fabricaWireRequest{
		Auth:            &auth,
		Reserve:         &req,
		AllowPreemption: allowPreemption,
	})
	if err != nil || resp.Grant == nil {
		return FabricaGrant{}, peerNum, err
	}
	return *resp.Grant, peerNum, nil
}

func (f *PeerSessions) RequestFabricaExtend(ctx context.Context, peer string, auth FabricaNexumAuth, reservationID string, fenceToken uint64, extra time.Duration) (FabricaGrant, string, error) {
	if extra <= 0 {
		return FabricaGrant{}, "", fmt.Errorf("%w: extension duration must be positive", fabrica.ErrInvalidRequest)
	}
	sec := int64(extra / time.Second)
	if extra%time.Second != 0 {
		sec++
	}
	resp, peerNum, err := f.callFabricaRPC(ctx, peer, nil, OpFabricaExtend, fabricaWireRequest{
		Auth:          &auth,
		ReservationID: reservationID,
		FenceToken:    fenceToken,
		ExtendSeconds: sec,
	})
	if err != nil || resp.Grant == nil {
		return FabricaGrant{}, peerNum, err
	}
	return *resp.Grant, peerNum, nil
}

func (f *PeerSessions) RequestFabricaRelease(ctx context.Context, peer string, auth FabricaNexumAuth, reservationID string, fenceToken uint64) (FabricaTranscript, string, error) {
	resp, peerNum, err := f.callFabricaRPC(ctx, peer, nil, OpFabricaRelease, fabricaWireRequest{
		Auth:          &auth,
		ReservationID: reservationID,
		FenceToken:    fenceToken,
	})
	if err != nil || resp.Transcript == nil {
		return FabricaTranscript{}, peerNum, err
	}
	return *resp.Transcript, peerNum, nil
}

func (f *PeerSessions) QueryFabricaCapacity(ctx context.Context, peer string) (fabrica.Snapshot, string, error) {
	resp, peerNum, err := f.callFabricaRPC(ctx, peer, nil, OpFabricaCapacity, fabricaWireRequest{})
	if err != nil || resp.Snapshot == nil {
		return fabrica.Snapshot{}, peerNum, err
	}
	return *resp.Snapshot, peerNum, nil
}

// RequestFabricaReserveGroup reserves one slot per member across distinct
// verified Comlink peers. If any member fails, previously granted slots are
// released on a best-effort compensating pass before returning the error.
func (f *PeerSessions) RequestFabricaReserveGroup(ctx context.Context, members []RemoteFabricaMember) ([]RemoteFabricaGrant, error) {
	if len(members) == 0 {
		return nil, fmt.Errorf("%w: empty remote gang", fabrica.ErrInvalidRequest)
	}
	excluded := make(map[string]bool, len(members))
	grants := make([]RemoteFabricaGrant, 0, len(members))
	auths := make([]FabricaNexumAuth, 0, len(members))
	for _, m := range members {
		var ex map[string]bool
		if strings.TrimSpace(m.Peer) == "" && len(excluded) > 0 {
			ex = excluded
		}
		resp, peerNum, err := f.callFabricaRPC(ctx, m.Peer, ex, OpFabricaReserve, fabricaWireRequest{
			Auth:            &m.Auth,
			Reserve:         &m.Request,
			AllowPreemption: m.AllowPreemption,
		})
		if err != nil || resp.Grant == nil {
			if err == nil {
				err = errors.New("comlinkbridge: empty fabrica grant response")
			}
			relCtx, cancel := context.WithTimeout(context.Background(), defaultFabricaRPCTimeout)
			for i, g := range grants {
				_, _, _ = f.RequestFabricaRelease(relCtx, g.Peer, auths[i], g.Grant.Reservation.ID, g.Grant.Reservation.FenceToken)
			}
			cancel()
			return nil, err
		}
		excluded[peerNum] = true
		grants = append(grants, RemoteFabricaGrant{Peer: peerNum, Grant: *resp.Grant})
		auths = append(auths, m.Auth)
	}
	return grants, nil
}

func (f *PeerSessions) callFabricaRPC(ctx context.Context, peer string, excludePeers map[string]bool, opKind string, wireReq fabricaWireRequest) (fabricaWireResponse, string, error) {
	if f == nil {
		return fabricaWireResponse{}, "", errors.New("comlinkbridge: federation bridge unavailable")
	}
	defer runtime.KeepAlive(f)
	if err := f.InitializationError(); err != nil {
		return fabricaWireResponse{}, "", err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultFabricaRPCTimeout)
		defer cancel()
	}

	target := strings.TrimSpace(peer)
	var peerNum string
	if target == "" {
		selected, ok := f.SelectBestRemotePeer(PeerSelectionRequest{
			RequiredCapabilities: []string{CapabilityFabricaCompute},
			MinFreeSlots:         1,
			ExcludePeers:         excludePeers,
		})
		if !ok || selected == "" {
			return fabricaWireResponse{}, "", ErrNoFabricaPeer
		}
		peerNum = selected
	} else {
		resolved, _, err := f.resolvePeerCircuit(ctx, target)
		if err != nil {
			return fabricaWireResponse{}, "", err
		}
		peerNum = resolved
	}

	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return fabricaWireResponse{}, peerNum, errors.New("comlinkbridge: federation bridge closed")
	}
	client := f.client
	c := f.circuits[peerNum]
	if c == nil || c.state != CircuitOnline || !c.answered || c.callID == "" {
		f.mu.Unlock()
		return fabricaWireResponse{}, peerNum, fmt.Errorf("comlinkbridge: peer %.16s not online for %s", peerNum, opKind)
	}
	if c.protoVersion != ComlinkProtoV2 && c.protoVersion != ComlinkProtoV3 {
		f.mu.Unlock()
		return fabricaWireResponse{}, peerNum, ErrRemoteParentUnsupported
	}
	if !c.helloVerified {
		f.mu.Unlock()
		return fabricaWireResponse{}, peerNum, fmt.Errorf("comlinkbridge: peer %.16s circuit handshake unverified", peerNum)
	}
	if !f.isPeerAllowedForOutboundLocked(peerNum, c) {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		return fabricaWireResponse{}, peerNum, ErrPeerNotAllowed
	}
	if c.peerAcceptsSelfKnown && !c.peerAcceptsSelf {
		f.mu.Unlock()
		return fabricaWireResponse{}, peerNum, ErrPeerNotAllowed
	}
	callID := c.callID
	protoVer := c.protoVersion
	f.mu.Unlock()

	if client == nil {
		return fabricaWireResponse{}, peerNum, errors.New("comlinkbridge: comlink client unavailable")
	}
	if dl, ok := ctx.Deadline(); ok {
		rem := time.Until(dl)
		if rem <= 0 {
			if err := ctx.Err(); err != nil {
				return fabricaWireResponse{}, peerNum, err
			}
			return fabricaWireResponse{}, peerNum, context.DeadlineExceeded
		}
		wireReq.TimeoutMs = rem.Milliseconds()
		if rem%time.Millisecond != 0 {
			wireReq.TimeoutMs++
		}
	}
	reqID := "fab-" + generateRandomHex(12)
	wireReq.RequestID = reqID
	payload, err := json.Marshal(wireReq)
	if err != nil {
		return fabricaWireResponse{}, peerNum, err
	}
	if len(payload) > maxFabricaPayloadBytes {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		return fabricaWireResponse{}, peerNum, fmt.Errorf("%w: %s payload %d exceeds %d bytes", ErrFrameTooLarge, opKind, len(payload), maxFabricaPayloadBytes)
	}
	msg := remoteOpMessage{
		NectereOp:    opKind,
		ProtoVersion: protoVer,
		MsgID:        newMsgID(),
		Payload:      payload,
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return fabricaWireResponse{}, peerNum, err
	}
	if ShouldChunkFrame(raw) {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		return fabricaWireResponse{}, peerNum, fmt.Errorf("%w: frame %s size %d exceeds %d bytes", ErrFrameTooLarge, opKind, len(raw), FrameChunkTriggerBytes)
	}

	ch := make(chan fabricaWireResponse, 1)
	st := f.getOrCreateFabricaState()
	st.mu.Lock()
	if st.pending == nil {
		st.pending = make(map[string]pendingFabricaRPC)
	}
	st.pending[reqID] = pendingFabricaRPC{ch: ch, peerNum: peerNum}
	st.mu.Unlock()
	defer func() {
		st.mu.Lock()
		delete(st.pending, reqID)
		st.mu.Unlock()
	}()

	if err := f.sendCoordination(ctx, client, callID, raw); err != nil {
		return fabricaWireResponse{}, peerNum, err
	}
	select {
	case resp := <-ch:
		if resp.Error != "" {
			return resp, peerNum, decodeFabricaWireError(resp.ErrorCode, resp.Error)
		}
		return resp, peerNum, nil
	case <-ctx.Done():
		return fabricaWireResponse{}, peerNum, ctx.Err()
	}
}

// HandleFabricaOp processes inbound Fabrica compute requests and replies
// fail-closed against allowlisted parent/worker circuits with verified Ed25519 pins.
func (f *PeerSessions) HandleFabricaOp(ctx context.Context, peerNum, callID string, op remoteOpMessage) error {
	if f == nil {
		return errors.New("comlinkbridge: federation bridge unavailable")
	}
	defer runtime.KeepAlive(f)
	if err := f.InitializationError(); err != nil {
		return err
	}
	isResp := op.NectereOp == OpFabricaResp
	replyCallID, peerPubID, protoVer, client, err := f.authorizeInboundFabricaPeer(peerNum, callID, isResp)
	if err != nil {
		log.Printf("[comlinkbridge/federation] rejected inbound %s from peer %.16s: %v", op.NectereOp, peerNum, err)
		return err
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		return nil
	}
	if len(op.Payload) == 0 {
		return fmt.Errorf("comlinkbridge: empty payload for %s", op.NectereOp)
	}
	if len(op.Payload) > maxFabricaPayloadBytes {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		return fmt.Errorf("%w: inbound %s payload %d exceeds %d bytes", ErrFrameTooLarge, op.NectereOp, len(op.Payload), maxFabricaPayloadBytes)
	}
	if op.NectereOp == OpFabricaResp {
		return f.handleFabricaResp(peerNum, op.Payload)
	}
	return f.handleFabricaReq(ctx, peerNum, peerPubID, replyCallID, protoVer, client, op.NectereOp, op.Payload)
}

func (f *PeerSessions) authorizeInboundFabricaPeer(peerNum, callID string, isResp bool) (replyCallID, peerPubID string, protoVer int, client Carrier, err error) {
	if !numberBase36Regex.MatchString(peerNum) {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		return "", "", 0, nil, ErrPeerNotAllowed
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return "", "", 0, nil, errors.New("comlinkbridge: federation bridge closed")
	}
	pPin, inParents := f.allowedParents[peerNum]
	wPin, inWorkers := f.allowedWorkers[peerNum]
	if isResp {
		if !inParents && !inWorkers {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
			return "", "", 0, nil, ErrPeerNotAllowed
		}
	} else if !inParents {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		return "", "", 0, nil, ErrPeerNotAllowed
	}
	c := f.circuits[peerNum]
	if c == nil || c.state != CircuitOnline {
		return "", "", 0, nil, fmt.Errorf("comlinkbridge: peer %.16s circuit not online", peerNum)
	}
	if c.protoVersion != ComlinkProtoV2 && c.protoVersion != ComlinkProtoV3 {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		return "", "", 0, nil, ErrRemoteParentUnsupported
	}
	if !c.helloVerified || c.peerPubID == "" {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		return "", "", 0, nil, fmt.Errorf("comlinkbridge: peer %.16s circuit handshake unverified", peerNum)
	}
	for _, pin := range []string{pPin, wPin} {
		if pin != "" && c.peerPubID != pin {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
			return "", "", 0, nil, ErrPeerKeyPinMismatch
		}
	}
	if callID != "" && c.callID != "" && callID != c.callID {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		return "", "", 0, nil, ErrUnauthorizedStream
	}
	replyCallID = callID
	if replyCallID == "" {
		replyCallID = c.callID
	}
	return replyCallID, c.peerPubID, c.protoVersion, f.client, nil
}

func (f *PeerSessions) handleFabricaResp(peerNum string, payload json.RawMessage) error {
	var wireResp fabricaWireResponse
	if err := json.Unmarshal(payload, &wireResp); err != nil {
		return fmt.Errorf("comlinkbridge: invalid %s payload: %w", OpFabricaResp, err)
	}
	reqID := strings.TrimSpace(wireResp.RequestID)
	if reqID == "" {
		return fmt.Errorf("comlinkbridge: %s missing request_id", OpFabricaResp)
	}
	st := f.loadFabricaState()
	if st == nil {
		return nil
	}
	st.mu.Lock()
	entry, ok := st.pending[reqID]
	st.mu.Unlock()
	if !ok {
		return nil
	}
	if entry.peerNum != peerNum {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		return ErrUnauthorizedStream
	}
	select {
	case entry.ch <- wireResp:
	default:
	}
	return nil
}

func (f *PeerSessions) handleFabricaReq(ctx context.Context, peerNum, peerPubID, callID string, protoVer int, client Carrier, opKind string, payload json.RawMessage) error {
	var wireReq fabricaWireRequest
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&wireReq); err != nil {
		return fmt.Errorf("comlinkbridge: invalid %s payload: %w", opKind, err)
	}
	reqID := strings.TrimSpace(wireReq.RequestID)
	if reqID == "" {
		return fmt.Errorf("comlinkbridge: %s missing request_id", opKind)
	}
	if client == nil || callID == "" {
		return errors.New("comlinkbridge: comlink client unavailable for fabrica reply")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	sendReply := func(resp fabricaWireResponse) error {
		resp.RequestID = reqID
		respPayload, err := json.Marshal(resp)
		if err != nil {
			return err
		}
		if len(respPayload) > maxFabricaPayloadBytes {
			respPayload, err = json.Marshal(fabricaWireResponse{RequestID: reqID, Error: ErrFrameTooLarge.Error()})
			if err != nil {
				return err
			}
		}
		frame := remoteOpMessage{
			NectereOp:    OpFabricaResp,
			ProtoVersion: protoVer,
			MsgID:        newMsgID(),
			Payload:      respPayload,
		}
		raw, err := json.Marshal(frame)
		if err != nil {
			return err
		}
		if ShouldChunkFrame(raw) {
			fallback, mErr := json.Marshal(fabricaWireResponse{RequestID: reqID, Error: ErrFrameTooLarge.Error()})
			if mErr != nil {
				return mErr
			}
			frame.Payload = fallback
			raw, err = json.Marshal(frame)
			if err != nil {
				return err
			}
		}
		return f.sendCoordination(ctx, client, callID, raw)
	}
	replyErr := func(err error) error {
		_ = sendReply(fabricaWireResponse{ErrorCode: fabrica.ErrorCode(err), Error: err.Error()})
		return err
	}

	owner := f.FabricaComputeOwner()
	if owner == nil {
		return replyErr(ErrFabricaDisabled)
	}
	timeout := defaultFabricaRPCTimeout
	if wireReq.TimeoutMs > 0 {
		timeout = min(time.Duration(wireReq.TimeoutMs)*time.Millisecond, maxFabricaRPCTimeout)
	}
	opCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if opKind == OpFabricaCapacity {
		snap, err := owner.FabricaSnapshot(opCtx)
		if err != nil {
			return replyErr(err)
		}
		return sendReply(fabricaWireResponse{Snapshot: &snap})
	}

	if wireReq.Auth == nil {
		return replyErr(fmt.Errorf("%w: missing Nexum auth", ErrFabricaAuthInvalid))
	}
	requireFuture := opKind == OpFabricaReserve || opKind == OpFabricaExtend
	now := time.Now().UTC()
	leaseRef, err := verifyFabricaNexumAuth(opCtx, *wireReq.Auth, peerPubID, client, now, requireFuture)
	if err != nil {
		return replyErr(err)
	}
	expectedOwner := "peer:" + peerPubID
	bindingDigest := fabricaLeaseBindingDigest(leaseRef)

	switch opKind {
	case OpFabricaReserve:
		if wireReq.Reserve == nil {
			return replyErr(fmt.Errorf("%w: missing reserve request", fabrica.ErrInvalidRequest))
		}
		req := *wireReq.Reserve
		if req.Owner != "" && req.Owner != expectedOwner {
			return replyErr(ErrFabricaOwnerMismatch)
		}
		if req.DurationSeconds > 0 {
			dur := time.Duration(req.DurationSeconds) * time.Second
			if dur/time.Second != time.Duration(req.DurationSeconds) {
				return replyErr(fabrica.ErrOverflow)
			}
			if now.Add(dur).After(wireReq.Auth.Deadline) {
				return replyErr(fmt.Errorf("%w: requested duration exceeds signed deadline", ErrFabricaAuthInvalid))
			}
		}
		req.Owner = expectedOwner
		leaseReqID := fabricaRequestIDForLease(leaseRef)
		if req.RequestID != "" && req.RequestID != leaseReqID {
			return replyErr(fmt.Errorf("%w: request_id must match deterministic lease digest", fabrica.ErrRequestConflict))
		}
		req.RequestID = leaseReqID
		res, visDevs, before, during, preempted, err := owner.FabricaReserve(opCtx, expectedOwner, bindingDigest, req, wireReq.AllowPreemption)
		if err != nil {
			return replyErr(err)
		}
		grant := FabricaGrant{
			Reservation: res,
			Binding: FabricaLeaseBinding{
				ReservationID:  res.ID,
				FenceToken:     res.FenceToken,
				RequestID:      res.RequestID,
				Lease:          leaseRef,
				VisibleDevices: visDevs,
				Before:         before,
				During:         during,
				Status:         res.Status,
			},
			Preempted: preempted,
		}
		return sendReply(fabricaWireResponse{Grant: &grant})

	case OpFabricaExtend:
		if wireReq.ReservationID == "" || wireReq.ExtendSeconds <= 0 {
			return replyErr(fmt.Errorf("%w: invalid extend parameters", fabrica.ErrInvalidRequest))
		}
		extra := time.Duration(wireReq.ExtendSeconds) * time.Second
		if extra/time.Second != time.Duration(wireReq.ExtendSeconds) {
			return replyErr(fabrica.ErrOverflow)
		}
		if cur, ok, gErr := owner.FabricaGet(opCtx, wireReq.ReservationID); gErr == nil && ok {
			if cur.ExpiresAt.Add(extra).After(wireReq.Auth.Deadline) {
				return replyErr(fmt.Errorf("%w: extended expiry exceeds signed deadline", ErrFabricaAuthInvalid))
			}
		}
		ext, visDevs, err := owner.FabricaExtend(opCtx, wireReq.ReservationID, wireReq.FenceToken, bindingDigest, extra)
		if err != nil {
			return replyErr(err)
		}
		grant := FabricaGrant{
			Reservation: ext,
			Binding: FabricaLeaseBinding{
				ReservationID:  ext.ID,
				FenceToken:     ext.FenceToken,
				RequestID:      ext.RequestID,
				Lease:          leaseRef,
				VisibleDevices: visDevs,
				Status:         ext.Status,
			},
		}
		return sendReply(fabricaWireResponse{Grant: &grant})

	case OpFabricaRelease:
		if wireReq.ReservationID == "" {
			return replyErr(fmt.Errorf("%w: missing reservation_id", fabrica.ErrInvalidRequest))
		}
		rel, after, err := owner.FabricaRelease(opCtx, wireReq.ReservationID, wireReq.FenceToken, bindingDigest)
		if err != nil {
			return replyErr(err)
		}
		binding := FabricaLeaseBinding{
			ReservationID: rel.ID,
			FenceToken:    rel.FenceToken,
			RequestID:     rel.RequestID,
			Lease:         leaseRef,
			Status:        rel.Status,
		}
		tr := FabricaTranscript{
			Reservation: rel,
			Binding:     binding,
			After:       after,
			Digest: nex.Hash(struct {
				Domain      string                `json:"domain"`
				Reservation fabrica.Reservation   `json:"reservation"`
				Binding     FabricaLeaseBinding   `json:"binding"`
				After       fabrica.MachineStatus `json:"after"`
			}{"nectere/comlink/fabrica-transcript/v1", rel, binding, after}),
		}
		return sendReply(fabricaWireResponse{Transcript: &tr})

	default:
		_ = peerNum
		return replyErr(fmt.Errorf("comlinkbridge: unsupported fabrica op %q", opKind))
	}
}

func verifyFabricaNexumAuth(ctx context.Context, auth FabricaNexumAuth, peerPubID string, client Carrier, now time.Time, requireFuture bool) (FabricaLeaseRef, error) {
	client = normalizeCarrier(client)
	if err := auth.Authority.Validate(); err != nil {
		return FabricaLeaseRef{}, fmt.Errorf("%w: %v", ErrFabricaAuthInvalid, err)
	}
	if auth.Authority.ID() != peerPubID || auth.Task.Authority.ID() != peerPubID {
		return FabricaLeaseRef{}, fmt.Errorf("%w: authority does not match peer identity", ErrFabricaAuthInvalid)
	}
	if auth.GrantDigest == "" {
		return FabricaLeaseRef{}, fmt.Errorf("%w: empty grant_digest", ErrFabricaAuthInvalid)
	}
	if auth.Spec.Version != nex.ProtocolVersionV3 {
		return FabricaLeaseRef{}, fmt.Errorf("%w: unsupported protocol version %d", ErrFabricaAuthInvalid, auth.Spec.Version)
	}
	if err := auth.Spec.Validate(); err != nil {
		return FabricaLeaseRef{}, fmt.Errorf("%w: invalid spec: %v", ErrFabricaAuthInvalid, err)
	}
	specDigest, err := auth.Spec.Digest()
	if err != nil {
		return FabricaLeaseRef{}, fmt.Errorf("%w: spec digest: %v", ErrFabricaAuthInvalid, err)
	}
	if auth.Claim.AuthorityID != peerPubID ||
		auth.Task.GoalID == "" ||
		fabricaClaimGoalID(auth.Task.GoalID) != auth.Claim.GoalID ||
		auth.Task.ID() != auth.Claim.TaskID ||
		auth.Task.SpecificationHash != auth.GrantDigest ||
		auth.Spec.ProtocolID != auth.Claim.ProtocolID ||
		specDigest != auth.Claim.SpecDigest ||
		auth.Claim.Generation == 0 || auth.Claim.ExpectedGeneration == ^uint64(0) ||
		auth.Claim.Generation != auth.Claim.ExpectedGeneration+1 {
		return FabricaLeaseRef{}, fmt.Errorf("%w: task/spec/claim binding mismatch", ErrFabricaAuthInvalid)
	}
	if auth.Deadline.IsZero() {
		return FabricaLeaseRef{}, fmt.Errorf("%w: missing deadline", ErrFabricaAuthInvalid)
	}
	if requireFuture && !now.Before(auth.Deadline) {
		return FabricaLeaseRef{}, fmt.Errorf("%w: deadline elapsed", ErrFabricaAuthInvalid)
	}
	wantLimits := nexumledger.WorkerLimitsHash(auth.GrantDigest, auth.Deadline)
	workerMatched := false
	for _, st := range auth.Spec.Stages {
		if st.ID == "reserve" && st.Name == wantLimits &&
			st.Kind == nex.StageKindWork && st.Entry && st.Terminal &&
			len(st.AllowedWorkers) == 1 && st.AllowedWorkers[0] == auth.Claim.WorkerID {
			workerMatched = true
			break
		}
	}
	if !workerMatched {
		return FabricaLeaseRef{}, fmt.Errorf("%w: worker role cutoff mismatch", ErrFabricaAuthInvalid)
	}
	if err := nex.VerifyTaskClaimV3(auth.Authority, auth.Claim); err != nil {
		return FabricaLeaseRef{}, fmt.Errorf("%w: %v", ErrFabricaAuthInvalid, err)
	}
	if auth.AgreementID != "" && client != nil {
		if _, err := client.AgreementView(ctx, auth.AgreementID); err != nil {
			return FabricaLeaseRef{}, fmt.Errorf("%w: agreement_view failed: %v", ErrFabricaAuthInvalid, err)
		}
	}
	return FabricaLeaseRef{
		GoalID:      auth.Task.GoalID,
		TaskID:      auth.Claim.TaskID,
		ProtocolID:  auth.Claim.ProtocolID,
		Generation:  auth.Claim.Generation,
		WorkerID:    auth.Claim.WorkerID,
		GrantDigest: auth.GrantDigest,
		AgreementID: auth.AgreementID,
	}, nil
}

func decodeFabricaWireError(code, errText string) error {
	switch code {
	case "insufficient_capacity":
		return fmt.Errorf("%w: %s", fabrica.ErrInsufficientCapacity, errText)
	case "budget_exceeded":
		return fmt.Errorf("%w: %s", fabrica.ErrBudgetExceeded, errText)
	case "request_conflict":
		return fmt.Errorf("%w: %s", fabrica.ErrRequestConflict, errText)
	case "no_matching_machine":
		return fmt.Errorf("%w: %s", fabrica.ErrNoMatchingMachine, errText)
	case "fenced":
		return fmt.Errorf("%w: %s", fabrica.ErrFenced, errText)
	case "already_released":
		return fmt.Errorf("%w: %s", fabrica.ErrAlreadyReleased, errText)
	case "already_expired":
		return fmt.Errorf("%w: %s", fabrica.ErrAlreadyExpired, errText)
	case "already_preempted":
		return fmt.Errorf("%w: %s", fabrica.ErrAlreadyPreempted, errText)
	case "invalid_request":
		return fmt.Errorf("%w: %s", fabrica.ErrInvalidRequest, errText)
	case "overflow":
		return fmt.Errorf("%w: %s", fabrica.ErrOverflow, errText)
	default:
		switch {
		case strings.Contains(errText, ErrFabricaDisabled.Error()):
			return fmt.Errorf("%w: %s", ErrFabricaDisabled, errText)
		case strings.Contains(errText, ErrFabricaAuthInvalid.Error()):
			return fmt.Errorf("%w: %s", ErrFabricaAuthInvalid, errText)
		case strings.Contains(errText, ErrFabricaOwnerMismatch.Error()):
			return fmt.Errorf("%w: %s", ErrFabricaOwnerMismatch, errText)
		case strings.Contains(errText, ErrFabricaBindingMismatch.Error()) || strings.Contains(errText, "does not match lease binding") || strings.Contains(errText, "does not match Nexum task lease binding"):
			return fmt.Errorf("%w: %s", ErrFabricaBindingMismatch, errText)
		default:
			return decodeDecisionEvalWireError(errText)
		}
	}
}

func (f *FederationBridge) SetFabricaComputeOwner(owner FabricaComputeOwner) {
	f.sessionOwner().SetFabricaComputeOwner(owner)
}

func (f *FederationBridge) FabricaComputeOwner() FabricaComputeOwner {
	return f.sessionOwner().FabricaComputeOwner()
}

func (f *FederationBridge) HasFabricaComputeOwner() bool {
	return f.sessionOwner().HasFabricaComputeOwner()
}

func (f *FederationBridge) RequestFabricaReserve(ctx context.Context, peer string, auth FabricaNexumAuth, req fabrica.ReserveRequest, allowPreemption bool) (FabricaGrant, string, error) {
	return f.sessionOwner().RequestFabricaReserve(ctx, peer, auth, req, allowPreemption)
}

func (f *FederationBridge) RequestFabricaExtend(ctx context.Context, peer string, auth FabricaNexumAuth, reservationID string, fenceToken uint64, extra time.Duration) (FabricaGrant, string, error) {
	return f.sessionOwner().RequestFabricaExtend(ctx, peer, auth, reservationID, fenceToken, extra)
}

func (f *FederationBridge) RequestFabricaRelease(ctx context.Context, peer string, auth FabricaNexumAuth, reservationID string, fenceToken uint64) (FabricaTranscript, string, error) {
	return f.sessionOwner().RequestFabricaRelease(ctx, peer, auth, reservationID, fenceToken)
}

func (f *FederationBridge) QueryFabricaCapacity(ctx context.Context, peer string) (fabrica.Snapshot, string, error) {
	return f.sessionOwner().QueryFabricaCapacity(ctx, peer)
}

func (f *FederationBridge) RequestFabricaReserveGroup(ctx context.Context, members []RemoteFabricaMember) ([]RemoteFabricaGrant, error) {
	return f.sessionOwner().RequestFabricaReserveGroup(ctx, members)
}

func (f *FederationBridge) HandleFabricaOp(ctx context.Context, peerNum, callID string, op remoteOpMessage) error {
	return f.sessionOwner().HandleFabricaOp(ctx, peerNum, callID, op)
}
