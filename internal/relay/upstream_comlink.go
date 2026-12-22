package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// ComlinkHostKind identifies remote relay sessions hosted for Claude Web / MCP
// clients over Comlink v3.
const ComlinkHostKind = "claude-web"

var errRelaySwarmHostDisabled = errors.New("relay does not host local swarms")

// RemoteControlOperator abstracts the Comlink FederationBridge remote-control
// client operations used by ComlinkUpstream so unit tests can substitute a fake.
type RemoteControlOperator interface {
	ListRemoteSwarms(ctx context.Context, peer string, req swarm.RemoteSwarmListRequest) (swarm.RemoteSwarmListResult, error)
	InitRemoteSwarm(ctx context.Context, peer string, req swarm.RemoteSwarmInitRequest) (swarm.RemoteSwarmInitResult, error)
	JoinRemoteSwarm(ctx context.Context, peer string, req swarm.JoinExternalMemberRequest) (swarm.JoinExternalMemberResult, error)
	CallRemoteSwarmRPC(ctx context.Context, peer string, req swarm.RemoteSwarmRPCRequest) (swarm.RemoteSwarmRPCResult, error)
	CallRemoteOperatorRead(ctx context.Context, peer string, req comlinkbridge.OperatorReadRequest) (comlinkbridge.OperatorReadResult, error)
	SetRemoteControlWakeHandler(fn comlinkbridge.RemoteControlWakeHandler)
	SetRemoteControlHostKind(kind string)
}

var _ RemoteControlOperator = (*comlinkbridge.FederationBridge)(nil)

// ComlinkUpstreamConfig configures a Comlink v3 relay upstream.
type ComlinkUpstreamConfig struct {
	HandsetBinary string
	StateDir      string
	DataDir       string
	Endpoint      string
	HostLabel     string
	AllowedPeers  []string
	MaxCalls      int

	Store  *Store
	Logger *AuditLogger
}

type wakeSubscriber struct {
	id   uint64
	call CallContext
	ch   chan WakeEvent
}

// ComlinkUpstream implements Upstream over Comlink v3 remote-control RPCs.
type ComlinkUpstream struct {
	op          RemoteControlOperator
	bridge      *comlinkbridge.Bridge
	store       *Store
	logger      *AuditLogger
	attachments *swarm.RemoteAttachmentStore

	mu           sync.RWMutex
	allowedPeers map[string]struct{}

	subMu  sync.Mutex
	nextID uint64
	subs   map[uint64]*wakeSubscriber
	closed atomic.Bool
}

// NewComlinkUpstream wraps an existing RemoteControlOperator (such as
// *comlinkbridge.FederationBridge or a test fake) with fail-closed peer
// allowlisting, attachment persistence, and wake subscription fanout.
func NewComlinkUpstream(op RemoteControlOperator, store *Store, allowedPeers []string, logger *AuditLogger) *ComlinkUpstream {
	u := &ComlinkUpstream{
		op:           op,
		store:        store,
		logger:       logger,
		allowedPeers: normalizeAllowedPeers(allowedPeers),
		subs:         make(map[uint64]*wakeSubscriber),
	}
	if op != nil {
		op.SetRemoteControlHostKind(ComlinkHostKind)
		op.SetRemoteControlWakeHandler(u.handleWake)
	}
	return u
}

// StartComlinkUpstream boots a Comlink v3 FederationBridge with AllowedParents
// explicitly cleared, valid configured peers loaded into AllowedWorkers and
// AllowedOperators, and PacketMeshFetcher enabled (swarms == nil).
func StartComlinkUpstream(ctx context.Context, cfg ComlinkUpstreamConfig) (*ComlinkUpstream, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	stateDir := strings.TrimSpace(cfg.StateDir)
	if stateDir != "" {
		if err := os.MkdirAll(stateDir, 0o700); err != nil {
			return nil, fmt.Errorf("create comlink state dir: %w", err)
		}
	}
	dataDir := strings.TrimSpace(cfg.DataDir)
	if dataDir != "" {
		if err := os.MkdirAll(dataDir, 0o700); err != nil {
			return nil, fmt.Errorf("create comlink data dir: %w", err)
		}
	}
	workerSpec, err := validateComlinkUpstreamPeers(cfg.AllowedPeers)
	if err != nil {
		return nil, err
	}
	bridgeCfg := comlinkbridge.Config{
		HandsetBinary:  strings.TrimSpace(cfg.HandsetBinary),
		StateDir:       stateDir,
		DataDir:        dataDir,
		Endpoint:       firstNonEmpty(strings.TrimSpace(cfg.Endpoint), comlinkbridge.DefaultEndpoint),
		AllowedParents: "",
		AllowedWorkers: workerSpec,
		HostLabel:      firstNonEmpty(strings.TrimSpace(cfg.HostLabel), "claude-web-relay"),
		MaxCalls:       cfg.MaxCalls,
	}
	br, err := comlinkbridge.Start(ctx, bridgeCfg, nil)
	if err != nil {
		return nil, fmt.Errorf("start comlink bridge: %w", err)
	}
	if br == nil || br.Federation == nil {
		if br != nil {
			br.Close()
		}
		return nil, fmt.Errorf("start comlink bridge: federation unavailable")
	}

	// Ensure NECTERE_COMLINK_ALLOWED_PARENTS / NECTERE_COMLINK_ALLOWED_WORKERS
	// env vars cannot leak into the bridge allowlists, and configure worker
	// peers as valid operators for OpMemberWake delivery.
	if err := br.Federation.SetAllowedParents(""); err != nil {
		br.Close()
		return nil, fmt.Errorf("clear allowed parents: %w", err)
	}
	if err := br.Federation.SetAllowedWorkers(workerSpec); err != nil {
		br.Close()
		return nil, fmt.Errorf("set allowed workers: %w", err)
	}
	br.Federation.SetOperatorsInheritParents(false)
	if err := br.Federation.SetAllowedOperators(workerSpec); err != nil {
		br.Close()
		return nil, fmt.Errorf("set allowed operators: %w", err)
	}
	if br.Federation.PacketMeshFetcher() == nil {
		br.Close()
		return nil, fmt.Errorf("packet mesh fetcher not initialized")
	}

	var attStore *swarm.RemoteAttachmentStore
	attDir := firstNonEmpty(dataDir, stateDir)
	if attDir != "" {
		var attErr error
		attStore, attErr = swarm.NewRemoteAttachmentStore(filepath.Join(attDir, "remote_attachments.json"))
		if attErr != nil {
			br.Close()
			return nil, fmt.Errorf("open remote attachment store: %w", attErr)
		}
	}

	u := NewComlinkUpstream(br.Federation, cfg.Store, cfg.AllowedPeers, cfg.Logger)
	u.bridge = br
	u.attachments = attStore
	if attStore != nil {
		br.Federation.SetRemoteControlSwarmAPI(&relaySwarmAPIAdapter{attachments: attStore})
	}
	return u, nil
}

// Bridge returns the underlying Comlink bridge when booted via StartComlinkUpstream.
func (u *ComlinkUpstream) Bridge() *comlinkbridge.Bridge {
	if u == nil {
		return nil
	}
	return u.bridge
}

// SetAllowedPeers replaces the fail-closed allowed peer set and updates the
// live FederationBridge worker/operator allowlists when attached.
func (u *ComlinkUpstream) SetAllowedPeers(peers []string) error {
	if u == nil {
		return nil
	}
	spec, err := validateComlinkUpstreamPeers(peers)
	if err != nil {
		return err
	}
	next := normalizeAllowedPeers(peers)
	u.mu.Lock()
	u.allowedPeers = next
	u.mu.Unlock()

	if u.bridge != nil && u.bridge.Federation != nil {
		if err := u.bridge.Federation.SetAllowedParents(""); err != nil {
			return err
		}
		if err := u.bridge.Federation.SetAllowedWorkers(spec); err != nil {
			return err
		}
		if err := u.bridge.Federation.SetAllowedOperators(spec); err != nil {
			return err
		}
	}
	return nil
}

// CallTool executes an authorized MCP tool call over Comlink v3.
func (u *ComlinkUpstream) CallTool(ctx context.Context, call CallContext, toolName string, args map[string]any) (mcp.CallResult, error) {
	if u == nil || u.op == nil || u.closed.Load() {
		return mcp.CallResult{}, ErrUpstreamUnavailable
	}
	normalizedTool := mcp.NormalizeToolName(toolName)
	// The general RPC transport can spill oversized replies to packet storage.
	if mcp.LocalMemberOnly(normalizedTool, args) {
		return mcpErrorResult(normalizedTool + " operation is local-only"), nil
	}
	cleanArgs := StripCallerFields(args)

	peer, err := u.resolvePeer(call, normalizedTool, cleanArgs)
	if err != nil {
		return mcp.CallResult{}, err
	}
	convID := call.EffectiveConvID()

	switch normalizedTool {
	case "nex_swarm_status":
		swarmID := strings.TrimSpace(stringArg(cleanArgs, "swarm_id"))
		if swarmID == "" {
			res, err := u.op.ListRemoteSwarms(ctx, peer, swarm.RemoteSwarmListRequest{
				StatusFilter:  strings.TrimSpace(stringArg(cleanArgs, "status")),
				ParentSwarmID: strings.TrimSpace(stringArg(cleanArgs, "parent_swarm_id")),
				ActiveOnly:    boolArg(cleanArgs, "active_only"),
				Limit:         intArg(cleanArgs, "limit"),
			})
			if err != nil {
				return mcp.CallResult{}, err
			}
			return structuredCallResult(res), nil
		}
	case "nex_swarm_init":
		return u.callSwarmInit(ctx, call, peer, convID, cleanArgs)
	case "nex_swarm_join":
		return u.callSwarmJoin(ctx, call, peer, convID, cleanArgs)
	}

	swarmID := strings.TrimSpace(stringArg(cleanArgs, "swarm_id"))
	paramsRaw, err := marshalArgsJSON(cleanArgs)
	if err != nil {
		return mcpErrorResult(fmt.Sprintf("invalid arguments: %v", err)), nil
	}

	var (
		att    SwarmAttachment
		hasAtt bool
	)
	if swarmID != "" && u.store != nil {
		att, hasAtt, err = u.store.GetSwarmAttachment(ctx, call.UserID, peer, swarmID)
		if err != nil {
			return mcp.CallResult{}, fmt.Errorf("lookup swarm attachment: %w", err)
		}
	}

	if (swarmID == "" || !hasAtt) && comlinkbridge.IsAllowedOperatorRead(normalizedTool, paramsRaw) {
		opRes, err := u.op.CallRemoteOperatorRead(ctx, peer, comlinkbridge.OperatorReadRequest{
			SwarmID: swarmID,
			Method:  normalizedTool,
			Params:  paramsRaw,
		})
		if err != nil {
			return mcp.CallResult{}, err
		}
		if !opRes.OK {
			return mcpErrorResult(firstNonEmpty(strings.TrimSpace(opRes.Error), "remote operator read failed")), nil
		}
		return unpackRemoteCallResult(opRes.Result), nil
	}

	if swarmID == "" {
		return mcpErrorResult("swarm_id is required; pass swarm_id or call nex_swarm_status / nex_swarm_join first"), nil
	}
	if !hasAtt {
		return mcpErrorResult(fmt.Sprintf("not joined to swarm %q on peer %q; call nex_swarm_join first", swarmID, peer)), nil
	}

	rpcRes, err := u.op.CallRemoteSwarmRPC(ctx, peer, swarm.RemoteSwarmRPCRequest{
		SwarmID:      swarmID,
		Method:       normalizedTool,
		MemberName:   att.MemberName,
		ConvID:       firstNonEmpty(att.ConvID, convID),
		SessionToken: att.SessionToken,
		Params:       paramsRaw,
	})
	if err != nil {
		if errors.Is(err, comlinkbridge.ErrRemoteSessionInvalid) || errors.Is(err, comlinkbridge.ErrRemoteSessionExpired) {
			return mcpErrorResult(fmt.Sprintf("swarm session for %q on peer %q is no longer valid (%v); call nex_swarm_join again", swarmID, peer, err)), nil
		}
		return mcp.CallResult{}, err
	}
	if !rpcRes.OK {
		return mcpErrorResult(firstNonEmpty(strings.TrimSpace(rpcRes.Error), "remote swarm RPC failed")), nil
	}
	return unpackRemoteCallResult(rpcRes.Result), nil
}

type sanitizedSwarmAttachment struct {
	UserID     string    `json:"user_id"`
	Peer       string    `json:"peer"`
	SwarmID    string    `json:"swarm_id"`
	MemberName string    `json:"member_name"`
	Role       string    `json:"role"`
	ConvID     string    `json:"conv_id"`
	CreatedAt  time.Time `json:"created_at,omitempty"`
	UpdatedAt  time.Time `json:"updated_at,omitempty"`
	ExpiresAt  time.Time `json:"expires_at,omitempty"`
}

func (u *ComlinkUpstream) callSwarmInit(ctx context.Context, call CallContext, peer, convID string, cleanArgs map[string]any) (mcp.CallResult, error) {
	initReq, err := mcp.BuildInitSwarmRequest(cleanArgs, convID, convID)
	if err != nil {
		return mcpErrorResult(err.Error()), nil
	}
	// A route or the only allowed peer can supply the host without host_peer.
	if err := swarm.ValidateRemoteGuidedReview(initReq.GuidedReview); err != nil {
		return mcpErrorResult(err.Error()), nil
	}
	res, err := u.op.InitRemoteSwarm(ctx, peer, swarm.RemoteSwarmInitRequest{
		InitRequest: initReq,
		LocalConvID: convID,
		HostKind:    ComlinkHostKind,
	})
	if err != nil {
		return mcp.CallResult{}, err
	}
	hostKind := firstNonEmpty(strings.TrimSpace(res.HostKind), ComlinkHostKind)
	if res.SwarmID != "" {
		if err := u.saveAttachment(ctx, SwarmAttachment{
			UserID:       call.UserID,
			Peer:         peer,
			SwarmID:      res.SwarmID,
			MemberName:   swarm.RoleCoordinator,
			Role:         swarm.RoleCoordinator,
			ConvID:       convID,
			SessionToken: res.SessionToken,
		}); err != nil {
			return mcp.CallResult{}, fmt.Errorf("persist coordinator attachment: %w", err)
		}
	}
	out := map[string]any{
		"swarm_id":       res.SwarmID,
		"peer":           peer,
		"coordinator_id": res.CoordinatorID,
		"host_kind":      hostKind,
		"attached":       res.SwarmID != "",
	}
	if res.Summary != nil {
		out["summary"] = res.Summary
	}
	return structuredCallResult(out), nil
}

func (u *ComlinkUpstream) callSwarmJoin(ctx context.Context, call CallContext, peer, convID string, cleanArgs map[string]any) (mcp.CallResult, error) {
	action := strings.ToLower(strings.TrimSpace(stringArg(cleanArgs, "action")))
	switch action {
	case "list":
		if u.store == nil {
			return structuredCallResult(map[string]any{"peer": peer, "attachments": []sanitizedSwarmAttachment{}}), nil
		}
		list, err := u.store.ListSwarmAttachments(ctx, call.UserID, peer)
		if err != nil {
			return mcp.CallResult{}, err
		}
		safe := make([]sanitizedSwarmAttachment, 0, len(list))
		for _, att := range list {
			safe = append(safe, sanitizedSwarmAttachment{
				UserID:     att.UserID,
				Peer:       att.Peer,
				SwarmID:    att.SwarmID,
				MemberName: att.MemberName,
				Role:       att.Role,
				ConvID:     att.ConvID,
				CreatedAt:  att.CreatedAt,
				UpdatedAt:  att.UpdatedAt,
				ExpiresAt:  att.ExpiresAt,
			})
		}
		return structuredCallResult(map[string]any{"peer": peer, "attachments": safe}), nil
	case "leave":
		swarmID := strings.TrimSpace(stringArg(cleanArgs, "swarm_id"))
		if swarmID == "" {
			return mcpErrorResult("swarm_id is required to leave a swarm"), nil
		}
		attConvID := convID
		if u.store != nil {
			if att, ok, err := u.store.GetSwarmAttachment(ctx, call.UserID, peer, swarmID); err == nil && ok {
				attConvID = firstNonEmpty(att.ConvID, convID)
			}
		}
		if err := u.deleteAttachment(ctx, call.UserID, peer, attConvID, swarmID); err != nil {
			return mcp.CallResult{}, err
		}
		return structuredCallResult(map[string]any{"left": true, "peer": peer, "swarm_id": swarmID}), nil
	case "", "join":
	default:
		return mcpErrorResult(fmt.Sprintf("unsupported nex_swarm_join action %q (want join, list, or leave)", action)), nil
	}

	swarmID := strings.TrimSpace(stringArg(cleanArgs, "swarm_id"))
	if swarmID == "" {
		return mcpErrorResult("swarm_id is required for nex_swarm_join"), nil
	}
	memberName := firstNonEmpty(
		strings.TrimSpace(stringArg(cleanArgs, "name")),
		strings.TrimSpace(stringArg(cleanArgs, "member_name")),
		strings.TrimSpace(call.UserID),
		"relay-operator",
	)
	role := firstNonEmpty(strings.ToLower(strings.TrimSpace(stringArg(cleanArgs, "role"))), swarm.RoleWorker)
	provFam := swarm.NormalizeProviderFamily(stringArg(cleanArgs, "provider_family"))
	capTags := stringSliceArg(cleanArgs, "capability_tags")
	if provFam != "" {
		tag := "provider_family:" + provFam
		if !slices.Contains(capTags, tag) {
			capTags = append(capTags, tag)
		}
	}

	res, err := u.op.JoinRemoteSwarm(ctx, peer, swarm.JoinExternalMemberRequest{
		SwarmID:        swarmID,
		MemberName:     memberName,
		Role:           role,
		Model:          strings.TrimSpace(stringArg(cleanArgs, "model")),
		CapabilityTags: capTags,
		Brief:          strings.TrimSpace(stringArg(cleanArgs, "brief")),
		Peer:           peer,
		HostKind:       ComlinkHostKind,
		RemoteConvID:   convID,
	})
	if err != nil {
		return mcp.CallResult{}, err
	}
	joinedSwarmID := firstNonEmpty(strings.TrimSpace(res.SwarmID), swarmID)
	joinedMember := memberName
	joinedRole := role
	if res.Member != nil {
		joinedMember = firstNonEmpty(strings.TrimSpace(res.Member.Name), joinedMember)
		joinedRole = firstNonEmpty(strings.TrimSpace(res.Member.Role), joinedRole)
	}
	joinedConv := firstNonEmpty(strings.TrimSpace(res.ConvID), convID)
	hostKind := firstNonEmpty(strings.TrimSpace(res.HostKind), ComlinkHostKind)
	if err := u.saveAttachment(ctx, SwarmAttachment{
		UserID:       call.UserID,
		Peer:         peer,
		SwarmID:      joinedSwarmID,
		MemberName:   joinedMember,
		Role:         joinedRole,
		ConvID:       joinedConv,
		SessionToken: res.SessionToken,
	}); err != nil {
		return mcp.CallResult{}, fmt.Errorf("persist join attachment: %w", err)
	}
	out := map[string]any{
		"swarm_id":    joinedSwarmID,
		"peer":        peer,
		"member_name": joinedMember,
		"role":        joinedRole,
		"conv_id":     joinedConv,
		"public_id":   res.PublicID,
		"host_kind":   hostKind,
		"attached":    true,
		"joined_at":   res.JoinedAt,
	}
	if provFam != "" {
		out["provider_family"] = provFam
	}
	if res.Member != nil {
		out["member"] = res.Member
	}
	return structuredCallResult(out), nil
}

func (u *ComlinkUpstream) saveAttachment(ctx context.Context, att SwarmAttachment) error {
	if u.store != nil {
		if err := u.store.UpsertSwarmAttachment(ctx, att); err != nil {
			return err
		}
	}
	if u.attachments != nil {
		_ = u.attachments.Set(swarm.RemoteAttachment{
			LocalConvID:   att.ConvID,
			SwarmID:       att.SwarmID,
			Peer:          att.Peer,
			RemoteSwarmID: att.SwarmID,
			MemberName:    att.MemberName,
			Role:          att.Role,
			SessionToken:  att.SessionToken,
			HostKind:      ComlinkHostKind,
		})
	}
	return nil
}

func (u *ComlinkUpstream) deleteAttachment(ctx context.Context, userID, peer, convID, swarmID string) error {
	if u.store != nil {
		if err := u.store.DeleteSwarmAttachment(ctx, userID, peer, swarmID); err != nil {
			return err
		}
	}
	if u.attachments != nil {
		_ = u.attachments.Delete(convID, swarmID)
	}
	return nil
}

// SubscribeWakes registers a subscriber channel for incoming OpMemberWake events
// scoped to the caller's session/peer/attached swarms.
func (u *ComlinkUpstream) SubscribeWakes(ctx context.Context, call CallContext) (<-chan WakeEvent, func(), error) {
	if u == nil || u.closed.Load() {
		return nil, nil, ErrUpstreamUnavailable
	}
	if targetPeer := strings.TrimSpace(call.Peer); targetPeer != "" {
		if !u.isPeerAllowed(targetPeer, call.AllowedPeers, call.EnforceAllowedPeers) {
			return nil, nil, ErrPeerDenied
		}
	}
	ch := make(chan WakeEvent, 64)
	u.subMu.Lock()
	u.nextID++
	id := u.nextID
	u.subs[id] = &wakeSubscriber{
		id:   id,
		call: call,
		ch:   ch,
	}
	u.subMu.Unlock()

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			u.subMu.Lock()
			sub, ok := u.subs[id]
			if ok {
				delete(u.subs, id)
				close(sub.ch)
			}
			u.subMu.Unlock()
		})
	}

	if ctx != nil {
		go func() {
			<-ctx.Done()
			cancel()
		}()
	}
	return ch, cancel, nil
}

func (u *ComlinkUpstream) handleWake(ctx context.Context, meta comlinkbridge.InboundMessageContext, wake swarm.MemberWakeNotification) error {
	if u == nil || u.closed.Load() {
		return nil
	}
	evPeer := firstNonEmpty(strings.TrimSpace(wake.Peer), strings.TrimSpace(meta.PeerNumber))
	ev := WakeEvent{
		Peer:         evPeer,
		SwarmID:      strings.TrimSpace(wake.SwarmID),
		MemberName:   strings.TrimSpace(wake.MemberName),
		ConvID:       strings.TrimSpace(wake.ConvID),
		HostKind:     strings.TrimSpace(wake.HostKind),
		Seq:          wake.Seq,
		Reason:       wake.Reason,
		ActionPrompt: wake.ActionPrompt,
		Urgent:       wake.Urgent,
	}

	u.subMu.Lock()
	subs := make([]*wakeSubscriber, 0, len(u.subs))
	for _, sub := range u.subs {
		subs = append(subs, sub)
	}
	u.subMu.Unlock()

	for _, sub := range subs {
		if !u.wakeMatchesSubscriber(ctx, sub.call, ev) {
			continue
		}
		u.subMu.Lock()
		if _, active := u.subs[sub.id]; active {
			select {
			case sub.ch <- ev:
			default:
			}
		}
		u.subMu.Unlock()
	}
	return nil
}

func (u *ComlinkUpstream) wakeMatchesSubscriber(ctx context.Context, call CallContext, ev WakeEvent) bool {
	if callPeer := strings.TrimSpace(call.Peer); callPeer != "" {
		if ev.Peer != "" && ev.Peer != callPeer {
			return false
		}
	} else if ev.Peer != "" && !u.isPeerAllowed(ev.Peer, call.AllowedPeers, call.EnforceAllowedPeers) {
		return false
	}

	subConv := call.EffectiveConvID()
	if ev.ConvID != "" {
		if ev.ConvID == subConv {
			return true
		}
		if u.store != nil && ev.SwarmID != "" {
			lookupPeer := firstNonEmpty(strings.TrimSpace(call.Peer), ev.Peer)
			if lookupPeer != "" {
				if att, ok, err := u.store.GetSwarmAttachment(ctx, call.UserID, lookupPeer, ev.SwarmID); err == nil && ok {
					if att.ConvID == "" || att.ConvID == ev.ConvID {
						return true
					}
				}
			}
		}
		return false
	}
	if u.store != nil && ev.SwarmID != "" {
		lookupPeer := firstNonEmpty(strings.TrimSpace(call.Peer), ev.Peer)
		if lookupPeer != "" {
			if _, ok, err := u.store.GetSwarmAttachment(ctx, call.UserID, lookupPeer, ev.SwarmID); err == nil && ok {
				return true
			}
		}
	}
	return false
}

// Close shuts down wake subscribers and the underlying Comlink bridge, if any.
func (u *ComlinkUpstream) Close() error {
	if u == nil {
		return nil
	}
	u.closed.Store(true)
	u.subMu.Lock()
	for id, sub := range u.subs {
		delete(u.subs, id)
		close(sub.ch)
	}
	u.subMu.Unlock()
	if u.bridge != nil {
		u.bridge.Close()
	}
	return nil
}

func (u *ComlinkUpstream) resolvePeer(call CallContext, toolName string, args map[string]any) (string, error) {
	routePeer := strings.TrimSpace(call.Peer)
	argPeer := strings.TrimSpace(stringArg(args, "peer"))
	if argPeer == "" && toolName == "nex_swarm_init" {
		argPeer = strings.TrimSpace(stringArg(args, "host_peer"))
	}
	if routePeer != "" && argPeer != "" && routePeer != argPeer {
		return "", fmt.Errorf("%w: argument peer %q does not match route peer %q", ErrPeerDenied, argPeer, routePeer)
	}
	candidate := firstNonEmpty(routePeer, argPeer)
	if candidate != "" {
		if !u.isPeerAllowed(candidate, call.AllowedPeers, call.EnforceAllowedPeers) {
			return "", fmt.Errorf("%w: %q", ErrPeerDenied, candidate)
		}
		return candidate, nil
	}

	candidates := u.effectiveAllowedPeers(call.AllowedPeers, call.EnforceAllowedPeers)
	switch len(candidates) {
	case 0:
		return "", ErrPeerDenied
	case 1:
		return candidates[0], nil
	default:
		return "", fmt.Errorf("%w: target peer required when multiple peers are allowed", ErrPeerDenied)
	}
}

func (u *ComlinkUpstream) isPeerAllowed(peer string, callerAllowed []string, enforceCaller bool) bool {
	peer = strings.TrimSpace(peer)
	if peer == "" {
		return false
	}
	u.mu.RLock()
	_, ok := u.allowedPeers[peer]
	u.mu.RUnlock()
	if !ok {
		return false
	}
	if enforceCaller || len(callerAllowed) > 0 {
		for _, allowed := range callerAllowed {
			trimmed := strings.TrimSpace(allowed)
			if trimmed == "*" || trimmed == peer {
				return true
			}
		}
		return false
	}
	return true
}

func (u *ComlinkUpstream) effectiveAllowedPeers(callerAllowed []string, enforceCaller bool) []string {
	u.mu.RLock()
	peers := make([]string, 0, len(u.allowedPeers))
	for peer := range u.allowedPeers {
		peers = append(peers, peer)
	}
	u.mu.RUnlock()
	if enforceCaller || len(callerAllowed) > 0 {
		allowAll := false
		allowedSet := make(map[string]struct{}, len(callerAllowed))
		for _, item := range callerAllowed {
			if trimmed := strings.TrimSpace(item); trimmed != "" {
				if trimmed == "*" {
					allowAll = true
					break
				}
				allowedSet[trimmed] = struct{}{}
			}
		}
		if !allowAll {
			filtered := make([]string, 0, len(peers))
			for _, p := range peers {
				if _, ok := allowedSet[p]; ok {
					filtered = append(filtered, p)
				}
			}
			peers = filtered
		}
	}
	sort.Strings(peers)
	return peers
}

func normalizeAllowedPeers(raw []string) map[string]struct{} {
	out := make(map[string]struct{}, len(raw))
	for _, entry := range raw {
		entry = strings.TrimSpace(entry)
		if entry == "" || entry == "*" {
			continue
		}
		peerID := entry
		if idx := strings.IndexByte(entry, '='); idx > 0 {
			peerID = strings.TrimSpace(entry[:idx])
		}
		if peerID != "" && peerID != "*" {
			out[peerID] = struct{}{}
		}
	}
	return out
}

func validateComlinkUpstreamPeers(raw []string) (string, error) {
	hasWildcard := false
	for _, entry := range raw {
		if strings.TrimSpace(entry) == "*" {
			hasWildcard = true
			break
		}
	}
	spec := formatWorkerAllowlist(raw)
	if hasWildcard && spec == "" {
		return "", errors.New(`wildcard peers: ["*"] requires at least one concrete comlink bridge peer`)
	}
	return spec, nil
}

func formatWorkerAllowlist(raw []string) string {
	var valid []string
	seen := make(map[string]struct{}, len(raw))
	for _, entry := range raw {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		parsed, err := comlinkbridge.ParseAllowedWorkers(entry)
		if err != nil || len(parsed) == 0 {
			continue
		}
		if _, dup := seen[entry]; dup {
			continue
		}
		seen[entry] = struct{}{}
		valid = append(valid, entry)
	}
	return strings.Join(valid, ",")
}

func unpackRemoteCallResult(raw json.RawMessage) mcp.CallResult {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return mcp.CallResult{
			Content: []mcp.ContentBlock{{Type: "text", Text: "{}"}},
		}
	}

	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(raw, &envelope); err == nil && envelope != nil {
		_, hasContent := envelope["content"]
		_, hasStructured := envelope["structuredContent"]
		_, hasMeta := envelope["_meta"]
		_, hasIsError := envelope["isError"]
		if hasContent || hasStructured || hasMeta || hasIsError {
			var parsed mcp.CallResult
			if err := json.Unmarshal(raw, &parsed); err == nil {
				if len(parsed.Content) == 0 {
					fallbackText := trimmed
					if parsed.StructuredContent != nil {
						if b, err := json.Marshal(parsed.StructuredContent); err == nil {
							fallbackText = string(b)
						}
					}
					parsed.Content = []mcp.ContentBlock{{Type: "text", Text: fallbackText}}
				}
				return parsed
			}
		}
	}

	var structured any
	if err := json.Unmarshal(raw, &structured); err == nil {
		return mcp.CallResult{
			Content:           []mcp.ContentBlock{{Type: "text", Text: trimmed}},
			StructuredContent: structured,
		}
	}
	return mcp.CallResult{
		Content: []mcp.ContentBlock{{Type: "text", Text: trimmed}},
	}
}

func structuredCallResult(v any) mcp.CallResult {
	data, err := json.Marshal(v)
	if err != nil {
		return mcpErrorResult(fmt.Sprintf("encode result: %v", err))
	}
	var structured any
	_ = json.Unmarshal(data, &structured)
	return mcp.CallResult{
		Content:           []mcp.ContentBlock{{Type: "text", Text: string(data)}},
		StructuredContent: structured,
	}
}

func mcpErrorResult(msg string) mcp.CallResult {
	return mcp.CallResult{
		Content: []mcp.ContentBlock{{Type: "text", Text: msg}},
		IsError: true,
	}
}

func marshalArgsJSON(args map[string]any) (json.RawMessage, error) {
	if len(args) == 0 {
		return json.RawMessage("{}"), nil
	}
	data, err := json.Marshal(args)
	if err != nil {
		return nil, err
	}
	return data, nil
}

func stringArg(args map[string]any, key string) string {
	if args == nil {
		return ""
	}
	raw, ok := args[key]
	if !ok || raw == nil {
		return ""
	}
	switch v := raw.(type) {
	case string:
		return v
	case fmt.Stringer:
		return v.String()
	default:
		return ""
	}
}

func boolArg(args map[string]any, key string) bool {
	if args == nil {
		return false
	}
	raw, ok := args[key]
	if !ok || raw == nil {
		return false
	}
	b, ok := raw.(bool)
	return ok && b
}

func intArg(args map[string]any, key string) int {
	if args == nil {
		return 0
	}
	raw, ok := args[key]
	if !ok || raw == nil {
		return 0
	}
	switch v := raw.(type) {
	case int:
		return v
	case int64:
		return int(v)
	case float64:
		return int(v)
	case json.Number:
		n, _ := strconv.Atoi(v.String())
		return n
	default:
		return 0
	}
}

func stringSliceArg(args map[string]any, key string) []string {
	if args == nil {
		return nil
	}
	raw, ok := args[key]
	if !ok || raw == nil {
		return nil
	}
	switch v := raw.(type) {
	case []string:
		return v
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}

// relaySwarmAPIAdapter supplies the relay's synced RemoteAttachmentStore to
// FederationBridge so handleInboundMemberWake can verify remote SessionTokens,
// while failing closed on local swarm creation/join attempts.
type relaySwarmAPIAdapter struct {
	attachments *swarm.RemoteAttachmentStore
}

func (a *relaySwarmAPIAdapter) RemoteAttachmentStore() (*swarm.RemoteAttachmentStore, error) {
	return a.attachments, nil
}

func (a *relaySwarmAPIAdapter) InitSwarm(context.Context, swarm.InitSwarmRequest) (*swarm.SwarmSnapshot, error) {
	return nil, errRelaySwarmHostDisabled
}

func (a *relaySwarmAPIAdapter) JoinExternalMember(context.Context, swarm.JoinExternalMemberRequest) (*swarm.JoinExternalMemberResult, error) {
	return nil, errRelaySwarmHostDisabled
}

func (a *relaySwarmAPIAdapter) ListSwarmsSummary(swarm.RemoteSwarmListRequest) []swarm.SwarmSummary {
	return nil
}

func (a *relaySwarmAPIAdapter) WakeExternalMember(swarm.MemberWakeNotification) error {
	return nil
}

// Unused helper guard for static satisfaction check.
var _ = http.StatusOK
