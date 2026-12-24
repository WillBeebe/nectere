package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
	"weak"

	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/pactum"
)

const (
	// ActorClassWorker classifies an actor performing execution/planning work.
	ActorClassWorker = "worker"
	// ActorClassReviewer classifies an independent witness/reviewer.
	ActorClassReviewer = "reviewer"
	// ActorClassDecider classifies a coordinator/voter/decider authority.
	ActorClassDecider = "decider"

	capabilityTagSoDPrefix      = "sod_role:"
	capabilityTagHostKindPrefix = "host_kind:"
	remoteAttachmentsFileName   = "remote_attachments.json"
	remoteAttachmentsVersion    = 1
)

var (
	// ErrRemoteControlUnavailable indicates no RemoteControlBridge is attached.
	ErrRemoteControlUnavailable = errors.New("remote control bridge unavailable")
	// ErrRemoteAttachmentNotFound indicates no persisted remote attachment matches the key.
	ErrRemoteAttachmentNotFound = errors.New("remote attachment not found")
	// ErrRemoteControlSoDViolation wraps nex.ErrCausalSoDViolation for external join rejections.
	ErrRemoteControlSoDViolation = fmt.Errorf("%w: remote control separation-of-duties violation", nex.ErrCausalSoDViolation)
)

// RemoteSwarmListRequest configures lightweight remote or local swarm summary queries.
type RemoteSwarmListRequest struct {
	StatusFilter  string `json:"status_filter,omitempty"`
	ParentSwarmID string `json:"parent_swarm_id,omitempty"`
	ActiveOnly    bool   `json:"active_only,omitempty"`
	Limit         int    `json:"limit,omitempty"`
}

// RemoteSwarmListResult returns lightweight swarm metadata summaries without transcripts or secrets.
type RemoteSwarmListResult struct {
	Swarms   []SwarmSummary `json:"swarms"`
	HostKind string         `json:"host_kind,omitempty"`
	Peer     string         `json:"peer,omitempty"`
	ListedAt time.Time      `json:"listed_at,omitempty"`
}

// RemoteSwarmInitRequest initializes a swarm on a remote Comlink peer.
type RemoteSwarmInitRequest struct {
	InitRequest InitSwarmRequest `json:"init_request"`
	LocalConvID string           `json:"local_conv_id,omitempty"`
	HostKind    string           `json:"host_kind,omitempty"`
}

// RemoteSwarmInitResult describes the remotely initialized swarm and initial attachment handle.
type RemoteSwarmInitResult struct {
	SwarmID       string        `json:"swarm_id"`
	CoordinatorID string        `json:"coordinator_id,omitempty"`
	SessionToken  string        `json:"session_token,omitempty"`
	Summary       *SwarmSummary `json:"summary,omitempty"`
	HostKind      string        `json:"host_kind,omitempty"`
}

// JoinExternalMemberRequest enrolls a remote peer conversation into a swarm as an external member.
type JoinExternalMemberRequest struct {
	SwarmID          string   `json:"swarm_id"`
	MemberName       string   `json:"member_name"`
	Role             string   `json:"role"`
	Agent            string   `json:"agent,omitempty"`
	CostTier         string   `json:"cost_tier,omitempty"`
	Model            string   `json:"model,omitempty"`
	Capabilities     []string `json:"capabilities,omitempty"`
	CapabilityTags   []string `json:"capability_tags,omitempty"`
	Permissions      []string `json:"permissions,omitempty"`
	Brief            string   `json:"brief,omitempty"`
	WakeMode         string   `json:"wake_mode,omitempty"`
	Peer             string   `json:"peer"`
	HostKind         string   `json:"host_kind,omitempty"`
	RemoteConvID     string   `json:"remote_conv_id,omitempty"`
	ForkSourceConvID string   `json:"fork_source_conv_id,omitempty"`
	ForkRootConvID   string   `json:"fork_root_conv_id,omitempty"`
	PublicID         string   `json:"public_id,omitempty"`
	CallID           string   `json:"call_id,omitempty"`
	TaskPrefix       string   `json:"task_prefix,omitempty"`
	Subscriptions    []string `json:"subscriptions,omitempty"`
	ActorRoleClass   string           `json:"actor_role_class,omitempty"`
	SessionToken     string           `json:"session_token,omitempty"`
	PactumPolicy     *pactum.Policy   `json:"pactum_policy,omitempty"`
	PactumApproval   *pactum.Approval `json:"pactum_approval,omitempty"`
}

// JoinExternalMemberResult returns the enrolled external member metadata and assigned identity.
type JoinExternalMemberResult struct {
	SwarmID         string            `json:"swarm_id"`
	Member          *MemberRecord     `json:"member"`
	PublicID        string            `json:"public_id"`
	ConvID          string            `json:"conv_id"`
	SessionToken    string            `json:"session_token,omitempty"`
	HostKind        string            `json:"host_kind,omitempty"`
	JoinedAt        time.Time         `json:"joined_at"`
	Agreement       *pactum.Agreement `json:"agreement,omitempty"`
	AgreementDigest string            `json:"agreement_digest,omitempty"`
}

// RemoteSwarmRPCRequest invokes a swarm control-plane method against an attached remote swarm.
type RemoteSwarmRPCRequest struct {
	SwarmID      string          `json:"swarm_id"`
	Method       string          `json:"method"`
	MemberName   string          `json:"member_name,omitempty"`
	ConvID       string          `json:"conv_id,omitempty"`
	SessionToken string          `json:"session_token,omitempty"`
	Params       json.RawMessage `json:"params,omitempty"`
}

// RemoteSwarmRPCResult carries the correlated response of a remote swarm RPC call.
type RemoteSwarmRPCResult struct {
	SwarmID  string          `json:"swarm_id,omitempty"`
	Method   string          `json:"method,omitempty"`
	OK       bool            `json:"ok"`
	Result   json.RawMessage `json:"result,omitempty"`
	Error    string          `json:"error,omitempty"`
	Spilled  bool            `json:"spilled,omitempty"`
	StreamID string          `json:"stream_id,omitempty"`
}

// MemberWakeNotification wakes an external member enrolled across hosts.
type MemberWakeNotification struct {
	Fari         bool   `json:"fari,omitempty"`
	SwarmID      string `json:"swarm_id"`
	MemberName   string `json:"member_name"`
	ConvID       string `json:"conv_id,omitempty"`
	Peer         string `json:"peer,omitempty"`
	HostKind     string `json:"host_kind,omitempty"`
	Seq          uint64 `json:"seq,omitempty"`
	Reason       string `json:"reason,omitempty"`
	ActionPrompt string `json:"action_prompt,omitempty"`
	Urgent       bool   `json:"urgent,omitempty"`
	SessionToken string `json:"session_token,omitempty"`
}

// RemoteControlBridge defines outbound Comlink remote swarm control-plane transport
// without introducing a dependency from internal/swarm onto internal/comlinkbridge.
type RemoteControlBridge interface {
	ListRemoteSwarms(ctx context.Context, peer string, req RemoteSwarmListRequest) (RemoteSwarmListResult, error)
	InitRemoteSwarm(ctx context.Context, peer string, req RemoteSwarmInitRequest) (RemoteSwarmInitResult, error)
	JoinRemoteSwarm(ctx context.Context, peer string, req JoinExternalMemberRequest) (JoinExternalMemberResult, error)
	CallRemoteSwarmRPC(ctx context.Context, peer string, req RemoteSwarmRPCRequest) (RemoteSwarmRPCResult, error)
	WakeRemoteMember(ctx context.Context, peer string, wake MemberWakeNotification) error
}

type remoteControlHolder struct {
	mu        sync.RWMutex
	bridge    RemoteControlBridge
	store     *RemoteAttachmentStore
	fariTasks map[string]*FariTaskGrant
}

var (
	remoteControlHooksMu sync.Mutex
	remoteControlHooks   = make(map[weak.Pointer[Manager]]*remoteControlHolder)
)

func getRemoteControlHolder(m *Manager, create bool) *remoteControlHolder {
	if m == nil {
		return nil
	}
	wp := weak.Make(m)
	remoteControlHooksMu.Lock()
	defer remoteControlHooksMu.Unlock()
	if h, ok := remoteControlHooks[wp]; ok {
		return h
	}
	if !create {
		return nil
	}
	h := &remoteControlHolder{}
	remoteControlHooks[wp] = h
	runtime.AddCleanup(m, func(key weak.Pointer[Manager]) {
		remoteControlHooksMu.Lock()
		delete(remoteControlHooks, key)
		remoteControlHooksMu.Unlock()
	}, wp)
	return h
}

// SetRemoteControlBridge attaches (or clears when nil) the RemoteControlBridge for m
// in a concurrency-safe side table cleaned up automatically when m is GC'd.
func (m *Manager) SetRemoteControlBridge(bridge RemoteControlBridge) {
	if m == nil {
		return
	}
	defer runtime.KeepAlive(m)
	h := getRemoteControlHolder(m, bridge != nil)
	if h == nil {
		return
	}
	h.mu.Lock()
	h.bridge = bridge
	h.mu.Unlock()
}

// RemoteControlBridge returns the currently attached RemoteControlBridge, if any.
func (m *Manager) RemoteControlBridge() RemoteControlBridge {
	if m == nil {
		return nil
	}
	defer runtime.KeepAlive(m)
	h := getRemoteControlHolder(m, false)
	if h == nil {
		return nil
	}
	h.mu.RLock()
	bridge := h.bridge
	h.mu.RUnlock()
	return bridge
}

// SetRemoteAttachmentStore installs a custom RemoteAttachmentStore on m.
func (m *Manager) SetRemoteAttachmentStore(store *RemoteAttachmentStore) {
	if m == nil {
		return
	}
	defer runtime.KeepAlive(m)
	h := getRemoteControlHolder(m, store != nil)
	if h == nil {
		return
	}
	h.mu.Lock()
	h.store = store
	h.mu.Unlock()
}

// RemoteAttachmentStore returns the attachment store bound to m, lazily opening
// remote_attachments.json inside m.dataDir when none was explicitly installed.
func (m *Manager) RemoteAttachmentStore() (*RemoteAttachmentStore, error) {
	if m == nil {
		return nil, errors.New("nil swarm manager")
	}
	defer runtime.KeepAlive(m)
	h := getRemoteControlHolder(m, true)
	h.mu.RLock()
	st := h.store
	h.mu.RUnlock()
	if st != nil {
		return st, nil
	}
	if strings.TrimSpace(m.dataDir) == "" {
		return nil, errors.New("swarm manager data_dir unavailable for remote attachment store")
	}
	opened, err := NewRemoteAttachmentStore(filepath.Join(m.dataDir, remoteAttachmentsFileName))
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	if h.store == nil {
		h.store = opened
	}
	st = h.store
	h.mu.Unlock()
	return st, nil
}

// ListSwarmsSummary returns lightweight metadata summaries filtered by req.
// It never exposes member transcripts, vault keys, or large artifacts.
func (m *Manager) ListSwarmsSummary(req RemoteSwarmListRequest) []SwarmSummary {
	if m == nil {
		return nil
	}
	all := m.ListSwarmSummaries()
	statusFilter := strings.ToLower(strings.TrimSpace(req.StatusFilter))
	parentFilter := strings.TrimSpace(req.ParentSwarmID)

	out := make([]SwarmSummary, 0, len(all))
	for _, s := range all {
		if statusFilter != "" {
			if strings.ToLower(strings.TrimSpace(s.Status)) != statusFilter {
				continue
			}
		} else if req.ActiveOnly && s.Status != SwarmStatusActive {
			continue
		}
		if parentFilter != "" && s.ParentSwarmID != parentFilter {
			continue
		}
		out = append(out, s)
		if req.Limit > 0 && len(out) >= req.Limit {
			break
		}
	}
	return out
}

// JoinExternalMember enrolls an external host/peer member into swarmID while strictly
// enforcing workers ∩ (reviewers ∪ deciders) = ∅ and CausalSoDGraph invariants.
func (m *Manager) JoinExternalMember(ctx context.Context, req JoinExternalMemberRequest) (*JoinExternalMemberResult, error) {
	if m == nil {
		return nil, errors.New("nil swarm manager")
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}

	swarmID := strings.TrimSpace(req.SwarmID)
	name := normalizeMemberName(req.MemberName)
	role := strings.ToLower(strings.TrimSpace(req.Role))
	peer := strings.TrimSpace(req.Peer)
	hostKind := strings.ToLower(strings.TrimSpace(req.HostKind))
	reqPubID := strings.TrimSpace(req.PublicID)
	if swarmID == "" {
		return nil, errors.New("swarm_id is required")
	}
	if name == "" || name == RoleCoordinator || name == "all" || strings.ContainsAny(name, " \t\n\r/@\\") {
		return nil, fmt.Errorf("invalid member_name %q", req.MemberName)
	}
	if peer == "" {
		return nil, errors.New("peer is required for external member join")
	}
	if reqPubID != "" && !validExternalActorID(reqPubID) {
		return nil, fmt.Errorf("invalid public_id %q", req.PublicID)
	}
	if !IsValidMemberRole(role) || !IsSpawnableMemberRole(role) {
		return nil, fmt.Errorf("role %q is not joinable by an external member", req.Role)
	}
	normPerms, err := NormalizeMemberPermissions(req.Permissions)
	if err != nil {
		return nil, err
	}
	actorClass, err := classifyExternalJoinRole(role, req.ActorRoleClass, normPerms)
	if err != nil {
		return nil, err
	}
	if err := validateExternalCapabilityTags(req.CapabilityTags, req.Capabilities, actorClass); err != nil {
		return nil, err
	}
	wakeMode := strings.ToLower(strings.TrimSpace(req.WakeMode))
	if wakeMode == "" {
		wakeMode = WakeModeMentions
	}
	if wakeMode != WakeModeMentions && wakeMode != WakeModeEvents && wakeMode != WakeModeAny {
		return nil, fmt.Errorf("invalid wake_mode %q", req.WakeMode)
	}

	ls, err := m.getLive(swarmID)
	if err != nil {
		return nil, err
	}
	if err := m.ensureVaultAndArtifacts(ls); err != nil {
		return nil, err
	}

	// Inspect any pre-existing vault key without mutating vault.enc prior to SoD & CanEnrollMember.
	existingVaultPub, hasVaultPub, err := ls.vault.PublicKey(name)
	if err != nil {
		return nil, fmt.Errorf("lookup vault identity for @%s: %w", name, err)
	}
	if hasVaultPub && reqPubID != "" && reqPubID != existingVaultPub.ID() {
		return nil, fmt.Errorf("%w: member @%s public_id %q does not match vaulted Ed25519 key %q", ErrRemoteControlSoDViolation, name, reqPubID, existingVaultPub.ID())
	}

	// Build CausalSoDGraph and lineage actors outside ls.mu to preserve lock hierarchy.
	sodMgr, err := m.BuildSwarmCausalSoD(swarmID)
	if err != nil {
		return nil, err
	}
	treeActors, _, _, linErr := m.CollectTreeLineageActorsAndEdges(swarmID, "")
	if linErr != nil {
		return nil, linErr
	}

	var (
		candidatePubID  string
		vaultPubID      string
		candPubKey      []byte
		pendingIdentity *nex.Identity
	)
	switch {
	case hasVaultPub:
		candidatePubID = existingVaultPub.ID()
		vaultPubID = existingVaultPub.ID()
		candPubKey = slices.Clone(existingVaultPub.Signing)
	case reqPubID != "":
		// Caller supplied an external identity; never mint a conflicting local vault key.
		candidatePubID = reqPubID
	default:
		genID, genErr := nex.NewIdentity()
		if genErr != nil {
			return nil, fmt.Errorf("generate identity for external member @%s: %w", name, genErr)
		}
		genPub, genErr := genID.Public()
		if genErr != nil {
			return nil, fmt.Errorf("derive public key for external member @%s: %w", name, genErr)
		}
		pendingIdentity = &genID
		candidatePubID = genPub.ID()
		candPubKey = slices.Clone(genPub.Signing)
	}
	convID := strings.TrimSpace(req.RemoteConvID)
	if convID == "" {
		convID = fmt.Sprintf("comlink-ext:%s:%s:%s", sanitizeName(peer), swarmID, name)
	}
	forkSource := strings.TrimSpace(req.ForkSourceConvID)
	forkRoot := strings.TrimSpace(req.ForkRootConvID)

	modelLabel := strings.TrimSpace(req.Model)
	modelFamily := inferModelFamily(modelLabel, "", modelLabel)

	capTags := mergeExternalCapabilityTags(req.CapabilityTags, req.Capabilities, actorClass, hostKind)

	cand := externalJoinCandidate{
		Name:             name,
		Role:             role,
		ActorClass:       actorClass,
		PublicID:         candidatePubID,
		VaultPublicID:    vaultPubID,
		PubKey:           candPubKey,
		ConvID:           convID,
		ForkSourceConvID: forkSource,
		ForkRootConvID:   forkRoot,
		ModelFamily:      modelFamily,
	}

	// Run SoD verification before acquiring write lock, then re-verify atomically under ls.mu.
	if err := validateExternalJoinSoD(ls, sodMgr, treeActors, cand, true); err != nil {
		return nil, err
	}

	ls.mu.Lock()
	if !ls.aggregate.Hydrated() {
		ls.mu.Unlock()
		return nil, fmt.Errorf("swarm %q is not hydrated", swarmID)
	}
	if st := ls.aggregate.Status(); st != SwarmStatusActive {
		ls.mu.Unlock()
		return nil, fmt.Errorf("swarm %q is not active (status=%s)", swarmID, st)
	}
	if err := ls.aggregate.CanEnrollMember(name); err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	if err := validateExternalJoinSoDLocked(ls, sodMgr, treeActors, cand); err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	if pendingIdentity != nil {
		existingPub, hasNow, pubErr := ls.vault.PublicKey(name)
		if pubErr != nil {
			ls.mu.Unlock()
			return nil, fmt.Errorf("lookup vault identity for @%s: %w", name, pubErr)
		}
		if hasNow {
			if existingPub.ID() != candidatePubID {
				ls.mu.Unlock()
				return nil, fmt.Errorf("%w: concurrent vault identity mismatch for @%s", ErrRemoteControlSoDViolation, name)
			}
		} else {
			vaultPub, putErr := ls.vault.PutIdentity(name, *pendingIdentity)
			if putErr != nil {
				ls.mu.Unlock()
				return nil, fmt.Errorf("persist identity for external member @%s: %w", name, putErr)
			}
			candidatePubID = vaultPub.ID()
		}
	}

	now := time.Now().UTC()
	resolvedSwarmID := nonEmpty(ls.aggregate.SwarmID(), swarmID)
	var parentSwarmID, parentTaskName string
	if lin := ls.aggregate.Lineage(); lin != nil {
		parentSwarmID = lin.ParentSwarmID
		parentTaskName = lin.ParentTaskName
	}
	rec := &MemberRecord{
		Name:             name,
		Role:             role,
		Agent:            strings.TrimSpace(req.Agent),
		CostTier:         strings.TrimSpace(req.CostTier),
		ModelRequested:   modelLabel,
		ModelLabel:       modelLabel,
		ModelFamily:      modelFamily,
		Permissions:      normPerms,
		CapabilityTags:   capTags,
		ConversationID:   convID,
		ForkSourceConvID: forkSource,
		ForkRootConvID:   forkRoot,
		PublicID:         candidatePubID,
		Transport:        TransportComlink,
		ComlinkPeer:      peer,
		ComlinkCallID:    strings.TrimSpace(req.CallID),
		WorkspaceMode:    WorkspaceInherit,
		State:            MemberStateWaiting,
		WakeMode:         wakeMode,
		Brief:            strings.TrimSpace(req.Brief),
		TaskPrefix:       sanitizeName(req.TaskPrefix),
		Subscriptions:    defaultMemberSubscriptions(req.Subscriptions...),
		CreatedAt:        now,
		LastActiveAt:     now,
	}
	enrolled, err := ls.aggregate.EnrollMember(rec, now)
	if err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	joinMeta := map[string]string{
		"role":            role,
		"actor_class":     actorClass,
		"peer":            peer,
		"host_kind":       hostKind,
		"public_id":       shortStr(candidatePubID, 16),
		"conversation_id": convID,
		"transport":       TransportComlink,
	}
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindSystem,
		Action:   "external_member_joined",
		Author:   RoleCoordinator,
		Mentions: []string{name},
		Text:     fmt.Sprintf("External member @%s joined swarm %s via peer %s (role=%s, class=%s, host_kind=%s)", name, resolvedSwarmID, peer, role, actorClass, nonEmpty(hostKind, "unknown")),
		Meta:     joinMeta,
	})
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkMember(name)
	eff := ls.takePostUnlockEffectsLocked()
	_ = ls.flushDirtyLocked()
	depth := ls.depth
	ls.mu.Unlock()

	m.runPostUnlockEffects(eff)
	m.addConvMembership(convID, ConvMembership{
		SwarmID:        resolvedSwarmID,
		MemberName:     name,
		Role:           role,
		Depth:          depth,
		ParentSwarmID:  parentSwarmID,
		ParentTaskName: parentTaskName,
	})

	return &JoinExternalMemberResult{
		SwarmID:      resolvedSwarmID,
		Member:       enrolled,
		PublicID:     candidatePubID,
		ConvID:       convID,
		SessionToken: req.SessionToken,
		HostKind:     hostKind,
		JoinedAt:     now,
	}, nil
}

// WakeExternalMember schedules a wake event for an attached or enrolled member on m.
func (m *Manager) WakeExternalMember(wake MemberWakeNotification) error {
	if m == nil {
		return errors.New("nil swarm manager")
	}
	swarmID := strings.TrimSpace(wake.SwarmID)
	if swarmID == "" {
		return errors.New("swarm_id is required")
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return err
	}
	memberName := normalizeMemberName(wake.MemberName)
	convID := strings.TrimSpace(wake.ConvID)

	ls.mu.RLock()
	var mem *MemberRecord
	if memberName != "" {
		mem = ls.aggregate.Member(memberName)
	}
	if mem == nil && convID != "" {
		for _, cand := range ls.aggregate.Members() {
			if cand != nil && cand.ConversationID == convID {
				mem = cand
				break
			}
		}
	}
	resolvedSwarmID := nonEmpty(ls.aggregate.SwarmID(), swarmID)
	var targetName, targetConv, modelEnum string
	if mem != nil {
		targetName = mem.Name
		targetConv = nonEmpty(mem.ConversationID, convID)
		modelEnum = mem.ModelEnum
	} else if memberName != "" && convID != "" {
		targetName = memberName
		targetConv = convID
	}
	ls.mu.RUnlock()

	if targetName == "" {
		return fmt.Errorf("member %q not found in swarm %s", wake.MemberName, resolvedSwarmID)
	}
	if m.waker == nil {
		return nil
	}
	m.waker.ScheduleEvent(wakeRequest{
		swarmID:      resolvedSwarmID,
		memberName:   targetName,
		convID:       targetConv,
		modelEnum:    modelEnum,
		seq:          wake.Seq,
		reason:       nonEmpty(strings.TrimSpace(wake.Reason), "remote_member_wake"),
		actionPrompt: strings.TrimSpace(wake.ActionPrompt),
		urgent:       wake.Urgent,
		urgentPeer:   strings.TrimSpace(wake.Peer) != "",
	})
	return nil
}

func validExternalActorID(s string) bool {
	if len(s) == 0 || len(s) > 256 || strings.TrimSpace(s) != s || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}

func validateExternalCapabilityTags(base, extras []string, actorClass string) error {
	want := capabilityTagSoDPrefix + actorClass
	for _, list := range [][]string{base, extras} {
		for _, raw := range list {
			tag := strings.ToLower(strings.TrimSpace(raw))
			if strings.HasPrefix(tag, capabilityTagSoDPrefix) && tag != want {
				return fmt.Errorf("%w: capability tag %q conflicts with actor class %q", ErrRemoteControlSoDViolation, raw, actorClass)
			}
		}
	}
	return nil
}

func classifyExternalJoinRole(role, rawClass string, perms []string) (string, error) {
	class := strings.ToLower(strings.TrimSpace(rawClass))
	if class == "witness" || class == "verifier" {
		class = ActorClassReviewer
	}
	switch class {
	case "", ActorClassWorker, ActorClassReviewer, ActorClassDecider:
	default:
		return "", fmt.Errorf("invalid actor_role_class %q (want worker, reviewer, or decider)", rawClass)
	}

	switch role {
	case RoleVerifier:
		if class != "" && class != ActorClassReviewer {
			return "", fmt.Errorf("%w: role %q requires reviewer actor class, got %q", ErrRemoteControlSoDViolation, role, class)
		}
		if len(perms) > 0 {
			return "", fmt.Errorf("%w: role %q cannot hold elevated permissions %v", ErrRemoteControlSoDViolation, role, perms)
		}
		return ActorClassReviewer, nil
	case RoleOperator:
		if class == ActorClassReviewer {
			return "", fmt.Errorf("%w: role %q cannot act as reviewer (use %q)", ErrRemoteControlSoDViolation, role, RoleVerifier)
		}
		if class == ActorClassWorker && slices.Contains(perms, PermitAssignWitnesses) {
			return "", fmt.Errorf("%w: role %q with %s permission cannot claim worker actor class", ErrRemoteControlSoDViolation, role, PermitAssignWitnesses)
		}
		if class == ActorClassDecider || slices.Contains(perms, PermitAssignWitnesses) {
			return ActorClassDecider, nil
		}
		return ActorClassWorker, nil
	default:
		if !IsWorkerLikeRole(role) {
			return "", fmt.Errorf("unsupported external join role %q", role)
		}
		if class != "" && class != ActorClassWorker {
			return "", fmt.Errorf("%w: worker-like role %q cannot assume %q privileges", ErrRemoteControlSoDViolation, role, class)
		}
		return ActorClassWorker, nil
	}
}

func mergeExternalCapabilityTags(base, extras []string, actorClass, hostKind string) []string {
	var out []string
	add := func(tag string) {
		tag = strings.TrimSpace(tag)
		if tag == "" || slices.Contains(out, tag) {
			return
		}
		out = append(out, tag)
	}
	for _, t := range base {
		add(t)
	}
	for _, t := range extras {
		add(t)
	}
	add(capabilityTagSoDPrefix + actorClass)
	if hostKind != "" {
		add(capabilityTagHostKindPrefix + hostKind)
	}
	return out
}

type externalJoinCandidate struct {
	Name             string
	Role             string
	ActorClass       string
	PublicID         string
	VaultPublicID    string
	PubKey           []byte
	ConvID           string
	ForkSourceConvID string
	ForkRootConvID   string
	ModelFamily      string
}

type sodActorSet struct {
	names     map[string]struct{}
	pubIDs    map[string]struct{}
	convIDs   map[string]struct{}
	forkRoots map[string]struct{}
	members   []*MemberRecord
}

func newSoDActorSet() *sodActorSet {
	return &sodActorSet{
		names:     make(map[string]struct{}),
		pubIDs:    make(map[string]struct{}),
		convIDs:   make(map[string]struct{}),
		forkRoots: make(map[string]struct{}),
	}
}

func (s *sodActorSet) addRef(ref string, byMember map[string]*MemberRecord) {
	trimmed := strings.TrimSpace(ref)
	if trimmed == "" {
		return
	}
	norm := normalizeMemberName(trimmed)
	if norm != "" {
		s.names[norm] = struct{}{}
	}
	s.pubIDs[trimmed] = struct{}{}
	s.convIDs[trimmed] = struct{}{}
	if mem := byMember[norm]; mem != nil {
		s.addMember(mem)
	}
	for _, mem := range byMember {
		if mem == nil {
			continue
		}
		if mem.PublicID == trimmed || mem.ConversationID == trimmed {
			s.addMember(mem)
		}
	}
}

func (s *sodActorSet) addMember(mem *MemberRecord) {
	if mem == nil {
		return
	}
	for _, seen := range s.members {
		if seen == mem {
			return
		}
	}
	s.members = append(s.members, mem)
	if mem.Name != "" {
		s.names[normalizeMemberName(mem.Name)] = struct{}{}
	}
	if mem.PublicID != "" {
		s.pubIDs[strings.TrimSpace(mem.PublicID)] = struct{}{}
	}
	if mem.ConversationID != "" {
		s.convIDs[strings.TrimSpace(mem.ConversationID)] = struct{}{}
	}
	if mem.ForkSourceConvID != "" {
		c := strings.TrimSpace(mem.ForkSourceConvID)
		s.convIDs[c] = struct{}{}
		s.forkRoots[c] = struct{}{}
	}
	if mem.ForkRootConvID != "" {
		r := strings.TrimSpace(mem.ForkRootConvID)
		s.convIDs[r] = struct{}{}
		s.forkRoots[r] = struct{}{}
	}
}

func (s *sodActorSet) addTreeActor(a nex.ActorIdentity) {
	if a.ID != "" {
		s.pubIDs[strings.TrimSpace(a.ID)] = struct{}{}
	}
	if a.ConvID != "" {
		s.convIDs[strings.TrimSpace(a.ConvID)] = struct{}{}
	}
	if a.ForkSourceConvID != "" {
		c := strings.TrimSpace(a.ForkSourceConvID)
		s.convIDs[c] = struct{}{}
		s.forkRoots[c] = struct{}{}
	}
	if a.ForkRootConvID != "" {
		r := strings.TrimSpace(a.ForkRootConvID)
		s.convIDs[r] = struct{}{}
		s.forkRoots[r] = struct{}{}
	}
}

func (s *sodActorSet) conflictWith(cand externalJoinCandidate) (string, bool) {
	if _, ok := s.names[cand.Name]; ok && cand.Name != "" {
		return fmt.Sprintf("member_name %q already holds a conflicting role", cand.Name), true
	}
	for _, pub := range []string{cand.PublicID, cand.VaultPublicID} {
		if pub != "" {
			if _, ok := s.pubIDs[pub]; ok {
				return fmt.Sprintf("public_id %s already holds a conflicting role", shortStr(pub, 16)), true
			}
		}
	}
	for _, cid := range []string{cand.ConvID, cand.ForkSourceConvID, cand.ForkRootConvID} {
		if cid == "" {
			continue
		}
		if _, ok := s.convIDs[cid]; ok {
			return fmt.Sprintf("conversation lineage %q already holds a conflicting role", cid), true
		}
		if _, ok := s.forkRoots[cid]; ok {
			return fmt.Sprintf("fork lineage %q shares root with a conflicting role", cid), true
		}
	}
	return "", false
}

func memberHasDeciderMarker(mem *MemberRecord, snap *SwarmSnapshot) bool {
	if mem == nil {
		return false
	}
	if mem.Role == RoleCoordinator {
		return true
	}
	if slices.Contains(mem.CapabilityTags, capabilityTagSoDPrefix+ActorClassDecider) || slices.Contains(mem.Permissions, PermitAssignWitnesses) {
		return true
	}
	if snap != nil {
		for _, a := range snap.Accords {
			if a == nil {
				continue
			}
			if slices.Contains(a.Voters, mem.Name) ||
				slices.Contains(a.SubcommitteeMembers, mem.Name) ||
				slices.ContainsFunc(a.Ballots, func(b AccordBallotRecord) bool { return b.Voter == mem.Name }) ||
				slices.ContainsFunc(a.Vetoes, func(v AccordVetoRecord) bool { return v.Voter == mem.Name }) {
				return true
			}
		}
	}
	return false
}

func isExistingWorkerMember(mem *MemberRecord) bool {
	if mem == nil || !IsWorkerLikeRole(mem.Role) {
		return false
	}
	if mem.Role != RoleOperator {
		return true
	}
	if slices.Contains(mem.CapabilityTags, capabilityTagSoDPrefix+ActorClassWorker) {
		return true
	}
	return !slices.Contains(mem.CapabilityTags, capabilityTagSoDPrefix+ActorClassDecider) &&
		!slices.Contains(mem.Permissions, PermitAssignWitnesses)
}

func validateExternalJoinSoD(ls *liveSwarm, sodMgr *V3CausalSoDManager, treeActors []nex.ActorIdentity, cand externalJoinCandidate, acquireRLock bool) error {
	if ls == nil {
		return errors.New("nil live swarm")
	}
	if acquireRLock {
		ls.mu.RLock()
		defer ls.mu.RUnlock()
	}
	return validateExternalJoinSoDLocked(ls, sodMgr, treeActors, cand)
}

func validateExternalJoinSoDLocked(ls *liveSwarm, sodMgr *V3CausalSoDManager, treeActors []nex.ActorIdentity, cand externalJoinCandidate) error {
	if !ls.aggregate.Hydrated() {
		return fmt.Errorf("swarm %q is not hydrated", ls.swarmID)
	}
	snap := ls.snapshotLocked()
	workers := newSoDActorSet()
	reviewers := newSoDActorSet()
	deciders := newSoDActorSet()
	restrictedFromReviewer := newSoDActorSet()

	for _, mem := range snap.Members {
		if mem == nil {
			continue
		}
		if mem.Role == RoleCoordinator {
			deciders.addMember(mem)
			restrictedFromReviewer.addMember(mem)
		}
		if mem.Role == RoleVerifier || slices.Contains(mem.CapabilityTags, capabilityTagSoDPrefix+ActorClassReviewer) {
			reviewers.addMember(mem)
		}
		if memberHasDeciderMarker(mem, snap) {
			deciders.addMember(mem)
		}
		if isExistingWorkerMember(mem) {
			workers.addMember(mem)
		}
		if IsWorkerLikeRole(mem.Role) || IsAttenuatedSubRole(mem.Role) {
			restrictedFromReviewer.addMember(mem)
		}
		// Prevent duplicate active identities across distinct member names regardless of role.
		if mem.State != MemberStateKilled && mem.Name != cand.Name {
			if cand.PublicID != "" && mem.PublicID == cand.PublicID {
				return fmt.Errorf("%w: public_id %s is already bound to member @%s", ErrRemoteControlSoDViolation, shortStr(cand.PublicID, 16), mem.Name)
			}
			if cand.ConvID != "" && mem.ConversationID == cand.ConvID {
				return fmt.Errorf("%w: conversation_id %q is already bound to member @%s", ErrRemoteControlSoDViolation, cand.ConvID, mem.Name)
			}
		}
	}

	var stageIDs []string
	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t == nil {
			continue
		}
		stageID := nonEmpty(t.CausalStageID, t.Name)
		if t.Assignee != "" {
			workers.addRef(t.Assignee, snap.Members)
			restrictedFromReviewer.addRef(t.Assignee, snap.Members)
		}
		for _, wn := range t.RequiredWitnesses {
			reviewers.addRef(wn, snap.Members)
		}
		for _, rv := range t.Reviews {
			reviewers.addRef(rv.Witness, snap.Members)
			reviewers.addRef(rv.WitnessID, snap.Members)
		}
		if t.Assignee != "" || len(t.Reviews) > 0 || t.CausalStageID != "" {
			stageIDs = append(stageIDs, stageID)
		}
	}

	for _, a := range snap.Accords {
		if a == nil {
			continue
		}
		for _, v := range a.Voters {
			deciders.addRef(v, snap.Members)
		}
		for _, sm := range a.SubcommitteeMembers {
			deciders.addRef(sm, snap.Members)
		}
		for _, b := range a.Ballots {
			deciders.addRef(b.Voter, snap.Members)
		}
		for _, vt := range a.Vetoes {
			deciders.addRef(vt.Voter, snap.Members)
		}
	}

	if snap.Lineage != nil {
		for _, aw := range snap.Lineage.AncestorWitnessIDs {
			reviewers.addRef(aw, snap.Members)
		}
	}
	for _, ta := range treeActors {
		if ta.IsCoordinator {
			deciders.addTreeActor(ta)
			restrictedFromReviewer.addTreeActor(ta)
		}
	}

	if cand.ActorClass == ActorClassReviewer && (cand.ForkSourceConvID != "" || cand.ForkRootConvID != "") {
		return fmt.Errorf("%w: reviewer @%s cannot use fork lineage (verifiers must remain unforked)", ErrRemoteControlSoDViolation, cand.Name)
	}

	if (cand.ActorClass == ActorClassWorker || IsWorkerLikeRole(cand.Role)) && ls.isBlockedAncestorWitnessLocked(cand.ConvID, cand.PublicID) {
		return fmt.Errorf("%w: ancestor witness cannot join as worker", ErrRemoteControlSoDViolation)
	}
	if (cand.ActorClass == ActorClassWorker || IsWorkerLikeRole(cand.Role)) && (ls.depth > 0 || (snap.Lineage != nil && snap.Lineage.ParentSwarmID != "")) {
		if ls.isBlockedAncestorWitnessLocked(cand.ForkSourceConvID, cand.VaultPublicID) ||
			ls.isBlockedAncestorWitnessLocked(cand.ForkRootConvID, "") {
			return fmt.Errorf("%w: ancestor witness fork lineage cannot join as worker", ErrRemoteControlSoDViolation)
		}
	}

	var opposite []*sodActorSet
	switch cand.ActorClass {
	case ActorClassWorker:
		opposite = []*sodActorSet{reviewers, deciders}
	case ActorClassReviewer:
		opposite = []*sodActorSet{workers, restrictedFromReviewer}
	default:
		// ActorClassDecider (RoleOperator) is also a dispatchable/attenuated role and cannot overlap workers or reviewers.
		opposite = []*sodActorSet{workers, reviewers}
	}

	for _, set := range opposite {
		if reason, hit := set.conflictWith(cand); hit {
			return fmt.Errorf("%w: %s (workers ∩ (reviewers ∪ deciders) must remain empty)", ErrRemoteControlSoDViolation, reason)
		}
	}

	if cand.ActorClass == ActorClassReviewer {
		if !ls.isCrossTreeWitnessDisjointLocked(cand.Name, cand.PublicID, cand.ConvID, nil) {
			return fmt.Errorf("%w: reviewer @%s shares ancestor or cross-tree lineage", ErrRemoteControlSoDViolation, cand.Name)
		}
		for _, wm := range workers.members {
			if !ls.isCrossTreeWitnessDisjointLocked(cand.Name, cand.PublicID, cand.ConvID, wm) {
				return fmt.Errorf("%w: reviewer @%s shares cross-tree or fork lineage with worker @%s", ErrRemoteControlSoDViolation, cand.Name, wm.Name)
			}
			if !ls.isCrossTreeWitnessDisjointLocked(cand.Name, cand.PublicID, cand.ForkSourceConvID, wm) {
				return fmt.Errorf("%w: reviewer @%s fork source %q overlaps worker @%s", ErrRemoteControlSoDViolation, cand.Name, cand.ForkSourceConvID, wm.Name)
			}
			if !ls.isCrossTreeWitnessDisjointLocked(cand.Name, cand.PublicID, cand.ForkRootConvID, wm) {
				return fmt.Errorf("%w: reviewer @%s fork root %q overlaps worker @%s", ErrRemoteControlSoDViolation, cand.Name, cand.ForkRootConvID, wm.Name)
			}
		}
	} else if cand.ActorClass == ActorClassWorker || IsWorkerLikeRole(cand.Role) {
		candMem := &MemberRecord{
			Name:             cand.Name,
			Role:             cand.Role,
			ConversationID:   cand.ConvID,
			ForkSourceConvID: cand.ForkSourceConvID,
			ForkRootConvID:   cand.ForkRootConvID,
			PublicID:         cand.PublicID,
		}
		for _, rm := range reviewers.members {
			if !ls.isCrossTreeWitnessDisjointLocked(rm.Name, rm.PublicID, rm.ConversationID, candMem) {
				return fmt.Errorf("%w: worker @%s shares fork/tree lineage with reviewer @%s", ErrRemoteControlSoDViolation, cand.Name, rm.Name)
			}
		}
	}

	if sodMgr == nil {
		return nil
	}
	if err := ensureSnapMembersInSoDMgr(ls, sodMgr, snap); err != nil {
		return fmt.Errorf("%w: %v", ErrRemoteControlSoDViolation, err)
	}
	candActor := nex.ActorIdentity{
		ID:               cand.PublicID,
		PubKey:           slices.Clone(cand.PubKey),
		ModelFamily:      cand.ModelFamily,
		ConvID:           cand.ConvID,
		ForkSourceConvID: cand.ForkSourceConvID,
		ForkRootConvID:   cand.ForkRootConvID,
	}
	if err := sodMgr.EnsureActor(candActor); err != nil {
		return fmt.Errorf("%w: %v", ErrRemoteControlSoDViolation, err)
	}

	for _, set := range opposite {
		for pubID := range set.pubIDs {
			if sodMgr.AreForkTainted(cand.PublicID, pubID) {
				return fmt.Errorf("%w: actor %s is fork-tainted with conflicting actor %s in CausalSoDGraph", ErrRemoteControlSoDViolation, shortStr(cand.PublicID, 16), shortStr(pubID, 16))
			}
		}
	}

	// Probe stage admission in CausalSoDGraph for causal/transitive SoD enforcement.
	if err := ensureSwarmStagesForSoDProbe(sodMgr, snap); err != nil {
		return fmt.Errorf("%w: %v", ErrRemoteControlSoDViolation, err)
	}
	for _, stageID := range stageIDs {
		if !sodMgr.HasStage(stageID) {
			continue
		}
		switch cand.ActorClass {
		case ActorClassReviewer:
			if err := sodMgr.AdmitReviewer(stageID, cand.PublicID); err != nil {
				return fmt.Errorf("%w: CausalSoDGraph rejected reviewer on stage %q: %v", ErrRemoteControlSoDViolation, stageID, err)
			}
		case ActorClassDecider:
			if err := sodMgr.AdmitDecider(stageID, cand.PublicID); err != nil {
				return fmt.Errorf("%w: CausalSoDGraph rejected decider on stage %q: %v", ErrRemoteControlSoDViolation, stageID, err)
			}
		}
	}
	return nil
}

func ensureSnapMembersInSoDMgr(ls *liveSwarm, sodMgr *V3CausalSoDManager, snap *SwarmSnapshot) error {
	if sodMgr == nil || snap == nil {
		return nil
	}
	isRoot := snap.Lineage == nil || strings.TrimSpace(snap.Lineage.ParentSwarmID) == ""
	names := make([]string, 0, len(snap.Members))
	for n := range snap.Members {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		mem := snap.Members[n]
		if mem == nil {
			continue
		}
		isCoord := isRoot && mem.Role == RoleCoordinator
		if mv := ls.memberVaultLocked(mem.Name); mv != nil {
			if pub, ok, err := mv.PublicKey(mem.Name); err == nil && ok {
				if _, regErr := sodMgr.RegisterMember(mem, pub, isCoord); regErr != nil {
					return regErr
				}
				continue
			}
		}
		pid := strings.TrimSpace(mem.PublicID)
		if pid == "" {
			continue
		}
		if err := sodMgr.EnsureActor(nex.ActorIdentity{
			ID:               pid,
			ModelFamily:      resolveMemberModelFamily(mem),
			ConvID:           strings.TrimSpace(mem.ConversationID),
			ForkSourceConvID: strings.TrimSpace(mem.ForkSourceConvID),
			ForkRootConvID:   strings.TrimSpace(mem.ForkRootConvID),
			IsCoordinator:    isCoord,
		}); err != nil {
			return err
		}
	}
	return nil
}

func ensureSwarmStagesForSoDProbe(sodMgr *V3CausalSoDManager, snap *SwarmSnapshot) error {
	if sodMgr == nil || snap == nil {
		return nil
	}
	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t == nil {
			continue
		}
		stageID := nonEmpty(t.CausalStageID, t.Name)
		if sodMgr.HasStage(stageID) {
			continue
		}
		workerID := ""
		if am := snap.Members[t.Assignee]; am != nil {
			workerID = am.PublicID
		}
		if workerID == "" {
			continue
		}
		if err := sodMgr.EnsureStage(nex.StageArtifactEvent{
			StageID:    stageID,
			Generation: max(int(t.Generation), 1),
			WorkerID:   workerID,
		}); err != nil {
			return err
		}
	}
	return nil
}

// RemoteAttachment identifies a persisted binding from a local conversation and
// local swarm slot to an external peer swarm membership.
type RemoteAttachment struct {
	LocalConvID   string    `json:"local_conv_id"`
	SwarmID       string    `json:"swarm_id"`
	Peer          string    `json:"peer"`
	RemoteSwarmID string    `json:"remote_swarm_id"`
	MemberName    string    `json:"member_name"`
	Role          string    `json:"role"`
	SessionToken  string    `json:"session_token"`
	HostKind      string    `json:"host_kind,omitempty"`
	UpdatedAt     time.Time `json:"updated_at,omitempty"`
}

type remoteAttachmentDisk struct {
	Version     int                                    `json:"version"`
	Attachments map[string]map[string]RemoteAttachment `json:"attachments"`
}

// RemoteAttachmentStore persists (localConvID, swarmID) -> RemoteAttachment mappings
// atomically using private 0600 file permissions and symlink-safe renames.
type RemoteAttachmentStore struct {
	mu      sync.RWMutex
	path    string
	seq     atomic.Uint64
	entries map[string]map[string]RemoteAttachment
}

// NewRemoteAttachmentStore loads or initializes a RemoteAttachmentStore at path.
func NewRemoteAttachmentStore(path string) (*RemoteAttachmentStore, error) {
	cleaned := filepath.Clean(strings.TrimSpace(path))
	if cleaned == "" || cleaned == "." {
		return nil, errors.New("remote attachment store path is required")
	}
	st := &RemoteAttachmentStore{
		path:    cleaned,
		entries: make(map[string]map[string]RemoteAttachment),
	}
	if err := st.loadLocked(); err != nil {
		return nil, err
	}
	return st, nil
}

// Path returns the configured backing file path of the attachment store.
func (s *RemoteAttachmentStore) Path() string {
	if s == nil {
		return ""
	}
	return s.path
}

// Set stores or updates a RemoteAttachment keyed by (att.LocalConvID, att.SwarmID)
// and atomically persists the store with mode 0600.
func (s *RemoteAttachmentStore) Set(att RemoteAttachment) error {
	if s == nil {
		return errors.New("nil remote attachment store")
	}
	norm, err := normalizeAttachment(att)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.entries[norm.LocalConvID] == nil {
		s.entries[norm.LocalConvID] = make(map[string]RemoteAttachment)
	}
	prev, hadPrev := s.entries[norm.LocalConvID][norm.SwarmID]
	s.entries[norm.LocalConvID][norm.SwarmID] = norm
	if err := s.persistLocked(); err != nil {
		if hadPrev {
			s.entries[norm.LocalConvID][norm.SwarmID] = prev
		} else {
			delete(s.entries[norm.LocalConvID], norm.SwarmID)
			if len(s.entries[norm.LocalConvID]) == 0 {
				delete(s.entries, norm.LocalConvID)
			}
		}
		return err
	}
	return nil
}

// Get retrieves the attachment for (localConvID, swarmID).
func (s *RemoteAttachmentStore) Get(localConvID, swarmID string) (RemoteAttachment, bool) {
	if s == nil {
		return RemoteAttachment{}, false
	}
	conv := strings.TrimSpace(localConvID)
	sid := strings.TrimSpace(swarmID)
	s.mu.RLock()
	defer s.mu.RUnlock()
	bySwarm := s.entries[conv]
	if bySwarm == nil {
		return RemoteAttachment{}, false
	}
	att, ok := bySwarm[sid]
	return att, ok
}

// FindByRemote locates a local attachment matching a remote peer, remote swarm ID,
// and normalized member name deterministically.
func (s *RemoteAttachmentStore) FindByRemote(peer, remoteSwarmID, memberName string) (RemoteAttachment, bool) {
	if s == nil {
		return RemoteAttachment{}, false
	}
	p := strings.TrimSpace(peer)
	rsid := strings.TrimSpace(remoteSwarmID)
	mem := normalizeMemberName(memberName)
	s.mu.RLock()
	defer s.mu.RUnlock()
	var best RemoteAttachment
	found := false
	for _, bySwarm := range s.entries {
		for _, att := range bySwarm {
			if (p == "" || att.Peer == p) &&
				att.RemoteSwarmID == rsid &&
				normalizeMemberName(att.MemberName) == mem {
				if !found || att.UpdatedAt.After(best.UpdatedAt) ||
					(att.UpdatedAt.Equal(best.UpdatedAt) && (att.LocalConvID < best.LocalConvID || (att.LocalConvID == best.LocalConvID && att.SwarmID < best.SwarmID))) {
					best = att
					found = true
				}
			}
		}
	}
	return best, found
}

// ListByConv returns all remote attachments associated with localConvID, sorted by SwarmID.
func (s *RemoteAttachmentStore) ListByConv(localConvID string) []RemoteAttachment {
	if s == nil {
		return nil
	}
	conv := strings.TrimSpace(localConvID)
	s.mu.RLock()
	defer s.mu.RUnlock()
	bySwarm := s.entries[conv]
	if len(bySwarm) == 0 {
		return nil
	}
	out := make([]RemoteAttachment, 0, len(bySwarm))
	for _, att := range bySwarm {
		out = append(out, att)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].SwarmID < out[j].SwarmID })
	return out
}

// List returns all stored remote attachments sorted deterministically.
func (s *RemoteAttachmentStore) List() []RemoteAttachment {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []RemoteAttachment
	for _, bySwarm := range s.entries {
		for _, att := range bySwarm {
			out = append(out, att)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].LocalConvID != out[j].LocalConvID {
			return out[i].LocalConvID < out[j].LocalConvID
		}
		return out[i].SwarmID < out[j].SwarmID
	})
	return out
}

// Delete removes the attachment for (localConvID, swarmID) and persists the change.
func (s *RemoteAttachmentStore) Delete(localConvID, swarmID string) error {
	if s == nil {
		return errors.New("nil remote attachment store")
	}
	conv := strings.TrimSpace(localConvID)
	sid := strings.TrimSpace(swarmID)
	s.mu.Lock()
	defer s.mu.Unlock()
	bySwarm := s.entries[conv]
	if bySwarm == nil {
		return ErrRemoteAttachmentNotFound
	}
	prev, ok := bySwarm[sid]
	if !ok {
		return ErrRemoteAttachmentNotFound
	}
	delete(bySwarm, sid)
	if len(bySwarm) == 0 {
		delete(s.entries, conv)
	}
	if err := s.persistLocked(); err != nil {
		if s.entries[conv] == nil {
			s.entries[conv] = make(map[string]RemoteAttachment)
		}
		s.entries[conv][sid] = prev
		return err
	}
	return nil
}

func normalizeAttachment(att RemoteAttachment) (RemoteAttachment, error) {
	norm := RemoteAttachment{
		LocalConvID:   strings.TrimSpace(att.LocalConvID),
		SwarmID:       strings.TrimSpace(att.SwarmID),
		Peer:          strings.TrimSpace(att.Peer),
		RemoteSwarmID: strings.TrimSpace(att.RemoteSwarmID),
		MemberName:    normalizeMemberName(att.MemberName),
		Role:          strings.ToLower(strings.TrimSpace(att.Role)),
		SessionToken:  strings.TrimSpace(att.SessionToken),
		HostKind:      strings.ToLower(strings.TrimSpace(att.HostKind)),
		UpdatedAt:     att.UpdatedAt,
	}
	switch {
	case norm.LocalConvID == "":
		return RemoteAttachment{}, errors.New("remote attachment local_conv_id is required")
	case norm.SwarmID == "":
		return RemoteAttachment{}, errors.New("remote attachment swarm_id is required")
	case norm.Peer == "":
		return RemoteAttachment{}, errors.New("remote attachment peer is required")
	case norm.RemoteSwarmID == "":
		return RemoteAttachment{}, errors.New("remote attachment remote_swarm_id is required")
	case norm.MemberName == "":
		return RemoteAttachment{}, errors.New("remote attachment member_name is required")
	case norm.Role == "":
		return RemoteAttachment{}, errors.New("remote attachment role is required")
	}
	if norm.UpdatedAt.IsZero() {
		norm.UpdatedAt = time.Now().UTC()
	}
	return norm, nil
}

func (s *RemoteAttachmentStore) loadLocked() error {
	info, err := os.Lstat(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing symlink remote attachment store %s", s.path)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("non-regular remote attachment store %s", s.path)
	}
	raw, err := os.ReadFile(s.path)
	if err != nil {
		return err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil
	}
	var disk remoteAttachmentDisk
	if err := json.Unmarshal(raw, &disk); err != nil {
		return fmt.Errorf("parse remote attachment store %s: %w", s.path, err)
	}
	if disk.Attachments == nil {
		return nil
	}
	for conv, bySwarm := range disk.Attachments {
		if len(bySwarm) == 0 {
			continue
		}
		dst := make(map[string]RemoteAttachment, len(bySwarm))
		for sid, att := range bySwarm {
			if att.LocalConvID == "" {
				att.LocalConvID = conv
			}
			if att.SwarmID == "" {
				att.SwarmID = sid
			}
			norm, err := normalizeAttachment(att)
			if err != nil {
				return fmt.Errorf("corrupt attachment entry (%q,%q): %w", conv, sid, err)
			}
			dst[norm.SwarmID] = norm
		}
		s.entries[conv] = dst
	}
	return nil
}

func (s *RemoteAttachmentStore) persistLocked() error {
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if info, err := os.Lstat(s.path); err == nil && info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing symlink remote attachment store %s", s.path)
	}
	payload := remoteAttachmentDisk{
		Version:     remoteAttachmentsVersion,
		Attachments: s.entries,
	}
	raw, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	tmp := fmt.Sprintf("%s.tmp.%d.%d", s.path, os.Getpid(), s.seq.Add(1))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	writeErr := func() error {
		if err := f.Chmod(0o600); err != nil {
			return err
		}
		if _, err := f.Write(raw); err != nil {
			return err
		}
		if err := f.Sync(); err != nil {
			return err
		}
		return f.Close()
	}()
	if writeErr != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return writeErr
	}
	if err := os.Rename(tmp, s.path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Chmod(s.path, 0o600)
}
