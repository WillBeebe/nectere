package comlinkbridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v2/nex"
)

const defaultChildCompletionPollInterval = 200 * time.Millisecond

// InboundDaemonOptions configures how InboundDaemonHandler binds Comlink v2
// protocol frames onto a local *swarm.Manager and optional git/task handlers.
type InboundDaemonOptions struct {
	DataDir                string
	DefaultGitDir          string
	GitRemote              string
	PermissionPolicy       string
	MaxTransferBytes       int64
	CompletionPollInterval time.Duration // <= 0 uses 200ms; < 0 disables background watcher
	Clock                  func() time.Time

	// AllowedRootAuthorityPubs optionally maps a verified 128-char peer number to
	// the expected 64-hex Ed25519 root swarm authority public ID (distinct from
	// NECTERE_COMLINK_ALLOWED_PARENTS's host_hello transport daemon key pin, since
	// each swarm generates its own coordinator keypair in vault.enc).
	AllowedRootAuthorityPubs map[string]string

	// ChildCoordinatorIdentityFn optionally supplies the Ed25519 identity for a
	// delegated remote child swarm coordinator when it differs from this daemon's
	// own DaemonIdentity.
	ChildCoordinatorIdentityFn func(grant swarm.DelegationGrant) *nex.Identity

	// RepoDirForSwarmFn optionally resolves the local git repository/worktree
	// directory for hybrid code sync on dispatch or return.
	RepoDirForSwarmFn func(swarmID, parentTaskName, childSwarmID, repoFingerprint string) string

	OnInboundTaskDispatch      func(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error
	OnInboundReviewRequest     func(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error
	OnInboundAccordVoteRequest func(ctx context.Context, meta InboundMessageContext, swarmID, memberName, gateID string, payload json.RawMessage) error
	OnInboundBoardDelta        func(ctx context.Context, meta InboundMessageContext, swarmID string, deltaRaw json.RawMessage) error
	OnRemoteArtifactReceived   func(ctx context.Context, peerNumber, transferID, kind, sha256Hex string, data []byte)
}

// RemoteChildDispatchPayload is the optional structured wrapper carried in
// remoteOpMessage.DelegationGrantRaw. Raw swarm.DelegationGrant JSON is also
// accepted directly for backward compatibility.
type RemoteChildDispatchPayload struct {
	Grant              *swarm.DelegationGrant  `json:"grant,omitempty"`
	GrantChain         []swarm.DelegationGrant `json:"grant_chain,omitempty"`
	RootAuthorityPub   *nex.Public             `json:"root_authority_pub,omitempty"`
	Title              string                  `json:"title,omitempty"`
	GoalPurpose        string                  `json:"goal_purpose,omitempty"`
	Constraints        string                  `json:"constraints,omitempty"`
	PermissionPolicy   string                  `json:"permission_policy,omitempty"`
	AutoSettle         bool                    `json:"auto_settle,omitempty"`
	AutoDispatch       *bool                   `json:"auto_dispatch,omitempty"`
	WorkspaceURIs      []string                `json:"workspace_uris,omitempty"`
	CoordinatorConvID  string                  `json:"coordinator_conversation_id,omitempty"`
	AncestorWitnessIDs []string                `json:"ancestor_witness_ids,omitempty"`
	RepoDir            string                  `json:"repo_dir,omitempty"`
}

// InboundDaemonHandler wires concrete *swarm.Manager nested child swarms,
// DelegationGrant + GrantChain verification, anti-replay nonces, typed
// blackboard seed/promote, RemoteChildProofArchive streaming, hybrid code sync,
// and HostCapacity.TokenUsage budget forwarding onto a FederationBridge.
type InboundDaemonHandler struct {
	swarms           *swarm.Manager
	fed              *FederationBridge
	opts             InboundDaemonOptions
	maxTransferBytes int64
	gitRemote        string
	clock            func() time.Time

	mu              sync.Mutex
	seenLocalNonces map[string]time.Time
	localChildren   map[string]*RemoteChildRecord
	returning       map[string]bool
	watchCancel     context.CancelFunc
	watchWG         sync.WaitGroup
	closed          bool
}

// NewInboundDaemonHandler constructs an InboundDaemonHandler wired to swarms and fed.
// Call AttachToFederation (or AttachInboundDaemonHandler on a *Bridge) to bind hooks
// and start the terminal child completion watcher.
func NewInboundDaemonHandler(swarms *swarm.Manager, fed *FederationBridge, opts InboundDaemonOptions) (*InboundDaemonHandler, error) {
	if swarms == nil {
		return nil, errors.New("comlinkbridge: swarm.Manager is required for InboundDaemonHandler")
	}
	maxXfer := opts.MaxTransferBytes
	if maxXfer <= 0 {
		if fed != nil && fed.maxTransferBytes > 0 {
			maxXfer = fed.maxTransferBytes
		} else {
			maxXfer = MaxTransferBytesFromEnv()
		}
	}
	gitRemote := strings.TrimSpace(opts.GitRemote)
	clock := opts.Clock
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}
	h := &InboundDaemonHandler{
		swarms:           swarms,
		fed:              fed,
		opts:             opts,
		maxTransferBytes: maxXfer,
		gitRemote:        gitRemote,
		clock:            clock,
		seenLocalNonces:  make(map[string]time.Time),
		localChildren:    make(map[string]*RemoteChildRecord),
		returning:        make(map[string]bool),
	}
	if fed != nil && strings.TrimSpace(opts.DataDir) != "" && fed.statePath == "" {
		if err := fed.SetStateDir(opts.DataDir); err != nil {
			return nil, fmt.Errorf("configure federation state dir: %w", err)
		}
	}
	return h, nil
}

// AttachInboundDaemonHandler creates (or reuses) an InboundDaemonHandler, attaches its
// concrete FederationHooks + LocalCapacityProvider onto b.Federation, binds b.Federation
// onto swarms, and starts the terminal remote child watcher.
func AttachInboundDaemonHandler(b *Bridge, swarms *swarm.Manager, opts InboundDaemonOptions) (*InboundDaemonHandler, error) {
	if b == nil || b.Federation == nil {
		return nil, errors.New("comlinkbridge: non-nil Bridge with Federation is required")
	}
	h, err := NewInboundDaemonHandler(swarms, b.Federation, opts)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	if b.DaemonHandler != nil {
		b.DaemonHandler.Close()
	}
	b.DaemonHandler = h
	b.mu.Unlock()

	swarms.SetFederationDispatcher(b.Federation)
	swarms.SetWorkspaceMeshDispatcher(b.Federation)
	h.AttachToFederation(b.ctx)
	return h, nil
}

// AttachToFederation installs FederationHooks + LocalCapacityProvider onto h.fed
// and starts the terminal remote child proof return watcher.
func (h *InboundDaemonHandler) AttachToFederation(ctx context.Context) {
	if h == nil || h.fed == nil {
		return
	}
	h.fed.SetInboundHooks(h.FederationHooks())
	h.fed.SetLocalCapacityProvider(h.LocalCapacity)
	h.StartWatcher(ctx)
}

// StartWatcher launches the background watcher that streams RemoteChildProofArchive
// + child_rollup_return back to the parent peer when an inbound remote child swarm
// reaches a terminal status (completed / cancelled / pruned).
func (h *InboundDaemonHandler) StartWatcher(parent context.Context) {
	if h == nil || h.opts.CompletionPollInterval < 0 {
		return
	}
	interval := h.opts.CompletionPollInterval
	if interval == 0 {
		interval = defaultChildCompletionPollInterval
	}
	if parent == nil {
		parent = context.Background()
	}
	h.mu.Lock()
	if h.closed || h.watchCancel != nil {
		h.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(parent)
	h.watchCancel = cancel
	h.mu.Unlock()

	h.watchWG.Add(1)
	go func() {
		defer h.watchWG.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				h.pollCompletedInboundChildren(ctx)
			}
		}
	}()
}

// Close stops the background completion watcher cleanly.
func (h *InboundDaemonHandler) Close() {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.closed = true
	cancel := h.watchCancel
	h.watchCancel = nil
	h.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	h.watchWG.Wait()
}

// FederationHooks returns the complete FederationHooks struct wired to h.
func (h *InboundDaemonHandler) FederationHooks() FederationHooks {
	return FederationHooks{
		OnTaskDispatch:       h.HandleTaskDispatch,
		OnReviewRequest:      h.HandleReviewRequest,
		OnChildSwarmDispatch: h.HandleChildSwarmDispatch,
		OnChildSwarmPrune:    h.HandleChildSwarmPrune,
		OnChildRollupReturn:  h.HandleChildRollupReturn,
		OnBlackboardPromote:  h.HandleBlackboardPromote,
		OnAccordVoteRequest:  h.HandleAccordVoteRequest,
		OnAccordVoteSubmit:   h.HandleAccordVoteSubmit,
		OnBoardDelta:         h.HandleBoardDelta,
		OnHostCapacity:       h.HandleHostCapacity,
		OnRemoteTokenUsage:   h.HandleRemoteTokenUsage,
		OnRepoSyncProbe:        h.HandleRepoSyncProbe,
		OnTransferComplete:     h.opts.OnRemoteArtifactReceived,
		OnWorkspaceAnnounce:    h.HandleWorkspaceAnnounce,
		OnWorkspaceLeaseDelta:  h.HandleWorkspaceLeaseDelta,
		OnWorkspaceMessage:     h.HandleWorkspaceMessage,
		OnWorkspaceBlackboard:  h.HandleWorkspaceBlackboard,
		OnWorkspacePeerOnline:  h.HandleWorkspacePeerOnline,
		OnWorkspacePeerOffline: h.HandleWorkspacePeerOffline,
	}
}

// LocalCapacity computes live daemon HostCapacity from *swarm.Manager for host_hello
// and 15s host_heartbeat advertisements.
func (h *InboundDaemonHandler) LocalCapacity() HostCapacity {
	maxLocal := swarm.MaxLocalActiveFromEnv()
	capInfo := HostCapacity{
		MaxLocalWorkers: maxLocal,
		FreeSlots:       maxLocal,
	}
	if h.gitRemote != "" || strings.TrimSpace(h.opts.GitRemote) != "" {
		capInfo.SupportsGitRefRemote = true
	}
	if h.swarms == nil {
		return capInfo
	}
	if qc := h.swarms.QuotaController(); qc != nil {
		famPct := make(map[string]int)
		for _, fam := range []string{"google", "anthropic"} {
			if qc.IsFrozen(fam) {
				famPct[fam] = 0
			} else if qc.Window(fam) > 0 {
				famPct[fam] = 100
			}
		}
		if len(famPct) > 0 {
			capInfo.FamilyQuotaPct = famPct
		}
	}
	activeWorkers := 0
	var allConvs []string
	seenConv := make(map[string]struct{})
	for _, snap := range h.swarms.ListSwarms() {
		if snap == nil || snap.Status != swarm.SwarmStatusActive {
			continue
		}
		for _, mem := range snap.Members {
			if mem == nil || mem.State == swarm.MemberStateKilled {
				continue
			}
			if mem.Transport != swarm.TransportComlink && mem.Role == swarm.RoleWorker && mem.State == swarm.MemberStateWorking {
				activeWorkers++
			}
			if mem.ConversationID != "" && !strings.HasPrefix(mem.ConversationID, "comlink:") {
				if _, ok := seenConv[mem.ConversationID]; !ok {
					seenConv[mem.ConversationID] = struct{}{}
					allConvs = append(allConvs, mem.ConversationID)
				}
			}
		}
	}
	capInfo.ActiveWorkers = activeWorkers
	if activeWorkers < maxLocal {
		capInfo.FreeSlots = maxLocal - activeWorkers
	} else {
		capInfo.FreeSlots = 0
	}
	if ut := h.swarms.UsageTracker(); ut != nil && len(allConvs) > 0 {
		if total := ut.TotalTokensForConvs(allConvs); total > 0 {
			capInfo.TokenUsage = map[string]uint64{"total": total}
		}
	}
	return capInfo
}

func (h *InboundDaemonHandler) requireAllowedParent(meta InboundMessageContext) error {
	if h.fed != nil {
		if !h.fed.IsAllowedParent(meta.PeerNumber, meta.PeerPubID) {
			return fmt.Errorf("%w: peer %.16s", ErrPeerNotAllowed, meta.PeerNumber)
		}
		return nil
	}
	return fmt.Errorf("%w: no federation bridge allowlist", ErrPeerNotAllowed)
}

func (h *InboundDaemonHandler) requireWorkspacePeer(meta InboundMessageContext) error {
	if meta.ProtoVersion != ComlinkProtoV2 {
		return ErrRemoteParentUnsupported
	}
	if h.fed != nil {
		if !h.fed.IsWorkspacePeer(meta.PeerNumber, meta.PeerPubID) {
			return fmt.Errorf("%w: peer %.16s", ErrWorkspacePeerNotAllowed, meta.PeerNumber)
		}
		return nil
	}
	return fmt.Errorf("%w: no federation bridge workspace peer allowlist", ErrWorkspacePeerNotAllowed)
}

// HandleWorkspaceAnnounce ingests a full remote workspace peer snapshot authorized
// strictly by NECTERE_COMLINK_WORKSPACE_PEERS (disjoint from allowedParents).
func (h *InboundDaemonHandler) HandleWorkspaceAnnounce(_ context.Context, meta InboundMessageContext, announce swarm.RemoteWorkspaceAnnounce) bool {
	if h == nil || h.swarms == nil {
		return false
	}
	if err := h.requireWorkspacePeer(meta); err != nil {
		return false
	}
	return h.swarms.IngestRemoteWorkspaceAnnounce(meta.PeerNumber, meta.PeerPubID, announce)
}

// HandleWorkspaceLeaseDelta ingests an incremental monotonic remote lease delta
// authorized strictly by NECTERE_COMLINK_WORKSPACE_PEERS.
func (h *InboundDaemonHandler) HandleWorkspaceLeaseDelta(_ context.Context, meta InboundMessageContext, delta swarm.RemoteWorkspaceLeaseDelta) bool {
	if h == nil || h.swarms == nil {
		return false
	}
	if err := h.requireWorkspacePeer(meta); err != nil {
		return false
	}
	return h.swarms.IngestRemoteWorkspaceLeaseDelta(meta.PeerNumber, meta.PeerPubID, delta)
}

// HandleWorkspaceMessage ingests a signed cross-host workspace message authorized
// strictly by NECTERE_COMLINK_WORKSPACE_PEERS. For intent=="handoff" carrying a
// validated commit_sha on a matching local repo, branch/SHA are surfaced directly
// while leaving code pull strictly opt-in (never mutating local checkouts).
func (h *InboundDaemonHandler) HandleWorkspaceMessage(ctx context.Context, meta InboundMessageContext, ev swarm.WorkspaceEvent) error {
	if h == nil || h.swarms == nil {
		return errors.New("comlinkbridge: swarm manager unavailable")
	}
	if err := h.requireWorkspacePeer(meta); err != nil {
		return err
	}
	sha := strings.TrimSpace(ev.CommitSHA)
	if ev.Intent == "handoff" && sha != "" && ValidateGitSHA(sha) == nil && h.hasLocalRepoFingerprint(ctx, ev.RepoFingerprint) {
		branch := strings.TrimSpace(ev.Branch)
		if branch == "" {
			branch = "(detached)"
		}
		if !strings.Contains(ev.Body, sha) {
			handoffNote := fmt.Sprintf("[handoff branch=%s commit=%s; code pull is opt-in via repo_sync_probe/ApplyCodeSync]", branch, sha)
			if strings.TrimSpace(ev.Body) == "" {
				ev.Body = handoffNote
			} else {
				ev.Body = strings.TrimSpace(ev.Body) + " " + handoffNote
			}
		}
	}
	return h.swarms.IngestRemoteWorkspaceMessage(meta.PeerNumber, meta.PeerPubID, ev)
}

// HandleWorkspaceBlackboard ingests a signed cross-host workspace note authorized
// strictly by NECTERE_COMLINK_WORKSPACE_PEERS.
func (h *InboundDaemonHandler) HandleWorkspaceBlackboard(_ context.Context, meta InboundMessageContext, ev swarm.WorkspaceEvent) error {
	if h == nil || h.swarms == nil {
		return errors.New("comlinkbridge: swarm manager unavailable")
	}
	if err := h.requireWorkspacePeer(meta); err != nil {
		return err
	}
	return h.swarms.IngestRemoteWorkspaceBlackboard(meta.PeerNumber, meta.PeerPubID, ev)
}

// HandleWorkspacePeerOnline exports local workspace announcements and transmits them
// to peerNumber (or broadcasts to all online workspace peers when peerNumber=="").
func (h *InboundDaemonHandler) HandleWorkspacePeerOnline(ctx context.Context, peerNumber, _ string) {
	if h == nil || h.swarms == nil || h.fed == nil {
		return
	}
	announces := h.swarms.ExportLocalWorkspaceAnnounces()
	for _, ann := range announces {
		if peerNumber != "" {
			_ = h.fed.SendWorkspaceAnnounceToPeer(ctx, peerNumber, ann)
		} else {
			_ = h.fed.BroadcastWorkspaceAnnounce(ctx, ann)
		}
	}
}

// HandleWorkspacePeerOffline clears remote workspace projections belonging to peerNumber.
func (h *InboundDaemonHandler) HandleWorkspacePeerOffline(peerNumber string) {
	if h == nil || h.swarms == nil {
		return
	}
	h.swarms.ClearRemoteWorkspacePeer(peerNumber)
}

func (h *InboundDaemonHandler) hasLocalRepoFingerprint(ctx context.Context, repoFP string) bool {
	if h == nil || h.swarms == nil || strings.TrimSpace(repoFP) == "" {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	reports, err := h.swarms.ListActiveWorkspaces(ctx)
	if err != nil {
		return false
	}
	for _, rep := range reports {
		if rep != nil && rep.RepoFingerprint == repoFP {
			return true
		}
	}
	return false
}

func (h *InboundDaemonHandler) checkAndRecordNonce(nonceKey string, expiresAt, now time.Time) bool {
	if h.fed != nil {
		return h.fed.CheckAndRecordGrantNonce(nonceKey, expiresAt, now)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for k, exp := range h.seenLocalNonces {
		if !exp.IsZero() && now.After(exp.Add(1*time.Hour)) {
			delete(h.seenLocalNonces, k)
		}
	}
	if _, exists := h.seenLocalNonces[nonceKey]; exists {
		return true
	}
	h.seenLocalNonces[nonceKey] = expiresAt
	return false
}

func (h *InboundDaemonHandler) upsertChildRecord(rec RemoteChildRecord) {
	if h.fed != nil {
		h.fed.UpsertRemoteChild(rec)
		return
	}
	now := h.clock()
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = now
	}
	rec.UpdatedAt = now
	h.mu.Lock()
	cp := rec
	h.localChildren[rec.ChildSwarmID] = &cp
	h.mu.Unlock()
}

func (h *InboundDaemonHandler) getChildRecord(childSwarmID string) (RemoteChildRecord, bool) {
	if h.fed != nil {
		return h.fed.GetRemoteChild(childSwarmID)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	rec := h.localChildren[childSwarmID]
	if rec == nil {
		return RemoteChildRecord{}, false
	}
	return *rec, true
}

func (h *InboundDaemonHandler) listChildRecords() []RemoteChildRecord {
	if h.fed != nil {
		return h.fed.ListRemoteChildren()
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]RemoteChildRecord, 0, len(h.localChildren))
	for _, rec := range h.localChildren {
		if rec != nil {
			out = append(out, *rec)
		}
	}
	return out
}

// DispatchRemoteChildSwarm registers the active delegated child lease on parentSwarmID,
// snapshots parent contract/hazard blackboard entries if blackboardSeedRaw is nil,
// streams optional git_bundle CodeSync + child_swarm_dispatch over FederationBridge, and
// persists the outbound RemoteChildRecord in daemon-wide comlink_federation.json.
func (h *InboundDaemonHandler) DispatchRemoteChildSwarm(
	ctx context.Context,
	peer string,
	parentSwarmID, parentTaskName, childSwarmID string,
	payload RemoteChildDispatchPayload,
	codeSync *PreparedCodeSync,
) error {
	if h == nil || h.swarms == nil || h.fed == nil {
		return errors.New("comlinkbridge: daemon handler not fully initialized")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if payload.Grant == nil {
		return errors.New("comlinkbridge: delegation grant is required")
	}
	if childSwarmID == "" {
		childSwarmID = payload.Grant.ChildSwarmID
	}
	peerNum, protoVer, err := h.fed.resolvePeerCircuit(ctx, peer)
	if err != nil {
		return err
	}
	if protoVer == ComlinkProtoV1 {
		return ErrRemoteParentUnsupported
	}
	var seedRaw json.RawMessage
	if seed, err := h.swarms.SnapshotBlackboardForRemoteChild(parentSwarmID); err == nil && len(seed) > 0 {
		seedRaw, _ = json.Marshal(seed)
	}
	payloadRaw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	var csMode, csBase string
	if codeSync != nil {
		csMode = codeSync.Spec.Mode
		csBase = codeSync.Spec.BaseSHA
		if csBase == "" {
			csBase = codeSync.Spec.CommitSHA
		}
	}
	prev, hadPrior := h.getChildRecord(childSwarmID)
	if hadPrior && (prev.Direction != "outbound" || (prev.ChildPeerNumber != "" && prev.ChildPeerNumber != peerNum)) {
		return fmt.Errorf("comlinkbridge: child swarm %q already registered with conflicting ownership (direction=%s peer=%.16s)", childSwarmID, prev.Direction, prev.ChildPeerNumber)
	}
	h.upsertChildRecord(RemoteChildRecord{
		ChildSwarmID:        childSwarmID,
		ParentSwarmID:       parentSwarmID,
		ParentTaskName:      parentTaskName,
		ParentTaskID:        payload.Grant.ParentTaskID,
		ChildPeerNumber:     peerNum,
		DelegatePubID:       payload.Grant.DelegatePubID,
		DelegationGrantHash: swarm.DelegationGrantHash(*payload.Grant),
		RemoteMemberQuota:   payload.Grant.RemoteMemberQuota,
		Direction:           "outbound",
		Status:              "active",
		CodeSyncMode:        csMode,
		CodeSyncRepoDir:     h.resolveRepoDir(parentSwarmID, parentTaskName, childSwarmID, "", nil),
		CodeSyncBaseSHA:     csBase,
	})
	if parentTaskName != "" {
		if err := h.swarms.RegisterRemoteDelegatedChild(parentSwarmID, parentTaskName, childSwarmID); err != nil {
			if !hadPrior {
				h.fed.deleteRemoteChild(childSwarmID)
			}
			return err
		}
	}
	if err := h.fed.DispatchChildSwarmWithSync(ctx, peerNum, parentSwarmID, parentTaskName, childSwarmID, payloadRaw, seedRaw, codeSync); err != nil {
		if !hadPrior && isNonQueuedDispatchError(err) {
			h.fed.deleteRemoteChild(childSwarmID)
		}
		return err
	}
	return nil
}

// HandleTaskDispatch processes an inbound task_dispatch frame strictly fail-closed
// against NECTERE_COMLINK_ALLOWED_PARENTS and applies any attached hybrid CodeSyncSpec.
func (h *InboundDaemonHandler) HandleTaskDispatch(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error {
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	if op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone {
		repoDir := h.resolveRepoDir(op.SwarmID, op.TaskName, "", "", op.CodeSync)
		gen := int(op.Generation)
		if gen <= 0 {
			gen = 1
		}
		if err := h.applyCodeSyncSpec(ctx, meta.PeerNumber, repoDir, op.SwarmID, op.TaskName, gen, op.CodeSync); err != nil {
			return fmt.Errorf("apply task_dispatch code_sync: %w", err)
		}
	}
	if h.opts.OnInboundTaskDispatch != nil {
		return h.opts.OnInboundTaskDispatch(ctx, meta, op)
	}
	return nil
}

// HandleReviewRequest processes an inbound review_request frame fail-closed.
func (h *InboundDaemonHandler) HandleReviewRequest(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error {
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	if h.opts.OnInboundReviewRequest != nil {
		return h.opts.OnInboundReviewRequest(ctx, meta, op)
	}
	return nil
}

// HandleChildSwarmDispatch verifies allowlist, Ed25519 key pin, DelegationGrant +
// GrantChain + RemoteMemberQuota + Nonce anti-replay + ExpiresAtUTC, unpacks
// optional CodeSyncSpec, initializes the isolated local child swarm, binds
// RemoteParentPeer, seeds parent contract/hazard blackboard entries, and persists
// the remote child record into daemon-wide comlink_federation.json.
func (h *InboundDaemonHandler) HandleChildSwarmDispatch(
	ctx context.Context,
	meta InboundMessageContext,
	swarmID, parentTaskName, childSwarmID string,
	grantRaw, blackboardSeedRaw json.RawMessage,
	codeSync *CodeSyncSpec,
) error {
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	if meta.ProtoVersion == ComlinkProtoV1 {
		return ErrRemoteParentUnsupported
	}
	if len(grantRaw) == 0 {
		return errors.New("comlinkbridge: missing delegation_grant_raw in child_swarm_dispatch")
	}

	payload, grant, err := parseChildDispatchPayload(grantRaw)
	if err != nil {
		return err
	}
	if childSwarmID == "" {
		childSwarmID = grant.ChildSwarmID
	}
	if swarmID == "" {
		swarmID = grant.ParentSwarmID
	}
	if grant.ChildSwarmID == "" || grant.ChildSwarmID != childSwarmID {
		return fmt.Errorf("comlinkbridge: delegation grant child_swarm_id %q != %q", grant.ChildSwarmID, childSwarmID)
	}
	if grant.ParentSwarmID == "" || grant.ParentSwarmID != swarmID {
		return fmt.Errorf("comlinkbridge: delegation grant parent_swarm_id %q != %q", grant.ParentSwarmID, swarmID)
	}
	if grant.RemoteMemberQuota < 0 || grant.RemoteMemberQuota > swarm.HardMaxTreeMembers {
		return fmt.Errorf("comlinkbridge: invalid remote_member_quota %d", grant.RemoteMemberQuota)
	}

	now := h.clock().UTC()
	var expAt time.Time
	if grant.ExpiresAtUTC != "" {
		parsedExp, pErr := time.Parse(time.RFC3339Nano, grant.ExpiresAtUTC)
		if pErr != nil {
			return fmt.Errorf("comlinkbridge: invalid delegation grant expires_at_utc: %w", pErr)
		}
		expAt = parsedExp
		if !now.Before(expAt) {
			return fmt.Errorf("comlinkbridge: delegation grant expired at %s", grant.ExpiresAtUTC)
		}
	}

	var rootPub *nex.Public
	if payload.RootAuthorityPub != nil {
		rootPub = payload.RootAuthorityPub
	} else if grant.Depth == 1 {
		pubCopy := grant.ParentAuthorityPub
		rootPub = &pubCopy
	}
	if len(h.opts.AllowedRootAuthorityPubs) > 0 {
		if expectedRoot := strings.ToLower(strings.TrimSpace(h.opts.AllowedRootAuthorityPubs[meta.PeerNumber])); expectedRoot != "" {
			actualRoot := ""
			if rootPub != nil {
				actualRoot = rootPub.ID()
			} else if len(payload.GrantChain) > 0 {
				actualRoot = payload.GrantChain[0].ParentAuthorityPub.ID()
			}
			if actualRoot == "" || actualRoot != expectedRoot {
				return fmt.Errorf("comlinkbridge: delegation grant root authority %q does not match allowed root pin %q", actualRoot, expectedRoot)
			}
		}
	}
	if err := swarm.VerifyGrantChain(payload.GrantChain, &grant, rootPub, now); err != nil {
		return fmt.Errorf("comlinkbridge: delegation grant verification failed: %w", err)
	}

	if prev, hasRec := h.getChildRecord(childSwarmID); hasRec && (prev.Direction != "inbound" || prev.ParentPeerNumber != meta.PeerNumber) {
		return fmt.Errorf("comlinkbridge: child swarm %q already registered with conflicting ownership (direction=%s peer=%.16s)", childSwarmID, prev.Direction, nonEmptyString(prev.ParentPeerNumber, prev.ChildPeerNumber))
	}
	nonceKey := grant.RootSwarmID + ":" + grant.ParentSwarmID + ":" + grant.Nonce
	if h.checkAndRecordNonce(nonceKey, expAt, now) {
		return fmt.Errorf("comlinkbridge: replayed delegation grant nonce %q", grant.Nonce)
	}

	seedEntries, err := parseBlackboardSeedRaw(blackboardSeedRaw)
	if err != nil {
		return err
	}

	repoDir := h.resolveRepoDir(swarmID, parentTaskName, childSwarmID, payload.RepoDir, codeSync)
	csMode := CodeSyncModeNone
	csBaseSHA := ""
	if codeSync != nil && codeSync.Mode != "" && codeSync.Mode != CodeSyncModeNone {
		gen := int(grant.ParentGeneration)
		if gen <= 0 {
			gen = 1
		}
		if err := h.applyCodeSyncSpec(ctx, meta.PeerNumber, repoDir, childSwarmID, nonEmptyString(parentTaskName, "child_dispatch"), gen, codeSync); err != nil {
			return fmt.Errorf("comlinkbridge: apply child_swarm_dispatch code_sync: %w", err)
		}
		csMode = codeSync.Mode
		csBaseSHA = codeSync.CommitSHA
	}

	coordConvID := strings.TrimSpace(payload.CoordinatorConvID)
	if coordConvID == "" {
		coordConvID = "comlink-child:" + childSwarmID + ":coordinator"
	}
	var coordIdentity *nex.Identity
	if h.opts.ChildCoordinatorIdentityFn != nil {
		coordIdentity = h.opts.ChildCoordinatorIdentityFn(grant)
	}
	if coordIdentity == nil && h.fed != nil && h.fed.DaemonPublic().ID() == grant.DelegatePubID {
		idCopy := h.fed.daemonIdentity()
		coordIdentity = &idCopy
	}

	goalPurpose := strings.TrimSpace(payload.GoalPurpose)
	if goalPurpose == "" {
		goalPurpose = fmt.Sprintf("Execute delegated remote child swarm %s for parent task %s", childSwarmID, nonEmptyString(parentTaskName, grant.ParentTaskID))
	}
	permPolicy := nonEmptyString(payload.PermissionPolicy, h.opts.PermissionPolicy)
	if permPolicy == "" {
		permPolicy = "strict"
	}

	_, err = h.swarms.InitRemoteChildSwarm(ctx, swarm.InitRemoteChildSwarmRequest{
		Grant:               grant,
		GrantChain:          payload.GrantChain,
		RootAuthorityPub:    rootPub,
		ParentTaskName:      parentTaskName,
		Title:               payload.Title,
		GoalPurpose:         goalPurpose,
		Constraints:         payload.Constraints,
		PermissionPolicy:    permPolicy,
		AutoSettle:          payload.AutoSettle,
		AutoDispatch:        payload.AutoDispatch,
		WorkspaceURIs:       payload.WorkspaceURIs,
		CoordinatorConvID:   coordConvID,
		CoordinatorIdentity: coordIdentity,
		AncestorWitnessIDs:  payload.AncestorWitnessIDs,
	})
	if err != nil {
		return err
	}

	if err := h.swarms.SetRemoteParentPeer(childSwarmID, meta.PeerNumber); err != nil {
		return fmt.Errorf("bind remote parent peer: %w", err)
	}
	if len(seedEntries) > 0 {
		if err := h.swarms.SeedBlackboardSnapshot(childSwarmID, seedEntries); err != nil {
			return fmt.Errorf("seed remote child blackboard: %w", err)
		}
	}

	h.upsertChildRecord(RemoteChildRecord{
		ChildSwarmID:        childSwarmID,
		ParentSwarmID:       swarmID,
		ParentTaskName:      parentTaskName,
		ParentTaskID:        grant.ParentTaskID,
		ParentPeerNumber:    meta.PeerNumber,
		DelegatePubID:       grant.DelegatePubID,
		DelegationGrantHash: swarm.DelegationGrantHash(grant),
		RemoteMemberQuota:   grant.RemoteMemberQuota,
		Direction:           "inbound",
		Status:              "active",
		CoordinatorConvID:   coordConvID,
		CodeSyncMode:        csMode,
		CodeSyncRepoDir:     repoDir,
		CodeSyncBaseSHA:     csBaseSHA,
		CreatedAt:           now,
	})
	return nil
}

// HandleChildSwarmPrune authorizes an inbound child_swarm_prune fail-closed against
// the verified parent peer, persisted inbound RemoteChildRecord, and DelegationGrant
// lineage (refusing to prune local nested children or children owned by another peer),
// then invokes PruneChildSwarm.
func (h *InboundDaemonHandler) HandleChildSwarmPrune(ctx context.Context, meta InboundMessageContext, swarmID, childSwarmID, reason string) error {
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	if meta.ProtoVersion == ComlinkProtoV1 {
		return ErrRemoteParentUnsupported
	}
	if meta.ProtoVersion != ComlinkProtoV2 {
		return fmt.Errorf("comlinkbridge: child_swarm_prune requires protocol v2 (got %d)", meta.ProtoVersion)
	}
	if strings.TrimSpace(childSwarmID) == "" || strings.TrimSpace(swarmID) == "" {
		return errors.New("comlinkbridge: swarm_id and child_swarm_id are required for prune")
	}
	rec, hasRec := h.getChildRecord(childSwarmID)
	if !hasRec || rec.Direction != "inbound" || rec.ParentPeerNumber == "" || rec.ParentPeerNumber != meta.PeerNumber || rec.ParentSwarmID != swarmID {
		return fmt.Errorf("comlinkbridge: peer %.16s unauthorized to prune child swarm %q (no matching inbound remote child record)", meta.PeerNumber, childSwarmID)
	}
	snap, ok := h.swarms.GetSwarm(childSwarmID)
	if !ok || snap == nil || snap.Lineage == nil || snap.Lineage.DelegationGrant == nil {
		return fmt.Errorf("comlinkbridge: child swarm %q not found or lacks DelegationGrant lineage", childSwarmID)
	}
	if snap.Lineage.ParentSwarmID != swarmID {
		return fmt.Errorf("comlinkbridge: prune parent mismatch: got %q want %q", swarmID, snap.Lineage.ParentSwarmID)
	}
	if snap.Lineage.RemoteParentPeer == "" || snap.Lineage.RemoteParentPeer != meta.PeerNumber {
		return fmt.Errorf("comlinkbridge: peer %.16s does not own remote child %q", meta.PeerNumber, childSwarmID)
	}

	if _, err := h.swarms.PruneChildSwarm(ctx, snap.CoordinatorConvID, childSwarmID, reason, true); err != nil {
		return err
	}
	rec.Status = "pruned"
	h.upsertChildRecord(rec)
	return nil
}

// HandleBlackboardPromote processes an inbound blackboard_promote frame fail-closed,
// requiring a persisted outbound RemoteChildRecord binding childSwarmID to meta.PeerNumber
// and parentSwarmID before appending to parentSwarmID's blackboard.
func (h *InboundDaemonHandler) HandleBlackboardPromote(ctx context.Context, meta InboundMessageContext, swarmID string, entryRaw json.RawMessage) error {
	if meta.ProtoVersion == ComlinkProtoV1 {
		return ErrRemoteParentUnsupported
	}
	if meta.ProtoVersion != ComlinkProtoV2 {
		return fmt.Errorf("comlinkbridge: blackboard_promote requires protocol v2 (got %d)", meta.ProtoVersion)
	}
	swarmID = strings.TrimSpace(swarmID)
	if swarmID == "" || strings.TrimSpace(meta.PeerNumber) == "" {
		return errors.New("comlinkbridge: blackboard_promote requires swarm_id and authenticated peer_number")
	}
	var entry swarm.BlackboardEntry
	if err := json.Unmarshal(entryRaw, &entry); err != nil {
		return fmt.Errorf("comlinkbridge: decode blackboard_promote entry: %w", err)
	}
	childSwarmID := strings.TrimSpace(meta.ChildSwarmID)
	if childSwarmID == "" {
		if idx := strings.IndexByte(entry.ID, ':'); idx > 0 {
			childSwarmID = entry.ID[:idx]
		}
	}
	if childSwarmID == "" {
		if idx := strings.LastIndexByte(entry.Author, '@'); idx >= 0 && idx+1 < len(entry.Author) {
			childSwarmID = entry.Author[idx+1:]
		}
	}
	if childSwarmID == "" {
		return errors.New("comlinkbridge: blackboard_promote missing child_swarm_id")
	}
	rec, hasRec := h.getChildRecord(childSwarmID)
	if !hasRec || rec.Direction != "outbound" || rec.ChildPeerNumber == "" || rec.ChildPeerNumber != meta.PeerNumber || rec.ParentSwarmID == "" || rec.ParentSwarmID != swarmID {
		return fmt.Errorf("comlinkbridge: peer %.16s unauthorized to promote blackboard for child %q", meta.PeerNumber, childSwarmID)
	}
	_, err := h.swarms.ReceiveRemoteBlackboardPromote(swarmID, childSwarmID, entry)
	return err
}

// HandleChildRollupReturn verifies fail-closed that childSwarmID is an outbound remote
// child owned by meta.PeerNumber (matching swarmID and ParentTaskName), checks the
// gzipped RemoteChildProofArchive SHA-256, applies any reverse git_bundle/git_ref
// CodeSyncSpec, and invokes AttachRemoteChildRollup so parent VerifySwarmTree passes
// 100% offline.
func (h *InboundDaemonHandler) HandleChildRollupReturn(
	ctx context.Context,
	meta InboundMessageContext,
	swarmID, parentTaskName, childSwarmID string,
	rollupRaw json.RawMessage,
	proofArchive []byte,
	codeSync *CodeSyncSpec,
) error {
	if meta.ProtoVersion == ComlinkProtoV1 {
		return ErrRemoteParentUnsupported
	}
	if meta.ProtoVersion != ComlinkProtoV2 {
		return fmt.Errorf("comlinkbridge: child_rollup_return requires protocol v2 (got %d)", meta.ProtoVersion)
	}
	if strings.TrimSpace(meta.PeerNumber) == "" || strings.TrimSpace(swarmID) == "" || strings.TrimSpace(parentTaskName) == "" || strings.TrimSpace(childSwarmID) == "" {
		return errors.New("comlinkbridge: child_rollup_return missing peer_number, swarm_id, parent_task_name, or child_swarm_id")
	}
	rec, hasRec := h.getChildRecord(childSwarmID)
	if !hasRec || rec.Direction != "outbound" || rec.ChildPeerNumber == "" || rec.ChildPeerNumber != meta.PeerNumber || rec.ParentSwarmID == "" || rec.ParentSwarmID != swarmID {
		return fmt.Errorf("comlinkbridge: peer %.16s unauthorized to return rollup for child %q", meta.PeerNumber, childSwarmID)
	}
	if rec.ParentTaskName != "" && rec.ParentTaskName != parentTaskName {
		return fmt.Errorf("comlinkbridge: rollup parent_task_name mismatch %q != %q", parentTaskName, rec.ParentTaskName)
	}
	if len(proofArchive) == 0 {
		return fmt.Errorf("comlinkbridge: child_rollup_return for %s missing RemoteChildProofArchive payload", childSwarmID)
	}
	if meta.ProofArchiveSHA256 != "" {
		sum := sha256.Sum256(proofArchive)
		gotSHA := hex.EncodeToString(sum[:])
		if gotSHA != meta.ProofArchiveSHA256 {
			return fmt.Errorf("comlinkbridge: proof archive sha256 %s != %s", gotSHA, meta.ProofArchiveSHA256)
		}
	}
	if codeSync != nil && codeSync.Mode != "" && codeSync.Mode != CodeSyncModeNone {
		repoDir := h.resolveRepoDir(swarmID, parentTaskName, childSwarmID, "", codeSync)
		if err := h.applyCodeSyncSpec(ctx, meta.PeerNumber, repoDir, childSwarmID, parentTaskName, 1, codeSync); err != nil {
			return fmt.Errorf("comlinkbridge: apply reverse code_sync: %w", err)
		}
	}

	if _, _, err := h.swarms.AttachRemoteChildRollup(swarmID, parentTaskName, childSwarmID, rollupRaw, proofArchive); err != nil {
		return err
	}
	rec.Status = "completed"
	h.upsertChildRecord(rec)
	return nil
}

// CompleteAndReturnRemoteChild finishes childSwarmID (if still active), exports its
// signed ChildSwarmProofRollup + gzipped RemoteChildProofArchive + referenced output
// artifacts + optional reverse git_bundle/git_ref, and streams them to the parent peer.
func (h *InboundDaemonHandler) CompleteAndReturnRemoteChild(
	ctx context.Context,
	childSwarmID string,
	status string,
	codeSyncReq *PrepareCodeSyncRequest,
) error {
	if h == nil || h.swarms == nil || h.fed == nil {
		return errors.New("comlinkbridge: daemon handler not fully initialized")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !h.acquireReturning(childSwarmID) {
		return nil
	}
	defer h.releaseReturning(childSwarmID)

	snap, ok := h.swarms.GetSwarm(childSwarmID)
	if !ok || snap == nil {
		return fmt.Errorf("comlinkbridge: child swarm %q not found", childSwarmID)
	}
	if snap.Status == swarm.SwarmStatusActive {
		if status == "" {
			status = swarm.SwarmStatusCompleted
		}
		var err error
		snap, err = h.swarms.FinishSwarmWithOptions(ctx, childSwarmID, snap.CoordinatorConvID, status, true)
		if err != nil {
			return fmt.Errorf("finish remote child swarm %q: %w", childSwarmID, err)
		}
	}
	return h.returnRemoteChildRollupLocked(ctx, childSwarmID, codeSyncReq)
}

func (h *InboundDaemonHandler) acquireReturning(childSwarmID string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.returning[childSwarmID] {
		return false
	}
	h.returning[childSwarmID] = true
	return true
}

func (h *InboundDaemonHandler) releaseReturning(childSwarmID string) {
	h.mu.Lock()
	delete(h.returning, childSwarmID)
	h.mu.Unlock()
}

// ReturnRemoteChildRollup exports and streams a terminal child swarm's
// RemoteChildProofArchive, referenced output artifacts, optional reverse code sync,
// and signed ChildSwarmProofRollup to its parent Comlink peer.
func (h *InboundDaemonHandler) ReturnRemoteChildRollup(
	ctx context.Context,
	childSwarmID string,
	codeSyncReq *PrepareCodeSyncRequest,
) error {
	if h == nil || h.swarms == nil || h.fed == nil {
		return errors.New("comlinkbridge: daemon handler not fully initialized")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !h.acquireReturning(childSwarmID) {
		return nil
	}
	defer h.releaseReturning(childSwarmID)
	return h.returnRemoteChildRollupLocked(ctx, childSwarmID, codeSyncReq)
}

func (h *InboundDaemonHandler) returnRemoteChildRollupLocked(
	ctx context.Context,
	childSwarmID string,
	codeSyncReq *PrepareCodeSyncRequest,
) error {

	rec, hasRec := h.getChildRecord(childSwarmID)
	if hasRec && rec.Status == "returned" {
		return nil
	}

	snap, ok := h.swarms.GetSwarm(childSwarmID)
	if !ok || snap == nil || snap.Lineage == nil {
		return fmt.Errorf("comlinkbridge: child swarm %q or lineage not found", childSwarmID)
	}
	if snap.Status == swarm.SwarmStatusActive {
		return fmt.Errorf("comlinkbridge: child swarm %q is still active", childSwarmID)
	}
	parentPeer := strings.TrimSpace(snap.Lineage.RemoteParentPeer)
	if parentPeer == "" && hasRec {
		parentPeer = rec.ParentPeerNumber
	}
	if parentPeer == "" {
		return fmt.Errorf("comlinkbridge: remote parent peer unknown for child swarm %q", childSwarmID)
	}
	parentSwarmID := snap.Lineage.ParentSwarmID
	parentTaskName := snap.Lineage.ParentTaskName
	if parentTaskName == "" && hasRec {
		parentTaskName = rec.ParentTaskName
	}

	rollupJSON, archiveGzip, _, err := h.swarms.ExportRemoteChildProofBundle(childSwarmID)
	if err != nil {
		return err
	}

	// Collect referenced output artifacts from finalized child tasks (bounded by maxTransferBytes).
	var extraArts []OutboundArtifactTransfer
	seenDigest := make(map[string]bool)
	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t == nil || t.Result == nil {
			continue
		}
		for _, art := range t.Result.Artifacts {
			if art.Digest == "" || seenDigest[art.Digest] {
				continue
			}
			seenDigest[art.Digest] = true
			if data, gErr := h.swarms.GetArtifact(childSwarmID, art.Digest); gErr == nil && len(data) > 0 && int64(len(data)) <= h.maxTransferBytes {
				extraArts = append(extraArts, OutboundArtifactTransfer{
					Kind:    ChunkKindArtifact,
					Payload: data,
				})
			}
		}
	}

	// Optional reverse git_bundle / git_ref sync.
	var preparedCS *PreparedCodeSync
	if codeSyncReq != nil && codeSyncReq.Mode != "" && codeSyncReq.Mode != CodeSyncModeNone {
		req := *codeSyncReq
		if req.Direction == "" {
			req.Direction = CodeSyncDirectionOut
		}
		if req.SwarmID == "" {
			req.SwarmID = childSwarmID
		}
		if req.TaskName == "" {
			req.TaskName = nonEmptyString(parentTaskName, "child_return")
		}
		if req.Generation <= 0 {
			req.Generation = max(int(snap.Lineage.ParentGeneration), 1)
		}
		if len(req.PeerTips) == 0 && hasRec && rec.CodeSyncBaseSHA != "" {
			req.PeerTips = []string{rec.CodeSyncBaseSHA}
		}
		preparedCS, err = PrepareCodeSync(ctx, req)
		if err != nil {
			return fmt.Errorf("prepare reverse code sync: %w", err)
		}
	} else if hasRec && rec.CodeSyncMode != "" && rec.CodeSyncMode != CodeSyncModeNone && rec.CodeSyncRepoDir != "" && rec.CodeSyncBaseSHA != "" {
		preparedCS, err = PrepareCodeSync(ctx, PrepareCodeSyncRequest{
			Mode:           rec.CodeSyncMode,
			RepoDir:        rec.CodeSyncRepoDir,
			SwarmID:        childSwarmID,
			TaskName:       nonEmptyString(parentTaskName, "child_return"),
			Generation:     max(int(snap.Lineage.ParentGeneration), 1),
			Direction:      CodeSyncDirectionOut,
			PeerTips:       []string{rec.CodeSyncBaseSHA},
			MaxBundleBytes: h.maxTransferBytes,
			LocalGitRemote: h.gitRemote,
		})
		if err != nil {
			return fmt.Errorf("prepare default reverse code sync: %w", err)
		}
	}

	if err := h.fed.ReturnChildRollupWithSync(ctx, parentPeer, parentSwarmID, parentTaskName, childSwarmID, rollupJSON, archiveGzip, preparedCS, extraArts...); err != nil {
		return err
	}
	if hasRec {
		rec.Status = "returned"
		h.upsertChildRecord(rec)
	}
	return nil
}

func (h *InboundDaemonHandler) pollCompletedInboundChildren(ctx context.Context) {
	recs := h.listChildRecords()
	for _, rec := range recs {
		if rec.Direction != "inbound" || rec.Status != "active" {
			continue
		}
		snap, ok := h.swarms.GetSwarm(rec.ChildSwarmID)
		if !ok || snap == nil || snap.Status == swarm.SwarmStatusActive {
			continue
		}
		if err := h.ReturnRemoteChildRollup(ctx, rec.ChildSwarmID, nil); err != nil {
			log.Printf("[comlinkbridge/daemon_handler] auto-return remote child %s failed: %v", rec.ChildSwarmID, err)
		}
	}
}

// HandleAccordVoteRequest processes an inbound accord_vote_request fail-closed.
func (h *InboundDaemonHandler) HandleAccordVoteRequest(ctx context.Context, meta InboundMessageContext, swarmID, memberName, gateID string, payload json.RawMessage) error {
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	if h.opts.OnInboundAccordVoteRequest != nil {
		return h.opts.OnInboundAccordVoteRequest(ctx, meta, swarmID, memberName, gateID, payload)
	}
	return nil
}

// HandleAccordVoteSubmit forwards an authenticated remote accord_vote_submit
// frame into *swarm.Manager.CastAccordBallot.
func (h *InboundDaemonHandler) HandleAccordVoteSubmit(_ context.Context, _ InboundMessageContext, swarmID, memberName, gateID, optionID, rationale string, payload json.RawMessage) error {
	if h.swarms == nil {
		return nil
	}
	snap, ok := h.swarms.GetSwarm(swarmID)
	if !ok || snap == nil {
		return fmt.Errorf("comlinkbridge: swarm %q not found for accord vote", swarmID)
	}
	mem := snap.Members[normalizeMember(memberName)]
	if mem == nil {
		for k, m := range snap.Members {
			if strings.EqualFold(k, memberName) {
				mem = m
				break
			}
		}
	}
	if mem == nil || mem.ConversationID == "" {
		return fmt.Errorf("comlinkbridge: member @%s not found in swarm %q", memberName, swarmID)
	}
	var extra struct {
		Position        nex.BallotPosition            `json:"position,omitempty"`
		Choices         map[string]nex.BallotPosition `json:"choices,omitempty"`
		VetoOptionID    string                        `json:"veto_option_id,omitempty"`
		VetoEvidenceIDs []string                      `json:"veto_evidence_ids,omitempty"`
		VetoReason      string                        `json:"veto_reason,omitempty"`
	}
	if len(payload) > 0 {
		_ = json.Unmarshal(payload, &extra)
	}
	_, err := h.swarms.CastAccordBallot(swarm.CastBallotRequest{
		SwarmID:         swarmID,
		CallerConvID:    mem.ConversationID,
		GateID:          gateID,
		OptionID:        optionID,
		Position:        extra.Position,
		Choices:         extra.Choices,
		Rationale:       rationale,
		VetoOptionID:    extra.VetoOptionID,
		VetoEvidenceIDs: extra.VetoEvidenceIDs,
		VetoReason:      extra.VetoReason,
	})
	return err
}

// HandleBoardDelta processes an inbound board_delta frame fail-closed.
func (h *InboundDaemonHandler) HandleBoardDelta(ctx context.Context, meta InboundMessageContext, swarmID string, deltaRaw json.RawMessage) error {
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	if h.opts.OnInboundBoardDelta != nil {
		return h.opts.OnInboundBoardDelta(ctx, meta, swarmID, deltaRaw)
	}
	return nil
}

// HandleHostCapacity forwards HostCapacity.TokenUsage deltas from host_hello and
// host_heartbeat pings into swarm.Manager's rootTreeTracker shared budget accounting.
func (h *InboundDaemonHandler) HandleHostCapacity(_ context.Context, peerNumber string, capInfo HostCapacity) {
	if h == nil || h.swarms == nil || len(capInfo.TokenUsage) == 0 {
		return
	}
	h.forwardTokenUsage(peerNumber, "", "", capInfo.TokenUsage)
}

// HandleRemoteTokenUsage forwards HostCapacity.TokenUsage deltas carried on work_report
// frames into swarm.Manager's rootTreeTracker shared budget accounting.
func (h *InboundDaemonHandler) HandleRemoteTokenUsage(_ context.Context, meta InboundMessageContext, swarmID, memberName string, tokenUsage map[string]uint64) {
	if h == nil || h.swarms == nil || len(tokenUsage) == 0 {
		return
	}
	h.forwardTokenUsage(meta.PeerNumber, swarmID, memberName, tokenUsage)
}

func (h *InboundDaemonHandler) forwardTokenUsage(peerNumber, explicitSwarmID, explicitMember string, tokenUsage map[string]uint64) {
	for rawKey, tokens := range tokenUsage {
		if tokens == 0 {
			continue
		}
		key := strings.TrimSpace(rawKey)
		if explicitSwarmID != "" {
			convID := key
			if strings.HasPrefix(key, "comlink:") {
				parts := strings.SplitN(key, ":", 3)
				if len(parts) >= 2 && parts[1] != "" {
					h.swarms.RecordRemoteTokenUsage(parts[1], key, tokens)
					continue
				}
			}
			if convID == "" || convID == "total" || len(h.swarms.MembershipsForConversation(convID)) == 0 {
				if explicitMember != "" {
					convID = "comlink:" + explicitSwarmID + ":" + normalizeMember(explicitMember)
					if key != "" && key != "total" {
						convID += ":" + key
					}
				} else {
					convID = "comlink-peer:" + peerNumber + ":" + nonEmptyString(key, "total")
				}
			}
			h.swarms.RecordRemoteTokenUsage(explicitSwarmID, convID, tokens)
			continue
		}

		// Explicit comlink:<swarmID>:<member> conversation token key.
		if strings.HasPrefix(key, "comlink:") {
			parts := strings.SplitN(key, ":", 3)
			if len(parts) >= 2 && parts[1] != "" {
				h.swarms.RecordRemoteTokenUsage(parts[1], key, tokens)
				continue
			}
		}
		// Existing enrolled conversation ID.
		if mems := h.swarms.MembershipsForConversation(key); len(mems) > 0 {
			for _, cm := range mems {
				h.swarms.RecordRemoteTokenUsage(cm.SwarmID, key, tokens)
			}
			continue
		}
		// Family or aggregate bucket (e.g. "google", "anthropic", "total"): attribute
		// to every active swarm using this peer circuit or outbound remote child.
		targetSwarms := make(map[string]struct{})
		if h.fed != nil {
			for _, sk := range h.fed.PeekCircuitStreams(peerNumber) {
				if sk.SwarmID != "" {
					targetSwarms[sk.SwarmID] = struct{}{}
				}
			}
			for _, rc := range h.fed.ListRemoteChildren() {
				if rc.Direction == "outbound" && rc.ChildPeerNumber == peerNumber && rc.ParentSwarmID != "" {
					targetSwarms[rc.ParentSwarmID] = struct{}{}
				}
			}
		}
		synthConv := "comlink-peer:" + peerNumber + ":" + nonEmptyString(key, "total")
		for sid := range targetSwarms {
			h.swarms.RecordRemoteTokenUsage(sid, synthConv, tokens)
		}
	}
}

// HandleRepoSyncProbe responds to on-demand repo_sync_probe requests with <= 16
// tips for the matching repoFingerprint.
func (h *InboundDaemonHandler) HandleRepoSyncProbe(ctx context.Context, _ string, repoFingerprint string) ([]string, error) {
	repoDir := h.resolveRepoDir("", "", "", "", &CodeSyncSpec{RepoFingerprint: repoFingerprint})
	if repoDir == "" {
		return nil, nil
	}
	fp, tips, err := RepoTips(ctx, repoDir, MaxRepoSyncTips)
	if err != nil {
		return nil, err
	}
	if repoFingerprint != "" && fp != repoFingerprint {
		return nil, fmt.Errorf("repo fingerprint mismatch: got %s want %s", fp, repoFingerprint)
	}
	return tips, nil
}

func (h *InboundDaemonHandler) resolveRepoDir(swarmID, parentTaskName, childSwarmID, explicit string, cs *CodeSyncSpec) string {
	if strings.TrimSpace(explicit) != "" {
		return strings.TrimSpace(explicit)
	}
	fp := ""
	if cs != nil {
		fp = cs.RepoFingerprint
	}
	if h.opts.RepoDirForSwarmFn != nil {
		if dir := strings.TrimSpace(h.opts.RepoDirForSwarmFn(swarmID, parentTaskName, childSwarmID, fp)); dir != "" {
			return dir
		}
	}
	if childSwarmID != "" {
		if rec, ok := h.getChildRecord(childSwarmID); ok && rec.CodeSyncRepoDir != "" {
			return rec.CodeSyncRepoDir
		}
	}
	return strings.TrimSpace(h.opts.DefaultGitDir)
}

func (h *InboundDaemonHandler) applyCodeSyncSpec(ctx context.Context, peerNumber, repoDir, swarmID, taskName string, gen int, cs *CodeSyncSpec) error {
	if cs == nil || cs.Mode == "" || cs.Mode == CodeSyncModeNone {
		return nil
	}
	var bundleBytes []byte
	if cs.TransferID != "" && h.fed != nil {
		kind, _, data, ok := h.fed.TakeCompletedTransfer(peerNumber, cs.TransferID)
		if !ok {
			return fmt.Errorf("missing completed git_bundle transfer %q from peer %.16s", cs.TransferID, peerNumber)
		}
		if kind != "" && kind != ChunkKindGitBundle {
			return fmt.Errorf("transfer %q has kind %q, want %q", cs.TransferID, kind, ChunkKindGitBundle)
		}
		bundleBytes = data
	}
	return ApplyCodeSync(ctx, ApplyCodeSyncRequest{
		RepoDir:        repoDir,
		SwarmID:        swarmID,
		TaskName:       taskName,
		Generation:     gen,
		Spec:           *cs,
		BundleBytes:    bundleBytes,
		MaxBundleBytes: h.maxTransferBytes,
		LocalGitRemote: h.gitRemote,
	})
}

func parseChildDispatchPayload(raw json.RawMessage) (RemoteChildDispatchPayload, swarm.DelegationGrant, error) {
	var env RemoteChildDispatchPayload
	if err := json.Unmarshal(raw, &env); err == nil && env.Grant != nil {
		return env, *env.Grant, nil
	}
	var grant swarm.DelegationGrant
	if err := json.Unmarshal(raw, &grant); err != nil {
		return RemoteChildDispatchPayload{}, swarm.DelegationGrant{}, fmt.Errorf("comlinkbridge: invalid delegation_grant_raw: %w", err)
	}
	return env, grant, nil
}

func parseBlackboardSeedRaw(raw json.RawMessage) ([]swarm.BlackboardEntry, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil, nil
	}
	var entries []swarm.BlackboardEntry
	if err := json.Unmarshal(raw, &entries); err != nil {
		var wrap struct {
			Entries []swarm.BlackboardEntry `json:"entries"`
		}
		if err2 := json.Unmarshal(raw, &wrap); err2 != nil {
			return nil, fmt.Errorf("comlinkbridge: invalid blackboard_seed_raw: %w", err)
		}
		entries = wrap.Entries
	}
	for i := range entries {
		kind := strings.ToLower(strings.TrimSpace(entries[i].Kind))
		if err := swarm.ValidateBlackboardKind(kind); err != nil {
			return nil, fmt.Errorf("comlinkbridge: invalid blackboard seed entry[%d]: %w", i, err)
		}
		entries[i].Kind = kind
		status := strings.ToLower(strings.TrimSpace(entries[i].Status))
		if status == "" {
			status = swarm.BlackboardStatusOpen
		}
		if err := swarm.ValidateBlackboardStatus(status); err != nil {
			return nil, fmt.Errorf("comlinkbridge: invalid blackboard seed entry[%d]: %w", i, err)
		}
		entries[i].Status = status
	}
	return entries, nil
}

func nonEmptyString(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return strings.TrimSpace(a)
	}
	return strings.TrimSpace(b)
}
