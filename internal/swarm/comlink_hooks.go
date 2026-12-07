package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// EscalationEvent describes a genuine human-required blocker surfaced to an
// optional Comlink mobile escalation bridge (strict pending_permission,
// pending_question, exhausted max_auto_rework at top model rung, or deadlocked Accord).
type EscalationEvent struct {
	SwarmID    string `json:"swarm_id"`
	EventID    string `json:"event_id"`
	Kind       string `json:"kind"` // pending_permission | pending_question | rework_exhausted | accord_deadlocked
	MemberName string `json:"member_name,omitempty"`
	TaskName   string `json:"task_name,omitempty"`
	GateID     string `json:"gate_id,omitempty"`
	Summary    string `json:"summary"`
	Detail     string `json:"detail,omitempty"`
}

// EscalationNotifier receives genuine blocker events when Zero-HITL autonomous
// supervision cannot proceed without human authorization.
type EscalationNotifier interface {
	NotifyEscalation(ev EscalationEvent)
}

// FederationDispatcher bridges transport="comlink" remote workers and verifiers
// onto live E2EE Comlink circuits carrying signed Nexum ProtocolV2 agreements.
type FederationDispatcher interface {
	RegisterRemoteMember(ctx context.Context, swarmID string, mem *MemberRecord) (callID string, err error)
	DispatchRemoteTask(ctx context.Context, swarmID string, mem *MemberRecord, task *TaskRecord, witnessNames []string) error
	DispatchRemoteReview(ctx context.Context, swarmID string, mem *MemberRecord, task *TaskRecord, artifactDigest string, artifactBytes []byte) error
	CloseRemoteMember(ctx context.Context, swarmID string, mem *MemberRecord) error
}

// FederationRawHookDispatcher is an additive v2 extension implemented by
// comlinkbridge.FederationBridge carrying json.RawMessage envelopes so Wave 1
// compiles cleanly independent of Wave 2 nested-swarm/blackboard structs and
// Wave 3 (t7b) can bind concrete *swarm types directly.
type FederationRawHookDispatcher interface {
	DispatchChildSwarmRaw(ctx context.Context, peer string, swarmID, parentTaskName, childSwarmID string, grantRaw, blackboardSeedRaw json.RawMessage) error
	PruneChildSwarmRaw(ctx context.Context, peer string, swarmID, childSwarmID, reason string) error
	ReturnChildRollupRaw(ctx context.Context, peer string, swarmID, parentTaskName, childSwarmID string, rollupRaw json.RawMessage, proofArchive []byte) error
	PromoteBlackboardRaw(ctx context.Context, peer string, swarmID string, entryRaw json.RawMessage) error
	RequestAccordVoteRaw(ctx context.Context, peer string, swarmID, memberName, gateID string, payload json.RawMessage) error
}

// WorkspaceMeshDispatcher bridges Peer Workspace Bus gossip and signed peer
// messages/notes onto verified Comlink v2 circuits authorized via
// NECTERE_COMLINK_WORKSPACE_PEERS (strictly disjoint from parent delegation).
type WorkspaceMeshDispatcher interface {
	BroadcastWorkspaceAnnounce(ctx context.Context, announce RemoteWorkspaceAnnounce) error
	BroadcastWorkspaceLeaseDelta(ctx context.Context, delta RemoteWorkspaceLeaseDelta) error
	SendWorkspaceMessage(ctx context.Context, peerPrefix string, ev WorkspaceEvent) error
	BroadcastWorkspaceBlackboard(ctx context.Context, ev WorkspaceEvent) error
}

// SetEscalationNotifier attaches an optional mobile escalation bridge (e.g. internal/comlinkbridge).
func (m *Manager) SetEscalationNotifier(n EscalationNotifier) {
	m.mu.Lock()
	m.escalationNotifier = n
	m.mu.Unlock()
}

// SetFederationDispatcher attaches an optional remote Comlink worker/verifier federation bridge.
func (m *Manager) SetFederationDispatcher(d FederationDispatcher) {
	m.mu.Lock()
	m.federationDispatcher = d
	m.mu.Unlock()
}

// SetWorkspaceMeshDispatcher attaches an optional Comlink v2 Peer Workspace Bus mesh dispatcher.
func (m *Manager) SetWorkspaceMeshDispatcher(d WorkspaceMeshDispatcher) {
	if m == nil {
		return
	}
	if d == nil {
		m.wsMeshDispatcher.Store(nil)
		return
	}
	m.wsMeshDispatcher.Store(&d)
}

func (m *Manager) getWorkspaceMeshDispatcher() WorkspaceMeshDispatcher {
	if m == nil {
		return nil
	}
	p := m.wsMeshDispatcher.Load()
	if p == nil {
		return nil
	}
	return *p
}

const workspaceLeaseBroadcastDebounce = 150 * time.Millisecond

// scheduleWorkspaceLeaseBroadcast coalesces rapid local lease/claim transitions
// (~150ms per (wsKey, sessionID)) so task claim/report/resolve hot paths never
// block on Comlink I/O. Never acquires Manager.mu or liveSwarm.mu.
func (m *Manager) scheduleWorkspaceLeaseBroadcast(wsKey, sessionID string) {
	if m == nil || m.closing.Load() {
		return
	}
	wsKey = normalizeSingleWorkspaceURI(wsKey)
	sessionID = strings.TrimSpace(sessionID)
	if wsKey == "" || sessionID == "" {
		return
	}
	if m.getWorkspaceMeshDispatcher() == nil {
		return
	}
	key := wsKey + "|" + sessionID
	m.wsDebounceMu.Lock()
	if m.closing.Load() {
		m.wsDebounceMu.Unlock()
		return
	}
	if m.wsDebounceTimers == nil {
		m.wsDebounceTimers = make(map[string]*time.Timer)
	}
	if t, ok := m.wsDebounceTimers[key]; ok {
		t.Reset(workspaceLeaseBroadcastDebounce)
		m.wsDebounceMu.Unlock()
		return
	}
	m.wsDebounceTimers[key] = time.AfterFunc(workspaceLeaseBroadcastDebounce, func() {
		m.wsDebounceMu.Lock()
		delete(m.wsDebounceTimers, key)
		if m.closing.Load() {
			m.wsDebounceMu.Unlock()
			return
		}
		m.asyncWG.Add(1)
		m.wsDebounceMu.Unlock()
		defer m.asyncWG.Done()

		disp := m.getWorkspaceMeshDispatcher()
		if disp == nil {
			return
		}
		delta, ok := m.buildLocalWorkspaceLeaseDelta(wsKey, sessionID)
		if !ok {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = disp.BroadcastWorkspaceLeaseDelta(ctx, delta)
	})
	m.wsDebounceMu.Unlock()
}

func (m *Manager) stopWorkspaceDebounceTimers() {
	if m == nil {
		return
	}
	m.wsDebounceMu.Lock()
	for k, t := range m.wsDebounceTimers {
		t.Stop()
		delete(m.wsDebounceTimers, k)
	}
	m.wsDebounceMu.Unlock()
}

func (m *Manager) notifyEscalation(ev EscalationEvent) {
	m.mu.RLock()
	n := m.escalationNotifier
	m.mu.RUnlock()
	if n != nil {
		go n.NotifyEscalation(ev)
	}
}

func (m *Manager) getFederationDispatcher() FederationDispatcher {
	m.mu.RLock()
	d := m.federationDispatcher
	m.mu.RUnlock()
	return d
}

func (m *Manager) getFederationRawDispatcher() FederationRawHookDispatcher {
	d := m.getFederationDispatcher()
	if d == nil {
		return nil
	}
	rd, _ := d.(FederationRawHookDispatcher)
	return rd
}

func normalizeComlinkV1Error(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrRemoteParentUnsupported) || strings.Contains(strings.ToLower(err.Error()), "protocol v1") || strings.Contains(strings.ToLower(err.Error()), "v1 peer") {
		return fmt.Errorf("%w: %v", ErrRemoteParentUnsupported, err)
	}
	return err
}

// PromoteBlackboardToRemoteParent sends a child blackboard entry to a remote v2
// Comlink parent swarm, returning ErrRemoteParentUnsupported on v1 circuits.
func (m *Manager) PromoteBlackboardToRemoteParent(ctx context.Context, peer, parentSwarmID string, entry BlackboardEntry) error {
	if m == nil {
		return errors.New("swarm manager unavailable")
	}
	rd := m.getFederationRawDispatcher()
	if rd == nil || strings.TrimSpace(peer) == "" {
		return ErrRemoteParentUnsupported
	}
	if ctx == nil {
		ctx = context.Background()
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("marshal blackboard entry: %w", err)
	}
	return normalizeComlinkV1Error(rd.PromoteBlackboardRaw(ctx, peer, parentSwarmID, raw))
}

// RegisterRemoteDelegatedChild binds an active remote Comlink child swarm ID
// onto parentTaskName so inbound blackboard_promote and rollup checks recognize
// the active delegated task lease while the remote child executes.
func (m *Manager) RegisterRemoteDelegatedChild(parentSwarmID, parentTaskName, childSwarmID string) error {
	if m == nil {
		return errors.New("swarm manager unavailable")
	}
	childSwarmID = strings.TrimSpace(childSwarmID)
	if childSwarmID == "" {
		return errors.New("child_swarm_id is required")
	}
	ls, err := m.getLive(parentSwarmID)
	if err != nil {
		return err
	}
	cleanTask := sanitizeName(parentTaskName)
	ls.mu.Lock()
	defer ls.mu.Unlock()
	t := ls.state.Tasks[cleanTask]
	if t == nil {
		t = ls.state.Tasks[strings.TrimSpace(parentTaskName)]
	}
	if t == nil {
		return fmt.Errorf("parent task %q not found in %s", parentTaskName, parentSwarmID)
	}
	if t.Status != TaskStatusActive {
		return fmt.Errorf("parent task %q is not active (status=%s)", t.Name, t.Status)
	}
	t.DelegatedChildSwarmID = childSwarmID
	if !slices.Contains(t.ChildSwarmIDs, childSwarmID) {
		t.ChildSwarmIDs = append(t.ChildSwarmIDs, childSwarmID)
	}
	t.UpdatedAt = time.Now().UTC()
	ls.dirtySet.MarkTask(t.Name)
	return ls.flushDirtyLocked()
}

func (m *Manager) unregisterRemoteDelegatedChild(parentSwarmID, parentTaskName, childSwarmID string) {
	if m == nil || childSwarmID == "" || parentTaskName == "" {
		return
	}
	ls, err := m.getLive(parentSwarmID)
	if err != nil {
		return
	}
	cleanTask := sanitizeName(parentTaskName)
	ls.mu.Lock()
	defer ls.mu.Unlock()
	t := ls.state.Tasks[cleanTask]
	if t == nil {
		t = ls.state.Tasks[strings.TrimSpace(parentTaskName)]
	}
	if t == nil {
		return
	}
	if t.DelegatedChildSwarmID == childSwarmID {
		t.DelegatedChildSwarmID = ""
	}
	t.ChildSwarmIDs = slices.DeleteFunc(t.ChildSwarmIDs, func(id string) bool { return id == childSwarmID })
	t.UpdatedAt = time.Now().UTC()
	ls.dirtySet.MarkTask(t.Name)
	_ = ls.flushDirtyLocked()
}

// DispatchRemoteChildSwarm dispatches a signed DelegationGrant and parent
// contract/hazard blackboard snapshot to a v2 Comlink peer daemon. The
// underlying FederationRawHookDispatcher records the outbound RemoteChildRecord
// before transmitting so inbound promote/rollup ownership checks fail closed.
func (m *Manager) DispatchRemoteChildSwarm(ctx context.Context, peer, parentSwarmID, parentTaskName, childSwarmID string, grant DelegationGrant, seed []BlackboardEntry) error {
	if m == nil {
		return errors.New("swarm manager unavailable")
	}
	rd := m.getFederationRawDispatcher()
	if rd == nil {
		return ErrRemoteParentUnsupported
	}
	if ctx == nil {
		ctx = context.Background()
	}
	grantRaw, err := json.Marshal(grant)
	if err != nil {
		return fmt.Errorf("marshal delegation grant: %w", err)
	}
	var seedRaw json.RawMessage
	if len(seed) > 0 {
		seedRaw, err = json.Marshal(seed)
		if err != nil {
			return fmt.Errorf("marshal blackboard seed: %w", err)
		}
	}
	if parentTaskName != "" {
		if err := m.RegisterRemoteDelegatedChild(parentSwarmID, parentTaskName, childSwarmID); err != nil {
			return err
		}
	}
	if err := normalizeComlinkV1Error(rd.DispatchChildSwarmRaw(ctx, peer, parentSwarmID, parentTaskName, childSwarmID, grantRaw, seedRaw)); err != nil {
		if errors.Is(err, ErrRemoteParentUnsupported) {
			m.unregisterRemoteDelegatedChild(parentSwarmID, parentTaskName, childSwarmID)
		}
		return err
	}
	return nil
}

// PruneRemoteChildSwarm instructs a remote v2 Comlink peer daemon to prune childSwarmID.
func (m *Manager) PruneRemoteChildSwarm(ctx context.Context, peer, parentSwarmID, childSwarmID, reason string) error {
	if m == nil {
		return errors.New("swarm manager unavailable")
	}
	rd := m.getFederationRawDispatcher()
	if rd == nil {
		return ErrRemoteParentUnsupported
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return normalizeComlinkV1Error(rd.PruneChildSwarmRaw(ctx, peer, parentSwarmID, childSwarmID, reason))
}

// ReturnRemoteChildRollup exports a terminal child swarm's signed ChildSwarmProofRollup
// and gzipped RemoteChildProofArchive and streams them back to the v2 parent peer.
func (m *Manager) ReturnRemoteChildRollup(ctx context.Context, peer, parentSwarmID, parentTaskName, childSwarmID string) error {
	if m == nil {
		return errors.New("swarm manager unavailable")
	}
	rd := m.getFederationRawDispatcher()
	if rd == nil {
		return ErrRemoteParentUnsupported
	}
	if ctx == nil {
		ctx = context.Background()
	}
	rollupJSON, archiveGzip, _, err := m.ExportRemoteChildProofBundle(childSwarmID)
	if err != nil {
		return err
	}
	return normalizeComlinkV1Error(rd.ReturnChildRollupRaw(ctx, peer, parentSwarmID, parentTaskName, childSwarmID, rollupJSON, archiveGzip))
}

// RequestRemoteAccordVote forwards an accord vote request to a remote Comlink member.
func (m *Manager) RequestRemoteAccordVote(ctx context.Context, peer, swarmID, memberName, gateID string, payload any) error {
	if m == nil {
		return errors.New("swarm manager unavailable")
	}
	rd := m.getFederationRawDispatcher()
	if rd == nil {
		return ErrRemoteParentUnsupported
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var raw json.RawMessage
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			return fmt.Errorf("marshal accord vote payload: %w", err)
		}
		raw = b
	}
	return rd.RequestAccordVoteRaw(ctx, peer, swarmID, memberName, gateID, raw)
}

// SnapshotBlackboardForRemoteChild exports parent contract and hazard blackboard entries
// for seeding a remote Comlink child swarm during dispatch.
func (m *Manager) SnapshotBlackboardForRemoteChild(parentSwarmID string) ([]BlackboardEntry, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	return m.SnapshotBlackboardForChild(parentSwarmID, BlackboardKindContract, BlackboardKindHazard)
}
