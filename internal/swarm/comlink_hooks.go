package swarm

import (
	"context"
	"encoding/json"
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
