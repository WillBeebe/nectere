package comlinkbridge

import (
	"context"
	"encoding/json"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"time"
)

func (f *PeerSessions) prepareTaskForwardCodeSync(
	ctx context.Context,
	peerNum, swarmID, normMem string,
	task *swarm.TaskRecord,
	wsURIs []string,
	peerSupportsGitRef bool,
) (*CodeSyncSpec, string, []CodeSyncSpec, map[string]string, error) {
	return f.remoteOperations().prepareTaskForwardCodeSync(ctx, peerNum, swarmID, normMem, task, wsURIs, peerSupportsGitRef)
}

// DispatchRemoteTask opens a ProtocolVersionV3 agreement over the peer's hostCircuit
// and delivers task instructions via fail-closed SayFrame (chunking if >56000 B).
func (f *PeerSessions) DispatchRemoteTask(ctx context.Context, swarmID string, mem *swarm.MemberRecord, task *swarm.TaskRecord, witnessNames []string) error {
	return f.remoteOperations().DispatchRemoteTask(ctx, swarmID, mem, task, witnessNames)
}

// DispatchRemoteTaskWithNotes opens a ProtocolVersionV3 agreement over the peer's
// hostCircuit, optionally prepares and streams forward CodeSync (Direction="in")
// without mutating parent HEAD/.git/index, and delivers task instructions + rework notes.
func (f *PeerSessions) DispatchRemoteTaskWithNotes(ctx context.Context, swarmID string, mem *swarm.MemberRecord, task *swarm.TaskRecord, witnessNames []string, reworkNotes string) error {
	return f.remoteOperations().DispatchRemoteTaskWithNotes(ctx, swarmID, mem, task, witnessNames, reworkNotes)
}

func (f *PeerSessions) prepareReviewForwardCodeSync(
	ctx context.Context,
	peerNum, swarmID, normMem string,
	task *swarm.TaskRecord,
	wsURIs []string,
	peerSupportsGitRef bool,
) (*CodeSyncSpec, string, []CodeSyncSpec, map[string]string, error) {
	return f.remoteOperations().prepareReviewForwardCodeSync(ctx, peerNum, swarmID, normMem, task, wsURIs, peerSupportsGitRef)
}

// DispatchRemoteReview delivers a reported task digest and full artifact bytes to a
// remote transport="comlink" verifier via SayFrame (zero 32,000 B truncation; automatically
// switches to 40 KiB SHA-256 chunked transfer whenever the marshaled JSON frame exceeds 56,000 B).
func (f *PeerSessions) DispatchRemoteReview(ctx context.Context, swarmID string, mem *swarm.MemberRecord, task *swarm.TaskRecord, artifactDigest string, artifactBytes []byte) error {
	return f.remoteOperations().DispatchRemoteReview(ctx, swarmID, mem, task, artifactDigest, artifactBytes)
}

// SendWorkReport transmits an OpWorkReport frame back to peer (auto-chunking
// Content via 40 KiB SendTransfer + ArtifactTransferID + ArtifactSHA256 whenever
// ShouldChunkFrame(payload) is true) and delivers via sendFrameOrQueue.
func (f *PeerSessions) SendWorkReport(ctx context.Context, peer string, req WorkReportRequest) error {
	return f.remoteOperations().SendWorkReport(ctx, peer, req)
}

// SendWitnessReview transmits an OpWitnessReview frame back to peer via sendFrameOrQueue.
func (f *PeerSessions) SendWitnessReview(ctx context.Context, peer string, req WitnessReviewRequest) error {
	return f.remoteOperations().SendWitnessReview(ctx, peer, req)
}

// DispatchChildSwarmRaw implements swarm.FederationRawHookDispatcher (v2 only) and
// records the outbound RemoteChildRecord before wire emission so inbound
// blackboard_promote and child_rollup_return ownership checks stay fail-closed.
func (f *PeerSessions) DispatchChildSwarmRaw(ctx context.Context, peer, swarmID, parentTaskName, childSwarmID string, grantRaw, blackboardSeedRaw json.RawMessage) error {
	return f.remoteOperations().DispatchChildSwarmRaw(ctx, peer, swarmID, parentTaskName, childSwarmID, grantRaw, blackboardSeedRaw)
}

// PruneChildSwarmRaw implements swarm.FederationRawHookDispatcher (v2 only).
func (f *PeerSessions) PruneChildSwarmRaw(ctx context.Context, peer, swarmID, childSwarmID, reason string) error {
	return f.remoteOperations().PruneChildSwarmRaw(ctx, peer, swarmID, childSwarmID, reason)
}

// ReturnChildRollupRaw implements swarm.FederationRawHookDispatcher (v2 only),
// streaming optional proofArchive via 40 KiB Kind="proof_archive" chunks.
func (f *PeerSessions) ReturnChildRollupRaw(ctx context.Context, peer, swarmID, parentTaskName, childSwarmID string, rollupRaw json.RawMessage, proofArchive []byte) error {
	return f.remoteOperations().ReturnChildRollupRaw(ctx, peer, swarmID, parentTaskName, childSwarmID, rollupRaw, proofArchive)
}

// PromoteBlackboardRaw implements swarm.FederationRawHookDispatcher (v2 only;
// returns ErrRemoteParentUnsupported on v1 peers).
func (f *PeerSessions) PromoteBlackboardRaw(ctx context.Context, peer, swarmID string, entryRaw json.RawMessage) error {
	return f.remoteOperations().PromoteBlackboardRaw(ctx, peer, swarmID, entryRaw)
}

// RequestAccordVoteRaw implements swarm.FederationRawHookDispatcher.
func (f *PeerSessions) RequestAccordVoteRaw(ctx context.Context, peer, swarmID, memberName, gateID string, payload json.RawMessage) error {
	return f.remoteOperations().RequestAccordVoteRaw(ctx, peer, swarmID, memberName, gateID, payload)
}

// DispatchChildSwarmWithSync streams optional git_bundle code-sync chunks and sends
// child_swarm_dispatch (v2 only) to peer.
func (f *PeerSessions) DispatchChildSwarmWithSync(ctx context.Context, peer, swarmID, parentTaskName, childSwarmID string, grantRaw, blackboardSeedRaw json.RawMessage, codeSync *PreparedCodeSync) error {
	return f.remoteOperations().DispatchChildSwarmWithSync(ctx, peer, swarmID, parentTaskName, childSwarmID, grantRaw, blackboardSeedRaw, codeSync)
}

// ReturnChildRollupWithSync streams referenced output artifacts, optional reverse git_bundle
// code sync, and gzipped RemoteChildProofArchive (Kind="proof_archive"), then sends
// child_rollup_return carrying the signed ChildSwarmProofRollup.
func (f *PeerSessions) ReturnChildRollupWithSync(ctx context.Context, peer, swarmID, parentTaskName, childSwarmID string, rollupRaw json.RawMessage, proofArchive []byte, codeSync *PreparedCodeSync, extraArtifacts ...OutboundArtifactTransfer) error {
	return f.remoteOperations().ReturnChildRollupWithSync(ctx, peer, swarmID, parentTaskName, childSwarmID, rollupRaw, proofArchive, codeSync, extraArtifacts...)
}

func (f *PeerSessions) CheckAndRecordGrantNonce(key string, expiresAt, now time.Time) bool {
	if f == nil {
		return true
	}
	return f.remoteOperations().CheckAndRecordGrantNonce(key, expiresAt, now)
}

func (f *PeerSessions) UpsertRemoteChild(rec RemoteChildRecord) {
	if f != nil {
		f.remoteOperations().UpsertRemoteChild(rec)
	}
}

func (f *PeerSessions) deleteRemoteChild(id string) {
	if f != nil {
		f.remoteOperations().deleteRemoteChild(id)
	}
}

func (f *PeerSessions) recordOutboundChildForDispatch(peer, swarmID, parentTask, child string, grant json.RawMessage, sync *CodeSyncSpec) (bool, error) {
	if f == nil {
		return false, nil
	}
	return f.remoteOperations().recordOutboundChildForDispatch(peer, swarmID, parentTask, child, grant, sync)
}

func (f *PeerSessions) GetRemoteChild(id string) (RemoteChildRecord, bool) {
	if f == nil {
		return RemoteChildRecord{}, false
	}
	return f.remoteOperations().GetRemoteChild(id)
}

func (f *PeerSessions) ListRemoteChildren() []RemoteChildRecord {
	if f == nil {
		return nil
	}
	return f.remoteOperations().ListRemoteChildren()
}

func (f *PeerSessions) swarmMetadata(id string) ([]string, string) {
	if f == nil {
		return nil, ""
	}
	return f.remoteOperations().swarmMetadata(id)
}

func (f *PeerSessions) authorizeWorkReportCodeSync(swarmID, memberName, taskName string, wireGen uint64, cs *CodeSyncSpec) (string, uint64, error) {
	return f.remoteOperations().authorizeWorkReportCodeSync(swarmID, memberName, taskName, wireGen, cs)
}

func (f *PeerSessions) remoteOperations() *RemoteOperations {
	if f == nil {
		return nil
	}
	return f.operations
}
