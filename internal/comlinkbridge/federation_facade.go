package comlinkbridge

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/circuit"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/portus"
	"time"
)

// FederationBridge preserves the public federation API. Mutable transport state
// belongs to PeerSessions; dispatch, child and nonce state belongs to RemoteOperations.
// Explicit forwarding preserves nil-receiver behavior of the original facade.
type FederationBridge struct{ *PeerSessions }

func (f *FederationBridge) DaemonPublic() nex.Public {
	return f.sessionOwner().DaemonPublic()
}

func (f *FederationBridge) SetMaxCalls(maxCalls int) {
	f.sessionOwner().SetMaxCalls(maxCalls)
}

func (f *FederationBridge) IsAllowedParent(peerNumber, peerPubID string) bool {
	return f.sessionOwner().IsAllowedParent(peerNumber, peerPubID)
}

func (f *FederationBridge) IsWorkspacePeer(peerNumber, peerPubID string) bool {
	return f.sessionOwner().IsWorkspacePeer(peerNumber, peerPubID)
}

func (f *FederationBridge) TakeCompletedTransfer(peerNumber, transferID string) (kind, sha256Hex string, data []byte, ok bool) {
	return f.sessionOwner().TakeCompletedTransfer(peerNumber, transferID)
}

func (f *FederationBridge) PeekCircuitStreams(peerNumber string) []streamKey {
	return f.sessionOwner().PeekCircuitStreams(peerNumber)
}

func (f *FederationBridge) SetSelfNumber(num string) {
	f.sessionOwner().SetSelfNumber(num)
}

func (f *FederationBridge) SetAllowedParents(raw string) error {
	return f.sessionOwner().SetAllowedParents(raw)
}

func (f *FederationBridge) SetAllowedWorkers(raw string) error {
	return f.sessionOwner().SetAllowedWorkers(raw)
}

func (f *FederationBridge) IsAllowedWorker(peerNumber, peerPubID string) bool {
	return f.sessionOwner().IsAllowedWorker(peerNumber, peerPubID)
}

func (f *FederationBridge) SetWorkspacePeers(raw string) error {
	return f.sessionOwner().SetWorkspacePeers(raw)
}

func (f *FederationBridge) SetInboundHooks(h FederationHooks) {
	f.sessionOwner().SetInboundHooks(h)
}

func (f *FederationBridge) SetOnTaskProgress(fn func(ctx context.Context, meta InboundMessageContext, progress RemoteTaskProgress)) {
	f.sessionOwner().SetOnTaskProgress(fn)
}

func (f *FederationBridge) SetLocalCapacityProvider(fn func() HostCapacity) {
	f.sessionOwner().SetLocalCapacityProvider(fn)
}

func (f *FederationBridge) SetPeerCapacityFn(fn func(string, HostCapacity) HostCapacity) {
	f.sessionOwner().SetPeerCapacityFn(fn)
}

func (f *FederationBridge) CapacityForPeer(peerNumber string, baseCap HostCapacity) HostCapacity {
	return f.sessionOwner().CapacityForPeer(peerNumber, baseCap)
}

func (f *FederationBridge) StatePath() string {
	return f.sessionOwner().StatePath()
}

func (f *FederationBridge) ActiveDataLaneCount(peerNumber string) int {
	return f.sessionOwner().ActiveDataLaneCount(peerNumber)
}

func (f *FederationBridge) SetStateDir(dir string) error {
	return f.sessionOwner().SetStateDir(dir)
}

func (f *FederationBridge) SwapClient(client Carrier) {
	f.sessionOwner().SwapClient(client)
}

func (f *FederationBridge) StartBackground(parent context.Context) {
	f.sessionOwner().StartBackground(parent)
}

func (f *FederationBridge) Close() {
	f.sessionOwner().Close()
}

func (f *FederationBridge) PeerSupportsAgreementV3(peerNumber string) bool {
	return f.sessionOwner().PeerSupportsAgreementV3(peerNumber)
}

func (f *FederationBridge) CircuitInfo(peerNumber string) (CircuitSnapshot, bool) {
	return f.sessionOwner().CircuitInfo(peerNumber)
}

func (f *FederationBridge) PickHostForTaskFamily(modelFamily string) (string, int, bool) {
	return f.sessionOwner().PickHostForTaskFamily(modelFamily)
}

func (f *FederationBridge) SelectBestRemotePeerForTask(req swarm.RemotePeerSelectionRequest) (string, bool) {
	return f.sessionOwner().SelectBestRemotePeerForTask(req)
}

func (f *FederationBridge) PickHostForTask(modelFamily string) (string, HostCapacity, bool) {
	return f.sessionOwner().PickHostForTask(modelFamily)
}

func (f *FederationBridge) RegisterRemoteMember(ctx context.Context, swarmID string, mem *swarm.MemberRecord) (string, error) {
	return f.sessionOwner().RegisterRemoteMember(ctx, swarmID, mem)
}

func (f *FederationBridge) PeerCapacity(peerNumber string) (HostCapacity, bool) {
	return f.sessionOwner().PeerCapacity(peerNumber)
}

func (f *FederationBridge) DispatchRemoteTask(ctx context.Context, swarmID string, mem *swarm.MemberRecord, task *swarm.TaskRecord, witnessNames []string) error {
	return f.sessionOwner().DispatchRemoteTask(ctx, swarmID, mem, task, witnessNames)
}

func (f *FederationBridge) DispatchRemoteTaskWithNotes(ctx context.Context, swarmID string, mem *swarm.MemberRecord, task *swarm.TaskRecord, witnessNames []string, reworkNotes string) error {
	return f.sessionOwner().DispatchRemoteTaskWithNotes(ctx, swarmID, mem, task, witnessNames, reworkNotes)
}

func (f *FederationBridge) DispatchRemoteReview(ctx context.Context, swarmID string, mem *swarm.MemberRecord, task *swarm.TaskRecord, artifactDigest string, artifactBytes []byte) error {
	return f.sessionOwner().DispatchRemoteReview(ctx, swarmID, mem, task, artifactDigest, artifactBytes)
}

func (f *FederationBridge) SendWorkReport(ctx context.Context, peer string, req WorkReportRequest) error {
	return f.sessionOwner().SendWorkReport(ctx, peer, req)
}

func (f *FederationBridge) SendWitnessReview(ctx context.Context, peer string, req WitnessReviewRequest) error {
	return f.sessionOwner().SendWitnessReview(ctx, peer, req)
}

func (f *FederationBridge) CancelRemoteTask(ctx context.Context, req swarm.RemoteTaskCancelRequest) error {
	return f.sessionOwner().CancelRemoteTask(ctx, req)
}

func (f *FederationBridge) SendTaskProgress(ctx context.Context, peer string, progress RemoteTaskProgress) error {
	return f.sessionOwner().SendTaskProgress(ctx, peer, progress)
}

func (f *FederationBridge) SendMidTaskTaper(ctx context.Context, peerNum string, req MidTaskTaperRequest) (MidTaskTaperAck, error) {
	return f.sessionOwner().SendMidTaskTaper(ctx, peerNum, req)
}

func (f *FederationBridge) SendMidTaskTaperAck(ctx context.Context, peer string, ack MidTaskTaperAck) error {
	return f.sessionOwner().SendMidTaskTaperAck(ctx, peer, ack)
}

func (f *FederationBridge) SendTransfer(ctx context.Context, peerNumber, swarmID, memberName, taskName, kind string, payload []byte) (string, string, error) {
	return f.sessionOwner().SendTransfer(ctx, peerNumber, swarmID, memberName, taskName, kind, payload)
}

func (f *FederationBridge) DispatchChildSwarmRaw(ctx context.Context, peer, swarmID, parentTaskName, childSwarmID string, grantRaw, blackboardSeedRaw json.RawMessage) error {
	return f.sessionOwner().DispatchChildSwarmRaw(ctx, peer, swarmID, parentTaskName, childSwarmID, grantRaw, blackboardSeedRaw)
}

func (f *FederationBridge) PruneChildSwarmRaw(ctx context.Context, peer, swarmID, childSwarmID, reason string) error {
	return f.sessionOwner().PruneChildSwarmRaw(ctx, peer, swarmID, childSwarmID, reason)
}

func (f *FederationBridge) ReturnChildRollupRaw(ctx context.Context, peer, swarmID, parentTaskName, childSwarmID string, rollupRaw json.RawMessage, proofArchive []byte) error {
	return f.sessionOwner().ReturnChildRollupRaw(ctx, peer, swarmID, parentTaskName, childSwarmID, rollupRaw, proofArchive)
}

func (f *FederationBridge) PromoteBlackboardRaw(ctx context.Context, peer, swarmID string, entryRaw json.RawMessage) error {
	return f.sessionOwner().PromoteBlackboardRaw(ctx, peer, swarmID, entryRaw)
}

func (f *FederationBridge) RequestAccordVoteRaw(ctx context.Context, peer, swarmID, memberName, gateID string, payload json.RawMessage) error {
	return f.sessionOwner().RequestAccordVoteRaw(ctx, peer, swarmID, memberName, gateID, payload)
}

func (f *FederationBridge) SendRawOp(ctx context.Context, peer string, op remoteOpMessage) error {
	return f.sessionOwner().SendRawOp(ctx, peer, op)
}

func (f *FederationBridge) DispatchChildSwarmWithSync(ctx context.Context, peer, swarmID, parentTaskName, childSwarmID string, grantRaw, blackboardSeedRaw json.RawMessage, codeSync *PreparedCodeSync) error {
	return f.sessionOwner().DispatchChildSwarmWithSync(ctx, peer, swarmID, parentTaskName, childSwarmID, grantRaw, blackboardSeedRaw, codeSync)
}

func (f *FederationBridge) ReturnChildRollupWithSync(ctx context.Context, peer, swarmID, parentTaskName, childSwarmID string, rollupRaw json.RawMessage, proofArchive []byte, codeSync *PreparedCodeSync, extraArtifacts ...OutboundArtifactTransfer) error {
	return f.sessionOwner().ReturnChildRollupWithSync(ctx, peer, swarmID, parentTaskName, childSwarmID, rollupRaw, proofArchive, codeSync, extraArtifacts...)
}

func (f *FederationBridge) DualLaneEnabled() bool {
	return f.sessionOwner().DualLaneEnabled()
}

func (f *FederationBridge) BindBulkCall(peerNumber, bulkCallID string) error {
	return f.sessionOwner().BindBulkCall(peerNumber, bulkCallID)
}

func (f *FederationBridge) EnsureDualLaneBulkCall(ctx context.Context, peerNumber string) (string, error) {
	return f.sessionOwner().EnsureDualLaneBulkCall(ctx, peerNumber)
}

func (f *FederationBridge) ProbeRepoHeads(ctx context.Context, peerNumber, repoFingerprint string) ([]string, error) {
	return f.sessionOwner().ProbeRepoHeads(ctx, peerNumber, repoFingerprint)
}

func (f *FederationBridge) ProbeRepoHeadsWithURIs(ctx context.Context, peerNumber, repoFingerprint string, workspaceURIs []string) ([]string, error) {
	return f.sessionOwner().ProbeRepoHeadsWithURIs(ctx, peerNumber, repoFingerprint, workspaceURIs)
}

func (f *FederationBridge) ProbeRepoHeadsStatusWithURIs(ctx context.Context, peerNumber, repoFingerprint string, workspaceURIs []string) (RepoSyncProbeResult, error) {
	return f.sessionOwner().ProbeRepoHeadsStatusWithURIs(ctx, peerNumber, repoFingerprint, workspaceURIs)
}

func (f *FederationBridge) SendHeartbeats(ctx context.Context) {
	f.sessionOwner().SendHeartbeats(ctx)
}

func (f *FederationBridge) CloseRemoteMember(ctx context.Context, swarmID string, mem *swarm.MemberRecord) error {
	return f.sessionOwner().CloseRemoteMember(ctx, swarmID, mem)
}

func (f *FederationBridge) HandleEvent(ctx context.Context, ev Event) bool {
	return f.sessionOwner().HandleEvent(ctx, ev)
}

func (f *FederationBridge) MarkAllReconnecting() {
	f.sessionOwner().MarkAllReconnecting()
}

func (f *FederationBridge) TriggerRedialAll() {
	f.sessionOwner().TriggerRedialAll()
}

func (f *FederationBridge) WakeRedialAll() {
	f.sessionOwner().WakeRedialAll()
}

func (f *FederationBridge) ReapExpiredRemoteLeases(now time.Time) []RemoteDispatchRecord {
	return f.sessionOwner().ReapExpiredRemoteLeases(now)
}

func (f *FederationBridge) ClearAll() {
	f.sessionOwner().ClearAll()
}

func (f *FederationBridge) LoadState() error {
	return f.sessionOwner().LoadState()
}

func (f *FederationBridge) SendWorkspaceAnnounceToPeer(ctx context.Context, peerNum string, announce swarm.RemoteWorkspaceAnnounce) error {
	return f.sessionOwner().SendWorkspaceAnnounceToPeer(ctx, peerNum, announce)
}

func (f *FederationBridge) HasOnlineWorkspacePeers() bool {
	return f.sessionOwner().HasOnlineWorkspacePeers()
}

func (f *FederationBridge) BroadcastWorkspaceDigestIfChanged(ctx context.Context, announce swarm.RemoteWorkspaceAnnounce) error {
	return f.sessionOwner().BroadcastWorkspaceDigestIfChanged(ctx, announce)
}

func (f *FederationBridge) BroadcastWorkspaceDigestsIfChanged(ctx context.Context, announces []swarm.RemoteWorkspaceAnnounce) error {
	return f.sessionOwner().BroadcastWorkspaceDigestsIfChanged(ctx, announces)
}

func (f *FederationBridge) BroadcastWorkspaceAnnounce(ctx context.Context, announce swarm.RemoteWorkspaceAnnounce) error {
	return f.sessionOwner().BroadcastWorkspaceAnnounce(ctx, announce)
}

func (f *FederationBridge) BroadcastWorkspaceLeaseDelta(ctx context.Context, delta swarm.RemoteWorkspaceLeaseDelta) error {
	return f.sessionOwner().BroadcastWorkspaceLeaseDelta(ctx, delta)
}

func (f *FederationBridge) SendWorkspaceMessage(ctx context.Context, peerPrefix string, ev swarm.WorkspaceEvent) error {
	return f.sessionOwner().SendWorkspaceMessage(ctx, peerPrefix, ev)
}

func (f *FederationBridge) BroadcastWorkspaceBlackboard(ctx context.Context, ev swarm.WorkspaceEvent) error {
	return f.sessionOwner().BroadcastWorkspaceBlackboard(ctx, ev)
}

func (f *FederationBridge) RefreshWorkspaceAnnounces(ctx context.Context) {
	f.sessionOwner().RefreshWorkspaceAnnounces(ctx)
}

func (f *FederationBridge) ReserveRemoteSlot(peer, slotKey string, now time.Time) {
	f.sessionOwner().ReserveRemoteSlot(peer, slotKey, now)
}

func (f *FederationBridge) SelectHostForProfile(profile TaskProfile) ScoreHostResult {
	return f.sessionOwner().SelectHostForProfile(profile)
}

func (f *FederationBridge) SelectHostForTaskProfile(req swarm.RemoteHostProfileRequest) swarm.RemoteHostProfileSelection {
	return f.sessionOwner().SelectHostForTaskProfile(req)
}

func (f *FederationBridge) SelectBestRemotePeer(req PeerSelectionRequest) (string, bool) {
	return f.sessionOwner().SelectBestRemotePeer(req)
}

func (f *FederationBridge) CheckAndRecordGrantNonce(key string, expiresAt, now time.Time) bool {
	return f.sessionOwner().CheckAndRecordGrantNonce(key, expiresAt, now)
}

func (f *FederationBridge) UpsertRemoteChild(rec RemoteChildRecord) {
	f.sessionOwner().UpsertRemoteChild(rec)
}

func (f *FederationBridge) GetRemoteChild(id string) (RemoteChildRecord, bool) {
	return f.sessionOwner().GetRemoteChild(id)
}

func (f *FederationBridge) ListRemoteChildren() []RemoteChildRecord {
	return f.sessionOwner().ListRemoteChildren()
}

func (f *FederationBridge) UpsertVerifiedPeerProfile(peerNumber string, cred circuit.Credential, signed SignedIntroduction) error {
	return f.sessionOwner().UpsertVerifiedPeerProfile(peerNumber, cred, signed)
}

func (f *FederationBridge) UpsertPeerProfileWithKey(peerNumber string, ownerPub ed25519.PublicKey, signed SignedIntroduction) error {
	return f.sessionOwner().UpsertPeerProfileWithKey(peerNumber, ownerPub, signed)
}

func (f *FederationBridge) UpsertWhoisResult(res WhoisResult) error {
	return f.sessionOwner().UpsertWhoisResult(res)
}

func (f *FederationBridge) PeerProfile(peerNumber string) (PeerProfileSnapshot, bool) {
	return f.sessionOwner().PeerProfile(peerNumber)
}

func (f *FederationBridge) PublishLocalProfile(ctx context.Context, profile IntroductionProfile) (IntroductionProfile, error) {
	return f.sessionOwner().PublishLocalProfile(ctx, profile)
}

func (f *FederationBridge) RefreshPeerProfile(ctx context.Context, peerNumber string) (WhoisResult, error) {
	return f.sessionOwner().RefreshPeerProfile(ctx, peerNumber)
}

func (f *FederationBridge) FederationStatus() swarm.FederationStatusSnapshot {
	return f.sessionOwner().FederationStatus()
}

func (f *FederationBridge) ListFederationPeersForSwarm(ctx context.Context, req swarm.FederationPeerQuery) ([]swarm.FederationPeerInfo, error) {
	return f.sessionOwner().ListFederationPeersForSwarm(ctx, req)
}

func (f *FederationBridge) ListFederationPeers(ctx context.Context, req swarm.FederationPeerQuery) ([]swarm.FederationPeerInfo, error) {
	return f.sessionOwner().ListFederationPeers(ctx, req)
}

func (f *FederationBridge) SendWorkspaceDigestIfChanged(ctx context.Context, peerNum string, announce swarm.RemoteWorkspaceAnnounce) (sentAnnounce bool, sentDigest bool, err error) {
	return f.sessionOwner().SendWorkspaceDigestIfChanged(ctx, peerNum, announce)
}

func (f *FederationBridge) SendWorkspaceDigestsIfChanged(ctx context.Context, peerNum string, announces []swarm.RemoteWorkspaceAnnounce) (sentAnnounces int, sentDigestFrames int, err error) {
	return f.sessionOwner().SendWorkspaceDigestsIfChanged(ctx, peerNum, announces)
}

func (f *FederationBridge) SendTransferPipelined(ctx context.Context, peerNumber, swarmID, memberName, taskName, kind string, payload []byte) (string, string, error) {
	return f.sessionOwner().SendTransferPipelined(ctx, peerNumber, swarmID, memberName, taskName, kind, payload)
}

func (f *FederationBridge) SetPortusDirs(stageDir, recvDir string) error {
	return f.sessionOwner().SetPortusDirs(stageDir, recvDir)
}

func (f *FederationBridge) SetPortusThresholdBytes(threshold int64) {
	f.sessionOwner().SetPortusThresholdBytes(threshold)
}

func (f *FederationBridge) StageAuthorizedArtifact(peerNum, swarmID, taskName, slot string, data []byte) (string, int64, error) {
	return f.sessionOwner().StageAuthorizedArtifact(peerNum, swarmID, taskName, slot, data)
}

func (f *FederationBridge) FetchArtifactRange(ctx context.Context, peerNum, swarmID, taskName, slot, sha256Hex string, offset int64, length int) ([]byte, bool, int64, error) {
	return f.sessionOwner().FetchArtifactRange(ctx, peerNum, swarmID, taskName, slot, sha256Hex, offset, length)
}

func (f *FederationBridge) PullVerifiedArtifact(ctx context.Context, peerNum, swarmID, memberName, taskName string, generation uint64, slot string, signed *SignedWorkReportManifest, destPath string, opts portus.Options) (portus.Result, error) {
	return f.sessionOwner().PullVerifiedArtifact(ctx, peerNum, swarmID, memberName, taskName, generation, slot, signed, destPath, opts)
}

func (f *FederationBridge) sessionOwner() *PeerSessions {
	if f == nil {
		return nil
	}
	return f.PeerSessions
}
