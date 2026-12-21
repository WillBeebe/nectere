package comlinkbridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	statebackend "github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
)

func enableFederationJournal(t *testing.T) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "rollback-guard")
	raw := []byte("#!/bin/sh\nprintf '%s\\n' '{\"reader_version\":1,\"writer_version\":0,\"rollback_epoch\":1,\"release\":\"p20-reader-v1\"}'\n")
	must(t, os.WriteFile(path, raw, 0700))
	digest := sha256.Sum256(raw)
	t.Setenv(statebackend.EnvOperationJournal, "1")
	t.Setenv(statebackend.EnvRollbackGuardBinary, path)
	t.Setenv(statebackend.EnvRollbackGuardSHA256, hex.EncodeToString(digest[:]))
}
func remoteAdmissionFixture(id, nonce string) RemoteOperationRecord {
	now := time.Now().UTC()
	return RemoteOperationRecord{OperationRecord: state.OperationRecord{FormatVersion: 1, OperationID: id, Revision: 1, Kind: OpChildSwarmDispatch, Phase: state.OperationIntended, Actor: "authenticated-peer", FenceOwner: "peer-fence", RootSwarmID: "root", SwarmID: "root", ChildSwarmID: "child-" + id, PayloadHash: state.OperationDigest([]byte(id)), CreatedAt: now, UpdatedAt: now}, Direction: "inbound", PeerNumber: "peer", PeerPublicID: "public", NonceKey: nonce}
}
func TestRemoteJournalNonceOperationAtomicRestart(t *testing.T) {
	enableFederationJournal(t)
	for _, backend := range []string{FederationStoreSQLite, FederationStoreJSON} {
		t.Run(backend, func(t *testing.T) {
			dir := t.TempDir()
			f := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: dir, StoreBackend: backend})
			must(t, f.InitializationError())
			r := remoteAdmissionFixture("first", "nonce")
			nonce := SeenGrantNonce{Key: "nonce", ExpiresAt: time.Now().Add(time.Hour), SeenAt: time.Now()}
			stored, created, err := f.persistence.admitOperation(r, &nonce)
			must(t, err)
			if !created {
				t.Fatal("new admission not created")
			}
			// A stale detached queue/session snapshot must not erase admitted authority.
			f.persistence.persistFreshSnapshot()
			f.Close()
			f = newTestFedBridge(t, nil, nil, FederationOptions{DataDir: dir, StoreBackend: backend})
			must(t, f.InitializationError())
			same, created, err := f.persistence.admitOperation(r, &nonce)
			must(t, err)
			if created || same.OperationID != stored.OperationID {
				t.Fatal("duplicate did not retrieve original")
			}
			altered := r
			altered.PayloadHash = state.OperationDigest([]byte("conflict"))
			_, _, err = f.persistence.admitOperation(altered, &nonce)
			if !errors.Is(err, ErrRemoteOperationConflict) {
				t.Fatalf("payload mismatch admitted: %v", err)
			}
			if !f.CheckAndRecordGrantNonce("nonce", nonce.ExpiresAt, time.Now()) {
				t.Fatal("restart lost replay fence")
			}
			read, err := ReadFederationDurability(dir)
			must(t, err)
			if len(read) != 1 || len(read[0].Operations) != 1 {
				t.Fatalf("journal missing: %+v", read)
			}
		})
	}
}
func TestRemoteJournalNonceCapacityRetainsValidityAcrossRestart(t *testing.T) {
	enableFederationJournal(t)
	dir := t.TempDir()
	f := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: dir})
	p := f.persistence
	p.mu.Lock()
	now := time.Now().UTC()
	for i := range DefaultMsgIDCacheMax {
		key := fmt.Sprintf("nonce-%d", i)
		p.journalNonces[key] = SeenGrantNonce{Key: key, SeenAt: now, ExpiresAt: now.Add(time.Hour)}
	}
	must(t, p.saveJournalLocked())
	p.mu.Unlock()
	r := remoteAdmissionFixture("new", "overflow")
	_, _, err := p.admitOperation(r, &SeenGrantNonce{Key: "overflow", ExpiresAt: now.Add(time.Hour), SeenAt: now})
	if !errors.Is(err, ErrGrantNonceCapacity) {
		t.Fatalf("capacity did not reject: %v", err)
	}
	f.Close()
	restored := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: dir})
	must(t, restored.InitializationError())
	if !restored.CheckAndRecordGrantNonce("nonce-0", now.Add(time.Hour), now) {
		t.Fatal("old valid nonce evicted at capacity")
	}
}
func TestRemoteJournalPersistenceFailureFailsClosed(t *testing.T) {
	enableFederationJournal(t)
	dir := t.TempDir()
	f := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: dir, StoreBackend: FederationStoreJSON})
	// Rename cannot replace a directory, deterministically failing required storage.
	must(t, os.Mkdir(filepath.Join(dir, FederationStateFilename), 0700))
	r := remoteAdmissionFixture("failed", "nonce")
	_, created, err := f.persistence.admitOperation(r, &SeenGrantNonce{Key: "nonce", ExpiresAt: time.Now().Add(time.Hour)})
	if err == nil || created || f.InitializationError() == nil {
		t.Fatalf("failed persistence acknowledged: created=%v err=%v init=%v", created, err, f.InitializationError())
	}
	if !f.CheckAndRecordGrantNonce("other", time.Now().Add(time.Hour), time.Now()) {
		t.Fatal("admitted after uncertain storage failure")
	}
}
func TestRemoteJournalDispatchRestartDoesNotRetryOrExpire(t *testing.T) {
	enableFederationJournal(t)
	dir := t.TempDir()
	peer := testPeerNum("journal0", "r")
	f := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: dir})
	must(t, f.InitializationError())
	f.mu.Lock()
	f.circuits[peer] = &hostCircuit{peerNumber: peer, state: CircuitOnline, protoVersion: ComlinkProtoV2, streams: make(map[streamKey]*virtualStream)}
	f.memberToPeer[memberKey("root", "worker")] = peer
	f.mu.Unlock()
	op := remoteOpMessage{NectereOp: OpTaskDispatch, MsgID: "attempt", SwarmID: "root", MemberName: "worker", TaskName: "task", Generation: 3}
	op, _, err := f.prepareDurableOutbound(peer, op)
	must(t, err)
	r, _ := f.RemoteOperation(op.OperationID)
	_, err = f.persistence.updateOperation(r.OperationID, r.Revision, func(r *RemoteOperationRecord) error { r.Phase = state.OperationDispatching; return nil })
	must(t, err)
	f.recordDispatchAndReserve(RemoteDispatchRecord{SwarmID: "root", TaskName: "task", MemberName: "worker", Generation: 3, PeerNumber: peer, DispatchedAt: time.Now().Add(-24 * time.Hour)})
	f.Close()
	restored := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: dir})
	must(t, restored.InitializationError())
	r, ok := restored.RemoteOperation(op.OperationID)
	if !ok || r.Phase != state.OperationUnknown {
		t.Fatalf("lost uncertain attempt: %+v", r)
	}
	if expired := restored.ReapExpiredRemoteLeases(time.Now().Add(48 * time.Hour)); len(expired) != 0 {
		t.Fatal("unknown dispatch allocation expired")
	}
	if !restored.HasUnresolvedRemoteOperation("root", "worker", "task", 3) {
		t.Fatal("unknown dispatch not discoverable")
	}
}
func TestRemoteJournalInboundCallbackDeduplicatesAcrossRestart(t *testing.T) {
	enableFederationJournal(t)
	dir := t.TempDir()
	peer := testPeerNum("journal0", "r")
	var calls atomic.Int32
	makeHandler := func() (*FederationBridge, *InboundDaemonHandler) {
		f := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: dir, AllowedParentsRaw: peer})
		h := &InboundDaemonHandler{fed: f, opts: InboundDaemonOptions{OnInboundTaskDispatch: func(context.Context, InboundMessageContext, remoteOpMessage) error { calls.Add(1); return nil }}}
		return f, h
	}
	f, h := makeHandler()
	op := remoteOpMessage{NectereOp: OpTaskDispatch, SwarmID: "root", MemberName: "worker", TaskName: "task", Generation: 1}
	meta := InboundMessageContext{PeerNumber: peer, PeerPubID: "pub", ProtoVersion: ComlinkProtoV2}
	must(t, h.HandleTaskDispatch(context.Background(), meta, op))
	f.Close()
	_, h = makeHandler()
	if err := h.HandleTaskDispatch(context.Background(), meta, op); !errors.Is(err, ErrRemoteOutcomeUnknown) {
		t.Fatalf("restart retried callback: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("callback invoked %d times", calls.Load())
	}
}
func TestRemoteJournalConfirmedReceiptBytesDetached(t *testing.T) {
	enableFederationJournal(t)
	f := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: t.TempDir()})
	r := remoteAdmissionFixture("receipt", "")
	r, _, err := f.persistence.admitOperation(r, nil)
	must(t, err)
	raw := []byte("signed  bytes\n")
	r, err = f.persistence.updateOperation(r.OperationID, r.Revision, func(r *RemoteOperationRecord) error {
		r.Phase = state.OperationConfirmed
		r.LastVerifiedReceipt = raw
		r.ReceiptHash = state.OperationDigest(raw)
		return nil
	})
	must(t, err)
	r.LastVerifiedReceipt[0] = 'X'
	got, _ := f.RemoteOperation(r.OperationID)
	if string(got.LastVerifiedReceipt) != string(raw) {
		t.Fatal("reader aliases authority receipt")
	}
	data, err := json.Marshal(got)
	must(t, err)
	var roundtrip RemoteOperationRecord
	must(t, json.Unmarshal(data, &roundtrip))
	if string(roundtrip.LastVerifiedReceipt) != string(raw) {
		t.Fatal("receipt bytes changed")
	}
}

func TestRemoteJournalChildAdoptsCommittedChildAfterRestart(t *testing.T) {
	enableFederationJournal(t)
	dir, mgr := newDaemonMgr(t, "journal-child")
	peer := testPeerNum("parent00", "p")
	signer, pub := mustID(t)
	f := newTestFedBridge(t, nil, mgr, FederationOptions{DataDir: dir, AllowedParentsRaw: peer})
	must(t, f.InitializationError())
	h, err := NewInboundDaemonHandler(mgr, f, InboundDaemonOptions{DataDir: dir, CompletionPollInterval: -1})
	must(t, err)
	defer h.Close()
	grant := makeSignedGrant(signer, "parent", "goal", "task", "swm-journal-child", f.DaemonPublic().ID(), 1, 4, nil, time.Now().Add(time.Hour))
	raw := marshalGrantPayload(grant, &pub, "recover child")
	meta := InboundMessageContext{PeerNumber: peer, PeerPubID: pub.ID(), ProtoVersion: ComlinkProtoV2}
	attempt, _, err := h.admitChild(meta, grant, "task", raw, nil, nil, time.Now().Add(time.Hour), time.Now().UTC())
	must(t, err)
	must(t, attempt.checkpoint("coordinator_known", "recorded-coordinator"))
	id := f.daemonIdentity()
	_, err = mgr.InitRemoteChildSwarm(context.Background(), swarm.InitRemoteChildSwarmRequest{Grant: grant, GrantChain: []swarm.DelegationGrant{grant}, RootAuthorityPub: &pub, ParentTaskName: "task", GoalPurpose: "recover child", CoordinatorConvID: "recorded-coordinator", CoordinatorIdentity: &id})
	must(t, err)
	// Crash after child persistence, before federation binding/seed/checkpoint.
	attempt.release()
	h.Close()
	f.Close()
	f = newTestFedBridge(t, nil, mgr, FederationOptions{DataDir: dir, AllowedParentsRaw: peer})
	must(t, f.InitializationError())
	h, err = NewInboundDaemonHandler(mgr, f, InboundDaemonOptions{DataDir: dir, CompletionPollInterval: -1})
	must(t, err)
	defer h.Close()
	must(t, h.HandleChildSwarmDispatch(context.Background(), meta, "parent", "task", grant.ChildSwarmID, raw, nil, nil))
	must(t, h.HandleChildSwarmDispatch(context.Background(), meta, "parent", "task", grant.ChildSwarmID, raw, nil, nil))
	rec, ok := f.GetRemoteChild(grant.ChildSwarmID)
	if !ok || rec.CoordinatorConvID != "recorded-coordinator" || rec.DelegationGrantHash != swarm.DelegationGrantHash(grant) {
		t.Fatalf("did not adopt same child: %+v", rec)
	}
	records := f.RemoteOperationsSnapshot()
	if len(records) != 1 || records[0].Phase != state.OperationConfirmed {
		t.Fatalf("child admission not durably completed: %+v", records)
	}
}

type lostCoordinatorAckLS struct {
	*inboundRunnerMockLS
	calls atomic.Int32
}

func (l *lostCoordinatorAckLS) StartCascade(ctx context.Context, p lsclient.StartCascadeParams) (string, error) {
	l.calls.Add(1)
	_, err := l.inboundRunnerMockLS.StartCascade(ctx, p)
	if err != nil {
		return "", err
	}
	return "", context.DeadlineExceeded
}
func TestRemoteJournalLostCoordinatorAckNeverLaunchesTwice(t *testing.T) {
	enableFederationJournal(t)
	dir, mgr := newDaemonMgr(t, "lost-child")
	peer := testPeerNum("parent00", "p")
	signer, pub := mustID(t)
	f := newTestFedBridge(t, nil, mgr, FederationOptions{DataDir: dir, AllowedParentsRaw: peer})
	ls := &lostCoordinatorAckLS{inboundRunnerMockLS: newInboundRunnerMockLS("lost")}
	h, err := NewInboundDaemonHandler(mgr, f, InboundDaemonOptions{DataDir: dir, LS: ls, CompletionPollInterval: -1})
	must(t, err)
	defer h.Close()
	grant := makeSignedGrant(signer, "parent", "goal", "task", "swm-journal-lost", f.DaemonPublic().ID(), 1, 4, nil, time.Now().Add(time.Hour))
	raw := marshalGrantPayload(grant, &pub, "uncertain coordinator")
	meta := InboundMessageContext{PeerNumber: peer, PeerPubID: pub.ID(), ProtoVersion: ComlinkProtoV2}
	if err := h.HandleChildSwarmDispatch(context.Background(), meta, "parent", "task", grant.ChildSwarmID, raw, nil, nil); !errors.Is(err, ErrRemoteOutcomeUnknown) {
		t.Fatalf("missing unknown outcome: %v", err)
	}
	h.Close()
	f.Close()
	f = newTestFedBridge(t, nil, mgr, FederationOptions{DataDir: dir, AllowedParentsRaw: peer})
	h, err = NewInboundDaemonHandler(mgr, f, InboundDaemonOptions{DataDir: dir, LS: ls, CompletionPollInterval: -1})
	must(t, err)
	defer h.Close()
	if err := h.HandleChildSwarmDispatch(context.Background(), meta, "parent", "task", grant.ChildSwarmID, raw, nil, nil); !errors.Is(err, ErrRemoteOutcomeUnknown) {
		t.Fatalf("unknown coordinator retried: %v", err)
	}
	if ls.calls.Load() != 1 {
		t.Fatalf("launched %d coordinators", ls.calls.Load())
	}
}

func TestRemoteJournalAmbiguousSendDoesNotReplay(t *testing.T) {
	enableFederationJournal(t)
	dir := t.TempDir()
	peer := testPeerNum("worker00", "w")
	client, srv := startCL2FakeHandset(t, testPeerNum("parent00", "p"), true, nil)
	srv.mu.Lock()
	srv.sayOutcome = &DeliveryEnvelope{Outcome: OutcomeUnknown, Reason: "remote accepted but acknowledgement lost"}
	srv.mu.Unlock()
	f := newTestFedBridge(t, client, nil, FederationOptions{DataDir: dir})
	f.mu.Lock()
	f.circuits[peer] = &hostCircuit{peerNumber: peer, state: CircuitOnline, protoVersion: ComlinkProtoV2, callID: "call", answered: true, streams: make(map[streamKey]*virtualStream)}
	f.callToPeer["call"] = peer
	f.mu.Unlock()
	op, raw, err := f.prepareDurableOutbound(peer, remoteOpMessage{NectereOp: OpTaskDispatch, MsgID: "stable-message", SwarmID: "root", TaskName: "task", MemberName: "worker", Generation: 2})
	must(t, err)
	if err = f.sendFrameOrQueue(context.Background(), peer, "call", op, raw); !errors.Is(err, ErrRemoteOutcomeUnknown) {
		t.Fatalf("uncertain send collapsed: %v", err)
	}
	mustRecv(t, srv.sayCh, time.Second, "first transport attempt")
	if err = f.sendFrameOrQueue(context.Background(), peer, "call", op, raw); !errors.Is(err, ErrRemoteOutcomeUnknown) {
		t.Fatalf("repeat did not retain unknown: %v", err)
	}
	select {
	case <-srv.sayCh:
		t.Fatal("ambiguous send retried")
	default:
	}
	f.mu.Lock()
	queued := len(f.circuits[peer].queuedOutbound)
	f.mu.Unlock()
	if queued != 0 {
		t.Fatal("unknown was put on blind replay queue")
	}
	f.Close()
	f = newTestFedBridge(t, client, nil, FederationOptions{DataDir: dir})
	must(t, f.InitializationError())
	if err = f.sendFrameOrQueue(context.Background(), peer, "call", op, raw); !errors.Is(err, ErrRemoteOutcomeUnknown) {
		t.Fatalf("restart retried unknown: %v", err)
	}
	select {
	case <-srv.sayCh:
		t.Fatal("restart emitted second attempt")
	default:
	}
	if err := f.CloseRemoteMember(context.Background(), "root", &swarm.MemberRecord{Name: "worker"}); !errors.Is(err, ErrRemoteOutcomeUnknown) {
		t.Fatal("uncertain member close released routing")
	}
	if err := f.CancelRemoteTask(context.Background(), swarm.RemoteTaskCancelRequest{SwarmID: "root", MemberName: "worker", TaskName: "task", Generation: 2}); !errors.Is(err, ErrRemoteOutcomeUnknown) {
		t.Fatal("offline cancel acknowledged completion")
	}
}

func TestRemoteJournalCapacityRetainsUnknownBeyondHeartbeat(t *testing.T) {
	enableFederationJournal(t)
	f := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: t.TempDir()})
	peer := testPeerNum("worker00", "w")
	op, _, err := f.prepareDurableOutbound(peer, remoteOpMessage{NectereOp: OpTaskDispatch, MsgID: "capacity", SwarmID: "root", MemberName: "worker", TaskName: "task", Generation: 1})
	must(t, err)
	r, _ := f.RemoteOperation(op.OperationID)
	_, err = f.persistence.updateOperation(r.OperationID, r.Revision, func(r *RemoteOperationRecord) error {
		r.Phase = state.OperationUnknown
		r.Reason = "lost ack"
		return nil
	})
	must(t, err)
	f.mu.Lock()
	now := time.Now().Add(24 * time.Hour)
	c := &hostCircuit{peerNumber: peer, capacity: HostCapacity{FreeSlots: 1, UpdatedAt: now}}
	capacity := f.effectiveCapacityLocked(c, now)
	f.mu.Unlock()
	if capacity.FreeSlots != 0 {
		t.Fatal("fresh heartbeat/TTL released uncertain durable slot")
	}
}

func TestRemoteJournalExclusiveOwnerAndQueuedConflict(t *testing.T) {
	enableFederationJournal(t)
	dir := t.TempDir()
	first := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: dir, StoreBackend: FederationStoreJSON})
	must(t, first.InitializationError())
	second := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: dir, StoreBackend: FederationStoreJSON})
	if second.InitializationError() == nil {
		t.Fatal("second writer acquired same federation authority")
	}
	op := remoteOpMessage{NectereOp: OpTaskDispatch, MsgID: "first", SwarmID: "root", MemberName: "worker", TaskName: "task", TaskID: "task-id", Generation: 1, Content: "original"}
	_, _, err := first.prepareDurableOutbound("peer", op)
	must(t, err)
	op.MsgID = "second"
	op.Content = "changed"
	if _, _, err := first.prepareDurableOutbound("peer", op); !errors.Is(err, ErrRemoteOutcomeUnknown) {
		t.Fatalf("conflicting queued intent could release allocation: %v", err)
	}
	first.Close()
	third := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: dir, StoreBackend: FederationStoreJSON})
	must(t, third.InitializationError())
}

type remoteRecoveryAuthority struct {
	mockFedSwarms
	queries atomic.Int32
}

func (a *remoteRecoveryAuthority) RemoteCompletionReceipt(swarmID, member, task string, gen uint64, kind, taskID string) ([]byte, error) {
	a.queries.Add(1)
	if swarmID != "root" || member != "worker" || task != "task" || gen != 3 || kind != OpTaskDispatch || taskID != "signed-task" {
		return nil, errors.New("receipt binding mismatch")
	}
	return []byte("verified domain authority receipt"), nil
}
func TestRemoteJournalStartupAdoptsVerifiedDomainReceipt(t *testing.T) {
	enableFederationJournal(t)
	dir := t.TempDir()
	authority := new(remoteRecoveryAuthority)
	f := newTestFedBridge(t, nil, authority, FederationOptions{DataDir: dir})
	op, _, err := f.prepareDurableOutbound("peer", remoteOpMessage{NectereOp: OpTaskDispatch, MsgID: "adopt", SwarmID: "root", MemberName: "worker", TaskName: "task", TaskID: "signed-task", Generation: 3})
	must(t, err)
	r, _ := f.RemoteOperation(op.OperationID)
	_, err = f.persistence.updateOperation(r.OperationID, r.Revision, func(r *RemoteOperationRecord) error { r.Phase = state.OperationDispatching; return nil })
	must(t, err)
	f.Close()
	f = newTestFedBridge(t, nil, authority, FederationOptions{DataDir: dir})
	must(t, f.InitializationError())
	r, ok := f.RemoteOperation(op.OperationID)
	if !ok || r.Phase != state.OperationConfirmed || authority.queries.Load() != 1 || string(r.LastVerifiedReceipt) != "verified domain authority receipt" {
		t.Fatalf("existing completion not adopted: %+v", r)
	}
	if f.HasUnresolvedRemoteOperation("root", "worker", "task", 3) {
		t.Fatal("verified completed operation remains unresolved")
	}
}

func TestRemoteJournalBackendChangeCannotForgetAdmission(t *testing.T) {
	enableFederationJournal(t)
	dir := t.TempDir()
	f := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: dir, StoreBackend: FederationStoreJSON})
	r := remoteAdmissionFixture("migrated", "nonce")
	r, _, err := f.persistence.admitOperation(r, &SeenGrantNonce{Key: "nonce", ExpiresAt: time.Now().Add(time.Hour)})
	must(t, err)
	_, err = f.persistence.updateOperation(r.OperationID, r.Revision, func(r *RemoteOperationRecord) error {
		r.Phase = state.OperationUnknown
		r.Reason = "prior attempt"
		return nil
	})
	must(t, err)
	f.Close()
	sqlOwner := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: dir, StoreBackend: FederationStoreSQLite})
	must(t, sqlOwner.InitializationError())
	restored, ok := sqlOwner.RemoteOperation(r.OperationID)
	if !ok || restored.Phase != state.OperationUnknown {
		t.Fatalf("guarded JSON import lost journal: %+v", restored)
	}
	sqlOwner.Close()
	jsonOwner := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: dir, StoreBackend: FederationStoreJSON})
	if jsonOwner.InitializationError() == nil {
		t.Fatal("backend switch bypassed durable SQL authority")
	}
}
