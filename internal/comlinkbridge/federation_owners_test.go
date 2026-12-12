package comlinkbridge

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFederationComponentOwnership(t *testing.T) {
	facade := reflect.TypeFor[FederationBridge]()
	if facade.NumField() != 1 || facade.Field(0).Type != reflect.TypeFor[*PeerSessions]() {
		t.Fatal("facade must only delegate to its session component")
	}
	sessions, operations := reflect.TypeFor[PeerSessions](), reflect.TypeFor[RemoteOperations]()
	for _, name := range []string{"activeDispatches", "remoteChildren", "seenGrantNonces", "store", "persistMu", "childPersistSeq", "noncePersistSeq"} {
		if _, ok := sessions.FieldByName(name); ok {
			t.Fatalf("session owner regained operation/persistence field %s", name)
		}
	}
	for _, owner := range []reflect.Type{sessions, operations, reflect.TypeFor[federationPersistence]()} {
		for i := range owner.NumField() {
			field := owner.Field(i)
			if field.Type == reflect.TypeFor[*FederationBridge]() {
				t.Fatalf("%s contains a whole facade backpointer", owner.Name())
			}
		}
	}
	for _, name := range []string{"activeDispatches", "remoteChildren", "seenGrantNonces", "mu"} {
		if _, ok := operations.FieldByName(name); !ok {
			t.Fatalf("remote operations must own %s", name)
		}
	}
	if _, ok := operations.FieldByName("circuits"); ok {
		t.Fatal("operations must use its delivery port, not own circuits")
	}
}

// Reverse the persistence completion order deliberately, without depending on
// goroutine scheduling, then force a stale full snapshot behind newer point writes.
func TestFederationOwnersPointAndSnapshotOrdering(t *testing.T) {
	f := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: t.TempDir(), StoreBackend: FederationStoreSQLite})
	p, o := f.persistence, f.operations
	stageChild := func(id, status string) (RemoteChildRecord, uint64) {
		rec := RemoteChildRecord{ChildSwarmID: id, ParentSwarmID: "parent", Direction: "outbound", Status: status, UpdatedAt: time.Now().UTC()}
		o.mu.Lock()
		cp := rec
		o.remoteChildren[id] = &cp
		seq := p.nextRevision()
		o.mu.Unlock()
		return rec, seq
	}
	old, oldSeq := stageChild("same", "active")
	latest, latestSeq := stageChild("same", "returned")
	p.persistChildUpsert(latest, latestSeq)
	p.persistChildUpsert(old, oldSeq)
	p.persistChildDelete("same", oldSeq)
	a, aSeq := stageChild("a", "active")
	b, bSeq := stageChild("b", "active")
	p.persistChildUpsert(b, bSeq)
	p.persistChildUpsert(a, aSeq)
	snap, err := p.loadSnapshot()
	must(t, err)
	childStatus := func(snap persistedFederationState, id string) string {
		for _, rec := range snap.RemoteChildren {
			if rec.ChildSwarmID == id {
				return rec.Status
			}
		}
		return ""
	}
	if childStatus(snap, "same") != "returned" || childStatus(snap, "a") != "active" || childStatus(snap, "b") != "active" {
		t.Fatalf("reordered point writes lost or regressed children: %+v", snap.RemoteChildren)
	}

	now := time.Now().UTC()
	oldNonce := SeenGrantNonce{Key: "same-nonce", SeenAt: now, ExpiresAt: now.Add(time.Hour)}
	newerNonce := oldNonce
	newerNonce.ExpiresAt = now.Add(2 * time.Hour)
	o.mu.Lock()
	n1 := p.nextRevision()
	o.seenGrantNonces[newerNonce.Key] = newerNonce
	n2 := p.nextRevision()
	o.mu.Unlock()
	p.persistNonceRecord(newerNonce, "", nil, time.Time{}, n2)
	p.persistNonceRecord(oldNonce, "", nil, time.Time{}, n1)
	snap, err = p.loadSnapshot()
	must(t, err)
	if len(snap.SeenGrantNonces) != 1 || !snap.SeenGrantNonces[0].ExpiresAt.Equal(newerNonce.ExpiresAt) {
		t.Fatalf("stale nonce overwrote a newer point write: %+v", snap.SeenGrantNonces)
	}

	stale, staleSeq := f.federationSnapshot()
	late, lateSeq := stageChild("late", "active")
	p.persistChildUpsert(late, lateSeq)
	p.persistSnapshot(stale, staleSeq)
	snap, err = p.loadSnapshot()
	must(t, err)
	if childStatus(snap, "late") != "active" || childStatus(snap, "same") != "returned" || len(snap.SeenGrantNonces) != 1 {
		t.Fatalf("stale full snapshot lost a point write: %+v", snap)
	}
	p.persistChildUpsert(old, oldSeq)
	p.persistNonceRecord(oldNonce, "", nil, time.Time{}, n1)
	snap, err = p.loadSnapshot()
	must(t, err)
	if childStatus(snap, "same") != "returned" || !snap.SeenGrantNonces[0].ExpiresAt.Equal(newerNonce.ExpiresAt) {
		t.Fatal("obsolete points overwrote the full snapshot")
	}
}

func TestRemoteOperationsConcurrentNonceAdmissionAndRestart(t *testing.T) {
	dir := t.TempDir()
	f := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: dir, StoreBackend: FederationStoreSQLite})
	now := time.Now().UTC()
	var accepted atomic.Int32
	var wg sync.WaitGroup
	for range 48 {
		wg.Go(func() {
			if !f.CheckAndRecordGrantNonce("single", now.Add(time.Hour), now) {
				accepted.Add(1)
			}
		})
	}
	wg.Wait()
	if accepted.Load() != 1 {
		t.Fatalf("accepted the same nonce %d times", accepted.Load())
	}
	f.Close()
	restored := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: dir, StoreBackend: FederationStoreSQLite})
	if !restored.CheckAndRecordGrantNonce("single", now.Add(time.Hour), now) {
		t.Fatal("restart lost accepted nonce")
	}
}

type operationDeliveryFixture struct {
	remoteDelivery
	owner   *RemoteOperations
	sendErr error
	events  []string
	sent    []remoteOpMessage
}

func (d *operationDeliveryFixture) resolvePeerCircuit(_ context.Context, peer string) (string, int, error) {
	return peer, ComlinkProtoV2, nil
}
func (d *operationDeliveryFixture) reserveRemoteSlot(_, key string, _ time.Time) {
	d.events = append(d.events, "reserve:"+key)
}
func (d *operationDeliveryFixture) SendTransfer(_ context.Context, _, _, _, _, kind string, _ []byte) (string, string, error) {
	d.events = append(d.events, "transfer:"+kind)
	return fmt.Sprintf("xfer-%d", len(d.events)), "sha", nil
}
func (d *operationDeliveryFixture) sendV2RawOp(_ context.Context, peer string, op remoteOpMessage, _ bool) error {
	if op.NectereOp == OpChildSwarmDispatch {
		rec, ok := d.owner.GetRemoteChild(op.ChildSwarmID)
		if !ok || rec.ChildPeerNumber != peer || rec.ParentSwarmID != op.SwarmID || rec.ParentTaskName != op.ParentTaskName {
			return errors.New("dispatch emitted before parent binding")
		}
	}
	d.events = append(d.events, "send:"+op.NectereOp)
	d.sent = append(d.sent, op)
	return d.sendErr
}

func TestRemoteOperationsChildDeliveryUsesPortAndPreservesUncertainty(t *testing.T) {
	p := newFederationPersistence("", FederationStoreJSON, nil)
	o := newRemoteOperations(nil, p)
	delivery := &operationDeliveryFixture{owner: o}
	o.delivery = delivery
	ctx := context.Background()
	delivery.sendErr = errors.New("transport outcome unknown")
	err := o.DispatchChildSwarmRaw(ctx, "peer", "parent", "task", "uncertain", nil, nil)
	if !errors.Is(err, delivery.sendErr) {
		t.Fatalf("dispatch returned %v", err)
	}
	if _, ok := o.GetRemoteChild("uncertain"); !ok {
		t.Fatal("uncertain send released child ownership")
	}
	delivery.sendErr = ErrOutboundQueueFull
	err = o.DispatchChildSwarmRaw(ctx, "peer", "parent", "task", "unsent", nil, nil)
	if !errors.Is(err, ErrOutboundQueueFull) {
		t.Fatalf("dispatch returned %v", err)
	}
	if _, ok := o.GetRemoteChild("unsent"); ok {
		t.Fatal("definitively unqueued new dispatch retained child ownership")
	}
	// A definitive failure on retry must not delete an existing binding.
	_ = o.DispatchChildSwarmRaw(ctx, "peer", "parent", "task", "uncertain", nil, nil)
	if _, ok := o.GetRemoteChild("uncertain"); !ok {
		t.Fatal("retry failure deleted existing child ownership")
	}
	before := len(delivery.sent)
	if err := o.DispatchChildSwarmRaw(ctx, "other-peer", "parent", "task", "uncertain", nil, nil); err == nil {
		t.Fatal("accepted conflicting child ownership")
	}
	if len(delivery.sent) != before {
		t.Fatal("conflicting child ownership reached transport")
	}
	delivery.sendErr = nil
	delivery.events = nil
	must(t, o.ReturnChildRollupWithSync(ctx, "peer", "parent", "task", "uncertain", nil, []byte("proof"), &PreparedCodeSync{Spec: CodeSyncSpec{Mode: CodeSyncModeGitBundle}, BundleBytes: []byte("bundle")}, OutboundArtifactTransfer{Payload: []byte("artifact")}))
	want := []string{"transfer:" + ChunkKindArtifact, "transfer:" + ChunkKindGitBundle, "transfer:" + ChunkKindProofArchive, "send:" + OpChildRollupReturn}
	if !slices.Equal(delivery.events, want) {
		t.Fatalf("return transfer order %v, want %v", delivery.events, want)
	}
	op := delivery.sent[len(delivery.sent)-1]
	if op.ChildSwarmID != "uncertain" || op.ParentTaskName != "task" || op.CodeSync.TransferID != "xfer-2" || op.ProofArchiveTransferID != "xfer-3" || op.ProofArchiveSHA256 != "sha" {
		t.Fatalf("return references changed: %+v", op)
	}
}
