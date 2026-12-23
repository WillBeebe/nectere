package continuity

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"

	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/bridge"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/fari"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/modeldir"
	"github.com/WillBeebe/nexum/v3/nex"
)

// InstanceRecord is an immutable snapshot of a tier instance's metadata and state.
type InstanceRecord struct {
	ID         string        `json:"id"`
	Tier       Tier          `json:"tier"`
	Generation uint64        `json:"generation"`
	Epoch      uint64        `json:"epoch"`
	State      InstanceState `json:"state"`
	ReplacedBy string        `json:"replaced_by,omitempty"`
	Replaces   string        `json:"replaces,omitempty"`
	PublicKey  nex.Public    `json:"public_key"`
}

// RolloutReport summarizes a full rolling generational upgrade across all tiers.
type RolloutReport struct {
	FromGen       uint64                 `json:"from_gen"`
	ToGen         uint64                 `json:"to_gen"`
	StartEpoch    uint64                 `json:"start_epoch"`
	EndEpoch      uint64                 `json:"end_epoch"`
	RetiredIDs    []string               `json:"retired_ids"`
	NewIDs        []string               `json:"new_ids"`
	Gen1Remaining uint64                 `json:"gen1_remaining"`
	Population    []TierGenCount         `json:"population"`
	Metrics       UnavailabilitySnapshot `json:"metrics"`
}

// NectereCoordinatorHandle represents a generation-bound Nectere coordinator
// owning a bridge.Host and modeldir.AuditedInvoker. Callers may retain old
// handles post-retirement to test stale-owner rejection.
type NectereCoordinatorHandle struct {
	cluster  *Cluster
	id       string
	gen      uint64
	identity nex.Identity
	pub      nex.Public
	host     *bridge.Host
	auditor  *modeldir.AuditedInvoker
	cardDig  string

	mu         sync.RWMutex
	epoch      uint64
	state      InstanceState
	replacedBy string
	replaces   string
}

// ID returns the unique coordinator instance ID.
func (h *NectereCoordinatorHandle) ID() string { return h.id }

// Generation returns the coordinator's generation number.
func (h *NectereCoordinatorHandle) Generation() uint64 { return h.gen }

// State returns the coordinator's current lifecycle state.
func (h *NectereCoordinatorHandle) State() InstanceState {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.state
}

// Epoch returns the ownership epoch assigned to this coordinator.
func (h *NectereCoordinatorHandle) Epoch() uint64 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.epoch
}

// Public returns the coordinator's Nexum public signing key.
func (h *NectereCoordinatorHandle) Public() nex.Public { return h.pub }

// Host returns the underlying bridge.Host owned by this coordinator.
func (h *NectereCoordinatorHandle) Host() *bridge.Host { return h.host }

// AuditedModel returns the modeldir.AuditedInvoker owned by this coordinator.
func (h *NectereCoordinatorHandle) AuditedModel() *modeldir.AuditedInvoker { return h.auditor }

// CommitFact commits or updates a fact through this coordinator. Fails closed
// with ErrStaleOwner if retired or ErrWritesSuspended during handoff.
func (h *NectereCoordinatorHandle) CommitFact(ctx context.Context, factID, room, text string) (CommitRecord, error) {
	if h == nil || h.cluster == nil {
		return CommitRecord{}, ErrStaleOwner
	}
	return h.cluster.commitFactAs(ctx, h, factID, room, text)
}

// WithdrawFact permanently retracts factID using a signed Fari OpRetract turn.
func (h *NectereCoordinatorHandle) WithdrawFact(ctx context.Context, factID, reason string) (CommitRecord, error) {
	if h == nil || h.cluster == nil {
		return CommitRecord{}, ErrStaleOwner
	}
	return h.cluster.withdrawFactAs(ctx, h, factID, reason)
}

// CreateCheckpoint snapshots the current committed FactStore state.
func (h *NectereCoordinatorHandle) CreateCheckpoint(ctx context.Context, checkpointID string) (Checkpoint, error) {
	if h == nil || h.cluster == nil {
		return Checkpoint{}, ErrStaleOwner
	}
	return h.cluster.createCheckpointAs(ctx, h, checkpointID)
}

// Rollback reverts committed facts after targetLogSeq under the active
// generation without resurrecting retired ownership or withdrawn facts.
func (h *NectereCoordinatorHandle) Rollback(ctx context.Context, targetLogSeq uint64, reason string) (CommitRecord, error) {
	if h == nil || h.cluster == nil {
		return CommitRecord{}, ErrStaleOwner
	}
	return h.cluster.rollbackAs(ctx, h, targetLogSeq, reason)
}

// IssueWorkerReader returns the bound bridge.MemoriaReader for worker if both
// this coordinator and worker are active owners.
func (h *NectereCoordinatorHandle) IssueWorkerReader(w *WorkerHandle) (*bridge.MemoriaReader, error) {
	if h == nil || h.cluster == nil || w == nil {
		return nil, ErrStaleOwner
	}
	if err := h.cluster.verifyActiveCoordinator(TierNectereCoordinator, h.id, h.gen, h.Epoch()); err != nil {
		return nil, err
	}
	if w.State() != StateActive {
		h.cluster.recordStaleAttempt(TierWorker, w.id, w.gen, "issue reader for non-active worker")
		return nil, fmt.Errorf("%w: worker %s is %s", ErrStaleOwner, w.id, w.State())
	}
	r := w.RawReader()
	if r == nil {
		h.cluster.mu.Lock()
		suspended := h.cluster.writesSuspended
		hasFacts := h.cluster.workerHasActiveFactsLocked(w)
		h.cluster.mu.Unlock()
		if suspended || hasFacts {
			return nil, bridge.ErrRunEnded
		}
		return nil, ErrNoActiveFacts
	}
	return r, nil
}

// AttemptLateReply simulates a retired Nectere coordinator attempting a late
// reply or control turn after retirement.
func (h *NectereCoordinatorHandle) AttemptLateReply(ctx context.Context, scope, callID string, payload []byte) error {
	if h == nil || h.cluster == nil {
		return ErrStaleOwner
	}
	if err := h.cluster.verifyActiveCoordinator(TierNectereCoordinator, h.id, h.gen, h.Epoch()); err != nil {
		return err
	}
	return h.cluster.sendCoordinatorControlQuery(ctx, h, scope, callID, payload)
}

func (h *NectereCoordinatorHandle) record() InstanceRecord {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return InstanceRecord{
		ID:         h.id,
		Tier:       TierNectereCoordinator,
		Generation: h.gen,
		Epoch:      h.epoch,
		State:      h.state,
		ReplacedBy: h.replacedBy,
		Replaces:   h.replaces,
		PublicKey:  h.pub,
	}
}

// MemoriaCoordinatorHandle represents a generation-bound Memoria coordinator
// serving memread + bridge.MemoriaPeer over signed Fari sessions.
type MemoriaCoordinatorHandle struct {
	cluster  *Cluster
	id       string
	gen      uint64
	identity nex.Identity
	pub      nex.Public

	mu           sync.RWMutex
	epoch        uint64
	state        InstanceState
	replacedBy   string
	replaces     string
	lastCtrlSess *fari.Session
	lastPeerSess *fari.Session
}

// ID returns the unique Memoria coordinator instance ID.
func (h *MemoriaCoordinatorHandle) ID() string { return h.id }

// Generation returns the coordinator's generation number.
func (h *MemoriaCoordinatorHandle) Generation() uint64 { return h.gen }

// State returns the coordinator's current lifecycle state.
func (h *MemoriaCoordinatorHandle) State() InstanceState {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.state
}

// Epoch returns the ownership epoch assigned to this coordinator.
func (h *MemoriaCoordinatorHandle) Epoch() uint64 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.epoch
}

// Public returns the Memoria coordinator's Nexum public key.
func (h *MemoriaCoordinatorHandle) Public() nex.Public { return h.pub }

// SubmitDirectWrite attempts a direct write as this Memoria coordinator.
// Retired Memoria coordinators fail closed with ErrStaleOwner.
func (h *MemoriaCoordinatorHandle) SubmitDirectWrite(ctx context.Context, factID, room, text string) (CommitRecord, error) {
	if h == nil || h.cluster == nil {
		return CommitRecord{}, ErrStaleOwner
	}
	return h.cluster.commitFactAsMemoria(ctx, h, factID, room, text)
}

// AttemptLateReply simulates a retired Memoria coordinator attempting to emit
// a late signed OpReply after its session/generation has been retired.
func (h *MemoriaCoordinatorHandle) AttemptLateReply(ctx context.Context, callID string, payload []byte) error {
	if h == nil || h.cluster == nil {
		return ErrStaleOwner
	}
	if err := h.cluster.verifyActiveCoordinator(TierMemoriaCoordinator, h.id, h.gen, h.Epoch()); err != nil {
		h.mu.RLock()
		sess := h.lastPeerSess
		h.mu.RUnlock()
		if sess != nil {
			_, _ = sess.Reply(ctx, fari.ControlMessage{
				Op:      fari.OpQuery,
				Scope:   h.cluster.scope,
				CallID:  callID,
				Binding: sess.Binding(),
			}, payload)
		}
		return err
	}
	return nil
}

// ExportArchive exports a Nexum-signed bridge.Archive of committed non-withdrawn
// facts (alongside matching modeldir ReplayRecords) for Mode-3 offline cold-reader proofs.
func (h *MemoriaCoordinatorHandle) ExportArchive(ctx context.Context, queries []memread.Query) (*bridge.Archive, *modeldir.ReplayAdapter, error) {
	if h == nil || h.cluster == nil {
		return nil, nil, ErrStaleOwner
	}
	if err := h.cluster.verifyActiveCoordinator(TierMemoriaCoordinator, h.id, h.gen, h.Epoch()); err != nil {
		return nil, nil, err
	}
	snap := h.cluster.store.Snapshot()
	return buildSignedArchiveFromSnapshot(ctx, h.cluster.scope, h.identity, h.cluster.modelCfg(h.gen), snap, queries)
}

func (h *MemoriaCoordinatorHandle) record() InstanceRecord {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return InstanceRecord{
		ID:         h.id,
		Tier:       TierMemoriaCoordinator,
		Generation: h.gen,
		Epoch:      h.epoch,
		State:      h.state,
		ReplacedBy: h.replacedBy,
		Replaces:   h.replaces,
		PublicKey:  h.pub,
	}
}

// WorkerHandle represents a generation-bound worker with an immutable Nexum
// identity, signed Fari ControlGrant, room scope, and bridge.MemoriaReader.
type WorkerHandle struct {
	cluster      *Cluster
	id           string
	gen          uint64
	identity     nex.Identity
	pub          nex.Public
	allowedRooms []string
	allRooms     bool

	mu         sync.RWMutex
	epoch      uint64
	state      InstanceState
	replacedBy string
	replaces   string
	grant      fari.ControlGrant
	reader     *bridge.MemoriaReader
}

// ID returns the unique worker instance ID.
func (h *WorkerHandle) ID() string { return h.id }

// Generation returns the worker's generation number.
func (h *WorkerHandle) Generation() uint64 { return h.gen }

// State returns the worker's current lifecycle state.
func (h *WorkerHandle) State() InstanceState {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.state
}

// Public returns the worker's Nexum public signing key.
func (h *WorkerHandle) Public() nex.Public { return h.pub }

// ControlGrant returns a copy of this worker's signed Fari ControlGrant.
func (h *WorkerHandle) ControlGrant() fari.ControlGrant {
	h.mu.RLock()
	defer h.mu.RUnlock()
	cp := h.grant.Clone()
	return *cp
}

// RawReader returns the underlying bridge.MemoriaReader currently bound to this worker.
func (h *WorkerHandle) RawReader() *bridge.MemoriaReader {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.reader
}

// AllowedRooms returns a copy of the worker's permitted room list.
func (h *WorkerHandle) AllowedRooms() []string {
	return slices.Clone(h.allowedRooms)
}

// Recall executes a bounded Memoria recall query as this worker.
// Retired or draining workers fail closed with ErrStaleOwner.
func (h *WorkerHandle) Recall(ctx context.Context, q memread.Query) (bridge.RecallResponse, error) {
	if h == nil || h.cluster == nil {
		return bridge.RecallResponse{}, ErrStaleOwner
	}
	return h.cluster.workerRecall(ctx, h, q)
}

// ProposeWrite proposes a fact commit through the active coordinator as this worker.
// Retired workers fail closed with ErrStaleOwner; suspended writes fail with ErrWritesSuspended.
func (h *WorkerHandle) ProposeWrite(ctx context.Context, factID, room, text string) (CommitRecord, error) {
	if h == nil || h.cluster == nil {
		return CommitRecord{}, ErrStaleOwner
	}
	return h.cluster.commitFactAsWorker(ctx, h, factID, room, text)
}

// AttemptLateReply simulates a retired worker sending a late task/query reply.
func (h *WorkerHandle) AttemptLateReply(ctx context.Context, callID string, payload []byte) error {
	if h == nil || h.cluster == nil {
		return ErrStaleOwner
	}
	if err := h.cluster.verifyActiveWorker(h); err != nil {
		return err
	}
	_ = ctx
	_ = callID
	_ = payload
	return nil
}

func (h *WorkerHandle) record() InstanceRecord {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return InstanceRecord{
		ID:         h.id,
		Tier:       TierWorker,
		Generation: h.gen,
		Epoch:      h.epoch,
		State:      h.state,
		ReplacedBy: h.replacedBy,
		Replaces:   h.replaces,
		PublicKey:  h.pub,
	}
}

// ReplicaHandle represents a generation-bound read/sync replica maintaining a
// verified StoreSnapshot and signed bridge.Archive state.
type ReplicaHandle struct {
	cluster  *Cluster
	id       string
	gen      uint64
	identity nex.Identity
	pub      nex.Public

	mu         sync.RWMutex
	epoch      uint64
	state      InstanceState
	replacedBy string
	replaces   string
	snap       StoreSnapshot
	grant      memread.Grant
	hasGrant   bool
	router     *memread.Router
}

// ID returns the unique replica instance ID.
func (h *ReplicaHandle) ID() string { return h.id }

// Generation returns the replica's generation number.
func (h *ReplicaHandle) Generation() uint64 { return h.gen }

// State returns the replica's current lifecycle state.
func (h *ReplicaHandle) State() InstanceState {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.state
}

// Public returns the replica's Nexum public key.
func (h *ReplicaHandle) Public() nex.Public { return h.pub }

// SyncedLogSeq returns the highest LogSeq replicated onto this replica.
func (h *ReplicaHandle) SyncedLogSeq() uint64 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.snap.LogSeq
}

// SyncedDigest returns the StoreSnapshot SHA-256 digest held by this replica.
func (h *ReplicaHandle) SyncedDigest() string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.snap.StateDigest
}

// Snapshot returns a deep copy of the replica's synchronized StoreSnapshot.
func (h *ReplicaHandle) Snapshot() StoreSnapshot {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return StoreSnapshot{
		LogSeq:      h.snap.LogSeq,
		StateDigest: h.snap.StateDigest,
		Active:      slices.Clone(h.snap.Active),
		Withdrawn:   slices.Clone(h.snap.Withdrawn),
	}
}

// SyncFrom applies an authoritative StoreSnapshot onto this replica.
// Retired replicas fail closed with ErrStaleOwner.
func (h *ReplicaHandle) SyncFrom(snap StoreSnapshot, epoch uint64) error {
	if h == nil || h.cluster == nil {
		return ErrStaleOwner
	}
	h.mu.Lock()
	if h.state == StateRetired {
		h.mu.Unlock()
		h.cluster.recordStaleAttempt(TierReplica, h.id, h.gen, "sync onto retired replica")
		return fmt.Errorf("%w: replica %s is retired", ErrStaleOwner, h.id)
	}
	defer h.mu.Unlock()
	grant, ok := BuildGrantFromSnapshot(h.cluster.scope, maxU64(snap.LogSeq, 1), snap)
	var router *memread.Router
	if ok {
		var err error
		router, err = memread.New(h.cluster.scope, grant)
		if err != nil {
			return err
		}
	}
	h.snap = StoreSnapshot{
		LogSeq:      snap.LogSeq,
		StateDigest: snap.StateDigest,
		Active:      slices.Clone(snap.Active),
		Withdrawn:   slices.Clone(snap.Withdrawn),
	}
	h.grant = grant
	h.hasGrant = ok
	h.router = router
	if epoch > h.epoch {
		h.epoch = epoch
	}
	return nil
}

// ServeRead executes a memread.Query against this replica's verified snapshot.
// Retired replicas fail closed with ErrStaleOwner.
func (h *ReplicaHandle) ServeRead(ctx context.Context, q memread.Query) (memread.Result, error) {
	if h == nil || h.cluster == nil {
		return memread.Result{}, ErrStaleOwner
	}
	if err := ctx.Err(); err != nil {
		return memread.Result{}, err
	}
	h.mu.RLock()
	state := h.state
	router := h.router
	hasGrant := h.hasGrant
	snap := h.snap
	h.mu.RUnlock()

	if state == StateRetired {
		h.cluster.recordStaleAttempt(TierReplica, h.id, h.gen, "late read on retired replica")
		return memread.Result{}, fmt.Errorf("%w: replica %s is retired", ErrStaleOwner, h.id)
	}
	if !hasGrant || router == nil {
		return memread.Result{}, ErrNoActiveFacts
	}
	if q.Flat {
		return memread.Result{}, bridge.ErrDenied
	}
	searchFn := SearchSnapshot(snap)
	return router.Recall(q, func(req memread.Request) ([]memread.Hit, error) {
		return searchFn(ctx, req)
	})
}

// AttemptLateWrite simulates a retired or non-primary replica attempting to
// commit a write directly. Always fails closed with ErrStaleOwner.
func (h *ReplicaHandle) AttemptLateWrite(ctx context.Context, factID, room, text string) error {
	if h == nil || h.cluster == nil {
		return ErrStaleOwner
	}
	_ = ctx
	_ = factID
	_ = room
	_ = text
	h.cluster.recordStaleAttempt(TierReplica, h.id, h.gen, "late write attempted by replica")
	return fmt.Errorf("%w: replica %s cannot write (state=%s)", ErrStaleOwner, h.id, h.State())
}

// AttemptLateReply simulates a retired replica attempting to return a late
// replication or query reply after retirement.
func (h *ReplicaHandle) AttemptLateReply(ctx context.Context, callID string, payload []byte) error {
	if h == nil || h.cluster == nil {
		return ErrStaleOwner
	}
	_ = ctx
	_ = callID
	_ = payload
	state := h.State()
	if state == StateRetired {
		h.cluster.recordStaleAttempt(TierReplica, h.id, h.gen, "late reply from retired replica")
		return fmt.Errorf("%w: replica %s is retired", ErrStaleOwner, h.id)
	}
	return nil
}

// ExportArchive exports a Nexum-signed bridge.Archive of this replica's synced
// non-withdrawn facts for offline Mode-3 cold-reader proofs.
func (h *ReplicaHandle) ExportArchive(ctx context.Context, queries []memread.Query) (*bridge.Archive, *modeldir.ReplayAdapter, error) {
	if h == nil || h.cluster == nil {
		return nil, nil, ErrStaleOwner
	}
	if h.State() == StateRetired {
		h.cluster.recordStaleAttempt(TierReplica, h.id, h.gen, "export archive from retired replica")
		return nil, nil, fmt.Errorf("%w: replica %s is retired", ErrStaleOwner, h.id)
	}
	snap := h.Snapshot()
	return buildSignedArchiveFromSnapshot(ctx, h.cluster.scope, h.identity, h.cluster.modelCfg(h.gen), snap, queries)
}

func (h *ReplicaHandle) record() InstanceRecord {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return InstanceRecord{
		ID:         h.id,
		Tier:       TierReplica,
		Generation: h.gen,
		Epoch:      h.epoch,
		State:      h.state,
		ReplacedBy: h.replacedBy,
		Replaces:   h.replaces,
		PublicKey:  h.pub,
	}
}

type controlEnvelope struct {
	Kind      string `json:"kind"`
	FactID    string `json:"fact_id,omitempty"`
	Room      string `json:"room,omitempty"`
	TargetSeq uint64 `json:"target_seq,omitempty"`
	Reason    string `json:"reason,omitempty"`
	LogSeq    uint64 `json:"log_seq,omitempty"`
}

func encodeControlEnvelope(env controlEnvelope) []byte {
	raw, _ := json.Marshal(env)
	return raw
}

func maxU64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
