package commons

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const (
	computeStoreRunnerID = "__commons_compute_store__"
	fabricaOwnerRunnerID = "__commons_fabrica_owner__"

	computeDecisionSigningDomain = "nectere-compute-decision-v1"
	computeRecordSealDomain      = "nectere-commons-compute-seal-v1"
	computeMetaSealDomain        = "nectere-commons-compute-meta-v1"
	computeStateDomain           = "nectere-commons-compute-state-v1"
	computeUnitSigningDomain     = "nectere-compute-unit-v1"
	computeDefaultQuoteTTL       = 30 * time.Second
)

const unifiedComputeSchemaSQL = `
CREATE TABLE IF NOT EXISTS compute_store_meta (
	id           INTEGER PRIMARY KEY CHECK (id = 1),
	pool_id      TEXT NOT NULL,
	public_key   BLOB NOT NULL,
	last_fence   INTEGER NOT NULL DEFAULT 0,
	state_digest TEXT NOT NULL,
	meta_seal    BLOB NOT NULL
);

CREATE TABLE IF NOT EXISTS compute_decisions (
	request_id                TEXT PRIMARY KEY,
	request_digest            TEXT NOT NULL,
	request_json              TEXT NOT NULL,
	owner                     TEXT NOT NULL,
	task_id                   TEXT NOT NULL,
	generation                INTEGER NOT NULL,
	state                     TEXT NOT NULL,
	fence                     INTEGER NOT NULL,
	unit                      TEXT NOT NULL,
	expires_ns                INTEGER NOT NULL,
	effective_duration_sec    INTEGER NOT NULL,
	fabrica_res_id            TEXT NOT NULL DEFAULT '',
	fabrica_fence             INTEGER NOT NULL DEFAULT 0,
	granted_accelerators_json TEXT NOT NULL DEFAULT '[]',
	cost                      INTEGER NOT NULL,
	reason                    TEXT NOT NULL,
	result                    BLOB,
	signature                 BLOB NOT NULL,
	record_seal               BLOB NOT NULL,
	decision_json             TEXT NOT NULL,
	created_at_ns             INTEGER NOT NULL,
	started_at_ns             INTEGER,
	finished_at_ns            INTEGER
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_compute_decisions_fence
	ON compute_decisions(fence) WHERE fence > 0;
CREATE UNIQUE INDEX IF NOT EXISTS idx_compute_decisions_unit
	ON compute_decisions(unit) WHERE unit != '';
CREATE UNIQUE INDEX IF NOT EXISTS idx_compute_decisions_owner_task_gen
	ON compute_decisions(owner, task_id, generation) WHERE state != 'denied';
CREATE INDEX IF NOT EXISTS idx_compute_decisions_state
	ON compute_decisions(state);

CREATE TABLE IF NOT EXISTS compute_charges (
	request_id    TEXT PRIMARY KEY REFERENCES compute_decisions(request_id),
	owner         TEXT NOT NULL,
	task_id       TEXT NOT NULL,
	generation    INTEGER NOT NULL,
	fence         INTEGER NOT NULL UNIQUE,
	amount        INTEGER NOT NULL,
	charged_at_ns INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS fabrica_remote_bindings (
	reservation_id       TEXT PRIMARY KEY,
	fence_token          INTEGER NOT NULL,
	request_id           TEXT NOT NULL UNIQUE,
	owner                TEXT NOT NULL,
	lease_binding_digest TEXT NOT NULL,
	visible_devices_json TEXT NOT NULL DEFAULT '[]',
	status               TEXT NOT NULL,
	created_at_ns        INTEGER NOT NULL,
	updated_at_ns        INTEGER NOT NULL
);
`

func ensureUnifiedComputeSchema(ctx context.Context, q sqlQueryer) error {
	if _, err := q.ExecContext(ctx, unifiedComputeSchemaSQL); err != nil {
		return fmt.Errorf("%w: init unified compute schema: %v", ErrStorageFailure, err)
	}
	return nil
}

var _ compute.Store = (*ComputeStore)(nil)

// ComputeStore implements compute.Store over a single-owner commons.Service's
// shared fabrica.Scheduler and SQLite WAL database so local TurnLoop
// executions, paired-host compute exchange jobs, and remote Comlink Fabrica
// reservations share one non-overcommitting capacity pool while keeping
// internal/compute free of SQLite driver imports.
type ComputeStore struct {
	svc       *Service
	key       ed25519.PrivateKey
	pub       ed25519.PublicKey
	isolation string
	nowFn     func() time.Time
	ready     bool
	closed    bool
}

type csSignedDecisionPayload struct {
	Domain  string          `json:"domain"`
	Request compute.Request `json:"request"`
	State   string          `json:"state"`
	Fence   int64           `json:"fence"`
	Unit    string          `json:"unit"`
	Expires time.Time       `json:"expires"`
	Cost    int64           `json:"cost"`
	Reason  string          `json:"reason,omitempty"`
	Result  []byte          `json:"result,omitempty"`
}

type csRecordSealPayload struct {
	Domain       string                     `json:"domain"`
	RequestID    string                     `json:"request_id"`
	EffectiveSec int64                      `json:"effective_duration_sec"`
	FabricaResID string                     `json:"fabrica_res_id,omitempty"`
	FabricaFence uint64                     `json:"fabrica_fence,omitempty"`
	Accelerators []fabrica.AcceleratorGrant `json:"granted_accelerators,omitempty"`
	DecisionSig  []byte                     `json:"decision_signature"`
}

type csMetaSealPayload struct {
	Domain      string `json:"domain"`
	PoolID      string `json:"pool_id"`
	PublicKey   []byte `json:"public_key"`
	LastFence   int64  `json:"last_fence"`
	StateDigest string `json:"state_digest"`
}

type csStateDigestPayload struct {
	Domain    string `json:"domain"`
	Decisions []struct {
		RequestID  string `json:"request_id"`
		State      string `json:"state"`
		Fence      int64  `json:"fence"`
		Signature  []byte `json:"signature"`
		RecordSeal []byte `json:"record_seal"`
	} `json:"decisions"`
	Charges []struct {
		RequestID  string `json:"request_id"`
		Owner      string `json:"owner"`
		TaskID     string `json:"task_id"`
		Generation uint64 `json:"generation"`
		Fence      int64  `json:"fence"`
		Amount     int64  `json:"amount"`
	} `json:"charges"`
}

type csVerifiedRecord struct {
	dec          compute.Decision
	reqBytes     []byte
	reqDigest    string
	effSec       int64
	fabricaResID string
	fabricaFence uint64
	accelerators []fabrica.AcceleratorGrant
	recordSeal   []byte
}

type csVerifiedCharge struct {
	requestID, owner, taskID string
	generation               uint64
	fence, amount            int64
}

// NewComputeStore opens or attaches a durable ComputeStore view backed by svc's
// single fabrica.Scheduler and SQLite WAL database. Reserve, Begin, and Quote
// remain disabled until Ready is called after startup reconciliation.
func NewComputeStore(svc *Service, cfg ComputeStoreConfig) (*ComputeStore, error) {
	if svc == nil {
		return nil, fmt.Errorf("%w: nil commons service", compute.ErrInvalidConfig)
	}
	if len(cfg.Key) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("%w: invalid Ed25519 private key length %d", compute.ErrInvalidConfig, len(cfg.Key))
	}
	pub, ok := cfg.Key.Public().(ed25519.PublicKey)
	if !ok || len(pub) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("%w: cannot derive Ed25519 public key", compute.ErrInvalidConfig)
	}

	svc.mu.Lock()
	defer svc.mu.Unlock()
	if svc.closed {
		return nil, fmt.Errorf("%w: %w", compute.ErrLedgerClosed, ErrOwnerClosed)
	}

	iso := strings.TrimSpace(cfg.Isolation)
	if iso == "" {
		if svc.enforcementMode == contract.EnforcementCgroupV2SystemdBwrap {
			iso = compute.Isolated
		} else {
			iso = compute.Cooperative
		}
	}
	if iso != compute.Cooperative && iso != compute.Isolated {
		return nil, fmt.Errorf("%w: unsupported compute isolation %q", compute.ErrInvalidConfig, iso)
	}

	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = svc.clock.NowUTC
	}
	cs := &ComputeStore{
		svc:       svc,
		key:       slices.Clone(cfg.Key),
		pub:       slices.Clone(pub),
		isolation: iso,
		nowFn:     func() time.Time { return nowFn().UTC() },
	}

	ctx := context.Background()
	tx, err := svc.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: begin compute store init tx: %v", ErrStorageFailure, err)
	}
	defer tx.Rollback()
	if err := ensureUnifiedComputeSchema(ctx, tx); err != nil {
		return nil, err
	}

	var count int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM compute_store_meta`).Scan(&count); err != nil {
		return nil, fmt.Errorf("%w: inspect compute_store_meta: %v", ErrStorageFailure, err)
	}
	if count == 0 {
		stateDigest, err := csComputeStateDigest(nil, nil)
		if err != nil {
			return nil, err
		}
		metaSeal, err := cs.signMetaSeal(svc.meta.PoolID, cs.pub, 0, stateDigest)
		if err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO compute_store_meta (id, pool_id, public_key, last_fence, state_digest, meta_seal) VALUES (1, ?, ?, 0, ?, ?)`,
			svc.meta.PoolID, cs.pub, stateDigest, metaSeal,
		); err != nil {
			return nil, fmt.Errorf("%w: insert compute_store_meta: %v", ErrStorageFailure, err)
		}
		if err := tx.Commit(); err != nil {
			return nil, fmt.Errorf("%w: commit compute store init: %v", ErrStorageFailure, err)
		}
		return cs, nil
	}
	if _, _, _, err := cs.loadVerifiedStateTx(ctx, tx); err != nil {
		return nil, err
	}
	return cs, nil
}

// ComputeStore constructs a ComputeStore view backed by s.
func (s *Service) ComputeStore(cfg ComputeStoreConfig) (*ComputeStore, error) {
	return NewComputeStore(s, cfg)
}

// DB exposes the shared SQLite handle for exchange quota/reciprocity tables
// without requiring internal/compute to import a SQLite driver.
func (cs *ComputeStore) DB() *sql.DB {
	if cs == nil || cs.svc == nil {
		return nil
	}
	cs.svc.mu.Lock()
	defer cs.svc.mu.Unlock()
	if cs.closed || cs.svc.closed {
		return nil
	}
	return cs.svc.db
}

// Service returns the underlying single-owner commons.Service.
func (cs *ComputeStore) Service() *Service {
	if cs == nil {
		return nil
	}
	return cs.svc
}

// PublicKey returns a defensive copy of the Ed25519 signing public key.
func (cs *ComputeStore) PublicKey() ed25519.PublicKey {
	if cs == nil {
		return nil
	}
	return slices.Clone(cs.pub)
}

// Ready verifies persisted ComputeStore state and enables Reserve, Begin, and Quote.
func (cs *ComputeStore) Ready(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	cs.svc.mu.Lock()
	defer cs.svc.mu.Unlock()
	if cs.closed || cs.svc.closed {
		return compute.ErrLedgerClosed
	}
	tx, err := cs.svc.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return fmt.Errorf("commons compute ready tx: %w", err)
	}
	defer tx.Rollback()
	if _, _, _, err := cs.loadVerifiedStateTx(ctx, tx); err != nil {
		if errors.Is(err, compute.ErrCorruptLedger) {
			cs.ready = false
		}
		return err
	}
	cs.ready = true
	return nil
}

// Reserve durably evaluates and commits a signed Granted or Denied compute
// Decision against the shared commons.Service Fabrica scheduler and SQLite WAL.
func (cs *ComputeStore) Reserve(ctx context.Context, req compute.Request) (compute.Decision, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return compute.Decision{}, err
	}
	if err := csValidateRequestUTF8(req); err != nil {
		return compute.Decision{}, fmt.Errorf("%w: %v", compute.ErrInvalidRequest, err)
	}
	reqID := req.Job.Request.RequestID
	if strings.TrimSpace(reqID) == "" || reqID != strings.TrimSpace(reqID) {
		return compute.Decision{}, fmt.Errorf("%w: request_id must be non-empty without surrounding whitespace", compute.ErrInvalidRequest)
	}
	if err := csValidateTTLConsistency(req.Job.Request); err != nil {
		return compute.Decision{}, fmt.Errorf("%w: %v", compute.ErrInvalidRequest, err)
	}
	canonReq, reqBytes, reqDigest, err := csCanonicalizeRequest(req)
	if err != nil {
		return compute.Decision{}, fmt.Errorf("%w: %v", compute.ErrInvalidRequest, err)
	}

	cs.svc.mu.Lock()
	defer cs.svc.mu.Unlock()
	if cs.closed || cs.svc.closed {
		return compute.Decision{}, compute.ErrLedgerClosed
	}
	if !cs.ready {
		return compute.Decision{}, compute.ErrNotReady
	}

	tx, err := cs.svc.db.BeginTx(ctx, nil)
	if err != nil {
		return compute.Decision{}, fmt.Errorf("commons compute reserve tx: %w", err)
	}
	defer tx.Rollback()

	records, charges, lastFence, err := cs.loadVerifiedStateTx(ctx, tx)
	if err != nil {
		return compute.Decision{}, err
	}
	for _, rec := range records {
		if rec.dec.Request.Job.Request.RequestID == reqID {
			if rec.reqDigest != reqDigest {
				return compute.Decision{}, fmt.Errorf("%w: request %q already exists with different payload", compute.ErrRequestConflict, reqID)
			}
			return csCloneDecision(rec.dec), nil
		}
	}

	now := cs.nowFn()
	nowBoot := cs.svc.clock.BootElapsed()
	persistDenial := func(reason string) (compute.Decision, error) {
		if !utf8.ValidString(reason) {
			reason = strings.ToValidUTF8(reason, "")
		}
		denied, err := cs.signDecision(compute.Decision{Request: canonReq, State: compute.Denied, Reason: reason})
		if err != nil {
			return compute.Decision{}, err
		}
		seal, err := cs.signRecordSeal(reqID, 0, "", 0, nil, denied.Signature)
		if err != nil {
			return compute.Decision{}, err
		}
		if err := csInsertDecisionTx(ctx, tx, denied, reqBytes, reqDigest, 0, "", 0, nil, seal, now); err != nil {
			return compute.Decision{}, err
		}
		nextRecords := append(records, csVerifiedRecord{dec: denied, reqBytes: reqBytes, reqDigest: reqDigest, recordSeal: seal})
		if err := cs.updateMetaStateTx(ctx, tx, nextRecords, charges, lastFence, lastFence); err != nil {
			return compute.Decision{}, err
		}
		nextMeta := cs.svc.meta
		nextMeta.PoolRev++
		if err := savePoolMeta(ctx, tx, nextMeta); err != nil {
			return compute.Decision{}, err
		}
		if err := cs.svc.commitTxLocked(ctx, "compute_reserve_deny", tx, nextMeta, nil); err != nil {
			return compute.Decision{}, err
		}
		return csCloneDecision(denied), nil
	}

	if cs.svc.storageFault {
		return compute.Decision{}, fmt.Errorf("%w: pool storage faulted", ErrStorageFailure)
	}
	if cs.svc.meta.ReconcileRequired {
		return compute.Decision{}, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrReconcileRequired)
	}
	if cs.svc.meta.Cordoned {
		return persistDenial(fmt.Sprintf("pool cordoned (%s)", cs.svc.effectiveCordonReasonLocked()))
	}
	if cs.svc.meta.StorageHighWater {
		return persistDenial(ErrStorageHighWater.Error())
	}
	if err := fabrica.ValidateReserveRequest(canonReq.Job.Request); err != nil {
		return persistDenial(err.Error())
	}
	taskID := canonReq.Job.TaskID
	if strings.TrimSpace(taskID) == "" || taskID != strings.TrimSpace(taskID) {
		return persistDenial("task_id must be non-empty without surrounding whitespace")
	}
	if canonReq.Job.Generation == 0 || canonReq.Job.Generation > math.MaxInt64 {
		return persistDenial("generation must be between 1 and max int64")
	}
	if canonReq.Job.Provider != "" && canonReq.Job.Provider != cs.svc.meta.PoolID {
		return persistDenial(fmt.Sprintf("provider %q does not match local machine %q", canonReq.Job.Provider, cs.svc.meta.PoolID))
	}
	if !csSupportsIsolation(cs.isolation, canonReq.Job.Isolation) {
		return persistDenial(fmt.Sprintf("unsupported isolation %q on %q provider", canonReq.Job.Isolation, cs.isolation))
	}
	if canonReq.Job.MaxCharge < 0 {
		return persistDenial("max_charge must be non-negative")
	}
	if maxGen, hasGen := csMaxGeneration(records, canonReq.Job.Request.Owner, taskID); hasGen && canonReq.Job.Generation <= maxGen {
		return persistDenial(fmt.Sprintf("non-monotonic generation %d (latest %d)", canonReq.Job.Generation, maxGen))
	}

	reqDur := time.Duration(canonReq.Job.Request.DurationSeconds) * time.Second
	if reqDur/time.Second != time.Duration(canonReq.Job.Request.DurationSeconds) {
		return persistDenial("duration overflow or non-positive expiry")
	}
	expires := now.Add(reqDur)
	if !expires.After(now) {
		return persistDenial("duration overflow or non-positive expiry")
	}
	if !canonReq.Job.Deadline.IsZero() {
		dl := canonReq.Job.Deadline.UTC()
		if !dl.After(now) {
			return persistDenial("job deadline already expired")
		}
		if dl.Before(expires) {
			expires = dl
		}
	}
	if expires.Sub(now) < time.Second {
		return persistDenial("less than one second left in completion window")
	}
	effSec, err := csCeilSeconds(expires.Sub(now))
	if err != nil || effSec <= 0 {
		return persistDenial("effective lease duration is non-positive")
	}
	if canonReq.Job.Paid != nil {
		reset := canonReq.Job.Paid.Reset.UTC()
		if reset.IsZero() || !reset.After(now) {
			return persistDenial("paid allowance window already reset")
		}
		if expires.After(reset) {
			return persistDenial("lease expiry exceeds paid allowance reset window")
		}
		if err := csCheckPaidAuthorityTx(ctx, tx, cs.svc.meta.PoolID, canonReq.Job.Paid); err != nil {
			return persistDenial(err.Error())
		}
	}

	staged, err := cs.svc.stageSchedulerLocked()
	if err != nil {
		return compute.Decision{}, err
	}
	staged.Expire()

	allUnsettled, err := loadExecsByQuery(ctx, tx, `WHERE state IN ('held','starting','running','draining','quarantined')`)
	if err != nil {
		return compute.Decision{}, err
	}
	liveUnsettled, expiredRemote := splitLiveAndExpiredRemoteUnsettled(staged, allUnsettled)
	fabricaActive, unsettledHolds, buildErr := buildHeldEntriesFromSlice(staged.ListReservations(true), liveUnsettled)
	if buildErr != nil {
		return compute.Decision{}, buildErr
	}
	fits, _, _, fitErr := contract.CheckAdmissionFit(cs.svc.meta.Envelope.Effective, fabricaActive, unsettledHolds, fabricaReqToVector(canonReq.Job.Request))
	if fitErr != nil {
		return compute.Decision{}, fitErr
	}
	if !fits {
		return persistDenial(fabrica.ErrInsufficientCapacity.Error())
	}

	fabReq := csCloneReserveRequest(canonReq.Job.Request)
	fabReq.RequestID = "cs:" + reqID
	fabReq.TTL = 0
	fabReq.DurationSeconds = effSec
	fabReq.Preemptible = false
	if len(fabReq.AllowedMachines) == 0 {
		fabReq.AllowedMachines = []string{cs.svc.meta.PoolID}
	}
	stagedAfter, res, err := reserveExcludingUnsettled(staged, cs.svc.meta.PoolID, cs.svc.clock, fabReq, liveUnsettled, now)
	if err != nil {
		if errors.Is(err, contract.ErrPoolCordoned) {
			return compute.Decision{}, err
		}
		return persistDenial(err.Error())
	}
	if res.Replayed || res.Status != fabrica.StatusActive || res.FenceToken == 0 {
		return compute.Decision{}, fmt.Errorf("%w: %w: unexpected fabrica replay %q", contract.ErrStaleAuthority, ErrTerminalReplay, res.ID)
	}
	if res.Cost > canonReq.Job.MaxCharge {
		return persistDenial(fmt.Sprintf("estimated cost %d exceeds max_charge %d", res.Cost, canonReq.Job.MaxCharge))
	}

	concreteAssigns, assignErr := concreteAssignmentsFromReservation(res, cs.svc.meta.PoolID)
	if assignErr != nil {
		return compute.Decision{}, assignErr
	}
	visDevices, visErr := resolveVisibleDevices(concreteAssigns, cs.svc.meta.DeviceMap, isStrictEnforcementMode(cs.svc.enforcementMode))
	if visErr != nil {
		return persistDenial(visErr.Error())
	}
	if overlap, overlapErr := hasConcreteDeviceOverlap(cs.svc.meta.PoolID, concreteAssigns, visDevices, liveUnsettled, stagedAfter); overlapErr != nil {
		return compute.Decision{}, overlapErr
	} else if overlap {
		return persistDenial(fabrica.ErrInsufficientCapacity.Error())
	}

	nextState := stagedAfter.ExportState()
	stateBytes, err := json.Marshal(nextState)
	if err != nil {
		return compute.Decision{}, fmt.Errorf("%w: marshal staged fabrica state: %v", ErrStorageFailure, err)
	}
	if len(stateBytes) > cs.svc.limits.MaxFabricaSnapshotBytes || len(nextState.Reservations) > cs.svc.limits.MaxFabricaReservations {
		return persistDenial(ErrStorageHighWater.Error())
	}
	if lastFence == math.MaxInt64 {
		return compute.Decision{}, fmt.Errorf("%w: fence counter overflow", compute.ErrCorruptLedger)
	}

	fence := lastFence + 1
	unit := csDeterministicUnit(cs.svc.meta.PoolID, reqID, taskID, canonReq.Job.Generation, fence)
	granted, err := cs.signDecision(compute.Decision{
		Request: canonReq, State: compute.Granted, Fence: fence, Unit: unit, Expires: expires, Cost: res.Cost,
	})
	if err != nil {
		return compute.Decision{}, err
	}
	accels := csCanonicalAcceleratorGrants(res.Accelerators)
	seal, err := cs.signRecordSeal(reqID, effSec, res.ID, res.FenceToken, accels, granted.Signature)
	if err != nil {
		return compute.Decision{}, err
	}
	if err := closeExpiredRemoteRowsTx(ctx, tx, expiredRemote, now, nowBoot); err != nil {
		return compute.Decision{}, err
	}
	if err := csInsertDecisionTx(ctx, tx, granted, reqBytes, reqDigest, effSec, res.ID, res.FenceToken, accels, seal, now); err != nil {
		return compute.Decision{}, err
	}
	nextRecords := append(records, csVerifiedRecord{
		dec: granted, reqBytes: reqBytes, reqDigest: reqDigest, effSec: effSec,
		fabricaResID: res.ID, fabricaFence: res.FenceToken, accelerators: accels, recordSeal: seal,
	})
	if err := cs.updateMetaStateTx(ctx, tx, nextRecords, charges, lastFence, fence); err != nil {
		return compute.Decision{}, err
	}

	execRowRec := cs.svc.buildSyntheticHoldRowLocked(
		"compute-store:"+reqID, "cst-"+reqID, computeStoreRunnerID, "compute:"+canonReq.Job.Request.Owner,
		unit, reqDigest, res, concreteAssigns, visDevices, now, nowBoot, expires,
	)
	if err := upsertExecRow(ctx, tx, execRowRec); err != nil {
		return compute.Decision{}, err
	}

	nextMeta := cs.svc.meta
	nextMeta.PoolRev++
	nextMeta.FabricaStateJSON = string(stateBytes)
	nextMeta.FabricaSnapshotBytes = len(stateBytes)
	if _, err := appendEventTx(ctx, tx, &nextMeta, cs.svc.limits.MaxOutboxEvents, "compute_store_granted", execRowRec.CanonKey, contract.ExecHeld, contract.ReasonOK, now, nil); err != nil {
		return compute.Decision{}, err
	}
	if err := savePoolMeta(ctx, tx, nextMeta); err != nil {
		return compute.Decision{}, err
	}
	if err := cs.svc.commitTxLocked(ctx, "compute_reserve", tx, nextMeta, stagedAfter); err != nil {
		return compute.Decision{}, err
	}
	return csCloneDecision(granted), nil
}

// Status returns the persisted Decision for id after reverifying seals.
func (cs *ComputeStore) Status(ctx context.Context, id string) (compute.Decision, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return compute.Decision{}, err
	}
	cs.svc.mu.Lock()
	defer cs.svc.mu.Unlock()
	if cs.closed || cs.svc.closed {
		return compute.Decision{}, compute.ErrLedgerClosed
	}
	if strings.TrimSpace(id) == "" {
		return compute.Decision{}, compute.ErrNotFound
	}
	tx, err := cs.svc.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return compute.Decision{}, fmt.Errorf("commons compute status tx: %w", err)
	}
	defer tx.Rollback()
	records, _, _, err := cs.loadVerifiedStateTx(ctx, tx)
	if err != nil {
		return compute.Decision{}, err
	}
	for _, rec := range records {
		if rec.dec.Request.Job.Request.RequestID == id {
			return csCloneDecision(rec.dec), nil
		}
	}
	return compute.Decision{}, fmt.Errorf("%w: %q", compute.ErrNotFound, id)
}

// Begin atomically transitions a Granted hold to Running exactly once before
// launching the worker unit. Disabled until Ready.
func (cs *ComputeStore) Begin(ctx context.Context, id string, fence int64) (compute.Decision, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return compute.Decision{}, err
	}
	cs.svc.mu.Lock()
	defer cs.svc.mu.Unlock()
	if cs.closed || cs.svc.closed {
		return compute.Decision{}, compute.ErrLedgerClosed
	}
	if !cs.ready {
		return compute.Decision{}, compute.ErrNotReady
	}
	if strings.TrimSpace(id) == "" || fence <= 0 {
		return compute.Decision{}, fmt.Errorf("%w: invalid id or fence", compute.ErrStaleFence)
	}
	tx, err := cs.svc.db.BeginTx(ctx, nil)
	if err != nil {
		return compute.Decision{}, fmt.Errorf("commons compute begin tx: %w", err)
	}
	defer tx.Rollback()

	records, charges, lastFence, err := cs.loadVerifiedStateTx(ctx, tx)
	if err != nil {
		return compute.Decision{}, err
	}
	targetIdx := csFindRecordIndex(records, id)
	if targetIdx < 0 {
		return compute.Decision{}, fmt.Errorf("%w: %q", compute.ErrNotFound, id)
	}
	target := records[targetIdx]
	dec := target.dec
	if dec.Fence != fence {
		return compute.Decision{}, fmt.Errorf("%w: got %d want %d", compute.ErrStaleFence, fence, dec.Fence)
	}
	switch dec.State {
	case compute.Granted:
	case compute.Running:
		return compute.Decision{}, fmt.Errorf("%w: %q", compute.ErrAlreadyStarted, id)
	case compute.Released:
		return compute.Decision{}, fmt.Errorf("%w: %q", compute.ErrAlreadyFinished, id)
	case compute.Denied:
		return compute.Decision{}, fmt.Errorf("%w: %q", compute.ErrDecisionDenied, id)
	default:
		return compute.Decision{}, fmt.Errorf("%w: unexpected state %q", compute.ErrCorruptLedger, dec.State)
	}

	now := cs.nowFn()
	if dec.Expires.IsZero() || !now.Before(dec.Expires) {
		return compute.Decision{}, fmt.Errorf("%w: lease expired at %s", compute.ErrExpired, dec.Expires.Format(time.RFC3339Nano))
	}
	if dec.Request.Job.Paid != nil {
		reset := dec.Request.Job.Paid.Reset.UTC()
		if reset.IsZero() || !now.Before(reset) || dec.Expires.After(reset) {
			return compute.Decision{}, fmt.Errorf("%w: paid allowance window expired or exceeded", compute.ErrExpired)
		}
	}
	if maxGen, hasGen := csMaxGeneration(records, dec.Request.Job.Request.Owner, dec.Request.Job.TaskID); hasGen && maxGen > dec.Request.Job.Generation {
		return compute.Decision{}, fmt.Errorf("%w: generation %d superseded by %d", compute.ErrStaleGeneration, dec.Request.Job.Generation, maxGen)
	}

	running, err := cs.signDecision(compute.Decision{
		Request: dec.Request, State: compute.Running, Fence: dec.Fence, Unit: dec.Unit, Expires: dec.Expires, Cost: dec.Cost,
	})
	if err != nil {
		return compute.Decision{}, err
	}
	seal, err := cs.signRecordSeal(id, target.effSec, target.fabricaResID, target.fabricaFence, target.accelerators, running.Signature)
	if err != nil {
		return compute.Decision{}, err
	}
	decJSON, err := json.Marshal(running)
	if err != nil {
		return compute.Decision{}, fmt.Errorf("marshal running decision: %w", err)
	}
	res, err := tx.ExecContext(ctx,
		`UPDATE compute_decisions SET state = ?, signature = ?, record_seal = ?, decision_json = ?, started_at_ns = ? WHERE request_id = ? AND fence = ? AND state = ?`,
		compute.Running, running.Signature, seal, string(decJSON), now.UnixNano(), id, fence, compute.Granted,
	)
	if err != nil {
		return compute.Decision{}, fmt.Errorf("update compute decision to running: %w", err)
	}
	if affected, err := res.RowsAffected(); err != nil || affected != 1 {
		return compute.Decision{}, fmt.Errorf("%w: concurrent start transition for %q", compute.ErrAlreadyStarted, id)
	}

	records[targetIdx].dec = running
	records[targetIdx].recordSeal = seal
	if err := cs.updateMetaStateTx(ctx, tx, records, charges, lastFence, lastFence); err != nil {
		return compute.Decision{}, err
	}
	canonKey := "compute-store:" + id
	if execRowRec, found, err := loadExecByCanonKey(ctx, tx, canonKey); err != nil {
		return compute.Decision{}, err
	} else if found {
		startedAt := now
		execRowRec.State = contract.ExecRunning
		execRowRec.StartConsumed = true
		execRowRec.StartedAtUTC = &startedAt
		if err := upsertExecRow(ctx, tx, execRowRec); err != nil {
			return compute.Decision{}, err
		}
	}

	nextMeta := cs.svc.meta
	nextMeta.PoolRev++
	if _, err := appendEventTx(ctx, tx, &nextMeta, cs.svc.limits.MaxOutboxEvents, "compute_store_started", canonKey, contract.ExecRunning, contract.ReasonOK, now, nil); err != nil {
		return compute.Decision{}, err
	}
	if err := savePoolMeta(ctx, tx, nextMeta); err != nil {
		return compute.Decision{}, err
	}
	if err := cs.svc.commitTxLocked(ctx, "compute_begin", tx, nextMeta, nil); err != nil {
		return compute.Decision{}, err
	}
	return csCloneDecision(running), nil
}

// Finish atomically records the signed outcome, charges once, releases the
// shared Fabrica reservation + executions hold, and wakes queued local work.
// Allowed before Ready for restart reconciliation.
func (cs *ComputeStore) Finish(ctx context.Context, id string, fence int64, result []byte, reason string) (compute.Decision, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return compute.Decision{}, err
	}
	cs.svc.mu.Lock()
	defer cs.svc.mu.Unlock()
	if cs.closed || cs.svc.closed {
		return compute.Decision{}, compute.ErrLedgerClosed
	}
	if strings.TrimSpace(id) == "" || fence <= 0 {
		return compute.Decision{}, fmt.Errorf("%w: invalid id or fence", compute.ErrStaleFence)
	}
	if !utf8.ValidString(reason) {
		return compute.Decision{}, fmt.Errorf("%w: finish reason must be valid UTF-8", compute.ErrInvalidRequest)
	}
	tx, err := cs.svc.db.BeginTx(ctx, nil)
	if err != nil {
		return compute.Decision{}, fmt.Errorf("commons compute finish tx: %w", err)
	}
	defer tx.Rollback()

	records, charges, lastFence, err := cs.loadVerifiedStateTx(ctx, tx)
	if err != nil {
		return compute.Decision{}, err
	}
	targetIdx := csFindRecordIndex(records, id)
	if targetIdx < 0 {
		return compute.Decision{}, fmt.Errorf("%w: %q", compute.ErrNotFound, id)
	}
	target := records[targetIdx]
	dec := target.dec
	if dec.Fence != fence {
		return compute.Decision{}, fmt.Errorf("%w: got %d want %d", compute.ErrStaleFence, fence, dec.Fence)
	}
	switch dec.State {
	case compute.Released:
		return csCloneDecision(dec), nil
	case compute.Denied:
		return compute.Decision{}, fmt.Errorf("%w: %q", compute.ErrDecisionDenied, id)
	case compute.Granted, compute.Running:
	default:
		return compute.Decision{}, fmt.Errorf("%w: unexpected state %q", compute.ErrCorruptLedger, dec.State)
	}

	now := cs.nowFn()
	nowBoot := cs.svc.clock.BootElapsed()
	var resultCopy []byte
	if len(result) > 0 {
		resultCopy = slices.Clone(result)
	}
	released, err := cs.signDecision(compute.Decision{
		Request: dec.Request, State: compute.Released, Fence: dec.Fence, Unit: dec.Unit,
		Expires: dec.Expires, Cost: dec.Cost, Reason: reason, Result: resultCopy,
	})
	if err != nil {
		return compute.Decision{}, err
	}
	seal, err := cs.signRecordSeal(id, target.effSec, target.fabricaResID, target.fabricaFence, target.accelerators, released.Signature)
	if err != nil {
		return compute.Decision{}, err
	}
	decJSON, err := json.Marshal(released)
	if err != nil {
		return compute.Decision{}, fmt.Errorf("marshal released decision: %w", err)
	}
	resExec, err := tx.ExecContext(ctx,
		`UPDATE compute_decisions SET state = ?, reason = ?, result = ?, signature = ?, record_seal = ?, decision_json = ?, finished_at_ns = ? WHERE request_id = ? AND fence = ? AND state IN (?, ?)`,
		compute.Released, released.Reason, released.Result, released.Signature, seal, string(decJSON), now.UnixNano(), id, fence, compute.Granted, compute.Running,
	)
	if err != nil {
		return compute.Decision{}, fmt.Errorf("update compute decision to released: %w", err)
	}
	if affected, err := resExec.RowsAffected(); err != nil || affected != 1 {
		return compute.Decision{}, fmt.Errorf("%w: unable to transition %q to released", compute.ErrCorruptLedger, id)
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO compute_charges (request_id, owner, task_id, generation, fence, amount, charged_at_ns) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		id, released.Request.Job.Request.Owner, released.Request.Job.TaskID, int64(released.Request.Job.Generation), released.Fence, released.Cost, now.UnixNano(),
	); err != nil {
		return compute.Decision{}, fmt.Errorf("record compute charge for %q: %w", id, err)
	}

	records[targetIdx].dec = released
	records[targetIdx].recordSeal = seal
	nextCharges := append(charges, csVerifiedCharge{
		requestID: id, owner: released.Request.Job.Request.Owner, taskID: released.Request.Job.TaskID,
		generation: released.Request.Job.Generation, fence: released.Fence, amount: released.Cost,
	})
	if err := cs.updateMetaStateTx(ctx, tx, records, nextCharges, lastFence, lastFence); err != nil {
		return compute.Decision{}, err
	}

	staged, err := cs.svc.stageSchedulerLocked()
	if err != nil {
		return compute.Decision{}, err
	}
	staged.Expire()
	if target.fabricaResID != "" {
		if _, relErr := staged.ReleaseFenced(target.fabricaResID, target.fabricaFence); relErr != nil {
			if !errors.Is(relErr, fabrica.ErrAlreadyReleased) && !errors.Is(relErr, fabrica.ErrAlreadyExpired) && !errors.Is(relErr, fabrica.ErrNotFound) {
				return compute.Decision{}, fmt.Errorf("%w: release shared fabrica reservation %q: %v", ErrStorageFailure, target.fabricaResID, relErr)
			}
		}
	}
	stateBytes, err := json.Marshal(staged.ExportState())
	if err != nil {
		return compute.Decision{}, fmt.Errorf("%w: marshal fabrica state after finish: %v", ErrStorageFailure, err)
	}

	canonKey := "compute-store:" + id
	if execRowRec, found, err := loadExecByCanonKey(ctx, tx, canonKey); err != nil {
		return compute.Decision{}, err
	} else if found {
		closedAt, closedBoot := now, nowBoot
		execRowRec.State = contract.ExecClosed
		execRowRec.GateSealed = true
		execRowRec.ClosedAtUTC = &closedAt
		execRowRec.ClosedAtBoot = &closedBoot
		if err := upsertExecRow(ctx, tx, execRowRec); err != nil {
			return compute.Decision{}, err
		}
	}

	nextMeta := cs.svc.meta
	nextMeta.PoolRev++
	nextMeta.FabricaStateJSON = string(stateBytes)
	nextMeta.FabricaSnapshotBytes = len(stateBytes)
	if _, err := appendEventTx(ctx, tx, &nextMeta, cs.svc.limits.MaxOutboxEvents, "compute_store_finished", canonKey, contract.ExecClosed, contract.ReasonOK, now, nil); err != nil {
		return compute.Decision{}, err
	}
	if err := savePoolMeta(ctx, tx, nextMeta); err != nil {
		return compute.Decision{}, err
	}
	if err := cs.svc.commitTxLocked(ctx, "compute_finish", tx, nextMeta, staged); err != nil {
		return compute.Decision{}, err
	}
	if cs.svc.autoAdmit && !cs.svc.pressure.PauseStarts && !cs.svc.isAdmissionBlockedLocked() {
		_, _ = cs.svc.admitLoopLocked(ctx)
	}
	return csCloneDecision(released), nil
}

// Active returns all active holds (Granted or Running, including expired holds
// not yet Finished) ordered by ascending Fence. Allowed before Ready.
func (cs *ComputeStore) Active(ctx context.Context) ([]compute.Decision, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cs.svc.mu.Lock()
	defer cs.svc.mu.Unlock()
	if cs.closed || cs.svc.closed {
		return nil, compute.ErrLedgerClosed
	}
	tx, err := cs.svc.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("commons compute active tx: %w", err)
	}
	defer tx.Rollback()
	records, _, _, err := cs.loadVerifiedStateTx(ctx, tx)
	if err != nil {
		return nil, err
	}
	var out []compute.Decision
	for _, rec := range records {
		if rec.dec.State == compute.Granted || rec.dec.State == compute.Running {
			out = append(out, csCloneDecision(rec.dec))
		}
	}
	slices.SortFunc(out, func(a, b compute.Decision) int {
		if a.Fence < b.Fence {
			return -1
		}
		if a.Fence > b.Fence {
			return 1
		}
		return 0
	})
	return out, nil
}

// Quote returns a fresh availability quote computed over the unified shared
// pool capacity (accounting for all active local, ComputeStore, and Comlink holds).
func (cs *ComputeStore) Quote(ctx context.Context) (compute.Quote, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return compute.Quote{}, err
	}
	cs.svc.mu.Lock()
	defer cs.svc.mu.Unlock()
	if cs.closed || cs.svc.closed {
		return compute.Quote{}, compute.ErrLedgerClosed
	}
	if !cs.ready {
		return compute.Quote{}, compute.ErrNotReady
	}
	tx, err := cs.svc.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return compute.Quote{}, fmt.Errorf("commons compute quote tx: %w", err)
	}
	defer tx.Rollback()
	if _, _, _, err := cs.loadVerifiedStateTx(ctx, tx); err != nil {
		if errors.Is(err, compute.ErrCorruptLedger) {
			cs.ready = false
		}
		return compute.Quote{}, err
	}

	var freeCPU, freeMem int64
	if !cs.svc.meta.Cordoned && !cs.svc.storageFault && !cs.svc.meta.StorageHighWater {
		staged, err := cs.svc.stageSchedulerLocked()
		if err != nil {
			return compute.Quote{}, err
		}
		staged.Expire()
		allUnsettled, err := loadExecsByQuery(ctx, tx, `WHERE state IN ('held','starting','running','draining','quarantined')`)
		if err != nil {
			return compute.Quote{}, err
		}
		liveUnsettled, _ := splitLiveAndExpiredRemoteUnsettled(staged, allUnsettled)
		if fabricaActive, unsettledHolds, buildErr := buildHeldEntriesFromSlice(staged.ListReservations(true), liveUnsettled); buildErr == nil {
			if heldUnion, unionErr := contract.ComputeHeldUnion(fabricaActive, unsettledHolds); unionErr == nil {
				freeVec := subtractVectorsNonNegative(cs.svc.meta.Envelope.Effective, heldUnion)
				freeCPU, freeMem = freeVec.CPUMilli, freeVec.MemoryMiB
			}
		}
	}
	return compute.Quote{
		Provider:   cs.svc.meta.PoolID,
		FreeCPU:    freeCPU,
		FreeMemory: freeMem,
		Expires:    cs.nowFn().Add(computeDefaultQuoteTTL),
		Isolation:  cs.isolation,
	}, nil
}

// Close detaches this ComputeStore view without closing the underlying shared Service.
func (cs *ComputeStore) Close() error {
	if cs == nil || cs.svc == nil {
		return nil
	}
	cs.svc.mu.Lock()
	defer cs.svc.mu.Unlock()
	cs.closed = true
	cs.ready = false
	return nil
}

// =============================================================================
// Service FabricaComputeOwner Implementation (Comlink Remote Compute Unification)
// =============================================================================

type remoteBindingRow struct {
	ReservationID      string
	FenceToken         uint64
	RequestID          string
	Owner              string
	LeaseBindingDigest string
	VisibleDevices     []int64
	Status             string
}

// FabricaSnapshot returns a live Fabrica capacity snapshot over the unified
// commons pool, accounting for active local, ComputeStore, and remote holds.
func (s *Service) FabricaSnapshot(ctx context.Context) (fabrica.Snapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fabrica.Snapshot{}, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	staged, err := s.stageSchedulerLocked()
	if err != nil {
		return fabrica.Snapshot{}, err
	}
	staged.Expire()
	allUnsettled, err := loadExecsByQuery(ctx, s.db, `WHERE state IN ('held','starting','running','draining','quarantined')`)
	if err != nil {
		return fabrica.Snapshot{}, err
	}
	liveUnsettled, _ := splitLiveAndExpiredRemoteUnsettled(staged, allUnsettled)
	return s.snapshotWithUnsettledLocked(staged, liveUnsettled), nil
}

// FabricaGet returns reservationID from the unified Fabrica scheduler after
// sweeping expired leases.
func (s *Service) FabricaGet(ctx context.Context, reservationID string) (fabrica.Reservation, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fabrica.Reservation{}, false, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	staged, err := s.stageSchedulerLocked()
	if err != nil {
		return fabrica.Reservation{}, false, err
	}
	staged.Expire()
	res, ok := staged.Get(reservationID)
	return res, ok, nil
}

// FabricaReserve admits a fenced remote Comlink compute reservation bound to
// leaseBindingDigest against the single commons.Service scheduler and SQLite WAL.
func (s *Service) FabricaReserve(
	ctx context.Context,
	owner, leaseBindingDigest string,
	req fabrica.ReserveRequest,
	allowPreemption bool,
) (res fabrica.Reservation, visibleDevices []int64, before, during fabrica.MachineStatus, preempted []fabrica.Reservation, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(owner) == "" || strings.TrimSpace(leaseBindingDigest) == "" {
		err = fmt.Errorf("%w: owner and lease binding digest are required", fabrica.ErrInvalidRequest)
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		err = fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
		return
	}
	if s.storageFault || s.meta.Cordoned {
		err = fmt.Errorf("%w: pool cordoned (%s)", contract.ErrPoolCordoned, s.effectiveCordonReasonLocked())
		return
	}
	if s.meta.ReconcileRequired {
		err = fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrReconcileRequired)
		return
	}
	if s.meta.StorageHighWater {
		err = fmt.Errorf("%w: %w", contract.ErrPoolCordoned, ErrStorageHighWater)
		return
	}

	fReq := csCloneReserveRequest(req)
	fReq.Owner = owner
	if strings.TrimSpace(fReq.RequestID) == "" {
		fReq.RequestID = "rem:" + leaseBindingDigest
	}
	if len(fReq.AllowedMachines) == 0 {
		fReq.AllowedMachines = []string{s.meta.PoolID}
	}

	staged, err := s.stageSchedulerLocked()
	if err != nil {
		return
	}
	staged.Expire()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		err = fmt.Errorf("%w: begin fabrica_reserve tx: %v", ErrStorageFailure, err)
		return
	}
	defer tx.Rollback()

	allUnsettled, err := loadExecsByQuery(ctx, tx, `WHERE state IN ('held','starting','running','draining','quarantined')`)
	if err != nil {
		return
	}
	liveUnsettled, expiredRemote := splitLiveAndExpiredRemoteUnsettled(staged, allUnsettled)
	beforeSnap := s.snapshotWithUnsettledLocked(staged, liveUnsettled)
	before = findFabricaMachineStatus(beforeSnap, s.meta.PoolID)
	nowUTC, nowBoot := s.clock.NowUTC(), s.clock.BootElapsed()

	if existingByLease, found, bErr := loadRemoteBindingByLeaseDigestTx(ctx, tx, leaseBindingDigest); bErr != nil {
		err = bErr
		return
	} else if found && existingByLease.RequestID != fReq.RequestID {
		err = fmt.Errorf("%w: lease binding already bound to request %q", fabrica.ErrRequestConflict, existingByLease.RequestID)
		return
	}

	var (
		existingBinding    remoteBindingRow
		hasExistingBinding bool
	)
	if existing, found, bErr := loadRemoteBindingByReqIDTx(ctx, tx, fReq.RequestID); bErr != nil {
		err = bErr
		return
	} else if found {
		if existing.Owner != owner || existing.LeaseBindingDigest != leaseBindingDigest {
			err = ErrFabricaBindingMismatch
			return
		}
		existingBinding = existing
		hasExistingBinding = true
	}

	// Always evaluate through the staged Fabrica Scheduler so parameter
	// fingerprint conflicts return fabrica.ErrRequestConflict even after release/expiry.
	var stagedAfter *fabrica.Scheduler
	if allowPreemption {
		stagedAfter, res, preempted, err = reserveWithPreemptionExcludingUnsettled(staged, s.meta.PoolID, s.clock, fReq, liveUnsettled, nowUTC)
	} else {
		stagedAfter, res, err = reserveExcludingUnsettled(staged, s.meta.PoolID, s.clock, fReq, liveUnsettled, nowUTC)
	}
	if err != nil {
		return
	}
	// Reject any non-active or unfenced reservation (including terminal replays)
	// BEFORE handling idempotent replay so released/expired/preempted holds can
	// never be handed back as active credentials.
	if res.Status != fabrica.StatusActive || res.FenceToken == 0 {
		err = terminalReplayErr(res.ID, res.Status)
		return
	}
	if res.Replayed {
		if !hasExistingBinding {
			existing, found, bErr := loadRemoteBindingByResIDTx(ctx, tx, res.ID)
			if bErr != nil {
				err = bErr
				return
			}
			if !found {
				err = ErrFabricaBindingMismatch
				return
			}
			existingBinding = existing
		}
		if existingBinding.ReservationID != res.ID ||
			existingBinding.FenceToken != res.FenceToken ||
			existingBinding.Owner != owner ||
			existingBinding.LeaseBindingDigest != leaseBindingDigest {
			err = ErrFabricaBindingMismatch
			return
		}
		if existingBinding.Status != string(fabrica.StatusActive) {
			err = terminalReplayErr(existingBinding.ReservationID, fabrica.ReservationStatus(existingBinding.Status))
			return
		}
		cur, curErr := staged.CheckCurrent(res.ID, res.FenceToken)
		if curErr != nil {
			err = fmt.Errorf("%w: %w: %w", contract.ErrStaleAuthority, ErrTerminalReplay, curErr)
			return
		}
		if cur.Status != fabrica.StatusActive {
			err = terminalReplayErr(cur.ID, cur.Status)
			return
		}
		cur.Replayed = true
		return cur, slices.Clone(existingBinding.VisibleDevices), before, findFabricaMachineStatus(beforeSnap, cur.MachineID), nil, nil
	}
	if hasExistingBinding {
		err = terminalReplayErr(existingBinding.ReservationID, fabrica.ReservationStatus(existingBinding.Status))
		return
	}

	concreteAssigns, err := concreteAssignmentsFromReservation(res, s.meta.PoolID)
	if err != nil {
		return
	}
	visibleDevices, err = resolveVisibleDevices(concreteAssigns, s.meta.DeviceMap, isStrictEnforcementMode(s.enforcementMode))
	if err != nil {
		return
	}
	remainingUnsettled := filterOutPreemptedRows(liveUnsettled, preempted)
	if overlap, overlapErr := hasConcreteDeviceOverlap(s.meta.PoolID, concreteAssigns, visibleDevices, remainingUnsettled, stagedAfter); overlapErr != nil {
		err = overlapErr
		return
	} else if overlap {
		err = fabrica.ErrInsufficientCapacity
		return
	}

	nextState := stagedAfter.ExportState()
	stateBytes, err := json.Marshal(nextState)
	if err != nil {
		err = fmt.Errorf("%w: marshal staged fabrica state: %v", ErrStorageFailure, err)
		return
	}
	if len(stateBytes) > s.limits.MaxFabricaSnapshotBytes || len(nextState.Reservations) > s.limits.MaxFabricaReservations {
		err = ErrStorageHighWater
		return
	}
	if err = closeExpiredRemoteRowsTx(ctx, tx, expiredRemote, nowUTC, nowBoot); err != nil {
		return
	}
	for _, v := range preempted {
		if err = markRemoteBindingStatusTx(ctx, tx, v.ID, string(fabrica.StatusPreempted), nowUTC); err != nil {
			return
		}
		if row, found, lErr := loadExecByCanonKey(ctx, tx, "comlink-fabrica:"+v.ID); lErr != nil {
			err = lErr
			return
		} else if found {
			closedAt, closedBoot := nowUTC, nowBoot
			row.State, row.GateSealed, row.ClosedAtUTC, row.ClosedAtBoot = contract.ExecClosed, true, &closedAt, &closedBoot
			if err = upsertExecRow(ctx, tx, row); err != nil {
				return
			}
		}
	}

	visJSON := []byte("[]")
	if len(visibleDevices) > 0 {
		if visJSON, err = json.Marshal(visibleDevices); err != nil {
			err = fmt.Errorf("%w: marshal visible devices: %v", ErrStorageFailure, err)
			return
		}
	}
	if _, err = tx.ExecContext(ctx, `
		INSERT INTO fabrica_remote_bindings (
			reservation_id, fence_token, request_id, owner, lease_binding_digest,
			visible_devices_json, status, created_at_ns, updated_at_ns
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		res.ID, int64(res.FenceToken), res.RequestID, owner, leaseBindingDigest,
		string(visJSON), string(res.Status), nowUTC.UnixNano(), nowUTC.UnixNano(),
	); err != nil {
		err = fmt.Errorf("%w: insert remote fabrica binding: %v", ErrStorageFailure, err)
		return
	}

	canonKey := "comlink-fabrica:" + res.ID
	scopeName := s.scopeNamer(s.meta.PoolID, s.meta.PoolIncarnation, s.meta.OwnerEpoch, canonKey, res.ID, res.FenceToken)
	execRowRec := s.buildSyntheticHoldRowLocked(
		canonKey, "cft-"+res.ID, fabricaOwnerRunnerID, "comlink:"+owner, scopeName,
		leaseBindingDigest, res, concreteAssigns, visibleDevices, nowUTC, nowBoot, res.ExpiresAt,
	)
	if err = upsertExecRow(ctx, tx, execRowRec); err != nil {
		return
	}

	nextMeta := s.meta
	nextMeta.PoolRev++
	nextMeta.FabricaStateJSON = string(stateBytes)
	nextMeta.FabricaSnapshotBytes = len(stateBytes)
	if _, err = appendEventTx(ctx, tx, &nextMeta, s.limits.MaxOutboxEvents, "fabrica_remote_reserved", canonKey, contract.ExecHeld, contract.ReasonOK, nowUTC, nil); err != nil {
		return
	}
	if err = savePoolMeta(ctx, tx, nextMeta); err != nil {
		return
	}
	if err = s.commitTxLocked(ctx, "fabrica_reserve", tx, nextMeta, stagedAfter); err != nil {
		return
	}
	during = findFabricaMachineStatus(s.snapshotWithUnsettledLocked(stagedAfter, append(remainingUnsettled, execRowRec)), res.MachineID)
	return res, slices.Clone(visibleDevices), before, during, preempted, nil
}

// FabricaExtend lengthens an active fenced remote reservation bound to
// leaseBindingDigest atomically inside the unified scheduler and SQLite WAL.
func (s *Service) FabricaExtend(
	ctx context.Context,
	reservationID string,
	fenceToken uint64,
	leaseBindingDigest string,
	extra time.Duration,
) (fabrica.Reservation, []int64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(reservationID) == "" || strings.TrimSpace(leaseBindingDigest) == "" {
		return fabrica.Reservation{}, nil, fmt.Errorf("%w: reservation_id and lease binding digest required", fabrica.ErrInvalidRequest)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fabrica.Reservation{}, nil, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fabrica.Reservation{}, nil, fmt.Errorf("%w: begin fabrica_extend tx: %v", ErrStorageFailure, err)
	}
	defer tx.Rollback()

	binding, found, err := loadRemoteBindingByResIDTx(ctx, tx, reservationID)
	if err != nil {
		return fabrica.Reservation{}, nil, err
	}
	if !found || binding.FenceToken != fenceToken || binding.LeaseBindingDigest != leaseBindingDigest {
		return fabrica.Reservation{}, nil, ErrFabricaBindingMismatch
	}
	staged, err := s.stageSchedulerLocked()
	if err != nil {
		return fabrica.Reservation{}, nil, err
	}
	staged.Expire()
	ext, err := staged.ExtendFenced(reservationID, fenceToken, extra)
	if err != nil {
		return fabrica.Reservation{}, nil, err
	}
	stateBytes, err := json.Marshal(staged.ExportState())
	if err != nil {
		return fabrica.Reservation{}, nil, fmt.Errorf("%w: marshal fabrica state after extend: %v", ErrStorageFailure, err)
	}
	nowUTC := s.clock.NowUTC()
	if err := markRemoteBindingStatusTx(ctx, tx, reservationID, string(ext.Status), nowUTC); err != nil {
		return fabrica.Reservation{}, nil, err
	}
	canonKey := "comlink-fabrica:" + reservationID
	if row, found, err := loadExecByCanonKey(ctx, tx, canonKey); err != nil {
		return fabrica.Reservation{}, nil, err
	} else if found && row.Grant != nil {
		row.Grant.StopByUTC = ext.ExpiresAt.UTC()
		if err := upsertExecRow(ctx, tx, row); err != nil {
			return fabrica.Reservation{}, nil, err
		}
	}
	nextMeta := s.meta
	nextMeta.PoolRev++
	nextMeta.FabricaStateJSON = string(stateBytes)
	nextMeta.FabricaSnapshotBytes = len(stateBytes)
	if _, err := appendEventTx(ctx, tx, &nextMeta, s.limits.MaxOutboxEvents, "fabrica_remote_extended", canonKey, contract.ExecHeld, contract.ReasonOK, nowUTC, nil); err != nil {
		return fabrica.Reservation{}, nil, err
	}
	if err := savePoolMeta(ctx, tx, nextMeta); err != nil {
		return fabrica.Reservation{}, nil, err
	}
	if err := s.commitTxLocked(ctx, "fabrica_extend", tx, nextMeta, staged); err != nil {
		return fabrica.Reservation{}, nil, err
	}
	return ext, slices.Clone(binding.VisibleDevices), nil
}

// FabricaRelease releases a fenced remote reservation at most once, frees
// shared-pool capacity, wakes queued local work, and returns the terminal
// reservation plus post-release machine capacity status.
func (s *Service) FabricaRelease(
	ctx context.Context,
	reservationID string,
	fenceToken uint64,
	leaseBindingDigest string,
) (fabrica.Reservation, fabrica.MachineStatus, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(reservationID) == "" || strings.TrimSpace(leaseBindingDigest) == "" {
		return fabrica.Reservation{}, fabrica.MachineStatus{}, fmt.Errorf("%w: reservation_id and lease binding digest required", fabrica.ErrInvalidRequest)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fabrica.Reservation{}, fabrica.MachineStatus{}, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fabrica.Reservation{}, fabrica.MachineStatus{}, fmt.Errorf("%w: begin fabrica_release tx: %v", ErrStorageFailure, err)
	}
	defer tx.Rollback()

	binding, found, err := loadRemoteBindingByResIDTx(ctx, tx, reservationID)
	if err != nil {
		return fabrica.Reservation{}, fabrica.MachineStatus{}, err
	}
	if !found || binding.FenceToken != fenceToken || binding.LeaseBindingDigest != leaseBindingDigest {
		return fabrica.Reservation{}, fabrica.MachineStatus{}, ErrFabricaBindingMismatch
	}
	staged, err := s.stageSchedulerLocked()
	if err != nil {
		return fabrica.Reservation{}, fabrica.MachineStatus{}, err
	}
	staged.Expire()
	rel, err := staged.ReleaseFenced(reservationID, fenceToken)
	if err != nil {
		return fabrica.Reservation{}, fabrica.MachineStatus{}, err
	}
	stateBytes, err := json.Marshal(staged.ExportState())
	if err != nil {
		return fabrica.Reservation{}, fabrica.MachineStatus{}, fmt.Errorf("%w: marshal fabrica state after release: %v", ErrStorageFailure, err)
	}

	nowUTC, nowBoot := s.clock.NowUTC(), s.clock.BootElapsed()
	if err := markRemoteBindingStatusTx(ctx, tx, reservationID, string(rel.Status), nowUTC); err != nil {
		return fabrica.Reservation{}, fabrica.MachineStatus{}, err
	}
	canonKey := "comlink-fabrica:" + reservationID
	if row, found, err := loadExecByCanonKey(ctx, tx, canonKey); err != nil {
		return fabrica.Reservation{}, fabrica.MachineStatus{}, err
	} else if found {
		closedAt, closedBoot := nowUTC, nowBoot
		row.State, row.GateSealed, row.ClosedAtUTC, row.ClosedAtBoot = contract.ExecClosed, true, &closedAt, &closedBoot
		if err := upsertExecRow(ctx, tx, row); err != nil {
			return fabrica.Reservation{}, fabrica.MachineStatus{}, err
		}
	}
	allUnsettled, err := loadExecsByQuery(ctx, tx, `WHERE state IN ('held','starting','running','draining','quarantined')`)
	if err != nil {
		return fabrica.Reservation{}, fabrica.MachineStatus{}, err
	}
	liveUnsettled, expiredRemote := splitLiveAndExpiredRemoteUnsettled(staged, allUnsettled)
	if err := closeExpiredRemoteRowsTx(ctx, tx, expiredRemote, nowUTC, nowBoot); err != nil {
		return fabrica.Reservation{}, fabrica.MachineStatus{}, err
	}
	nextMeta := s.meta
	nextMeta.PoolRev++
	nextMeta.FabricaStateJSON = string(stateBytes)
	nextMeta.FabricaSnapshotBytes = len(stateBytes)
	if _, err := appendEventTx(ctx, tx, &nextMeta, s.limits.MaxOutboxEvents, "fabrica_remote_released", canonKey, contract.ExecClosed, contract.ReasonOK, nowUTC, nil); err != nil {
		return fabrica.Reservation{}, fabrica.MachineStatus{}, err
	}
	if err := savePoolMeta(ctx, tx, nextMeta); err != nil {
		return fabrica.Reservation{}, fabrica.MachineStatus{}, err
	}
	if err := s.commitTxLocked(ctx, "fabrica_release", tx, nextMeta, staged); err != nil {
		return fabrica.Reservation{}, fabrica.MachineStatus{}, err
	}
	afterStatus := findFabricaMachineStatus(s.snapshotWithUnsettledLocked(staged, liveUnsettled), rel.MachineID)
	if s.autoAdmit && !s.pressure.PauseStarts && !s.isAdmissionBlockedLocked() {
		_, _ = s.admitLoopLocked(ctx)
	}
	return rel, afterStatus, nil
}

// =============================================================================
// Shared Hold, Snapshot, Signing, and Canonicalization Helpers
// =============================================================================

func (s *Service) buildSyntheticHoldRowLocked(
	canonKey, ticketID, runnerID, rootSwarmID, scopeName, reqDigest string,
	res fabrica.Reservation, assigns []AcceleratorAssignment, visDevices []int64,
	nowUTC time.Time, nowBoot time.Duration, expiresUTC time.Time,
) *execRow {
	vec := fabricaReservationVector(res)
	stopUTC := expiresUTC.UTC()
	if stopUTC.IsZero() {
		stopUTC = res.ExpiresAt.UTC()
	}
	dur := max(stopUTC.Sub(nowUTC), time.Second)
	stopBoot := nowBoot + dur
	key := contract.ExecutionKey{
		Authority: contract.CallerAuthority{
			PoolID: s.meta.PoolID, PoolIncarnation: s.meta.PoolIncarnation,
			RunnerID: runnerID, OperatorPrincipal: runnerID, RootSwarmID: rootSwarmID, SwarmID: rootSwarmID,
			AuthKind: contract.AuthBoundedLocalRun, LocalRunID: ticketID, AuthorizedBy: runnerID,
			RunExpiresAt: stopUTC, ScopeDigest: reqDigest,
		},
		InvocationID: ticketID, Attempt: 1,
	}
	req := contract.ExecutionRequest{
		SchemaVersion: contract.SchemaVersion, Key: key, RecipeDigest: reqDigest, InputSnapshotDigest: reqDigest,
		ProfileID: runnerID, ProfileRevision: 1, ProfileDigest: reqDigest, Vector: vec.Clone(),
		MaxRuntime: dur, HardStopUTC: stopUTC, BootDeadline: stopBoot, PermittedScopeDigest: reqDigest,
		WorkClass: contract.WorkClassBuild, PriorityBand: contract.PriorityNormal,
	}
	grant := contract.ComputeGrant{
		SchemaVersion: contract.SchemaVersion, Key: key, RequestDigest: reqDigest, OwnerEpoch: s.meta.OwnerEpoch,
		ReservationID: res.ID, FenceToken: res.FenceToken, GrantedVector: vec.Clone(),
		VisibleDevices: slices.Clone(visDevices), StartByUTC: stopUTC, StopByUTC: stopUTC,
		StartByBoot: stopBoot, StopByBoot: stopBoot, BootID: s.clock.BootID(),
		EnforcementMode: s.enforcementMode, ProfileDigest: reqDigest, ScopeName: scopeName,
	}
	heldAt := nowUTC.UTC()
	return &execRow{
		CanonKey: canonKey, TicketID: ticketID, PoolIncarnation: s.meta.PoolIncarnation, Key: key,
		RequestDigest: reqDigest, Request: req, RunnerID: runnerID, RootSwarmID: rootSwarmID, SwarmID: rootSwarmID,
		State: contract.ExecHeld, WaitReason: contract.ReasonOK, OwnerEpoch: s.meta.OwnerEpoch,
		ReservationID: res.ID, FenceToken: res.FenceToken, ScopeName: scopeName, Grant: &grant,
		AccelAssignments: cloneAcceleratorAssignments(assigns), QueuedAtUTC: heldAt, QueuedAtBoot: nowBoot, HeldAtUTC: &heldAt,
	}
}

func splitLiveAndExpiredRemoteUnsettled(staged *fabrica.Scheduler, unsettled []*execRow) (live, expiredRemote []*execRow) {
	if len(unsettled) == 0 {
		return nil, nil
	}
	activeIDs := make(map[string]struct{})
	for _, r := range staged.ListReservations(true) {
		if r.Status == fabrica.StatusActive {
			activeIDs[r.ID] = struct{}{}
		}
	}
	for _, row := range unsettled {
		if row.RunnerID == fabricaOwnerRunnerID {
			if _, ok := activeIDs[row.ReservationID]; !ok {
				expiredRemote = append(expiredRemote, row)
				continue
			}
		}
		live = append(live, row)
	}
	return live, expiredRemote
}

func closeExpiredRemoteRowsTx(ctx context.Context, tx sqlQueryer, rows []*execRow, nowUTC time.Time, nowBoot time.Duration) error {
	for _, row := range rows {
		closedAt, closedBoot := nowUTC.UTC(), nowBoot
		row.State, row.GateSealed, row.ClosedAtUTC, row.ClosedAtBoot = contract.ExecClosed, true, &closedAt, &closedBoot
		if err := upsertExecRow(ctx, tx, row); err != nil {
			return err
		}
		if err := markRemoteBindingStatusTx(ctx, tx, row.ReservationID, string(fabrica.StatusExpired), nowUTC); err != nil {
			return err
		}
	}
	return nil
}

func filterOutPreemptedRows(rows []*execRow, victims []fabrica.Reservation) []*execRow {
	if len(victims) == 0 {
		return rows
	}
	cut := make(map[string]struct{}, len(victims))
	for _, v := range victims {
		cut[v.ID] = struct{}{}
	}
	out := make([]*execRow, 0, len(rows))
	for _, r := range rows {
		if _, ok := cut[r.ReservationID]; !ok {
			out = append(out, r)
		}
	}
	return out
}

func (s *Service) snapshotWithUnsettledLocked(staged *fabrica.Scheduler, unsettled []*execRow) fabrica.Snapshot {
	snap := staged.Snapshot()
	if len(unsettled) == 0 {
		return snap
	}
	fabricaActive, unsettledHolds, buildErr := buildHeldEntriesFromSlice(staged.ListReservations(true), unsettled)
	if buildErr != nil {
		return snap
	}
	heldUnion, unionErr := contract.ComputeHeldUnion(fabricaActive, unsettledHolds)
	if unionErr != nil {
		return snap
	}
	freeVec := subtractVectorsNonNegative(s.meta.Envelope.Effective, heldUnion)
	var usedAccels, freeAccels int64
	for _, a := range heldUnion.Accelerators {
		usedAccels += a.Count
	}
	for _, a := range freeVec.Accelerators {
		freeAccels += a.Count
	}
	snap.UsedCPUMilli, snap.FreeCPUMilli = heldUnion.CPUMilli, freeVec.CPUMilli
	snap.UsedMemoryMiB, snap.FreeMemoryMiB = heldUnion.MemoryMiB, freeVec.MemoryMiB
	snap.UsedAccelerators, snap.FreeAccelerators = usedAccels, freeAccels
	snap.ActiveReservations = max(snap.ActiveReservations, len(unsettled))
	usedByModel := make(map[string]int64, len(heldUnion.Accelerators))
	for _, a := range heldUnion.Accelerators {
		usedByModel[a.Model] += a.Count
	}
	for i := range snap.Machines {
		if snap.Machines[i].ID == s.meta.PoolID {
			snap.Machines[i].CPUMilliUsed, snap.Machines[i].CPUMilliFree = heldUnion.CPUMilli, freeVec.CPUMilli
			snap.Machines[i].MemoryMiBUsed, snap.Machines[i].MemoryMiBFree = heldUnion.MemoryMiB, freeVec.MemoryMiB
			snap.Machines[i].ActiveReservations = max(snap.Machines[i].ActiveReservations, len(unsettled))
			for j := range snap.Machines[i].Accelerators {
				used := min(usedByModel[snap.Machines[i].Accelerators[j].Model], snap.Machines[i].Accelerators[j].Total)
				snap.Machines[i].Accelerators[j].Used = used
				snap.Machines[i].Accelerators[j].Free = max(int64(0), snap.Machines[i].Accelerators[j].Total-used)
			}
		}
	}
	return snap
}

func findFabricaMachineStatus(snap fabrica.Snapshot, machineID string) fabrica.MachineStatus {
	for _, m := range snap.Machines {
		if m.ID == machineID {
			return m
		}
	}
	return fabrica.MachineStatus{ID: machineID}
}

func reserveWithPreemptionExcludingUnsettled(
	staged *fabrica.Scheduler, poolID string, clock contract.Clock,
	fReq fabrica.ReserveRequest, unsettled []*execRow, nowUTC time.Time,
) (*fabrica.Scheduler, fabrica.Reservation, []fabrica.Reservation, error) {
	activeIDs := make(map[string]struct{})
	for _, r := range staged.ListReservations(true) {
		if r.Status == fabrica.StatusActive {
			activeIDs[r.ID] = struct{}{}
		}
	}
	for _, u := range unsettled {
		if _, ok := activeIDs[u.ReservationID]; !ok {
			nextSched, res, err := reserveExcludingUnsettled(staged, poolID, clock, fReq, unsettled, nowUTC)
			return nextSched, res, nil, err
		}
	}
	res, victims, err := staged.ReserveWithPreemption(fReq)
	return staged, res, victims, err
}

func loadRemoteBindingByResIDTx(ctx context.Context, q sqlQueryer, reservationID string) (remoteBindingRow, bool, error) {
	return scanRemoteBindingRow(q.QueryRowContext(ctx,
		`SELECT reservation_id, fence_token, request_id, owner, lease_binding_digest, visible_devices_json, status FROM fabrica_remote_bindings WHERE reservation_id = ?`,
		reservationID))
}

func loadRemoteBindingByReqIDTx(ctx context.Context, q sqlQueryer, requestID string) (remoteBindingRow, bool, error) {
	return scanRemoteBindingRow(q.QueryRowContext(ctx,
		`SELECT reservation_id, fence_token, request_id, owner, lease_binding_digest, visible_devices_json, status FROM fabrica_remote_bindings WHERE request_id = ?`,
		requestID))
}

func loadRemoteBindingByLeaseDigestTx(ctx context.Context, q sqlQueryer, leaseBindingDigest string) (remoteBindingRow, bool, error) {
	return scanRemoteBindingRow(q.QueryRowContext(ctx,
		`SELECT reservation_id, fence_token, request_id, owner, lease_binding_digest, visible_devices_json, status FROM fabrica_remote_bindings WHERE lease_binding_digest = ? LIMIT 1`,
		leaseBindingDigest))
}

func terminalReplayErr(resID string, status fabrica.ReservationStatus) error {
	switch status {
	case fabrica.StatusReleased:
		return fmt.Errorf("%w: %w: %w: reservation %q status=%s", contract.ErrStaleAuthority, ErrTerminalReplay, fabrica.ErrAlreadyReleased, resID, status)
	case fabrica.StatusExpired:
		return fmt.Errorf("%w: %w: %w: reservation %q status=%s", contract.ErrStaleAuthority, ErrTerminalReplay, fabrica.ErrAlreadyExpired, resID, status)
	case fabrica.StatusPreempted:
		return fmt.Errorf("%w: %w: %w: reservation %q status=%s", contract.ErrStaleAuthority, ErrTerminalReplay, fabrica.ErrAlreadyPreempted, resID, status)
	default:
		return fmt.Errorf("%w: %w: reservation %q status=%s", contract.ErrStaleAuthority, ErrTerminalReplay, resID, status)
	}
}

func scanRemoteBindingRow(row *sql.Row) (remoteBindingRow, bool, error) {
	var (
		b       remoteBindingRow
		fence   int64
		visJSON string
	)
	err := row.Scan(&b.ReservationID, &fence, &b.RequestID, &b.Owner, &b.LeaseBindingDigest, &visJSON, &b.Status)
	if errors.Is(err, sql.ErrNoRows) {
		return remoteBindingRow{}, false, nil
	}
	if err != nil {
		return remoteBindingRow{}, false, fmt.Errorf("%w: load remote fabrica binding: %v", ErrStorageFailure, err)
	}
	b.FenceToken = uint64(fence)
	if visJSON != "" && visJSON != "[]" {
		if err := json.Unmarshal([]byte(visJSON), &b.VisibleDevices); err != nil {
			return remoteBindingRow{}, false, fmt.Errorf("%w: decode remote binding visible_devices: %v", ErrStorageFailure, err)
		}
	}
	return b, true, nil
}

func markRemoteBindingStatusTx(ctx context.Context, q sqlQueryer, reservationID, status string, nowUTC time.Time) error {
	if _, err := q.ExecContext(ctx,
		`UPDATE fabrica_remote_bindings SET status = ?, updated_at_ns = ? WHERE reservation_id = ?`,
		status, nowUTC.UTC().UnixNano(), reservationID,
	); err != nil {
		return fmt.Errorf("%w: update remote fabrica binding %s: %v", ErrStorageFailure, reservationID, err)
	}
	return nil
}

func (cs *ComputeStore) signDecision(d compute.Decision) (compute.Decision, error) {
	d = csNormalizeDecision(d)
	payload, err := json.Marshal(csSignedDecisionPayload{
		Domain: computeDecisionSigningDomain, Request: d.Request, State: d.State,
		Fence: d.Fence, Unit: d.Unit, Expires: d.Expires, Cost: d.Cost, Reason: d.Reason, Result: d.Result,
	})
	if err != nil {
		return compute.Decision{}, fmt.Errorf("marshal decision for signing: %w", err)
	}
	d.Signature = ed25519.Sign(cs.key, payload)
	if err := compute.VerifyDecision(d, cs.pub); err != nil {
		return compute.Decision{}, fmt.Errorf("self-verify signed decision: %w", err)
	}
	return d, nil
}

func (cs *ComputeStore) signRecordSeal(requestID string, effSec int64, fabricaResID string, fabricaFence uint64, accels []fabrica.AcceleratorGrant, decisionSig []byte) ([]byte, error) {
	payload, err := json.Marshal(csRecordSealPayload{
		Domain: computeRecordSealDomain, RequestID: requestID, EffectiveSec: effSec,
		FabricaResID: fabricaResID, FabricaFence: fabricaFence,
		Accelerators: csCanonicalAcceleratorGrants(accels), DecisionSig: decisionSig,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal compute record seal: %w", err)
	}
	return ed25519.Sign(cs.key, payload), nil
}

func (cs *ComputeStore) verifyRecordSeal(requestID string, effSec int64, fabricaResID string, fabricaFence uint64, accels []fabrica.AcceleratorGrant, decisionSig, seal []byte) error {
	if len(seal) != ed25519.SignatureSize {
		return fmt.Errorf("%w: invalid compute record seal length %d for %q", compute.ErrCorruptLedger, len(seal), requestID)
	}
	payload, err := json.Marshal(csRecordSealPayload{
		Domain: computeRecordSealDomain, RequestID: requestID, EffectiveSec: effSec,
		FabricaResID: fabricaResID, FabricaFence: fabricaFence,
		Accelerators: csCanonicalAcceleratorGrants(accels), DecisionSig: decisionSig,
	})
	if err != nil || !ed25519.Verify(cs.pub, payload, seal) {
		return fmt.Errorf("%w: invalid compute record seal signature for %q", compute.ErrCorruptLedger, requestID)
	}
	return nil
}

func (cs *ComputeStore) signMetaSeal(poolID string, pub []byte, lastFence int64, stateDigest string) ([]byte, error) {
	payload, err := json.Marshal(csMetaSealPayload{
		Domain: computeMetaSealDomain, PoolID: poolID, PublicKey: pub, LastFence: lastFence, StateDigest: stateDigest,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal compute meta seal: %w", err)
	}
	return ed25519.Sign(cs.key, payload), nil
}

func (cs *ComputeStore) verifyMetaSeal(poolID string, pub []byte, lastFence int64, stateDigest string, seal []byte) error {
	if len(seal) != ed25519.SignatureSize {
		return fmt.Errorf("%w: invalid compute_store_meta seal length %d", compute.ErrCorruptLedger, len(seal))
	}
	payload, err := json.Marshal(csMetaSealPayload{
		Domain: computeMetaSealDomain, PoolID: poolID, PublicKey: pub, LastFence: lastFence, StateDigest: stateDigest,
	})
	if err != nil || !ed25519.Verify(cs.pub, payload, seal) {
		return fmt.Errorf("%w: invalid compute_store_meta seal signature", compute.ErrCorruptLedger)
	}
	return nil
}

func csComputeStateDigest(records []csVerifiedRecord, charges []csVerifiedCharge) (string, error) {
	var p csStateDigestPayload
	p.Domain = computeStateDomain
	p.Decisions = make([]struct {
		RequestID  string `json:"request_id"`
		State      string `json:"state"`
		Fence      int64  `json:"fence"`
		Signature  []byte `json:"signature"`
		RecordSeal []byte `json:"record_seal"`
	}, len(records))
	for i, r := range records {
		p.Decisions[i].RequestID = r.dec.Request.Job.Request.RequestID
		p.Decisions[i].State = r.dec.State
		p.Decisions[i].Fence = r.dec.Fence
		p.Decisions[i].Signature = r.dec.Signature
		p.Decisions[i].RecordSeal = r.recordSeal
	}
	slices.SortFunc(p.Decisions, func(a, b struct {
		RequestID  string `json:"request_id"`
		State      string `json:"state"`
		Fence      int64  `json:"fence"`
		Signature  []byte `json:"signature"`
		RecordSeal []byte `json:"record_seal"`
	}) int {
		return strings.Compare(a.RequestID, b.RequestID)
	})
	p.Charges = make([]struct {
		RequestID  string `json:"request_id"`
		Owner      string `json:"owner"`
		TaskID     string `json:"task_id"`
		Generation uint64 `json:"generation"`
		Fence      int64  `json:"fence"`
		Amount     int64  `json:"amount"`
	}, len(charges))
	for i, c := range charges {
		p.Charges[i].RequestID = c.requestID
		p.Charges[i].Owner = c.owner
		p.Charges[i].TaskID = c.taskID
		p.Charges[i].Generation = c.generation
		p.Charges[i].Fence = c.fence
		p.Charges[i].Amount = c.amount
	}
	slices.SortFunc(p.Charges, func(a, b struct {
		RequestID  string `json:"request_id"`
		Owner      string `json:"owner"`
		TaskID     string `json:"task_id"`
		Generation uint64 `json:"generation"`
		Fence      int64  `json:"fence"`
		Amount     int64  `json:"amount"`
	}) int {
		return strings.Compare(a.RequestID, b.RequestID)
	})
	b, err := json.Marshal(p)
	if err != nil {
		return "", fmt.Errorf("marshal compute state digest: %w", err)
	}
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

func (cs *ComputeStore) updateMetaStateTx(ctx context.Context, tx sqlQueryer, records []csVerifiedRecord, charges []csVerifiedCharge, expectedPrevFence, nextFence int64) error {
	stateDigest, err := csComputeStateDigest(records, charges)
	if err != nil {
		return err
	}
	seal, err := cs.signMetaSeal(cs.svc.meta.PoolID, cs.pub, nextFence, stateDigest)
	if err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx,
		`UPDATE compute_store_meta SET last_fence = ?, state_digest = ?, meta_seal = ? WHERE id = 1 AND last_fence = ?`,
		nextFence, stateDigest, seal, expectedPrevFence,
	)
	if err != nil {
		return fmt.Errorf("update compute_store_meta: %w", err)
	}
	if affected, err := res.RowsAffected(); err != nil || affected != 1 {
		return fmt.Errorf("%w: concurrent compute_store_meta mutation", compute.ErrCorruptLedger)
	}
	return nil
}

func (cs *ComputeStore) loadVerifiedStateTx(ctx context.Context, tx sqlQueryer) ([]csVerifiedRecord, []csVerifiedCharge, int64, error) {
	var (
		storedPoolID, storedStateDigest string
		storedPub, storedSeal           []byte
		lastFence                       int64
	)
	err := tx.QueryRowContext(ctx,
		`SELECT pool_id, public_key, last_fence, state_digest, meta_seal FROM compute_store_meta WHERE id = 1`,
	).Scan(&storedPoolID, &storedPub, &lastFence, &storedStateDigest, &storedSeal)
	if err != nil {
		return nil, nil, 0, fmt.Errorf("%w: read compute_store_meta: %v", compute.ErrCorruptLedger, err)
	}
	if storedPoolID != cs.svc.meta.PoolID {
		return nil, nil, 0, fmt.Errorf("%w: compute_store_meta pool_id %q != %q", compute.ErrInventoryMismatch, storedPoolID, cs.svc.meta.PoolID)
	}
	if !bytes.Equal(storedPub, cs.pub) {
		return nil, nil, 0, fmt.Errorf("%w: compute_store_meta signing key mismatch", compute.ErrKeyMismatch)
	}
	if lastFence < 0 {
		return nil, nil, 0, fmt.Errorf("%w: negative last_fence %d", compute.ErrCorruptLedger, lastFence)
	}
	if err := cs.verifyMetaSeal(storedPoolID, storedPub, lastFence, storedStateDigest, storedSeal); err != nil {
		return nil, nil, 0, err
	}

	rows, err := tx.QueryContext(ctx, `
		SELECT request_id, request_digest, request_json, owner, task_id, generation, state,
		       fence, unit, expires_ns, effective_duration_sec, fabrica_res_id, fabrica_fence,
		       granted_accelerators_json, cost, reason, result, signature, record_seal, decision_json
		FROM compute_decisions ORDER BY request_id ASC`)
	if err != nil {
		return nil, nil, 0, fmt.Errorf("%w: query compute_decisions: %v", compute.ErrCorruptLedger, err)
	}
	defer rows.Close()

	var records []csVerifiedRecord
	seenFences := make(map[int64]struct{})
	for rows.Next() {
		var (
			reqID, reqDigest, reqJSON, owner, taskID, state, unit, fabResID, accelsJSON, reason, decJSON string
			gen, fence, expiresNS, effSec, fabFence, cost                                                int64
			result, sig, seal                                                                            []byte
		)
		if err := rows.Scan(&reqID, &reqDigest, &reqJSON, &owner, &taskID, &gen, &state,
			&fence, &unit, &expiresNS, &effSec, &fabResID, &fabFence,
			&accelsJSON, &cost, &reason, &result, &sig, &seal, &decJSON); err != nil {
			return nil, nil, 0, fmt.Errorf("%w: scan compute_decision: %v", compute.ErrCorruptLedger, err)
		}
		var dec compute.Decision
		if err := json.Unmarshal([]byte(decJSON), &dec); err != nil {
			return nil, nil, 0, fmt.Errorf("%w: decode compute_decision %q: %v", compute.ErrCorruptLedger, reqID, err)
		}
		if err := compute.VerifyDecision(dec, cs.pub); err != nil {
			return nil, nil, 0, fmt.Errorf("%w: decision signature for %q: %v", compute.ErrCorruptLedger, reqID, err)
		}
		if dec.Request.Job.Request.RequestID != reqID || dec.State != state || dec.Fence != fence || dec.Unit != unit || dec.Cost != cost || !bytes.Equal(dec.Signature, sig) {
			return nil, nil, 0, fmt.Errorf("%w: decision column mismatch for %q", compute.ErrCorruptLedger, reqID)
		}
		var accels []fabrica.AcceleratorGrant
		if accelsJSON != "" && accelsJSON != "[]" {
			if err := json.Unmarshal([]byte(accelsJSON), &accels); err != nil {
				return nil, nil, 0, fmt.Errorf("%w: decode granted_accelerators for %q: %v", compute.ErrCorruptLedger, reqID, err)
			}
		}
		if err := cs.verifyRecordSeal(reqID, effSec, fabResID, uint64(fabFence), accels, sig, seal); err != nil {
			return nil, nil, 0, err
		}
		if state != compute.Denied {
			if fence <= 0 || fence > lastFence {
				return nil, nil, 0, fmt.Errorf("%w: out-of-range fence %d for %q", compute.ErrCorruptLedger, fence, reqID)
			}
			if _, dup := seenFences[fence]; dup {
				return nil, nil, 0, fmt.Errorf("%w: duplicate fence %d", compute.ErrCorruptLedger, fence)
			}
			seenFences[fence] = struct{}{}
		}
		records = append(records, csVerifiedRecord{
			dec: dec, reqBytes: []byte(reqJSON), reqDigest: reqDigest, effSec: effSec,
			fabricaResID: fabResID, fabricaFence: uint64(fabFence), accelerators: accels, recordSeal: seal,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, nil, 0, fmt.Errorf("%w: iterate compute_decisions: %v", compute.ErrCorruptLedger, err)
	}
	if int64(len(seenFences)) != lastFence {
		return nil, nil, 0, fmt.Errorf("%w: fence sequence incomplete (%d != %d)", compute.ErrCorruptLedger, len(seenFences), lastFence)
	}

	cRows, err := tx.QueryContext(ctx, `SELECT request_id, owner, task_id, generation, fence, amount FROM compute_charges ORDER BY request_id ASC`)
	if err != nil {
		return nil, nil, 0, fmt.Errorf("%w: query compute_charges: %v", compute.ErrCorruptLedger, err)
	}
	defer cRows.Close()
	var charges []csVerifiedCharge
	for cRows.Next() {
		var ch csVerifiedCharge
		var gen int64
		if err := cRows.Scan(&ch.requestID, &ch.owner, &ch.taskID, &gen, &ch.fence, &ch.amount); err != nil {
			return nil, nil, 0, fmt.Errorf("%w: scan compute_charge: %v", compute.ErrCorruptLedger, err)
		}
		ch.generation = uint64(gen)
		charges = append(charges, ch)
	}
	if err := cRows.Err(); err != nil {
		return nil, nil, 0, fmt.Errorf("%w: iterate compute_charges: %v", compute.ErrCorruptLedger, err)
	}
	if computedDigest, err := csComputeStateDigest(records, charges); err != nil {
		return nil, nil, 0, err
	} else if computedDigest != storedStateDigest {
		return nil, nil, 0, fmt.Errorf("%w: compute state_digest mismatch", compute.ErrCorruptLedger)
	}
	return records, charges, lastFence, nil
}

func csInsertDecisionTx(
	ctx context.Context, tx sqlQueryer, dec compute.Decision, reqBytes []byte, reqDigest string,
	effSec int64, fabResID string, fabFence uint64, accels []fabrica.AcceleratorGrant, seal []byte, now time.Time,
) error {
	decJSON, err := json.Marshal(dec)
	if err != nil {
		return fmt.Errorf("marshal decision: %w", err)
	}
	accelsJSON := "[]"
	if len(accels) > 0 {
		b, err := json.Marshal(csCanonicalAcceleratorGrants(accels))
		if err != nil {
			return fmt.Errorf("marshal granted_accelerators: %w", err)
		}
		accelsJSON = string(b)
	}
	var expiresNS int64
	if !dec.Expires.IsZero() {
		expiresNS = dec.Expires.UTC().UnixNano()
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO compute_decisions (
			request_id, request_digest, request_json, owner, task_id, generation,
			state, fence, unit, expires_ns, effective_duration_sec,
			fabrica_res_id, fabrica_fence, granted_accelerators_json,
			cost, reason, result, signature, record_seal, decision_json, created_at_ns
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		dec.Request.Job.Request.RequestID, reqDigest, string(reqBytes),
		dec.Request.Job.Request.Owner, dec.Request.Job.TaskID, int64(dec.Request.Job.Generation),
		dec.State, dec.Fence, dec.Unit, expiresNS, effSec, fabResID, int64(fabFence), accelsJSON,
		dec.Cost, dec.Reason, dec.Result, dec.Signature, seal, string(decJSON), now.UTC().UnixNano(),
	)
	return err
}

func csCheckPaidAuthorityTx(ctx context.Context, tx sqlQueryer, provider string, paid *compute.Allowance) error {
	if paid == nil {
		return nil
	}
	var name string
	if err := tx.QueryRowContext(ctx, `SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'quota_authorities'`).Scan(&name); errors.Is(err, sql.ErrNoRows) {
		return compute.ErrQuotaNotAuthoritative
	} else if err != nil {
		return fmt.Errorf("%w: check quota_authorities: %v", ErrStorageFailure, err)
	}
	var cfgProvider string
	var allowGrant int
	err := tx.QueryRowContext(ctx, `SELECT provider, allow_grant FROM quota_authorities WHERE account = ? AND bucket = ?`, paid.Account, paid.Bucket).Scan(&cfgProvider, &allowGrant)
	if errors.Is(err, sql.ErrNoRows) || allowGrant != 1 || cfgProvider != provider {
		return compute.ErrQuotaNotAuthoritative
	}
	return err
}

func csFindRecordIndex(records []csVerifiedRecord, id string) int {
	for i := range records {
		if records[i].dec.Request.Job.Request.RequestID == id {
			return i
		}
	}
	return -1
}

func csSupportsIsolation(supported, requested string) bool {
	return requested == "" || requested == supported || (requested == compute.Cooperative && supported == compute.Isolated)
}

func csMaxGeneration(records []csVerifiedRecord, owner, taskID string) (uint64, bool) {
	var maxGen uint64
	var found bool
	for _, r := range records {
		if r.dec.State != compute.Denied && r.dec.Request.Job.Request.Owner == owner && r.dec.Request.Job.TaskID == taskID {
			if !found || r.dec.Request.Job.Generation > maxGen {
				maxGen, found = r.dec.Request.Job.Generation, true
			}
		}
	}
	return maxGen, found
}

func csDeterministicUnit(machineID, requestID, taskID string, generation uint64, fence int64) string {
	h := sha256.New()
	fmt.Fprintf(h, "%s\x00%s\x00%s\x00%s\x00%d\x00%d", computeUnitSigningDomain, machineID, requestID, taskID, generation, fence)
	return leaseUnitPrefix + hex.EncodeToString(h.Sum(nil)[:16]) + leaseUnitSuffix
}

func csCanonicalAcceleratorGrants(grants []fabrica.AcceleratorGrant) []fabrica.AcceleratorGrant {
	if len(grants) == 0 {
		return nil
	}
	out := make([]fabrica.AcceleratorGrant, len(grants))
	for i, g := range grants {
		g.DeviceIDs = slices.Clone(g.DeviceIDs)
		slices.Sort(g.DeviceIDs)
		out[i] = g
	}
	slices.SortFunc(out, func(a, b fabrica.AcceleratorGrant) int {
		if a.Model != b.Model {
			return strings.Compare(a.Model, b.Model)
		}
		if a.VRAMMiB != b.VRAMMiB {
			if a.VRAMMiB < b.VRAMMiB {
				return -1
			}
			return 1
		}
		if a.Count < b.Count {
			return -1
		}
		if a.Count > b.Count {
			return 1
		}
		return 0
	})
	return out
}

func fabricaReqToVector(req fabrica.ReserveRequest) contract.ResourceVector {
	vec := contract.ResourceVector{CPUMilli: req.CPUMilli, MemoryMiB: req.MemoryMiB}
	if len(req.Accelerators) > 0 {
		vec.Accelerators = make([]contract.AcceleratorReq, len(req.Accelerators))
		for i, a := range req.Accelerators {
			vec.Accelerators[i] = contract.AcceleratorReq{Model: a.Model, Count: a.Count, MinVRAMMiB: a.MinVRAMMiB}
		}
	}
	return vec
}

func csValidateTTLConsistency(r fabrica.ReserveRequest) error {
	if r.TTL < 0 {
		return errors.New("ttl must be non-negative")
	}
	if r.TTL != 0 && r.DurationSeconds != 0 {
		if r.DurationSeconds <= 0 || r.DurationSeconds > math.MaxInt64/int64(time.Second) || r.TTL != time.Duration(r.DurationSeconds)*time.Second {
			return errors.New("conflicting ttl and duration_seconds")
		}
	}
	return nil
}

func csCeilSeconds(d time.Duration) (int64, error) {
	if d <= 0 {
		return 0, errors.New("duration must be positive")
	}
	sec := int64(d / time.Second)
	if d%time.Second != 0 {
		if sec == math.MaxInt64 {
			return 0, errors.New("duration overflow")
		}
		sec++
	}
	return sec, nil
}

func csNormalizeTime(t time.Time) time.Time {
	if t.IsZero() {
		return time.Time{}
	}
	return t.UTC()
}

func csCloneReserveRequest(r fabrica.ReserveRequest) fabrica.ReserveRequest {
	cp := r
	cp.Accelerators = slices.Clone(r.Accelerators)
	cp.AllowedMachines = slices.Clone(r.AllowedMachines)
	cp.ExcludedMachines = slices.Clone(r.ExcludedMachines)
	cp.RequiredLabels = maps.Clone(r.RequiredLabels)
	cp.ForbiddenLabels = maps.Clone(r.ForbiddenLabels)
	return cp
}

func csCloneRequest(req compute.Request) compute.Request {
	cp := req
	cp.Job.Request = csCloneReserveRequest(req.Job.Request)
	cp.Job.Outputs = slices.Clone(req.Job.Outputs)
	if req.Job.Paid != nil {
		p := *req.Job.Paid
		cp.Job.Paid = &p
	}
	return cp
}

func csCloneDecision(d compute.Decision) compute.Decision {
	cp := d
	cp.Request = csCloneRequest(d.Request)
	if len(d.Result) > 0 {
		cp.Result = slices.Clone(d.Result)
	} else {
		cp.Result = nil
	}
	cp.Signature = slices.Clone(d.Signature)
	return cp
}

func csCanonicalizeRequest(req compute.Request) (compute.Request, []byte, string, error) {
	c := csCloneRequest(req)
	c.Job.Deadline = csNormalizeTime(c.Job.Deadline)
	if c.Job.Paid != nil {
		c.Job.Paid.Reset = csNormalizeTime(c.Job.Paid.Reset)
	}
	if c.Job.Request.TTL > 0 && c.Job.Request.DurationSeconds == 0 {
		sec, err := csCeilSeconds(c.Job.Request.TTL)
		if err != nil {
			return compute.Request{}, nil, "", err
		}
		c.Job.Request.DurationSeconds = sec
	}
	c.Job.Request.TTL = 0
	b, err := json.Marshal(c)
	if err != nil {
		return compute.Request{}, nil, "", err
	}
	sum := sha256.Sum256(b)
	return c, b, "sha256:" + hex.EncodeToString(sum[:]), nil
}

func csNormalizeDecision(d compute.Decision) compute.Decision {
	out := csCloneDecision(d)
	out.Expires = csNormalizeTime(out.Expires)
	out.Request.Job.Deadline = csNormalizeTime(out.Request.Job.Deadline)
	if out.Request.Job.Paid != nil {
		out.Request.Job.Paid.Reset = csNormalizeTime(out.Request.Job.Paid.Reset)
	}
	if out.Request.Job.Request.TTL > 0 && out.Request.Job.Request.DurationSeconds == 0 {
		if sec, err := csCeilSeconds(out.Request.Job.Request.TTL); err == nil {
			out.Request.Job.Request.DurationSeconds = sec
		}
	}
	out.Request.Job.Request.TTL = 0
	if len(out.Result) == 0 {
		out.Result = nil
	}
	return out
}

func csValidateRequestUTF8(req compute.Request) error {
	j, r := req.Job, req.Job.Request
	for _, s := range []string{
		r.RequestID, r.Owner, string(r.Packing), j.TaskID, j.Provider, j.Profile, j.Isolation, j.ProfileDigest,
		req.ProtocolID, req.Agreement.Schema, req.Agreement.PredecessorDigest, req.Agreement.TermsDigest,
		req.Agreement.ProposalDigest, req.Agreement.AgreementDigest, req.Agreement.Terms.Budget.Currency,
		req.Agreement.Terms.CompletionWindow.Earliest, req.Agreement.Terms.CompletionWindow.Latest,
	} {
		if !utf8.ValidString(s) {
			return errors.New("request contains invalid UTF-8")
		}
	}
	for _, s := range j.Outputs {
		if !utf8.ValidString(s) {
			return errors.New("job outputs contain invalid UTF-8")
		}
	}
	if j.Paid != nil && (!utf8.ValidString(j.Paid.Account) || !utf8.ValidString(j.Paid.Bucket)) {
		return errors.New("job paid allowance contains invalid UTF-8")
	}
	for _, a := range r.Accelerators {
		if !utf8.ValidString(a.Model) {
			return errors.New("accelerator requirement contains invalid UTF-8")
		}
	}
	for k, v := range r.RequiredLabels {
		if !utf8.ValidString(k) || !utf8.ValidString(v) {
			return errors.New("required labels contain invalid UTF-8")
		}
	}
	for k, v := range r.ForbiddenLabels {
		if !utf8.ValidString(k) || !utf8.ValidString(v) {
			return errors.New("forbidden labels contain invalid UTF-8")
		}
	}
	return nil
}
