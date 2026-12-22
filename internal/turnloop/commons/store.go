package commons

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const poolSchemaSQL = `
CREATE TABLE IF NOT EXISTS pool_meta (
	id                     INTEGER PRIMARY KEY CHECK (id = 1),
	schema_version         TEXT NOT NULL,
	pool_id                TEXT NOT NULL,
	pool_incarnation       TEXT NOT NULL,
	policy_revision        TEXT NOT NULL,
	owner_epoch            INTEGER NOT NULL,
	pool_rev               INTEGER NOT NULL,
	boot_id                TEXT NOT NULL,
	canonical_path         TEXT NOT NULL,
	envelope_json          TEXT NOT NULL,
	cordoned               INTEGER NOT NULL DEFAULT 0,
	cordon_reason          TEXT NOT NULL DEFAULT '',
	storage_high_water     INTEGER NOT NULL DEFAULT 0,
	reconcile_required     INTEGER NOT NULL DEFAULT 0,
	last_reconcile_utc_ns  INTEGER NOT NULL DEFAULT 0,
	fabrica_state_json     TEXT NOT NULL,
	fabrica_snapshot_bytes INTEGER NOT NULL DEFAULT 0,
	last_commit_latency_ns INTEGER NOT NULL DEFAULT 0,
	next_event_seq         INTEGER NOT NULL DEFAULT 0,
	min_retained_event_seq INTEGER NOT NULL DEFAULT 1,
	next_queue_seq         INTEGER NOT NULL DEFAULT 0,
	next_nonce_seq         INTEGER NOT NULL DEFAULT 0,
	device_map_json        TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS executions (
	canon_key             TEXT PRIMARY KEY,
	ticket_id             TEXT NOT NULL UNIQUE,
	pool_incarnation      TEXT NOT NULL,
	execution_key_json    TEXT NOT NULL,
	request_digest        TEXT NOT NULL,
	request_json          TEXT NOT NULL,
	runner_id             TEXT NOT NULL,
	root_swarm_id         TEXT NOT NULL,
	swarm_id              TEXT NOT NULL,
	single_flight_key     TEXT NOT NULL DEFAULT '',
	sponsor_canon_key     TEXT NOT NULL DEFAULT '',
	state                 TEXT NOT NULL,
	wait_reason           TEXT NOT NULL DEFAULT '',
	enqueued_seq          INTEGER NOT NULL,
	owner_epoch           INTEGER NOT NULL DEFAULT 0,
	reservation_id        TEXT NOT NULL DEFAULT '',
	fence_token           INTEGER NOT NULL DEFAULT 0,
	scope_name            TEXT NOT NULL DEFAULT '',
	grant_json            TEXT NOT NULL DEFAULT '',
	start_nonce           TEXT NOT NULL DEFAULT '',
	start_consumed        INTEGER NOT NULL DEFAULT 0,
	gate_sealed           INTEGER NOT NULL DEFAULT 0,
	queued_at_utc_ns      INTEGER NOT NULL,
	queued_at_boot_ns     INTEGER NOT NULL,
	held_at_utc_ns        INTEGER,
	starting_at_utc_ns    INTEGER,
	started_at_utc_ns     INTEGER,
	draining_at_utc_ns    INTEGER,
	closed_at_utc_ns      INTEGER,
	closed_at_boot_ns     INTEGER,
	terminal_receipt_json  TEXT NOT NULL DEFAULT '',
	dedupe_expires_utc_ns  INTEGER NOT NULL DEFAULT 0,
	accel_assignments_json TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_executions_state_seq
	ON executions(state, enqueued_seq);
CREATE INDEX IF NOT EXISTS idx_executions_res_id
	ON executions(reservation_id) WHERE reservation_id != '';
CREATE INDEX IF NOT EXISTS idx_executions_scope_name
	ON executions(scope_name) WHERE scope_name != '';
CREATE INDEX IF NOT EXISTS idx_executions_single_flight
	ON executions(single_flight_key) WHERE single_flight_key != '';
CREATE INDEX IF NOT EXISTS idx_executions_sponsor
	ON executions(sponsor_canon_key) WHERE sponsor_canon_key != '';

CREATE TABLE IF NOT EXISTS charges (
	canon_key         TEXT PRIMARY KEY,
	pool_incarnation  TEXT NOT NULL DEFAULT '',
	reservation_id    TEXT NOT NULL,
	root_swarm_id     TEXT NOT NULL,
	single_flight_key TEXT NOT NULL DEFAULT '',
	cost              INTEGER NOT NULL,
	refund            INTEGER NOT NULL DEFAULT 0,
	final_cost        INTEGER NOT NULL,
	charge_count      INTEGER NOT NULL DEFAULT 1 CHECK (charge_count = 1),
	charged_at_utc_ns INTEGER NOT NULL,
	UNIQUE(pool_incarnation, reservation_id)
);

CREATE TABLE IF NOT EXISTS demands (
	swarm_id      TEXT PRIMARY KEY,
	pool_id       TEXT NOT NULL,
	root_swarm_id TEXT NOT NULL,
	demand_rev    INTEGER NOT NULL,
	demand_digest TEXT NOT NULL,
	demand_json   TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS pool_events (
	seq              INTEGER PRIMARY KEY,
	event_json       TEXT NOT NULL,
	occurred_at_ns   INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS incarnation_archives (
	incarnation        TEXT PRIMARY KEY,
	owner_epoch        INTEGER NOT NULL,
	archived_at_utc_ns INTEGER NOT NULL,
	fabrica_state_json TEXT NOT NULL,
	fabrica_sha256     TEXT NOT NULL,
	total_reservations INTEGER NOT NULL,
	total_spent        INTEGER NOT NULL
);
`

type poolMetaRow struct {
	SchemaVersion        string
	PoolID               string
	PoolIncarnation      string
	PolicyRevision       string
	OwnerEpoch           uint64
	PoolRev              uint64
	BootID               string
	CanonicalPath        string
	Envelope             contract.PoolEnvelope
	Cordoned             bool
	CordonReason         contract.ReasonCode
	StorageHighWater     bool
	ReconcileRequired    bool
	LastReconcileAtUTC   time.Time
	FabricaStateJSON     string
	FabricaSnapshotBytes int
	LastCommitLatency    time.Duration
	NextEventSeq         uint64
	MinRetainedEventSeq  uint64
	NextQueueSeq         uint64
	NextNonceSeq         uint64
	DeviceMap            map[string][]int64
}

type execRow struct {
	CanonKey         string
	TicketID         string
	PoolIncarnation  string
	Key              contract.ExecutionKey
	RequestDigest    string
	Request          contract.ExecutionRequest
	RunnerID         string
	RootSwarmID      string
	SwarmID          string
	SingleFlightKey  string
	SponsorCanonKey  string
	State            contract.ExecutionState
	WaitReason       contract.ReasonCode
	EnqueuedSeq      uint64
	OwnerEpoch       uint64
	ReservationID    string
	FenceToken       uint64
	ScopeName        string
	Grant            *contract.ComputeGrant
	AccelAssignments []AcceleratorAssignment
	StartNonce       string
	StartConsumed    bool
	GateSealed       bool
	QueuedAtUTC      time.Time
	QueuedAtBoot     time.Duration
	HeldAtUTC        *time.Time
	StartingAtUTC    *time.Time
	StartedAtUTC     *time.Time
	DrainingAtUTC    *time.Time
	ClosedAtUTC      *time.Time
	ClosedAtBoot     *time.Duration
	TerminalReceipt  *contract.TerminalReceipt
	DedupeExpiresUTC time.Time
}

func (r *execRow) toRecord() ExecutionRecord {
	rec := ExecutionRecord{
		CanonKey:        r.CanonKey,
		TicketID:        r.TicketID,
		PoolIncarnation: r.PoolIncarnation,
		Key:             r.Key,
		RequestDigest:   r.RequestDigest,
		State:           r.State,
		EnqueuedSeq:     r.EnqueuedSeq,
		OwnerEpoch:      r.OwnerEpoch,
		ReservationID:   r.ReservationID,
		FenceToken:      r.FenceToken,
		ScopeName:       r.ScopeName,
		GateSealed:      r.GateSealed,
		StartConsumed:   r.StartConsumed,
		SponsorCanonKey: r.SponsorCanonKey,
		WaitReason:      r.WaitReason,
		QueuedAtUTC:     r.QueuedAtUTC,
		QueuedAtBoot:    r.QueuedAtBoot,
	}
	if r.Grant != nil {
		g := *r.Grant
		g.GrantedVector = g.GrantedVector.Clone()
		g.VisibleDevices = slices.Clone(g.VisibleDevices)
		rec.Grant = &g
	}
	rec.AcceleratorAssignments = cloneAcceleratorAssignments(r.AccelAssignments)
	if r.TerminalReceipt != nil {
		tr := *r.TerminalReceipt
		rec.TerminalReceipt = &tr
	}
	if r.HeldAtUTC != nil {
		t := *r.HeldAtUTC
		rec.HeldAtUTC = &t
	}
	if r.StartingAtUTC != nil {
		t := *r.StartingAtUTC
		rec.StartingAtUTC = &t
	}
	if r.StartedAtUTC != nil {
		t := *r.StartedAtUTC
		rec.StartedAtUTC = &t
	}
	if r.DrainingAtUTC != nil {
		t := *r.DrainingAtUTC
		rec.DrainingAtUTC = &t
	}
	if r.ClosedAtUTC != nil {
		t := *r.ClosedAtUTC
		rec.ClosedAtUTC = &t
	}
	if r.ClosedAtBoot != nil {
		d := *r.ClosedAtBoot
		rec.ClosedAtBoot = &d
	}
	return rec
}

type sqlQueryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func isSQLiteBusyError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "database is locked") ||
		strings.Contains(msg, "sqlite_busy") ||
		strings.Contains(msg, "database table is locked")
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func nullableTimeNS(t *time.Time) any {
	if t == nil || t.IsZero() {
		return nil
	}
	return t.UTC().UnixNano()
}

func nullableDurNS(d *time.Duration) any {
	if d == nil {
		return nil
	}
	return int64(*d)
}

func scanNullableTime(ns sql.NullInt64) *time.Time {
	if !ns.Valid {
		return nil
	}
	t := time.Unix(0, ns.Int64).UTC()
	return &t
}

func scanNullableDur(ns sql.NullInt64) *time.Duration {
	if !ns.Valid {
		return nil
	}
	d := time.Duration(ns.Int64)
	return &d
}

func envelopeToFabricaInventory(env contract.PoolEnvelope, cost fabrica.CostModel, ownerBudgets map[string]int64, totalBudget int64) fabrica.Inventory {
	accels := make([]fabrica.Accelerator, 0, len(env.Effective.Accelerators))
	for _, a := range env.Effective.Accelerators {
		accels = append(accels, fabrica.Accelerator{
			Model:   a.Model,
			Count:   a.Count,
			VRAMMiB: a.MinVRAMMiB,
		})
	}
	m := fabrica.Machine{
		ID:           env.PoolID,
		CPUMilli:     env.Effective.CPUMilli,
		MemoryMiB:    env.Effective.MemoryMiB,
		Accelerators: accels,
		Cost:         cost,
		Controls: &fabrica.Controls{
			CPU:    true,
			Memory: true,
		},
	}
	var budgets map[string]int64
	if len(ownerBudgets) > 0 {
		budgets = maps.Clone(ownerBudgets)
	}
	return fabrica.Inventory{
		Machines:       []fabrica.Machine{m},
		DefaultPacking: fabrica.PackingBestFit,
		OwnerBudgets:   budgets,
		TotalBudget:    totalBudget,
	}
}

func contractAccelReqsToFabrica(reqs []contract.AcceleratorReq) []fabrica.AcceleratorRequirement {
	if len(reqs) == 0 {
		return nil
	}
	out := make([]fabrica.AcceleratorRequirement, 0, len(reqs))
	for _, r := range reqs {
		out = append(out, fabrica.AcceleratorRequirement{
			Model:      r.Model,
			Count:      r.Count,
			MinVRAMMiB: r.MinVRAMMiB,
		})
	}
	return out
}

func fabricaReservationVector(res fabrica.Reservation) contract.ResourceVector {
	vec := contract.ResourceVector{
		CPUMilli:  res.CPUMilli,
		MemoryMiB: res.MemoryMiB,
	}
	if len(res.Accelerators) > 0 {
		vec.Accelerators = make([]contract.AcceleratorReq, 0, len(res.Accelerators))
		for _, g := range res.Accelerators {
			vec.Accelerators = append(vec.Accelerators, contract.AcceleratorReq{
				Model:      g.Model,
				Count:      g.Count,
				MinVRAMMiB: g.VRAMMiB,
			})
		}
	}
	return vec
}

func loadPoolMeta(ctx context.Context, q sqlQueryer) (poolMetaRow, bool, error) {
	var (
		row             poolMetaRow
		envJSON         string
		deviceMapJSON   string
		cordoned        int
		cordonReason    string
		storageHW       int
		reconcileReq    int
		lastReconcileNS int64
		lastCommitNS    int64
		ownerEpoch      int64
		poolRev         int64
		nextEventSeq    int64
		minRetainedSeq  int64
		nextQueueSeq    int64
		nextNonceSeq    int64
	)
	err := q.QueryRowContext(ctx, `
		SELECT schema_version, pool_id, pool_incarnation, policy_revision,
		       owner_epoch, pool_rev, boot_id, canonical_path, envelope_json,
		       cordoned, cordon_reason, storage_high_water, reconcile_required,
		       last_reconcile_utc_ns, fabrica_state_json, fabrica_snapshot_bytes,
		       last_commit_latency_ns, next_event_seq, min_retained_event_seq,
		       next_queue_seq, next_nonce_seq, device_map_json
		FROM pool_meta WHERE id = 1`,
	).Scan(
		&row.SchemaVersion, &row.PoolID, &row.PoolIncarnation, &row.PolicyRevision,
		&ownerEpoch, &poolRev, &row.BootID, &row.CanonicalPath, &envJSON,
		&cordoned, &cordonReason, &storageHW, &reconcileReq,
		&lastReconcileNS, &row.FabricaStateJSON, &row.FabricaSnapshotBytes,
		&lastCommitNS, &nextEventSeq, &minRetainedSeq, &nextQueueSeq, &nextNonceSeq,
		&deviceMapJSON,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return poolMetaRow{}, false, nil
	}
	if err != nil {
		return poolMetaRow{}, false, fmt.Errorf("%w: load pool_meta: %v", ErrStorageFailure, err)
	}
	if err := json.Unmarshal([]byte(envJSON), &row.Envelope); err != nil {
		return poolMetaRow{}, false, fmt.Errorf("%w: decode pool envelope: %v", ErrStorageFailure, err)
	}
	if deviceMapJSON != "" {
		var dm map[string][]int64
		if err := json.Unmarshal([]byte(deviceMapJSON), &dm); err != nil {
			return poolMetaRow{}, false, fmt.Errorf("%w: decode device map: %v", ErrStorageFailure, err)
		}
		row.DeviceMap = cloneDeviceMap(dm)
	}
	row.OwnerEpoch = uint64(ownerEpoch)
	row.PoolRev = uint64(poolRev)
	row.Cordoned = cordoned != 0
	row.CordonReason = contract.ReasonCode(cordonReason)
	row.StorageHighWater = storageHW != 0
	row.ReconcileRequired = reconcileReq != 0
	if lastReconcileNS > 0 {
		row.LastReconcileAtUTC = time.Unix(0, lastReconcileNS).UTC()
	}
	row.LastCommitLatency = time.Duration(lastCommitNS)
	row.NextEventSeq = uint64(nextEventSeq)
	row.MinRetainedEventSeq = uint64(minRetainedSeq)
	row.NextQueueSeq = uint64(nextQueueSeq)
	row.NextNonceSeq = uint64(nextNonceSeq)
	return row, true, nil
}

func savePoolMeta(ctx context.Context, q sqlQueryer, m poolMetaRow) error {
	envBytes, err := json.Marshal(m.Envelope)
	if err != nil {
		return fmt.Errorf("%w: marshal envelope: %v", ErrStorageFailure, err)
	}
	var deviceMapJSON string
	if len(m.DeviceMap) > 0 {
		b, err := json.Marshal(m.DeviceMap)
		if err != nil {
			return fmt.Errorf("%w: marshal device map: %v", ErrStorageFailure, err)
		}
		deviceMapJSON = string(b)
	}
	var lastReconcileNS int64
	if !m.LastReconcileAtUTC.IsZero() {
		lastReconcileNS = m.LastReconcileAtUTC.UTC().UnixNano()
	}
	_, err = q.ExecContext(ctx, `
		INSERT INTO pool_meta (
			id, schema_version, pool_id, pool_incarnation, policy_revision,
			owner_epoch, pool_rev, boot_id, canonical_path, envelope_json,
			cordoned, cordon_reason, storage_high_water, reconcile_required,
			last_reconcile_utc_ns, fabrica_state_json, fabrica_snapshot_bytes,
			last_commit_latency_ns, next_event_seq, min_retained_event_seq,
			next_queue_seq, next_nonce_seq, device_map_json
		) VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			schema_version = excluded.schema_version,
			pool_id = excluded.pool_id,
			pool_incarnation = excluded.pool_incarnation,
			policy_revision = excluded.policy_revision,
			owner_epoch = excluded.owner_epoch,
			pool_rev = excluded.pool_rev,
			boot_id = excluded.boot_id,
			canonical_path = excluded.canonical_path,
			envelope_json = excluded.envelope_json,
			cordoned = excluded.cordoned,
			cordon_reason = excluded.cordon_reason,
			storage_high_water = excluded.storage_high_water,
			reconcile_required = excluded.reconcile_required,
			last_reconcile_utc_ns = excluded.last_reconcile_utc_ns,
			fabrica_state_json = excluded.fabrica_state_json,
			fabrica_snapshot_bytes = excluded.fabrica_snapshot_bytes,
			last_commit_latency_ns = excluded.last_commit_latency_ns,
			next_event_seq = excluded.next_event_seq,
			min_retained_event_seq = excluded.min_retained_event_seq,
			next_queue_seq = excluded.next_queue_seq,
			next_nonce_seq = excluded.next_nonce_seq,
			device_map_json = excluded.device_map_json
	`,
		m.SchemaVersion, m.PoolID, m.PoolIncarnation, m.PolicyRevision,
		int64(m.OwnerEpoch), int64(m.PoolRev), m.BootID, m.CanonicalPath, string(envBytes),
		boolToInt(m.Cordoned), string(m.CordonReason), boolToInt(m.StorageHighWater),
		boolToInt(m.ReconcileRequired), lastReconcileNS, m.FabricaStateJSON,
		m.FabricaSnapshotBytes, int64(m.LastCommitLatency), int64(m.NextEventSeq),
		int64(m.MinRetainedEventSeq), int64(m.NextQueueSeq), int64(m.NextNonceSeq),
		deviceMapJSON,
	)
	if err != nil {
		return fmt.Errorf("%w: persist pool_meta: %v", ErrStorageFailure, err)
	}
	return nil
}

const execSelectCols = `
	canon_key, ticket_id, pool_incarnation, execution_key_json, request_digest,
	request_json, runner_id, root_swarm_id, swarm_id, single_flight_key,
	sponsor_canon_key, state, wait_reason, enqueued_seq, owner_epoch,
	reservation_id, fence_token, scope_name, grant_json, start_nonce,
	start_consumed, gate_sealed, queued_at_utc_ns, queued_at_boot_ns,
	held_at_utc_ns, starting_at_utc_ns, started_at_utc_ns, draining_at_utc_ns,
	closed_at_utc_ns, closed_at_boot_ns, terminal_receipt_json, dedupe_expires_utc_ns,
	accel_assignments_json
`

func scanExecRow(scan func(dest ...any) error) (*execRow, error) {
	var (
		r               execRow
		keyJSON         string
		reqJSON         string
		stateStr        string
		waitReason      string
		enqueuedSeq     int64
		ownerEpoch      int64
		fenceToken      int64
		grantJSON       string
		startConsumed   int
		gateSealed      int
		queuedUTCNS     int64
		queuedBootNS    int64
		heldNS          sql.NullInt64
		startingNS      sql.NullInt64
		startedNS       sql.NullInt64
		drainingNS      sql.NullInt64
		closedNS        sql.NullInt64
		closedBootNS    sql.NullInt64
		receiptJSON     string
		dedupeExpiresNS int64
		accelAssignJSON string
	)
	err := scan(
		&r.CanonKey, &r.TicketID, &r.PoolIncarnation, &keyJSON, &r.RequestDigest,
		&reqJSON, &r.RunnerID, &r.RootSwarmID, &r.SwarmID, &r.SingleFlightKey,
		&r.SponsorCanonKey, &stateStr, &waitReason, &enqueuedSeq, &ownerEpoch,
		&r.ReservationID, &fenceToken, &r.ScopeName, &grantJSON, &r.StartNonce,
		&startConsumed, &gateSealed, &queuedUTCNS, &queuedBootNS,
		&heldNS, &startingNS, &startedNS, &drainingNS,
		&closedNS, &closedBootNS, &receiptJSON, &dedupeExpiresNS,
		&accelAssignJSON,
	)
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal([]byte(keyJSON), &r.Key); err != nil {
		return nil, fmt.Errorf("%w: decode execution key: %v", ErrStorageFailure, err)
	}
	if err := json.Unmarshal([]byte(reqJSON), &r.Request); err != nil {
		return nil, fmt.Errorf("%w: decode execution request: %v", ErrStorageFailure, err)
	}
	r.State = contract.ExecutionState(stateStr)
	r.WaitReason = contract.ReasonCode(waitReason)
	r.EnqueuedSeq = uint64(enqueuedSeq)
	r.OwnerEpoch = uint64(ownerEpoch)
	r.FenceToken = uint64(fenceToken)
	r.StartConsumed = startConsumed != 0
	r.GateSealed = gateSealed != 0
	r.QueuedAtUTC = time.Unix(0, queuedUTCNS).UTC()
	r.QueuedAtBoot = time.Duration(queuedBootNS)
	r.HeldAtUTC = scanNullableTime(heldNS)
	r.StartingAtUTC = scanNullableTime(startingNS)
	r.StartedAtUTC = scanNullableTime(startedNS)
	r.DrainingAtUTC = scanNullableTime(drainingNS)
	r.ClosedAtUTC = scanNullableTime(closedNS)
	r.ClosedAtBoot = scanNullableDur(closedBootNS)
	if grantJSON != "" {
		var g contract.ComputeGrant
		if err := json.Unmarshal([]byte(grantJSON), &g); err != nil {
			return nil, fmt.Errorf("%w: decode grant: %v", ErrStorageFailure, err)
		}
		r.Grant = &g
	}
	if receiptJSON != "" {
		var tr contract.TerminalReceipt
		if err := json.Unmarshal([]byte(receiptJSON), &tr); err != nil {
			return nil, fmt.Errorf("%w: decode terminal receipt: %v", ErrStorageFailure, err)
		}
		r.TerminalReceipt = &tr
	}
	if dedupeExpiresNS > 0 {
		r.DedupeExpiresUTC = time.Unix(0, dedupeExpiresNS).UTC()
	}
	if accelAssignJSON != "" {
		var assigns []AcceleratorAssignment
		if err := json.Unmarshal([]byte(accelAssignJSON), &assigns); err != nil {
			return nil, fmt.Errorf("%w: decode accelerator assignments: %v", ErrStorageFailure, err)
		}
		r.AccelAssignments = cloneAcceleratorAssignments(assigns)
	}
	return &r, nil
}

func loadExecByCanonKey(ctx context.Context, q sqlQueryer, canonKey string) (*execRow, bool, error) {
	row := q.QueryRowContext(ctx, `SELECT `+execSelectCols+` FROM executions WHERE canon_key = ?`, canonKey)
	r, err := scanExecRow(row.Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("%w: load execution %s: %v", ErrStorageFailure, canonKey, err)
	}
	return r, true, nil
}

func loadExecsByQuery(ctx context.Context, q sqlQueryer, where string, args ...any) ([]*execRow, error) {
	rows, err := q.QueryContext(ctx, `SELECT `+execSelectCols+` FROM executions `+where, args...)
	if err != nil {
		return nil, fmt.Errorf("%w: query executions: %v", ErrStorageFailure, err)
	}
	defer rows.Close()
	var out []*execRow
	for rows.Next() {
		r, err := scanExecRow(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%w: iterate executions: %v", ErrStorageFailure, err)
	}
	return out, nil
}

func upsertExecRow(ctx context.Context, q sqlQueryer, r *execRow) error {
	keyBytes, err := json.Marshal(r.Key)
	if err != nil {
		return fmt.Errorf("%w: marshal execution key: %v", ErrStorageFailure, err)
	}
	reqBytes, err := json.Marshal(r.Request)
	if err != nil {
		return fmt.Errorf("%w: marshal execution request: %v", ErrStorageFailure, err)
	}
	var grantJSON string
	if r.Grant != nil {
		b, err := json.Marshal(r.Grant)
		if err != nil {
			return fmt.Errorf("%w: marshal grant: %v", ErrStorageFailure, err)
		}
		grantJSON = string(b)
	}
	var receiptJSON string
	if r.TerminalReceipt != nil {
		b, err := json.Marshal(r.TerminalReceipt)
		if err != nil {
			return fmt.Errorf("%w: marshal terminal receipt: %v", ErrStorageFailure, err)
		}
		receiptJSON = string(b)
	}
	var dedupeNS int64
	if !r.DedupeExpiresUTC.IsZero() {
		dedupeNS = r.DedupeExpiresUTC.UTC().UnixNano()
	}
	var accelAssignJSON string
	if len(r.AccelAssignments) > 0 {
		b, err := json.Marshal(r.AccelAssignments)
		if err != nil {
			return fmt.Errorf("%w: marshal accelerator assignments: %v", ErrStorageFailure, err)
		}
		accelAssignJSON = string(b)
	}
	_, err = q.ExecContext(ctx, `
		INSERT INTO executions (
			canon_key, ticket_id, pool_incarnation, execution_key_json, request_digest,
			request_json, runner_id, root_swarm_id, swarm_id, single_flight_key,
			sponsor_canon_key, state, wait_reason, enqueued_seq, owner_epoch,
			reservation_id, fence_token, scope_name, grant_json, start_nonce,
			start_consumed, gate_sealed, queued_at_utc_ns, queued_at_boot_ns,
			held_at_utc_ns, starting_at_utc_ns, started_at_utc_ns, draining_at_utc_ns,
			closed_at_utc_ns, closed_at_boot_ns, terminal_receipt_json, dedupe_expires_utc_ns,
			accel_assignments_json
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(canon_key) DO UPDATE SET
			pool_incarnation = excluded.pool_incarnation,
			sponsor_canon_key = excluded.sponsor_canon_key,
			state = excluded.state,
			wait_reason = excluded.wait_reason,
			owner_epoch = excluded.owner_epoch,
			reservation_id = excluded.reservation_id,
			fence_token = excluded.fence_token,
			scope_name = excluded.scope_name,
			grant_json = excluded.grant_json,
			start_nonce = excluded.start_nonce,
			start_consumed = excluded.start_consumed,
			gate_sealed = excluded.gate_sealed,
			held_at_utc_ns = excluded.held_at_utc_ns,
			starting_at_utc_ns = excluded.starting_at_utc_ns,
			started_at_utc_ns = excluded.started_at_utc_ns,
			draining_at_utc_ns = excluded.draining_at_utc_ns,
			closed_at_utc_ns = excluded.closed_at_utc_ns,
			closed_at_boot_ns = excluded.closed_at_boot_ns,
			terminal_receipt_json = excluded.terminal_receipt_json,
			dedupe_expires_utc_ns = excluded.dedupe_expires_utc_ns,
			accel_assignments_json = excluded.accel_assignments_json
	`,
		r.CanonKey, r.TicketID, r.PoolIncarnation, string(keyBytes), r.RequestDigest,
		string(reqBytes), r.RunnerID, r.RootSwarmID, r.SwarmID, r.SingleFlightKey,
		r.SponsorCanonKey, string(r.State), string(r.WaitReason), int64(r.EnqueuedSeq),
		int64(r.OwnerEpoch), r.ReservationID, int64(r.FenceToken), r.ScopeName,
		grantJSON, r.StartNonce, boolToInt(r.StartConsumed), boolToInt(r.GateSealed),
		r.QueuedAtUTC.UTC().UnixNano(), int64(r.QueuedAtBoot),
		nullableTimeNS(r.HeldAtUTC), nullableTimeNS(r.StartingAtUTC),
		nullableTimeNS(r.StartedAtUTC), nullableTimeNS(r.DrainingAtUTC),
		nullableTimeNS(r.ClosedAtUTC), nullableDurNS(r.ClosedAtBoot),
		receiptJSON, dedupeNS, accelAssignJSON,
	)
	if err != nil {
		return fmt.Errorf("%w: upsert execution %s: %v", ErrStorageFailure, r.CanonKey, err)
	}
	return nil
}

func appendEventTx(ctx context.Context, tx sqlQueryer, meta *poolMetaRow, maxOutbox int, kind, execKey string, state contract.ExecutionState, reason contract.ReasonCode, occurredAt time.Time, receipt *contract.TerminalReceipt) (contract.PoolEvent, error) {
	meta.NextEventSeq++
	ev := contract.PoolEvent{
		Seq:           meta.NextEventSeq,
		PoolID:        meta.PoolID,
		OwnerEpoch:    meta.OwnerEpoch,
		Kind:          kind,
		ExecutionKey:  execKey,
		State:         state,
		Reason:        reason,
		OccurredAtUTC: occurredAt.UTC(),
		Receipt:       receipt,
	}
	b, err := json.Marshal(ev)
	if err != nil {
		return contract.PoolEvent{}, fmt.Errorf("%w: marshal pool event: %v", ErrStorageFailure, err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO pool_events (seq, event_json, occurred_at_ns) VALUES (?, ?, ?)`,
		int64(ev.Seq), string(b), ev.OccurredAtUTC.UnixNano()); err != nil {
		return contract.PoolEvent{}, fmt.Errorf("%w: insert pool event: %v", ErrStorageFailure, err)
	}
	if maxOutbox > 0 && meta.NextEventSeq > uint64(maxOutbox) {
		cutoff := meta.NextEventSeq - uint64(maxOutbox)
		if _, err := tx.ExecContext(ctx, `DELETE FROM pool_events WHERE seq <= ?`, int64(cutoff)); err != nil {
			return contract.PoolEvent{}, fmt.Errorf("%w: prune pool events: %v", ErrStorageFailure, err)
		}
		if cutoff+1 > meta.MinRetainedEventSeq {
			meta.MinRetainedEventSeq = cutoff + 1
		}
	}
	if meta.MinRetainedEventSeq == 0 {
		meta.MinRetainedEventSeq = 1
	}
	return ev, nil
}

func loadAllDemands(ctx context.Context, q sqlQueryer) (map[string]contract.DemandSpec, error) {
	rows, err := q.QueryContext(ctx, `SELECT swarm_id, demand_json FROM demands`)
	if err != nil {
		return nil, fmt.Errorf("%w: load demands: %v", ErrStorageFailure, err)
	}
	defer rows.Close()
	out := make(map[string]contract.DemandSpec)
	for rows.Next() {
		var sid, raw string
		if err := rows.Scan(&sid, &raw); err != nil {
			return nil, fmt.Errorf("%w: scan demand: %v", ErrStorageFailure, err)
		}
		var d contract.DemandSpec
		if err := json.Unmarshal([]byte(raw), &d); err != nil {
			return nil, fmt.Errorf("%w: decode demand: %v", ErrStorageFailure, err)
		}
		out[sid] = d
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%w: iterate demands: %v", ErrStorageFailure, err)
	}
	return out, nil
}
