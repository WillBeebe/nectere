package commons

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	sqlite "modernc.org/sqlite"
)

var _ contract.PoolOwner = (*Service)(nil)

// Service is the single local owner for one Fabrica Commons resource pool.
// It holds the exclusive database/inode lock, serializes admission and state
// transitions inside SQLite WAL transactions alongside staged Fabrica state
// snapshots, and enforces Revision 5 §§3–6 invariants.
type Service struct {
	mu                 sync.Mutex
	db                 *sql.DB
	lock               *ownerLock
	clock              contract.Clock
	enforcementMode    contract.EnforcementMode
	hostOS             string
	allowPGIDFallback  bool
	profiles           map[string]contract.ResourceProfile
	contention         contract.ContentionPolicy
	arbitrator         contract.WorkforceArbitrator
	autoAdmit          bool
	startWindow        time.Duration
	scopeNamer         ScopeNamer
	costModel          fabrica.CostModel
	ownerBudgets       map[string]int64
	totalBudget        int64
	limits             StorageLimits
	faults             *FaultHooks
	meta               poolMetaRow
	sched              *fabrica.Scheduler
	pressure           contract.ResourcePressure
	storageFault       bool
	storageFaultReason contract.ReasonCode
	closed             bool
	watchCh            chan struct{}
}

// Open opens or initializes the single-owner pool service at cfg.DBPath.
// Acquires sole-owner locks, checkpoints WAL, validates immutable pool identity
// and persisted Fabrica state, advances OwnerEpoch, and runs startup
// reconciliation when cfg.Supervisor is supplied.
func Open(ctx context.Context, cfg Config) (*Service, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	dbPath := strings.TrimSpace(cfg.DBPath)
	if dbPath == "" || !utf8.ValidString(dbPath) || strings.IndexByte(dbPath, 0) >= 0 ||
		dbPath == ":memory:" || strings.HasPrefix(dbPath, "file::memory:") {
		return nil, fmt.Errorf("%w: db_path must be a durable filesystem path", ErrInvalidConfig)
	}
	poolID := strings.TrimSpace(cfg.PoolID)
	if poolID == "" || poolID != cfg.PoolID || strings.IndexByte(poolID, 0) >= 0 {
		return nil, fmt.Errorf("%w: invalid pool_id %q", ErrInvalidConfig, cfg.PoolID)
	}
	if cfg.PoolIncarnation != "" {
		if err := validateIncarnationID(cfg.PoolIncarnation); err != nil {
			return nil, err
		}
	}

	hostOS := cfg.HostOS
	if strings.TrimSpace(hostOS) == "" {
		hostOS = runtime.GOOS
	}
	mode := cfg.EnforcementMode
	if mode == "" {
		mode = contract.EnforcementCgroupV2SystemdBwrap
	}
	if err := contract.CheckEnforcementAllowed(mode, hostOS, cfg.AllowPGIDFallback); err != nil {
		return nil, err
	}

	contention := contract.DefaultContentionPolicy()
	if cfg.ContentionPolicy != nil {
		contention = *cfg.ContentionPolicy
	}
	if err := contention.Validate(); err != nil {
		return nil, err
	}

	// Validate envelope bounds and optional physical accelerator mapping up front
	// (using placeholder incarnation if reopening).
	probeInc := cfg.PoolIncarnation
	if probeInc == "" {
		probeInc = "inc-probe"
	}
	probeEnv, err := contract.DerivePoolEnvelope(poolID, probeInc, cfg.OperatorCaps, cfg.ParentLimits)
	if err != nil {
		return nil, err
	}
	cfgDeviceMap, err := normalizeAndValidateDeviceMap(probeEnv, cfg.AcceleratorDeviceMap)
	if err != nil {
		return nil, err
	}

	profiles := make(map[string]contract.ResourceProfile, len(cfg.Profiles))
	for id, prof := range cfg.Profiles {
		if id != prof.ProfileID {
			return nil, fmt.Errorf("%w: profile map key %q != profile_id %q", ErrInvalidConfig, id, prof.ProfileID)
		}
		if err := prof.Validate(); err != nil {
			return nil, err
		}
		profiles[id] = prof
	}

	clk := cfg.Clock
	if clk == nil {
		clk = NewSystemClock()
	}
	policyRev := strings.TrimSpace(cfg.PolicyRevision)
	if policyRev == "" {
		policyRev = DefaultPolicyRevision
	}
	autoAdmit := true
	if cfg.AutoAdmit != nil {
		autoAdmit = *cfg.AutoAdmit
	}
	startWindow := cfg.StartWindow
	if startWindow <= 0 {
		startWindow = DefaultStartWindow
	}
	namer := cfg.ScopeNamer
	if namer == nil {
		namer = ScopeNameForAttempt
	}
	limits := cfg.StorageLimits.withDefaults()

	lock, err := acquireSoleOwnerLock(dbPath)
	if err != nil {
		return nil, err
	}

	dsn := (&url.URL{
		Scheme:   "file",
		Path:     lock.realPath,
		RawQuery: "_txlock=immediate&_pragma=locking_mode(EXCLUSIVE)&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=foreign_keys(ON)&_pragma=busy_timeout(0)",
	}).String()
	conn, err := sqlite.NewConnector(dsn)
	if err != nil {
		lock.release()
		return nil, fmt.Errorf("%w: create sqlite connector: %v", ErrStorageFailure, err)
	}
	db := sql.OpenDB(conn)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)
	db.SetConnMaxIdleTime(0)

	cleanup := func() {
		_ = db.Close()
		lock.release()
	}

	if err := db.PingContext(ctx); err != nil {
		cleanup()
		if isSQLiteBusyError(err) {
			return nil, fmt.Errorf("%w: %w: %s", contract.ErrOwnerUnavailable, ErrOwnerLocked, lock.realPath)
		}
		return nil, fmt.Errorf("%w: ping sqlite: %v", ErrStorageFailure, err)
	}
	for _, pragma := range []string{
		"PRAGMA busy_timeout = 0",
		"PRAGMA locking_mode = EXCLUSIVE",
		"PRAGMA journal_mode = WAL",
		"PRAGMA synchronous = FULL",
		"PRAGMA foreign_keys = ON",
	} {
		if _, err := db.ExecContext(ctx, pragma); err != nil {
			cleanup()
			if isSQLiteBusyError(err) {
				return nil, fmt.Errorf("%w: %w: %s", contract.ErrOwnerUnavailable, ErrOwnerLocked, lock.realPath)
			}
			return nil, fmt.Errorf("%w: configure sqlite (%s): %v", ErrStorageFailure, pragma, err)
		}
	}

	svc := &Service{
		db:                db,
		lock:              lock,
		clock:             clk,
		enforcementMode:   mode,
		hostOS:            hostOS,
		allowPGIDFallback: cfg.AllowPGIDFallback,
		profiles:          profiles,
		contention:        contention,
		arbitrator:        cfg.Arbitrator,
		autoAdmit:         autoAdmit,
		startWindow:       startWindow,
		scopeNamer:        namer,
		costModel:         cfg.CostModel,
		ownerBudgets:      maps.Clone(cfg.OwnerBudgets),
		totalBudget:       cfg.TotalBudget,
		limits:            limits,
		faults:            cfg.FaultHooks,
		watchCh:           make(chan struct{}),
	}

	if err := svc.initOrReload(ctx, poolID, cfg.PoolIncarnation, cfg.AllowExistingIncarnation, policyRev, cfg.OperatorCaps, cfg.ParentLimits, cfgDeviceMap); err != nil {
		cleanup()
		return nil, err
	}

	// Checkpoint WAL into main database on every open to ensure exclusive
	// ownership and durability of pool_meta and epoch bump.
	var busy, logFrames, checkpointed int
	if err := db.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &logFrames, &checkpointed); err != nil {
		cleanup()
		if isSQLiteBusyError(err) {
			return nil, fmt.Errorf("%w: %w: %s", contract.ErrOwnerUnavailable, ErrOwnerLocked, lock.realPath)
		}
		return nil, fmt.Errorf("%w: checkpoint WAL: %v", ErrStorageFailure, err)
	}
	if busy != 0 || logFrames != checkpointed {
		cleanup()
		return nil, fmt.Errorf("%w: %w: incomplete WAL checkpoint (busy=%d log=%d checkpointed=%d)", contract.ErrOwnerUnavailable, ErrOwnerLocked, busy, logFrames, checkpointed)
	}
	if _, err := db.ExecContext(ctx, "PRAGMA busy_timeout = 5000"); err != nil {
		cleanup()
		return nil, fmt.Errorf("%w: set busy_timeout: %v", ErrStorageFailure, err)
	}
	if err := lock.verify(); err != nil {
		cleanup()
		return nil, err
	}

	if cfg.Supervisor != nil {
		if _, err := svc.Reconcile(ctx, cfg.Supervisor); err != nil {
			// If reconciliation hit a hard storage failure, abort Open.
			// Cordoning due to unknown scopes or escaped holds keeps service open
			// so inspection and stop remain available.
			if errors.Is(err, ErrStorageFailure) {
				cleanup()
				return nil, err
			}
		}
	}

	return svc, nil
}

func (s *Service) initOrReload(
	ctx context.Context,
	poolID string,
	incarnation string,
	allowExistingInc bool,
	policyRev string,
	operatorCaps contract.ResourceVector,
	parentLimits contract.ResourceVector,
	cfgDeviceMap map[string][]int64,
) error {
	nowUTC := s.clock.NowUTC()
	if nowUTC.IsZero() {
		return fmt.Errorf("%w: clock returned zero UTC time", contract.ErrClockJumpDetected)
	}
	bootID := strings.TrimSpace(s.clock.BootID())
	if bootID == "" {
		return fmt.Errorf("%w: clock returned empty boot_id", ErrInvalidConfig)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		if isSQLiteBusyError(err) {
			return fmt.Errorf("%w: %w: %s", contract.ErrOwnerUnavailable, ErrOwnerLocked, s.lock.realPath)
		}
		return fmt.Errorf("%w: begin init tx: %v", ErrStorageFailure, err)
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, poolSchemaSQL); err != nil {
		return fmt.Errorf("%w: init schema: %v", ErrStorageFailure, err)
	}
	if err := ensureSchemaColumns(ctx, tx); err != nil {
		return err
	}
	if err := ensureUnifiedComputeSchema(ctx, tx); err != nil {
		return err
	}

	meta, exists, err := loadPoolMeta(ctx, tx)
	if err != nil {
		return err
	}

	if !exists {
		if incarnation == "" {
			return fmt.Errorf("%w: pool_incarnation is required when initializing a new pool", ErrInvalidConfig)
		}
		env, err := contract.DerivePoolEnvelope(poolID, incarnation, operatorCaps, parentLimits)
		if err != nil {
			return err
		}
		devMap, err := normalizeAndValidateDeviceMap(env, cfgDeviceMap)
		if err != nil {
			return err
		}
		inv := envelopeToFabricaInventory(env, s.costModel, s.ownerBudgets, s.totalBudget)
		sched, err := fabrica.NewScheduler(inv, fabrica.WithClock(s.clock))
		if err != nil {
			return fmt.Errorf("%w: init fabrica scheduler: %v", ErrInvalidConfig, err)
		}
		stBytes, err := json.Marshal(sched.ExportState())
		if err != nil {
			return fmt.Errorf("%w: marshal initial fabrica state: %v", ErrStorageFailure, err)
		}
		meta = poolMetaRow{
			SchemaVersion:        contract.SchemaVersion,
			PoolID:               poolID,
			PoolIncarnation:      incarnation,
			PolicyRevision:       policyRev,
			OwnerEpoch:           1,
			PoolRev:              1,
			BootID:               bootID,
			CanonicalPath:        s.lock.realPath,
			Envelope:             env,
			LastReconcileAtUTC:   nowUTC,
			FabricaStateJSON:     string(stBytes),
			FabricaSnapshotBytes: len(stBytes),
			MinRetainedEventSeq:  1,
			DeviceMap:            devMap,
		}
		if _, err := appendEventTx(ctx, tx, &meta, s.limits.MaxOutboxEvents, "owner_started", "", "", contract.ReasonOK, nowUTC, nil); err != nil {
			return err
		}
		if err := savePoolMeta(ctx, tx, meta); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("%w: commit pool init: %v", ErrStorageFailure, err)
		}
		s.meta = meta
		s.sched = sched
		return nil
	}

	// Reopening existing durable pool.
	if meta.SchemaVersion != contract.SchemaVersion {
		return fmt.Errorf("%w: persisted schema %q", contract.ErrIncompatibleSchema, meta.SchemaVersion)
	}
	if meta.PoolID != poolID {
		return fmt.Errorf("%w: persisted %q != configured %q", ErrPoolMismatch, meta.PoolID, poolID)
	}
	if meta.CanonicalPath != s.lock.realPath {
		return fmt.Errorf("%w: persisted %q != opened %q", ErrPathMismatch, meta.CanonicalPath, s.lock.realPath)
	}
	if incarnation != "" && incarnation != meta.PoolIncarnation && !allowExistingInc {
		return fmt.Errorf("%w: persisted %q != configured %q", ErrIncarnationMismatch, meta.PoolIncarnation, incarnation)
	}

	env, err := contract.DerivePoolEnvelope(meta.PoolID, meta.PoolIncarnation, operatorCaps, parentLimits)
	if err != nil {
		return err
	}

	// Validate and preserve physical accelerator device mapping across reload.
	var effectiveDeviceMap map[string][]int64
	adoptingNewDeviceMap := false
	switch {
	case len(meta.DeviceMap) > 0 && len(cfgDeviceMap) > 0:
		normCfg, err := normalizeAndValidateDeviceMap(env, cfgDeviceMap)
		if err != nil {
			return err
		}
		if !deviceMapsEqual(meta.DeviceMap, normCfg) {
			return fmt.Errorf("%w: %w: configured accelerator_device_map conflicts with persisted mapping", ErrInvalidConfig, ErrDeviceMappingMismatch)
		}
		effectiveDeviceMap = normCfg
	case len(meta.DeviceMap) > 0:
		validatedPersisted, err := normalizeAndValidateDeviceMap(env, meta.DeviceMap)
		if err != nil {
			return fmt.Errorf("%w: %w: persisted accelerator_device_map incompatible with updated pool envelope: %v", ErrInvalidConfig, ErrDeviceMappingMismatch, err)
		}
		effectiveDeviceMap = validatedPersisted
	case len(cfgDeviceMap) > 0:
		normCfg, err := normalizeAndValidateDeviceMap(env, cfgDeviceMap)
		if err != nil {
			return err
		}
		effectiveDeviceMap = normCfg
		adoptingNewDeviceMap = true
	}

	var persistedState fabrica.State
	if err := json.Unmarshal([]byte(meta.FabricaStateJSON), &persistedState); err != nil {
		return fmt.Errorf("%w: decode persisted fabrica state: %v", ErrStorageFailure, err)
	}
	sched, err := fabrica.RestoreScheduler(persistedState, fabrica.WithClock(s.clock))
	if err != nil {
		return fmt.Errorf("%w: restore fabrica state: %w", ErrStorageFailure, err)
	}

	// If operator or parent caps changed on restart, apply through Fabrica
	// UpsertMachine (fails closed if shrinking below active holds) and verify
	// all unsettled holds still fit the effective envelope.
	if !resourceVectorsEqual(meta.Envelope.Effective, env.Effective) {
		inv := envelopeToFabricaInventory(env, s.costModel, s.ownerBudgets, s.totalBudget)
		if err := sched.UpsertMachine(inv.Machines[0]); err != nil {
			return fmt.Errorf("%w: cannot resize pool below active capacity: %v", contract.ErrInvalidEnvelope, err)
		}
	}

	unsettled, err := loadExecsByQuery(ctx, tx, `WHERE state IN ('held','starting','running','draining','quarantined')`)
	if err != nil {
		return err
	}
	rebooted := meta.BootID != bootID
	nextEpoch := meta.OwnerEpoch + 1

	// Sweep expired Comlink FabricaComputeOwner holds on reopen so remote leases
	// that expired while stopped do not linger in executions or block admission.
	hasFabricaOwnerRows := false
	for _, row := range unsettled {
		if row.RunnerID == fabricaOwnerRunnerID {
			hasFabricaOwnerRows = true
			break
		}
	}
	if hasFabricaOwnerRows {
		sched.Expire()
	}
	liveUnsettled := make([]*execRow, 0, len(unsettled))
	for _, row := range unsettled {
		if row.RunnerID == fabricaOwnerRunnerID {
			res, ok := sched.Get(row.ReservationID)
			if !ok || res.Status != fabrica.StatusActive {
				closedAt := nowUTC
				closedBoot := s.clock.BootElapsed()
				row.State = contract.ExecClosed
				row.GateSealed = true
				row.ClosedAtUTC = &closedAt
				row.ClosedAtBoot = &closedBoot
				if err := upsertExecRow(ctx, tx, row); err != nil {
					return err
				}
				status := string(fabrica.StatusExpired)
				if ok && res.Status != "" {
					status = string(res.Status)
				}
				if _, err := tx.ExecContext(ctx,
					`UPDATE fabrica_remote_bindings SET status = ?, updated_at_ns = ? WHERE reservation_id = ?`,
					status, nowUTC.UnixNano(), row.ReservationID,
				); err != nil {
					return fmt.Errorf("%w: mark expired remote fabrica binding %s: %v", ErrStorageFailure, row.ReservationID, err)
				}
				continue
			}
		}
		liveUnsettled = append(liveUnsettled, row)
	}
	unsettled = liveUnsettled

	// Backfill legacy pre-patch unsettled GPU rows from persisted Fabrica state
	// and verify concrete accelerator assignments + grant consistency on reload.
	for _, row := range unsettled {
		if row.Grant == nil || len(row.Grant.GrantedVector.Accelerators) == 0 {
			if len(row.AccelAssignments) > 0 {
				meta.Cordoned = true
				meta.CordonReason = contract.ReasonPoolCordoned
			}
			continue
		}
		if len(row.AccelAssignments) == 0 {
			if res, ok := sched.Get(row.ReservationID); ok {
				assigns, assignErr := concreteAssignmentsFromReservation(res, meta.PoolID)
				if assignErr == nil {
					if valErr := validateConcreteAssignments(assigns, meta.PoolID, row.Grant.GrantedVector); valErr == nil {
						row.AccelAssignments = assigns
						if err := upsertExecRow(ctx, tx, row); err != nil {
							return err
						}
					}
				}
			}
		}
		if err := validateConcreteAssignments(row.AccelAssignments, meta.PoolID, row.Grant.GrantedVector); err != nil {
			meta.Cordoned = true
			meta.CordonReason = contract.ReasonPoolCordoned
			continue
		}
		if res, ok := sched.Get(row.ReservationID); ok {
			fromRes, assignErr := concreteAssignmentsFromReservation(res, meta.PoolID)
			if assignErr != nil || !concreteAssignmentsEqual(row.AccelAssignments, fromRes) {
				meta.Cordoned = true
				meta.CordonReason = contract.ReasonPoolCordoned
			}
		} else if row.PoolIncarnation == meta.PoolIncarnation {
			meta.Cordoned = true
			meta.CordonReason = contract.ReasonPoolCordoned
		}
		if len(effectiveDeviceMap) > 0 {
			wantVis, visErr := resolveVisibleDevices(row.AccelAssignments, effectiveDeviceMap, false)
			if visErr != nil || !slices.Equal(row.Grant.VisibleDevices, wantVis) {
				if adoptingNewDeviceMap {
					return fmt.Errorf("%w: %w: cannot attach accelerator_device_map while unsettled GPU hold %s has incompatible visibility %v (want %v)", ErrInvalidConfig, ErrDeviceMappingMismatch, row.CanonKey, row.Grant.VisibleDevices, wantVis)
				}
				meta.Cordoned = true
				meta.CordonReason = contract.ReasonPoolCordoned
			}
		}
	}
	if len(findDuplicateUnsettledAssignments(meta.PoolID, unsettled)) > 0 {
		meta.Cordoned = true
		meta.CordonReason = contract.ReasonPoolCordoned
	}

	// Preserve ComputeStore and Comlink FabricaComputeOwner holds across same-boot
	// restarts without letting local LaunchSupervisor reconciliation evict them
	// (ComputeStore reconciles via compute.Authority.Reconcile -> Finish/Ready;
	// remote Comlink holds remain governed by their Fabrica TTL and fence token).
	hasLocalUnsettled := false
	unsettledByRes := make(map[string]*execRow, len(unsettled))
	for _, row := range unsettled {
		if row.ReservationID != "" {
			unsettledByRes[row.ReservationID] = row
		}
		if row.RunnerID == computeStoreRunnerID || row.RunnerID == fabricaOwnerRunnerID {
			if !rebooted && row.Grant != nil && row.Grant.OwnerEpoch != nextEpoch {
				row.OwnerEpoch = nextEpoch
				row.Grant.OwnerEpoch = nextEpoch
				if err := upsertExecRow(ctx, tx, row); err != nil {
					return err
				}
			}
			continue
		}
		hasLocalUnsettled = true
	}

	// Verify unsettled holds fit within effective envelope on reopen.
	activeRes := sched.ListReservations(true)
	if len(unsettled) > 0 {
		fabricaActive, holds, buildErr := buildHeldEntriesFromSlice(activeRes, unsettled)
		if buildErr != nil {
			meta.Cordoned = true
			meta.CordonReason = contract.ReasonPoolCordoned
		} else {
			heldUnion, unionErr := contract.ComputeHeldUnion(fabricaActive, holds)
			if unionErr != nil {
				meta.Cordoned = true
				meta.CordonReason = contract.ReasonPoolCordoned
			} else if fits, _ := heldUnion.FitsIn(env.Effective); !fits {
				return fmt.Errorf("%w: unsettled holds exceed resized pool envelope", contract.ErrInvalidEnvelope)
			}
		}
	}

	hasOrphanFabricaRes := false
	for _, res := range activeRes {
		if _, known := unsettledByRes[res.ID]; !known {
			hasOrphanFabricaRes = true
			break
		}
	}

	meta.OwnerEpoch = nextEpoch
	meta.PoolRev++
	meta.PolicyRevision = policyRev
	meta.BootID = bootID
	meta.Envelope = env
	meta.DeviceMap = effectiveDeviceMap
	if hasLocalUnsettled || hasOrphanFabricaRes || rebooted {
		meta.ReconcileRequired = true
	}

	stBytes, err := json.Marshal(sched.ExportState())
	if err != nil {
		return fmt.Errorf("%w: marshal restored fabrica state: %v", ErrStorageFailure, err)
	}
	meta.FabricaStateJSON = string(stBytes)
	meta.FabricaSnapshotBytes = len(stBytes)

	if _, err := appendEventTx(ctx, tx, &meta, s.limits.MaxOutboxEvents, "owner_restarted", "", "", contract.ReasonOK, nowUTC, nil); err != nil {
		return err
	}
	if err := savePoolMeta(ctx, tx, meta); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("%w: commit owner restart: %v", ErrStorageFailure, err)
	}
	s.meta = meta
	s.sched = sched
	return nil
}

// Close shuts down the SQLite handle and releases sole-owner locks cleanly.
func (s *Service) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	s.notifyWatchersLocked()
	var err error
	if s.db != nil {
		err = s.db.Close()
		s.db = nil
	}
	if s.lock != nil {
		s.lock.release()
		s.lock = nil
	}
	return err
}

// OwnerEpoch returns the current monotonic owner epoch.
func (s *Service) OwnerEpoch() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.meta.OwnerEpoch
}

// PoolIncarnation returns the active pool incarnation identifier.
func (s *Service) PoolIncarnation() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.meta.PoolIncarnation
}

// PoolID returns the immutable pool identifier owned by this Service.
func (s *Service) PoolID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.meta.PoolID
}

// Envelope returns a defensive copy of the pool's effective resource envelope.
func (s *Service) Envelope() contract.PoolEnvelope {
	s.mu.Lock()
	defer s.mu.Unlock()
	env := s.meta.Envelope
	env.OperatorCaps = env.OperatorCaps.Clone()
	env.ParentLimits = env.ParentLimits.Clone()
	env.Effective = env.Effective.Clone()
	return env
}

// AcceleratorDeviceMap returns a defensive copy of the pool's persisted
// explicit physical accelerator device mapping, or nil if unmapped.
func (s *Service) AcceleratorDeviceMap() map[string][]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return cloneDeviceMap(s.meta.DeviceMap)
}

// ValidateAcceleratorDeviceMap validates candidate against this Service's live
// effective pool envelope without mutating persisted state.
func (s *Service) ValidateAcceleratorDeviceMap(candidate map[string][]int64) (map[string][]int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	return normalizeAndValidateDeviceMap(s.meta.Envelope, candidate)
}

// ResolveVisibleDevices translates concrete model-local Fabrica accelerator
// assignments into host-global physical ordinals using this Service's validated
// AcceleratorDeviceMap and enforcement mode.
func (s *Service) ResolveVisibleDevices(assignments []AcceleratorAssignment) ([]int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	return resolveVisibleDevices(assignments, s.meta.DeviceMap, isStrictEnforcementMode(s.enforcementMode))
}

func (s *Service) hasCompleteDeviceMapLocked() bool {
	return hasCompleteDeviceMap(s.meta.Envelope, s.meta.DeviceMap)
}

// SetPressure updates live host CPU/RAM pressure signals. Pressure may pause
// new starts, never enlarge the configured envelope (Revision 5 §3:168).
func (s *Service) SetPressure(ctx context.Context, p contract.ResourcePressure) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	prevPause := s.pressure.PauseStarts
	s.pressure = p
	if prevPause && !p.PauseStarts && s.autoAdmit && !s.isAdmissionBlockedLocked() {
		_, _ = s.admitLoopLocked(ctx)
	}
	return nil
}

// Cordon durably cordons the pool against new admissions and starts while
// keeping stop, drain, close, reconciliation, and status inspection available.
func (s *Service) Cordon(ctx context.Context, reason contract.ReasonCode) error {
	if reason == "" {
		reason = contract.ReasonPoolCordoned
	}
	if !reason.Valid() {
		return fmt.Errorf("%w: invalid cordon reason %q", contract.ErrInvalidDecision, reason)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	return s.cordonLocked(ctx, reason)
}

func (s *Service) cordonLocked(ctx context.Context, reason contract.ReasonCode) error {
	if reason == "" {
		reason = contract.ReasonPoolCordoned
	}
	nextMeta := s.meta
	nextMeta.Cordoned = true
	nextMeta.CordonReason = reason
	nextMeta.PoolRev++
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.storageFault = true
		s.storageFaultReason = reason
		return fmt.Errorf("%w: begin cordon tx: %v", ErrStorageFailure, err)
	}
	defer tx.Rollback()
	if _, err := appendEventTx(ctx, tx, &nextMeta, s.limits.MaxOutboxEvents, "pool_cordoned", "", "", reason, s.clock.NowUTC(), nil); err != nil {
		s.storageFault = true
		s.storageFaultReason = reason
		return err
	}
	if err := savePoolMeta(ctx, tx, nextMeta); err != nil {
		s.storageFault = true
		s.storageFaultReason = reason
		return err
	}
	return s.commitTxLocked(ctx, "cordon", tx, nextMeta, nil)
}

// Status returns a read-only snapshot of live pool occupancy, free headroom,
// queue/hold counts, and contention summary. Reading status never authorizes work.
func (s *Service) Status(ctx context.Context) (contract.PoolStatusSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return contract.PoolStatusSnapshot{}, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	return s.buildStatusLocked(ctx)
}

func (s *Service) buildStatusLocked(ctx context.Context) (contract.PoolStatusSnapshot, error) {
	nowBoot := s.clock.BootElapsed()
	allActive, err := loadExecsByQuery(ctx, s.db, `WHERE state != 'closed'`)
	if err != nil {
		return contract.PoolStatusSnapshot{}, err
	}
	demands, err := loadAllDemands(ctx, s.db)
	if err != nil {
		return contract.PoolStatusSnapshot{}, err
	}

	staged, err := s.stageSchedulerLocked()
	if err != nil {
		return contract.PoolStatusSnapshot{}, err
	}
	staged.Expire()
	activeRes := staged.ListReservations(true)

	var (
		queuedCount      int
		heldCount        int
		startingCount    int
		runningCount     int
		drainingCount    int
		quarantinedCount int
		oldestWait       time.Duration
		unsettled        []*execRow
		waitingSwarms    = make(map[string]struct{})
		activeSwarms     = make(map[string]struct{})
		highestBand      contract.PriorityBand
		coalescable      bool
	)
	for _, r := range allActive {
		switch r.State {
		case contract.ExecQueued:
			queuedCount++
			if r.SponsorCanonKey == "" {
				waitingSwarms[r.SwarmID] = struct{}{}
				wait := nowBoot - r.QueuedAtBoot
				if wait > oldestWait {
					oldestWait = wait
				}
				if highestBand == "" || r.Request.PriorityBand.Rank() > highestBand.Rank() {
					highestBand = r.Request.PriorityBand
				}
				if r.Request.CacheEligible && r.SingleFlightKey != "" {
					coalescable = true
				}
			}
		case contract.ExecHeld:
			heldCount++
			activeSwarms[r.SwarmID] = struct{}{}
			unsettled = append(unsettled, r)
		case contract.ExecStarting:
			startingCount++
			activeSwarms[r.SwarmID] = struct{}{}
			unsettled = append(unsettled, r)
		case contract.ExecRunning:
			runningCount++
			activeSwarms[r.SwarmID] = struct{}{}
			unsettled = append(unsettled, r)
		case contract.ExecDraining:
			drainingCount++
			unsettled = append(unsettled, r)
		case contract.ExecQuarantined:
			quarantinedCount++
			unsettled = append(unsettled, r)
		}
	}

	blockedSwarms := 0
	for sw := range waitingSwarms {
		if d, ok := demands[sw]; ok && d.InputBlocked {
			continue
		}
		if _, hasActive := activeSwarms[sw]; !hasActive {
			blockedSwarms++
		}
	}

	fabricaActiveEntries, unsettledEntries, buildErr := buildHeldEntriesFromSlice(activeRes, unsettled)
	var heldUnion contract.ResourceVector
	cordoned := s.meta.Cordoned || s.storageFault
	cordonReason := s.effectiveCordonReasonLocked()
	if buildErr != nil {
		cordoned = true
		if cordonReason == "" {
			cordonReason = contract.ReasonPoolCordoned
		}
	} else {
		var uErr error
		heldUnion, uErr = contract.ComputeHeldUnion(fabricaActiveEntries, unsettledEntries)
		if uErr != nil {
			cordoned = true
			if cordonReason == "" {
				cordonReason = contract.ReasonPoolCordoned
			}
		}
	}

	usedByFabrica := sumFabricaActiveVector(activeRes)
	unsettledOnly := subtractVectorsNonNegative(heldUnion, usedByFabrica)
	freeVec := subtractVectorsNonNegative(s.meta.Envelope.Effective, heldUnion)

	return contract.PoolStatusSnapshot{
		PoolID:          s.meta.PoolID,
		PoolIncarnation: s.meta.PoolIncarnation,
		OwnerEpoch:      s.meta.OwnerEpoch,
		PoolRev:         s.meta.PoolRev,
		Capacity: contract.PoolCapacitySnapshot{
			PoolID:          s.meta.PoolID,
			PoolIncarnation: s.meta.PoolIncarnation,
			OwnerEpoch:      s.meta.OwnerEpoch,
			Envelope:        s.meta.Envelope.Effective.Clone(),
			Used:            usedByFabrica,
			HeldUnsettled:   unsettledOnly,
			Free:            freeVec,
			Pressure:        s.pressure,
			Cordoned:        cordoned,
			CordonReason:    cordonReason,
			Contention: contract.DemandPressureSummary{
				WaitingSwarmCount:   len(waitingSwarms),
				BlockedSwarmCount:   blockedSwarms,
				OldestEligibleWait:  oldestWait,
				HighestWaitingBand:  highestBand,
				CoalescableWorkHint: coalescable,
			},
		},
		QueuedCount:      queuedCount,
		HeldCount:        heldCount,
		StartingCount:    startingCount,
		RunningCount:     runningCount,
		DrainingCount:    drainingCount,
		QuarantinedCount: quarantinedCount,
		OldestWait:       oldestWait,
		LastReconcileAt:  s.meta.LastReconcileAtUTC,
	}, nil
}

// Watch returns durable outbox events strictly after sinceSeq. If sinceSeq
// precedes the oldest retained event due to outbox compaction, Watch returns a
// GapSnapshot alongside NextSeq so callers resynchronize cleanly.
func (s *Service) Watch(ctx context.Context, poolID string, sinceSeq uint64) (contract.WatchBatch, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return contract.WatchBatch{}, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	if strings.TrimSpace(poolID) != "" && poolID != s.meta.PoolID {
		return contract.WatchBatch{}, fmt.Errorf("%w: watch pool_id %q != %q", ErrPoolMismatch, poolID, s.meta.PoolID)
	}
	// Detect sequence gap when events before MinRetainedEventSeq were pruned.
	if sinceSeq > 0 && s.meta.MinRetainedEventSeq > 1 && sinceSeq < s.meta.MinRetainedEventSeq-1 {
		snap, err := s.buildStatusLocked(ctx)
		if err != nil {
			return contract.WatchBatch{}, err
		}
		return contract.WatchBatch{
			NextSeq:     s.meta.NextEventSeq,
			GapSnapshot: &snap,
		}, nil
	}

	rows, err := s.db.QueryContext(ctx, `SELECT event_json FROM pool_events WHERE seq > ? ORDER BY seq ASC`, int64(sinceSeq))
	if err != nil {
		return contract.WatchBatch{}, fmt.Errorf("%w: read pool_events: %v", ErrStorageFailure, err)
	}
	defer rows.Close()
	var events []contract.PoolEvent
	nextSeq := sinceSeq
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return contract.WatchBatch{}, fmt.Errorf("%w: scan pool_event: %v", ErrStorageFailure, err)
		}
		var ev contract.PoolEvent
		if err := json.Unmarshal([]byte(raw), &ev); err != nil {
			return contract.WatchBatch{}, fmt.Errorf("%w: decode pool_event: %v", ErrStorageFailure, err)
		}
		events = append(events, ev)
		if ev.Seq > nextSeq {
			nextSeq = ev.Seq
		}
	}
	if err := rows.Err(); err != nil {
		return contract.WatchBatch{}, fmt.Errorf("%w: iterate pool_events: %v", ErrStorageFailure, err)
	}
	if nextSeq < s.meta.NextEventSeq && len(events) == 0 {
		nextSeq = s.meta.NextEventSeq
	}
	return contract.WatchBatch{
		Events:  events,
		NextSeq: nextSeq,
	}, nil
}

// WaitForEvent blocks until a new durable outbox event arrives after sinceSeq
// or ctx is cancelled, avoiding busy polling for parked watchers.
func (s *Service) WaitForEvent(ctx context.Context, poolID string, sinceSeq uint64) (contract.WatchBatch, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return contract.WatchBatch{}, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
		}
		if s.meta.NextEventSeq > sinceSeq || (sinceSeq > 0 && s.meta.MinRetainedEventSeq > 1 && sinceSeq < s.meta.MinRetainedEventSeq-1) {
			s.mu.Unlock()
			return s.Watch(ctx, poolID, sinceSeq)
		}
		ch := s.watchCh
		s.mu.Unlock()

		select {
		case <-ctx.Done():
			return contract.WatchBatch{}, ctx.Err()
		case <-ch:
		}
	}
}

// StorageStats reports bounded storage utilization, commit latency, and
// incarnation history counts.
func (s *Service) StorageStats(ctx context.Context) (StorageStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return StorageStats{}, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	var queued, active, events, archives int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM executions WHERE state = 'queued'`).Scan(&queued); err != nil {
		return StorageStats{}, fmt.Errorf("%w: count queued: %v", ErrStorageFailure, err)
	}
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM executions WHERE state IN ('held','starting','running','draining','quarantined')`).Scan(&active); err != nil {
		return StorageStats{}, fmt.Errorf("%w: count active: %v", ErrStorageFailure, err)
	}
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM pool_events`).Scan(&events); err != nil {
		return StorageStats{}, fmt.Errorf("%w: count events: %v", ErrStorageFailure, err)
	}
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM incarnation_archives`).Scan(&archives); err != nil {
		return StorageStats{}, fmt.Errorf("%w: count archives: %v", ErrStorageFailure, err)
	}
	st := s.sched.ExportState()
	return StorageStats{
		PoolID:                  s.meta.PoolID,
		PoolIncarnation:         s.meta.PoolIncarnation,
		OwnerEpoch:              s.meta.OwnerEpoch,
		FabricaSnapshotBytes:    s.meta.FabricaSnapshotBytes,
		MaxFabricaSnapshotBytes: s.limits.MaxFabricaSnapshotBytes,
		FabricaReservations:     len(st.Reservations),
		MaxFabricaReservations:  s.limits.MaxFabricaReservations,
		QueuedExecutions:        queued,
		ActiveExecutions:        active,
		RetainedOutboxEvents:    events,
		ArchiveCount:            archives,
		HighWaterReached:        s.meta.StorageHighWater,
		LastCommitLatency:       s.meta.LastCommitLatency,
	}, nil
}

// GetExecution returns a read-only snapshot of one execution attempt by key.
func (s *Service) GetExecution(ctx context.Context, key contract.ExecutionKey) (ExecutionRecord, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	canonKey, err := key.CanonicalKey()
	if err != nil {
		return ExecutionRecord{}, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ExecutionRecord{}, false, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	row, ok, err := loadExecByCanonKey(ctx, s.db, canonKey)
	if err != nil || !ok {
		return ExecutionRecord{}, ok, err
	}
	return row.toRecord(), true, nil
}

// ListCharges returns all recorded single-charge accounting entries in
// deterministic order.
func (s *Service) ListCharges(ctx context.Context) ([]ChargeRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT canon_key, pool_incarnation, reservation_id, root_swarm_id, single_flight_key,
		       cost, refund, final_cost, charge_count, charged_at_utc_ns
		FROM charges ORDER BY charged_at_utc_ns ASC, canon_key ASC`)
	if err != nil {
		return nil, fmt.Errorf("%w: query charges: %v", ErrStorageFailure, err)
	}
	defer rows.Close()
	var out []ChargeRecord
	for rows.Next() {
		var c ChargeRecord
		var chargedNS int64
		if err := rows.Scan(&c.CanonKey, &c.PoolIncarnation, &c.ReservationID, &c.RootSwarmID, &c.SingleFlightKey,
			&c.Cost, &c.Refund, &c.FinalCost, &c.ChargeCount, &chargedNS); err != nil {
			return nil, fmt.Errorf("%w: scan charge: %v", ErrStorageFailure, err)
		}
		c.ChargedAtUTC = time.Unix(0, chargedNS).UTC()
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *Service) stageSchedulerLocked() (*fabrica.Scheduler, error) {
	st := s.sched.ExportState()
	staged, err := fabrica.RestoreScheduler(st, fabrica.WithClock(s.clock))
	if err != nil {
		return nil, fmt.Errorf("%w: stage fabrica scheduler: %v", ErrStorageFailure, err)
	}
	return staged, nil
}

func (s *Service) reloadFromDBLocked(ctx context.Context) error {
	meta, ok, err := loadPoolMeta(ctx, s.db)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: pool_meta missing on reload", ErrStorageFailure)
	}
	var st fabrica.State
	if err := json.Unmarshal([]byte(meta.FabricaStateJSON), &st); err != nil {
		return fmt.Errorf("%w: decode fabrica state on reload: %v", ErrStorageFailure, err)
	}
	sched, err := fabrica.RestoreScheduler(st, fabrica.WithClock(s.clock))
	if err != nil {
		return fmt.Errorf("%w: restore fabrica state on reload: %v", ErrStorageFailure, err)
	}
	s.meta = meta
	s.sched = sched
	return nil
}

// commitTxLocked enforces the durable commit visibility boundary:
//  1. BeforeCommit hook can abort BEFORE SQLite commit (in-memory untouched).
//  2. tx.Commit() makes state durable in SQLite WAL.
//  3. AfterCommitBeforePublish hook can fail AFTER commit; in-memory state is
//     reloaded from SQLite so recovery sees the exact durable state.
func (s *Service) commitTxLocked(ctx context.Context, op string, tx *sql.Tx, nextMeta poolMetaRow, nextSched *fabrica.Scheduler) error {
	if s.faults != nil && s.faults.BeforeCommit != nil {
		if err := s.faults.BeforeCommit(op); err != nil {
			_ = tx.Rollback()
			s.storageFault = true
			s.storageFaultReason = contract.ReasonPoolCordoned
			return fmt.Errorf("%w: pre-commit fault (%s): %v", ErrStorageFailure, op, err)
		}
	}
	start := time.Now()
	if err := tx.Commit(); err != nil {
		s.storageFault = true
		s.storageFaultReason = contract.ReasonPoolCordoned
		_ = s.reloadFromDBLocked(ctx)
		return fmt.Errorf("%w: commit %s: %v", ErrStorageFailure, op, err)
	}
	commitDur := time.Since(start)

	if s.faults != nil && s.faults.AfterCommitBeforePublish != nil {
		if err := s.faults.AfterCommitBeforePublish(op); err != nil {
			// Commit succeeded durably; reload authoritative disk state so
			// in-memory state never diverges from committed SQLite state.
			if reloadErr := s.reloadFromDBLocked(ctx); reloadErr != nil {
				s.storageFault = true
				s.storageFaultReason = contract.ReasonPoolCordoned
			} else {
				s.meta.LastCommitLatency = commitDur
				s.notifyWatchersLocked()
			}
			return fmt.Errorf("%w: post-commit publish fault (%s): %v", ErrStorageFailure, op, err)
		}
	}

	nextMeta.LastCommitLatency = commitDur
	s.meta = nextMeta
	if nextSched != nil {
		s.sched = nextSched
	}
	s.storageFault = false
	s.storageFaultReason = ""
	s.notifyWatchersLocked()
	return nil
}

func (s *Service) notifyWatchersLocked() {
	if s.watchCh != nil {
		close(s.watchCh)
	}
	s.watchCh = make(chan struct{})
}

func (s *Service) isAdmissionBlockedLocked() bool {
	return s.storageFault || s.meta.Cordoned || s.meta.ReconcileRequired || s.meta.StorageHighWater
}

func (s *Service) effectiveCordonReasonLocked() contract.ReasonCode {
	if s.storageFault {
		if s.storageFaultReason != "" {
			return s.storageFaultReason
		}
		return contract.ReasonPoolCordoned
	}
	if s.meta.Cordoned {
		if s.meta.CordonReason != "" {
			return s.meta.CordonReason
		}
		return contract.ReasonPoolCordoned
	}
	if s.meta.StorageHighWater {
		return contract.ReasonPoolCordoned
	}
	return ""
}

func cloneGrantPtr(g *contract.ComputeGrant) *contract.ComputeGrant {
	if g == nil {
		return nil
	}
	cp := *g
	cp.GrantedVector = g.GrantedVector.Clone()
	cp.VisibleDevices = slices.Clone(g.VisibleDevices)
	return &cp
}

func cloneReceiptPtr(r *contract.TerminalReceipt) *contract.TerminalReceipt {
	if r == nil {
		return nil
	}
	cp := *r
	cp.Grant = cloneGrantPtr(r.Grant)
	if r.ScopeEvidence != nil {
		ev := *r.ScopeEvidence
		cp.ScopeEvidence = &ev
	}
	return &cp
}

func resourceVectorsEqual(a, b contract.ResourceVector) bool {
	if a.CPUMilli != b.CPUMilli || a.MemoryMiB != b.MemoryMiB || len(a.Accelerators) != len(b.Accelerators) {
		return false
	}
	if len(a.Accelerators) == 0 {
		return true
	}
	na := slices.Clone(a.Accelerators)
	nb := slices.Clone(b.Accelerators)
	sortAcc := func(xs []contract.AcceleratorReq) {
		slices.SortFunc(xs, func(x, y contract.AcceleratorReq) int {
			if x.Model != y.Model {
				return strings.Compare(x.Model, y.Model)
			}
			if x.MinVRAMMiB != y.MinVRAMMiB {
				if x.MinVRAMMiB < y.MinVRAMMiB {
					return -1
				}
				return 1
			}
			if x.Count < y.Count {
				return -1
			}
			if x.Count > y.Count {
				return 1
			}
			return 0
		})
	}
	sortAcc(na)
	sortAcc(nb)
	return slices.Equal(na, nb)
}

func sumFabricaActiveVector(active []fabrica.Reservation) contract.ResourceVector {
	var total contract.ResourceVector
	for _, r := range active {
		if r.Status != fabrica.StatusActive {
			continue
		}
		next, err := total.Add(fabricaReservationVector(r))
		if err == nil {
			total = next
		}
	}
	return total
}

func subtractVectorsNonNegative(total, used contract.ResourceVector) contract.ResourceVector {
	out := contract.ResourceVector{
		CPUMilli:  max(int64(0), total.CPUMilli-used.CPUMilli),
		MemoryMiB: max(int64(0), total.MemoryMiB-used.MemoryMiB),
	}
	if len(total.Accelerators) == 0 {
		return out
	}
	usedByModel := make(map[string]int64, len(used.Accelerators))
	for _, u := range used.Accelerators {
		if u.Model != "" {
			usedByModel[u.Model] += u.Count
		}
	}
	for _, t := range total.Accelerators {
		rem := t.Count - usedByModel[t.Model]
		if rem > 0 {
			out.Accelerators = append(out.Accelerators, contract.AcceleratorReq{
				Model:      t.Model,
				Count:      rem,
				MinVRAMMiB: t.MinVRAMMiB,
			})
		}
	}
	return out
}

// buildHeldEntriesFromSlice cross-checks live Fabrica reservations against
// unsettled execution holds so ComputeHeldUnion detects unknown ownership,
// unrecognized scopes, or vector mismatches.
func buildHeldEntriesFromSlice(activeRes []fabrica.Reservation, unsettled []*execRow) ([]contract.HeldEntry, []contract.HeldEntry, error) {
	byResID := make(map[string]*execRow, len(unsettled))
	for _, r := range unsettled {
		if r.ReservationID != "" {
			byResID[r.ReservationID] = r
		}
	}

	activeSet := make(map[string]struct{}, len(activeRes))
	fabricaEntries := make([]contract.HeldEntry, 0, len(activeRes))
	for _, res := range activeRes {
		if res.Status != fabrica.StatusActive {
			continue
		}
		activeSet[res.ID] = struct{}{}
		row, known := byResID[res.ID]
		scopeName := ""
		if known {
			scopeName = row.ScopeName
		}
		fabricaEntries = append(fabricaEntries, contract.HeldEntry{
			ReservationID:    res.ID,
			ScopeName:        scopeName,
			OwnerKnown:       known,
			ScopeRecognized:  known && scopeName != "",
			FabricaExpired:   false,
			ExecutionSettled: false,
			Vector:           fabricaReservationVector(res),
		})
	}

	unsettledEntries := make([]contract.HeldEntry, 0, len(unsettled))
	for _, row := range unsettled {
		if row.Grant == nil || row.ReservationID == "" {
			return nil, nil, fmt.Errorf("%w: unsettled execution %s missing grant/reservation_id", contract.ErrPoolCordoned, row.CanonKey)
		}
		_, stillActive := activeSet[row.ReservationID]
		// Remote Comlink FabricaComputeOwner holds expire automatically with
		// their Fabrica TTL (no local OS scope), whereas local Submit and
		// ComputeStore holds stay pinned until CloseHold / Finish settles them.
		settled := !stillActive && row.RunnerID == fabricaOwnerRunnerID
		unsettledEntries = append(unsettledEntries, contract.HeldEntry{
			ReservationID:    row.ReservationID,
			ScopeName:        row.ScopeName,
			OwnerKnown:       true,
			ScopeRecognized:  row.ScopeName != "",
			FabricaExpired:   !stillActive,
			ExecutionSettled: settled,
			Vector:           row.Grant.GrantedVector.Clone(),
		})
	}
	return fabricaEntries, unsettledEntries, nil
}
