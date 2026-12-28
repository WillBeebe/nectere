package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"sort"
	"strings"
	"time"

	evapply "github.com/WillBeebe/eventum/adapter/vestigium/apply"
	evobserve "github.com/WillBeebe/eventum/adapter/vestigium/observe"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/vestigium"
)

type eventumProvenanceParityReport struct {
	SwarmID             string   `json:"swarm_id"`
	Matched             bool     `json:"matched"`
	PrimaryClaims       int      `json:"primary_claims"`
	ShadowClaims        int      `json:"shadow_claims"`
	ShadowActuatorCalls int64    `json:"shadow_actuator_calls"`
	Mismatches          []string `json:"mismatches,omitempty"`
}

func claimViewParitySignature(cv contract.ClaimView) string {
	return fmt.Sprintf("id=%s|rev=%d|sha=%s|stale=%t|revoked=%t|expired=%t",
		cv.ID, cv.Revision, cv.EvidenceSHA256, cv.Stale, cv.Revoked, cv.Expired)
}

// CompareProvenanceStores compares observed claim snapshots persisted in the
// primary and isolated shadow provenance stores. Fails closed on nil stores,
// identical store pointers, or aliased backing SQLite paths.
func CompareProvenanceStores(
	ctx context.Context,
	primaryStore *evapply.SQLiteStore,
	shadowStore *evapply.SQLiteStore,
	namespace, swarmID string,
	metrics *eventumProvenanceMetrics,
) (eventumProvenanceParityReport, error) {
	rep := eventumProvenanceParityReport{SwarmID: strings.TrimSpace(swarmID)}
	if metrics != nil {
		metrics.ShadowComparisons.Add(1)
		rep.ShadowActuatorCalls = metrics.ShadowActuatorAttempts.Load()
		if rep.ShadowActuatorCalls > 0 {
			rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("shadow mode attempted %d forbidden actuator call(s)", rep.ShadowActuatorCalls))
		}
	}
	if primaryStore == nil || shadowStore == nil {
		return rep, fmt.Errorf("provenance shadow parity compare requires both primary and shadow stores")
	}
	if primaryStore == shadowStore {
		return rep, fmt.Errorf("provenance shadow parity compare requires distinct primary and shadow stores")
	}
	if pPath, sPath := strings.TrimSpace(primaryStore.Path()), strings.TrimSpace(shadowStore.Path()); pPath != "" && sPath != "" {
		if err := validateDistinctEventumDBRoles([]eventumReviewDBRole{
			{role: "primary provenance DB", path: pPath},
			{role: "shadow provenance DB", path: sPath},
		}); err != nil {
			return rep, fmt.Errorf("provenance shadow parity compare requires isolated stores: %w", err)
		}
	}
	ns := strings.TrimSpace(namespace)
	if ns == "" {
		ns = defaultProvenanceNamespace
	}
	graphID := sanitizeProvenanceGraphID(rep.SwarmID)
	primObs, err := primaryStore.ListObservations(ctx, ns, graphID, 1)
	if err != nil {
		return rep, err
	}
	shdObs, err := shadowStore.ListObservations(ctx, ns, graphID, 1)
	if err != nil {
		return rep, err
	}
	rep.PrimaryClaims = len(primObs)
	rep.ShadowClaims = len(shdObs)

	seen := make(map[string]bool, len(primObs)+len(shdObs))
	keys := make([]string, 0, len(primObs)+len(shdObs))
	for k := range primObs {
		seen[k] = true
		keys = append(keys, k)
	}
	for k := range shdObs {
		if !seen[k] {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for _, k := range keys {
		p, pok := primObs[k]
		s, sok := shdObs[k]
		if !pok {
			rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("extra shadow claim observation %s", k))
			continue
		}
		if !sok {
			rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("missing shadow claim observation %s", k))
			continue
		}
		if claimViewParitySignature(p) != claimViewParitySignature(s) {
			rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("claim %s mismatch: primary=%s shadow=%s",
				k, claimViewParitySignature(p), claimViewParitySignature(s)))
		}
	}
	rep.Matched = len(rep.Mismatches) == 0
	if !rep.Matched && metrics != nil {
		metrics.ShadowDisagreements.Add(1)
	}
	return rep, nil
}

// shadowProvenanceRunner runs a strictly read-only, no-actuator shadow
// WakePort consumer in an isolated SQLite store alongside legacy provenance
// reconciliation without mutating vestigium.json or surfacing attention.
type shadowProvenanceRunner struct {
	store    *evapply.SQLiteStore
	observer *evobserve.Observer
	applier  *evapply.Applier
	bridge   *eventumProvenanceWakeBridge
}

func openEventumProvenanceShadowRunner(
	ctx context.Context,
	cfg eventumProvenanceConfig,
	primaryDBPath string,
	primaryStore *evapply.SQLiteStore,
	r *eventumProvenanceReconciler,
	metrics *eventumProvenanceMetrics,
) (*shadowProvenanceRunner, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	shadowDBPath, err := resolveShadowProvenanceDBPath(cfg)
	if err != nil {
		return nil, err
	}
	shadowHostDBPath, err := resolveProvenanceWakeHostDBPath(cfg, true)
	if err != nil {
		return nil, err
	}
	roles := []eventumReviewDBRole{
		{role: "shadow provenance DB", path: shadowDBPath},
		{role: "shadow provenance host DB", path: shadowHostDBPath},
	}
	if shadowWakeDBPath, needsFile, err := resolveProvenanceWakePortDBPath(cfg, true); err != nil {
		return nil, err
	} else if needsFile {
		roles = append(roles, eventumReviewDBRole{role: "shadow provenance wake DB", path: shadowWakeDBPath})
	} else if cfg.Wake != nil && cfg.Wake.WakePort != nil {
		roles = appendConfiguredInjectedWakeRoles(roles, "shadow provenance ", cfg.Wake.WakePort, cfg.Wake.WakeDBPath)
	}
	if trimmedPrimary := strings.TrimSpace(primaryDBPath); trimmedPrimary != "" {
		roles = append([]eventumReviewDBRole{{role: "legacy provenance DB", path: trimmedPrimary}}, roles...)
	}
	if err := validateDistinctEventumDBRolesWithReserved(roles, defaultEventumReviewReservedRoles(cfg.DataDir)); err != nil {
		return nil, err
	}
	clk := r.clock
	if clk == nil {
		clk = contract.SystemClock{}
	}
	shadowStore, err := evapply.OpenSQLite(ctx, shadowDBPath, evapply.SQLiteOptions{Clock: clk})
	if err != nil {
		return nil, fmt.Errorf("open shadow provenance store (%s): %w", shadowDBPath, err)
	}
	if primaryStore != nil && shadowStore == primaryStore {
		_ = shadowStore.Close()
		return nil, fmt.Errorf("shadow provenance store must be distinct from primary store")
	}
	shadowApplier, err := evapply.New(evapply.Config{
		Store: shadowStore,
		Clock: clk,
	})
	if err != nil {
		_ = shadowStore.Close()
		return nil, fmt.Errorf("init shadow provenance applier: %w", err)
	}
	runner := &shadowProvenanceRunner{
		store:    shadowStore,
		observer: evobserve.New(evobserve.Config{ConditionalApplySupported: true}),
		applier:  shadowApplier,
	}
	consumeFn := func(cCtx context.Context, sid string, _ uint64) (provenanceConsumeResult, error) {
		return r.observeShadowProvenance(cCtx, runner, sid)
	}
	bridge, err := openEventumProvenanceWakeBridge(ctx, cfg, r.provenanceStateDigestForSwarm, r.provenanceExpiryProbeForSwarm, consumeFn, nil, nil, metrics, true)
	if err != nil {
		_ = shadowStore.Close()
		return nil, err
	}
	runner.bridge = bridge
	return runner, nil
}

func (s *shadowProvenanceRunner) Close() error {
	if s == nil {
		return nil
	}
	var errs []error
	if s.bridge != nil {
		if err := s.bridge.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if s.store != nil {
		if err := s.store.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (r *eventumProvenanceReconciler) observeShadowProvenance(
	ctx context.Context,
	sh *shadowProvenanceRunner,
	swarmID string,
) (provenanceConsumeResult, error) {
	sid := strings.TrimSpace(swarmID)
	if r.swarmMgr == nil || sh == nil || sh.store == nil || sh.applier == nil {
		return provenanceConsumeResult{Report: provenanceReconcileReport{SwarmID: sid}}, nil
	}
	if sh.store == r.store {
		r.metrics.ShadowActuatorAttempts.Add(1)
		return provenanceConsumeResult{}, fmt.Errorf("shadow provenance store aliases primary store")
	}
	target, ok := r.swarmMgr.ProvenanceGraphTarget(sid)
	if !ok {
		return provenanceConsumeResult{Report: provenanceReconcileReport{SwarmID: sid}}, nil
	}
	rep := provenanceReconcileReport{SwarmID: sid, GraphPath: target.GraphPath}
	if _, statErr := os.Lstat(target.GraphPath); os.IsNotExist(statErr) {
		return provenanceConsumeResult{Report: rep, UpdateNextExpiry: true}, nil
	}
	ref := contract.GraphRef{
		Namespace:    r.namespace,
		GraphID:      sanitizeProvenanceGraphID(sid),
		Epoch:        1,
		StorageAlias: "vestigium",
		ResolvedPath: target.GraphPath,
	}
	lock, err := sh.applier.AcquireSchedulerLock(ctx, target.GraphPath)
	if err != nil {
		return provenanceConsumeResult{Report: rep}, fmt.Errorf("acquire shadow provenance lock (%s): %w", target.GraphPath, err)
	}
	defer func() { _ = lock.Release() }()

	now := r.clock.Now().UTC()
	snap, err := sh.applier.Observe(ctx, ref, now)
	if err != nil {
		return provenanceConsumeResult{Report: rep}, err
	}
	rep.ObservedClaims = len(snap.Claims)
	for _, cv := range snap.Claims {
		if uErr := sh.store.UpsertObservation(ctx, ref.Namespace, ref.GraphID, ref.Epoch, cv, now); uErr != nil {
			return provenanceConsumeResult{Report: rep}, fmt.Errorf("persist shadow provenance observation (%s): %w", cv.ID, uErr)
		}
	}
	reproPlan, err := sh.observer.BuildReproPlan(ctx, ref, now, vestigium.ReproPlanOptions{})
	if err != nil {
		return provenanceConsumeResult{Report: rep}, err
	}
	rep.AffectedClaims = reproPlan.AffectedCount
	if _, err := evobserve.ProjectReproPlan(snap, reproPlan, nil); err != nil {
		return provenanceConsumeResult{Report: rep}, err
	}
	nextExp := ""
	if snap.EarliestExpiry != nil {
		nextExp = snap.EarliestExpiry.UTC().Format(time.RFC3339Nano)
	}
	return provenanceConsumeResult{
		Report:           rep,
		NextExpiryAt:     nextExp,
		UpdateNextExpiry: true,
	}, nil
}

func (r *eventumProvenanceReconciler) provenanceStateDigestForSwarm(swarmID string) (contract.Digest, contract.Digest, bool, bool, error) {
	if r == nil || r.swarmMgr == nil {
		return "", "", false, false, nil
	}
	target, ok := r.swarmMgr.ProvenanceGraphTarget(strings.TrimSpace(swarmID))
	if !ok {
		return "", "", false, false, nil
	}
	sd, gd, hasState, err := computeProvenanceStateDigest(target)
	return sd, gd, hasState, true, err
}

func (r *eventumProvenanceReconciler) provenanceExpiryProbeForSwarm(swarmID string, expectedStateDigest contract.Digest, now time.Time) (matched, hasDue bool, nextExpiryAt string, err error) {
	if r == nil || r.swarmMgr == nil {
		return false, false, "", nil
	}
	target, ok := r.swarmMgr.ProvenanceGraphTarget(strings.TrimSpace(swarmID))
	if !ok {
		return false, false, "", nil
	}
	if strings.TrimSpace(target.GraphPath) == "" {
		sd, _, hs, dErr := computeProvenanceStateDigestFromGraph(false, "", target)
		return dErr == nil && hs && sd == expectedStateDigest, false, "", dErr
	}
	raw, graphSHA, present, rErr := readRegularFileBytesNoFollow(target.GraphPath)
	if rErr != nil {
		return false, false, "", rErr
	}
	sd, _, hs, dErr := computeProvenanceStateDigestFromGraph(present, graphSHA, target)
	if dErr != nil {
		return false, false, "", dErr
	}
	if !hs || sd != expectedStateDigest {
		return false, false, "", nil
	}
	if !present {
		return true, false, "", nil
	}
	vg, uErr := vestigium.UnmarshalJSONGraph(raw)
	if uErr != nil {
		return true, true, "", nil
	}
	due, nextExp := hasDueOrUnknownExpiry(vg, now)
	return true, due, nextExp, nil
}

func (r *eventumProvenanceReconciler) initEventumProvenanceModes(cfg eventumProvenanceConfig, primaryDBPath string) error {
	r.metrics = &eventumProvenanceMetrics{}
	r.mode = cfg.Mode
	r.autoHandoff = cfg.Wake != nil && cfg.Wake.AutoHandoff
	r.defaultLegacyOwner = legacyEventumSchedulerOwner
	r.explicitLegacyOwner = false
	if cfg.Wake != nil {
		if trimmed := strings.TrimSpace(cfg.Wake.LegacyOwnerID); trimmed != "" {
			r.defaultLegacyOwner = trimmed
			r.explicitLegacyOwner = true
		}
	}
	ctx := context.Background()
	switch cfg.Mode {
	case eventumProvenanceModeLegacy:
		if cfg.Wake != nil && cfg.Wake.EnableShadow {
			sh, err := openEventumProvenanceShadowRunner(ctx, cfg, primaryDBPath, r.store, r, r.metrics)
			if err != nil {
				return fmt.Errorf("init eventum provenance shadow runner: %w", err)
			}
			r.shadow = sh
		}
	case eventumProvenanceModeShadow:
		sh, err := openEventumProvenanceShadowRunner(ctx, cfg, primaryDBPath, r.store, r, r.metrics)
		if err != nil {
			return fmt.Errorf("init eventum provenance shadow runner: %w", err)
		}
		r.shadow = sh
	case eventumProvenanceModeEventumScheduler:
		checkOwner := func(cCtx context.Context, sid string, expectedEpoch uint64) (provenanceSchedulerState, error) {
			return r.verifyActiveScheduler(cCtx, sid, "eventum", expectedEpoch)
		}
		wb, err := openEventumProvenanceWakeBridge(
			ctx, cfg, r.provenanceStateDigestForSwarm, r.provenanceExpiryProbeForSwarm,
			r.reconcileSwarmDomainForWake, checkOwner, r.signalExpiryTimer, r.metrics, false,
		)
		if err != nil {
			return fmt.Errorf("init eventum provenance wake bridge: %w", err)
		}
		wb.withOwnerLockFn = func(cCtx context.Context, sid string, expectedEpoch uint64, fn func() error) error {
			lock, lErr := r.acquireScopeSchedulerLock(cCtx, sid)
			if lErr != nil {
				return lErr
			}
			if lock != nil {
				defer func() { _ = lock.Release() }()
			}
			if _, vErr := r.verifyActiveScheduler(cCtx, sid, "eventum", expectedEpoch); vErr != nil {
				return vErr
			}
			return fn()
		}
		r.wakeBridge = wb
		if cfg.Wake != nil && cfg.Wake.EnableShadow {
			sh, err := openEventumProvenanceShadowRunner(ctx, cfg, primaryDBPath, r.store, r, r.metrics)
			if err != nil {
				_ = wb.Close()
				r.wakeBridge = nil
				return fmt.Errorf("init eventum provenance shadow runner: %w", err)
			}
			r.shadow = sh
		}
	default:
		return fmt.Errorf("unsupported eventum provenance mode %q", cfg.Mode)
	}
	return nil
}

func (r *eventumProvenanceReconciler) closeProvenanceModes() {
	if r.shadow != nil {
		if err := r.shadow.Close(); err != nil {
			log.Printf("[dag-runner] warning: close eventum provenance shadow runner: %v", err)
		}
	}
	if r.wakeBridge != nil {
		if err := r.wakeBridge.Close(); err != nil {
			log.Printf("[dag-runner] warning: close eventum provenance wake bridge: %v", err)
		}
	}
}

func (r *eventumProvenanceReconciler) recoverPendingWakeAcks(ctx context.Context) {
	if r.wakeBridge != nil {
		if _, err := r.wakeBridge.RecoverPendingAcks(ctx); err != nil && ctx.Err() == nil && !errors.Is(err, errProvenanceSchedulerFenced) {
			log.Printf("[dag-runner] warning: recover pending provenance wake acks: %v", err)
		}
	}
	if r.shadow != nil {
		if _, err := r.shadow.bridge.RecoverPendingAcks(ctx); err != nil && ctx.Err() == nil {
			log.Printf("[dag-runner] warning: recover pending shadow provenance wake acks: %v", err)
		}
	}
}

func (r *eventumProvenanceReconciler) legacyOwnerOrDefault() string {
	if r != nil && r.defaultLegacyOwner != "" {
		return r.defaultLegacyOwner
	}
	return legacyEventumSchedulerOwner
}

func (r *eventumProvenanceReconciler) defaultSchedulerOwner() (string, string) {
	if r.mode == eventumProvenanceModeEventumScheduler && r.autoHandoff && r.wakeBridge != nil {
		return "eventum", r.wakeBridge.defaultWriterID
	}
	return "legacy", r.legacyOwnerOrDefault()
}

func (r *eventumProvenanceReconciler) eventumScopeLease(swarmID string) (provenanceScopeLease, bool) {
	r.wakeBridge.leasesMu.RLock()
	defer r.wakeBridge.leasesMu.RUnlock()
	lease, ok := r.wakeBridge.leases[swarmID]
	return lease, ok
}

func (r *eventumProvenanceReconciler) legacyScopeLease(swarmID string) (provenanceScopeLease, bool) {
	r.legacyLeasesMu.Lock()
	defer r.legacyLeasesMu.Unlock()
	lease, ok := r.legacyLeases[swarmID]
	return lease, ok
}

func (r *eventumProvenanceReconciler) admitLegacyScope(swarmID, ownerID string, epoch uint64) bool {
	r.legacyLeasesMu.Lock()
	defer r.legacyLeasesMu.Unlock()
	if r.legacyLeases == nil {
		r.legacyLeases = make(map[string]provenanceScopeLease)
	}
	if lease, ok := r.legacyLeases[swarmID]; ok {
		return lease.ownerID == ownerID && lease.epoch == epoch
	}
	if ownerID != r.legacyOwnerOrDefault() {
		return false
	}
	r.legacyLeases[swarmID] = provenanceScopeLease{ownerID: ownerID, epoch: epoch}
	return true
}

func (r *eventumProvenanceReconciler) bindLegacyScopeAfterRollback(swarmID, ownerID string, epoch uint64) {
	r.legacyLeasesMu.Lock()
	defer r.legacyLeasesMu.Unlock()
	if r.explicitLegacyOwner && ownerID != r.defaultLegacyOwner {
		// This instance explicitly represents defaultLegacyOwner; transferring
		// swarmID to a distinct legacy owner leaves this instance retired for it.
		return
	}
	if r.legacyLeases == nil {
		r.legacyLeases = make(map[string]provenanceScopeLease)
	}
	r.legacyLeases[swarmID] = provenanceScopeLease{ownerID: ownerID, epoch: epoch}
}

// BindLegacyScope explicitly binds a restarted/unbound reconciler instance to
// an active durable legacy (ownerID, expectedEpoch) for swarmID without bumping
// ownership or epochs. Fails closed on wrong/empty owner, zero/mismatched epoch,
// frozen or non-legacy state, explicit LegacyOwnerID mismatch, or a retired
// live instance previously bound to a different (owner, epoch) for swarmID.
func (r *eventumProvenanceReconciler) BindLegacyScope(ctx context.Context, swarmID, ownerID string, expectedEpoch uint64) (provenanceSchedulerState, error) {
	if r == nil || r.wakeBridge == nil || r.wakeBridge.hostStore == nil {
		return provenanceSchedulerState{}, fmt.Errorf("eventum provenance scheduler bridge unavailable")
	}
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return provenanceSchedulerState{}, fmt.Errorf("empty swarm_id")
	}
	owner := strings.TrimSpace(ownerID)
	if owner == "" {
		return provenanceSchedulerState{}, fmt.Errorf("empty legacy owner_id")
	}
	if expectedEpoch == 0 {
		return provenanceSchedulerState{}, fmt.Errorf("expected legacy scheduler epoch must be > 0")
	}
	reject := func(st provenanceSchedulerState, reason string) (provenanceSchedulerState, error) {
		r.metrics.FencedRejections.Add(1)
		r.metrics.LegacySuppressed.Add(1)
		return st, fmt.Errorf("%w: bind legacy scope %s owner=%s epoch=%d (%s)",
			errProvenanceSchedulerFenced, sid, owner, expectedEpoch, reason)
	}
	if r.explicitLegacyOwner && owner != r.defaultLegacyOwner {
		return reject(provenanceSchedulerState{}, fmt.Sprintf("instance configured for legacy owner %s", r.defaultLegacyOwner))
	}
	r.reconcileMu.Lock()
	defer r.reconcileMu.Unlock()
	st, found, err := r.wakeBridge.hostStore.GetSchedulerState(ctx, sid)
	if err != nil {
		return provenanceSchedulerState{}, err
	}
	if !found {
		return reject(provenanceSchedulerState{}, "scheduler state not initialized")
	}
	if st.AdmissionFrozen || st.ActiveScheduler != "legacy" || st.OwnerID != owner || st.SchedulerEpoch != expectedEpoch {
		return reject(st, fmt.Sprintf("durable active=%s frozen=%t owner=%s epoch=%d",
			st.ActiveScheduler, st.AdmissionFrozen, st.OwnerID, st.SchedulerEpoch))
	}
	evLease, evHeld := r.eventumScopeLease(sid)
	r.legacyLeasesMu.Lock()
	defer r.legacyLeasesMu.Unlock()
	if lease, ok := r.legacyLeases[sid]; ok {
		if lease.ownerID != owner || lease.epoch != expectedEpoch {
			return reject(st, fmt.Sprintf("instance already bound to legacy owner=%s epoch=%d", lease.ownerID, lease.epoch))
		}
		return st, nil
	}
	if evHeld {
		return reject(st, fmt.Sprintf("instance already bound to eventum owner=%s epoch=%d", evLease.ownerID, evLease.epoch))
	}
	if r.legacyLeases == nil {
		r.legacyLeases = make(map[string]provenanceScopeLease)
	}
	r.legacyLeases[sid] = provenanceScopeLease{ownerID: owner, epoch: expectedEpoch}
	return st, nil
}

func (r *eventumProvenanceReconciler) verifyActiveScheduler(ctx context.Context, swarmID, expectedScheduler string, expectedEpoch uint64) (provenanceSchedulerState, error) {
	if r.wakeBridge == nil || r.wakeBridge.hostStore == nil {
		if expectedScheduler == "legacy" {
			return provenanceSchedulerState{ActiveScheduler: "legacy"}, nil
		}
		return provenanceSchedulerState{}, fmt.Errorf("%w: wake host unavailable", errProvenanceSchedulerFenced)
	}
	defaultOwner, defaultID := r.defaultSchedulerOwner()
	st, err := r.wakeBridge.hostStore.EnsureSchedulerState(ctx, swarmID, defaultOwner, defaultID)
	if err != nil {
		return provenanceSchedulerState{}, err
	}
	reject := func(reason string) (provenanceSchedulerState, error) {
		r.metrics.FencedRejections.Add(1)
		if expectedScheduler == "legacy" {
			r.metrics.LegacySuppressed.Add(1)
		}
		return st, fmt.Errorf("%w: scope %s active=%s frozen=%t owner=%s epoch=%d (%s)",
			errProvenanceSchedulerFenced, swarmID, st.ActiveScheduler, st.AdmissionFrozen, st.OwnerID, st.SchedulerEpoch, reason)
	}
	if st.AdmissionFrozen || st.ActiveScheduler != expectedScheduler {
		return reject("scheduler inactive or frozen")
	}
	if expectedEpoch > 0 && st.SchedulerEpoch != expectedEpoch {
		return reject(fmt.Sprintf("epoch mismatch want=%d", expectedEpoch))
	}
	switch expectedScheduler {
	case "eventum":
		if _, evHeld := r.eventumScopeLease(swarmID); !evHeld {
			if _, legHeld := r.legacyScopeLease(swarmID); legHeld {
				return reject("instance retired from legacy lease for this scope")
			}
		}
		if !r.wakeBridge.admitScope(swarmID, st.OwnerID, st.SchedulerEpoch) {
			return reject("owner or epoch not held by this instance")
		}
	case "legacy":
		if _, legHeld := r.legacyScopeLease(swarmID); !legHeld {
			if _, evHeld := r.eventumScopeLease(swarmID); evHeld {
				return reject("instance retired from eventum lease for this scope")
			}
		}
		if !r.admitLegacyScope(swarmID, st.OwnerID, st.SchedulerEpoch) {
			return reject("legacy owner or epoch not held by this instance")
		}
	}
	return st, nil
}

func (r *eventumProvenanceReconciler) verifyCallerUnboundForMissingScope(sid, targetScheduler string) error {
	_, evHeld := r.eventumScopeLease(sid)
	_, legHeld := r.legacyScopeLease(sid)
	if !evHeld && !legHeld {
		return nil
	}
	r.metrics.FencedRejections.Add(1)
	if targetScheduler == "legacy" {
		r.metrics.LegacySuppressed.Add(1)
	}
	return fmt.Errorf("%w: scope %s caller holds existing lease while durable scheduler state is absent (eventum_held=%t legacy_held=%t)",
		errProvenanceSchedulerFenced, sid, evHeld, legHeld)
}

// verifyCallerMayTransitionScope ensures an instance holding an in-memory
// per-scope lease for sid (Eventum or legacy) matches the active durable source
// (ActiveScheduler, OwnerID, SchedulerEpoch) before freezing or committing a
// transition — even when requesting a different target owner that bypasses the
// idempotent early return. Unbound instances holding neither lease for sid may
// perform controller/recovery transfers; administrative override from an
// already-bound retired instance is intentionally unsupported (use a fresh
// unbound instance).
func (r *eventumProvenanceReconciler) verifyCallerMayTransitionScope(sid string, cur provenanceSchedulerState, targetScheduler string) error {
	evLease, evHeld := r.eventumScopeLease(sid)
	legLease, legHeld := r.legacyScopeLease(sid)
	if !evHeld && !legHeld {
		return nil
	}
	switch cur.ActiveScheduler {
	case "eventum":
		if evHeld && evLease.ownerID == cur.OwnerID && evLease.epoch == cur.SchedulerEpoch {
			return nil
		}
	case "legacy":
		if legHeld && legLease.ownerID == cur.OwnerID && legLease.epoch == cur.SchedulerEpoch {
			return nil
		}
	}
	r.metrics.FencedRejections.Add(1)
	if targetScheduler == "legacy" {
		r.metrics.LegacySuppressed.Add(1)
	}
	return fmt.Errorf("%w: scope %s caller holds stale lease for active=%s owner=%s epoch=%d (eventum_held=%t legacy_held=%t)",
		errProvenanceSchedulerFenced, sid, cur.ActiveScheduler, cur.OwnerID, cur.SchedulerEpoch, evHeld, legHeld)
}

func (r *eventumProvenanceReconciler) dispatchProvenanceReconcile(ctx context.Context, sid string) (provenanceReconcileReport, error) {
	if r.mode == eventumProvenanceModeEventumScheduler && r.wakeBridge != nil && r.wakeBridge.hostStore != nil {
		defaultOwner, defaultID := r.defaultSchedulerOwner()
		st, err := r.wakeBridge.hostStore.EnsureSchedulerState(ctx, sid, defaultOwner, defaultID)
		if err != nil {
			return provenanceReconcileReport{}, err
		}
		if st.AdmissionFrozen {
			r.metrics.FencedRejections.Add(1)
			return provenanceReconcileReport{}, fmt.Errorf("%w: scope %s admission frozen", errProvenanceSchedulerFenced, sid)
		}
		if st.ActiveScheduler == "eventum" {
			return r.ReconcileViaScheduler(ctx, sid)
		}
	}
	return r.ReconcileLegacySwarm(ctx, sid)
}

// ReconcileLegacySwarm executes the legacy single-sweep provenance pass for
// swarmID and fails closed when the scope is owned by Eventum's WakePort scheduler.
func (r *eventumProvenanceReconciler) ReconcileLegacySwarm(ctx context.Context, swarmID string) (provenanceReconcileReport, error) {
	if r == nil || r.applier == nil || r.observer == nil || r.store == nil {
		return provenanceReconcileReport{}, fmt.Errorf("eventum provenance reconciler unavailable")
	}
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return provenanceReconcileReport{}, fmt.Errorf("swarm_id must not be empty")
	}
	r.reconcileMu.Lock()
	defer r.reconcileMu.Unlock()
	st, err := r.verifyActiveScheduler(ctx, sid, "legacy", 0)
	if err != nil {
		return provenanceReconcileReport{}, err
	}
	if r.swarmMgr == nil {
		return provenanceReconcileReport{SwarmID: sid}, nil
	}
	var epoch uint64
	if r.wakeBridge != nil && r.wakeBridge.hostStore != nil {
		epoch = st.SchedulerEpoch
	}
	res, err := r.reconcileSwarmDomainLocked(ctx, sid, "legacy", epoch, false)
	return res.Report, err
}

func (r *eventumProvenanceReconciler) reconcileSwarmDomainForWake(ctx context.Context, swarmID string, expectedEpoch uint64) (provenanceConsumeResult, error) {
	r.reconcileMu.Lock()
	defer r.reconcileMu.Unlock()
	if r.swarmMgr == nil {
		return provenanceConsumeResult{Report: provenanceReconcileReport{SwarmID: swarmID}}, nil
	}
	return r.reconcileSwarmDomainLocked(ctx, swarmID, "eventum", expectedEpoch, true)
}

// ReconcileViaScheduler dispatches one bounded WakePort provenance pass for
// swarmID when Eventum owns the scope (failing closed if legacy owns it or if
// this instance does not hold the active durable per-scope owner/epoch).
func (r *eventumProvenanceReconciler) ReconcileViaScheduler(ctx context.Context, swarmID string) (provenanceReconcileReport, error) {
	if r == nil || r.wakeBridge == nil {
		return provenanceReconcileReport{}, fmt.Errorf("eventum provenance scheduler bridge unavailable")
	}
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return provenanceReconcileReport{}, fmt.Errorf("swarm_id must not be empty")
	}
	r.wakeBridge.mu.Lock()
	defer r.wakeBridge.mu.Unlock()
	st, err := r.verifyActiveScheduler(ctx, sid, "eventum", 0)
	if err != nil {
		return provenanceReconcileReport{}, err
	}
	out, err := r.wakeBridge.reconcileViaWakePortLocked(ctx, sid, st.OwnerID, st.SchedulerEpoch, true)
	return out.Report, err
}

func (r *eventumProvenanceReconciler) recoverUnresolvedIntents(ctx context.Context, sid string, expectedEpoch uint64) (provenanceReconcileReport, error) {
	r.reconcileMu.Lock()
	defer r.reconcileMu.Unlock()
	if expectedEpoch > 0 {
		if _, err := r.verifyActiveScheduler(ctx, sid, "eventum", expectedEpoch); err != nil {
			return provenanceReconcileReport{}, err
		}
	}
	rep := provenanceReconcileReport{SwarmID: sid}
	if r.swarmMgr == nil || r.applier == nil {
		return rep, nil
	}
	target, ok := r.swarmMgr.ProvenanceGraphTarget(sid)
	if !ok {
		return rep, nil
	}
	if _, statErr := os.Lstat(target.GraphPath); os.IsNotExist(statErr) {
		return rep, nil
	}
	graphID := sanitizeProvenanceGraphID(sid)
	r.recordGraphSwarmMapping(graphID, sid)
	ref := contract.GraphRef{
		Namespace:    r.namespace,
		GraphID:      graphID,
		Epoch:        1,
		StorageAlias: "vestigium",
		ResolvedPath: target.GraphPath,
	}
	lock, err := r.applier.AcquireSchedulerLock(ctx, target.GraphPath)
	if err != nil {
		return rep, err
	}
	defer func() { _ = lock.Release() }()
	if expectedEpoch > 0 {
		if _, err := r.verifyActiveScheduler(ctx, sid, "eventum", expectedEpoch); err != nil {
			return rep, err
		}
	}
	outcomes, recErr := r.applier.Recover(ctx, ref, evapply.RecoveryOptions{
		Now:                 r.clock.Now().UTC(),
		ExpectedEpoch:       ref.Epoch,
		CurrentPolicyDigest: r.policyDigest,
	})
	for _, ro := range outcomes {
		switch ro.Outcome.Status {
		case contract.ApplyApplied:
			rep.RecoveredApplied++
		case contract.ApplyPostimageObserved:
			rep.RecoveredPostimage++
		case contract.ApplySuperseded, contract.ApplyObsolete:
			rep.Superseded++
		case contract.ApplyQuarantined:
			rep.Quarantined++
		case contract.ApplyUnknown:
			rep.Unknown++
		}
	}
	return rep, recErr
}

func (r *eventumProvenanceReconciler) boundedRecoveryOne(ctx context.Context, swarmID string) {
	if r == nil || r.wakeBridge == nil {
		return
	}
	reqCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	st, err := r.verifyActiveScheduler(reqCtx, swarmID, "eventum", 0)
	if err != nil {
		if ctx.Err() == nil && !errors.Is(err, errProvenanceSchedulerFenced) {
			log.Printf("[dag-runner] eventum_provenance_recovery_owner swarm=%s err=%v", swarmID, err)
		}
		return
	}
	r.metrics.BoundedRecoveryChecks.Add(1)

	if _, err := r.wakeBridge.RecoverPendingAckForSwarm(reqCtx, swarmID); err != nil {
		if ctx.Err() == nil && !errors.Is(err, errProvenanceSchedulerFenced) {
			log.Printf("[dag-runner] eventum_provenance_recovery_ack swarm=%s err=%v", swarmID, err)
		}
		return
	}
	if r.store != nil {
		if unresolved, uErr := r.store.UnresolvedApplyIntentCount(reqCtx, r.namespace, sanitizeProvenanceGraphID(swarmID)); uErr == nil && unresolved > 0 {
			scope := r.wakeBridge.consumerScope(swarmID)
			ws, found, _ := r.wakeBridge.wakePort.LookupScopedWake(reqCtx, scope)
			if !found || (ws.PendingFacts == 0 && !ws.WakeActive && !ws.Dirty && ws.HighestFactSeq <= ws.AckedThroughSeq) {
				if _, recErr := r.recoverUnresolvedIntents(reqCtx, swarmID, st.SchedulerEpoch); recErr != nil && ctx.Err() == nil && !errors.Is(recErr, errProvenanceSchedulerFenced) {
					log.Printf("[dag-runner] eventum_provenance_recovery_intent swarm=%s err=%v", swarmID, recErr)
					return
				}
			}
		}
	}
	if _, ran, err := r.wakeBridge.BoundedRecoveryCheck(reqCtx, swarmID); err != nil {
		if ctx.Err() == nil && !errors.Is(err, errProvenanceSchedulerFenced) && !strings.Contains(err.Error(), "not found") {
			log.Printf("[dag-runner] eventum_provenance_recovery swarm=%s err=%v", swarmID, err)
		}
	} else if ran && r.shadow != nil {
		r.logShadowParity(ctx, swarmID)
	}
}

func (r *eventumProvenanceReconciler) acquireGraphSchedulerLock(ctx context.Context, graphPath string) (contract.SchedulerLock, error) {
	if r == nil || r.applier == nil {
		return nil, fmt.Errorf("eventum provenance applier unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	const pollInterval = 2 * time.Millisecond
	var (
		timer        *time.Timer
		lastLockHeld error
	)
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	busyErr := func(fallback error) error {
		ctxErr := ctx.Err()
		if ctxErr == nil {
			ctxErr = fallback
		}
		return fmt.Errorf("provenance scheduler lock busy (%s): %w (%w)", graphPath, lastLockHeld, ctxErr)
	}
	for {
		if lastLockHeld != nil && ctx.Err() != nil {
			return nil, busyErr(nil)
		}
		lock, err := r.applier.AcquireSchedulerLock(ctx, graphPath)
		if err == nil {
			return lock, nil
		}
		if !contract.IsReason(err, contract.ReasonLockHeld) {
			if lastLockHeld != nil && (ctx.Err() != nil || contract.IsReason(err, contract.ReasonCancelled)) {
				return nil, busyErr(err)
			}
			return lock, err
		}
		lastLockHeld = err
		if ctx.Err() != nil {
			return nil, busyErr(err)
		}
		if timer == nil {
			timer = time.NewTimer(pollInterval)
		} else {
			timer.Reset(pollInterval)
		}
		select {
		case <-ctx.Done():
			return nil, busyErr(err)
		case <-timer.C:
		}
	}
}

// acquireScopeSchedulerLock quiesces any cross-instance pass on swarmID by
// acquiring the shared `<graph>.recheck.lock` when the graph file exists.
// Lock order: wakeBridge.mu < reconcileMu < graph.recheck.lock < hostStore.mu.
func (r *eventumProvenanceReconciler) acquireScopeSchedulerLock(ctx context.Context, sid string) (contract.SchedulerLock, error) {
	if r == nil || r.swarmMgr == nil {
		return nil, nil
	}
	target, ok := r.swarmMgr.ProvenanceGraphTarget(sid)
	if !ok || strings.TrimSpace(target.GraphPath) == "" {
		return nil, nil
	}
	if _, statErr := os.Lstat(target.GraphPath); errors.Is(statErr, os.ErrNotExist) {
		return nil, nil
	} else if statErr != nil {
		return nil, statErr
	}
	lock, err := r.acquireGraphSchedulerLock(ctx, target.GraphPath)
	if contract.IsReason(err, contract.ReasonGraphMissing) {
		return nil, nil
	}
	return lock, err
}

func (r *eventumProvenanceReconciler) certifyProvenanceBaselineCleanLocked(ctx context.Context, sid string, heldLock *contract.SchedulerLock) (stateDigest contract.Digest, hasState, clean, hasUnresolved bool, nextExpiryAt string, err error) {
	if r == nil || r.swarmMgr == nil {
		return "", false, false, false, "", nil
	}
	target, ok := r.swarmMgr.ProvenanceGraphTarget(sid)
	if !ok {
		return "", false, false, false, "", nil
	}
	graphID := sanitizeProvenanceGraphID(sid)
	unresolved := 0
	if r.store != nil {
		unresolved, err = r.store.UnresolvedApplyIntentCount(ctx, r.namespace, graphID)
		if err != nil {
			return "", false, false, false, "", err
		}
		hasUnresolved = unresolved > 0
	}
	if strings.TrimSpace(target.GraphPath) == "" {
		sd, _, hs, dErr := computeProvenanceStateDigestFromGraph(false, "", target)
		return sd, hs, false, hasUnresolved, "", dErr
	}
	if _, statErr := os.Lstat(target.GraphPath); errors.Is(statErr, os.ErrNotExist) {
		sd, _, hs, dErr := computeProvenanceStateDigestFromGraph(false, "", target)
		if dErr != nil {
			return "", false, false, hasUnresolved, "", dErr
		}
		if hasUnresolved {
			return sd, hs, false, true, "", nil
		}
		if r.store != nil {
			prevObs, oErr := r.store.ListObservations(ctx, r.namespace, graphID, 1)
			if oErr != nil {
				return "", false, false, false, "", oErr
			}
			if len(prevObs) > 0 {
				return sd, hs, false, true, "", nil
			}
		}
		return sd, hs, true, false, "", nil
	}
	if heldLock == nil || *heldLock == nil {
		lock, lErr := r.acquireGraphSchedulerLock(ctx, target.GraphPath)
		if lErr != nil {
			return "", false, false, hasUnresolved, "", fmt.Errorf("acquire provenance lock for handoff baseline (%s): %w", target.GraphPath, lErr)
		}
		if heldLock != nil {
			*heldLock = lock
		} else {
			defer func() { _ = lock.Release() }()
		}
	}

	raw, graphSHA, present, err := readRegularFileBytesNoFollow(target.GraphPath)
	if err != nil {
		return "", false, false, hasUnresolved, "", err
	}
	sd, _, hs, err := computeProvenanceStateDigestFromGraph(present, graphSHA, target)
	if err != nil {
		return "", false, false, hasUnresolved, "", err
	}
	if !present || !hs || hasUnresolved {
		return sd, hs, false, hasUnresolved, "", nil
	}
	vg, err := vestigium.UnmarshalJSONGraph(raw)
	if err != nil {
		return sd, hs, false, false, "", nil
	}
	ref := contract.GraphRef{
		Namespace:    r.namespace,
		GraphID:      graphID,
		Epoch:        1,
		StorageAlias: "vestigium",
		ResolvedPath: target.GraphPath,
	}
	now := r.clock.Now().UTC()
	snap, err := evobserve.ObserveGraph(vg, ref, now, defaultProvenanceClaimCapabilities())
	if err != nil {
		return sd, hs, false, false, "", nil
	}
	repro, err := evobserve.BuildReproPlan(vg, now, vestigium.ReproPlanOptions{})
	if err != nil {
		return sd, hs, false, false, "", nil
	}
	if len(snap.Queue) > 0 || repro.AffectedCount > 0 {
		return sd, hs, false, false, "", nil
	}
	for _, cv := range snap.Claims {
		if cv.Stale || cv.Expired || cv.Revoked {
			return sd, hs, false, false, "", nil
		}
	}
	if r.store != nil {
		prevObs, oErr := r.store.ListObservations(ctx, r.namespace, graphID, 1)
		if oErr != nil {
			return "", false, false, false, "", oErr
		}
		for cid, prev := range prevObs {
			cur, exists := snap.Claims[cid]
			if !exists || cur.Revision < prev.Revision || (cur.Revision == prev.Revision && cur.EvidenceSHA256 != prev.EvidenceSHA256) {
				return sd, hs, false, false, "", nil
			}
		}
	}
	nextExp := ""
	if snap.EarliestExpiry != nil {
		nextExp = snap.EarliestExpiry.UTC().Format(time.RFC3339Nano)
	}
	return sd, true, true, false, nextExp, nil
}

// SchedulerHandoffToEventum enforces single active scheduler per scope:
//  1. Freeze previous scheduler admission cleanly via epoch CAS.
//  2. Quiesce any in-flight WakePort or legacy pass (b.mu -> reconcileMu).
//  3. Fence previous owner in WakePort using epoch-bound next writer ID.
//  4. Certify the exact graph snapshot clean at now (no stale/expired/revoked
//     claims, no unresolved intents, no rollback) — seeding last_observed_head_digest
//     and next_expiry_at ONLY when certified clean, otherwise recording durable
//     initial_reconcile_needed = 1 atomically with the handoff commit.
//  5. Bind this instance's per-scope lease without mutating a bridge-global writer.
func (r *eventumProvenanceReconciler) SchedulerHandoffToEventum(ctx context.Context, swarmID, newOwnerID string) (provenanceSchedulerState, error) {
	if r == nil || r.wakeBridge == nil || r.wakeBridge.hostStore == nil {
		return provenanceSchedulerState{}, fmt.Errorf("eventum provenance scheduler bridge unavailable")
	}
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return provenanceSchedulerState{}, fmt.Errorf("empty swarm_id")
	}
	targetOwner := strings.TrimSpace(newOwnerID)
	if targetOwner == "" {
		targetOwner = r.wakeBridge.defaultWriterID
	}

	cur, found, err := r.wakeBridge.hostStore.GetSchedulerState(ctx, sid)
	if err != nil {
		return provenanceSchedulerState{}, err
	}
	if !found {
		if err := r.verifyCallerUnboundForMissingScope(sid, "eventum"); err != nil {
			return provenanceSchedulerState{}, err
		}
		cur, err = r.wakeBridge.hostStore.EnsureSchedulerState(ctx, sid, "legacy", r.legacyOwnerOrDefault())
		if err != nil {
			return provenanceSchedulerState{}, err
		}
	}
	if err := r.verifyCallerMayTransitionScope(sid, cur, "eventum"); err != nil {
		return cur, err
	}
	if cur.ActiveScheduler == "eventum" && !cur.AdmissionFrozen && cur.OwnerID == targetOwner {
		if !r.wakeBridge.admitScope(sid, cur.OwnerID, cur.SchedulerEpoch) {
			r.metrics.FencedRejections.Add(1)
			return cur, fmt.Errorf("%w: scope %s already owned by %s at epoch %d (instance retired)",
				errProvenanceSchedulerFenced, sid, cur.OwnerID, cur.SchedulerEpoch)
		}
		return cur, nil
	}
	if !cur.AdmissionFrozen {
		if _, err := r.wakeBridge.hostStore.FreezeSchedulerAdmission(ctx, sid, cur.ActiveScheduler, cur.SchedulerEpoch); err != nil {
			return provenanceSchedulerState{}, err
		}
	}
	expectedScheduler := cur.ActiveScheduler
	expectedEpoch := cur.SchedulerEpoch

	var (
		st           provenanceSchedulerState
		needsInitial bool
		prevOwner    string
		prevEpoch    uint64
		handoffErr   error
	)
	func() {
		r.wakeBridge.mu.Lock()
		defer r.wakeBridge.mu.Unlock()
		r.reconcileMu.Lock()
		defer r.reconcileMu.Unlock()
		var graphLock contract.SchedulerLock
		defer func() {
			if graphLock != nil {
				_ = graphLock.Release()
			}
		}()
		graphLock, handoffErr = r.acquireScopeSchedulerLock(ctx, sid)
		if handoffErr != nil {
			handoffErr = fmt.Errorf("quiesce provenance scheduler lock for handoff (%s): %w", sid, handoffErr)
			return
		}

		fresh, found, gErr := r.wakeBridge.hostStore.GetSchedulerState(ctx, sid)
		if gErr != nil {
			handoffErr = gErr
			return
		}
		if !found || !fresh.AdmissionFrozen || fresh.ActiveScheduler != expectedScheduler || fresh.SchedulerEpoch != expectedEpoch {
			handoffErr = fmt.Errorf("%w: scope %s scheduler state changed during handoff", errProvenanceSchedulerFenced, sid)
			return
		}
		if vErr := r.verifyCallerMayTransitionScope(sid, fresh, "eventum"); vErr != nil {
			handoffErr = vErr
			return
		}
		prevOwner = fresh.OwnerID
		prevEpoch = fresh.SchedulerEpoch

		stateDigest, hasState, clean, hasUnresolved, nextExpiryAt, cErr := r.certifyProvenanceBaselineCleanLocked(ctx, sid, &graphLock)
		if cErr != nil {
			handoffErr = cErr
			return
		}
		cScope := r.wakeBridge.consumerScope(sid)
		cScopeKey, eErr := cScope.Encode()
		if eErr != nil {
			handoffErr = eErr
			return
		}
		ws, _, lErr := r.wakeBridge.wakePort.LookupScopedWake(ctx, cScope)
		if lErr != nil {
			handoffErr = lErr
			return
		}
		nextEpoch := fresh.SchedulerEpoch + 1
		if ws.ActiveGeneration > 0 {
			nextWriterID := scopedEpochWriterID(targetOwner, nextEpoch)
			if _, fErr := r.wakeBridge.wakePort.FenceScopedWriter(ctx, cScope, ws.ActiveGeneration, nextWriterID); fErr != nil {
				handoffErr = fmt.Errorf("fence provenance scoped writer at handoff: %w", fErr)
				return
			}
		}
		ing, _, iErr := r.wakeBridge.hostStore.GetIngress(ctx, sid)
		if iErr != nil {
			handoffErr = iErr
			return
		}
		baseline := &provenanceHandoffBaseline{
			ScopeKey:               cScopeKey,
			StateDigest:            string(stateDigest),
			HasState:               hasState,
			CertifiedClean:         clean,
			InitialReconcileNeeded: !clean && (hasState || hasUnresolved),
			NextExpiryAt:           nextExpiryAt,
		}
		needsInitial = baseline.InitialReconcileNeeded
		st, handoffErr = r.wakeBridge.hostStore.CommitSchedulerHandoff(
			ctx, sid, "eventum", targetOwner, fresh.OwnerID, fresh.SchedulerEpoch, string(stateDigest), ing.SubmittedSeq, ws.ActiveGeneration, baseline,
		)
		if handoffErr != nil {
			return
		}
		r.wakeBridge.bindScopeAfterHandoff(sid, st.OwnerID, st.SchedulerEpoch)
	}()
	if handoffErr != nil {
		return provenanceSchedulerState{}, handoffErr
	}
	r.signalExpiryTimer()
	if needsInitial && r.wakeBridge.ownsScopeReadOnly(sid, st.OwnerID, st.SchedulerEpoch) && r.isStarted() {
		r.NotifySwarm(sid)
	}
	r.metrics.HandoffsCompleted.Add(1)
	log.Printf("[dag-runner] eventum_provenance_handoff swarm=%s from=%s(epoch=%d) to=%s(epoch=%d) seq=%d certified_clean=%t",
		sid, prevOwner, prevEpoch, st.OwnerID, st.SchedulerEpoch, st.HandoffSeq, !needsInitial)
	return st, nil
}

// RollbackToLegacy freezes the active Eventum provenance scheduler for swarmID,
// fences the retired epoch-bound Eventum writer in WakePort, captures durable
// cursor state, and restores active_scheduler = "legacy".
func (r *eventumProvenanceReconciler) RollbackToLegacy(ctx context.Context, swarmID, legacyOwnerID string) (provenanceSchedulerState, error) {
	if r == nil || r.wakeBridge == nil || r.wakeBridge.hostStore == nil {
		return provenanceSchedulerState{}, fmt.Errorf("eventum provenance scheduler bridge unavailable")
	}
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return provenanceSchedulerState{}, fmt.Errorf("empty swarm_id")
	}
	targetLegacyOwner := strings.TrimSpace(legacyOwnerID)
	if targetLegacyOwner == "" {
		targetLegacyOwner = r.legacyOwnerOrDefault()
	}

	cur, found, err := r.wakeBridge.hostStore.GetSchedulerState(ctx, sid)
	if err != nil {
		return provenanceSchedulerState{}, err
	}
	if !found {
		if err := r.verifyCallerUnboundForMissingScope(sid, "legacy"); err != nil {
			return provenanceSchedulerState{}, err
		}
		st, err := r.wakeBridge.hostStore.EnsureSchedulerState(ctx, sid, "legacy", targetLegacyOwner)
		if err != nil {
			return provenanceSchedulerState{}, err
		}
		if st.ActiveScheduler == "legacy" && !st.AdmissionFrozen && st.OwnerID == targetLegacyOwner {
			r.bindLegacyScopeAfterRollback(sid, st.OwnerID, st.SchedulerEpoch)
			return st, nil
		}
		cur = st
	}
	if err := r.verifyCallerMayTransitionScope(sid, cur, "legacy"); err != nil {
		return cur, err
	}
	if cur.ActiveScheduler == "legacy" && !cur.AdmissionFrozen && cur.OwnerID == targetLegacyOwner {
		if !r.admitLegacyScope(sid, cur.OwnerID, cur.SchedulerEpoch) {
			r.metrics.FencedRejections.Add(1)
			r.metrics.LegacySuppressed.Add(1)
			return cur, fmt.Errorf("%w: scope %s already legacy-owned by %s at epoch %d (instance retired)",
				errProvenanceSchedulerFenced, sid, cur.OwnerID, cur.SchedulerEpoch)
		}
		return cur, nil
	}
	if !cur.AdmissionFrozen {
		if _, err := r.wakeBridge.hostStore.FreezeSchedulerAdmission(ctx, sid, cur.ActiveScheduler, cur.SchedulerEpoch); err != nil {
			return provenanceSchedulerState{}, err
		}
	}
	expectedScheduler := cur.ActiveScheduler
	expectedEpoch := cur.SchedulerEpoch

	r.wakeBridge.mu.Lock()
	defer r.wakeBridge.mu.Unlock()
	r.reconcileMu.Lock()
	defer r.reconcileMu.Unlock()
	graphLock, err := r.acquireScopeSchedulerLock(ctx, sid)
	if err != nil {
		return provenanceSchedulerState{}, fmt.Errorf("quiesce provenance scheduler lock for rollback (%s): %w", sid, err)
	}
	if graphLock != nil {
		defer func() { _ = graphLock.Release() }()
	}

	fresh, found, err := r.wakeBridge.hostStore.GetSchedulerState(ctx, sid)
	if err != nil {
		return provenanceSchedulerState{}, err
	}
	if !found || !fresh.AdmissionFrozen || fresh.ActiveScheduler != expectedScheduler || fresh.SchedulerEpoch != expectedEpoch {
		return provenanceSchedulerState{}, fmt.Errorf("%w: scope %s scheduler state changed during rollback", errProvenanceSchedulerFenced, sid)
	}
	if err := r.verifyCallerMayTransitionScope(sid, fresh, "legacy"); err != nil {
		return fresh, err
	}
	stateDigest, _, _, _, _ := r.provenanceStateDigestForSwarm(sid)
	cScope := r.wakeBridge.consumerScope(sid)
	ws, _, err := r.wakeBridge.wakePort.LookupScopedWake(ctx, cScope)
	if err != nil {
		return provenanceSchedulerState{}, err
	}
	if ws.ActiveGeneration > 0 {
		fencedID := fencedEpochWriterID(fresh.OwnerID, fresh.SchedulerEpoch)
		if _, err := r.wakeBridge.wakePort.FenceScopedWriter(ctx, cScope, ws.ActiveGeneration, fencedID); err != nil {
			return provenanceSchedulerState{}, fmt.Errorf("fence retired provenance Eventum writer on rollback: %w", err)
		}
	}
	ing, _, _ := r.wakeBridge.hostStore.GetIngress(ctx, sid)
	st, err := r.wakeBridge.hostStore.CommitSchedulerHandoff(
		ctx, sid, "legacy", targetLegacyOwner, fresh.OwnerID, fresh.SchedulerEpoch, string(stateDigest), ing.SubmittedSeq, ws.ActiveGeneration, nil,
	)
	if err != nil {
		return provenanceSchedulerState{}, err
	}
	r.bindLegacyScopeAfterRollback(sid, st.OwnerID, st.SchedulerEpoch)
	r.signalExpiryTimer()
	r.metrics.RollbacksCompleted.Add(1)
	return st, nil
}

func (r *eventumProvenanceReconciler) isStarted() bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.started && !r.stopped
}

func (r *eventumProvenanceReconciler) enqueueDurablePendingWork(ctx context.Context) {
	if r == nil || r.wakeBridge == nil || r.wakeBridge.hostStore == nil || r.mode != eventumProvenanceModeEventumScheduler {
		return
	}
	entries, err := r.wakeBridge.hostStore.ListEventumIngressSchedule(ctx)
	if err != nil {
		return
	}
	now := r.clock.Now().UTC()
	for _, e := range entries {
		if !r.wakeBridge.ownsScopeReadOnly(e.SwarmID, e.OwnerID, e.SchedulerEpoch) {
			continue
		}
		due := e.InitialReconcileNeeded || e.HasPendingEvent || e.WakeNeeded
		if !due && e.NextExpiryAt != "" {
			if exp, pErr := time.Parse(time.RFC3339Nano, e.NextExpiryAt); pErr != nil || !now.Before(exp.UTC()) {
				due = true
			}
		}
		if due {
			r.NotifySwarm(e.SwarmID)
		}
	}
}

func (r *eventumProvenanceReconciler) signalExpiryTimer() {
	if r == nil || !r.useWallExpiryTimer || r.expiryWakeCh == nil {
		return
	}
	select {
	case r.expiryWakeCh <- struct{}{}:
	default:
	}
}

func (r *eventumProvenanceReconciler) runExpiryTimer(ctx context.Context, done chan struct{}) {
	defer close(done)
	var timer *time.Timer
	stopTimer := func() {
		if timer != nil {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer = nil
		}
	}
	defer stopTimer()
	for {
		stopTimer()
		var (
			waitCh   <-chan time.Time
			earliest time.Time
			anyDue   bool
		)
		if r.wakeBridge != nil && r.wakeBridge.hostStore != nil {
			if entries, err := r.wakeBridge.hostStore.ListEventumIngressSchedule(ctx); err == nil {
				now := r.clock.Now().UTC()
				for _, e := range entries {
					if e.NextExpiryAt == "" || !r.wakeBridge.ownsScopeReadOnly(e.SwarmID, e.OwnerID, e.SchedulerEpoch) {
						continue
					}
					exp, pErr := time.Parse(time.RFC3339Nano, e.NextExpiryAt)
					if pErr != nil || !now.Before(exp.UTC()) {
						anyDue = true
						r.NotifySwarm(e.SwarmID)
						continue
					}
					if earliest.IsZero() || exp.Before(earliest) {
						earliest = exp
					}
				}
				if !earliest.IsZero() {
					delay := earliest.Sub(now)
					if delay <= 0 {
						delay = time.Millisecond
					}
					timer = time.NewTimer(delay)
					waitCh = timer.C
				} else if anyDue {
					timer = time.NewTimer(r.sweepInterval)
					waitCh = timer.C
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-r.expiryWakeCh:
		case <-waitCh:
		}
	}
}

func (r *eventumProvenanceReconciler) ReconcileShadow(ctx context.Context, swarmID string) (eventumProvenanceConsumeOutcome, eventumProvenanceParityReport, error) {
	if r == nil || r.shadow == nil {
		return eventumProvenanceConsumeOutcome{}, eventumProvenanceParityReport{}, fmt.Errorf("eventum provenance shadow runner unavailable")
	}
	outcome, err := r.shadow.bridge.ReconcileViaWakePort(ctx, swarmID)
	if err != nil {
		return outcome, eventumProvenanceParityReport{}, err
	}
	r.reconcileMu.Lock()
	defer r.reconcileMu.Unlock()
	parity, err := CompareProvenanceStores(ctx, r.store, r.shadow.store, r.namespace, swarmID, r.metrics)
	return outcome, parity, err
}

func (r *eventumProvenanceReconciler) logShadowParity(ctx context.Context, swarmID string) {
	if r == nil || r.shadow == nil {
		return
	}
	reqCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	outcome, parity, err := r.ReconcileShadow(reqCtx, swarmID)
	if err != nil {
		log.Printf("[dag-runner] eventum_provenance_shadow swarm=%s err=%v", swarmID, err)
		return
	}
	if !parity.Matched || outcome.PagesRead > 0 {
		b, _ := json.Marshal(parity)
		log.Printf("[dag-runner] eventum_provenance_shadow swarm=%s matched=%t pages=%d recs=%d parity=%s",
			swarmID, parity.Matched, outcome.PagesRead, outcome.RecordsRead, string(b))
	}
}

func (r *eventumProvenanceReconciler) RecoverPendingAcks(ctx context.Context) (int, error) {
	if r == nil || r.wakeBridge == nil {
		return 0, nil
	}
	return r.wakeBridge.RecoverPendingAcks(ctx)
}

func (r *eventumProvenanceReconciler) MetricsSnapshot() eventumProvenanceMetricsSnapshot {
	if r == nil || r.metrics == nil {
		return eventumProvenanceMetricsSnapshot{}
	}
	return r.metrics.Snapshot()
}

func (r *eventumProvenanceReconciler) recordGraphSwarmMapping(graphID, swarmID string) {
	if r == nil || graphID == "" || swarmID == "" {
		return
	}
	r.mu.Lock()
	if r.graphIDToSwarmID == nil {
		r.graphIDToSwarmID = make(map[string]string)
	}
	r.graphIDToSwarmID[graphID] = swarmID
	r.mu.Unlock()
}

func (r *eventumProvenanceReconciler) resolveSwarmIDForGraph(graphID string) string {
	if r == nil {
		return graphID
	}
	r.mu.Lock()
	sid := r.graphIDToSwarmID[graphID]
	r.mu.Unlock()
	if sid != "" {
		return sid
	}
	return graphID
}
