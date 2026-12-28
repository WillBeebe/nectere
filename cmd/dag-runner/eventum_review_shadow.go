package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/reviewwatch"
)

// shadowReadOnlyReviewPort wraps a ReviewPort for shadow mode so Eventum sees
// LiveReviewCapabilities(..., repairEnabled=false) (CanRepair() == false, ShadowModeOnly == true)
// and any actuator attempt (RepairPendingSlot) fails closed while incrementing ShadowActuatorAttempts.
type shadowReadOnlyReviewPort struct {
	inner   evnectere.ReviewPort
	metrics *eventumReviewMetrics
}

func newShadowReadOnlyReviewPort(inner evnectere.ReviewPort, metrics *eventumReviewMetrics) *shadowReadOnlyReviewPort {
	return &shadowReadOnlyReviewPort{inner: inner, metrics: metrics}
}

func (s *shadowReadOnlyReviewPort) ReviewCapabilities(ctx context.Context) (evnectere.ReviewPortCapabilities, error) {
	caps, err := s.inner.ReviewCapabilities(ctx)
	if err != nil {
		return evnectere.ReviewPortCapabilities{}, err
	}
	shadowCaps := evnectere.LiveReviewCapabilities(caps.Version, false)
	if caps.Adapter != "" {
		shadowCaps.Adapter = caps.Adapter
	}
	shadowCaps.RequiresAuth = caps.RequiresAuth
	shadowCaps.MaxBatchSize = caps.MaxBatchSize
	shadowCaps.LookupByEffectKey = caps.LookupByEffectKey
	shadowCaps.ObserveReviews = caps.ObserveReviews
	shadowCaps.SnapshotReviews = caps.SnapshotReviews
	// Enforce strict no-actuator shadow guarantees regardless of upstream capability flags.
	shadowCaps.ConditionalRepair = false
	shadowCaps.ShadowModeOnly = true
	return shadowCaps, nil
}

func (s *shadowReadOnlyReviewPort) ObserveReviews(ctx context.Context, scope evnectere.ReviewScope, afterCursor evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, error) {
	if s.metrics != nil {
		s.metrics.ShadowObserveCalls.Add(1)
	}
	return s.inner.ObserveReviews(ctx, scope, afterCursor)
}

func (s *shadowReadOnlyReviewPort) SnapshotReviews(ctx context.Context, scope evnectere.ReviewScope) (evnectere.ReviewSnapshot, error) {
	if s.metrics != nil {
		s.metrics.ShadowSnapshotCalls.Add(1)
	}
	return s.inner.SnapshotReviews(ctx, scope)
}

func (s *shadowReadOnlyReviewPort) RepairPendingSlot(_ context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
	if s.metrics != nil {
		s.metrics.ShadowActuatorAttempts.Add(1)
	}
	return evnectere.RepairPendingSlotResult{}, fmt.Errorf(
		"shadow mode actuator forbidden: RepairPendingSlot refused for %s/%s",
		req.Subject.SwarmID, req.Slot.SlotID,
	)
}

func (s *shadowReadOnlyReviewPort) LookupRepair(ctx context.Context, scope evnectere.ReviewScope, effectKey, expectedCanonicalDigest string) (evnectere.RepairLookupResult, error) {
	if s.metrics != nil {
		s.metrics.ShadowLookupCalls.Add(1)
	}
	return s.inner.LookupRepair(ctx, scope, effectKey, expectedCanonicalDigest)
}

// eventumReviewParityReport captures side-by-side comparison of the legacy
// 15-second sweep store against the separate shadow WakePort consumer store.
type eventumReviewParityReport struct {
	SwarmID              string   `json:"swarm_id"`
	Matched              bool     `json:"matched"`
	LegacyCursor         string   `json:"legacy_cursor"`
	ShadowCursor         string   `json:"shadow_cursor"`
	RetainedHighWaterSeq uint64   `json:"retained_high_water_seq"`
	LegacyObligations    int      `json:"legacy_obligations"`
	ShadowObligations    int      `json:"shadow_obligations"`
	LegacyDecisions      int      `json:"legacy_decisions"`
	ShadowDecisions      int      `json:"shadow_decisions"`
	LegacyAttentionRows  int      `json:"legacy_attention_rows"`
	ShadowAttentionRows  int      `json:"shadow_attention_rows"`
	ShadowActuatorCalls  int64    `json:"shadow_actuator_calls"`
	Mismatches           []string `json:"mismatches,omitempty"`
}

func assignmentIdentityKey(a *evnectere.ReviewAssignment) string {
	if a == nil {
		return "none"
	}
	return fmt.Sprintf("id=%s|epoch=%d|member=%s|agent=%s|family=%s|state=%s",
		a.AssignmentID, a.Epoch, a.Reviewer.MemberName, a.Reviewer.AgentID, a.Reviewer.ModelFamily, a.State)
}

func assignmentsEquivalent(a, b *evnectere.ReviewAssignment) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	if a.AssignmentID != b.AssignmentID || a.Epoch != b.Epoch || a.Reviewer.MemberName != b.Reviewer.MemberName || a.State != b.State {
		return false
	}
	// RepairPendingSlotResult omits AgentID and ModelFamily; enforce them whenever both sides carry them.
	if a.Reviewer.AgentID != "" && b.Reviewer.AgentID != "" && a.Reviewer.AgentID != b.Reviewer.AgentID {
		return false
	}
	if a.Reviewer.ModelFamily != "" && b.Reviewer.ModelFamily != "" && a.Reviewer.ModelFamily != b.Reviewer.ModelFamily {
		return false
	}
	return true
}

func verdictSummaryList(verdicts []evnectere.ReviewVerdict) []string {
	out := make([]string, 0, len(verdicts))
	for _, v := range verdicts {
		out = append(out, fmt.Sprintf("%s:%s:epoch=%d:approve=%t:dec=%s:rev=%s",
			v.VerdictID, v.SlotID, v.Epoch, v.Approve, v.Decision, v.Reviewer.MemberName))
	}
	sort.Strings(out)
	return out
}

func normalizeDecisionSignature(d reviewwatch.DecisionRecord, shadowSide bool) string {
	// Read-only shadow mode (CanRepair()==false) records shadow_recommend_repair +
	// needs_attention + capability_missing instead of executing repair_applied + repair_pending.
	if shadowSide && d.Action == "shadow_recommend_repair" && d.State == reviewwatch.StateNeedsAttention && d.ReasonCode == contract.ReasonCapabilityMissing {
		return fmt.Sprintf("%s|repair_disposition|repair_or_shadow_recommend|att=repair_equiv|wake=%t", d.SlotKey, d.ModelWake)
	}
	if !shadowSide && (d.Action == "repair_applied" || d.Action == "repair_requested") && d.State == reviewwatch.StateRepairPending && d.ReasonCode == "" {
		return fmt.Sprintf("%s|repair_disposition|repair_or_shadow_recommend|att=repair_equiv|wake=%t", d.SlotKey, d.ModelWake)
	}
	return fmt.Sprintf("%s|%s|%s|%s|att=%t|wake=%t",
		d.SlotKey, d.Action, d.State, d.ReasonCode, d.NeedsAttention, d.ModelWake)
}

func canonicalDecisionSigsBySlot(decs []reviewwatch.DecisionRecord, shadowSide bool) []string {
	bySlot := make(map[string][]string)
	for _, d := range decs {
		bySlot[d.SlotKey] = append(bySlot[d.SlotKey], normalizeDecisionSignature(d, shadowSide))
	}
	slotKeys := make([]string, 0, len(bySlot))
	for k := range bySlot {
		slotKeys = append(slotKeys, k)
	}
	sort.Strings(slotKeys)
	out := make([]string, 0, len(decs))
	for _, k := range slotKeys {
		// Preserve exact chronological order within each slot so lost,
		// duplicated, or reordered per-slot transitions fail parity immediately.
		out = append(out, bySlot[k]...)
	}
	return out
}

func attentionRowSignature(a reviewwatch.OperatorAttentionRow) string {
	return fmt.Sprintf("%s|%s|%s|%d|%s|pin=%s|blocked=%s|next=%s",
		a.SwarmID, a.TaskName, a.SlotID, a.Epoch, a.State, a.Pins.PinnedReviewer, a.BlockedReason, a.NextSafeAction)
}

// CompareReviewStores compares legacy and separate shadow reviewwatch stores over
// the same Nectere history without allowing shadow mutations or missing divergences.
func CompareReviewStores(
	ctx context.Context,
	legacyStore *reviewwatch.SQLiteStore,
	shadowStore *reviewwatch.SQLiteStore,
	port evnectere.ReviewPort,
	scope evnectere.ReviewScope,
	metrics *eventumReviewMetrics,
) (eventumReviewParityReport, error) {
	rep := eventumReviewParityReport{
		SwarmID: scope.SwarmID,
	}
	if metrics != nil {
		metrics.ShadowComparisons.Add(1)
		rep.ShadowActuatorCalls = metrics.ShadowActuatorAttempts.Load()
		if rep.ShadowActuatorCalls > 0 {
			rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("shadow mode attempted %d forbidden RepairPendingSlot actuator call(s)", rep.ShadowActuatorCalls))
		}
	}
	if legacyStore == nil || shadowStore == nil {
		return rep, fmt.Errorf("shadow parity compare requires both legacy and shadow stores")
	}
	if legacyStore == shadowStore {
		return rep, fmt.Errorf("shadow parity compare requires distinct legacy and shadow stores")
	}

	sKey := reviewwatch.ScopeKey(scope)
	legCur, legOK, err := legacyStore.LoadCursor(ctx, sKey)
	if err != nil {
		return rep, err
	}
	shdCur, shdOK, err := shadowStore.LoadCursor(ctx, sKey)
	if err != nil {
		return rep, err
	}
	rep.LegacyCursor = string(legCur)
	rep.ShadowCursor = string(shdCur)
	if legOK != shdOK || legCur != shdCur {
		rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("cursor mismatch: legacy=(%t,%q) shadow=(%t,%q)", legOK, legCur, shdOK, shdCur))
	}

	if port != nil {
		batch, bErr := port.ObserveReviews(ctx, scope, evnectere.FormatReviewCursorSeq(0))
		if bErr == nil {
			rep.RetainedHighWaterSeq = batch.HighWaterSeq
			legSeq, _ := evnectere.ParseReviewCursorSeq(legCur)
			shdSeq, _ := evnectere.ParseReviewCursorSeq(shdCur)
			if legSeq != batch.HighWaterSeq {
				rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("legacy cursor seq %d != retained high_water_seq %d", legSeq, batch.HighWaterSeq))
			}
			if shdSeq != batch.HighWaterSeq {
				rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("shadow cursor seq %d != retained high_water_seq %d", shdSeq, batch.HighWaterSeq))
			}
		}
	}

	legObs, err := legacyStore.ListObligations(ctx, scope.SwarmID)
	if err != nil {
		return rep, err
	}
	shdObs, err := shadowStore.ListObligations(ctx, scope.SwarmID)
	if err != nil {
		return rep, err
	}
	rep.LegacyObligations = len(legObs)
	rep.ShadowObligations = len(shdObs)

	legBySlot := make(map[string]reviewwatch.ReviewObligation, len(legObs))
	for _, ob := range legObs {
		legBySlot[ob.SlotKey] = ob
	}
	shdBySlot := make(map[string]reviewwatch.ReviewObligation, len(shdObs))
	for _, ob := range shdObs {
		shdBySlot[ob.SlotKey] = ob
	}
	allSlots := make([]string, 0, len(legBySlot)+len(shdBySlot))
	seenSlot := make(map[string]bool)
	for k := range legBySlot {
		allSlots = append(allSlots, k)
		seenSlot[k] = true
	}
	for k := range shdBySlot {
		if !seenSlot[k] {
			allSlots = append(allSlots, k)
		}
	}
	sort.Strings(allSlots)

	legDecs, err := legacyStore.ListDecisionLogs(ctx, scope.SwarmID)
	if err != nil {
		return rep, err
	}
	shdDecs, err := shadowStore.ListDecisionLogs(ctx, scope.SwarmID)
	if err != nil {
		return rep, err
	}
	shadowRecommendedSlot := make(map[string]bool)
	for _, d := range shdDecs {
		if d.Action == "shadow_recommend_repair" {
			shadowRecommendedSlot[d.SlotKey] = true
		}
	}

	for _, slotKey := range allSlots {
		l, lok := legBySlot[slotKey]
		s, sok := shdBySlot[slotKey]
		if !lok {
			rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("extra shadow obligation slot %s", slotKey))
			continue
		}
		if !sok {
			rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("missing shadow obligation slot %s", slotKey))
			continue
		}
		if l.State != s.State {
			rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("slot %s state mismatch: legacy=%s shadow=%s", slotKey, l.State, s.State))
		}
		if l.Epoch != s.Epoch || l.Subject.Generation != s.Subject.Generation {
			rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("slot %s generation/epoch mismatch: legacy=(%d,%d) shadow=(%d,%d)",
				slotKey, l.Subject.Generation, l.Epoch, s.Subject.Generation, s.Epoch))
		}
		if !assignmentsEquivalent(l.CurrentAssignment, s.CurrentAssignment) {
			rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("slot %s witness assignment mismatch: legacy=%s shadow=%s",
				slotKey, assignmentIdentityKey(l.CurrentAssignment), assignmentIdentityKey(s.CurrentAssignment)))
		}
		if !slices.Equal(verdictSummaryList(l.Verdicts), verdictSummaryList(s.Verdicts)) {
			rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("slot %s verdicts mismatch", slotKey))
		}
		if len(l.FencedStaleVerdicts) != len(s.FencedStaleVerdicts) {
			rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("slot %s fenced stale verdicts mismatch: legacy=%d shadow=%d",
				slotKey, len(l.FencedStaleVerdicts), len(s.FencedStaleVerdicts)))
		}
		sBlocked := s.BlockedReason
		if l.BlockedReason == "" && sBlocked == "shadow_only_repair_recommended" && shadowRecommendedSlot[slotKey] {
			sBlocked = ""
		}
		if l.BlockedReason != sBlocked || l.PriorRejectionReason != s.PriorRejectionReason || l.SafetyHoldReason != s.SafetyHoldReason {
			rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("slot %s hold/reason mismatch: legacy=(%q,%q,%q) shadow=(%q,%q,%q)",
				slotKey, l.BlockedReason, l.PriorRejectionReason, l.SafetyHoldReason,
				s.BlockedReason, s.PriorRejectionReason, s.SafetyHoldReason))
		}
		if l.LastDecision != nil && s.LastDecision != nil {
			ld := normalizeDecisionSignature(*l.LastDecision, false)
			sd := normalizeDecisionSignature(*s.LastDecision, true)
			if ld != sd {
				rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("slot %s last decision mismatch: legacy=%s shadow=%s", slotKey, ld, sd))
			}
		} else if (l.LastDecision == nil) != (s.LastDecision == nil) {
			rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("slot %s last decision presence mismatch", slotKey))
		}
	}

	rep.LegacyDecisions = len(legDecs)
	rep.ShadowDecisions = len(shdDecs)
	legDecSigs := canonicalDecisionSigsBySlot(legDecs, false)
	shdDecSigs := canonicalDecisionSigsBySlot(shdDecs, true)
	if len(legDecSigs) != len(shdDecSigs) {
		rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("decision log count mismatch: legacy=%d shadow=%d", len(legDecSigs), len(shdDecSigs)))
	} else {
		for i := range legDecSigs {
			if legDecSigs[i] != shdDecSigs[i] {
				rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("decision log[%d] mismatch: legacy=%s shadow=%s", i, legDecSigs[i], shdDecSigs[i]))
			}
		}
	}

	legRec, err := reviewwatch.NewReconciler(reviewwatch.Config{Clock: contract.SystemClock{}, Store: legacyStore})
	if err != nil {
		return rep, err
	}
	shdRec, err := reviewwatch.NewReconciler(reviewwatch.Config{Clock: contract.SystemClock{}, Store: shadowStore})
	if err != nil {
		return rep, err
	}
	legAtt, err := legRec.OperatorAttention(ctx, scope.SwarmID)
	if err != nil {
		return rep, err
	}
	shdAtt, err := shdRec.OperatorAttention(ctx, scope.SwarmID)
	if err != nil {
		return rep, err
	}
	rep.LegacyAttentionRows = len(legAtt)
	rep.ShadowAttentionRows = len(shdAtt)
	legAttSigs := make([]string, 0, len(legAtt))
	for _, a := range legAtt {
		legAttSigs = append(legAttSigs, attentionRowSignature(a))
	}
	shdAttSigs := make([]string, 0, len(shdAtt))
	for _, a := range shdAtt {
		shdAttSigs = append(shdAttSigs, attentionRowSignature(a))
	}
	sort.Strings(legAttSigs)
	sort.Strings(shdAttSigs)
	if !slices.Equal(legAttSigs, shdAttSigs) {
		rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("attention rows mismatch: legacy=%v shadow=%v", legAttSigs, shdAttSigs))
	}

	rep.Matched = len(rep.Mismatches) == 0
	if !rep.Matched && metrics != nil {
		metrics.ShadowDisagreements.Add(1)
	}
	return rep, nil
}

// eventumReviewShadowRunner runs the disabled-by-default shadow WakePort consumer
// in an isolated SQLite store + read-only no-actuator port alongside legacy reconciliation.
type eventumReviewShadowRunner struct {
	store  *reviewwatch.SQLiteStore
	port   *shadowReadOnlyReviewPort
	bridge *eventumReviewWakeBridge
}

type eventumReviewDBRole struct {
	role string
	path string
}

type resolvedEventumDBPath struct {
	role  string
	raw   string
	abs   string
	canon string
}

func resolveLegacyReviewDBPath(cfg eventumReviewConfig) (string, error) {
	dbPath := strings.TrimSpace(cfg.DBPath)
	if dbPath == "" {
		dataDir := strings.TrimSpace(cfg.DataDir)
		if dataDir == "" {
			return "", fmt.Errorf("eventum reviewwatch requires DataDir or DBPath")
		}
		dbPath = filepath.Join(dataDir, "eventum", "reviewwatch.db")
	}
	return dbPath, nil
}

func resolveShadowReviewDBPath(cfg eventumReviewConfig) (string, error) {
	shadowDBPath := ""
	if cfg.Wake != nil {
		shadowDBPath = strings.TrimSpace(cfg.Wake.ShadowDBPath)
	}
	if shadowDBPath == "" {
		dataDir := strings.TrimSpace(cfg.DataDir)
		if dataDir == "" {
			return "", fmt.Errorf("shadow reviewwatch requires DataDir or Wake.ShadowDBPath")
		}
		shadowDBPath = filepath.Join(dataDir, "eventum", "reviewwatch_shadow.db")
	}
	return shadowDBPath, nil
}

func resolveWakeHostDBPath(cfg eventumReviewConfig, isShadow bool) (string, error) {
	hostDBPath := ""
	if cfg.Wake != nil {
		hostDBPath = strings.TrimSpace(cfg.Wake.HostDBPath)
	}
	if hostDBPath == "" {
		dataDir := strings.TrimSpace(cfg.DataDir)
		if dataDir == "" {
			return "", fmt.Errorf("eventum review wake requires DataDir or HostDBPath")
		}
		name := "review_host.db"
		if isShadow {
			name = "review_shadow_host.db"
		}
		hostDBPath = filepath.Join(dataDir, "eventum", name)
	}
	return hostDBPath, nil
}

func resolveWakePortDBPath(cfg eventumReviewConfig, isShadow bool) (string, bool, error) {
	if cfg.Wake != nil && cfg.Wake.WakePort != nil {
		return "", false, nil
	}
	wakeDBPath := ""
	if cfg.Wake != nil {
		wakeDBPath = strings.TrimSpace(cfg.Wake.WakeDBPath)
	}
	if wakeDBPath == "" {
		dataDir := strings.TrimSpace(cfg.DataDir)
		if dataDir == "" {
			return "", false, fmt.Errorf("eventum review wake requires DataDir or WakeDBPath")
		}
		name := "review_wake.db"
		if isShadow {
			name = "review_shadow_wake.db"
		}
		wakeDBPath = filepath.Join(dataDir, "eventum", name)
	}
	return wakeDBPath, true, nil
}

func resolveCanonicalDBPath(role, raw string) (resolvedEventumDBPath, error) {
	cleanInput, err := validateEventumReviewDBPathSyntax(raw)
	if err != nil {
		return resolvedEventumDBPath{}, fmt.Errorf("%s database path: %w", role, err)
	}
	absPath, err := filepath.Abs(cleanInput)
	if err != nil {
		return resolvedEventumDBPath{}, fmt.Errorf("%s database abs path %q: %w", role, cleanInput, err)
	}
	absPath = filepath.Clean(absPath)

	cur := absPath
	var missing []string
	for {
		info, lerr := os.Lstat(cur)
		if lerr == nil {
			resolved, serr := filepath.EvalSymlinks(cur)
			if serr != nil {
				if info.Mode()&os.ModeSymlink != 0 {
					return resolvedEventumDBPath{}, fmt.Errorf("%s database path %q resolves through symlink %q: %w", role, raw, cur, serr)
				}
				return resolvedEventumDBPath{}, fmt.Errorf("%s database path %q canonicalize %q: %w", role, raw, cur, serr)
			}
			canon := resolved
			for i := len(missing) - 1; i >= 0; i-- {
				canon = filepath.Join(canon, missing[i])
			}
			return resolvedEventumDBPath{
				role:  role,
				raw:   raw,
				abs:   absPath,
				canon: filepath.Clean(canon),
			}, nil
		}
		if !errors.Is(lerr, os.ErrNotExist) {
			return resolvedEventumDBPath{}, fmt.Errorf("%s database stat %q: %w", role, cur, lerr)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return resolvedEventumDBPath{
				role:  role,
				raw:   raw,
				abs:   absPath,
				canon: absPath,
			}, nil
		}
		missing = append(missing, filepath.Base(cur))
		cur = parent
	}
}

func assertDistinctResolvedDBPaths(a, b resolvedEventumDBPath) error {
	if a.abs == b.abs {
		return fmt.Errorf("%s (%q) must be isolated from %s (%q): equal normalized path %q",
			a.role, a.raw, b.role, b.raw, a.abs)
	}
	if a.canon == b.canon {
		return fmt.Errorf("%s (%q) must be isolated from %s (%q): canonical path alias %q",
			a.role, a.raw, b.role, b.raw, a.canon)
	}
	suffixes := []string{"", "-wal", "-shm"}
	for _, sa := range suffixes {
		for _, sb := range suffixes {
			paAbs, pbAbs := a.abs+sa, b.abs+sb
			paCanon, pbCanon := a.canon+sa, b.canon+sb
			if paAbs == pbAbs || paCanon == pbCanon {
				return fmt.Errorf("%s (%q) sidecar/path collides with %s (%q): %q",
					a.role, a.raw, b.role, b.raw, paCanon)
			}
			if sa == "" && sb == "" {
				if fiA, errA := os.Stat(a.abs); errA == nil {
					if fiB, errB := os.Stat(b.abs); errB == nil && os.SameFile(fiA, fiB) {
						return fmt.Errorf("%s (%q) aliases %s (%q) (same underlying file/inode)",
							a.role, a.raw, b.role, b.raw)
					}
				}
			}
			if fiA, errA := os.Stat(paAbs); errA == nil {
				if fiB, errB := os.Stat(pbAbs); errB == nil && os.SameFile(fiA, fiB) {
					return fmt.Errorf("%s (%q) aliases %s (%q) at %q/%q (same underlying file/inode)",
						a.role, a.raw, b.role, b.raw, paAbs, pbAbs)
				}
			}
			if liA, errA := os.Lstat(paAbs); errA == nil {
				if liB, errB := os.Lstat(pbAbs); errB == nil && os.SameFile(liA, liB) {
					return fmt.Errorf("%s (%q) link-aliases %s (%q) at %q/%q (same underlying inode)",
						a.role, a.raw, b.role, b.raw, paAbs, pbAbs)
				}
			}
		}
	}
	return nil
}

func validateDistinctEventumDBRoles(roles []eventumReviewDBRole) error {
	resolved := make([]resolvedEventumDBPath, 0, len(roles))
	for _, entry := range roles {
		if err := rejectSymlinksInPath(entry.path); err != nil {
			return fmt.Errorf("%s (%q): %w", entry.role, entry.path, err)
		}
		res, err := resolveCanonicalDBPath(entry.role, entry.path)
		if err != nil {
			return err
		}
		resolved = append(resolved, res)
	}
	for i := 0; i < len(resolved); i++ {
		for j := i + 1; j < len(resolved); j++ {
			if err := assertDistinctResolvedDBPaths(resolved[i], resolved[j]); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateEventumReviewDBIsolation(cfg eventumReviewConfig) error {
	switch cfg.Mode {
	case eventumReviewModeLegacy, eventumReviewModeShadow, eventumReviewModeEventumScheduler:
	default:
		return fmt.Errorf("unsupported eventum review mode %q", cfg.Mode)
	}
	shadowEnabled := cfg.Mode == eventumReviewModeShadow || (cfg.Wake != nil && cfg.Wake.EnableShadow)
	schedulerEnabled := cfg.Mode == eventumReviewModeEventumScheduler
	if !shadowEnabled && !schedulerEnabled {
		return nil
	}
	legacyDBPath, err := resolveLegacyReviewDBPath(cfg)
	if err != nil {
		return err
	}
	roles := []eventumReviewDBRole{
		{role: "legacy reviewwatch DB", path: legacyDBPath},
	}
	if schedulerEnabled {
		hostDBPath, err := resolveWakeHostDBPath(cfg, false)
		if err != nil {
			return err
		}
		roles = append(roles, eventumReviewDBRole{role: "wake host DB", path: hostDBPath})
		if wakeDBPath, needsFile, err := resolveWakePortDBPath(cfg, false); err != nil {
			return err
		} else if needsFile {
			roles = append(roles, eventumReviewDBRole{role: "wake port DB", path: wakeDBPath})
		}
	}
	if shadowEnabled {
		shadowDBPath, err := resolveShadowReviewDBPath(cfg)
		if err != nil {
			return err
		}
		roles = append(roles, eventumReviewDBRole{role: "shadow reviewwatch DB", path: shadowDBPath})
		shadowHostDBPath, err := resolveWakeHostDBPath(cfg, true)
		if err != nil {
			return err
		}
		roles = append(roles, eventumReviewDBRole{role: "shadow host DB", path: shadowHostDBPath})
		if shadowWakeDBPath, needsFile, err := resolveWakePortDBPath(cfg, true); err != nil {
			return err
		} else if needsFile {
			roles = append(roles, eventumReviewDBRole{role: "shadow wake DB", path: shadowWakeDBPath})
		}
	}
	return validateDistinctEventumDBRoles(roles)
}

func openEventumReviewShadowRunner(
	ctx context.Context,
	cfg eventumReviewConfig,
	legacyDBPath string,
	basePort evnectere.ReviewPort,
	metrics *eventumReviewMetrics,
) (*eventumReviewShadowRunner, error) {
	clk := cfg.Clock
	if clk == nil {
		clk = contract.SystemClock{}
	}
	shadowDBPath, err := resolveShadowReviewDBPath(cfg)
	if err != nil {
		return nil, err
	}
	shadowHostDBPath, err := resolveWakeHostDBPath(cfg, true)
	if err != nil {
		return nil, err
	}
	roles := []eventumReviewDBRole{
		{role: "shadow reviewwatch DB", path: shadowDBPath},
		{role: "shadow host DB", path: shadowHostDBPath},
	}
	if shadowWakeDBPath, needsFile, err := resolveWakePortDBPath(cfg, true); err != nil {
		return nil, err
	} else if needsFile {
		roles = append(roles, eventumReviewDBRole{role: "shadow wake DB", path: shadowWakeDBPath})
	}
	if trimmedLegacy := strings.TrimSpace(legacyDBPath); trimmedLegacy != "" {
		roles = append([]eventumReviewDBRole{{role: "legacy reviewwatch DB", path: trimmedLegacy}}, roles...)
	}
	if err := validateDistinctEventumDBRoles(roles); err != nil {
		return nil, err
	}
	shadowStore, err := reviewwatch.OpenSQLite(ctx, shadowDBPath, reviewwatch.SQLiteOptions{Clock: clk})
	if err != nil {
		return nil, fmt.Errorf("open shadow reviewwatch store (%s): %w", shadowDBPath, err)
	}
	shadowPort := newShadowReadOnlyReviewPort(basePort, metrics)
	bridge, err := openEventumReviewWakeBridge(ctx, cfg, shadowPort, shadowPort, shadowStore, nil, metrics, true)
	if err != nil {
		_ = shadowStore.Close()
		return nil, err
	}
	return &eventumReviewShadowRunner{
		store:  shadowStore,
		port:   shadowPort,
		bridge: bridge,
	}, nil
}

func (s *eventumReviewShadowRunner) Close() error {
	var err1, err2 error
	if s.bridge != nil {
		err1 = s.bridge.Close()
	}
	if s.store != nil {
		err2 = s.store.Close()
	}
	if err1 != nil {
		return err1
	}
	return err2
}

// ReconcileShadow compares shadow WakePort consumption (in shadowStore) against
// legacyStore over the same history, never invoking any repair, probe, or UI side effect.
func (r *eventumReviewReconciler) ReconcileShadow(ctx context.Context, swarmID string) (eventumReviewConsumeOutcome, eventumReviewParityReport, error) {
	if r == nil || r.shadow == nil {
		return eventumReviewConsumeOutcome{}, eventumReviewParityReport{}, fmt.Errorf("eventum review shadow runner unavailable")
	}
	outcome, err := r.shadow.bridge.ReconcileViaWakePort(ctx, swarmID)
	if err != nil {
		return outcome, eventumReviewParityReport{}, err
	}
	scope := evnectere.ReviewScope{
		SwarmID:         strings.TrimSpace(swarmID),
		CallerPrincipal: r.principal,
	}
	if err := recoverSettledReviewsInto(ctx, r.shadow.port, r.shadow.store, r.clock, scope); err != nil {
		return outcome, eventumReviewParityReport{}, err
	}
	r.reconcileMu.Lock()
	defer r.reconcileMu.Unlock()
	parity, err := CompareReviewStores(ctx, r.store, r.shadow.store, r.port, scope, r.metrics)
	return outcome, parity, err
}

// MetricsSnapshot returns a point-in-time snapshot of Eventum review bridge,
// bounded read, ack retry, shadow parity, and scheduler handoff counters.
func (r *eventumReviewReconciler) MetricsSnapshot() eventumReviewMetricsSnapshot {
	if r == nil || r.metrics == nil {
		return eventumReviewMetricsSnapshot{}
	}
	return r.metrics.Snapshot()
}

func initEventumReviewModes(
	cfg eventumReviewConfig,
	legacyDBPath string,
	port evnectere.ReviewPort,
	store *reviewwatch.SQLiteStore,
	probeHook func(ctx context.Context, ob reviewwatch.ReviewObligation, probeID string) error,
) (*eventumReviewMetrics, *eventumReviewWakeBridge, *eventumReviewShadowRunner, bool, error) {
	metrics := &eventumReviewMetrics{}
	autoHandoff := cfg.Wake != nil && cfg.Wake.AutoHandoff
	var wakeBridge *eventumReviewWakeBridge
	var shadow *eventumReviewShadowRunner
	var err error
	switch cfg.Mode {
	case eventumReviewModeLegacy:
		if cfg.Wake != nil && cfg.Wake.EnableShadow {
			shadow, err = openEventumReviewShadowRunner(context.Background(), cfg, legacyDBPath, port, metrics)
			if err != nil {
				return nil, nil, nil, false, fmt.Errorf("init eventum shadow runner: %w", err)
			}
		}
	case eventumReviewModeShadow:
		shadow, err = openEventumReviewShadowRunner(context.Background(), cfg, legacyDBPath, port, metrics)
		if err != nil {
			return nil, nil, nil, false, fmt.Errorf("init eventum shadow runner: %w", err)
		}
	case eventumReviewModeEventumScheduler:
		wakeBridge, err = openEventumReviewWakeBridge(context.Background(), cfg, port, port, store, probeHook, metrics, false)
		if err != nil {
			return nil, nil, nil, false, fmt.Errorf("init eventum review wake bridge: %w", err)
		}
		if cfg.Wake != nil && cfg.Wake.EnableShadow {
			shadow, err = openEventumReviewShadowRunner(context.Background(), cfg, legacyDBPath, port, metrics)
			if err != nil {
				_ = wakeBridge.Close()
				return nil, nil, nil, false, fmt.Errorf("init eventum shadow runner: %w", err)
			}
		}
	default:
		return nil, nil, nil, false, fmt.Errorf("unsupported eventum review mode %q", cfg.Mode)
	}
	return metrics, wakeBridge, shadow, autoHandoff, nil
}

func (r *eventumReviewReconciler) closeReviewModes() {
	if r.shadow != nil {
		if err := r.shadow.Close(); err != nil {
			log.Printf("[dag-runner] warning: close eventum review shadow runner: %v", err)
		}
	}
	if r.wakeBridge != nil {
		if err := r.wakeBridge.Close(); err != nil {
			log.Printf("[dag-runner] warning: close eventum review wake bridge: %v", err)
		}
	}
}

func (r *eventumReviewReconciler) recoverPendingWakeAcks(ctx context.Context) {
	if r.wakeBridge != nil {
		if _, err := r.wakeBridge.RecoverPendingAcks(ctx); err != nil && ctx.Err() == nil {
			log.Printf("[dag-runner] warning: recover pending eventum wake acks: %v", err)
		}
	}
	if r.shadow != nil {
		if _, err := r.shadow.bridge.RecoverPendingAcks(ctx); err != nil && ctx.Err() == nil {
			log.Printf("[dag-runner] warning: recover pending shadow wake acks: %v", err)
		}
	}
}

func (r *eventumReviewReconciler) dispatchSwarmReconcile(ctx context.Context, sid string) (reviewwatch.ReconcileReport, error) {
	if r.mode == eventumReviewModeEventumScheduler && r.wakeBridge != nil && r.wakeBridge.hostStore != nil {
		r.reconcileMu.Lock()
		defaultOwner := "legacy"
		defaultID := legacyEventumSchedulerOwner
		if r.autoHandoff {
			defaultOwner = "eventum"
			defaultID = r.wakeBridge.writerID
		}
		st, err := r.wakeBridge.hostStore.EnsureSchedulerState(ctx, sid, defaultOwner, defaultID)
		r.reconcileMu.Unlock()
		if err != nil {
			return reviewwatch.ReconcileReport{}, err
		}
		if st.AdmissionFrozen {
			r.metrics.FencedRejections.Add(1)
			return reviewwatch.ReconcileReport{}, fmt.Errorf("%w: scope %s admission frozen", errReviewSchedulerFenced, sid)
		}
		if st.ActiveScheduler == "eventum" {
			return r.ReconcileViaScheduler(ctx, sid)
		}
	}
	return r.ReconcileLegacySwarm(ctx, sid)
}

func (r *eventumReviewReconciler) verifyActiveSchedulerLocked(ctx context.Context, swarmID, expectedScheduler string) (eventumReviewSchedulerState, error) {
	if r.wakeBridge == nil || r.wakeBridge.hostStore == nil {
		if expectedScheduler == "legacy" {
			return eventumReviewSchedulerState{ActiveScheduler: "legacy"}, nil
		}
		return eventumReviewSchedulerState{}, fmt.Errorf("%w: wake host unavailable", errReviewSchedulerFenced)
	}
	defaultOwner := "legacy"
	defaultID := legacyEventumSchedulerOwner
	if r.mode == eventumReviewModeEventumScheduler && r.autoHandoff {
		defaultOwner = "eventum"
		defaultID = r.wakeBridge.writerID
	}
	st, err := r.wakeBridge.hostStore.EnsureSchedulerState(ctx, swarmID, defaultOwner, defaultID)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	if st.AdmissionFrozen || st.ActiveScheduler != expectedScheduler {
		r.metrics.FencedRejections.Add(1)
		if expectedScheduler == "legacy" {
			r.metrics.LegacySuppressed.Add(1)
		}
		return st, fmt.Errorf("%w: scope %s active=%s frozen=%t owner=%s",
			errReviewSchedulerFenced, swarmID, st.ActiveScheduler, st.AdmissionFrozen, st.OwnerID)
	}
	return st, nil
}

// SchedulerHandoffToEventum enforces single active scheduler per scope:
// 1. Freeze previous legacy scheduler admission cleanly.
// 2. Wait for any in-flight legacy ReconcileSwarm pass to quiesce via reconcileMu.
// 3. Capture the last durable reviewwatch cursor.
// 4. Fence the previous legacy owner in review_host.db and WakePort (if wake active).
// 5. Seed WakePort ingress floor to handoffSeq so Eventum resumes strictly after that cursor.
func (r *eventumReviewReconciler) SchedulerHandoffToEventum(ctx context.Context, swarmID, newOwnerID string) (eventumReviewSchedulerState, error) {
	if r == nil || r.wakeBridge == nil || r.wakeBridge.hostStore == nil {
		return eventumReviewSchedulerState{}, fmt.Errorf("eventum scheduler bridge unavailable")
	}
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return eventumReviewSchedulerState{}, fmt.Errorf("empty swarm_id")
	}
	if strings.TrimSpace(newOwnerID) == "" {
		newOwnerID = r.wakeBridge.writerID
	}

	// Step 1: Ensure legacy row exists and freeze admission BEFORE taking reconcileMu
	// so any newly arriving legacy request rejects while waiting for in-flight pass.
	cur, err := r.wakeBridge.hostStore.EnsureSchedulerState(ctx, sid, "legacy", legacyEventumSchedulerOwner)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	if cur.ActiveScheduler == "eventum" && !cur.AdmissionFrozen {
		return cur, nil
	}
	if cur.ActiveScheduler == "legacy" && !cur.AdmissionFrozen {
		cur, err = r.wakeBridge.hostStore.FreezeSchedulerAdmission(ctx, sid, "legacy")
		if err != nil {
			return eventumReviewSchedulerState{}, err
		}
	}

	// Step 2: Quiesce any active legacy reconciler pass for this scope.
	r.reconcileMu.Lock()
	defer r.reconcileMu.Unlock()

	// Step 3: Capture last durable cursor from legacy reviewwatch store.
	scope := evnectere.ReviewScope{SwarmID: sid, CallerPrincipal: r.principal}
	scopeKey := reviewwatch.ScopeKey(scope)
	durCur, hasCur, err := r.store.LoadCursor(ctx, scopeKey)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	var handoffSeq uint64
	if hasCur {
		parsed, pErr := evnectere.ParseReviewCursorSeq(durCur)
		if pErr != nil {
			return eventumReviewSchedulerState{}, fmt.Errorf("parse handoff cursor %q: %w", durCur, pErr)
		}
		handoffSeq = parsed
	}

	// Step 4: Fence Eventum WakePort active generation (if already exists) for newOwnerID.
	cScope := r.wakeBridge.consumerScope(sid)
	cScopeKey, err := cScope.Encode()
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	ws, _, err := r.wakeBridge.wakePort.LookupScopedWake(ctx, cScope)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	if ws.ActiveGeneration > 0 {
		if _, err := r.wakeBridge.wakePort.FenceScopedWriter(ctx, cScope, ws.ActiveGeneration, newOwnerID); err != nil {
			return eventumReviewSchedulerState{}, fmt.Errorf("fence scoped writer at handoff: %w", err)
		}
	}

	// Step 5: Seed Eventum ingress floor at handoffSeq so WakePort consumes only events > handoffSeq.
	if err := r.wakeBridge.hostStore.SeedIngressBaseline(ctx, sid, cScopeKey, handoffSeq); err != nil {
		return eventumReviewSchedulerState{}, err
	}

	r.wakeBridge.mu.Lock()
	r.wakeBridge.writerID = newOwnerID
	r.wakeBridge.mu.Unlock()

	st, err := r.wakeBridge.hostStore.CommitSchedulerHandoff(
		ctx, sid, "eventum", newOwnerID, cur.OwnerID, cur.SchedulerEpoch, string(durCur), handoffSeq, ws.ActiveGeneration,
	)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	r.metrics.HandoffsCompleted.Add(1)
	log.Printf("[dag-runner] eventum_review_handoff swarm=%s from=%s(epoch=%d) to=%s(epoch=%d) cursor=%s seq=%d",
		sid, cur.OwnerID, cur.SchedulerEpoch, st.OwnerID, st.SchedulerEpoch, st.HandoffCursor, st.HandoffSeq)
	return st, nil
}

// RollbackToLegacy freezes the active Eventum WakePort scheduler for swarmID,
// captures the last durable cursor, fences the Eventum writer, and restores legacy.
func (r *eventumReviewReconciler) RollbackToLegacy(ctx context.Context, swarmID, legacyOwnerID string) (eventumReviewSchedulerState, error) {
	if r == nil || r.wakeBridge == nil || r.wakeBridge.hostStore == nil {
		return eventumReviewSchedulerState{}, fmt.Errorf("eventum scheduler bridge unavailable")
	}
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return eventumReviewSchedulerState{}, fmt.Errorf("empty swarm_id")
	}
	if strings.TrimSpace(legacyOwnerID) == "" {
		legacyOwnerID = legacyEventumSchedulerOwner
	}

	cur, found, err := r.wakeBridge.hostStore.GetSchedulerState(ctx, sid)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	if !found {
		return r.wakeBridge.hostStore.EnsureSchedulerState(ctx, sid, "legacy", legacyOwnerID)
	}
	if cur.ActiveScheduler == "legacy" && !cur.AdmissionFrozen {
		return cur, nil
	}
	if cur.ActiveScheduler == "eventum" && !cur.AdmissionFrozen {
		cur, err = r.wakeBridge.hostStore.FreezeSchedulerAdmission(ctx, sid, "eventum")
		if err != nil {
			return eventumReviewSchedulerState{}, err
		}
	}

	r.reconcileMu.Lock()
	defer r.reconcileMu.Unlock()

	scope := evnectere.ReviewScope{SwarmID: sid, CallerPrincipal: r.principal}
	durCur, hasCur, err := r.store.LoadCursor(ctx, reviewwatch.ScopeKey(scope))
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	var handoffSeq uint64
	if hasCur {
		if parsed, pErr := evnectere.ParseReviewCursorSeq(durCur); pErr == nil {
			handoffSeq = parsed
		}
	}

	cScope := r.wakeBridge.consumerScope(sid)
	ws, _, err := r.wakeBridge.wakePort.LookupScopedWake(ctx, cScope)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	if ws.ActiveGeneration > 0 {
		// Fence away the retired Eventum writer so any late stale ack is rejected.
		if _, err := r.wakeBridge.wakePort.FenceScopedWriter(ctx, cScope, ws.ActiveGeneration, "fenced:"+cur.OwnerID); err != nil {
			return eventumReviewSchedulerState{}, fmt.Errorf("fence retired Eventum writer on rollback: %w", err)
		}
	}

	st, err := r.wakeBridge.hostStore.CommitSchedulerHandoff(
		ctx, sid, "legacy", legacyOwnerID, cur.OwnerID, cur.SchedulerEpoch, string(durCur), handoffSeq, ws.ActiveGeneration,
	)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	r.metrics.RollbacksCompleted.Add(1)
	return st, nil
}

// ReconcileViaScheduler dispatches one reconciliation pass honoring the single active
// scheduler registered for swarmID (enforcing fencing between legacy and Eventum).
func (r *eventumReviewReconciler) ReconcileViaScheduler(ctx context.Context, swarmID string) (reviewwatch.ReconcileReport, error) {
	if r == nil || r.wakeBridge == nil {
		return reviewwatch.ReconcileReport{}, fmt.Errorf("eventum scheduler bridge unavailable")
	}
	sid := strings.TrimSpace(swarmID)
	r.reconcileMu.Lock()
	st, err := r.verifyActiveSchedulerLocked(ctx, sid, "eventum")
	if err != nil {
		r.reconcileMu.Unlock()
		return reviewwatch.ReconcileReport{}, err
	}
	_ = st
	r.reconcileMu.Unlock()

	outcome, err := r.wakeBridge.ReconcileViaWakePort(ctx, sid)
	if err != nil {
		return outcome.Report, err
	}
	// Run offline settled-review fill only after successful WakePort commit.
	r.reconcileMu.Lock()
	defer r.reconcileMu.Unlock()
	scope := evnectere.ReviewScope{SwarmID: sid, CallerPrincipal: r.principal}
	if outcome.Report.SnapshotUsed {
		delete(r.recovered, scope.SwarmID)
	}
	if !r.recovered[scope.SwarmID] {
		if recErr := r.recoverSettledReviews(ctx, scope); recErr == nil {
			r.recovered[scope.SwarmID] = true
		} else {
			return outcome.Report, recErr
		}
	}
	return outcome.Report, nil
}

func (r *eventumReviewReconciler) logShadowParity(ctx context.Context, swarmID string) {
	if r == nil || r.shadow == nil {
		return
	}
	reqCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	outcome, parity, err := r.ReconcileShadow(reqCtx, swarmID)
	if err != nil {
		log.Printf("[dag-runner] eventum_review_shadow swarm=%s err=%v", swarmID, err)
		return
	}
	if !parity.Matched || outcome.PagesRead > 0 {
		b, _ := json.Marshal(parity)
		log.Printf("[dag-runner] eventum_review_shadow swarm=%s matched=%t pages=%d recs=%d parity=%s",
			swarmID, parity.Matched, outcome.PagesRead, outcome.RecordsRead, string(b))
	}
}
