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

func (s *shadowReadOnlyReviewPort) Unwrap() evnectere.ReviewPort {
	if s == nil {
		return nil
	}
	return s.inner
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
	BlockedGap           bool     `json:"blocked_gap,omitempty"`
	BlockedGapReason     string   `json:"blocked_gap_reason,omitempty"`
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
		if bErr != nil {
			rep.BlockedGap = isReviewGapOrBoundaryError(bErr)
			rep.BlockedGapReason = bErr.Error()
			rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("retained review observe failed: %v", bErr))
		} else if batch.GapDetected || batch.CursorExpired {
			rep.BlockedGap = true
			rep.BlockedGapReason = nonEmptyGapReason(batch)
			rep.RetainedHighWaterSeq = batch.HighWaterSeq
			rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("retained review stream gap/expiry: %s (high_water_seq=%d)", rep.BlockedGapReason, batch.HighWaterSeq))
		} else if pErr := probeZeroCursorRetention(ctx, port, scope, 0, batch.HighWaterSeq, batch, nil, nil); pErr != nil {
			rep.BlockedGap = isReviewGapOrBoundaryError(pErr)
			rep.BlockedGapReason = pErr.Error()
			rep.RetainedHighWaterSeq = batch.HighWaterSeq
			var ge *reviewCursorGapError
			if errors.As(pErr, &ge) && ge != nil && ge.HighWaterSeq > rep.RetainedHighWaterSeq {
				rep.RetainedHighWaterSeq = ge.HighWaterSeq
			}
			rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("retained review stream retention probe failed: %v", pErr))
		} else {
			rep.RetainedHighWaterSeq = batch.HighWaterSeq
			legSeq, legErr := evnectere.ParseReviewCursorSeq(legCur)
			shdSeq, shdErr := evnectere.ParseReviewCursorSeq(shdCur)
			if legErr != nil {
				rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("invalid legacy cursor %q: %v", legCur, legErr))
			} else if legSeq != batch.HighWaterSeq {
				rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("legacy cursor seq %d != retained high_water_seq %d", legSeq, batch.HighWaterSeq))
			}
			if shdErr != nil {
				rep.Mismatches = append(rep.Mismatches, fmt.Sprintf("invalid shadow cursor %q: %v", shdCur, shdErr))
			} else if shdSeq != batch.HighWaterSeq {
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
	roles, err := collectEventumReviewActiveDBRoles(cfg)
	if err != nil {
		return err
	}
	return validateDistinctEventumDBRolesWithReserved(roles, defaultEventumProvenanceReservedRoles(cfg.DataDir))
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
	} else if cfg.Wake != nil && cfg.Wake.WakePort != nil {
		roles = appendConfiguredInjectedWakeRoles(roles, "shadow review ", cfg.Wake.WakePort, cfg.Wake.WakeDBPath)
	}
	if trimmedLegacy := strings.TrimSpace(legacyDBPath); trimmedLegacy != "" {
		roles = append([]eventumReviewDBRole{{role: "legacy reviewwatch DB", path: trimmedLegacy}}, roles...)
	}
	if err := validateDistinctEventumDBRolesWithReserved(roles, defaultEventumProvenanceReservedRoles(cfg.DataDir)); err != nil {
		return nil, err
	}
	shadowStore, err := reviewwatch.OpenSQLite(ctx, shadowDBPath, reviewwatch.SQLiteOptions{Clock: clk})
	if err != nil {
		return nil, fmt.Errorf("open shadow reviewwatch store (%s): %w", shadowDBPath, err)
	}
	shadowPort := newShadowReadOnlyReviewPort(basePort, metrics)
	bridge, err := openEventumReviewWakeBridge(ctx, cfg, shadowPort, shadowPort, shadowStore, nil, nil, nil, metrics, true)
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
		if outcome.BlockedGap != nil || isReviewGapOrBoundaryError(err) {
			parity := eventumReviewParityReport{
				SwarmID:          strings.TrimSpace(swarmID),
				Matched:          false,
				BlockedGap:       true,
				BlockedGapReason: err.Error(),
				Mismatches:       []string{fmt.Sprintf("shadow blocked gap: %v", err)},
			}
			if r.metrics != nil {
				r.metrics.ShadowComparisons.Add(1)
				r.metrics.ShadowDisagreements.Add(1)
				parity.ShadowActuatorCalls = r.metrics.ShadowActuatorAttempts.Load()
			}
			return outcome, parity, err
		}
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

func (r *eventumReviewReconciler) initEventumReviewModes(
	cfg eventumReviewConfig,
	legacyDBPath string,
	probeHook func(ctx context.Context, ob reviewwatch.ReviewObligation, probeID string) error,
) error {
	r.metrics = &eventumReviewMetrics{}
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
	switch cfg.Mode {
	case eventumReviewModeLegacy:
		if cfg.Wake != nil && cfg.Wake.EnableShadow {
			shadow, err := openEventumReviewShadowRunner(context.Background(), cfg, legacyDBPath, r.port, r.metrics)
			if err != nil {
				return fmt.Errorf("init eventum shadow runner: %w", err)
			}
			r.shadow = shadow
		}
	case eventumReviewModeShadow:
		shadow, err := openEventumReviewShadowRunner(context.Background(), cfg, legacyDBPath, r.port, r.metrics)
		if err != nil {
			return fmt.Errorf("init eventum shadow runner: %w", err)
		}
		r.shadow = shadow
	case eventumReviewModeEventumScheduler:
		checkOwner := func(cCtx context.Context, sid string, expectedEpoch uint64) (eventumReviewSchedulerState, error) {
			return r.verifyActiveScheduler(cCtx, sid, "eventum", expectedEpoch)
		}
		acquireLock := func(cCtx context.Context, sid string) (reviewScopeLock, error) {
			if err := r.preCheckActiveSchedulerReadOnly(cCtx, sid, "eventum"); err != nil {
				return nil, err
			}
			return r.acquireScopeSchedulerLock(cCtx, sid)
		}
		wb, err := openEventumReviewWakeBridge(
			context.Background(), cfg, r.port, r.port, r.store, probeHook, checkOwner, acquireLock, r.metrics, false,
		)
		if err != nil {
			return fmt.Errorf("init eventum review wake bridge: %w", err)
		}
		r.wakeBridge = wb
		if cfg.Wake != nil && cfg.Wake.EnableShadow {
			shadow, err := openEventumReviewShadowRunner(context.Background(), cfg, legacyDBPath, r.port, r.metrics)
			if err != nil {
				_ = wb.Close()
				r.wakeBridge = nil
				return fmt.Errorf("init eventum shadow runner: %w", err)
			}
			r.shadow = shadow
		}
	default:
		return fmt.Errorf("unsupported eventum review mode %q", cfg.Mode)
	}
	return nil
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
		if _, err := r.wakeBridge.RecoverPendingAcks(ctx); err != nil && ctx.Err() == nil && !errors.Is(err, errReviewSchedulerFenced) {
			log.Printf("[dag-runner] warning: recover pending eventum wake acks: %v", err)
		}
	}
	if r.shadow != nil {
		if _, err := r.shadow.bridge.RecoverPendingAcks(ctx); err != nil && ctx.Err() == nil {
			log.Printf("[dag-runner] warning: recover pending shadow wake acks: %v", err)
		}
	}
}

func (r *eventumReviewReconciler) RecoverPendingAcks(ctx context.Context) (int, error) {
	if r == nil || r.wakeBridge == nil {
		return 0, nil
	}
	return r.wakeBridge.RecoverPendingAcks(ctx)
}

func (r *eventumReviewReconciler) acquireScopeSchedulerLock(ctx context.Context, sid string) (reviewScopeLock, error) {
	if r == nil || r.wakeBridge == nil || r.wakeBridge.hostStore == nil {
		return nil, nil
	}
	return r.wakeBridge.hostStore.AcquireScopeLock(ctx, sid)
}

func (r *eventumReviewReconciler) legacyOwnerOrDefault() string {
	if r != nil && r.defaultLegacyOwner != "" {
		return r.defaultLegacyOwner
	}
	return legacyEventumSchedulerOwner
}

func (r *eventumReviewReconciler) defaultSchedulerOwner() (string, string) {
	if r.mode == eventumReviewModeEventumScheduler && r.autoHandoff && r.wakeBridge != nil {
		return "eventum", r.wakeBridge.defaultWriterID
	}
	return "legacy", r.legacyOwnerOrDefault()
}

func (r *eventumReviewReconciler) legacyScopeLease(swarmID string) (reviewScopeLease, bool) {
	r.legacyLeasesMu.Lock()
	defer r.legacyLeasesMu.Unlock()
	lease, ok := r.legacyLeases[swarmID]
	return lease, ok
}

func (r *eventumReviewReconciler) ownsLegacyScopeReadOnly(swarmID, ownerID string, epoch uint64) bool {
	r.legacyLeasesMu.Lock()
	defer r.legacyLeasesMu.Unlock()
	if lease, ok := r.legacyLeases[swarmID]; ok {
		return lease.ownerID == ownerID && lease.epoch == epoch
	}
	return ownerID == r.legacyOwnerOrDefault()
}

// preCheckActiveSchedulerReadOnly fails fast before polling scopeSchedulerLock
// when the durable registry row already shows the caller is frozen, inactive,
// or unbound/retired, without inserting rows or mutating local lease bindings.
func (r *eventumReviewReconciler) preCheckActiveSchedulerReadOnly(ctx context.Context, swarmID, expectedScheduler string) error {
	if r == nil || r.wakeBridge == nil || r.wakeBridge.hostStore == nil {
		if expectedScheduler == "legacy" {
			return nil
		}
		return fmt.Errorf("%w: wake host unavailable", errReviewSchedulerFenced)
	}
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return nil
	}
	st, found, err := r.wakeBridge.hostStore.GetSchedulerState(ctx, sid)
	if err != nil || !found {
		return err
	}
	reject := func(reason string) error {
		r.metrics.FencedRejections.Add(1)
		if expectedScheduler == "legacy" {
			r.metrics.LegacySuppressed.Add(1)
		}
		return fmt.Errorf("%w: scope %s active=%s frozen=%t owner=%s epoch=%d (%s)",
			errReviewSchedulerFenced, sid, st.ActiveScheduler, st.AdmissionFrozen, st.OwnerID, st.SchedulerEpoch, reason)
	}
	if st.AdmissionFrozen || st.ActiveScheduler != expectedScheduler {
		return reject("scheduler inactive or frozen")
	}
	if expectedScheduler == "eventum" {
		_, evHeld := r.wakeBridge.scopeLease(sid)
		_, legHeld := r.legacyScopeLease(sid)
		if (!evHeld && legHeld) || !r.wakeBridge.ownsScopeReadOnly(sid, st.OwnerID, st.SchedulerEpoch) {
			return reject("owner or epoch not held by this instance")
		}
	}
	if expectedScheduler == "legacy" {
		_, evHeld := r.wakeBridge.scopeLease(sid)
		_, legHeld := r.legacyScopeLease(sid)
		if (!legHeld && evHeld) || !r.ownsLegacyScopeReadOnly(sid, st.OwnerID, st.SchedulerEpoch) {
			return reject("legacy owner or epoch not held by this instance")
		}
	}
	return nil
}

func (r *eventumReviewReconciler) admitLegacyScope(swarmID, ownerID string, epoch uint64) bool {
	r.legacyLeasesMu.Lock()
	defer r.legacyLeasesMu.Unlock()
	if r.legacyLeases == nil {
		r.legacyLeases = make(map[string]reviewScopeLease)
	}
	if lease, ok := r.legacyLeases[swarmID]; ok {
		return lease.ownerID == ownerID && lease.epoch == epoch
	}
	if ownerID != r.legacyOwnerOrDefault() {
		return false
	}
	r.legacyLeases[swarmID] = reviewScopeLease{ownerID: ownerID, epoch: epoch}
	return true
}

func (r *eventumReviewReconciler) bindLegacyScopeAfterRollback(swarmID, ownerID string, epoch uint64) {
	r.legacyLeasesMu.Lock()
	defer r.legacyLeasesMu.Unlock()
	if r.explicitLegacyOwner && ownerID != r.defaultLegacyOwner {
		// This instance explicitly represents defaultLegacyOwner; transferring
		// swarmID to a distinct legacy owner leaves this instance retired for it.
		return
	}
	if r.legacyLeases == nil {
		r.legacyLeases = make(map[string]reviewScopeLease)
	}
	r.legacyLeases[swarmID] = reviewScopeLease{ownerID: ownerID, epoch: epoch}
}

// BindLegacyScope explicitly binds a restarted/unbound reconciler instance to
// an active durable legacy (ownerID, expectedEpoch) for swarmID without bumping
// ownership or epochs. Fails closed on empty IDs, zero epoch, explicit
// LegacyOwnerID mismatch, missing/frozen/non-legacy state, mismatched/retired/
// future owner or epoch, or an already-bound retired live instance.
func (r *eventumReviewReconciler) BindLegacyScope(ctx context.Context, swarmID, ownerID string, expectedEpoch uint64) (eventumReviewSchedulerState, error) {
	if r == nil || r.wakeBridge == nil || r.wakeBridge.hostStore == nil {
		return eventumReviewSchedulerState{}, fmt.Errorf("eventum review scheduler bridge unavailable")
	}
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return eventumReviewSchedulerState{}, fmt.Errorf("empty swarm_id")
	}
	owner := strings.TrimSpace(ownerID)
	if owner == "" {
		return eventumReviewSchedulerState{}, fmt.Errorf("empty legacy owner_id")
	}
	if expectedEpoch == 0 {
		return eventumReviewSchedulerState{}, fmt.Errorf("expected legacy scheduler epoch must be > 0")
	}
	reject := func(st eventumReviewSchedulerState, reason string) (eventumReviewSchedulerState, error) {
		r.metrics.FencedRejections.Add(1)
		r.metrics.LegacySuppressed.Add(1)
		return st, fmt.Errorf("%w: bind legacy scope %s owner=%s epoch=%d (%s)",
			errReviewSchedulerFenced, sid, owner, expectedEpoch, reason)
	}
	if r.explicitLegacyOwner && owner != r.defaultLegacyOwner {
		return reject(eventumReviewSchedulerState{}, fmt.Sprintf("instance configured for legacy owner %s", r.defaultLegacyOwner))
	}
	r.reconcileMu.Lock()
	defer r.reconcileMu.Unlock()
	st, found, err := r.wakeBridge.hostStore.GetSchedulerState(ctx, sid)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	if !found {
		return reject(eventumReviewSchedulerState{}, "scheduler state not initialized")
	}
	if st.AdmissionFrozen || st.ActiveScheduler != "legacy" || st.OwnerID != owner || st.SchedulerEpoch != expectedEpoch {
		return reject(st, fmt.Sprintf("durable active=%s frozen=%t owner=%s epoch=%d",
			st.ActiveScheduler, st.AdmissionFrozen, st.OwnerID, st.SchedulerEpoch))
	}
	evLease, evHeld := r.wakeBridge.scopeLease(sid)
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
		r.legacyLeases = make(map[string]reviewScopeLease)
	}
	r.legacyLeases[sid] = reviewScopeLease{ownerID: owner, epoch: expectedEpoch}
	return st, nil
}

func (r *eventumReviewReconciler) dispatchSwarmReconcile(ctx context.Context, sid string) (reviewwatch.ReconcileReport, error) {
	if r.mode == eventumReviewModeEventumScheduler && r.wakeBridge != nil && r.wakeBridge.hostStore != nil {
		defaultOwner, defaultID := r.defaultSchedulerOwner()
		st, err := r.wakeBridge.hostStore.EnsureSchedulerState(ctx, sid, defaultOwner, defaultID)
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

func (r *eventumReviewReconciler) verifyActiveScheduler(ctx context.Context, swarmID, expectedScheduler string, expectedEpoch uint64) (eventumReviewSchedulerState, error) {
	if r.wakeBridge == nil || r.wakeBridge.hostStore == nil {
		if expectedScheduler == "legacy" {
			return eventumReviewSchedulerState{ActiveScheduler: "legacy"}, nil
		}
		return eventumReviewSchedulerState{}, fmt.Errorf("%w: wake host unavailable", errReviewSchedulerFenced)
	}
	sid := strings.TrimSpace(swarmID)
	defaultOwner, defaultID := r.defaultSchedulerOwner()
	st, err := r.wakeBridge.hostStore.EnsureSchedulerState(ctx, sid, defaultOwner, defaultID)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	reject := func(reason string) (eventumReviewSchedulerState, error) {
		r.metrics.FencedRejections.Add(1)
		if expectedScheduler == "legacy" {
			r.metrics.LegacySuppressed.Add(1)
		}
		return st, fmt.Errorf("%w: scope %s active=%s frozen=%t owner=%s epoch=%d (%s)",
			errReviewSchedulerFenced, sid, st.ActiveScheduler, st.AdmissionFrozen, st.OwnerID, st.SchedulerEpoch, reason)
	}
	if st.AdmissionFrozen || st.ActiveScheduler != expectedScheduler {
		return reject("scheduler inactive or frozen")
	}
	if expectedEpoch > 0 && st.SchedulerEpoch != expectedEpoch {
		return reject(fmt.Sprintf("epoch mismatch want=%d", expectedEpoch))
	}
	switch expectedScheduler {
	case "eventum":
		if _, evHeld := r.wakeBridge.scopeLease(sid); !evHeld {
			if _, legHeld := r.legacyScopeLease(sid); legHeld {
				return reject("instance retired from legacy lease for this scope")
			}
		}
		if !r.wakeBridge.admitScope(sid, st.OwnerID, st.SchedulerEpoch) {
			return reject("owner or epoch not held by this instance")
		}
	case "legacy":
		if _, legHeld := r.legacyScopeLease(sid); !legHeld {
			if _, evHeld := r.wakeBridge.scopeLease(sid); evHeld {
				return reject("instance retired from eventum lease for this scope")
			}
		}
		if !r.admitLegacyScope(sid, st.OwnerID, st.SchedulerEpoch) {
			return reject("legacy owner or epoch not held by this instance")
		}
	}
	return st, nil
}

// verifyCallerUnboundForMissingScope rejects an instance that already holds any
// in-memory lease for sid if the durable registry row is absent, preventing a
// retired instance from re-initializing a missing row.
func (r *eventumReviewReconciler) verifyCallerUnboundForMissingScope(sid, targetScheduler string) error {
	_, evHeld := r.wakeBridge.scopeLease(sid)
	_, legHeld := r.legacyScopeLease(sid)
	if !evHeld && !legHeld {
		return nil
	}
	r.metrics.FencedRejections.Add(1)
	if targetScheduler == "legacy" {
		r.metrics.LegacySuppressed.Add(1)
	}
	return fmt.Errorf("%w: scope %s caller holds existing lease while durable scheduler state is absent (eventum_held=%t legacy_held=%t)",
		errReviewSchedulerFenced, sid, evHeld, legHeld)
}

// verifyCallerMayTransitionScope ensures an instance that already holds a
// per-scope lease for sid (Eventum or legacy) matches the active durable source
// (ActiveScheduler, OwnerID, SchedulerEpoch) before freezing or committing a
// transition — even when requesting a different target owner that bypasses the
// idempotent early return. Unbound instances holding neither lease for sid are
// permitted as controller/recovery callers. Administrative override from an
// already-bound retired instance is intentionally unsupported; use a fresh
// unbound reconciler instance instead.
func (r *eventumReviewReconciler) verifyCallerMayTransitionScope(sid string, cur eventumReviewSchedulerState, targetScheduler string) error {
	evLease, evHeld := r.wakeBridge.scopeLease(sid)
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
		errReviewSchedulerFenced, sid, cur.ActiveScheduler, cur.OwnerID, cur.SchedulerEpoch, evHeld, legHeld)
}

// SchedulerHandoffToEventum enforces single active scheduler per scope:
//  1. Reject callers that already hold a mismatched in-memory lease for swarmID
//     (Eventum or legacy) before freezing or creating state. Unbound instances
//     holding neither lease for swarmID act as legitimate controller callers;
//     administrative override from an already-bound retired instance is
//     intentionally unsupported (use a fresh unbound reconciler instance).
//  2. Freeze previous scheduler admission via epoch CAS.
//  3. Quiesce any in-flight same-instance and cross-instance pass using strict
//     lock order wakeBridge.mu -> reconcileMu -> scopeSchedulerLock.
//  4. Re-verify frozen (ActiveScheduler, SchedulerEpoch) and caller lease under lock.
//  5. Capture the last durable reviewwatch cursor (failing closed on parse error).
//  6. Fence the previous owner in WakePort with reviewFencedEpochWriterID.
//  7. Atomically advance the registry row and seed the review_ingress_scopes
//     floor inside CommitSchedulerHandoff, then bind this instance's per-scope
//     lease without mutating any bridge-global writer ID.
func (r *eventumReviewReconciler) SchedulerHandoffToEventum(ctx context.Context, swarmID, newOwnerID string) (eventumReviewSchedulerState, error) {
	if r == nil || r.wakeBridge == nil || r.wakeBridge.hostStore == nil {
		return eventumReviewSchedulerState{}, fmt.Errorf("eventum scheduler bridge unavailable")
	}
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return eventumReviewSchedulerState{}, fmt.Errorf("empty swarm_id")
	}
	targetOwner := strings.TrimSpace(newOwnerID)
	if targetOwner == "" {
		targetOwner = r.wakeBridge.defaultWriterID
	}

	cur, found, err := r.wakeBridge.hostStore.GetSchedulerState(ctx, sid)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	if !found {
		if err := r.verifyCallerUnboundForMissingScope(sid, "eventum"); err != nil {
			return eventumReviewSchedulerState{}, err
		}
		cur, err = r.wakeBridge.hostStore.EnsureSchedulerState(ctx, sid, "legacy", r.legacyOwnerOrDefault())
		if err != nil {
			return eventumReviewSchedulerState{}, err
		}
	}
	if err := r.verifyCallerMayTransitionScope(sid, cur, "eventum"); err != nil {
		return cur, err
	}
	if cur.ActiveScheduler == "eventum" && !cur.AdmissionFrozen && cur.OwnerID == targetOwner {
		if !r.wakeBridge.admitScope(sid, cur.OwnerID, cur.SchedulerEpoch) {
			r.metrics.FencedRejections.Add(1)
			return cur, fmt.Errorf("%w: scope %s already owned by %s at epoch %d (instance retired)",
				errReviewSchedulerFenced, sid, cur.OwnerID, cur.SchedulerEpoch)
		}
		return cur, nil
	}
	if !cur.AdmissionFrozen {
		if _, err := r.wakeBridge.hostStore.FreezeSchedulerAdmission(ctx, sid, cur.ActiveScheduler, cur.SchedulerEpoch); err != nil {
			return eventumReviewSchedulerState{}, err
		}
	}
	expectedScheduler := cur.ActiveScheduler
	expectedEpoch := cur.SchedulerEpoch
	if r.afterFreezeHook != nil {
		r.afterFreezeHook(sid, "handoff")
	}

	r.wakeBridge.mu.Lock()
	defer r.wakeBridge.mu.Unlock()
	r.reconcileMu.Lock()
	defer r.reconcileMu.Unlock()
	lock, err := r.acquireScopeSchedulerLock(ctx, sid)
	if err != nil {
		return eventumReviewSchedulerState{}, fmt.Errorf("quiesce review scheduler lock for handoff (%s): %w", sid, err)
	}
	if lock != nil {
		defer func() { _ = lock.Release() }()
	}

	fresh, found, err := r.wakeBridge.hostStore.GetSchedulerState(ctx, sid)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	if !found || !fresh.AdmissionFrozen || fresh.ActiveScheduler != expectedScheduler || fresh.SchedulerEpoch != expectedEpoch {
		return eventumReviewSchedulerState{}, fmt.Errorf("%w: scope %s scheduler state changed during handoff", errReviewSchedulerFenced, sid)
	}
	if err := r.verifyCallerMayTransitionScope(sid, fresh, "eventum"); err != nil {
		return fresh, err
	}

	scope := evnectere.ReviewScope{SwarmID: sid, CallerPrincipal: r.principal}
	durCur, hasCur, err := r.store.LoadCursor(ctx, reviewwatch.ScopeKey(scope))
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
		fencedID := reviewFencedEpochWriterID(fresh.OwnerID, fresh.SchedulerEpoch)
		if _, err := r.wakeBridge.wakePort.FenceScopedWriter(ctx, cScope, ws.ActiveGeneration, fencedID); err != nil {
			return eventumReviewSchedulerState{}, fmt.Errorf("fence scoped writer at handoff: %w", err)
		}
	}

	baseline := &reviewHandoffBaseline{ScopeKey: cScopeKey, FloorSeq: handoffSeq}
	st, err := r.wakeBridge.hostStore.CommitSchedulerHandoff(
		ctx, sid, "eventum", targetOwner, fresh.OwnerID, fresh.SchedulerEpoch, string(durCur), handoffSeq, ws.ActiveGeneration, baseline,
	)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	r.wakeBridge.bindScopeAfterHandoff(sid, st.OwnerID, st.SchedulerEpoch)
	r.metrics.HandoffsCompleted.Add(1)
	log.Printf("[dag-runner] eventum_review_handoff swarm=%s from=%s(epoch=%d) to=%s(epoch=%d) cursor=%s seq=%d",
		sid, fresh.OwnerID, fresh.SchedulerEpoch, st.OwnerID, st.SchedulerEpoch, st.HandoffCursor, st.HandoffSeq)
	return st, nil
}

// RollbackToLegacy rejects callers already holding a mismatched in-memory lease
// for swarmID (Eventum or legacy) before freezing or creating state (unbound
// instances may perform controller rollbacks; administrative override from an
// already-bound retired instance is intentionally unsupported — use a fresh
// unbound instance), freezes the active review scheduler via epoch CAS,
// CAS, quiesces in-flight same- and cross-instance passes under
// wakeBridge.mu -> reconcileMu -> scopeSchedulerLock, validates the durable
// cursor, fences the retired epoch-bound Eventum writer, and restores legacy.
func (r *eventumReviewReconciler) RollbackToLegacy(ctx context.Context, swarmID, legacyOwnerID string) (eventumReviewSchedulerState, error) {
	if r == nil || r.wakeBridge == nil || r.wakeBridge.hostStore == nil {
		return eventumReviewSchedulerState{}, fmt.Errorf("eventum scheduler bridge unavailable")
	}
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return eventumReviewSchedulerState{}, fmt.Errorf("empty swarm_id")
	}
	targetLegacyOwner := strings.TrimSpace(legacyOwnerID)
	if targetLegacyOwner == "" {
		targetLegacyOwner = r.legacyOwnerOrDefault()
	}

	cur, found, err := r.wakeBridge.hostStore.GetSchedulerState(ctx, sid)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	if !found {
		if r.afterRollbackLookupNotFoundHook != nil {
			r.afterRollbackLookupNotFoundHook(sid)
		}
		if err := r.verifyCallerUnboundForMissingScope(sid, "legacy"); err != nil {
			return eventumReviewSchedulerState{}, err
		}
		st, err := r.wakeBridge.hostStore.EnsureSchedulerState(ctx, sid, "legacy", targetLegacyOwner)
		if err != nil {
			return eventumReviewSchedulerState{}, err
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
				errReviewSchedulerFenced, sid, cur.OwnerID, cur.SchedulerEpoch)
		}
		return cur, nil
	}
	if !cur.AdmissionFrozen {
		if _, err := r.wakeBridge.hostStore.FreezeSchedulerAdmission(ctx, sid, cur.ActiveScheduler, cur.SchedulerEpoch); err != nil {
			return eventumReviewSchedulerState{}, err
		}
	}
	expectedScheduler := cur.ActiveScheduler
	expectedEpoch := cur.SchedulerEpoch
	if r.afterFreezeHook != nil {
		r.afterFreezeHook(sid, "rollback")
	}

	r.wakeBridge.mu.Lock()
	defer r.wakeBridge.mu.Unlock()
	r.reconcileMu.Lock()
	defer r.reconcileMu.Unlock()
	lock, err := r.acquireScopeSchedulerLock(ctx, sid)
	if err != nil {
		return eventumReviewSchedulerState{}, fmt.Errorf("quiesce review scheduler lock for rollback (%s): %w", sid, err)
	}
	if lock != nil {
		defer func() { _ = lock.Release() }()
	}

	fresh, found, err := r.wakeBridge.hostStore.GetSchedulerState(ctx, sid)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	if !found || !fresh.AdmissionFrozen || fresh.ActiveScheduler != expectedScheduler || fresh.SchedulerEpoch != expectedEpoch {
		return eventumReviewSchedulerState{}, fmt.Errorf("%w: scope %s scheduler state changed during rollback", errReviewSchedulerFenced, sid)
	}
	if err := r.verifyCallerMayTransitionScope(sid, fresh, "legacy"); err != nil {
		return fresh, err
	}

	scope := evnectere.ReviewScope{SwarmID: sid, CallerPrincipal: r.principal}
	durCur, hasCur, err := r.store.LoadCursor(ctx, reviewwatch.ScopeKey(scope))
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	var handoffSeq uint64
	if hasCur {
		parsed, pErr := evnectere.ParseReviewCursorSeq(durCur)
		if pErr != nil {
			return eventumReviewSchedulerState{}, fmt.Errorf("parse rollback cursor %q: %w", durCur, pErr)
		}
		handoffSeq = parsed
	}

	cScope := r.wakeBridge.consumerScope(sid)
	ws, _, err := r.wakeBridge.wakePort.LookupScopedWake(ctx, cScope)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	if ws.ActiveGeneration > 0 {
		fencedID := reviewFencedEpochWriterID(fresh.OwnerID, fresh.SchedulerEpoch)
		if _, err := r.wakeBridge.wakePort.FenceScopedWriter(ctx, cScope, ws.ActiveGeneration, fencedID); err != nil {
			return eventumReviewSchedulerState{}, fmt.Errorf("fence retired Eventum writer on rollback: %w", err)
		}
	}

	st, err := r.wakeBridge.hostStore.CommitSchedulerHandoff(
		ctx, sid, "legacy", targetLegacyOwner, fresh.OwnerID, fresh.SchedulerEpoch, string(durCur), handoffSeq, ws.ActiveGeneration, nil,
	)
	if err != nil {
		return eventumReviewSchedulerState{}, err
	}
	r.bindLegacyScopeAfterRollback(sid, st.OwnerID, st.SchedulerEpoch)
	r.metrics.RollbacksCompleted.Add(1)
	return st, nil
}

// ReconcileViaScheduler dispatches one reconciliation pass honoring the single
// active scheduler registered for swarmID. It holds wakeBridge.mu, reconcileMu,
// and the cross-instance scopeSchedulerLock continuously from admission
// verification through WakePort consumption, acknowledgment, and settled-review fill.
func (r *eventumReviewReconciler) ReconcileViaScheduler(ctx context.Context, swarmID string) (reviewwatch.ReconcileReport, error) {
	if r == nil || r.wakeBridge == nil {
		return reviewwatch.ReconcileReport{}, fmt.Errorf("eventum scheduler bridge unavailable")
	}
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return reviewwatch.ReconcileReport{}, fmt.Errorf("empty swarm_id")
	}
	if r.beforeDispatchLockHook != nil {
		r.reconcileMu.Lock()
		_, preErr := r.verifyActiveScheduler(ctx, sid, "eventum", 0)
		r.reconcileMu.Unlock()
		if preErr != nil {
			return reviewwatch.ReconcileReport{}, preErr
		}
		r.beforeDispatchLockHook(sid)
	}
	r.wakeBridge.mu.Lock()
	defer r.wakeBridge.mu.Unlock()
	r.reconcileMu.Lock()
	defer r.reconcileMu.Unlock()
	if err := r.preCheckActiveSchedulerReadOnly(ctx, sid, "eventum"); err != nil {
		return reviewwatch.ReconcileReport{}, err
	}
	lock, err := r.acquireScopeSchedulerLock(ctx, sid)
	if err != nil {
		return reviewwatch.ReconcileReport{}, err
	}
	if lock != nil {
		defer func() { _ = lock.Release() }()
	}
	st, err := r.verifyActiveScheduler(ctx, sid, "eventum", 0)
	if err != nil {
		return reviewwatch.ReconcileReport{}, err
	}
	outcome, err := r.wakeBridge.reconcileViaWakePortLocked(ctx, sid, st.OwnerID, st.SchedulerEpoch, true, true)
	if err != nil {
		return outcome.Report, err
	}
	// Run offline settled-review fill only after successful WakePort commit, still
	// holding scopeSchedulerLock and re-verifying the exact active epoch.
	scope := evnectere.ReviewScope{SwarmID: sid, CallerPrincipal: r.principal}
	if outcome.Report.SnapshotUsed {
		delete(r.recovered, scope.SwarmID)
	}
	if !r.recovered[scope.SwarmID] {
		epoch := st.SchedulerEpoch
		if _, vErr := r.verifyActiveScheduler(ctx, sid, "eventum", epoch); vErr != nil {
			return outcome.Report, vErr
		}
		fencedPort := wrapFencedReviewPort(r.port, func(cCtx context.Context) error {
			_, vErr := r.verifyActiveScheduler(cCtx, sid, "eventum", epoch)
			return vErr
		})
		resyncFloor, rfErr := r.wakeBridge.hostStore.GetLastGapResyncSeq(ctx, sid)
		if rfErr != nil {
			return outcome.Report, rfErr
		}
		recoverFloor := max(resyncFloor, st.HandoffSeq)
		if recErr := recoverSettledReviewsFrom(ctx, fencedPort, r.store, r.clock, scope, recoverFloor); recErr == nil {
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
