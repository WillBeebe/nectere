package evidence

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence/internal/evidw5"
)

const (
	// MemoriaExportSchema identifies bounded verified outcome aggregate snapshots
	// exported to an approved Memoria room (Revision 5 §8.3).
	MemoriaExportSchema = "nectere/turnloop-memoria-outcomes/v1"

	// MaxMemoriaSnapshotBytes caps pinned advisory snapshot reads to prevent
	// unbounded memory allocation on malformed or adversarial files.
	MaxMemoriaSnapshotBytes = 4 << 20 // 4 MiB

	// MaxMemoriaAggregateRecords caps aggregate buckets inside one exported
	// Memoria snapshot.
	MaxMemoriaAggregateRecords = 256
)

// RoomPermission defines whether a specific Memoria room is approved to receive
// verified bounded outcome aggregates under allowed schema versions.
type RoomPermission struct {
	AllowExport    bool     `json:"allow_export"`
	AllowedSchemas []string `json:"allowed_schemas"`
}

// MemoriaPolicy governs optional Memoria publication. When nil, empty, or
// disallowing the target room/schema, private operational metrics stay intact
// and Memoria publication is skipped cleanly (Revision 5 §8.3).
type MemoriaPolicy struct {
	ApprovedRooms map[string]RoomPermission `json:"approved_rooms,omitempty"`
}

// CheckPublishAllowed enforces room approval and schema allowlist fail-closed.
func (p MemoriaPolicy) CheckPublishAllowed(room, schema string) error {
	roomErr := validateRoomName(room)
	perm, ok := p.ApprovedRooms[room]
	code, err := evidw5.TryCheckPublishAllowed(roomErr == nil, ok, ok && perm.AllowExport, ok && slices.Contains(perm.AllowedSchemas, schema))
	if err != nil {
		return fmt.Errorf("%w: publish policy check failed: %v", ErrPermissionDenied, err)
	}
	switch code {
	case 1:
		return fmt.Errorf("%w: %v", ErrRoomNotApproved, roomErr)
	case 2:
		return fmt.Errorf("%w: room %q is not in approved_rooms", ErrRoomNotApproved, room)
	case 3:
		return fmt.Errorf("%w: export disabled for room %q", ErrPermissionDenied, room)
	case 4:
		return fmt.Errorf("%w: schema %q not allowed in room %q", ErrPermissionDenied, schema, room)
	}
	return nil
}

// AdvisoryCheckResult reports the fail-closed evaluation of a MemoriaPin.
type AdvisoryCheckResult struct {
	Usable        bool                `json:"usable"`
	Abstained     bool                `json:"abstained"`
	Reason        contract.ReasonCode `json:"reason"`
	Room          string              `json:"room,omitempty"`
	VersionSHA256 string              `json:"version_sha256,omitempty"`
	Tampered      bool                `json:"tampered,omitempty"`
	Detail        string              `json:"detail,omitempty"`
}

// CheckMemoriaPin enforces Revision 5 §8.3 and memoria/docs/advisory-boundary.md:
// Memoria is strictly advisory (verified via Fari CallerMemoria authority), and
// nil, malformed, untrusted, stale, future-dated, or tied pins abstain fail-closed.
func CheckMemoriaPin(pin *contract.MemoriaPin, nowUTC time.Time) AdvisoryCheckResult {
	callerAllowed := contract.CheckCallerAuthority(contract.CallerMemoria, contract.OpAdvise) == nil
	abstain := false
	var reason contract.ReasonCode
	pinShaOK := false
	roomOK := false
	if callerAllowed {
		abstain, reason = pin.ShouldAbstain(nowUTC)
		if pin != nil {
			pinShaOK = isLowerHex64(pin.VersionSHA256)
			if !abstain {
				roomOK = validateRoomName(pin.Room) == nil
			}
		}
	}
	eval, err := evidw5.TryClassifyMemoriaPin(callerAllowed, abstain, pin == nil, pinShaOK, roomOK)
	if err != nil {
		return AdvisoryCheckResult{
			Abstained: true,
			Reason:    contract.ReasonMissingEvidence,
			Detail:    "memoria pin evaluation failed",
		}
	}
	switch eval.Code {
	case 1:
		return AdvisoryCheckResult{
			Abstained: true,
			Reason:    contract.ReasonAuthorityExceeded,
			Detail:    "memoria advisory authority denied",
		}
	case 2:
		res := AdvisoryCheckResult{
			Abstained: true,
			Reason:    reason,
			Detail:    abstainDetail(pin, nowUTC, reason),
		}
		if eval.KeepRoom && pin != nil {
			res.Room = SanitizeMetricLabel(pin.Room)
		}
		if eval.KeepSha && pin != nil {
			res.VersionSHA256 = pin.VersionSHA256
		}
		return res
	case 3:
		return AdvisoryCheckResult{
			Abstained: true,
			Reason:    contract.ReasonMissingEvidence,
			Detail:    "invalid memoria room name",
		}
	default:
		return AdvisoryCheckResult{
			Usable:        eval.Usable,
			Abstained:     eval.Abstained,
			Reason:        contract.ReasonOK,
			Room:          pin.Room,
			VersionSHA256: pin.VersionSHA256,
		}
	}
}

func abstainDetail(pin *contract.MemoriaPin, nowUTC time.Time, reason contract.ReasonCode) string {
	if pin == nil {
		return AppMemoriaAbstainDetail(true, false, false, false, false, false)
	}
	return AppMemoriaAbstainDetail(false, pin.Trusted, isLowerHex64(pin.VersionSHA256), reason == contract.ReasonStaleAuthority, nowUTC.Before(pin.ObservedAt), pin.Tied)
}

// MemoriaAggregateRecord is one privacy-safe, bounded verified outcome bucket
// tagged ONLY by workload class, sanitized policy version, and sanitized
// profile ID (Revision 5 §8.3). Raw prompts, transcripts, host paths, entity
// IDs, forecasts, and unchosen alternatives are structurally absent.
type MemoriaAggregateRecord struct {
	WorkloadClass          contract.WorkClass `json:"workload_class"`
	PolicyVersion          string             `json:"policy_version"`
	ProfileID              string             `json:"profile_id,omitempty"`
	ObservedCount          uint64             `json:"observed_count"`
	VerifiedProgressCount  uint64             `json:"verified_progress_count"`
	RejectedCount          uint64             `json:"rejected_count"`
	TimeoutCount           uint64             `json:"timeout_count"`
	RolledBackCount        uint64             `json:"rolled_back_count"`
	InconclusiveCount      uint64             `json:"inconclusive_count"`
	AcceptedOutputsTotal   uint64             `json:"accepted_outputs_total"`
	VerifiedCheckpointsSum uint64             `json:"verified_checkpoints_sum"`
	ObservedCPUMsSum       int64              `json:"observed_cpu_ms_sum"`
	ObservedCPUSamples     uint64             `json:"observed_cpu_samples"`
	PeakMemoryMiB          int64              `json:"peak_memory_mib"`
}

// Validate checks record bounds and sanitized label safety via Fari 5.
func (r MemoriaAggregateRecord) Validate() error {
	sumStatus := r.VerifiedProgressCount + r.RejectedCount + r.TimeoutCount + r.RolledBackCount + r.InconclusiveCount
	res := AppValidateMemoriaAggRecord(
		r.WorkloadClass.Valid(),
		r.PolicyVersion != "" && SanitizeMetricLabel(r.PolicyVersion) == r.PolicyVersion,
		r.ProfileID == "" || SanitizeMetricLabel(r.ProfileID) == r.ProfileID,
		r.ObservedCount, sumStatus, r.ObservedCPUMsSum, r.PeakMemoryMiB,
	)
	if !res.F0 {
		if res.F1 == "public_safety" {
			return fmt.Errorf("%w: %s", contract.ErrPublicSafetyViolation, res.F2)
		}
		return fmt.Errorf("%w: %s", contract.ErrInvalidDecision, res.F2)
	}
	return nil
}

// MemoriaOutcomeSnapshot is the canonical immutable JSON artifact written to
// <room>/<sha256>.json under Design B content addressing.
type MemoriaOutcomeSnapshot struct {
	Schema            string                   `json:"schema"`
	Room              string                   `json:"room"`
	PrevVersion       string                   `json:"prev_version_sha256,omitempty"`
	GeneratedAtUTC    time.Time                `json:"generated_at_utc"`
	ContainsForecasts bool                     `json:"contains_forecasts"`
	ContainsHeldOut   bool                     `json:"contains_held_out"`
	Records           []MemoriaAggregateRecord `json:"records"`
}

// Validate enforces schema, room, non-forecast, non-held-out, and record bounds via Fari 5.
func (s MemoriaOutcomeSnapshot) Validate() error {
	if s.Schema == MemoriaExportSchema {
		if err := validateRoomName(s.Room); err != nil {
			return fmt.Errorf("%w: %v", ErrRoomNotApproved, err)
		}
	}
	if res := AppValidateMemoriaSnapHeader(
		s.Schema == MemoriaExportSchema, s.PrevVersion == "" || isLowerHex64(s.PrevVersion),
		s.GeneratedAtUTC.IsZero(), s.ContainsForecasts, s.ContainsHeldOut, int64(len(s.Records)), MaxMemoriaAggregateRecords,
	); !res.F0 {
		switch res.F1 {
		case "incompatible_schema":
			return fmt.Errorf("%w: %s", contract.ErrIncompatibleSchema, res.F2)
		case "forecast":
			return fmt.Errorf("%w: %s", ErrForecastAsObservation, res.F2)
		case "held_out":
			return fmt.Errorf("%w: %s", ErrHeldOutExcluded, res.F2)
		default:
			return fmt.Errorf("%w: %s", ErrTamperedSnapshot, res.F2)
		}
	}
	for i, rec := range s.Records {
		if err := rec.Validate(); err != nil {
			return fmt.Errorf("records[%d]: %w", i, err)
		}
	}
	if err := AuditPublicPayload(s); err != nil {
		return fmt.Errorf("public audit failed: %w", err)
	}
	return nil
}

// OpenPinnedOutcomeSnapshot reads ONLY the pinned immutable snapshot
// <room>/<version_sha256>.json from root (never following <room>/current),
// verifies size bounds, SHA-256 digest, canonical JSON round-trip, and schema
// invariants. Any fault causes fail-closed abstention.
func OpenPinnedOutcomeSnapshot(root fs.FS, pin *contract.MemoriaPin, nowUTC time.Time) (MemoriaOutcomeSnapshot, AdvisoryCheckResult) {
	check := CheckMemoriaPin(pin, nowUTC)
	if check.Abstained {
		return MemoriaOutcomeSnapshot{}, check
	}
	if root == nil {
		return MemoriaOutcomeSnapshot{}, AdvisoryCheckResult{
			Abstained:     true,
			Reason:        contract.ReasonMissingEvidence,
			Room:          pin.Room,
			VersionSHA256: pin.VersionSHA256,
			Detail:        "memoria snapshot filesystem is nil",
		}
	}

	// Strictly pinned path: never open or follow <room>/current.
	relPath := path.Join(pin.Room, pin.VersionSHA256+".json")
	f, err := root.Open(relPath)
	if err != nil {
		return MemoriaOutcomeSnapshot{}, AdvisoryCheckResult{
			Abstained:     true,
			Reason:        contract.ReasonMissingEvidence,
			Room:          pin.Room,
			VersionSHA256: pin.VersionSHA256,
			Detail:        "pinned memoria snapshot unavailable",
		}
	}
	defer f.Close()

	limited := io.LimitReader(f, MaxMemoriaSnapshotBytes+1)
	raw, err := io.ReadAll(limited)
	if err != nil {
		return MemoriaOutcomeSnapshot{}, AdvisoryCheckResult{
			Abstained:     true,
			Reason:        contract.ReasonMissingEvidence,
			Room:          pin.Room,
			VersionSHA256: pin.VersionSHA256,
			Detail:        "failed reading pinned memoria snapshot",
		}
	}
	if len(raw) > MaxMemoriaSnapshotBytes {
		return MemoriaOutcomeSnapshot{}, AdvisoryCheckResult{
			Abstained:     true,
			Reason:        contract.ReasonMissingEvidence,
			Room:          pin.Room,
			VersionSHA256: pin.VersionSHA256,
			Tampered:      true,
			Detail:        "pinned memoria snapshot exceeds size limit",
		}
	}

	sum := sha256.Sum256(raw)
	gotHex := hex.EncodeToString(sum[:])
	if gotHex != pin.VersionSHA256 {
		return MemoriaOutcomeSnapshot{}, AdvisoryCheckResult{
			Abstained:     true,
			Reason:        contract.ReasonMissingEvidence,
			Room:          pin.Room,
			VersionSHA256: pin.VersionSHA256,
			Tampered:      true,
			Detail:        "pinned memoria snapshot sha256 mismatch",
		}
	}

	var snap MemoriaOutcomeSnapshot
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&snap); err != nil {
		return MemoriaOutcomeSnapshot{}, AdvisoryCheckResult{
			Abstained:     true,
			Reason:        contract.ReasonMissingEvidence,
			Room:          pin.Room,
			VersionSHA256: pin.VersionSHA256,
			Tampered:      true,
			Detail:        "pinned memoria snapshot failed strict decode",
		}
	}
	// Reject trailing tokens after the JSON object.
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return MemoriaOutcomeSnapshot{}, AdvisoryCheckResult{
			Abstained:     true,
			Reason:        contract.ReasonMissingEvidence,
			Room:          pin.Room,
			VersionSHA256: pin.VersionSHA256,
			Tampered:      true,
			Detail:        "pinned memoria snapshot has trailing bytes",
		}
	}

	// Verify canonical encoding so non-canonical payloads cannot masquerade.
	canonical, err := json.Marshal(snap)
	if err != nil || !bytes.Equal(bytes.TrimRight(raw, "\n"), canonical) {
		return MemoriaOutcomeSnapshot{}, AdvisoryCheckResult{
			Abstained:     true,
			Reason:        contract.ReasonMissingEvidence,
			Room:          pin.Room,
			VersionSHA256: pin.VersionSHA256,
			Tampered:      true,
			Detail:        "pinned memoria snapshot is non-canonical",
		}
	}

	if snap.Room != pin.Room {
		return MemoriaOutcomeSnapshot{}, AdvisoryCheckResult{
			Abstained:     true,
			Reason:        contract.ReasonMissingEvidence,
			Room:          pin.Room,
			VersionSHA256: pin.VersionSHA256,
			Tampered:      true,
			Detail:        "pinned memoria snapshot room mismatch",
		}
	}
	if err := snap.Validate(); err != nil {
		return MemoriaOutcomeSnapshot{}, AdvisoryCheckResult{
			Abstained:     true,
			Reason:        contract.ReasonMissingEvidence,
			Room:          pin.Room,
			VersionSHA256: pin.VersionSHA256,
			Tampered:      true,
			Detail:        "pinned memoria snapshot failed validation",
		}
	}

	return snap, AdvisoryCheckResult{
		Usable:        true,
		Abstained:     false,
		Reason:        contract.ReasonOK,
		Room:          pin.Room,
		VersionSHA256: pin.VersionSHA256,
	}
}

// ExportCandidate pairs a contract.Outcome with provenance flags used to keep
// predicted/forecast outcomes and held-out evaluation traces strictly out of
// observed streams and Memoria training inputs (Revision 5 §8.3).
type ExportCandidate struct {
	Outcome         contract.Outcome `json:"outcome"`
	IsForecast      bool             `json:"is_forecast,omitempty"`
	SourcePredicted bool             `json:"source_predicted,omitempty"`
	PredictedLabel  string           `json:"predicted_label,omitempty"`
	IsHeldOut       bool             `json:"is_held_out,omitempty"`
}

// ValidateObservedOutcome enforces Revision 5 §8.3: predicted/forecast outcomes
// can NEVER enter the observed outcome stream.
func ValidateObservedOutcome(c ExportCandidate) error {
	badKind := ""
	for _, ref := range c.Outcome.EvidenceRefs {
		if isForecastEvidenceKind(ref.Kind) {
			badKind = ref.Kind
			break
		}
	}
	code, err := evidw5.TryValidateObservedOutcomeFlags(c.IsForecast, c.SourcePredicted, strings.TrimSpace(c.PredictedLabel) != "", badKind != "")
	if err != nil {
		return fmt.Errorf("%w: observed outcome check failed: %v", ErrForecastAsObservation, err)
	}
	switch code {
	case 1:
		return ErrForecastAsObservation
	case 2:
		return fmt.Errorf("%w: evidence kind %q marks predicted outcome", ErrForecastAsObservation, badKind)
	}
	return c.Outcome.Validate()
}

// ValidateExportCandidate enforces both observed-outcome integrity AND held-out
// evaluation exclusion before aggregating records for Memoria publication.
func ValidateExportCandidate(c ExportCandidate) error {
	obsErr := ValidateObservedOutcome(c)
	code, err := evidw5.TryValidateExportCandidateFlags(obsErr == nil, c.IsHeldOut, c.Outcome.WorkloadClass.Valid())
	if err != nil {
		return fmt.Errorf("%w: export candidate check failed: %v", contract.ErrInvalidDecision, err)
	}
	switch code {
	case 1:
		return obsErr
	case 2:
		return ErrHeldOutExcluded
	case 3:
		return fmt.Errorf("%w: Memoria export requires valid workload_class", contract.ErrInvalidDecision)
	}
	return nil
}

func isForecastEvidenceKind(kind string) bool {
	low := strings.ToLower(strings.TrimSpace(kind))
	if len(low) > 64 || !utf8.ValidString(low) {
		return false
	}
	ok, err := evidw5.TryIsForecastEvidenceKind(low)
	if err != nil {
		return false
	}
	return ok
}

// AggregateVerifiedOutcomes collapses observed, non-held-out outcomes into
// bounded MemoriaAggregateRecord buckets tagged strictly by (WorkloadClass,
// sanitized PolicyVersion, sanitized ProfileID). Forecasts, unchosen
// alternatives, raw IDs, and held-out traces are excluded.
func AggregateVerifiedOutcomes(candidates []ExportCandidate) (records []MemoriaAggregateRecord, forecastsRejected int, heldOutExcluded int, err error) {
	type bucketKey struct {
		class   contract.WorkClass
		policy  string
		profile string
	}
	buckets := make(map[bucketKey]*MemoriaAggregateRecord)

	for _, c := range candidates {
		if err := ValidateObservedOutcome(c); err != nil {
			if errors.Is(err, ErrForecastAsObservation) {
				forecastsRejected++
				return nil, forecastsRejected, heldOutExcluded, err
			}
			return nil, forecastsRejected, heldOutExcluded, err
		}
		if c.IsHeldOut {
			heldOutExcluded++
			continue
		}
		if !c.Outcome.WorkloadClass.Valid() {
			continue
		}

		policy := SanitizeMetricLabel(c.Outcome.PolicyVersion)
		profile := ""
		if c.Outcome.ProfileID != "" {
			profile = SanitizeMetricLabel(c.Outcome.ProfileID)
		}
		key := bucketKey{
			class:   c.Outcome.WorkloadClass,
			policy:  policy,
			profile: profile,
		}
		rec, ok := buckets[key]
		if !ok {
			overflow, ovErr := evidw5.TryAggregateBucketOverflow(ok, int64(len(buckets)), MaxMemoriaAggregateRecords)
			if ovErr != nil {
				return nil, forecastsRejected, heldOutExcluded, fmt.Errorf("%w: aggregate bucket check failed: %v", contract.ErrInvalidDecision, ovErr)
			}
			if overflow {
				// Fold overflow policy/profile variants into bounded "other" bucket.
				key.policy = OtherLabel
				key.profile = ""
				rec, ok = buckets[key]
			}
			if !ok {
				rec = &MemoriaAggregateRecord{
					WorkloadClass: key.class,
					PolicyVersion: key.policy,
					ProfileID:     key.profile,
				}
				buckets[key] = rec
			}
		}

		usageKnown := c.Outcome.ObservedUsage != nil && c.Outcome.ObservedUsage.Known
		var cpuMs, peakMem int64
		if usageKnown {
			cpuMs = c.Outcome.ObservedUsage.CPUDuration.Milliseconds()
			peakMem = c.Outcome.ObservedUsage.PeakMemoryMiB
		}
		statusStr := string(c.Outcome.Status)
		if len(statusStr) > 32 || !utf8.ValidString(statusStr) {
			statusStr = ""
		}
		accOut := uint64(0)
		if c.Outcome.VerifiedProgress.AcceptedOutputs > 0 {
			accOut = uint64(c.Outcome.VerifiedProgress.AcceptedOutputs)
		}
		verCP := uint64(0)
		if c.Outcome.VerifiedProgress.VerifiedCheckpoints > 0 {
			verCP = uint64(c.Outcome.VerifiedProgress.VerifiedCheckpoints)
		}
		nextAgg, aggErr := evidw5.TryAccumulateMemoriaAggregate(
			evidw5.MemoriaAggState{
				ObservedCount:          rec.ObservedCount,
				VerifiedProgressCount:  rec.VerifiedProgressCount,
				RejectedCount:          rec.RejectedCount,
				TimeoutCount:           rec.TimeoutCount,
				RolledBackCount:        rec.RolledBackCount,
				InconclusiveCount:      rec.InconclusiveCount,
				AcceptedOutputsTotal:   rec.AcceptedOutputsTotal,
				VerifiedCheckpointsSum: rec.VerifiedCheckpointsSum,
				ObservedCpuMsSum:       rec.ObservedCPUMsSum,
				ObservedCpuSamples:     rec.ObservedCPUSamples,
				PeakMemoryMib:          rec.PeakMemoryMiB,
			},
			statusStr, accOut, verCP, usageKnown, cpuMs, peakMem,
		)
		if aggErr == nil && !nextAgg.Overflow {
			rec.ObservedCount = nextAgg.ObservedCount
			rec.VerifiedProgressCount = nextAgg.VerifiedProgressCount
			rec.RejectedCount = nextAgg.RejectedCount
			rec.TimeoutCount = nextAgg.TimeoutCount
			rec.RolledBackCount = nextAgg.RolledBackCount
			rec.InconclusiveCount = nextAgg.InconclusiveCount
			rec.AcceptedOutputsTotal = nextAgg.AcceptedOutputsTotal
			rec.VerifiedCheckpointsSum = nextAgg.VerifiedCheckpointsSum
			rec.ObservedCPUMsSum = nextAgg.ObservedCpuMsSum
			rec.ObservedCPUSamples = nextAgg.ObservedCpuSamples
			rec.PeakMemoryMiB = nextAgg.PeakMemoryMib
		} else {
			rec.ObservedCount++
			switch c.Outcome.Status {
			case contract.OutcomeVerifiedProgress:
				rec.VerifiedProgressCount++
			case contract.OutcomeRejected:
				rec.RejectedCount++
			case contract.OutcomeTimeout:
				rec.TimeoutCount++
			case contract.OutcomeRolledBack:
				rec.RolledBackCount++
			case contract.OutcomeInconclusive:
				rec.InconclusiveCount++
			}
			rec.AcceptedOutputsTotal += uint64(c.Outcome.VerifiedProgress.AcceptedOutputs)
			rec.VerifiedCheckpointsSum += uint64(c.Outcome.VerifiedProgress.VerifiedCheckpoints)
			if usageKnown {
				rec.ObservedCPUSamples++
				rec.ObservedCPUMsSum += cpuMs
				if peakMem > rec.PeakMemoryMiB {
					rec.PeakMemoryMiB = peakMem
				}
			}
		}
	}

	records = make([]MemoriaAggregateRecord, 0, len(buckets))
	for _, rec := range buckets {
		if err := rec.Validate(); err != nil {
			return nil, forecastsRejected, heldOutExcluded, err
		}
		records = append(records, *rec)
	}
	slices.SortFunc(records, func(a, b MemoriaAggregateRecord) int {
		if a.WorkloadClass != b.WorkloadClass {
			return strings.Compare(string(a.WorkloadClass), string(b.WorkloadClass))
		}
		if a.PolicyVersion != b.PolicyVersion {
			return strings.Compare(a.PolicyVersion, b.PolicyVersion)
		}
		return strings.Compare(a.ProfileID, b.ProfileID)
	})
	return records, forecastsRejected, heldOutExcluded, nil
}

// PublishHook enables deterministic testing of crash/interruption recovery on
// BOTH sides of the Memoria visibility boundary (the atomic rename of
// <room>/current). All fields are optional and nil in production.
type PublishHook struct {
	BeforeVersionRename func(versionSHA256 string) error
	BeforeCurrentRename func(versionSHA256 string) error
	AfterCurrentRename  func(versionSHA256 string) error
}

// ExportResult summarizes one verified Memoria snapshot publication attempt.
type ExportResult struct {
	Published     bool      `json:"published"`
	Skipped       bool      `json:"skipped,omitempty"`
	SkipReason    string    `json:"skip_reason,omitempty"`
	Room          string    `json:"room,omitempty"`
	VersionSHA256 string    `json:"version_sha256,omitempty"`
	PrevVersion   string    `json:"prev_version_sha256,omitempty"`
	RecordCount   int       `json:"record_count"`
	SnapshotBytes int       `json:"snapshot_bytes,omitempty"`
	PublishedAt   time.Time `json:"published_at,omitempty"`
}

type publishLockPayload struct {
	TargetVersion string    `json:"target_version"`
	ExpectedPrev  string    `json:"expected_prev,omitempty"`
	StartedAtUTC  time.Time `json:"started_at_utc"`
}

// PublishVerifiedSnapshot atomically writes a verified, canonical, SHA-256
// content-addressed MemoriaOutcomeSnapshot to <dir>/<room>/<version>.json and
// advances <dir>/<room>/current using compare-and-swap on expectedPrev.
//
// Visibility-point invariant:
//   - Before os.Rename(.current.tmp, current): <room>/current remains at
//     expectedPrev. Interruption before this rename leaves <room>/current
//     unchanged; RecoverPublishLock cleans stale lock/temp files so retry
//     succeeds cleanly with the exact same expectedPrev.
//   - After os.Rename(.current.tmp, current): <room>/<V>.json is already
//     fsynced and immutable, and <room>/current atomically points to V.
//     Interruption after this rename (before lock removal) leaves one
//     consistent visible version V; RecoverPublishLock validates <V>.json,
//     cleans the lock, and returns V.
func PublishVerifiedSnapshot(
	dir string,
	room string,
	expectedPrev string,
	records []MemoriaAggregateRecord,
	nowUTC time.Time,
	policy MemoriaPolicy,
	hook *PublishHook,
) (ExportResult, error) {
	if err := policy.CheckPublishAllowed(room, MemoriaExportSchema); err != nil {
		cleanReason, _ := SanitizePublicText(err.Error(), "memoria export skipped")
		return ExportResult{
			Skipped:    true,
			SkipReason: cleanReason,
			Room:       SanitizeMetricLabel(room),
		}, err
	}
	if strings.TrimSpace(dir) == "" {
		return ExportResult{}, fmt.Errorf("%w: empty memoria directory", ErrRoomNotApproved)
	}
	if expectedPrev != "" && !isLowerHex64(expectedPrev) {
		return ExportResult{}, fmt.Errorf("%w: invalid expected_prev %q", ErrStaleBaseSnapshot, expectedPrev)
	}
	if nowUTC.IsZero() {
		nowUTC = time.Now().UTC()
	}

	snap := MemoriaOutcomeSnapshot{
		Schema:            MemoriaExportSchema,
		Room:              room,
		PrevVersion:       expectedPrev,
		GeneratedAtUTC:    nowUTC.UTC(),
		ContainsForecasts: false,
		ContainsHeldOut:   false,
		Records:           slices.Clone(records),
	}
	if err := snap.Validate(); err != nil {
		return ExportResult{}, err
	}
	canonical, err := json.Marshal(snap)
	if err != nil {
		return ExportResult{}, fmt.Errorf("marshal memoria snapshot: %w", err)
	}
	if len(canonical) > MaxMemoriaSnapshotBytes {
		return ExportResult{}, fmt.Errorf("%w: snapshot size %d exceeds max %d", ErrTamperedSnapshot, len(canonical), MaxMemoriaSnapshotBytes)
	}
	sum := sha256.Sum256(canonical)
	versionHex := hex.EncodeToString(sum[:])

	roomDir := filepath.Join(dir, room)
	if err := os.MkdirAll(roomDir, 0o750); err != nil {
		return ExportResult{}, fmt.Errorf("create room dir: %w", err)
	}

	lockPath := filepath.Join(roomDir, ".publishing")
	lockBytes, err := json.Marshal(publishLockPayload{
		TargetVersion: versionHex,
		ExpectedPrev:  expectedPrev,
		StartedAtUTC:  nowUTC.UTC(),
	})
	if err != nil {
		return ExportResult{}, err
	}
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return ExportResult{}, fmt.Errorf("acquire publish lock: %w", err)
	}
	if _, err := lockFile.Write(lockBytes); err != nil {
		_ = lockFile.Close()
		_ = os.Remove(lockPath)
		return ExportResult{}, fmt.Errorf("write publish lock: %w", err)
	}
	_ = lockFile.Sync()
	if err := lockFile.Close(); err != nil {
		_ = os.Remove(lockPath)
		return ExportResult{}, fmt.Errorf("close publish lock: %w", err)
	}

	// Keep lock on injected hook failure so crash-recovery tests can inspect
	// exact interrupted state on disk; clean lock on normal errors or completion.
	keepLockForSimulatedCrash := false
	defer func() {
		if !keepLockForSimulatedCrash {
			_ = os.Remove(lockPath)
		}
	}()

	// CAS check against current pointer.
	currentPath := filepath.Join(roomDir, "current")
	liveCurrent, err := readCurrentPointer(currentPath)
	if err != nil {
		return ExportResult{}, err
	}
	if liveCurrent != expectedPrev {
		return ExportResult{}, fmt.Errorf("%w: expected %q, live %q", ErrStaleBaseSnapshot, expectedPrev, liveCurrent)
	}

	// Write immutable content-addressed version file via temp + fsync + rename.
	versionPath := filepath.Join(roomDir, versionHex+".json")
	tmpVersionPath := filepath.Join(roomDir, ".tmp-"+versionHex+".json")
	if err := writeFsyncFile(tmpVersionPath, canonical, 0o640); err != nil {
		_ = os.Remove(tmpVersionPath)
		return ExportResult{}, fmt.Errorf("write temp snapshot: %w", err)
	}
	if hook != nil && hook.BeforeVersionRename != nil {
		if err := hook.BeforeVersionRename(versionHex); err != nil {
			keepLockForSimulatedCrash = true
			return ExportResult{}, err
		}
	}
	if err := os.Rename(tmpVersionPath, versionPath); err != nil {
		_ = os.Remove(tmpVersionPath)
		return ExportResult{}, fmt.Errorf("commit immutable snapshot: %w", err)
	}
	_ = syncDir(roomDir)

	// Stage new current pointer before the atomic visibility rename.
	tmpCurrentPath := filepath.Join(roomDir, ".current.tmp")
	if err := writeFsyncFile(tmpCurrentPath, []byte(versionHex+"\n"), 0o640); err != nil {
		_ = os.Remove(tmpCurrentPath)
		return ExportResult{}, fmt.Errorf("stage current pointer: %w", err)
	}
	if hook != nil && hook.BeforeCurrentRename != nil {
		if err := hook.BeforeCurrentRename(versionHex); err != nil {
			keepLockForSimulatedCrash = true
			return ExportResult{}, err
		}
	}

	// === VISIBILITY POINT ===
	// Atomic rename makes versionHex the live current pointer for room.
	if err := os.Rename(tmpCurrentPath, currentPath); err != nil {
		_ = os.Remove(tmpCurrentPath)
		return ExportResult{}, fmt.Errorf("advance current pointer: %w", err)
	}
	_ = syncDir(roomDir)

	if hook != nil && hook.AfterCurrentRename != nil {
		if err := hook.AfterCurrentRename(versionHex); err != nil {
			keepLockForSimulatedCrash = true
			return ExportResult{}, err
		}
	}

	return ExportResult{
		Published:     true,
		Room:          room,
		VersionSHA256: versionHex,
		PrevVersion:   expectedPrev,
		RecordCount:   len(snap.Records),
		SnapshotBytes: len(canonical),
		PublishedAt:   nowUTC.UTC(),
	}, nil
}

// RecoverPublishLock reconciles an interrupted Memoria publication on either
// side of the <room>/current visibility boundary:
//   - Removes stale temporary files (.tmp-*.json, .current.tmp) and .publishing.
//   - Verifies that if <room>/current exists, its target <version>.json exists
//     and matches its SHA-256 digest.
//   - Returns the single consistent live version SHA-256 (or "" if no version
//     has ever become visible).
func RecoverPublishLock(dir, room string) (string, error) {
	if err := validateRoomName(room); err != nil {
		return "", fmt.Errorf("%w: %v", ErrRoomNotApproved, err)
	}
	roomDir := filepath.Join(dir, room)
	entries, err := os.ReadDir(roomDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil
		}
		return "", err
	}

	// Clean any uncommitted temporary files left by a crash before visibility.
	for _, e := range entries {
		name := e.Name()
		if name == ".current.tmp" || strings.HasPrefix(name, ".tmp-") {
			_ = os.Remove(filepath.Join(roomDir, name))
		}
	}

	currentPath := filepath.Join(roomDir, "current")
	liveCurrent, err := readCurrentPointer(currentPath)
	if err != nil {
		return "", err
	}
	if liveCurrent != "" {
		// Verify the visible version file is intact and SHA-256 valid.
		versionPath := filepath.Join(roomDir, liveCurrent+".json")
		raw, err := os.ReadFile(versionPath)
		if err != nil {
			return "", fmt.Errorf("%w: live current %s missing target file: %v", ErrTamperedSnapshot, liveCurrent, err)
		}
		sum := sha256.Sum256(raw)
		if hex.EncodeToString(sum[:]) != liveCurrent {
			return "", fmt.Errorf("%w: live current %s digest mismatch", ErrTamperedSnapshot, liveCurrent)
		}
	}

	// Remove .publishing lock only after verifying live state integrity.
	lockPath := filepath.Join(roomDir, ".publishing")
	if err := os.Remove(lockPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("remove publish lock: %w", err)
	}
	_ = syncDir(roomDir)
	return liveCurrent, nil
}

// PolicyReplayMetrics captures held-out offline replay / canary outcomes used
// to gate policy or model promotions against the deterministic control
// (Revision 5 §§8.3, 8.5).
type PolicyReplayMetrics struct {
	PolicyVersion         string        `json:"policy_version"`
	HeldOutEvaluated      bool          `json:"held_out_evaluated"`
	VerifiedCompletions   uint64        `json:"verified_completions"`
	MedianCompletionTime  time.Duration `json:"median_completion_time_ns"`
	MissedTaskSeconds     float64       `json:"missed_task_seconds"`
	CompletionsPerCPUHour float64       `json:"completions_per_cpu_hour"`
	ReworkCount           uint64        `json:"rework_count"`
	FailedAttempts        uint64        `json:"failed_attempts"`
	Timeouts              uint64        `json:"timeouts"`
	AbandonedRuns         uint64        `json:"abandoned_runs"`
	ExtraBillableCalls    uint64        `json:"extra_billable_calls"`
}

// PolicyComparisonReport is the explicit promotion verdict comparing a
// candidate policy against the deterministic control baseline.
type PolicyComparisonReport struct {
	Promote         bool     `json:"promote"`
	BaselinePolicy  string   `json:"baseline_policy"`
	CandidatePolicy string   `json:"candidate_policy"`
	Improvements    []string `json:"improvements,omitempty"`
	BlockingReasons []string `json:"blocking_reasons,omitempty"`
}

// ComparePolicyReplays enforces Revision 5 §8.3 / §8.5 promotion discipline via Fari 5.
func ComparePolicyReplays(baseline, candidate PolicyReplayMetrics) PolicyComparisonReport {
	res := AppComparePolicyReplays(
		candidate.HeldOutEvaluated, baseline.VerifiedCompletions, candidate.VerifiedCompletions,
		int64(baseline.MedianCompletionTime), int64(candidate.MedianCompletionTime),
		evFiniteFloat(baseline.MissedTaskSeconds), evFiniteFloat(candidate.MissedTaskSeconds),
		evFiniteFloat(baseline.CompletionsPerCPUHour), evFiniteFloat(candidate.CompletionsPerCPUHour),
		baseline.ReworkCount, candidate.ReworkCount, baseline.FailedAttempts, candidate.FailedAttempts,
		baseline.Timeouts, candidate.Timeouts, baseline.AbandonedRuns, candidate.AbandonedRuns, candidate.ExtraBillableCalls,
	)
	var imps, blks []string
	if len(res.Improvements) > 0 {
		imps = res.Improvements
	}
	if len(res.BlockingReasons) > 0 {
		blks = res.BlockingReasons
	}
	return PolicyComparisonReport{
		Promote: res.Promote, BaselinePolicy: SanitizeMetricLabel(baseline.PolicyVersion),
		CandidatePolicy: SanitizeMetricLabel(candidate.PolicyVersion), Improvements: imps, BlockingReasons: blks,
	}
}

func validateRoomName(room string) error {
	if res := AppValidateRoomNameSyntax(evClampStr(room, 128), int64(len(room)), strings.IndexByte(room, 0) >= 0); !res.F0 {
		return fmt.Errorf("%s", res.F1)
	}
	if SanitizeMetricLabel(room) != room {
		return fmt.Errorf("room name %q is not a safe label", room)
	}
	return nil
}

func readCurrentPointer(currentPath string) (string, error) {
	raw, err := os.ReadFile(currentPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil
		}
		return "", fmt.Errorf("read current pointer: %w", err)
	}
	ver := strings.TrimSpace(string(raw))
	if ver != "" && !isLowerHex64(ver) {
		return "", fmt.Errorf("%w: corrupt current pointer %q", ErrTamperedSnapshot, ver)
	}
	return ver, nil
}

func writeFsyncFile(p string, data []byte, perm os.FileMode) error {
	f, err := os.OpenFile(p, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, perm)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	_ = d.Close()
	return err
}

func isLowerHex64(s string) bool {
	if len(s) > 128 || !utf8.ValidString(s) {
		return false
	}
	ok, err := evidw5.TryIsLowerHex64(s, int64(len(s)))
	if err != nil {
		return false
	}
	return ok
}
