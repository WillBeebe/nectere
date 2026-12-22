package evidence

import (
	"math"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const (
	// MaxProjectedDeliberationPasses bounds per-turn deliberation traces kept in operator views.
	MaxProjectedDeliberationPasses = 16
	// MaxProjectedPairRejections bounds per-action pair rejection diagnostics in operator views.
	MaxProjectedPairRejections = 32
	// MaxProjectedStarterSpecialists bounds specialist rows projected inside StarterMemoriaStatus.
	MaxProjectedStarterSpecialists = 8
)

var reSafeSchemaVersion = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,31}/[a-z0-9][a-z0-9._-]{0,31}/v[0-9]{1,4}$`)

// DeliberationPassView is the privacy-safe operator projection of one bounded
// adaptive deliberation pass (Propose -> Challenge -> Single Commit).
// CandidateDigest uses the *_digest JSON suffix so verified 64-hex digests pass
// AuditPublicPayload while unsafe strings are scrubbed to "other".
type DeliberationPassView struct {
	QuestionKind    string  `json:"question_kind"`
	NewEvidenceRef  string  `json:"new_evidence_ref,omitempty"`
	CandidateDigest string  `json:"candidate_digest,omitempty"`
	StopReason      string  `json:"stop_reason,omitempty"`
	PassIndex       int     `json:"pass_index"`
	LatencyMs       float64 `json:"latency_ms,omitempty"`
	ChangedAction   bool    `json:"changed_action,omitempty"`
}

// DeliberationView is the privacy-safe operator projection of a
// contract.DeliberationSummary attached to a TurnDetail.
type DeliberationView struct {
	TriggeredBy      string                 `json:"triggered_by,omitempty"`
	StoppedBecause   string                 `json:"stopped_because,omitempty"`
	Passes           []DeliberationPassView `json:"passes,omitempty"`
	Depth            int                    `json:"depth"`
	TruncatedPasses  int                    `json:"truncated_passes,omitempty"`
	RevertedToRule   bool                   `json:"reverted_to_rule,omitempty"`
	ChallengeChanged bool                   `json:"challenge_changed,omitempty"`
}

// PairRejectionView is the privacy-safe operator projection of a
// contract.PairRejection explaining why a candidate (task, member) claim did
// not occur during dispatch or eligibility probing.
type PairRejectionView struct {
	TaskLabel   string                              `json:"task_label"`
	MemberLabel string                              `json:"member_label,omitempty"`
	Reason      contract.EligibilityRejectionReason `json:"reason"`
	Detail      string                              `json:"detail,omitempty"`
}

// StarterSpecialistStatus captures the redacted per-specialist Starter Memoria
// advisory state (duration, rework_risk, eligibility_wake, taper_cache).
// LocalEvidenceCount reflects strictly real local observations, never prior weight.
type StarterSpecialistStatus struct {
	Specialist           string  `json:"specialist"`
	AdvisoryMode         string  `json:"advisory_mode"`
	AbstainReason        string  `json:"abstain_reason,omitempty"`
	Detail               string  `json:"detail,omitempty"`
	LocalEvidenceCount   int     `json:"local_evidence_count"`
	RequestedPriorWeight float64 `json:"requested_prior_weight,omitempty"`
	EffectivePriorWeight float64 `json:"effective_prior_weight,omitempty"`
	LocalTakeoverDecay   float64 `json:"local_takeover_decay,omitempty"`
	ShiftGuardFactor     float64 `json:"shift_guard_factor,omitempty"`
	TotalVariation       float64 `json:"total_variation,omitempty"`
	KLDivergence         float64 `json:"kl_divergence,omitempty"`
	UsedStarter          bool    `json:"used_starter"`
	Abstained            bool    `json:"abstained"`
	ShiftDecayEnabled    bool    `json:"shift_decay_enabled,omitempty"`
}

// StarterMemoriaStatus surfaces redacted Pillar 2 Starter Memoria pinning,
// verification, decay, and fail-closed abstention posture through evidence.Store
// without exposing raw host paths, swarm IDs, prompts, or granting authority.
type StarterMemoriaStatus struct {
	ObservedAt           time.Time                 `json:"observed_at,omitempty"`
	SchemaVersion        string                    `json:"schema_version,omitempty"`
	BundleVersion        string                    `json:"bundle_version,omitempty"`
	Source               string                    `json:"source,omitempty"`
	LocalRoom            string                    `json:"local_room,omitempty"`
	LocalRoomSHA256      string                    `json:"local_room_sha256,omitempty"`
	StarterBundleSHA256  string                    `json:"starter_bundle_sha256,omitempty"`
	StarterPayloadSHA256 string                    `json:"starter_payload_sha256,omitempty"`
	AdvisoryMode         string                    `json:"advisory_mode"`
	AbstainReason        string                    `json:"abstain_reason,omitempty"`
	Detail               string                    `json:"detail,omitempty"`
	Specialists          []StarterSpecialistStatus `json:"specialists,omitempty"`
	LocalEvidenceCount   int                       `json:"local_evidence_count"`
	RequestedPriorWeight float64                   `json:"requested_prior_weight,omitempty"`
	EffectivePriorWeight float64                   `json:"effective_prior_weight,omitempty"`
	LocalTakeoverDecay   float64                   `json:"local_takeover_decay,omitempty"`
	ShiftGuardFactor     float64                   `json:"shift_guard_factor,omitempty"`
	TotalVariation       float64                   `json:"total_variation,omitempty"`
	KLDivergence         float64                   `json:"kl_divergence,omitempty"`
	RedactedFields       int                       `json:"redacted_fields,omitempty"`
	Pinned               bool                      `json:"pinned"`
	Usable               bool                      `json:"usable"`
	UsedStarter          bool                      `json:"used_starter"`
	Abstained            bool                      `json:"abstained"`
	Tampered             bool                      `json:"tampered,omitempty"`
	ShiftDecayEnabled    bool                      `json:"shift_decay_enabled,omitempty"`
}

// SanitizeDeliberationSummary projects a contract.DeliberationSummary into a
// bounded, privacy-safe DeliberationView and counts redacted fields.
func SanitizeDeliberationSummary(raw *contract.DeliberationSummary) (*DeliberationView, int) {
	if raw == nil {
		return nil, 0
	}
	redacted := 0
	trig, trigRedacted := SanitizePublicText(raw.TriggeredBy, "")
	if trigRedacted {
		redacted++
	}
	stopped, stopRedacted := SanitizePublicText(raw.StoppedBecause, "")
	if stopRedacted {
		redacted++
	}

	depth := raw.Depth
	if depth < 0 {
		depth = 0
		redacted++
	}

	view := &DeliberationView{
		TriggeredBy:      trig,
		StoppedBecause:   stopped,
		Depth:            depth,
		RevertedToRule:   raw.RevertedToRule,
		ChallengeChanged: raw.ChallengeChanged,
	}

	if len(raw.Passes) > 0 {
		limit := len(raw.Passes)
		if limit > MaxProjectedDeliberationPasses {
			view.TruncatedPasses = limit - MaxProjectedDeliberationPasses
			limit = MaxProjectedDeliberationPasses
		}
		passes := make([]DeliberationPassView, 0, limit)
		for _, p := range raw.Passes[:limit] {
			qKind := SanitizeMetricLabel(p.QuestionKind)
			if qKind != strings.TrimSpace(p.QuestionKind) {
				redacted++
			}
			var evRef string
			if p.NewEvidenceRef != "" {
				evRef = SanitizeMetricLabel(p.NewEvidenceRef)
				if evRef != strings.TrimSpace(p.NewEvidenceRef) {
					redacted++
				}
			}
			var candDigest string
			if p.CandidateHash != "" {
				trimmed := strings.TrimSpace(p.CandidateHash)
				if isLowerHex64(trimmed) {
					candDigest = trimmed
				} else {
					candDigest = SanitizeMetricLabel(trimmed)
					if candDigest != trimmed {
						redacted++
					}
				}
			}
			var stopReason string
			if p.StopReason != "" {
				stopReason = SanitizeMetricLabel(p.StopReason)
				if stopReason != strings.TrimSpace(p.StopReason) {
					redacted++
				}
			}
			latNs := p.LatencyNs
			if latNs < 0 {
				latNs = 0
			}
			passes = append(passes, DeliberationPassView{
				QuestionKind:    qKind,
				NewEvidenceRef:  evRef,
				CandidateDigest: candDigest,
				StopReason:      stopReason,
				PassIndex:       p.PassIndex,
				LatencyMs:       float64(latNs) / float64(time.Millisecond),
				ChangedAction:   p.ChangedAction,
			})
		}
		view.Passes = passes
	}

	return view, redacted
}

// SanitizeBlockerOverlay scrubs any unsafe MissingFactRef token on a
// contract.BlockerOverlay while preserving its Fari-validated blocker and reason.
func SanitizeBlockerOverlay(raw *contract.BlockerOverlay) (*contract.BlockerOverlay, int) {
	if raw == nil {
		return nil, 0
	}
	if !raw.Blocker.Valid() || raw.Blocker == contract.BlockerNone || !raw.Reason.Valid() {
		return nil, 1
	}
	cp := *raw
	redacted := 0
	if cp.MissingFactRef != "" {
		cleanRef := SanitizeMetricLabel(cp.MissingFactRef)
		if cleanRef != strings.TrimSpace(cp.MissingFactRef) {
			redacted++
		}
		cp.MissingFactRef = cleanRef
	}
	return &cp, redacted
}

// SanitizePairRejections projects contract.PairRejection entries into bounded,
// privacy-safe PairRejectionView values and returns the number of redacted fields.
func SanitizePairRejections(raw []contract.PairRejection) ([]PairRejectionView, int) {
	if len(raw) == 0 {
		return nil, 0
	}
	limit := len(raw)
	if limit > MaxProjectedPairRejections {
		limit = MaxProjectedPairRejections
	}
	out := make([]PairRejectionView, 0, limit)
	redacted := 0
	for _, pr := range raw[:limit] {
		taskTrim := strings.TrimSpace(pr.TaskName)
		taskLabel := SanitizeMetricLabel(taskTrim)
		if taskLabel != taskTrim {
			redacted++
		}
		memberLabel := ""
		if rawMember := strings.TrimSpace(pr.MemberName); rawMember != "" {
			trimmedMember := strings.TrimPrefix(rawMember, "@")
			memberLabel = SanitizeMetricLabel(trimmedMember)
			if memberLabel != trimmedMember {
				redacted++
			}
		}
		reason := pr.Reason
		if !reason.Valid() {
			reason = contract.EligibilityRejectUnknown
			redacted++
		}
		detail := ""
		if pr.Detail != "" {
			cleanDetail, wasRedacted := SanitizePublicText(pr.Detail, "")
			if wasRedacted {
				redacted++
			}
			detail = cleanDetail
		}
		out = append(out, PairRejectionView{
			TaskLabel:   taskLabel,
			MemberLabel: memberLabel,
			Reason:      reason,
			Detail:      detail,
		})
	}
	return out, redacted
}

// SanitizeStarterMemoriaStatus scrubs all string, digest, schema, room, and
// numeric fields of a StarterMemoriaStatus and enforces fail-closed invariants
// so it always passes AuditPublicPayload without leaking private paths or IDs.
func SanitizeStarterMemoriaStatus(in StarterMemoriaStatus) StarterMemoriaStatus {
	out := StarterMemoriaStatus{
		ObservedAt:           in.ObservedAt,
		LocalEvidenceCount:   max(0, in.LocalEvidenceCount),
		RequestedPriorWeight: sanitizeNonNegFloat(in.RequestedPriorWeight),
		EffectivePriorWeight: sanitizeNonNegFloat(in.EffectivePriorWeight),
		LocalTakeoverDecay:   sanitizeNonNegFloat(in.LocalTakeoverDecay),
		ShiftGuardFactor:     sanitizeNonNegFloat(in.ShiftGuardFactor),
		TotalVariation:       sanitizeNonNegFloat(in.TotalVariation),
		KLDivergence:         sanitizeNonNegFloat(in.KLDivergence),
		Pinned:               in.Pinned,
		Usable:               in.Usable,
		UsedStarter:          in.UsedStarter,
		Abstained:            in.Abstained,
		Tampered:             in.Tampered,
		ShiftDecayEnabled:    in.ShiftDecayEnabled,
	}
	redacted := 0

	if in.SchemaVersion != "" {
		cleanSchema, wasRedacted := sanitizeStarterSchemaVersion(in.SchemaVersion)
		out.SchemaVersion = cleanSchema
		if wasRedacted {
			redacted++
		}
	}
	if in.BundleVersion != "" {
		clean := SanitizeMetricLabel(in.BundleVersion)
		if clean != strings.TrimSpace(in.BundleVersion) {
			redacted++
		}
		out.BundleVersion = clean
	}
	if in.Source != "" {
		clean := SanitizeMetricLabel(in.Source)
		if clean != strings.TrimSpace(in.Source) {
			redacted++
		}
		out.Source = clean
	}
	if in.LocalRoom != "" {
		if err := validateRoomName(in.LocalRoom); err == nil {
			out.LocalRoom = in.LocalRoom
		} else {
			out.LocalRoom = SanitizeMetricLabel(in.LocalRoom)
			redacted++
		}
	}

	if in.LocalRoomSHA256 != "" {
		if isLowerHex64(in.LocalRoomSHA256) {
			out.LocalRoomSHA256 = in.LocalRoomSHA256
		} else {
			redacted++
			out.Tampered = true
		}
	}
	if in.StarterBundleSHA256 != "" {
		if isLowerHex64(in.StarterBundleSHA256) {
			out.StarterBundleSHA256 = in.StarterBundleSHA256
		} else {
			redacted++
			out.Tampered = true
		}
	}
	if in.StarterPayloadSHA256 != "" {
		if isLowerHex64(in.StarterPayloadSHA256) {
			out.StarterPayloadSHA256 = in.StarterPayloadSHA256
		} else {
			redacted++
			out.Tampered = true
		}
	}

	mode, modeRedacted := sanitizeStarterAdvisoryMode(in.AdvisoryMode)
	out.AdvisoryMode = mode
	if modeRedacted {
		redacted++
	}
	reason, reasonRedacted := sanitizeStarterAbstainReason(in.AbstainReason)
	out.AbstainReason = reason
	if reasonRedacted {
		redacted++
	}
	if in.Detail != "" {
		cleanDetail, detailRedacted := SanitizePublicText(in.Detail, "")
		out.Detail = cleanDetail
		if detailRedacted {
			redacted++
		}
	}

	// Enforce fail-closed lock: tampered, unusable, abstained, or non-empty abstain reason
	// must never advertise starter usage or non-zero effective prior weight.
	if out.Tampered || out.Abstained || !out.Usable || out.AbstainReason != "" || out.AdvisoryMode == "abstain" {
		out.Usable = false
		out.UsedStarter = false
		out.Abstained = true
		out.AdvisoryMode = "abstain"
		out.EffectivePriorWeight = 0
		out.LocalTakeoverDecay = 0
		if out.Tampered && out.AbstainReason == "" {
			out.AbstainReason = "digest_mismatch"
		}
	}

	if len(in.Specialists) > 0 {
		limit := len(in.Specialists)
		if limit > MaxProjectedStarterSpecialists {
			limit = MaxProjectedStarterSpecialists
		}
		specs := make([]StarterSpecialistStatus, 0, limit)
		for _, sp := range in.Specialists[:limit] {
			if out.Tampered {
				sp.Abstained = true
				sp.UsedStarter = false
				sp.AdvisoryMode = "abstain"
				if sp.AbstainReason == "" {
					sp.AbstainReason = "digest_mismatch"
				}
			}
			cleanSpec, spRedacted := sanitizeStarterSpecialistStatus(sp)
			redacted += spRedacted
			specs = append(specs, cleanSpec)
		}
		out.Specialists = specs
	}

	out.RedactedFields = redacted
	return out
}

func sanitizeStarterSpecialistStatus(in StarterSpecialistStatus) (StarterSpecialistStatus, int) {
	redacted := 0
	name := SanitizeMetricLabel(in.Specialist)
	if name != strings.TrimSpace(in.Specialist) {
		redacted++
	}
	mode, modeRedacted := sanitizeStarterAdvisoryMode(in.AdvisoryMode)
	if modeRedacted {
		redacted++
	}
	reason, reasonRedacted := sanitizeStarterAbstainReason(in.AbstainReason)
	if reasonRedacted {
		redacted++
	}
	detail := ""
	if in.Detail != "" {
		cleanDetail, detailRedacted := SanitizePublicText(in.Detail, "")
		detail = cleanDetail
		if detailRedacted {
			redacted++
		}
	}
	out := StarterSpecialistStatus{
		Specialist:           name,
		AdvisoryMode:         mode,
		AbstainReason:        reason,
		Detail:               detail,
		LocalEvidenceCount:   max(0, in.LocalEvidenceCount),
		RequestedPriorWeight: sanitizeNonNegFloat(in.RequestedPriorWeight),
		EffectivePriorWeight: sanitizeNonNegFloat(in.EffectivePriorWeight),
		LocalTakeoverDecay:   sanitizeNonNegFloat(in.LocalTakeoverDecay),
		ShiftGuardFactor:     sanitizeNonNegFloat(in.ShiftGuardFactor),
		TotalVariation:       sanitizeNonNegFloat(in.TotalVariation),
		KLDivergence:         sanitizeNonNegFloat(in.KLDivergence),
		UsedStarter:          in.UsedStarter,
		Abstained:            in.Abstained,
		ShiftDecayEnabled:    in.ShiftDecayEnabled,
	}
	if out.Abstained || out.AbstainReason != "" || out.AdvisoryMode == "abstain" {
		out.UsedStarter = false
		out.Abstained = true
		out.AdvisoryMode = "abstain"
		out.EffectivePriorWeight = 0
		out.LocalTakeoverDecay = 0
	}
	return out, redacted
}

func sanitizeStarterSchemaVersion(raw string) (string, bool) {
	s := strings.TrimSpace(raw)
	lower := strings.ToLower(s)
	if reSafeSchemaVersion.MatchString(s) && !strings.Contains(s, "..") &&
		!strings.Contains(lower, "swm-") && !strings.Contains(lower, "conv:") {
		return s, s != raw
	}
	return OtherLabel, true
}

func sanitizeStarterAdvisoryMode(raw string) (string, bool) {
	switch strings.TrimSpace(raw) {
	case "", "abstain":
		return "abstain", false
	case "starter_active", "shift_damped", "local_takeover":
		return strings.TrimSpace(raw), false
	default:
		return "abstain", true
	}
}

func sanitizeStarterAbstainReason(raw string) (string, bool) {
	switch strings.TrimSpace(raw) {
	case "", "none":
		return "", false
	case "digest_mismatch", "schema_mismatch", "env_mismatch", "expired_or_stale", "tied_posterior", "untrusted_source":
		return strings.TrimSpace(raw), false
	default:
		return "digest_mismatch", true
	}
}

func sanitizeNonNegFloat(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0
	}
	return v
}

func cloneDeliberationView(v *DeliberationView) *DeliberationView {
	if v == nil {
		return nil
	}
	cp := *v
	if v.Passes != nil {
		cp.Passes = slices.Clone(v.Passes)
	}
	return &cp
}

func clonePairRejectionViews(src []PairRejectionView) []PairRejectionView {
	if src == nil {
		return nil
	}
	return slices.Clone(src)
}

func cloneStarterMemoriaStatus(in *StarterMemoriaStatus) *StarterMemoriaStatus {
	if in == nil {
		return nil
	}
	cp := *in
	if in.Specialists != nil {
		cp.Specialists = slices.Clone(in.Specialists)
	}
	return &cp
}

func cloneEightDispositions(e contract.EightDispositions) contract.EightDispositions {
	cloneOne := func(d contract.DimensionDisposition) contract.DimensionDisposition {
		out := d
		if d.EvidenceRefs != nil {
			out.EvidenceRefs = slices.Clone(d.EvidenceRefs)
		}
		if d.BlockerOverlay != nil {
			out.BlockerOverlay = d.BlockerOverlay.Clone()
		}
		return out
	}
	return contract.EightDispositions{
		Workforce:    cloneOne(e.Workforce),
		Graph:        cloneOne(e.Graph),
		Progress:     cloneOne(e.Progress),
		Resources:    cloneOne(e.Resources),
		Models:       cloneOne(e.Models),
		Verification: cloneOne(e.Verification),
		Cooperation:  cloneOne(e.Cooperation),
		Completion:   cloneOne(e.Completion),
	}
}
