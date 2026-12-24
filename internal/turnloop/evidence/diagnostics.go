package evidence

import (
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence/internal/evidw5"
)

const (
	// MaxProjectedDeliberationPasses bounds per-turn deliberation traces kept in operator views.
	MaxProjectedDeliberationPasses = 16
	// MaxProjectedPairRejections bounds per-action pair rejection diagnostics in operator views.
	MaxProjectedPairRejections = 32
	// MaxProjectedStarterSpecialists bounds specialist rows projected inside StarterMemoriaStatus.
	MaxProjectedStarterSpecialists = 8
)

func evClampStr(s string, maxBytes int) string {
	s = strings.ToValidUTF8(s, "!")
	if maxBytes <= 0 {
		out, err := evidw5.TryClampUtf8Bytes("", int64(maxBytes))
		if err == nil {
			return out
		}
		return ""
	}
	if len(s) <= 2048 {
		out, err := evidw5.TryClampUtf8Bytes(s, int64(maxBytes))
		if err == nil {
			return out
		}
	} else if maxBytes <= 2048 {
		pre := 2048
		for pre > 0 && !utf8.RuneStart(s[pre]) {
			pre--
		}
		out, err := evidw5.TryClampUtf8Bytes(s[:pre], int64(maxBytes))
		if err == nil {
			return out
		}
	}
	if len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func evLowerClampStr(s string, maxBytes int) string {
	return evClampStr(strings.ToLower(strings.TrimSpace(s)), maxBytes)
}

func evFiniteFloat(v float64) float64 {
	res, err := evidw5.TryFiniteFloat(v)
	if err != nil {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return 0
		}
		return v
	}
	return res
}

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
// bounded, privacy-safe DeliberationView via Fari 5 AppSanitizeDeliberationSummary.
func SanitizeDeliberationSummary(raw *contract.DeliberationSummary) (*DeliberationView, int) {
	if raw == nil {
		return nil, 0
	}
	trig, trigRedacted := SanitizePublicText(raw.TriggeredBy, "")
	stopped, stopRedacted := SanitizePublicText(raw.StoppedBecause, "")
	limit := min(len(raw.Passes), MaxProjectedDeliberationPasses)
	if capped, err := evidw5.TryCapProjectedCount(int64(len(raw.Passes)), MaxProjectedDeliberationPasses); err == nil {
		limit = int(capped)
	}
	inPasses := make([]F5DelibPassIn, 0, limit)
	for _, p := range raw.Passes[:limit] {
		chTrim := strings.TrimSpace(p.CandidateHash)
		inPasses = append(inPasses, F5DelibPassIn{
			QKind:         evClampStr(p.QuestionKind, 256),
			QKindLow:      evLowerClampStr(p.QuestionKind, 256),
			EvRef:         evClampStr(p.NewEvidenceRef, 256),
			EvRefLow:      evLowerClampStr(p.NewEvidenceRef, 256),
			CandHash:      evClampStr(p.CandidateHash, 256),
			CandHashLow:   evLowerClampStr(chTrim, 256),
			CandIsHex64:   isLowerHex64(chTrim),
			StopReason:    evClampStr(p.StopReason, 256),
			StopReasonLow: evLowerClampStr(p.StopReason, 256),
			PassIndex:     int64(p.PassIndex),
			LatencyNs:     p.LatencyNs,
			ChangedAction: p.ChangedAction,
		})
	}
	res := AppSanitizeDeliberationSummary(F5DelibIn{
		CleanTriggeredBy:    evClampStr(trig, 512),
		TrigRedacted:        trigRedacted,
		CleanStoppedBecause: evClampStr(stopped, 512),
		StopRedacted:        stopRedacted,
		Depth:               int64(raw.Depth),
		RevertedToRule:      raw.RevertedToRule,
		ChallengeChanged:    raw.ChallengeChanged,
		TotalPasses:         int64(len(raw.Passes)),
		Passes:              inPasses,
	})
	view := &DeliberationView{
		TriggeredBy:      res.TriggeredBy,
		StoppedBecause:   res.StoppedBecause,
		Depth:            int(res.Depth),
		TruncatedPasses:  int(res.TruncatedPasses),
		RevertedToRule:   res.RevertedToRule,
		ChallengeChanged: res.ChallengeChanged,
	}
	if len(res.Passes) > 0 {
		view.Passes = make([]DeliberationPassView, len(res.Passes))
		for i, p := range res.Passes {
			view.Passes[i] = DeliberationPassView{
				QuestionKind:    p.QKind,
				NewEvidenceRef:  p.EvRef,
				CandidateDigest: p.CandDigest,
				StopReason:      p.StopReason,
				PassIndex:       int(p.PassIndex),
				LatencyMs:       p.LatencyMs,
				ChangedAction:   p.ChangedAction,
			}
		}
	}
	return view, int(res.RedactedFields)
}

// SanitizeBlockerOverlay scrubs any unsafe MissingFactRef token on a
// contract.BlockerOverlay while preserving its Fari-validated blocker and reason.
func SanitizeBlockerOverlay(raw *contract.BlockerOverlay) (*contract.BlockerOverlay, int) {
	if raw == nil {
		eval, err := evidw5.TryEvaluateBlockerOverlay(true, false, false, false, false, false)
		if err == nil {
			return nil, int(eval.Redacted)
		}
		return nil, 0
	}
	blockerValid := raw.Blocker.Valid()
	blockerIsNone := raw.Blocker == contract.BlockerNone
	reasonValid := raw.Reason.Valid()
	cleanRef := ""
	refChanged := false
	if blockerValid && !blockerIsNone && reasonValid && raw.MissingFactRef != "" {
		cleanRef = SanitizeMetricLabel(raw.MissingFactRef)
		refChanged = cleanRef != strings.TrimSpace(raw.MissingFactRef)
	}
	eval, err := evidw5.TryEvaluateBlockerOverlay(false, blockerValid, blockerIsNone, reasonValid, raw.MissingFactRef != "", refChanged)
	if err != nil {
		if !blockerValid || blockerIsNone || !reasonValid {
			return nil, 1
		}
		cp := *raw
		redacted := 0
		if cp.MissingFactRef != "" {
			if refChanged {
				redacted++
			}
			cp.MissingFactRef = cleanRef
		}
		return &cp, redacted
	}
	if !eval.Keep {
		return nil, int(eval.Redacted)
	}
	cp := *raw
	if cp.MissingFactRef != "" {
		cp.MissingFactRef = cleanRef
	}
	return &cp, int(eval.Redacted)
}

// SanitizePairRejections projects contract.PairRejection entries via Fari 5 AppSanitizePairRejectionItem.
func SanitizePairRejections(raw []contract.PairRejection) ([]PairRejectionView, int) {
	if len(raw) == 0 {
		return nil, 0
	}
	limit := min(len(raw), MaxProjectedPairRejections)
	if capped, err := evidw5.TryCapProjectedCount(int64(len(raw)), MaxProjectedPairRejections); err == nil {
		limit = int(capped)
	}
	out := make([]PairRejectionView, 0, limit)
	redacted := 0
	for _, pr := range raw[:limit] {
		var cleanDetail string
		var detRed bool
		if pr.Detail != "" {
			cleanDetail, detRed = SanitizePublicText(pr.Detail, "")
		}
		tTrim := strings.TrimSpace(evClampStr(pr.TaskName, 256))
		mTrim := strings.TrimSpace(evClampStr(pr.MemberName, 256))
		res := AppSanitizePairRejectionItem(F5PairRejectIn{
			TaskName:       tTrim,
			TaskNameLow:    evLowerClampStr(tTrim, 256),
			MemberName:     mTrim,
			MemberNameLow:  evLowerClampStr(mTrim, 256),
			ReasonCode:     evClampStr(string(pr.Reason), 64),
			ReasonValid:    pr.Reason.Valid(),
			CleanDetail:    evClampStr(cleanDetail, 512),
			DetailRedacted: detRed,
		})
		redacted += int(res.RedactedDelta)
		out = append(out, PairRejectionView{
			TaskLabel:   res.TaskLabel,
			MemberLabel: res.MemberLabel,
			Reason:      contract.EligibilityRejectionReason(res.ReasonCode),
			Detail:      res.Detail,
		})
	}
	return out, redacted
}

// SanitizeStarterMemoriaStatus scrubs all fields via Fari 5 AppSanitizeStarterStatus.
func SanitizeStarterMemoriaStatus(in StarterMemoriaStatus) StarterMemoriaStatus {
	var cleanDetail string
	var detRed bool
	if in.Detail != "" {
		cleanDetail, detRed = SanitizePublicText(in.Detail, "")
	}
	spLimit := min(len(in.Specialists), MaxProjectedStarterSpecialists)
	if capped, err := evidw5.TryCapProjectedCount(int64(len(in.Specialists)), MaxProjectedStarterSpecialists); err == nil {
		spLimit = int(capped)
	}
	spIn := make([]F5SpecialistIn, 0, spLimit)
	for _, sp := range in.Specialists[:spLimit] {
		var spDet string
		var spDetRed bool
		if sp.Detail != "" {
			spDet, spDetRed = SanitizePublicText(sp.Detail, "")
		}
		spTrim := evClampStr(sp.Specialist, 256)
		spIn = append(spIn, F5SpecialistIn{
			Specialist:         spTrim,
			SpecialistLow:      evLowerClampStr(spTrim, 256),
			AdvisoryMode:       evClampStr(sp.AdvisoryMode, 64),
			AbstainReason:      evClampStr(sp.AbstainReason, 64),
			CleanDetail:        evClampStr(spDet, 512),
			DetailRedacted:     spDetRed,
			LocalEvidenceCount: int64(sp.LocalEvidenceCount),
			ReqPriorW:          evFiniteFloat(sp.RequestedPriorWeight),
			EffPriorW:          evFiniteFloat(sp.EffectivePriorWeight),
			LocalTakeoverDecay: evFiniteFloat(sp.LocalTakeoverDecay),
			ShiftGuardFactor:   evFiniteFloat(sp.ShiftGuardFactor),
			TotalVariation:     evFiniteFloat(sp.TotalVariation),
			KlDivergence:       evFiniteFloat(sp.KLDivergence),
			UsedStarter:        sp.UsedStarter,
			Abstained:          sp.Abstained,
			ShiftDecayEnabled:  sp.ShiftDecayEnabled,
		})
	}
	res := AppSanitizeStarterStatus(F5StarterIn{
		SchemaVersion:      evClampStr(in.SchemaVersion, 128),
		SchemaLow:          evLowerClampStr(in.SchemaVersion, 128),
		BundleVersion:      evClampStr(in.BundleVersion, 256),
		BundleVersionLow:   evLowerClampStr(in.BundleVersion, 256),
		Source:             evClampStr(in.Source, 256),
		SourceLow:          evLowerClampStr(in.Source, 256),
		LocalRoom:          evClampStr(in.LocalRoom, 256),
		LocalRoomLow:       evLowerClampStr(in.LocalRoom, 256),
		LocalRoomValid:     in.LocalRoom != "" && validateRoomName(in.LocalRoom) == nil,
		LocalRoomSha256:    evClampStr(in.LocalRoomSHA256, 128),
		RoomShaHex64:       in.LocalRoomSHA256 != "" && isLowerHex64(in.LocalRoomSHA256),
		BundleSha256:       evClampStr(in.StarterBundleSHA256, 128),
		BundleShaHex64:     in.StarterBundleSHA256 != "" && isLowerHex64(in.StarterBundleSHA256),
		PayloadSha256:      evClampStr(in.StarterPayloadSHA256, 128),
		PayloadShaHex64:    in.StarterPayloadSHA256 != "" && isLowerHex64(in.StarterPayloadSHA256),
		AdvisoryMode:       evClampStr(in.AdvisoryMode, 64),
		AbstainReason:      evClampStr(in.AbstainReason, 64),
		CleanDetail:        evClampStr(cleanDetail, 512),
		DetailRedacted:     detRed,
		LocalEvidenceCount: int64(in.LocalEvidenceCount),
		ReqPriorW:          evFiniteFloat(in.RequestedPriorWeight),
		EffPriorW:          evFiniteFloat(in.EffectivePriorWeight),
		LocalTakeoverDecay: evFiniteFloat(in.LocalTakeoverDecay),
		ShiftGuardFactor:   evFiniteFloat(in.ShiftGuardFactor),
		TotalVariation:     evFiniteFloat(in.TotalVariation),
		KlDivergence:       evFiniteFloat(in.KLDivergence),
		Pinned:             in.Pinned,
		Usable:             in.Usable,
		UsedStarter:        in.UsedStarter,
		Abstained:          in.Abstained,
		Tampered:           in.Tampered,
		ShiftDecayEnabled:  in.ShiftDecayEnabled,
		Specialists:        spIn,
	})
	out := StarterMemoriaStatus{
		ObservedAt:           in.ObservedAt,
		SchemaVersion:        res.SchemaVersion,
		BundleVersion:        res.BundleVersion,
		Source:               res.Source,
		LocalRoom:            res.LocalRoom,
		LocalRoomSHA256:      res.LocalRoomSha256,
		StarterBundleSHA256:  res.BundleSha256,
		StarterPayloadSHA256: res.PayloadSha256,
		AdvisoryMode:         res.AdvisoryMode,
		AbstainReason:        res.AbstainReason,
		Detail:               res.Detail,
		LocalEvidenceCount:   int(res.LocalEvidenceCount),
		RequestedPriorWeight: res.ReqPriorW,
		EffectivePriorWeight: res.EffPriorW,
		LocalTakeoverDecay:   res.LocalTakeoverDecay,
		ShiftGuardFactor:     res.ShiftGuardFactor,
		TotalVariation:       res.TotalVariation,
		KLDivergence:         res.KlDivergence,
		RedactedFields:       int(res.RedactedFields),
		Pinned:               res.Pinned,
		Usable:               res.Usable,
		UsedStarter:          res.UsedStarter,
		Abstained:            res.Abstained,
		Tampered:             res.Tampered,
		ShiftDecayEnabled:    res.ShiftDecayEnabled,
	}
	if len(in.Specialists) > 0 {
		out.Specialists = make([]StarterSpecialistStatus, 0, len(res.Specialists))
		for _, sp := range res.Specialists {
			out.Specialists = append(out.Specialists, StarterSpecialistStatus{
				Specialist:           sp.Specialist,
				AdvisoryMode:         sp.AdvisoryMode,
				AbstainReason:        sp.AbstainReason,
				Detail:               sp.Detail,
				LocalEvidenceCount:   int(sp.LocalEvidenceCount),
				RequestedPriorWeight: sp.ReqPriorW,
				EffectivePriorWeight: sp.EffPriorW,
				LocalTakeoverDecay:   sp.LocalTakeoverDecay,
				ShiftGuardFactor:     sp.ShiftGuardFactor,
				TotalVariation:       sp.TotalVariation,
				KLDivergence:         sp.KlDivergence,
				UsedStarter:          sp.UsedStarter,
				Abstained:            sp.Abstained,
				ShiftDecayEnabled:    sp.ShiftDecayEnabled,
			})
		}
	}
	return out
}

func sanitizeNonNegFloat(v float64) float64 {
	return AppSanitizeNonNegFloat(evFiniteFloat(v))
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
